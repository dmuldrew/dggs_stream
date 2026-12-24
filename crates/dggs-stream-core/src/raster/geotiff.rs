//! Streaming GeoTIFF reader with on-demand chunk decoding and buffer recycling.
//!
//! This module provides a streaming GeoTIFF reader that decodes chunks (strips/tiles) on-demand
//! with buffer recycling, supporting DEFLATE, LZW, ZSTD, and uncompressed formats.
//! It supports both local files (via memory mapping) and remote cloud storage (via HTTP range requests).

mod jpeg;
mod mask;
mod overview;
mod planar;
use mask::InternalMask;
pub(crate) use mask::MaskChunkCache;
pub use mask::MaskWindow;
use memmap2::Mmap;
use std::fs::File;
use std::io::{Cursor, Seek};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tiff::decoder::{ChunkType, Decoder, DecodingResult};
use tiff::tags::{CompressionMethod, PhotometricInterpretation, Predictor, SampleFormat, Tag};

use crate::aggregator::nodata::round_to_f16;
use crate::error::{DggsStreamError, Result};
use crate::io::http_range::{
    is_remote_url, HttpRangeReader, ReadOverlay, RemoteHttpSource, RemoteSourceFactory,
};
use crate::raster::geotransform::GeoTransform;
use crate::raster::metadata::{
    extract_alpha_sample, extract_band_scaling, extract_crs, extract_geotransform, extract_nodata,
    BandScaling,
};
use crate::raster::predictor::{unpack_f32, unpack_f64, unpack_integer_samples, ChunkEncoding};
use crate::raster::RasterChunk;

/// TIFF byte order (Intel Little-Endian vs Motorola Big-Endian)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TiffByteOrder {
    /// Little-endian byte order (`"II"`, Intel format), least significant byte first.
    LittleEndian,
    /// Big-endian byte order (`"MM"`, Motorola format), most significant byte first.
    BigEndian,
}

/// Parsed GeoTIFF metadata
#[derive(Debug, Clone)]
pub struct GeoTiffMetadata {
    /// Raster width in pixels.
    pub width: u32,
    /// Raster height in pixels.
    pub height: u32,
    /// Affine pixel-to-coordinate transform.
    pub geotransform: GeoTransform,
    /// NoData sentinel value if present in raster metadata.
    pub nodata: Option<f64>,
    /// Detected EPSG spatial reference code, if present.
    pub epsg: Option<u32>,
    /// Detected PROJ4 projection definition string, if present.
    pub proj_string: Option<String>,
    /// Number of bands or samples per pixel.
    pub samples_per_pixel: u16,
    /// Per-band GDAL `SCALE`/`OFFSET` calibration, indexed by zero-based
    /// band; empty when no band is calibrated.
    pub band_scaling: Vec<BandScaling>,
    /// Zero-based alpha sample (TIFF `ExtraSamples`); a pixel whose alpha
    /// is zero is transparent and has no observation.
    pub alpha_sample: Option<u16>,
    internal_mask: Option<Arc<InternalMask>>,
    // Physical zero-based planes in the order exposed to the aggregation kernels.
    planes: Option<Arc<[u16]>>,
}

impl GeoTiffMetadata {
    /// Calibration for the 1-based `band`, or identity when uncalibrated.
    #[inline]
    pub fn band_scaling(&self, band: usize) -> BandScaling {
        self.band_scaling
            .get(band.saturating_sub(1))
            .copied()
            .unwrap_or(BandScaling::IDENTITY)
    }

    /// Whether this image carries a full-resolution internal TIFF transparency mask.
    #[inline]
    pub fn has_internal_mask(&self) -> bool {
        self.internal_mask.is_some()
    }

    /// Construct metadata for an external (non-TIFF) chunked raster source.
    #[allow(clippy::too_many_arguments)]
    pub fn from_external(
        width: u32,
        height: u32,
        geotransform: GeoTransform,
        nodata: Option<f64>,
        epsg: Option<u32>,
        proj_string: Option<String>,
        samples_per_pixel: u16,
        band_scaling: Vec<BandScaling>,
        alpha_sample: Option<u16>,
    ) -> Self {
        Self {
            width,
            height,
            geotransform,
            nodata,
            epsg,
            proj_string,
            samples_per_pixel,
            band_scaling,
            alpha_sample,
            internal_mask: None,
            planes: None,
        }
    }
}

/// Chunk layout information (tiled vs striped)
#[derive(Debug, Clone, Copy)]
pub struct ChunkLayout {
    /// Dimension (width) of each strip or tile in pixels.
    pub chunk_width: u32,
    /// Dimension (height) of each strip or tile in pixels.
    pub chunk_height: u32,
    /// Grid layout column count (number of chunks across).
    pub chunks_across: u32,
    /// Grid layout row count (number of chunks down).
    pub chunks_down: u32,
    /// Total number of chunks in the raster grid.
    pub total_chunks: u32,
}

impl ChunkLayout {
    /// Create layout for tiled TIFFs
    ///
    /// Panics on zero tile dimensions or a chunk grid exceeding `u32::MAX`
    /// chunks; untrusted TIFF input is validated before reaching this API.
    pub fn new_tiled(
        image_width: u32,
        image_height: u32,
        tile_width: u32,
        tile_height: u32,
    ) -> Self {
        assert!(tile_width > 0 && tile_height > 0);
        let chunks_across = image_width.div_ceil(tile_width);
        let chunks_down = image_height.div_ceil(tile_height);
        Self {
            chunk_width: tile_width,
            chunk_height: tile_height,
            chunks_across,
            chunks_down,
            total_chunks: chunks_across
                .checked_mul(chunks_down)
                .expect("chunk grid exceeds u32 chunk count"),
        }
    }

    /// Create layout for striped TIFFs
    ///
    /// Panics on `rows_per_strip == 0`; untrusted TIFF input is validated
    /// before reaching this API.
    pub fn new_striped(image_width: u32, image_height: u32, rows_per_strip: u32) -> Self {
        assert!(rows_per_strip > 0);
        let chunks_down = image_height.div_ceil(rows_per_strip);
        Self {
            chunk_width: image_width,
            chunk_height: rows_per_strip,
            chunks_across: 1,
            chunks_down,
            total_chunks: chunks_down,
        }
    }

    /// Calculate grid bounds for a given chunk index
    pub fn get_chunk_bounds(
        &self,
        chunk_index: u32,
        image_width: u32,
        image_height: u32,
    ) -> RasterChunk {
        let chunk_col = chunk_index % self.chunks_across;
        let chunk_row = chunk_index / self.chunks_across;

        let col_offset = chunk_col * self.chunk_width;
        let row_offset = chunk_row * self.chunk_height;

        let width = (image_width.saturating_sub(col_offset)).min(self.chunk_width);
        let height = (image_height.saturating_sub(row_offset)).min(self.chunk_height);

        RasterChunk {
            col_offset,
            row_offset,
            width,
            height,
        }
    }
}

/// External (non-TIFF) decoded raster chunk source, such as a Zarr array slice or time chunk.
pub trait ExternalChunkSource: Send + Sync {
    /// Decode chunk `chunk_index` covering `bounds` into a tightly packed [`DecodingResult`].
    /// Implementations may reuse `target_buffer` when non-`None`.
    fn read_chunk(
        &self,
        chunk_index: u32,
        bounds: RasterChunk,
        target_buffer: Option<DecodingResult>,
    ) -> Result<DecodingResult>;

    /// Underlying physical sample format.
    fn sample_format(&self) -> SampleFormat;

    /// Underlying physical bits per sample.
    fn bits_per_sample(&self) -> u8;

    /// Whether reads hit a remote object store / URL rather than local storage.
    fn is_remote(&self) -> bool {
        false
    }
}

/// Backing storage for a GeoTIFF: local memory-mapped file, remote HTTP/S3 stream, or external store
#[derive(Clone)]
pub enum RasterSource {
    /// Local file backing accessed via memory mapping.
    Local(Arc<Mmap>),
    /// Remote file backing accessed via HTTP range requests.
    Remote(Arc<RemoteHttpSource>),
    /// External array/store backing (e.g. Zarr / Kerchunk) producing chunks on demand.
    External(Arc<dyn ExternalChunkSource>),
}

/// Chunk byte payload: zero-copy borrowed slice (local mmap) or owned byte vector (remote HTTP / cache)
#[derive(Debug, Clone)]
pub enum ChunkPayload<'a> {
    /// Zero-copy byte slice borrowed directly from memory-mapped storage (strips or tiles).
    Borrowed(&'a [u8]),
    /// Shared reference-counted byte buffer from cache or asynchronous prefetch queue.
    ArcOwned(Arc<Vec<u8>>),
    /// Owned byte buffer allocated for remote HTTP responses or decompressed payloads.
    Owned(Vec<u8>),
}

impl<'a> AsRef<[u8]> for ChunkPayload<'a> {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Borrowed(s) => s,
            Self::ArcOwned(a) => a.as_slice(),
            Self::Owned(v) => v.as_slice(),
        }
    }
}

/// Unified chunk byte provider for ChunkDecoder: local slice, remote source, or external backend
#[derive(Clone)]
pub enum DecoderSource<'a> {
    Local(&'a [u8]),
    Remote(Arc<RemoteHttpSource>),
    External,
}

impl<'a> DecoderSource<'a> {
    /// Read chunk byte payload with lifetime `'a`
    pub fn get_chunk_payload(
        &self,
        chunk_index: u32,
        info: &TiffChunkInfo,
    ) -> Result<ChunkPayload<'a>> {
        let idx = chunk_index as usize;
        let offset = *info
            .chunk_offsets
            .get(idx)
            .ok_or_else(|| DggsStreamError::InvalidMetadata("invalid chunk offset".into()))?;
        let len = *info
            .chunk_bytes
            .get(idx)
            .ok_or_else(|| DggsStreamError::InvalidMetadata("invalid chunk bytes".into()))?
            as usize;

        self.byte_range(offset, len)
    }

    fn byte_range(&self, offset: u64, len: usize) -> Result<ChunkPayload<'a>> {
        match self {
            DecoderSource::Local(mmap) => {
                let off = usize::try_from(offset).map_err(|_| {
                    DggsStreamError::InvalidMetadata("chunk offset out of bounds".into())
                })?;
                if off.checked_add(len).is_none_or(|end| end > mmap.len()) {
                    return Err(DggsStreamError::InvalidMetadata(
                        "chunk offset out of bounds".into(),
                    ));
                }
                Ok(ChunkPayload::Borrowed(&mmap[off..off + len]))
            }
            DecoderSource::Remote(remote) => {
                let bytes = remote.read_exact_range(offset, len)?;
                Ok(ChunkPayload::Owned(bytes))
            }
            DecoderSource::External => Err(DggsStreamError::InvalidMetadata(
                "external chunk sources do not expose raw TIFF byte ranges".into(),
            )),
        }
    }
}

impl RasterSource {
    fn byte_range(&self, offset: u64, len: usize) -> Result<ChunkPayload<'_>> {
        match self {
            Self::Local(mmap) => DecoderSource::Local(mmap).byte_range(offset, len),
            Self::Remote(remote) => {
                DecoderSource::Remote(Arc::clone(remote)).byte_range(offset, len)
            }
            Self::External(_) => DecoderSource::External.byte_range(offset, len),
        }
    }

    /// Read chunk byte payload for a specific chunk index using chunk offsets and byte counts
    pub fn get_chunk_payload(
        &self,
        chunk_index: u32,
        info: &TiffChunkInfo,
    ) -> Result<ChunkPayload<'_>> {
        let ds = match self {
            RasterSource::Local(mmap) => DecoderSource::Local(&mmap[..]),
            RasterSource::Remote(remote) => DecoderSource::Remote(Arc::clone(remote)),
            RasterSource::External(_) => DecoderSource::External,
        };
        ds.get_chunk_payload(chunk_index, info)
    }
}

/// TIFF chunk layout and compression metadata for SIMD-accelerated direct decoding
#[derive(Debug, Clone)]
pub struct TiffChunkInfo {
    /// Compression scheme used for chunk payloads (e.g., None, LZW, Deflate, ZSTD).
    pub compression: CompressionMethod,
    /// Differencing predictor applied prior to compression (e.g., None, Horizontal, FloatingPoint).
    pub predictor: Predictor,
    /// Organization of raster chunks within the TIFF file (strip vs tile).
    pub chunk_type: ChunkType,
    /// Byte offsets of each chunk within the TIFF file or stream.
    pub chunk_offsets: Arc<[u64]>,
    /// Compressed byte sizes for each chunk.
    pub chunk_bytes: Arc<[u64]>,
    /// Nominal (width, height) pixel dimensions of chunks.
    pub chunk_dimensions: (u32, u32),
    /// Number of bits per sample per band (e.g., 8, 16, 32, 64).
    pub bits_per_sample: u8,
    /// Data interpretation of samples (e.g., unsigned integer, signed integer, IEEE float).
    pub sample_format: SampleFormat,
    /// Endianness of numerical data within the TIFF file.
    pub byte_order: TiffByteOrder,
    /// Color space interpretation of sample values (e.g., BlackIsZero, RGB).
    pub photometric: PhotometricInterpretation,
}

/// Zero-copy memory-mapped or remote streaming GeoTIFF reader that decodes chunks on-demand
#[derive(Clone)]
pub struct GeoTiffStreamReader {
    /// Path or URI identifying the source GeoTIFF file.
    pub file_path: PathBuf,
    /// Backing data source providing raw byte access (local memory map or remote HTTP stream).
    pub source: RasterSource,
    /// Identity of the mapped local file. Decoders open their own descriptor lazily,
    /// so a mosaic holds descriptors per active decoder rather than per tile.
    #[cfg_attr(not(unix), allow(dead_code))]
    local_identity: Option<LocalIdentity>,
    /// The factory this file was opened through, if any. Files the raster
    /// names (an NTv2 grid in a CRS override) are read through it too.
    remote_source_factory: Option<RemoteSourceFactory>,
    image_index: usize,
    /// Parsed GeoTIFF metadata including spatial reference, extent, and NoData value.
    pub metadata: GeoTiffMetadata,
    /// Grid layout partitioning the raster into discrete strips or tiles.
    pub chunk_layout: ChunkLayout,
    /// Pre-parsed chunk compression parameters and byte offsets for direct decoding.
    pub chunk_info: Option<Arc<TiffChunkInfo>>,
}

/// Internal decoder variant: Cursor over memory-mapped slice, streaming HttpRangeReader, or external backend
pub enum InnerDecoder<'a> {
    Local(Decoder<Cursor<&'a [u8]>>),
    Remote(Decoder<HttpRangeReader>),
    External(Arc<dyn ExternalChunkSource>),
}

impl<'a> InnerDecoder<'a> {
    #[inline]
    fn chunk_data_dimensions(&mut self, chunk: u32) -> (u32, u32) {
        match self {
            InnerDecoder::Local(d) => d.chunk_data_dimensions(chunk),
            InnerDecoder::Remote(d) => d.chunk_data_dimensions(chunk),
            InnerDecoder::External(_) => (0, 0),
        }
    }

    #[inline]
    fn read_chunk(&mut self, chunk: u32) -> Result<DecodingResult> {
        let data = match self {
            InnerDecoder::Local(d) => d.read_chunk(chunk)?,
            InnerDecoder::Remote(d) => d.read_chunk(chunk)?,
            InnerDecoder::External(_) => {
                return Err(DggsStreamError::InvalidMetadata(
                    "external chunk read requires chunk bounds".into(),
                ));
            }
        };
        Ok(widen_f16(data))
    }

    /// Decode `chunk` into `buffer`; tiff reshapes it to the chunk's sample type and length.
    #[inline]
    fn read_chunk_to_buffer(
        &mut self,
        buffer: &mut DecodingResult,
        chunk: u32,
        width: usize,
    ) -> tiff::TiffResult<()> {
        match self {
            InnerDecoder::Local(d) => d.read_chunk_to_buffer(buffer, chunk, width)?,
            InnerDecoder::Remote(d) => d.read_chunk_to_buffer(buffer, chunk, width)?,
            InnerDecoder::External(_) => {
                return Err(tiff::TiffError::UsageError(
                    tiff::UsageError::InvalidChunkIndex(chunk),
                ));
            }
        }
        if matches!(buffer, DecodingResult::F16(_)) {
            *buffer = widen_f16(std::mem::replace(buffer, DecodingResult::U8(Vec::new())));
        }
        Ok(())
    }
}

/// Widen tiff's half-precision results to `F32`, so the rest of the pipeline only sees the
/// sample types it has native kernels for.
fn widen_f16(data: DecodingResult) -> DecodingResult {
    match data {
        DecodingResult::F16(v) => DecodingResult::F32(v.into_iter().map(f32::from).collect()),
        other => other,
    }
}

/// Why the accelerated decode path produced no samples.
#[derive(Debug)]
enum FastDecodeError {
    /// The accelerated kernels do not cover this layout; the generic TIFF
    /// decoder may still read it.
    Unsupported(DggsStreamError),
    /// The payload does not decode to the chunk's declared layout.
    Failed(DggsStreamError),
}

impl FastDecodeError {
    fn into_inner(self) -> DggsStreamError {
        match self {
            Self::Unsupported(e) | Self::Failed(e) => e,
        }
    }
}

/// Device, inode and length of a mapped local file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct LocalIdentity {
    dev: u64,
    ino: u64,
    len: u64,
}

impl LocalIdentity {
    #[cfg(unix)]
    fn of(file: &File) -> std::io::Result<Self> {
        use std::os::unix::fs::MetadataExt;
        let meta = file.metadata()?;
        Ok(Self {
            dev: meta.dev(),
            ino: meta.ino(),
            len: meta.len(),
        })
    }
}

#[cfg(unix)]
fn read_local_payload_into(
    file: &File,
    file_len: u64,
    chunk_index: u32,
    info: &TiffChunkInfo,
    buf: &mut Vec<u8>,
) -> Result<()> {
    use std::os::unix::fs::FileExt;

    let idx = chunk_index as usize;
    let offset = *info
        .chunk_offsets
        .get(idx)
        .ok_or_else(|| DggsStreamError::InvalidMetadata("invalid chunk offset".into()))?;
    let len_u64 = *info
        .chunk_bytes
        .get(idx)
        .ok_or_else(|| DggsStreamError::InvalidMetadata("invalid chunk bytes".into()))?;
    let len = usize::try_from(len_u64)
        .ok()
        .filter(|_| {
            offset
                .checked_add(len_u64)
                .is_some_and(|end| end <= file_len)
        })
        .ok_or_else(|| DggsStreamError::InvalidMetadata("chunk offset out of bounds".into()))?;
    buf.resize(len, 0);
    file.read_exact_at(buf, offset).map_err(|err| {
        if err.kind() == std::io::ErrorKind::UnexpectedEof {
            DggsStreamError::InvalidMetadata("chunk offset out of bounds".into())
        } else {
            err.into()
        }
    })
}

/// Persistent chunk decoder that reuses the TIFF decoder across reads.
/// This avoids re-parsing IFD headers, tag tables, and strip/tile offset
/// arrays on every chunk read — the single largest I/O optimization.
pub struct ChunkDecoder<'a> {
    inner: InnerDecoder<'a>,
    chunk_layout: ChunkLayout,
    width: u32,
    height: u32,
    samples_per_pixel: u16,
    planes: Option<Arc<[u16]>>,
    pub nodata: Option<f64>,
    chunk_info: Option<Arc<TiffChunkInfo>>,
    source: DecoderSource<'a>,
    #[cfg_attr(not(unix), allow(dead_code))]
    local_identity: Option<LocalIdentity>,
    #[cfg_attr(not(unix), allow(dead_code))]
    local_path: PathBuf,
    /// Opened on first use and checked against `local_identity`.
    #[cfg_attr(not(unix), allow(dead_code))]
    local_file: Option<File>,
    #[cfg_attr(not(unix), allow(dead_code))]
    local_file_unavailable: bool,
    #[cfg_attr(not(unix), allow(dead_code))]
    compressed_scratch: Vec<u8>,
    libdeflater: Option<libdeflater::Decompressor>,
    lzw_decoder: Option<weezl::decode::Decoder>,
    zstd_decoder: Option<zstd::bulk::Decompressor<'static>>,
    decomp_scratch: Vec<u8>,
    /// Remote sources only: chunk bytes already in memory, served to the generic decoder
    /// so it does not download a chunk the accelerated path already holds.
    remote_overlay: Option<Arc<ReadOverlay>>,
}

impl<'a> ChunkDecoder<'a> {
    /// Read chunk byte payload for a specific chunk index using decoder's backing source
    pub fn read_chunk_payload(&self, chunk_index: u32) -> Result<ChunkPayload<'a>> {
        let info = self
            .chunk_info
            .as_ref()
            .ok_or_else(|| DggsStreamError::InvalidMetadata("no chunk info".into()))?;
        self.source.get_chunk_payload(chunk_index, info)
    }

    /// Read and decode a single chunk using persistent fast decoder or fallback
    #[inline]
    pub fn read_chunk(&mut self, chunk_index: u32) -> Result<(RasterChunk, DecodingResult)> {
        self.read_chunk_with_payload(chunk_index, None, None)
    }

    /// Read and decode a single chunk into an existing buffer if possible, avoiding reallocations
    #[inline]
    pub fn read_chunk_into(
        &mut self,
        chunk_index: u32,
        buffer: DecodingResult,
    ) -> Result<(RasterChunk, DecodingResult)> {
        self.read_chunk_with_payload(chunk_index, None, Some(buffer))
    }

    /// Read and decode a chunk directly from an in-memory compressed byte payload
    /// (e.g. delivered by the asynchronous remote prefetch queue).
    #[inline]
    pub fn read_chunk_from_compressed_bytes(
        &mut self,
        chunk_index: u32,
        compressed_bytes: &[u8],
        target_buffer: Option<DecodingResult>,
    ) -> Result<(RasterChunk, DecodingResult)> {
        self.read_chunk_with_payload(chunk_index, Some(compressed_bytes), target_buffer)
    }

    /// Unified chunk decoding entry point:
    /// - If `provided_bytes` is Some (e.g. from async prefetch queue), decodes from it directly.
    /// - If `provided_bytes` is None, retrieves chunk payload via `self.source.get_chunk_payload`
    ///   (zero-copy slice for local memory maps, range request for remote COGs).
    /// - Uses accelerated Deflate, LZW, or ZSTD first, populating `target_buffer` in-place if available.
    /// - Falls back to the standard TIFF decoder when the accelerated kernels do not cover the
    ///   chunk's layout, or when `provided_bytes` fails to decode (the chunk is then re-read
    ///   from the source). ZSTD decoding errors are returned directly.
    /// - A failed read of the source, or source bytes that do not decode to the chunk's declared
    ///   layout, is returned as an error.
    pub fn read_chunk_with_payload(
        &mut self,
        chunk_index: u32,
        provided_bytes: Option<&[u8]>,
        target_buffer: Option<DecodingResult>,
    ) -> Result<(RasterChunk, DecodingResult)> {
        self.read_worker_chunk(chunk_index, provided_bytes, target_buffer, None)
    }

    pub(crate) fn read_worker_chunk(
        &mut self,
        index: u32,
        payload: Option<&[u8]>,
        buffer: Option<DecodingResult>,
        queue: Option<(
            &crate::raster::remote_prefetch::RemoteChunkPrefetchQueue,
            usize,
        )>,
    ) -> Result<(RasterChunk, DecodingResult)> {
        if let Some(planes) = self.planes.clone() {
            if payload.is_some() {
                return Err(DggsStreamError::InvalidParameter(
                    "a planar spatial chunk requires a separate payload for each selected plane"
                        .into(),
                ));
            }
            self.read_planar_chunk(index, &planes, buffer, queue)
        } else {
            self.read_physical_chunk(index, payload, buffer)
        }
    }

    fn read_physical_chunk(
        &mut self,
        chunk_index: u32,
        provided_bytes: Option<&[u8]>,
        mut target_buffer: Option<DecodingResult>,
    ) -> Result<(RasterChunk, DecodingResult)> {
        let chunk_bounds = self.chunk_layout.get_chunk_bounds(
            self.spatial_index(chunk_index),
            self.width,
            self.height,
        );
        if let InnerDecoder::External(ref ext) = self.inner {
            let data = ext.read_chunk(chunk_index, chunk_bounds, target_buffer)?;
            return Ok((chunk_bounds, data));
        }

        // Check for sparse / unallocated chunk (e.g. in Cloud-Optimized GeoTIFFs where ocean/empty tiles have offset 0 or bytes 0)
        let is_sparse = if let Some(bytes) = provided_bytes {
            bytes.is_empty()
        } else if let Some(ref info) = self.chunk_info {
            let idx = chunk_index as usize;
            // An index past the offset/byte-count arrays means the arrays are
            // shorter than the declared chunk grid — malformed metadata, not a
            // legitimately absent chunk (which is recorded as offset/bytes 0).
            match (info.chunk_offsets.get(idx), info.chunk_bytes.get(idx)) {
                (Some(&offset), Some(&byte_count)) => offset == 0 || byte_count == 0,
                _ => {
                    return Err(DggsStreamError::InvalidMetadata(format!(
                        "chunk {chunk_index} is outside the {} entries in the TIFF offset/byte-count arrays",
                        info.chunk_offsets.len().min(info.chunk_bytes.len())
                    )));
                }
            }
        } else {
            false
        };

        if is_sparse {
            let spp = self.samples_per_pixel.max(1) as usize;
            let total_samples =
                (chunk_bounds.width as usize) * (chunk_bounds.height as usize) * spp;
            if let Some(mut buf) = target_buffer {
                match buf {
                    DecodingResult::U8(ref mut v) => {
                        v.clear();
                        let fill = self.nodata.map(|n| n as u8).unwrap_or(0);
                        v.resize(total_samples, fill);
                    }
                    DecodingResult::U16(ref mut v) => {
                        v.clear();
                        let fill = self.nodata.map(|n| n as u16).unwrap_or(0);
                        v.resize(total_samples, fill);
                    }
                    DecodingResult::U32(ref mut v) => {
                        v.clear();
                        let fill = self.nodata.map(|n| n as u32).unwrap_or(0);
                        v.resize(total_samples, fill);
                    }
                    DecodingResult::U64(ref mut v) => {
                        v.clear();
                        let fill = self.nodata.map(|n| n as u64).unwrap_or(0);
                        v.resize(total_samples, fill);
                    }
                    DecodingResult::I8(ref mut v) => {
                        v.clear();
                        let fill = self.nodata.map(|n| n as i8).unwrap_or(0);
                        v.resize(total_samples, fill);
                    }
                    DecodingResult::I16(ref mut v) => {
                        v.clear();
                        let fill = self.nodata.map(|n| n as i16).unwrap_or(0);
                        v.resize(total_samples, fill);
                    }
                    DecodingResult::I32(ref mut v) => {
                        v.clear();
                        let fill = self.nodata.map(|n| n as i32).unwrap_or(0);
                        v.resize(total_samples, fill);
                    }
                    DecodingResult::I64(ref mut v) => {
                        v.clear();
                        let fill = self.nodata.map(|n| n as i64).unwrap_or(0);
                        v.resize(total_samples, fill);
                    }
                    DecodingResult::F32(ref mut v) => {
                        v.clear();
                        let fill = self.nodata.map(|n| n as f32).unwrap_or(f32::NAN);
                        v.resize(total_samples, fill);
                    }
                    DecodingResult::F64(ref mut v) => {
                        v.clear();
                        let fill = self.nodata.unwrap_or(f64::NAN);
                        v.resize(total_samples, fill);
                    }
                    DecodingResult::F16(_) => {
                        let fill = self.nodata.map(|n| n as f32).unwrap_or(f32::NAN);
                        buf = DecodingResult::F32(vec![fill; total_samples]);
                    }
                }
                return Ok((chunk_bounds, buf));
            } else if let Some(ref info) = self.chunk_info {
                let res = match (info.sample_format, info.bits_per_sample) {
                    (SampleFormat::Uint, 8) => {
                        let fill = self.nodata.map(|n| n as u8).unwrap_or(0);
                        DecodingResult::U8(vec![fill; total_samples])
                    }
                    (SampleFormat::Uint, 16) => {
                        let fill = self.nodata.map(|n| n as u16).unwrap_or(0);
                        DecodingResult::U16(vec![fill; total_samples])
                    }
                    (SampleFormat::Uint, 32) => {
                        let fill = self.nodata.map(|n| n as u32).unwrap_or(0);
                        DecodingResult::U32(vec![fill; total_samples])
                    }
                    (SampleFormat::Uint, 64) => {
                        let fill = self.nodata.map(|n| n as u64).unwrap_or(0);
                        DecodingResult::U64(vec![fill; total_samples])
                    }
                    (SampleFormat::Int, 8) => {
                        let fill = self.nodata.map(|n| n as i8).unwrap_or(0);
                        DecodingResult::I8(vec![fill; total_samples])
                    }
                    (SampleFormat::Int, 16) => {
                        let fill = self.nodata.map(|n| n as i16).unwrap_or(0);
                        DecodingResult::I16(vec![fill; total_samples])
                    }
                    (SampleFormat::Int, 32) => {
                        let fill = self.nodata.map(|n| n as i32).unwrap_or(0);
                        DecodingResult::I32(vec![fill; total_samples])
                    }
                    (SampleFormat::Int, 64) => {
                        let fill = self.nodata.map(|n| n as i64).unwrap_or(0);
                        DecodingResult::I64(vec![fill; total_samples])
                    }
                    (SampleFormat::IEEEFP, 32) => {
                        let fill = self.nodata.map(|n| n as f32).unwrap_or(f32::NAN);
                        DecodingResult::F32(vec![fill; total_samples])
                    }
                    (SampleFormat::IEEEFP, 64) => {
                        let fill = self.nodata.unwrap_or(f64::NAN);
                        DecodingResult::F64(vec![fill; total_samples])
                    }
                    _ => {
                        let fill = self.nodata.map(|n| n as f32).unwrap_or(f32::NAN);
                        DecodingResult::F32(vec![fill; total_samples])
                    }
                };
                return Ok((chunk_bounds, res));
            } else {
                let fill = self.nodata.map(|n| n as f32).unwrap_or(f32::NAN);
                return Ok((chunk_bounds, DecodingResult::F32(vec![fill; total_samples])));
            }
        }

        // Only a payload the caller handed in may be replaced by a re-read: it is
        // a copy (e.g. a prefetched range) and the source still holds the chunk.
        let (fast_res, reread_on_failure) = if let Some(bytes) = provided_bytes {
            let res = self.fast_decode(chunk_index, bytes, target_buffer.as_mut());
            self.stage_for_generic_decoder(&res, chunk_index, bytes);
            (res, true)
        } else if let Some(info) = self.chunk_info.clone() {
            #[cfg(unix)]
            // Codecs without a fast decoder fall back to the generic decoder, which
            // reads the mapped bytes itself: copying them first would read twice.
            let local = if matches!(
                info.compression,
                CompressionMethod::None
                    | CompressionMethod::Deflate
                    | CompressionMethod::OldDeflate
                    | CompressionMethod::LZW
                    | CompressionMethod::ZSTD
            ) {
                self.take_local_file()
            } else {
                None
            };
            #[cfg(unix)]
            if let Some((file, file_len)) = local {
                let mut buf = std::mem::take(&mut self.compressed_scratch);
                let read_res =
                    read_local_payload_into(&file, file_len, chunk_index, &info, &mut buf);
                self.local_file = Some(file);
                let fast_res =
                    read_res.map(|()| self.fast_decode(chunk_index, &buf, target_buffer.as_mut()));
                if buf.capacity() <= 16 * 1024 * 1024 {
                    self.compressed_scratch = buf;
                }
                (fast_res?, false)
            } else {
                // A failed read is final. The generic decoder would only request the
                // same bytes again through a second code path.
                let payload = self.source.get_chunk_payload(chunk_index, &info)?;
                let res = self.fast_decode(chunk_index, payload.as_ref(), target_buffer.as_mut());
                self.stage_for_generic_decoder(&res, chunk_index, payload.as_ref());
                (res, false)
            }
            #[cfg(not(unix))]
            {
                // A failed read is final. The generic decoder would only request the
                // same bytes again through a second code path.
                let payload = self.source.get_chunk_payload(chunk_index, &info)?;
                let res = self.fast_decode(chunk_index, payload.as_ref(), target_buffer.as_mut());
                self.stage_for_generic_decoder(&res, chunk_index, payload.as_ref());
                (res, false)
            }
        } else {
            (
                Err(FastDecodeError::Unsupported(
                    DggsStreamError::InvalidMetadata("no chunk info".into()),
                )),
                false,
            )
        };

        match fast_res {
            Ok(None) => return Ok((chunk_bounds, target_buffer.unwrap())),
            Ok(Some(new_buf)) => return Ok((chunk_bounds, new_buf)),
            // No accelerated kernel for this layout: the generic decoder handles it.
            Err(FastDecodeError::Unsupported(_)) => {}
            Err(FastDecodeError::Failed(_)) if reread_on_failure && self.zstd_decoder.is_none() => {
            }
            // The source's own bytes do not decode to the declared layout. Report
            // that instead of masking it behind a second decode attempt.
            Err(FastDecodeError::Failed(err)) => return Err(err),
        }

        let result = if let Some(buf) = target_buffer {
            self.read_chunk_fallback_into(chunk_index, chunk_bounds, buf)
        } else {
            self.inner
                .read_chunk(chunk_index)
                .map(|data| (chunk_bounds, data))
        };
        if let Some(overlay) = &self.remote_overlay {
            overlay.clear();
        }
        let (bounds, mut samples) = result?;
        if self.chunk_info.as_ref().is_some_and(|info| {
            info.compression == CompressionMethod::ModernJPEG
                && info.photometric == PhotometricInterpretation::YCbCr
        }) {
            jpeg::to_rgb(&mut samples)?;
        }
        Ok((bounds, samples))
    }

    /// When the accelerated path turns down a remote chunk's layout, hand its bytes to the
    /// generic decoder's reader so it decodes them instead of downloading the chunk again.
    /// Bytes that failed to decode are not staged: a caller-supplied copy is then re-read
    /// from the source, which is the point of that retry.
    /// The decoder's own descriptor for the mapped file, opened on first use. It is
    /// refused unless the path still names the file that was mapped.
    #[cfg(unix)]
    fn take_local_file(&mut self) -> Option<(File, u64)> {
        let identity = self.local_identity?;
        if let Some(file) = self.local_file.take() {
            return Some((file, identity.len));
        }
        if self.local_file_unavailable {
            return None;
        }
        let file = File::open(&self.local_path)
            .ok()
            .filter(|file| LocalIdentity::of(file).is_ok_and(|now| now == identity));
        self.local_file_unavailable = file.is_none();
        file.map(|file| (file, identity.len))
    }

    fn stage_for_generic_decoder(
        &self,
        fast_res: &std::result::Result<Option<DecodingResult>, FastDecodeError>,
        chunk_index: u32,
        bytes: &[u8],
    ) {
        let (Some(overlay), Err(FastDecodeError::Unsupported(_))) =
            (&self.remote_overlay, fast_res)
        else {
            return;
        };
        let offset = self
            .chunk_info
            .as_ref()
            .and_then(|info| info.chunk_offsets.get(chunk_index as usize));
        if let Some(&offset) = offset {
            overlay.stage(offset, bytes);
        }
    }

    fn read_chunk_fallback_into(
        &mut self,
        chunk_index: u32,
        chunk_bounds: RasterChunk,
        mut buffer: DecodingResult,
    ) -> Result<(RasterChunk, DecodingResult)> {
        let data_dims = self.inner.chunk_data_dimensions(chunk_index);
        if self
            .inner
            .read_chunk_to_buffer(&mut buffer, chunk_index, data_dims.0 as usize)
            .is_ok()
        {
            Ok((chunk_bounds, buffer))
        } else {
            let data = self.inner.read_chunk(chunk_index)?;
            Ok((chunk_bounds, data))
        }
    }

    #[inline]
    fn decode_chunk_bytes_into(
        libdeflater: Option<&mut libdeflater::Decompressor>,
        lzw_decoder: Option<&mut weezl::decode::Decoder>,
        zstd_decoder: Option<&mut zstd::bulk::Decompressor<'static>>,
        compression: CompressionMethod,
        compressed: &[u8],
        out: &mut [u8],
    ) -> std::result::Result<(), FastDecodeError> {
        let unsupported =
            |why: &str| FastDecodeError::Unsupported(DggsStreamError::InvalidMetadata(why.into()));
        let failed = |why: String| FastDecodeError::Failed(DggsStreamError::InvalidMetadata(why));
        match compression {
            CompressionMethod::None => {
                // Uncompressed: the payload is the samples themselves. A strip or
                // tile shorter than its declared layout is malformed.
                let raw = compressed.get(..out.len()).ok_or_else(|| {
                    failed("uncompressed chunk shorter than its declared layout".into())
                })?;
                out.copy_from_slice(raw);
            }
            CompressionMethod::Deflate | CompressionMethod::OldDeflate => {
                let decompressor = libdeflater.ok_or_else(|| unsupported("no decompressor"))?;
                // zlib_decompress/deflate_decompress return the number of bytes
                // written; a chunk that decompresses short leaves stale bytes in
                // the buffer tail, so the output must exactly fill `out`.
                let decompressed = match decompressor.zlib_decompress(compressed, out) {
                    Ok(n) => n,
                    Err(zlib_err) => match decompressor.deflate_decompress(compressed, out) {
                        Ok(n) => n,
                        // The stream inflates past the declared layout (e.g. a padded
                        // final strip). libdeflate cannot stop early; the generic
                        // decoder reads just the bytes it needs.
                        Err(raw_err)
                            if zlib_err == libdeflater::DecompressionError::InsufficientSpace
                                || raw_err
                                    == libdeflater::DecompressionError::InsufficientSpace =>
                        {
                            return Err(unsupported(
                                "deflate chunk inflates past its declared layout",
                            ));
                        }
                        Err(_) => return Err(failed("decompress failed".into())),
                    },
                };
                if decompressed != out.len() {
                    return Err(failed(
                        "deflate chunk did not fill its declared layout".into(),
                    ));
                }
            }
            CompressionMethod::LZW => {
                let lzw = lzw_decoder.ok_or_else(|| unsupported("no lzw decompressor"))?;
                lzw.reset();
                let mut inp = compressed;
                let mut target_out = out;
                while !inp.is_empty() && !target_out.is_empty() {
                    let res = lzw.decode_bytes(inp, target_out);
                    inp = &inp[res.consumed_in..];
                    target_out = &mut target_out[res.consumed_out..];
                    match res.status {
                        Ok(weezl::LzwStatus::Done) | Ok(weezl::LzwStatus::NoProgress) => break,
                        Ok(weezl::LzwStatus::Ok) => {
                            if res.consumed_in == 0 && res.consumed_out == 0 {
                                break;
                            }
                        }
                        Err(e) => {
                            return Err(failed(format!("lzw error: {:?}", e)));
                        }
                    }
                }
                if !target_out.is_empty() {
                    return Err(failed("lzw chunk did not fill buffer".into()));
                }
            }
            CompressionMethod::ZSTD => {
                let decoder = zstd_decoder.ok_or_else(|| unsupported("no ZSTD decompressor"))?;
                let written = decoder
                    .decompress_to_buffer(compressed, out)
                    .map_err(|err| failed(format!("ZSTD chunk decompression failed: {err}")))?;
                if written != out.len() {
                    return Err(failed(format!(
                        "ZSTD chunk did not fill its declared layout (expected {} bytes, got {written})",
                        out.len()
                    )));
                }
            }
            _ => return Err(unsupported("unsupported fast compression")),
        }
        Ok(())
    }

    /// Attempt accelerated chunk decompression for Deflate, LZW, or ZSTD.
    /// If target_buffer is provided and of matching type, it will be populated in-place.
    /// Returns Ok(None) if target_buffer was populated in-place.
    /// Returns Ok(Some(new_result)) if a new DecodingResult was created.
    /// Returns Err(_) if the layout is unsupported or the payload fails to decode.
    fn decompress_chunk_fast(
        &mut self,
        chunk_index: u32,
        target_buffer: Option<&mut DecodingResult>,
    ) -> Result<Option<DecodingResult>> {
        let info = self
            .chunk_info
            .as_ref()
            .ok_or_else(|| DggsStreamError::InvalidMetadata("no chunk info".into()))?;

        let payload = self.source.get_chunk_payload(chunk_index, info)?;
        self.decompress_chunk_fast_bytes(chunk_index, payload.as_ref(), target_buffer)
    }

    /// Attempt accelerated chunk decompression for Deflate, LZW, or ZSTD
    /// directly from a compressed byte slice (works for both local mmap slices and remote prefetched payloads).
    pub fn decompress_chunk_fast_bytes(
        &mut self,
        chunk_index: u32,
        compressed_slice: &[u8],
        target_buffer: Option<&mut DecodingResult>,
    ) -> Result<Option<DecodingResult>> {
        self.fast_decode(chunk_index, compressed_slice, target_buffer)
            .map_err(FastDecodeError::into_inner)
    }

    /// [`Self::decompress_chunk_fast_bytes`], telling a layout the accelerated
    /// kernels do not cover apart from a payload that fails to decode.
    fn fast_decode(
        &mut self,
        chunk_index: u32,
        compressed_slice: &[u8],
        target_buffer: Option<&mut DecodingResult>,
    ) -> std::result::Result<Option<DecodingResult>, FastDecodeError> {
        let unsupported =
            |why: &str| FastDecodeError::Unsupported(DggsStreamError::InvalidMetadata(why.into()));
        let info = self
            .chunk_info
            .as_ref()
            .ok_or_else(|| unsupported("no chunk info"))?;

        let (chunk_w, chunk_h) = info.chunk_dimensions;
        let bounds = self.chunk_layout.get_chunk_bounds(
            self.spatial_index(chunk_index),
            self.width,
            self.height,
        );
        let data_w = bounds.width as usize;
        let data_h = bounds.height as usize;
        let spp = (self.samples_per_pixel.max(1)) as usize;
        let byte_len = (info.bits_per_sample as usize / 8).max(1);

        let raw_chunk_bytes = match info.chunk_type {
            ChunkType::Tile => (chunk_w as usize) * (chunk_h as usize) * spp * byte_len,
            ChunkType::Strip => (chunk_w as usize) * data_h * spp * byte_len,
        };

        let total_samples = data_w * data_h * spp;
        let tile_w = chunk_w as usize;

        #[cfg(target_endian = "little")]
        let is_native_endian = info.byte_order == TiffByteOrder::LittleEndian;
        #[cfg(not(target_endian = "little"))]
        let is_native_endian = info.byte_order == TiffByteOrder::BigEndian;

        // Decoding straight into the sample buffer needs the stored chunk to hold
        // exactly the samples wanted. A tile is always stored whole, so one
        // clipped by the right or bottom image edge goes through the scratch
        // buffer, which drops the padding.
        let stored_h = match info.chunk_type {
            ChunkType::Tile => chunk_h as usize,
            ChunkType::Strip => data_h,
        };
        let can_direct_decode = tile_w == data_w
            && stored_h == data_h
            && info.predictor == Predictor::None
            && is_native_endian
            && info.photometric != PhotometricInterpretation::WhiteIsZero;

        if can_direct_decode {
            macro_rules! direct_decode {
                ($variant:ident, $type:ty, $default:expr) => {{
                    let byte_len = total_samples * std::mem::size_of::<$type>();
                    match target_buffer {
                        Some(DecodingResult::$variant(ref mut v)) => {
                            v.resize(total_samples, $default);
                            // SAFETY: `v` holds exactly `total_samples` elements of `$type`
                            // (a primitive number), so its buffer spans `byte_len` bytes;
                            // `u8` needs no alignment, every byte pattern is a valid
                            // `$type`, and `v` is not otherwise used while `b` lives.
                            let b = unsafe {
                                std::slice::from_raw_parts_mut(v.as_mut_ptr() as *mut u8, byte_len)
                            };
                            Self::decode_chunk_bytes_into(
                                self.libdeflater.as_mut(),
                                self.lzw_decoder.as_mut(),
                                self.zstd_decoder.as_mut(),
                                info.compression,
                                compressed_slice,
                                b,
                            )?;
                            return Ok(None);
                        }
                        _ => {
                            let mut v = vec![$default; total_samples];
                            // SAFETY: `v` holds exactly `total_samples` elements of `$type`
                            // (a primitive number), so its buffer spans `byte_len` bytes;
                            // `u8` needs no alignment, every byte pattern is a valid
                            // `$type`, and `v` is not otherwise used while `b` lives.
                            let b = unsafe {
                                std::slice::from_raw_parts_mut(v.as_mut_ptr() as *mut u8, byte_len)
                            };
                            Self::decode_chunk_bytes_into(
                                self.libdeflater.as_mut(),
                                self.lzw_decoder.as_mut(),
                                self.zstd_decoder.as_mut(),
                                info.compression,
                                compressed_slice,
                                b,
                            )?;
                            return Ok(Some(DecodingResult::$variant(v)));
                        }
                    }
                }};
            }

            match (info.sample_format, info.bits_per_sample) {
                (SampleFormat::Int, 16) => direct_decode!(I16, i16, 0),
                (SampleFormat::Uint, 16) => direct_decode!(U16, u16, 0),
                (SampleFormat::IEEEFP, 32) => direct_decode!(F32, f32, 0.0),
                (SampleFormat::Uint, 8) => direct_decode!(U8, u8, 0),
                (SampleFormat::Uint, 32) => direct_decode!(U32, u32, 0),
                (SampleFormat::Int, 32) => direct_decode!(I32, i32, 0),
                _ => {}
            }
        }

        if self.decomp_scratch.len() < raw_chunk_bytes {
            self.decomp_scratch.resize(raw_chunk_bytes, 0);
        }

        let decomp_slice = &mut self.decomp_scratch[..raw_chunk_bytes];
        Self::decode_chunk_bytes_into(
            self.libdeflater.as_mut(),
            self.lzw_decoder.as_mut(),
            self.zstd_decoder.as_mut(),
            info.compression,
            compressed_slice,
            decomp_slice,
        )?;

        let encoding = ChunkEncoding {
            tile_w,
            data_w,
            data_h,
            spp,
            byte_order: info.byte_order,
            predictor: info.predictor,
            photometric: info.photometric,
        };
        // Unpack errors for supported float predictors indicate that the
        // decoded bytes do not match the declared layout.
        let float_predictor_supported = matches!(
            info.predictor,
            Predictor::None | Predictor::Horizontal | Predictor::FloatingPoint
        );
        let float_err = |e: DggsStreamError| {
            if float_predictor_supported {
                FastDecodeError::Failed(e)
            } else {
                FastDecodeError::Unsupported(e)
            }
        };
        macro_rules! unpack_int_branch {
            ($variant:ident, $t:ty) => {
                match target_buffer {
                    Some(DecodingResult::$variant(ref mut v)) => {
                        v.resize(total_samples, 0);
                        unpack_integer_samples(decomp_slice, &mut v[..total_samples], encoding)
                            .map_err(FastDecodeError::Failed)?;
                        Ok(None)
                    }
                    _ => {
                        let mut v = vec![0 as $t; total_samples];
                        unpack_integer_samples(decomp_slice, &mut v, encoding)
                            .map_err(FastDecodeError::Failed)?;
                        Ok(Some(DecodingResult::$variant(v)))
                    }
                }
            };
        }

        match (info.sample_format, info.bits_per_sample) {
            (SampleFormat::Uint, 8) => unpack_int_branch!(U8, u8),
            (SampleFormat::Uint, 16) => unpack_int_branch!(U16, u16),
            (SampleFormat::Uint, 32) => unpack_int_branch!(U32, u32),
            (SampleFormat::Uint, 64) => unpack_int_branch!(U64, u64),
            (SampleFormat::Int, 8) => unpack_int_branch!(I8, i8),
            (SampleFormat::Int, 16) => unpack_int_branch!(I16, i16),
            (SampleFormat::Int, 32) => unpack_int_branch!(I32, i32),
            (SampleFormat::Int, 64) => unpack_int_branch!(I64, i64),
            (SampleFormat::IEEEFP, 32) => match target_buffer {
                Some(DecodingResult::F32(ref mut v)) => {
                    v.resize(total_samples, 0.0);
                    unpack_f32(decomp_slice, &mut v[..total_samples], encoding)
                        .map_err(float_err)?;
                    Ok(None)
                }
                _ => {
                    let mut v = vec![0.0f32; total_samples];
                    unpack_f32(decomp_slice, &mut v, encoding).map_err(float_err)?;
                    Ok(Some(DecodingResult::F32(v)))
                }
            },
            (SampleFormat::IEEEFP, 64) => match target_buffer {
                Some(DecodingResult::F64(ref mut v)) => {
                    v.resize(total_samples, 0.0);
                    unpack_f64(decomp_slice, &mut v[..total_samples], encoding)
                        .map_err(float_err)?;
                    Ok(None)
                }
                _ => {
                    let mut v = vec![0.0f64; total_samples];
                    unpack_f64(decomp_slice, &mut v, encoding).map_err(float_err)?;
                    Ok(Some(DecodingResult::F64(v)))
                }
            },
            _ => Err(unsupported("unsupported format")),
        }
    }

    /// Backward-compatible alias for decompress_chunk_fast
    #[inline]
    pub fn decompress_chunk_simd(
        &mut self,
        chunk_index: u32,
        target_buffer: Option<&mut DecodingResult>,
    ) -> Result<Option<DecodingResult>> {
        self.decompress_chunk_fast(chunk_index, target_buffer)
    }
}

// Per-thread instrumentation for tests of decoder lifetime; parallel scans and
// unrelated tests cannot change the current thread's count.
#[cfg(test)]
std::thread_local! {
    pub(crate) static DECODER_OPENS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl GeoTiffStreamReader {
    /// The NoData marker of this raster's samples, `custom` taking the place of the file's
    /// own, rounded as its samples are.
    pub(crate) fn nodata_marker(&self, custom: Option<f64>) -> Option<f64> {
        let nodata = custom.or(self.metadata.nodata)?;
        Some(match self.sample_format_and_bits() {
            Some((SampleFormat::IEEEFP, 16)) => round_to_f16(nodata),
            _ => nodata,
        })
    }

    /// Sample format and bits per sample, if known from TIFF tags or an external source.
    pub fn sample_format_and_bits(&self) -> Option<(SampleFormat, u8)> {
        if let Some(info) = self.chunk_info.as_deref() {
            return Some((info.sample_format, info.bits_per_sample));
        }
        if let RasterSource::External(ref ext) = self.source {
            return Some((ext.sample_format(), ext.bits_per_sample()));
        }
        None
    }

    /// Expected decoded size of one full chunk. Without parsed chunk info the
    /// sample width is unknown, so assume the widest (8 bytes).
    pub fn decoded_chunk_bytes(&self) -> usize {
        let bytes_per_sample =
            self.sample_format_and_bits()
                .map_or(8, |(sample_format, bits_per_sample)| {
                    // Workers queue half-precision samples as f32 after widening.
                    if (sample_format, bits_per_sample) == (SampleFormat::IEEEFP, 16) {
                        size_of::<f32>()
                    } else {
                        usize::from(bits_per_sample).div_ceil(8).max(1)
                    }
                });
        let bands = usize::from(self.metadata.samples_per_pixel.max(1));
        // A planar worker holds one decoded plane alongside the interleaved result.
        let buffers = bands + usize::from(self.is_planar() && bands > 1);
        (self.chunk_layout.chunk_width as usize)
            .saturating_mul(self.chunk_layout.chunk_height as usize)
            .saturating_mul(buffers)
            .saturating_mul(bytes_per_sample)
    }

    /// Unallocated TIFF chunks contain no observations, regardless of nodata overrides.
    pub fn is_sparse_chunk(&self, chunk_index: u32) -> bool {
        self.physical_chunks_present(chunk_index) == 0
    }

    /// Backward-compatible accessor for memory-mapped buffer if the source is local
    pub fn mmap(&self) -> Option<&Arc<Mmap>> {
        match &self.source {
            RasterSource::Local(mmap) => Some(mmap),
            RasterSource::Remote(_) | RasterSource::External(_) => None,
        }
    }

    /// Check if this reader streams from a remote HTTP / HTTPS / S3 source
    pub fn is_remote(&self) -> bool {
        match &self.source {
            RasterSource::Remote(_) => true,
            RasterSource::External(ext) => ext.is_remote(),
            RasterSource::Local(_) => false,
        }
    }

    /// Return reference to remote source if remote
    pub fn remote_source(&self) -> Option<&Arc<RemoteHttpSource>> {
        match &self.source {
            RasterSource::Remote(r) => Some(r),
            RasterSource::Local(_) | RasterSource::External(_) => None,
        }
    }

    /// Read chunk byte payload for a specific chunk index (zero-copy borrowed slice for local mmap, fetched bytes for remote)
    pub fn get_chunk_payload(&self, chunk_index: u32) -> Result<ChunkPayload<'_>> {
        let info = self
            .chunk_info
            .as_ref()
            .ok_or_else(|| DggsStreamError::InvalidMetadata("no chunk info".into()))?;
        self.source.get_chunk_payload(chunk_index, info)
    }

    /// Extract common GeoTIFF metadata and chunk layout from an initialized Decoder
    fn parse_metadata_and_layout<R: std::io::Read + Seek>(
        decoder: &mut Decoder<R>,
        base: Option<&GeoTiffMetadata>,
    ) -> Result<(GeoTiffMetadata, ChunkLayout, Option<Arc<TiffChunkInfo>>)> {
        let (width, height) = decoder.dimensions()?;
        let (geotransform, nodata, epsg, proj_string) = if let Some(base) = base {
            let mut gt = base.geotransform;
            let sx = f64::from(base.width) / f64::from(width);
            let sy = f64::from(base.height) / f64::from(height);
            gt.a *= sx;
            gt.d *= sx;
            gt.b *= sy;
            gt.e *= sy;
            (
                gt,
                extract_nodata(decoder).or(base.nodata),
                base.epsg,
                base.proj_string.clone(),
            )
        } else {
            let (epsg, proj_string) = extract_crs(decoder);
            (
                extract_geotransform(decoder)?,
                extract_nodata(decoder),
                epsg,
                proj_string,
            )
        };
        let samples_per_pixel = decoder
            .get_tag_u32(Tag::SamplesPerPixel)
            .or_else(|_| decoder.get_tag_u32(Tag::Unknown(277)))
            .map(|v| v as u16)
            .unwrap_or(1);
        let planes = match decoder.get_tag_u32(Tag::PlanarConfiguration).unwrap_or(1) {
            1 => None,
            2 => Some((0..samples_per_pixel).collect::<Arc<[_]>>()),
            n => {
                return Err(DggsStreamError::InvalidMetadata(format!(
                    "unknown PlanarConfiguration {n}"
                )))
            }
        };
        let mut band_scaling = extract_band_scaling(decoder, samples_per_pixel)?;
        if let Some(base) = base.filter(|_| band_scaling.is_empty()) {
            band_scaling.clone_from(&base.band_scaling);
        }
        let alpha_sample = extract_alpha_sample(decoder, samples_per_pixel);

        let (chunk_w, chunk_h) = decoder.chunk_dimensions();
        if chunk_w == 0 || chunk_h == 0 {
            return Err(DggsStreamError::InvalidMetadata(format!(
                "TIFF declares a zero-sized chunk ({chunk_w}x{chunk_h})"
            )));
        }
        let chunks_across = width.div_ceil(chunk_w);
        let chunks_down = height.div_ceil(chunk_h);
        let total_chunks = chunks_across.checked_mul(chunks_down).ok_or_else(|| {
            DggsStreamError::InvalidMetadata(format!(
                "TIFF chunk grid {chunks_across}x{chunks_down} exceeds u32 chunk count"
            ))
        })?;

        let chunk_layout = ChunkLayout {
            chunk_width: chunk_w,
            chunk_height: chunk_h,
            chunks_across,
            chunks_down,
            total_chunks,
        };

        let metadata = GeoTiffMetadata {
            width,
            height,
            geotransform,
            nodata,
            epsg,
            proj_string,
            samples_per_pixel,
            band_scaling,
            alpha_sample,
            planes,
            internal_mask: if base.is_none() {
                InternalMask::find(decoder, width, height)?
            } else {
                None
            },
        };

        let compression = match decoder.get_tag_u32(Tag::Compression) {
            // Keep unrecognized codes as `Unknown` so they are never read as raw samples.
            Ok(v) => CompressionMethod::from_u16_exhaustive(v as u16),
            Err(_) => CompressionMethod::None,
        };

        let predictor = match decoder.get_tag_u32(Tag::Predictor) {
            // An unrecognized predictor means the decoder would silently
            // interpret delta-encoded samples as literal values.
            Ok(v) => Predictor::from_u16(v as u16).ok_or_else(|| {
                DggsStreamError::InvalidMetadata(format!("unrecognized Predictor tag value {v}"))
            })?,
            Err(_) => Predictor::None,
        };

        let chunk_type = decoder.get_chunk_type();

        let bits_per_sample = decoder
            .get_tag_u32(Tag::BitsPerSample)
            .or_else(|_| {
                decoder
                    .get_tag_u16_vec(Tag::BitsPerSample)
                    .map(|v| v.first().copied().unwrap_or(8) as u32)
            })
            .unwrap_or(8) as u8;

        let sample_format = match decoder.get_tag_u32(Tag::SampleFormat).or_else(|_| {
            decoder
                .get_tag_u16_vec(Tag::SampleFormat)
                .map(|v| v.first().copied().unwrap_or(1) as u32)
        }) {
            Ok(v) => SampleFormat::from_u16(v as u16).ok_or_else(|| {
                DggsStreamError::InvalidMetadata(format!("unrecognized SampleFormat tag value {v}"))
            })?,
            Err(_) => SampleFormat::Uint,
        };

        let photometric = match decoder.get_tag_u32(Tag::PhotometricInterpretation) {
            // Coercing an unrecognized photometric to BlackIsZero inverts the
            // WhiteIsZero/BlackIsZero decision and reads color-modeled data
            // (YCbCr, palette indices) as literal samples.
            Ok(v) => PhotometricInterpretation::from_u16(v as u16).ok_or_else(|| {
                DggsStreamError::InvalidMetadata(format!(
                    "unrecognized PhotometricInterpretation tag value {v}"
                ))
            })?,
            Err(_) => PhotometricInterpretation::BlackIsZero,
        };

        let jpeg_ycbcr = compression == CompressionMethod::ModernJPEG
            && photometric == PhotometricInterpretation::YCbCr;
        if jpeg_ycbcr {
            if bits_per_sample != 8
                || sample_format != SampleFormat::Uint
                || samples_per_pixel != 3
                || metadata.planes.is_some()
            {
                return Err(DggsStreamError::InvalidMetadata(
                    "JPEG/YCbCr requires three interleaved unsigned 8-bit samples".into(),
                ));
            }
            jpeg::validate_color_tags(decoder)?;
        }
        let byte_order = if format!("{:?}", decoder.byte_order()).contains("BigEndian") {
            TiffByteOrder::BigEndian
        } else {
            TiffByteOrder::LittleEndian
        };

        let (offsets, bytes) = match chunk_type {
            ChunkType::Tile => {
                let offs = decoder
                    .find_tag_unsigned_vec::<u64>(Tag::TileOffsets)
                    .ok()
                    .flatten();
                let bts = decoder
                    .find_tag_unsigned_vec::<u64>(Tag::TileByteCounts)
                    .ok()
                    .flatten();
                (offs, bts)
            }
            ChunkType::Strip => {
                let offs = decoder
                    .find_tag_unsigned_vec::<u64>(Tag::StripOffsets)
                    .ok()
                    .flatten();
                let bts = decoder
                    .find_tag_unsigned_vec::<u64>(Tag::StripByteCounts)
                    .ok()
                    .flatten();
                (offs, bts)
            }
        };

        let chunk_info = match (offsets, bytes) {
            (Some(offs), Some(bts)) if offs.len() == bts.len() => {
                // A short array would make every chunk past its end silently
                // read as sparse (nodata fill) instead of surfacing the
                // malformation.
                let physical_chunks = total_chunks
                    .checked_mul(metadata.planes.as_ref().map_or(1, |p| p.len() as u32))
                    .ok_or_else(|| {
                        DggsStreamError::InvalidMetadata(
                            "TIFF plane chunk count exceeds u32".into(),
                        )
                    })?;
                if offs.len() < physical_chunks as usize {
                    return Err(DggsStreamError::InvalidMetadata(format!(
                        "TIFF offset/byte-count arrays hold {} entries but the image grid declares {physical_chunks} chunks",
                        offs.len()
                    )));
                }
                Some(Arc::new(TiffChunkInfo {
                    compression,
                    predictor,
                    chunk_type,
                    chunk_offsets: offs.into(),
                    chunk_bytes: bts.into(),
                    chunk_dimensions: (chunk_w, chunk_h),
                    bits_per_sample,
                    sample_format,
                    byte_order,
                    photometric,
                }))
            }
            _ if jpeg_ycbcr => {
                return Err(DggsStreamError::InvalidMetadata(
                    "JPEG/YCbCr requires matching chunk offset and byte-count tables".into(),
                ))
            }
            _ if metadata.planes.is_some() => {
                return Err(DggsStreamError::InvalidMetadata(
                    "planar TIFF requires matching chunk offset and byte-count tables".into(),
                ))
            }
            _ => None,
        };

        Ok((metadata, chunk_layout, chunk_info))
    }

    /// Open and decode metadata for a local file (via mmap) or a remote URL (via HTTP Range)
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self> {
        Self::open_with_remote_source_factory(path, None)
    }

    /// The factory this file was opened through, if any.
    pub fn remote_source_factory(&self) -> Option<&RemoteSourceFactory> {
        self.remote_source_factory.as_ref()
    }

    /// Open a raster source, using remote_source_factory to obtain the byte
    /// source when set (e.g. a host file system); otherwise remote URLs use
    /// the built-in HTTP range client and local paths use mmap.
    pub fn open_with_remote_source_factory<P: AsRef<Path>>(
        path: P,
        remote_source_factory: Option<&RemoteSourceFactory>,
    ) -> Result<Self> {
        let path_buf = path.as_ref().to_path_buf();
        let path_str = path_buf.to_string_lossy();

        if let Some(factory) = remote_source_factory {
            let remote = factory.open(&path_str)?;
            let reader = HttpRangeReader::new(Arc::clone(&remote));
            let mut decoder = Decoder::new(reader)?;
            let (metadata, chunk_layout, chunk_info) =
                Self::parse_metadata_and_layout(&mut decoder, None)?;

            return Ok(Self {
                file_path: path_buf,
                source: RasterSource::Remote(remote),
                local_identity: None,
                remote_source_factory: Some(factory.clone()),
                image_index: 0,
                metadata,
                chunk_layout,
                chunk_info,
            });
        }

        if is_remote_url(&path_str) {
            let remote = Arc::new(RemoteHttpSource::open(&path_str)?);
            let reader = HttpRangeReader::new(Arc::clone(&remote));
            let mut decoder = Decoder::new(reader)?;
            let (metadata, chunk_layout, chunk_info) =
                Self::parse_metadata_and_layout(&mut decoder, None)?;

            return Ok(Self {
                file_path: path_buf,
                source: RasterSource::Remote(remote),
                local_identity: None,
                remote_source_factory: None,
                image_index: 0,
                metadata,
                chunk_layout,
                chunk_info,
            });
        }

        let file = File::open(&path_buf)?;
        // SAFETY: the map is read-only, and GeoTIFFs are treated as immutable inputs.
        // If another process truncates or rewrites the file while it is mapped,
        // reads may fault or see torn data. That is the standard `mmap` caveat,
        // accepted here for zero-copy reads.
        let mmap = unsafe { Mmap::map(&file)? };
        let mmap_arc = Arc::new(mmap);
        #[cfg(unix)]
        let local_identity = LocalIdentity::of(&file).ok();
        #[cfg(not(unix))]
        let local_identity = None;

        let cursor = Cursor::new(&mmap_arc[..]);
        let mut decoder = Decoder::new(cursor)?;
        let (metadata, chunk_layout, chunk_info) =
            Self::parse_metadata_and_layout(&mut decoder, None)?;

        Ok(Self {
            file_path: path_buf,
            source: RasterSource::Local(mmap_arc),
            local_identity,
            remote_source_factory: None,
            image_index: 0,
            metadata,
            chunk_layout,
            chunk_info,
        })
    }

    /// Construct a streaming reader backed by an external chunk source (e.g. a Zarr array).
    pub fn from_external(
        label: PathBuf,
        metadata: GeoTiffMetadata,
        chunk_layout: ChunkLayout,
        backend: Arc<dyn ExternalChunkSource>,
    ) -> Self {
        Self {
            file_path: label,
            source: RasterSource::External(backend),
            local_identity: None,
            remote_source_factory: None,
            image_index: 0,
            metadata,
            chunk_layout,
            chunk_info: None,
        }
    }

    /// Create a persistent ChunkDecoder that reuses the TIFF decoder for multiple chunk reads.
    /// The decoder parses the IFD once and then seeks directly to tile data on each read_chunk call.
    pub fn open_decoder(&self) -> Result<ChunkDecoder<'_>> {
        #[cfg(test)]
        DECODER_OPENS.set(DECODER_OPENS.get() + 1);
        let remote_overlay = Arc::new(ReadOverlay::default());
        let inner = match &self.source {
            RasterSource::Local(mmap) => {
                let cursor = Cursor::new(&mmap[..]);
                let mut decoder = Decoder::new(cursor)?;
                if self.image_index != 0 {
                    decoder.seek_to_image(self.image_index)?;
                }
                InnerDecoder::Local(decoder)
            }
            RasterSource::Remote(remote) => {
                let reader =
                    HttpRangeReader::with_overlay(Arc::clone(remote), Arc::clone(&remote_overlay));
                let mut decoder = Decoder::new(reader)?;
                if self.image_index != 0 {
                    decoder.seek_to_image(self.image_index)?;
                }
                InnerDecoder::Remote(decoder)
            }
            RasterSource::External(ext) => InnerDecoder::External(Arc::clone(ext)),
        };
        let remote_overlay =
            matches!(self.source, RasterSource::Remote(_)).then_some(remote_overlay);

        let libdeflater = if self.chunk_info.as_ref().is_some_and(|info| {
            matches!(
                info.compression,
                CompressionMethod::Deflate | CompressionMethod::OldDeflate
            )
        }) {
            Some(libdeflater::Decompressor::new())
        } else {
            None
        };

        let lzw_decoder = if self
            .chunk_info
            .as_ref()
            .is_some_and(|info| matches!(info.compression, CompressionMethod::LZW))
        {
            Some(weezl::decode::Decoder::with_tiff_size_switch(
                weezl::BitOrder::Msb,
                8,
            ))
        } else {
            None
        };

        let zstd_decoder = self
            .chunk_info
            .as_ref()
            .is_some_and(|info| info.compression == CompressionMethod::ZSTD)
            .then(zstd::bulk::Decompressor::new)
            .transpose()
            .map_err(|err| {
                DggsStreamError::InvalidMetadata(format!(
                    "could not initialize ZSTD decoder: {err}"
                ))
            })?;

        let source = match &self.source {
            RasterSource::Local(mmap) => DecoderSource::Local(&mmap[..]),
            RasterSource::Remote(remote) => DecoderSource::Remote(Arc::clone(remote)),
            RasterSource::External(_) => DecoderSource::External,
        };
        Ok(ChunkDecoder {
            inner,
            chunk_layout: self.chunk_layout,
            width: self.metadata.width,
            height: self.metadata.height,
            planes: self.metadata.planes.clone(),
            samples_per_pixel: if self.is_planar() {
                1
            } else {
                self.metadata.samples_per_pixel
            },
            nodata: self.nodata_marker(None),
            chunk_info: self.chunk_info.clone(),
            source,
            local_identity: self.local_identity,
            local_path: self.file_path.clone(),
            local_file: None,
            local_file_unavailable: false,
            compressed_scratch: Vec::new(),
            libdeflater,
            lzw_decoder,
            zstd_decoder,
            decomp_scratch: Vec::new(),
            remote_overlay,
        })
    }

    /// Read and decode a single chunk on-demand directly from memory-mapped pages or remote stream.
    /// NOTE: This creates a fresh decoder per call. For sequential reads, prefer open_decoder().
    pub fn read_chunk(&self, chunk_index: u32) -> Result<(RasterChunk, DecodingResult)> {
        let mut decoder = self.open_decoder()?;
        decoder.read_chunk(chunk_index)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn deflate_compress(src: &[u8]) -> Vec<u8> {
        let mut compressor = libdeflater::Compressor::new(libdeflater::CompressionLvl::default());
        let mut out = vec![0u8; compressor.deflate_compress_bound(src.len())];
        let n = compressor.deflate_compress(src, &mut out).unwrap();
        out.truncate(n);
        out
    }

    // Regression: a deflate chunk decompressing short used to be accepted,
    // leaving stale bytes from the previous chunk in the buffer tail.
    #[test]
    fn deflate_short_fill_is_rejected() {
        let compressed = deflate_compress(&[1, 2, 3, 4]);
        let mut decompressor = libdeflater::Decompressor::new();
        let mut out = [0xAAu8; 16];
        assert!(ChunkDecoder::decode_chunk_bytes_into(
            Some(&mut decompressor),
            None,
            None,
            CompressionMethod::Deflate,
            &compressed,
            &mut out,
        )
        .is_err());
    }

    #[test]
    fn deflate_exact_fill_is_accepted() {
        let payload = [9u8; 16];
        let compressed = deflate_compress(&payload);
        let mut decompressor = libdeflater::Decompressor::new();
        let mut out = [0u8; 16];
        ChunkDecoder::decode_chunk_bytes_into(
            Some(&mut decompressor),
            None,
            None,
            CompressionMethod::Deflate,
            &compressed,
            &mut out,
        )
        .expect("exact-fill deflate chunk decodes");
        assert_eq!(out, payload);
    }

    /// Encode a minimal single-band GeoTIFF, applying `overrides` to the IFD
    /// tags between the encoder defaults and `write_data`.
    fn encode_gray_geotiff(
        width: u32,
        height: u32,
        compression: tiff::encoder::Compression,
        overrides: &[(Tag, u16)],
    ) -> tempfile::NamedTempFile {
        use tiff::encoder::{colortype::Gray8, TiffEncoder};

        let tmp = tempfile::NamedTempFile::new().unwrap();
        let file = File::create(tmp.path()).unwrap();
        let mut encoder = TiffEncoder::new(std::io::BufWriter::new(file))
            .unwrap()
            .with_compression(compression);
        let mut image = encoder.new_image::<Gray8>(width, height).unwrap();
        image
            .encoder()
            .write_tag(Tag::ModelPixelScaleTag, &[100.0f64, 100.0, 0.0][..])
            .unwrap();
        image
            .encoder()
            .write_tag(
                Tag::ModelTiepointTag,
                &[0.0, 0.0, 0.0, -122.45, 37.80, 0.0][..],
            )
            .unwrap();
        for &(tag, value) in overrides {
            image.encoder().write_tag(tag, value).unwrap();
        }
        image
            .write_data(&vec![7u8; (width * height) as usize])
            .unwrap();
        tmp
    }

    #[test]
    fn short_offset_arrays_error_instead_of_sparse_fill() {
        // Packbits forces rows_per_strip = 1, giving one strip per row.
        let tmp = encode_gray_geotiff(32, 32, tiff::encoder::Compression::Packbits, &[]);
        let reader = GeoTiffStreamReader::open(tmp.path()).unwrap();
        let mut decoder = reader.open_decoder().unwrap();
        let info = decoder.chunk_info.clone().unwrap();
        assert!(info.chunk_offsets.len() > 1);

        // A TiffChunkInfo whose arrays are shorter than the declared grid must
        // not treat the tail chunks as sparse nodata fills.
        let mut bad = (*info).clone();
        bad.chunk_offsets = Arc::from(&bad.chunk_offsets[..1]);
        bad.chunk_bytes = Arc::from(&bad.chunk_bytes[..1]);
        decoder.chunk_info = Some(Arc::new(bad));
        let err = match decoder.read_chunk_with_payload(1, None, None) {
            Ok(_) => panic!("truncated offset arrays must error"),
            Err(e) => e,
        };
        assert!(
            matches!(err, DggsStreamError::InvalidMetadata(_)),
            "unexpected error: {err}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn replaced_local_file_is_never_read_through_a_new_descriptor() {
        let tmp = encode_gray_geotiff(
            32,
            32,
            tiff::encoder::Compression::Deflate(Default::default()),
            &[],
        );
        let reader = GeoTiffStreamReader::open(tmp.path()).unwrap();
        // Swap another file in under the same path; the mapping keeps the original.
        let other = encode_gray_geotiff(
            48,
            48,
            tiff::encoder::Compression::Deflate(Default::default()),
            &[],
        );
        std::fs::rename(other.path(), tmp.path()).unwrap();
        let mut decoder = reader.open_decoder().unwrap();
        let (bounds, data) = decoder.read_chunk(0).unwrap();
        assert_eq!(bounds.width, 32, "decoded the mapped file");
        assert!(decoder.local_file.is_none(), "descriptor was refused");
        let DecodingResult::U8(samples) = data else {
            panic!("expected u8 samples");
        };
        assert!(samples.iter().all(|&v| v == 7));
    }

    #[cfg(unix)]
    #[test]
    fn local_pread_reads_compressed_chunks_and_checks_bounds() {
        let tmp = encode_gray_geotiff(
            32,
            32,
            tiff::encoder::Compression::Deflate(Default::default()),
            &[],
        );
        let reader = GeoTiffStreamReader::open(tmp.path()).unwrap();
        let mut decoder = reader.open_decoder().unwrap();
        assert!(decoder.local_file.is_none(), "descriptor opens lazily");

        let (bounds, data) = decoder.read_chunk(0).unwrap();
        assert!(decoder.local_file.is_some());
        assert_eq!(bounds.width, 32);
        let DecodingResult::U8(samples) = data else {
            panic!("expected u8 samples");
        };
        assert!(samples.iter().all(|&v| v == 7));
        assert!(decoder.compressed_scratch.capacity() > 0);

        // Corrupt chunk offset beyond file length and confirm error + scratch restoration.
        let mut bad = (*decoder.chunk_info.clone().unwrap()).clone();
        bad.chunk_offsets = Arc::from(vec![u64::MAX - 8]);
        bad.chunk_bytes = Arc::from(vec![16]);
        let orig_info = decoder.chunk_info.take();
        decoder.chunk_info = Some(Arc::new(bad));
        let err = match decoder.read_chunk(0) {
            Ok(_) => panic!("out-of-bounds offset must fail"),
            Err(e) => e,
        };
        assert!(
            matches!(err, DggsStreamError::InvalidMetadata(_)),
            "unexpected error: {err}"
        );

        decoder.chunk_info = orig_info;
        let (_, reread) = decoder.read_chunk(0).unwrap();
        let DecodingResult::U8(reread) = reread else {
            panic!("expected u8 samples");
        };
        assert!(reread.iter().all(|&v| v == 7));
    }
}
