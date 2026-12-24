pub mod geotiff;
pub mod geotransform;
pub mod ground_area;
/// Moved to [`crate::io::http_range`]; re-exported here so existing paths keep working.
pub use crate::io::http_range;
pub mod metadata;
pub mod mosaic;
pub mod predictor;
pub mod prefetch;
pub mod remote_prefetch;
mod vrt;

pub use crate::io::{
    is_remote_url, normalize_url, ByteCache, HttpRangeReader, HttpTransport, ProbeResult,
    RemoteHttpSource,
};
pub use geotiff::{
    ChunkDecoder, ChunkLayout, ChunkPayload, ExternalChunkSource, GeoTiffMetadata,
    GeoTiffStreamReader, RasterSource,
};
pub use geotransform::GeoTransform;
pub use metadata::{
    extract_alpha_sample, extract_band_scaling, extract_crs, extract_geotransform, extract_nodata,
    parse_gdal_band_scaling, parse_wkt_or_ascii_to_proj, BandScaling,
};
pub use mosaic::{
    check_exposed_bands, check_vrt_bands, glob_match, resolve_raster_sources,
    resolve_raster_sources_with, vrt_bands, MosaicChunkRef, MosaicReader, OverlapRule,
    TileDescriptor,
};
pub use prefetch::{
    DecodeBudget, DecodingBufferPool, MosaicPrefetchItem, PrefetchedChunkReader,
    PrefetchedMosaicReader,
};
pub use remote_prefetch::{
    coalesce_chunk_ranges, ChunkLocation, CoalescedRange, PrefetchedChunk,
    RemoteChunkPrefetchQueue, RemotePrefetchConfig,
};

/// Represents a 2D chunk / tile window of a raster
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RasterChunk {
    pub col_offset: u32,
    pub row_offset: u32,
    pub width: u32,
    pub height: u32,
}

impl RasterChunk {
    /// Row stride of a decoded single-band window, including any row padding.
    pub(crate) fn validated_native_stride(
        &self,
        data: &tiff::decoder::DecodingResult,
    ) -> crate::error::Result<usize> {
        use crate::error::DggsStreamError;
        use tiff::decoder::DecodingResult;
        let samples_len = match data {
            DecodingResult::U8(v) => v.len(),
            DecodingResult::U16(v) => v.len(),
            DecodingResult::U32(v) => v.len(),
            DecodingResult::U64(v) => v.len(),
            DecodingResult::I8(v) => v.len(),
            DecodingResult::I16(v) => v.len(),
            DecodingResult::I32(v) => v.len(),
            DecodingResult::I64(v) => v.len(),
            DecodingResult::F32(v) => v.len(),
            DecodingResult::F64(v) => v.len(),
            DecodingResult::F16(v) => v.len(),
        };
        let width = self.width as usize;
        let height = self.height as usize;
        let min_len = width
            .checked_mul(height)
            .ok_or_else(|| DggsStreamError::InvalidMetadata("sample window overflow".into()))?;
        let row_stride = samples_len.checked_div(height).unwrap_or(width).max(width);
        if samples_len < min_len || (height > 0 && (height - 1) * row_stride + width > samples_len)
        {
            return Err(DggsStreamError::InvalidMetadata(
                "decoded chunk shorter than its declared dimensions".into(),
            ));
        }
        Ok(row_stride)
    }

    /// Generate a list of non-overlapping chunks covering width x height
    ///
    /// Panics on `chunk_size == 0`, which would otherwise loop forever.
    pub fn partition_grid(width: u32, height: u32, chunk_size: u32) -> Vec<Self> {
        assert!(chunk_size > 0, "chunk_size must be non-zero");
        let mut chunks = Vec::new();
        let mut row = 0;
        while row < height {
            let chunk_h = (height - row).min(chunk_size);
            let mut col = 0;
            while col < width {
                let chunk_w = (width - col).min(chunk_size);
                chunks.push(RasterChunk {
                    col_offset: col,
                    row_offset: row,
                    width: chunk_w,
                    height: chunk_h,
                });
                col += chunk_size;
            }
            row += chunk_size;
        }
        chunks
    }
}
