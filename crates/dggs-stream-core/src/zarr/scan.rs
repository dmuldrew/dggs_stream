//! Streaming DGGS aggregation of Zarr cubes with optional time axis, time-major and
//! space-major traversal, temporal folding, and Kerchunk / rotated-pole support.

use super::fold::{scalar, Folds};
use super::rollup::{Part, RollUp};
use super::statistics::Statistic;
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use rayon::prelude::*;
use tiff::decoder::DecodingResult;
use tiff::tags::SampleFormat;
use zarrs::array::{
    ArrayBytes, ArrayShardedExt, ArrayShardedReadableExt, ArrayShardedReadableExtCache,
    CodecOptions,
};

use super::codecs::{
    c_order_strides, fill_decoding_result, pack_native_contiguous_into_decoding_result,
    pack_native_elements_into_decoding_result, raw_native_fill_bytes, replace_values, ScalarType,
};
use super::metadata::{AxisLayout, TimeAxis, ZarrArrayMeta, ZarrCubeMetadata, ZarrOpenOptions};
use super::store::ZarrStore;
use crate::aggregator::accumulator::ContinuousAccumulator;
use crate::aggregator::multi_horizon::multiband::{Bands, MultiBandRecord, MultiBandStreamer};
use crate::aggregator::multi_horizon::{
    MultiCategoricalHorizonStreamer, MultiResolutionConfig, MultiScanHorizonStreamer,
};
use crate::aggregator::output_policy::{ContinuousStats, NodataPolicy, OutputPolicy};
use crate::columnar::ground_area::{
    categorical_ground_area_schema, ground_area_schema, GroundAreaBatchReader,
};
use crate::columnar::{
    ArrowDataType, CategoricalBatchReader, CategoricalFormat, ColumnArray, ColumnField,
    ColumnSchema, ContinuousBatchReader, RecordBatch,
};
use crate::error::{DggsStreamError, Result};
use crate::grid::GridKind;
use crate::kind::{infer_kind, KindSpec, RasterKind};
use crate::raster::mosaic::MosaicReader;
use crate::raster::{
    ChunkLayout, ExternalChunkSource, GeoTiffMetadata, GeoTiffStreamReader, RasterChunk,
};
use crate::resolution::ResolutionSpec;
use crate::transfer::{OverlapParallelism, OverlayPartial, TransferMode, TransferStream};

const MAX_SPACE_MAJOR_BANDS: usize = 256;

/// Estimated bytes of rows, output columns and decoded chunks that time steps scanned in
/// parallel may hold together. Steps too large for two to fit run one at a time.
const PARALLEL_STEP_BYTES: usize = 512 << 20;

/// Traversal strategy across chunks of a Zarr cube with a time axis.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ZarrTraversal {
    /// Use `SpaceMajor` when >1 time step is scanned and `chunk_t > 1`, else
    /// `TimeMajor`.
    #[default]
    Auto,
    /// One spatial scan per time step; emits cells per step. Overlay and interpolation
    /// scan the steps after the first in parallel, within a memory limit.
    TimeMajor,
    /// Scan runs of consecutive steps as the bands of one pass, so each Zarr chunk is
    /// read once. A run may span time chunks, up to what the decoded-chunk cache holds.
    /// Either traversal computes overlay overlaps once per scan (see
    /// [`crate::transfer::OverlapCache`]).
    SpaceMajor,
}

impl ZarrTraversal {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().replace('-', "_").as_str() {
            "auto" => Ok(Self::Auto),
            "time_major" | "time" => Ok(Self::TimeMajor),
            "space_major" | "space" => Ok(Self::SpaceMajor),
            other => Err(DggsStreamError::InvalidParameter(format!(
                "Invalid traversal '{other}': expected 'auto', 'time_major', or 'space_major'"
            ))),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::TimeMajor => "time_major",
            Self::SpaceMajor => "space_major",
        }
    }
}

/// Optional temporal aggregation across selected time steps of a Zarr cube.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TimeAgg {
    /// Emit long `(cell, resolution, time, ...)` rows without folding across time.
    #[default]
    None,
    /// Per-cell arithmetic mean of each step's cell statistic (`sum` if `mass_preserve`).
    Mean,
    /// Per-cell minimum across time steps.
    Min,
    /// Per-cell maximum across time steps.
    Max,
    /// Per-cell sum across time steps.
    Sum,
    /// Pool all samples across time into one [`ContinuousAccumulator`] per `(cell, resolution)`.
    Pool,
}

impl TimeAgg {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "none" => Ok(Self::None),
            "mean" => Ok(Self::Mean),
            "min" => Ok(Self::Min),
            "max" => Ok(Self::Max),
            "sum" => Ok(Self::Sum),
            "pool" => Ok(Self::Pool),
            other => Err(DggsStreamError::InvalidParameter(format!(
                "Invalid time_agg '{other}': expected 'none', 'mean', 'min', 'max', 'sum', or 'pool'"
            ))),
        }
    }

    pub const fn is_fold(self) -> bool {
        !matches!(self, Self::None)
    }
}

/// Atomic counter tracking physical Zarr chunks read from the backing store.
#[derive(Debug, Default)]
pub struct ZarrChunkCounter {
    chunks_read: AtomicU64,
}

impl ZarrChunkCounter {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn inc(&self) {
        self.chunks_read.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn count(&self) -> u64 {
        self.chunks_read.load(Ordering::Relaxed)
    }
}

/// Overlay only the finest resolution and build the coarser ones by merging its cells.
/// Needs a grid whose cells nest exactly, weighted overlay without mass preservation, and
/// [`ZarrScanConfig::statistics`] that merge exactly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Rollup {
    /// Overlay every resolution.
    #[default]
    Off,
    /// Weigh cells by the pixels they hold, as overlaying each resolution does. HEALPix or
    /// S2, with `count`, `sum`, `mean`, `min`, `max`, `rms` and `coverage`.
    Pixels,
    /// Weigh cells equally, each by the fraction of it with valid data. Pixels of a
    /// longitude-latitude grid shrink toward the poles, and this keeps coarse means from
    /// leaning that way. HEALPix, whose cells have equal areas, with `mean`, `min`, `max`,
    /// `rms` and `coverage`. Scans one time step at a time.
    EqualArea,
}

impl Rollup {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "pixels" => Ok(Self::Pixels),
            "equal_area" => Ok(Self::EqualArea),
            _ => Err(DggsStreamError::InvalidParameter(format!(
                "Invalid rollup '{s}': expected 'pixels' or 'equal_area'"
            ))),
        }
    }
}

/// Full configuration for a [`ZarrBatchReader`] scan.
#[derive(Clone)]
pub struct ZarrScanConfig {
    /// Ordered statistics for continuous, unfolded time series. None keeps the full legacy schema.
    pub statistics: Option<Vec<String>>,
    /// Whether to build coarser resolutions by merging the cells of the finest.
    pub rollup: Rollup,
    pub raster: MultiResolutionConfig,
    /// Continuous vs categorical interpretation (`Auto` by default).
    pub kind: KindSpec,
    /// If `Some`, resolved against the opened Zarr cube before streaming.
    pub res_spec: Option<ResolutionSpec>,
    pub ground_area: bool,
    pub time_agg: TimeAgg,
    pub traversal: ZarrTraversal,
    /// Optional 0-based `[start, end)` time index range.
    pub time_range: Option<(usize, usize)>,
    pub batch_size: usize,
}

impl Default for ZarrScanConfig {
    fn default() -> Self {
        Self {
            statistics: None,
            rollup: Rollup::Off,
            raster: MultiResolutionConfig::single(5),
            kind: KindSpec::Auto,
            res_spec: Some(ResolutionSpec::AUTO),
            ground_area: false,
            time_agg: TimeAgg::None,
            traversal: ZarrTraversal::Auto,
            time_range: None,
            batch_size: 65_536,
        }
    }
}

/// Runtime telemetry reported for a Zarr scan.
#[derive(Debug, Clone)]
pub struct ZarrScanStats {
    pub chunks_read: u64,
    pub time_steps: usize,
    pub traversal_used: ZarrTraversal,
    pub resolved_transfer: String,
    pub is_utc_timestamp: bool,
    pub resolutions: Vec<u8>,
}

type DecodedChunk = (Arc<Vec<u8>>, Vec<usize>);
type DecodedSlot = Arc<OnceLock<std::result::Result<Option<DecodedChunk>, String>>>;

struct CacheState {
    capacity: usize,
    entries: HashMap<Vec<usize>, DecodedSlot>,
    order: VecDeque<Vec<usize>>,
}

/// Thread-safe bounded FIFO chunk cache with single-flight deduplication per Zarr chunk/subchunk.
struct DecodedZarrChunkCache {
    capacity: usize,
    array: ZarrArrayMeta,
    shard_cache: Option<ArrayShardedReadableExtCache>,
    counter: Arc<ZarrChunkCounter>,
    state: Mutex<CacheState>,
}

impl DecodedZarrChunkCache {
    fn new(
        _store: Arc<dyn ZarrStore>,
        array: ZarrArrayMeta,
        counter: Arc<ZarrChunkCounter>,
        capacity: usize,
    ) -> Self {
        let capacity = capacity.max(1);
        let shard_cache = array
            .is_sharded
            .then(|| ArrayShardedReadableExtCache::new(array.handle.as_ref()));
        Self {
            capacity,
            array,
            shard_cache,
            counter,
            state: Mutex::new(CacheState {
                capacity,
                entries: HashMap::new(),
                order: VecDeque::new(),
            }),
        }
    }

    fn capacity(&self) -> usize {
        self.capacity
    }

    fn get_chunk(&self, coords: &[usize]) -> Result<Option<DecodedChunk>> {
        let key_vec = coords.to_vec();
        let slot = {
            let mut st = self.state.lock().map_err(|_| {
                DggsStreamError::StreamFailed("Zarr chunk cache lock poisoned".into())
            })?;
            if let Some(existing) = st.entries.get(&key_vec) {
                Arc::clone(existing)
            } else {
                let slot: DecodedSlot = Arc::new(OnceLock::new());
                if st.entries.len() >= st.capacity {
                    while let Some(old) = st.order.pop_front() {
                        if st.entries.remove(&old).is_some() {
                            break;
                        }
                    }
                }
                st.entries.insert(key_vec.clone(), Arc::clone(&slot));
                st.order.push_back(key_vec);
                slot
            }
        };

        let res = slot.get_or_init(|| {
            let coords_u64: Vec<u64> = coords.iter().map(|&c| c as u64).collect();
            let codec_opts = CodecOptions::default().with_concurrent_target(1);
            let bw = self.array.scalar.byte_width();

            if let Some(shard_cache) = &self.shard_cache {
                if self.array.handle.is_exclusively_sharded() {
                    match self
                        .array
                        .handle
                        .subchunk_byte_range(shard_cache, &coords_u64)
                    {
                        Ok(None) => return Ok(None),
                        Ok(Some(_)) => {}
                        Err(e) => return Err(e.to_string()),
                    }
                }
                let chunk_shape = self.array.chunks.clone();
                let expected = chunk_shape.iter().product::<usize>() * bw;
                let ab = match self.array.handle.retrieve_subchunk_opt::<ArrayBytes<'_>>(
                    shard_cache,
                    &coords_u64,
                    &codec_opts,
                ) {
                    Ok(ab) => ab,
                    Err(e) => return Err(e.to_string()),
                };
                self.counter.inc();
                let fixed = match ab.into_fixed() {
                    Ok(f) => f,
                    Err(e) => return Err(format!("Expected fixed-length subchunk bytes: {e}")),
                };
                let vec_bytes = fixed.into_owned();
                if vec_bytes.len() != expected {
                    return Err(format!(
                        "Decoded Zarr subchunk has {} bytes, expected {expected}",
                        vec_bytes.len()
                    ));
                }
                return Ok(Some((Arc::new(vec_bytes), chunk_shape)));
            }

            let chunk_shape = match self.array.handle.chunk_shape_usize(&coords_u64) {
                Ok(cs) => cs,
                Err(e) => return Err(e.to_string()),
            };
            let expected = chunk_shape.iter().product::<usize>() * bw;
            match self
                .array
                .handle
                .retrieve_chunk_if_exists_opt::<ArrayBytes<'_>>(&coords_u64, &codec_opts)
            {
                Ok(Some(ab)) => {
                    self.counter.inc();
                    let fixed = match ab.into_fixed() {
                        Ok(f) => f,
                        Err(e) => return Err(format!("Expected fixed-length chunk bytes: {e}")),
                    };
                    let vec_bytes = fixed.into_owned();
                    if vec_bytes.len() != expected {
                        return Err(format!(
                            "Decoded Zarr chunk has {} bytes, expected {expected}",
                            vec_bytes.len()
                        ));
                    }
                    Ok(Some((Arc::new(vec_bytes), chunk_shape)))
                }
                Ok(None) => Ok(None),
                Err(e) => Err(e.to_string()),
            }
        });

        match res {
            Ok(Some((bytes, shape))) => Ok(Some((Arc::clone(bytes), shape.clone()))),
            Ok(None) => Ok(None),
            Err(msg) => Err(DggsStreamError::InvalidMetadata(msg.clone())),
        }
    }
}

#[inline]
fn fixed_axis_element_base(
    ax: &AxisLayout,
    chunks: &[usize],
    strides: &[usize],
    time_idx: Option<usize>,
) -> usize {
    let mut base = match (ax.time_axis, time_idx) {
        (Some(t_ax), Some(t_abs)) => (t_abs % chunks[t_ax].max(1)) * strides[t_ax],
        _ => 0,
    };
    for &(f_ax, f_idx) in &ax.fixed_axes {
        base += (f_idx % chunks[f_ax].max(1)) * strides[f_ax];
    }
    base
}

fn build_spatial_layout(cube: &ZarrCubeMetadata) -> ChunkLayout {
    let cx = cube.array.chunks[cube.axes.x_axis].max(1) as u32;
    let cy = cube.array.chunks[cube.axes.y_axis].max(1) as u32;
    ChunkLayout::new_tiled(cube.width, cube.height, cx, cy)
}

fn build_geo_metadata(
    cube: &ZarrCubeMetadata,
    samples_per_pixel: u16,
    scale_offset: bool,
) -> GeoTiffMetadata {
    let scaling = if scale_offset && !cube.scaling.is_identity() {
        vec![cube.scaling; samples_per_pixel.max(1) as usize]
    } else {
        Vec::new()
    };
    GeoTiffMetadata::from_external(
        cube.width,
        cube.height,
        cube.geotransform,
        cube.nodata,
        cube.epsg,
        cube.proj_string.clone(),
        samples_per_pixel,
        scaling,
        None,
    )
}

fn build_chunk_reader(
    cube: &ZarrCubeMetadata,
    samples_per_pixel: u16,
    scale_offset: bool,
    backend: Arc<dyn ExternalChunkSource>,
) -> GeoTiffStreamReader {
    let meta = build_geo_metadata(cube, samples_per_pixel, scale_offset);
    let layout = build_spatial_layout(cube);
    let label = PathBuf::from(format!("{}::{}", cube.store.label(), cube.variable_name));
    GeoTiffStreamReader::from_external(label, meta, layout, backend)
}

/// [`ExternalChunkSource`] serving a single time step (or 2D slice) as `samples_per_pixel = 1`.
struct ZarrSliceBackend {
    cube: Arc<ZarrCubeMetadata>,
    cache: Arc<DecodedZarrChunkCache>,
    time_idx: Option<usize>,
}

impl ZarrSliceBackend {
    fn coords_for(&self, t_chunk: usize, yc: usize, xc: usize) -> Vec<usize> {
        let mut coords = vec![0usize; self.cube.array.shape.len()];
        coords[self.cube.axes.y_axis] = yc;
        coords[self.cube.axes.x_axis] = xc;
        if let Some(t_ax) = self.cube.axes.time_axis {
            coords[t_ax] = t_chunk;
        }
        for &(ax, idx) in &self.cube.axes.fixed_axes {
            coords[ax] = idx / self.cube.array.chunks[ax].max(1);
        }
        coords
    }

    fn fill_missing_bytes(&self) -> Vec<u8> {
        let fv = self.cube.array.fill_value.or(self.cube.nodata).unwrap_or(
            match self.cube.array.scalar {
                ScalarType::F16 | ScalarType::F32 | ScalarType::F64 => f64::NAN,
                _ => 0.0,
            },
        );
        raw_native_fill_bytes(self.cube.array.scalar, Some(fv))
    }
}

impl ZarrSliceBackend {
    /// The window's stored samples.
    fn read_window(
        &self,
        bounds: RasterChunk,
        target_buffer: Option<DecodingResult>,
    ) -> Result<DecodingResult> {
        let arr = &self.cube.array;
        let ax = &self.cube.axes;
        let cy = arr.chunks[ax.y_axis].max(1);
        let cx = arr.chunks[ax.x_axis].max(1);

        let t_chunk = match (ax.time_axis, self.time_idx) {
            (Some(t_ax), Some(t_abs)) => t_abs / arr.chunks[t_ax].max(1),
            _ => 0,
        };

        let xc = bounds.col_offset as usize / cx;
        let x_local_start = bounds.col_offset as usize % cx;
        let w = bounds.width as usize;
        let h = bounds.height as usize;
        let img_h = self.cube.height as usize;

        if h == 0 || w == 0 {
            return Ok(fill_decoding_result(
                0,
                arr.scalar,
                arr.fill_value.or(self.cube.nodata),
                target_buffer,
            ));
        }

        let z_y_first = if self.cube.flip_y {
            img_h - 1 - bounds.row_offset as usize
        } else {
            bounds.row_offset as usize
        };
        let z_y_last = if self.cube.flip_y {
            img_h - (bounds.row_offset as usize + h)
        } else {
            bounds.row_offset as usize + h - 1
        };
        let yc_min = z_y_first.min(z_y_last) / cy;
        let yc_max = z_y_first.max(z_y_last) / cy;

        let total = w * h;
        if yc_min == yc_max {
            let coords = self.coords_for(t_chunk, yc_min, xc);
            let Some((chunk_bytes, chunk_shape)) = self.cache.get_chunk(&coords)? else {
                return Ok(fill_decoding_result(
                    total,
                    arr.scalar,
                    arr.fill_value.or(self.cube.nodata),
                    target_buffer,
                ));
            };
            let strides = c_order_strides(&chunk_shape);
            let fixed_base = fixed_axis_element_base(ax, &arr.chunks, &strides, self.time_idx);
            // A north-up [time, y, x] plane is already in raster order. Check
            // decoded strides since edge chunks may include padding.
            if !self.cube.flip_y && strides[ax.x_axis] == 1 && strides[ax.y_axis] == w {
                let start = fixed_base + (z_y_first % cy) * w + x_local_start;
                let bw = arr.scalar.byte_width();
                return Ok(pack_native_contiguous_into_decoding_result(
                    &chunk_bytes[start * bw..(start + total) * bw],
                    arr.scalar,
                    target_buffer,
                ));
            }
            let mut offsets = Vec::with_capacity(total);
            for r in 0..h {
                let r_north = bounds.row_offset as usize + r;
                let zy = if self.cube.flip_y {
                    img_h - 1 - r_north
                } else {
                    r_north
                };
                let y_local = zy % cy;
                let row_base = fixed_base + y_local * strides[ax.y_axis];
                for c in 0..w {
                    offsets.push(row_base + (x_local_start + c) * strides[ax.x_axis]);
                }
            }
            return Ok(pack_native_elements_into_decoding_result(
                &chunk_bytes,
                arr.scalar,
                &offsets,
                target_buffer,
            ));
        }

        // The window spans several Zarr y-chunks (as south-up windows do at chunk
        // boundaries): stitch its rows in order, each from its own chunk.
        type PreparedStitchChunk = (Arc<Vec<u8>>, Vec<usize>, usize);
        let bw = arr.scalar.byte_width();
        let fill_bytes = self.fill_missing_bytes();
        let mut raw_window = vec![0u8; total * bw];
        let mut prepared: Vec<Option<PreparedStitchChunk>> = Vec::new();
        for yc in yc_min..=yc_max {
            let coords = self.coords_for(t_chunk, yc, xc);
            prepared.push(self.cache.get_chunk(&coords)?.map(|(bytes, shape)| {
                let strides = c_order_strides(&shape);
                let fixed_base = fixed_axis_element_base(ax, &arr.chunks, &strides, self.time_idx);
                (bytes, strides, fixed_base)
            }));
        }
        for r in 0..h {
            let r_north = bounds.row_offset as usize + r;
            let zy = if self.cube.flip_y {
                img_h - 1 - r_north
            } else {
                r_north
            };
            let y_local = zy % cy;
            let chunk_opt = prepared[zy / cy - yc_min].as_ref();
            if let Some((bytes, strides, fixed_base)) = chunk_opt {
                if strides[ax.x_axis] == 1 {
                    let src = (fixed_base + y_local * strides[ax.y_axis] + x_local_start) * bw;
                    raw_window[r * w * bw..(r + 1) * w * bw]
                        .copy_from_slice(&bytes[src..src + w * bw]);
                    continue;
                }
            }
            for c in 0..w {
                let dst = (r * w + c) * bw;
                if let Some((bytes, strides, fixed_base)) = chunk_opt {
                    let elem = fixed_base
                        + y_local * strides[ax.y_axis]
                        + (x_local_start + c) * strides[ax.x_axis];
                    let src = elem * bw;
                    raw_window[dst..dst + bw].copy_from_slice(&bytes[src..src + bw]);
                } else {
                    raw_window[dst..dst + bw].copy_from_slice(&fill_bytes);
                }
            }
        }
        Ok(pack_native_contiguous_into_decoding_result(
            &raw_window,
            arr.scalar,
            target_buffer,
        ))
    }
}

impl ExternalChunkSource for ZarrSliceBackend {
    fn read_chunk(
        &self,
        _chunk_index: u32,
        bounds: RasterChunk,
        target_buffer: Option<DecodingResult>,
    ) -> Result<DecodingResult> {
        let mut data = self.read_window(bounds, target_buffer)?;
        if let Some(nodata) = self.cube.nodata {
            replace_values(&mut data, &self.cube.array.extra_nodata, nodata);
        }
        Ok(data)
    }

    fn sample_format(&self) -> SampleFormat {
        self.cube.array.scalar.sample_format()
    }

    fn bits_per_sample(&self) -> u8 {
        self.cube.array.scalar.bits_per_sample()
    }

    fn is_remote(&self) -> bool {
        self.cube.store.is_remote()
    }
}

/// [`ExternalChunkSource`] packing a contiguous window of time steps `[t_start..t_start + t_len)`
/// as interleaved bands `(row, col, t_rel)` for [`MultiBandStreamer`]. The window may span
/// several Zarr time chunks (see [`group_time_chunks`]), so cells' overlaps are computed once
/// for all its steps.
struct ZarrTimeChunkBackend {
    cube: Arc<ZarrCubeMetadata>,
    cache: Arc<DecodedZarrChunkCache>,
    t_start: usize,
    t_len: usize,
}

impl ZarrTimeChunkBackend {
    /// The window's stored samples.
    fn read_window(
        &self,
        bounds: RasterChunk,
        target_buffer: Option<DecodingResult>,
    ) -> Result<DecodingResult> {
        let arr = &self.cube.array;
        let ax = &self.cube.axes;
        let t_ax = ax.time_axis.expect("space-major requires time axis");
        let cy = arr.chunks[ax.y_axis].max(1);
        let cx = arr.chunks[ax.x_axis].max(1);

        let xc = bounds.col_offset as usize / cx;
        let x_local_start = bounds.col_offset as usize % cx;
        let w = bounds.width as usize;
        let h = bounds.height as usize;
        let img_h = self.cube.height as usize;
        let total = w * h * self.t_len;
        if total == 0 {
            return Ok(fill_decoding_result(
                0,
                arr.scalar,
                arr.fill_value.or(self.cube.nodata),
                target_buffer,
            ));
        }

        let z_y_first = if self.cube.flip_y {
            img_h - 1 - bounds.row_offset as usize
        } else {
            bounds.row_offset as usize
        };
        let z_y_last = if self.cube.flip_y {
            img_h - (bounds.row_offset as usize + h)
        } else {
            bounds.row_offset as usize + h - 1
        };
        let yc_min = z_y_first.min(z_y_last) / cy;
        let yc_max = z_y_first.max(z_y_last) / cy;

        let ct = arr.chunks[t_ax].max(1);
        let t_chunk = self.t_start / ct;
        let t_local_start = self.t_start % ct;
        let make_coords = |yc: usize, tc: usize| -> Vec<usize> {
            let mut coords = vec![0usize; arr.shape.len()];
            coords[ax.y_axis] = yc;
            coords[ax.x_axis] = xc;
            coords[t_ax] = tc;
            for &(f_ax, f_idx) in &ax.fixed_axes {
                coords[f_ax] = f_idx / arr.chunks[f_ax].max(1);
            }
            coords
        };
        let one_time_chunk = (self.t_start + self.t_len - 1) / ct == t_chunk;

        if yc_min == yc_max && one_time_chunk {
            let Some((chunk_bytes, chunk_shape)) =
                self.cache.get_chunk(&make_coords(yc_min, t_chunk))?
            else {
                return Ok(fill_decoding_result(
                    total,
                    arr.scalar,
                    arr.fill_value.or(self.cube.nodata),
                    target_buffer,
                ));
            };
            // The window is one run of the chunk when north-up rows of full chunk width hold
            // each pixel's steps together: one step, or time as the innermost axis. Checks
            // decoded strides since edge chunks may include padding.
            let strides = c_order_strides(&chunk_shape);
            if !self.cube.flip_y
                && (self.t_len == 1 || strides[t_ax] == 1)
                && strides[ax.x_axis] == self.t_len
                && strides[ax.y_axis] == w * self.t_len
            {
                let fixed_base = fixed_axis_element_base(ax, &arr.chunks, &strides, None);
                let start = fixed_base
                    + (z_y_first % cy) * strides[ax.y_axis]
                    + x_local_start * strides[ax.x_axis]
                    + t_local_start * strides[t_ax];
                let bw = arr.scalar.byte_width();
                return Ok(pack_native_contiguous_into_decoding_result(
                    &chunk_bytes[start * bw..(start + total) * bw],
                    arr.scalar,
                    target_buffer,
                ));
            }
        }

        // Otherwise stitch the window from each (y-chunk, time-chunk) pair it touches, a
        // step's row of the window at a time.
        type PreparedStitchChunk = (Arc<Vec<u8>>, Vec<usize>, usize);
        let bw = arr.scalar.byte_width();
        let fill_bytes = raw_native_fill_bytes(arr.scalar, arr.fill_value.or(self.cube.nodata));
        let prep = |yc: usize, tc: usize| -> Result<Option<PreparedStitchChunk>> {
            Ok(self
                .cache
                .get_chunk(&make_coords(yc, tc))?
                .map(|(bytes, shape)| {
                    let strides = c_order_strides(&shape);
                    let fixed_base = fixed_axis_element_base(ax, &arr.chunks, &strides, None);
                    (bytes, strides, fixed_base)
                }))
        };
        let t_chunks = (self.t_start / ct)..=((self.t_start + self.t_len - 1) / ct);
        let mut prepared: Vec<(usize, usize, Option<PreparedStitchChunk>)> = Vec::new();
        for yc in yc_min..=yc_max {
            for tc in t_chunks.clone() {
                prepared.push((yc, tc, prep(yc, tc)?));
            }
        }
        let find = |yc: usize, tc: usize| {
            prepared
                .iter()
                .find(|(y, t, _)| *y == yc && *t == tc)
                .and_then(|(_, _, chunk)| chunk.as_ref())
        };
        let mut raw_window = vec![0u8; total * bw];
        for r in 0..h {
            let r_north = bounds.row_offset as usize + r;
            let zy = if self.cube.flip_y {
                img_h - 1 - r_north
            } else {
                r_north
            };
            let yc = zy / cy;
            let y_local = zy % cy;
            // Where each step's row starts in its decoded chunk (None: missing chunk), and
            // the element stride along x; the window row is written in output order.
            let sources: Vec<Option<(&[u8], usize, usize)>> = (0..self.t_len)
                .map(|dt| {
                    let t = self.t_start + dt;
                    find(yc, t / ct).map(|(bytes, strides, fixed_base)| {
                        let sx = strides[ax.x_axis];
                        let base = fixed_base
                            + y_local * strides[ax.y_axis]
                            + x_local_start * sx
                            + (t % ct) * strides[t_ax];
                        (bytes.as_slice(), base, sx)
                    })
                })
                .collect();
            let row_out = &mut raw_window[r * w * self.t_len * bw..(r + 1) * w * self.t_len * bw];
            for (dt, source) in sources.iter().enumerate() {
                // This step's samples of the row, one every `t_len` elements.
                let dst = row_out.chunks_exact_mut(bw).skip(dt).step_by(self.t_len);
                match *source {
                    Some((bytes, base, 1)) if self.t_len == 1 => {
                        row_out.copy_from_slice(&bytes[base * bw..(base + w) * bw]);
                    }
                    Some((bytes, base, 1)) => {
                        for (d, s) in dst.zip(bytes[base * bw..(base + w) * bw].chunks_exact(bw)) {
                            d.copy_from_slice(s);
                        }
                    }
                    Some((bytes, base, sx)) => {
                        for (c, d) in dst.enumerate() {
                            let src = (base + c * sx) * bw;
                            d.copy_from_slice(&bytes[src..src + bw]);
                        }
                    }
                    None => {
                        for d in dst {
                            d.copy_from_slice(&fill_bytes);
                        }
                    }
                }
            }
        }
        Ok(pack_native_contiguous_into_decoding_result(
            &raw_window,
            arr.scalar,
            target_buffer,
        ))
    }
}

impl ExternalChunkSource for ZarrTimeChunkBackend {
    fn read_chunk(
        &self,
        _chunk_index: u32,
        bounds: RasterChunk,
        target_buffer: Option<DecodingResult>,
    ) -> Result<DecodingResult> {
        let mut data = self.read_window(bounds, target_buffer)?;
        if let Some(nodata) = self.cube.nodata {
            replace_values(&mut data, &self.cube.array.extra_nodata, nodata);
        }
        Ok(data)
    }

    fn sample_format(&self) -> SampleFormat {
        self.cube.array.scalar.sample_format()
    }

    fn bits_per_sample(&self) -> u8 {
        self.cube.array.scalar.bits_per_sample()
    }

    fn is_remote(&self) -> bool {
        self.cube.store.is_remote()
    }
}

#[derive(Clone, Copy)]
struct ScalarTimeFold {
    value: f64,
    count: u64,
}

impl ScalarTimeFold {
    fn from_first(x: f64) -> Self {
        Self { value: x, count: 1 }
    }

    fn update(&mut self, agg: TimeAgg, x: f64) {
        self.count += 1;
        match agg {
            TimeAgg::Mean | TimeAgg::Sum => self.value += x,
            TimeAgg::Min => self.value = self.value.min(x),
            TimeAgg::Max => self.value = self.value.max(x),
            TimeAgg::None | TimeAgg::Pool => {}
        }
    }

    fn finalize(self, agg: TimeAgg) -> f64 {
        match agg {
            TimeAgg::Mean => self.value / (self.count.max(1) as f64),
            TimeAgg::Min | TimeAgg::Max | TimeAgg::Sum | TimeAgg::None | TimeAgg::Pool => {
                self.value
            }
        }
    }
}

fn long_continuous_schema(
    grid: GridKind,
    policy: &OutputPolicy,
    ground_area: bool,
    time_type: ArrowDataType,
) -> ColumnSchema {
    if ground_area {
        ColumnSchema::new(vec![
            ColumnField::new(grid.index_column_name(), ArrowDataType::UInt64, false),
            ColumnField::new("resolution", ArrowDataType::UInt8, false),
            ColumnField::new("time", time_type, false),
            ColumnField::new("pixel_count", ArrowDataType::Float64, false),
            ColumnField::new("retained_area_m2", ArrowDataType::Float64, false),
            ColumnField::new("area_weighted_sum", ArrowDataType::Float64, false),
            ColumnField::new("area_weighted_mean", ArrowDataType::Float64, false),
            ColumnField::new(grid.hex_column_name(), ArrowDataType::Utf8, false),
        ])
    } else {
        ColumnSchema::new(vec![
            ColumnField::new(grid.index_column_name(), ArrowDataType::UInt64, false),
            ColumnField::new("resolution", ArrowDataType::UInt8, false),
            ColumnField::new("time", time_type, false),
            ColumnField::new("count", ArrowDataType::Float64, false),
            ColumnField::new("sum", ArrowDataType::Float64, false),
            ColumnField::new("mean", ArrowDataType::Float64, false),
            ColumnField::new("stddev", ArrowDataType::Float64, true),
            ColumnField::new("min", ArrowDataType::Float64, false),
            ColumnField::new("max", ArrowDataType::Float64, false),
            ColumnField::new(grid.hex_column_name(), ArrowDataType::Utf8, false),
        ])
        .with_output_policy(policy)
    }
}

fn fold_scalar_schema(grid: GridKind) -> ColumnSchema {
    ColumnSchema::new(vec![
        ColumnField::new(grid.index_column_name(), ArrowDataType::UInt64, false),
        ColumnField::new("resolution", ArrowDataType::UInt8, false),
        ColumnField::new("value", ArrowDataType::Float64, false),
        ColumnField::new("time_count", ArrowDataType::UInt64, false),
        ColumnField::new(grid.hex_column_name(), ArrowDataType::Utf8, false),
    ])
}

#[derive(Clone)]
pub(super) struct LongContRow {
    pub(super) covered: f64,
    res: u8,
    cell: u64,
    time: usize,
    pub(super) acc: ContinuousAccumulator,
}

impl LongContRow {
    /// Estimated bytes of the row and of the output columns built from it.
    fn bytes(&self) -> usize {
        let sketch = self.acc.quantiles.as_ref().map_or(0, |q| {
            size_of_val(&**q)
                + (q.pos_bins.capacity() + q.neg_bins.capacity()) * (size_of::<(i32, f64)>() + 1)
        });
        2 * size_of::<Self>() + sketch
    }
}

enum StepReader {
    Standard(Box<MultiScanHorizonStreamer>),
    Coverage(Box<TransferStream<OverlayPartial>>),
}

/// One time step being read, and its coarser cells if they are rolled up.
struct StepRun {
    reader: StepReader,
    rollup: Option<RollUp>,
}

/// The rows of the time steps `times` for a cell `rollup` finished.
fn rolled_rows<'a>(
    res: u8,
    cell: u64,
    parts: &'a [Part],
    times: &'a [usize],
) -> impl Iterator<Item = LongContRow> + 'a {
    parts
        .iter()
        .zip(times)
        .map(move |((acc, covered), &time)| LongContRow {
            res,
            cell,
            time,
            acc: acc.clone(),
            covered: *covered,
        })
}

/// Every row of one time step, up to the error that stopped it, if any.
struct StepRows {
    rows: Vec<LongContRow>,
    /// Estimated bytes of `rows` (see [`LongContRow::bytes`]).
    bytes: usize,
    error: Option<DggsStreamError>,
}

/// Cut the concatenation of `parts` into batches of exactly `size` rows, each a list of
/// slices, and return with them where each part's rows left over start.
fn split_rows<T>(parts: &[Vec<T>], size: usize) -> (Vec<Vec<&[T]>>, Vec<usize>) {
    let total: usize = parts.iter().map(Vec::len).sum();
    let mut full = total / size * size;
    let mut batches: Vec<Vec<&[T]>> = Vec::with_capacity(total / size);
    let mut room = 0;
    let rest = parts
        .iter()
        .map(|part| {
            let used = part.len().min(full);
            full -= used;
            let mut rows = &part[..used];
            while !rows.is_empty() {
                if room == 0 {
                    batches.push(Vec::new());
                    room = size;
                }
                let (head, tail) = rows.split_at(rows.len().min(room));
                batches.last_mut().expect("a batch with room").push(head);
                room -= head.len();
                rows = tail;
            }
            used
        })
        .collect();
    (batches, rest)
}

/// What reading single time steps needs; shared by steps scanned in parallel.
struct StepScan<'a> {
    cube: &'a Arc<ZarrCubeMetadata>,
    raster_cfg: &'a MultiResolutionConfig,
    counter: &'a Arc<ZarrChunkCounter>,
    policy: &'a OutputPolicy,
    statistics: &'a [Statistic],
    resolved_mode: TransferMode,
    /// Resolutions rolled up from the scanned one.
    rolled: &'a [u8],
    rollup: Rollup,
}

impl StepScan<'_> {
    fn open(
        &self,
        t_idx: usize,
        shared_cache: Option<&Arc<DecodedZarrChunkCache>>,
    ) -> Result<StepRun> {
        Ok(StepRun {
            reader: self.open_reader(t_idx, shared_cache)?,
            rollup: roll_up_to(self.raster_cfg, self.rolled, self.rollup),
        })
    }

    fn open_reader(
        &self,
        t_idx: usize,
        shared_cache: Option<&Arc<DecodedZarrChunkCache>>,
    ) -> Result<StepReader> {
        let reader = ZarrBatchReader::open_single_step_reader(
            self.cube,
            self.raster_cfg,
            self.counter,
            t_idx,
            shared_cache,
        )?;
        let mosaic = Arc::new(MosaicReader::from_single_reader(
            reader,
            self.raster_cfg.bbox,
            self.raster_cfg.custom_crs.as_deref(),
        )?);
        // Equal-area rollup needs the area each cell's pixels cover too.
        if self.statistics.contains(&Statistic::Coverage) || self.rollup == Rollup::EqualArea {
            let mut cfg = self.raster_cfg.clone();
            cfg.transfer = self.resolved_mode;
            let mut stream = TransferStream::new(mosaic, &cfg)?;
            stream.skip_variance = self.statistics.iter().all(Statistic::basic);
            return Ok(StepReader::Coverage(Box::new(stream)));
        }
        let mut stream = MultiScanHorizonStreamer::new_mosaic(mosaic, self.raster_cfg)?;
        if !self.statistics.is_empty()
            && self.statistics.iter().all(Statistic::basic)
            && !self.raster_cfg.should_compact_children()
        {
            stream.skip_overlay_variance();
        }
        Ok(StepReader::Standard(Box::new(stream)))
    }

    /// Append about `batch_size` more rows of the step to `out`; true once it has no more.
    fn read(
        &self,
        run: &mut StepRun,
        time: usize,
        batch_size: usize,
        out: &mut impl Extend<LongContRow>,
    ) -> Result<bool> {
        let StepRun { reader, rollup } = run;
        // A rollup also takes cells without data, which count towards coverage, so rows
        // are filtered after it. Its scans have no other cell filter.
        let keep = |acc: &ContinuousAccumulator| {
            passes_cont_filters(
                acc,
                self.policy,
                self.raster_cfg.min_count,
                self.raster_cfg.min_mean,
                self.raster_cfg.max_mean,
            )
        };
        let mut push = |row: LongContRow| {
            if let Some(rollup) = rollup {
                let part = std::iter::once((&row.acc, row.covered));
                rollup.add(row.cell, part, &mut |res, cell, parts| {
                    out.extend(rolled_rows(res, cell, parts, &[time]).filter(|row| keep(&row.acc)));
                });
            }
            if keep(&row.acc) {
                out.extend(Some(row));
            }
        };
        let done = match reader {
            StepReader::Standard(streamer) => {
                let batch = streamer.fetch_next_batch(batch_size)?;
                let done = batch.is_empty();
                batch
                    .into_iter()
                    .map(|rec| LongContRow {
                        res: rec.resolution,
                        cell: rec.cell_id,
                        time,
                        acc: rec.accumulator,
                        covered: 0.,
                    })
                    .for_each(push);
                done
            }
            StepReader::Coverage(streamer) => {
                streamer.drain_into(batch_size, |_, res, cell, partial| {
                    push(LongContRow {
                        res,
                        cell,
                        time,
                        acc: partial.stats,
                        covered: partial.covered,
                    });
                })? == 0
            }
        };
        if let Some(rollup) = rollup.as_mut().filter(|_| done) {
            rollup.finish(&mut |res, cell, parts| {
                out.extend(rolled_rows(res, cell, parts, &[time]).filter(|row| keep(&row.acc)));
            });
        }
        Ok(done)
    }

    fn collect(
        &self,
        t_idx: usize,
        batch_size: usize,
        capacity: usize,
        shared_cache: Option<&Arc<DecodedZarrChunkCache>>,
    ) -> StepRows {
        let mut rows = Vec::with_capacity(capacity);
        let result = self.open(t_idx, shared_cache).and_then(|mut reader| {
            while !self.read(&mut reader, t_idx, batch_size, &mut rows)? {}
            Ok(())
        });
        StepRows {
            bytes: rows.iter().map(LongContRow::bytes).sum(),
            rows,
            error: result.err(),
        }
    }

    /// Steps that may run at once when the largest step so far held `row_bytes` of rows.
    fn steps_within_budget(
        &self,
        row_bytes: usize,
        shared_cache: Option<&DecodedZarrChunkCache>,
    ) -> usize {
        let array = &self.cube.array;
        // Count only spatial axes so fixed axes pinned via `sel` do not inflate the budget.
        let slice_chunks = [self.cube.axes.y_axis, self.cube.axes.x_axis]
            .into_iter()
            .map(|axis| array.shape[axis].div_ceil(array.chunks[axis].max(1)))
            .product::<usize>();
        if let Some(cache) = shared_cache {
            let shared_bytes = cache
                .capacity()
                .min(slice_chunks.saturating_mul(2))
                .saturating_mul(array.chunk_raw_byte_len());
            return PARALLEL_STEP_BYTES.saturating_sub(shared_bytes) / row_bytes.max(1);
        }
        // One step decodes at most its slice, and keeps at most its chunk cache.
        let decoded = slice_chunks
            .min(default_cache_cap(self.raster_cfg, array))
            .saturating_mul(array.chunk_raw_byte_len());
        PARALLEL_STEP_BYTES / row_bytes.saturating_add(decoded).max(1)
    }
}

enum ScanDriver {
    DirectContinuous(Box<ContinuousBatchReader>),
    DirectCategorical(Box<CategoricalBatchReader>),
    DirectGroundArea(Box<GroundAreaBatchReader>),
    LongTimeMajor {
        shared_cache: Option<Arc<DecodedZarrChunkCache>>,
        parallelism: Option<OverlapParallelism>,
        step_cursor: usize,
        active_cont: Option<StepRun>,
        active_area: Option<GroundAreaBatchReader>,
        pending_cont: VecDeque<LongContRow>,
        /// Batches already built from steps scanned in parallel.
        ready: VecDeque<RecordBatch>,
        /// Error of a parallel step, returned once the batches before it are.
        failed: Option<DggsStreamError>,
        /// Estimated bytes of the rows of the current step, then of the largest step.
        step_bytes: usize,
        largest_step: usize,
    },
    LongSpaceMajorBand {
        band_cursor: usize,
        bands: Vec<(usize, usize)>,
        active_mb: Option<MultiBandStreamer>,
        active_rollup: Option<RollUp>,
        active_t_indices: Vec<usize>,
        pending_cont: VecDeque<LongContRow>,
    },
    FoldAccumulate {
        folds: Option<Folds>,
    },
    FoldSpaceMajorSingleBand {
        streamer: Box<MultiBandStreamer>,
        agg: TimeAgg,
        use_sum: bool,
        min_count: Option<f64>,
        min_mean: Option<f64>,
        max_mean: Option<f64>,
    },
}

/// Open a Zarr store, inspect metadata, resolve resolution/traversal, and stream [`RecordBatch`]es.
pub fn scan_zarr(
    path_or_url: &str,
    open_opts: &ZarrOpenOptions,
    config: &ZarrScanConfig,
) -> Result<ZarrBatchReader> {
    ZarrBatchReader::open(path_or_url, open_opts, config)
}

/// Streaming [`Iterator<Item = Result<RecordBatch>>`] producing DGGS cells from a Zarr cube.
pub struct ZarrBatchReader {
    statistics: Vec<Statistic>,
    include_hex: bool,
    cube: Arc<ZarrCubeMetadata>,
    cfg: ZarrScanConfig,
    raster_cfg: MultiResolutionConfig,
    /// Every output resolution: those scanned (`raster_cfg`) and those rolled up.
    resolutions: Vec<u8>,
    rolled: Vec<u8>,
    policy: OutputPolicy,
    counter: Arc<ZarrChunkCounter>,
    time_indices: Vec<usize>,
    traversal_used: ZarrTraversal,
    resolved_mode: TransferMode,
    resolved_transfer: String,
    schema: Arc<ColumnSchema>,
    driver: ScanDriver,
    finished: bool,
}

impl ZarrBatchReader {
    /// Open a Zarr cube and prepare the streaming DGGS aggregation pipeline.
    pub fn open(
        path_or_url: &str,
        open_opts: &ZarrOpenOptions,
        config: &ZarrScanConfig,
    ) -> Result<Self> {
        if config.ground_area && config.time_agg == TimeAgg::Pool {
            return Err(DggsStreamError::InvalidParameter(
                "time_agg=pool does not support ground_area; use a scalar time aggregation".into(),
            ));
        }
        let cube = ZarrCubeMetadata::open(path_or_url, open_opts)?;
        Self::open_cube(cube, open_opts, config, false)
    }

    /// Scan an opened cube with every step's rows before those of the next step.
    pub(super) fn open_step_by_step(
        cube: ZarrCubeMetadata,
        open_opts: &ZarrOpenOptions,
        config: &ZarrScanConfig,
    ) -> Result<Self> {
        Self::open_cube(cube, open_opts, config, true)
    }

    fn open_cube(
        mut cube: ZarrCubeMetadata,
        open_opts: &ZarrOpenOptions,
        config: &ZarrScanConfig,
        step_by_step: bool,
    ) -> Result<Self> {
        if open_opts.nodata.is_none() && config.raster.custom_nodata.is_some() {
            cube.nodata = config.raster.custom_nodata;
            cube.array.extra_nodata.clear();
        }
        let cube = Arc::new(cube);
        let counter = Arc::new(ZarrChunkCounter::new());

        let mut raster_cfg = config.raster.clone();
        raster_cfg.apply_scale_offset = open_opts.scale_offset;

        // Lightweight single-step reader for auto resolution and transfer mode resolution.
        let preview_cache = Arc::new(DecodedZarrChunkCache::new(
            Arc::clone(&cube.store),
            cube.array.clone(),
            Arc::clone(&counter),
            default_cache_cap(&raster_cfg, &cube.array).min(8),
        ));
        let preview_backend: Arc<dyn ExternalChunkSource> = Arc::new(ZarrSliceBackend {
            cube: Arc::clone(&cube),
            cache: preview_cache,
            time_idx: cube.axes.time_axis.map(|_| 0),
        });
        let preview_reader =
            build_chunk_reader(&cube, 1, raster_cfg.apply_scale_offset, preview_backend);

        let kind = match config.kind {
            KindSpec::Continuous => RasterKind::Continuous,
            KindSpec::Categorical => RasterKind::Categorical,
            KindSpec::Auto => infer_kind(&preview_reader, 1)?,
        };
        let is_categorical = kind == RasterKind::Categorical;

        let preview_mosaic = Arc::new(MosaicReader::from_single_reader(
            preview_reader,
            raster_cfg.bbox,
            raster_cfg.custom_crs.as_deref(),
        )?);
        if let Some(ref spec) = config.res_spec {
            raster_cfg.resolutions = spec.resolve(raster_cfg.grid, &preview_mosaic)?;
        }
        raster_cfg.validate()?;

        let resolved_mode = if config.ground_area {
            if is_categorical {
                raster_cfg
                    .transfer
                    .resolve_for_ground_area_categorical(&preview_mosaic, &raster_cfg)
            } else {
                raster_cfg
                    .transfer
                    .resolve_for_ground_area(&preview_mosaic, &raster_cfg)
            }
        } else {
            raster_cfg
                .transfer
                .resolve_for_mosaic(&preview_mosaic, &raster_cfg, is_categorical)
        };
        let resolved_transfer = format!("{resolved_mode:?}");

        let time_axis = cube.time.as_ref();
        let mut statistics = Vec::new();
        if let Some(names) = &config.statistics {
            if names.is_empty()
                || time_axis.is_none()
                || config.ground_area
                || config.time_agg.is_fold()
                || is_categorical
            {
                return Err(DggsStreamError::InvalidParameter(
                    "statistics requires a nonempty selection and a continuous time series without ground_area or time aggregation".into()));
            }
            for (i, name) in names.iter().enumerate() {
                if names[..i].contains(name) {
                    return Err(DggsStreamError::InvalidParameter(format!(
                        "duplicate statistic '{name}'"
                    )));
                }
                let stat = Statistic::parse(name)?;
                if let Statistic::Quantile(target) = &stat {
                    raster_cfg.quantiles.push(target.clone());
                }
                statistics.push(stat);
            }
        }
        let coverage = statistics.contains(&Statistic::Coverage);
        if coverage
            && (resolved_mode != TransferMode::OVERLAY || raster_cfg.should_compact_children())
        {
            return Err(DggsStreamError::InvalidParameter(
                "coverage requires weighted overlay without mass preservation or compaction".into(),
            ));
        }
        let resolutions = raster_cfg.resolutions.clone();
        let mut rolled = Vec::new();
        if config.rollup != Rollup::Off {
            let refuse = |what: &str| {
                Err(DggsStreamError::InvalidParameter(format!(
                    "rollup requires {what}"
                )))
            };
            let equal_area = config.rollup == Rollup::EqualArea;
            if equal_area && raster_cfg.grid != GridKind::Healpix {
                return refuse("grid 'healpix' to weigh cells by equal area");
            }
            if !matches!(raster_cfg.grid, GridKind::Healpix | GridKind::S2) {
                return refuse("grid 'healpix' or 's2', whose cells nest exactly");
            }
            if resolved_mode != TransferMode::OVERLAY {
                return refuse("weighted overlay without mass preservation");
            }
            if statistics.is_empty() || !statistics.iter().all(Statistic::rolls_up) {
                return refuse(
                    "statistics chosen from count, sum, mean, min, max, rms and coverage",
                );
            }
            if equal_area && !statistics.iter().all(Statistic::rolls_up_by_area) {
                return refuse(
                    "statistics chosen from mean, min, max, rms and coverage to weigh cells by equal area",
                );
            }
            if raster_cfg.min_count.is_some()
                || raster_cfg.min_mean.is_some()
                || raster_cfg.max_mean.is_some()
                || raster_cfg.valid_coverage_threshold.is_some()
                || raster_cfg.compact_children
            {
                return refuse("a scan without cell filters or compaction");
            }
            let finest = resolutions.iter().copied().max().unwrap_or(0);
            rolled = resolutions.clone();
            rolled.sort_unstable();
            rolled.dedup();
            rolled.retain(|&res| res != finest);
            raster_cfg.resolutions = vec![finest];
            // `auto` could choose another mode for the finest resolution alone.
            raster_cfg.transfer = resolved_mode;
        }
        let time_indices: Vec<usize> = match time_axis {
            None => {
                if config.time_agg.is_fold() {
                    return Err(DggsStreamError::InvalidParameter(
                        "time_agg requires a Zarr cube with a time dimension".into(),
                    ));
                }
                Vec::new()
            }
            Some(tax) => {
                let total = tax.raw_values.len();
                let (s, e) = config.time_range.unwrap_or((0, total));
                if s >= e || e > total {
                    return Err(DggsStreamError::InvalidParameter(format!(
                        "Invalid time_slice [{s}, {e}) for time dimension of length {total}"
                    )));
                }
                (s..e).collect()
            }
        };

        // Every step overlays the same grid: clip each block's cells once.
        if time_indices.len() > 1
            && matches!(resolved_mode, TransferMode::Overlay { .. })
            && !config.ground_area
            && raster_cfg.overlap_cache.is_none()
        {
            raster_cfg.overlap_cache = Some(Arc::new(crate::transfer::OverlapCache::new(
                crate::transfer::DEFAULT_OVERLAP_CACHE_BYTES,
            )));
        }

        let policy = raster_cfg.output_policy();
        if coverage && !rolled.is_empty() {
            // Cells of only NoData lower the coverage of the cells they roll up into.
            // `policy` still decides which rows come out.
            raster_cfg.nodata_policy = NodataPolicy::Emit;
        }
        let batch_size = config.batch_size.max(1);

        // 2D cube: hand off directly to existing single-step batch readers.
        if time_indices.is_empty() {
            let slice_cache = Arc::new(DecodedZarrChunkCache::new(
                Arc::clone(&cube.store),
                cube.array.clone(),
                Arc::clone(&counter),
                default_cache_cap(&raster_cfg, &cube.array),
            ));
            let backend: Arc<dyn ExternalChunkSource> = Arc::new(ZarrSliceBackend {
                cube: Arc::clone(&cube),
                cache: slice_cache,
                time_idx: None,
            });
            let reader = build_chunk_reader(&cube, 1, raster_cfg.apply_scale_offset, backend);
            let mosaic = Arc::new(MosaicReader::from_single_reader(
                reader,
                raster_cfg.bbox,
                raster_cfg.custom_crs.as_deref(),
            )?);

            let (schema, driver) = if config.ground_area {
                let gschema = if is_categorical {
                    categorical_ground_area_schema(raster_cfg.grid, false)
                } else {
                    ground_area_schema(raster_cfg.grid, false)
                };
                let proj: Vec<usize> = (0..gschema.fields.len()).collect();
                let gr = if is_categorical {
                    GroundAreaBatchReader::open_mosaic_categorical(
                        mosaic,
                        &raster_cfg,
                        proj,
                        batch_size,
                        None,
                    )?
                } else {
                    GroundAreaBatchReader::open_mosaic(mosaic, &raster_cfg, proj, batch_size, None)?
                };
                (gr.schema(), ScanDriver::DirectGroundArea(Box::new(gr)))
            } else if is_categorical {
                let streamer = MultiCategoricalHorizonStreamer::new_mosaic(mosaic, &raster_cfg)?;
                let cr = CategoricalBatchReader::from_streamer(
                    streamer,
                    CategoricalFormat::Wide,
                    None,
                    batch_size,
                    None,
                )?;
                (cr.schema(), ScanDriver::DirectCategorical(Box::new(cr)))
            } else {
                let streamer = MultiScanHorizonStreamer::new_mosaic(mosaic, &raster_cfg)?;
                let cr = ContinuousBatchReader::from_streamer(
                    streamer,
                    raster_cfg.quantiles.clone(),
                    None,
                    batch_size,
                    None,
                )?;
                (cr.schema(), ScanDriver::DirectContinuous(Box::new(cr)))
            };

            return Ok(Self {
                statistics,
                include_hex: true,
                cube,
                cfg: config.clone(),
                raster_cfg,
                resolutions,
                rolled,
                policy,
                counter,
                time_indices,
                traversal_used: ZarrTraversal::TimeMajor,
                resolved_mode,
                resolved_transfer,
                schema,
                driver,
                finished: false,
            });
        }

        if is_categorical {
            return Err(DggsStreamError::InvalidParameter(
                "3D+ temporal Zarr cubes currently support continuous variables (kind='continuous')".into(),
            ));
        }

        let t_axis = cube.axes.time_axis.expect("time_axis exists");
        let chunk_t = cube.array.chunks[t_axis].max(1);
        let traversal_used = match config.traversal {
            // Space-major decodes a chunk holding several steps once. With one step per
            // chunk it gains little: overlay overlaps are cached across steps either way
            // (ERA5 hourly: within 15% of time-major's speed, at nearly twice its memory).
            ZarrTraversal::Auto => {
                if time_indices.len() > 1 && chunk_t > 1 {
                    ZarrTraversal::SpaceMajor
                } else {
                    ZarrTraversal::TimeMajor
                }
            }
            explicit => explicit,
        };

        // Multiband scans discard quantile sketches and per-cell covered areas.
        let can_multiband_space_major = !step_by_step
            && !coverage
            && config.rollup != Rollup::EqualArea
            && !(config.statistics.is_some() && raster_cfg.track_quantiles())
            && traversal_used == ZarrTraversal::SpaceMajor
            && !config.ground_area
            && !matches!(resolved_mode, TransferMode::Interpolate(_));

        let bands = group_time_chunks(
            &time_indices,
            chunk_t,
            space_major_time_chunks(&raster_cfg, &cube.array),
        );

        let include_hex = !step_by_step;
        let (schema, driver) = match config.time_agg {
            TimeAgg::None => {
                let mut s = long_continuous_schema(
                    raster_cfg.grid,
                    &policy,
                    config.ground_area,
                    if time_axis.unwrap().values.is_some() {
                        ArrowDataType::Int64
                    } else {
                        ArrowDataType::Float64
                    },
                );
                if let Some(names) = &config.statistics {
                    s.fields.truncate(3);
                    s.fields.extend(
                        statistics
                            .iter()
                            .zip(names)
                            .map(|(stat, name)| stat.field(name, &policy)),
                    );
                    if include_hex {
                        s.fields.push(ColumnField::new(
                            raster_cfg.grid.hex_column_name(),
                            ArrowDataType::Utf8,
                            false,
                        ));
                    }
                } else if !include_hex {
                    s.fields.pop();
                }
                let s = Arc::new(s);
                let drv = if can_multiband_space_major {
                    ScanDriver::LongSpaceMajorBand {
                        band_cursor: 0,
                        bands,
                        active_mb: None,
                        active_rollup: None,
                        active_t_indices: Vec::new(),
                        pending_cont: VecDeque::new(),
                    }
                } else {
                    let parallelism = if !matches!(resolved_mode, TransferMode::AssignCenters)
                        && !config.ground_area
                    {
                        let workers =
                            OverlapParallelism::from_workers(raster_cfg.aggregation_workers)?;
                        (workers.num_threads() > 1).then_some(workers)
                    } else {
                        None
                    };
                    ScanDriver::LongTimeMajor {
                        shared_cache: (traversal_used == ZarrTraversal::SpaceMajor).then(|| {
                            Arc::new(DecodedZarrChunkCache::new(
                                Arc::clone(&cube.store),
                                cube.array.clone(),
                                Arc::clone(&counter),
                                default_cache_cap(&raster_cfg, &cube.array),
                            ))
                        }),
                        parallelism,
                        step_cursor: 0,
                        active_cont: None,
                        active_area: None,
                        pending_cont: VecDeque::new(),
                        ready: VecDeque::new(),
                        failed: None,
                        step_bytes: 0,
                        largest_step: 0,
                    }
                };
                (s, drv)
            }
            TimeAgg::Pool => {
                let s = Arc::new(
                    ColumnSchema::continuous_for(raster_cfg.grid, &[]).with_output_policy(&policy),
                );
                let drv = ScanDriver::FoldAccumulate { folds: None };
                (s, drv)
            }
            TimeAgg::Mean | TimeAgg::Min | TimeAgg::Max | TimeAgg::Sum => {
                let s = Arc::new(fold_scalar_schema(raster_cfg.grid));
                let drv = if can_multiband_space_major && bands.len() == 1 {
                    let (t_start, len) = bands[0];
                    let cache = Arc::new(DecodedZarrChunkCache::new(
                        Arc::clone(&cube.store),
                        cube.array.clone(),
                        Arc::clone(&counter),
                        default_cache_cap(&raster_cfg, &cube.array),
                    ));
                    let streamer =
                        open_band_streamer(&cube, &raster_cfg, resolved_mode, cache, t_start, len)?;
                    ScanDriver::FoldSpaceMajorSingleBand {
                        streamer: Box::new(streamer),
                        agg: config.time_agg,
                        use_sum: matches!(
                            resolved_mode,
                            TransferMode::Overlay {
                                mass_preserve: true,
                                ..
                            }
                        ),
                        min_count: raster_cfg.min_count,
                        min_mean: raster_cfg.min_mean,
                        max_mean: raster_cfg.max_mean,
                    }
                } else {
                    ScanDriver::FoldAccumulate { folds: None }
                };
                (s, drv)
            }
        };

        Ok(Self {
            statistics,
            include_hex,
            cube,
            cfg: config.clone(),
            raster_cfg,
            resolutions,
            rolled,
            policy,
            counter,
            time_indices,
            traversal_used,
            resolved_mode,
            resolved_transfer,
            schema,
            driver,
            finished: false,
        })
    }

    pub fn schema(&self) -> Arc<ColumnSchema> {
        Arc::clone(&self.schema)
    }

    pub fn stats(&self) -> ZarrScanStats {
        ZarrScanStats {
            chunks_read: self.counter.count(),
            time_steps: self.time_indices.len(),
            traversal_used: if matches!(self.driver, ScanDriver::LongTimeMajor { .. })
                || self.cfg.ground_area
                || matches!(self.resolved_mode, TransferMode::Interpolate(_))
            {
                ZarrTraversal::TimeMajor
            } else {
                self.traversal_used
            },
            resolved_transfer: self.resolved_transfer.clone(),
            is_utc_timestamp: self.cube.time.as_ref().is_some_and(|t| t.is_utc_timestamp),
            resolutions: self.resolutions.clone(),
        }
    }
}

/// The rollup of the one resolution `cfg` scans into those of `coarser`, if any.
fn roll_up_to(cfg: &MultiResolutionConfig, coarser: &[u8], rollup: Rollup) -> Option<RollUp> {
    let equal_area = rollup == Rollup::EqualArea;
    (!coarser.is_empty()).then(|| RollUp::new(cfg.grid, cfg.resolutions[0], coarser, equal_area))
}

fn default_cache_cap(cfg: &MultiResolutionConfig, array: &ZarrArrayMeta) -> usize {
    let w = cfg
        .aggregation_workers
        .unwrap_or(4)
        .max(cfg.decode_workers)
        .max(2);
    // One nominal chunk is the minimum working set, even for oversized chunks.
    let slots = cfg.decode_budget_bytes / array.chunk_raw_byte_len().max(1);
    slots.clamp(1, w.saturating_mul(8).clamp(32, 256))
}

/// Partition sorted `time_indices` into contiguous runs of `<= MAX_SPACE_MAJOR_BANDS` steps
/// that touch at most `max_chunks` Zarr time chunks. A run's steps are scanned as the bands
/// of one pass, so each cell's overlaps are computed once for all of them; `max_chunks`
/// bounds the decoded chunks a window needs at once (see [`space_major_time_chunks`]).
fn group_time_chunks(
    time_indices: &[usize],
    chunk_t: usize,
    max_chunks: usize,
) -> Vec<(usize, usize)> {
    let max_chunks = max_chunks.max(1);
    let mut out = Vec::new();
    let mut i = 0;
    while i < time_indices.len() {
        let start = time_indices[i];
        let tc = start / chunk_t;
        let mut len = 1usize;
        while i + len < time_indices.len()
            && len < MAX_SPACE_MAJOR_BANDS
            && time_indices[i + len] == start + len
            && time_indices[i + len] / chunk_t - tc < max_chunks
        {
            len += 1;
        }
        out.push((start, len));
        i += len;
    }
    out
}

/// How many Zarr time chunks one space-major band run may span: a window then needs one
/// decoded chunk per time chunk (two where it straddles a y-chunk boundary), which must fit
/// in the decoded-chunk cache with room for the next window's prefetch.
fn space_major_time_chunks(cfg: &MultiResolutionConfig, array: &ZarrArrayMeta) -> usize {
    (default_cache_cap(cfg, array) / 4).max(1)
}

fn clean_multiband_config(
    base: &MultiResolutionConfig,
    resolved_transfer: TransferMode,
) -> MultiResolutionConfig {
    let mut cfg = base.clone();
    cfg.transfer = resolved_transfer;
    cfg.band = 1;
    cfg.min_count = None;
    cfg.min_mean = None;
    cfg.max_mean = None;
    cfg.min_majority_fraction = None;
    cfg.spectral_formula = None;
    cfg.partition = None;
    cfg.histogram = None;
    cfg.remapper = None;
    cfg.quantiles.clear();
    cfg
}

fn open_band_streamer(
    cube: &Arc<ZarrCubeMetadata>,
    raster_cfg: &MultiResolutionConfig,
    resolved_mode: TransferMode,
    cache: Arc<DecodedZarrChunkCache>,
    t_start: usize,
    t_len: usize,
) -> Result<MultiBandStreamer> {
    assert!(cube.axes.time_axis.is_some(), "time axis required");
    let backend: Arc<dyn ExternalChunkSource> = Arc::new(ZarrTimeChunkBackend {
        cube: Arc::clone(cube),
        cache,
        t_start,
        t_len,
    });
    let reader = build_chunk_reader(cube, t_len as u16, raster_cfg.apply_scale_offset, backend);
    let mb_cfg = clean_multiband_config(raster_cfg, resolved_mode);
    MultiBandStreamer::new(reader, &mb_cfg, Bands::All)
}

fn passes_cont_filters(
    acc: &ContinuousAccumulator,
    policy: &OutputPolicy,
    min_count: Option<f64>,
    min_mean: Option<f64>,
    max_mean: Option<f64>,
) -> bool {
    if acc.count == 0.0 && !policy.emits_nodata() {
        return false;
    }
    if min_count.is_some_and(|mc| acc.count < mc) {
        return false;
    }
    if acc.count > 0.0 {
        let m = acc.mean();
        if min_mean.is_some_and(|lo| m < lo) || max_mean.is_some_and(|hi| m > hi) {
            return false;
        }
    }
    true
}

impl Iterator for ZarrBatchReader {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        let batch_size = self.cfg.batch_size.max(1);
        let res = match &mut self.driver {
            ScanDriver::DirectContinuous(r) => match r.next() {
                Some(v) => v.map(Some),
                None => Ok(None),
            },
            ScanDriver::DirectCategorical(r) => match r.next() {
                Some(v) => v.map(Some),
                None => Ok(None),
            },
            ScanDriver::DirectGroundArea(r) => match r.next() {
                Some(v) => v.map(Some),
                None => Ok(None),
            },
            ScanDriver::LongTimeMajor { .. } | ScanDriver::LongSpaceMajorBand { .. } => {
                self.next_long_batch(batch_size)
            }
            ScanDriver::FoldSpaceMajorSingleBand { .. } => {
                self.next_fold_single_band_batch(batch_size)
            }
            ScanDriver::FoldAccumulate { .. } => self.next_fold_accumulate_batch(batch_size),
        };
        match res {
            Ok(Some(batch)) => Some(Ok(batch)),
            Ok(None) => {
                self.finished = true;
                None
            }
            Err(err) => {
                self.finished = true;
                Some(Err(err))
            }
        }
    }
}

impl ZarrBatchReader {
    fn open_single_step_reader(
        cube: &Arc<ZarrCubeMetadata>,
        raster_cfg: &MultiResolutionConfig,
        counter: &Arc<ZarrChunkCounter>,
        t_idx: usize,
        shared_cache: Option<&Arc<DecodedZarrChunkCache>>,
    ) -> Result<GeoTiffStreamReader> {
        let cache = match shared_cache {
            Some(c) => Arc::clone(c),
            None => Arc::new(DecodedZarrChunkCache::new(
                Arc::clone(&cube.store),
                cube.array.clone(),
                Arc::clone(counter),
                default_cache_cap(raster_cfg, &cube.array),
            )),
        };
        let backend: Arc<dyn ExternalChunkSource> = Arc::new(ZarrSliceBackend {
            cube: Arc::clone(cube),
            cache,
            time_idx: Some(t_idx),
        });
        Ok(build_chunk_reader(
            cube,
            1,
            raster_cfg.apply_scale_offset,
            backend,
        ))
    }

    fn time_column(axis: &TimeAxis, indices: impl Iterator<Item = usize>) -> ColumnArray {
        match &axis.values {
            Some(values) => ColumnArray::Int64 {
                values: indices.map(|i| values[i]).collect(),
                validity: None,
            },
            None => ColumnArray::Float64 {
                values: indices.map(|i| axis.raw_values[i]).collect(),
                validity: None,
            },
        }
    }

    /// One batch of the rows of `rows`, slice after slice.
    fn build_long_cont_batch(
        statistics: &[Statistic],
        include_hex: bool,
        schema: &Arc<ColumnSchema>,
        policy: &OutputPolicy,
        axis: &TimeAxis,
        rows: &[&[LongContRow]],
    ) -> Result<RecordBatch> {
        let n = rows.iter().map(|part| part.len()).sum();
        let rows = || rows.iter().copied().flatten();
        if !statistics.is_empty() {
            let mut columns = vec![
                ColumnArray::UInt64 {
                    values: rows().map(|r| r.cell).collect(),
                    validity: None,
                },
                ColumnArray::UInt8 {
                    values: rows().map(|r| r.res).collect(),
                    validity: None,
                },
                Self::time_column(axis, rows().map(|r| r.time)),
            ];
            columns.extend(statistics.iter().map(|stat| stat.column(n, rows(), policy)));
            if include_hex {
                columns.push(ColumnArray::CellHex(rows().map(|r| r.cell).collect()));
            }
            return RecordBatch::try_new(Arc::clone(schema), columns);
        }
        let mut cell_ids = Vec::with_capacity(n);
        let mut resolutions = Vec::with_capacity(n);
        let mut times = Vec::with_capacity(n);
        let mut counts = Vec::with_capacity(n);
        let mut sums = Vec::with_capacity(n);
        let mut means = Vec::with_capacity(n);
        let mut mean_valid = Vec::with_capacity(n);
        let mut stddevs = Vec::with_capacity(n);
        let mut stddev_valid = Vec::with_capacity(n);
        let mut mins = Vec::with_capacity(n);
        let mut min_valid = Vec::with_capacity(n);
        let mut maxs = Vec::with_capacity(n);
        let mut max_valid = Vec::with_capacity(n);

        for row in rows() {
            let ContinuousStats {
                mean,
                stddev,
                count,
                min,
                max,
                sum,
            } = policy.continuous(&row.acc);
            cell_ids.push(row.cell);
            resolutions.push(row.res);
            times.push(row.time);
            counts.push(count);
            sums.push(sum);
            mean_valid.push(mean.is_some());
            means.push(mean.unwrap_or(0.0));
            stddev_valid.push(stddev.is_some());
            stddevs.push(stddev.unwrap_or(0.0));
            min_valid.push(min.is_some());
            mins.push(min.unwrap_or(0.0));
            max_valid.push(max.is_some());
            maxs.push(max.unwrap_or(0.0));
        }
        let null_opt = |valid: Vec<bool>| valid.iter().any(|&v| !v).then_some(valid);

        let hex_cells = include_hex.then(|| cell_ids.clone());
        let mut columns = vec![
            ColumnArray::UInt64 {
                values: cell_ids,
                validity: None,
            },
            ColumnArray::UInt8 {
                values: resolutions,
                validity: None,
            },
            Self::time_column(axis, times.into_iter()),
            ColumnArray::Float64 {
                values: counts,
                validity: None,
            },
            ColumnArray::Float64 {
                values: sums,
                validity: None,
            },
            ColumnArray::Float64 {
                values: means,
                validity: null_opt(mean_valid),
            },
            ColumnArray::Float64 {
                values: stddevs,
                validity: Some(stddev_valid),
            },
            ColumnArray::Float64 {
                values: mins,
                validity: null_opt(min_valid),
            },
            ColumnArray::Float64 {
                values: maxs,
                validity: null_opt(max_valid),
            },
        ];
        if let Some(hex_cells) = hex_cells {
            columns.push(ColumnArray::CellHex(hex_cells));
        }
        RecordBatch::try_new(Arc::clone(schema), columns)
    }

    /// Reorder a `GroundAreaBatchReader` batch (`index, hex, res, pixel_count, area, wsum, wmean`)
    /// into the long ground-area schema with a constant `time` column spliced at index 2.
    fn splice_time_into_ground_area_batch(
        schema: &Arc<ColumnSchema>,
        ga_batch: RecordBatch,
        axis: &TimeAxis,
        time_val: usize,
    ) -> Result<RecordBatch> {
        let nrows = ga_batch.num_rows;
        let cols = ga_batch.columns;
        // GroundArea schema order without WKB: [0: index, 1: hex, 2: resolution, 3: pixel_count, 4: area, 5: wsum, 6: wmean]
        let reordered = vec![
            cols[0].clone(),
            cols[2].clone(),
            Self::time_column(axis, std::iter::repeat_n(time_val, nrows)),
            cols[3].clone(),
            cols[4].clone(),
            cols[5].clone(),
            cols[6].clone(),
            cols[1].clone(),
        ];
        RecordBatch::try_new(Arc::clone(schema), reordered)
    }

    fn build_fold_scalar_batch(
        schema: &Arc<ColumnSchema>,
        policy: &OutputPolicy,
        rows: &[(u8, u64, f64, u64)],
    ) -> Result<RecordBatch> {
        let n = rows.len();
        let mut cell_ids = Vec::with_capacity(n);
        let mut resolutions = Vec::with_capacity(n);
        let mut values = Vec::with_capacity(n);
        let mut tcounts = Vec::with_capacity(n);
        for &(res, cell, val, cnt) in rows {
            cell_ids.push(cell);
            resolutions.push(res);
            values.push(policy.round(val));
            tcounts.push(cnt);
        }
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                ColumnArray::UInt64 {
                    values: cell_ids.clone(),
                    validity: None,
                },
                ColumnArray::UInt8 {
                    values: resolutions,
                    validity: None,
                },
                ColumnArray::Float64 {
                    values,
                    validity: None,
                },
                ColumnArray::UInt64 {
                    values: tcounts,
                    validity: None,
                },
                ColumnArray::CellHex(cell_ids),
            ],
        )
    }

    fn next_long_batch(&mut self, batch_size: usize) -> Result<Option<RecordBatch>> {
        let axis = self.cube.time.as_ref().expect("time axis");
        match &mut self.driver {
            ScanDriver::LongTimeMajor {
                shared_cache,
                parallelism,
                step_cursor,
                active_cont,
                active_area,
                pending_cont,
                ready,
                failed,
                step_bytes,
                largest_step,
            } => loop {
                if self.cfg.ground_area {
                    if active_area.is_none() {
                        if *step_cursor >= self.time_indices.len() {
                            return Ok(None);
                        }
                        let t_idx = self.time_indices[*step_cursor];
                        let reader = Self::open_single_step_reader(
                            &self.cube,
                            &self.raster_cfg,
                            &self.counter,
                            t_idx,
                            shared_cache.as_ref(),
                        )?;
                        let mosaic = Arc::new(MosaicReader::from_single_reader(
                            reader,
                            self.raster_cfg.bbox,
                            self.raster_cfg.custom_crs.as_deref(),
                        )?);
                        let gschema = ground_area_schema(self.raster_cfg.grid, false);
                        let proj: Vec<usize> = (0..gschema.fields.len()).collect();
                        *active_area = Some(GroundAreaBatchReader::open_mosaic(
                            mosaic,
                            &self.raster_cfg,
                            proj,
                            batch_size,
                            None,
                        )?);
                    }
                    if let Some(ga_reader) = active_area.as_mut() {
                        match ga_reader.next() {
                            Some(Ok(batch)) => {
                                let t_val = self.time_indices[*step_cursor];
                                return Ok(Some(Self::splice_time_into_ground_area_batch(
                                    &self.schema,
                                    batch,
                                    axis,
                                    t_val,
                                )?));
                            }
                            Some(Err(e)) => return Err(e),
                            None => {
                                *active_area = None;
                                *step_cursor += 1;
                            }
                        }
                    }
                } else {
                    if let Some(batch) = ready.pop_front() {
                        return Ok(Some(batch));
                    }
                    if pending_cont.len() >= batch_size {
                        let out: Vec<LongContRow> = pending_cont.drain(..batch_size).collect();
                        return Ok(Some(Self::build_long_cont_batch(
                            &self.statistics,
                            self.include_hex,
                            &self.schema,
                            &self.policy,
                            axis,
                            &[&out],
                        )?));
                    }
                    if let Some(err) = failed.take() {
                        return Err(err);
                    }
                    let scan = StepScan {
                        cube: &self.cube,
                        raster_cfg: &self.raster_cfg,
                        counter: &self.counter,
                        policy: &self.policy,
                        statistics: &self.statistics,
                        resolved_mode: self.resolved_mode,
                        rolled: &self.rolled,
                        rollup: self.cfg.rollup,
                    };
                    if active_cont.is_none() {
                        if *step_cursor >= self.time_indices.len() {
                            if pending_cont.is_empty() {
                                return Ok(None);
                            }
                            let out: Vec<LongContRow> = pending_cont.drain(..).collect();
                            return Ok(Some(Self::build_long_cont_batch(
                                &self.statistics,
                                self.include_hex,
                                &self.schema,
                                &self.policy,
                                axis,
                                &[&out],
                            )?));
                        }
                        // The first step runs alone: it fills the overlap cache, streams
                        // the first rows early and shows how large a step's output is.
                        let left = &self.time_indices[*step_cursor..];
                        if *step_cursor > 0 && left.len() > 1 {
                            if let Some(workers) =
                                parallelism.as_ref().filter(|w| w.can_run_parallel())
                            {
                                let n = workers.num_threads().min(left.len()).min(
                                    scan.steps_within_budget(
                                        *largest_step,
                                        shared_cache.as_deref(),
                                    ),
                                );
                                if n > 1 {
                                    let capacity = *largest_step / (2 * size_of::<LongContRow>());
                                    let steps = workers.install(|| {
                                        left[..n]
                                            .par_iter()
                                            .with_max_len(1)
                                            .map(|&t| {
                                                scan.collect(
                                                    t,
                                                    batch_size,
                                                    capacity,
                                                    shared_cache.as_ref(),
                                                )
                                            })
                                            .collect::<Vec<_>>()
                                    });
                                    *step_cursor += n;
                                    let mut parts = vec![Vec::from(std::mem::take(pending_cont))];
                                    for step in steps {
                                        *largest_step = (*largest_step).max(step.bytes);
                                        parts.push(step.rows);
                                        if step.error.is_some() {
                                            // Later steps are dropped, as if never read.
                                            *failed = step.error;
                                            *step_cursor = self.time_indices.len();
                                            break;
                                        }
                                    }
                                    let (batches, rest) = split_rows(&parts, batch_size);
                                    *ready = workers.install(|| {
                                        batches
                                            .par_iter()
                                            .map(|rows| {
                                                Self::build_long_cont_batch(
                                                    &self.statistics,
                                                    self.include_hex,
                                                    &self.schema,
                                                    &self.policy,
                                                    axis,
                                                    rows,
                                                )
                                            })
                                            .collect::<Result<VecDeque<_>>>()
                                    })?;
                                    // The last rows wait for the next steps' to fill a batch.
                                    for (part, start) in parts.iter_mut().zip(rest) {
                                        pending_cont.extend(part.drain(start..));
                                    }
                                    workers.install(|| parts.into_par_iter().for_each(drop));
                                    continue;
                                }
                            }
                        }
                        let t_idx = self.time_indices[*step_cursor];
                        *active_cont = Some(scan.open(t_idx, shared_cache.as_ref())?);
                        *step_bytes = 0;
                    }
                    let time = self.time_indices[*step_cursor];
                    let reader = active_cont.as_mut().expect("opened time step");
                    let before = pending_cont.len();
                    let done = scan.read(reader, time, batch_size, pending_cont)?;
                    *step_bytes += pending_cont
                        .range(before..)
                        .map(LongContRow::bytes)
                        .sum::<usize>();
                    if done {
                        *active_cont = None;
                        *step_cursor += 1;
                        *largest_step = (*largest_step).max(*step_bytes);
                    }
                }
            },
            ScanDriver::LongSpaceMajorBand {
                band_cursor,
                bands,
                active_mb,
                active_rollup,
                active_t_indices,
                pending_cont,
            } => loop {
                if pending_cont.len() >= batch_size {
                    let out: Vec<LongContRow> = pending_cont.drain(..batch_size).collect();
                    return Ok(Some(Self::build_long_cont_batch(
                        &self.statistics,
                        self.include_hex,
                        &self.schema,
                        &self.policy,
                        axis,
                        &[&out],
                    )?));
                }
                if active_mb.is_none() {
                    if *band_cursor >= bands.len() {
                        if pending_cont.is_empty() {
                            return Ok(None);
                        }
                        let out: Vec<LongContRow> = pending_cont.drain(..).collect();
                        return Ok(Some(Self::build_long_cont_batch(
                            &self.statistics,
                            self.include_hex,
                            &self.schema,
                            &self.policy,
                            axis,
                            &[&out],
                        )?));
                    }
                    let (t_start, len) = bands[*band_cursor];
                    let cache = Arc::new(DecodedZarrChunkCache::new(
                        Arc::clone(&self.cube.store),
                        self.cube.array.clone(),
                        Arc::clone(&self.counter),
                        default_cache_cap(&self.raster_cfg, &self.cube.array),
                    ));
                    let mb = open_band_streamer(
                        &self.cube,
                        &self.raster_cfg,
                        self.resolved_mode,
                        cache,
                        t_start,
                        len,
                    )?;
                    *active_mb = Some(mb);
                    *active_rollup = roll_up_to(&self.raster_cfg, &self.rolled, self.cfg.rollup);
                    *active_t_indices = (t_start..t_start + len).collect();
                }
                if let Some(mb) = active_mb.as_mut() {
                    let recs: Vec<MultiBandRecord> =
                        mb.fetch_next_batch((batch_size / active_t_indices.len().max(1)).max(64))?;
                    let mut push = |row: LongContRow| {
                        if passes_cont_filters(
                            &row.acc,
                            &self.policy,
                            self.raster_cfg.min_count,
                            self.raster_cfg.min_mean,
                            self.raster_cfg.max_mean,
                        ) {
                            pending_cont.push_back(row);
                        }
                    };
                    let done = recs.is_empty();
                    for rec in recs {
                        if let Some(rollup) = active_rollup {
                            let parts = rec.statistics.iter().map(|acc| (acc, 0.));
                            rollup.add(rec.cell_id, parts, &mut |res, cell, parts| {
                                rolled_rows(res, cell, parts, active_t_indices).for_each(&mut push);
                            });
                        }
                        for (acc, &time) in rec.statistics.into_iter().zip(&*active_t_indices) {
                            push(LongContRow {
                                res: rec.resolution,
                                cell: rec.cell_id,
                                time,
                                covered: 0.,
                                acc,
                            });
                        }
                    }
                    if done {
                        if let Some(rollup) = active_rollup {
                            rollup.finish(&mut |res, cell, parts| {
                                rolled_rows(res, cell, parts, active_t_indices).for_each(&mut push);
                            });
                        }
                        *active_mb = None;
                        *band_cursor += 1;
                    }
                }
            },
            _ => unreachable!(),
        }
    }

    fn next_fold_single_band_batch(&mut self, batch_size: usize) -> Result<Option<RecordBatch>> {
        let ScanDriver::FoldSpaceMajorSingleBand {
            streamer,
            agg,
            use_sum,
            min_count,
            min_mean,
            max_mean,
        } = &mut self.driver
        else {
            unreachable!();
        };
        let mut rows = Vec::with_capacity(batch_size.min(4096));
        while rows.len() < batch_size {
            let chunk = streamer.fetch_next_batch(batch_size - rows.len())?;
            if chunk.is_empty() {
                break;
            }
            for rec in chunk {
                let mut fold: Option<ScalarTimeFold> = None;
                for acc in &rec.statistics {
                    if acc.count <= 0.0
                        || !passes_cont_filters(
                            acc,
                            &OutputPolicy::default(),
                            *min_count,
                            *min_mean,
                            *max_mean,
                        )
                    {
                        continue;
                    }
                    let val = if *use_sum { acc.sum } else { acc.mean() };
                    if !val.is_finite() {
                        continue;
                    }
                    match fold.as_mut() {
                        Some(f) => f.update(*agg, val),
                        None => fold = Some(ScalarTimeFold::from_first(val)),
                    }
                }
                if let Some(f) = fold {
                    rows.push((rec.resolution, rec.cell_id, f.finalize(*agg), f.count));
                }
            }
        }
        if rows.is_empty() {
            Ok(None)
        } else {
            Ok(Some(Self::build_fold_scalar_batch(
                &self.schema,
                &self.policy,
                &rows,
            )?))
        }
    }

    fn next_fold_accumulate_batch(&mut self, batch_size: usize) -> Result<Option<RecordBatch>> {
        let ScanDriver::FoldAccumulate { folds } = &mut self.driver else {
            unreachable!()
        };
        if folds.is_none() {
            let mut output = Folds::default();
            let agg = self.cfg.time_agg;
            let t_axis = self.cube.axes.time_axis.expect("time axis");
            let ct = self.cube.array.chunks[t_axis].max(1);
            let shared_cache = if self.traversal_used == ZarrTraversal::SpaceMajor {
                Some(Arc::new(DecodedZarrChunkCache::new(
                    Arc::clone(&self.cube.store),
                    self.cube.array.clone(),
                    Arc::clone(&self.counter),
                    default_cache_cap(&self.raster_cfg, &self.cube.array),
                )))
            } else {
                None
            };

            let resolved = self.resolved_mode;
            let use_multiband = self.traversal_used == ZarrTraversal::SpaceMajor
                && !self.cfg.ground_area
                && !matches!(resolved, TransferMode::Interpolate(_));
            let use_sum = matches!(
                resolved,
                TransferMode::Overlay {
                    mass_preserve: true,
                    ..
                }
            );

            if use_multiband {
                let bands = group_time_chunks(
                    &self.time_indices,
                    ct,
                    space_major_time_chunks(&self.raster_cfg, &self.cube.array),
                );
                for (t_start, len) in bands {
                    let cache = shared_cache.as_ref().expect("cache").clone();
                    let mut mb = open_band_streamer(
                        &self.cube,
                        &self.raster_cfg,
                        resolved,
                        cache,
                        t_start,
                        len,
                    )?;
                    loop {
                        let chunk = mb.fetch_next_batch(4096)?;
                        if chunk.is_empty() {
                            break;
                        }
                        for rec in chunk {
                            for acc in &rec.statistics {
                                if !passes_cont_filters(
                                    acc,
                                    &OutputPolicy::default(),
                                    self.raster_cfg.min_count,
                                    self.raster_cfg.min_mean,
                                    self.raster_cfg.max_mean,
                                ) || acc.count <= 0.0
                                {
                                    continue;
                                }
                                let key = (rec.resolution, rec.cell_id);
                                if agg == TimeAgg::Pool {
                                    output.add(&self.raster_cfg, key, acc)?;
                                } else {
                                    let val = if use_sum { acc.sum } else { acc.mean() };
                                    if val.is_finite() {
                                        output.add(
                                            &self.raster_cfg,
                                            key,
                                            &ContinuousAccumulator::new(val),
                                        )?;
                                    }
                                }
                            }
                        }
                    }
                }
            } else {
                for &t_idx in &self.time_indices {
                    let reader = Self::open_single_step_reader(
                        &self.cube,
                        &self.raster_cfg,
                        &self.counter,
                        t_idx,
                        shared_cache.as_ref(),
                    )?;
                    let mosaic = Arc::new(MosaicReader::from_single_reader(
                        reader,
                        self.raster_cfg.bbox,
                        self.raster_cfg.custom_crs.as_deref(),
                    )?);
                    if self.cfg.ground_area {
                        let gschema = ground_area_schema(self.raster_cfg.grid, false);
                        let proj: Vec<usize> = (0..gschema.fields.len()).collect();
                        let ga_reader = GroundAreaBatchReader::open_mosaic(
                            mosaic,
                            &self.raster_cfg,
                            proj,
                            4096,
                            None,
                        )?;
                        let val_col = if use_sum {
                            "area_weighted_sum"
                        } else {
                            "area_weighted_mean"
                        };
                        for batch_res in ga_reader {
                            let batch = batch_res?;
                            let id_col_name = self.raster_cfg.grid.index_column_name();
                            let cells = match batch.column_by_name(id_col_name).unwrap() {
                                ColumnArray::UInt64 { values, .. } => values,
                                _ => unreachable!(),
                            };
                            let ress = match batch.column_by_name("resolution").unwrap() {
                                ColumnArray::UInt8 { values, .. } => values,
                                _ => unreachable!(),
                            };
                            let vals = match batch.column_by_name(val_col).unwrap() {
                                ColumnArray::Float64 { values, .. } => values,
                                _ => unreachable!(),
                            };
                            for i in 0..cells.len() {
                                let v = vals[i];
                                if v.is_finite() {
                                    output.add(
                                        &self.raster_cfg,
                                        (ress[i], cells[i]),
                                        &ContinuousAccumulator::new(v),
                                    )?;
                                }
                            }
                        }
                    } else {
                        let mut streamer =
                            MultiScanHorizonStreamer::new_mosaic(mosaic, &self.raster_cfg)?;
                        loop {
                            let chunk = streamer.fetch_next_batch(4096)?;
                            if chunk.is_empty() {
                                break;
                            }
                            for rec in chunk {
                                if rec.accumulator.count <= 0.0 {
                                    continue;
                                }
                                let key = (rec.resolution, rec.cell_id);
                                if agg == TimeAgg::Pool {
                                    output.add(&self.raster_cfg, key, &rec.accumulator)?;
                                } else {
                                    let val = if use_sum {
                                        rec.accumulator.sum
                                    } else {
                                        rec.accumulator.mean()
                                    };
                                    if val.is_finite() {
                                        output.add(
                                            &self.raster_cfg,
                                            key,
                                            &ContinuousAccumulator::new(val),
                                        )?;
                                    }
                                }
                            }
                        }
                    }
                }
            }

            *folds = Some(output);
        }

        let folds = folds.as_mut().unwrap();
        let mut pooled = Vec::new();
        let mut values = Vec::new();
        for _ in 0..batch_size {
            let Some((resolution, cell_id, accumulator)) = folds.next_row()? else {
                break;
            };
            if self.cfg.time_agg == TimeAgg::Pool {
                pooled.push(crate::aggregator::multi_horizon::MultiContinuousRecord {
                    resolution,
                    cell_id,
                    accumulator,
                });
            } else {
                values.push((
                    resolution,
                    cell_id,
                    scalar(self.cfg.time_agg, &accumulator),
                    accumulator.count as u64,
                ));
            }
        }
        if !pooled.is_empty() {
            RecordBatch::from_continuous_records_with(
                self.raster_cfg.grid,
                &self.policy,
                &pooled,
                &[],
                None,
            )
            .map(Some)
        } else if !values.is_empty() {
            Self::build_fold_scalar_batch(&self.schema, &self.policy, &values).map(Some)
        } else {
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::write::ZlibEncoder;
    use flate2::Compression;
    use std::collections::HashMap;
    use std::fs;
    use std::io::Write;
    use tempfile::TempDir;

    fn write_f64_raw(path: &std::path::Path, vals: &[f64]) {
        let bytes: Vec<u8> = vals.iter().flat_map(|v| v.to_le_bytes()).collect();
        fs::write(path, bytes).unwrap();
    }

    fn zlib_compress(raw: &[u8]) -> Vec<u8> {
        let mut e = ZlibEncoder::new(Vec::new(), Compression::fast());
        e.write_all(raw).unwrap();
        e.finish().unwrap()
    }

    #[allow(clippy::too_many_arguments)]
    fn build_v2_cube(
        dir: &std::path::Path,
        times: &[f64],
        lats: &[f64],
        lons: &[f64],
        chunks: [usize; 3],
        data: &[f32],
        fill: Option<f32>,
        extra_gm: Option<(&str, serde_json::Value)>,
    ) {
        fs::write(dir.join(".zgroup"), br#"{"zarr_format":2}"#).unwrap();
        for name in ["time", "lat", "lon", "t2m"] {
            fs::create_dir_all(dir.join(name)).unwrap();
        }
        fs::write(
            dir.join("time/.zarray"),
            format!(
                r#"{{"zarr_format":2,"shape":[{}],"chunks":[{}],"dtype":"<f8","compressor":null,"fill_value":null,"filters":null,"order":"C"}}"#,
                times.len(),
                times.len()
            ),
        )
        .unwrap();
        fs::write(
            dir.join("time/.zattrs"),
            br#"{"_ARRAY_DIMENSIONS":["time"],"units":"days since 2025-01-01","calendar":"proleptic_gregorian"}"#,
        )
        .unwrap();
        write_f64_raw(&dir.join("time/0"), times);

        fs::write(
            dir.join("lat/.zarray"),
            format!(
                r#"{{"zarr_format":2,"shape":[{}],"chunks":[{}],"dtype":"<f8","compressor":null,"fill_value":null,"filters":null,"order":"C"}}"#,
                lats.len(),
                lats.len()
            ),
        )
        .unwrap();
        fs::write(
            dir.join("lat/.zattrs"),
            br#"{"_ARRAY_DIMENSIONS":["lat"],"units":"degrees_north"}"#,
        )
        .unwrap();
        write_f64_raw(&dir.join("lat/0"), lats);

        fs::write(
            dir.join("lon/.zarray"),
            format!(
                r#"{{"zarr_format":2,"shape":[{}],"chunks":[{}],"dtype":"<f8","compressor":null,"fill_value":null,"filters":null,"order":"C"}}"#,
                lons.len(),
                lons.len()
            ),
        )
        .unwrap();
        fs::write(
            dir.join("lon/.zattrs"),
            br#"{"_ARRAY_DIMENSIONS":["lon"],"units":"degrees_east"}"#,
        )
        .unwrap();
        write_f64_raw(&dir.join("lon/0"), lons);

        let fill_json = match fill {
            Some(v) => serde_json::json!(v),
            None => serde_json::json!("NaN"),
        };
        let zarray = serde_json::json!({
            "zarr_format": 2,
            "shape": [times.len(), lats.len(), lons.len()],
            "chunks": chunks,
            "dtype": "<f4",
            "compressor": {"id": "zlib", "level": 1},
            "fill_value": fill_json,
            "filters": null,
            "order": "C"
        });
        fs::write(
            dir.join("t2m/.zarray"),
            serde_json::to_vec(&zarray).unwrap(),
        )
        .unwrap();
        let mut t2m_attrs = serde_json::json!({
            "_ARRAY_DIMENSIONS": ["time", "lat", "lon"],
            "units": "K"
        });
        if let Some((gm_name, gm_attrs)) = extra_gm {
            t2m_attrs
                .as_object_mut()
                .unwrap()
                .insert("grid_mapping".into(), serde_json::json!(gm_name));
            fs::create_dir_all(dir.join(gm_name)).unwrap();
            fs::write(
                dir.join(format!("{gm_name}/.zarray")),
                br#"{"zarr_format":2,"shape":[1],"chunks":[1],"dtype":"|u1","compressor":null,"fill_value":0,"filters":null,"order":"C"}"#,
            )
            .unwrap();
            fs::write(
                dir.join(format!("{gm_name}/.zattrs")),
                serde_json::to_vec(&gm_attrs).unwrap(),
            )
            .unwrap();
        }
        fs::write(
            dir.join("t2m/.zattrs"),
            serde_json::to_vec(&t2m_attrs).unwrap(),
        )
        .unwrap();

        let (nt, ny, nx) = (times.len(), lats.len(), lons.len());
        let (ct, cy, cx) = (chunks[0], chunks[1], chunks[2]);
        for tc in 0..nt.div_ceil(ct) {
            for yc in 0..ny.div_ceil(cy) {
                for xc in 0..nx.div_ceil(cx) {
                    let mut raw = Vec::with_capacity(ct * cy * cx * 4);
                    for dt in 0..ct {
                        let t = tc * ct + dt;
                        for dy in 0..cy {
                            let y = yc * cy + dy;
                            for dx in 0..cx {
                                let x = xc * cx + dx;
                                let val = if t < nt && y < ny && x < nx {
                                    data[(t * ny + y) * nx + x]
                                } else {
                                    f32::NAN
                                };
                                raw.extend_from_slice(&val.to_le_bytes());
                            }
                        }
                    }
                    fs::write(dir.join(format!("t2m/{tc}.{yc}.{xc}")), zlib_compress(&raw))
                        .unwrap();
                }
            }
        }
    }

    fn collect_long_map(batches: Vec<RecordBatch>, grid: GridKind) -> HashMap<(u64, i64), f64> {
        let idx_col = grid.index_column_name();
        let mut map = HashMap::new();
        for b in batches {
            let cells = match b.column_by_name(idx_col).unwrap() {
                ColumnArray::UInt64 { values, .. } => values,
                _ => unreachable!(),
            };
            let times = match b.column_by_name("time").unwrap() {
                ColumnArray::Int64 { values, .. } => values,
                _ => unreachable!(),
            };
            let means = match b.column_by_name("mean").unwrap() {
                ColumnArray::Float64 { values, .. } => values,
                _ => unreachable!(),
            };
            for i in 0..cells.len() {
                map.insert((cells[i], times[i]), means[i]);
            }
        }
        map
    }

    #[test]
    fn weighted_projection_uses_sample_variance_and_population_rms() {
        let mut acc = ContinuousAccumulator::default();
        acc.update_weighted(2., 0.25);
        acc.update_weighted(6., 0.75);
        let rows = [acc, ContinuousAccumulator::default()].map(|acc| LongContRow {
            res: 0,
            cell: 0,
            time: 0,
            acc,
            covered: 2.,
        });
        let policy = OutputPolicy::default();
        for (stat, expected) in [
            (Statistic::Variance, 8.),
            (Statistic::Rms, 28f64.sqrt()),
            (Statistic::Coverage, 0.5),
        ] {
            let ColumnArray::Float64 { values, validity } =
                stat.column(rows.len(), rows.iter(), &policy)
            else {
                panic!()
            };
            assert!((values[0] - expected).abs() < 1e-12);
            if stat == Statistic::Coverage {
                assert_eq!(values[1], 0.);
            } else {
                assert_eq!(validity, Some(vec![true, false]));
            }
        }
    }

    #[test]
    fn projected_statistics_match_full_overlay() {
        let dir = TempDir::new().unwrap();
        let data: Vec<f32> = (0..96)
            .map(|v| if v % 7 == 0 { -999. } else { v as f32 })
            .collect();
        build_v2_cube(
            dir.path(),
            &[0., 1.],
            &[53., 52., 51., 50., 49., 48.],
            &[0., 1., 2., 3., 4., 5., 6., 7.],
            [1, 6, 8],
            &data,
            Some(-999.),
            None,
        );
        let mut cfg = ZarrScanConfig {
            raster: MultiResolutionConfig::single(5),
            res_spec: None,
            batch_size: 17,
            ..Default::default()
        };
        cfg.raster.grid = GridKind::Healpix;
        cfg.raster.transfer = TransferMode::OVERLAY;
        let open = |cfg: &ZarrScanConfig| {
            scan_zarr(dir.path().to_str().unwrap(), &ZarrOpenOptions::new(), cfg)
        };
        let read = |cfg: &ZarrScanConfig| open(cfg).unwrap().collect::<Result<Vec<_>>>().unwrap();
        let full = read(&cfg);
        assert!(!full.is_empty());
        for names in [
            vec!["mean", "sum", "count"],
            vec!["mean", "coverage"],
            vec!["max", "mean", "min", "stddev", "variance", "rms"],
        ] {
            cfg.statistics = Some(names.iter().map(|s| s.to_string()).collect());
            let projected = read(&cfg);
            assert_eq!(projected.len(), full.len());
            for (got, expected) in projected.iter().zip(&full) {
                assert_eq!(got.columns.len(), names.len() + 4);
                assert_eq!(got.columns[..3], expected.columns[..3]);
                for (idx, name) in names.iter().enumerate() {
                    assert_eq!(got.schema.fields[idx + 3].name, *name);
                    if let Some(ColumnArray::Float64 { values, .. }) = expected.column_by_name(name)
                    {
                        let ColumnArray::Float64 { values: actual, .. } = &got.columns[idx + 3]
                        else {
                            panic!()
                        };
                        assert_eq!(actual, values);
                    }
                }
            }
        }
        cfg.traversal = ZarrTraversal::SpaceMajor;
        cfg.statistics = Some(
            ["mean", "coverage", "median", "p95"]
                .map(String::from)
                .to_vec(),
        );
        let general = read(&cfg);
        assert!(!general.is_empty());
        cfg.statistics = Some(vec!["mean".into(), "coverage".into()]);
        let basic = read(&cfg);
        assert_eq!(general.len(), basic.len());
        for (a, b) in general.iter().zip(&basic) {
            let ColumnArray::Float64 { values: left, .. } = &a.columns[4] else {
                panic!()
            };
            let ColumnArray::Float64 { values: right, .. } = &b.columns[4] else {
                panic!()
            };
            assert_eq!(left.len(), right.len());
            assert!(left.iter().zip(right).all(|(x, y)| (x - y).abs() < 1e-12));
        }
        let mut partial = false;
        for b in general {
            let values = |name: &str| match b.column_by_name(name).unwrap() {
                ColumnArray::Float64 { values, validity } => {
                    assert!(validity.is_none());
                    values
                }
                _ => panic!(),
            };
            for &v in values("coverage") {
                assert!((0.0..=1.0).contains(&v));
                partial |= v > 0.0 && v < 0.99;
            }
            for (median, p95) in values("median").iter().zip(values("p95")) {
                assert!(median <= p95);
            }
        }
        assert!(partial);
        for bad in [vec![], vec!["mean", "mean"], vec!["unknown"], vec!["p120"]] {
            cfg.statistics = Some(bad.into_iter().map(String::from).collect());
            assert!(open(&cfg).is_err());
        }
    }

    #[test]
    fn flat_overlay_matches_span_replay_for_single_and_batched_steps() {
        let dir = TempDir::new().unwrap();
        let lats: Vec<_> = (0..12).map(|i| 52. - f64::from(i)).collect();
        let lons: Vec<_> = (0..24).map(f64::from).collect();
        let data: Vec<_> = (0..4 * 12 * 24)
            .map(|i| {
                if i % 13 == 0 || i < 288 {
                    -999.
                } else {
                    (i % 71) as f32 * 0.25 - 6.0
                }
            })
            .collect();
        build_v2_cube(
            dir.path(),
            &[0., 1., 2., 3.],
            &lats,
            &lons,
            [1, 12, 24],
            &data,
            Some(-999.),
            None,
        );
        let mut cfg = ZarrScanConfig {
            raster: MultiResolutionConfig::single(5),
            res_spec: None,
            batch_size: 31,
            ..Default::default()
        };
        cfg.raster.grid = GridKind::Healpix;
        cfg.raster.transfer = TransferMode::OVERLAY;
        cfg.raster.nodata_policy = NodataPolicy::Emit;
        let read = |mut cfg: ZarrScanConfig, reference: bool| {
            let mut cache = crate::transfer::OverlapCache::new(1 << 24);
            cache.force_span_replay = reference;
            let cache = Arc::new(cache);
            cfg.raster.overlap_cache = Some(cache.clone());
            let batches = scan_zarr(dir.path().to_str().unwrap(), &ZarrOpenOptions::new(), &cfg)
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap();
            assert!(!batches.is_empty());
            assert_eq!(cache.flat_blocks.load(Ordering::Relaxed) > 0, !reference);
            batches
        };
        for (traversal, names) in [
            (ZarrTraversal::TimeMajor, ""),
            (ZarrTraversal::TimeMajor, "mean,count,sum,coverage"),
            (ZarrTraversal::SpaceMajor, ""),
            (ZarrTraversal::SpaceMajor, "mean,min,max,variance,rms"),
        ] {
            cfg.traversal = traversal;
            cfg.statistics =
                (!names.is_empty()).then(|| names.split(',').map(String::from).collect());
            assert_eq!(
                read(cfg.clone(), false),
                read(cfg.clone(), true),
                "{traversal:?} {names}"
            );
        }
    }

    #[test]
    fn basic_min_max_matches_full_overlay_for_unscaled_and_scaled_cubes() {
        let lats: Vec<_> = (0..12).map(|i| 52. - f64::from(i)).collect();
        let lons: Vec<_> = (0..24).map(f64::from).collect();
        let data: Vec<_> = (0..3 * 12 * 24)
            .map(|i| {
                if i % 13 == 0 {
                    -999.
                } else {
                    (i % 71) as f32 * 0.5 - 10.0
                }
            })
            .collect();
        let mut cfg = ZarrScanConfig {
            raster: MultiResolutionConfig::single(5),
            res_spec: None,
            traversal: ZarrTraversal::TimeMajor,
            statistics: Some(vec!["mean".into(), "min".into(), "max".into()]),
            ..Default::default()
        };
        cfg.raster.grid = GridKind::Healpix;
        cfg.raster.transfer = TransferMode::OVERLAY;

        for scaled in [false, true] {
            let dir = TempDir::new().unwrap();
            build_v2_cube(
                dir.path(),
                &[0., 1., 2.],
                &lats,
                &lons,
                [1, 12, 24],
                &data,
                Some(-999.),
                None,
            );
            if scaled {
                let zattrs_path = dir.path().join("t2m/.zattrs");
                let mut attrs: serde_json::Value =
                    serde_json::from_slice(&fs::read(&zattrs_path).unwrap()).unwrap();
                attrs["scale_factor"] = serde_json::json!(0.5);
                attrs["add_offset"] = serde_json::json!(250.0);
                fs::write(&zattrs_path, serde_json::to_vec(&attrs).unwrap()).unwrap();
            }
            let run = |reference: bool| {
                let mut cache = crate::transfer::OverlapCache::new(1 << 24);
                cache.force_span_replay = reference;
                let cache = Arc::new(cache);
                let mut c = cfg.clone();
                c.raster.overlap_cache = Some(Arc::clone(&cache));
                let batches = scan_zarr(dir.path().to_str().unwrap(), &ZarrOpenOptions::new(), &c)
                    .unwrap()
                    .collect::<Result<Vec<_>>>()
                    .unwrap();
                assert!(!batches.is_empty());
                if !scaled {
                    assert_eq!(cache.flat_blocks.load(Ordering::Relaxed) > 0, !reference);
                }
                batches
            };
            let basic = run(false);
            assert_eq!(basic, run(true), "scaled={scaled}");

            // Verify mean/min/max match the full legacy schema.
            let mut full_cfg = cfg.clone();
            full_cfg.statistics = None;
            let full = scan_zarr(
                dir.path().to_str().unwrap(),
                &ZarrOpenOptions::new(),
                &full_cfg,
            )
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
            assert_eq!(basic.len(), full.len());
            for (got, expected) in basic.iter().zip(&full) {
                for name in ["mean", "min", "max"] {
                    assert_eq!(
                        got.column_by_name(name).unwrap(),
                        expected.column_by_name(name).unwrap(),
                        "scaled={scaled} {name}"
                    );
                }
            }
        }
    }

    #[test]
    fn chunked_time_parallel_steps_match_sequential_and_ignore_fixed_axes_in_budget() {
        let dir = TempDir::new().unwrap();
        let times = [0.0, 1.0, 2.0, 3.0, 4.0, 5.0];
        let lats = [52.0, 51.0, 50.0, 49.0, 48.0];
        let lons = [0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0];
        let data: Vec<f32> = (0..times.len() * lats.len() * lons.len())
            .map(|i| {
                if i % 11 == 0 {
                    -999.0
                } else {
                    280.0 + (i * 5 % 29) as f32 * 0.25
                }
            })
            .collect();
        // chunk_t = 2 forces Traversal::Auto -> SpaceMajor, falling back to LongTimeMajor
        // with shared_cache for coverage and equal-area rollup.
        build_v2_cube(
            dir.path(),
            &times,
            &lats,
            &lons,
            [2, 3, 4],
            &data,
            Some(-999.0),
            None,
        );
        let path = dir.path().to_str().unwrap();
        for (levels, rollup, stats) in [
            (vec![4, 6], Rollup::EqualArea, vec!["mean", "coverage"]),
            (vec![6], Rollup::Off, vec!["mean", "coverage"]),
        ] {
            let run = |workers: usize| {
                let mut cfg = ZarrScanConfig {
                    raster: MultiResolutionConfig::new(levels.clone()).with_grid(GridKind::Healpix),
                    res_spec: None,
                    rollup,
                    statistics: Some(stats.iter().map(|s| s.to_string()).collect()),
                    batch_size: 29,
                    ..Default::default()
                };
                cfg.raster.transfer = TransferMode::OVERLAY;
                cfg.raster.aggregation_workers = Some(workers);
                scan_zarr(path, &ZarrOpenOptions::new(), &cfg)
                    .unwrap()
                    .collect::<Result<Vec<_>>>()
                    .unwrap()
            };
            let seq = run(1);
            let par = run(2);
            assert!(!seq.is_empty());
            assert_eq!(par, seq);
        }

        // Build a 4D cube (time, level=37, lat, lon) and confirm `steps_within_budget`
        // ignores the fixed `level` axis when selected via `sel`.
        let dir4 = TempDir::new().unwrap();
        fs::write(dir4.path().join(".zgroup"), r#"{"zarr_format":2}"#).unwrap();
        let make_1d = |name: &str, vals: &[f64], units: &str| {
            let p = dir4.path().join(name);
            fs::create_dir(&p).unwrap();
            let meta = serde_json::json!({
                "zarr_format": 2, "shape": [vals.len()], "chunks": [vals.len()],
                "dtype": "<f8", "compressor": null, "fill_value": null,
                "filters": null, "order": "C"
            });
            fs::write(p.join(".zarray"), meta.to_string()).unwrap();
            fs::write(
                p.join(".zattrs"),
                serde_json::json!({"_ARRAY_DIMENSIONS": [name], "units": units}).to_string(),
            )
            .unwrap();
            let bytes: Vec<u8> = vals.iter().flat_map(|v| v.to_le_bytes()).collect();
            fs::write(p.join("0"), bytes).unwrap();
        };
        make_1d("time", &[0.0, 1.0], "hours since 2025-01-01");
        let levs: Vec<f64> = (0..37).map(f64::from).collect();
        make_1d("level", &levs, "hPa");
        make_1d(
            "lat",
            &(0..2048)
                .map(|i| 50.0 - f64::from(i) * 0.01)
                .collect::<Vec<_>>(),
            "degrees_north",
        );
        make_1d(
            "lon",
            &(0..2048).map(|i| f64::from(i) * 0.01).collect::<Vec<_>>(),
            "degrees_east",
        );
        let var = dir4.path().join("t");
        fs::create_dir(&var).unwrap();
        // Each chunk is 16 MB; with 37 level chunks, counting fixed_axes would claim
        // 37 * 16 MB = 592 MB (> 512 MB budget), forcing steps_within_budget() == 0.
        let meta = serde_json::json!({
            "zarr_format": 2, "shape": [2, 37, 2048, 2048], "chunks": [1, 1, 2048, 2048],
            "dtype": "<f4", "compressor": null, "fill_value": null,
            "filters": null, "order": "C"
        });
        fs::write(var.join(".zarray"), meta.to_string()).unwrap();
        fs::write(
            var.join(".zattrs"),
            serde_json::json!({"_ARRAY_DIMENSIONS": ["time", "level", "lat", "lon"]}).to_string(),
        )
        .unwrap();
        let mut opts = ZarrOpenOptions::new();
        opts.sel.insert("level".into(), 0);
        let cube4 = Arc::new(ZarrCubeMetadata::open(dir4.path().to_str().unwrap(), &opts).unwrap());
        let cfg4 = MultiResolutionConfig::single(5);
        let scan4 = StepScan {
            cube: &cube4,
            raster_cfg: &cfg4,
            counter: &Arc::new(ZarrChunkCounter::new()),
            policy: &OutputPolicy::default(),
            statistics: &[],
            resolved_mode: TransferMode::OVERLAY,
            rolled: &[],
            rollup: Rollup::Off,
        };
        assert!(scan4.steps_within_budget(1024, None) > 1);
    }

    #[test]
    #[ignore = "manual timing of cached scans, run with --ignored --nocapture"]
    fn benchmark_zarr_statistics() {
        let dir = TempDir::new().unwrap();
        let lats: Vec<_> = (0..180).map(|i| 89.5 - f64::from(i)).collect();
        let lons: Vec<_> = (0..360).map(|i| f64::from(i) - 179.5).collect();
        let data: Vec<_> = (0..4 * 180 * 360).map(|i| (i % 127) as f32).collect();
        build_v2_cube(
            dir.path(),
            &[0., 1., 2., 3.],
            &lats,
            &lons,
            [1, 180, 360],
            &data,
            None,
            None,
        );
        let mut cfg = ZarrScanConfig {
            raster: MultiResolutionConfig::single(5),
            res_spec: None,
            ..Default::default()
        };
        cfg.raster.grid = GridKind::Healpix;
        cfg.raster.transfer = TransferMode::OVERLAY;
        for traversal in [ZarrTraversal::TimeMajor, ZarrTraversal::SpaceMajor] {
            cfg.traversal = traversal;
            let mut reference = crate::transfer::OverlapCache::new(1 << 28);
            reference.force_span_replay = true;
            let caches = [
                Arc::new(crate::transfer::OverlapCache::new(1 << 28)),
                Arc::new(reference),
            ];
            for round in 0..6 {
                for names in [
                    "",
                    "mean,sum,count",
                    "mean,min,max,stddev,variance",
                    "mean,p95",
                    "mean,coverage",
                ] {
                    cfg.statistics =
                        (!names.is_empty()).then(|| names.split(',').map(String::from).collect());
                    for index in [round % 2, 1 - round % 2] {
                        let cache = &caches[index];
                        cfg.raster.overlap_cache = Some(cache.clone());
                        let start = std::time::Instant::now();
                        let mut scan =
                            scan_zarr(dir.path().to_str().unwrap(), &ZarrOpenOptions::new(), &cfg)
                                .unwrap();
                        let actual = scan.stats().traversal_used;
                        let rows: usize = scan
                            .by_ref()
                            .map(|b| std::hint::black_box(b.unwrap()).num_rows)
                            .sum();
                        eprintln!(
                            "{round} {traversal:?} {actual:?} {index} {names:?} {rows} {:?} {}",
                            start.elapsed(),
                            cache.bytes()
                        );
                    }
                }
            }
        }
    }

    /// Every window of both readers, on north-up and south-up cubes whose windows
    /// straddle y-chunks, padded edge chunks and time chunks, against the raw samples.
    #[test]
    fn zarr_readers_place_every_window_sample() {
        let (nt, ny, nx) = (5usize, 5usize, 6usize);
        let data: Vec<f32> = (0..nt * ny * nx).map(|v| v as f32).collect();
        let times: Vec<f64> = (0..nt).map(|t| t as f64).collect();
        let lons: Vec<f64> = (0..nx).map(|x| x as f64).collect();
        for north_up in [true, false] {
            let lats: Vec<f64> = (0..ny)
                .map(|y| {
                    if north_up {
                        50.0 - y as f64
                    } else {
                        46.0 + y as f64
                    }
                })
                .collect();
            // Full-width chunks (contiguous runs) and padded 4-wide ones; 2-row y-chunks so
            // windows straddle them; 1-step and 2-step time chunks.
            for chunks in [[1, 2, 6], [1, 2, 4], [2, 2, 6], [2, 3, 4], [5, 5, 6]] {
                let dir = TempDir::new().unwrap();
                build_v2_cube(dir.path(), &times, &lats, &lons, chunks, &data, None, None);
                let cube = Arc::new(
                    ZarrCubeMetadata::open(dir.path().to_str().unwrap(), &ZarrOpenOptions::new())
                        .unwrap(),
                );
                assert_eq!(cube.flip_y, !north_up);
                let cache = Arc::new(DecodedZarrChunkCache::new(
                    Arc::clone(&cube.store),
                    cube.array.clone(),
                    Arc::new(ZarrChunkCounter::new()),
                    16,
                ));
                // Zarr element of raster row `row`, column `col`, step `t`.
                let sample = |t: usize, row: usize, col: usize| {
                    let zy = if north_up { row } else { ny - 1 - row };
                    data[(t * ny + zy) * nx + col]
                };
                let cx = chunks[2];
                for row_offset in 0..ny {
                    for height in 1..=ny - row_offset {
                        for (col_offset, width) in
                            [(0, cx.min(nx)), (1, 2), (cx % nx, nx - cx % nx)]
                        {
                            if width == 0 || col_offset / cx != (col_offset + width - 1) / cx {
                                continue;
                            }
                            let bounds = RasterChunk {
                                col_offset: col_offset as u32,
                                row_offset: row_offset as u32,
                                width: width as u32,
                                height: height as u32,
                            };
                            let window = |t_len: usize, t_start: usize| {
                                let mut want = Vec::new();
                                for r in 0..height {
                                    for c in 0..width {
                                        for dt in 0..t_len {
                                            want.push(sample(
                                                t_start + dt,
                                                row_offset + r,
                                                col_offset + c,
                                            ));
                                        }
                                    }
                                }
                                want
                            };
                            let at = format!("{north_up} {chunks:?} {bounds:?}");
                            for t in 0..nt {
                                let slice = ZarrSliceBackend {
                                    cube: Arc::clone(&cube),
                                    cache: Arc::clone(&cache),
                                    time_idx: Some(t),
                                };
                                let DecodingResult::F32(got) =
                                    slice.read_chunk(0, bounds, None).unwrap()
                                else {
                                    panic!("expected float32 samples");
                                };
                                assert_eq!(got, window(1, t), "slice t={t} {at}");
                            }
                            for t_start in 0..nt {
                                for t_len in 1..=nt - t_start {
                                    let band = ZarrTimeChunkBackend {
                                        cube: Arc::clone(&cube),
                                        cache: Arc::clone(&cache),
                                        t_start,
                                        t_len,
                                    };
                                    // A reused buffer of another length is resized.
                                    let buffer = DecodingResult::F32(vec![-1.0; 3]);
                                    let DecodingResult::F32(got) =
                                        band.read_chunk(0, bounds, Some(buffer)).unwrap()
                                    else {
                                        panic!("expected float32 samples");
                                    };
                                    assert_eq!(
                                        got,
                                        window(t_len, t_start),
                                        "band {t_start}+{t_len} {at}"
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn north_up_slice_respects_time_row_and_padded_width() {
        let data: Vec<f32> = (0..24).map(|v| v as f32).collect();
        // The second layout pads each row and must use the strided path.
        for chunk_width in [4, 6] {
            let dir = TempDir::new().unwrap();
            build_v2_cube(
                dir.path(),
                &[0.0, 1.0],
                &[50.0, 49.0, 48.0],
                &[0.0, 1.0, 2.0, 3.0],
                [2, 3, chunk_width],
                &data,
                None,
                None,
            );
            let cube = Arc::new(
                ZarrCubeMetadata::open(dir.path().to_str().unwrap(), &ZarrOpenOptions::new())
                    .unwrap(),
            );
            let backend = ZarrSliceBackend {
                cache: Arc::new(DecodedZarrChunkCache::new(
                    Arc::clone(&cube.store),
                    cube.array.clone(),
                    Arc::new(ZarrChunkCounter::new()),
                    1,
                )),
                cube,
                time_idx: Some(1),
            };
            let bounds = RasterChunk {
                col_offset: 0,
                row_offset: 1,
                width: 4,
                height: 2,
            };
            let buffer = DecodingResult::F32(vec![0.0; 12]);
            let DecodingResult::F32(values) = backend.read_chunk(0, bounds, Some(buffer)).unwrap()
            else {
                panic!("expected float32 samples");
            };
            assert_eq!(values, data[16..]);
        }
    }

    #[test]
    fn space_major_and_time_major_agree_and_reduce_chunk_reads() {
        let dir = TempDir::new().unwrap();
        let times = [0.0, 1.0, 2.0, 3.0];
        let lats = [48.0, 49.0, 50.0, 51.0, 52.0];
        let lons = [0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0];
        let mut data = Vec::new();
        for t in 0..times.len() {
            for y in 0..lats.len() {
                for x in 0..lons.len() {
                    data.push(280.0 + (t * 5 + y + x) as f32 * 0.25);
                }
            }
        }
        build_v2_cube(
            dir.path(),
            &times,
            &lats,
            &lons,
            [4, 3, 4],
            &data,
            None,
            None,
        );

        let opts = ZarrOpenOptions::new();
        let path = dir.path().to_str().unwrap();

        let mut cfg_sm = ZarrScanConfig {
            raster: MultiResolutionConfig::single(4),
            res_spec: None,
            traversal: ZarrTraversal::SpaceMajor,
            ..Default::default()
        };
        cfg_sm.raster.transfer = TransferMode::OVERLAY;

        let mut r_sm = scan_zarr(path, &opts, &cfg_sm).unwrap();
        let b_sm: Vec<RecordBatch> = r_sm.by_ref().collect::<Result<Vec<_>>>().unwrap();
        let st_sm = r_sm.stats();

        let cfg_tm = ZarrScanConfig {
            traversal: ZarrTraversal::TimeMajor,
            ..cfg_sm.clone()
        };
        let mut r_tm = scan_zarr(path, &opts, &cfg_tm).unwrap();
        let b_tm: Vec<RecordBatch> = r_tm.by_ref().collect::<Result<Vec<_>>>().unwrap();
        let st_tm = r_tm.stats();

        assert_eq!(st_sm.chunks_read, 4);
        assert_eq!(st_tm.chunks_read, 16);

        let m_sm = collect_long_map(b_sm, GridKind::H3);
        let m_tm = collect_long_map(b_tm, GridKind::H3);
        assert_eq!(m_sm.len(), m_tm.len());
        for (k, v) in &m_sm {
            let v2 = m_tm[k];
            assert!((v - v2).abs() < 1e-10, "key {k:?}: {v} vs {v2}");
        }

        for grid in [GridKind::H3, GridKind::A5, GridKind::S2, GridKind::Healpix] {
            let mut fcfg = ZarrScanConfig {
                raster: MultiResolutionConfig::single(if grid == GridKind::H3 { 4 } else { 5 }),
                res_spec: None,
                time_agg: TimeAgg::Mean,
                traversal: ZarrTraversal::SpaceMajor,
                ..Default::default()
            };
            fcfg.raster.grid = grid;
            let s_batches: Vec<_> = scan_zarr(path, &opts, &fcfg)
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap();
            fcfg.traversal = ZarrTraversal::TimeMajor;
            let t_batches: Vec<_> = scan_zarr(path, &opts, &fcfg)
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap();
            assert!(!s_batches.is_empty());
            assert_eq!(s_batches.len(), t_batches.len());
        }
    }

    #[test]
    fn group_time_chunks_spans_time_chunks_up_to_the_limit() {
        // One step per chunk: runs span chunks, up to `max_chunks` of them.
        assert_eq!(
            group_time_chunks(&[0, 1, 2, 3, 4], 1, 2),
            [(0, 2), (2, 2), (4, 1)]
        );
        // Several steps per chunk: a run ends where it would enter a further chunk.
        assert_eq!(
            group_time_chunks(&[1, 2, 3, 4, 5, 6], 3, 1),
            [(1, 2), (3, 3), (6, 1)]
        );
        assert_eq!(
            group_time_chunks(&[1, 2, 3, 4, 5, 6], 3, 2),
            [(1, 5), (6, 1)]
        );
        // A gap in the steps always ends a run.
        assert_eq!(group_time_chunks(&[0, 1, 5, 6], 1, 8), [(0, 2), (5, 2)]);
    }

    #[test]
    fn rollup_merges_the_finest_level_in_either_traversal() {
        let dir = TempDir::new().unwrap();
        let times = [0.0, 1.0, 2.0, 3.0, 4.0];
        let lats: Vec<f64> = (0..9).map(|i| 56.0 - 2.0 * f64::from(i)).collect();
        let lons: Vec<f64> = (0..12).map(|i| 2.0 * f64::from(i)).collect();
        // A NoData corner that whole cells fall in, and scattered NoData.
        let data: Vec<f32> = (0..times.len() * lats.len() * lons.len())
            .map(|i| {
                let (x, y) = (i % lons.len(), i / lons.len() % lats.len());
                if (x < 5 && y < 4) || i % 17 == 0 {
                    -999.0
                } else {
                    250.0 + (i * 7 % 31) as f32
                }
            })
            .collect();
        build_v2_cube(
            dir.path(),
            &times,
            &lats,
            &lons,
            [2, 4, 5],
            &data,
            Some(-999.0),
            None,
        );
        let path = dir.path().to_str().unwrap();
        let columns = |names: &[&str]| Some(names.iter().map(|n| n.to_string()).collect());
        let rows = |cfg: &ZarrScanConfig| {
            let mut reader = scan_zarr(path, &ZarrOpenOptions::new(), cfg).unwrap();
            let mut rows = HashMap::new();
            for batch in reader.by_ref() {
                let batch = batch.unwrap();
                let col = |c: usize, i: usize| match &batch.columns[c] {
                    ColumnArray::Float64 { values, validity } => {
                        validity.as_ref().is_none_or(|v| v[i]).then(|| values[i])
                    }
                    other => panic!("{other:?}"),
                };
                let (
                    ColumnArray::UInt64 { values: cells, .. },
                    ColumnArray::UInt8 { values: res, .. },
                    ColumnArray::Int64 { values: time, .. },
                ) = (&batch.columns[0], &batch.columns[1], &batch.columns[2])
                else {
                    panic!("key columns");
                };
                let stats = batch.columns.len() - 1;
                for i in 0..batch.num_rows {
                    let row: Vec<_> = (3..stats).map(|c| col(c, i)).collect();
                    assert!(rows.insert((res[i], cells[i], time[i]), row).is_none());
                }
            }
            assert_eq!(reader.stats().resolutions, cfg.raster.resolutions);
            rows
        };
        for (grid, levels) in [
            (GridKind::Healpix, vec![0, 6, 4, 5]),
            (GridKind::S2, vec![7, 3, 5]),
        ] {
            for emit in [false, true] {
                let mut cfg = ZarrScanConfig {
                    raster: MultiResolutionConfig::new(levels.clone()).with_grid(grid),
                    res_spec: None,
                    rollup: Rollup::Pixels,
                    traversal: ZarrTraversal::TimeMajor,
                    statistics: columns(&["count", "sum", "min", "max", "mean", "rms"]),
                    batch_size: 100,
                    ..Default::default()
                };
                cfg.raster.transfer = TransferMode::OVERLAY;
                if emit {
                    cfg.raster.nodata_policy = NodataPolicy::Emit;
                }
                let rolled = rows(&cfg);
                cfg.traversal = ZarrTraversal::SpaceMajor;
                let space = rows(&cfg);
                assert_eq!(rolled.len(), space.len());

                // The same merge done by hand from a scan of the finest level alone.
                let finest = *levels.iter().max().unwrap();
                cfg.rollup = Rollup::Off;
                cfg.raster.resolutions = vec![finest];
                cfg.traversal = ZarrTraversal::TimeMajor;
                let mut expected: HashMap<_, [f64; 4]> = HashMap::new();
                for ((_, cell, time), row) in rows(&cfg) {
                    for &res in &levels {
                        let key = (res, grid.parent(cell, res).unwrap(), time);
                        let e = expected.entry(key).or_insert([
                            0.0,
                            0.0,
                            f64::INFINITY,
                            f64::NEG_INFINITY,
                        ]);
                        if row[0] > Some(0.0) {
                            e[0] += row[0].unwrap();
                            e[1] += row[1].unwrap();
                            e[2] = e[2].min(row[2].unwrap());
                            e[3] = e[3].max(row[3].unwrap());
                        }
                    }
                }
                assert_eq!(rolled.len(), expected.len(), "{grid} {emit}");
                for (key, e) in &expected {
                    for got in [&rolled[key], &space[key]] {
                        if e[0] == 0.0 {
                            assert!(emit && got[4].is_none(), "{grid} {key:?}");
                            continue;
                        }
                        let mean = e[1] / e[0];
                        for (g, w) in got.iter().zip([e[0], e[1], e[2], e[3], mean]) {
                            assert!((g.unwrap() - w).abs() <= 1e-10 * w.abs(), "{grid} {key:?}");
                        }
                        assert!(got[5].unwrap() >= mean * (1.0 - 1e-12));
                    }
                }
            }
        }

        // Coverage counts the finest cells of only NoData, as overlaying the coarse level does.
        let mut cfg = ZarrScanConfig {
            raster: MultiResolutionConfig::new(vec![5, 8]).with_grid(GridKind::Healpix),
            res_spec: None,
            rollup: Rollup::Pixels,
            statistics: columns(&["count", "coverage"]),
            ..Default::default()
        };
        cfg.raster.transfer = TransferMode::OVERLAY;
        let rolled = rows(&cfg);
        assert!(rolled.values().all(|row| row[0] > Some(0.0)));
        cfg.rollup = Rollup::Off;
        let direct = rows(&cfg);
        assert_eq!(rolled.len(), direct.len());
        let mut partial = 0;
        for (key, row) in &direct {
            let (got, want) = (rolled[key][1].unwrap(), row[1].unwrap());
            assert!((got - want).abs() < 0.03, "{key:?}: {got} against {want}");
            partial += usize::from(key.0 == 5 && want < 0.7);
        }
        assert!(partial > 0);
        cfg.raster.resolutions = vec![6];

        // By equal area: the means of the finest cells, each by its valid fraction.
        cfg.rollup = Rollup::Off;
        cfg.statistics = columns(&["mean", "rms", "coverage", "max"]);
        let fine = rows(&cfg);
        cfg.raster.nodata_policy = NodataPolicy::Emit;
        let mut expected: HashMap<_, Vec<[f64; 4]>> = HashMap::new();
        for ((_, cell, time), row) in &rows(&cfg) {
            for res in [0, 4] {
                let key = (res, GridKind::Healpix.parent(*cell, res).unwrap(), *time);
                let row = [0, 1, 2, 3].map(|c| row[c].unwrap_or(0.0));
                expected.entry(key).or_default().push(row);
            }
        }
        expected.retain(|_, cells| cells.iter().any(|c| c[2] > 0.0));
        cfg.raster.nodata_policy = NodataPolicy::Omit;
        cfg.rollup = Rollup::EqualArea;
        cfg.raster.resolutions = vec![0, 4, 6];
        for traversal in [ZarrTraversal::TimeMajor, ZarrTraversal::SpaceMajor] {
            cfg.traversal = traversal;
            let rolled = rows(&cfg);
            assert_eq!(rolled.len(), fine.len() + expected.len());
            for (key, row) in &fine {
                for (got, want) in rolled[key].iter().zip(row) {
                    assert!((got.unwrap() - want.unwrap()).abs() < 1e-9, "{key:?}");
                }
            }
            for (key, cells) in &expected {
                let share: f64 = cells.iter().map(|c| c[2]).sum();
                let mean = cells.iter().map(|c| c[0] * c[2]).sum::<f64>() / share;
                let square = cells.iter().map(|c| c[1] * c[1] * c[2]).sum::<f64>() / share;
                let max = cells.iter().map(|c| c[3]).fold(f64::MIN, f64::max);
                let want = [mean, square.sqrt(), share / cells.len() as f64, max];
                for (got, want) in rolled[key].iter().zip(want) {
                    assert!((got.unwrap() - want).abs() < 1e-9, "{key:?}");
                }
            }
        }

        // Whatever does not merge exactly is refused.
        let refused = |change: &dyn Fn(&mut ZarrScanConfig)| {
            let mut cfg = cfg.clone();
            cfg.rollup = Rollup::Pixels;
            cfg.raster.resolutions = vec![4, 6];
            cfg.statistics = columns(&["mean"]);
            change(&mut cfg);
            match scan_zarr(path, &ZarrOpenOptions::new(), &cfg) {
                Ok(_) => panic!("accepted"),
                Err(err) => assert!(err.to_string().contains("rollup requires"), "{err}"),
            }
        };
        refused(&|cfg| cfg.statistics = None);
        refused(&|cfg| cfg.statistics = columns(&["mean", "stddev"]));
        refused(&|cfg| cfg.statistics = columns(&["median"]));
        refused(&|cfg| cfg.raster.grid = GridKind::H3);
        refused(&|cfg| cfg.raster.min_count = Some(1.0));
        refused(&|cfg| cfg.raster.compact_children = true);
        refused(&|cfg| cfg.raster.transfer = TransferMode::AssignCenters);
        refused(&|cfg| {
            cfg.rollup = Rollup::EqualArea;
            cfg.statistics = columns(&["mean", "sum"]);
        });
        refused(&|cfg| {
            cfg.rollup = Rollup::EqualArea;
            cfg.raster.grid = GridKind::S2;
        });
    }

    #[test]
    fn split_rows_cuts_equal_batches_across_parts() {
        let parts = [
            vec![],
            vec![0, 1],
            vec![2],
            vec![3, 4, 5, 6, 7],
            vec![],
            vec![8],
        ];
        for size in 1..=10 {
            let (batches, rest) = split_rows(&parts, size);
            let mut rows = Vec::new();
            for batch in &batches {
                assert_eq!(batch.concat().len(), size);
                rows.extend(batch.concat());
            }
            assert_eq!(rows.len(), 9 / size * size);
            for (part, start) in parts.iter().zip(rest) {
                rows.extend(&part[start..]);
            }
            assert_eq!(rows, (0..9).collect::<Vec<_>>());
        }
    }

    #[test]
    fn parallel_steps_match_sequential_steps_and_stop_at_the_same_error() {
        let dir = TempDir::new().unwrap();
        let times: Vec<f64> = (0..11).map(f64::from).collect();
        let lats = [52.0, 51.0, 50.0, 49.0, 48.0];
        let lons = [0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0];
        let data: Vec<f32> = (0..times.len() * lats.len() * lons.len())
            .map(|i| {
                if i % 13 == 0 {
                    -999.0
                } else {
                    280.0 + (i * 7 % 31) as f32 * 0.25
                }
            })
            .collect();
        build_v2_cube(
            dir.path(),
            &times,
            &lats,
            &lons,
            [1, 3, 4],
            &data,
            Some(-999.0),
            None,
        );
        let path = dir.path().to_str().unwrap();
        // The batches before the end or the first error, and that error.
        let run = |cfg: &ZarrScanConfig| {
            let mut batches = Vec::new();
            for batch in scan_zarr(path, &ZarrOpenOptions::new(), cfg).unwrap() {
                match batch {
                    Ok(batch) => batches.push(format!("{batch:?}")),
                    Err(err) => return (batches, Some(err.to_string())),
                }
            }
            (batches, None)
        };
        let names = |names: &[&str]| Some(names.iter().map(|n| n.to_string()).collect());
        let check = |fails: bool| {
            for transfer in [
                TransferMode::OVERLAY,
                TransferMode::Interpolate(crate::transfer::Interpolation::Bilinear),
                TransferMode::AssignCenters,
            ] {
                for statistics in [
                    None,
                    names(&["mean"]),
                    names(&["mean", "p95"]),
                    names(&["mean", "coverage"]),
                ] {
                    if transfer != TransferMode::OVERLAY
                        && statistics == names(&["mean", "coverage"])
                    {
                        continue;
                    }
                    // Batches within a step, across steps, and one for the whole scan.
                    for batch_size in [7, 1000, 1 << 20] {
                        let mut cfg = ZarrScanConfig {
                            raster: MultiResolutionConfig::single(6),
                            res_spec: None,
                            traversal: ZarrTraversal::TimeMajor,
                            statistics: statistics.clone(),
                            batch_size,
                            ..Default::default()
                        };
                        cfg.raster.grid = GridKind::Healpix;
                        cfg.raster.transfer = transfer;
                        cfg.raster.aggregation_workers = Some(1);
                        let sequential = run(&cfg);
                        assert_eq!(sequential.1.is_some(), fails);
                        assert!(fails || !sequential.0.is_empty());
                        for workers in [Some(2), Some(4), None] {
                            cfg.raster.aggregation_workers = workers;
                            assert!(
                                run(&cfg) == sequential,
                                "{transfer:?} {:?} {batch_size} {workers:?}",
                                cfg.statistics
                            );
                        }
                    }
                }
            }
        };
        check(false);
        // Step 6 fails partway: the rows of the steps before it still come out.
        fs::write(dir.path().join("t2m/6.1.0"), b"not a chunk").unwrap();
        check(true);
    }

    #[test]
    fn space_major_runs_and_cached_overlaps_match_clipping_each_step() {
        let dir = TempDir::new().unwrap();
        let times = [0.0, 1.0, 2.0, 3.0, 4.0];
        // South-up latitudes and 3-row y-chunks: windows straddle y-chunk boundaries.
        let lats = [48.0, 49.0, 50.0, 51.0, 52.0];
        let lons = [0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0];
        let mut data = Vec::new();
        for t in 0..times.len() {
            for y in 0..lats.len() {
                for x in 0..lons.len() {
                    // Some NoData that moves with time.
                    data.push(if (t + y + x) % 7 == 0 {
                        -999.0
                    } else {
                        280.0 + (t * 5 + y * 3 + x) as f32 * 0.25
                    });
                }
            }
        }
        // One step per time chunk.
        build_v2_cube(
            dir.path(),
            &times,
            &lats,
            &lons,
            [1, 3, 4],
            &data,
            Some(-999.0),
            None,
        );
        let opts = ZarrOpenOptions::new();
        let path = dir.path().to_str().unwrap();

        for grid in [GridKind::H3, GridKind::A5, GridKind::S2, GridKind::Healpix] {
            let mut cfg = ZarrScanConfig {
                raster: MultiResolutionConfig::single(if grid == GridKind::H3 { 4 } else { 6 }),
                res_spec: None,
                traversal: ZarrTraversal::SpaceMajor,
                ..Default::default()
            };
            cfg.raster.grid = grid;
            cfg.raster.transfer = TransferMode::OVERLAY;
            let mut space = scan_zarr(path, &opts, &cfg).unwrap();
            let b_auto: Vec<RecordBatch> = space.by_ref().collect::<Result<Vec<_>>>().unwrap();
            // Runs span time chunks, reading each of the 5 x 2 x 2 chunks once.
            assert_eq!(space.stats().chunks_read, 20, "{grid}");

            // With one step per chunk, auto scans step by step, reusing each cell's
            // overlaps across steps.
            cfg.traversal = ZarrTraversal::Auto;
            let cache = Arc::new(crate::transfer::OverlapCache::new(usize::MAX));
            cfg.raster.overlap_cache = Some(Arc::clone(&cache));
            let mut auto = scan_zarr(path, &opts, &cfg).unwrap();
            let b_tm: Vec<RecordBatch> = auto.by_ref().collect::<Result<Vec<_>>>().unwrap();
            assert_eq!(
                auto.stats().traversal_used,
                ZarrTraversal::TimeMajor,
                "{grid}"
            );
            assert!(cache.blocks() > 0 && cache.bytes() > 0, "{grid}");
            // A cache that holds nothing clips every step again, to the same bits.
            cfg.raster.overlap_cache = Some(Arc::new(crate::transfer::OverlapCache::new(0)));
            let b_clipped: Vec<RecordBatch> = scan_zarr(path, &opts, &cfg)
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap();
            cfg.raster.overlap_cache = None;
            let m_auto = collect_long_map(b_auto, grid);
            let m_tm = collect_long_map(b_tm, grid);
            assert!(!m_tm.is_empty());
            assert_eq!(m_tm, collect_long_map(b_clipped, grid), "{grid}");
            assert_eq!(m_auto.len(), m_tm.len(), "{grid}");
            for (k, v) in &m_tm {
                let v2 = m_auto[k];
                assert!((v - v2).abs() < 1e-9, "{grid} {k:?}: {v} vs {v2}");
            }
        }
    }

    #[test]
    fn mixed_coarse_and_fine_levels_overlay_and_cache_coarse_cells() {
        let dir = TempDir::new().unwrap();
        let times = [0.0, 1.0, 2.0];
        let lats: Vec<f64> = (0..=45).map(|i| 90.0 - 4.0 * f64::from(i)).collect();
        let lons: Vec<f64> = (0..90).map(|i| -180.0 + 4.0 * f64::from(i)).collect();
        let mut data = Vec::new();
        for t in 0..times.len() {
            for (y, lat) in lats.iter().enumerate() {
                for x in 0..lons.len() {
                    data.push(if (t + y + x) % 13 == 0 {
                        -999.0
                    } else {
                        (250.0 + lat.abs() * 0.5 + (t * 7 + x) as f64 * 0.125) as f32
                    });
                }
            }
        }
        build_v2_cube(
            dir.path(),
            &times,
            &lats,
            &lons,
            [1, 23, 45],
            &data,
            Some(-999.0),
            None,
        );
        let opts = ZarrOpenOptions::new();
        let path = dir.path().to_str().unwrap();
        for (grid, fine) in [
            (GridKind::H3, 3),
            (GridKind::A5, 6),
            (GridKind::S2, 6),
            (GridKind::Healpix, 5),
        ] {
            let spec = grid.spec();
            let coarse = (0..fine)
                .filter(|&r| spec.max_cell_diameter_km(r) > 500.0)
                .max()
                .unwrap();
            let mut cfg = ZarrScanConfig {
                raster: MultiResolutionConfig::single(fine),
                res_spec: None,
                traversal: ZarrTraversal::TimeMajor,
                ..Default::default()
            };
            cfg.raster.grid = grid;
            cfg.raster.resolutions = vec![coarse, fine];
            let by_res = |batches: Vec<RecordBatch>, res: u8| {
                let mut map = collect_long_map(batches, grid);
                map.retain(|&(cell, _), _| grid.resolution(cell) == Some(res));
                map
            };

            // Cached coarse cells (all steps in one scan) equal the uncached path (one
            // step per scan, so no cache), to the bit.
            cfg.raster.transfer = TransferMode::OVERLAY;
            let cache = Arc::new(crate::transfer::OverlapCache::new(usize::MAX));
            cfg.raster.overlap_cache = Some(Arc::clone(&cache));
            let cached: Vec<RecordBatch> = scan_zarr(path, &opts, &cfg)
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap();
            assert!(cache.blocks() > 0);
            cfg.raster.overlap_cache = None;
            let mut stepwise = Vec::new();
            for t in 0..times.len() {
                cfg.time_range = Some((t, t + 1));
                stepwise.extend(
                    scan_zarr(path, &opts, &cfg)
                        .unwrap()
                        .collect::<Result<Vec<_>>>()
                        .unwrap(),
                );
            }
            cfg.time_range = None;
            for res in [coarse, fine] {
                let want = by_res(stepwise.clone(), res);
                assert!(!want.is_empty(), "{grid} {res}");
                assert_eq!(by_res(cached.clone(), res), want, "{grid} {res}");
            }

            // Overlay assigns a coarse level's pixels by center, as center assignment does.
            cfg.raster.resolutions = vec![coarse];
            cfg.raster.transfer = TransferMode::AssignCenters;
            let centers = by_res(
                scan_zarr(path, &opts, &cfg)
                    .unwrap()
                    .collect::<Result<Vec<_>>>()
                    .unwrap(),
                coarse,
            );
            let overlay = by_res(cached.clone(), coarse);
            assert_eq!(centers.len(), overlay.len(), "{grid}");
            for (k, v) in &centers {
                assert!(
                    (v - overlay[k]).abs() < 1e-9,
                    "{grid} {k:?}: {v} vs {}",
                    overlay[k]
                );
            }
        }
    }

    #[test]
    fn cached_overlaps_of_a_global_cube_match_clipping_each_step() {
        let dir = TempDir::new().unwrap();
        let times = [0.0, 1.0, 2.0];
        // Pixel centers on both poles, so cells around them take the pole path.
        let lats: Vec<f64> = (0..=45).map(|i| -90.0 + 4.0 * f64::from(i)).collect();
        let lons: Vec<f64> = (0..90).map(|i| -180.0 + 4.0 * f64::from(i)).collect();
        let mut data = Vec::new();
        for t in 0..times.len() {
            for (y, lat) in lats.iter().enumerate() {
                for x in 0..lons.len() {
                    data.push(if (t + y + x) % 11 == 0 {
                        -999.0
                    } else {
                        (250.0 + lat.abs() * 0.5 + (t * 7 + x) as f64 * 0.125) as f32
                    });
                }
            }
        }
        build_v2_cube(
            dir.path(),
            &times,
            &lats,
            &lons,
            [1, 23, 45],
            &data,
            Some(-999.0),
            None,
        );
        let opts = ZarrOpenOptions::new();
        let path = dir.path().to_str().unwrap();
        for (grid, res) in [
            (GridKind::H3, 3),
            (GridKind::A5, 6),
            (GridKind::S2, 6),
            (GridKind::Healpix, 5),
        ] {
            let mut cfg = ZarrScanConfig {
                raster: MultiResolutionConfig::single(res),
                res_spec: None,
                traversal: ZarrTraversal::TimeMajor,
                ..Default::default()
            };
            cfg.raster.grid = grid;
            cfg.raster.transfer = TransferMode::OVERLAY;
            let mut runs = Vec::new();
            for budget in [usize::MAX, 0] {
                let cache = Arc::new(crate::transfer::OverlapCache::new(budget));
                cfg.raster.overlap_cache = Some(Arc::clone(&cache));
                let batches: Vec<RecordBatch> = scan_zarr(path, &opts, &cfg)
                    .unwrap()
                    .collect::<Result<Vec<_>>>()
                    .unwrap();
                assert_eq!(cache.blocks() > 0, budget > 0, "{grid}");
                runs.push(collect_long_map(batches, grid));
            }
            assert!(!runs[0].is_empty());
            assert_eq!(runs[0], runs[1], "{grid}");
            // Both poles are covered at every step.
            for lat in [90.0, -90.0] {
                let cell = grid.cell_at(lat, 0.0, res).unwrap();
                let steps = runs[0].keys().filter(|&&(c, _)| c == cell).count();
                assert_eq!(steps, times.len(), "{grid} {lat}");
            }
        }
    }

    #[test]
    fn fractional_times_and_fallback_cache_survive_small_batches() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().to_str().unwrap();
        build_v2_cube(
            dir.path(),
            &[0., 0.25, 0.5],
            &[0., 1.],
            &[10., 11.],
            [3, 2, 2],
            &[1.; 12],
            None,
            None,
        );
        fs::write(dir.path().join("time/.zattrs"), br#"{"_ARRAY_DIMENSIONS":["time"],"units":"days since 2000-01-01","calendar":"360_day"}"#).unwrap();
        let opts = ZarrOpenOptions::new();
        let mut cfg = ZarrScanConfig {
            raster: MultiResolutionConfig::single(3),
            kind: KindSpec::Continuous,
            res_spec: None,
            batch_size: 1,
            ..Default::default()
        };
        cfg.raster.transfer = TransferMode::OVERLAY;
        for area in [false, true] {
            cfg.ground_area = area;
            let mut reader = scan_zarr(path, &opts, &cfg).unwrap();
            let mut times = Vec::new();
            for batch in reader.by_ref() {
                let batch = batch.unwrap();
                let ColumnArray::Float64 { values, .. } = batch.column_by_name("time").unwrap()
                else {
                    panic!("expected fractional times")
                };
                times.extend_from_slice(values);
            }
            times.sort_by(f64::total_cmp);
            times.dedup();
            assert_eq!(times, [0., 0.25, 0.5]);
            assert_eq!(reader.stats().chunks_read, 1);
            assert_eq!(
                reader.stats().traversal_used,
                if area {
                    ZarrTraversal::TimeMajor
                } else {
                    ZarrTraversal::SpaceMajor
                }
            );
        }
        cfg.time_agg = TimeAgg::Pool;
        assert!(matches!(
            scan_zarr(path, &opts, &cfg),
            Err(DggsStreamError::InvalidParameter(_))
        ));
        cfg.ground_area = false;
        let rows = scan_zarr(path, &opts, &cfg)
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert!(!rows.is_empty());
        for b in rows {
            let ColumnArray::Float64 { values, .. } = b.column_by_name("mean").unwrap() else {
                panic!()
            };
            assert_eq!(values, &[1.]);
        }
    }

    #[test]
    fn rotated_pole_and_mass_preserve_and_ground_area() {
        let dir = TempDir::new().unwrap();
        let times = [0.0, 1.0];
        let rlats = [-4.0, -3.0, -2.0, -1.0];
        let rlons = [-2.0, -1.0, 0.0, 1.0, 2.0, 3.0];
        let data: Vec<f32> = (0..times.len() * rlats.len() * rlons.len())
            .map(|i| 10.0 + i as f32 * 0.5)
            .collect();
        let gm = serde_json::json!({
            "grid_mapping_name": "rotated_latitude_longitude",
            "grid_north_pole_latitude": 39.25,
            "grid_north_pole_longitude": -162.0,
            "north_pole_grid_longitude": 0.0
        });
        build_v2_cube(
            dir.path(),
            &times,
            &rlats,
            &rlons,
            [2, 4, 6],
            &data,
            None,
            Some(("rotated_pole", gm)),
        );

        let mut opts = ZarrOpenOptions::new();
        opts.y_dim = Some("lat".into());
        opts.x_dim = Some("lon".into());

        let mut cfg = ZarrScanConfig {
            raster: MultiResolutionConfig::single(5),
            res_spec: None,
            ..Default::default()
        };
        cfg.raster.transfer = TransferMode::Overlay {
            weighted: true,
            mass_preserve: true,
        };
        let batches: Vec<_> = scan_zarr(dir.path().to_str().unwrap(), &opts, &cfg)
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        let mut sum_by_time: HashMap<i64, f64> = HashMap::new();
        for b in batches {
            let times_c = match b.column_by_name("time").unwrap() {
                ColumnArray::Int64 { values, .. } => values,
                _ => unreachable!(),
            };
            let sums_c = match b.column_by_name("sum").unwrap() {
                ColumnArray::Float64 { values, .. } => values,
                _ => unreachable!(),
            };
            for (t, s) in times_c.iter().zip(sums_c.iter()) {
                *sum_by_time.entry(*t).or_insert(0.0) += *s;
            }
        }
        assert_eq!(sum_by_time.len(), 2);
        let step0: f64 = data[..24].iter().map(|&v| f64::from(v)).sum();
        let mut sorted_t: Vec<_> = sum_by_time.into_iter().collect();
        sorted_t.sort_by_key(|p| p.0);
        assert!(
            (sorted_t[0].1 - step0).abs() < 1e-4,
            "{} vs {step0}",
            sorted_t[0].1
        );

        let dir2 = TempDir::new().unwrap();
        let uniform_lats = [0.0, 1.0, 2.0, 3.0];
        let uniform_lons = [10.0, 11.0, 12.0, 13.0];
        let vals2 = vec![100.0f32; 4 * 4 * 2];
        build_v2_cube(
            dir2.path(),
            &[0.0, 1.0],
            &uniform_lats,
            &uniform_lons,
            [2, 4, 4],
            &vals2,
            None,
            None,
        );
        let mut gcfg = ZarrScanConfig {
            raster: MultiResolutionConfig::single(5),
            res_spec: None,
            ground_area: true,
            ..Default::default()
        };
        gcfg.raster.transfer = TransferMode::OVERLAY;
        let ga_batches: Vec<_> = scan_zarr(
            dir2.path().to_str().unwrap(),
            &ZarrOpenOptions::new(),
            &gcfg,
        )
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
        assert!(!ga_batches.is_empty());
        assert!(ga_batches[0].column_by_name("area_weighted_mean").is_some());
    }

    #[test]
    fn sharded_v3_cube_reads_subchunks_and_matches_unsharded() {
        use zarrs::array::codec::{BloscCodec, GzipCodec};
        use zarrs::array::{data_type, ArrayBuilder, ArraySubset};
        use zarrs::group::GroupBuilder;
        use zarrs::metadata_ext::codec::blosc::{
            BloscCompressionLevel, BloscCompressor, BloscShuffleMode,
        };
        use zarrs::storage::byte_range::{ByteRangeIterator, InvalidByteRangeError};
        use zarrs::storage::{
            Bytes as ZBytes, MaybeBytes, MaybeBytesIterator, OffsetBytesIterator,
            ReadableStorageTraits, StorageError, StoreKey, StorePrefix, WritableStorageTraits,
        };

        struct TestDirStore(PathBuf);
        impl TestDirStore {
            fn path(&self, key: &StoreKey) -> PathBuf {
                self.0.join(key.as_str())
            }
        }
        impl ReadableStorageTraits for TestDirStore {
            fn get(&self, key: &StoreKey) -> std::result::Result<MaybeBytes, StorageError> {
                match fs::read(self.path(key)) {
                    Ok(b) => Ok(Some(ZBytes::from(b))),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                    Err(e) => Err(e.into()),
                }
            }
            fn get_partial_many<'a>(
                &'a self,
                key: &StoreKey,
                byte_ranges: ByteRangeIterator<'a>,
            ) -> std::result::Result<MaybeBytesIterator<'a>, StorageError> {
                let Some(b) = self.get(key)? else {
                    return Ok(None);
                };
                let total = b.len() as u64;
                Ok(Some(Box::new(byte_ranges.map(move |r| {
                    let s = r.start(total);
                    let e = r.end(total);
                    if e > total {
                        return Err(InvalidByteRangeError::new(r, total).into());
                    }
                    Ok(b.slice(s as usize..e as usize))
                }))))
            }
            fn size_key(&self, key: &StoreKey) -> std::result::Result<Option<u64>, StorageError> {
                match fs::metadata(self.path(key)) {
                    Ok(m) => Ok(Some(m.len())),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                    Err(e) => Err(e.into()),
                }
            }
            fn supports_get_partial(&self) -> bool {
                false
            }
        }
        impl WritableStorageTraits for TestDirStore {
            fn set(&self, key: &StoreKey, value: ZBytes) -> std::result::Result<(), StorageError> {
                let p = self.path(key);
                if let Some(parent) = p.parent() {
                    fs::create_dir_all(parent)?;
                }
                fs::write(p, value)?;
                Ok(())
            }
            fn set_partial_many(
                &self,
                key: &StoreKey,
                offset_values: OffsetBytesIterator<'_>,
            ) -> std::result::Result<(), StorageError> {
                zarrs::storage::store_set_partial_many(self, key, offset_values)
            }
            fn erase(&self, key: &StoreKey) -> std::result::Result<(), StorageError> {
                let _ = fs::remove_file(self.path(key));
                Ok(())
            }
            fn erase_prefix(&self, _prefix: &StorePrefix) -> std::result::Result<(), StorageError> {
                Ok(())
            }
            fn supports_set_partial(&self) -> bool {
                false
            }
        }

        let dir = TempDir::new().unwrap();
        let store = Arc::new(TestDirStore(dir.path().to_path_buf()));
        GroupBuilder::new()
            .build(store.clone(), "/")
            .unwrap()
            .store_metadata()
            .unwrap();

        let times = [0.0f64, 1.0, 2.0, 3.0];
        let lats = [48.0f64, 49.0, 50.0, 51.0];
        let lons = [0.0f64, 1.0, 2.0, 3.0, 4.0, 5.0];

        let make_1d = |path: &str, name: &str, units: Option<&str>, vals: &[f64]| {
            let mut attrs = serde_json::Map::new();
            if let Some(u) = units {
                attrs.insert("units".into(), serde_json::json!(u));
            }
            let arr = ArrayBuilder::new(
                vec![vals.len() as u64],
                vec![vals.len() as u64],
                data_type::float64(),
                f64::NAN,
            )
            .dimension_names(Some([name]))
            .attributes(attrs)
            .build(store.clone(), path)
            .unwrap();
            arr.store_metadata().unwrap();
            arr.store_array_subset(&ArraySubset::new_with_shape(vec![vals.len() as u64]), vals)
                .unwrap();
        };
        make_1d("/time", "time", Some("days since 2025-01-01"), &times);
        make_1d("/lat", "lat", Some("degrees_north"), &lats);
        make_1d("/lon", "lon", Some("degrees_east"), &lons);

        let mut data = Vec::with_capacity(times.len() * lats.len() * lons.len());
        for t in 0..times.len() {
            for y in 0..lats.len() {
                for x in 0..lons.len() {
                    data.push(285.0 + (t * 3 + y + x) as f32 * 0.5);
                }
            }
        }

        // Single (4, 4, 6) shard split into (2, 2, 3) Blosc-compressed subchunks.
        let mut attrs = serde_json::Map::new();
        attrs.insert("units".into(), serde_json::json!("K"));
        let blosc = Arc::new(
            BloscCodec::new(
                BloscCompressor::Zstd,
                BloscCompressionLevel::try_from(1).unwrap(),
                None,
                BloscShuffleMode::Shuffle,
                Some(4),
            )
            .unwrap(),
        );
        let sharded =
            ArrayBuilder::new(vec![4, 4, 6], vec![4, 4, 6], data_type::float32(), f32::NAN)
                .subchunk_shape(vec![2, 2, 3])
                .bytes_to_bytes_codecs(vec![blosc])
                .dimension_names(Some(["time", "lat", "lon"]))
                .attributes(attrs.clone())
                .build(store.clone(), "/t2m")
                .unwrap();
        sharded.store_metadata().unwrap();
        sharded
            .store_array_subset(&ArraySubset::new_with_shape(vec![4, 4, 6]), data.as_slice())
            .unwrap();

        let dir_unsharded = TempDir::new().unwrap();
        let store_u = Arc::new(TestDirStore(dir_unsharded.path().to_path_buf()));
        GroupBuilder::new()
            .build(store_u.clone(), "/")
            .unwrap()
            .store_metadata()
            .unwrap();
        for (p, n, u, v) in [
            ("/time", "time", Some("days since 2025-01-01"), &times[..]),
            ("/lat", "lat", Some("degrees_north"), &lats[..]),
            ("/lon", "lon", Some("degrees_east"), &lons[..]),
        ] {
            let mut a = serde_json::Map::new();
            if let Some(u) = u {
                a.insert("units".into(), serde_json::json!(u));
            }
            let arr = ArrayBuilder::new(
                vec![v.len() as u64],
                vec![v.len() as u64],
                data_type::float64(),
                f64::NAN,
            )
            .dimension_names(Some([n]))
            .attributes(a)
            .build(store_u.clone(), p)
            .unwrap();
            arr.store_metadata().unwrap();
            arr.store_array_subset(&ArraySubset::new_with_shape(vec![v.len() as u64]), v)
                .unwrap();
        }
        let unsharded =
            ArrayBuilder::new(vec![4, 4, 6], vec![2, 2, 3], data_type::float32(), f32::NAN)
                .bytes_to_bytes_codecs(vec![Arc::new(GzipCodec::new(1).unwrap())])
                .dimension_names(Some(["time", "lat", "lon"]))
                .attributes(attrs)
                .build(store_u, "/t2m")
                .unwrap();
        unsharded.store_metadata().unwrap();
        unsharded
            .store_array_subset(&ArraySubset::new_with_shape(vec![4, 4, 6]), data.as_slice())
            .unwrap();

        let opts = ZarrOpenOptions::new();
        let (meta_s, info_s) =
            super::super::metadata::inspect_zarr_cube(dir.path().to_str().unwrap(), &opts).unwrap();
        assert_eq!(info_s.format, super::super::metadata::ZarrFormat::V3);
        assert!(meta_s.array.is_sharded);
        assert_eq!(meta_s.array.chunks, vec![2, 2, 3]);

        let mut cfg = ZarrScanConfig {
            raster: MultiResolutionConfig::single(4),
            res_spec: None,
            traversal: ZarrTraversal::SpaceMajor,
            ..Default::default()
        };
        cfg.raster.transfer = TransferMode::OVERLAY;

        let b_s: Vec<_> = scan_zarr(dir.path().to_str().unwrap(), &opts, &cfg)
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        let b_u: Vec<_> = scan_zarr(dir_unsharded.path().to_str().unwrap(), &opts, &cfg)
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();

        let m_s = collect_long_map(b_s, GridKind::H3);
        let m_u = collect_long_map(b_u, GridKind::H3);
        assert!(!m_s.is_empty());
        assert_eq!(m_s.len(), m_u.len());
        for (k, v) in &m_s {
            assert!((v - m_u[k]).abs() < 1e-10, "key {k:?}: {v} vs {}", m_u[k]);
        }

        // Keep the storage fill distinct from the scientific missing value.
        let meta_path = dir.path().join("t2m/zarr.json");
        let mut doc: serde_json::Value =
            serde_json::from_slice(&fs::read(&meta_path).unwrap()).unwrap();
        doc["fill_value"] = serde_json::json!(0);
        doc["attributes"]["_FillValue"] = serde_json::json!(-9999);
        fs::write(&meta_path, serde_json::to_vec(&doc).unwrap()).unwrap();
        let cube = ZarrCubeMetadata::open(dir.path().to_str().unwrap(), &opts).unwrap();
        assert_eq!(cube.nodata, Some(-9999.));
        assert_eq!(cube.array.fill_value, Some(0.));
        cfg.raster.decode_budget_bytes = cube.array.chunk_raw_byte_len() * 2;
        assert_eq!(default_cache_cap(&cfg.raster, &cube.array), 2);
    }

    /// Every cell's mean under both traversals of the cube at `dir`.
    fn all_means(dir: &std::path::Path, open: &ZarrOpenOptions) -> Vec<f64> {
        let mut means = Vec::new();
        for traversal in [ZarrTraversal::TimeMajor, ZarrTraversal::SpaceMajor] {
            let cfg = ZarrScanConfig {
                raster: MultiResolutionConfig::single(3),
                res_spec: None,
                traversal,
                kind: KindSpec::Continuous,
                ..Default::default()
            };
            let batches = scan_zarr(dir.to_str().unwrap(), open, &cfg)
                .unwrap()
                .collect::<Result<Vec<_>>>()
                .unwrap();
            let map = collect_long_map(batches, GridKind::H3);
            assert!(!map.is_empty());
            means.extend(map.into_values());
        }
        means
    }

    #[test]
    fn unsigned_attribute_and_every_missing_value_are_honored() {
        let dir = TempDir::new().unwrap();
        let lats: Vec<_> = (0..8).map(|i| 50.0 - f64::from(i)).collect();
        let lons: Vec<_> = (0..8).map(f64::from).collect();
        build_v2_cube(
            dir.path(),
            &[0.0, 1.0],
            &lats,
            &lons,
            [1, 4, 8],
            &[0.0; 128],
            None,
            None,
        );
        fs::write(
            dir.path().join("t2m/.zarray"),
            br#"{"zarr_format":2,"shape":[2,8,8],"chunks":[1,4,8],"dtype":"|i1","compressor":null,"fill_value":-1,"filters":null,"order":"C"}"#,
        )
        .unwrap();
        // 200 stored as -56, with samples of each of the three missing values.
        let chunk: Vec<u8> = (0..32)
            .map(|i| match i % 8 {
                0 => 255,
                1 => 254,
                2 => 7,
                _ => 200,
            })
            .collect();
        for (t, y) in [(0, 0), (0, 1), (1, 0), (1, 1)] {
            fs::write(dir.path().join(format!("t2m/{t}.{y}.0")), &chunk).unwrap();
        }
        let set_attrs = |unsigned: &str| {
            let attrs = serde_json::json!({
                "_ARRAY_DIMENSIONS": ["time", "lat", "lon"],
                "_Unsigned": unsigned,
                "missing_value": [-2, 7],
            });
            fs::write(dir.path().join("t2m/.zattrs"), attrs.to_string()).unwrap();
        };
        let open = ZarrOpenOptions::new();
        set_attrs("true");
        assert!(all_means(dir.path(), &open).iter().all(|&m| m == 200.0));
        let cube = ZarrCubeMetadata::open(dir.path().to_str().unwrap(), &open).unwrap();
        assert_eq!(cube.array.fill_value, Some(255.0));
        assert_eq!(cube.nodata, Some(255.0));
        set_attrs("false");
        assert!(all_means(dir.path(), &open).iter().all(|&m| m == -56.0));

        // An explicit nodata value replaces all of the file's.
        set_attrs("true");
        let mut open = ZarrOpenOptions::new();
        open.nodata = Some(200.0);
        let means = all_means(dir.path(), &open);
        assert!(means.iter().any(|&m| m == 7.0 || m == 254.0 || m == 255.0));
        assert!(!means.contains(&200.0));
    }

    #[test]
    fn v3_base64_fill_value_is_masked() {
        let dir = TempDir::new().unwrap();
        let array = |name: &str, shape: &[usize], dtype: &str, attrs: serde_json::Value| {
            fs::create_dir_all(dir.path().join(name).join("c/0/0")).unwrap();
            let dims: Vec<_> = if shape.len() == 1 {
                vec![name]
            } else {
                vec!["time", "lat", "lon"]
            };
            let meta = serde_json::json!({
                "zarr_format": 3, "node_type": "array", "shape": shape, "data_type": dtype,
                "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": shape}},
                "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
                "fill_value": 0.0,
                "codecs": [{"name": "bytes", "configuration": {"endian": "little"}}],
                "attributes": attrs, "dimension_names": dims,
            });
            fs::write(dir.path().join(name).join("zarr.json"), meta.to_string()).unwrap();
        };
        fs::write(
            dir.path().join("zarr.json"),
            br#"{"zarr_format":3,"node_type":"group","attributes":{}}"#,
        )
        .unwrap();
        let lats: Vec<_> = (0..8).map(|i| 50.0 - f64::from(i)).collect();
        let lons: Vec<_> = (0..8).map(f64::from).collect();
        for (name, values) in [("time", &vec![0.0]), ("lat", &lats), ("lon", &lons)] {
            array(name, &[values.len()], "float64", serde_json::json!({}));
            fs::remove_dir_all(dir.path().join(name).join("c/0")).unwrap();
            write_f64_raw(&dir.path().join(name).join("c/0"), values);
        }
        array(
            "t2m",
            &[1, 8, 8],
            "float32",
            serde_json::json!({"_FillValue": "AAAAAAA4j8A="}),
        );
        let data: Vec<u8> = (0..64)
            .flat_map(|i| if i % 2 == 0 { -999.0f32 } else { 10.0 }.to_le_bytes())
            .collect();
        fs::write(dir.path().join("t2m/c/0/0/0"), data).unwrap();
        let means = all_means(dir.path(), &ZarrOpenOptions::new());
        assert!(means.iter().all(|&m| m == 10.0), "{means:?}");
    }
}
