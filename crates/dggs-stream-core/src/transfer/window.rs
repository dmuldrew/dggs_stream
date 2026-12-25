//! A band of raster rows held natively (zero-copy tiles) or widened to `f64`,
//! for interpolation and overlay.

use std::collections::HashMap;
use std::ops::{Range, RangeInclusive};
use std::sync::Arc;
use tiff::decoder::DecodingResult;

use crate::aggregator::multi_horizon::borrowed::BorrowedSamples;
use crate::aggregator::simd::SimdSpanAccumulate;
use crate::error::{DggsStreamError, Result};
use crate::raster::geotiff::{ChunkLayout, GeoTiffStreamReader, MaskChunkCache};
use crate::raster::metadata::BandScaling;
use crate::raster::mosaic::TileDescriptor;
use crate::raster::prefetch::{decoded_buffer_bytes, PrefetchedChunk, PrefetchedChunkReader};
use crate::raster::RasterChunk;

use super::TransferAccumulator;

#[derive(Clone)]
enum CachedChunk {
    AllNoData {
        nodata_bits: Option<u64>,
    },
    NativeSingleBand {
        bounds: RasterChunk,
        row_stride: usize,
        data: Arc<DecodingResult>,
    },
    DenseF64 {
        bounds: RasterChunk,
        planes: Arc<Vec<f64>>,
    },
}

impl CachedChunk {
    fn byte_size(&self) -> usize {
        match self {
            Self::AllNoData { .. } => 0,
            Self::NativeSingleBand { data, .. } => decoded_buffer_bytes(data),
            Self::DenseF64 { planes, .. } => planes.capacity() * size_of::<f64>(),
        }
    }
}

/// Decoded chunks kept between consecutive windows of one tile, so a chunk that spans
/// two windows (or supplies an interpolation margin) is decoded once. It holds only
/// the chunks of the current and next window; block planning sizes windows to fit
/// `decode_budget_bytes` (see `plan_tile`).
#[derive(Default)]
pub struct ChunkCache {
    /// Widen every window to `f64`, to compare both window kinds.
    #[cfg(test)]
    dense_only: bool,
    mask: MaskChunkCache,
    chunks: HashMap<u32, CachedChunk>,
}

impl ChunkCache {
    /// A cache whose windows are always widened to `f64`.
    #[cfg(test)]
    pub(in crate::transfer) fn dense_only() -> Self {
        Self {
            dense_only: true,
            ..Self::default()
        }
    }

    /// Whether windows must be widened to `f64` whatever the raster.
    #[inline]
    fn forces_dense(&self) -> bool {
        #[cfg(test)]
        {
            self.dense_only
        }
        #[cfg(not(test))]
        {
            false
        }
    }

    /// Indices of the cached chunks, sorted.
    #[cfg(test)]
    pub(in crate::transfer) fn cached_indices(&self) -> Vec<u32> {
        let mut indices: Vec<u32> = self.chunks.keys().copied().collect();
        indices.sort_unstable();
        indices
    }

    /// Share `from`'s decoded chunks that a window of `rows` and `cols` reads and this
    /// cache lacks, so the window reads them without decoding them again. Both caches
    /// must serve the same tile and bands. Returns how many were shared.
    pub(in crate::transfer) fn share_from(
        &mut self,
        from: &ChunkCache,
        layout: &ChunkLayout,
        width: u32,
        rows: &Range<u32>,
        cols: &Range<u32>,
    ) -> usize {
        if rows.is_empty() || cols.is_empty() {
            return 0;
        }
        let chunk_height = layout.chunk_height.max(1);
        let chunk_width = layout.chunk_width.max(1);
        let chunk_rows = rows.start / chunk_height..=(rows.end - 1) / chunk_height;
        let chunk_cols = cols.start / chunk_width..cols.end.div_ceil(chunk_width);
        let mut shared = 0;
        for (&index, chunk) in &from.chunks {
            if !self.chunks.contains_key(&index)
                && chunk_in_window(layout, width, &chunk_rows, &chunk_cols, None, index)
            {
                self.chunks.insert(index, chunk.clone());
                shared += 1;
            }
        }
        shared
    }

    /// Bytes of decoded chunks held that `owner` (a cache of the same tile) does not
    /// also hold.
    pub(in crate::transfer) fn held_bytes_beyond(&self, owner: Option<&ChunkCache>) -> usize {
        self.chunks
            .iter()
            .filter(|(index, _)| !owner.is_some_and(|o| o.chunks.contains_key(index)))
            .map(|(_, chunk)| chunk.byte_size())
            .sum()
    }

    /// Sample decoded memory alongside the prefetcher. Native cache entries
    /// keep their prefetch charges, while widened planes are separate allocations.
    pub(in crate::transfer) fn decoded_bytes(
        &self,
        prefetcher: Option<&PrefetchedChunkReader>,
    ) -> usize {
        let Some(pf) = prefetcher else {
            return self.held_bytes_beyond(None);
        };
        let widened: usize = self
            .chunks
            .values()
            .filter(|chunk| matches!(chunk, CachedChunk::DenseF64 { .. }))
            .map(CachedChunk::byte_size)
            .sum();
        pf.peak_decoded_bytes()
            .max(widened + pf.charged_decoded_bytes())
    }

    /// Forget every chunk (when moving to another tile).
    pub fn clear(&mut self) {
        self.clear_and_recycle(None);
    }

    pub(in crate::transfer) fn clear_and_recycle(
        &mut self,
        prefetcher: Option<&PrefetchedChunkReader>,
    ) {
        if let Some(pf) = prefetcher {
            for (_, chunk) in self.chunks.drain() {
                return_chunk(chunk, pf);
            }
        } else {
            self.chunks.clear();
        }
        self.mask = Default::default();
    }

    /// Keep only the chunks the next window reads: inside its chunk rows and columns and
    /// outside its unread column `gap`. A gap chunk would otherwise stay held, and charged
    /// to a prefetcher's decode budget, while the window waits for its own chunks
    /// (`plan_run_chunk_misses` evicts the same chunks).
    fn retain_chunk_window(
        &mut self,
        layout: &ChunkLayout,
        width: u32,
        chunk_rows: &RangeInclusive<u32>,
        chunk_cols: &Range<u32>,
        gap: Option<&Range<u32>>,
        prefetcher: Option<&PrefetchedChunkReader>,
    ) {
        let keep = |index: u32| chunk_in_window(layout, width, chunk_rows, chunk_cols, gap, index);
        if let Some(pf) = prefetcher {
            for (_, chunk) in self.chunks.extract_if(|&index, _| !keep(index)) {
                return_chunk(chunk, pf);
            }
        } else {
            self.chunks.retain(|&index, _| keep(index));
        }
    }
}

/// Return an evicted chunk's prefetched buffer: recycle it, or, while a window still
/// shares it, uncharge it from the prefetcher's decode budget (it is freed with that
/// window).
fn return_chunk(chunk: CachedChunk, prefetcher: &PrefetchedChunkReader) {
    if let CachedChunk::NativeSingleBand { data, .. } = chunk {
        match Arc::try_unwrap(data) {
            Ok(buf) => prefetcher.recycle(buf),
            Err(shared) => prefetcher.release(decoded_buffer_bytes(&shared)),
        }
    }
}

/// Whether chunk `index` is one a window over `chunk_rows` x `chunk_cols` reads: inside
/// both ranges and not wholly in the unread column `gap`.
pub(super) fn chunk_in_window(
    layout: &ChunkLayout,
    width: u32,
    chunk_rows: &RangeInclusive<u32>,
    chunk_cols: &Range<u32>,
    gap: Option<&Range<u32>>,
    index: u32,
) -> bool {
    let chunk_row = index / layout.chunks_across;
    let chunk_col = index % layout.chunks_across;
    chunk_rows.contains(&chunk_row)
        && chunk_cols.contains(&chunk_col)
        && !chunk_col_in_gap(chunk_col, layout.chunk_width, width, gap)
}

/// Whether every column of chunk column `chunk_col` lies in `gap`: columns a window
/// leaves unread (see [`RowWindow::load_bands_skipping`]).
#[inline]
pub(super) fn chunk_col_in_gap(
    chunk_col: u32,
    chunk_width: u32,
    width: u32,
    gap: Option<&Range<u32>>,
) -> bool {
    gap.is_some_and(|gap| {
        let start = chunk_col.saturating_mul(chunk_width);
        let end = start.saturating_add(chunk_width).min(width);
        gap.start <= start && end <= gap.end
    })
}

/// Whether chunk `index` carries no readable data for `band_indices` or `alpha_index`.
#[inline]
pub(super) fn chunk_is_absent(
    reader: &GeoTiffStreamReader,
    index: u32,
    band_indices: &[usize],
    alpha_index: Option<usize>,
) -> bool {
    alpha_index.is_some_and(|a| !reader.band_chunk_present(index, a))
        || !band_indices
            .iter()
            .any(|&b| reader.band_chunk_present(index, b))
}

/// Whether a tile and band selection qualify for zero-copy single-band native windows.
#[inline]
pub(super) fn supports_native_tiled_window(tile: &TileDescriptor, band_count: usize) -> bool {
    let meta = &tile.reader.metadata;
    band_count == 1
        && meta.samples_per_pixel.max(1) == 1
        && meta.alpha_sample.is_none()
        && !meta.has_internal_mask()
}

struct NativeChunk {
    bounds: RasterChunk,
    row_stride: usize,
    data: Arc<DecodingResult>,
}

struct TiledNativeWindow {
    chunk_width: u32,
    chunk_height: u32,
    first_chunk_row: u32,
    first_chunk_col: u32,
    chunk_rows: u32,
    chunk_cols: u32,
    chunks: Vec<Option<NativeChunk>>,
    nodata: Option<f64>,
    scaling: BandScaling,
}

impl TiledNativeWindow {
    #[inline]
    fn chunk_at(&self, col: u32, row: u32) -> Option<&NativeChunk> {
        let chunk_row = row / self.chunk_height;
        let chunk_col = col / self.chunk_width;
        let rel_row = chunk_row.checked_sub(self.first_chunk_row)?;
        let rel_col = chunk_col.checked_sub(self.first_chunk_col)?;
        if rel_col >= self.chunk_cols {
            return None;
        }
        let slot = rel_row as usize * self.chunk_cols as usize + rel_col as usize;
        self.chunks.get(slot)?.as_ref()
    }

    #[inline]
    fn pixel_value(&self, col: u32, row: u32) -> Option<f64> {
        let chunk = self.chunk_at(col, row)?;
        let local_row = (row - chunk.bounds.row_offset) as usize;
        let local_col = (col - chunk.bounds.col_offset) as usize;
        let idx = local_row * chunk.row_stride + local_col;
        let samples = BorrowedSamples::from(chunk.data.as_ref());
        crate::dispatch_samples!(samples, self.nodata, |slice, nd| {
            slice.get(idx).copied().and_then(|v| {
                SimdSpanAccumulate::is_valid(v, nd)
                    .then(|| self.scaling.apply(SimdSpanAccumulate::to_f64_val(v)))
                    .filter(|scaled| scaled.is_finite())
            })
        })
    }

    fn accumulate_unit_span<A: TransferAccumulator>(
        &self,
        row: u32,
        col_start: u32,
        col_end: u32,
        acc: &mut A,
    ) -> usize {
        let chunk_row = row / self.chunk_height;
        let Some(rel_row) = chunk_row.checked_sub(self.first_chunk_row) else {
            return 0;
        };
        let c_start = (col_start / self.chunk_width).max(self.first_chunk_col);
        let c_end = col_end
            .div_ceil(self.chunk_width)
            .min(self.first_chunk_col + self.chunk_cols);
        let mut valid = 0;
        for chunk_col in c_start..c_end {
            let rel_col = chunk_col - self.first_chunk_col;
            let slot = rel_row as usize * self.chunk_cols as usize + rel_col as usize;
            let Some(Some(chunk)) = self.chunks.get(slot) else {
                continue;
            };
            let tile_c0 = chunk.bounds.col_offset;
            let tile_c1 = tile_c0 + chunk.bounds.width;
            let seg_c0 = col_start.max(tile_c0);
            let seg_c1 = col_end.min(tile_c1);
            if seg_c0 >= seg_c1 {
                continue;
            }
            let local_row = (row - chunk.bounds.row_offset) as usize;
            let local_c0 = (seg_c0 - tile_c0) as usize;
            let len = (seg_c1 - seg_c0) as usize;
            let samples = BorrowedSamples::from(chunk.data.as_ref());
            let sub = samples
                .window(local_row * chunk.row_stride + local_c0, len)
                .expect("validated native chunk bounds");
            valid += acc.add_band_native_unit_slice(0, sub, self.nodata, self.scaling);
        }
        valid
    }
}

enum WindowStorage {
    /// Band-major planes of columns `first_col..first_col + cols` of the window's rows.
    DenseF64 {
        first_col: u32,
        cols: u32,
        values: Vec<f64>,
    },
    TiledNative(TiledNativeWindow),
}

/// Selected bands’ values over a contiguous range of rows. Columns are the raster's; those
/// outside the ones loaded read as missing.
/// Exposed pixels behave as `f64` where NoData and non-finite samples yield `None`.
pub struct RowWindow {
    width: u32,
    raster_height: u32,
    first_row: u32,
    rows: u32,
    storage: WindowStorage,
}

/// What to read from a tile: the band and how stored values become values.
#[derive(Debug, Clone, Copy)]
pub struct BandSelection {
    /// 1-based band.
    pub band: usize,
    /// NoData override; `None` uses the raster's own.
    pub nodata: Option<f64>,
    /// Apply the band's GDAL scale and offset.
    pub apply_scale_offset: bool,
}

impl RowWindow {
    /// A window over the given values (row-major, `width` per row), starting at
    /// `first_row` of a raster `raster_height` rows tall.
    pub fn from_values(width: u32, raster_height: u32, first_row: u32, values: Vec<f64>) -> Self {
        let rows = if width == 0 {
            0
        } else {
            (values.len() / width as usize) as u32
        };
        Self {
            width,
            raster_height,
            first_row,
            rows,
            storage: WindowStorage::DenseF64 {
                first_col: 0,
                cols: width,
                values,
            },
        }
    }

    /// Raster width in pixels.
    pub fn width(&self) -> u32 {
        self.width
    }

    /// Height of the whole raster in rows (not of the window).
    pub fn raster_height(&self) -> u32 {
        self.raster_height
    }

    /// Bytes of `f64` values the window holds itself (zero for a native window, whose
    /// chunks its cache holds).
    pub(super) fn dense_bytes(&self) -> usize {
        match &self.storage {
            WindowStorage::DenseF64 { values, .. } => values.capacity() * size_of::<f64>(),
            WindowStorage::TiledNative(_) => 0,
        }
    }

    /// The rows the window holds.
    pub fn rows(&self) -> Range<u32> {
        self.first_row..self.first_row + self.rows
    }

    /// Returns `true` if any chunk intersecting the pixel bounding box may contain valid data
    /// (always `true` for dense `f64` windows).
    #[inline]
    pub(super) fn bbox_has_any_data(&self, min_x: f64, max_x: f64, min_y: f64, max_y: f64) -> bool {
        if !(min_x < max_x && min_y < max_y) {
            return false;
        }
        match &self.storage {
            WindowStorage::DenseF64 { .. } => true,
            WindowStorage::TiledNative(native) => {
                if native.chunk_rows == 0
                    || native.chunk_cols == 0
                    || self.rows == 0
                    || self.width == 0
                {
                    return false;
                }
                let r_lo = min_y.floor().max(f64::from(self.first_row));
                let r_hi = max_y.ceil().min(f64::from(self.first_row + self.rows));
                let c_lo = min_x.floor().max(0.0);
                let c_hi = max_x.ceil().min(f64::from(self.width));
                if !(r_lo < r_hi && c_lo < c_hi) {
                    return false;
                }
                let r0 = r_lo as u32;
                let r1 = (r_hi as u32).saturating_sub(1);
                let c0 = c_lo as u32;
                let c1 = (c_hi as u32).saturating_sub(1);
                let cr0 = (r0 / native.chunk_height).max(native.first_chunk_row);
                let cr1 =
                    (r1 / native.chunk_height).min(native.first_chunk_row + native.chunk_rows - 1);
                let cc0 = (c0 / native.chunk_width).max(native.first_chunk_col);
                let cc1 =
                    (c1 / native.chunk_width).min(native.first_chunk_col + native.chunk_cols - 1);
                if cr0 > cr1 || cc0 > cc1 {
                    return false;
                }
                for cr in cr0..=cr1 {
                    let rel_row = (cr - native.first_chunk_row) as usize;
                    for cc in cc0..=cc1 {
                        let rel_col = (cc - native.first_chunk_col) as usize;
                        let slot = rel_row * native.chunk_cols as usize + rel_col;
                        if native.chunks.get(slot).is_some_and(Option::is_some) {
                            return true;
                        }
                    }
                }
                false
            }
        }
    }

    /// Coalesced pixel column runs within `cols` where chunks intersecting `rows` may
    /// hold valid data. Returns `None` for dense `f64` windows where chunk presence
    /// cannot prune columns.
    pub(super) fn data_col_runs(
        &self,
        rows: &Range<u32>,
        cols: &Range<u32>,
    ) -> Option<Vec<Range<u32>>> {
        let WindowStorage::TiledNative(native) = &self.storage else {
            return None;
        };
        let r0 = rows.start.max(self.first_row);
        let r1 = rows.end.min(self.first_row + self.rows);
        let c0 = cols.start;
        let c1 = cols.end.min(self.width);
        if r0 >= r1
            || c0 >= c1
            || native.chunk_rows == 0
            || native.chunk_cols == 0
            || self.rows == 0
            || self.width == 0
        {
            return Some(Vec::new());
        }
        let cr0 = (r0 / native.chunk_height).max(native.first_chunk_row);
        let cr1 =
            ((r1 - 1) / native.chunk_height).min(native.first_chunk_row + native.chunk_rows - 1);
        let cc0 = (c0 / native.chunk_width).max(native.first_chunk_col);
        let cc1 =
            ((c1 - 1) / native.chunk_width).min(native.first_chunk_col + native.chunk_cols - 1);
        if cr0 > cr1 || cc0 > cc1 {
            return Some(Vec::new());
        }
        let mut runs = Vec::new();
        let mut active_start: Option<u32> = None;
        let mut active_end: u32 = 0;
        for cc in cc0..=cc1 {
            let rel_col = (cc - native.first_chunk_col) as usize;
            let has_data = (cr0..=cr1).any(|cr| {
                let rel_row = (cr - native.first_chunk_row) as usize;
                let slot = rel_row * native.chunk_cols as usize + rel_col;
                native.chunks.get(slot).is_some_and(Option::is_some)
            });
            if has_data {
                let px_start = (cc * native.chunk_width).max(c0);
                let px_end = ((cc + 1).saturating_mul(native.chunk_width)).min(c1);
                if px_start < px_end {
                    match active_start {
                        Some(_) if px_start <= active_end => {
                            active_end = active_end.max(px_end);
                        }
                        Some(start) => {
                            runs.push(start..active_end);
                            active_start = Some(px_start);
                            active_end = px_end;
                        }
                        None => {
                            active_start = Some(px_start);
                            active_end = px_end;
                        }
                    }
                }
            }
        }
        if let Some(start) = active_start {
            runs.push(start..active_end);
        }
        Some(runs)
    }

    /// The value of pixel `(col, row)`; `None` if it is NoData or outside the window.
    #[inline]
    pub fn get(&self, col: i64, row: i64) -> Option<f64> {
        let r = row - i64::from(self.first_row);
        if col < 0 || col >= i64::from(self.width) || r < 0 || r >= i64::from(self.rows) {
            return None;
        }
        match &self.storage {
            WindowStorage::DenseF64 {
                first_col,
                cols,
                values,
            } => {
                let col = col - i64::from(*first_col);
                if !(0..i64::from(*cols)).contains(&col) {
                    return None;
                }
                let value = values[r as usize * *cols as usize + col as usize];
                (!value.is_nan()).then_some(value)
            }
            WindowStorage::TiledNative(native) => native.pixel_value(col as u32, row as u32),
        }
    }

    /// Read `rows` of `tile` (clamped to the raster). Chunks are decoded through
    /// `cache`, which afterwards holds only the chunks this window used.
    pub fn load(
        tile: &TileDescriptor,
        selection: BandSelection,
        rows: Range<u32>,
        cache: &mut ChunkCache,
    ) -> Result<Self> {
        Self::load_bands(
            tile,
            &[selection.band],
            selection,
            rows,
            0..tile.reader.metadata.width,
            cache,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn load_bands(
        tile: &TileDescriptor,
        bands: &[usize],
        selection: BandSelection,
        rows: Range<u32>,
        cols: Range<u32>,
        cache: &mut ChunkCache,
        prefetcher: Option<&PrefetchedChunkReader>,
        profile: Option<&crate::run_profile::RunProfile>,
    ) -> Result<Self> {
        Self::load_bands_skipping(
            tile, bands, selection, rows, cols, None, cache, prefetcher, profile,
        )
    }

    /// [`Self::load_bands`], leaving unread every chunk whose columns all lie in `gap`
    /// (pixels there read as missing). A seam window of a 360° raster reads both edges
    /// of the row this way without decoding its middle.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn load_bands_skipping(
        tile: &TileDescriptor,
        bands: &[usize],
        selection: BandSelection,
        rows: Range<u32>,
        cols: Range<u32>,
        gap: Option<&Range<u32>>,
        cache: &mut ChunkCache,
        prefetcher: Option<&PrefetchedChunkReader>,
        profile: Option<&crate::run_profile::RunProfile>,
    ) -> Result<Self> {
        debug_assert!(!bands.is_empty());
        let meta = &tile.reader.metadata;
        let (width, height) = (meta.width, meta.height);
        let rows = rows.start.min(height)..rows.end.min(height);
        let cols = cols.start.min(width)..cols.end.min(width);
        let layout = tile.reader.chunk_layout;
        if rows.is_empty() || cols.is_empty() || width == 0 {
            return Ok(Self {
                width,
                raster_height: height,
                first_row: rows.start,
                rows: rows.len() as u32,
                storage: WindowStorage::DenseF64 {
                    first_col: cols.start,
                    cols: 0,
                    values: Vec::new(),
                },
            });
        }
        let chunk_rows = rows.start / layout.chunk_height..=(rows.end - 1) / layout.chunk_height;
        let chunk_cols = cols.start / layout.chunk_width..cols.end.div_ceil(layout.chunk_width);
        // A widened window holds the columns of its chunks, not of the whole raster.
        let held = chunk_cols.start * layout.chunk_width
            ..chunk_cols.end.saturating_mul(layout.chunk_width).min(width);
        let plane_len = rows.len() * held.len();
        cache.retain_chunk_window(&layout, width, &chunk_rows, &chunk_cols, gap, prefetcher);
        let nodata = tile.reader.nodata_marker(selection.nodata);
        let spp = usize::from(meta.samples_per_pixel.max(1));

        // A pixel whose alpha sample is zero is transparent: missing, as in the center
        // kernel (`walker::is_transparent`).
        let alpha_index = meta.alpha_sample.map(usize::from).filter(|&a| a < spp);
        let layouts: Vec<_> = bands
            .iter()
            .map(|&band| {
                let scaling = if selection.apply_scale_offset {
                    meta.band_scaling(band)
                } else {
                    BandScaling::IDENTITY
                };
                (
                    Layout {
                        spp,
                        band_index: band.saturating_sub(1).min(spp - 1),
                        alpha_index,
                    },
                    scaling,
                )
            })
            .collect();
        let band_indices: Vec<_> = layouts.iter().map(|(l, _)| l.band_index).collect();

        let chunk_rows_count = (*chunk_rows.end() - *chunk_rows.start() + 1) as usize;
        let chunk_cols_count = chunk_cols.len();
        let has_dense_cached = cache
            .chunks
            .values()
            .any(|c| matches!(c, CachedChunk::DenseF64 { .. }));
        let use_native = spp == 1
            && alpha_index.is_none()
            && !meta.has_internal_mask()
            && bands.len() == 1
            && !has_dense_cached
            && !cache.forces_dense();

        let mut native_chunks = use_native.then(|| {
            (0..chunk_rows_count * chunk_cols_count)
                .map(|_| None)
                .collect::<Vec<Option<NativeChunk>>>()
        });
        let mut values = if use_native {
            Vec::new()
        } else {
            vec![f64::NAN; plane_len * bands.len()]
        };

        // Open lazily so cached and sparse chunks need no TIFF decoder.
        let mut decoder = None;
        let first_chunk_row = *chunk_rows.start();
        let first_chunk_col = chunk_cols.start;
        for chunk_row in chunk_rows {
            for chunk_col in chunk_cols.clone() {
                if chunk_col_in_gap(chunk_col, layout.chunk_width, width, gap) {
                    continue;
                }
                let index = chunk_row * layout.chunks_across + chunk_col;
                let bounds = layout.get_chunk_bounds(index, width, height);
                if bounds.width == 0 || bounds.height == 0 {
                    continue;
                }
                if chunk_is_absent(&tile.reader, index, &band_indices, alpha_index) {
                    continue;
                }

                if let Some(cached) = cache.chunks.get(&index) {
                    let mut cache_hit = true;
                    match cached {
                        CachedChunk::AllNoData { nodata_bits }
                            if *nodata_bits == nodata.map(f64::to_bits) => {}
                        CachedChunk::AllNoData { .. } => {
                            cache_hit = false;
                        }
                        CachedChunk::NativeSingleBand {
                            bounds: cbounds,
                            row_stride,
                            data,
                        } => {
                            if let Some(ref mut grid) = native_chunks {
                                let slot = (chunk_row - first_chunk_row) as usize
                                    * chunk_cols_count
                                    + (chunk_col - first_chunk_col) as usize;
                                grid[slot] = Some(NativeChunk {
                                    bounds: *cbounds,
                                    row_stride: *row_stride,
                                    data: Arc::clone(data),
                                });
                            } else {
                                let planes = convert_chunk_to_dense(
                                    tile,
                                    index,
                                    *cbounds,
                                    data.as_ref(),
                                    nodata,
                                    &layouts,
                                    &mut cache.mask,
                                )?;
                                copy_dense_to_window(
                                    &planes,
                                    *cbounds,
                                    &rows,
                                    &held,
                                    plane_len,
                                    &mut values,
                                );
                            }
                        }
                        CachedChunk::DenseF64 {
                            bounds: cbounds,
                            planes,
                        } => {
                            copy_dense_to_window(
                                planes,
                                *cbounds,
                                &rows,
                                &held,
                                plane_len,
                                &mut values,
                            );
                        }
                    }
                    if cache_hit {
                        continue;
                    }
                }

                let (bounds, data, already_checked_non_empty) = if let Some(pf) = prefetcher {
                    let stall = profile.map(|_| crate::run_profile::PhaseTimer::start());
                    let next = pf.next_chunk_classified();
                    if let (Some(profile), Some(timer)) = (profile, stall) {
                        timer.stop(profile, crate::run_profile::Phase::Stall);
                    }
                    let (got_idx, bounds, chunk) = next.ok_or_else(|| {
                        DggsStreamError::StreamFailed(
                            "prefetch queue ended before window chunk".into(),
                        )
                    })??;
                    if got_idx != index {
                        return Err(DggsStreamError::StreamFailed(format!(
                            "prefetch chunk mismatch: expected {index}, got {got_idx}"
                        )));
                    }
                    let pf_checked_nodata = pf
                        .nodata_filter()
                        .is_some_and(|pf_nd| pf_nd.map(f64::to_bits) == nodata.map(f64::to_bits));
                    match chunk {
                        PrefetchedChunk::AllNoData => {
                            if !pf_checked_nodata {
                                return Err(DggsStreamError::StreamFailed(
                                    "prefetch all-NoData filter mismatch".into(),
                                ));
                            }
                            cache.chunks.insert(
                                index,
                                CachedChunk::AllNoData {
                                    nodata_bits: nodata.map(f64::to_bits),
                                },
                            );
                            continue;
                        }
                        PrefetchedChunk::Data(data) => (bounds, data, pf_checked_nodata),
                    }
                } else {
                    let decoder = match &mut decoder {
                        Some(decoder) => decoder,
                        slot @ None => slot.insert(tile.reader.open_decoder()?),
                    };
                    let (bounds, data) = decoder.read_chunk(index)?;
                    if let Some(profile) = profile {
                        profile.count(
                            crate::run_profile::Counter::Chunks,
                            tile.reader.physical_chunks_present(index),
                        );
                        let bytes = decoded_buffer_bytes(&data) as u64;
                        profile.count(crate::run_profile::Counter::DecodedBytes, bytes);
                        // Even a chunk immediately discarded as all-NoData was decoded.
                        profile.peak(crate::run_profile::Counter::PeakDecodedBytes, bytes);
                    }
                    (bounds, data, false)
                };

                if let Some(ref mut grid) = native_chunks {
                    let row_stride = bounds.validated_native_stride(&data)?;
                    if !already_checked_non_empty && BorrowedSamples::from(&data).all_nodata(nodata)
                    {
                        if let Some(pf) = prefetcher {
                            pf.recycle(data);
                        }
                        cache.chunks.insert(
                            index,
                            CachedChunk::AllNoData {
                                nodata_bits: nodata.map(f64::to_bits),
                            },
                        );
                        continue;
                    }
                    let data = Arc::new(data);
                    let slot = (chunk_row - first_chunk_row) as usize * chunk_cols_count
                        + (chunk_col - first_chunk_col) as usize;
                    grid[slot] = Some(NativeChunk {
                        bounds,
                        row_stride,
                        data: Arc::clone(&data),
                    });
                    cache.chunks.insert(
                        index,
                        CachedChunk::NativeSingleBand {
                            bounds,
                            row_stride,
                            data,
                        },
                    );
                } else {
                    let out = convert_chunk_to_dense(
                        tile,
                        index,
                        bounds,
                        &data,
                        nodata,
                        &layouts,
                        &mut cache.mask,
                    )?;
                    if let Some(pf) = prefetcher {
                        pf.recycle(data);
                    }
                    copy_dense_to_window(&out, bounds, &rows, &held, plane_len, &mut values);
                    cache.chunks.insert(
                        index,
                        CachedChunk::DenseF64 {
                            bounds,
                            planes: Arc::new(out),
                        },
                    );
                }
            }
        }

        let storage = match native_chunks {
            Some(chunks) => WindowStorage::TiledNative(TiledNativeWindow {
                chunk_width: layout.chunk_width,
                chunk_height: layout.chunk_height,
                first_chunk_row,
                first_chunk_col,
                chunk_rows: chunk_rows_count as u32,
                chunk_cols: chunk_cols_count as u32,
                chunks,
                nodata,
                scaling: layouts[0].1,
            }),
            None => WindowStorage::DenseF64 {
                first_col: held.start,
                cols: held.len() as u32,
                values,
            },
        };
        Ok(Self {
            width,
            raster_height: height,
            first_row: rows.start,
            rows: rows.len() as u32,
            storage,
        })
    }

    /// Band-major planes with invalid samples already mapped to NaN, each row `width`
    /// values long; `None` for a window that holds only some of the raster's columns.
    pub(super) fn dense_planes(&self) -> Option<&[f64]> {
        match &self.storage {
            WindowStorage::DenseF64 { cols, values, .. } if *cols == self.width => Some(values),
            _ => None,
        }
    }

    /// Value of a known in-window pixel at `(row_off, col)` in `slot`.
    #[inline]
    pub(super) fn band_value_at(&self, slot: usize, row_off: usize, col: usize) -> Option<f64> {
        match &self.storage {
            WindowStorage::DenseF64 {
                first_col,
                cols,
                values,
            } => {
                let cols = *cols as usize;
                let col = col.checked_sub(*first_col as usize).filter(|&c| c < cols)?;
                let value = values[(slot * self.rows as usize + row_off) * cols + col];
                value.is_finite().then_some(value)
            }
            WindowStorage::TiledNative(native) => {
                debug_assert_eq!(slot, 0);
                native.pixel_value(col as u32, self.first_row + row_off as u32)
            }
        }
    }

    /// If `[col_start, col_end) x [row_start, row_end)` falls inside a single resident
    /// single-band native chunk with identity scaling, return its bounds, row stride,
    /// typed sample buffer, and NoData marker.
    #[inline]
    pub(super) fn single_native_chunk_for(
        &self,
        col_start: u32,
        col_end: u32,
        row_start: u32,
        row_end: u32,
    ) -> Option<(RasterChunk, usize, BorrowedSamples<'_>, Option<f64>)> {
        if col_start >= col_end || row_start >= row_end {
            return None;
        }
        let WindowStorage::TiledNative(native) = &self.storage else {
            return None;
        };
        if !native.scaling.is_identity() {
            return None;
        }
        let r0 = row_start / native.chunk_height;
        let r1 = (row_end - 1) / native.chunk_height;
        if r0 != r1 {
            return None;
        }
        let c0 = col_start / native.chunk_width;
        let c1 = (col_end - 1) / native.chunk_width;
        if c0 != c1 {
            return None;
        }
        let rel_row = r0.checked_sub(native.first_chunk_row)?;
        let rel_col = c0.checked_sub(native.first_chunk_col)?;
        if rel_row >= native.chunk_rows || rel_col >= native.chunk_cols {
            return None;
        }
        let slot = rel_row as usize * native.chunk_cols as usize + rel_col as usize;
        let chunk = native.chunks.get(slot)?.as_ref()?;
        let tile_c0 = chunk.bounds.col_offset;
        let tile_c1 = tile_c0 + chunk.bounds.width;
        let tile_r0 = chunk.bounds.row_offset;
        let tile_r1 = tile_r0 + chunk.bounds.height;
        if col_start < tile_c0 || col_end > tile_c1 || row_start < tile_r0 || row_end > tile_r1 {
            return None;
        }
        Some((
            chunk.bounds,
            chunk.row_stride,
            BorrowedSamples::from(chunk.data.as_ref()),
            native.nodata,
        ))
    }

    /// Accumulate a contiguous horizontal unit-weight pixel span (`col_start..col_end`)
    /// at window row `row_off` into `acc`, returning the number of valid observations.
    #[inline]
    pub(super) fn accumulate_unit_span<A: TransferAccumulator>(
        &self,
        slot: usize,
        row_off: usize,
        col_start: usize,
        col_end: usize,
        acc: &mut A,
    ) -> usize {
        if col_start >= col_end {
            return 0;
        }
        match &self.storage {
            WindowStorage::DenseF64 {
                first_col,
                cols,
                values,
            } => {
                let (first, cols) = (*first_col as usize, *cols as usize);
                let start = col_start.max(first);
                let end = col_end.min(first + cols);
                if start >= end {
                    return 0;
                }
                let row = (slot * self.rows as usize + row_off) * cols;
                acc.add_band_unit_slice(slot, &values[row + start - first..row + end - first])
            }
            WindowStorage::TiledNative(native) => {
                debug_assert_eq!(slot, 0);
                native.accumulate_unit_span(
                    self.first_row + row_off as u32,
                    col_start as u32,
                    col_end as u32,
                    acc,
                )
            }
        }
    }
}

fn convert_chunk_to_dense(
    tile: &TileDescriptor,
    index: u32,
    bounds: RasterChunk,
    data: &DecodingResult,
    nodata: Option<f64>,
    layouts: &[(Layout, BandScaling)],
    mask_cache: &mut MaskChunkCache,
) -> Result<Vec<f64>> {
    let chunk_len = bounds.width as usize * bounds.height as usize;
    let mut out = Vec::with_capacity(chunk_len * layouts.len());
    let samples = BorrowedSamples::from(data);
    crate::dispatch_samples!(samples, nodata, |slice, nd| {
        for &(layout, scaling) in layouts {
            if tile.reader.band_chunk_present(index, layout.band_index) {
                convert(slice, nd, &bounds, layout, scaling, &mut out);
            } else {
                out.resize(out.len() + chunk_len, f64::NAN);
            }
        }
    });
    if let Some(mask) = tile.reader.read_mask(bounds, mask_cache)? {
        for i in 0..chunk_len {
            let x = bounds.col_offset as usize + i % bounds.width as usize;
            let y = bounds.row_offset as usize + i / bounds.width as usize;
            if !mask.is_valid(x, y) {
                for plane in out.chunks_exact_mut(chunk_len) {
                    plane[i] = f64::NAN;
                }
            }
        }
    }
    Ok(out)
}

fn copy_dense_to_window(
    planes: &[f64],
    bounds: RasterChunk,
    rows: &Range<u32>,
    cols: &Range<u32>,
    plane_len: usize,
    values: &mut [f64],
) {
    let top = bounds.row_offset.max(rows.start);
    let bottom = (bounds.row_offset + bounds.height).min(rows.end);
    if top >= bottom {
        return;
    }
    let copy_w = bounds.width as usize;
    let chunk_len = copy_w * bounds.height as usize;
    for (src_plane, dst_plane) in planes
        .chunks_exact(chunk_len)
        .zip(values.chunks_exact_mut(plane_len))
    {
        for row in top..bottom {
            let src = (row - bounds.row_offset) as usize * copy_w;
            let dst = (row - rows.start) as usize * cols.len()
                + (bounds.col_offset - cols.start) as usize;
            dst_plane[dst..dst + copy_w].copy_from_slice(&src_plane[src..src + copy_w]);
        }
    }
}

/// Where a pixel's samples sit in an interleaved chunk.
#[derive(Clone, Copy)]
struct Layout {
    /// Samples per pixel.
    spp: usize,
    /// Zero-based sample of the selected band.
    band_index: usize,
    /// Zero-based alpha sample, if the raster has one.
    alpha_index: Option<usize>,
}

/// Append one band of a decoded chunk to `out` as `f64`, row-major over the chunk's own
/// `bounds` (decoded tiles may be padded to the full tile width). NoData and
/// transparent (zero-alpha) pixels become NaN.
fn convert<T: SimdSpanAccumulate>(
    slice: &[T],
    nodata: Option<T>,
    bounds: &RasterChunk,
    layout: Layout,
    scaling: BandScaling,
    out: &mut Vec<f64>,
) {
    let Layout {
        spp,
        band_index,
        alpha_index,
    } = layout;
    let (width, height) = (bounds.width as usize, bounds.height as usize);
    let stride = (slice.len() / (spp * height)).max(width);
    for row in 0..height {
        for col in 0..width {
            let pixel = (row * stride + col) * spp;
            let transparent = alpha_index
                .and_then(|a| slice.get(pixel + a))
                .is_some_and(|alpha| alpha.to_f64_val() == 0.0);
            let value = slice
                .get(pixel + band_index)
                .filter(|_| !transparent)
                .copied()
                .filter(|v| v.is_valid(nodata))
                .map(|v| scaling.apply(v.to_f64_val()))
                .filter(|v| v.is_finite());
            out.push(value.unwrap_or(f64::NAN));
        }
    }
}

#[cfg(test)]
mod cache_tests;
#[cfg(test)]
mod tests;
