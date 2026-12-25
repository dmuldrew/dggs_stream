//! Block planning for transfer streams.

use super::*;

/// The blocks of a scan of `band_count` bands with `mode`, without their extents. Empty without
/// resolutions.
pub(super) fn plan_blocks(
    mosaic: &MosaicReader,
    config: &MultiResolutionConfig,
    mode: TransferMode,
    band_count: usize,
    supports_merge: bool,
    ground_area: bool,
) -> Vec<Block> {
    plan(
        mosaic,
        config,
        mode,
        band_count,
        supports_merge,
        ground_area,
        false,
    )
}

/// [`plan_blocks`], or with `sample` blocks of the same shapes spread over the area it reads, at
/// most some thousands per file. A plan can hold a block for every pixel.
pub(super) fn plan(
    mosaic: &MosaicReader,
    config: &MultiResolutionConfig,
    mode: TransferMode,
    band_count: usize,
    supports_merge: bool,
    ground_area: bool,
    sample: bool,
) -> Vec<Block> {
    let mut blocks = Vec::new();
    let (Some(&finest), Some(&coarsest)) = (
        config.resolutions.iter().max(),
        config.resolutions.iter().min(),
    ) else {
        return blocks;
    };
    let grid = config.grid;
    let sampling = config.sampling.normalized();
    let any_coarse = config
        .resolutions
        .iter()
        .any(|&r| grid.spec().max_cell_diameter_km(r) > COARSE_CELL_DIAMETER_KM);
    let conserves_no_mass = matches!(
        mode,
        TransferMode::Overlay {
            mass_preserve: false,
            ..
        } | TransferMode::Interpolate(_)
    );
    // Cells finish by their own rows and columns (see `Completion`), so a band's
    // cells are released as it advances even when they cannot emit directly
    // (coverage filter, nested rollup, several tiles). Inclusive mean bounds
    // compare a sum whose rounding depends on the block shape, so they keep the
    // full-width (row-order) reduction, unless a row would hold more cells than a list may.
    let mean_bounds = config.min_mean.is_some() || config.max_mean.is_some();
    let allow_col_split = !any_coarse && supports_merge && conserves_no_mass;
    let selected = config.bbox.map(|bbox| chunks_in_bbox(mosaic, bbox));
    for (tile_idx, tile) in mosaic.tiles.iter().enumerate() {
        let metadata = &tile.reader.metadata;
        let full_row_fits = || {
            crate::resolution::pixel_ground_area_m2(tile).is_ok_and(|pixel| {
                pixel * f64::from(metadata.width) / grid.area_m2(finest)
                    < POLYGON_TO_CELLS_MAX_CELLS as f64 / 4.0
            })
        };
        let area = if sample {
            let layout = tile.reader.chunk_layout;
            let mut area = (0..metadata.height, 0..metadata.width);
            if let Some(chunks) = selected.as_ref().map(|s| &s[tile_idx]) {
                let (Some((&top, _)), Some((&bottom, _))) =
                    (chunks.first_key_value(), chunks.last_key_value())
                else {
                    continue;
                };
                let cols = || chunks.values().flatten().copied();
                let (left, right) = (cols().min().unwrap_or(0), cols().max().unwrap_or(0));
                let span = |first: u32, last: u32, size: u32, len: u32| {
                    first * size..(last + 1).saturating_mul(size).min(len)
                };
                area = (
                    span(top, bottom, layout.chunk_height, metadata.height),
                    span(left, right, layout.chunk_width, metadata.width),
                );
            }
            Some(area)
        } else {
            None
        };
        plan_tile(
            grid,
            mode,
            finest,
            coarsest,
            &sampling,
            any_coarse,
            tile_idx,
            tile,
            band_count,
            conserves_no_mass,
            allow_col_split && (!mean_bounds || !full_row_fits()),
            config.decode_budget_bytes,
            area,
            &mut blocks,
        );
    }
    if let (Some(bbox), Some(selected)) = (config.bbox, &selected) {
        blocks = filter_blocks_by_chunks(mosaic, selected, blocks, true);
        if ground_area {
            blocks = ground_area::trim_blocks_to_bbox(mosaic, bbox, blocks);
        }
    }
    blocks
}

/// Whether a scan with `mode` can list the cells of each of its blocks. A block is at least one
/// pixel (`interpolate`) or usually one row (`overlay`), so at resolutions far finer than the
/// pixels it holds more cells than a list may, and the scan fails.
///
/// Mean bounds do not count: they filter the finished cells, so they must not change the mode.
pub(in crate::transfer) fn cell_lists_fit(
    mosaic: &MosaicReader,
    config: &MultiResolutionConfig,
    mode: TransferMode,
    band_count: usize,
    ground_area: bool,
) -> bool {
    let grid = config.grid;
    let Some(&finest) = config.resolutions.iter().max() else {
        return true;
    };
    // Extents are sampled, and H3 and S2 cells can be about half as large as their mean.
    let limit = match grid {
        GridKind::H3 | GridKind::S2 => POLYGON_TO_CELLS_MAX_CELLS / 2,
        GridKind::A5 | GridKind::Healpix => POLYGON_TO_CELLS_MAX_CELLS * 3 / 4,
    };
    let overlay = matches!(mode, TransferMode::Overlay { .. });
    // The cells of the box around the pixels, which are the cells a scan lists. The box of a
    // rotated row is far larger than the row.
    let cells = |tile: &TileDescriptor, rows: &Range<u32>, cols: &Range<u32>| {
        let extent = raw_block_extent(tile, rows, cols)?;
        let [west, south, east, north] = pad_block_extent(&extent, grid, finest, overlay);
        let east = if west <= east { east } else { east + 360.0 };
        let bbox = [west, south, east, north];
        Some(crate::polygon_fill::estimate_cells(grid, finest, &bbox))
    };
    // Most scans are far from the limit, even with a whole row of the raster in a block, and
    // need no plan. Blocks of several rows are sized to hold far fewer cells.
    let far_below = mosaic.tiles.iter().all(|tile| {
        let (width, height) = (tile.reader.metadata.width, tile.reader.metadata.height);
        height > 0
            && [0, height / 2, height - 1].into_iter().all(|row| {
                cells(tile, &(row..row + 1), &(0..width)).is_some_and(|n| n < limit / 10)
            })
    });
    if far_below {
        return true;
    }
    let mut unfiltered = config.clone();
    unfiltered.min_mean = None;
    unfiltered.max_mean = None;
    plan(
        mosaic,
        &unfiltered,
        mode,
        band_count,
        true,
        ground_area,
        true,
    )
    .iter()
    .all(|block| {
        cells(&mosaic.tiles[block.tile], &block.rows, &block.cols).is_none_or(|n| n <= limit)
    })
}

/// Intersect serial windows with this worker's owned chunks. Group adjacent columns
/// so each row band is decoded once for the common strip and rectangular partitions.
pub(super) fn partition_blocks(
    mosaic: &MosaicReader,
    partition: &crate::aggregator::multi_horizon::ScanPartition,
    blocks: Vec<Block>,
) -> Vec<Block> {
    use std::collections::BTreeMap;
    let mut owned = vec![BTreeMap::<u32, Vec<u32>>::new(); mosaic.tiles.len()];
    for chunk in &mosaic.chunk_refs {
        if partition.contains_chunk(mosaic, chunk) {
            let across = mosaic.tiles[chunk.tile_idx]
                .reader
                .chunk_layout
                .chunks_across;
            owned[chunk.tile_idx]
                .entry(chunk.chunk_idx / across)
                .or_default()
                .push(chunk.chunk_idx % across);
        }
    }
    for tile in &mut owned {
        for cols in tile.values_mut() {
            cols.sort_unstable();
        }
    }
    filter_blocks_by_chunks(mosaic, &owned, blocks, false)
}

/// Per tile, the chunk columns intersecting `bbox` in each chunk row that has any.
fn chunks_in_bbox(
    mosaic: &MosaicReader,
    bbox: [f64; 4],
) -> Vec<std::collections::BTreeMap<u32, Vec<u32>>> {
    let mut owned = vec![std::collections::BTreeMap::<u32, Vec<u32>>::new(); mosaic.tiles.len()];
    if mosaic.bbox == Some(bbox) {
        for chunk in &mosaic.chunk_refs {
            let across = mosaic.tiles[chunk.tile_idx]
                .reader
                .chunk_layout
                .chunks_across;
            owned[chunk.tile_idx]
                .entry(chunk.chunk_idx / across)
                .or_default()
                .push(chunk.chunk_idx % across);
        }
    } else {
        for (tile_idx, tile) in mosaic.tiles.iter().enumerate() {
            let layout = tile.reader.chunk_layout;
            let (width, height) = (tile.reader.metadata.width, tile.reader.metadata.height);
            let gt = &tile.reader.metadata.geotransform;
            let crs = &tile.crs_transformer;
            for chunk_idx in 0..layout.total_chunks {
                let bounds = layout.get_chunk_bounds(chunk_idx, width, height);
                if bounds.width == 0 || bounds.height == 0 {
                    continue;
                }
                let rect = crs.transform_rect_bounds(
                    gt,
                    f64::from(bounds.col_offset),
                    f64::from(bounds.row_offset),
                    f64::from(bounds.width),
                    f64::from(bounds.height),
                );
                if crate::aggregator::horizon_streamer::bounds_intersect_bbox(crs, rect, &bbox) {
                    owned[tile_idx]
                        .entry(chunk_idx / layout.chunks_across)
                        .or_default()
                        .push(chunk_idx % layout.chunks_across);
                }
            }
        }
    }
    for tile in &mut owned {
        for cols in tile.values_mut() {
            cols.sort_unstable();
            cols.dedup();
        }
    }
    owned
}

/// Prune planned blocks to the `owned` chunks and trim each block's columns to contiguous
/// runs of them.
fn filter_blocks_by_chunks(
    mosaic: &MosaicReader,
    owned: &[std::collections::BTreeMap<u32, Vec<u32>>],
    blocks: Vec<Block>,
    coalesce_rows: bool,
) -> Vec<Block> {
    let mut out: Vec<Block> = Vec::new();
    let mut row_runs: Vec<Range<u32>> = Vec::new();
    // How many planned blocks touch each chunk row of each tile.
    let mut bands_per_chunk_row = HashMap::<(usize, u32), usize>::new();
    if coalesce_rows {
        for block in &blocks {
            let layout = mosaic.tiles[block.tile].reader.chunk_layout;
            let first = block.rows.start / layout.chunk_height;
            let last = block.rows.end.div_ceil(layout.chunk_height);
            for row in first..last {
                *bands_per_chunk_row.entry((block.tile, row)).or_default() += 1;
            }
        }
    }
    for block in blocks {
        let tile = &mosaic.tiles[block.tile];
        let layout = tile.reader.chunk_layout;
        let width = tile.reader.metadata.width;
        let mut can_coalesce = false;
        for (&row, cols) in owned[block.tile].range(
            block.rows.start / layout.chunk_height..block.rows.end.div_ceil(layout.chunk_height),
        ) {
            let rows = block.rows.start.max(row * layout.chunk_height)
                ..block
                    .rows
                    .end
                    .min((row + 1).saturating_mul(layout.chunk_height));
            if rows.is_empty() {
                continue;
            }
            row_runs.clear();
            for run in cols.chunk_by(|a, b| *b == *a + 1) {
                let c0 = (run[0] * layout.chunk_width).max(block.cols.start);
                let c1 = width
                    .min((run[run.len() - 1] + 1).saturating_mul(layout.chunk_width))
                    .min(block.cols.end);
                if c0 < c1 {
                    row_runs.push(c0..c1);
                }
            }
            // A box across the antimeridian selects chunks at both raster edges. Separate
            // windows would evict one edge each time the other is loaded and decode both
            // again for every band of the chunk row. One window over the gap decodes each
            // chunk of the row once.
            if coalesce_rows && row_runs.len() > 1 {
                let chunk_cols = |range: &Range<u32>| {
                    (range.end.div_ceil(layout.chunk_width) - range.start / layout.chunk_width)
                        as usize
                };
                let selected: usize = row_runs.iter().map(chunk_cols).sum();
                let span = row_runs[0].start..row_runs[row_runs.len() - 1].end;
                // Reloading the selected chunks for every band of the row costs
                // `selected * bands`; one window over the gap costs its width once.
                let bands = bands_per_chunk_row
                    .get(&(block.tile, row))
                    .copied()
                    .unwrap_or(1);
                if chunk_cols(&span) < selected.saturating_mul(bands) {
                    row_runs.clear();
                    row_runs.push(span);
                }
            }
            if coalesce_rows && can_coalesce && row_runs.len() == 1 {
                let prev = out
                    .last_mut()
                    .expect("can_coalesce guarantees previous block");
                if prev.rows.end == rows.start && prev.cols == row_runs[0] {
                    prev.rows.end = rows.end;
                    continue;
                }
            }
            for cols in row_runs.drain(..) {
                out.push(Block {
                    extent: None,
                    rows: rows.clone(),
                    cols,
                    last_of_tile: false,
                    ..block
                });
            }
            can_coalesce = coalesce_rows && out.last().is_some_and(|b| b.rows == rows);
        }
    }
    out
}

/// Extra `(row_margin, col_margin)` pixels needed around an `Interpolate` block to
/// cover both the interpolation kernel taps and sub-cell `sampling` offsets within a cell.
pub(super) fn interpolate_margins(
    tile: &TileDescriptor,
    grid: GridKind,
    coarsest_res: u8,
    method: Interpolation,
    sampling: &SamplingPattern,
    band_count: usize,
) -> (u32, u32) {
    let reach = interpolate_reach(tile, grid, coarsest_res, method, sampling, band_count);
    (reach.rows, reach.cols)
}

/// Columns an `Interpolate` block's window reads.
pub(super) struct WindowCols {
    /// The window's column range.
    pub(super) cols: Range<u32>,
    /// Columns inside `cols` that no stencil or tap of the block reaches, left unread.
    pub(super) gap: Option<Range<u32>>,
    /// Samples and taps wrap across the raster's west/east edge.
    pub(super) wraps: bool,
}

/// Columns of the window an `Interpolate` block reads: its own columns plus
/// `col_margin` on each side, clamped to the raster. On a tile spanning 360° of
/// longitude ([`wraps_longitude`]), a block whose margin crosses the west or east edge
/// reads the margin's columns at the other edge too, so stencils and kernel taps can
/// wrap across the seam: the window spans the full row width and leaves the columns
/// between the two edges unread. Window loading and prefetch planning must agree, so
/// both use this.
pub(super) fn interpolate_window_cols(
    tile: &TileDescriptor,
    cols: &Range<u32>,
    col_margin: u32,
) -> WindowCols {
    let width = tile.reader.metadata.width;
    let end = cols.end.saturating_add(col_margin);
    let west_overhang = col_margin.saturating_sub(cols.start);
    let east_overhang = end.saturating_sub(width);
    if (west_overhang > 0 || east_overhang > 0) && wraps_longitude(tile) {
        // Needed: the block plus margins, and each overhang wrapped to the other edge.
        let needed_lo = cols.start.saturating_sub(col_margin);
        let needed_hi = end.min(width);
        let gap = if west_overhang > 0 && east_overhang > 0 {
            None
        } else if west_overhang > 0 {
            Some(needed_hi..width.saturating_sub(west_overhang))
        } else {
            Some(east_overhang..needed_lo)
        };
        return WindowCols {
            cols: 0..width,
            gap: gap.filter(|g| g.start < g.end),
            wraps: true,
        };
    }
    WindowCols {
        cols: cols.start.saturating_sub(col_margin)..end.min(width),
        gap: None,
        wraps: false,
    }
}

/// The row and column margins of an `Interpolate` block. The window budget caps the row
/// margin; samples beyond it are read on demand (`resolve_deferred_cell`).
pub(super) struct InterpolateReach {
    pub(super) rows: u32,
    pub(super) cols: u32,
}

pub(super) fn interpolate_reach(
    tile: &TileDescriptor,
    grid: GridKind,
    coarsest_res: u8,
    method: Interpolation,
    sampling: &SamplingPattern,
    band_count: usize,
) -> InterpolateReach {
    let base = method.margin();
    let uniform = |m: u32| InterpolateReach { rows: m, cols: m };
    if sampling.is_single_point() {
        return uniform(base);
    }
    let meta = &tile.reader.metadata;
    let (width, height) = (meta.width, meta.height);
    if width == 0 || height == 0 {
        return uniform(base);
    }
    let gt = &meta.geotransform;
    let (col, row) = (f64::from(width / 2), f64::from(height / 2));
    let step_sizes = || -> Option<(f64, f64)> {
        let (x0, y0) = gt.pixel_to_coord(col, row);
        let (x1, y1) = gt.pixel_to_coord(col + 1.0, row);
        let (x2, y2) = gt.pixel_to_coord(col, row + 1.0);
        let (lon0, lat0) = tile.crs_transformer.transform_point(x0, y0).ok()?;
        let p1 = tile.crs_transformer.transform_point(x1, y1).ok()?;
        let p2 = tile.crs_transformer.transform_point(x2, y2).ok()?;
        let mean_lat = lat0.clamp(-89.9, 89.9);
        let (sin, cos) = mean_lat.to_radians().sin_cos();
        const WGS84_A: f64 = 6_378_137.0;
        const WGS84_E2: f64 = 0.006_694_379_990_141_316;
        let w = 1.0 - WGS84_E2 * sin * sin;
        let meridian = WGS84_A * (1.0 - WGS84_E2) / (w * w.sqrt());
        let parallel = WGS84_A / w.sqrt() * cos;
        let step_m = |(lon, lat): (f64, f64)| -> f64 {
            let dlon = (lon - lon0 + 540.0).rem_euclid(360.0) - 180.0;
            let dx = dlon.to_radians() * parallel;
            let dy = (lat - lat0).to_radians() * meridian;
            dx.hypot(dy)
        };
        let mut col_step_m = step_m(p1);
        let row_step_m = step_m(p2);
        if matches!(
            tile.crs_transformer,
            CrsTransformer::Wgs84Identity | CrsTransformer::WebMercatorFast
        ) {
            let [_, south, _, north] = tile.bounds_wgs84;
            let max_abs_lat = south.abs().max(north.abs()).clamp(0.0, 89.5);
            let mid_cos = mean_lat.abs().min(89.5).to_radians().cos().max(1e-6);
            let edge_cos = max_abs_lat.to_radians().cos();
            col_step_m *= edge_cos / mid_cos;
        }
        (col_step_m.is_finite() && col_step_m > 0.0 && row_step_m.is_finite() && row_step_m > 0.0)
            .then_some((col_step_m, row_step_m))
    };
    let (col_step_m, row_step_m) = match step_sizes() {
        Some(steps) => steps,
        None => {
            let rows = base.saturating_add(16).min(height);
            return InterpolateReach {
                rows,
                cols: base.saturating_add(16).min(width),
            };
        }
    };
    let cell_radius_m =
        0.5 * grid.spec().max_cell_diameter_km(coarsest_res) * 1000.0 * sampling.max_radius();
    let extra_cols = ((1.5 * cell_radius_m / col_step_m.max(1e-6)).ceil() as u32).min(width);
    let max_extra_rows =
        ((MAX_WINDOW_VALUES / band_count.max(1) / (width as usize)) / 4).max(16) as u32;
    let needed_extra_rows =
        ((1.5 * cell_radius_m / row_step_m.max(1e-6)).ceil() as u32).min(height);
    let extra_rows = needed_extra_rows.min(max_extra_rows);
    InterpolateReach {
        rows: base.saturating_add(extra_rows),
        cols: base.saturating_add(extra_cols),
    }
}

/// Cut one tile into blocks for `mode` sized by `resolution`, with `any_coarse` controlling
/// chunk-row expansion across all resolutions.
#[allow(clippy::too_many_arguments)]
pub(super) fn plan_tile(
    grid: GridKind,
    mode: TransferMode,
    resolution: u8,
    coarsest_res: u8,
    sampling: &SamplingPattern,
    any_coarse: bool,
    tile_idx: usize,
    tile: &TileDescriptor,
    band_count: usize,
    allow_chunk_row_window: bool,
    allow_col_split: bool,
    decode_budget_bytes: usize,
    sample: Option<(Range<u32>, Range<u32>)>,
    blocks: &mut Vec<Block>,
) {
    let (width, height) = (tile.reader.metadata.width, tile.reader.metadata.height);
    if width == 0 || height == 0 {
        return;
    }
    let sampled = sample.is_some();
    let (area_rows, area_cols) = sample.unwrap_or((0..height, 0..width));
    // Cells per pixel, to size blocks by the cells they will list.
    let cells_per_pixel = crate::resolution::pixel_ground_area_m2(tile)
        .map(|area| area / grid.area_m2(resolution))
        .unwrap_or(1.0)
        .max(1e-9);
    let block_pixels = (TARGET_BLOCK_CELLS / cells_per_pixel).max(1.0);
    let (row_margin, col_margin) = match mode {
        TransferMode::Interpolate(method) => {
            interpolate_margins(tile, grid, coarsest_res, method, sampling, band_count)
        }
        _ => (0, 0),
    };
    let margin = 2 * row_margin;
    let base_window_rows = ((MAX_WINDOW_VALUES / band_count / width as usize) as u32)
        .saturating_sub(margin)
        .max(1);
    // Whole chunk rows where the budgets allow, so chunks are not decoded twice.
    let layout = tile.reader.chunk_layout;
    let chunk_height = layout.chunk_height.max(1);
    let chunk_width = layout.chunk_width.max(1);
    let native_tiled = supports_native_tiled_window(tile, band_count);
    let window_rows = if allow_chunk_row_window && !any_coarse && native_tiled {
        base_window_rows.max(chunk_height.min(MAX_NATIVE_CHUNK_ROW_WINDOW))
    } else {
        base_window_rows
    };
    // Rows to pass over between the chunk rows of a sample: whole chunk rows, about 16 visited.
    let skip_rows = if sampled {
        area_rows.len() as u32 / 16 / chunk_height * chunk_height
    } else {
        0
    };
    let overlay = matches!(mode, TransferMode::Overlay { .. });
    let interp = matches!(mode, TransferMode::Interpolate(_));
    let window_rows = window_rows.min(budget_window_rows(
        tile,
        band_count,
        decode_budget_bytes,
        margin,
        overlay,
    ));
    let chunk_bytes = tile.reader.decoded_chunk_bytes().max(1);
    let chunks_across = layout.chunks_across as usize;
    let shift_rows = if interp { row_margin % chunk_height } else { 0 };
    let band_chunk_rows = if interp {
        1 + (2 * row_margin).div_ceil(chunk_height) as usize
    } else {
        1
    };
    let margin_chunk_cols = if interp {
        (col_margin as usize).div_ceil(chunk_width as usize)
    } else {
        0
    };
    let full_width_needs = band_chunk_rows
        .saturating_mul(chunks_across)
        .saturating_add(1)
        .saturating_mul(chunk_bytes);
    // When full-width row bands plus one lookahead chunk exceed the decode budget, split
    // direct merge-capable tiles horizontally into chunk-aligned column bands so parallel
    // prefetch stays active and peak decoded memory stays within budget.
    let split_cols = (overlay || interp)
        && allow_col_split
        && !any_coarse
        && native_tiled
        && chunks_across > 1
        && full_width_needs > decode_budget_bytes;
    let first = blocks.len();
    if split_cols {
        let total_budget_chunks = decode_budget_bytes / chunk_bytes;
        let lookahead = (total_budget_chunks / 8).clamp(1, 16);
        let max_band_chunks = (total_budget_chunks.saturating_sub(lookahead) / band_chunk_rows)
            .saturating_sub(2 * margin_chunk_cols)
            .max(1);
        let col_bands = chunks_across.div_ceil(max_band_chunks);
        let band_chunks = chunks_across.div_ceil(col_bands);
        let cols = (band_chunks as u64)
            .saturating_mul(u64::from(chunk_width))
            .min(u64::from(width)) as u32;
        let band_window_rows = chunk_height.clamp(1, MAX_NATIVE_CHUNK_ROW_WINDOW);
        let rows =
            ((block_pixels / f64::from(cols.max(1))).floor() as u32).clamp(1, band_window_rows);
        let mut push_sub_rows = |band_start: u32, band_end: u32, col: u32, col_end: u32| {
            let mut row = band_start;
            while row < band_end {
                let row_end = row.saturating_add(rows).min(band_end);
                blocks.push(Block {
                    tile: tile_idx,
                    rows: row..row_end,
                    cols: col..col_end,
                    extent: None,
                    last_of_tile: false,
                });
                row = row_end;
            }
        };
        if interp {
            // Column-band-major order with margin-shifted row bands reuses top-overlap
            // chunk rows across consecutive bands instead of re-decoding seam chunks.
            let mut col = 0;
            while col < width {
                let col_end = col.saturating_add(cols).min(width);
                let mut band_start = area_rows.start;
                let mut next_band_end = area_rows.start.saturating_add(if shift_rows > 0 {
                    chunk_height - shift_rows
                } else {
                    chunk_height
                });
                while band_start < area_rows.end {
                    let band_end = next_band_end.min(height);
                    push_sub_rows(band_start, band_end, col, col_end);
                    band_start = band_end.saturating_add(skip_rows);
                    next_band_end = band_start.saturating_add(chunk_height);
                }
                col = col_end;
            }
        } else {
            // Visit all sub-row bands of each `(chunk_row, col_band)` consecutively so every
            // chunk in the band is decoded once and hits the chunk cache across sub-rows.
            let mut chunk_row_start = area_rows.start;
            while chunk_row_start < area_rows.end {
                let chunk_row_end = chunk_row_start.saturating_add(chunk_height).min(height);
                let mut col = 0;
                while col < width {
                    let col_end = col.saturating_add(cols).min(width);
                    push_sub_rows(chunk_row_start, chunk_row_end, col, col_end);
                    col = col_end;
                }
                chunk_row_start = chunk_row_end.saturating_add(skip_rows);
            }
        }
    } else {
        let mut rows = ((block_pixels / f64::from(width)).floor() as u32).clamp(1, window_rows);
        if rows > chunk_height {
            rows -= rows % chunk_height;
        }
        // An interpolation block may also be narrower than the raster; a full-width overlay
        // band stays whole when one chunk row fits the decode budget.
        let cols = if overlay || rows > 1 {
            width
        } else {
            (block_pixels.floor() as u32).clamp(1, width)
        };
        // Blocks whose windows start on their first row (overlay, and interpolation
        // without a margin) stop at chunk rows, so each reads one chunk row and the
        // prefetcher can serve it.
        let clip_to_chunk_rows = overlay || (interp && row_margin == 0);
        // Blocks narrower than the raster can be single pixels, so a sample leaves out most of
        // those within a chunk row too.
        let narrow = sampled && cols < width;
        let first_col = if narrow { area_cols.start } else { 0 };
        let end_col = if narrow { area_cols.end } else { width };
        let col_step = if narrow {
            cols.max((end_col - first_col) / 16)
        } else {
            cols
        };
        let mut row = area_rows.start;
        while row < area_rows.end {
            let row_end = if clip_to_chunk_rows && rows < chunk_height {
                let next_chunk_row = ((row / chunk_height) + 1).saturating_mul(chunk_height);
                (row + rows).min(next_chunk_row).min(height)
            } else {
                (row + rows).min(height)
            };
            let mut col = first_col;
            while col < end_col {
                let col_end = (col + cols).min(width);
                let block_rows = row..row_end;
                let block_cols = col..col_end;
                blocks.push(Block {
                    tile: tile_idx,
                    rows: block_rows,
                    cols: block_cols,
                    extent: None,
                    last_of_tile: false,
                });
                col = col.saturating_add(col_step);
            }
            let mut next = row_end;
            if narrow {
                next = next.max(row + (chunk_height.min(area_rows.len() as u32) / 16));
            }
            if next / chunk_height > row / chunk_height {
                next = next.saturating_add(skip_rows);
            }
            row = next;
        }
    }
    if let Some(last) = blocks[first..].last_mut() {
        last.last_of_tile = true;
    }
}

/// Decoded bytes one chunk row of `tile` costs a window over `band_count` bands: the
/// chunks' native buffers or, for a window widened to `f64` (several bands, an alpha
/// sample or an internal mask), the `f64` planes the cache keeps for each chunk plus
/// the window's own `f64` rows.
pub(super) fn window_bytes_per_chunk_row(tile: &TileDescriptor, band_count: usize) -> usize {
    let layout = tile.reader.chunk_layout;
    let across = layout.chunks_across as usize;
    if supports_native_tiled_window(tile, band_count) {
        return across.saturating_mul(tile.reader.decoded_chunk_bytes());
    }
    let chunk_height = layout.chunk_height as usize;
    let cached = across
        .saturating_mul(layout.chunk_width as usize)
        .saturating_mul(chunk_height);
    let window = (tile.reader.metadata.width as usize).saturating_mul(chunk_height);
    cached
        .saturating_add(window)
        .saturating_mul(band_count)
        .saturating_mul(size_of::<f64>())
}

/// Bytes a run's widened (`f64`) windows hold outside a prefetcher's budget: the
/// prefetcher recycles each raw buffer once the window has converted it, while the
/// window's `f64` copies and the cache's `f64` chunk planes stay resident. Counted
/// for the chunk rows of the run's largest window (`max_window_chunks`). Zero for
/// native windows, whose raw buffers are the window and stay charged to the budget.
pub(super) fn widened_window_bytes(
    tile: &TileDescriptor,
    band_count: usize,
    max_window_chunks: usize,
) -> usize {
    if supports_native_tiled_window(tile, band_count) {
        return 0;
    }
    let across = (tile.reader.chunk_layout.chunks_across as usize).max(1);
    max_window_chunks
        .div_ceil(across)
        .saturating_mul(window_bytes_per_chunk_row(tile, band_count))
}

/// The most rows a window (`margin` rows included) may span so the chunk rows it
/// reads, plus one chunk of prefetch lookahead, fit `decode_budget_bytes`. An overlay window starts on a chunk row; an
/// interpolation window's margins may straddle one more. Never below one row: a
/// chunk row larger than the budget is read whole, so a window holds at most the
/// larger of the budget and the chunk rows its smallest window reads.
fn budget_window_rows(
    tile: &TileDescriptor,
    band_count: usize,
    decode_budget_bytes: usize,
    margin: u32,
    overlay: bool,
) -> u32 {
    let per_row = window_bytes_per_chunk_row(tile, band_count).max(1);
    // Leave one chunk of the budget for a prefetcher's lookahead.
    let available = decode_budget_bytes.saturating_sub(tile.reader.decoded_chunk_bytes());
    let raw_chunk_rows = (available / per_row).max(1);
    let chunk_rows = if overlay || raw_chunk_rows < 2 {
        raw_chunk_rows
    } else {
        raw_chunk_rows - 1
    };
    let chunk_height = tile.reader.chunk_layout.chunk_height.max(1) as usize;
    let rows = chunk_rows
        .saturating_mul(chunk_height)
        .min(u32::MAX as usize) as u32;
    rows.saturating_sub(margin).max(1)
}

/// Decode settings a run's prefetcher works with.
pub(super) struct PrefetchSettings<'a> {
    pub(super) decode_budget_bytes: usize,
    /// Bytes of the budget the run's windows hold outside the prefetcher (see
    /// [`widened_window_bytes`]); the prefetcher gets the rest.
    pub(super) resident_bytes: usize,
    pub(super) decode_workers: usize,
    pub(super) fetch_workers: usize,
    pub(super) prefetch_chunks: usize,
    pub(super) profile: Option<&'a Arc<crate::run_profile::RunProfile>>,
    /// Worker-side single-band all-NoData filter (`Some(nodata)` when the tile uses
    /// native single-band windows).
    pub(super) skip_all_nodata: Option<Option<f64>>,
}

/// A prefetcher for a run's chunk `misses` (from [`plan_run_chunk_misses`]), or
/// `None` when reading serially is better: nothing to fetch, a local raster with
/// one decode worker or at most two chunks, or a largest window
/// (`max_window_chunks`) that does not fit the decode budget with one chunk of
/// lookahead. Window chunks stay charged to the budget while the window is read,
/// so that one chunk can always be reserved for the chunk a window waits for.
/// `row_chunks` is the chunks one window row reads, which sets the lookahead.
/// The budget is what `settings.resident_bytes` leaves.
pub(super) fn spawn_run_prefetcher(
    tile: &TileDescriptor,
    misses: Vec<u32>,
    max_window_chunks: usize,
    row_chunks: usize,
    settings: &PrefetchSettings<'_>,
) -> Option<PrefetchedChunkReader> {
    let chunk_bytes = tile.reader.decoded_chunk_bytes().max(1);
    let budget = settings
        .decode_budget_bytes
        .saturating_sub(settings.resident_bytes);
    let window_fits = max_window_chunks
        .saturating_add(1)
        .saturating_mul(chunk_bytes)
        <= budget;
    if misses.is_empty()
        || !window_fits
        || !(tile.reader.is_remote() || (settings.decode_workers > 1 && misses.len() > 2))
    {
        return None;
    }
    let budget_chunks = (budget / chunk_bytes).max(16);
    let target_lookahead = row_chunks
        .max(settings.prefetch_chunks)
        .max(settings.decode_workers * 4)
        .min(512);
    let queue_cap = target_lookahead
        .min(budget_chunks)
        .min(misses.len())
        .max(16);
    Some(PrefetchedChunkReader::spawn_with_budget_and_nodata(
        tile.reader.clone(),
        misses,
        queue_cap,
        settings.decode_workers,
        settings.fetch_workers,
        budget,
        settings.profile.cloned(),
        settings.skip_all_nodata,
    ))
}

/// Simulate chunk cache retention across `run_blocks` and return `(misses, blocks_covered,
/// max_window_chunks)`: the misses in exact `RowWindow::load_bands` iteration order,
/// stopping early if a later block would re-miss an already scheduled chunk, and the most
/// chunks one covered block's window reads (cached or missed), which is how many decoded
/// buffers the window cache holds at once.
pub(super) fn plan_run_chunk_misses(
    tile: &TileDescriptor,
    run_blocks: &[Block],
    bands: &[usize],
    mode: TransferMode,
    grid: GridKind,
    coarsest_res: u8,
    sampling: &SamplingPattern,
) -> (Vec<u32>, usize, usize) {
    let meta = &tile.reader.metadata;
    let (width, height) = (meta.width, meta.height);
    let layout = tile.reader.chunk_layout;
    let spp = usize::from(meta.samples_per_pixel.max(1));
    let alpha_index = meta.alpha_sample.map(usize::from).filter(|&a| a < spp);
    let band_indices: Vec<_> = bands
        .iter()
        .map(|&band| band.saturating_sub(1).min(spp - 1))
        .collect();
    let (row_margin, col_margin) = match mode {
        TransferMode::Interpolate(method) => {
            interpolate_margins(tile, grid, coarsest_res, method, sampling, bands.len())
        }
        _ => (0, 0),
    };

    let mut misses = Vec::new();
    let mut cached: FxHashSet<u32> = FxHashSet::default();
    let mut seen_misses: FxHashSet<u32> = FxHashSet::default();
    let mut blocks_covered = 0;
    let mut max_window_chunks = 0;

    for block in run_blocks {
        if block.extent.is_none()
            || matches!(mode, TransferMode::AssignCenters | TransferMode::Auto)
        {
            blocks_covered += 1;
            continue;
        }
        let (raw_rows, raw_cols, gap) = match mode {
            TransferMode::Interpolate(_) => {
                let window = interpolate_window_cols(tile, &block.cols, col_margin);
                (
                    block.rows.start.saturating_sub(row_margin)
                        ..block.rows.end.saturating_add(row_margin),
                    window.cols,
                    window.gap,
                )
            }
            TransferMode::Overlay { .. } => (block.rows.clone(), block.cols.clone(), None),
            TransferMode::AssignCenters | TransferMode::Auto => unreachable!(),
        };
        let rows = raw_rows.start.min(height)..raw_rows.end.min(height);
        let cols = raw_cols.start.min(width)..raw_cols.end.min(width);
        if rows.is_empty() || cols.is_empty() || width == 0 {
            blocks_covered += 1;
            continue;
        }

        let chunk_rows = rows.start / layout.chunk_height..=(rows.end - 1) / layout.chunk_height;
        let chunk_cols = cols.start / layout.chunk_width..cols.end.div_ceil(layout.chunk_width);

        let mut block_misses = Vec::new();
        let mut window_chunks = 0;
        let mut collision = false;
        for chunk_row in chunk_rows.clone() {
            for chunk_col in chunk_cols.clone() {
                // Skipped exactly as `RowWindow::load_bands_skipping` skips them.
                if chunk_col_in_gap(chunk_col, layout.chunk_width, width, gap.as_ref()) {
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
                window_chunks += 1;
                if cached.contains(&index) {
                    continue;
                }
                if seen_misses.contains(&index) {
                    collision = true;
                    break;
                }
                block_misses.push(index);
            }
            if collision {
                break;
            }
        }
        if collision && blocks_covered > 0 {
            break;
        }
        // Mirrors `ChunkCache::retain_chunk_window`, which also evicts gap chunks.
        cached.retain(|&index| {
            chunk_in_window(
                &layout,
                width,
                &chunk_rows,
                &chunk_cols,
                gap.as_ref(),
                index,
            )
        });
        for &index in &block_misses {
            cached.insert(index);
            seen_misses.insert(index);
        }
        misses.extend_from_slice(&block_misses);
        max_window_chunks = max_window_chunks.max(window_chunks);
        blocks_covered += 1;
    }

    (misses, blocks_covered.max(1), max_window_chunks)
}

/// Unpadded WGS84 extent of a pixel block, transformed once across its boundary and center.
pub(super) fn raw_block_extent(
    tile: &TileDescriptor,
    rows: &Range<u32>,
    cols: &Range<u32>,
) -> Option<RawBlockExtent> {
    const STEPS: u32 = 8;
    let gt = &tile.reader.metadata.geotransform;
    let (c0, c1) = (f64::from(cols.start), f64::from(cols.end));
    let (r0, r1) = (f64::from(rows.start), f64::from(rows.end));
    let mut points = Vec::with_capacity(4 * STEPS as usize + 1);
    // A datum grid covers only part of some blocks, so probes of the
    // gridded transform can all miss data between them. Probe without the
    // grid, which is defined across the block, and widen by its largest shift.
    let (margin_lon, margin_lat) = tile.crs_transformer.grid_margin_deg();
    let mut locate = |col: f64, row: f64| {
        let (x, y) = gt.pixel_to_coord(col, row);
        if let Ok((lon, lat)) = tile.crs_transformer.transform_point_ungridded(x, y) {
            if lon.is_finite() && (-90.0..=90.0).contains(&lat) {
                points.push((lon, lat, col));
            }
        }
    };
    locate((c0 + c1) / 2.0, (r0 + r1) / 2.0);
    for step in 0..STEPS {
        let t = f64::from(step) / f64::from(STEPS);
        locate(c0 + t * (c1 - c0), r0);
        locate(c1, r0 + t * (r1 - r0));
        locate(c1 - t * (c1 - c0), r1);
        locate(c0, r1 - t * (r1 - r0));
    }
    let &(centre_lon, _, centre_col) = points.first()?;
    let (mut south, mut north) = (f64::INFINITY, f64::NEG_INFINITY);
    let (mut west, mut east) = (0.0f64, 0.0f64);
    // These transforms return continuous, unwrapped longitudes. Taking the
    // short way around would alias both edges of a full turn to the same meridian.
    let affine_longitude = matches!(
        tile.crs_transformer,
        CrsTransformer::Wgs84Identity | CrsTransformer::WebMercatorFast
    );
    // Other north-up cylindrical tiles (EPSG:6933, ...) have longitude affine in the
    // column too, but their transforms normalize it: unwrap each offset to the turn
    // its column implies, so a block spanning more than half a turn keeps its extent.
    let degrees_per_col = (!affine_longitude && gt.b == 0.0 && gt.d == 0.0)
        .then(|| tile.longitude_period())
        .flatten()
        .filter(|&(period_x, period_y)| period_y == 0.0 && period_x != 0.0)
        .map(|(period_x, _)| 360.0 * gt.a / period_x);
    for &(lon, lat, col) in &points {
        south = south.min(lat);
        north = north.max(lat);
        let offset = lon - centre_lon;
        let offset = if affine_longitude {
            offset
        } else if let Some(per_col) = degrees_per_col {
            let expected = (col - centre_col) * per_col;
            offset + ((expected - offset) / 360.0).round() * 360.0
        } else {
            (offset + 540.0).rem_euclid(360.0) - 180.0
        };
        west = west.min(offset);
        east = east.max(offset);
    }
    south = (south - margin_lat).max(-90.0);
    north = (north + margin_lat).min(90.0);
    west -= margin_lon;
    east += margin_lon;
    // A pole inside the block: every longitude, up to the pole.
    let mut full_lon = east - west >= 359.0;
    for pole in [90.0, -90.0] {
        let inside = to_pixel_raw(tile, 0.0, pole).is_some_and(|(col, row)| {
            col >= c0 - 0.5 && col <= c1 + 0.5 && row >= r0 - 0.5 && row <= r1 + 0.5
        });
        if inside {
            full_lon = true;
            if pole > 0.0 {
                north = 90.0;
            } else {
                south = -90.0;
            }
        }
    }
    Some(RawBlockExtent {
        centre_lon,
        west,
        east,
        south,
        north,
        full_lon,
    })
}

/// Pad `ext` for `grid` at `resolution` so it holds every cell whose center is on the block
/// (and, for an `overlay`, every cell that touches the block).
pub(super) fn pad_block_extent(
    ext: &RawBlockExtent,
    grid: GridKind,
    resolution: u8,
    overlay: bool,
) -> [f64; 4] {
    // Edges curve between the sampled points, and an overlay needs the cells that only
    // touch the block.
    let reach = if overlay {
        grid.spec().max_cell_radius_deg(resolution)
    } else {
        0.0
    };
    let pad_lat = 0.05 * (ext.north - ext.south) + 1e-7 + reach;
    let south = (ext.south - pad_lat).max(-90.0);
    let north = (ext.north + pad_lat).min(90.0);
    let cos = south.abs().max(north.abs()).min(89.9).to_radians().cos();
    let pad_lon = 0.05 * (ext.east - ext.west) + 1e-7 + 2.0 * reach / cos;
    if ext.full_lon
        || (ext.east - ext.west) + 2.0 * pad_lon >= 360.0
        || north >= 90.0
        || south <= -90.0
    {
        return [-180.0, south, 180.0, north];
    }
    [
        wrap_lon_180(ext.centre_lon + ext.west - pad_lon),
        south,
        wrap_lon_180(ext.centre_lon + ext.east + pad_lon),
        north,
    ]
}

/// Which sides of a block other blocks of the same tile extend past, and whether any
/// other block of the tile overlaps it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct BlockNeighbors {
    pub above: bool,
    pub below: bool,
    pub left: bool,
    pub right: bool,
    pub overlaps: bool,
}

/// Per-block lookups derived once from a finished plan, so the per-block bypass and
/// completion checks are constant time instead of rescanning the plan.
#[derive(Debug, Default)]
pub(super) struct BlockLayout {
    pub neighbors: Vec<BlockNeighbors>,
    /// `row_floor[i]`: the smallest `rows.start` among block `i` and the blocks that
    /// follow it consecutively within the same tile.
    pub row_floor: Vec<u32>,
    /// Per tile, its column bands when they are disjoint (and not too many).
    tile_bands: Vec<Option<TileBands>>,
    block_tile: Vec<usize>,
}

/// The distinct column ranges of one tile's blocks, and for each, its blocks in plan
/// order with the smallest `rows.start` from that block on.
#[derive(Debug)]
struct TileBands {
    bands: Arc<[(u32, u32)]>,
    suffix: Vec<Vec<(usize, u32)>>,
}

/// Bands with more distinct column ranges than this fall back to row-only completion.
const MAX_COLUMN_BANDS: usize = 4096;

/// The first row any remaining block starts at, per disjoint column band of a tile.
#[derive(Debug, Clone)]
pub(super) struct ColumnFloor {
    bands: Arc<[(u32, u32)]>,
    floors: Vec<u32>,
}

impl ColumnFloor {
    /// The first row a remaining block overlapping pixel columns `c0..c1` starts at
    /// (`i64::MAX` when none does).
    pub(super) fn rows_for(&self, c0: i64, c1: i64) -> i64 {
        let first = self.bands.partition_point(|&(_, end)| i64::from(end) <= c0);
        self.bands[first..]
            .iter()
            .zip(&self.floors[first..])
            .take_while(|((start, _), _)| i64::from(*start) < c1)
            .map(|(_, &floor)| i64::from(floor))
            .min()
            .unwrap_or(i64::MAX)
    }
}

impl BlockLayout {
    pub(super) fn new(blocks: &[Block]) -> Self {
        let n = blocks.len();
        let mut row_floor = vec![0u32; n];
        for i in (0..n).rev() {
            row_floor[i] = blocks[i].rows.start;
            if i + 1 < n && blocks[i + 1].tile == blocks[i].tile {
                row_floor[i] = row_floor[i].min(row_floor[i + 1]);
            }
        }
        let tiles = blocks.iter().map(|b| b.tile + 1).max().unwrap_or(0);
        let mut by_tile: Vec<Vec<usize>> = vec![Vec::new(); tiles];
        for (i, b) in blocks.iter().enumerate() {
            by_tile[b.tile].push(i);
        }
        let mut neighbors = vec![BlockNeighbors::default(); n];
        let mut active: Vec<usize> = Vec::new();
        for mut idx in by_tile {
            if idx.is_empty() {
                continue;
            }
            let min_row = idx.iter().map(|&i| blocks[i].rows.start).min().unwrap_or(0);
            let max_row = idx.iter().map(|&i| blocks[i].rows.end).max().unwrap_or(0);
            let min_col = idx.iter().map(|&i| blocks[i].cols.start).min().unwrap_or(0);
            let max_col = idx.iter().map(|&i| blocks[i].cols.end).max().unwrap_or(0);
            for &i in &idx {
                let b = &blocks[i];
                neighbors[i] = BlockNeighbors {
                    above: min_row < b.rows.start,
                    below: max_row > b.rows.end,
                    left: min_col < b.cols.start,
                    right: max_col > b.cols.end,
                    overlaps: false,
                };
            }
            // Sweep down the rows, keeping only blocks whose rows reach the current
            // block's first row; for a partition this set is one row band wide.
            idx.sort_unstable_by_key(|&i| (blocks[i].rows.start, blocks[i].cols.start));
            active.clear();
            for i in idx {
                let b = &blocks[i];
                active.retain(|&j| blocks[j].rows.end > b.rows.start);
                for &j in &active {
                    let o = &blocks[j];
                    if b.rows.start < b.rows.end
                        && o.rows.start < o.rows.end
                        && o.cols.start < b.cols.end
                        && o.cols.end > b.cols.start
                    {
                        neighbors[i].overlaps = true;
                        neighbors[j].overlaps = true;
                    }
                }
                active.push(i);
            }
        }
        let mut tile_bands: Vec<Option<TileBands>> = (0..tiles).map(|_| None).collect();
        for (tile, slot) in tile_bands.iter_mut().enumerate() {
            let mut bands: Vec<(u32, u32)> = blocks
                .iter()
                .filter(|b| b.tile == tile)
                .map(|b| (b.cols.start, b.cols.end))
                .collect();
            bands.sort_unstable();
            bands.dedup();
            let disjoint = bands.windows(2).all(|w| w[0].1 <= w[1].0);
            if bands.is_empty() || !disjoint || bands.len() > MAX_COLUMN_BANDS {
                continue;
            }
            let mut suffix: Vec<Vec<(usize, u32)>> = vec![Vec::new(); bands.len()];
            let mut running = vec![u32::MAX; bands.len()];
            for (i, b) in blocks.iter().enumerate().rev() {
                if b.tile != tile {
                    continue;
                }
                let band = bands
                    .binary_search(&(b.cols.start, b.cols.end))
                    .expect("every block's columns are a band");
                running[band] = running[band].min(b.rows.start);
                suffix[band].push((i, running[band]));
            }
            for list in &mut suffix {
                list.reverse();
            }
            *slot = Some(TileBands {
                bands: bands.into(),
                suffix,
            });
        }
        Self {
            neighbors,
            row_floor,
            tile_bands,
            block_tile: blocks.iter().map(|b| b.tile).collect(),
        }
    }

    /// Per column band of block `next`'s tile, the first row its blocks from `next` on
    /// start at; `None` when that tile's bands overlap.
    pub(super) fn col_floor(&self, next: usize) -> Option<ColumnFloor> {
        let tiles = self.tile_bands.get(self.tile_of(next)?)?.as_ref()?;
        let floors = tiles
            .suffix
            .iter()
            .map(|list| {
                let at = list.partition_point(|&(i, _)| i < next);
                list.get(at).map_or(u32::MAX, |&(_, floor)| floor)
            })
            .collect();
        Some(ColumnFloor {
            bands: tiles.bands.clone(),
            floors,
        })
    }

    fn tile_of(&self, block: usize) -> Option<usize> {
        self.block_tile.get(block).copied()
    }
}
