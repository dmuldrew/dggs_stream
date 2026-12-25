//! Physical-area overlay for a single raster: weighted overlay through
//! [`TransferStream`] whose spans also carry their ellipsoidal area.
use super::workers::{CellCoverage, CellOutcome, CellWorkerScratch, OverlayBlockCtx};
use super::{
    project_cell, visit_cell_spans, Block, CellRings, CellView, Filters, GroundAreaClipper,
    MomentClipper, TransferAccumulator, TransferStream, COARSE_CELL_DIAMETER_KM,
};
use crate::aggregator::accumulator::ContinuousAccumulator;
use crate::aggregator::area_accumulator::AreaAccumulator;
use crate::aggregator::area_categorical::CategoricalAreaAccumulator;
use crate::aggregator::multi_horizon::{
    area_continuous::validate_ground_area_raster, coordinates::is_point_in_bbox,
    MultiResolutionConfig,
};
use crate::aggregator::remap::CategoryRemapper;
use crate::aggregator::{NodataPolicy, SamplingPattern};
use crate::error::{DggsStreamError, Result};
use crate::grid::wrap_lon_180;
use crate::raster::geotiff::GeoTiffStreamReader;
use crate::raster::ground_area::{
    is_north_up_wgs84, undefined_outline, wgs84_pixel_area, PixelAreaWindow,
};
use crate::raster::mosaic::{MosaicReader, TileDescriptor};
use crate::transfer::window::RowWindow;
use crate::transfer::TransferMode;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

/// Stream (resolution, cell ID, statistics) from the adaptively traced cell
/// polygons used by weighted overlay. Set `config.transfer = TransferMode::OVERLAY`.
/// Pixel count is the sum of planar pixel fractions. On a north-up WGS84 raster each
/// overlap's area is exact; in any other CRS or orientation it is measured to first order in
/// the pixel size, and the parts of a pixel always sum to its area. Retained area and the
/// coverage threshold use ellipsoidal square meters. For densities per m² the
/// weighted sum is the integrated quantity. A bbox selects whole pixels by center.
/// Coarse resolutions and pole-containing candidate cells requiring the ordinary
/// overlay's center fallback are unsupported.
///
/// All resolutions share one pass, and cells are yielded in completion order, so
/// resolutions interleave. Take a prefix only if any subset of completed cells
/// will do.
pub fn scan_ground_area_overlay(
    reader: GeoTiffStreamReader,
    config: &MultiResolutionConfig,
) -> Result<impl Iterator<Item = Result<(u8, u64, AreaAccumulator)>> + Send + 'static> {
    ground_area_overlay(single_raster(reader, config)?, config)
}

/// [`scan_ground_area_overlay`] for categorical rasters: per cell, the pixel count and the
/// retained area of each class in m², measured on the same traced cell polygons. Classes
/// are stored pixel values (rounded), after the optional remap; `min_majority_fraction`
/// applies to the majority class's share of retained area.
pub fn scan_ground_area_categorical_overlay(
    reader: GeoTiffStreamReader,
    config: &MultiResolutionConfig,
) -> Result<impl Iterator<Item = Result<(u8, u64, CategoricalAreaAccumulator)>> + Send + 'static> {
    ground_area_overlay(single_raster(reader, config)?, config)
}

fn single_raster(
    reader: GeoTiffStreamReader,
    config: &MultiResolutionConfig,
) -> Result<Arc<MosaicReader>> {
    Ok(Arc::new(MosaicReader::from_single_reader(
        reader,
        config.bbox,
        config.custom_crs.as_deref(),
    )?))
}

/// Ground areas of a window's pixels.
pub(super) enum WindowAreas {
    /// North-up WGS84: the full pixel area of each row, in m².
    Rows(Vec<f64>),
    /// Any other raster.
    Pixels(PixelAreaWindow),
}

impl WindowAreas {
    pub(super) fn new(tile: &TileDescriptor, block: &Block) -> Result<Self> {
        let gt = &tile.reader.metadata.geotransform;
        let (rows, cols) = (block.rows.clone(), block.cols.clone());
        Ok(if is_north_up_wgs84(gt, &tile.crs_transformer) {
            Self::Rows(
                rows.map(|r| wgs84_pixel_area(gt, 0, r as usize))
                    .collect::<Result<_>>()?,
            )
        } else {
            Self::Pixels(PixelAreaWindow::new(gt, &tile.crs_transformer, rows, cols))
        })
    }
}

/// Cells handed from the stream per refill of the iterator.
const DRAIN_ROWS: usize = 1024;

/// Ground-area overlay of a one-raster `mosaic` with `A`, [`AreaAccumulator`] or
/// [`CategoricalAreaAccumulator`].
pub(crate) fn ground_area_overlay<A: TransferAccumulator>(
    mosaic: Arc<MosaicReader>,
    config: &MultiResolutionConfig,
) -> Result<impl Iterator<Item = Result<(u8, u64, A)>> + Send + 'static> {
    debug_assert!(A::GROUND_AREA);
    let mut stream = TransferStream::<A>::new(mosaic, config)?;
    let mut ready = VecDeque::new();
    let mut done = false;
    Ok(std::iter::from_fn(move || {
        if ready.is_empty() && !done {
            match stream.drain_into(DRAIN_ROWS, |_, res, id, acc| {
                ready.push_back((res, id, acc))
            }) {
                Ok(0) => done = true,
                Ok(_) => {}
                Err(err) => {
                    done = true;
                    return Some(Err(err));
                }
            }
        }
        ready.pop_front().map(Ok)
    }))
}

/// The checks shared by both kinds, then the kind's own `check_options`.
fn validate(
    mosaic: &MosaicReader,
    config: &MultiResolutionConfig,
    check_options: fn(&MultiResolutionConfig) -> Result<()>,
) -> Result<()> {
    config.validate()?;
    let [tile] = mosaic.tiles.as_slice() else {
        return Err(DggsStreamError::InvalidParameter(
            "ground_area requires one raster".into(),
        ));
    };
    validate_ground_area_raster(&tile.reader, config)?;
    if config.partition.is_some() {
        return Err(DggsStreamError::InvalidParameter(
            "ground-area overlay does not support partitioned scans; use center assignment".into(),
        ));
    }
    if config.transfer != TransferMode::OVERLAY
        || config.nodata_policy != NodataPolicy::Omit
        || config.sampling != SamplingPattern::center()
        || config.histogram.is_some()
        || config.spectral_formula.is_some()
        || config.should_compact_children()
    {
        return Err(DggsStreamError::InvalidParameter("ground-area overlay requires weighted overlay with omitted NoData and no mass normalization, sub-pixel sampling, compaction, histogram or formula".into()));
    }
    check_options(config)?;
    for &res in &config.resolutions {
        if config.grid.spec().max_cell_diameter_km(res) > COARSE_CELL_DIAMETER_KM {
            return Err(DggsStreamError::InvalidParameter("ground-area overlay requires a valid resolution with polygon clipping (cell diameter bound at most 500 km)".into()));
        }
    }
    Ok(())
}

/// Trim `blocks` of a ground-area scan to the pixels whose centers lie in `bbox`:
/// its rows, and the one or two runs of columns (two across the seam) of a
/// north-up WGS84 raster. Chunk pruning keeps whole chunks, so a small bbox on a
/// wide strip raster would otherwise list cells across every column. Blocks of any other
/// raster stay whole: its pixels are selected one by one as they are read.
pub(super) fn trim_blocks_to_bbox(
    mosaic: &MosaicReader,
    bbox: [f64; 4],
    blocks: Vec<Block>,
) -> Vec<Block> {
    let mut out = Vec::with_capacity(blocks.len());
    for block in blocks {
        let tile = &mosaic.tiles[block.tile];
        let gt = &tile.reader.metadata.geotransform;
        if !is_north_up_wgs84(gt, &tile.crs_transformer) {
            out.push(block);
            continue;
        }
        // Latitude decreases monotonically down the rows.
        let mut selected = block.rows.clone().filter(|&r| {
            let lat = gt.pixel_to_coord(0.0, f64::from(r) + 0.5).1;
            lat >= bbox[1] && lat <= bbox[3]
        });
        let Some(first) = selected.next() else {
            continue;
        };
        let rows = first..selected.next_back().unwrap_or(first) + 1;
        let mut run: Option<Range<u32>> = None;
        let mut push = |cols: Range<u32>| {
            out.push(Block {
                rows: rows.clone(),
                cols,
                ..block.clone()
            });
        };
        for c in block.cols.clone() {
            let lon = gt.pixel_to_coord(f64::from(c) + 0.5, 0.0).0;
            if is_point_in_bbox(wrap_lon_180(lon), bbox[1], Some(bbox)) {
                match &mut run {
                    Some(r) if r.end == c => r.end += 1,
                    _ => {
                        if let Some(done) = run.replace(c..c + 1) {
                            push(done);
                        }
                    }
                }
            }
        }
        if let Some(done) = run {
            push(done);
        }
    }
    out
}

pub(super) fn invalid_extent() -> DggsStreamError {
    DggsStreamError::InvalidParameter("invalid WGS84 overlay extent".into())
}

fn unrepresentable_boundary(id: u64) -> DggsStreamError {
    DggsStreamError::InvalidParameter(format!(
        "ground-area overlay cannot represent the boundary of cell {id:x} in longitude/latitude"
    ))
}

fn overflow() -> DggsStreamError {
    DggsStreamError::InvalidParameter("overflow in ground-area overlay statistics".into())
}

fn finite(ok: bool) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(overflow())
    }
}

fn refuse_categorical_options(config: &MultiResolutionConfig) -> Result<()> {
    if config.remapper.is_some() || config.min_majority_fraction.is_some() {
        return Err(DggsStreamError::InvalidParameter(
            "remap and min_majority_fraction apply to categorical ground-area overlay only".into(),
        ));
    }
    Ok(())
}

fn refuse_continuous_options(config: &MultiResolutionConfig) -> Result<()> {
    if config.min_mean.is_some() || config.max_mean.is_some() || config.track_quantiles() {
        return Err(DggsStreamError::InvalidParameter(
            "min_mean, max_mean and quantiles apply to continuous scans only".into(),
        ));
    }
    Ok(())
}

impl TransferAccumulator for AreaAccumulator {
    const CATEGORICAL: bool = false;
    const SUPPORTS_MERGE: bool = true;
    const GROUND_AREA: bool = true;

    fn empty(track_quantiles: bool) -> Self {
        AreaAccumulator::empty(track_quantiles)
    }
    fn add(&mut self, _value: f64, _weight: f64) {
        unreachable!("ground-area accumulators take spans with their area")
    }
    fn has_samples(&self) -> bool {
        self.retained_area_m2() > 0.0
    }
    /// `valid` is unused: the valid area is the retained area.
    fn retain_covered(&mut self, _valid: &[f64], required: f64) -> bool {
        self.retained_area_m2() >= required
    }
    fn passes(&self, filters: &Filters) -> bool {
        filters.min_count.is_none_or(|n| self.pixel_count() >= n)
            && filters
                .min_mean
                .is_none_or(|n| self.area_stats().mean() >= n)
            && filters
                .max_mean
                .is_none_or(|n| self.area_stats().mean() <= n)
    }
    fn merge_from(&mut self, other: &Self) {
        self.merge(other);
    }
    fn validate_ground_area(mosaic: &MosaicReader, config: &MultiResolutionConfig) -> Result<()> {
        validate(mosaic, config, refuse_categorical_options)
    }
    fn add_ground_overlap(
        &mut self,
        value: f64,
        fraction: f64,
        m2: f64,
        _: Option<&CategoryRemapper>,
    ) -> Result<()> {
        self.update_overlap(value, fraction, m2)
    }
    fn add_ground_unit_span(
        &mut self,
        window: &RowWindow,
        row_off: usize,
        cols: Range<usize>,
        m2: f64,
    ) -> Result<bool> {
        if self.area_stats().quantiles.is_some() {
            // A reduced span has no values left to feed the sketch.
            return Ok(false);
        }
        let mut unit = ContinuousAccumulator::default();
        if window.accumulate_unit_span(0, row_off, cols.start, cols.end, &mut unit) > 0 {
            self.merge_unit_span(&unit, m2)?;
        }
        Ok(true)
    }
    fn check_finite(&self) -> Result<()> {
        finite(self.is_finite())
    }
}

impl TransferAccumulator for CategoricalAreaAccumulator {
    const CATEGORICAL: bool = true;
    const SUPPORTS_MERGE: bool = true;
    const GROUND_AREA: bool = true;

    fn empty(_track_quantiles: bool) -> Self {
        Self::default()
    }
    fn add(&mut self, _value: f64, _weight: f64) {
        unreachable!("ground-area accumulators take spans with their area")
    }
    fn has_samples(&self) -> bool {
        self.retained_area_m2() > 0.0
    }
    /// `valid` is unused: the valid area is the retained area.
    fn retain_covered(&mut self, _valid: &[f64], required: f64) -> bool {
        self.retained_area_m2() >= required
    }
    fn passes(&self, filters: &Filters) -> bool {
        filters.min_count.is_none_or(|n| self.pixel_count() >= n)
            && filters
                .min_majority_fraction
                .is_none_or(|f| self.majority().2 >= f)
    }
    fn merge_from(&mut self, other: &Self) {
        self.merge(other);
    }
    fn validate_ground_area(mosaic: &MosaicReader, config: &MultiResolutionConfig) -> Result<()> {
        validate(mosaic, config, refuse_continuous_options)
    }
    fn add_ground_overlap(
        &mut self,
        value: f64,
        fraction: f64,
        m2: f64,
        remapper: Option<&CategoryRemapper>,
    ) -> Result<()> {
        // Windows hold samples as f64, which is exact for class IDs up to 2^53 in
        // magnitude; past that, distinct 64-bit classes could share one value and so one
        // class area. Refuse them (center assignment reads native classes exactly).
        const EXACT: f64 = 9_007_199_254_740_992.0;
        if value.is_nan() || value.abs() >= EXACT {
            return Err(DggsStreamError::InvalidParameter(format!(
                "categorical ground-area overlay cannot tell class {value} from its \
                 neighbors: class IDs must be below 2^53 in magnitude; use center assignment"
            )));
        }
        // As the categorical overlay maps a stored value to its class.
        let class = value.round() as i64;
        match remapper {
            Some(remapper) => match remapper.remap(class) {
                Some(class) => self.update_overlap(class, fraction, m2),
                None => Ok(()),
            },
            None => self.update_overlap(class, fraction, m2),
        }
    }
    fn check_finite(&self) -> Result<()> {
        finite(self.is_finite())
    }
}

/// One cell being filled from its clipped spans.
struct CellFill<'a, 'b, A> {
    ctx: &'a OverlayBlockCtx<'b>,
    acc: A,
    covered_m2: f64,
    touched: bool,
    error: Option<DggsStreamError>,
}

impl<A: TransferAccumulator> CellFill<'_, '_, A> {
    /// Add the pixels of `row` in `cols`, each covered by `fraction` with area `m2(col)`.
    /// `uniform` is that area where every pixel of the span shares it. Returns `false`
    /// after an error.
    fn span(
        &mut self,
        row: i64,
        cols: Range<i64>,
        fraction: f64,
        uniform: Option<f64>,
        m2: impl Fn(i64) -> f64,
    ) -> bool {
        let added = self.add_span(row, cols, fraction, uniform, m2);
        self.error = added.err();
        self.error.is_none()
    }

    fn add_span(
        &mut self,
        row: i64,
        cols: Range<i64>,
        fraction: f64,
        uniform: Option<f64>,
        m2: impl Fn(i64) -> f64,
    ) -> Result<()> {
        let ctx = self.ctx;
        let c0 = cols.start.max(i64::from(ctx.cols.start));
        let c1 = cols.end.min(i64::from(ctx.cols.end));
        if c0 >= c1 {
            return Ok(());
        }
        let row_off = (row - ctx.rows.0) as usize;
        if let Some(m2) = uniform {
            if fraction == 1.0
                && (c1 - c0) >= 4
                && ctx.bbox.is_none()
                && self.acc.add_ground_unit_span(
                    ctx.window,
                    row_off,
                    c0 as usize..c1 as usize,
                    m2,
                )?
            {
                self.touched = true;
                self.covered_m2 += (c1 - c0) as f64 * m2;
                return self.acc.check_finite();
            }
        }
        let tile = ctx.tile;
        for c in c0..c1 {
            if ctx.bbox.is_some() {
                let (x, y) = tile
                    .reader
                    .metadata
                    .geotransform
                    .pixel_to_coord(c as f64 + 0.5, row as f64 + 0.5);
                let selected = tile
                    .crs_transformer
                    .transform_point(x, y)
                    .is_ok_and(|(lon, lat)| is_point_in_bbox(wrap_lon_180(lon), lat, ctx.bbox));
                if !selected {
                    continue;
                }
            }
            let value = ctx.window.band_value_at(0, row_off, c as usize);
            let m2 = m2(c);
            if m2.is_nan() {
                // A pixel reaching out of the CRS matters only if it holds a value.
                match value {
                    Some(_) => return Err(undefined_outline(c, row)),
                    None => continue,
                }
            }
            self.touched = true;
            self.covered_m2 += m2;
            if let Some(value) = value {
                self.acc
                    .add_ground_overlap(value, fraction.min(1.0), m2, ctx.remapper)?;
                self.acc.check_finite()?;
            }
        }
        Ok(())
    }
}

/// [`super::workers::clip_and_accumulate_cell`] for ground-area accumulators: clip
/// `cell` with its ellipsoidal span areas and accumulate it. Cells overlay would
/// fall back to center assignment for (poles, boundaries that cannot be traced)
/// are errors here.
pub(super) fn clip_and_accumulate_ground_cell<A: TransferAccumulator>(
    cell: u64,
    ctx: &OverlayBlockCtx<'_>,
    scratch: &mut CellWorkerScratch,
) -> CellOutcome<A> {
    debug_assert!(A::GROUND_AREA && ctx.band_count == 1 && !ctx.several_tiles);
    let view = CellView {
        grid: ctx.grid,
        tile: ctx.tile,
        window: ctx.window,
        longitude_bounds: ctx.longitude_bounds,
        corners_always_suffice: ctx.corners_always_suffice,
        rows: ctx.rows,
        cols: ctx.cols.clone(),
    };
    let check_data = !ctx.emit_nodata && !ctx.need_coverage;
    let (copies, start_row, end_row, start_col, end_col) =
        match project_cell(&view, cell, check_data, &mut scratch.rings) {
            CellRings::Ready {
                copies,
                start_row,
                end_row,
                start_col,
                end_col,
                ..
            } => (copies, start_row, end_row, start_col, end_col),
            CellRings::NoData { end_row } => {
                return CellOutcome::Skipped {
                    end_row,
                    nodata_fast_path: true,
                }
            }
            CellRings::Empty { end_row } => {
                return CellOutcome::Skipped {
                    end_row,
                    nodata_fast_path: false,
                }
            }
            CellRings::Pole | CellRings::Failed => {
                return CellOutcome::Invalid(unrepresentable_boundary(cell))
            }
        };

    let mut fill = CellFill {
        ctx,
        acc: A::empty(ctx.track_quantiles),
        covered_m2: 0.0,
        touched: false,
        error: None,
    };
    let gt = &ctx.tile.reader.metadata.geotransform;
    let completed = match ctx.ground_areas.expect("ground-area windows carry areas") {
        WindowAreas::Rows(row_areas) => {
            let mut clipper = GroundAreaClipper {
                rows: ctx.rows,
                width: ctx.width,
                gt,
                row_areas,
                scratch: &mut scratch.clip,
            };
            visit_cell_spans(
                &mut clipper,
                &scratch.rings,
                copies,
                ctx.rows.0,
                &mut scratch.ground_seam_runs,
                |r, c0, c1, (fraction, m2)| fill.span(r, c0..c1, fraction, Some(m2), |_| m2),
            )
        }
        WindowAreas::Pixels(areas) => {
            let mut clipper = MomentClipper {
                rows: ctx.rows,
                width: ctx.width,
                scratch: &mut scratch.clip,
            };
            visit_cell_spans(
                &mut clipper,
                &scratch.rings,
                copies,
                ctx.rows.0,
                &mut scratch.moment_seam_runs,
                |r, c0, c1, moments| {
                    fill.span(r, c0..c1, moments.0, None, |c| areas.part(c, r, moments))
                },
            )
        }
    };
    let CellFill {
        acc,
        covered_m2,
        touched,
        error: span_error,
        ..
    } = fill;
    if let Some(err) = span_error {
        return CellOutcome::Invalid(err);
    }
    if !completed {
        return CellOutcome::Invalid(unrepresentable_boundary(cell));
    }
    if !touched || (check_data && !acc.has_samples()) {
        return CellOutcome::Skipped {
            end_row,
            nodata_fast_path: false,
        };
    }
    CellOutcome::Accumulated {
        start_row,
        end_row,
        start_col,
        end_col,
        acc,
        touched,
        coverage: ctx.need_coverage.then(|| CellCoverage {
            valid_area: vec![0.0],
            covered_area: covered_m2,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cells_crossing_a_window_boundary_are_emitted_once() {
        use super::super::{raw_block_extent, Block};
        use std::collections::BTreeMap;

        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/internal-mask.tif");
        let mosaic = Arc::new(
            MosaicReader::from_single_reader(GeoTiffStreamReader::open(path).unwrap(), None, None)
                .unwrap(),
        );
        let mut config = MultiResolutionConfig::single(10);
        config.transfer = TransferMode::OVERLAY;
        let height = mosaic.tiles[0].reader.metadata.height;
        let run = |ends: &[u32]| {
            let mut stream =
                TransferStream::<AreaAccumulator>::new(mosaic.clone(), &config).unwrap();
            let whole = stream.source.blocks.pop().unwrap();
            assert!(stream.source.blocks.is_empty() && whole.rows == (0..height));
            // Cut the raster explicitly, independent of the planner's block size.
            let mut start = 0;
            for &end in ends {
                let rows = start..end;
                stream.source.blocks.push(Block {
                    extent: raw_block_extent(&mosaic.tiles[0], &rows, &whole.cols),
                    last_of_tile: end == height,
                    rows,
                    ..whole.clone()
                });
                start = end;
            }
            stream.process_next().unwrap();
            if ends.len() > 1 {
                assert!(!stream.pending[0].is_empty());
            }
            let mut cells = BTreeMap::new();
            while stream
                .drain_into(64, |_, _, id, stats| {
                    assert!(cells.insert(id, stats).is_none());
                })
                .unwrap()
                > 0
            {}
            assert!(stream.pending[0].is_empty());
            cells
        };
        let split = run(&[8, height]);
        let whole = run(&[height]);
        assert!(!whole.is_empty());
        assert_eq!(
            split.keys().collect::<Vec<_>>(),
            whole.keys().collect::<Vec<_>>()
        );
        for (id, a) in &split {
            let b = &whole[id];
            assert!(
                (a.pixel_count() - b.pixel_count()).abs() <= 1e-12,
                "{id:x} pixel_count"
            );
            assert!(
                (a.retained_area_m2() - b.retained_area_m2()).abs()
                    <= 1e-12 * b.retained_area_m2().max(1.0),
                "{id:x} area"
            );
            assert!(
                (a.area_weighted_sum() - b.area_weighted_sum()).abs()
                    <= 1e-12 * b.area_weighted_sum().abs().max(1.0),
                "{id:x} sum"
            );
            let (sa, sb) = (a.area_stats(), b.area_stats());
            assert_eq!(sa.min, sb.min, "{id:x} min");
            assert_eq!(sa.max, sb.max, "{id:x} max");
            assert!(
                (sa.m2 - sb.m2).abs() <= 1e-12 * sb.m2.abs().max(1.0),
                "{id:x} m2"
            );
            assert!(
                (sa.sum_w2 - sb.sum_w2).abs() <= 1e-12 * sb.sum_w2.abs().max(1.0),
                "{id:x} sum_w2"
            );
        }
    }

    #[test]
    fn categorical_overlay_refuses_classes_a_window_cannot_hold_exactly() {
        // Window samples are f64: exact below 2^53, where neighboring 64-bit classes
        // would otherwise share one class area.
        let limit = 9_007_199_254_740_992.0f64;
        let mut acc = CategoricalAreaAccumulator::default();
        for class in [limit - 1.0, -(limit - 1.0), 7.0] {
            acc.add_ground_overlap(class, 1.0, 2.0, None).unwrap();
        }
        assert_eq!(acc.class_areas().unique_classes(), 3);
        for class in [limit, -limit, 1e300, f64::NAN] {
            let err = acc.add_ground_overlap(class, 1.0, 2.0, None).unwrap_err();
            assert!(err.to_string().contains("2^53"), "{class}: {err}");
        }
        assert_eq!(acc.pixel_count(), 3.0);
    }

    #[test]
    fn parallel_ground_area_overlay_matches_serial_and_skips_nodata() {
        use tiff::encoder::{colortype, TiffEncoder};
        use tiff::tags::Tag;

        let nodata = -9999.0f32;
        let (width, height) = (64u32, 64u32);
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut encoder = TiffEncoder::new(file.as_file()).unwrap();
        let mut image = encoder
            .new_image::<colortype::Gray32Float>(width, height)
            .unwrap();
        image.rows_per_strip(16).unwrap();
        let tags = image.encoder();
        tags.write_tag(
            Tag::GeoKeyDirectoryTag,
            &[1u16, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326][..],
        )
        .unwrap();
        tags.write_tag(Tag::ModelPixelScaleTag, &[0.002f64, 0.002, 0.0][..])
            .unwrap();
        tags.write_tag(
            Tag::ModelTiepointTag,
            &[0.0f64, 0.0, 0.0, -122.5, 37.85, 0.0][..],
        )
        .unwrap();
        tags.write_tag(Tag::Unknown(42113), "-9999").unwrap();
        let pixels: Vec<f32> = (0..height)
            .flat_map(|r| {
                // Leave strip 1 (rows 16..32) all-NoData to exercise AllNoData skip across window boundaries.
                let all_nd = (16..32).contains(&r);
                (0..width).map(move |c| {
                    if all_nd {
                        nodata
                    } else {
                        ((r * 5 + c) % 23 + 1) as f32
                    }
                })
            })
            .collect();
        image.write_data(&pixels).unwrap();

        let run_reading = |workers: Option<usize>, decode_workers: usize, budget: usize| {
            let reader = GeoTiffStreamReader::open(file.path()).unwrap();
            let mut cfg = MultiResolutionConfig::single(9);
            cfg.transfer = TransferMode::OVERLAY;
            cfg.aggregation_workers = workers;
            cfg.decode_workers = decode_workers;
            cfg.decode_budget_bytes = budget;
            let mut cells = std::collections::BTreeMap::new();
            for row in scan_ground_area_overlay(reader, &cfg).unwrap() {
                let (res, id, acc) = row.unwrap();
                assert!(cells.insert((res, id), acc).is_none());
            }
            cells
        };

        let run = |workers| run_reading(workers, 1, 256 << 20);

        let serial = run(Some(1));
        // The four strips read through the prefetcher give the same cells. A budget too
        // small for a strip plans one-strip windows, read serially: the same cells,
        // summed across more blocks.
        let prefetched = run_reading(Some(1), 4, 256 << 20);
        let tight = run_reading(Some(1), 4, 1);
        assert_eq!(prefetched.len(), serial.len());
        assert_eq!(tight.len(), serial.len());
        let close = |a: f64, b: f64| (a - b).abs() <= 1e-12 * b.abs().max(1.0);
        for (k, a) in &serial {
            let b = &prefetched[k];
            assert_eq!(a.pixel_count(), b.pixel_count());
            assert_eq!(a.retained_area_m2(), b.retained_area_m2());
            assert_eq!(a.area_weighted_sum(), b.area_weighted_sum());
            let b = &tight[k];
            assert!(close(a.pixel_count(), b.pixel_count()));
            assert!(close(a.retained_area_m2(), b.retained_area_m2()));
            assert!(close(a.area_weighted_sum(), b.area_weighted_sum()));
        }
        let dedicated = run(Some(4));
        let ambient = run(None);
        assert!(!serial.is_empty());
        for other in [&dedicated, &ambient] {
            assert_eq!(other.len(), serial.len());
            for (k, a) in &serial {
                let b = &other[k];
                assert!((a.pixel_count() - b.pixel_count()).abs() < 1e-12);
                assert!((a.retained_area_m2() - b.retained_area_m2()).abs() < 1e-6);
                assert!((a.area_weighted_sum() - b.area_weighted_sum()).abs() < 1e-6);
                assert!((a.area_stats().variance() - b.area_stats().variance()).abs() < 1e-10);
            }
        }
    }
}
