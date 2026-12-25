//! [`RasterScan`] providers and [`RasterScanExec`] plans for continuous and categorical rasters
//! for continuous and categorical GeoTIFF/COG to H3 aggregation.

use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::{
    plan_partitions, MultiResolutionConfig, QuantileTarget, ScanPartition, SpectralFormula,
};
use dggs_stream_core::aggregator::remap::CategoryRemapper;
use dggs_stream_core::aggregator::sampling::SamplingPattern;
use dggs_stream_core::aggregator::{NodataPolicy, OutputPolicy};
use dggs_stream_core::columnar::ground_area::{
    categorical_ground_area_schema, ground_area_schema_with_quantiles, GroundAreaBatchReader,
};
use dggs_stream_core::columnar::multiband::{resolve_bands, wide_schema, MultiBandBatchReader};
use dggs_stream_core::columnar::{
    with_partial_state_field, ArrowArrayStream, CategoricalBatchReader, CategoricalFormat,
    ColumnSchema, ContinuousBatchReader, PartitionedBatchReader, RecordBatch,
};
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::raster::mosaic::{
    check_exposed_bands, resolve_raster_sources, vrt_bands, MosaicReader, OverlapRule,
    NO_TILES_IN_BBOX,
};
use dggs_stream_core::resolution::ResolutionSpec;
use dggs_stream_core::scalar_ops::estimate_raster_cardinality_for;
use dggs_stream_core::transfer::TransferMode;

/// Cardinality statistics exposed to query planners.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableStatistics {
    pub num_rows: u64,
    pub is_exact: bool,
}

/// Filter predicates pushable into the raster H3 scanline engine.
#[derive(Debug, Clone, PartialEq)]
pub enum FilterPredicate {
    MinCount(f64),
    MinMean(f64),
    MaxMean(f64),
    MinMajorityFraction(f64),
    Bbox([f64; 4]),
    Resolution(u8),
    Other(String),
}

/// Filter pushdown support classification (`Exact`, `Inexact`, `Unsupported`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterPushdownStatus {
    Exact,
    Inexact,
    Unsupported,
}

/// Physical execution plan producing columnar [`RecordBatch`] streams or [`ArrowArrayStream`].
pub trait RasterScanExec: Send + Sync {
    /// Output schema of this physical plan (after projection pushdown).
    fn schema(&self) -> Arc<ColumnSchema>;

    /// Execute the plan and return a streaming iterator of [`RecordBatch`]es.
    fn execute(&self) -> Result<Box<dyn Iterator<Item = Result<RecordBatch>> + Send>>;

    /// Execute the plan and export an ABI-stable [`ArrowArrayStream`].
    fn execute_arrow_c_stream(&self) -> Result<ArrowArrayStream> {
        let schema = self.schema();
        let iter = self.execute()?;
        Ok(ArrowArrayStream::from_iterator(schema, iter))
    }
}

/// A GeoTIFF/COG raster (or mosaic) scannable as an H3 table, with projection, filter and
/// limit pushdown. [`crate::table::RasterTable`] adapts it to DataFusion's `TableProvider`.
pub trait RasterScan: Send + Sync {
    /// Table schema prior to projection.
    fn schema(&self) -> Arc<ColumnSchema>;

    /// Estimated table cardinality for query optimization.
    fn statistics(&self) -> TableStatistics;

    /// Classify which filter predicates can be pushed down into the scanline aggregator.
    fn supports_filters_pushdown(&self, filters: &[FilterPredicate]) -> Vec<FilterPushdownStatus>;

    /// Create a physical [`RasterScanExec`] with projection, filter, and limit pushdown.
    fn scan(
        &self,
        projection: Option<&[usize]>,
        filters: &[FilterPredicate],
        limit: Option<usize>,
    ) -> Result<Box<dyn RasterScanExec>>;
}

/// Whether the scan outputs all-NoData cells. A value filter cannot be pushed into such a
/// scan: core refuses a count bound, and it keeps empty cells whatever bound is set on the
/// mean or majority fraction, while in SQL their NULL statistic fails the predicate. The
/// caller filters the rows.
fn emits_nodata(config: &MultiResolutionConfig) -> bool {
    config.nodata_policy == NodataPolicy::Emit
}

/// With `decimals` the table shows rounded statistics, while the scan's value thresholds
/// compare unrounded ones: a row whose rounded mean passes a predicate could be dropped.
/// Such predicates are left to DataFusion.
fn rounds(config: &MultiResolutionConfig) -> bool {
    config.decimals.is_some()
}

/// Compaction changes both row identity and aggregate values. Scan predicates must
/// remain residual predicates over the completed table, not filter its children.
fn compacts(config: &MultiResolutionConfig) -> bool {
    config.compact_children
}

/// `transfer = 'auto'` chooses its mode from the scanned resolutions and the bbox, so
/// narrowing either could change the mode and the values of the cells that remain. A
/// config that still holds `auto` after [`pin_auto`] keeps those predicates residual,
/// applied to the completed scan.
fn auto_transfer(config: &MultiResolutionConfig) -> bool {
    config.transfer.is_auto()
}

/// Resolution and bbox predicates that would change what `transfer = 'auto'` resolves to
/// (see [`pin_auto`]) are not pushed into the scan (a partitioned scan resolves to centers).
fn demote_for_auto(
    config: &MultiResolutionConfig,
    filters: &[FilterPredicate],
    mut statuses: Vec<FilterPushdownStatus>,
) -> Vec<FilterPushdownStatus> {
    if auto_transfer(config) && config.partition.is_none() {
        for (status, filter) in statuses.iter_mut().zip(filters) {
            if matches!(
                filter,
                FilterPredicate::Resolution(_) | FilterPredicate::Bbox(_)
            ) {
                *status = FilterPushdownStatus::Unsupported;
            }
        }
    }
    statuses
}

/// What `transfer = 'auto'` resolves to for `config` over `paths`, as the `kind` reader
/// resolves it when it opens the scan.
fn resolve_auto(
    paths: &[PathBuf],
    config: &MultiResolutionConfig,
    kind: &BatchReaderKind,
) -> Result<TransferMode> {
    let mosaic = MosaicReader::open_with_remote_source_factory(
        paths,
        config.bbox,
        config.custom_crs.as_deref(),
        config.overlap_rule,
        config.remote_source_factory.as_ref(),
    )?;
    Ok(match kind {
        BatchReaderKind::Continuous {
            ground_area: true, ..
        } => config.transfer.resolve_for_ground_area(&mosaic, config),
        BatchReaderKind::Categorical {
            ground_area: true, ..
        } => config
            .transfer
            .resolve_for_ground_area_categorical(&mosaic, config),
        BatchReaderKind::Continuous { bands: Some(_), .. } => {
            config.transfer.resolve_for_multiband(&mosaic, config)
        }
        BatchReaderKind::Continuous { bands: None, .. } => {
            config.transfer.resolve_for_mosaic(&mosaic, config, false)
        }
        BatchReaderKind::Categorical { .. } => {
            config.transfer.resolve_for_mosaic(&mosaic, config, true)
        }
    })
}

/// Replace `transfer = 'auto'` with the mode the full scan resolves to when the resolution
/// and bbox `filters` the scan would push down leave that mode unchanged. The pushdown
/// rules for that concrete mode then apply, and the narrowed scan returns the rows the
/// full scan would. Otherwise `auto` is kept and those predicates stay residual (see
/// [`demote_for_auto`]). Partitioned scans resolve `auto` to centers on their own.
fn pin_auto(
    paths: &[PathBuf],
    config: &MultiResolutionConfig,
    filters: &[FilterPredicate],
    kind: &BatchReaderKind,
) -> MultiResolutionConfig {
    let mut pinned = config.clone();
    if !auto_transfer(config)
        || config.partition.is_some()
        || compacts(config)
        || !filters.iter().any(|filter| {
            matches!(
                filter,
                FilterPredicate::Resolution(_) | FilterPredicate::Bbox(_)
            )
        })
    {
        return pinned;
    }
    let Ok(full) = resolve_auto(paths, config, kind) else {
        return pinned;
    };
    if full.is_auto() {
        return pinned;
    }
    pinned.transfer = full;
    // Narrow a probe as the scan would under `full`, then let `auto` choose again.
    let categorical_rolls =
        matches!(kind, BatchReaderKind::Categorical { .. }) && rolls_up_nested(&pinned);
    let mut probe = pinned.clone();
    let mut narrowed = false;
    for filter in filters {
        let pushed = match filter {
            FilterPredicate::Resolution(_) => !categorical_rolls,
            FilterPredicate::Bbox(_) => true,
            _ => false,
        };
        if pushed {
            narrowed = true;
            if !apply_shared_filter(&mut probe, filter) {
                // The scan is empty whichever mode it takes.
                return pinned;
            }
        }
    }
    if !narrowed {
        return pinned;
    }
    probe.transfer = TransferMode::Auto;
    match resolve_auto(paths, &probe, kind) {
        Ok(narrowed) if narrowed == full => pinned,
        // A box clear of every tile scans nothing, whichever mode it takes.
        Err(DggsStreamError::InvalidParameter(msg)) if msg == NO_TILES_IN_BBOX => pinned,
        _ => config.clone(),
    }
}

/// Categorical overlay on a nested grid clips the finest scanned resolution and rolls
/// its cells up into the coarser ones (see `dggs_stream_core::transfer::nested_overlay_rollup`), so narrowing the
/// resolutions would change how the remaining coarser cells are clipped.
fn rolls_up_nested(config: &MultiResolutionConfig) -> bool {
    config.resolutions.len() > 1
        && dggs_stream_core::transfer::nested_overlay_rollup(config.grid, config.transfer, true)
}

/// Apply a filter common to both providers (`MinCount`, `Bbox`, `Resolution`) by narrowing
/// `config`. Returns `false` when the filter excludes every row. Filters only ever narrow the
/// table: a `Resolution` outside the configured set or a `Bbox` disjoint from the configured
/// one yields an empty scan rather than widening it.
///
/// Core's bbox clips individual samples, so a cell straddling its edge would be aggregated
/// from only part of its pixels. A pushed `Bbox` is therefore widened by [`cell_margin_km`]
/// at the coarsest resolution first: every cell that touches the requested box then lies
/// wholly inside the widened one and keeps its full aggregate. The partial cells near the
/// widened edge do not touch the requested box, so the caller's re-applied predicate drops
/// them (the pushdown is `Inexact`). With compaction on, a cell's output depends on all its
/// children, so the box is not pushed at all.
fn apply_shared_filter(config: &mut MultiResolutionConfig, filter: &FilterPredicate) -> bool {
    match *filter {
        FilterPredicate::MinCount(v) => {
            // Not pushed under `emit` (see `emits_nodata`): the caller re-applies it.
            if !emits_nodata(config) {
                config.min_count = Some(config.min_count.map_or(v, |c| c.max(v)));
            }
            true
        }
        FilterPredicate::Resolution(_) | FilterPredicate::Bbox(_) if auto_transfer(config) => true,
        FilterPredicate::Resolution(r) => {
            if config.resolutions.contains(&r) {
                config.resolutions = vec![r];
                true
            } else {
                false
            }
        }
        FilterPredicate::Bbox(bbox) => {
            if config.compact_children {
                return true;
            }
            let Some(widened) = config
                .resolutions
                .iter()
                .min()
                .and_then(|&r| cell_margin_km(config.grid, r))
                .and_then(|margin| expand_bbox(bbox, margin))
            else {
                return true;
            };
            match config.bbox {
                None => {
                    config.bbox = Some(widened);
                    true
                }
                Some(current) => match intersect_bbox(current, widened) {
                    Some(narrowed) => {
                        config.bbox = Some(narrowed);
                        true
                    }
                    None => false,
                },
            }
        }
        _ => true,
    }
}

/// Kilometers per degree of latitude, rounded down so degree margins come out larger.
const KM_PER_DEG_LAT: f64 = 110.0;
/// Kilometers per degree of longitude at the equator, rounded down likewise.
const KM_PER_DEG_LON_EQUATOR: f64 = 111.0;
/// Beyond this latitude the widened box spans every longitude.
const POLAR_LAT: f64 = 89.0;

/// A distance larger than the diameter of any cell of `grid` at `resolution`
/// ([`GridSpec::max_cell_diameter_km`]); `None` for a resolution the grid does not have.
///
/// [`GridSpec::max_cell_diameter_km`]: dggs_stream_core::grid::GridSpec::max_cell_diameter_km
fn cell_margin_km(grid: GridKind, resolution: u8) -> Option<f64> {
    let spec = grid.spec();
    spec.has_resolution(resolution)
        .then(|| spec.max_cell_diameter_km(resolution))
}

/// Widen a `[min_lon, min_lat, max_lon, max_lat]` box by `margin_km` on every side. The
/// result crosses the antimeridian (`min_lon > max_lon`) when the margin wraps, and spans
/// every longitude near a pole or once wider than the globe. `None` for coordinates out of
/// range, in which case the box is not pushed.
fn expand_bbox(bbox: [f64; 4], margin_km: f64) -> Option<[f64; 4]> {
    let [min_lon, min_lat, max_lon, max_lat] = bbox;
    let in_range =
        |lon: f64, lat: f64| (-180.0..=180.0).contains(&lon) && (-90.0..=90.0).contains(&lat);
    if !(in_range(min_lon, min_lat) && in_range(max_lon, max_lat)) || min_lat > max_lat {
        return None;
    }
    let lat_margin = margin_km / KM_PER_DEG_LAT;
    let lo_lat = (min_lat - lat_margin).max(-90.0);
    let hi_lat = (max_lat + lat_margin).min(90.0);
    let widest = lo_lat.abs().max(hi_lat.abs());
    if widest >= POLAR_LAT {
        return Some([-180.0, lo_lat, 180.0, hi_lat]);
    }
    let lon_margin = margin_km / (KM_PER_DEG_LON_EQUATOR * widest.to_radians().cos());
    let span = if min_lon > max_lon {
        max_lon + 360.0 - min_lon
    } else {
        max_lon - min_lon
    };
    if span + 2.0 * lon_margin >= 360.0 {
        return Some([-180.0, lo_lat, 180.0, hi_lat]);
    }
    let mut lo_lon = min_lon - lon_margin;
    let mut hi_lon = max_lon + lon_margin;
    if lo_lon < -180.0 {
        lo_lon += 360.0;
    }
    if hi_lon > 180.0 {
        hi_lon -= 360.0;
    }
    Some([lo_lon, lo_lat, hi_lon, hi_lat])
}

/// Intersect two `[min_lon, min_lat, max_lon, max_lat]` boxes; `None` when disjoint.
/// Antimeridian-crossing boxes (`min_lon > max_lon`) keep `current`: `Bbox` pushdown is
/// `Inexact`, so the caller still re-applies the predicate.
fn intersect_bbox(current: [f64; 4], other: [f64; 4]) -> Option<[f64; 4]> {
    if current[0] > current[2] || other[0] > other[2] {
        return Some(current);
    }
    let out = [
        current[0].max(other[0]),
        current[1].max(other[1]),
        current[2].min(other[2]),
        current[3].min(other[3]),
    ];
    (out[0] <= out[2] && out[1] <= out[3]).then_some(out)
}

/// The row limit a scan may hand its batch reader. A pushed `Bbox` is `Inexact`: the scan
/// also emits cells near the widened edge that the caller's re-applied predicate drops, so
/// a reader-level limit could be spent on them before every matching cell is produced.
/// Compacted scans likewise defer every predicate to the caller, and scans that emit NoData
/// cells their value filters, so their limits must remain above those residual filters.
fn reader_limit(
    config: &MultiResolutionConfig,
    filters: &[FilterPredicate],
    limit: Option<usize>,
) -> Option<usize> {
    let deferred = |f: &FilterPredicate| match f {
        FilterPredicate::Bbox(_) => true,
        FilterPredicate::MinCount(_)
        | FilterPredicate::MinMean(_)
        | FilterPredicate::MaxMean(_)
        | FilterPredicate::MinMajorityFraction(_) => emits_nodata(config),
        _ => false,
    };
    if (compacts(config) && !filters.is_empty()) || filters.iter().any(deferred) {
        None
    } else {
        limit
    }
}

#[cfg(test)]
mod bbox_tests {
    use super::*;
    use h3o::CellIndex;

    #[test]
    fn nested_rollup_scans_keep_resolution_predicates_residual() {
        use dggs_stream_core::GridKind;
        let mut config = MultiResolutionConfig::new(vec![12, 14]).with_grid(GridKind::S2);
        config.transfer = TransferMode::OVERLAY;
        assert!(rolls_up_nested(&config));
        // One resolution, another grid or another transfer mode clips each level.
        let mut single = config.clone();
        single.resolutions = vec![12];
        assert!(!rolls_up_nested(&single));
        let mut h3 = config.clone();
        h3.grid = GridKind::H3;
        assert!(!rolls_up_nested(&h3));
        let mut mass = config.clone();
        mass.transfer = TransferMode::Overlay {
            weighted: true,
            mass_preserve: true,
        };
        assert!(!rolls_up_nested(&mass));
    }

    #[test]
    fn auto_planning_skips_raster_open_without_spatial_or_resolution_filters() {
        use dggs_stream_core::io::http_range::RemoteSourceFactory;
        let mut config = MultiResolutionConfig::single(8);
        config.remote_source_factory = Some(RemoteSourceFactory::new(|_| {
            panic!("planning opened the raster without a bbox or resolution predicate")
        }));
        let paths = [PathBuf::from("https://example.invalid/raster.tif")];
        let kind = BatchReaderKind::Continuous {
            bands: None,
            ground_area: false,
        };
        for filters in [&[][..], &[FilterPredicate::MinCount(2.0)][..]] {
            assert!(pin_auto(&paths, &config, filters, &kind).transfer.is_auto());
        }
    }

    #[test]
    fn auto_transfer_keeps_resolution_and_bbox_predicates_residual() {
        let filters = [
            FilterPredicate::Resolution(9),
            FilterPredicate::Bbox([0.0, 0.0, 1.0, 1.0]),
            FilterPredicate::MinCount(2.0),
        ];
        let pushed = vec![
            FilterPushdownStatus::Exact,
            FilterPushdownStatus::Inexact,
            FilterPushdownStatus::Exact,
        ];
        let mut config =
            MultiResolutionConfig::single(9).with_transfer(TransferMode::AssignCenters);
        assert_eq!(
            demote_for_auto(&config, &filters, pushed.clone()),
            pushed,
            "a concrete mode keeps the pushdown"
        );
        config.transfer = TransferMode::Auto;
        let demoted = demote_for_auto(&config, &filters, pushed);
        assert_eq!(demoted[0], FilterPushdownStatus::Unsupported);
        assert_eq!(demoted[1], FilterPushdownStatus::Unsupported);
        assert_eq!(demoted[2], FilterPushdownStatus::Exact);

        // Narrowing is skipped too, so the scan still resolves against the full set.
        let mut narrowed = config.clone();
        assert!(apply_shared_filter(&mut narrowed, &filters[0]));
        assert_eq!(narrowed.resolutions, config.resolutions);
    }

    #[test]
    fn expand_wraps_and_saturates() {
        let m = 110.0; // one degree of latitude
        assert_eq!(
            expand_bbox([0.0, 0.0, 1.0, 1.0], 0.0),
            Some([0.0, 0.0, 1.0, 1.0])
        );
        let [lo, s, hi, n] = expand_bbox([10.0, 10.0, 11.0, 11.0], m).unwrap();
        assert_eq!((s, n), (9.0, 12.0));
        assert!(lo < 9.0 && hi > 12.0);
        // Widening across the antimeridian yields min_lon > max_lon.
        let [lo, _, hi, _] = expand_bbox([179.5, 0.0, 179.9, 1.0], m).unwrap();
        assert!(lo > hi && lo < 179.5 && hi > -180.0);
        // A box already crossing it stays crossing, and grows on both sides.
        let [lo, _, hi, _] = expand_bbox([178.0, 0.0, -178.0, 1.0], m).unwrap();
        assert!(lo < 178.0 && hi > -178.0 && lo > hi);
        // Near a pole, or wider than the globe, every longitude is kept.
        assert_eq!(expand_bbox([0.0, 88.5, 1.0, 88.6], m).unwrap()[0], -180.0);
        assert_eq!(expand_bbox([-179.5, 0.0, 179.5, 1.0], m).unwrap()[2], 180.0);
        assert_eq!(expand_bbox([190.0, 0.0, 191.0, 1.0], m), None);
    }

    /// Great-circle distance in kilometers between two `(lng, lat)` points in degrees.
    fn haversine_km(a: (f64, f64), b: (f64, f64)) -> f64 {
        let (dlat, dlng) = ((b.1 - a.1).to_radians(), (b.0 - a.0).to_radians());
        let h = (dlat / 2.0).sin().powi(2)
            + a.1.to_radians().cos() * b.1.to_radians().cos() * (dlng / 2.0).sin().powi(2);
        2.0 * 6371.0088 * h.sqrt().asin()
    }

    #[test]
    fn margin_exceeds_cell_diameters_on_every_grid() {
        for grid in GridKind::ALL {
            assert_eq!(cell_margin_km(grid, grid.max_resolution() + 1), None);
            for res in 0..=7u8 {
                let margin = cell_margin_km(grid, res).unwrap();
                let mut lat = -89.0;
                while lat < 90.0 {
                    let mut lon = -179.0;
                    while lon < 180.0 {
                        let cell = grid.cell_at(lat, lon, res).unwrap();
                        let mut ring = [(0.0, 0.0); 10];
                        let n = grid.boundary_lng_lat(cell, &mut ring);
                        let widest = ring[..n]
                            .iter()
                            .flat_map(|p| ring[..n].iter().map(move |q| haversine_km(*p, *q)))
                            .fold(0.0, f64::max);
                        // Vertices only: the core grid tests check the bound against
                        // densely sampled edges, and HEALPix's is within 10% of its
                        // widest cells.
                        assert!(
                            widest < margin,
                            "{grid} res {res} ({lat}, {lon}): {widest} km >= {margin} km"
                        );
                        lon += 11.3;
                    }
                    lat += 7.9;
                }
            }
        }
    }

    #[test]
    fn margin_exceeds_every_cell_diameter() {
        for res in 0..=3u8 {
            let margin = cell_margin_km(GridKind::H3, res).unwrap();
            let r = h3o::Resolution::try_from(res).unwrap();
            let widest = CellIndex::base_cells()
                .flat_map(|b| b.children(r))
                .map(|cell| {
                    let b: Vec<_> = cell.boundary().iter().copied().collect();
                    b.iter()
                        .flat_map(|p| b.iter().map(move |q| p.distance_km(*q)))
                        .fold(0.0, f64::max)
                })
                .fold(0.0, f64::max);
            assert!(
                widest * 1.25 < margin,
                "res {res}: widest {widest} km, margin {margin} km"
            );
        }
    }

    #[test]
    fn compaction_skips_bbox_pushdown() {
        let mut config = MultiResolutionConfig::new(vec![8]);
        config.compact_children = true;
        assert!(apply_shared_filter(
            &mut config,
            &FilterPredicate::Bbox([0.0, 0.0, 1.0, 1.0])
        ));
        assert_eq!(config.bbox, None);
    }
}

/// Whether a pushed `Bbox` changed the scan's bbox. Such a box only narrows the scan, so a
/// box that misses every raster tile means an empty result, not an error.
fn bbox_pushed(
    original: &MultiResolutionConfig,
    scanned: &MultiResolutionConfig,
    filters: &[FilterPredicate],
) -> bool {
    filters
        .iter()
        .any(|f| matches!(f, FilterPredicate::Bbox(_)))
        && original.bbox != scanned.bbox
}

/// Open a batch reader, mapping "no tile intersects the bbox" to `None` when the bbox came
/// from filter pushdown.
fn open_or_empty<R>(bbox_pushed: bool, open: impl FnOnce() -> Result<R>) -> Result<Option<R>> {
    match open() {
        Ok(reader) => Ok(Some(reader)),
        Err(DggsStreamError::InvalidParameter(msg)) if bbox_pushed && msg == NO_TILES_IN_BBOX => {
            Ok(None)
        }
        Err(e) => Err(e),
    }
}

/// The narrowed scan configuration, projected schema, and pushdown state shared by
/// continuous and categorical scans.
struct ScanPushdown {
    config: MultiResolutionConfig,
    schema: Arc<ColumnSchema>,
    limit: Option<usize>,
    empty: bool,
    bbox_pushed: bool,
}

/// Apply the common scan narrowing/assembly pipeline, including the value filters unique
/// to each raster flavor and shared filters delegated to [`apply_shared_filter`].
fn scan_pushdown(
    base_schema: Arc<ColumnSchema>,
    original_config: &MultiResolutionConfig,
    projection: Option<&[usize]>,
    filters: &[FilterPredicate],
    limit: Option<usize>,
    kind: &BatchReaderKind,
) -> Result<ScanPushdown> {
    let mut config = original_config.clone();
    let mut limit = reader_limit(original_config, filters, limit);
    let rolls = rolls_up_nested(original_config);
    let mut empty = false;
    // Unsupported predicates must not alter child aggregation or resolution selection.
    let pushed_filters = if compacts(&config) { &[][..] } else { filters };
    for f in pushed_filters {
        if matches!(kind, BatchReaderKind::Continuous { bands: Some(_), .. })
            && !matches!(f, FilterPredicate::Bbox(_) | FilterPredicate::Resolution(_))
        {
            limit = None;
            continue;
        }
        if !kind.apply_value_filter(&mut config, f, rolls) {
            empty |= !apply_shared_filter(&mut config, f);
        }
    }

    let bbox_pushed = bbox_pushed(original_config, &config, filters);
    let schema = match projection {
        Some(indices) => Arc::new(base_schema.project(indices)?),
        None => base_schema,
    };
    Ok(ScanPushdown {
        config,
        schema,
        limit,
        empty,
        bbox_pushed,
    })
}

/// Classify filter pushdown support for either raster flavor.
fn filter_pushdown_statuses(
    config: &MultiResolutionConfig,
    filters: &[FilterPredicate],
    kind: &BatchReaderKind,
) -> Vec<FilterPushdownStatus> {
    if compacts(config) {
        return vec![FilterPushdownStatus::Unsupported; filters.len()];
    }
    if config.partition.is_some() {
        return filters.iter().map(partitioned_pushdown).collect();
    }
    let statuses: Vec<_> = filters
        .iter()
        .map(|f| {
            if kind.unsupported_filter(f)
                || matches!(f, FilterPredicate::MinCount(_)) && emits_nodata(config)
                || kind.filters_statistic(f) && (rounds(config) || emits_nodata(config))
            {
                FilterPushdownStatus::Unsupported
            } else if kind.exact_filter(f) {
                FilterPushdownStatus::Exact
            } else if matches!(f, FilterPredicate::Bbox(_)) {
                FilterPushdownStatus::Inexact
            } else {
                FilterPushdownStatus::Unsupported
            }
        })
        .collect();
    let mut statuses = demote_for_auto(config, filters, statuses);
    if matches!(kind, BatchReaderKind::Categorical { .. }) && rolls_up_nested(config) {
        for (status, filter) in statuses.iter_mut().zip(filters) {
            if matches!(filter, FilterPredicate::Resolution(_)) {
                *status = FilterPushdownStatus::Unsupported;
            }
        }
    }
    statuses
}

#[cfg(test)]
mod pushdown_tests {
    use super::*;

    #[test]
    fn multi_band_scans_do_not_claim_value_filter_pushdown() {
        let provider = ContinuousRasterTableProvider {
            vrt_bands: None,
            paths: Vec::new(),
            config: MultiResolutionConfig::new(vec![8]).with_transfer(TransferMode::AssignCenters),
            bands: Some(vec![1]),
            ground_area: false,
            batch_size: 2048,
        };
        let statuses = provider.supports_filters_pushdown(&[
            FilterPredicate::MinCount(1.0),
            FilterPredicate::MinMean(0.0),
            FilterPredicate::MaxMean(1.0),
            FilterPredicate::Resolution(8),
            FilterPredicate::Bbox([0.0, 0.0, 1.0, 1.0]),
        ]);
        assert_eq!(
            statuses,
            vec![
                FilterPushdownStatus::Unsupported,
                FilterPushdownStatus::Unsupported,
                FilterPushdownStatus::Unsupported,
                FilterPushdownStatus::Exact,
                FilterPushdownStatus::Inexact,
            ]
        );
    }
}

/// Build a partitioned or direct raster scan for either batch-reader flavor.
#[allow(clippy::too_many_arguments)]
fn scan_exec(
    paths: &[PathBuf],
    config: &MultiResolutionConfig,
    projection: Option<&[usize]>,
    filters: &[FilterPredicate],
    limit: Option<usize>,
    batch_size: usize,
    schema: Arc<ColumnSchema>,
    kind: BatchReaderKind,
) -> Result<Box<dyn RasterScanExec>> {
    kind.check_ground_area(paths)?;
    if config.partition.is_some() {
        match &kind {
            BatchReaderKind::Continuous { bands: Some(_), .. } => {
                return Err(DggsStreamError::InvalidParameter(
                    "bands cannot be combined with partition".into(),
                ));
            }
            BatchReaderKind::Categorical {
                format: CategoricalFormat::Long,
                ..
            } => {
                return Err(DggsStreamError::InvalidParameter(
                    "partitioned scans support the wide categorical format only".into(),
                ));
            }
            _ => {}
        }
        let base = match &kind {
            BatchReaderKind::Continuous {
                ground_area: true, ..
            } => ground_area_schema_with_quantiles(config.grid, &config.quantiles),
            BatchReaderKind::Categorical {
                ground_area: true, ..
            } => categorical_ground_area_schema(config.grid, true),
            BatchReaderKind::Continuous { .. } => {
                ColumnSchema::continuous_for(config.grid, &config.quantiles)
            }
            BatchReaderKind::Categorical { .. } => ColumnSchema::categorical_wide_for(config.grid),
        }
        .with_output_policy(&config.output_policy());
        return partitioned_scan(
            paths, config, kind, &base, schema, projection, filters, batch_size,
        );
    }

    let pushdown = scan_pushdown(schema, config, projection, filters, limit, &kind)?;
    let categorical = matches!(kind, BatchReaderKind::Categorical { .. });
    let exec = BatchReaderRasterExec::new(
        kind,
        paths.to_vec(),
        projection.map(|p| p.to_vec()),
        batch_size,
        pushdown,
    );
    if categorical {
        Ok(Box::new(CategoricalRasterExec(exec)))
    } else {
        Ok(Box::new(ContinuousRasterExec(exec)))
    }
}

// -----------------------------------------------------------------------------------------
// Partitioned scans
// -----------------------------------------------------------------------------------------

/// Pushdown support on a partitioned scan. Only `Resolution` is safe:
///
/// - value thresholds (`MinCount`, `MinMean`, `MaxMean`, `MinMajorityFraction`) must not drop
///   partial rows, which hold only this partition's share of a cell; filter the merged rows;
/// - a `Bbox` would prune the mosaic's chunk list and change the layout the partition was
///   planned for.
fn partitioned_pushdown(filter: &FilterPredicate) -> FilterPushdownStatus {
    match filter {
        FilterPredicate::Resolution(_) => FilterPushdownStatus::Exact,
        _ => FilterPushdownStatus::Unsupported,
    }
}

/// Plan partitions of `paths` scanned with `config` (see [`plan_partitions`]).
fn plan_for(
    paths: &[PathBuf],
    config: &MultiResolutionConfig,
    target_chunks: usize,
) -> Result<Vec<ScanPartition>> {
    let mosaic = MosaicReader::open(
        paths,
        config.bbox,
        config.custom_crs.as_deref(),
        config.overlap_rule,
    )?;
    plan_partitions(&mosaic, target_chunks)
}

/// The reader projection for a partitioned scan and the mapping from its output to the
/// requested columns. `projection` indexes the partitioned schema (`base` columns, then
/// `partial_state`). The reader always outputs the cell index, `resolution` and `partial_state`
/// so partial rows stay mergeable; columns the query did not ask for are dropped afterwards.
fn partitioned_projection(
    base: &ColumnSchema,
    projection: Option<&[usize]>,
) -> (Vec<usize>, Vec<usize>) {
    let state = base.fields.len();
    let requested: Vec<usize> = match projection {
        Some(p) => p.to_vec(),
        None => (0..=state).collect(),
    };
    let mut reader: Vec<usize> = Vec::new();
    for &i in requested.iter().filter(|&&i| i < state) {
        if !reader.contains(&i) {
            reader.push(i);
        }
    }
    let cell_index = GridKind::ALL
        .iter()
        .find_map(|g| base.index_of(g.index_column_name()));
    for i in [cell_index, base.index_of("resolution")]
        .into_iter()
        .flatten()
    {
        if !reader.contains(&i) {
            reader.push(i);
        }
    }
    let out = requested
        .iter()
        .map(|&i| {
            if i >= state {
                reader.len()
            } else {
                reader.iter().position(|&r| r == i).unwrap_or(0)
            }
        })
        .collect();
    (reader, out)
}

/// Physical plan of a partitioned scan (either provider with a partition set).
pub struct PartitionedRasterExec {
    paths: Vec<PathBuf>,
    config: MultiResolutionConfig,
    kind: BatchReaderKind,
    reader_projection: Vec<usize>,
    output_columns: Vec<usize>,
    schema: Arc<ColumnSchema>,
    batch_size: usize,
    empty: bool,
}

impl RasterScanExec for PartitionedRasterExec {
    fn schema(&self) -> Arc<ColumnSchema> {
        Arc::clone(&self.schema)
    }

    fn execute(&self) -> Result<Box<dyn Iterator<Item = Result<RecordBatch>> + Send>> {
        if self.empty {
            return Ok(Box::new(std::iter::empty()));
        }
        let columns = self.output_columns.clone();
        if self.kind.ground_area() {
            // The projection keeps the cell index and resolution, as merging needs.
            let reader = open_ground_area(
                &self.kind,
                &self.paths,
                &self.config,
                self.reader_projection.clone(),
                self.batch_size,
                None,
            )?;
            return Ok(Box::new(reader.map(move |batch| batch?.project(&columns))));
        }
        let projection = Some(self.reader_projection.clone());
        let reader = if matches!(self.kind, BatchReaderKind::Categorical { .. }) {
            PartitionedBatchReader::open_categorical(
                &self.paths,
                &self.config,
                projection,
                self.batch_size,
            )?
        } else {
            PartitionedBatchReader::open_continuous(
                &self.paths,
                &self.config,
                projection,
                self.batch_size,
            )?
        };
        Ok(Box::new(reader.map(move |batch| batch?.project(&columns))))
    }
}

/// Build the plan of a partitioned scan: only `Resolution` filters are applied, and the
/// row limit is left to the caller (it would cut partial rows short).
#[allow(clippy::too_many_arguments)]
fn partitioned_scan(
    paths: &[PathBuf],
    config: &MultiResolutionConfig,
    kind: BatchReaderKind,
    base: &ColumnSchema,
    full: Arc<ColumnSchema>,
    projection: Option<&[usize]>,
    filters: &[FilterPredicate],
    batch_size: usize,
) -> Result<Box<dyn RasterScanExec>> {
    // SedonaDB's SQL aggregate accepts center-assignment states only.
    let mut config = config.clone();
    if config.transfer.is_auto() {
        config.transfer = TransferMode::AssignCenters;
    } else if config.transfer != TransferMode::AssignCenters {
        return Err(DggsStreamError::InvalidParameter(
            "SedonaDB partitioned scans require transfer 'assign_centers'".into(),
        ));
    }
    let mut empty = false;
    for f in filters {
        if let FilterPredicate::Resolution(_) = f {
            empty |= !apply_shared_filter(&mut config, f);
        }
    }
    let (reader_projection, output_columns) = partitioned_projection(base, projection);
    let schema = match projection {
        Some(indices) => Arc::new(full.project(indices)?),
        None => full,
    };
    Ok(Box::new(PartitionedRasterExec {
        paths: paths.to_vec(),
        config,
        kind,
        reader_projection,
        output_columns,
        schema,
        batch_size,
        empty,
    }))
}

/// Which core batch reader a shared raster execution plan opens.
enum BatchReaderKind {
    Continuous {
        bands: Option<Vec<usize>>,
        ground_area: bool,
    },
    Categorical {
        format: CategoricalFormat,
        ground_area: bool,
    },
}

/// Open the ground-area reader of `kind` over the single raster in `paths`.
fn open_ground_area(
    kind: &BatchReaderKind,
    paths: &[PathBuf],
    config: &MultiResolutionConfig,
    projection: Vec<usize>,
    batch_size: usize,
    limit: Option<usize>,
) -> Result<GroundAreaBatchReader> {
    let mosaic = Arc::new(MosaicReader::open_with_remote_source_factory(
        paths,
        config.bbox,
        config.custom_crs.as_deref(),
        config.overlap_rule,
        config.remote_source_factory.as_ref(),
    )?);
    let open = match kind {
        BatchReaderKind::Continuous { .. } => GroundAreaBatchReader::open_mosaic,
        BatchReaderKind::Categorical { .. } => GroundAreaBatchReader::open_mosaic_categorical,
    };
    open(mosaic, config, projection, batch_size, limit)
}

impl BatchReaderKind {
    /// Whether cells are weighed by the ground area of their pixels.
    fn ground_area(&self) -> bool {
        match self {
            Self::Continuous { ground_area, .. } | Self::Categorical { ground_area, .. } => {
                *ground_area
            }
        }
    }

    /// Refuse options a ground-area scan has no columns for, and mosaics.
    fn check_ground_area(&self, paths: &[PathBuf]) -> Result<()> {
        if !self.ground_area() {
            return Ok(());
        }
        let refused = match self {
            Self::Continuous { bands: Some(_), .. } => "ground_area cannot be combined with bands",
            Self::Categorical {
                format: CategoricalFormat::Long,
                ..
            } => "ground_area scans support the wide categorical format only",
            _ if paths.len() != 1 => "ground_area requires one raster",
            _ => return Ok(()),
        };
        Err(DggsStreamError::InvalidParameter(refused.into()))
    }

    /// Apply this reader's value filter to `config`, returning whether the filter was handled.
    fn apply_value_filter(
        &self,
        config: &mut MultiResolutionConfig,
        f: &FilterPredicate,
        categorical_rolls: bool,
    ) -> bool {
        // Not pushed under `emit` (see `emits_nodata`): the caller re-applies it.
        if emits_nodata(config) && self.filters_statistic(f) {
            return true;
        }
        match (self, f) {
            (Self::Continuous { .. }, FilterPredicate::MinMean(v)) => {
                let v = *v;
                config.min_mean = Some(config.min_mean.map_or(v, |c| c.max(v)));
                true
            }
            (Self::Continuous { .. }, FilterPredicate::MaxMean(v)) => {
                let v = *v;
                config.max_mean = Some(config.max_mean.map_or(v, |c| c.min(v)));
                true
            }
            (Self::Categorical { .. }, FilterPredicate::MinMajorityFraction(v)) => {
                let v = *v;
                config.min_majority_fraction =
                    Some(config.min_majority_fraction.map_or(v, |c| c.max(v)));
                true
            }
            (Self::Categorical { .. }, FilterPredicate::Resolution(_)) => categorical_rolls,
            _ => false,
        }
    }

    /// Whether multi-band scans cannot apply this filter in the core reader.
    fn unsupported_filter(&self, f: &FilterPredicate) -> bool {
        matches!(
            (self, f),
            (
                Self::Continuous { bands: Some(_), .. },
                FilterPredicate::MinCount(_)
                    | FilterPredicate::MinMean(_)
                    | FilterPredicate::MaxMean(_),
            )
        )
    }

    /// Whether this reader can push the filter exactly into the scan.
    fn exact_filter(&self, f: &FilterPredicate) -> bool {
        matches!(
            (self, f),
            (_, FilterPredicate::MinCount(_))
                | (
                    Self::Continuous { .. },
                    FilterPredicate::MinMean(_)
                        | FilterPredicate::MaxMean(_)
                        | FilterPredicate::Resolution(_),
                )
                | (
                    Self::Categorical { .. },
                    FilterPredicate::MinMajorityFraction(_) | FilterPredicate::Resolution(_),
                )
        )
    }

    /// Whether this filter bounds a statistic that `decimals` rounds and that is NULL in an
    /// emitted all-NoData cell; either makes it unsafe to push down.
    fn filters_statistic(&self, f: &FilterPredicate) -> bool {
        matches!(
            (self, f),
            (
                Self::Continuous { .. },
                FilterPredicate::MinMean(_) | FilterPredicate::MaxMean(_),
            ) | (
                Self::Categorical { .. },
                FilterPredicate::MinMajorityFraction(_)
            )
        )
    }
}

/// Shared physical execution plan backing continuous and categorical batch-reader scans.
struct BatchReaderRasterExec {
    kind: BatchReaderKind,
    paths: Vec<PathBuf>,
    config: MultiResolutionConfig,
    projection: Option<Vec<usize>>,
    schema: Arc<ColumnSchema>,
    batch_size: usize,
    limit: Option<usize>,
    /// Pushed-down filters exclude every row (e.g. an unconfigured resolution).
    empty: bool,
    /// The bbox was narrowed by a pushed `Bbox` filter (see [`bbox_pushed`]).
    bbox_pushed: bool,
}

impl BatchReaderRasterExec {
    fn new(
        kind: BatchReaderKind,
        paths: Vec<PathBuf>,
        projection: Option<Vec<usize>>,
        batch_size: usize,
        pushdown: ScanPushdown,
    ) -> Self {
        Self {
            kind,
            paths,
            config: pushdown.config,
            projection,
            schema: pushdown.schema,
            batch_size,
            limit: pushdown.limit,
            empty: pushdown.empty,
            bbox_pushed: pushdown.bbox_pushed,
        }
    }

    fn schema(&self) -> Arc<ColumnSchema> {
        Arc::clone(&self.schema)
    }

    fn execute(&self) -> Result<Box<dyn Iterator<Item = Result<RecordBatch>> + Send>> {
        if self.empty {
            return Ok(Box::new(std::iter::empty()));
        }
        if self.kind.ground_area() {
            let projection = self
                .projection
                .clone()
                .unwrap_or_else(|| (0..self.schema.fields.len()).collect());
            let reader = open_or_empty(self.bbox_pushed, || {
                open_ground_area(
                    &self.kind,
                    &self.paths,
                    &self.config,
                    projection,
                    self.batch_size,
                    self.limit,
                )
            })?;
            return Ok(boxed_reader_or_empty(reader));
        }
        match &self.kind {
            BatchReaderKind::Continuous {
                bands: Some(bands), ..
            } => {
                let [path] = self.paths.as_slice() else {
                    return Err(DggsStreamError::InvalidParameter(
                        "bands requires one input raster".into(),
                    ));
                };
                let raster = dggs_stream_core::raster::geotiff::GeoTiffStreamReader::open_with_remote_source_factory(path,self.config.remote_source_factory.as_ref())?;
                Ok(Box::new(MultiBandBatchReader::open(
                    raster,
                    &self.config,
                    bands,
                    self.projection.as_deref(),
                    self.batch_size,
                    self.limit,
                )?))
            }
            BatchReaderKind::Continuous { bands: None, .. } => {
                let reader = open_or_empty(self.bbox_pushed, || {
                    ContinuousBatchReader::open(
                        &self.paths,
                        &self.config,
                        self.projection.clone(),
                        self.batch_size,
                        self.limit,
                    )
                })?;
                Ok(boxed_reader_or_empty(reader))
            }
            BatchReaderKind::Categorical { format, .. } => {
                let format = *format;
                let reader = open_or_empty(self.bbox_pushed, || {
                    CategoricalBatchReader::open(
                        &self.paths,
                        &self.config,
                        format,
                        self.projection.clone(),
                        self.batch_size,
                        self.limit,
                    )
                })?;
                Ok(boxed_reader_or_empty(reader))
            }
        }
    }
}

/// Box an opened batch reader, or an empty stream when a pushed bbox missed every tile.
fn boxed_reader_or_empty<R>(
    reader: Option<R>,
) -> Box<dyn Iterator<Item = Result<RecordBatch>> + Send>
where
    R: Iterator<Item = Result<RecordBatch>> + Send + 'static,
{
    match reader {
        Some(reader) => Box::new(reader),
        None => Box::new(std::iter::empty()),
    }
}

/// Implement the engine-neutral scan trait for a public batch-reader exec wrapper.
macro_rules! impl_batch_reader_exec_wrapper {
    ($exec:ident) => {
        impl RasterScanExec for $exec {
            fn schema(&self) -> Arc<ColumnSchema> {
                self.0.schema()
            }

            fn execute(&self) -> Result<Box<dyn Iterator<Item = Result<RecordBatch>> + Send>> {
                self.0.execute()
            }
        }
    };
}

/// Physical execution plan for continuous raster aggregation.
pub struct ContinuousRasterExec(BatchReaderRasterExec);
impl_batch_reader_exec_wrapper!(ContinuousRasterExec);

/// Physical execution plan for categorical raster aggregation.
pub struct CategoricalRasterExec(BatchReaderRasterExec);
impl_batch_reader_exec_wrapper!(CategoricalRasterExec);

/// Implements the constructor and configuration-builder surface shared by continuous and
/// categorical raster table providers. Type-specific selectors and filters stay in small
/// inherent impl blocks beside each provider.
macro_rules! impl_raster_table_provider {
    ($provider:ident, { $($extra_init:tt)* }) => {
        impl $provider {
            pub fn try_new(source: &str, resolutions: Vec<u8>) -> Result<Self> {
                let paths = resolve_raster_sources(source)?;
                Ok(Self {
                    paths,
                    config: MultiResolutionConfig::new_or_default(resolutions),
                    batch_size: 2048,
                    ground_area: false,
                    vrt_bands: vrt_bands(source)?,
                    $($extra_init)*
                })
            }

            /// A scan onto `grid` at the resolutions `spec` asks for. `auto` forms are measured
            /// on the raster (opened with `crs`, headers only), so the table's resolution is fixed
            /// from here on, as filter pushdown and partition planning need.
            pub fn try_new_with(
                source: &str,
                grid: GridKind,
                spec: &ResolutionSpec,
                crs: Option<&str>,
            ) -> Result<Self> {
                let paths = resolve_raster_sources(source)?;
                let resolutions = spec.resolve_paths(grid, &paths, crs)?;
                let mut provider = Self::try_new(source, resolutions)?.with_grid(grid);
                if let Some(crs) = crs {
                    provider = provider.with_crs(crs);
                }
                Ok(provider)
            }

            /// Aggregate onto `grid` instead of H3.
            pub fn with_grid(mut self, grid: GridKind) -> Self {
                self.config.grid = grid;
                self
            }

            /// Set the NoData output policy, emitted value, and decimal rounding.
            pub fn with_output_policy(mut self, policy: OutputPolicy) -> Self {
                self.config.apply_output_policy(policy);
                self
            }

            /// Set how pixels map onto cells.
            pub fn with_transfer(mut self, transfer: TransferMode) -> Self {
                self.config.transfer = transfer;
                self
            }

            /// Weigh each pixel by its ground area in m²: the table then has the columns of
            /// [`ground_area_schema_with_quantiles`] or [`categorical_ground_area_schema`].
            /// Needs one single-band raster with a known CRS.
            pub fn with_ground_area(mut self, ground_area: bool) -> Self {
                self.ground_area = ground_area;
                self
            }

            /// Require this fraction of valid overlapping area for each band's statistics.
            pub fn with_valid_coverage_threshold(mut self, threshold: f64) -> Result<Self> {
                self.config.valid_coverage_threshold = Some(threshold);
                self.config.validate()?;
                Ok(self)
            }

            /// Collect runtime telemetry of every scan of this table into `profile`.
            pub fn with_profile(mut self, profile: Arc<dggs_stream_core::run_profile::RunProfile>) -> Self {
                self.config.profile = Some(profile);
                self
            }

            /// The grid this table aggregates onto.
            pub fn grid(&self) -> GridKind {
                self.config.grid
            }

            pub fn with_crs(mut self, crs: impl Into<String>) -> Self {
                self.config.custom_crs = Some(crs.into());
                self
            }

            pub fn with_nodata(mut self, nodata: f64) -> Self {
                self.config.custom_nodata = Some(nodata);
                self
            }

            pub fn with_bbox(mut self, bbox: [f64; 4]) -> Self {
                self.config.bbox = Some(bbox);
                self
            }

            pub fn with_min_count(mut self, min_count: f64) -> Self {
                self.config.min_count = Some(min_count);
                self
            }

            /// Fail the scan when a valid sample point cannot be transformed to WGS84.
            pub fn with_strict_transforms(mut self, strict: bool) -> Self {
                self.config.strict_transforms = strict;
                self
            }

            /// Add dropped transform-failure samples to `counter` as plans execute.
            pub fn with_transform_failure_counter(mut self, counter: Arc<AtomicU64>) -> Self {
                self.config.transform_failure_counter = Some(counter);
                self
            }

            pub fn with_batch_size(mut self, batch_size: usize) -> Self {
                self.batch_size = batch_size.max(1);
                self
            }

            /// Scan only `partition` from an identically configured provider.
            pub fn with_partition(mut self, partition: ScanPartition) -> Self {
                self.config.partition = Some(partition);
                self
            }

            /// Split this scan into partitions of about `target_chunks` TIFF chunks each.
            pub fn plan_partitions(&self, target_chunks: usize) -> Result<Vec<ScanPartition>> {
                plan_for(&self.paths, &self.config, target_chunks)
            }
        }
    };
}

/// `RasterScan` for `h3_raster_continuous_aggregate`.
#[derive(Clone)]
pub struct ContinuousRasterTableProvider {
    bands: Option<Vec<usize>>,
    ground_area: bool,
    pub paths: Vec<PathBuf>,
    pub config: MultiResolutionConfig,
    pub batch_size: usize,
    /// The bands of a VRT source (see [`vrt_bands`]).
    pub vrt_bands: Option<Vec<usize>>,
}

impl ContinuousRasterTableProvider {
    /// Calibrate stored values with GDAL band scale/offset (default `true`).
    pub fn with_scale_offset(mut self, apply: bool) -> Self {
        self.config.apply_scale_offset = apply;
        self
    }

    pub fn with_sampling(mut self, sampling: SamplingPattern) -> Self {
        self.config.sampling = sampling;
        self
    }

    /// Select an ordered comma-separated set of bands, or all bands, for wide output.
    pub fn with_bands(mut self, selector: &str) -> Result<Self> {
        self.bands = Some(resolve_bands(
            &self.paths,
            selector,
            self.config.remote_source_factory.as_ref(),
        )?);
        Ok(self)
    }

    pub fn with_band(mut self, band: usize) -> Self {
        self.config.band = band.max(1);
        self
    }

    pub fn with_spectral_formula(mut self, formula: SpectralFormula) -> Self {
        self.config.spectral_formula = Some(formula);
        self
    }

    pub fn with_quantiles(mut self, quantiles: Vec<QuantileTarget>) -> Self {
        self.config.quantiles = quantiles;
        self
    }

    pub fn with_min_mean(mut self, min_mean: f64) -> Self {
        self.config.min_mean = Some(min_mean);
        self
    }

    pub fn with_max_mean(mut self, max_mean: f64) -> Self {
        self.config.max_mean = Some(max_mean);
        self
    }

    pub fn with_compact(mut self, compact: bool) -> Self {
        self.config.compact_children = compact;
        self
    }

    /// Compact only complete groups whose children all hold one identical value
    /// (`compact = 'identical'`), so no child's value is lost. Turns compaction on.
    pub fn with_compact_identical(mut self) -> Self {
        self.config.compact_children = true;
        self.config.compaction_rule =
            dggs_stream_core::aggregator::multi_horizon::CompactionRule::Identical;
        self
    }

    /// Like [`Self::with_compact_identical`], but continuous groups whose values all lie
    /// within `tolerance` of each other compact too (`compaction_tolerance`).
    pub fn with_compact_tolerance(mut self, tolerance: f64) -> Self {
        self = self.with_compact_identical();
        self.config.compaction_tolerance = tolerance;
        self
    }

    pub fn with_overlap_rule(mut self, rule: OverlapRule) -> Self {
        self.config.overlap_rule = rule;
        self
    }
}

impl_raster_table_provider!(ContinuousRasterTableProvider, { bands: None, });

impl RasterScan for ContinuousRasterTableProvider {
    fn schema(&self) -> Arc<ColumnSchema> {
        if let Some(bands) = &self.bands {
            return Arc::new(wide_schema(self.config.grid, bands, &self.config.quantiles));
        }
        let base = if self.ground_area {
            ground_area_schema_with_quantiles(self.config.grid, &self.config.quantiles)
        } else {
            ColumnSchema::continuous_for(self.config.grid, &self.config.quantiles)
                .with_output_policy(&self.config.output_policy())
        };
        match self.config.partition {
            Some(_) => Arc::new(with_partial_state_field(&base)),
            None => Arc::new(base),
        }
    }

    fn statistics(&self) -> TableStatistics {
        let est = estimate_raster_cardinality_for(
            self.config.grid,
            &self.paths,
            &self.config.resolutions,
        );
        TableStatistics {
            num_rows: est,
            is_exact: false,
        }
    }

    fn supports_filters_pushdown(&self, filters: &[FilterPredicate]) -> Vec<FilterPushdownStatus> {
        let kind = BatchReaderKind::Continuous {
            bands: self.bands.clone(),
            ground_area: self.ground_area,
        };
        let config = pin_auto(&self.paths, &self.config, filters, &kind);
        filter_pushdown_statuses(&config, filters, &kind)
    }

    fn scan(
        &self,
        projection: Option<&[usize]>,
        filters: &[FilterPredicate],
        limit: Option<usize>,
    ) -> Result<Box<dyn RasterScanExec>> {
        let kind = BatchReaderKind::Continuous {
            bands: self.bands.clone(),
            ground_area: self.ground_area,
        };
        match &self.bands {
            Some(bands) => check_exposed_bands(self.vrt_bands.as_deref(), bands)?,
            None => check_exposed_bands(self.vrt_bands.as_deref(), &self.config.input_bands())?,
        }
        let config = pin_auto(&self.paths, &self.config, filters, &kind);
        scan_exec(
            &self.paths,
            &config,
            projection,
            filters,
            limit,
            self.batch_size,
            self.schema(),
            kind,
        )
    }
}

/// `RasterScan` for `h3_raster_categorical_aggregate`.
#[derive(Clone)]
pub struct CategoricalRasterTableProvider {
    ground_area: bool,
    pub paths: Vec<PathBuf>,
    pub config: MultiResolutionConfig,
    pub format: CategoricalFormat,
    pub batch_size: usize,
    /// The bands of a VRT source (see [`vrt_bands`]).
    pub vrt_bands: Option<Vec<usize>>,
}

impl CategoricalRasterTableProvider {
    /// A structured per-cell histogram (see [`dggs_stream_core::histogram`]).
    pub fn with_histogram(
        mut self,
        histogram: dggs_stream_core::histogram::HistogramSpec,
    ) -> dggs_stream_core::error::Result<Self> {
        self.config.set_histogram(histogram)?;
        Ok(self)
    }

    pub fn with_format(mut self, format: CategoricalFormat) -> Self {
        self.format = format;
        self
    }

    pub fn with_remapper(mut self, remapper: Arc<CategoryRemapper>) -> Self {
        self.config.remapper = Some(remapper);
        self
    }

    pub fn with_min_majority_fraction(mut self, frac: f64) -> Self {
        self.config.min_majority_fraction = Some(frac);
        self
    }
}

impl_raster_table_provider!(CategoricalRasterTableProvider, { format: CategoricalFormat::Wide, });

impl RasterScan for CategoricalRasterTableProvider {
    fn schema(&self) -> Arc<ColumnSchema> {
        let base = if self.ground_area {
            categorical_ground_area_schema(self.config.grid, true)
        } else {
            match self.format {
                CategoricalFormat::Wide => ColumnSchema::categorical_wide_for(self.config.grid),
                CategoricalFormat::Long => ColumnSchema::categorical_long_for(self.config.grid),
            }
            .with_output_policy(&self.config.output_policy())
            .with_histogram(self.config.histogram.as_ref())
        };
        match self.config.partition {
            Some(_) => Arc::new(with_partial_state_field(&base)),
            None => Arc::new(base),
        }
    }

    fn statistics(&self) -> TableStatistics {
        let est = estimate_raster_cardinality_for(
            self.config.grid,
            &self.paths,
            &self.config.resolutions,
        );
        TableStatistics {
            num_rows: est,
            is_exact: false,
        }
    }

    fn supports_filters_pushdown(&self, filters: &[FilterPredicate]) -> Vec<FilterPushdownStatus> {
        let kind = BatchReaderKind::Categorical {
            format: self.format,
            ground_area: self.ground_area,
        };
        let config = pin_auto(&self.paths, &self.config, filters, &kind);
        filter_pushdown_statuses(&config, filters, &kind)
    }

    fn scan(
        &self,
        projection: Option<&[usize]>,
        filters: &[FilterPredicate],
        limit: Option<usize>,
    ) -> Result<Box<dyn RasterScanExec>> {
        let kind = BatchReaderKind::Categorical {
            format: self.format,
            ground_area: self.ground_area,
        };
        check_exposed_bands(self.vrt_bands.as_deref(), &self.config.input_bands())?;
        let config = pin_auto(&self.paths, &self.config, filters, &kind);
        scan_exec(
            &self.paths,
            &config,
            projection,
            filters,
            limit,
            self.batch_size,
            self.schema(),
            kind,
        )
    }
}
