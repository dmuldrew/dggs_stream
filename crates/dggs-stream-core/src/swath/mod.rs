//! Streaming satellite swath ingestion (Sentinel-5P, MODIS, VIIRS) onto DGGS cells.
//!
//! Features:
//! - **Scanline-block eviction ([`EvictionKey::Scanline`](crate::source::EvictionKey::Scanline)):**
//!   Handles polar-crossing orbits where latitude turns around by bounding unread scanline blocks
//!   on the 3D unit sphere instead of latitude.
//! - **Pixel footprint polygons & auto weighting:** Clips 4-corner swath pixel quads (explicit
//!   bounds or neighbor-synthesized, unwrapped continuously across `+-180` degrees) against cells
//!   using [`polygon_shares`](crate::geometries::polygon_shares), with area-weighted (`Area`)
//!   or mass-preserving (`Fraction`) weighting.
//! - **First-class quality screening ([`QualityFilter`](crate::swath::QualityFilter)):** Continuous thresholds (`qa_min` /
//!   `qa_max`) and integer flag bitmasks (`qa_mask_zero` / `qa_mask_one`), plus `nodata`.
//! - **Overlap resolution ([`OverlapRule`](crate::raster::mosaic::OverlapRule)):** Supports
//!   `Average`, `First` sweep/granule priority, and `Cutline` (nearest-to-nadir view zenith).
//! - **Time-binned composites ([`CompositePeriod`](crate::swath::CompositePeriod)):** `Hourly`, `Daily`, `Monthly`, or fixed
//!   UTC intervals per cell, evicting closed periods early across multi-orbit series.

pub mod accumulator;
pub mod aggregator;
pub mod footprint;
pub mod source;
mod spool;
pub use spool::{SwathPixel, SwathSpool};
pub mod types;
pub(crate) use types::civil_from_days;

use crate::error::Result;

pub use aggregator::{
    swath_output_schema, SwathBatchReader, TIME_BIN_END_COLUMN, TIME_BIN_START_COLUMN,
};
pub use footprint::{cell_bounding_sphere, pixel_footprint_polygon, resolve_footprint_mode};
pub use source::{SwathBlock, SwathScanlineSource};
pub use types::{
    CompositePeriod, FootprintMode, FootprintWeight, QualityFilter, QualityVerdict, SwathConfig,
    SwathGranule, SwathStats,
};

/// Stream one or more [`SwathGranule`]s onto DGGS cells with scanline-block eviction.
pub fn scan_swaths(granules: Vec<SwathGranule>, config: SwathConfig) -> Result<SwathBatchReader> {
    SwathBatchReader::new(granules, config)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregator::multi_horizon::QuantileTarget;
    use crate::columnar::{ColumnArray, RecordBatch};
    use crate::grid::GridKind;
    use crate::points::PointKind;
    use crate::raster::mosaic::OverlapRule;

    fn f64_col(batch: &RecordBatch, name: &str) -> Vec<f64> {
        match batch.column_by_name(name).unwrap() {
            ColumnArray::Float64 { values, .. } => values.clone(),
            other => panic!("expected Float64 '{name}', got {other:?}"),
        }
    }

    fn u64_col(batch: &RecordBatch, name: &str) -> Vec<u64> {
        match batch.column_by_name(name).unwrap() {
            ColumnArray::UInt64 { values, .. } => values.clone(),
            other => panic!("expected UInt64 '{name}', got {other:?}"),
        }
    }

    fn i64_col(batch: &RecordBatch, name: &str) -> Vec<i64> {
        match batch.column_by_name(name).unwrap() {
            ColumnArray::Int64 { values, .. } => values.clone(),
            other => panic!("expected Int64 '{name}', got {other:?}"),
        }
    }

    fn make_polar_orbit(
        granule_id: u32,
        rows: usize,
        cols: usize,
        day_offset: i64,
    ) -> SwathGranule {
        // Simulates an orbit ascending 60N -> 88N over the Arctic and descending back to 60N.
        let mut lons = Vec::with_capacity(rows * cols);
        let mut lats = Vec::with_capacity(rows * cols);
        let mut values = Vec::with_capacity(rows * cols);
        let mut qa = Vec::with_capacity(rows * cols);
        let mut times = Vec::with_capacity(rows);
        let base_ms = 1_700_000_000_000_i64 + day_offset * 86_400_000;

        for r in 0..rows {
            let frac = r as f64 / (rows - 1).max(1) as f64;
            let lat_center = if frac <= 0.5 {
                60.0 + (frac * 2.0) * 28.0
            } else {
                88.0 - ((frac - 0.5) * 2.0) * 28.0
            };
            let lon_center = if frac <= 0.5 { -10.0 } else { 170.0 };
            times.push(Some(base_ms + (r as i64) * 1_000));
            for c in 0..cols {
                let d_across = (c as f64) - ((cols - 1) as f64 * 0.5);
                lons.push(lon_center + d_across * 0.4);
                lats.push(lat_center);
                values.push(10.0 + lat_center * 0.1 + (day_offset as f64) * 5.0);
                qa.push(if (r + c) % 5 == 0 { 0.3 } else { 0.9 });
            }
        }
        SwathGranule {
            granule_id,
            along_track: rows,
            across_track: cols,
            lons,
            lats,
            values,
            lon_bounds: None,
            lat_bounds: None,
            qa: Some(qa),
            qa_flags: None,
            times_ms: Some(times),
            view_zenith: None,
            detector_rows: None,
        }
    }

    #[test]
    fn polar_turning_orbit_evicts_by_scanline_and_matches_unblocked() {
        let granule = make_polar_orbit(0, 80, 6, 0);

        let mut streaming_cfg = SwathConfig::new(GridKind::H3, vec![3]);
        streaming_cfg.block_scanlines = 4;
        streaming_cfg.footprint = FootprintMode::Center;
        let mut reader = scan_swaths(vec![granule.clone()], streaming_cfg).unwrap();
        let batches = reader.collect_all().unwrap();
        let stats = reader.stats();
        assert!(stats.evicting);
        assert_eq!(stats.eviction_key, "scanline");
        let total_cells: usize = batches.iter().map(|b| b.num_rows).sum();
        assert!(total_cells > 10);
        assert!(
            stats.peak_cells < total_cells,
            "expected scanline eviction peak_cells ({}) < total_cells ({total_cells})",
            stats.peak_cells
        );

        let mut single_cfg = SwathConfig::new(GridKind::H3, vec![3]);
        single_cfg.block_scanlines = 1000;
        single_cfg.footprint = FootprintMode::Center;
        let mut single = scan_swaths(vec![granule], single_cfg).unwrap();
        let ref_batches = single.collect_all().unwrap();

        let mut got: Vec<(u64, f64, f64)> = batches
            .iter()
            .flat_map(|b| {
                u64_col(b, "h3_index")
                    .into_iter()
                    .zip(f64_col(b, "sum"))
                    .zip(f64_col(b, "count"))
                    .map(|((id, s), c)| (id, s, c))
            })
            .collect();
        let mut exp: Vec<(u64, f64, f64)> = ref_batches
            .iter()
            .flat_map(|b| {
                u64_col(b, "h3_index")
                    .into_iter()
                    .zip(f64_col(b, "sum"))
                    .zip(f64_col(b, "count"))
                    .map(|((id, s), c)| (id, s, c))
            })
            .collect();
        got.sort_by_key(|x| x.0);
        exp.sort_by_key(|x| x.0);
        assert_eq!(got.len(), exp.len());
        for (a, b) in got.iter().zip(&exp) {
            assert_eq!(a.0, b.0);
            assert!((a.1 - b.1).abs() < 1e-9);
            assert!((a.2 - b.2).abs() < 1e-9);
        }
    }

    #[test]
    fn footprint_quads_cross_antimeridian_and_conserve_mass() {
        // Explicit Sentinel-5P-sized quad crossing 180 deg (~44 km wide).
        let granule = SwathGranule {
            granule_id: 0,
            along_track: 1,
            across_track: 1,
            lons: vec![179.95],
            lats: vec![10.0],
            values: vec![12.0],
            lon_bounds: Some(vec![[179.8, -179.8, -179.8, 179.8]]),
            lat_bounds: Some(vec![[9.8, 9.8, 10.2, 10.2]]),
            qa: None,
            qa_flags: None,
            times_ms: None,
            view_zenith: None,
            detector_rows: None,
        };

        for grid in [GridKind::H3, GridKind::A5, GridKind::S2, GridKind::Healpix] {
            let res = if grid == GridKind::H3 { 5 } else { 7 };
            let mut cfg = SwathConfig::new(grid, vec![res]);
            cfg.footprint = FootprintMode::Polygon;
            cfg.footprint_weight = FootprintWeight::Fraction;
            let mut reader = scan_swaths(vec![granule.clone()], cfg).unwrap();
            let batches = reader.collect_all().unwrap();
            let col_count: Vec<f64> = batches.iter().flat_map(|b| f64_col(b, "count")).collect();
            let col_sum: Vec<f64> = batches.iter().flat_map(|b| f64_col(b, "sum")).collect();
            let total_frac: f64 = col_count.iter().sum();
            let total_mass: f64 = col_sum.iter().sum();
            assert!(
                (total_frac - 1.0).abs() < 1e-6,
                "{grid:?}: frac={total_frac}"
            );
            assert!(
                (total_mass - 12.0).abs() < 1e-6,
                "{grid:?}: mass={total_mass}"
            );
        }
    }

    #[test]
    fn overlap_rules_average_first_and_cutline_behave_distinctly() {
        // Two overlapping pixels at the exact same location with different view zenith and sweep id.
        let make_single = |granule_id: u32, val: f64, zenith: f64| SwathGranule {
            granule_id,
            along_track: 1,
            across_track: 1,
            lons: vec![-122.4],
            lats: vec![37.75],
            values: vec![val],
            lon_bounds: None,
            lat_bounds: None,
            qa: None,
            qa_flags: None,
            times_ms: None,
            view_zenith: Some(vec![zenith]),
            detector_rows: None,
        };

        let granules = vec![make_single(0, 10.0, 55.0), make_single(1, 30.0, 5.0)];

        let run_rule = |rule| {
            let mut cfg = SwathConfig::new(GridKind::H3, vec![6]);
            cfg.footprint = FootprintMode::Center;
            cfg.overlap_rule = rule;
            let mut r = scan_swaths(granules.clone(), cfg).unwrap();
            let b = r.collect_all().unwrap();
            (f64_col(&b[0], "mean")[0], f64_col(&b[0], "count")[0])
        };

        let (m_avg, c_avg) = run_rule(OverlapRule::Average);
        assert_eq!((m_avg, c_avg), (20.0, 2.0));

        let (m_first, c_first) = run_rule(OverlapRule::First);
        assert_eq!((m_first, c_first), (10.0, 1.0));

        // Orbit 1 is near-nadir (5 deg vs 55 deg), so Cutline keeps 30.0.
        let (m_cut, c_cut) = run_rule(OverlapRule::Cutline);
        assert_eq!((m_cut, c_cut), (30.0, 1.0));
    }

    #[test]
    fn eviction_indexes_interleaved_days_and_skips_missing_times() {
        let mut g = make_polar_orbit(0, 5, 1, 0);
        let day = 86_400_000;
        g.times_ms = Some(vec![Some(0), Some(day), Some(0), Some(day * 2), None]);
        let source = SwathScanlineSource::new(vec![g], 1, CompositePeriod::Daily, None).unwrap();
        for (bin, expected) in [(0, 2), (day, 1), (day * 2, 3)] {
            assert_eq!(source.last_possible_block([0.; 3], 4., bin), expected);
        }
    }

    #[test]
    fn quality_filter_daily_and_monthly_composites() {
        // Use day0 (2023-11-14 UTC) and day1 (2023-12-02 UTC) so both Daily and Monthly separate them.
        let g0 = make_polar_orbit(0, 12, 2, 0);
        let mut g1 = make_polar_orbit(1, 12, 2, 18);
        g1.qa = Some(vec![0.9; g1.num_pixels()]);
        g1.qa_flags = Some(vec![Some(0); g1.num_pixels()]);
        let mut g0_flagged = g0;
        g0_flagged.qa_flags = Some(vec![Some(0); g0_flagged.num_pixels()]);
        g0_flagged.qa_flags.as_mut().unwrap()[0] = Some(0b100); // bad bit

        let mut cfg = SwathConfig::new(GridKind::H3, vec![3]);
        cfg.footprint = FootprintMode::Center;
        cfg.composite = CompositePeriod::Monthly;
        cfg.quality = QualityFilter {
            qa_min: Some(0.5),
            qa_max: Some(1.0),
            qa_mask_zero: Some(0b100),
            qa_mask_one: None,
            nodata: Some(-999.0),
        };
        cfg.quantiles = vec![QuantileTarget::Percentile(0.5, "p50".into())];

        let mut r = scan_swaths(vec![g0_flagged, g1], cfg).unwrap();
        let batches = r.collect_all().unwrap();
        let stats = r.stats();
        assert!(stats.pixels_qa_filtered > 0);
        let starts: Vec<i64> = batches
            .iter()
            .flat_map(|b| i64_col(b, TIME_BIN_START_COLUMN))
            .collect();
        let mut uniq = starts;
        uniq.sort_unstable();
        uniq.dedup();
        assert_eq!(uniq.len(), 2, "expected 2 UTC month bins");

        // Categorical mode works cleanly too.
        let mut ccfg = SwathConfig::new(GridKind::H3, vec![3]);
        ccfg.footprint = FootprintMode::Center;
        ccfg.kind = PointKind::Categorical;
        let mut cr = scan_swaths(vec![make_polar_orbit(0, 6, 2, 0)], ccfg).unwrap();
        let cb = cr.collect_all().unwrap();
        assert!(!cb.is_empty());
        assert!(cb[0].column_by_name("majority_class").is_some());
    }

    #[test]
    fn modis_bowtie_sweeps_and_daily_composite() {
        // One MODIS-style granule with detector_rows = 2 where sweep 1 overlaps sweep 0.
        // Sweep 0 sits further off-nadir (view_zenith=40) and reports 10.0; sweep 1 is
        // near-nadir (view_zenith=5) and reports 50.0.
        let mut g0 = SwathGranule {
            granule_id: 0,
            along_track: 4,
            across_track: 2,
            lons: vec![
                -122.4, -122.4, -122.4, -122.4, -122.4, -122.4, -122.4, -122.4,
            ],
            lats: vec![37.75; 8],
            values: vec![10.0, 10.0, 10.0, 10.0, 50.0, 50.0, 50.0, 50.0],
            lon_bounds: None,
            lat_bounds: None,
            qa: None,
            qa_flags: None,
            times_ms: Some(vec![Some(1_700_000_000_000)]),
            view_zenith: Some(vec![40.0, 40.0, 40.0, 40.0, 5.0, 5.0, 5.0, 5.0]),
            detector_rows: Some(2),
        };

        let run = |rule| {
            let mut cfg = SwathConfig::new(GridKind::H3, vec![6]);
            cfg.footprint = FootprintMode::Center;
            cfg.overlap_rule = rule;
            let mut r = scan_swaths(vec![g0.clone()], cfg).unwrap();
            let b = r.collect_all().unwrap();
            f64_col(&b[0], "mean")[0]
        };
        assert_eq!(run(OverlapRule::Average), 30.0);
        assert_eq!(run(OverlapRule::First), 10.0);
        assert_eq!(run(OverlapRule::Cutline), 50.0);

        // Two polar orbits on separate UTC days evict Day 0 before Day 1 ends.
        let g_day0 = make_polar_orbit(0, 20, 4, 0);
        let g_day1 = make_polar_orbit(1, 20, 4, 1);
        g0.detector_rows = None;
        let mut dcfg = SwathConfig::new(GridKind::H3, vec![3]);
        dcfg.footprint = FootprintMode::Center;
        dcfg.block_scanlines = 4;
        dcfg.composite = CompositePeriod::Daily;
        let mut r = scan_swaths(vec![g_day0, g_day1], dcfg).unwrap();
        let batches = r.collect_all().unwrap();
        let rows: usize = batches.iter().map(|b| b.num_rows).sum();
        assert!(rows > 10);
        assert!(r.stats().peak_cells < rows);
    }

    #[test]
    fn direct_source_rejects_zero_block_size() {
        assert!(SwathScanlineSource::new(
            vec![make_polar_orbit(0, 3, 2, 0)],
            0,
            CompositePeriod::None,
            None
        )
        .is_err());
    }

    #[test]
    fn nonuniform_pixels_share_corners() {
        let mut g = make_polar_orbit(0, 3, 3, 0);
        g.lons = vec![0., 1., 4., 0.1, 1.1, 4.1, 0.3, 1.3, 4.3];
        g.lats = vec![0., 0., 0., 1., 1., 1., 3., 3., 3.];
        let corner =
            |r, c, k: usize| pixel_footprint_polygon(&g, r, c).unwrap().0[0].exterior().0[k];
        let shared = corner(0, 0, 2);
        for v in [corner(0, 1, 3), corner(1, 0, 1), corner(1, 1, 0)] {
            assert!((shared.x - v.x).abs() < 1e-10 && (shared.y - v.y).abs() < 1e-10);
        }
        assert!((shared.x - 0.55).abs() < 1e-10 && (shared.y - 0.5).abs() < 1e-10);
    }
}
