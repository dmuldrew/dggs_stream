//! Multi-Resolution DGGS to PMTiles v3 Tiling Engine
//!
//! Orchestrates the streaming aggregation of GeoTIFF rasters across multiple grid resolutions
//! and packages the resulting cell polygons directly into a single PMTiles v3 archive.

use crate::aggregator::output_policy::OutputPolicy;
use rayon::prelude::*;
use rustc_hash::FxBuildHasher;
use serde_json::json;
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::aggregator::accumulator::ContinuousAccumulator;
use crate::aggregator::categorical::CategoricalAccumulator;
use crate::aggregator::multi_horizon::{
    MultiCategoricalHorizonStreamer, MultiCategoricalRecord, MultiContinuousRecord,
    MultiResolutionConfig, MultiScanHorizonStreamer, RecordStreamer,
};
use crate::pmtiles::gap_tiles::{BaseTiles, GapTiles};
use crate::pmtiles::mvt::{
    FeatureProperties, MercatorPoint, MvtFeature, PropertyFilter, PROP_CAT_CELL_HEX,
    PROP_CAT_CELL_INDEX, PROP_CAT_COUNT, PROP_CAT_DISTINCT_CLASSES, PROP_CAT_ENTROPY,
    PROP_CAT_MAJORITY, PROP_CAT_MAJORITY_FRACTION, PROP_CAT_RESOLUTION, PROP_CELL_HEX,
    PROP_CELL_INDEX, PROP_COUNT, PROP_MAX, PROP_MEAN, PROP_MIN, PROP_RESOLUTION, PROP_STDDEV,
    PROP_SUM,
};
use crate::pmtiles::overview::Overview;
use crate::pmtiles::pyramid::{zoom_band_extent, zoom_bands_for_grid_resolutions};
use crate::pmtiles::writer::PmtilesWriter;
use crate::raster::geotiff::GeoTiffStreamReader;

// Re-export tile pyramid coordinate math and zoom calculations from pyramid module
pub use crate::pmtiles::pyramid::{
    cell_boundary_mercator, cell_boundary_mercator_for, cell_tile_range, cell_tile_range_mercator,
    for_each_cell_tile_mercator, grid_res_for_zoom, grid_res_to_zoom, h3_res_for_zoom,
    h3_res_to_zoom, lon_lat_to_tile_xy, max_cell_radius_deg, max_h3_cell_radius_deg,
    mercator_to_tile_xy, tile_xy_to_bbox, zoom_to_h3_res, zooms_for_grid_res, zooms_for_h3_res,
    Wgs84BoundsAccumulator,
};

// Re-export feature definitions, metadata, accumulator, and export summaries from features module
pub use crate::pmtiles::features::{
    build_default_h3_pmtiles_fields, build_pmtiles_metadata, CellFeature, PmtilesExportSummary,
    ResolutionAccumulatorStats, TilePyramidAccumulator,
};

/// Intermediate prepared tile operation generated across Rayon worker threads
struct PreparedTileOp {
    tile_key: (u8, u32, u32),
    feature: MvtFeature,
    is_parent: bool,
}

/// Precomputed cell ready for thread-safe insertion into tile buckets
struct PreparedHex<K: TileKind> {
    cell_u64: u64,
    resolution: u8,
    summary: K::Summary,
    accumulator: K::Acc,
    ops: Vec<PreparedTileOp>,
    /// Where the cell is stored for the zooms between its resolution and the next finer one.
    gap: (BaseTiles, FeatureProperties),
}

/// Batch of records transferred from the background scanline producer thread
struct StreamBatch<R> {
    records: Vec<R>,
    lat_horizon: f64,
}

/// Archive-level metadata that differs between the two pipelines.
struct ArchiveDescription {
    name: &'static str,
    description: String,
    fields_json: serde_json::Value,
    extras: serde_json::Map<String, serde_json::Value>,
}

/// What differs between the continuous and categorical PMTiles pipelines.
trait TileKind: Sync {
    type Record: Send + 'static;
    type Acc: crate::aggregator::multi_horizon::spill::SpillAccumulator + Send;
    /// Per-cell values computed once on a worker and reused for the feature
    /// properties and the run statistics.
    type Summary: Send;
    type Stats: Default;
    fn parts(record: Self::Record) -> (u8, u64, Self::Acc); // (resolution, cell_id, accumulator)
    fn summarize(&self, acc: &Self::Acc) -> Self::Summary;
    fn properties(
        &self,
        cell_id: u64,
        resolution: u8,
        acc: &Self::Acc,
        summary: &Self::Summary,
    ) -> FeatureProperties;
    fn record(stats: &mut Self::Stats, resolution: u8, acc: &Self::Acc, summary: &Self::Summary);
    /// Name, description, `fields` JSON and extra metadata (including
    /// `resolution_stats`) of the archive.
    fn describe(
        &self,
        stats: Self::Stats,
        filter: &PropertyFilter,
        bands: &ZoomBands,
    ) -> ArchiveDescription;
}

struct ContinuousTiles {
    needs_stddev: bool,
    policy: OutputPolicy,
}

impl TileKind for ContinuousTiles {
    type Record = MultiContinuousRecord;
    type Acc = ContinuousAccumulator;
    type Summary = f64; // stddev
    type Stats = HashMap<u8, ResolutionAccumulatorStats, FxBuildHasher>;

    fn parts(record: Self::Record) -> (u8, u64, Self::Acc) {
        (record.resolution, record.cell_id, record.accumulator)
    }

    fn summarize(&self, acc: &Self::Acc) -> Self::Summary {
        if self.needs_stddev {
            acc.stddev()
        } else {
            0.0
        }
    }

    fn properties(
        &self,
        cell_id: u64,
        resolution: u8,
        acc: &Self::Acc,
        summary: &Self::Summary,
    ) -> FeatureProperties {
        // MVT properties have no NULL: a statistic without a value is NaN.
        let stats = self.policy.continuous(acc);
        FeatureProperties::Continuous {
            cell_id,
            resolution,
            mean: stats.mean.unwrap_or(f64::NAN),
            sum: stats.sum,
            stddev: self.policy.round(*summary),
            count: stats.count,
            min: stats.min.unwrap_or(f64::NAN),
            max: stats.max.unwrap_or(f64::NAN),
        }
    }

    fn record(stats: &mut Self::Stats, resolution: u8, acc: &Self::Acc, _summary: &Self::Summary) {
        stats.entry(resolution).or_default().record(acc);
    }

    fn describe(
        &self,
        stats: Self::Stats,
        filter: &PropertyFilter,
        bands: &ZoomBands,
    ) -> ArchiveDescription {
        let grid = filter.grid;
        let mut sorted_res: Vec<u8> = stats.keys().copied().collect();
        sorted_res.sort_unstable();

        let mut res_stats_json = serde_json::Map::new();
        for res in sorted_res {
            if let Some(st) = stats.get(&res) {
                let zooms = bands.served(res);
                res_stats_json.insert(res.to_string(), st.to_json(&zooms));
            }
        }

        let index_col = grid.index_column_name();
        let hex_col = grid.hex_column_name();
        let fields_json = if filter.is_custom {
            let mut m = serde_json::Map::new();
            if filter.has_continuous(PROP_CELL_INDEX) {
                m.insert(index_col.to_string(), json!("Number"));
            }
            if filter.has_continuous(PROP_CELL_HEX) {
                m.insert(hex_col.to_string(), json!("String"));
            }
            if filter.has_continuous(PROP_RESOLUTION) {
                m.insert("resolution".to_string(), json!("Number"));
            }
            if filter.has_continuous(PROP_MEAN) {
                m.insert("mean".to_string(), json!("Number"));
            }
            if filter.has_continuous(PROP_SUM) {
                m.insert("sum".to_string(), json!("Number"));
            }
            if filter.has_continuous(PROP_STDDEV) {
                m.insert("stddev".to_string(), json!("Number"));
            }
            if filter.has_continuous(PROP_COUNT) {
                m.insert("count".to_string(), json!("Number"));
            }
            if filter.has_continuous(PROP_MIN) {
                m.insert("min".to_string(), json!("Number"));
            }
            if filter.has_continuous(PROP_MAX) {
                m.insert("max".to_string(), json!("Number"));
            }
            serde_json::Value::Object(m)
        } else {
            let mut m = serde_json::Map::new();
            m.insert(index_col.to_string(), json!("Number"));
            m.insert(hex_col.to_string(), json!("String"));
            m.insert("resolution".to_string(), json!("Number"));
            m.insert("mean".to_string(), json!("Number"));
            m.insert("sum".to_string(), json!("Number"));
            m.insert("stddev".to_string(), json!("Number"));
            m.insert("count".to_string(), json!("Number"));
            m.insert("min".to_string(), json!("Number"));
            m.insert("max".to_string(), json!("Number"));
            serde_json::Value::Object(m)
        };

        let mut extras = serde_json::Map::new();
        extras.insert("resolution_stats".to_string(), json!(res_stats_json));
        ArchiveDescription {
            name: "dggs_stream_pmtiles",
            description: format!(
                "Multi-resolution {grid} vector tile pyramid generated by dggs_stream"
            ),
            fields_json,
            extras,
        }
    }
}

struct CategoricalSummary {
    majority: i64,
    majority_fraction: f64,
    entropy: f64,
    distinct_classes: usize,
    pixel_count: f64,
}

#[derive(Default)]
struct CategoricalTileStats {
    cell_counts: HashMap<u8, usize, FxBuildHasher>,
    /// Cells with at least one valid sample, which the averages describe.
    valid_cell_counts: HashMap<u8, usize, FxBuildHasher>,
    purity_sums: HashMap<u8, f64, FxBuildHasher>,
    class_counts: HashMap<u8, HashMap<i64, f64, FxBuildHasher>, FxBuildHasher>,
    entropy_sums: HashMap<u8, f64, FxBuildHasher>,
    distinct_sums: HashMap<u8, f64, FxBuildHasher>,
    pixel_sums: HashMap<u8, f64, FxBuildHasher>,
}

struct CategoricalTiles {
    needs_entropy: bool,
    policy: OutputPolicy,
}

impl TileKind for CategoricalTiles {
    type Record = MultiCategoricalRecord;
    type Acc = CategoricalAccumulator;
    type Summary = CategoricalSummary;
    type Stats = CategoricalTileStats;

    fn parts(record: Self::Record) -> (u8, u64, Self::Acc) {
        (record.resolution, record.cell_id, record.accumulator)
    }

    fn summarize(&self, acc: &Self::Acc) -> Self::Summary {
        let (majority, _maj_count, majority_fraction) = acc.majority();
        CategoricalSummary {
            // A cell without samples carries the NoData class (0 without one).
            majority: if acc.total_count > 0.0 {
                majority
            } else {
                self.policy.nodata_class().unwrap_or(0)
            },
            majority_fraction: self.policy.round(majority_fraction),
            entropy: if self.needs_entropy {
                self.policy.round(acc.shannon_entropy())
            } else {
                0.0
            },
            distinct_classes: acc.unique_classes(),
            pixel_count: acc.total_count,
        }
    }

    fn properties(
        &self,
        cell_id: u64,
        resolution: u8,
        _acc: &Self::Acc,
        summary: &Self::Summary,
    ) -> FeatureProperties {
        FeatureProperties::Categorical {
            cell_id,
            resolution,
            majority: summary.majority,
            majority_fraction: summary.majority_fraction,
            distinct_classes: summary.distinct_classes as u32,
            entropy: summary.entropy,
            count: summary.pixel_count,
        }
    }

    fn record(stats: &mut Self::Stats, resolution: u8, acc: &Self::Acc, summary: &Self::Summary) {
        *stats.cell_counts.entry(resolution).or_insert(0) += 1;
        // An all-NoData cell (`nodata_policy = emit`) has no classes to describe.
        if summary.pixel_count <= 0.0 {
            return;
        }
        *stats.valid_cell_counts.entry(resolution).or_insert(0) += 1;
        *stats.purity_sums.entry(resolution).or_insert(0.0) += summary.majority_fraction;
        *stats.entropy_sums.entry(resolution).or_insert(0.0) += summary.entropy;
        *stats.distinct_sums.entry(resolution).or_insert(0.0) += summary.distinct_classes as f64;
        *stats.pixel_sums.entry(resolution).or_insert(0.0) += summary.pixel_count;
        let class_map = stats
            .class_counts
            .entry(resolution)
            .or_insert_with(|| HashMap::with_hasher(FxBuildHasher));
        acc.for_each_class(|cls, cnt| {
            *class_map.entry(cls).or_insert(0.0) += cnt;
        });
    }

    fn describe(
        &self,
        stats: Self::Stats,
        filter: &PropertyFilter,
        bands: &ZoomBands,
    ) -> ArchiveDescription {
        let grid = filter.grid;
        let mut sorted_res: Vec<u8> = stats.cell_counts.keys().copied().collect();
        sorted_res.sort_unstable();

        let mut res_stats_json = serde_json::Map::new();
        for res in sorted_res {
            let zooms = bands.served(res);
            let cell_count = stats.cell_counts.get(&res).copied().unwrap_or(0);
            let purity_sum = stats.purity_sums.get(&res).copied().unwrap_or(0.0);
            let entropy_sum = stats.entropy_sums.get(&res).copied().unwrap_or(0.0);
            let distinct_sum = stats.distinct_sums.get(&res).copied().unwrap_or(0.0);
            let pixel_sum = stats.pixel_sums.get(&res).copied().unwrap_or(0.0);

            let valid_cells = stats.valid_cell_counts.get(&res).copied().unwrap_or(0);
            let average = |sum: f64| sum / valid_cells.max(1) as f64;

            let mut class_freq_json = serde_json::Map::new();
            if let Some(cmap) = stats.class_counts.get(&res) {
                let mut sorted_classes: Vec<(i64, f64)> =
                    cmap.iter().map(|(&cls, &cnt)| (cls, cnt)).collect();
                sorted_classes.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
                for (cls, cnt) in sorted_classes.into_iter().take(256) {
                    // Whole pixel counts stay integers; overlay weights are fractions.
                    let weight = if cnt.fract() == 0.0 {
                        json!(cnt as u64)
                    } else {
                        json!(cnt)
                    };
                    class_freq_json.insert(cls.to_string(), weight);
                }
            }

            let mut stat_entry = json!({
                "zooms": zooms,
                "cell_count": cell_count,
                "avg_purity": average(purity_sum),
                "entropy": { "avg": average(entropy_sum) },
                "distinct_classes": { "avg": average(distinct_sum) },
                "count": { "avg": average(pixel_sum) },
                "class_frequencies": class_freq_json
            });
            if valid_cells < cell_count {
                stat_entry["valid_cell_count"] = json!(valid_cells);
            }
            res_stats_json.insert(res.to_string(), stat_entry);
        }

        let index_col = grid.index_column_name();
        let hex_col = grid.hex_column_name();
        let fields_json = if filter.is_custom {
            let mut m = serde_json::Map::new();
            if filter.has_categorical(PROP_CAT_CELL_INDEX) {
                m.insert(index_col.to_string(), json!("Number"));
            }
            if filter.has_categorical(PROP_CAT_CELL_HEX) {
                m.insert(hex_col.to_string(), json!("String"));
            }
            if filter.has_categorical(PROP_CAT_RESOLUTION) {
                m.insert("resolution".to_string(), json!("Number"));
            }
            if filter.has_categorical(PROP_CAT_MAJORITY) {
                m.insert("majority".to_string(), json!("Number"));
            }
            if filter.has_categorical(PROP_CAT_MAJORITY_FRACTION) {
                m.insert("majority_fraction".to_string(), json!("Number"));
            }
            if filter.has_categorical(PROP_CAT_DISTINCT_CLASSES) {
                m.insert("distinct_classes".to_string(), json!("Number"));
            }
            if filter.has_categorical(PROP_CAT_ENTROPY) {
                m.insert("entropy".to_string(), json!("Number"));
            }
            if filter.has_categorical(PROP_CAT_COUNT) {
                m.insert("count".to_string(), json!("Number"));
            }
            serde_json::Value::Object(m)
        } else {
            let mut m = serde_json::Map::new();
            m.insert(index_col.to_string(), json!("Number"));
            m.insert(hex_col.to_string(), json!("String"));
            m.insert("resolution".to_string(), json!("Number"));
            m.insert("majority".to_string(), json!("Number"));
            m.insert("majority_fraction".to_string(), json!("Number"));
            m.insert("distinct_classes".to_string(), json!("Number"));
            m.insert("entropy".to_string(), json!("Number"));
            m.insert("count".to_string(), json!("Number"));
            serde_json::Value::Object(m)
        };

        let mut extras = serde_json::Map::new();
        extras.insert("format".to_string(), json!("pbf"));
        extras.insert("type".to_string(), json!("overlay"));
        extras.insert("dataset_type".to_string(), json!("categorical"));
        extras.insert("resolution_stats".to_string(), json!(res_stats_json));
        ArchiveDescription {
            name: "dggs_stream_categorical_pmtiles",
            description: format!(
                "Multi-resolution {grid} categorical vector tile pyramid generated by dggs_stream"
            ),
            fields_json,
            extras,
        }
    }
}

/// RAII channel wrapper ensuring the background producer thread is unconditionally joined upon scope exit.
struct ProducerChannel<R, T> {
    rx: Option<std::sync::mpsc::Receiver<R>>,
    handle: Option<std::thread::JoinHandle<T>>,
}

impl<R, T> ProducerChannel<R, T> {
    fn new(rx: std::sync::mpsc::Receiver<R>, handle: std::thread::JoinHandle<T>) -> Self {
        Self {
            rx: Some(rx),
            handle: Some(handle),
        }
    }

    fn recv(&self) -> Result<R, std::sync::mpsc::RecvError> {
        self.rx.as_ref().unwrap().recv()
    }

    fn join_producer(&mut self) -> std::thread::Result<T> {
        self.rx.take();
        self.handle.take().expect("producer already joined").join()
    }
}

impl<R, T> Drop for ProducerChannel<R, T> {
    fn drop(&mut self) {
        self.rx.take();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// The tiler releases tiles by the stream's latitude horizon alone, so the streams it
/// builds keep global north-to-south order. Under column bands that horizon stays near
/// the raster's north edge until the last band, and every finished tile stays buffered.
fn latitude_ordered(config: MultiResolutionConfig) -> MultiResolutionConfig {
    MultiResolutionConfig {
        column_band_eviction: false,
        ..config
    }
}

/// Midpoint of `[min_lon, min_lat, max_lon, max_lat]` bounds, which may wrap
/// the antimeridian (`min_lon > max_lon`).
fn bbox_center([min_lon, min_lat, max_lon, max_lat]: [f64; 4]) -> (f64, f64) {
    let lon = if min_lon <= max_lon {
        (min_lon + max_lon) / 2.0
    } else {
        let span = (180.0 - min_lon) + (max_lon + 180.0);
        crate::crs::transformer::wrap_lon(min_lon + span * 0.5)
    };
    (lon, (min_lat + max_lat) / 2.0)
}

/// The zooms that each requested resolution fills. They leave no zoom empty between
/// resolutions (see [`zoom_bands_for_grid_resolutions`]), and the coarsest resolution's
/// extend to zoom 0.
struct ZoomBands {
    grid: crate::grid::GridKind,
    bands: Vec<Option<(u8, u8)>>,
}

impl ZoomBands {
    fn new(grid: crate::grid::GridKind, resolutions: &[u8]) -> Self {
        let mask = resolutions.iter().fold(0u32, |mask, &r| mask | (1 << r));
        let mut bands = zoom_bands_for_grid_resolutions(grid, mask);
        let mut coarser: Option<usize> = None;
        for res in 0..bands.len() {
            let Some((start, end)) = bands[res] else {
                continue;
            };
            let Some(previous) = coarser else {
                bands[res] = Some((0, end));
                coarser = Some(res);
                continue;
            };
            // Tiles hold no cells finer than their zoom is meant for (levels past the last
            // zoom), so a coarser resolution keeps those zooms.
            let own_start = (start..=end).find(|&z| usize::from(grid_res_for_zoom(grid, z)) >= res);
            let kept_until = own_start.map_or(end, |z| z.saturating_sub(1));
            if let Some((_, previous_end)) = &mut bands[previous] {
                *previous_end = (*previous_end).max(kept_until);
            }
            bands[res] = own_start.map(|z| (z, end));
            if own_start.is_some() {
                coarser = Some(res);
            }
        }
        Self { grid, bands }
    }

    fn zooms(&self, res: u8) -> std::ops::RangeInclusive<u8> {
        let (start, end) = self
            .bands
            .get(usize::from(res))
            .copied()
            .flatten()
            .unwrap_or((1, 0));
        start..=end
    }

    /// The zooms whose tiles hold `res` cells themselves. Those of the coarsest resolution's
    /// band whose optimal resolution is coarser than `res` hold its aggregated parents
    /// instead (see `Overview`), so they are left out.
    fn served(&self, res: u8) -> Vec<u8> {
        self.zooms(res)
            .filter(|&z| grid_res_for_zoom(self.grid, z) >= res)
            .collect()
    }
}

/// PMTiles tiling assumes every record is at a requested resolution: zooms and
/// the tile eviction margin are derived from those resolutions. A compacted
/// parent record is one level coarser and about 2.65 times wider, so it would
/// exceed the margin and appear only at coarser zooms, leaving holes at the
/// requested resolutions.
fn reject_compaction<S: RecordStreamer>(
    streamer: &S,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if streamer.compacts_children() {
        return Err(
            "PMTiles output does not support child-to-parent compaction; disable \
                    compact_children for tiling"
                .into(),
        );
    }
    Ok(())
}

/// High-level builder to convert indexed cells and GeoTIFF raster aggregations directly to PMTiles v3
pub struct PmtilesTiler;

impl PmtilesTiler {
    /// Export cells of the selected grid to a PMTiles v3 archive. Invalid IDs are counted and dropped.
    ///
    /// Features may arrive in any order. Memory stays near
    /// [`DEFAULT_EXPORT_MEMORY_BUDGET`](crate::pmtiles::DEFAULT_EXPORT_MEMORY_BUDGET):
    /// larger inputs are sorted externally through temporary files (see
    /// [`ExternalFeatureExport`](crate::pmtiles::ExternalFeatureExport), which
    /// also allows a custom budget, spill directory or output writer).
    pub fn export_features<P: AsRef<Path>, I: IntoIterator<Item = CellFeature>>(
        grid: crate::grid::GridKind,
        features: I,
        output_path: P,
    ) -> Result<PmtilesExportSummary, Box<dyn std::error::Error + Send + Sync>> {
        let mut exporter = crate::pmtiles::ExternalFeatureExport::new(
            crate::pmtiles::DEFAULT_EXPORT_MEMORY_BUDGET,
            None,
        )
        .with_grid(grid);
        for feature in features {
            exporter.push(feature)?;
        }
        Ok(exporter.finish(output_path)?)
    }
    /// Stream continuous raster data from GeoTIFF across target resolutions and write PMTiles v3 archive
    pub fn generate_from_continuous_streamer<S, P: AsRef<Path>>(
        streamer: S,
        output_path: P,
    ) -> Result<usize, Box<dyn std::error::Error + Send + Sync>>
    where
        S: RecordStreamer<Record = MultiContinuousRecord> + Send + 'static,
    {
        Self::generate_from_continuous_streamer_with_properties(streamer, output_path, None)
    }

    /// Stream continuous raster data from GeoTIFF across target resolutions and write PMTiles v3 archive with selective property filtering
    pub fn generate_from_continuous_streamer_with_properties<S, P: AsRef<Path>>(
        streamer: S,
        output_path: P,
        properties: Option<&str>,
    ) -> Result<usize, Box<dyn std::error::Error + Send + Sync>>
    where
        S: RecordStreamer<Record = MultiContinuousRecord> + Send + 'static,
    {
        let property_filter = PropertyFilter::for_raster(properties, false)?;
        let kind = ContinuousTiles {
            needs_stddev: property_filter.needs_stddev(),
            policy: streamer.output_policy(),
        };
        Self::generate_tiles(streamer, output_path, property_filter, kind)
    }

    /// Stream categorical raster data from GeoTIFF across target resolutions and write PMTiles v3 archive
    pub fn generate_from_categorical_streamer<S, P: AsRef<Path>>(
        streamer: S,
        output_path: P,
    ) -> Result<usize, Box<dyn std::error::Error + Send + Sync>>
    where
        S: RecordStreamer<Record = MultiCategoricalRecord> + Send + 'static,
    {
        Self::generate_from_categorical_streamer_with_properties(streamer, output_path, None)
    }

    /// Stream categorical raster data from GeoTIFF across target resolutions and write PMTiles v3 archive with selective property filtering
    pub fn generate_from_categorical_streamer_with_properties<S, P: AsRef<Path>>(
        streamer: S,
        output_path: P,
        properties: Option<&str>,
    ) -> Result<usize, Box<dyn std::error::Error + Send + Sync>>
    where
        S: RecordStreamer<Record = MultiCategoricalRecord> + Send + 'static,
    {
        let property_filter = PropertyFilter::for_raster(properties, true)?;
        let kind = CategoricalTiles {
            needs_entropy: property_filter.needs_entropy(),
            policy: streamer.output_policy(),
        };
        Self::generate_tiles(streamer, output_path, property_filter, kind)
    }

    fn generate_tiles<S, K, P: AsRef<Path>>(
        mut streamer: S,
        output_path: P,
        property_filter: PropertyFilter,
        kind: K,
    ) -> Result<usize, Box<dyn std::error::Error + Send + Sync>>
    where
        S: RecordStreamer<Record = K::Record> + Send + 'static,
        K: TileKind,
    {
        reject_compaction(&streamer)?;
        let grid = streamer.grid();
        let property_filter = property_filter.with_grid(grid);

        let resolutions = streamer.resolution_u8s().to_vec();
        let min_res = resolutions.iter().copied().min().unwrap_or(0);
        let bands = ZoomBands::new(grid, &resolutions);
        let (mut min_zoom, mut max_zoom) = zoom_band_extent(&bands.bands).unwrap_or((255, 0));

        // Records arrive only at the requested resolutions; reject_compaction
        // rules out coarser parent records that would exceed this margin.
        let max_cell_radius = resolutions
            .iter()
            .map(|&r| max_cell_radius_deg(grid, r))
            .fold(0.0f64, f64::max);
        let safety_margin = 2.5 * max_cell_radius;

        let mut accumulator =
            TilePyramidAccumulator::new(safety_margin).with_filter(property_filter.clone());

        let mut total_cells = 0usize;
        // The requested-resolution cells: the data's extent, which sets the
        // header center and the `data_bounds` metadata.
        let mut data_bounds = Wgs84BoundsAccumulator::new();

        let mut stats = K::Stats::default();
        // Cells whose per-zoom tile range exceeded the enumeration cap
        // (polar-cap cells at fine zooms); surfaced in the archive metadata.
        let capped_cells = AtomicUsize::new(0);
        let min_res_zooms: Vec<u8> = bands.zooms(min_res).collect();
        let mut coarse_res_list: Vec<u8> = min_res_zooms
            .iter()
            .map(|&z| grid_res_for_zoom(grid, z))
            .filter(|&r| r < min_res)
            .collect();
        coarse_res_list.sort_unstable();
        coarse_res_list.dedup();
        let mut coarse_parents = Overview::<K::Acc>::new(grid, &coarse_res_list);

        // Zooms between two resolutions: their tiles are built once the scan is done.
        let mut gap_tiles = GapTiles::new(grid, &bands.bands, None);

        let mut writer = PmtilesWriter::new(
            min_zoom,
            max_zoom,
            [-180.0, -90.0, 180.0, 90.0],
            String::new(),
        )?;

        // Building and writing tiles is this exporter's serialization time.
        let mut clock = crate::run_profile::SerializeClock::start(streamer.run_profile());
        let (tx, rx) = std::sync::mpsc::sync_channel::<StreamBatch<K::Record>>(4);
        let producer_handle = std::thread::spawn(move || -> crate::error::Result<()> {
            loop {
                let mut records = Vec::with_capacity(8192);
                streamer.drain_completed_into(8192, |_i, record| {
                    records.push(record);
                })?;
                if records.is_empty() {
                    break;
                }
                let lat_horizon = streamer.current_lat_horizon();
                if tx
                    .send(StreamBatch {
                        records,
                        lat_horizon,
                    })
                    .is_err()
                {
                    break;
                }
            }
            Ok(())
        });
        let mut producer_channel = ProducerChannel::new(rx, producer_handle);

        while let Ok(batch) = clock.wait(|| producer_channel.recv()) {
            clock.rows(batch.records.len());
            let prepared_batch: Vec<PreparedHex<K>> = batch
                .records
                .into_par_iter()
                .filter_map(|record| {
                    let (resolution, cell_id, accumulator) = K::parts(record);
                    let summary = kind.summarize(&accumulator);

                    let (c_lat, c_lon) = grid.center_lat_lng(cell_id)?;
                    let center_merc = MercatorPoint::from_lat_lng(c_lat, c_lon);
                    let (v_merc, v_count) = cell_boundary_mercator_for(grid, cell_id)?;
                    let vertices_merc = &v_merc[..v_count];

                    let properties = kind.properties(cell_id, resolution, &accumulator, &summary);

                    let mut ops = Vec::new();

                    let own_zooms = gap_tiles.own_zooms(resolution);
                    for zoom in own_zooms.into_iter().flat_map(|(lo, hi)| lo..=hi) {
                        let optimal_res = grid_res_for_zoom(grid, zoom);
                        if optimal_res < resolution {
                            // Coarse overview parents are aggregated across all
                            // contributing children using bounded spill buffers.
                            continue;
                        }

                        if for_each_cell_tile_mercator(
                            center_merc,
                            vertices_merc,
                            zoom,
                            |tx, ty| {
                                let feature = MvtFeature::from_mercator(
                                    cell_id,
                                    vertices_merc,
                                    zoom,
                                    tx,
                                    ty,
                                    4096,
                                    properties.clone(),
                                );
                                ops.push(PreparedTileOp {
                                    tile_key: (zoom, tx, ty),
                                    feature,
                                    is_parent: false,
                                });
                            },
                        ) == 0
                        {
                            capped_cells.fetch_add(1, Ordering::Relaxed);
                        }
                    }

                    let base_tiles = gap_tiles.base_tiles(resolution, center_merc, vertices_merc);
                    capped_cells.fetch_add(base_tiles.capped, Ordering::Relaxed);

                    Some(PreparedHex {
                        cell_u64: cell_id,
                        resolution,
                        summary,
                        accumulator,
                        ops,
                        gap: (base_tiles, properties),
                    })
                })
                .collect();

            for hex in prepared_batch {
                K::record(&mut stats, hex.resolution, &hex.accumulator, &hex.summary);

                if hex.resolution == min_res {
                    coarse_parents.push(hex.cell_u64, &hex.accumulator)?;
                }

                data_bounds.record_cell_for(grid, hex.cell_u64);

                for op in hex.ops {
                    accumulator.add_op(op.tile_key, op.feature, op.is_parent);
                }

                let (base_tiles, properties) = hex.gap;
                gap_tiles.push(hex.cell_u64, base_tiles, properties)?;

                total_cells += 1;
            }

            accumulator.evict_and_write_tiles(batch.lat_horizon, &mut writer)?;
        }

        match producer_channel.join_producer() {
            Ok(result) => result?,
            Err(e) => return Err(format!("Producer thread panicked: {:?}", e).into()),
        }

        // The header bounds also cover the coarse overview parents, which can
        // be far larger than the data: map clients skip tiles outside them, so
        // narrower bounds would clip the parents at low zooms.
        let mut header_bounds = data_bounds;
        let overview_capped = coarse_parents.write(
            &min_res_zooms,
            &property_filter,
            &mut writer,
            &mut header_bounds,
            |id, res, acc| {
                let s = kind.summarize(acc);
                kind.properties(id, res, acc, &s)
            },
        )?;
        capped_cells.fetch_add(overview_capped, Ordering::Relaxed);

        accumulator.flush_all(&mut writer)?;
        gap_tiles.write(Some(&property_filter), &mut writer)?;

        if total_cells == 0 {
            min_zoom = 0;
            max_zoom = 0;
        }
        let bbox = header_bounds.finish([-180.0, -90.0, 180.0, 90.0]);
        let data_bbox = (data_bounds.count > 0).then(|| data_bounds.finish(bbox));

        // Build vector layer JSON metadata for MapLibre / Web Vector Clients
        let desc = kind.describe(stats, &property_filter, &bands);
        let metadata = build_pmtiles_metadata(
            desc.name,
            &desc.description,
            min_zoom,
            max_zoom,
            crate::pmtiles::CELL_LAYER_ID,
            &format!("Aggregated {grid} grid cells"),
            desc.fields_json,
            Some({
                let mut extras = desc.extras;
                extras.insert("grid".into(), json!(grid.as_str()));
                if let Some(b) = data_bbox {
                    extras.insert(crate::pmtiles::DATA_BOUNDS.to_string(), json!(b));
                }
                let skipped = capped_cells.load(Ordering::Relaxed);
                if skipped > 0 {
                    extras.insert(
                        crate::pmtiles::CELLS_OVER_TILE_CAP.to_string(),
                        json!(skipped),
                    );
                }
                extras
            }),
        );

        writer.set_metadata(bbox, metadata.to_string());
        if let Some(b) = data_bbox {
            let (lon, lat) = bbox_center(b);
            writer.set_center(lon, lat);
            // Open on the requested cells, not the coarser overview parents.
            if let Some(&zoom) = bands.served(min_res).first() {
                writer.set_center_zoom(zoom);
            }
        }

        writer.finish(output_path)?;
        Ok(total_cells)
    }

    /// Convenience helper to run categorical GeoTIFF or multi-file mosaic pipeline to PMTiles v3
    pub fn process_categorical_source_to_pmtiles<P1: AsRef<Path>, P2: AsRef<Path>>(
        source: P1,
        pmtiles_path: P2,
        config: MultiResolutionConfig,
    ) -> Result<usize, Box<dyn std::error::Error + Send + Sync>> {
        let config = latitude_ordered(config);
        let source_str = source.as_ref().to_string_lossy();
        let resolved_paths = crate::raster::mosaic::resolve_raster_sources_with(
            &source_str,
            config.remote_source_factory.as_ref(),
        )?;
        crate::raster::mosaic::check_vrt_bands(&source_str, &config.input_bands())?;
        let props = config.properties.clone();

        if resolved_paths.len() == 1
            && !crate::io::http_range::is_remote_url(resolved_paths[0].to_str().unwrap_or(""))
        {
            let reader = GeoTiffStreamReader::open(&resolved_paths[0])?;
            let streamer = MultiCategoricalHorizonStreamer::new(reader, &config)?;
            Self::generate_from_categorical_streamer_with_properties(
                streamer,
                pmtiles_path,
                props.as_deref(),
            )
        } else {
            let mosaic = std::sync::Arc::new(
                crate::raster::mosaic::MosaicReader::open_with_remote_source_factory(
                    &resolved_paths,
                    config.bbox,
                    config.custom_crs.as_deref(),
                    config.overlap_rule,
                    config.remote_source_factory.as_ref(),
                )?,
            );
            let streamer = MultiCategoricalHorizonStreamer::new_mosaic(mosaic, &config)?;
            Self::generate_from_categorical_streamer_with_properties(
                streamer,
                pmtiles_path,
                props.as_deref(),
            )
        }
    }

    /// Convenience helper to run categorical GeoTIFF-to-PMTiles pipeline in single-pass streaming mode
    pub fn process_categorical_geotiff_to_pmtiles<P1: AsRef<Path>, P2: AsRef<Path>>(
        tiff_path: P1,
        pmtiles_path: P2,
        config: MultiResolutionConfig,
    ) -> Result<usize, Box<dyn std::error::Error + Send + Sync>> {
        Self::process_categorical_source_to_pmtiles(tiff_path, pmtiles_path, config)
    }

    /// Convenience helper to run continuous GeoTIFF or multi-file mosaic pipeline to PMTiles v3
    pub fn process_raster_source_to_pmtiles<P1: AsRef<Path>, P2: AsRef<Path>>(
        source: P1,
        pmtiles_path: P2,
        config: MultiResolutionConfig,
    ) -> Result<usize, Box<dyn std::error::Error + Send + Sync>> {
        let config = latitude_ordered(config);
        let source_str = source.as_ref().to_string_lossy();
        let resolved_paths = crate::raster::mosaic::resolve_raster_sources_with(
            &source_str,
            config.remote_source_factory.as_ref(),
        )?;
        crate::raster::mosaic::check_vrt_bands(&source_str, &config.input_bands())?;
        let props = config.properties.clone();

        if resolved_paths.len() == 1
            && !crate::io::http_range::is_remote_url(resolved_paths[0].to_str().unwrap_or(""))
        {
            let reader = GeoTiffStreamReader::open(&resolved_paths[0])?;
            let streamer = MultiScanHorizonStreamer::new(reader, &config)?;
            Self::generate_from_continuous_streamer_with_properties(
                streamer,
                pmtiles_path,
                props.as_deref(),
            )
        } else {
            let mosaic = std::sync::Arc::new(
                crate::raster::mosaic::MosaicReader::open_with_remote_source_factory(
                    &resolved_paths,
                    config.bbox,
                    config.custom_crs.as_deref(),
                    config.overlap_rule,
                    config.remote_source_factory.as_ref(),
                )?,
            );
            let streamer = MultiScanHorizonStreamer::new_mosaic(mosaic, &config)?;
            Self::generate_from_continuous_streamer_with_properties(
                streamer,
                pmtiles_path,
                props.as_deref(),
            )
        }
    }

    /// Convenience helper to run continuous GeoTIFF-to-PMTiles pipeline in single-pass streaming mode
    pub fn process_geotiff_to_pmtiles<P1: AsRef<Path>, P2: AsRef<Path>>(
        tiff_path: P1,
        pmtiles_path: P2,
        config: MultiResolutionConfig,
    ) -> Result<usize, Box<dyn std::error::Error + Send + Sync>> {
        Self::process_raster_source_to_pmtiles(tiff_path, pmtiles_path, config)
    }
    /// Convert any cell-indexed Parquet file directly into a PMTiles v3 archive with streaming horizon eviction
    #[inline]
    pub fn process_parquet_to_pmtiles<P1: AsRef<Path>, P2: AsRef<Path>>(
        parquet_path: P1,
        pmtiles_path: P2,
        cell_column_name: Option<&str>,
    ) -> Result<PmtilesExportSummary, Box<dyn std::error::Error + Send + Sync>> {
        crate::transcode::process_parquet_to_pmtiles(parquet_path, pmtiles_path, cell_column_name)
    }

    /// [`Self::process_parquet_to_pmtiles`] with the cells' grid given rather than taken
    /// from the cell column's name.
    #[inline]
    pub fn process_parquet_to_pmtiles_for<P1: AsRef<Path>, P2: AsRef<Path>>(
        parquet_path: P1,
        pmtiles_path: P2,
        cell_column_name: Option<&str>,
        grid: Option<crate::grid::GridKind>,
    ) -> Result<PmtilesExportSummary, Box<dyn std::error::Error + Send + Sync>> {
        crate::transcode::process_parquet_to_pmtiles_for(
            parquet_path,
            pmtiles_path,
            cell_column_name,
            grid,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raster_exports_turn_off_column_band_eviction() {
        let config = MultiResolutionConfig::single(7);
        assert!(config.column_band_eviction);
        assert!(!latitude_ordered(config).column_band_eviction);
    }
}
