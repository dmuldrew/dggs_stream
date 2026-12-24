//! Streaming COPC 1.0, LAZ, and LAS LiDAR point clouds onto DGGS cells.
//!
//! Reads Cloud-Optimized Point Cloud (`.copc.laz`) octree metadata via HTTP Range requests
//! (or local file reads), prunes voxels by bounding box and target point spacing / LOD depth,
//! sorts remaining voxels by certified WGS84 north latitude descending so
//! [`PointAggregator`](crate::points::PointAggregator) and [`CanopyAggregator`](crate::copc::CanopyAggregator) complete and evict finished cells
//! north-to-south while streaming. Plain `.las` and `.laz` files are supported via a
//! sequential fallback (`evicting = false`).
//!
//! Elevations (`z`) stay in the file's vertical datum without geoid transformation;
//! relative canopy height (`canopy_top - ground_mean`) cancels any constant vertical offset.

pub mod canopy;
pub mod decode;
pub mod header;
pub mod io;
pub mod source;

use std::path::PathBuf;

use serde::Serialize;

use crate::aggregator::multi_horizon::QuantileTarget;
use crate::columnar::{ColumnSchema, RecordBatch};
use crate::crs::CrsTransformer;
use crate::error::{DggsStreamError, Result};
use crate::grid::GridKind;
use crate::io::http_range::RemoteSourceFactory;
use crate::points::{PointAggregator, PointKind, PointsConfig};
use crate::raster::geotransform::GeoTransform;

pub use canopy::{canopy_output_schema, CanopyAggregator, CanopyConfig};
pub use decode::{CopcPointFilter, DecodedPoint, ReturnFilter};
pub use header::{CopcHierarchyNode, CopcInfo, LasCrsMetadata, LasHeader, ParsedLasMetadata};
pub use io::CopcByteSource;
pub use source::{
    depth_for_spacing, effective_max_depth, plan_copc_nodes, CopcAttribute, CopcChunkSource,
    PlannedCopcNode,
};

/// Metadata summary returned by [`inspect_copc`].
#[derive(Debug, Clone, Serialize)]
pub struct CopcInfoSummary {
    pub version: String,
    pub is_copc: bool,
    pub is_compressed: bool,
    pub point_format: u8,
    pub point_record_length: u16,
    pub point_count: u64,
    pub bounds_min: [f64; 3],
    pub bounds_max: [f64; 3],
    pub scale: [f64; 3],
    pub offset: [f64; 3],
    pub octree_center: Option<[f64; 3]>,
    pub octree_halfsize: Option<f64>,
    pub root_spacing: Option<f64>,
    pub hierarchy_nodes: usize,
    pub max_depth: i32,
    pub epsg: Option<u32>,
    pub proj_str: Option<String>,
    pub vertical_crs: Option<String>,
    pub bounds_certified: bool,
    pub wgs84_bounds: Option<[f64; 4]>,
    pub file_bytes: u64,
    pub header_bytes_read: u64,
    pub header_range_requests: u64,
}

/// What a [`scan_copc`] pass computes per DGGS cell.
#[derive(Debug, Clone, PartialEq)]
pub enum CopcScanMode {
    /// Stream one attribute (or constant density `1.0`) into [`PointAggregator`].
    Attribute(CopcAttribute),
    /// Single-pass bare-earth ground vs canopy-top surface & canopy height (`canopy_top - ground_mean`).
    CanopyHeight(CanopyConfig),
}

impl Default for CopcScanMode {
    fn default() -> Self {
        Self::Attribute(CopcAttribute::Z)
    }
}

/// Configuration for [`scan_copc`].
#[derive(Debug, Clone)]
pub struct CopcScanConfig {
    pub grid: GridKind,
    pub resolutions: Vec<u8>,
    pub mode: CopcScanMode,
    /// Only applies to [`CopcScanMode::Attribute`]: continuous stats or categorical class counts.
    pub kind: PointKind,
    /// Only applies to [`CopcScanMode::Attribute`] with [`PointKind::Continuous`].
    pub quantiles: Vec<QuantileTarget>,
    pub min_count: Option<f64>,
    /// Emit mergeable partial states (`CopcScanMode::Attribute` only).
    pub partial: bool,
    pub filter: CopcPointFilter,
    pub crs: Option<String>,
    /// Optional `[west, south, east, north]` WGS84 bounding box filter.
    pub bbox: Option<[f64; 4]>,
    /// Optional maximum octree depth (`0` = root node only).
    pub max_depth: Option<i32>,
    /// Target nominal point spacing (source CRS linear units); chooses coarsest COPC depth
    /// whose spacing is `<= target_spacing`.
    pub target_spacing: Option<f64>,
    pub aggregation_budget_bytes: Option<usize>,
    pub spill_directory: Option<PathBuf>,
    pub columns: Option<Vec<String>>,
}

impl CopcScanConfig {
    pub fn new(grid: GridKind, resolutions: Vec<u8>) -> Self {
        Self {
            grid,
            resolutions,
            mode: CopcScanMode::default(),
            kind: PointKind::Continuous,
            quantiles: Vec::new(),
            min_count: None,
            partial: false,
            filter: CopcPointFilter::default(),
            crs: None,
            bbox: None,
            max_depth: None,
            target_spacing: None,
            aggregation_budget_bytes: None,
            spill_directory: None,
            columns: None,
        }
    }
}

/// Telemetry counters reported by [`CopcBatchReader::stats`].
#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct CopcScanStats {
    pub nodes_planned: usize,
    pub nodes_read: u64,
    pub points_decoded: u64,
    pub points_used: u64,
    pub skipped_points: u64,
    pub transform_failures: u64,
    pub peak_cells: usize,
    pub spill_runs: u64,
    pub bytes_read: u64,
    pub range_requests: u64,
    pub evicting: bool,
}

/// Inspect a LAS/LAZ/COPC file or URL without reading point payloads.
pub fn inspect_copc(
    path: &str,
    crs_override: Option<&str>,
    remote_factory: Option<&RemoteSourceFactory>,
) -> Result<CopcInfoSummary> {
    let mut byte_source = CopcByteSource::open(path, remote_factory)?;
    inspect_copc_source(&mut byte_source, crs_override, remote_factory)
}

/// [`inspect_copc`] over an already-opened [`CopcByteSource`].
pub fn inspect_copc_source(
    byte_source: &mut CopcByteSource,
    crs_override: Option<&str>,
    remote_factory: Option<&RemoteSourceFactory>,
) -> Result<CopcInfoSummary> {
    let meta = ParsedLasMetadata::read(byte_source)?;
    let transformer = meta.build_transformer(crs_override, remote_factory).ok();
    let bounds_certified = transformer.as_ref().is_some_and(|t| t.bounds_certified());
    let wgs84_bounds = transformer.as_ref().map(|t| {
        let [min_x, min_y, _] = meta.header.min;
        let [max_x, max_y, _] = meta.header.max;
        let dx = (max_x - min_x).max(1e-9);
        let dy = (max_y - min_y).max(1e-9);
        let gt = GeoTransform::from_gdal_array([min_x, dx, 0.0, max_y, 0.0, -dy]);
        if bounds_certified {
            t.transform_rect_bounds(&gt, 0.0, 0.0, 1.0, 1.0)
        } else {
            [-180.0, -90.0, 180.0, 90.0]
        }
    });

    let max_depth = meta.hierarchy.iter().map(|n| n.level).max().unwrap_or(0);
    Ok(CopcInfoSummary {
        version: format!(
            "{}.{}",
            meta.header.version_major, meta.header.version_minor
        ),
        is_copc: meta.copc_info.is_some(),
        is_compressed: meta.header.is_compressed,
        point_format: meta.header.point_format,
        point_record_length: meta.header.point_record_length,
        point_count: meta.header.point_count,
        bounds_min: meta.header.min,
        bounds_max: meta.header.max,
        scale: meta.header.scale,
        offset: meta.header.offset,
        octree_center: meta.copc_info.map(|c| c.center),
        octree_halfsize: meta.copc_info.map(|c| c.halfsize),
        root_spacing: meta.copc_info.map(|c| c.spacing),
        hierarchy_nodes: meta.hierarchy.len(),
        max_depth,
        epsg: meta.crs.epsg,
        proj_str: meta.crs.proj_str.clone(),
        vertical_crs: meta.crs.vertical_crs.clone(),
        bounds_certified,
        wgs84_bounds,
        file_bytes: byte_source.len(),
        header_bytes_read: byte_source.bytes_read(),
        header_range_requests: byte_source.range_requests(),
    })
}

enum ReaderEngine {
    Attribute(Box<PointAggregator>),
    Canopy(Box<CanopyAggregator>),
}

/// Streaming cell-batch reader produced by [`scan_copc`].
pub struct CopcBatchReader {
    source: CopcChunkSource,
    engine: ReaderEngine,
    projection: Option<Vec<usize>>,
    schema: ColumnSchema,
}

impl CopcBatchReader {
    /// Schema of every yielded [`RecordBatch`].
    pub fn schema(&self) -> &ColumnSchema {
        &self.schema
    }

    /// Pull the next completed cell batch (`Ok(None)` when exhausted).
    pub fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        let proj = self.projection.as_deref();
        match &mut self.engine {
            ReaderEngine::Attribute(agg) => agg.next_output(&mut self.source, proj),
            ReaderEngine::Canopy(agg) => agg.next_output(&mut self.source, proj),
        }
    }

    /// Collect remaining batches into a single list.
    pub fn collect_all(&mut self) -> Result<Vec<RecordBatch>> {
        let mut out = Vec::new();
        while let Some(batch) = self.next_batch()? {
            if batch.num_rows > 0 || out.is_empty() {
                out.push(batch);
            }
        }
        Ok(out)
    }

    /// Snapshot current telemetry counters.
    pub fn stats(&self) -> CopcScanStats {
        let (skipped_points, peak_cells, spill_runs) = match &self.engine {
            ReaderEngine::Attribute(agg) => {
                (agg.skipped(), agg.peak_cell_count(), agg.spill_run_count())
            }
            ReaderEngine::Canopy(agg) => (0, agg.peak_cell_count(), agg.spill_run_count()),
        };
        CopcScanStats {
            nodes_planned: self.source.nodes_planned(),
            nodes_read: self.source.nodes_read(),
            points_decoded: self.source.points_decoded(),
            points_used: self.source.points_used(),
            skipped_points,
            transform_failures: self.source.transform_failures(),
            peak_cells,
            spill_runs,
            bytes_read: self.source.bytes_read(),
            range_requests: self.source.range_requests(),
            evicting: self.source.is_evicting(),
        }
    }
}

/// Open and stream a LAS/LAZ/COPC file or URL onto DGGS cells.
pub fn scan_copc(
    path: &str,
    config: CopcScanConfig,
    remote_factory: Option<&RemoteSourceFactory>,
) -> Result<CopcBatchReader> {
    let byte_source = CopcByteSource::open(path, remote_factory)?;
    scan_copc_source(byte_source, config, remote_factory)
}

/// [`scan_copc`] over an already-opened [`CopcByteSource`].
pub fn scan_copc_source(
    mut byte_source: CopcByteSource,
    config: CopcScanConfig,
    remote_factory: Option<&RemoteSourceFactory>,
) -> Result<CopcBatchReader> {
    let meta = ParsedLasMetadata::read_header(&mut byte_source)?;
    let transformer = meta.build_transformer(config.crs.as_deref(), remote_factory)?;
    scan_copc_with_transformer(meta, byte_source, transformer, config)
}

fn scan_copc_with_transformer(
    mut meta: ParsedLasMetadata,
    mut byte_source: CopcByteSource,
    transformer: CrsTransformer,
    config: CopcScanConfig,
) -> Result<CopcBatchReader> {
    if let Some([w, s, e, n]) = config.bbox {
        if ![w, s, e, n].iter().all(|v| v.is_finite()) || s > n {
            return Err(DggsStreamError::InvalidParameter(format!(
                "invalid bbox [{w}, {s}, {e}, {n}]"
            )));
        }
    }

    let (min_z, max_z) = (config.filter.min_z, config.filter.max_z);
    if min_z.is_some_and(|z| !z.is_finite())
        || max_z.is_some_and(|z| !z.is_finite())
        || matches!((min_z, max_z), (Some(lo), Some(hi)) if lo > hi)
    {
        return Err(DggsStreamError::InvalidParameter(
            "elevation bounds must be finite with min_z <= max_z".into(),
        ));
    }

    let cap = effective_max_depth(
        meta.copc_info.as_ref(),
        config.max_depth,
        config.target_spacing,
    )?;
    meta.load_hierarchy(&mut byte_source, cap, |xy| {
        config.bbox.is_none_or(|bbox| {
            source::voxel_intersects_bbox(&source::voxel_bounds(&transformer, xy), &bbox)
        })
    })?;

    match config.mode {
        CopcScanMode::Attribute(attribute) => {
            if config.kind == PointKind::Continuous && attribute == CopcAttribute::Classification {
                // Allowed: aggregates integer classes as continuous floats if requested, though categorical is typical.
            }
            let mut pcfg = PointsConfig::new(config.grid, config.resolutions);
            pcfg.kind = config.kind;
            pcfg.quantiles = config.quantiles;
            pcfg.min_count = config.min_count;
            pcfg.partial = config.partial;
            if let Some(budget) = config.aggregation_budget_bytes {
                pcfg.aggregation_budget_bytes = budget;
            }
            pcfg.spill_directory = config.spill_directory;

            let agg = PointAggregator::new(pcfg)?;
            let base_schema = agg.schema();
            let projection = resolve_projection(&base_schema, config.columns.as_deref())?;
            let schema = agg.output_schema(projection.as_deref())?;
            let source = CopcChunkSource::from_parsed(
                meta,
                byte_source,
                transformer,
                attribute,
                config.kind,
                config.filter,
                config.bbox,
                config.max_depth,
                config.target_spacing,
            )?;
            Ok(CopcBatchReader {
                source,
                engine: ReaderEngine::Attribute(Box::new(agg)),
                projection,
                schema,
            })
        }
        CopcScanMode::CanopyHeight(canopy_cfg) => {
            if config.partial {
                return Err(DggsStreamError::InvalidParameter(
                    "partial=True applies to attribute mode, not single-pass canopy mode".into(),
                ));
            }
            if !config.quantiles.is_empty() {
                return Err(DggsStreamError::InvalidParameter(
                    "use canopy_quantile for canopy mode instead of quantiles".into(),
                ));
            }
            if config.kind == PointKind::Categorical {
                return Err(DggsStreamError::InvalidParameter(
                    "canopy mode requires continuous elevation measurements".into(),
                ));
            }
            let agg = CanopyAggregator::new(
                config.grid,
                config.resolutions,
                canopy_cfg,
                config.min_count,
                config.aggregation_budget_bytes,
                config.spill_directory,
            )?;
            let base_schema = agg.schema();
            let projection = resolve_projection(&base_schema, config.columns.as_deref())?;
            let schema = agg.output_schema(projection.as_deref())?;
            let source = CopcChunkSource::from_parsed(
                meta,
                byte_source,
                transformer,
                CopcAttribute::Z,
                PointKind::Continuous,
                config.filter,
                config.bbox,
                config.max_depth,
                config.target_spacing,
            )?;
            Ok(CopcBatchReader {
                source,
                engine: ReaderEngine::Canopy(Box::new(agg)),
                projection,
                schema,
            })
        }
    }
}

fn resolve_projection(
    schema: &ColumnSchema,
    names: Option<&[String]>,
) -> Result<Option<Vec<usize>>> {
    let Some(cols) = names else {
        return Ok(None);
    };
    let available: Vec<&str> = schema.fields.iter().map(|f| f.name.as_str()).collect();
    let mut indices = Vec::with_capacity(cols.len());
    for name in cols {
        let idx = schema.index_of(name).ok_or_else(|| {
            DggsStreamError::InvalidParameter(format!(
                "unknown COPC output column '{name}'; available: {available:?}"
            ))
        })?;
        indices.push(idx);
    }
    Ok(Some(indices))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    use laz::las::Point6;
    use laz::record::{LayeredPointRecordCompressor, RecordCompressor};
    use laz::{LazItemRecordBuilder, LazVlr, LazVlrBuilder};

    use crate::aggregator::multi_horizon::MultiResolutionConfig;
    use crate::columnar::partitioned::{merge_partial_batches_for, PartialScanKind};
    use crate::columnar::ColumnArray;

    const SCALE: [f64; 3] = [0.001, 0.001, 0.001];
    const OFFSET: [f64; 3] = [500_000.0, 4_200_000.0, 0.0];

    #[derive(Clone)]
    struct TestPoint {
        x: f64,
        y: f64,
        z: f64,
        intensity: u16,
        ret: u8,
        nret: u8,
        class: u8,
        flags: u8,
    }

    fn encode_pdrf6(pt: &TestPoint) -> [u8; 30] {
        let mut rec = [0u8; 30];
        let ix = ((pt.x - OFFSET[0]) / SCALE[0]).round() as i32;
        let iy = ((pt.y - OFFSET[1]) / SCALE[1]).round() as i32;
        let iz = ((pt.z - OFFSET[2]) / SCALE[2]).round() as i32;
        rec[0..4].copy_from_slice(&ix.to_le_bytes());
        rec[4..8].copy_from_slice(&iy.to_le_bytes());
        rec[8..12].copy_from_slice(&iz.to_le_bytes());
        rec[12..14].copy_from_slice(&pt.intensity.to_le_bytes());
        rec[14] = (pt.ret & 0x0F) | ((pt.nret & 0x0F) << 4);
        rec[15] = pt.flags & 0x0F;
        rec[16] = pt.class;
        rec
    }

    fn encode_pdrf0(pt: &TestPoint) -> [u8; 20] {
        let mut rec = [0u8; 20];
        let ix = ((pt.x - OFFSET[0]) / SCALE[0]).round() as i32;
        let iy = ((pt.y - OFFSET[1]) / SCALE[1]).round() as i32;
        let iz = ((pt.z - OFFSET[2]) / SCALE[2]).round() as i32;
        rec[0..4].copy_from_slice(&ix.to_le_bytes());
        rec[4..8].copy_from_slice(&iy.to_le_bytes());
        rec[8..12].copy_from_slice(&iz.to_le_bytes());
        rec[12..14].copy_from_slice(&pt.intensity.to_le_bytes());
        rec[14] = (pt.ret & 0x07) | ((pt.nret & 0x07) << 3);
        rec[15] = (pt.class & 0x1F) | ((pt.flags & 0x07) << 5);
        rec
    }

    fn build_vlr(user_id: &str, record_id: u16, payload: &[u8]) -> Vec<u8> {
        let mut out = vec![0u8; 54 + payload.len()];
        let uid = user_id.as_bytes();
        out[2..2 + uid.len().min(16)].copy_from_slice(&uid[..uid.len().min(16)]);
        out[18..20].copy_from_slice(&record_id.to_le_bytes());
        out[20..22].copy_from_slice(&(payload.len() as u16).to_le_bytes());
        out[54..].copy_from_slice(payload);
        out
    }

    struct CopcNodeInput<'a> {
        level: i32,
        x: i32,
        y: i32,
        z: i32,
        points: &'a [TestPoint],
    }

    fn compress_copc_chunk(points: &[TestPoint], vlr: &LazVlr) -> Vec<u8> {
        let mut comp = LayeredPointRecordCompressor::new(Vec::new());
        comp.set_fields_from(vlr.items()).unwrap();
        for pt in points {
            let rec = encode_pdrf6(pt);
            comp.compress_next(&rec).unwrap();
        }
        comp.done().unwrap();
        comp.into_inner()
    }

    const UTM10_COMPD_WKT: &str = concat!(
        "COMPD_CS[\"WGS 84 / UTM zone 10N + NAVD88 height\",",
        "PROJCS[\"WGS 84 / UTM zone 10N\",",
        "GEOGCS[\"WGS 84\",DATUM[\"WGS_1984\",SPHEROID[\"WGS 84\",6378137,298.257223563],AUTHORITY[\"EPSG\",\"6326\"]],",
        "PRIMEM[\"Greenwich\",0],UNIT[\"degree\",0.0174532925199433],AUTHORITY[\"EPSG\",\"4326\"]],",
        "PROJECTION[\"Transverse_Mercator\"],",
        "PARAMETER[\"latitude_of_origin\",0],PARAMETER[\"central_meridian\",-123],",
        "PARAMETER[\"scale_factor\",0.9996],PARAMETER[\"false_easting\",500000],PARAMETER[\"false_northing\",0],",
        "UNIT[\"metre\",1],AUTHORITY[\"EPSG\",\"32610\"]],",
        "VERT_CS[\"NAVD88 height\",VERT_DATUM[\"North American Vertical Datum 1988\",2005],UNIT[\"metre\",1],AUTHORITY[\"EPSG\",\"5703\"]]]"
    );

    fn build_test_copc(nodes: &[CopcNodeInput<'_>], use_subpage: bool, wkt: &str) -> Vec<u8> {
        let items = LazItemRecordBuilder::default_version_of::<Point6>(0);
        let laz_vlr = LazVlrBuilder::new(items).build();
        let mut laz_payload = Vec::new();
        laz_vlr.write_to(&mut laz_payload).unwrap();

        let all_pts: Vec<&TestPoint> = nodes.iter().flat_map(|n| n.points.iter()).collect();
        let (mut min_x, mut min_y, mut min_z) = (f64::INFINITY, f64::INFINITY, f64::INFINITY);
        let (mut max_x, mut max_y, mut max_z) =
            (f64::NEG_INFINITY, f64::NEG_INFINITY, f64::NEG_INFINITY);
        for pt in &all_pts {
            min_x = min_x.min(pt.x);
            min_y = min_y.min(pt.y);
            min_z = min_z.min(pt.z);
            max_x = max_x.max(pt.x);
            max_y = max_y.max(pt.y);
            max_z = max_z.max(pt.z);
        }

        let center: [f64; 3] = [505_000.0, 4_250_000.0, 50.0];
        let halfsize: f64 = 50_000.0;
        let root_spacing: f64 = 1_000.0;

        let mut wkt_payload = wkt.as_bytes().to_vec();
        wkt_payload.push(0);

        let copc_placeholder = vec![0u8; 160];
        let vlr0 = build_vlr("copc", 1, &copc_placeholder);
        let vlr1 = build_vlr(LazVlr::USER_ID, LazVlr::RECORD_ID, &laz_payload);
        let vlr2 = build_vlr("LASF_Projection", 2112, &wkt_payload);

        let header_size = 375usize;
        let offset_to_points = header_size + vlr0.len() + vlr1.len() + vlr2.len();

        let mut file = vec![0u8; offset_to_points];
        file[0..4].copy_from_slice(b"LASF");
        file[24] = 1;
        file[25] = 4;
        file[94..96].copy_from_slice(&(header_size as u16).to_le_bytes());
        file[96..100].copy_from_slice(&(offset_to_points as u32).to_le_bytes());
        file[100..104].copy_from_slice(&3u32.to_le_bytes());
        file[104] = 6 | 0x80; // PDRF 6 + LAZ bit
        file[105..107].copy_from_slice(&30u16.to_le_bytes());
        file[131..139].copy_from_slice(&SCALE[0].to_le_bytes());
        file[139..147].copy_from_slice(&SCALE[1].to_le_bytes());
        file[147..155].copy_from_slice(&SCALE[2].to_le_bytes());
        file[155..163].copy_from_slice(&OFFSET[0].to_le_bytes());
        file[163..171].copy_from_slice(&OFFSET[1].to_le_bytes());
        file[171..179].copy_from_slice(&OFFSET[2].to_le_bytes());
        file[179..187].copy_from_slice(&max_x.to_le_bytes());
        file[187..195].copy_from_slice(&min_x.to_le_bytes());
        file[195..203].copy_from_slice(&max_y.to_le_bytes());
        file[203..211].copy_from_slice(&min_y.to_le_bytes());
        file[211..219].copy_from_slice(&max_z.to_le_bytes());
        file[219..227].copy_from_slice(&min_z.to_le_bytes());
        file[247..255].copy_from_slice(&(all_pts.len() as u64).to_le_bytes());

        file[header_size..header_size + vlr0.len()].copy_from_slice(&vlr0);
        file[header_size + vlr0.len()..header_size + vlr0.len() + vlr1.len()]
            .copy_from_slice(&vlr1);
        file[header_size + vlr0.len() + vlr1.len()..offset_to_points].copy_from_slice(&vlr2);

        // Compress chunks right after VLRs.
        let mut node_meta = Vec::new();
        for node in nodes {
            let chunk = compress_copc_chunk(node.points, &laz_vlr);
            let off = file.len() as u64;
            file.extend_from_slice(&chunk);
            node_meta.push((
                node.level,
                node.x,
                node.y,
                node.z,
                off,
                chunk.len() as i32,
                node.points.len() as i32,
            ));
        }

        let encode_entry = |(lvl, x, y, z, off, sz, cnt): (i32, i32, i32, i32, u64, i32, i32)| {
            let mut e = [0u8; 32];
            e[0..4].copy_from_slice(&lvl.to_le_bytes());
            e[4..8].copy_from_slice(&x.to_le_bytes());
            e[8..12].copy_from_slice(&y.to_le_bytes());
            e[12..16].copy_from_slice(&z.to_le_bytes());
            e[16..24].copy_from_slice(&off.to_le_bytes());
            e[24..28].copy_from_slice(&sz.to_le_bytes());
            e[28..32].copy_from_slice(&cnt.to_le_bytes());
            e
        };

        let (root_hier_offset, root_hier_size) = if use_subpage && node_meta.len() > 1 {
            let child = node_meta.pop().unwrap();
            let sub_off = file.len() as u64;
            file.extend_from_slice(&encode_entry(child));
            let root_off = file.len() as u64;
            let mut root_bytes = Vec::new();
            for entry in node_meta {
                root_bytes.extend_from_slice(&encode_entry(entry));
            }
            root_bytes.extend_from_slice(&encode_entry((
                child.0, child.1, child.2, child.3, sub_off, 32, -1,
            )));
            file.extend_from_slice(&root_bytes);
            (root_off, root_bytes.len() as u64)
        } else {
            let root_off = file.len() as u64;
            let mut root_bytes = Vec::new();
            for &m in &node_meta {
                root_bytes.extend_from_slice(&encode_entry(m));
            }
            file.extend_from_slice(&root_bytes);
            (root_off, root_bytes.len() as u64)
        };

        // Backfill CopcInfo payload inside VLR 0 (starts at header_size + 54).
        let ci = header_size + 54;
        file[ci..ci + 8].copy_from_slice(&center[0].to_le_bytes());
        file[ci + 8..ci + 16].copy_from_slice(&center[1].to_le_bytes());
        file[ci + 16..ci + 24].copy_from_slice(&center[2].to_le_bytes());
        file[ci + 24..ci + 32].copy_from_slice(&halfsize.to_le_bytes());
        file[ci + 32..ci + 40].copy_from_slice(&root_spacing.to_le_bytes());
        file[ci + 40..ci + 48].copy_from_slice(&root_hier_offset.to_le_bytes());
        file[ci + 48..ci + 56].copy_from_slice(&root_hier_size.to_le_bytes());

        file
    }

    fn build_plain_las_or_laz(
        points: &[TestPoint],
        compressed: bool,
        with_geokeys: bool,
    ) -> Vec<u8> {
        let mut vlrs = Vec::new();
        if with_geokeys {
            // GeoKeyDirectoryTag (34735): GTModelType=1 (Projected), ProjectedCSType=32610
            let keys: [u16; 12] = [1, 1, 0, 2, 1024, 0, 1, 1, 3072, 0, 1, 32610];
            let payload: Vec<u8> = keys.iter().flat_map(|k| k.to_le_bytes()).collect();
            vlrs.push(build_vlr("LASF_Projection", 34735, &payload));
        }

        let laz_vlr = if compressed {
            let items = LazItemRecordBuilder::default_version_of::<laz::las::Point0>(0);
            let vlr = LazVlrBuilder::new(items).with_variable_chunk_size().build();
            let mut buf = Vec::new();
            vlr.write_to(&mut buf).unwrap();
            vlrs.push(build_vlr(LazVlr::USER_ID, LazVlr::RECORD_ID, &buf));
            Some(vlr)
        } else {
            None
        };

        let (mut min_x, mut min_y, mut min_z) = (f64::INFINITY, f64::INFINITY, f64::INFINITY);
        let (mut max_x, mut max_y, mut max_z) =
            (f64::NEG_INFINITY, f64::NEG_INFINITY, f64::NEG_INFINITY);
        for pt in points {
            min_x = min_x.min(pt.x);
            min_y = min_y.min(pt.y);
            min_z = min_z.min(pt.z);
            max_x = max_x.max(pt.x);
            max_y = max_y.max(pt.y);
            max_z = max_z.max(pt.z);
        }

        let header_size = 227usize;
        let vlr_bytes: Vec<u8> = vlrs.iter().flat_map(|v| v.iter().copied()).collect();
        let offset_to_points = header_size + vlr_bytes.len();
        let mut file = vec![0u8; offset_to_points];
        file[0..4].copy_from_slice(b"LASF");
        file[24] = 1;
        file[25] = 2;
        file[94..96].copy_from_slice(&(header_size as u16).to_le_bytes());
        file[96..100].copy_from_slice(&(offset_to_points as u32).to_le_bytes());
        file[100..104].copy_from_slice(&(vlrs.len() as u32).to_le_bytes());
        file[104] = if compressed { 0x80 } else { 0 };
        file[105..107].copy_from_slice(&20u16.to_le_bytes());
        file[107..111].copy_from_slice(&(points.len() as u32).to_le_bytes());
        file[131..139].copy_from_slice(&SCALE[0].to_le_bytes());
        file[139..147].copy_from_slice(&SCALE[1].to_le_bytes());
        file[147..155].copy_from_slice(&SCALE[2].to_le_bytes());
        file[155..163].copy_from_slice(&OFFSET[0].to_le_bytes());
        file[163..171].copy_from_slice(&OFFSET[1].to_le_bytes());
        file[171..179].copy_from_slice(&OFFSET[2].to_le_bytes());
        file[179..187].copy_from_slice(&max_x.to_le_bytes());
        file[187..195].copy_from_slice(&min_x.to_le_bytes());
        file[195..203].copy_from_slice(&max_y.to_le_bytes());
        file[203..211].copy_from_slice(&min_y.to_le_bytes());
        file[211..219].copy_from_slice(&max_z.to_le_bytes());
        file[219..227].copy_from_slice(&min_z.to_le_bytes());
        file[header_size..offset_to_points].copy_from_slice(&vlr_bytes);

        if let Some(vlr) = laz_vlr {
            // Compress in place so the table pointer includes the header and VLRs.
            let mut cursor = Cursor::new(file);
            cursor.set_position(offset_to_points as u64);
            let mut laz_comp = laz::LasZipCompressor::new(cursor, vlr).unwrap();
            for (i, pt) in points.iter().enumerate() {
                if i == 1 {
                    laz_comp.finish_current_chunk().unwrap();
                }
                laz_comp.compress_one(&encode_pdrf0(pt)).unwrap();
            }
            laz_comp.done().unwrap();
            file = laz_comp.into_inner().into_inner();
        } else {
            for pt in points {
                file.extend_from_slice(&encode_pdrf0(pt));
            }
        }
        file
    }

    fn sample_forest_nodes() -> Vec<CopcNodeInput<'static>> {
        // UTM zone 10N centered at x=505_000, y=4_210_000..4_290_000 (~38 deg N).
        // Nodes sorted by level/tile intentionally out of north-to-south order in hierarchy.
        static NODE0_PTS: [TestPoint; 4] = [
            TestPoint {
                x: 505_000.0,
                y: 4_250_000.0,
                z: 100.0,
                intensity: 200,
                ret: 1,
                nret: 1,
                class: 2,
                flags: 0,
            },
            TestPoint {
                x: 505_005.0,
                y: 4_250_005.0,
                z: 120.0,
                intensity: 400,
                ret: 1,
                nret: 2,
                class: 5,
                flags: 0,
            },
            TestPoint {
                x: 505_005.0,
                y: 4_250_005.0,
                z: 101.0,
                intensity: 150,
                ret: 2,
                nret: 2,
                class: 2,
                flags: 0,
            },
            // Withheld + noise points (should be filtered/ignored)
            TestPoint {
                x: 505_005.0,
                y: 4_250_005.0,
                z: 999.0,
                intensity: 999,
                ret: 1,
                nret: 1,
                class: 5,
                flags: 0b0100,
            },
        ];
        // Southern voxel (y=4_210_000..4_225_000) placed BEFORE northern voxel in hierarchy!
        static SOUTH_PTS: [TestPoint; 3] = [
            TestPoint {
                x: 505_000.0,
                y: 4_215_000.0,
                z: 50.0,
                intensity: 180,
                ret: 1,
                nret: 1,
                class: 2,
                flags: 0,
            },
            TestPoint {
                x: 505_001.0,
                y: 4_215_001.0,
                z: 65.0,
                intensity: 300,
                ret: 1,
                nret: 2,
                class: 4,
                flags: 0,
            },
            TestPoint {
                x: 505_001.0,
                y: 4_215_001.0,
                z: 250.0,
                intensity: 100,
                ret: 1,
                nret: 1,
                class: 7,
                flags: 0,
            },
        ];
        // Northernmost voxel (y=4_275_000..4_290_000) at depth 2.
        static NORTH_PTS: [TestPoint; 4] = [
            TestPoint {
                x: 505_000.0,
                y: 4_285_000.0,
                z: 200.0,
                intensity: 210,
                ret: 1,
                nret: 1,
                class: 2,
                flags: 0,
            },
            TestPoint {
                x: 505_002.0,
                y: 4_285_002.0,
                z: 230.0,
                intensity: 450,
                ret: 1,
                nret: 3,
                class: 5,
                flags: 0,
            },
            TestPoint {
                x: 505_002.0,
                y: 4_285_002.0,
                z: 215.0,
                intensity: 250,
                ret: 2,
                nret: 3,
                class: 4,
                flags: 0,
            },
            TestPoint {
                x: 505_002.0,
                y: 4_285_002.0,
                z: 200.0,
                intensity: 120,
                ret: 3,
                nret: 3,
                class: 2,
                flags: 0,
            },
        ];
        // Level 2 southern bare ground only (should have canopy_height = 0.0 when canopy_classes=None since ground is excluded or equal to ground_mean).
        static BARE_PTS: [TestPoint; 2] = [
            TestPoint {
                x: 515_000.0,
                y: 4_205_000.0,
                z: 10.0,
                intensity: 220,
                ret: 1,
                nret: 1,
                class: 2,
                flags: 0,
            },
            TestPoint {
                x: 515_002.0,
                y: 4_205_002.0,
                z: 10.0,
                intensity: 230,
                ret: 1,
                nret: 1,
                class: 2,
                flags: 0,
            },
        ];
        vec![
            CopcNodeInput {
                level: 0,
                x: 0,
                y: 0,
                z: 0,
                points: &NODE0_PTS,
            },
            CopcNodeInput {
                level: 2,
                x: 2,
                y: 0,
                z: 0,
                points: &SOUTH_PTS,
            },
            CopcNodeInput {
                level: 2,
                x: 2,
                y: 3,
                z: 0,
                points: &NORTH_PTS,
            },
            CopcNodeInput {
                level: 2,
                x: 2,
                y: 0,
                z: 0,
                points: &BARE_PTS,
            },
        ]
    }

    #[test]
    fn copc_inspect_subpage_crs_and_vertical() {
        let bytes = build_test_copc(&sample_forest_nodes(), true, UTM10_COMPD_WKT);
        let mut src = CopcByteSource::from_bytes(bytes);
        let info = inspect_copc_source(&mut src, None, None).unwrap();
        assert!(info.is_copc);
        assert!(info.is_compressed);
        assert_eq!(info.epsg, Some(32610));
        assert_eq!(info.vertical_crs.as_deref(), Some("NAVD88 height"));
        assert!(info.bounds_certified);
        assert_eq!(info.hierarchy_nodes, 4);
        assert_eq!(info.max_depth, 2);
        assert_eq!(info.point_count, 13);
        assert!(info.header_bytes_read < info.file_bytes);
    }

    #[test]
    fn copc_early_eviction_and_canopy_height() {
        // Use level 1/2 nodes disjoint in latitude so root doesn't span entire file.
        static P_N: [TestPoint; 3] = [
            TestPoint {
                x: 505_000.0,
                y: 4_290_000.0,
                z: 200.0,
                intensity: 200,
                ret: 1,
                nret: 2,
                class: 2,
                flags: 0,
            },
            TestPoint {
                x: 505_002.0,
                y: 4_290_002.0,
                z: 225.0,
                intensity: 400,
                ret: 1,
                nret: 2,
                class: 5,
                flags: 0,
            },
            TestPoint {
                x: 505_002.0,
                y: 4_290_002.0,
                z: 202.0,
                intensity: 150,
                ret: 2,
                nret: 2,
                class: 2,
                flags: 0,
            },
        ];
        static P_M: [TestPoint; 2] = [
            TestPoint {
                x: 505_000.0,
                y: 4_250_000.0,
                z: 100.0,
                intensity: 200,
                ret: 1,
                nret: 1,
                class: 2,
                flags: 0,
            },
            TestPoint {
                x: 505_002.0,
                y: 4_250_002.0,
                z: 112.0,
                intensity: 350,
                ret: 1,
                nret: 1,
                class: 4,
                flags: 0,
            },
        ];
        static P_S: [TestPoint; 2] = [
            TestPoint {
                x: 505_000.0,
                y: 4_210_000.0,
                z: 50.0,
                intensity: 200,
                ret: 1,
                nret: 1,
                class: 2,
                flags: 0,
            },
            TestPoint {
                x: 505_002.0,
                y: 4_210_002.0,
                z: 50.0,
                intensity: 200,
                ret: 1,
                nret: 1,
                class: 2,
                flags: 0,
            },
        ];
        let nodes = vec![
            CopcNodeInput {
                level: 3,
                x: 4,
                y: 7,
                z: 0,
                points: &P_N,
            },
            CopcNodeInput {
                level: 3,
                x: 4,
                y: 4,
                z: 0,
                points: &P_M,
            },
            CopcNodeInput {
                level: 3,
                x: 4,
                y: 0,
                z: 0,
                points: &P_S,
            },
        ];
        let bytes = build_test_copc(&nodes, false, UTM10_COMPD_WKT);

        let mut cfg = CopcScanConfig::new(GridKind::H3, vec![7]);
        cfg.mode = CopcScanMode::CanopyHeight(CanopyConfig {
            ground_classes: vec![2],
            canopy_classes: None,
            canopy_quantile: Some(0.95),
        });
        let mut reader = scan_copc_source(CopcByteSource::from_bytes(bytes), cfg, None).unwrap();
        let batches = reader.collect_all().unwrap();
        let stats = reader.stats();
        assert!(stats.evicting);
        let total_rows: usize = batches.iter().map(|b| b.num_rows).sum();
        assert_eq!(total_rows, 3);
        assert!(
            stats.peak_cells < total_rows,
            "expected early eviction peak_cells ({}) < total_rows ({total_rows})",
            stats.peak_cells
        );

        let mut heights = Vec::new();
        for batch in &batches {
            if let ColumnArray::Float64 { values, validity } =
                batch.column_by_name("canopy_height").unwrap()
            {
                for (i, v) in values.iter().enumerate() {
                    if validity.as_ref().is_none_or(|val| val[i]) {
                        heights.push(*v);
                    }
                }
            }
        }
        heights.sort_by(|a, b| a.total_cmp(b));
        assert_eq!(heights.len(), 3);
        assert!((heights[0] - 0.0).abs() < 1e-6);
        assert!((heights[1] - 12.0).abs() < 1.0);
        assert!((heights[2] - 24.0).abs() < 1.0);
    }

    #[test]
    fn copc_lod_and_bbox_pruning_skip_bytes() {
        let bytes = build_test_copc(&sample_forest_nodes(), false, UTM10_COMPD_WKT);
        let file_len = bytes.len() as u64;

        // target_spacing = 1000.0 selects depth 0 only (1 node instead of 4).
        let mut cfg = CopcScanConfig::new(GridKind::H3, vec![6]);
        cfg.target_spacing = Some(1000.0);
        let mut reader =
            scan_copc_source(CopcByteSource::from_bytes(bytes.clone()), cfg, None).unwrap();
        let _ = reader.collect_all().unwrap();
        let stats = reader.stats();
        assert_eq!(stats.nodes_planned, 1);
        assert_eq!(stats.nodes_read, 1);
        assert!(stats.bytes_read < file_len);

        // bbox restricting strictly to northern cluster skips southern/middle nodes.
        let (lon_n, lat_n) = CrsTransformer::from_epsg_code(32610)
            .unwrap()
            .transform_point(505_000.0, 4_285_000.0)
            .unwrap();
        let mut bcfg = CopcScanConfig::new(GridKind::H3, vec![6]);
        bcfg.bbox = Some([lon_n - 0.02, lat_n - 0.02, lon_n + 0.02, lat_n + 0.02]);
        let mut breader = scan_copc_source(CopcByteSource::from_bytes(bytes), bcfg, None).unwrap();
        let batches = breader.collect_all().unwrap();
        let bstats = breader.stats();
        assert!(bstats.nodes_read < 4);
        assert!(batches.iter().map(|b| b.num_rows).sum::<usize>() >= 1);
    }

    #[test]
    fn dateline_pruning_agrees_with_point_filter() {
        use crate::aggregator::multi_horizon::coordinates::is_point_in_bbox;
        let node = CopcHierarchyNode {
            level: 0,
            x: 0,
            y: 0,
            z: 0,
            offset: 0,
            byte_size: 1,
            point_count: 2,
            bounds_xy: [179.5, 10., 180., 11.],
        };
        for bbox in [
            [-180., 10., -179., 11.],
            [-180., 12., -179., 13.],
            [-179., 10., -178., 11.],
            [179., 10., 180., 11.],
        ] {
            let expected = [179.5, 180.]
                .iter()
                .any(|&lon| is_point_in_bbox(lon, 10.5, Some(bbox)));
            let (planned, _) =
                plan_copc_nodes(&[node], &CrsTransformer::Wgs84Identity, Some(bbox), None);
            assert_eq!(!planned.is_empty(), expected, "{bbox:?}");
        }
    }

    #[test]
    fn canopy_percentiles_translate_with_elevation() {
        let scan = |base: f64| {
            let mut pts = vec![sample_forest_nodes()[0].points[0].clone(); 101];
            for pt in &mut pts {
                pt.class = 5;
                pt.z = base + 10.;
            }
            pts[0].class = 2;
            pts[0].z = base;
            pts[100].z = base + 20.;
            let bytes = build_plain_las_or_laz(&pts, false, true);
            let mut cfg = CopcScanConfig::new(GridKind::H3, vec![7]);
            cfg.mode = CopcScanMode::CanopyHeight(CanopyConfig {
                canopy_quantile: Some(0.95),
                canopy_classes: Some(vec![5]),
                ..Default::default()
            });
            let mut reader =
                scan_copc_source(CopcByteSource::from_bytes(bytes), cfg, None).unwrap();
            let batch = reader.next_batch().unwrap().unwrap();
            let value = |name| match batch.column_by_name(name).unwrap() {
                ColumnArray::Float64 { values, .. } => values[0],
                _ => panic!("expected float column"),
            };
            let height = value("canopy_height");
            assert!((height - 10.).abs() < 0.21);
            assert_eq!(value("ground_min"), base);
            assert_eq!(value("ground_mean"), base);
            assert_eq!(value("canopy_max"), base + 20.);
            assert_eq!(value("canopy_mean"), base + 10.1);
            assert_eq!(value("canopy_top"), base + height);
            height
        };
        assert_eq!(scan(0.), scan(2000.));
        assert_eq!(scan(0.), scan(-2000.));
    }

    #[test]
    fn canopy_height_is_null_without_both_ground_and_canopy() {
        // Three places 10 km apart, from north to south: ground only, canopy only, both.
        let point = |place: f64, class, z| TestPoint {
            y: 4_250_000.0 - 10_000.0 * place,
            class,
            z,
            ..sample_forest_nodes()[0].points[0].clone()
        };
        let points = [
            point(0.0, 2, 100.0),
            point(1.0, 5, 130.0),
            point(2.0, 2, 200.0),
            point(2.0, 5, 212.0),
        ];
        let bytes = build_plain_las_or_laz(&points, false, true);
        let mut cfg = CopcScanConfig::new(GridKind::H3, vec![9]);
        cfg.mode = CopcScanMode::CanopyHeight(CanopyConfig {
            canopy_classes: Some(vec![5]),
            ..Default::default()
        });
        let mut reader = scan_copc_source(CopcByteSource::from_bytes(bytes), cfg, None).unwrap();
        let mut rows = Vec::new();
        while let Some(batch) = reader.next_batch().unwrap() {
            let column = |name| match batch.column_by_name(name).unwrap() {
                ColumnArray::Float64 { values, validity } => (0..values.len())
                    .map(|i| {
                        let valid = validity.as_ref().is_none_or(|v| v[i]);
                        valid.then_some(values[i])
                    })
                    .collect::<Vec<_>>(),
                other => panic!("{name} is {other:?}"),
            };
            let (ground, top, height) = (
                column("ground_mean"),
                column("canopy_top"),
                column("canopy_height"),
            );
            rows.extend((0..height.len()).map(|i| (ground[i], top[i], height[i])));
        }
        rows.sort_by(|a, b| a.partial_cmp(b).unwrap());
        assert_eq!(
            rows,
            [
                (None, Some(130.0), None),
                (Some(100.0), None, None),
                (Some(200.0), Some(212.0), Some(12.0)),
            ]
        );
    }

    #[test]
    fn skips_unneeded_hierarchy_pages() {
        let nodes = sample_forest_nodes();
        let bytes = build_test_copc(&nodes[..2], true, UTM10_COMPD_WKT);
        let open = |cfg| {
            scan_copc_source(CopcByteSource::from_bytes(bytes.clone()), cfg, None)
                .unwrap()
                .stats()
        };
        let mut cfg = CopcScanConfig::new(GridKind::H3, vec![6]);
        let full = open(cfg.clone());
        assert_eq!(full.nodes_planned, 2);
        cfg.max_depth = Some(0);
        let shallow = open(cfg.clone());
        assert_eq!(shallow.nodes_planned, 1);
        assert_eq!(shallow.range_requests + 1, full.range_requests);
        cfg.max_depth = None;
        cfg.target_spacing = Some(1000.);
        assert_eq!(open(cfg.clone()).range_requests, shallow.range_requests);
        cfg.target_spacing = None;
        let (lon, lat) = CrsTransformer::from_epsg_code(32610)
            .unwrap()
            .transform_point(505_000., 4_285_000.)
            .unwrap();
        cfg.bbox = Some([lon - 0.02, lat - 0.02, lon + 0.02, lat + 0.02]);
        assert_eq!(open(cfg).range_requests, shallow.range_requests);
    }

    #[test]
    fn rejects_invalid_categorical_attributes() {
        for attr in [CopcAttribute::Z, CopcAttribute::Density] {
            let mut cfg = CopcScanConfig::new(GridKind::H3, vec![6]);
            cfg.kind = PointKind::Categorical;
            cfg.mode = CopcScanMode::Attribute(attr);
            let bytes = build_test_copc(&sample_forest_nodes(), false, UTM10_COMPD_WKT);
            assert!(
                matches!(scan_copc_source(CopcByteSource::from_bytes(bytes), cfg, None),
                Err(DggsStreamError::InvalidParameter(msg)) if msg.contains("kind=continuous"))
            );
        }
    }

    #[test]
    fn legacy_overlap_and_buffered_laz() {
        let mut points = sample_forest_nodes()[0].points.to_vec();
        points[0].class = 12;
        points[0].flags = 1;
        let mut bytes = build_plain_las_or_laz(&points, true, true);
        // Trailing data must not be eagerly downloaded with the point stream.
        bytes.resize(bytes.len() + 1024 * 1024, 0);
        let mut src = CopcByteSource::from_bytes(bytes);
        let meta = ParsedLasMetadata::read(&mut src).unwrap();
        let mut reader = decode::SequentialLasReader::new(meta.header, meta.laz_vlr, src).unwrap();
        let decoded = reader.next_batch(points.len()).unwrap().unwrap();
        assert!(reader.source().bytes_read() < 512 * 1024);
        assert_eq!(decoded[0].classification, 12);
        assert!(decoded[0].is_synthetic());
        assert!(CopcPointFilter::default().matches(decoded[0]));
        let filter = CopcPointFilter {
            exclude_overlap: true,
            ..Default::default()
        };
        assert!(!filter.matches(decoded[0]));
        assert!(filter.matches(decoded[1]));
    }

    #[test]
    fn copc_categorical_all_grids_and_partials() {
        let bytes = build_test_copc(&sample_forest_nodes(), false, UTM10_COMPD_WKT);

        // Categorical ASPRS classification scan across all 4 grids.
        for grid in [GridKind::H3, GridKind::A5, GridKind::S2, GridKind::Healpix] {
            let mut cfg = CopcScanConfig::new(grid, vec![4]);
            cfg.mode = CopcScanMode::Attribute(CopcAttribute::Classification);
            cfg.kind = PointKind::Categorical;
            let mut r =
                scan_copc_source(CopcByteSource::from_bytes(bytes.clone()), cfg, None).unwrap();
            let batches = r.collect_all().unwrap();
            assert!(!batches.is_empty());
            assert_eq!(batches[0].schema.fields[0].name, grid.spec().index_column);
        }

        // Partial scan + merge equivalence for H3 intensity.
        let mut full_cfg = CopcScanConfig::new(GridKind::H3, vec![6]);
        full_cfg.mode = CopcScanMode::Attribute(CopcAttribute::Intensity);
        let mut full_r =
            scan_copc_source(CopcByteSource::from_bytes(bytes.clone()), full_cfg, None).unwrap();
        let full_batches = full_r.collect_all().unwrap();

        let mut part_cfg = CopcScanConfig::new(GridKind::H3, vec![6]);
        part_cfg.mode = CopcScanMode::Attribute(CopcAttribute::Intensity);
        part_cfg.partial = true;
        let mut part_r =
            scan_copc_source(CopcByteSource::from_bytes(bytes), part_cfg, None).unwrap();
        let part_batches = part_r.collect_all().unwrap();
        let mcfg = MultiResolutionConfig::new(vec![6]).with_grid(GridKind::H3);
        let (_schema, merged) = merge_partial_batches_for(
            PartialScanKind::Continuous,
            &part_batches,
            &mcfg,
            None,
            8192,
        )
        .unwrap();

        let merged_rows: usize = merged.iter().map(|b| b.num_rows).sum();
        let full_rows: usize = full_batches.iter().map(|b| b.num_rows).sum();
        assert_eq!(merged_rows, full_rows);
    }

    #[test]
    fn plain_las_and_laz_fallback_with_geokeys() {
        let pts = vec![
            TestPoint {
                x: 505_000.0,
                y: 4_250_000.0,
                z: 100.0,
                intensity: 200,
                ret: 1,
                nret: 2,
                class: 2,
                flags: 0,
            },
            TestPoint {
                x: 505_002.0,
                y: 4_250_002.0,
                z: 120.0,
                intensity: 300,
                ret: 1,
                nret: 2,
                class: 5,
                flags: 0,
            },
        ];
        let las_bytes = build_plain_las_or_laz(&pts, false, true);
        let laz_bytes = build_plain_las_or_laz(&pts, true, true);

        let mut cfg = CopcScanConfig::new(GridKind::H3, vec![7]);
        cfg.mode = CopcScanMode::CanopyHeight(CanopyConfig::default());

        let mut r_las =
            scan_copc_source(CopcByteSource::from_bytes(las_bytes), cfg.clone(), None).unwrap();
        let b_las = r_las.collect_all().unwrap();
        assert!(!r_las.stats().evicting);

        let mut r_laz = scan_copc_source(CopcByteSource::from_bytes(laz_bytes), cfg, None).unwrap();
        let b_laz = r_laz.collect_all().unwrap();
        assert!(!r_laz.stats().evicting);
        assert_eq!(b_las[0].num_rows, b_laz[0].num_rows);
        assert_eq!(
            b_las[0].column_by_name("canopy_height").unwrap(),
            b_laz[0].column_by_name("canopy_height").unwrap()
        );

        // Missing CRS returns explicit CrsNotDetected error unless overridden.
        let no_crs_las = build_plain_las_or_laz(&pts, false, false);
        let err = scan_copc_source(
            CopcByteSource::from_bytes(no_crs_las.clone()),
            CopcScanConfig::new(GridKind::H3, vec![7]),
            None,
        );
        assert!(err.is_err());

        let mut ovr = CopcScanConfig::new(GridKind::H3, vec![7]);
        ovr.crs = Some("EPSG:32610".into());
        let ok = scan_copc_source(CopcByteSource::from_bytes(no_crs_las), ovr, None).unwrap();
        assert!(!ok.stats().evicting);
    }
}
