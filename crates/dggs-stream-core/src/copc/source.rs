//! Octree node planner and [`ChunkSource`] streaming LAS/LAZ/COPC points north-to-south.

use std::sync::Arc;

use rayon::prelude::*;

use crate::aggregator::multi_horizon::coordinates::{is_point_in_bbox, rect_intersects_bbox};
use crate::columnar::{ArrowDataType, ColumnArray, ColumnField, ColumnSchema, RecordBatch};
use crate::crs::CrsTransformer;
use crate::error::{DggsStreamError, Result};
use crate::points::{PointKind, LAT_COLUMN, LON_COLUMN, VALUE_COLUMN};
use crate::raster::geotransform::GeoTransform;
use crate::source::{ChunkSource, EvictionKey};

use super::decode::{decode_copc_node_chunk, CopcPointFilter, DecodedPoint, SequentialLasReader};
use super::header::{CopcHierarchyNode, CopcInfo, LasHeader, ParsedLasMetadata};
use super::io::CopcByteSource;

const SEQUENTIAL_BATCH_POINTS: usize = 65_536;
const PARALLEL_TRANSFORM_MIN: usize = 4_096;

/// Point attribute extracted when streaming a COPC/LAZ/LAS file into [`PointAggregator`](crate::points::PointAggregator).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CopcAttribute {
    /// Point elevation (`Z`), in the file's vertical unit/datum.
    #[default]
    Z,
    /// Laser return pulse intensity (`u16` widened to `f64`).
    Intensity,
    /// ASPRS classification code (emitted as `Int64` for categorical scans, else `Float64`).
    Classification,
    /// Pulse return number (`1..=15`).
    ReturnNumber,
    /// Total returns in the laser pulse (`1..=15`).
    NumberOfReturns,
    /// Constant `1.0` per passing point (useful for weighted/unweighted point density).
    Density,
}

impl CopcAttribute {
    /// Parse an attribute name (`z`, `intensity`, `classification`, `return_number`,
    /// `number_of_returns`, `density`).
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "z" | "elevation" => Some(Self::Z),
            "intensity" => Some(Self::Intensity),
            "classification" | "class" => Some(Self::Classification),
            "return_number" | "return-number" | "return" => Some(Self::ReturnNumber),
            "number_of_returns" | "number-of-returns" | "num_returns" => {
                Some(Self::NumberOfReturns)
            }
            "density" | "count" => Some(Self::Density),
            _ => None,
        }
    }

    /// Canonical lowercase name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Z => "z",
            Self::Intensity => "intensity",
            Self::Classification => "classification",
            Self::ReturnNumber => "return_number",
            Self::NumberOfReturns => "number_of_returns",
            Self::Density => "density",
        }
    }

    #[inline]
    pub fn value_f64(self, pt: DecodedPoint) -> f64 {
        match self {
            Self::Z => pt.z,
            Self::Intensity => pt.intensity as f64,
            Self::Classification => pt.classification as f64,
            Self::ReturnNumber => pt.return_number as f64,
            Self::NumberOfReturns => pt.number_of_returns as f64,
            Self::Density => 1.0,
        }
    }
}

/// Planned COPC octree voxel ordered for certified north-to-south eviction.
#[derive(Debug, Clone)]
pub struct PlannedCopcNode {
    pub node: CopcHierarchyNode,
    /// Certified (or estimated when `!evicting`) WGS84 `[min_lon, min_lat, max_lon, max_lat]`.
    pub wgs84_bounds: [f64; 4],
}

/// Compute the coarsest COPC depth whose spacing `root_spacing / 2^depth` is `<= target_spacing`.
pub fn depth_for_spacing(info: &CopcInfo, target_spacing: f64) -> Option<i32> {
    if !(target_spacing.is_finite() && target_spacing > 0.0) {
        return None;
    }
    if !(info.spacing.is_finite() && info.spacing > 0.0) {
        return Some(0);
    }
    if info.spacing <= target_spacing {
        return Some(0);
    }
    let ratio = info.spacing / target_spacing;
    Some(ratio.log2().ceil().clamp(0.0, 32.0) as i32)
}

/// Effective depth cap combining optional `max_depth` and `target_spacing`.
pub fn effective_max_depth(
    copc_info: Option<&CopcInfo>,
    max_depth: Option<i32>,
    target_spacing: Option<f64>,
) -> Result<Option<i32>> {
    if let Some(d) = max_depth {
        if d < 0 {
            return Err(DggsStreamError::InvalidParameter(format!(
                "max_depth must be non-negative, got {d}"
            )));
        }
    }
    if let Some(s) = target_spacing {
        if !s.is_finite() || s <= 0.0 {
            return Err(DggsStreamError::InvalidParameter(format!(
                "target_spacing must be finite and positive, got {s}"
            )));
        }
    }
    let spacing_depth = match (copc_info, target_spacing) {
        (Some(info), Some(s)) => depth_for_spacing(info, s),
        _ => None,
    };
    Ok(match (max_depth, spacing_depth) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    })
}

// COPC points can lie on a voxel's eastern edge. The exact point filter
// wraps +180 to -180, so test that alias for both pages and data nodes.
pub(super) fn voxel_intersects_bbox(bounds: &[f64; 4], bbox: &[f64; 4]) -> bool {
    rect_intersects_bbox(bounds, bbox)
        || (bounds[2] == 180.0
            && rect_intersects_bbox(&[-180.0, bounds[1], -180.0, bounds[3]], bbox))
}

pub(super) fn voxel_bounds(transformer: &CrsTransformer, bounds_xy: [f64; 4]) -> [f64; 4] {
    let [min_x, min_y, max_x, max_y] = bounds_xy;
    let dx = (max_x - min_x).max(1e-9);
    let dy = (max_y - min_y).max(1e-9);
    let gt = GeoTransform::from_gdal_array([min_x, dx, 0.0, max_y, 0.0, -dy]);

    if transformer.bounds_certified() {
        let b = transformer.transform_rect_bounds(&gt, 0.0, 0.0, 1.0, 1.0);
        debug_assert_eq!(transformer.rejection_bounds(b), b);
        b
    } else {
        [-180.0, -90.0, 180.0, 90.0]
    }
}

/// Prune COPC octree nodes by LOD depth and `bbox`, then sort by WGS84 northernmost latitude
/// descending (coarse levels first among ties) so suffix-max bounds enable early eviction.
pub fn plan_copc_nodes(
    hierarchy: &[CopcHierarchyNode],
    transformer: &CrsTransformer,
    bbox: Option<[f64; 4]>,
    max_depth: Option<i32>,
) -> (Vec<PlannedCopcNode>, Vec<f64>) {
    let mut planned = Vec::new();

    for &node in hierarchy {
        if max_depth.is_some_and(|cap| node.level > cap) {
            continue;
        }
        let bounds = voxel_bounds(transformer, node.bounds_xy);
        if let Some(ref b) = bbox {
            if !voxel_intersects_bbox(&bounds, b) {
                continue;
            }
        }

        planned.push(PlannedCopcNode {
            node,
            wgs84_bounds: bounds,
        });
    }

    planned.sort_by(|a, b| {
        b.wgs84_bounds[3]
            .total_cmp(&a.wgs84_bounds[3])
            .then_with(|| a.node.level.cmp(&b.node.level))
            .then_with(|| a.node.y.cmp(&b.node.y))
            .then_with(|| a.node.x.cmp(&b.node.x))
            .then_with(|| a.node.z.cmp(&b.node.z))
    });

    let mut suffix_north = vec![f64::NEG_INFINITY; planned.len() + 1];
    let mut running = f64::NEG_INFINITY;
    for (idx, item) in planned.iter().enumerate().rev() {
        running = running.max(item.wgs84_bounds[3]);
        suffix_north[idx] = running;
    }

    (planned, suffix_north)
}

/// Decoded and WGS84-projected point batch produced from one COPC node or sequential chunk.
pub(crate) struct DecodedCopcChunk {
    pub points: Vec<DecodedPoint>,
    pub lons: Vec<f64>,
    pub lats: Vec<f64>,
}

enum SourceDriver {
    Copc {
        byte_source: CopcByteSource,
        laz_vlr: laz::LazVlr,
        planned: Vec<PlannedCopcNode>,
        suffix_north: Vec<f64>,
        cursor: usize,
    },
    Sequential {
        reader: Box<SequentialLasReader>,
        done: bool,
    },
}

/// Streaming octree [`ChunkSource`] for COPC 1.0 (plus unordered `.las`/`.laz` fallback).
///
/// Emits `RecordBatch`es containing `lon`, `lat`, and `value` columns for
/// [`PointAggregator`](crate::points::PointAggregator). When reading a COPC file whose CRS
/// has certified rectangle bounds ([`CrsTransformer::bounds_certified`]), [`Self::eviction_key`]
/// returns [`EvictionKey::Latitude`] and [`Self::unread_bound`] tightens after each node.
pub struct CopcChunkSource {
    header: LasHeader,
    driver: SourceDriver,
    transformer: CrsTransformer,
    evicting: bool,
    filter: CopcPointFilter,
    bbox: Option<[f64; 4]>,
    attribute: CopcAttribute,
    kind: PointKind,
    nodes_read: u64,
    points_decoded: u64,
    points_used: u64,
    transform_failures: u64,
}

impl CopcChunkSource {
    pub(super) fn min_z(&self) -> f64 {
        self.header.min[2]
    }

    /// Build a [`CopcChunkSource`] from already-parsed LAS/COPC metadata and open byte source.
    #[allow(clippy::too_many_arguments)]
    pub fn from_parsed(
        meta: ParsedLasMetadata,
        byte_source: CopcByteSource,
        transformer: CrsTransformer,
        attribute: CopcAttribute,
        kind: PointKind,
        filter: CopcPointFilter,
        bbox: Option<[f64; 4]>,
        max_depth: Option<i32>,
        target_spacing: Option<f64>,
    ) -> Result<Self> {
        if kind == PointKind::Categorical
            && matches!(attribute, CopcAttribute::Z | CopcAttribute::Density)
        {
            return Err(DggsStreamError::InvalidParameter(format!(
                "{} requires kind=continuous",
                attribute.as_str()
            )));
        }
        let ParsedLasMetadata {
            header,
            copc_info,
            laz_vlr,
            hierarchy,
            ..
        } = meta;

        let depth_cap = effective_max_depth(copc_info.as_ref(), max_depth, target_spacing)?;
        let (evicting, driver) = if let (Some(_info), Some(vlr)) = (copc_info, laz_vlr.as_ref()) {
            let (planned, suffix_north) =
                plan_copc_nodes(&hierarchy, &transformer, bbox, depth_cap);
            let evicting = transformer.bounds_certified();
            (
                evicting,
                SourceDriver::Copc {
                    byte_source,
                    laz_vlr: vlr.clone(),
                    planned,
                    suffix_north,
                    cursor: 0,
                },
            )
        } else {
            let reader = SequentialLasReader::new(header.clone(), laz_vlr, byte_source)?;
            (
                false,
                SourceDriver::Sequential {
                    reader: Box::new(reader),
                    done: false,
                },
            )
        };

        Ok(Self {
            header,
            driver,
            transformer,
            evicting,
            filter,
            bbox,
            attribute,
            kind,
            nodes_read: 0,
            points_decoded: 0,
            points_used: 0,
            transform_failures: 0,
        })
    }

    /// Number of octree nodes planned (after `bbox` and depth/spacing pruning; `0` for non-COPC).
    pub fn nodes_planned(&self) -> usize {
        match &self.driver {
            SourceDriver::Copc { planned, .. } => planned.len(),
            SourceDriver::Sequential { .. } => 0,
        }
    }

    /// Number of octree nodes (or sequential chunks) decoded so far.
    pub fn nodes_read(&self) -> u64 {
        self.nodes_read
    }

    /// Total raw points decoded from chunks so far (before attribute/bbox filtering).
    pub fn points_decoded(&self) -> u64 {
        self.points_decoded
    }

    /// Total points that passed filters, CRS projection, and `bbox`.
    pub fn points_used(&self) -> u64 {
        self.points_used
    }

    /// Points dropped because CRS transformation produced non-finite or out-of-range WGS84 coords.
    pub fn transform_failures(&self) -> u64 {
        self.transform_failures
    }

    /// Whether certified north-to-south latitude eviction is active.
    pub fn is_evicting(&self) -> bool {
        self.evicting
    }

    /// Total bytes read from the underlying byte source (header + hierarchy + chunk payloads).
    pub fn bytes_read(&self) -> u64 {
        match &self.driver {
            SourceDriver::Copc { byte_source, .. } => byte_source.bytes_read(),
            SourceDriver::Sequential { reader, .. } => reader.source().bytes_read(),
        }
    }

    /// Number of range requests issued to the underlying byte source.
    pub fn range_requests(&self) -> u64 {
        match &self.driver {
            SourceDriver::Copc { byte_source, .. } => byte_source.range_requests(),
            SourceDriver::Sequential { reader, .. } => reader.source().range_requests(),
        }
    }

    /// Upper bound of latitudes remaining in unread chunks (`-inf` once exhausted).
    pub fn current_unread_bound(&self) -> f64 {
        if !self.evicting {
            return f64::INFINITY;
        }
        match &self.driver {
            SourceDriver::Copc {
                suffix_north,
                cursor,
                ..
            } => suffix_north[*cursor],
            SourceDriver::Sequential { .. } => f64::INFINITY,
        }
    }

    /// Read, decode, filter, and project the next node/chunk into WGS84 `(lon, lat)` + [`DecodedPoint`].
    pub(crate) fn next_decoded_chunk(&mut self) -> Result<Option<DecodedCopcChunk>> {
        loop {
            let raw_points = match &mut self.driver {
                SourceDriver::Copc {
                    byte_source,
                    laz_vlr,
                    planned,
                    cursor,
                    ..
                } => {
                    if *cursor >= planned.len() {
                        return Ok(None);
                    }
                    let node = planned[*cursor].node;
                    *cursor += 1;
                    self.nodes_read += 1;
                    let chunk = byte_source.read_range(node.offset, node.byte_size as usize)?;
                    decode_copc_node_chunk(
                        &chunk,
                        node.point_count as usize,
                        &self.header,
                        laz_vlr,
                    )?
                }
                SourceDriver::Sequential { reader, done } => {
                    if *done {
                        return Ok(None);
                    }
                    match reader.next_batch(SEQUENTIAL_BATCH_POINTS)? {
                        Some(batch) => {
                            self.nodes_read += 1;
                            batch
                        }
                        None => {
                            *done = true;
                            return Ok(None);
                        }
                    }
                }
            };

            self.points_decoded += raw_points.len() as u64;
            let filtered: Vec<DecodedPoint> = raw_points
                .into_iter()
                .filter(|pt| self.filter.matches(*pt))
                .collect();
            if filtered.is_empty() {
                continue;
            }

            let parallel =
                filtered.len() >= PARALLEL_TRANSFORM_MIN && rayon::current_thread_index().is_none();
            let transformer = &self.transformer;
            let projected: Vec<Option<(f64, f64)>> = if parallel {
                filtered
                    .par_iter()
                    .map(|pt| transform_wgs84(transformer, pt.x, pt.y))
                    .collect()
            } else {
                filtered
                    .iter()
                    .map(|pt| transform_wgs84(transformer, pt.x, pt.y))
                    .collect()
            };

            let mut points = Vec::with_capacity(filtered.len());
            let mut lons = Vec::with_capacity(filtered.len());
            let mut lats = Vec::with_capacity(filtered.len());

            for (pt, coords) in filtered.into_iter().zip(projected) {
                let Some((lon, lat)) = coords else {
                    self.transform_failures += 1;
                    continue;
                };
                if !is_point_in_bbox(lon, lat, self.bbox) {
                    continue;
                }
                points.push(pt);
                lons.push(lon);
                lats.push(lat);
            }

            if points.is_empty() {
                continue;
            }
            self.points_used += points.len() as u64;
            return Ok(Some(DecodedCopcChunk { points, lons, lats }));
        }
    }
}

#[inline]
fn transform_wgs84(transformer: &CrsTransformer, x: f64, y: f64) -> Option<(f64, f64)> {
    match transformer.transform_point(x, y) {
        Ok((lon, lat))
            if lon.is_finite()
                && lat.is_finite()
                && (-90.0..=90.0).contains(&lat)
                && (-360.0..=360.0).contains(&lon) =>
        {
            Some((lon, lat))
        }
        _ => None,
    }
}

impl ChunkSource for CopcChunkSource {
    type Chunk = RecordBatch;

    fn eviction_key(&self) -> EvictionKey {
        if self.evicting {
            EvictionKey::Latitude
        } else {
            EvictionKey::None
        }
    }

    fn unread_bound(&self) -> f64 {
        self.current_unread_bound()
    }

    fn next_chunk(&mut self) -> Result<Option<RecordBatch>> {
        let Some(decoded) = self.next_decoded_chunk()? else {
            return Ok(None);
        };
        let value_field = match self.kind {
            PointKind::Categorical => ColumnField::new(VALUE_COLUMN, ArrowDataType::Int64, false),
            PointKind::Continuous => ColumnField::new(VALUE_COLUMN, ArrowDataType::Float64, false),
        };
        let schema = Arc::new(ColumnSchema::new(vec![
            ColumnField::new(LON_COLUMN, ArrowDataType::Float64, false),
            ColumnField::new(LAT_COLUMN, ArrowDataType::Float64, false),
            value_field,
        ]));
        let values_col = match self.kind {
            PointKind::Categorical => ColumnArray::Int64 {
                values: decoded
                    .points
                    .iter()
                    .map(|p| match self.attribute {
                        CopcAttribute::ReturnNumber => i64::from(p.return_number),
                        CopcAttribute::NumberOfReturns => i64::from(p.number_of_returns),
                        CopcAttribute::Intensity => i64::from(p.intensity),
                        CopcAttribute::Classification => i64::from(p.classification),
                        CopcAttribute::Z | CopcAttribute::Density => {
                            unreachable!("validated in from_parsed")
                        }
                    })
                    .collect(),
                validity: None,
            },
            PointKind::Continuous => ColumnArray::Float64 {
                values: decoded
                    .points
                    .iter()
                    .map(|&p| self.attribute.value_f64(p))
                    .collect(),
                validity: None,
            },
        };
        let batch = RecordBatch::try_new(
            schema,
            vec![
                ColumnArray::Float64 {
                    values: decoded.lons,
                    validity: None,
                },
                ColumnArray::Float64 {
                    values: decoded.lats,
                    validity: None,
                },
                values_col,
            ],
        )?;
        Ok(Some(batch))
    }
}
