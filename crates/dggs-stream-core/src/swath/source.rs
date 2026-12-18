//! Scanline-block [`ChunkSource`] supporting polar-turning orbits and multi-orbit composites.

use crate::aggregator::multi_horizon::coordinates::rect_intersects_bbox;
use crate::crs::transformer::wrap_lon;
use crate::error::Result;
use crate::source::{ChunkSource, EvictionKey};

use super::footprint::{auto_at, footprint_at, unit_xyz, UnitAabb};
use super::types::{CompositePeriod, SwathGranule};
use super::{FootprintMode, SwathConfig, SwathSpool};
use crate::error::DggsStreamError;
use std::borrow::Cow;

/// One scanline block within a [`SwathGranule`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SwathBlock {
    pub block_index: usize,
    pub granule_index: usize,
    pub row_start: usize,
    pub row_end: usize,
}

#[derive(Debug, Clone)]
struct PlannedBlock {
    block: SwathBlock,
    aabb: UnitAabb,
    /// Conservative WGS84 bbox if points do not cross +-180 (otherwise `[-180, min_lat, 180, max_lat]`).
    wgs84_bbox: [f64; 4],
}

/// Ordered stream of scanline blocks across one or more swath granules.
///
/// Keyed by negated block index ([`EvictionKey::Scanline`]), so [`SwathBatchReader`](super::aggregator::SwathBatchReader)
/// completes and evicts cells as soon as the last scanline block intersecting a cell's
/// unit-sphere bounding volume in the same composite bin has been read — even when orbits cross
/// the poles or revisit overlapping swathes.
pub struct SwathScanlineSource {
    granules: Vec<SwathGranule>,
    spool: Option<SwathSpool>,
    ids: Vec<u32>,
    modes: Vec<FootprintMode>,
    blocks: Vec<PlannedBlock>,
    by_bin: std::collections::BTreeMap<i64, Vec<usize>>,
    bbox: Option<[f64; 4]>,
    cursor: usize,
}

impl SwathScanlineSource {
    pub fn new(
        granules: Vec<SwathGranule>,
        block_scanlines: usize,
        composite: CompositePeriod,
        bbox: Option<[f64; 4]>,
    ) -> Result<Self> {
        Self::plan(granules, None, block_scanlines, composite, bbox, None)
    }
    pub(super) fn from_spool(spool: SwathSpool, config: &SwathConfig) -> Result<Self> {
        Self::plan(
            Vec::new(),
            Some(spool),
            config.block_scanlines,
            config.composite,
            config.bbox,
            Some(config),
        )
    }
    pub(super) fn from_memory(granules: Vec<SwathGranule>, config: &SwathConfig) -> Result<Self> {
        Self::plan(
            granules,
            None,
            config.block_scanlines,
            config.composite,
            config.bbox,
            Some(config),
        )
    }
    fn plan(
        granules: Vec<SwathGranule>,
        spool: Option<SwathSpool>,
        size: usize,
        composite: CompositePeriod,
        bbox: Option<[f64; 4]>,
        config: Option<&SwathConfig>,
    ) -> Result<Self> {
        if size == 0 || matches!(composite,CompositePeriod::FixedMs(n) if n<=0) {
            return Err(DggsStreamError::InvalidParameter(
                "block_scanlines and fixed duration must be positive".into(),
            ));
        }
        let mut layout = Vec::new();
        if let Some(input) = &spool {
            for (id, rows, blocks) in input.layout() {
                layout.push((
                    id,
                    rows,
                    blocks.iter().map(|b| b * size).collect::<Vec<_>>(),
                ));
            }
        } else {
            for g in &granules {
                g.validate()?;
                layout.push((
                    g.granule_id,
                    g.along_track,
                    (0..g.along_track).step_by(size).collect(),
                ));
            }
        }
        let mut source = Self {
            granules,
            spool,
            ids: Vec::new(),
            modes: Vec::new(),
            blocks: Vec::new(),
            by_bin: Default::default(),
            bbox,
            cursor: 0,
        };
        for (g_idx, (id, rows, starts)) in layout.into_iter().enumerate() {
            source.ids.push(id);
            let mut mode = config.map_or(FootprintMode::Polygon, |c| c.footprint);
            if let Some(c) = config.filter(|_| mode == FootprintMode::Auto) {
                // Always sample the same physical scanline, independent of block size.
                let middle = (rows - 1) / 2;
                let start = middle / size * size;
                if starts.binary_search(&start).is_ok() {
                    let (sample, offset) =
                        source.load(g_idx, start, start.saturating_add(size).min(rows))?;
                    mode = auto_at(
                        &sample,
                        middle - offset,
                        c.grid,
                        *c.resolutions.iter().max().unwrap(),
                    );
                } else {
                    mode = FootprintMode::Polygon;
                }
            }
            source.modes.push(mode);
            for row_start in starts {
                let row_end = row_start.saturating_add(size).min(rows);
                let (data, offset) = source.load(g_idx, row_start, row_end)?;
                let g = &*data;
                let mut aabb = UnitAabb::empty();
                let mut min_lat = 90.0_f64;
                let mut max_lat = -90.0_f64;
                let mut min_lon = f64::INFINITY;
                let mut max_lon = f64::NEG_INFINITY;
                let mut prev_lon: Option<f64> = None;
                let mut crossed_seam = false;
                let mut bins = std::collections::BTreeSet::new();

                for r in row_start - offset..row_end - offset {
                    for c in 0..g.across_track {
                        let idx = r * g.across_track + c;
                        let lon = g.lons[idx];
                        let lat = g.lats[idx];
                        if lon.is_finite() && lat.is_finite() && (-90.0..=90.0).contains(&lat) {
                            aabb.include_lonlat(lon, lat);
                            let wl = wrap_lon(lon);
                            if let Some(p) = prev_lon {
                                if (wl - p).abs() > 180.0 {
                                    crossed_seam = true;
                                }
                            }
                            prev_lon = Some(wl);
                            min_lon = min_lon.min(wl);
                            max_lon = max_lon.max(wl);
                            min_lat = min_lat.min(lat);
                            max_lat = max_lat.max(lat);
                        }
                        if mode == FootprintMode::Polygon {
                            if let Some(poly) = footprint_at(g, r, c, offset) {
                                // The unwrapped planar ring is inside its lon/lat rectangle.
                                // Angular path length bounds chord distance, including extrema
                                // between vertices and across the antimeridian.
                                let ring = &poly.0[0].exterior().0;
                                let origin = ring[0];
                                let center = unit_xyz(origin.x, origin.y);
                                let mut dx = 0.0_f64;
                                let mut dy = 0.0_f64;
                                for v in ring {
                                    dx = dx.max((v.x - origin.x).abs());
                                    dy = dy.max((v.y - origin.y).abs());
                                }
                                let radius = (dx + dy).to_radians();
                                aabb.include_xyz(center.map(|v| v - radius));
                                aabb.include_xyz(center.map(|v| v + radius));
                            }
                        }
                        if composite.is_binned() {
                            if let Some(t) = g.pixel_time_ms(r, c) {
                                let bin = composite.bin_start(t);
                                bins.insert(bin);
                            }
                        }
                    }
                }
                if !composite.is_binned() {
                    bins.insert(0);
                }

                // The bbox filter tests pixel centres only.
                let wgs84_bbox = if crossed_seam {
                    [-180., min_lat, 180., max_lat]
                } else {
                    [min_lon, min_lat, max_lon, max_lat]
                };
                drop(data);
                let block = SwathBlock {
                    block_index: source.blocks.len(),
                    granule_index: g_idx,
                    row_start,
                    row_end,
                };
                for bin in bins {
                    source
                        .by_bin
                        .entry(bin)
                        .or_default()
                        .push(block.block_index);
                }
                source.blocks.push(PlannedBlock {
                    block,
                    aabb,
                    wgs84_bbox,
                });
            }
        }

        Ok(source)
    }

    pub fn num_granules(&self) -> usize {
        self.ids.len()
    }
    pub fn num_blocks(&self) -> usize {
        self.blocks.len()
    }
    fn load(
        &self,
        index: usize,
        start: usize,
        end: usize,
    ) -> Result<(Cow<'_, SwathGranule>, usize)> {
        match &self.spool {
            Some(input) => Ok((
                Cow::Owned(input.load(self.ids[index], start, end)?),
                start.saturating_sub(1),
            )),
            None => Ok((Cow::Borrowed(&self.granules[index]), 0)),
        }
    }
    pub(super) fn data(
        &self,
        block: SwathBlock,
    ) -> Result<(Cow<'_, SwathGranule>, usize, FootprintMode)> {
        let (g, offset) = self.load(block.granule_index, block.row_start, block.row_end)?;
        Ok((g, offset, self.modes[block.granule_index]))
    }

    /// Index of the last scanline block that belongs to `bin` and whose 3D unit-sphere bounding
    /// volume lies within `chord_r_sq` of `p_c`. Only checks blocks `>= cursor - 1` since earlier
    /// blocks are already read and at least the currently executing block touches the cell.
    pub fn last_possible_block(&self, p_c: [f64; 3], chord_r_sq: f64, bin: i64) -> usize {
        let floor = self.cursor.saturating_sub(1);
        let Some(indices) = self.by_bin.get(&bin) else {
            return floor;
        };
        for &idx in indices.iter().rev() {
            if idx < floor {
                break;
            }
            let b = &self.blocks[idx];
            if let Some(ref bbox) = self.bbox {
                if b.wgs84_bbox[0] <= b.wgs84_bbox[2] && !rect_intersects_bbox(&b.wgs84_bbox, bbox)
                {
                    continue;
                }
            }
            if b.aabb.min_dist_sq_to(p_c) <= chord_r_sq {
                return idx;
            }
        }
        floor
    }
}

impl ChunkSource for SwathScanlineSource {
    type Chunk = SwathBlock;

    fn eviction_key(&self) -> EvictionKey {
        EvictionKey::Scanline
    }

    fn unread_bound(&self) -> f64 {
        if self.cursor >= self.blocks.len() {
            f64::NEG_INFINITY
        } else {
            -(self.cursor as f64)
        }
    }

    fn next_chunk(&mut self) -> Result<Option<SwathBlock>> {
        while self.cursor < self.blocks.len() {
            let pb = &self.blocks[self.cursor];
            self.cursor += 1;
            if pb.aabb.is_empty() {
                continue;
            }
            if let Some(ref bbox) = self.bbox {
                if pb.wgs84_bbox[0] <= pb.wgs84_bbox[2]
                    && !rect_intersects_bbox(&pb.wgs84_bbox, bbox)
                {
                    continue;
                }
            }
            return Ok(Some(pb.block));
        }
        Ok(None)
    }
}
