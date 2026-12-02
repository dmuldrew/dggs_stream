//! Raster and cell geometry helpers used by transfer streams.

use super::*;

/// Widest slice handed to A5's spherical great-circle polygon fill, in degrees of
/// longitude: shorter slices limit inward chord bowing along parallels.
const MAX_A5_FILL_LON_SPAN: f64 = 10.0;
/// Conservative upper bound (degrees / deg²) on the latitude sagitta of a great-circle
/// chord spanning `d_deg` degrees of longitude (`pi / 1440`, ~2x the small-angle
/// maximum `pi / 2880`).
const A5_CHORD_SAGITTA_COEFF: f64 = std::f64::consts::PI / 1440.0;

/// Maximum longitude slice width (degrees) for `PolygonFill::A5Native`, kept short
/// enough that both chord bowing and `check_a5_fill_budget`'s circular spherical cap
/// stay bounded on wide, thin raster strips.
fn a5_fill_lon_span(grid: GridKind, south: f64, north: f64, resolution: u8) -> f64 {
    let max_cap_diam_m = a5_max_cap_diameter_m(grid, resolution);
    let min_abs_lat = if south <= 0.0 && north >= 0.0 {
        0.0
    } else {
        south.abs().min(north.abs())
    };
    let cos_lat = min_abs_lat.min(89.9).to_radians().cos().max(0.05);
    let cap_lon_span = (max_cap_diam_m / (EARTH_RADIUS_M * cos_lat)).to_degrees();
    // No floor: a floor wider than the budget lets the fill guard reject strips
    // that would fit once sliced finely enough (metre-scale pixels at fine resolutions).
    cap_lon_span.clamp(MIN_A5_FILL_SPAN, MAX_A5_FILL_LON_SPAN)
}

/// Diameter (metres) of the largest spherical cap whose cell estimate stays inside the
/// A5 fill budget, with a safety factor.
fn a5_max_cap_diameter_m(grid: GridKind, resolution: u8) -> f64 {
    let budget_cells = (POLYGON_TO_CELLS_MAX_CELLS / 4) as f64;
    let max_cap_area_m2 = budget_cells * grid.area_m2(resolution);
    2.0 * (max_cap_area_m2 / std::f64::consts::PI).sqrt() * 0.7
}

/// Tallest latitude slice (degrees) that keeps the enclosing cap inside the fill budget.
fn a5_fill_lat_span(grid: GridKind, resolution: u8) -> f64 {
    const METRES_PER_DEG_LAT: f64 = 110_000.0;
    (a5_max_cap_diameter_m(grid, resolution) / METRES_PER_DEG_LAT).clamp(MIN_A5_FILL_SPAN, 180.0)
}

/// Narrowest slice (degrees) the A5 fill planner will cut.
const MIN_A5_FILL_SPAN: f64 = 1e-7;
/// Most slices one box may be cut into before asking for a coarser resolution.
const MAX_A5_FILL_SLICES: u64 = 200_000;

const EARTH_RADIUS_M: f64 = 6_371_007.2;

/// The cells of `grid` at `resolution` selected by `mode` against the lon/lat box
/// `[west, south, east, north]` (`west > east` across the antimeridian), sorted and
/// without repeats.
pub(super) fn cells_in_bbox(
    grid: GridKind,
    bbox: [f64; 4],
    resolution: u8,
    mode: ContainmentMode,
) -> Result<Vec<u64>> {
    let [west, south, east, north] = bbox;
    let spans: Vec<(f64, f64)> = if west <= east {
        vec![(west, east)]
    } else {
        vec![(west, 180.0), (-180.0, east)]
    };
    let a5_native = grid.spec().polygon_fill == PolygonFill::A5Native;
    let max_lon_span = if a5_native {
        a5_fill_lon_span(grid, south, north, resolution)
    } else {
        MAX_FILL_LON_SPAN
    };
    let max_lat_span = if a5_native {
        a5_fill_lat_span(grid, resolution)
    } else {
        f64::INFINITY
    };
    let lat_slices = ((north - south) / max_lat_span).ceil().max(1.0) as u64;
    if a5_native {
        let lon_total: f64 = spans.iter().map(|(w, e)| e - w).sum();
        let total = ((lon_total / max_lon_span).ceil().max(1.0) as u64).saturating_mul(lat_slices);
        if total > MAX_A5_FILL_SLICES {
            return Err(DggsStreamError::InvalidParameter(format!(
                "transfer: a block of the raster needs {total} A5 fill slices at \
                 resolution {resolution} (limit {MAX_A5_FILL_SLICES}); use a coarser resolution"
            )));
        }
    }
    let max_seg_deg = if a5_native {
        let tol = (0.05 * (north - south))
            .min(0.05 * grid.spec().max_cell_radius_deg(resolution))
            .max(1e-5);
        (tol / A5_CHORD_SAGITTA_COEFF).sqrt()
    } else {
        0.0
    };
    let mut cells = Vec::new();
    let mut part = Vec::new();
    for (span_west, span_east) in spans {
        let slices = ((span_east - span_west) / max_lon_span).ceil().max(1.0) as u32;
        for (slice, lat_slice) in (0..slices).flat_map(|i| (0..lat_slices).map(move |j| (i, j))) {
            let w = span_west + (span_east - span_west) * f64::from(slice) / f64::from(slices);
            let e = span_west + (span_east - span_west) * f64::from(slice + 1) / f64::from(slices);
            let (south, north) = (
                south + (north - south) * lat_slice as f64 / lat_slices as f64,
                south + (north - south) * (lat_slice + 1) as f64 / lat_slices as f64,
            );
            if e - w < 1e-12 || north - south < 1e-12 {
                continue;
            }
            // A cell that holds the whole rectangle has neither its centre nor an edge
            // crossing in it, so the fill can miss it; the rectangle's corners are in it.
            if mode == ContainmentMode::Covers {
                for (lon, lat) in [(w, south), (e, south), (e, north), (w, north)] {
                    cells.extend(grid.cell_at(lat, lon, resolution));
                }
            }
            // A5 connects polygon vertices along great-circle arcs rather than parallels.
            // Densify and slightly pad north/south by the residual chord sagitta so wide,
            // thin strips do not bow inside the target parallel band.
            let (wkb_south, wkb_north, lon_segments) = if a5_native {
                let lon_segments = ((e - w) / max_seg_deg).ceil().clamp(1.0, 256.0) as usize;
                let actual_seg_deg = (e - w) / (lon_segments as f64);
                let sagitta = A5_CHORD_SAGITTA_COEFF * actual_seg_deg * actual_seg_deg;
                (
                    (south - sagitta).max(-90.0),
                    (north + sagitta).min(90.0),
                    lon_segments,
                )
            } else {
                (south, north, 1)
            };
            let fill_result = if grid.spec().polygon_fill == PolygonFill::NestedDescent {
                crate::polygon_fill::fill_nested_grid_rect(
                    grid,
                    [w, wkb_south, e, wkb_north],
                    resolution,
                    mode,
                    &mut part,
                )
            } else {
                let wkb = densified_rectangle_wkb(w, wkb_south, e, wkb_north, lon_segments);
                grid_polygon_to_cells_wkb_into(grid, &wkb, i64::from(resolution), mode, &mut part)
            };
            match fill_result {
                Ok(()) => cells.extend_from_slice(&part),
                Err(PolygonToCellsError::TooManyCells { estimate, limit }) => {
                    return Err(DggsStreamError::InvalidParameter(format!(
                        "transfer: a block of the raster holds about {estimate} cells at \
                         resolution {resolution} (limit {limit}); use a coarser resolution"
                    )))
                }
                Err(e) => {
                    return Err(DggsStreamError::StreamFailed(format!(
                        "transfer: listing cells of [{w}, {south}, {e}, {north}] failed: {e}"
                    )))
                }
            }
        }
    }
    cells.sort_unstable();
    cells.dedup();
    Ok(cells)
}

/// WKB of the lon/lat rectangle `[west, south, east, north]`, counter-clockwise, with
/// `lon_segments` equal steps along the south and north edges.
fn densified_rectangle_wkb(
    west: f64,
    south: f64,
    east: f64,
    north: f64,
    lon_segments: usize,
) -> Vec<u8> {
    let segs = lon_segments.max(1);
    let point_count = 2 * segs + 3;
    let mut wkb = Vec::with_capacity(13 + 16 * point_count);
    wkb.push(1u8);
    wkb.extend(3u32.to_le_bytes());
    wkb.extend(1u32.to_le_bytes());
    wkb.extend((point_count as u32).to_le_bytes());
    let span = east - west;
    let inv_segs = 1.0 / (segs as f64);
    for i in 0..=segs {
        let lon = if i == segs {
            east
        } else {
            west + span * (i as f64) * inv_segs
        };
        wkb.extend(lon.to_le_bytes());
        wkb.extend(south.to_le_bytes());
    }
    for i in 0..=segs {
        let lon = if i == segs {
            west
        } else {
            east - span * (i as f64) * inv_segs
        };
        wkb.extend(lon.to_le_bytes());
        wkb.extend(north.to_le_bytes());
    }
    wkb.extend(west.to_le_bytes());
    wkb.extend(south.to_le_bytes());
    wkb
}

/// Pixel position `(col, row)` of a WGS84 point in `tile`, wherever it falls.
pub(super) fn to_pixel_raw(tile: &TileDescriptor, lon: f64, lat: f64) -> Option<(f64, f64)> {
    let (x, y) = tile.crs_transformer.wgs84_to_source(lon, lat).ok()?;
    let (col, row) = tile.reader.metadata.geotransform.coord_to_pixel(x, y)?;
    (col.is_finite() && row.is_finite()).then_some((col, row))
}

/// Pixel position and longitude shift (`0.0`, `360.0`, or `-360.0`) of a WGS84 point
/// in `tile`. A lon/lat raster may store longitudes a whole turn away (`0..360`), so
/// those turns are tried when the point misses the columns.
pub(super) fn to_pixel_with_turn(
    tile: &TileDescriptor,
    lon: f64,
    lat: f64,
) -> Option<((f64, f64), f64)> {
    let width = f64::from(tile.reader.metadata.width);
    let first = to_pixel_raw(tile, lon, lat)?;
    if (0.0..width).contains(&first.0) {
        return Some((first, 0.0));
    }
    if !matches!(tile.crs_transformer, CrsTransformer::Wgs84Identity) {
        // A 360° tile in another cylindrical CRS holds the point one period away.
        if wraps_longitude(tile) {
            let col = crate::transfer::interp::wrap_col(first.0, width);
            return Some(((col, first.1), 0.0));
        }
        return Some((first, 0.0));
    }
    for turn in [360.0, -360.0] {
        if let Some(shifted) = to_pixel_raw(tile, lon + turn, lat) {
            if (0.0..width).contains(&shifted.0) {
                return Some((shifted, turn));
            }
        }
    }
    Some((first, 0.0))
}

/// The pixel position of a WGS84 point inside `tile`, on whichever longitude branch puts
/// it in the tile's half-open pixel range, or `None` if no branch does. A tile can store
/// longitudes a turn away (`0..360`), and a point found by [`TileDescriptor::contains`]
/// across the antimeridian sits on another branch, for Web Mercator as for lon/lat.
pub(super) fn to_pixel_in_tile(tile: &TileDescriptor, lon: f64, lat: f64) -> Option<(f64, f64)> {
    let meta = &tile.reader.metadata;
    let (width, height) = (f64::from(meta.width), f64::from(meta.height));
    let wraps = wraps_longitude(tile);
    [0.0, 360.0, -360.0].into_iter().find_map(|turn| {
        let (col, row) = to_pixel_raw(tile, lon + turn, lat)?;
        let col = if wraps {
            crate::transfer::interp::wrap_col(col, width)
        } else {
            col
        };
        ((0.0..width).contains(&col) && (0.0..height).contains(&row)).then_some((col, row))
    })
}

/// The continuous longitude extent of a tile whose longitude is affine in pixel space.
pub(super) fn periodic_longitude_bounds(tile: &TileDescriptor) -> Option<(f64, f64)> {
    let meta = &tile.reader.metadata;
    let gt = &meta.geotransform;
    let dx = gt.a * f64::from(meta.width);
    let dy = gt.b * f64::from(meta.height);
    let west = gt.c0 + dx.min(0.0) + dy.min(0.0);
    let east = gt.c0 + dx.max(0.0) + dy.max(0.0);
    match tile.crs_transformer {
        CrsTransformer::Wgs84Identity => Some((west, east)),
        CrsTransformer::WebMercatorFast => {
            use crate::crs::transformer::web_mercator_lon;
            Some((web_mercator_lon(west), web_mercator_lon(east)))
        }
        _ => None,
    }
}

/// Whether a north-up tile's columns span exactly one turn of longitude, so column `c`
/// and column `c ± width` are the same place, and samples and kernel taps can wrap
/// across its west/east edge. Lon/lat and Web Mercator tiles qualify by their longitude
/// extent ([`periodic_longitude_bounds`] is `Some` for every such tile, global or not);
/// other cylindrical CRSs (EPSG:6933 and other equal-area, equidistant or Miller
/// cylindrical projections) when one longitude period, along x, is the raster's width.
pub(super) fn wraps_longitude(tile: &TileDescriptor) -> bool {
    let meta = &tile.reader.metadata;
    let gt = &meta.geotransform;
    if meta.width == 0 || gt.b != 0.0 || gt.d != 0.0 {
        return false;
    }
    if let Some((west, east)) = periodic_longitude_bounds(tile) {
        // Within a thousandth of a pixel, so rounded geotransforms still qualify.
        let pixel = (east - west) / f64::from(meta.width);
        return ((east - west) - 360.0).abs() <= pixel * 1e-3;
    }
    match tile.longitude_period() {
        Some((period_x, 0.0)) => {
            let span = gt.a.abs() * f64::from(meta.width);
            (span - period_x.abs()).abs() <= gt.a.abs() * 1e-3
        }
        _ => false,
    }
}

pub(super) enum ProjectedCell {
    Polygons { count: usize },
    Pole,
    Failed,
}

/// Pixel-space rings of one cell, one per longitude copy. Rings of up to ten points
/// (the corners of a cell) live inline; traced rings spill to the heap.
#[derive(Default)]
pub(super) struct ProjectedRings {
    inline: [[(f64, f64); 10]; 3],
    spill: [Vec<(f64, f64)>; 3],
    len: usize,
}

impl ProjectedRings {
    pub(super) fn ring(&self, copy: usize) -> &[(f64, f64)] {
        if self.len <= 10 {
            &self.inline[copy][..self.len]
        } else {
            &self.spill[copy][..self.len]
        }
    }

    fn prepare(&mut self, copy: usize, len: usize) -> &mut [(f64, f64)] {
        self.len = len;
        if len <= 10 {
            &mut self.inline[copy][..len]
        } else {
            self.spill[copy].resize(len, (0.0, 0.0));
            &mut self.spill[copy][..len]
        }
    }
}

pub(super) fn project_cell_polygons(
    grid: GridKind,
    cell: u64,
    tile: &TileDescriptor,
    longitude_bounds: Option<(f64, f64)>,
    rings: &mut ProjectedRings,
) -> ProjectedCell {
    let mut ring = [(0.0, 0.0); 10];
    let n = grid.boundary_lng_lat(cell, &mut ring);
    if n < 3 || (longitude_bounds.is_some() && grid.interior_pole(cell).is_some()) {
        return if grid.interior_pole(cell).is_some() {
            ProjectedCell::Pole
        } else {
            ProjectedCell::Failed
        };
    }
    // A pole vertex has been expanded into a longitude cap. `trace` keeps the sides
    // touching the pole straight and traces the rest, so a polar cell follows the
    // same curve as its neighbour along a shared side.
    let mut traced;
    let ring = if edges::corners_suffice(grid, &ring[..n], tile) {
        &mut ring[..n]
    } else {
        match edges::trace(grid, cell, &ring[..n], tile, longitude_bounds) {
            None => {
                return if grid.interior_pole(cell).is_some() {
                    ProjectedCell::Pole
                } else {
                    ProjectedCell::Failed
                }
            }
            Some(edges::Traced::Corners) => &mut ring[..n],
            Some(edges::Traced::Ring(points)) => {
                traced = points;
                traced.as_mut_slice()
            }
        }
    };
    let mut shifts = [0.0; 3];
    let mut copies = 1;
    if let Some((west, east)) = longitude_bounds {
        let first = ring[0].0;
        let mut left = first;
        let mut right = first;
        for (lon, _) in ring.iter_mut() {
            *lon = first + ((*lon - first + 540.0).rem_euclid(360.0) - 180.0);
            left = left.min(*lon);
            right = right.max(*lon);
        }
        // Anchor at the tile's longitude convention. On a single globe the
        // ring and its immediate neighbours cover both possible seam pieces.
        let centre_shift = (((west + east) * 0.5 - first) / 360.0).round() * 360.0;
        copies = 0;
        for shift in [centre_shift - 360.0, centre_shift, centre_shift + 360.0] {
            if right + shift > west && left + shift < east {
                shifts[copies] = shift;
                copies += 1;
            }
        }
    }
    let len = ring.len();
    for (copy_idx, &shift) in shifts[..copies].iter().enumerate() {
        let points = rings.prepare(copy_idx, len);
        for (point, &(lon, lat)) in points.iter_mut().zip(ring.iter()) {
            let Some(pixel) = to_pixel_raw(tile, lon + shift, lat) else {
                return if grid.interior_pole(cell).is_some() {
                    ProjectedCell::Pole
                } else {
                    ProjectedCell::Failed
                };
            };
            *point = pixel;
        }
    }
    ProjectedCell::Polygons { count: copies }
}

/// Exclusive end row on `tile` for `cell`'s projected boundary, falling back to
/// the tile height when the boundary cannot be projected as finite polygons.
pub(super) fn cell_end_row(
    grid: GridKind,
    cell: u64,
    tile: &TileDescriptor,
    longitude_bounds: Option<(f64, f64)>,
) -> i64 {
    let tile_height = i64::from(tile.reader.metadata.height);
    let mut rings = ProjectedRings::default();
    let ProjectedCell::Polygons { count } =
        project_cell_polygons(grid, cell, tile, longitude_bounds, &mut rings)
    else {
        return tile_height;
    };
    let mut max_row = f64::NEG_INFINITY;
    for copy in 0..count {
        for &(_, row) in rings.ring(copy) {
            max_row = max_row.max(row);
        }
    }
    if max_row.is_finite() {
        (max_row.ceil() as i64)
            .saturating_add(1)
            .clamp(0, tile_height)
    } else {
        tile_height
    }
}

/// Visit the cell polygon on each longitude branch touching the raster. A
/// straddling cell uses the same accumulator for the pieces at its two edges.
pub(super) fn visit_cell_polygons(
    grid: GridKind,
    cell: u64,
    tile: &TileDescriptor,
    longitude_bounds: Option<(f64, f64)>,
    mut visit: impl FnMut(&[(f64, f64)]) -> bool,
) -> bool {
    let mut rings = ProjectedRings::default();
    let ProjectedCell::Polygons { count } =
        project_cell_polygons(grid, cell, tile, longitude_bounds, &mut rings)
    else {
        return false;
    };
    for copy in 0..count {
        if !visit(rings.ring(copy)) {
            return false;
        }
    }
    true
}

/// The highest tile index from `from` on whose footprint may overlap `cell`.
pub(super) fn last_overlapping_tile(
    mosaic: &MosaicReader,
    grid: GridKind,
    cell: u64,
    from: usize,
) -> usize {
    let Some([west, south, east, north]) = grid.wgs84_bbox(cell) else {
        return mosaic.tiles.len() - 1;
    };
    let mut last = from;
    for (idx, tile) in mosaic.tiles.iter().enumerate().skip(from + 1) {
        let [t_west, t_south, t_east, t_north] =
            tile.crs_transformer.rejection_bounds(tile.bounds_wgs84);
        let lat_overlap = south <= t_north && north >= t_south;
        // Boxes that cross the antimeridian are taken to overlap in longitude.
        let lon_overlap = west > east || t_west > t_east || (west <= t_east && east >= t_west);
        if lat_overlap && lon_overlap {
            last = idx;
        }
    }
    last
}
