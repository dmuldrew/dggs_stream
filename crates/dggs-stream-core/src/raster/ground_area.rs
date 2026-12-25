//! Ellipsoidal ground areas of raster pixels: in closed form for north-up WGS84 rasters
//! ([`wgs84_pixel_area`]) and, for projected, rotated and sheared ones, by integrating each
//! pixel's outline in an equal-area projection ([`PixelAreas`]).

use std::cell::{Cell, RefCell};

use crate::crs::transformer::CrsTransformer;
use crate::error::{DggsStreamError, Result};
use crate::raster::geotransform::GeoTransform;

const WGS84_A: f64 = 6_378_137.0;
const WGS84_F: f64 = 1.0 / 298.257_223_563;
const WGS84_E2: f64 = WGS84_F * (2.0 - WGS84_F);

/// Latitude overshoot past a pole, in degrees, treated as rounding error in a
/// pixel edge computed from the geotransform (about 0.1 mm on the ground).
const POLE_TOLERANCE_DEG: f64 = 1e-9;

fn invalid(message: &str) -> DggsStreamError {
    DggsStreamError::InvalidParameter(format!("invalid WGS84 footprint: {message}"))
}

/// The integral of `cos(phi) / (1 - e^2 sin^2(phi))^2` from `south` to `north` (degrees):
/// a WGS84 zone's area per radian of longitude, over `a^2 (1 - e^2)`.
fn latitude_integral(south: f64, north: f64) -> f64 {
    // Express the antiderivative difference using
    // sin(north)-sin(south) so small pixels do not subtract near-equal areas.
    let span = (north - south).to_radians();
    let midpoint = (north + south) * 0.5;
    let cos_mid = if midpoint > 45.0 {
        (((90.0 - north) + (90.0 - south)) * 0.5).to_radians().sin()
    } else if midpoint < -45.0 {
        (((90.0 + north) + (90.0 + south)) * 0.5).to_radians().sin()
    } else {
        midpoint.to_radians().cos()
    };
    let sin_difference = 2.0 * cos_mid * (span * 0.5).sin();
    let u = south.to_radians().sin();
    let v = north.to_radians().sin();
    let cross = 1.0 - WGS84_E2 * u * v;
    let e = WGS84_E2.sqrt();
    let t = e * sin_difference / cross;
    let atanh_ratio = if t == 0.0 { 1.0 } else { t.atanh() / t };
    let rational = (1.0 + WGS84_E2 * u * v) / ((1.0 - WGS84_E2 * u * u) * (1.0 - WGS84_E2 * v * v));
    0.5 * sin_difference * (rational + atanh_ratio / cross)
}

/// Area in square meters of a WGS84 rectangle bounded by meridians and parallels.
///
/// Longitude and latitude are degrees. Longitudes must lie in [-180, 180]; an
/// east longitude smaller than west denotes a crossing of the antimeridian.
/// A full longitude band is expressed as west = -180 and east = 180. Latitude
/// must satisfy -90 <= south < north <= 90. Empty and ambiguous zero-width
/// rectangles are rejected. The footprint edges follow parallels, not geodesics.
pub fn wgs84_rectangle_area(west: f64, south: f64, east: f64, north: f64) -> Result<f64> {
    if ![west, south, east, north].iter().all(|v| v.is_finite()) {
        return Err(invalid("coordinates must be finite"));
    }
    if !(-180.0..=180.0).contains(&west) || !(-180.0..=180.0).contains(&east) {
        return Err(invalid("longitude must be in [-180, 180]"));
    }
    if south < -90.0 || north > 90.0 || south >= north {
        return Err(invalid(
            "latitude bounds must satisfy -90 <= south < north <= 90",
        ));
    }
    let mut width = east - west;
    if width < 0.0 {
        width += 360.0;
    }
    if width <= 0.0 {
        return Err(invalid("longitude width must be positive"));
    }

    let integral = latitude_integral(south, north);
    Ok(WGS84_A * WGS84_A * (1.0 - WGS84_E2) * width.to_radians() * integral)
}

/// Area of a pixel from a north-up, axis-aligned WGS84 geographic transform.
///
/// The caller must establish that the raster CRS is WGS84. Longitudes may use
/// a 0..360 representation, but pixel widths must be in (0, 360] degrees.
/// Rotated, sheared, west-up and south-up transforms are rejected.
pub fn wgs84_pixel_area(gt: &GeoTransform, col: usize, row: usize) -> Result<f64> {
    if ![gt.a, gt.b, gt.c0, gt.d, gt.e, gt.f0]
        .iter()
        .all(|v| v.is_finite())
        || gt.b != 0.0
        || gt.d != 0.0
        || !(gt.a > 0.0 && gt.a <= 360.0)
        || gt.e >= 0.0
    {
        return Err(invalid(
            "expected a finite north-up, axis-aligned transform",
        ));
    }
    let west_unwrapped = gt.c0 + col as f64 * gt.a;
    // Both edges come straight from their row indices, so the error of one
    // edge is not carried into the next.
    let north = gt.f0 + row as f64 * gt.e;
    let south = gt.f0 + (row as f64 + 1.0) * gt.e;
    if !west_unwrapped.is_finite() || !north.is_finite() || !south.is_finite() {
        return Err(invalid("pixel coordinates are not finite"));
    }
    // A raster that nominally ends at a pole can overshoot it by rounding.
    let snap = |lat: f64| {
        if (90.0..=90.0 + POLE_TOLERANCE_DEG).contains(&lat) {
            90.0
        } else if (-90.0 - POLE_TOLERANCE_DEG..=-90.0).contains(&lat) {
            -90.0
        } else {
            lat
        }
    };
    let (north, south) = (snap(north), snap(south));
    if gt.a == 360.0 {
        return wgs84_rectangle_area(-180.0, south, 180.0, north);
    }
    let west = (west_unwrapped + 180.0).rem_euclid(360.0) - 180.0;
    let east_unwrapped = west + gt.a;
    let east = if east_unwrapped > 180.0 {
        east_unwrapped - 360.0
    } else {
        east_unwrapped
    };
    wgs84_rectangle_area(west, south, east, north)
}

/// Outlines are refined until halving their edges changes the area by at most this
/// fraction.
const OUTLINE_TOLERANCE: f64 = 1e-9;
/// Most pieces an edge of a pixel is cut into.
const MAX_EDGE_PIECES: usize = 64;
/// Pixels whose areas are kept and interpolated together, along a row.
const AREA_SEGMENT: usize = 64;

/// Point `(lon, lat)` in the Lambert azimuthal equal-area projection of the WGS84
/// ellipsoid centered on the north or south pole, in meters. It keeps areas exactly and is
/// smooth everywhere but at the opposite pole, so an outline crossing the antimeridian or
/// enclosing the pole needs no special case.
fn polar_equal_area(lon: f64, lat: f64, north: bool) -> Option<(f64, f64)> {
    let lat = if north { lat } else { -lat };
    if !lon.is_finite() || !(-90.0..=90.0 + POLE_TOLERANCE_DEG).contains(&lat) {
        return None;
    }
    let cap = latitude_integral(lat.min(90.0), 90.0);
    let radius = WGS84_A * (2.0 * (1.0 - WGS84_E2) * cap).max(0.0).sqrt();
    let (sin, cos) = lon.to_radians().sin_cos();
    Some((radius * sin, radius * cos))
}

/// Ellipsoidal area in m² of pixel `(col, row)`, whose edges are straight in the raster's
/// own coordinates, or `None` when part of its outline has no WGS84 position.
///
/// The outline is followed in an equal-area projection, each piece of an edge as the
/// parabola through its ends and middle, and refined until the area settles.
fn outline_area(gt: &GeoTransform, crs: &CrsTransformer, col: f64, row: f64) -> Option<f64> {
    let wgs84 = |dc: f64, dr: f64| {
        let (x, y) = gt.pixel_to_coord(col + dc, row + dr);
        crs.transform_point(x, y).ok()
    };
    let north = wgs84(0.5, 0.5)?.1 >= 0.0;
    let point = |dc: f64, dr: f64| {
        let (lon, lat) = wgs84(dc, dr)?;
        polar_equal_area(lon, lat, north)
    };
    let origin = point(0.0, 0.0)?;
    let around = |pieces: usize| -> Option<f64> {
        let step = 1.0 / pieces as f64;
        let mut twice = 0.0;
        let mut from = (0.0, 0.0);
        for (c0, r0, dc, dr) in [
            (0.0, 0.0, 1.0, 0.0),
            (1.0, 0.0, 0.0, 1.0),
            (1.0, 1.0, -1.0, 0.0),
            (0.0, 1.0, 0.0, -1.0),
        ] {
            for i in 0..pieces {
                let at = |t: f64| {
                    let (x, y) = point(c0 + dc * t, r0 + dr * t)?;
                    Some((x - origin.0, y - origin.1))
                };
                let mid = at((i as f64 + 0.5) * step)?;
                let to = at(if i + 1 == pieces {
                    1.0
                } else {
                    (i + 1) as f64 * step
                })?;
                twice += from.0 * to.1 - to.0 * from.1;
                // A parabola cuts off 4/3 of the triangle through its ends and middle.
                twice += 4.0 / 3.0
                    * ((mid.0 - from.0) * (to.1 - from.1) - (to.0 - from.0) * (mid.1 - from.1));
                from = to;
            }
        }
        Some(0.5 * twice.abs())
    };
    let mut pieces = 1;
    let mut area = around(pieces)?;
    while pieces < MAX_EDGE_PIECES {
        pieces *= 2;
        let finer = around(pieces)?;
        // Coordinates carry about a nanometer of rounding, which only matters for pixels
        // well below a meter.
        let settled = (finer - area).abs() <= OUTLINE_TOLERANCE * finer + 1e-8 * finer.sqrt();
        area = finer;
        if settled {
            break;
        }
    }
    (area.is_finite() && area > 0.0).then_some(area)
}

/// A row and the areas of its pixels in one run of [`AREA_SEGMENT`] columns.
type RowSegment = (usize, Box<[f64; AREA_SEGMENT]>);

/// The ellipsoidal ground area of each pixel of a raster in any supported CRS.
///
/// North-up WGS84 pixels are exact ellipsoidal rectangles ([`wgs84_pixel_area`]). Any other
/// pixel is the region bounded by its four edges, straight in the raster's coordinates and
/// taken to WGS84; its area is measured to about one part in 10⁹ (a few parts in 10⁸ for
/// pixels of a meter, where coordinate rounding dominates). Areas along a row are
/// interpolated between measured pixels where a check of the interpolation holds to the
/// same tolerance, and measured one by one elsewhere.
pub struct PixelAreas<'a> {
    gt: &'a GeoTransform,
    crs: &'a CrsTransformer,
    north_up: bool,
    /// The row last read of a north-up WGS84 raster and the area of its pixels.
    row_area: Cell<Option<(usize, f64)>>,
    /// The row and areas last read in each run of [`AREA_SEGMENT`] columns.
    cached: RefCell<Vec<Option<RowSegment>>>,
}

impl<'a> PixelAreas<'a> {
    /// The pixel areas of a raster with `gt` in `crs`.
    pub fn new(gt: &'a GeoTransform, crs: &'a CrsTransformer) -> Self {
        Self {
            gt,
            crs,
            north_up: is_north_up_wgs84(gt, crs),
            row_area: Cell::new(None),
            cached: RefCell::default(),
        }
    }

    /// The area of pixel `(col, row)` in m². Fails when part of its outline lies outside
    /// the CRS's domain or beyond a pole.
    pub fn pixel_area(&self, col: usize, row: usize) -> Result<f64> {
        if self.north_up {
            // The pixels of a row differ in longitude alone, so all have the first one's area.
            if let Some((at, area)) = self.row_area.get() {
                if at == row {
                    return Ok(area);
                }
            }
            let area = wgs84_pixel_area(self.gt, 0, row)?;
            self.row_area.set(Some((row, area)));
            return Ok(area);
        }
        let segment = col / AREA_SEGMENT;
        let mut cached = self.cached.borrow_mut();
        if cached.len() <= segment {
            cached.resize_with(segment + 1, || None);
        }
        let area = match &mut cached[segment] {
            Some((at, areas)) if *at == row => areas[col % AREA_SEGMENT],
            entry => {
                let mut areas = entry
                    .take()
                    .map_or_else(|| Box::new([0.0; AREA_SEGMENT]), |(_, areas)| areas);
                self.fill_row((segment * AREA_SEGMENT) as i64, row as i64, &mut areas[..]);
                entry.insert((row, areas)).1[col % AREA_SEGMENT]
            }
        };
        if area.is_nan() {
            return Err(undefined_outline(col as i64, row as i64));
        }
        Ok(area)
    }

    /// The areas of the pixels of `row` from `first_col` on; NaN where an outline has no
    /// WGS84 position.
    fn fill_row(&self, first_col: i64, row: i64, out: &mut [f64]) {
        let measure = |i: usize| {
            outline_area(self.gt, self.crs, first_col as f64 + i as f64, row as f64)
                .unwrap_or(f64::NAN)
        };
        let mut stack = vec![(0, out.len())];
        while let Some((start, end)) = stack.pop() {
            let len = end - start;
            if len <= 6 {
                for (i, area) in out[start..end].iter_mut().enumerate() {
                    *area = measure(start + i);
                }
                continue;
            }
            // The parabola through three pixels must predict two more.
            let last = end - 1;
            let nodes = [start, start + (last - start) / 2, last];
            let values = nodes.map(measure);
            let parabola = |i: usize| {
                let x = i as f64;
                let [a, b, c] = nodes.map(|n| n as f64);
                values[0] * (x - b) * (x - c) / ((a - b) * (a - c))
                    + values[1] * (x - a) * (x - c) / ((b - a) * (b - c))
                    + values[2] * (x - a) * (x - b) / ((c - a) * (c - b))
            };
            let holds = [start + len / 4, start + 3 * len / 4].iter().all(|&i| {
                let area = measure(i);
                (parabola(i) - area).abs() <= OUTLINE_TOLERANCE * area + 1e-7 * area.sqrt()
            });
            if holds {
                for (i, area) in out[start..end].iter_mut().enumerate() {
                    *area = parabola(start + i);
                }
            } else {
                stack.push((start, nodes[1]));
                stack.push((nodes[1], end));
            }
        }
    }
}

/// Whether pixels are exact ellipsoidal rectangles: north-up in longitude and latitude.
pub(crate) fn is_north_up_wgs84(gt: &GeoTransform, crs: &CrsTransformer) -> bool {
    matches!(crs, CrsTransformer::Wgs84Identity)
        && gt.b == 0.0
        && gt.d == 0.0
        && gt.a > 0.0
        && gt.e < 0.0
}

pub(crate) fn undefined_outline(col: i64, row: i64) -> DggsStreamError {
    DggsStreamError::InvalidParameter(format!(
        "the ground area of pixel (column {col}, row {row}) is undefined: part of its outline \
         lies outside the raster's CRS or beyond a pole"
    ))
}

/// The pixel areas of a window and the pixels around it, for overlaps with parts of pixels.
pub(crate) struct PixelAreaWindow {
    first_col: i64,
    first_row: i64,
    stride: usize,
    /// Row-major, with one pixel of margin on every side; NaN where undefined.
    areas: Vec<f64>,
}

impl PixelAreaWindow {
    pub(crate) fn new(
        gt: &GeoTransform,
        crs: &CrsTransformer,
        rows: std::ops::Range<u32>,
        cols: std::ops::Range<u32>,
    ) -> Self {
        use rayon::prelude::*;
        let (first_col, first_row) = (i64::from(cols.start) - 1, i64::from(rows.start) - 1);
        let stride = cols.len() + 2;
        let mut areas = vec![0.0; stride * (rows.len() + 2)];
        areas
            .par_chunks_mut(stride)
            .enumerate()
            .for_each(|(i, row)| {
                PixelAreas::new(gt, crs).fill_row(first_col, first_row + i as i64, row);
            });
        Self {
            first_col,
            first_row,
            stride,
            areas,
        }
    }

    fn at(&self, col: i64, row: i64) -> f64 {
        self.areas[(row - self.first_row) as usize * self.stride + (col - self.first_col) as usize]
    }

    /// The area in m² of the part of pixel `(col, row)` with these planar moments: its
    /// fraction of the pixel and the integrals of the column and row offsets from the
    /// pixel's center. The area density is taken as linear across the pixel, with the
    /// slope of the neighboring pixels' areas, so the parts of a pixel sum to the whole.
    /// NaN where the pixel's area is undefined.
    pub(crate) fn part(&self, col: i64, row: i64, (fraction, mx, my): (f64, f64, f64)) -> f64 {
        let area = self.at(col, row);
        if fraction >= 1.0 || area.is_nan() {
            return area;
        }
        let slope = |before: f64, after: f64| match (before.is_nan(), after.is_nan()) {
            (false, false) => 0.5 * (after - before),
            (true, false) => after - area,
            (false, true) => area - before,
            (true, true) => 0.0,
        };
        let gx = slope(self.at(col - 1, row), self.at(col + 1, row));
        let gy = slope(self.at(col, row - 1), self.at(col, row + 1));
        gy.mul_add(my, gx.mul_add(mx, area * fraction))
            .clamp(0.0, area)
    }
}

/// Ellipsoidal area integrals along a directed edge segment ascending from
/// `y0` to `y1` (`y0 < y1`, in pixel-row coordinates) with local column coordinates
/// `rx0` at `y0` and `rx1` at `y1` (in `[0, 1]` relative to pixel column `c`).
///
/// Returns `(local_m2, full_m2)` where:
/// - `local_m2` is the ellipsoidal area inside `[c, c + 1] x [y0, y1]` to the
///   right of the segment (`∫_{y0}^{y1} (1 - rx(y)) * w(y) dy`), and
/// - `full_m2` is the ellipsoidal area of the unit-width strip `[c, c + 1] x [y0, y1]`
///   (`∫_{y0}^{y1} w(y) dy`).
pub(crate) fn segment_ellipsoidal_integrals(
    gt: &GeoTransform,
    rx0: f64,
    y0: f64,
    rx1: f64,
    y1: f64,
) -> (f64, f64) {
    let dy = y1 - y0;
    if dy <= 0.0 || !dy.is_finite() {
        return (0.0, 0.0);
    }
    let drx = rx1 - rx0;
    // Four-point Gauss-Legendre quadrature on segments of at most five degrees,
    // matching the per-polygon reference used in tests.
    let n = ((dy * gt.e).abs() / 5.0).ceil().max(1.0) as usize;
    let half = 0.5 / n as f64;
    let mut local = 0.0;
    let mut full = 0.0;
    for i in 0..n {
        let mid = (2 * i + 1) as f64 * half;
        for (node, weight) in [
            (0.3399810435848563, 0.6521451548625461),
            (0.8611363115940526, 0.3478548451374538),
        ] {
            for t in [mid - half * node, mid + half * node] {
                let lat =
                    gt.e.mul_add(dy.mul_add(t, y0), gt.f0)
                        .to_radians()
                        .clamp(-std::f64::consts::FRAC_PI_2, std::f64::consts::FRAC_PI_2);
                let sin_lat = lat.sin();
                let d = 1.0 - WGS84_E2 * sin_lat * sin_lat;
                let w = dy * half * weight * lat.cos() / (d * d);
                let rx = drx.mul_add(t, rx0).clamp(0.0, 1.0);
                full += w;
                local += (1.0 - rx) * w;
            }
        }
    }
    let scale = WGS84_A.powi(2) * (1.0 - WGS84_E2) * gt.a.to_radians() * (-gt.e).to_radians();
    ((local * scale).max(0.0), (full * scale).max(0.0))
}

/// Test-only reference: per-polygon Green's-theorem areas the span clipper is
/// checked against.
#[cfg(test)]
pub(crate) mod reference {
    use super::{GeoTransform, WGS84_A, WGS84_E2};

    /// Pixel fraction and ellipsoidal area of a clipped, straight-edged polygon in
    /// pixel coordinates. The caller has validated a north-up EPSG:4326 transform.
    /// Green's theorem gives both areas as an edge integral of (x - origin) dy,
    /// with an additional latitude-dependent surface density for the physical area.
    pub(crate) fn clipped_pixel_area(gt: &GeoTransform, polygon: &[(f64, f64)]) -> (f64, f64) {
        let Some(&(origin, _)) = polygon.first() else {
            return (0.0, 0.0);
        };
        let mut previous = polygon[polygon.len() - 1];
        let mut fraction = 0.0;
        let mut area = 0.0;
        for &(x1, y1) in polygon {
            let (x0, y0) = previous;
            previous = (x1, y1);
            let dy = y1 - y0;
            if dy == 0.0 {
                continue;
            }
            let left = x0 - origin;
            let dx = x1 - x0;
            fraction += (left + 0.5 * dx) * dy;
            // Four-point Gauss-Legendre quadrature on segments of at most five
            // degrees. Longitude varies linearly along each clipped edge.
            let n = ((dy * gt.e).abs() / 5.0).ceil().max(1.0) as usize;
            let half = 0.5 / n as f64;
            for i in 0..n {
                let mid = (2 * i + 1) as f64 * half;
                for (node, weight) in [
                    (0.3399810435848563, 0.6521451548625461),
                    (0.8611363115940526, 0.3478548451374538),
                ] {
                    for t in [mid - half * node, mid + half * node] {
                        let lat = gt.e.mul_add(dy.mul_add(t, y0), gt.f0).to_radians();
                        let d = 1.0 - WGS84_E2 * lat.sin().powi(2);
                        area += dy * half * weight * dx.mul_add(t, left) * lat.cos() / (d * d);
                    }
                }
            }
        }
        let scale = WGS84_A.powi(2) * (1.0 - WGS84_E2) * gt.a.to_radians() * (-gt.e).to_radians();
        (fraction.abs().min(1.0), area.abs() * scale)
    }
}

#[cfg(test)]
mod tests {
    use super::reference::clipped_pixel_area;
    use super::*;

    #[test]
    fn partial_triangle_area_matches_latitude_strip_integration() {
        for north in [5.0, 85.0] {
            let gt = GeoTransform::from_gdal_array([179.0, 2.0, 0.0, north, 0.0, -10.0]);
            // The diagonal splits the pixel into two equal planar fractions.
            let triangle = [(0.0, 0.0), (1.0, 0.0), (0.0, 1.0)];
            let (fraction, measured) = clipped_pixel_area(&gt, &triangle);
            assert_eq!(fraction, 0.5);
            // Independent Simpson integration of horizontal strip width times
            // the meridional and prime-vertical radii of curvature.
            let n = 1024;
            let expected: f64 = (0..=n)
                .map(|i| {
                    let t = f64::from(i) / f64::from(n);
                    let phi = (north - 10.0 * t).to_radians();
                    let q = 1.0 - WGS84_E2 * phi.sin().powi(2);
                    let meridian = WGS84_A * (1.0 - WGS84_E2) / q.powf(1.5);
                    let parallel = WGS84_A * phi.cos() / q.sqrt();
                    let weight = if i == 0 || i == n {
                        1.0
                    } else if i % 2 == 0 {
                        2.0
                    } else {
                        4.0
                    };
                    weight * (2.0 * (1.0 - t)).to_radians() * parallel * meridian
                })
                .sum::<f64>()
                * 10.0_f64.to_radians()
                / f64::from(3 * n);
            assert!((measured / expected - 1.0).abs() < 2e-13);
            let (_, other) = clipped_pixel_area(&gt, &[(1.0, 1.0), (1.0, 0.0), (0.0, 1.0)]);
            let full = wgs84_pixel_area(&gt, 0, 0).unwrap();
            assert!(((measured + other) / full - 1.0).abs() < 2e-13);
            if north > 80.0 {
                assert!(measured < 0.45 * full);
            }
        }
    }

    #[test]
    fn pixels_of_a_north_up_row_share_one_area() {
        let gt = GeoTransform::from_gdal_array([170.0, 0.1, 0.0, 60.0, 0.0, -0.1]);
        let areas = PixelAreas::new(&gt, &CrsTransformer::Wgs84Identity);
        for (col, row) in [(0, 0), (150, 0), (3, 7), (199, 7), (3, 0)] {
            let area = areas.pixel_area(col, row).unwrap();
            assert_eq!(area, areas.pixel_area(0, row).unwrap());
            let own = wgs84_pixel_area(&gt, col, row).unwrap();
            assert!((area / own - 1.0).abs() < 1e-11);
        }
        assert!(areas.pixel_area(0, 1600).is_err());
    }

    #[test]
    fn pixel_edges_tolerate_rounding_at_the_poles_only() {
        // 0.05° rows from 90°N: accumulating one step at a time from row 3599
        // gives a southern edge of -90.00000000000001.
        let global = GeoTransform::from_gdal_array([-180.0, 0.05, 0.0, 90.0, 0.0, -0.05]);
        assert!(wgs84_pixel_area(&global, 7199, 3599).unwrap() > 0.0);
        assert!(wgs84_pixel_area(&global, 0, 0).unwrap() > 0.0);
        // Non-binary steps whose last edge rounds just past the South Pole.
        for (step, rows) in [(0.15, 2usize), (0.01, 2), (0.03, 7)] {
            let north = -90.0 + rows as f64 * step;
            let gt = GeoTransform::from_gdal_array([0.0, step, 0.0, north, 0.0, -step]);
            let area = wgs84_pixel_area(&gt, 0, rows - 1).unwrap();
            let edge = north + (rows - 1) as f64 * -step;
            let expected = wgs84_rectangle_area(0.0, -90.0, step, edge).unwrap();
            assert!(
                (area - expected).abs() <= expected * 1e-9,
                "{step}: {area} vs {expected}"
            );
        }
        // A footprint materially beyond a pole is still rejected.
        let past_south = GeoTransform::from_gdal_array([0.0, 0.1, 0.0, -89.95, 0.0, -0.1]);
        assert!(wgs84_pixel_area(&past_south, 0, 0).is_err());
        let past_north = GeoTransform::from_gdal_array([0.0, 0.1, 0.0, 90.05, 0.0, -0.1]);
        assert!(wgs84_pixel_area(&past_north, 0, 0).is_err());
    }

    #[test]
    fn ellipsoidal_area_matches_high_precision_reference() {
        // Independent 70-digit mpmath evaluation of the ellipsoidal surface
        // integral with WGS84 a=6378137 and 1/f=298.257223563.
        let cases = [
            (0.0, 0.0, 1.0, 1.0, 12_308_463_893.975_353),
            (0.0, 59.0, 1.0, 60.0, 6_309_805_669.030_524),
            (0.0, 89.0, 1.0, 90.0, 108_866_681.636_207_67),
            (179.5, -1.0, -179.5, 1.0, 24_616_927_787.950_706),
            (-180.0, -90.0, 180.0, 90.0, 510_065_621_724_088.5),
            (
                0.0,
                89.999_999,
                0.000_001,
                90.0,
                1.088_696_687_240_833_9e-10,
            ),
        ];
        for (west, south, east, north, expected) in cases {
            let actual = wgs84_rectangle_area(west, south, east, north).unwrap();
            assert!(
                (actual - expected).abs() <= expected * 1e-8,
                "{west} {south} {east} {north}: {actual} vs {expected}"
            );
        }
    }

    #[test]
    fn pixel_area_wraps_longitudes_and_rejects_unsupported_geometry() {
        let mut gt = GeoTransform::from_gdal_array([179.5, 1.0, 0.0, 1.0, 0.0, -2.0]);
        let expected = wgs84_rectangle_area(179.5, -1.0, -179.5, 1.0).unwrap();
        assert!((wgs84_pixel_area(&gt, 0, 0).unwrap() - expected).abs() < 1e-5);
        gt.c0 = -180.5;
        assert!((wgs84_pixel_area(&gt, 0, 0).unwrap() - expected).abs() < 1e-5);
        gt.b = 0.01;
        assert!(wgs84_pixel_area(&gt, 0, 0).is_err());
        gt.b = 0.0;
        gt.e = 1.0;
        assert!(wgs84_pixel_area(&gt, 0, 0).is_err());
    }

    #[test]
    fn rejects_invalid_bounds_and_preserves_area_additivity() {
        for (west, south, east, north) in [
            (0.0, -91.0, 1.0, 0.0),
            (0.0, 1.0, 1.0, 1.0),
            (0.0, 0.0, 0.0, 1.0),
            (180.0, 0.0, -180.0, 1.0),
            (f64::NAN, 0.0, 1.0, 1.0),
        ] {
            assert!(wgs84_rectangle_area(west, south, east, north).is_err());
        }
        let whole = wgs84_rectangle_area(-1.0, 10.0, 1.0, 12.0).unwrap();
        let parts = wgs84_rectangle_area(-1.0, 10.0, 1.0, 11.0).unwrap()
            + wgs84_rectangle_area(-1.0, 11.0, 1.0, 12.0).unwrap();
        assert!((whole - parts).abs() < whole * 1e-14);
    }

    #[test]
    fn segment_ellipsoidal_integrals_match_clipped_pixel_and_strip() {
        for north in [5.0, 85.0] {
            let gt = GeoTransform::from_gdal_array([179.0, 2.0, 0.0, north, 0.0, -10.0]);
            let full = wgs84_pixel_area(&gt, 0, 0).unwrap();
            // Triangle (0,0)-(1,0)-(0,1): only edge (1,0)->(0,1) slopes across the pixel,
            // and the left edge (0,1)->(0,0) has rx=0 so right-of-segment area is `full` minus
            // the area to the right of (1,0)->(0,1).
            let (diag_local, strip) = segment_ellipsoidal_integrals(&gt, 1.0, 0.0, 0.0, 1.0);
            assert!((strip / full - 1.0).abs() < 1e-12);
            let triangle_m2 = strip - diag_local;
            let (_, expected) = clipped_pixel_area(&gt, &[(0.0, 0.0), (1.0, 0.0), (0.0, 1.0)]);
            assert!((triangle_m2 / expected - 1.0).abs() < 1e-13);

            // Sub-row segment with positive slope.
            let (sub_local, sub_strip) = segment_ellipsoidal_integrals(&gt, 0.25, 0.2, 0.75, 0.8);
            let (_, expected_right) =
                clipped_pixel_area(&gt, &[(0.25, 0.2), (1.0, 0.2), (1.0, 0.8), (0.75, 0.8)]);
            let (_, expected_left) =
                clipped_pixel_area(&gt, &[(0.0, 0.2), (0.25, 0.2), (0.75, 0.8), (0.0, 0.8)]);
            assert!((sub_local / expected_right - 1.0).abs() < 1e-13);
            assert!(((sub_strip - sub_local) / expected_left - 1.0).abs() < 1e-13);
        }
    }

    #[test]
    fn parts_of_a_pixel_weigh_its_ground_by_the_slope_of_its_neighbors() {
        // The pixel (5, 7) and the eight around it.
        let window = |areas: [f64; 9]| PixelAreaWindow {
            first_col: 4,
            first_row: 6,
            stride: 3,
            areas: areas.to_vec(),
        };
        // Areas grow by 10 a column and 20 a row.
        let plane: [f64; 9] =
            std::array::from_fn(|i| 100.0 + 10.0 * (i % 3) as f64 + 20.0 * (i / 3) as f64);
        let nan = |holes: &[usize]| {
            let mut areas = plane;
            holes.iter().for_each(|&i| areas[i] = f64::NAN);
            window(areas)
        };
        // The right half: a half of the pixel, whose center lies a quarter pixel right.
        let (right, left) = ((0.5, 0.125, 0.0), (0.5, -0.125, 0.0));
        let (lower, upper) = ((0.5, 0.0, 0.125), (0.5, 0.0, -0.125));
        // A neighbor whose area is undefined leaves the slope to the other one.
        for holes in [&[][..], &[3], &[5], &[1], &[7], &[3, 7]] {
            let window = nan(holes);
            assert_eq!(window.part(5, 7, right), 66.25, "{holes:?}");
            assert_eq!(window.part(5, 7, left), 63.75, "{holes:?}");
            assert_eq!(window.part(5, 7, lower), 67.5, "{holes:?}");
            assert_eq!(window.part(5, 7, upper), 62.5, "{holes:?}");
            assert_eq!(window.part(5, 7, (1.0, 0.0, 0.0)), 130.0);
        }
        let alone = nan(&[0, 1, 2, 3, 5, 6, 7, 8]);
        assert_eq!(alone.part(5, 7, right), 65.0);
        assert!(nan(&[4]).part(5, 7, right).is_nan());
        assert!(nan(&[4]).part(5, 7, (1.0, 0.0, 0.0)).is_nan());
        // A sliver never has less than nothing, nor more than the pixel.
        assert_eq!(nan(&[]).part(5, 7, (0.001, -0.125, 0.0)), 0.0);
        assert_eq!(nan(&[]).part(5, 7, (0.999, 0.125, 0.0)), 130.0);
    }
}
