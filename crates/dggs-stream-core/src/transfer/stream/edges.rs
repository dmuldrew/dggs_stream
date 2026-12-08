//! Sample a grid side in its native geometry and measure its curvature after
//! projection into raster pixels.
use super::{to_pixel_raw, GridKind, TileDescriptor};
use crate::grid::{healpix_decode, wrap_lon_180};

type Point = (f64, f64);
const TOLERANCE: f64 = 1.0 / 64.0;
const MAX_DEPTH: u8 = 12;

/// Cheap upper bound for small great-circle edges on an axis-aligned geographic
/// raster. With unit angular speed, |lat''| <= tan(m) and |lon''| <=
/// 2 tan(m)/cos(m), where m bounds absolute latitude on the arc. Linear
/// interpolation of a function with bounded second derivative errs by at most
/// length²/8 times that bound. Other edge models and CRSs use sampled tracing.
pub(super) fn corners_suffice(grid: GridKind, corners: &[Point], tile: &TileDescriptor) -> bool {
    use crate::crs::transformer::CrsTransformer;
    let gt = &tile.reader.metadata.geotransform;
    if !grid.has_geodesic_edges()
        || gt.b != 0.0
        || gt.d != 0.0
        || !matches!(tile.crs_transformer, CrsTransformer::Wgs84Identity)
    {
        return false;
    }
    let mut length = 0.0_f64;
    let mut latitude = 0.0_f64;
    let mut prev = corners[corners.len() - 1];
    for &p in corners {
        // A meridian plus a parallel gives an upper bound on arc length.
        length = length.max((p.1 - prev.1).abs() + wrap_lon_180(p.0 - prev.0).abs());
        latitude = latitude.max(p.1.abs());
        prev = p;
    }
    let m = (latitude + length * 0.5).to_radians();
    if m >= std::f64::consts::FRAC_PI_2 {
        return false;
    }
    let bound = length.to_radians().powi(2) * m.tan() / 8.0;
    bound.to_degrees() * (2.0 / (m.cos() * gt.a)).hypot(1.0 / gt.e) < TOLERANCE
}

/// Conservative window-level check for [`corners_suffice`]: returns `true` only when
/// every cell at `resolution` overlapping `bbox = [west, south, east, north]` on `tile`
/// is guaranteed to deviate by less than [`TOLERANCE`] pixels from its straight `(lon, lat)`
/// corner chord, avoiding per-cell trig or sampled edge tracing in the hot loop.
pub(super) fn window_corners_suffice(
    grid: GridKind,
    resolution: u8,
    tile: &TileDescriptor,
    bbox: [f64; 4],
) -> bool {
    use crate::crs::transformer::CrsTransformer;
    let [_, south, _, north] = bbox;
    let gt = &tile.reader.metadata.geotransform;
    if gt.b != 0.0
        || gt.d != 0.0
        || !matches!(tile.crs_transformer, CrsTransformer::Wgs84Identity)
        || !(south.is_finite() && north.is_finite())
    {
        return false;
    }
    let r_deg = grid.spec().max_cell_radius_deg(resolution);
    let max_lat = south.abs().max(north.abs()) + 2.0 * r_deg;
    match grid {
        GridKind::H3 | GridKind::S2 => {
            if max_lat >= 89.0 {
                return false;
            }
            let cos_lat = max_lat.to_radians().cos();
            if cos_lat <= 0.0 {
                return false;
            }
            // Upper bound on `|dlat| + |dlon|` for any geodesic edge of angular length <= 2*r_deg
            // within `|lat| <= max_lat`.
            let length = 2.0 * r_deg * (1.0 + 1.0 / cos_lat);
            let m = (max_lat + length * 0.5).to_radians();
            if m >= std::f64::consts::FRAC_PI_2 {
                return false;
            }
            let bound = length.to_radians().powi(2) * m.tan() / 8.0;
            bound.to_degrees() * (2.0 / (m.cos() * gt.a)).hypot(1.0 / gt.e) < TOLERANCE
        }
        GridKind::A5 => {
            // A5 edges are straight in the planar dodecahedron face. Away from a face
            // centre the inverse projection is smooth, so an edge of ground length `L`
            // (degrees) leaves its chord by at most `L^2 * (C1 + C2 / d)`, where `d` is
            // the edge's distance from the nearest face centre: towards a centre the map
            // turns polar and its azimuthal warp curves edges like `1 / d`. Through a
            // centre the error is only linear, `C_LIN * L`. Dense sampling of every
            // face at resolutions 12..=18 measured `C1 = 0.047`, `C2 = 0.048`,
            // `C_LIN = 0.017` and edges of at most `0.93 r`; the constants below double
            // the curvature terms and use `L <= r`.
            const C1: f64 = 0.1;
            const C2: f64 = 0.1;
            const C_LIN: f64 = 0.035;
            if resolution < 2 || max_lat >= 88.0 {
                return false;
            }
            let cos_m = max_lat.to_radians().cos();
            let length = r_deg;
            // Cells reach at most `2 r` beyond the window.
            let d = a5_face_centre_distance(bbox) - 2.0 * r_deg;
            let linear = C_LIN * length;
            let dev = if d > 0.0 {
                linear.min(length * length * (C1 + C2 / d))
            } else {
                linear
            };
            // `dev` is in ground degrees: longitude stretches by `1 / cos(lat)`.
            dev * (1.0 / (cos_m * gt.a)).hypot(1.0 / gt.e) < TOLERANCE
        }
        GridKind::Healpix => {
            // In HEALPix projected coordinates, each cell edge has step `h = 2^(-resolution)`.
            // In the equatorial belt (`|lat| <= 41.81 deg`), `lon` is linear and
            // `|d^2 lat / dy^2| <= 4 / (5*sqrt(5)) < 1.1`. In the polar caps (`sigma = sqrt(3*(1 - sin|lat|))`),
            // `|lon''| <= pi * (h / sigma)^2` and `|lat''| <= 2 * h^2 / sigma`. Apply a 4x safety margin.
            const SAFETY: f64 = 4.0;
            if resolution < 2 || max_lat >= 88.0 {
                return false;
            }
            let h = 2.0_f64.powi(-i32::from(resolution));
            let (err_lat_rad, err_lon_rad) = if max_lat < 41.0 {
                (SAFETY * (h * h / 8.0) * 1.1, 0.0)
            } else {
                let sigma_min = (3.0 * (1.0 - max_lat.to_radians().sin())).sqrt();
                if sigma_min <= 4.0 * h {
                    return false;
                }
                (
                    SAFETY * (h * h / 8.0) * (1.1 + 2.0 / sigma_min),
                    SAFETY * (std::f64::consts::PI / 8.0) * (h / sigma_min).powi(2),
                )
            };
            (err_lon_rad.to_degrees() / gt.a).hypot(err_lat_rad.to_degrees() / gt.e) < TOLERANCE
        }
    }
}

/// The centres of the twelve A5 dodecahedron faces as `(lat, lon)` degrees (the
/// centres of the resolution-0 cells).
const A5_FACE_CENTRES: [(f64, f64); 12] = {
    const L: f64 = 26.667847646556126;
    [
        (90.0, -93.0),
        (-90.0, -93.0),
        (L, -165.0),
        (L, -93.0),
        (L, -21.0),
        (L, 51.0),
        (L, 123.0),
        (-L, -129.0),
        (-L, -57.0),
        (-L, 15.0),
        (-L, 87.0),
        (-L, 159.0),
    ]
};

/// Great-circle distance in degrees between two `(lat, lon)` points.
fn great_circle_deg(a: (f64, f64), b: (f64, f64)) -> f64 {
    let (p1, p2) = (a.0.to_radians(), b.0.to_radians());
    let dl = (a.1 - b.1).to_radians();
    let h = ((p2 - p1) * 0.5).sin().powi(2) + p1.cos() * p2.cos() * (dl * 0.5).sin().powi(2);
    (2.0 * h.sqrt().min(1.0).asin()).to_degrees()
}

/// Lower bound on the great-circle distance (degrees) from any point of the
/// longitude/latitude box `[west, south, east, north]` to the nearest A5 face centre.
fn a5_face_centre_distance([west, south, east, north]: [f64; 4]) -> f64 {
    let full_circle =
        !(west.is_finite() && east.is_finite()) || west > east || east - west >= 360.0;
    A5_FACE_CENTRES
        .iter()
        .map(|&(lat, lon)| {
            if full_circle || (lon - west).rem_euclid(360.0) <= east - west {
                // Within the longitude range the nearest point is on the centre's meridian.
                return (lat - lat.clamp(south, north)).abs();
            }
            // Otherwise it lies on a bounding meridian. Distance along a meridian is
            // unimodal, so its minimum is at the clamped foot of the perpendicular or
            // at an end of the segment.
            [west, east]
                .into_iter()
                .map(|m| {
                    let dl = (lon - m).to_radians();
                    let foot = lat
                        .to_radians()
                        .sin()
                        .atan2(lat.to_radians().cos() * dl.cos())
                        .to_degrees();
                    [foot.clamp(south, north), south, north]
                        .into_iter()
                        .map(|q| great_circle_deg((lat, lon), (q, m)))
                        .fold(f64::INFINITY, f64::min)
                })
                .fold(f64::INFINITY, f64::min)
        })
        .fold(f64::INFINITY, f64::min)
}

/// The outcome of tracing a ring.
pub(super) enum Traced {
    /// No side deviates from its chord: use the corners as they are, without a copy.
    Corners,
    /// The corners with extra vertices where sides curve.
    Ring(Vec<Point>),
}

/// A ring vertex on a pole. `write_lng_lat_ring` expands a pole vertex into two
/// ring points on the pole at the neighbouring vertices' meridians.
fn at_pole(p: Point) -> bool {
    p.1.abs() >= 90.0 - 1e-9
}

/// The native vertex each ring point comes from, and the native vertex count. The
/// two ring points of an expanded pole vertex share one index.
fn native_indices(ring: &[Point]) -> ([usize; 10], usize) {
    let mut index = [0; 10];
    let (mut native, mut i) = (0, 0);
    while i < ring.len() {
        index[i] = native;
        if at_pole(ring[i]) && ring.get(i + 1).is_some_and(|&p| at_pole(p)) {
            index[i + 1] = native;
            i += 1;
        }
        native += 1;
        i += 1;
    }
    (index, native)
}

/// Emit unclosed longitude/latitude vertices. Periodic rasters measure error
/// on the continuous longitude branch nearest the tile, before seam splitting.
///
/// Sides that touch a pole stay straight: a side from a vertex to the pole is a
/// meridian and the cap between the two pole points runs along the pole, so both
/// are straight in a north-up raster, and a neighbour across them is polar too and
/// keeps the same line. Every other side is traced, so a polar cell and its
/// non-polar neighbour follow the same curve along their shared side.
pub(super) fn trace(
    grid: GridKind,
    cell: u64,
    corners: &[Point],
    tile: &TileDescriptor,
    longitude_bounds: Option<(f64, f64)>,
) -> Option<Traced> {
    let anchor = corners[0].0;
    let shift = longitude_bounds.map(|(w, e)| (((w + e) * 0.5 - anchor) / 360.0).round() * 360.0);
    let project = |(lon, lat): Point| {
        let lon = shift.map_or_else(
            || wrap_lon_180(lon),
            |s| anchor + wrap_lon_180(lon - anchor) + s,
        );
        to_pixel_raw(tile, lon, lat)
    };
    let n = corners.len();
    let (native_of, native_count) = native_indices(corners);
    // Stays unallocated until a side needs extra vertices. The sides before it were
    // straight and each contributed its start corner, which is backfilled.
    let mut result: Option<Vec<Point>> = None;
    let mut side = |i: usize, sample: &mut dyn FnMut(f64) -> Option<Point>| -> Option<()> {
        let (start, end) = (corners[i], corners[(i + 1) % n]);
        if at_pole(start) || at_pole(end) {
            if let Some(out) = result.as_mut() {
                out.push(start);
            }
            return Some(());
        }
        let a = Sample {
            t: 0.0,
            lng_lat: start,
            pixel: project(start)?,
        };
        let b = Sample {
            t: 1.0,
            lng_lat: end,
            pixel: project(end)?,
        };
        match split_point(&project, sample, a, b, 0)? {
            None => {
                if let Some(out) = result.as_mut() {
                    out.push(start);
                }
            }
            Some(mid) => {
                let out = result.get_or_insert_with(|| {
                    let mut out = Vec::with_capacity(2 * n);
                    out.extend_from_slice(&corners[..i]);
                    out
                });
                refine(out, &project, sample, a, mid, 1)?;
                refine(out, &project, sample, mid, b, 1)?;
            }
        }
        Some(())
    };
    match grid {
        GridKind::H3 | GridKind::S2 => {
            for i in 0..n {
                let vector = |(lon, lat): Point| {
                    let (s, c) = lat.to_radians().sin_cos();
                    let (y, x) = lon.to_radians().sin_cos();
                    [c * x, c * y, s]
                };
                let a = vector(corners[i]);
                let b = vector(corners[(i + 1) % n]);
                side(i, &mut |t| {
                    let [x, y, z] = std::array::from_fn(|k| a[k] + t * (b[k] - a[k]));
                    Some((y.atan2(x).to_degrees(), z.atan2(x.hypot(y)).to_degrees()))
                })?;
            }
        }
        GridKind::Healpix => {
            let (depth, pixel) = healpix_decode(cell)?;
            let vertices = healpix::get(depth).projected_vertices(pixel);
            if native_count != vertices.len() {
                return None;
            }
            for i in 0..n {
                let (a, b) = (vertices[native_of[i]], vertices[native_of[(i + 1) % n]]);
                side(i, &mut |t| {
                    let p = healpix::proj::unproj(
                        (a.0 + t * (b.0 - a.0)).rem_euclid(8.0),
                        a.1 + t * (b.1 - a.1),
                    );
                    Some((p.lon.to_degrees(), p.lat.to_degrees()))
                })?;
            }
        }
        GridKind::A5 => {
            use a5::{
                coordinate_systems::Face,
                core::{
                    cell::get_pentagon, coordinate_transforms::to_lon_lat,
                    serialization::deserialize,
                },
                projections::dodecahedron::DodecahedronProjection,
            };
            let id = deserialize(cell).ok()?;
            let pentagon = get_pentagon(&id).ok()?;
            let vertices = pentagon.get_vertices_vec();
            let m = vertices.len();
            if native_count != m {
                return None;
            }
            for i in 0..n {
                // cell_to_boundary reverses the face winding on output.
                let a = vertices[m - 1 - native_of[i]];
                let b = vertices[m - 1 - native_of[(i + 1) % n]];
                side(i, &mut |t| {
                    let face = Face::new(a.x() + t * (b.x() - a.x()), a.y() + t * (b.y() - a.y()));
                    let p = to_lon_lat(
                        DodecahedronProjection::get_thread_local()
                            .inverse(face, id.origin_id)
                            .ok()?,
                    );
                    Some((p.longitude(), p.latitude()))
                })?;
            }
        }
    }
    let Some(mut ring) = result else {
        return Some(Traced::Corners);
    };
    for point in &mut ring {
        point.0 = wrap_lon_180(point.0);
    }
    Some(Traced::Ring(ring))
}

#[derive(Clone, Copy)]
struct Sample {
    t: f64,
    lng_lat: Point,
    pixel: Point,
}

/// The midpoint sample of side `a`-`b` when the side must be split because the chord
/// misses the curve by more than the tolerance, `None` when the chord is close enough.
/// The outer `None` reports a sample that can't be projected.
fn split_point(
    project: &impl Fn(Point) -> Option<Point>,
    sample: &mut dyn FnMut(f64) -> Option<Point>,
    a: Sample,
    b: Sample,
    depth: u8,
) -> Option<Option<Sample>> {
    let parameter = |fraction: f64| a.t + fraction * (b.t - a.t);
    let mid = parameter(0.5);
    let p = sample(mid)?;
    let pixel = project(p)?;
    let deviates = |q: Point| {
        let (dx, dy) = (b.pixel.0 - a.pixel.0, b.pixel.1 - a.pixel.1);
        let (x, y) = (q.0 - a.pixel.0, q.1 - a.pixel.1);
        let length2 = dx * dx + dy * dy;
        let t = if length2 == 0.0 {
            0.0
        } else {
            ((x * dx + y * dy) / length2).clamp(0.0, 1.0)
        };
        (x - t * dx).hypot(y - t * dy) > TOLERANCE
    };
    // Quarter points also catch an inflection whose midpoint lies on the chord.
    let split = depth < MAX_DEPTH
        && (deviates(pixel)
            || deviates(project(sample(parameter(0.25))?)?)
            || deviates(project(sample(parameter(0.75))?)?));
    Some(split.then_some(Sample {
        t: mid,
        lng_lat: p,
        pixel,
    }))
}

fn refine(
    out: &mut Vec<Point>,
    project: &impl Fn(Point) -> Option<Point>,
    sample: &mut dyn FnMut(f64) -> Option<Point>,
    a: Sample,
    b: Sample,
    depth: u8,
) -> Option<()> {
    if let Some(m) = split_point(project, sample, a, b, depth)? {
        refine(out, project, sample, a, m, depth + 1)?;
        refine(out, project, sample, m, b, depth + 1)
    } else {
        out.push(a.lng_lat);
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raster::geotiff::GeoTiffStreamReader;
    use tiff::encoder::TiffEncoder;
    use tiff::tags::Tag;

    fn wgs84_tile(scale_deg: f64) -> (tempfile::NamedTempFile, TileDescriptor) {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        let mut encoder = TiffEncoder::new(file.as_file_mut()).unwrap();
        let mut ifd = encoder.image_directory().unwrap();
        let data = [1.0f32; 4];
        let bytes: Vec<u8> = data.iter().flat_map(|v| v.to_le_bytes()).collect();
        let off = u32::try_from(ifd.write_data(bytes.as_slice()).unwrap()).unwrap();
        ifd.write_tag(Tag::ImageWidth, 2u32).unwrap();
        ifd.write_tag(Tag::ImageLength, 2u32).unwrap();
        ifd.write_tag(Tag::BitsPerSample, 32u16).unwrap();
        ifd.write_tag(Tag::SampleFormat, 3u16).unwrap();
        ifd.write_tag(Tag::Compression, 1u16).unwrap();
        ifd.write_tag(Tag::PhotometricInterpretation, 1u16).unwrap();
        ifd.write_tag(Tag::SamplesPerPixel, 1u16).unwrap();
        ifd.write_tag(Tag::StripOffsets, &[off][..]).unwrap();
        ifd.write_tag(Tag::StripByteCounts, &[bytes.len() as u32][..])
            .unwrap();
        ifd.write_tag(
            Tag::GeoKeyDirectoryTag,
            &[1u16, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326][..],
        )
        .unwrap();
        ifd.write_tag(Tag::ModelPixelScaleTag, &[scale_deg, scale_deg, 0.0][..])
            .unwrap();
        ifd.write_tag(
            Tag::ModelTiepointTag,
            &[0.0, 0.0, 0.0, -180.0, 90.0, 0.0][..],
        )
        .unwrap();
        ifd.finish().unwrap();
        let tile = TileDescriptor::new(
            0,
            GeoTiffStreamReader::open(file.path()).unwrap(),
            Some("EPSG:4326"),
        )
        .unwrap();
        (file, tile)
    }

    /// Assert every cell around `(lat, lon)` at `res` traces as plain corners whenever
    /// the window bound accepts, and return whether it accepted.
    fn check_window(grid: GridKind, res: u8, tile: &TileDescriptor, lat: f64, lon: f64) -> bool {
        let bbox = [lon - 0.5, lat - 0.5, lon + 0.5, lat + 0.5];
        if !window_corners_suffice(grid, res, tile, bbox) {
            return false;
        }
        let r = grid.spec().max_cell_radius_deg(res);
        for (dy, dx) in [
            (0.0, 0.0),
            (0.5, 0.5),
            (-0.5, -0.5),
            (0.5, -0.5),
            (-0.5, 0.5),
        ] {
            let (la, lo) = (lat + dy, lon + dx);
            for k in 0..4 {
                let off = f64::from(k) * r * 0.7;
                let Some(cell) = grid.cell_at(la + off, lo - off, res) else {
                    continue;
                };
                let mut ring = [(0.0, 0.0); 10];
                let n = grid.boundary_lng_lat(cell, &mut ring);
                let traced = trace(grid, cell, &ring[..n], tile, Some((-180.0, 180.0)));
                assert!(
                    matches!(traced, Some(Traced::Corners)),
                    "{grid:?} res {res} at ({la}, {lo}) needed edge tracing despite window_corners_suffice == true"
                );
            }
        }
        true
    }

    #[test]
    fn window_corners_suffice_matches_sampled_trace_for_a5_and_healpix() {
        // Pixel scale ~30 m; resolutions 2..=15; latitudes from the equator to 85 deg
        // across longitudes, including A5 face-centre latitudes.
        let (_f, tile) = wgs84_tile(0.00027);
        for grid in [GridKind::A5, GridKind::Healpix] {
            // Triggers on a res-14 window over the US East Coast, far from A5 face centres.
            assert!(
                window_corners_suffice(grid, 14, &tile, [-80.0, 35.0, -79.0, 36.0]),
                "{grid:?} res 14"
            );
            // Must NOT trigger at very coarse resolutions or right at the pole.
            assert!(!window_corners_suffice(
                grid,
                1,
                &tile,
                [-80.0, 24.0, -70.0, 50.0]
            ));
            assert!(!window_corners_suffice(
                grid,
                14,
                &tile,
                [-80.0, 88.5, -70.0, 90.0]
            ));
            let mut accepted = 0;
            for res in 2..=15u8 {
                for &lat in &[
                    0.0_f64, 24.0, 26.6, 41.5, 42.2, 50.0, 65.0, 78.0, 84.0, -26.7, -45.0,
                ] {
                    for lon_step in 0..18 {
                        let lon = -175.0 + f64::from(lon_step) * 20.0;
                        accepted += usize::from(check_window(grid, res, &tile, lat, lon));
                    }
                }
            }
            assert!(accepted > 100, "{grid:?}: {accepted}");
        }
    }

    /// The A5 bound tightens towards face centres, where edges curve like `1 / d`:
    /// sweep every centre at geometrically shrinking distances.
    #[test]
    fn a5_window_bound_holds_around_face_centres() {
        let mut accepted = 0;
        for scale in [0.00027, 0.00005, 0.000009] {
            let (_f, tile) = wgs84_tile(scale);
            for &(clat, clon) in &A5_FACE_CENTRES {
                if clat.abs() > 80.0 {
                    continue;
                }
                for k in 0..14 {
                    let d = 8.0 * 0.6f64.powi(k);
                    for j in 0..8 {
                        let az = f64::from(j) * std::f64::consts::FRAC_PI_4 + 0.2;
                        let lat = clat + d * az.cos();
                        let lon = clon + d * az.sin() / clat.to_radians().cos();
                        for res in [10u8, 13, 16, 18] {
                            accepted +=
                                usize::from(check_window(GridKind::A5, res, &tile, lat, lon));
                        }
                    }
                }
            }
        }
        assert!(accepted > 100, "{accepted}");
    }

    #[test]
    fn a5_face_centres_match_resolution_zero_cells() {
        for &(lat, lon) in &A5_FACE_CENTRES {
            let cell = GridKind::A5
                .cell_at(lat.clamp(-89.9, 89.9), lon, 0)
                .unwrap();
            let (clat, clon) = GridKind::A5.center_lat_lng(cell).unwrap();
            assert!(
                great_circle_deg((lat, lon), (clat, clon)) < 1e-6,
                "{lat} {lon}"
            );
        }
        // A box containing a centre is at distance zero; one across the antimeridian
        // from a centre measures the short way round, to the box corner nearest the pole
        // (the great circle bulges poleward).
        assert_eq!(a5_face_centre_distance([-94.0, 26.0, -92.0, 27.0]), 0.0);
        let d = a5_face_centre_distance([166.0, 26.667847646556126, 170.0, 27.0]);
        assert!(
            (d - great_circle_deg((26.667847646556126, -165.0), (27.0, 170.0))).abs() < 1e-3,
            "{d}"
        );
    }

    /// Near an A5 face centre an edge can miss its corner chord by more than a pixel
    /// (it bends linearly, not quadratically), so the window bound must refuse there.
    #[test]
    fn a5_face_centre_edges_need_tracing() {
        let (_f, tile) = wgs84_tile(0.000009);
        assert!(!window_corners_suffice(
            GridKind::A5,
            16,
            &tile,
            [-93.1, 26.6, -92.9, 26.7]
        ));
        let cell = GridKind::A5.cell_at(26.667, -93.0, 16).unwrap();
        let mut ring = [(0.0, 0.0); 10];
        let n = GridKind::A5.boundary_lng_lat(cell, &mut ring);
        let traced = trace(GridKind::A5, cell, &ring[..n], &tile, Some((-180.0, 180.0)));
        assert!(!matches!(traced, Some(Traced::Corners)));
    }
}
