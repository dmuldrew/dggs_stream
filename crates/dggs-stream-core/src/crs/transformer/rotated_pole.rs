//! Analytical fast path and certified WGS84 bounding boxes for rotated-pole
//! spherical coordinates (`+proj=ob_tran +o_proj=longlat +o_lat_p=... +o_lon_p=... +lon_0=...`).

use super::{wrap_lon, RAD_TO_DEG};
use crate::error::{DggsStreamError, Result};
use crate::raster::geotransform::GeoTransform;

/// Analytical coordinate transform between CF / PROJ `ob_tran` rotated-pole
/// degrees `(rlon, rlat)` and WGS84 geographic degrees `(lon, lat)`.
#[derive(Debug, Clone, Copy)]
pub struct RotatedPoleFast {
    /// Latitude of the rotated north pole (`+o_lat_p`), degrees in `[-90, 90]`.
    pub o_lat_p_deg: f64,
    /// Longitude of the rotated north pole (`+o_lon_p`), degrees.
    pub o_lon_p_deg: f64,
    /// Central geographic meridian (`+lon_0`), degrees.
    pub lon_0_deg: f64,
    sin_phi_p: f64,
    cos_phi_p: f64,
}

impl RotatedPoleFast {
    /// Build from PROJ `+proj=ob_tran +o_proj=longlat` parameters (`o_lat_p`, `o_lon_p`, `lon_0`).
    pub fn new(o_lat_p_deg: f64, o_lon_p_deg: f64, lon_0_deg: f64) -> Result<Self> {
        if !o_lat_p_deg.is_finite() || !o_lon_p_deg.is_finite() || !lon_0_deg.is_finite() {
            return Err(DggsStreamError::CrsError(
                "Rotated-pole parameters must be finite".into(),
            ));
        }
        if !(-90.0..=90.0).contains(&o_lat_p_deg) {
            return Err(DggsStreamError::CrsError(format!(
                "Rotated-pole o_lat_p={o_lat_p_deg} must lie in [-90, 90]"
            )));
        }
        let phi_p = o_lat_p_deg.to_radians();
        Ok(Self {
            o_lat_p_deg,
            o_lon_p_deg,
            lon_0_deg,
            sin_phi_p: phi_p.sin(),
            cos_phi_p: phi_p.cos(),
        })
    }

    /// Build from CF-Convention `rotated_latitude_longitude` grid_mapping attributes.
    pub fn from_cf(
        grid_north_pole_latitude: f64,
        grid_north_pole_longitude: f64,
        north_pole_grid_longitude: f64,
    ) -> Result<Self> {
        Self::new(
            grid_north_pole_latitude,
            north_pole_grid_longitude,
            wrap_lon(grid_north_pole_longitude + 180.0),
        )
    }

    /// Parse `+proj=ob_tran +o_proj=longlat|latlong ...` tokens, returning `Ok(None)` if not
    /// `ob_tran`, or an error if `o_proj` is unsupported or parameters are invalid.
    pub(crate) fn from_proj_tokens(
        src_proj: &str,
        tokens: &std::collections::HashMap<String, String>,
    ) -> Result<Self> {
        let o_proj = tokens.get("o_proj").map(|s| s.as_str()).ok_or_else(|| {
            DggsStreamError::CrsError(format!(
                "Rotated/oblique CRS '{src_proj}' is missing +o_proj=longlat"
            ))
        })?;
        if !matches!(o_proj, "longlat" | "latlong") {
            return Err(DggsStreamError::CrsError(format!(
                "Unsupported +o_proj={o_proj} in '{src_proj}': only +o_proj=longlat/latlong is supported"
            )));
        }
        let parse_deg = |key: &str, default: f64| -> Result<f64> {
            match tokens.get(key) {
                Some(raw) => raw.parse::<f64>().map_err(|_| {
                    DggsStreamError::CrsError(format!(
                        "Invalid +{key} value '{raw}' in '{src_proj}'"
                    ))
                }),
                None => Ok(default),
            }
        };
        let o_lat_p = parse_deg("o_lat_p", 90.0)?;
        let o_lon_p = parse_deg("o_lon_p", 0.0)?;
        let lon_0 = parse_deg("lon_0", 0.0)?;
        Self::new(o_lat_p, o_lon_p, lon_0)
    }

    /// Transform rotated-pole `(rlon_deg, rlat_deg)` to WGS84 `(lon_deg, lat_deg)`.
    #[inline(always)]
    pub fn transform_point(&self, rlon_deg: f64, rlat_deg: f64) -> Result<(f64, f64)> {
        if !rlon_deg.is_finite() || !rlat_deg.is_finite() {
            return Err(DggsStreamError::CrsError(format!(
                "Non-finite rotated-pole coordinate ({rlon_deg}, {rlat_deg})"
            )));
        }
        let dlam_r = (rlon_deg - self.o_lon_p_deg).to_radians();
        let phi_r = rlat_deg.to_radians();
        let cos_phi_r = phi_r.cos();
        let sin_phi_r = phi_r.sin();
        let cos_dlam = dlam_r.cos();
        let sin_dlam = dlam_r.sin();

        let x_g = self.sin_phi_p * cos_phi_r * cos_dlam - self.cos_phi_p * sin_phi_r;
        let y_g = cos_phi_r * sin_dlam;
        let z_g = self.cos_phi_p * cos_phi_r * cos_dlam + self.sin_phi_p * sin_phi_r;

        let lat = z_g.clamp(-1.0, 1.0).asin() * RAD_TO_DEG;
        let lon = wrap_lon(y_g.atan2(x_g) * RAD_TO_DEG + self.lon_0_deg);
        Ok((lon, lat))
    }

    /// Inverse transform WGS84 `(lon_deg, lat_deg)` to rotated-pole `(rlon_deg, rlat_deg)`.
    #[inline(always)]
    pub fn project_point(&self, lon_deg: f64, lat_deg: f64) -> Result<(f64, f64)> {
        if !lon_deg.is_finite() || !lat_deg.is_finite() {
            return Err(DggsStreamError::CrsError(format!(
                "Non-finite WGS84 coordinate ({lon_deg}, {lat_deg})"
            )));
        }
        let dlam_g = (lon_deg - self.lon_0_deg).to_radians();
        let phi_g = lat_deg.to_radians();
        let cos_phi_g = phi_g.cos();
        let sin_phi_g = phi_g.sin();
        let cos_dlam = dlam_g.cos();
        let sin_dlam = dlam_g.sin();

        let x_r = self.sin_phi_p * cos_phi_g * cos_dlam + self.cos_phi_p * sin_phi_g;
        let y_r = cos_phi_g * sin_dlam;
        let z_r = -self.cos_phi_p * cos_phi_g * cos_dlam + self.sin_phi_p * sin_phi_g;

        let rlat = z_r.clamp(-1.0, 1.0).asin() * RAD_TO_DEG;
        let rlon = wrap_lon(y_r.atan2(x_r) * RAD_TO_DEG + self.o_lon_p_deg);
        Ok((rlon, rlat))
    }

    /// Analytical certified WGS84 bounding box `[min_lon, min_lat, max_lon, max_lat]` enclosing
    /// the pixel rectangle `(col, row, width, height)` under `gt`.
    pub fn rect_bounds(
        &self,
        gt: &GeoTransform,
        col: f64,
        row: f64,
        width: f64,
        height: f64,
    ) -> [f64; 4] {
        const GLOBE: [f64; 4] = [-180.0, -90.0, 180.0, 90.0];
        const SLACK: f64 = 1e-6;

        let corners = [
            gt.pixel_to_coord(col, row),
            gt.pixel_to_coord(col + width, row),
            gt.pixel_to_coord(col + width, row + height),
            gt.pixel_to_coord(col, row + height),
        ];
        let (mut rlon_min, mut rlon_max) = (f64::INFINITY, f64::NEG_INFINITY);
        let (mut rlat_min, mut rlat_max) = (f64::INFINITY, f64::NEG_INFINITY);
        for &(x, y) in &corners {
            if !x.is_finite() || !y.is_finite() {
                return GLOBE;
            }
            rlon_min = rlon_min.min(x);
            rlon_max = rlon_max.max(x);
            rlat_min = rlat_min.min(y);
            rlat_max = rlat_max.max(y);
        }

        let contains_rlon = |target_deg: f64| -> bool {
            let k_min = ((rlon_min - target_deg) / 360.0).ceil();
            let k_max = ((rlon_max - target_deg) / 360.0).floor();
            k_min <= k_max
        };

        let mut min_lat = f64::INFINITY;
        let mut max_lat = f64::NEG_INFINITY;
        let mut min_lon = f64::INFINITY;
        let mut max_lon = f64::NEG_INFINITY;
        let mut sample = |rx: f64, ry: f64| -> bool {
            let Ok((lon, lat)) = self.transform_point(rx, ry) else {
                return false;
            };
            min_lat = min_lat.min(lat);
            max_lat = max_lat.max(lat);
            min_lon = min_lon.min(lon);
            max_lon = max_lon.max(lon);
            true
        };

        // 1. Corners and perimeter + interior densification.
        let edges = [
            (corners[0], corners[1]),
            (corners[1], corners[2]),
            (corners[2], corners[3]),
            (corners[3], corners[0]),
        ];
        for (a, b) in edges {
            for s in 0..=24 {
                let t = s as f64 / 24.0;
                if !sample(a.0 + t * (b.0 - a.0), a.1 + t * (b.1 - a.1)) {
                    return GLOBE;
                }
            }
        }

        // 2. Check whether the geographic poles lie inside the bounding box.
        let north_pole_rlat = self.o_lat_p_deg;
        let north_pole_in =
            (rlat_min..=rlat_max).contains(&north_pole_rlat) && contains_rlon(self.o_lon_p_deg);
        let south_pole_rlat = -self.o_lat_p_deg;
        let south_pole_in = (rlat_min..=rlat_max).contains(&south_pole_rlat)
            && contains_rlon(self.o_lon_p_deg + 180.0);

        // 3. Analytical latitude extrema on bounding-box edges:
        //    Along constant rlat edges: rlon ≡ o_lon_p or o_lon_p + 180° (mod 360°).
        for base in [self.o_lon_p_deg, self.o_lon_p_deg + 180.0] {
            let k_min = ((rlon_min - base) / 360.0).ceil() as i64;
            let k_max = ((rlon_max - base) / 360.0).floor() as i64;
            for k in k_min..=k_max.min(k_min + 4) {
                let rx = base + (k as f64) * 360.0;
                if !sample(rx, rlat_min) || !sample(rx, rlat_max) {
                    return GLOBE;
                }
            }
        }
        //    Along constant rlon edges: tan(rlat) = tan(o_lat_p) / cos(rlon - o_lon_p).
        for rx in [rlon_min, rlon_max] {
            let cos_dlam = (rx - self.o_lon_p_deg).to_radians().cos();
            let phi_crit = self.sin_phi_p.atan2(self.cos_phi_p * cos_dlam);
            for shift in [0.0, std::f64::consts::PI, -std::f64::consts::PI] {
                let ry = (phi_crit + shift).to_degrees();
                if (rlat_min..=rlat_max).contains(&ry) && !sample(rx, ry) {
                    return GLOBE;
                }
            }
        }

        // 4. Analytical longitude extrema on constant rlat edges:
        //    cos(dlam_r) = tan(o_lat_p) * cot(rlat).
        for ry in [rlat_min, rlat_max] {
            let phi_r = ry.to_radians();
            let denom = self.cos_phi_p * phi_r.sin();
            if denom.abs() > 1e-12 {
                let rhs = (self.sin_phi_p * phi_r.cos()) / denom;
                if rhs.abs() <= 1.0 {
                    let acos_val = rhs.acos().to_degrees();
                    for cand in [self.o_lon_p_deg + acos_val, self.o_lon_p_deg - acos_val] {
                        let k_min = ((rlon_min - cand) / 360.0).ceil() as i64;
                        let k_max = ((rlon_max - cand) / 360.0).floor() as i64;
                        for k in k_min..=k_max.min(k_min + 4) {
                            let rx = cand + (k as f64) * 360.0;
                            if !sample(rx, ry) {
                                return GLOBE;
                            }
                        }
                    }
                }
            }
        }

        if north_pole_in {
            max_lat = 90.0;
        }
        if south_pole_in {
            min_lat = -90.0;
        }

        min_lat = (min_lat - SLACK).max(-90.0);
        max_lat = (max_lat + SLACK).min(90.0);

        // Longitude fails open to the full [-180, 180] band if a pole is inside, the box
        // spans more than 180°, or edge traversal jumps across the antimeridian.
        if north_pole_in || south_pole_in || (max_lon - min_lon) >= 180.0 {
            return [-180.0, min_lat, 180.0, max_lat];
        }
        // Check continuous unwrapped perimeter steps to detect antimeridian crossings that stay
        // close in wrapped min..max only when crossing from +179 to -179 across the seam.
        for (a, b) in edges {
            let Ok((mut prev_lon, _)) = self.transform_point(a.0, a.1) else {
                return GLOBE;
            };
            for s in 1..=24 {
                let t = s as f64 / 24.0;
                let Ok((lon, _)) =
                    self.transform_point(a.0 + t * (b.0 - a.0), a.1 + t * (b.1 - a.1))
                else {
                    return GLOBE;
                };
                if (lon - prev_lon).abs() > 90.0 {
                    return [-180.0, min_lat, 180.0, max_lat];
                }
                prev_lon = lon;
            }
        }
        if min_lon - SLACK <= -180.0 || max_lon + SLACK >= 180.0 {
            [-180.0, min_lat, 180.0, max_lat]
        } else {
            [min_lon - SLACK, min_lat, max_lon + SLACK, max_lat]
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cordex_eur11_forward_inverse_and_special_points() {
        // CORDEX EUR-11: rotated pole at 39.25 N, -162 E -> lon_0 = 18.0 E, o_lon_p = 0.
        let rp = RotatedPoleFast::from_cf(39.25, -162.0, 0.0).unwrap();
        assert!((rp.lon_0_deg - 18.0).abs() < 1e-12);

        let (lon, lat) = rp.transform_point(0.0, 0.0).unwrap();
        assert!((lon - 18.0).abs() < 1e-10, "lon={lon}");
        assert!((lat - 50.75).abs() < 1e-10, "lat={lat}");

        let (lon_p, lat_p) = rp.transform_point(0.0, 90.0).unwrap();
        assert!((lon_p - (-162.0)).abs() < 1e-10, "lon_p={lon_p}");
        assert!((lat_p - 39.25).abs() < 1e-10, "lat_p={lat_p}");

        for rlon in [-30.0, -10.5, 0.0, 12.25, 25.0] {
            for rlat in [-25.0, -5.0, 0.0, 18.75, 45.0] {
                let (lon, lat) = rp.transform_point(rlon, rlat).unwrap();
                let (rlon2, rlat2) = rp.project_point(lon, lat).unwrap();
                assert!((rlon - rlon2).abs() < 1e-9, "{rlon} vs {rlon2}");
                assert!((rlat - rlat2).abs() < 1e-9, "{rlat} vs {rlat2}");
            }
        }
    }

    /// Reference points from PROJ `+proj=ob_tran +o_proj=longlat +o_lat_p=39.25`.
    #[test]
    fn nonzero_pole_grid_longitude_matches_proj() {
        for (o_lon_p, lon_0, (rlon, rlat), (lon, lat)) in [
            (
                30.0,
                -120.0,
                (-10.0, 5.0),
                (-177.031_442_505_98, 40.248_628_255_39),
            ),
            (
                30.0,
                -120.0,
                (12.5, -20.0),
                (-138.761_288_192_32, 28.529_640_197_92),
            ),
            (
                -75.0,
                40.0,
                (-10.0, 5.0),
                (117.577_233_793_37, 22.406_236_304_94),
            ),
            (
                -75.0,
                40.0,
                (12.5, -20.0),
                (112.789_690_172_75, -10.641_107_967_54),
            ),
            (
                170.0,
                5.0,
                (12.5, -20.0),
                (-123.342_618_726_71, -62.709_946_098_21),
            ),
        ] {
            let rp = RotatedPoleFast::new(39.25, o_lon_p, lon_0).unwrap();
            let got = rp.transform_point(rlon, rlat).unwrap();
            assert!(
                (got.0 - lon).abs() < 1e-9 && (got.1 - lat).abs() < 1e-9,
                "{got:?}"
            );
            let back = rp.project_point(lon, lat).unwrap();
            assert!(
                (back.0 - rlon).abs() < 1e-9 && (back.1 - rlat).abs() < 1e-9,
                "{back:?}"
            );
        }
    }

    #[test]
    fn identity_when_pole_is_north_pole() {
        let id = RotatedPoleFast::new(90.0, 0.0, 0.0).unwrap();
        for (x, y) in [(-122.4, 37.7), (0.0, 0.0), (139.7, 35.6), (-60.0, -35.0)] {
            let (lon, lat) = id.transform_point(x, y).unwrap();
            assert!((lon - x).abs() < 1e-10);
            assert!((lat - y).abs() < 1e-10);
        }
    }

    #[test]
    fn bounds_enclose_interior_and_pole_boxes() {
        let rp = RotatedPoleFast::from_cf(39.25, -162.0, 0.0).unwrap();
        let cases = [
            // Typical EUR-11 domain south of rotated north pole
            GeoTransform::from_gdal_array([-28.0, 0.11, 0.0, 22.0, 0.0, -0.11]),
            // Box containing the geographic north pole (o_lon_p=0, o_lat_p=39.25)
            GeoTransform::from_gdal_array([-10.0, 0.5, 0.0, 45.0, 0.0, -0.5]),
            // Rotated geotransform on top of rotated pole
            GeoTransform {
                c0: -12.0,
                a: 0.25,
                b: 0.05,
                f0: 10.0,
                d: -0.05,
                e: -0.25,
            },
        ];
        for gt in cases {
            let b = rp.rect_bounds(&gt, 0.0, 0.0, 40.0, 40.0);
            for ix in 0..=20 {
                let c = ix as f64 * 2.0;
                for iy in 0..=20 {
                    let r = iy as f64 * 2.0;
                    let (rx, ry) = gt.pixel_to_coord(c, r);
                    let (lon, lat) = rp.transform_point(rx, ry).unwrap();
                    assert!(
                        lat >= b[1] && lat <= b[3],
                        "lat {lat} outside [{}, {}] for ({c}, {r})",
                        b[1],
                        b[3]
                    );
                    if b[0] > -180.0 || b[2] < 180.0 {
                        assert!(
                            lon >= b[0] && lon <= b[2],
                            "lon {lon} outside [{}, {}] for ({c}, {r})",
                            b[0],
                            b[2]
                        );
                    }
                }
            }
        }
    }
}
