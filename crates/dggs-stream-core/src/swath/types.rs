//! Configuration, granule inputs, quality masks, and UTC composite periods for satellite swaths.

use std::path::PathBuf;

use serde::Serialize;

use crate::aggregator::multi_horizon::QuantileTarget;
use crate::error::{DggsStreamError, Result};
use crate::grid::GridKind;
use crate::points::PointKind;
use crate::raster::mosaic::OverlapRule;

const MS_PER_HOUR: i64 = 3_600_000;
const MS_PER_DAY: i64 = 86_400_000;

/// How each swath pixel maps onto DGGS cells.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FootprintMode {
    /// Use `Polygon` when corner bounds are supplied or pixel angular span is at least
    /// a quarter of a finest-resolution cell radius; otherwise use `Center`.
    #[default]
    Auto,
    /// Clip the 4-corner pixel footprint quad against every overlapping cell via `polygon_shares`.
    Polygon,
    /// Assign each pixel to the single cell holding its centre coordinate.
    Center,
}

impl FootprintMode {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "" | "auto" => Some(Self::Auto),
            "polygon" | "footprint" | "overlay" | "quad" => Some(Self::Polygon),
            "center" | "centre" | "point" => Some(Self::Center),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Polygon => "polygon",
            Self::Center => "center",
        }
    }
}

/// How polygon overlap shares weight each cell's accumulation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FootprintWeight {
    /// Weight polygons by spherical intersection area in m². Center-only scans use unit
    /// weights. Mixed scans require Fraction to avoid combining incompatible units.
    #[default]
    Area,
    /// Weight by fraction of the pixel's footprint inside the cell (summing to 1.0 per pixel;
    /// conserves totals when summing across cells).
    Fraction,
}

impl FootprintWeight {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "" | "area" | "m2" => Some(Self::Area),
            "fraction" | "share" | "mass_preserve" => Some(Self::Fraction),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Area => "area",
            Self::Fraction => "fraction",
        }
    }
}

/// Outcome of screening a pixel against [`QualityFilter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QualityVerdict {
    Keep,
    Nodata,
    Filtered,
}

/// First-class pixel quality and NoData filter for satellite swaths (e.g. Sentinel-5P `qa_value`
/// and MODIS/VIIRS bitmask quality flags).
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct QualityFilter {
    /// Minimum inclusive continuous `qa` value (e.g. `0.75` or `0.5` for Sentinel-5P `qa_value`).
    pub qa_min: Option<f64>,
    /// Maximum inclusive continuous `qa` value.
    pub qa_max: Option<f64>,
    /// Bitmask of `qa_flags` bits that **must all be zero** (`(flags & qa_mask_zero) == 0`).
    pub qa_mask_zero: Option<u64>,
    /// Bitmask of `qa_flags` bits that **must all be one** (`(flags & qa_mask_one) == qa_mask_one`).
    pub qa_mask_one: Option<u64>,
    /// Sentinel value excluded in addition to non-finite values.
    pub nodata: Option<f64>,
}

impl QualityFilter {
    pub fn validate(&self) -> Result<()> {
        if let Some(min) = self.qa_min {
            if !min.is_finite() {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "qa_min must be finite, got {min}"
                )));
            }
        }
        if let Some(max) = self.qa_max {
            if !max.is_finite() {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "qa_max must be finite, got {max}"
                )));
            }
        }
        if let (Some(min), Some(max)) = (self.qa_min, self.qa_max) {
            if min > max {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "qa_min ({min}) exceeds qa_max ({max})"
                )));
            }
        }
        Ok(())
    }

    #[inline]
    pub fn check(&self, val: f64, qa: Option<f64>, qa_flags: Option<u64>) -> QualityVerdict {
        if !val.is_finite() {
            return QualityVerdict::Nodata;
        }
        if let Some(nd) = self.nodata {
            if val == nd {
                return QualityVerdict::Nodata;
            }
        }
        if self.qa_min.is_some() || self.qa_max.is_some() {
            let Some(q) = qa.filter(|v| v.is_finite()) else {
                return QualityVerdict::Filtered;
            };
            if self.qa_min.is_some_and(|m| q < m) || self.qa_max.is_some_and(|m| q > m) {
                return QualityVerdict::Filtered;
            }
        }
        if self.qa_mask_zero.is_some() || self.qa_mask_one.is_some() {
            let Some(f) = qa_flags else {
                return QualityVerdict::Filtered;
            };
            if let Some(z) = self.qa_mask_zero {
                if (f & z) != 0 {
                    return QualityVerdict::Filtered;
                }
            }
            if let Some(o) = self.qa_mask_one {
                if (f & o) != o {
                    return QualityVerdict::Filtered;
                }
            }
        }
        QualityVerdict::Keep
    }
}

/// UTC compositing interval for combining multiple satellite orbits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CompositePeriod {
    /// Combine all granules into a single output table with no time-bin columns.
    #[default]
    None,
    Hourly,
    Daily,
    Monthly,
    FixedMs(i64),
}

impl CompositePeriod {
    /// Parse a composite period (`none`, `hourly`, `daily`, `monthly`, or integer/suffixed
    /// duration such as `6h`, `3d`, `3600s`).
    pub fn parse(s: &str) -> Result<Self> {
        let lower = s.trim().to_ascii_lowercase();
        match lower.as_str() {
            "" | "none" => Ok(Self::None),
            "hourly" | "hour" | "1h" => Ok(Self::Hourly),
            "daily" | "day" | "1d" => Ok(Self::Daily),
            "monthly" | "month" | "1m" => Ok(Self::Monthly),
            _ => {
                if let Some(h) = lower.strip_suffix('h') {
                    let n: i64 = h.parse().map_err(|_| {
                        DggsStreamError::InvalidParameter(format!("invalid composite period '{s}'"))
                    })?;
                    return n
                        .checked_mul(MS_PER_HOUR)
                        .filter(|&ms| ms > 0)
                        .map(Self::FixedMs)
                        .ok_or_else(|| {
                            DggsStreamError::InvalidParameter(format!(
                                "composite period '{s}' out of range"
                            ))
                        });
                }
                if let Some(d) = lower.strip_suffix('d') {
                    let n: i64 = d.parse().map_err(|_| {
                        DggsStreamError::InvalidParameter(format!("invalid composite period '{s}'"))
                    })?;
                    return n
                        .checked_mul(MS_PER_DAY)
                        .filter(|&ms| ms > 0)
                        .map(Self::FixedMs)
                        .ok_or_else(|| {
                            DggsStreamError::InvalidParameter(format!(
                                "composite period '{s}' out of range"
                            ))
                        });
                }
                if let Some(sec) = lower.strip_suffix('s') {
                    let n: i64 = sec.parse().map_err(|_| {
                        DggsStreamError::InvalidParameter(format!("invalid composite period '{s}'"))
                    })?;
                    return n
                        .checked_mul(1000)
                        .filter(|&ms| ms > 0)
                        .map(Self::FixedMs)
                        .ok_or_else(|| {
                            DggsStreamError::InvalidParameter(format!(
                                "composite period '{s}' out of range"
                            ))
                        });
                }
                Err(DggsStreamError::InvalidParameter(format!(
                    "composite must be 'none', 'hourly', 'daily', 'monthly', or a duration \
                     like '6h'/'3d', got '{s}'"
                )))
            }
        }
    }

    pub fn is_binned(self) -> bool {
        !matches!(self, Self::None)
    }

    /// Epoch millisecond start of the composite bin containing `time_ms` (UTC).
    #[inline]
    pub fn bin_start(self, time_ms: i64) -> i64 {
        match self {
            Self::None => 0,
            Self::Hourly => time_ms.div_euclid(MS_PER_HOUR) * MS_PER_HOUR,
            Self::Daily => time_ms.div_euclid(MS_PER_DAY) * MS_PER_DAY,
            Self::FixedMs(len) => time_ms.div_euclid(len) * len,
            Self::Monthly => {
                let days = time_ms.div_euclid(MS_PER_DAY);
                let (year, month, _day) = civil_from_days(days);
                days_from_civil(year, month, 1) * MS_PER_DAY
            }
        }
    }

    /// Exclusive epoch millisecond end of the composite bin starting at `bin_start`.
    #[inline]
    pub fn bin_end(self, bin_start: i64) -> i64 {
        match self {
            Self::None => 0,
            Self::Hourly => bin_start.saturating_add(MS_PER_HOUR),
            Self::Daily => bin_start.saturating_add(MS_PER_DAY),
            Self::FixedMs(len) => bin_start.saturating_add(len),
            Self::Monthly => {
                let days = bin_start.div_euclid(MS_PER_DAY);
                let (year, month, _) = civil_from_days(days);
                let (ny, nm) = if month == 12 {
                    (year + 1, 1)
                } else {
                    (year, month + 1)
                };
                days_from_civil(ny, nm, 1) * MS_PER_DAY
            }
        }
    }
}

/// Howard Hinnant's civil calendar conversion from days since 1970-01-01 (UTC).
#[inline]
pub(crate) fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    (year, m as u32, d as u32)
}

/// Howard Hinnant's days-since-1970-01-01 conversion from UTC `(year, month, day)`.
#[inline]
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let m = month as i64;
    let y = year - if m <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + day as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// One satellite swath granule laid out row-major as `[along_track, across_track]`.
#[derive(Debug, Clone)]
pub struct SwathGranule {
    pub granule_id: u32,
    pub along_track: usize,
    pub across_track: usize,
    pub lons: Vec<f64>,
    pub lats: Vec<f64>,
    pub values: Vec<f64>,
    /// Optional 4 corner longitudes `(c0, c1, c2, c3)` per pixel in row-major order.
    pub lon_bounds: Option<Vec<[f64; 4]>>,
    /// Optional 4 corner latitudes `(c0, c1, c2, c3)` per pixel in row-major order.
    pub lat_bounds: Option<Vec<[f64; 4]>>,
    /// Optional continuous quality array (`along_track * across_track`), e.g. Sentinel-5P `qa_value`.
    pub qa: Option<Vec<f64>>,
    /// Optional integer bitmask quality array (`along_track * across_track`), e.g. MODIS/VIIRS QF.
    pub qa_flags: Option<Vec<Option<u64>>>,
    /// Optional observation UTC epoch milliseconds: len 1 (granule), `along_track` (scanline),
    /// or `along_track * across_track` (pixel).
    pub times_ms: Option<Vec<Option<i64>>>,
    /// Optional sensor view zenith angle (degrees) per pixel for nadir cutline overlap tie-breaking.
    pub view_zenith: Option<Vec<f64>>,
    /// Scan-mirror detector lines per sweep (e.g. 10 for MODIS 1km, 16 for VIIRS I-band / 20 for M-band)
    /// so overlapping bow-tie sweeps track distinct `scan_index`s without interpolating across breaks.
    pub detector_rows: Option<usize>,
}

impl SwathGranule {
    pub fn num_pixels(&self) -> usize {
        self.along_track.saturating_mul(self.across_track)
    }

    pub fn validate(&self) -> Result<()> {
        if self.along_track == 0 || self.across_track == 0 {
            return Err(DggsStreamError::InvalidParameter(format!(
                "swath granule {} must have positive along_track and across_track dimensions",
                self.granule_id
            )));
        }
        let n = self
            .along_track
            .checked_mul(self.across_track)
            .ok_or_else(|| {
                DggsStreamError::InvalidParameter("swath granule dimensions overflow".into())
            })?;
        let check_len = |actual: usize, name: &str| -> Result<()> {
            if actual != n {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "swath granule {} '{name}' length {actual} does not match {along}x{across}={n}",
                    self.granule_id,
                    along = self.along_track,
                    across = self.across_track,
                )));
            }
            Ok(())
        };
        check_len(self.lons.len(), "lons")?;
        check_len(self.lats.len(), "lats")?;
        check_len(self.values.len(), "values")?;
        match (&self.lon_bounds, &self.lat_bounds) {
            (Some(lb), Some(latb)) => {
                check_len(lb.len(), "lon_bounds")?;
                check_len(latb.len(), "lat_bounds")?;
            }
            (Some(_), None) | (None, Some(_)) => {
                return Err(DggsStreamError::InvalidParameter(
                    "pass both 'lon_bounds' and 'lat_bounds', or neither".into(),
                ));
            }
            (None, None) => {}
        }
        if let Some(ref qa) = self.qa {
            check_len(qa.len(), "qa")?;
        }
        if let Some(ref qf) = self.qa_flags {
            check_len(qf.len(), "qa_flags")?;
        }
        if let Some(ref vz) = self.view_zenith {
            check_len(vz.len(), "view_zenith")?;
        }
        if let Some(ref t) = self.times_ms {
            if !(t.len() == 1 || t.len() == self.along_track || t.len() == n) {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "swath granule {} 'times_ms' length {} must be 1, along_track ({}), or {}",
                    self.granule_id,
                    t.len(),
                    self.along_track,
                    n
                )));
            }
        }
        if let Some(det) = self.detector_rows {
            if det == 0 {
                return Err(DggsStreamError::InvalidParameter(
                    "'detector_rows' must be positive".into(),
                ));
            }
        }
        Ok(())
    }

    #[inline]
    pub fn pixel_time_ms(&self, row: usize, col: usize) -> Option<i64> {
        let times = self.times_ms.as_ref()?;
        if times.len() == 1 {
            times[0]
        } else if times.len() == self.along_track {
            times[row]
        } else {
            times[row * self.across_track + col]
        }
    }

    #[inline]
    pub fn scan_index(&self, row: usize) -> u32 {
        match self.detector_rows {
            Some(det) if det > 0 => (row / det) as u32,
            _ => 0,
        }
    }

    /// Distance from nadir used by `OverlapRule::Cutline`: `|view_zenith|` if supplied, else
    /// normalized across-track distance `0.0..=1.0`.
    #[inline]
    pub fn nadir_distance(&self, row: usize, col: usize) -> f64 {
        let idx = row * self.across_track + col;
        if let Some(ref vz) = self.view_zenith {
            let v = vz[idx];
            if v.is_finite() {
                return v.abs();
            }
        }
        let half = ((self.across_track as f64) - 1.0) * 0.5;
        if half <= 0.0 {
            0.0
        } else {
            ((col as f64) - half).abs() / half
        }
    }
}

/// Configuration for [`scan_swaths`](crate::swath::scan_swaths).
#[derive(Debug, Clone)]
pub struct SwathConfig {
    pub grid: GridKind,
    pub resolutions: Vec<u8>,
    pub kind: PointKind,
    pub quantiles: Vec<QuantileTarget>,
    pub footprint: FootprintMode,
    pub footprint_weight: FootprintWeight,
    pub overlap_rule: OverlapRule,
    pub quality: QualityFilter,
    pub composite: CompositePeriod,
    pub bbox: Option<[f64; 4]>,
    pub min_count: Option<f64>,
    pub block_scanlines: usize,
    pub aggregation_budget_bytes: Option<usize>,
    pub spill_directory: Option<PathBuf>,
    pub columns: Option<Vec<String>>,
}

impl SwathConfig {
    pub fn new(grid: GridKind, resolutions: Vec<u8>) -> Self {
        Self {
            grid,
            resolutions,
            kind: PointKind::Continuous,
            quantiles: Vec::new(),
            footprint: FootprintMode::Auto,
            footprint_weight: FootprintWeight::Area,
            overlap_rule: OverlapRule::Average,
            quality: QualityFilter::default(),
            composite: CompositePeriod::None,
            bbox: None,
            min_count: None,
            block_scanlines: 64,
            aggregation_budget_bytes: None,
            spill_directory: None,
            columns: None,
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.resolutions.is_empty() {
            return Err(DggsStreamError::InvalidParameter(
                "swath scan needs at least one resolution".into(),
            ));
        }
        let max_res = self.grid.max_resolution();
        if let Some(&r) = self.resolutions.iter().find(|&&r| r > max_res) {
            return Err(DggsStreamError::InvalidParameter(format!(
                "resolution {r} is outside {}'s range 0..={max_res}",
                self.grid.label()
            )));
        }
        if self.kind == PointKind::Categorical && !self.quantiles.is_empty() {
            return Err(DggsStreamError::InvalidParameter(
                "quantiles apply to continuous swath scans only".into(),
            ));
        }
        self.quality.validate()?;
        if let Some(m) = self.min_count {
            if !m.is_finite() || m < 0.0 {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "min_count must be non-negative, got {m}"
                )));
            }
        }
        if self.block_scanlines == 0 {
            return Err(DggsStreamError::InvalidParameter(
                "block_scanlines must be positive".into(),
            ));
        }
        if let Some([w, s, e, n]) = self.bbox {
            if ![w, s, e, n].iter().all(|v| v.is_finite()) || s > n {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "invalid bbox [{w}, {s}, {e}, {n}]"
                )));
            }
        }
        if let Some(budget) = self.aggregation_budget_bytes {
            let floor = self.resolutions.len() * 64 * 1024;
            if budget < floor {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "aggregation_budget_bytes must be at least {floor}"
                )));
            }
        }
        Ok(())
    }
}

/// Telemetry counters reported by `SwathBatchReader::stats`.
#[derive(Debug, Clone, Default, Serialize)]
pub struct SwathStats {
    pub granules_read: usize,
    pub blocks_read: usize,
    pub pixels_total: u64,
    pub pixels_used: u64,
    pub pixels_qa_filtered: u64,
    pub pixels_nodata: u64,
    pub pixels_bbox_filtered: u64,
    pub peak_cells: usize,
    pub spill_runs: u64,
    pub evicting: bool,
    pub eviction_key: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn composite_periods_parse_to_their_length() {
        const HOUR: i64 = 3_600_000;
        for (text, expected) in [
            ("", CompositePeriod::None),
            ("none", CompositePeriod::None),
            (" Hourly ", CompositePeriod::Hourly),
            ("1h", CompositePeriod::Hourly),
            ("daily", CompositePeriod::Daily),
            ("1d", CompositePeriod::Daily),
            ("monthly", CompositePeriod::Monthly),
            ("6h", CompositePeriod::FixedMs(6 * HOUR)),
            ("3d", CompositePeriod::FixedMs(72 * HOUR)),
            ("90s", CompositePeriod::FixedMs(90_000)),
        ] {
            assert_eq!(CompositePeriod::parse(text).unwrap(), expected, "{text}");
        }
        for text in [
            "0h",
            "-6h",
            "0d",
            "0s",
            "h",
            "1.5h",
            "6x",
            "weekly",
            "9223372036854775807d",
        ] {
            assert!(CompositePeriod::parse(text).is_err(), "{text}");
        }
    }
}
