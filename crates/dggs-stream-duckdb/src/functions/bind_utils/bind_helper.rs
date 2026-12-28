use dggs_stream_core::aggregator::multi_horizon::{
    CompactionRule, MultiResolutionConfig, ScanExecutionOverrides,
};
use dggs_stream_core::aggregator::output_policy::{NodataPolicy, OutputPolicy};
use dggs_stream_core::resolution::ResolutionSpec;
use dggs_stream_core::transfer::TransferMode;
use std::ffi::CString;
use std::path::PathBuf;

use crate::aggregator::sampling::SamplingPattern;
use crate::ffi::{
    duckdb_bind_add_result_column, duckdb_bind_get_named_parameter, duckdb_bind_get_parameter,
    duckdb_bind_get_parameter_count, duckdb_bind_info, duckdb_bind_set_error,
    duckdb_create_logical_type, duckdb_destroy_logical_type, duckdb_destroy_value, duckdb_get_bool,
    duckdb_get_double, duckdb_get_int64, duckdb_get_uint64, duckdb_get_varchar,
    duckdb_is_null_value, duckdb_logical_type, duckdb_type, duckdb_value, from_duckdb_string,
    to_c_string,
};
use crate::grid::GridKind;
use crate::raster::mosaic::OverlapRule;

use super::parsing::{parse_bbox_str, strip_list_brackets};

/// Conservative WGS84 bounding box `[min_lon, min_lat, max_lon, max_lat]` for an H3 cell.
/// Accounts for high-latitude longitudinal widening, polar containment, and antimeridian
/// crossing (`min_lon > max_lon`), so `is_point_in_bbox` and `rect_intersects_bbox` never
/// clip valid samples belonging to `cell`.
pub fn cell_wgs84_bbox(cell: h3o::CellIndex) -> [f64; 4] {
    cell_wgs84_bbox_for(GridKind::H3, u64::from(cell)).unwrap_or([-180.0, -90.0, 180.0, 90.0])
}

/// Conservative WGS84 bounding box `[min_lon, min_lat, max_lon, max_lat]` for a cell on `grid`
/// ([`GridKind::wgs84_bbox`]).
pub fn cell_wgs84_bbox_for(grid: GridKind, cell_u64: u64) -> Option<[f64; 4]> {
    grid.wgs84_bbox(cell_u64)
}

/// The bounding box of a filter cell, or `None` if `cell` is not a cell of `grid`.
fn filter_cell_bbox(grid: GridKind, cell: u64) -> Option<[f64; 4]> {
    if grid == GridKind::H3 {
        return h3o::CellIndex::try_from(cell).ok().map(cell_wgs84_bbox);
    }
    cell_wgs84_bbox_for(grid, cell)
}

/// RAII guard ensuring DuckDB allocated value handle is destroyed
///
/// The handle is private so that only this module, which takes it straight
/// from a DuckDB getter, can construct one; `Drop` relies on that.
pub struct OwnedValue(duckdb_value);

impl OwnedValue {
    /// Take ownership of `val`; `None` for a null handle or an SQL NULL. The typed getters
    /// throw a C++ exception on an SQL NULL, which aborts the process.
    fn non_null(val: duckdb_value) -> Option<Self> {
        if val.is_null() {
            return None;
        }
        let val = Self(val);
        // SAFETY: `val` owns a live `duckdb_value`; the check only reads it.
        let is_sql_null = unsafe { duckdb_is_null_value(val.0) };
        (!is_sql_null).then_some(val)
    }
}

impl Drop for OwnedValue {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: a non-null handle was returned by `duckdb_bind_get_*parameter`,
            // which transfers ownership to us, and this guard is its only owner,
            // so it is destroyed exactly once.
            unsafe {
                duckdb_destroy_value(&mut self.0);
            }
        }
    }
}

/// Ergonomic, safe wrapper around DuckDB's `duckdb_bind_info`
///
/// Invariant: `info` is the live bind handle of the bind callback that
/// created the helper (see [`BindHelper::new`]); every safe method relies on it.
pub struct BindHelper {
    info: duckdb_bind_info,
}

impl BindHelper {
    /// # Safety
    /// `info` must be the `duckdb_bind_info` DuckDB passed to the current bind
    /// callback, and the helper must not be used after that callback returns.
    #[inline(always)]
    pub unsafe fn new(info: duckdb_bind_info) -> Self {
        Self { info }
    }

    /// The wrapped bind handle.
    #[inline(always)]
    pub fn info(&self) -> duckdb_bind_info {
        self.info
    }

    /// Number of positional parameters passed to the function
    #[inline(always)]
    pub fn parameter_count(&self) -> usize {
        // SAFETY: `self.info` is the live bind handle (struct invariant).
        unsafe { duckdb_bind_get_parameter_count(self.info) as usize }
    }

    /// Get a positional parameter value by index wrapped in an RAII `OwnedValue`. SQL NULL
    /// counts as not passed.
    #[inline(always)]
    pub fn get_owned_parameter(&self, index: usize) -> Option<OwnedValue> {
        if index >= self.parameter_count() {
            return None;
        }
        // SAFETY: `self.info` is the live bind handle (struct invariant) and `index` is below the
        // parameter count; ownership of the returned value passes to `OwnedValue`.
        let val = unsafe { duckdb_bind_get_parameter(self.info, index as u64) };
        OwnedValue::non_null(val)
    }

    /// Get a positional parameter value by index. The caller owns the returned
    /// handle and must release it with `duckdb_destroy_value`.
    #[inline(always)]
    pub fn get_parameter(&self, index: usize) -> duckdb_value {
        // SAFETY: `self.info` is the live bind handle (struct invariant); DuckDB
        // returns null for an out-of-range index rather than reading past the end.
        unsafe { duckdb_bind_get_parameter(self.info, index as u64) }
    }

    /// Extract a positional VARCHAR parameter as a Rust `String`
    pub fn get_string_param(&self, index: usize) -> Option<String> {
        let val = self.get_owned_parameter(index)?;
        // SAFETY: `val` owns a live `duckdb_value` until it drops at the end of this function; `duckdb_get_varchar` returns a fresh DuckDB-allocated string
        // (or null) that `from_duckdb_string` copies and frees.
        unsafe { from_duckdb_string(duckdb_get_varchar(val.0)) }
    }

    /// Extract a positional BIGINT parameter as `i64`
    pub fn get_int_param(&self, index: usize) -> Option<i64> {
        let val = self.get_owned_parameter(index)?;
        // SAFETY: `val` owns a live `duckdb_value` until it drops at the end of this function; the getter only reads it.
        unsafe { Some(duckdb_get_int64(val.0)) }
    }

    /// Extract a positional DOUBLE parameter as `f64`
    pub fn get_double_param(&self, index: usize) -> Option<f64> {
        let val = self.get_owned_parameter(index)?;
        // SAFETY: `val` owns a live `duckdb_value` until it drops at the end of this function; the getter only reads it.
        unsafe { Some(duckdb_get_double(val.0)) }
    }

    /// Get a named parameter by name wrapped in an RAII `OwnedValue`. SQL NULL counts as
    /// not passed.
    #[inline(always)]
    pub fn get_owned_named_parameter(&self, name: &str) -> Option<OwnedValue> {
        let c_name = to_c_string(name);
        // SAFETY: `self.info` is the live bind handle (struct invariant) and `c_name` is NUL-terminated
        // for the call; ownership of the returned value passes to `OwnedValue`.
        let val = unsafe { duckdb_bind_get_named_parameter(self.info, c_name.as_ptr()) };
        OwnedValue::non_null(val)
    }

    /// Get a named parameter by name. The caller owns the returned handle and
    /// must release it with `duckdb_destroy_value`.
    pub fn get_named_parameter(&self, name: &str) -> duckdb_value {
        let c_name = to_c_string(name);
        // SAFETY: `self.info` is the live bind handle (struct invariant) and
        // `c_name` is NUL-terminated for the call.
        unsafe { duckdb_bind_get_named_parameter(self.info, c_name.as_ptr()) }
    }

    /// Extract a named VARCHAR parameter as `String`
    pub fn get_named_string(&self, name: &str) -> Option<String> {
        let val = self.get_owned_named_parameter(name)?;
        // SAFETY: `val` owns a live `duckdb_value` until it drops at the end of this function; `duckdb_get_varchar` returns a fresh DuckDB-allocated string
        // (or null) that `from_duckdb_string` copies and frees.
        unsafe { from_duckdb_string(duckdb_get_varchar(val.0)) }
    }

    /// Extract a named BIGINT parameter as `i64`
    pub fn get_named_int(&self, name: &str) -> Option<i64> {
        let val = self.get_owned_named_parameter(name)?;
        // SAFETY: `val` owns a live `duckdb_value` until it drops at the end of this function; the getter only reads it.
        unsafe { Some(duckdb_get_int64(val.0)) }
    }

    /// Extract a named UBIGINT parameter as `u64`
    pub fn get_named_uint(&self, name: &str) -> Option<u64> {
        let val = self.get_owned_named_parameter(name)?;
        // SAFETY: `val` owns a live `duckdb_value` until it drops at the end of this function; the getter only reads it.
        unsafe { Some(duckdb_get_uint64(val.0)) }
    }

    /// Extract a named DOUBLE parameter as `f64`
    pub fn get_named_double(&self, name: &str) -> Option<f64> {
        let val = self.get_owned_named_parameter(name)?;
        // SAFETY: `val` owns a live `duckdb_value` until it drops at the end of this function; the getter only reads it.
        unsafe { Some(duckdb_get_double(val.0)) }
    }

    /// Extract a named BOOLEAN parameter as `bool`
    pub fn get_named_bool(&self, name: &str) -> Option<bool> {
        let val = self.get_owned_named_parameter(name)?;
        // SAFETY: `val` owns a live `duckdb_value` until it drops at the end of this function; the getter only reads it.
        unsafe { Some(duckdb_get_bool(val.0)) }
    }

    /// The `compact` parameter: `None` when absent, `Some(None)` for `false`, and the
    /// compaction rule for `true` (merge) or `'identical'`. An unknown value is an error.
    pub fn get_named_compaction(&self) -> Result<Option<Option<CompactionRule>>, String> {
        match self.get_named_string("compact") {
            None => Ok(None),
            Some(value) => CompactionRule::parse(&value).map(Some).ok_or_else(|| {
                format!(
                    "Invalid compact '{value}': expected {}",
                    CompactionRule::EXPECTED
                )
            }),
        }
    }

    /// Set an error message on the bind context and halt execution
    pub fn set_error(&self, msg: &str) {
        let c_err = CString::new(msg)
            .unwrap_or_else(|_| CString::new("Error in table function bind").unwrap());
        // SAFETY: `self.info` is the live bind handle (struct invariant); DuckDB copies the
        // NUL-terminated message before `c_err` drops.
        unsafe {
            duckdb_bind_set_error(self.info, c_err.as_ptr());
        }
    }

    /// Add a result column to the output schema with automated logical type lifecycle management
    pub fn add_result_column(&self, name: &str, duckdb_type: duckdb_type) {
        // SAFETY: `self.info` is the live bind handle (struct invariant). DuckDB copies the
        // name and logical type, so the type we created is destroyed once here.
        unsafe {
            let col_name = to_c_string(name);
            let mut logical_type = duckdb_create_logical_type(duckdb_type);
            duckdb_bind_add_result_column(self.info, col_name.as_ptr(), logical_type);
            duckdb_destroy_logical_type(&mut logical_type);
        }
    }

    /// Add a custom logical type column (e.g. GEOMETRY)
    ///
    /// # Safety
    /// `logical_type` must be a live DuckDB logical type for the duration of this call.
    pub unsafe fn add_custom_result_column(&self, name: &str, logical_type: duckdb_logical_type) {
        // SAFETY: `self.info` is the live bind handle (struct invariant), `logical_type` is
        // live for the call (caller contract), and DuckDB copies both arguments.
        unsafe {
            let col_name = to_c_string(name);
            duckdb_bind_add_result_column(self.info, col_name.as_ptr(), logical_type);
        }
    }

    // =========================================================================
    // High-Level Standard Raster Parameter Parsers
    // =========================================================================

    /// Parse `grid := 'h3' | 'a5'`, defaulting to `default_grid`.
    pub fn parse_grid(&self, default_grid: GridKind) -> Option<GridKind> {
        match self.get_named_string("grid") {
            Some(s) => match GridKind::parse(&s) {
                Some(g) => Some(g),
                None => {
                    self.set_error(&format!(
                        "Invalid grid parameter '{}': expected {}",
                        s,
                        GridKind::EXPECTED
                    ));
                    None
                }
            },
            None => Some(default_grid),
        }
    }

    /// The resolutions of `grid` to scan, from the first of these that is passed:
    /// 1. `resolutions := '7,8'` (comma/whitespace separated, or a list such as `[7, 8]`), or
    ///    `'auto'` (`'auto+1'`, `'auto-2'`, ...): the resolution whose cells are closest in
    ///    area to the pixels of the raster at `file_path` (`auto+N`: the N-th resolution
    ///    finer than a pixel, `auto-N`: the N-th at least pixel-sized)
    /// 2. `min_resolution := 6, max_resolution := 8` (inclusive range)
    /// 3. `resolution := 8`
    ///
    /// Every one that is passed must be valid: a malformed or out-of-range value, half a
    /// range or an unreadable raster is a binding error and returns `None`.
    ///
    /// The resolution is never positional: a table function registered through DuckDB's C API
    /// cannot take an optional second positional parameter.
    pub fn resolve_resolutions_for(
        &self,
        grid: GridKind,
        default_res: u8,
        file_path: &str,
        source_crs: Option<&str>,
    ) -> Option<Vec<u8>> {
        let resolved = self
            .parse_resolutions_for(grid, default_res)
            .and_then(|spec| match spec {
                ResolutionSpec::Fixed(resolutions) => Ok(resolutions),
                auto => {
                    // SAFETY: `self.info` is the live bind handle (struct invariant).
                    let factory = unsafe {
                        crate::functions::config::raster_source_factory_for_bind(self.info)
                    };
                    crate::raster::mosaic::resolve_raster_sources_with(file_path, factory.as_ref())
                        .and_then(|paths| {
                            auto.resolve_paths_with(grid, &paths, source_crs, factory.as_ref())
                        })
                        .map_err(|e| format!("resolutions: {e}"))
                }
            });
        self.or_bind_error(resolved)
    }

    /// The resolution parameters as [`Self::resolve_resolutions_for`] reads them, before an
    /// `auto` is measured on the raster.
    fn parse_resolutions_for(
        &self,
        grid: GridKind,
        default_res: u8,
    ) -> Result<ResolutionSpec, String> {
        let level = |name: &str| -> Result<Option<u8>, String> {
            let Some(value) = self.get_named_int(name) else {
                return Ok(None);
            };
            u8::try_from(value)
                .ok()
                .filter(|&res| res <= grid.max_resolution())
                .map(Some)
                .ok_or_else(|| {
                    format!(
                        "Invalid {name} {value}: {} resolutions are between 0 and {}",
                        grid.label(),
                        grid.max_resolution()
                    )
                })
        };
        let list = self
            .get_named_string("resolutions")
            .map(|s| ResolutionSpec::parse(grid, strip_list_brackets(&s)))
            .transpose()
            .map_err(|e| e.to_string())?;
        let range = match (level("min_resolution")?, level("max_resolution")?) {
            (None, None) => None,
            (Some(min), Some(max)) if min <= max => {
                Some(ResolutionSpec::Fixed((min..=max).collect()))
            }
            (Some(min), Some(max)) => {
                return Err(format!(
                    "min_resolution {min} is greater than max_resolution {max}"
                ))
            }
            _ => return Err("min_resolution and max_resolution must be passed together".into()),
        };
        let single = level("resolution")?.map(|res| ResolutionSpec::Fixed(vec![res]));
        Ok(list
            .or(range)
            .or(single)
            .unwrap_or_else(|| ResolutionSpec::Fixed(vec![default_res])))
    }

    /// The scan's spatial filter as a bounding box, and whether it came from a cell, from the
    /// first of these that is passed:
    /// 1. `min_lon, min_lat, max_lon, max_lat` (all four)
    /// 2. `bbox := 'min_lon,min_lat,max_lon,max_lat'`, or a list of the four numbers
    /// 3. `h3_cell` (BIGINT), then `h3_hex` (VARCHAR)
    /// 4. `a5_cell` / `s2_cell` / `healpix_cell` (UBIGINT), then `a5_hex` / ... (VARCHAR)
    ///
    /// Every one that is passed must be valid: anything else is a binding error and returns
    /// `None`, because ignoring a filter would scan the whole raster.
    pub fn parse_bbox_with_source(&self) -> Option<(Option<[f64; 4]>, bool)> {
        self.or_bind_error(self.spatial_filter())
    }

    fn spatial_filter(&self) -> Result<(Option<[f64; 4]>, bool), String> {
        let sides = ["min_lon", "min_lat", "max_lon", "max_lat"].map(|n| self.get_named_double(n));
        let corners = match sides {
            [None, None, None, None] => None,
            [Some(a), Some(b), Some(c), Some(d)] if [a, b, c, d].iter().all(|v| v.is_finite()) => {
                Some([a, b, c, d])
            }
            _ => {
                return Err(
                    "min_lon, min_lat, max_lon and max_lat must be passed together, \
                     as finite numbers"
                        .into(),
                )
            }
        };
        let bbox = self
            .get_named_string("bbox")
            .map(|s| {
                parse_bbox_str(strip_list_brackets(&s)).ok_or_else(|| {
                    format!(
                        "Invalid bbox '{s}': expected four numbers min_lon,min_lat,max_lon,max_lat"
                    )
                })
            })
            .transpose()?;

        // A west edge past the east one crosses the antimeridian, but latitudes cannot wrap.
        for [_, south, _, north] in [corners, bbox].into_iter().flatten() {
            if south > north {
                return Err(format!(
                    "Invalid bounding box: min_lat {south} is greater than max_lat {north}"
                ));
            }
        }

        let mut cell_bbox = None;
        for grid in [GridKind::H3, GridKind::A5, GridKind::S2, GridKind::Healpix] {
            let index_name = format!("{grid}_cell");
            // `h3_cell` is a BIGINT, whose negative values do not convert to UBIGINT.
            let cell = if grid == GridKind::H3 {
                self.get_named_int(&index_name).map(i128::from)
            } else {
                self.get_named_uint(&index_name).map(i128::from)
            };
            if let Some(cell) = cell {
                let found = u64::try_from(cell)
                    .ok()
                    .and_then(|cell| filter_cell_bbox(grid, cell))
                    .ok_or_else(|| {
                        format!(
                            "Invalid {index_name} {cell}: not a cell of {}",
                            grid.label()
                        )
                    })?;
                cell_bbox = cell_bbox.or(Some(found));
            }
            let hex_name = grid.hex_column_name();
            if let Some(hex) = self.get_named_string(hex_name) {
                // Leading zeros are allowed beyond the 16 digits `parse_hex_u64` reads.
                let significant = hex.trim().trim_start_matches('0');
                let found = crate::encoding::parse_hex_u64(significant)
                    .and_then(|cell| filter_cell_bbox(grid, cell))
                    .ok_or_else(|| {
                        format!(
                            "Invalid {hex_name} '{hex}': not the hexadecimal id of a cell of {}",
                            grid.label()
                        )
                    })?;
                cell_bbox = cell_bbox.or(Some(found));
            }
        }

        let bbox = corners.or(bbox);
        Ok((bbox.or(cell_bbox), bbox.is_none() && cell_bbox.is_some()))
    }

    /// A 1-based band number, `default` when `name` is not passed. Zero and negative
    /// numbers are binding errors.
    pub fn parse_band(&self, name: &str, default: usize) -> Option<usize> {
        let band = match self.get_named_int(name) {
            None => Ok(default),
            Some(band) => usize::try_from(band)
                .ok()
                .filter(|&b| b > 0)
                .ok_or_else(|| format!("Invalid {name} {band}: bands are numbered from 1")),
        };
        self.or_bind_error(band)
    }

    /// The value of `result`, or `None` after reporting its error to DuckDB.
    fn or_bind_error<T>(&self, result: Result<T, String>) -> Option<T> {
        result.map_err(|message| self.set_error(&message)).ok()
    }

    /// Parse the sampling preset; report unknown names as binding errors.
    pub fn parse_sampling(&self) -> Option<SamplingPattern> {
        match self.get_named_string("sampling") {
            Some(s) => match SamplingPattern::parse(&s) {
                Ok(pattern) => Some(pattern),
                Err(error) => {
                    self.set_error(&error.to_string());
                    None
                }
            },
            None => Some(SamplingPattern::default()),
        }
    }

    /// Parse the mosaic overlap rule (`cutline`, `first`, `average`); report unknown names
    /// as binding errors.
    pub fn parse_overlap_rule(&self) -> Option<OverlapRule> {
        match self.get_named_string("overlap_rule") {
            Some(s) => match OverlapRule::parse(&s) {
                Ok(rule) => Some(rule),
                Err(error) => {
                    self.set_error(&error.to_string());
                    None
                }
            },
            None => Some(OverlapRule::default()),
        }
    }

    /// Parse source coordinate reference system override (`source_crs` or `crs`)
    pub fn parse_source_crs(&self) -> Option<String> {
        self.get_named_string("source_crs")
            .or_else(|| self.get_named_string("crs"))
    }

    /// `scale_offset` (default true): convert stored values to physical
    /// values with each band's GDAL `SCALE`/`OFFSET` metadata.
    pub fn parse_scale_offset(&self) -> bool {
        self.get_named_bool("scale_offset").unwrap_or(true)
    }

    /// Parse the output options: `nodata_policy` (`'omit'` or `'emit'`),
    /// `emit_nodata_value` and `decimals`. Invalid values are binding errors.
    pub fn parse_output_policy(&self) -> Option<OutputPolicy> {
        let mut policy = OutputPolicy::default();
        if let Some(name) = self.get_named_string("nodata_policy") {
            match NodataPolicy::parse(&name) {
                Some(nodata) => policy.nodata = nodata,
                None => {
                    self.set_error(&format!(
                        "nodata_policy must be {}, got '{name}'",
                        NodataPolicy::EXPECTED
                    ));
                    return None;
                }
            }
        }
        if let Some(value) = self.get_named_double("emit_nodata_value") {
            if !value.is_finite() {
                self.set_error("emit_nodata_value must be finite; leave it unset for NULL");
                return None;
            }
            if !policy.emits_nodata() {
                self.set_error("emit_nodata_value needs nodata_policy := 'emit'");
                return None;
            }
            policy.nodata_value = Some(value);
        }
        if let Some(decimals) = self.get_named_int("decimals") {
            let max = i64::from(dggs_stream_core::aggregator::output_policy::MAX_DECIMALS);
            if !(0..=max).contains(&decimals) {
                self.set_error(&format!(
                    "decimals must be between 0 and {max}, got {decimals}"
                ));
                return None;
            }
            policy.decimals = Some(decimals as u8);
        }
        Some(policy)
    }

    /// Parse execution limits: `workers`/`threads` (aggregation),
    /// `decode_workers`, `fetch_workers`, `decode_budget_mb`, `aggregation_budget_mb`
    /// and `compaction_budget_mb`, plus `strict_transforms`.
    /// Non-positive values are errors.
    pub fn parse_execution(&self) -> Option<ExecutionParams> {
        let positive = |names: &[&str]| -> Result<Option<usize>, ()> {
            for name in names {
                if let Some(v) = self.get_named_int(name) {
                    if v <= 0 {
                        self.set_error(&format!("{} must be a positive integer", name));
                        return Err(());
                    }
                    return Ok(Some(v as usize));
                }
            }
            Ok(None)
        };
        let output = self.parse_output_policy()?;
        let transfer = match TransferMode::from_options(
            self.get_named_string("transfer").as_deref(),
            self.get_named_string("interpolation").as_deref(),
            self.get_named_bool("overlay_weighted"),
            self.get_named_bool("mass_preserve"),
        ) {
            Ok(transfer) => transfer,
            Err(e) => {
                self.set_error(&e.to_string());
                return None;
            }
        };
        let mut execution = ExecutionParams {
            output,
            transfer,
            valid_coverage_threshold: self.get_named_double("valid_coverage_threshold"),
            profile: self.get_named_bool("profile").unwrap_or(false),
            aggregation_workers: positive(&["workers", "threads"]).ok()?,
            decode_workers: positive(&["decode_workers"]).ok()?,
            fetch_workers: positive(&["fetch_workers"]).ok()?,
            decode_budget_mb: positive(&["decode_budget_mb"]).ok()?,
            aggregation_budget_mb: positive(&["aggregation_budget_mb"]).ok()?,
            compaction_budget_mb: positive(&["compaction_budget_mb"]).ok()?,
            strict_transforms: self.get_named_bool("strict_transforms").unwrap_or(false),
        };
        // The aggregation budget sizes the center-assignment kernel's accumulator map
        // alone; any other transfer would ignore it, so refuse it as Python does.
        if execution.aggregation_budget_mb.is_some()
            && !(execution.transfer.is_assign_centers() || execution.transfer.is_auto())
        {
            self.set_error(&format!(
                "aggregation_budget_mb applies only to transfer := 'assign_centers', not '{}'",
                execution.transfer.as_str()
            ));
            return None;
        }
        // Fill unset values from `SET dggs_stream_*` session options (v1.5.6
        // build) or `DGGS_STREAM_*` environment fallbacks.
        // SAFETY: `self.info` is the live bind handle (struct invariant).
        unsafe { crate::functions::config::apply_duckdb_config_options(self.info, &mut execution) };
        Some(execution)
    }

    /// The kind of scan: the `kind` option (`continuous`, `categorical` or `auto`), with
    /// the older `categorical` flag of the exporters as an alias. Reports an error and
    /// returns `None` for an unknown value, for `values` and `categorical` that disagree,
    /// and for an `auto` raster that cannot be classified.
    pub fn parse_kind(
        &self,
        common: &CommonRasterParams,
    ) -> Option<dggs_stream_core::kind::RasterKind> {
        use dggs_stream_core::kind::{KindSpec, RasterKind};
        let legacy = self.get_named_bool("categorical");
        let spec = match self.get_named_string("kind") {
            None if legacy == Some(true) => KindSpec::Categorical,
            None => KindSpec::Continuous,
            Some(text) => match KindSpec::parse(&text) {
                Ok(spec) => spec,
                Err(e) => {
                    self.set_error(&e.to_string());
                    return None;
                }
            },
        };
        if let (Some(flag), Some(kind)) = (legacy, spec.fixed()) {
            if flag != (kind == RasterKind::Categorical) {
                self.set_error(&format!(
                    "categorical := {flag} contradicts kind := '{kind}'; pass kind alone"
                ));
                return None;
            }
        }
        let resolved;
        let paths = if spec.fixed().is_none() && common.resolved_paths.is_empty() {
            // Exporters resolve their sources at execution; `auto` needs the header now.
            resolved = match crate::raster::mosaic::resolve_raster_sources_with(
                &common.file_path,
                common.remote_source_factory.as_ref(),
            ) {
                Ok(paths) => paths,
                Err(e) => {
                    self.set_error(&format!("Failed to resolve raster source(s): {e}"));
                    return None;
                }
            };
            &resolved
        } else {
            &common.resolved_paths
        };
        match spec.resolve(paths, common.band, common.remote_source_factory.as_ref()) {
            Ok(kind) => Some(kind),
            Err(e) => {
                self.set_error(&e.to_string());
                None
            }
        }
    }

    /// Parse common raster parameters shared across continuous and categorical aggregations
    pub fn parse_common_raster_params(&self, func_name: &str) -> Option<CommonRasterParams> {
        self.parse_common_raster_params_for(func_name, GridKind::H3, true)
    }

    /// Parse common raster parameters shared across continuous and categorical aggregations
    /// using `default_grid` when `grid` is not explicitly specified.
    pub fn parse_common_raster_params_for(
        &self,
        func_name: &str,
        default_grid: GridKind,
        resolve_sources: bool,
    ) -> Option<CommonRasterParams> {
        if self.parameter_count() < 1 {
            self.set_error(&format!(
                "{} requires at least 1 argument: file_path",
                func_name
            ));
            return None;
        }

        let file_path = match self.get_string_param(0) {
            Some(p) => p,
            None => {
                self.set_error("Invalid file_path parameter");
                return None;
            }
        };

        let grid = self.parse_grid(default_grid)?;
        let source_crs = self.parse_source_crs();
        let resolutions =
            self.resolve_resolutions_for(grid, 8, &file_path, source_crs.as_deref())?;
        let nodata = self.get_named_double("nodata");
        let scale_offset = self.parse_scale_offset();
        let band = self.parse_band("band", 1)?;
        let sampling = self.parse_sampling()?;
        let (bbox, bbox_from_cell) = self.parse_bbox_with_source()?;
        let compaction = match self.get_named_compaction() {
            Ok(rule) => rule.flatten(),
            Err(message) => {
                self.set_error(&message);
                return None;
            }
        };
        let compact = compaction.is_some();
        let compaction_rule = compaction.unwrap_or_default();
        let compaction_tolerance = self.get_named_double("compaction_tolerance");
        if let Some(t) = compaction_tolerance {
            if !(t.is_finite() && t >= 0.0) {
                self.set_error(&format!(
                    "compaction_tolerance must be a finite value >= 0, got {t}"
                ));
                return None;
            }
            if compaction != Some(CompactionRule::Identical) {
                self.set_error("compaction_tolerance needs compact := 'identical'");
                return None;
            }
        }
        let compaction_tolerance = compaction_tolerance.unwrap_or(0.0);
        let overlap_rule = self.parse_overlap_rule()?;
        let emit_geom = self
            .get_named_bool("geom")
            .unwrap_or_else(crate::ffi::is_geometry_available);
        let execution = self.parse_execution()?;

        // SAFETY: `self.info` is the live bind handle (struct invariant).
        let remote_source_factory =
            unsafe { crate::functions::config::raster_source_factory_for_bind(self.info) };
        let resolved_paths = if resolve_sources {
            let checked = crate::raster::mosaic::check_vrt_bands(&file_path, &[band]);
            match checked.and_then(|()| {
                crate::raster::mosaic::resolve_raster_sources_with(
                    &file_path,
                    remote_source_factory.as_ref(),
                )
            }) {
                Ok(paths) => paths,
                Err(e) => {
                    self.set_error(&format!("Failed to resolve raster source(s): {}", e));
                    return None;
                }
            }
        } else {
            // Export functions report unreadable inputs in their summary row at execution
            // time rather than failing binding; they resolve the source again there.
            Vec::new()
        };

        Some(CommonRasterParams {
            file_path,
            resolved_paths,
            grid,
            resolutions,
            source_crs,
            nodata,
            scale_offset,
            band,
            sampling,
            bbox,
            bbox_from_cell,
            compact,
            compaction_rule,
            compaction_tolerance,
            overlap_rule,
            emit_geom,
            execution,
            remote_source_factory,
        })
    }
}

// =============================================================================
// Common Raster Binding Parameters Struct
// =============================================================================

/// Standard parameters common to all raster aggregation table functions
#[derive(Debug, Clone)]
pub struct CommonRasterParams {
    pub file_path: String,
    /// Resolved source paths for scans that open their mosaic at bind time; empty
    /// for export functions, which deliberately resolve the source at execution.
    pub resolved_paths: Vec<PathBuf>,
    pub grid: GridKind,
    pub resolutions: Vec<u8>,
    pub source_crs: Option<String>,
    pub nodata: Option<f64>,
    /// `scale_offset`: calibrate stored values with GDAL band scale/offset.
    pub scale_offset: bool,
    pub band: usize,
    pub sampling: SamplingPattern,
    pub bbox: Option<[f64; 4]>,
    pub bbox_from_cell: bool,
    pub compact: bool,
    /// Which complete groups `compact` replaces (`compact := 'identical'`).
    pub compaction_rule: CompactionRule,
    /// How far apart a group's values may be under `compact := 'identical'`.
    pub compaction_tolerance: f64,
    pub overlap_rule: OverlapRule,
    pub emit_geom: bool,
    pub execution: ExecutionParams,
    /// Routes raster byte-range reads through the DuckDB file system when
    /// `dggs_stream_use_duckdb_fs` is set (v1.5.6 build only).
    pub remote_source_factory: Option<dggs_stream_core::io::http_range::RemoteSourceFactory>,
}

/// SQL execution limits and options. Each `None` keeps the streamer default.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct ExecutionParams {
    /// `nodata_policy`, `emit_nodata_value` and `decimals`: what all-NoData cells and
    /// output precision look like.
    pub output: OutputPolicy,
    /// `transfer`, `interpolation`, `overlay_weighted` and `mass_preserve`: how pixels
    /// map onto cells.
    pub transfer: TransferMode,
    /// Minimum valid fraction of the selected raster overlap.
    pub valid_coverage_threshold: Option<f64>,
    /// `profile`: print where the scan's time went on stderr when it ends, and keep the
    /// report as `dggs_stream_core::run_profile::last_report()`.
    pub profile: bool,
    /// `workers` / `threads`: dedicated aggregation pool size.
    pub aggregation_workers: Option<usize>,
    /// `decode_workers`: chunk decoding threads.
    pub decode_workers: Option<usize>,
    /// `fetch_workers`: concurrent remote range requests.
    pub fetch_workers: Option<usize>,
    /// `decode_budget_mb`: decoded chunk memory budget in MiB.
    pub decode_budget_mb: Option<usize>,
    /// `aggregation_budget_mb`: center-assignment accumulator budget in MiB.
    pub aggregation_budget_mb: Option<usize>,
    /// `compaction_budget_mb`: opt-in limit on pending compaction groups in MiB.
    pub compaction_budget_mb: Option<usize>,
    /// `strict_transforms`: fail the query when a valid sample point cannot
    /// be transformed to WGS84 instead of silently skipping it.
    pub strict_transforms: bool,
}

impl ExecutionParams {
    /// Apply the requested limits to a streamer configuration.
    pub fn apply(&self, config: &mut MultiResolutionConfig) {
        ScanExecutionOverrides {
            decode_budget_bytes: self
                .decode_budget_mb
                .map(|mb| mb.saturating_mul(1024 * 1024)),
            aggregation_budget_bytes: self
                .aggregation_budget_mb
                .map(|mb| mb.saturating_mul(1024 * 1024)),
            compaction_budget_bytes: self
                .compaction_budget_mb
                .map(|mb| mb.saturating_mul(1024 * 1024)),
            aggregation_workers: self.aggregation_workers,
            decode_workers: self.decode_workers,
            fetch_workers: self.fetch_workers,
            strict_transforms: Some(self.strict_transforms),
            ..Default::default()
        }
        .apply(config);
        config.apply_output_policy(self.output);
        config.transfer = self.transfer;
        config.require_aggregation_budget = self.aggregation_budget_mb.is_some();
        config.valid_coverage_threshold = self.valid_coverage_threshold;
        if self.profile {
            config.profile = Some(dggs_stream_core::run_profile::RunProfile::announcing());
        }
    }
}

pub type CommonRasterBindParams = CommonRasterParams;

impl CommonRasterParams {
    /// Build the core scan configuration described by these common parameters.
    ///
    /// Table scans add their scan-specific compaction flags afterwards; exporters use
    /// the configuration as built here.
    pub fn scan_config(&self) -> MultiResolutionConfig {
        let mut config = MultiResolutionConfig::new(self.resolutions.clone()).with_grid(self.grid);
        config.overlap_rule = self.overlap_rule;
        config.custom_crs = self.source_crs.clone();
        config.custom_nodata = self.nodata;
        config.apply_scale_offset = self.scale_offset;
        config.bbox = self.bbox;
        config.sampling = self.sampling.clone();
        config.band = self.band;
        self.execution.apply(&mut config);
        config.remote_source_factory = self.remote_source_factory.clone();
        config
    }

    /// Extract all common raster parameters from bind context
    pub fn extract(bind: &BindHelper, func_name: &str, default_compact: bool) -> Option<Self> {
        let mut params = bind.parse_common_raster_params(func_name)?;
        if bind.get_named_string("compact").is_none() {
            params.compact = default_compact;
        }
        Some(params)
    }
}

fn tile_pixel_span_deg(
    tile: &dggs_stream_core::raster::mosaic::TileDescriptor,
    lon: f64,
    lat: f64,
) -> Option<(f64, f64)> {
    let meta = &tile.reader.metadata;
    if meta.width == 0 || meta.height == 0 {
        return None;
    }
    let (mut col, mut row) = (f64::from(meta.width / 2), f64::from(meta.height / 2));
    if let Ok((x, y)) = tile.crs_transformer.wgs84_to_source(lon, lat) {
        if let Some((col_f, row_f)) = meta.geotransform.coord_to_pixel(x, y) {
            if col_f.is_finite() && row_f.is_finite() {
                col = col_f.floor().clamp(0.0, f64::from(meta.width - 1));
                row = row_f.floor().clamp(0.0, f64::from(meta.height - 1));
            }
        }
    }
    let mut corners = [(0.0, 0.0); 4];
    for (corner, (dc, dr)) in
        corners
            .iter_mut()
            .zip([(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 1.0)])
    {
        let (px, py) = meta.geotransform.pixel_to_coord(col + dc, row + dr);
        *corner = tile.crs_transformer.transform_point(px, py).ok()?;
    }
    let lon0 = corners[0].0;
    let mut min_dlon = 0.0_f64;
    let mut max_dlon = 0.0_f64;
    let mut min_lat = corners[0].1;
    let mut max_lat = corners[0].1;
    for &(c_lon, c_lat) in &corners[1..] {
        if !c_lon.is_finite() || !c_lat.is_finite() {
            return None;
        }
        let dlon = (c_lon - lon0 + 540.0).rem_euclid(360.0) - 180.0;
        min_dlon = min_dlon.min(dlon);
        max_dlon = max_dlon.max(dlon);
        min_lat = min_lat.min(c_lat);
        max_lat = max_lat.max(c_lat);
    }
    let dlon = max_dlon - min_dlon;
    let dlat = max_lat - min_lat;
    (dlon.is_finite() && dlat.is_finite() && (dlon > 0.0 || dlat > 0.0)).then_some((dlon, dlat))
}

/// Widen a cell-derived `config.bbox` by 1.5 pixel spans under `Overlay` so pixels
/// straddling the cell bbox whose centers lie just outside are not pruned away.
pub fn pad_cell_bbox_for_overlay(
    mosaic: &dggs_stream_core::raster::mosaic::MosaicReader,
    config: &mut MultiResolutionConfig,
    resolved_transfer: TransferMode,
) {
    if !matches!(resolved_transfer, TransferMode::Overlay { .. }) {
        return;
    }
    let Some([west, south, east, north]) = config.bbox else {
        return;
    };
    let lat = 0.5 * (south + north);
    let lon = if west <= east {
        0.5 * (west + east)
    } else {
        dggs_stream_core::grid::wrap_lon_180(west + 0.5 * ((east + 360.0) - west))
    };

    let mut max_dlon = 0.0_f64;
    let mut max_dlat = 0.0_f64;
    for tile in &mosaic.tiles {
        if let Some((dlon, dlat)) = tile_pixel_span_deg(tile, lon, lat) {
            max_dlon = max_dlon.max(dlon);
            max_dlat = max_dlat.max(dlat);
        }
    }
    if max_dlon <= 0.0 && max_dlat <= 0.0 {
        if let Ok(area_m2) =
            dggs_stream_core::resolution::mosaic_pixel_ground_area_m2_in_bbox(mosaic, config.bbox)
        {
            if area_m2.is_finite() && area_m2 > 0.0 {
                max_dlat = area_m2.sqrt() / 111_320.0;
                max_dlon = max_dlat / lat.to_radians().cos().abs().max(0.1);
            }
        }
    }
    if !(max_dlon.is_finite() && max_dlat.is_finite()) || (max_dlon <= 0.0 && max_dlat <= 0.0) {
        return;
    }
    let pad_lon = max_dlon * 1.5;
    let pad_lat = max_dlat * 1.5;
    let padded_south = (south - pad_lat).max(-90.0);
    let padded_north = (north + pad_lat).min(90.0);
    let lon_span = if west <= east {
        east - west
    } else {
        (east + 360.0) - west
    };
    let (padded_west, padded_east) = if lon_span + 2.0 * pad_lon >= 360.0 {
        (-180.0, 180.0)
    } else {
        (
            dggs_stream_core::grid::wrap_lon_180(west - pad_lon),
            dggs_stream_core::grid::wrap_lon_180(east + pad_lon),
        )
    };
    config.bbox = Some([padded_west, padded_south, padded_east, padded_north]);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_owned_value_null_safety() {
        let val = OwnedValue(std::ptr::null_mut());
        // Dropping null value must not panic or segfault
        drop(val);
    }

    #[test]
    fn common_params_build_scan_config() {
        let common = CommonRasterParams {
            file_path: "input.tif".into(),
            resolved_paths: Vec::new(),
            grid: GridKind::A5,
            resolutions: vec![4, 5],
            source_crs: Some("EPSG:4326".into()),
            nodata: Some(-1.0),
            scale_offset: false,
            band: 2,
            sampling: SamplingPattern::nine_point(),
            bbox: Some([-1.0, -2.0, 3.0, 4.0]),
            bbox_from_cell: false,
            compact: false,
            compaction_rule: CompactionRule::Merge,
            compaction_tolerance: 0.0,
            overlap_rule: OverlapRule::First,
            emit_geom: false,
            execution: ExecutionParams {
                decode_workers: Some(2),
                ..Default::default()
            },
            remote_source_factory: None,
        };

        let config = common.scan_config();
        assert_eq!(config.grid, GridKind::A5);
        assert_eq!(config.resolutions, vec![4, 5]);
        assert_eq!(config.custom_crs.as_deref(), Some("EPSG:4326"));
        assert_eq!(config.custom_nodata, Some(-1.0));
        assert!(!config.apply_scale_offset);
        assert_eq!(config.band, 2);
        assert_eq!(config.sampling, SamplingPattern::nine_point());
        assert_eq!(config.bbox, Some([-1.0, -2.0, 3.0, 4.0]));
        assert_eq!(config.overlap_rule, OverlapRule::First);
        assert_eq!(config.decode_workers, 2);
    }

    #[test]
    fn test_execution_params_override_streamer_defaults() {
        use crate::aggregator::multi_horizon::MultiResolutionConfig;
        let mut config = MultiResolutionConfig::new(vec![8]);
        let defaults = (
            config.aggregation_workers,
            config.decode_workers,
            config.fetch_workers,
        );
        ExecutionParams::default().apply(&mut config);
        assert_eq!(
            (
                config.aggregation_workers,
                config.decode_workers,
                config.fetch_workers
            ),
            defaults
        );
        ExecutionParams {
            aggregation_workers: Some(3),
            decode_workers: Some(2),
            fetch_workers: Some(5),
            decode_budget_mb: Some(32),
            compaction_budget_mb: Some(8),
            strict_transforms: true,
            ..Default::default()
        }
        .apply(&mut config);
        assert_eq!(config.aggregation_workers, Some(3));
        assert_eq!(config.decode_workers, 2);
        assert_eq!(config.fetch_workers, 5);
        assert_eq!(config.decode_budget_bytes, 32 * 1024 * 1024);
        assert_eq!(config.compaction_budget_bytes, Some(8 * 1024 * 1024));
        assert!(config.strict_transforms);
    }
}
