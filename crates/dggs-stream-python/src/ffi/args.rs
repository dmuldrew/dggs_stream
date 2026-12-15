//! Parsing of C-ABI arguments and the `options` JSON object into a [`PyScanConfig`].

use std::ffi::{c_char, c_int, CStr};

use dggs_stream_core::aggregator::multi_horizon::{QuantileTarget, ScanPartition, SpectralFormula};
use dggs_stream_core::aggregator::{CategoryRemapper, SamplingPattern};
use dggs_stream_core::aggregator::{NodataPolicy, OutputPolicy};
use dggs_stream_core::columnar::CategoricalFormat;
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::raster::mosaic::{resolve_raster_sources, OverlapRule};
use dggs_stream_core::resolution::ResolutionSpec;
use dggs_stream_core::scalar_ops::{parse_bbox_str, try_parse_resolutions_str_for};
use dggs_stream_core::transfer::TransferMode;

use crate::config::PyScanConfig;
use crate::ffi::opt_cstr;

/// Resolutions of `grid` from a C string: a list, or `auto` / `auto+N` / `auto-N` (the
/// resolution whose cells match the raster's pixel size, see
/// [`dggs_stream_core::resolution`]). NULL means the default `[8]`. An empty string is
/// rejected like any other list without a resolution.
///
/// # Safety
/// `ptr` must be null or a valid NUL-terminated string.
pub(crate) unsafe fn parse_c_resolutions(
    grid: GridKind,
    ptr: *const c_char,
) -> Result<ResolutionSpec> {
    if ptr.is_null() {
        return Ok(ResolutionSpec::Fixed(vec![8]));
    }
    // SAFETY: `ptr` is non-null and NUL-terminated (caller contract).
    let s = unsafe { CStr::from_ptr(ptr) }.to_string_lossy();
    if let Some(auto) = ResolutionSpec::parse_auto(&s) {
        return auto;
    }
    try_parse_resolutions_str_for(grid, &s)
        .map(ResolutionSpec::Fixed)
        .ok_or_else(|| {
            DggsStreamError::InvalidParameter(format!(
                "Invalid resolutions '{s}': expected 'auto', 'auto-finer', 'auto-coarser', 'auto+N', 'auto-N' or {} \
                 resolutions between 0 and {}, e.g. 7,8",
                grid.label(),
                grid.max_resolution()
            ))
        })
}

/// A grid name (`h3`, `a5`, `s2`, `healpix`, case-insensitive).
pub(crate) fn parse_grid(name: &str) -> Result<GridKind> {
    GridKind::parse(name).ok_or_else(|| {
        DggsStreamError::InvalidParameter(format!(
            "Invalid grid '{name}': expected {}",
            GridKind::EXPECTED
        ))
    })
}

/// The grid named by a C string; NULL or empty means H3.
///
/// # Safety
/// `ptr` must be null or a valid NUL-terminated string.
pub(crate) unsafe fn parse_c_grid(ptr: *const c_char) -> Result<GridKind> {
    // SAFETY: null or NUL-terminated (caller contract), as `opt_cstr` requires.
    match unsafe { opt_cstr(ptr) } {
        None => Ok(GridKind::H3),
        Some(name) => parse_grid(&name),
    }
}

/// The `grid` of an `options` JSON object (H3 when there is no object or no `grid`),
/// read ahead of the other options because it bounds the resolutions.
pub(crate) fn grid_of_options(options: Option<&str>) -> Result<GridKind> {
    let Some(json) = options else {
        return Ok(GridKind::H3);
    };
    let opts: PyScanOptions = serde_json::from_str(json)
        .map_err(|e| DggsStreamError::InvalidParameter(format!("Invalid scan options: {e}")))?;
    opts.grid.as_deref().map_or(Ok(GridKind::H3), parse_grid)
}

/// The `categorical` and `ground_area` an `options` JSON gives (`None` where absent).
/// Invalid JSON reads as neither; parsing the options later reports it.
pub(crate) fn kind_options(options: Option<&str>) -> (Option<bool>, Option<bool>) {
    options
        .and_then(|json| serde_json::from_str::<PyScanOptions>(json).ok())
        .map_or((None, None), |opts| (opts.categorical, opts.ground_area))
}

/// Categorical output format from a C string; NULL or empty means `wide`.
///
/// # Safety
/// `ptr` must be null or a valid NUL-terminated string.
pub(crate) unsafe fn parse_c_format(ptr: *const c_char) -> Result<CategoricalFormat> {
    // SAFETY: `ptr` is null or NUL-terminated (caller contract), as `opt_cstr` requires.
    match unsafe { opt_cstr(ptr) } {
        None => Ok(CategoricalFormat::Wide),
        Some(s) if s.eq_ignore_ascii_case("wide") => Ok(CategoricalFormat::Wide),
        Some(s) if s.eq_ignore_ascii_case("long") => Ok(CategoricalFormat::Long),
        Some(s) => Err(DggsStreamError::InvalidParameter(format!(
            "Invalid format '{s}': expected 'wide' or 'long'"
        ))),
    }
}

/// Like [`parse_bbox_str`], but also rejects non-numeric entries rather than skipping them.
fn parse_bbox_strict(s: &str) -> Option<[f64; 4]> {
    let all_numeric = s
        .split(|c: char| c == ',' || c.is_whitespace())
        .filter(|item| !item.is_empty())
        .all(|item| item.parse::<f64>().is_ok());
    if all_numeric {
        parse_bbox_str(s)
    } else {
        None
    }
}

/// A comma-separated column list from a C string (NULL for none); blank names are dropped.
///
/// # Safety
/// `ptr` must be null or a valid NUL-terminated string.
unsafe fn parse_c_columns(ptr: *const c_char) -> Option<Vec<String>> {
    // SAFETY: null or NUL-terminated (caller contract), as `opt_cstr` requires.
    unsafe { opt_cstr(ptr) }.map(|s| {
        s.split(',')
            .map(|c| c.trim().to_string())
            .filter(|c| !c.is_empty())
            .collect()
    })
}

/// # Safety
/// Every C string argument must be null or a valid NUL-terminated string.
#[allow(clippy::too_many_arguments)]
pub(crate) unsafe fn build_py_scan_config(
    grid: GridKind,
    path: *const c_char,
    resolutions: *const c_char,
    categorical: c_int,
    format: *const c_char,
    crs: *const c_char,
    has_nodata: c_int,
    nodata: f64,
    bbox: *const c_char,
    columns: *const c_char,
    limit: i64,
) -> Result<PyScanConfig> {
    // SAFETY: every C string argument is null or NUL-terminated (caller contract), as
    // `opt_cstr` requires.
    unsafe {
        let path_str = opt_cstr(path)
            .ok_or_else(|| DggsStreamError::InvalidParameter("Missing input raster path".into()))?;
        let fmt = parse_c_format(format)?;
        let crs_opt = opt_cstr(crs);
        // `auto` is measured on the raster, opened (headers only) as the scan will.
        let res_vec = match parse_c_resolutions(grid, resolutions)? {
            ResolutionSpec::Fixed(resolutions) => resolutions,
            auto => {
                let paths = resolve_raster_sources(&path_str)?;
                auto.resolve_paths(grid, &paths, crs_opt.as_deref())?
            }
        };
        let nodata_opt = if has_nodata != 0 { Some(nodata) } else { None };
        let bbox_opt = opt_cstr(bbox)
            .map(|s| {
                parse_bbox_strict(&s).ok_or_else(|| {
                    DggsStreamError::InvalidParameter(format!(
                        "Invalid bbox '{s}': expected four numbers min_lon,min_lat,max_lon,max_lat"
                    ))
                })
            })
            .transpose()?;
        let cols_opt = parse_c_columns(columns);
        let limit_opt = if limit >= 0 {
            Some(limit as usize)
        } else {
            None
        };

        Ok(PyScanConfig {
            path: path_str,
            grid,
            resolutions: res_vec,
            categorical: categorical != 0,
            format: fmt,
            crs: crs_opt,
            nodata: nodata_opt,
            bbox: bbox_opt,
            columns: cols_opt,
            batch_size: 2048,
            limit: limit_opt,
            ..Default::default()
        })
    }
}

/// Scan options beyond the positional C-ABI arguments, passed to the `_v2` entry points as
/// a JSON object. Every field is optional; unknown fields are rejected so a typo is an
/// error rather than a silently ignored option.
#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PyScanOptions {
    /// `h3` (default), `a5`, `s2` or `healpix`.
    pub(crate) grid: Option<String>,
    aggregation_budget_mb: Option<i64>,
    decode_budget_mb: Option<i64>,
    /// Aggregation (kernel) threads on a dedicated pool.
    workers: Option<i64>,
    /// Chunk decompression threads.
    decode_workers: Option<i64>,
    /// Concurrent remote range requests.
    fetch_workers: Option<i64>,
    /// Apply each band's GDAL `SCALE`/`OFFSET` (default true).
    scale_offset: Option<bool>,
    /// `ground_area`: true, false, or absent (`None`). Scans read absent as false; merges
    /// infer an absent kind from the partial states.
    pub(crate) ground_area: Option<bool>,
    /// `categorical`: the merge's explicit kind (true or false); absent is inferred. Scans
    /// take `categorical` as a C argument, and a value here must agree with it.
    pub(crate) categorical: Option<bool>,
    /// Merge-only: compact partial states back into `(resolution, <grid>_index, partial_state)`
    /// without finalizing or applying filters.
    pub(crate) partial: Option<bool>,
    band: Option<i64>,
    pub(crate) bands: Option<Vec<usize>>,
    sampling: Option<String>,
    pub(crate) overlap_rule: Option<String>,
    min_majority_fraction: Option<f64>,
    spectral_formula: Option<String>,
    nir_band: Option<i64>,
    red_band: Option<i64>,
    green_band: Option<i64>,
    blue_band: Option<i64>,
    swir_band: Option<i64>,
    quantiles: Option<String>,
    remap: Option<String>,
    min_count: Option<f64>,
    min_mean: Option<f64>,
    max_mean: Option<f64>,
    /// `omit` (default) or `emit`.
    pub(crate) nodata_policy: Option<String>,
    pub(crate) emit_nodata_value: Option<f64>,
    pub(crate) decimals: Option<i64>,
    /// `auto` (default), `assign_centers`, `interpolate` or `overlay`.
    pub(crate) transfer: Option<String>,
    pub(crate) interpolation: Option<String>,
    pub(crate) overlay_weighted: Option<bool>,
    pub(crate) mass_preserve: Option<bool>,
    pub(crate) valid_coverage_threshold: Option<f64>,
    /// `values`, `N:min:max` or comma-separated bin edges.
    histogram: Option<String>,
    /// `count` (default) or `area`.
    histogram_weight: Option<String>,
    /// `none` (default), `fraction` or `density`.
    histogram_normalize: Option<String>,
}

/// The output policy of an options object: `nodata_policy`, `emit_nodata_value` and
/// `decimals`, checked as the other engines check them.
pub(crate) fn output_policy_of(
    nodata_policy: Option<&str>,
    emit_nodata_value: Option<f64>,
    decimals: Option<i64>,
) -> Result<OutputPolicy> {
    let mut policy = OutputPolicy::default();
    if let Some(name) = nodata_policy {
        policy.nodata = NodataPolicy::parse(name).ok_or_else(|| {
            DggsStreamError::InvalidParameter(format!(
                "Invalid nodata_policy '{name}': expected {}",
                NodataPolicy::EXPECTED
            ))
        })?;
    }
    if let Some(value) = emit_nodata_value {
        if !policy.emits_nodata() {
            return Err(DggsStreamError::InvalidParameter(
                "emit_nodata_value needs nodata_policy 'emit'".into(),
            ));
        }
        policy.nodata_value = Some(value);
    }
    if let Some(decimals) = decimals {
        let max = i64::from(dggs_stream_core::aggregator::output_policy::MAX_DECIMALS);
        if !(0..=max).contains(&decimals) {
            return Err(DggsStreamError::InvalidParameter(format!(
                "decimals must be between 0 and {max}, got {decimals}"
            )));
        }
        policy.decimals = Some(decimals as u8);
    }
    Ok(policy)
}

/// Names accepted for `overlap_rule`, as in DuckDB's `overlap_rule :=`.
const OVERLAP_RULE_NAMES: &str = "cutline, first, average";
/// Names accepted for `spectral_formula`.
const SPECTRAL_FORMULA_NAMES: &str = "ndvi, ndwi, nbr, evi";

/// Core's [`OverlapRule::parse`] falls back to `Cutline` for unknown names; reject them
/// instead.
pub(crate) fn parse_overlap_rule_strict(name: &str) -> Result<OverlapRule> {
    match name.trim().to_ascii_lowercase().as_str() {
        "cutline" | "voronoi" | "nearest" | "first" | "priority" | "painter" | "average"
        | "mean" | "all" | "multi_temporal" => Ok(OverlapRule::parse(name)),
        _ => Err(DggsStreamError::InvalidParameter(format!(
            "Invalid overlap_rule '{name}': expected one of {OVERLAP_RULE_NAMES}"
        ))),
    }
}

/// Quantile targets in DuckDB's `quantiles :=` syntax (repeated targets are dropped).
pub(crate) fn parse_quantiles(spec: &str) -> Result<Vec<QuantileTarget>> {
    QuantileTarget::parse_list(spec)
}

fn budget_bytes(name: &str, mb: i64) -> Result<usize> {
    usize::try_from(mb)
        .ok()
        .filter(|&n| n > 0)
        .and_then(|n| n.checked_mul(1024 * 1024))
        .ok_or_else(|| {
            DggsStreamError::InvalidParameter(format!(
                "{name} must be a positive whole MiB value that fits in bytes, got {mb}"
            ))
        })
}

/// A 1-indexed band number option, or `default` when unset.
fn band_option(name: &str, value: Option<i64>, default: usize) -> Result<usize> {
    match value {
        None => Ok(default),
        Some(b) if b >= 1 => usize::try_from(b)
            .map_err(|_| DggsStreamError::InvalidParameter(format!("{name} {b} is too large"))),
        Some(b) => Err(DggsStreamError::InvalidParameter(format!(
            "{name} must be at least 1 (bands are 1-indexed), got {b}"
        ))),
    }
}

/// Parse the `options` JSON of the `_v2` entry points (NULL or empty means none) and apply
/// it to `cfg`, whose `categorical` flag must already be set.
fn apply_scan_options(cfg: &mut PyScanConfig, options: Option<&str>) -> Result<()> {
    let Some(json) = options else {
        return Ok(());
    };
    let opts: PyScanOptions = serde_json::from_str(json)
        .map_err(|e| DggsStreamError::InvalidParameter(format!("Invalid scan options: {e}")))?;

    cfg.aggregation_budget_bytes = opts
        .aggregation_budget_mb
        .map(|mb| budget_bytes("aggregation_budget_mb", mb))
        .transpose()?;
    cfg.decode_budget_bytes = opts
        .decode_budget_mb
        .map(|mb| budget_bytes("decode_budget_mb", mb))
        .transpose()?;
    for (name, value, slot) in [
        ("workers", opts.workers, &mut cfg.aggregation_workers),
        (
            "decode_workers",
            opts.decode_workers,
            &mut cfg.decode_workers,
        ),
        ("fetch_workers", opts.fetch_workers, &mut cfg.fetch_workers),
    ] {
        *slot = value
            .map(|n| {
                usize::try_from(n).ok().filter(|&n| n > 0).ok_or_else(|| {
                    DggsStreamError::InvalidParameter(format!(
                        "{name} must be a positive integer, got {n}"
                    ))
                })
            })
            .transpose()?;
    }
    cfg.scale_offset = opts.scale_offset.unwrap_or(true);
    cfg.partial = opts.partial.unwrap_or(false);
    cfg.band = band_option("band", opts.band, 1)?;
    if let Some(name) = &opts.sampling {
        cfg.sampling = SamplingPattern::parse(name)?;
    }
    if let Some(name) = &opts.overlap_rule {
        cfg.overlap_rule = parse_overlap_rule_strict(name)?;
    }
    if let Some(frac) = opts.min_majority_fraction {
        if !cfg.categorical {
            return Err(DggsStreamError::InvalidParameter(
                "min_majority_fraction applies to categorical scans only".into(),
            ));
        }
        if !(0.0..=1.0).contains(&frac) {
            return Err(DggsStreamError::InvalidParameter(format!(
                "min_majority_fraction must be between 0 and 1, got {frac}"
            )));
        }
        cfg.min_majority_fraction = Some(frac);
    }
    if let Some(spec) = &opts.quantiles {
        if cfg.categorical {
            return Err(DggsStreamError::InvalidParameter(
                "quantiles apply to continuous scans only".into(),
            ));
        }
        cfg.quantiles = parse_quantiles(spec)?;
    }
    if let Some(spec) = &opts.remap {
        if !cfg.categorical {
            return Err(DggsStreamError::InvalidParameter(
                "remap applies to categorical scans only".into(),
            ));
        }
        cfg.remapper = Some(CategoryRemapper::parse(spec)?.into_arc());
    }
    cfg.min_count = opts.min_count;
    cfg.valid_coverage_threshold = opts.valid_coverage_threshold;
    cfg.transfer = TransferMode::from_options(
        opts.transfer.as_deref(),
        opts.interpolation.as_deref(),
        opts.overlay_weighted,
        opts.mass_preserve,
    )?;
    cfg.histogram = dggs_stream_core::histogram::HistogramSpec::from_options(
        opts.histogram.as_deref(),
        opts.histogram_weight.as_deref(),
        opts.histogram_normalize.as_deref(),
    )?;
    if let Some(spec) = &cfg.histogram {
        // A histogram is a categorical aggregation; area weights run `overlay`.
        if !cfg.categorical {
            return Err(DggsStreamError::InvalidParameter(
                "histogram options apply to categorical scans only".into(),
            ));
        }
        if cfg.partition.is_some() {
            return Err(DggsStreamError::InvalidParameter(
                "histogram options cannot be combined with a partition".into(),
            ));
        }
        cfg.transfer = spec.transfer_mode(cfg.transfer)?;
    }
    cfg.output = output_policy_of(
        opts.nodata_policy.as_deref(),
        opts.emit_nodata_value,
        opts.decimals,
    )?;
    for (name, value) in [("min_mean", opts.min_mean), ("max_mean", opts.max_mean)] {
        if value.is_some() && cfg.categorical {
            return Err(DggsStreamError::InvalidParameter(format!(
                "{name} applies to continuous scans only"
            )));
        }
    }
    cfg.min_mean = opts.min_mean;
    cfg.max_mean = opts.max_mean;

    let band_args = [
        opts.nir_band,
        opts.red_band,
        opts.green_band,
        opts.blue_band,
        opts.swir_band,
    ];
    match &opts.spectral_formula {
        None => {
            if band_args.iter().any(Option::is_some) {
                return Err(DggsStreamError::InvalidParameter(
                    "nir_band, red_band, green_band, blue_band and swir_band need a \
                     spectral_formula"
                        .into(),
                ));
            }
        }
        Some(name) => {
            if cfg.categorical {
                return Err(DggsStreamError::InvalidParameter(
                    "spectral_formula applies to continuous scans only".into(),
                ));
            }
            // Defaults match DuckDB's `nir_band := 4, red_band := 3, ...`.
            let formula = SpectralFormula::parse(
                name,
                band_option("nir_band", opts.nir_band, 4)?,
                band_option("red_band", opts.red_band, 3)?,
                band_option("green_band", opts.green_band, 2)?,
                band_option("blue_band", opts.blue_band, 1)?,
                band_option("swir_band", opts.swir_band, 6)?,
            )
            .ok_or_else(|| {
                DggsStreamError::InvalidParameter(format!(
                    "Invalid spectral_formula '{name}': expected one of {SPECTRAL_FORMULA_NAMES}"
                ))
            })?;
            cfg.spectral_formula = Some(formula);
        }
    }
    cfg.ground_area = opts.ground_area.unwrap_or(false);
    if opts.categorical.is_some_and(|c| c != cfg.categorical) {
        return Err(DggsStreamError::InvalidParameter(
            "categorical is given twice with different values".into(),
        ));
    }
    if let Some(bands) = opts.bands {
        if cfg.categorical
            || opts.band.is_some()
            || cfg.spectral_formula.is_some()
            || !matches!(
                cfg.transfer,
                TransferMode::AssignCenters | TransferMode::Auto
            )
            || cfg.min_count.is_some()
            || cfg.min_mean.is_some()
            || cfg.max_mean.is_some()
        {
            return Err(DggsStreamError::InvalidParameter("bands requires a continuous center scan without band, spectral_formula or single-band filters".into()));
        }
        let mut seen = std::collections::HashSet::new();
        if bands.is_empty() || bands.iter().any(|&b| b == 0 || !seen.insert(b)) {
            return Err(DggsStreamError::InvalidParameter(
                "bands must contain distinct positive band numbers".into(),
            ));
        }
        cfg.bands = Some(bands);
    }
    Ok(())
}

/// [`build_py_scan_config`] plus the `_v2` `options` JSON.
///
/// # Safety
/// Every C string argument must be null or a valid NUL-terminated string.
#[allow(clippy::too_many_arguments)]
pub(crate) unsafe fn build_py_scan_config_v2(
    path: *const c_char,
    resolutions: *const c_char,
    categorical: c_int,
    format: *const c_char,
    crs: *const c_char,
    has_nodata: c_int,
    nodata: f64,
    bbox: *const c_char,
    columns: *const c_char,
    limit: i64,
    options: *const c_char,
) -> Result<PyScanConfig> {
    // SAFETY: every C string argument is null or NUL-terminated (caller contract).
    unsafe {
        let options = opt_cstr(options);
        let mut cfg = build_py_scan_config(
            grid_of_options(options.as_deref())?,
            path,
            resolutions,
            categorical,
            format,
            crs,
            has_nodata,
            nodata,
            bbox,
            columns,
            limit,
        )?;
        apply_scan_options(&mut cfg, options.as_deref())?;
        if cfg.partial {
            return Err(DggsStreamError::InvalidParameter(
                "partial applies to merge_partials only; use partition for partitioned raster scans"
                    .into(),
            ));
        }
        Ok(cfg)
    }
}

/// The configuration of a partial merge: `categorical`, `columns` and the scans' `options`
/// JSON (NULL for none), checked as a scan's are, but with no raster: a merge reads
/// resolutions and cells from its partial rows, so it never resolves `auto` resolutions
/// or opens a source. Options that only affect reading pixels are validated and ignored.
///
/// # Safety
/// `columns` and `options` must be null or valid NUL-terminated strings.
pub(crate) unsafe fn build_merge_config(
    categorical: bool,
    columns: *const c_char,
    options: *const c_char,
) -> Result<PyScanConfig> {
    // SAFETY: both are null or NUL-terminated (caller contract).
    unsafe {
        let options = opt_cstr(options);
        let mut cfg = PyScanConfig {
            grid: grid_of_options(options.as_deref())?,
            categorical,
            columns: parse_c_columns(columns),
            ..Default::default()
        };
        apply_scan_options(&mut cfg, options.as_deref())?;
        Ok(cfg)
    }
}

/// A stand-in partition for code paths that only need "this scan is partitioned" (schema
/// and projection resolution), not a particular partition.
pub(crate) fn placeholder_partition() -> ScanPartition {
    ScanPartition {
        index: 0,
        count: 1,
        mosaic_fingerprint: 0,
        blocks: Vec::new(),
    }
}

/// Parse the partition JSON argument of the `_partitioned` entry points.
///
/// # Safety
/// `partition` must be null or a valid NUL-terminated string.
pub(crate) unsafe fn parse_c_partition(partition: *const c_char) -> Result<ScanPartition> {
    // SAFETY: null or NUL-terminated (caller contract), as `opt_cstr` requires.
    let json = unsafe { opt_cstr(partition) }
        .ok_or_else(|| DggsStreamError::InvalidParameter("Missing scan partition".into()))?;
    ScanPartition::from_json(&json)
}

/// The optional partition argument of the `_v2` entry points: NULL or empty scans the
/// whole raster.
///
/// # Safety
/// `partition` must be null or a valid NUL-terminated string.
pub(crate) unsafe fn parse_c_opt_partition(
    partition: *const c_char,
) -> Result<Option<ScanPartition>> {
    // SAFETY: null or NUL-terminated (caller contract), as `opt_cstr` requires.
    unsafe { opt_cstr(partition) }
        .map(|json| ScanPartition::from_json(&json))
        .transpose()
}
