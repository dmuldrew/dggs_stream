//! The names of the raster scan options, shared by every binding.
//!
//! DuckDB's `raster_to_cells` and Python's `scan_raster` / `RasterArrowStream` must accept
//! the options in [`SHARED_SCAN_OPTIONS`](crate::scan_options::SHARED_SCAN_OPTIONS) under
//! exactly these names. Options that only one binding has are listed with the reason, so an
//! option added to one binding and not the other fails the parity tests of both until it is
//! added or listed here.

/// Options both bindings accept, under the same name.
pub const SHARED_SCAN_OPTIONS: &[&str] = &[
    "resolutions",
    "kind",
    "grid",
    "band",
    "bands",
    "crs",
    "nodata",
    "scale_offset",
    "bbox",
    "sampling",
    "overlap_rule",
    "transfer",
    "interpolation",
    "overlay_weighted",
    "mass_preserve",
    "valid_coverage_threshold",
    "ground_area",
    "partition",
    "strict_transforms",
    "workers",
    "decode_workers",
    "fetch_workers",
    "decode_budget_mb",
    "aggregation_budget_mb",
    "nodata_policy",
    "emit_nodata_value",
    "decimals",
    "min_count",
    // Continuous scans.
    "formula",
    "nir_band",
    "red_band",
    "green_band",
    "blue_band",
    "swir_band",
    "quantiles",
    "min_mean",
    "max_mean",
    // Categorical scans.
    "format",
    "remap",
    "min_majority_fraction",
    "histogram",
    "histogram_weight",
    "histogram_normalize",
];

/// Options only DuckDB's `raster_to_cells` accepts, and why.
pub const DUCKDB_ONLY_SCAN_OPTIONS: &[(&str, &str)] = &[
    (
        "resolution",
        "one resolution; Python's resolutions takes an int",
    ),
    (
        "min_resolution",
        "a resolution range; Python passes resolutions=range(a, b + 1)",
    ),
    (
        "max_resolution",
        "a resolution range; Python passes resolutions=range(a, b + 1)",
    ),
    ("source_crs", "older name of crs"),
    ("threads", "older name of workers"),
    ("percentiles", "older name of quantiles"),
    ("min_lon", "one bbox corner; Python passes bbox"),
    ("min_lat", "one bbox corner; Python passes bbox"),
    ("max_lon", "one bbox corner; Python passes bbox"),
    ("max_lat", "one bbox corner; Python passes bbox"),
    (
        "h3_cell",
        "cell pushdown; Python pushes a Polars filter on the cell column",
    ),
    (
        "h3_hex",
        "cell pushdown; Python pushes a Polars filter on the cell column",
    ),
    (
        "a5_cell",
        "cell pushdown; Python pushes a Polars filter on the cell column",
    ),
    (
        "a5_hex",
        "cell pushdown; Python pushes a Polars filter on the cell column",
    ),
    (
        "s2_cell",
        "cell pushdown; Python pushes a Polars filter on the cell column",
    ),
    (
        "s2_hex",
        "cell pushdown; Python pushes a Polars filter on the cell column",
    ),
    (
        "healpix_cell",
        "cell pushdown; Python pushes a Polars filter on the cell column",
    ),
    (
        "healpix_hex",
        "cell pushdown; Python pushes a Polars filter on the cell column",
    ),
    (
        "geom",
        "a DuckDB GEOMETRY column; Python returns the same cells as wkb",
    ),
    (
        "profile",
        "a stderr report; Python returns it from profile_raster()",
    ),
    ("compact", "not yet supported by the Python scan"),
    ("compaction_budget_mb", "only meaningful with compact"),
    (
        "compaction_tolerance",
        "only meaningful with compact = 'identical'",
    ),
    ("chunk_size", "accepted for compatibility and ignored"),
];

/// Options only the Python scans accept, and why.
pub const PYTHON_ONLY_SCAN_OPTIONS: &[(&str, &str)] = &[
    (
        "path",
        "the positional raster path (DuckDB's first argument)",
    ),
    ("categorical", "older spelling of kind='categorical'"),
    ("spectral_formula", "older name of formula"),
    ("columns", "column projection; DuckDB projects with SELECT"),
    ("limit", "row limit; DuckDB uses LIMIT"),
];

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn every_option_is_listed_once() {
        let mut seen = HashSet::new();
        for name in SHARED_SCAN_OPTIONS
            .iter()
            .chain(DUCKDB_ONLY_SCAN_OPTIONS.iter().map(|(n, _)| n))
            .chain(PYTHON_ONLY_SCAN_OPTIONS.iter().map(|(n, _)| n))
        {
            assert!(seen.insert(*name), "{name} is listed twice");
        }
    }

    #[test]
    fn kind_only_options_are_shared() {
        for name in crate::kind::CONTINUOUS_ONLY_OPTIONS
            .iter()
            .chain(crate::kind::CATEGORICAL_ONLY_OPTIONS)
        {
            assert!(
                SHARED_SCAN_OPTIONS.contains(name)
                    || DUCKDB_ONLY_SCAN_OPTIONS.iter().any(|(n, _)| n == name),
                "{name}"
            );
        }
    }
}
