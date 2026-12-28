# DataFusion & SedonaDB: `dggs-stream-sedona`

[← Engines Overview](README.md) · [← Back to README](../../README.md)

[`crates/dggs-stream-sedona`](../../crates/dggs-stream-sedona) is the Apache DataFusion adapter:
real DataFusion `TableProvider`s, table functions and scalar UDFs that register into a plain
`SessionContext` or into SedonaDB. It is a standalone workspace with DataFusion pinned to
SedonaDB's version. [Using with Apache DataFusion and SedonaDB](#using-with-apache-datafusion-and-sedonadb)
covers registering it, SQL, PMTiles output, partitioned scans and SedonaDB's Python API.

Underneath, its `scan` module (`dggs_stream_sedona::scan`) plans and runs the raster scans and
H3 scalar functions on `dggs_stream_core::columnar` types (`ColumnSchema`, `RecordBatch`,
`ColumnArray`) without DataFusion. The sections up to [Recipes](#recipes) describe that layer;
DataFusion code normally reaches it through the adapter instead. Its traits are deliberately not
named like DataFusion's: `RasterScan` (implemented by the two table providers),
`RasterScanExec` (their execution plans) and `CellScalarFn` (the scalar functions).

> Previously this layer was the separate `dggs-stream-datafusion` crate, which used DataFusion's
> trait names without depending on DataFusion. It moved into `dggs-stream-sedona`, its only
> user; see the [CHANGELOG](../../CHANGELOG.md).

```toml
[dependencies]
dggs-stream-sedona = { path = "crates/dggs-stream-sedona" }
```

## Quick Start

```rust
use dggs_stream_sedona::scan::{ContinuousRasterTableProvider, FilterPredicate, RasterScan};

let provider = ContinuousRasterTableProvider::try_new("dem.tif", vec![7, 8])?
    .with_crs("EPSG:4326")
    .with_batch_size(8192);

let filters = [FilterPredicate::MinCount(10.0), FilterPredicate::Resolution(8)];
// projection = h3_index (0), mean (2); limit = 1000
let plan = provider.scan(Some(&[0, 2]), &filters, Some(1000))?;

for batch in plan.execute()? {
    let batch = batch?;
    println!("{} rows", batch.num_rows);
}

// Or hand the result to any Arrow C Stream consumer
let stream = plan.execute_arrow_c_stream()?;
```

`try_new(source, resolutions)` accepts anything `resolve_raster_sources` accepts (a path,
folder, glob, comma-separated list or VRT). An empty `resolutions` vector defaults to `[8]`.

## Table Providers

### `ContinuousRasterTableProvider`

Schema: `ColumnSchema::continuous(&quantiles)` (see the [overview](README.md#output-schemas)).

| Builder | Maps to `MultiResolutionConfig` |
| :--- | :--- |
| `with_crs(crs)` | `custom_crs` |
| `with_nodata(v)` | `custom_nodata` |
| `with_scale_offset(b)` | `apply_scale_offset` (default `true`) |
| `with_bbox([min_lon, min_lat, max_lon, max_lat])` | `bbox` |
| `with_sampling(SamplingPattern)` | `sampling` (see [Super-Sampling](../super-sampling.md)) |
| `with_bands("3,1")?` or `with_bands("all")?` | Wide continuous output for one interleaved or band-separated raster. In SQL, pass `'bands=3,1'` (optionally with `'transfer=overlay'` and `'valid_coverage_threshold=0.5'`) to the continuous table function and select columns such as `band_3_mean`. |
| `with_band(n)` | `band` |
| `with_spectral_formula(SpectralFormula)` | `spectral_formula` (NDVI, NDWI, NBR, EVI) |
| `with_quantiles(Vec<QuantileTarget>)` | `quantiles`; adds one nullable `Float64` column per target |
| `with_min_count`, `with_min_mean`, `with_max_mean` | value filters |
| `with_compact(bool)` | parent compaction |
| `with_compact_identical()` | parent compaction of groups whose children hold one identical value only (`compact = 'identical'`) |
| `with_compact_tolerance(f64)` | as `with_compact_identical()`, also compacting continuous groups whose values all lie within the tolerance of each other |
| `with_overlap_rule(OverlapRule)` | mosaic overlap rule (`Cutline`, `First`, `Average`) |
| `with_batch_size(n)` | rows per `RecordBatch` (default 2048) |
| `with_strict_transforms(b)` | `strict_transforms`: fail the scan instead of skipping samples whose coordinate transform fails |
| `with_transform_failure_counter(Arc<AtomicU64>)` | `transform_failure_counter`: receives the number of skipped samples |
| `with_grid(GridKind)` | `grid`: `H3` (default), `A5`, `S2` or `Healpix`; the cell columns become `{grid}_index` / `{grid}_hex` ([Grids](../grids.md)) |
| `with_output_policy(OutputPolicy)` | NoData policy, NoData value and `decimals` ([Scan Options](../scan-options.md#nodata-policy-and-rounding)) |
| `with_transfer(TransferMode)` | `transfer`: `Auto` (default), `AssignCenters`, `Interpolate(Interpolation)` or `Overlay { weighted, mass_preserve }` ([Transfer Modes](../transfer-modes.md)) |
| `with_profile(Arc<RunProfile>)` | runtime profile of the scan ([Scan Options](../scan-options.md#runtime-profile)) |

### `CategoricalRasterTableProvider`

Schema: `categorical_wide()` (default) or `categorical_long()`.

| Builder | Effect |
| :--- | :--- |
| `with_format(CategoricalFormat::Wide \| Long)` | Output layout |
| `with_crs`, `with_nodata`, `with_bbox`, `with_batch_size`, `with_strict_transforms`, `with_transform_failure_counter` | As above |
| `with_remapper(Arc<CategoryRemapper>)` | Reclassify categories during ingestion |
| `with_min_count`, `with_min_majority_fraction` | Value filters |
| `with_grid`, `with_output_policy`, `with_transfer`, `with_profile` | As above (`Interpolate` takes `Nearest` only) |
| `with_histogram(HistogramSpec)` | Per-cell histogram; the `histogram` column becomes `List<Struct>` ([Scan Options](../scan-options.md#histograms)) |

## Pushdown

`RasterScan::scan(projection, filters, limit)` clones the provider's configuration,
narrows it with the filters and returns a `RasterScanExec`.

| `FilterPredicate` | Continuous | Categorical | Effect |
| :--- | :---: | :---: | :--- |
| `MinCount(v)` | Exact | Exact | Keeps the stricter of `v` and any configured minimum |
| `MinMean(v)`, `MaxMean(v)` | Exact | Unsupported | Keeps the stricter bound |
| `MinMajorityFraction(v)` | Unsupported | Exact | Keeps the stricter bound |
| `Resolution(r)` | Exact | Exact | Restricts the scan to `r`; an `r` outside the configured set yields an empty scan |
| `Bbox(b)` | Inexact | Inexact | Widens `b` by more than the largest cell diameter at the coarsest resolution, then intersects it with the configured bbox (a disjoint box yields an empty scan). Every cell that intersects `b` keeps the aggregates of an unfiltered scan; the extra cells near the widened edge are partial, so the caller must re-apply the predicate. Not pushed when `with_compact(true)` is set. A pushed box that misses every raster tile scans empty |
| `Other(_)` | Unsupported | Unsupported | Ignored by the scan |

Filters only ever narrow the table. A pushed `Bbox` differs from `with_bbox`: `with_bbox` is
part of the table definition and clips individual pixels, so cells straddling its edge are
aggregated from only their pixels inside the box. `supports_filters_pushdown(&filters)` returns the
classification above so a planner knows which predicates it still has to evaluate.

With `nodata_policy = emit`, `MinCount`, `MinMean`, `MaxMean` and `MinMajorityFraction` are
`Unsupported`: the scan keeps every empty cell whatever bound is set, so DataFusion applies these
filters to the rows. A cell whose statistic is NULL then fails the filter, as in any SQL table.

When compaction is enabled (`with_compact` or `compact_children`), that classification does not
apply: `supports_filters_pushdown` reports every predicate as `Unsupported`, and `scan` leaves all
of them to the caller as residual filters. Compaction changes both row identity and aggregate
values, so a `Resolution` or value filter applied inside the scan would drop compacted parent rows
the residual predicate is meant to see, or keep statistics computed from the filtered children.
The scan emits the full compacted table instead.

With the default `transfer = Auto`, the mode depends on the scanned resolutions and extent, so
narrowing them could change it. The provider resolves `Auto` for the full table and for the
table narrowed by the `Resolution` and `Bbox` filters it would push. When both give the same
mode, the scan runs in that mode and the classification above applies. When they differ, both
predicates are `Unsupported` and DataFusion applies them to the full table, so the rows are the
ones the unfiltered table holds. A pushed box that misses every tile counts as the same mode
(the scan is empty either way). Partitioned scans resolve `Auto` to `AssignCenters` and push
`Resolution` as before.

- **Projection**: `Some(&[indices])` projects the schema; only those columns are built.
- **Limit**: passed to the batch reader, which stops draining once the limit is reached.
  It is dropped when a `Bbox` is pushed, since that scan also emits cells the caller filters out,
  on scans with `nodata_policy = emit` when a value filter is present, and on compacted scans
  whenever predicates are present, since the caller re-applies them after
  the limit would have been spent.
- **Statistics**: `statistics()` returns `TableStatistics { num_rows, is_exact: false }`
  from `estimate_raster_cardinality`.

## Execution Plans

`ContinuousRasterExec` and `CategoricalRasterExec` implement `RasterScanExec`:

| Method | Returns |
| :--- | :--- |
| `schema()` | Projected `Arc<ColumnSchema>` |
| `execute()` | `Box<dyn Iterator<Item = Result<RecordBatch>> + Send>`; each call opens a new mosaic and streamer |
| `execute_arrow_c_stream()` | `ArrowArrayStream` wrapping `execute()` |

## Scalar UDFs

`CellScalarFn` has `name()`, `aliases()`, `return_type(&[ArrowDataType])` and
`invoke(&[ColumnArray]) -> ColumnArray`. Input validity propagates to the output.

| UDF | Signature(s) | Aliases |
| :--- | :--- | :--- |
| `H3ToStringUdf` | `h3_to_string(UInt64) -> Utf8` | |
| `StringToH3Udf` | `string_to_h3(Utf8) -> UInt64` | |
| `H3ToLatUdf`, `H3ToLngUdf` | `(UInt64) -> Float64` | |
| `H3GetResolutionUdf` | `h3_get_resolution(UInt64) -> Int64` | |
| `H3IsValidUdf` | `h3_is_valid(UInt64 \| Utf8) -> Boolean` | |
| `H3ToWkbUdf` | `h3_to_wkb(UInt64 \| Utf8) -> Binary` ([cell geometry](../sql-api-reference.md#cell-geometry)) | `h3_to_geometry`, `h3_cell_to_geometry` |
| `H3CellToParentUdf` | `h3_cell_to_parent(UInt64, Int64) -> UInt64`, `(Utf8, Int64) -> Utf8` | |

`default_scalar_udfs()` lists them all, and `find_scalar_udf(name)` finds one by name or alias
(ignoring ASCII case). In DataFusion they are registered by `dggs_stream_sedona::scalar_udfs()`.

### Points

`register_all` also adds the functions that aggregate a table of points, with the names,
arguments and results of the [DuckDB ones](../sql-api-reference.md#points-point_shares-and-the-point-aggregates):
the scalar `point_shares(lon, lat, resolution [, accuracy [, grid [, model, samples]]])`, a
`List<Struct<cell, fraction>>`, and the aggregates `point_stats`, `point_class_stats`,
`point_partial` and `point_class_partial` (`(value [, weight])`). The partial states merge with
`h3_merge_partials` and `h3_merge_categorical_partials`, whichever engine wrote them.

```sql
SELECT cell AS h3_index, st['count'] AS pings, st['mean'] AS mean_speed
FROM (
    SELECT s['cell'] AS cell, point_stats(speed, s['fraction']) AS st
    FROM (SELECT speed, unnest(point_shares(lon, lat, 9, accuracy_m)) AS s FROM pings)
    GROUP BY s['cell']
);
```

`s['cell']` needs DataFusion's `nested_expressions` feature, which is on by default. From
SedonaDB's Python API only `point_shares` is available, since its extension ABI registers
scalar functions but not these aggregates; `sum(fraction)` and `sum(fraction * value)` give
counts and sums.

```rust
use dggs_stream_sedona::scan::{find_scalar_udf, ColumnArray};

let cells = ColumnArray::UInt64 { values: vec![0x8828308281fffff], validity: None };
let hex = find_scalar_udf("h3_to_string").expect("default UDF").invoke(&[cells])?;
```

## Recipes

These mirror the [DuckDB SQL recipes](duckdb.md#sql-usage--recipes) as Rust builder calls.
The option types (`SamplingPattern`, `SpectralFormula`, `QuantileTarget`, `OverlapRule`,
`CategoryRemapper`) live in `dggs-stream-core`, so add it as a dependency next to
`dggs-stream-sedona`. The snippets assume a function returning
`dggs_stream_core::error::Result<()>`.

```rust
use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::{QuantileTarget, SpectralFormula};
use dggs_stream_core::aggregator::remap::CategoryRemapper;
use dggs_stream_core::aggregator::sampling::SamplingPattern;
use dggs_stream_core::raster::mosaic::OverlapRule;
use dggs_stream_sedona::scan::{
    find_scalar_udf, CategoricalFormat, CategoricalRasterTableProvider, ColumnArray,
    ContinuousRasterTableProvider, FilterPredicate, RasterScan,
};
```

### Basic continuous aggregation

```rust
let provider = ContinuousRasterTableProvider::try_new("elevation.tif", vec![8])?;
let plan = provider.scan(None, &[], None)?;
for batch in plan.execute()? {
    let batch = batch?;
    if let Some(ColumnArray::Float64 { values, .. }) = batch.column_by_name("mean") {
        println!("{} cells, first mean {:?}", batch.num_rows, values.first());
    }
}
```

### CRS, NoData, bounding box and sampling

```rust
let provider = ContinuousRasterTableProvider::try_new("temperature_global.tif", vec![9])?
    .with_crs("EPSG:4326")
    .with_nodata(-9999.0)
    .with_bbox([-122.50, 37.70, -122.35, 37.85])
    .with_sampling(SamplingPattern::parse("rgss")?);
```

### Multiple resolutions and quantiles in one pass

```rust
let provider = ContinuousRasterTableProvider::try_new("elevation.tif", vec![7, 8, 9])?
    .with_quantiles(QuantileTarget::parse_list("p50,p95,iqr")?); // adds p50, p95, iqr columns

// Push a resolution filter down: only resolution 8 is aggregated
let res8 = provider.scan(None, &[FilterPredicate::Resolution(8)], None)?;
```

### Value filters and pushdown

```rust
let filters = [FilterPredicate::MinCount(10.0), FilterPredicate::MinMean(500.0)];
let status = provider.supports_filters_pushdown(&filters); // [Exact, Exact]
let schema = provider.schema();
let projection = [schema.index_of("h3_index").unwrap(), schema.index_of("mean").unwrap()];
let plan = provider.scan(Some(&projection), &filters, Some(1000))?;
```

### Spectral indices and band selection

```rust
let ndvi = ContinuousRasterTableProvider::try_new("sentinel2_l2a.tif", vec![9])?
    .with_spectral_formula(SpectralFormula::Ndvi { nir_band: 8, red_band: 4 });

let band3 = ContinuousRasterTableProvider::try_new("multiband.tif", vec![8])?.with_band(3);
```

### Mosaics and remote COGs

```rust
let mosaic = ContinuousRasterTableProvider::try_new("tiles/tile_*.tif", vec![8])?
    .with_overlap_rule(OverlapRule::First);
let remote = ContinuousRasterTableProvider::try_new("https://example.com/rasters/cog_elevation.tif", vec![8])?;
```

### Categorical aggregation and remapping

```rust
// Wide (default): majority class, fractions, histogram JSON
let wide = CategoricalRasterTableProvider::try_new("worldcover_2021.tif", vec![8])?
    .with_min_majority_fraction(0.5);

// Long: one row per (cell, class), with classes reclassified during ingestion
let long = CategoricalRasterTableProvider::try_new("nlcd_landcover_2021.tif", vec![8])?
    .with_format(CategoricalFormat::Long)
    .with_remapper(Arc::new(CategoryRemapper::parse("41..43: 1, 21..24: 2, else: null")?));
```

### Scalar UDFs over a batch column

```rust
let to_parent = find_scalar_udf("h3_cell_to_parent").expect("default UDF");
let to_lat = find_scalar_udf("h3_to_lat").expect("default UDF");
let plan = provider.scan(Some(&[0]), &[], Some(10))?; // h3_index only
for batch in plan.execute()? {
    let cells = batch?.columns.remove(0);
    let parents = to_parent.invoke(&[
        cells.clone(),
        ColumnArray::Int64 { values: vec![6; cells.len()], validity: None },
    ])?;
    let lat = to_lat.invoke(&[cells])?;
}
```

### Exports

The `scan` layer has no file writers. For Parquet/GeoParquet or PMTiles, use
the core exporters (`ParquetWriter`, `PmtilesTiler`, see [Core](core.md#file-exporters))
with the same `MultiResolutionConfig`, or write the Arrow stream with any Arrow-based writer.
In real DataFusion and SedonaDB, `dggs-stream-sedona` adds `COPY ... TO '*.pmtiles'`; see
[PMTiles output](#pmtiles-output-copy--to-pmtiles).

### Other grids and scan options in SQL

```sql
-- S2 cells about one pixel in size
SELECT s2_index, mean FROM s2_raster_continuous_aggregate('dem.tif', 'auto');
-- The H3 function with a grid argument, interpolated at cell centers, rounded
SELECT healpix_index, mean
FROM h3_raster_continuous_aggregate('dem.tif', 'auto+2', 'healpix',
                                    'transfer=interpolate', 'interpolation=bicubic', 'decimals=2');
-- Binned histograms as List<Struct>
SELECT h3_index, histogram
FROM h3_raster_categorical_aggregate('dem.tif', 8, 'histogram=4:0:2000');
```

## Using with Apache DataFusion and SedonaDB

[`crates/dggs-stream-sedona`](../../crates/dggs-stream-sedona) is the real DataFusion adapter.
It depends on `datafusion`/`arrow` at the versions [SedonaDB](https://github.com/apache/sedona-db)
pins (currently DataFusion `=54.1.0`, arrow `58`), so the same objects register into a plain
`SessionContext` or into `SedonaContext::ctx`:

```rust
let ctx = sedona::context::SedonaContext::new_local_interactive().await?;
dggs_stream_sedona::register_all(&ctx.ctx); // or a plain datafusion SessionContext

ctx.sql(
    "SELECT h3_index, mean FROM h3_raster_continuous_aggregate('dem.tif', 8)
     WHERE count >= 4
       AND ST_Intersects(wkb, ST_SetSRID(ST_GeomFromWKT('POINT (-122.42 37.77)'), 4326))",
).await?.show().await?;
```

| Piece | What it does |
| :--- | :--- |
| `RasterTable` | `datafusion::catalog::TableProvider` over a configured `Continuous`/`CategoricalRasterTableProvider`. Aggregation runs on DataFusion's blocking pool and streams through the Arrow C Stream into a `StreamingTableExec` without copying. Projection (including empty, for `COUNT(*)`) is pushed down; `LIMIT` is pushed to the reader and `StreamingTableExec` only when every supplied filter is `Exact` (or there are none). Otherwise the caller applies the limit after residual filtering. A `WHERE` filter is pushed only as far as the wrapped provider's `supports_filters_pushdown` allows, so on compacted tables (and for non-`resolution` filters on partitioned ones) DataFusion evaluates it on the completed rows. |
| Filter pushdown | `count`/`total_count >= x`, `mean >= x`, `mean <= x`, `mean BETWEEN a AND b`, `majority_fraction >= x` and `resolution = n` are `Exact`; the strict forms (`>`, `<`) push the inclusive bound as `Inexact` and DataFusion re-applies them. The value filters are `Unsupported` with `nodata_policy=emit`, and those on `mean` and `majority_fraction` with `decimals`. Anything else is `Unsupported`. |
| Spatial pushdown | `ST_Intersects` / `ST_Contains` / `ST_Within` / `ST_Covers` / `ST_CoveredBy` / `ST_Overlaps` / `ST_Touches` / `ST_Crosses` / `ST_Equals`, and `ST_DWithin(..., d)` with a non-negative numeric literal `d`, between a cell's geometry (`wkb`, or `h3_to_wkb(h3_index)` / `h3_to_wkb(h3_hex)` under any alias) and a constant geometry push an `Inexact` `FilterPredicate::Bbox`. The constant is a `geoarrow.wkb` literal in `OGC:CRS84` / `EPSG:4326` with planar edges (what `ST_SetSRID(ST_GeomFromWKT(...), 4326)` folds to) or `h3_to_wkb(<cell literal>)`. The box is the constant's envelope, grown by `d` degrees for `ST_DWithin` (planar distance in CRS units) and clamped to lon/lat range. The `scan` layer then widens it past the largest cell before clipping samples (see `Bbox(b)` above), so every cell the predicate can match keeps its full aggregate; DataFusion re-applies the predicate to drop the extra cells. Compacted tables accept the filter but do not prune. |
| Table functions | `h3_raster_continuous_aggregate(source [, resolution ...] [, crs] [, 'key=value' ...])` and `h3_raster_categorical_aggregate(...)` (wide format), and the same for the other grids (`a5_`, `s2_`, `healpix_` prefixes, or a grid-name argument such as `'s2'`). Resolutions are integers or `'auto'`, `'auto-finer'`, `'auto-coarser'`, `'auto+N'`, `'auto-N'`. Option strings: `'nodata_policy=emit'`, `'emit_nodata_value=...'`, `'decimals=2'`, `'transfer=interpolate'` / `'transfer=overlay'` with `'interpolation=...'`, `'overlay_weighted=false'`, `'mass_preserve=true'`; on the categorical functions also `'histogram=...'`, `'histogram_weight=...'`, `'histogram_normalize=...'`. Use `RasterTable` with a configured provider for the other options (nodata, quantiles, categorical format, ...). |
| Scalar UDFs | All eight H3 functions and their aliases, and the same set for each grid under DuckDB's names (`a5_to_string`, `s2_cell_to_parent`, `healpix_lonlat_to_cell`, ...), with SQL integer/string literals coerced to the core types, plus `{grid}_polygon_to_cells(geometry, resolution [, containment])` → `List<UInt64>`, with DuckDB's containment modes and NULL handling (see the [SQL reference](../sql-api-reference.md#h3_polygon_to_cells)). The geometry is WKB in lon/lat; a `geoarrow.wkb` argument tagged with another CRS is a planning error. The rows of each batch are polyfilled in parallel. |
| Geometry | The `wkb` column and `h3_to_wkb` results are `geoarrow.wkb` fields with CRS `OGC:CRS84` (planar edges, as in the GeoParquet export), so Sedona's `ST_*` functions accept them directly. |
| PMTiles output | `register_all` registers a `pmtiles` file format, so `COPY (query) TO 'cells.pmtiles'` writes any query's rows as cell features. The grid comes from the `{grid}_index` / `{grid}_hex` columns, or from the `grid` and `cell_column` options. See [PMTiles output](#pmtiles-output-copy--to-pmtiles). |

The crate is a standalone Cargo workspace (listed in the root `exclude`), so DataFusion
never enters the root `Cargo.lock` or the `--workspace` CI jobs.

### PMTiles output: `COPY ... TO '*.pmtiles'`

`register_all` (or `register_pmtiles_format` alone) registers a write-only `pmtiles` file
format, the DataFusion counterpart of DuckDB's `COPY ... (FORMAT pmtiles)`. The rows of any
query become one hexagon feature each, so cells can be filtered, joined with other tables or
aggregated before tiling:

```sql
COPY (
    SELECT d.h3_index, d.mean, t.name AS tract
    FROM h3_raster_continuous_aggregate('dem.tif', 7, 8) AS d
    JOIN tract_cells AS t USING (h3_index)
    WHERE d.count >= 4
) TO 'dem.pmtiles' OPTIONS (min_zoom 5, max_zoom 11);
```

The `.pmtiles` extension selects the format; with another file name add
`STORED AS PMTILES`.

| Input | Handling |
| :--- | :--- |
| H3 column | The `h3_column` option, else the first of `h3_index`, `h3_hex`, `h3`, `cell`, `hex` (case-insensitive), else the first column. `UInt64`, `Int64` (the same 64 bits, as Spark and PostgreSQL store cells) or a hex string, plain or dictionary-encoded. NULL rows are skipped; any other value that is not a valid H3 cell fails the `COPY` with the value in the message. |
| Other columns | One feature property each, under the column's name and listed in the archive's `vector_layers` metadata. Integers, floats, booleans and strings are native MVT values; binary columns (`wkb` and other geometry) are left out, since the feature is the cell polygon; other types (dates, decimals, timestamps) are written as their string form. NULL values are omitted from that feature. `h3_index`, `h3_hex` and `resolution` are added unless the query supplies them. |

| Option | Default | Meaning |
| :--- | :--- | :--- |
| `h3_column` | auto | The H3 column (see above). |
| `min_zoom`, `max_zoom` | all | Keep only cells whose PMTiles zoom, derived from their H3 resolution (see [PMTiles](../pmtiles.md)), is in this range. |
| `memory_budget_mb` | `256` | Rows buffered in memory before sorted runs spill to temporary files. |

Rows go through core's `ExternalFeatureExport`: buffered up to the budget, then
external-sorted by latitude, so any number of rows in any order is written with bounded
memory, and the archive bytes do not depend on the budget or the input order. The archive is
built on a blocking thread and then uploaded through the session's object store, so a
registered `s3://` (or other) store works as a destination. `COPY` returns the number of
features written. `PARTITIONED BY`, a directory destination and file compression are
refused, unknown options are errors, and PMTiles cannot be read back as a table.

From Rust, `dggs_stream_sedona::write_pmtiles(df, "cells.pmtiles", PmtilesWriteOptions::default())`
writes a `DataFrame` through the same sink, and `write_record_batches` writes any iterator
of `RecordBatch`es to a local file.

### Partitioned scans

`with_partition(spec)` on either provider (specs from `provider.plan_partitions(n)`)
scans one partition and adds a nullable `partial_state` column; merge the partial rows of
all partitions with `merge_partial_batches`. Partitioned scans push down only
`resolution` filters: value thresholds would drop partial rows, and a bbox would change
the planned layout. In SQL (`dggs_stream_sedona::register_all`):

```sql
SELECT partition_index, spec FROM h3_raster_plan_partitions('dem.tif', 256);

-- the spec is passed as a string argument
SELECT * FROM h3_raster_continuous_aggregate('dem.tif', 8, '<spec>');

SELECT h3_index, resolution, h3_merge_partials(partial_state) AS cell
FROM partial_rows GROUP BY h3_index, resolution;
```

`h3_merge_partials` / `h3_merge_categorical_partials` return a struct of the scan's
statistics columns; DataFusion's multi-phase aggregation merges the encoded states in
parallel. See [Partitioned scans](core.md#partitioned-scans).

Partitioned ground-area center scans merge with `h3_merge_ground_area_partials` and
`h3_merge_categorical_ground_area_partials`.

### Ground area

`'ground_area=true'` weighs each pixel by its area on the WGS84 ellipsoid, for one
single-band raster in any supported CRS:

```sql
SELECT h3_index, area_weighted_sum / 1e6 AS population
FROM h3_raster_continuous_aggregate('population_per_km2.tif', 8,
                                    'ground_area=true', 'transfer=overlay');
```

The table then has `pixel_count`, `retained_area_m2`, `area_weighted_sum` and
`area_weighted_mean` (or the class areas, for a categorical table) in place of the usual
statistics. In Rust, call `with_ground_area(true)` on either provider; in SedonaDB's Python
API, pass `ground_area=True` to `RasterTable`. Bands, histograms and the long categorical
format are refused. A minimum on `pixel_count` and bounds on `area_weighted_mean` are pushed
into the scan. See [ground-area overlay](../transfer-modes.md#ground-area-overlay-ground_area).

### From SedonaDB's Python API

[`crates/dggs-stream-sedona/python`](../../crates/dggs-stream-sedona/python) builds the
`dggs_stream_sedona` Python module (maturin, abi3). Each
[release](https://github.com/dmuldrew/dggs_stream/releases) after 0.10.0 has wheels of it, named
`dggs_stream_sedona-*`, for Python 3.10 and later on Linux and macOS; SedonaDB has none for
Windows. A wheel installs the one `sedonadb` version it was built for. Its `RasterTable` implements
`__sedonadb_table_provider__`, returning a `sedonadb_table_provider` capsule that wraps
`RasterTable` in `sedona_extension::ExportedTableProvider`. Filters reach the scan
through SedonaDB's extension ABI, so the pushdown above applies unchanged:

```python
import sedonadb
from dggs_stream_sedona import RasterTable

sd = sedonadb.connect()
sd.create_data_frame(RasterTable.continuous("dem.tif", [7, 8], crs="EPSG:4326")).to_view("dem")
sd.sql("SELECT h3_index, mean FROM dem WHERE ST_DWithin(wkb, ST_SetSRID(ST_Point(-122.42, 37.77), 4326), 0.01)").show()
```

`RasterTable.continuous(source, resolutions=8, *, crs, nodata, band, bbox)` and
`RasterTable.categorical(source, resolutions=8, *, crs, nodata, bbox)` take the common
options. `dggs_stream_sedona.scalar_functions()` exports the scalar UDFs above, under every
name and alias, as `sedonadb_scalar_kernel` capsules; `sd.register(...)` installs them all
(`__sedonadb_extension__`), or register single entries by iterating. Geometry arguments
must be planar lon/lat or have no CRS, and `h3_to_wkb` returns `OGC:CRS84` geometry, so
it composes with Sedona's `ST_*` functions and with spatial pushdown.

A join `ON ST_Intersects(d.wkb, t.wkb_geometry)` runs as SedonaDB's `SpatialJoinExec`. To join
on hex ids instead, as the DuckDB and Polars versions do, polyfill the polygons with
`unnest(h3_polygon_to_cells(wkb_geometry, 8, 'covers')) AS h3_index`; joining
`ON d.h3_index = t.h3_index` is then a plain hash join on a 64-bit integer, which is cheaper
when the polyfilled polygons are reused across queries:

```python
sd.register(dggs_stream_sedona.scalar_functions())
sd.read_pyogrio("tracts.geojson").to_view("tracts")
sd.sql("""
    SELECT t.name, AVG(d.mean) AS mean_elevation
    FROM (SELECT name, unnest(h3_polygon_to_cells(wkb_geometry, 8, 'covers')) AS h3_index
          FROM tracts) AS t
    JOIN dem AS d ON d.h3_index = t.h3_index
    GROUP BY t.name
""").show()
```

SedonaDB's extension ABI registers table providers and functions but not file formats, so
in Python `COPY ... TO '*.pmtiles'` is replaced by `dggs_stream_sedona.write_pmtiles(data,
path, *, h3_column=None, min_zoom=None, max_zoom=None, memory_budget_mb=None)`. It takes
anything exposing `__arrow_c_stream__` (a SedonaDB DataFrame, a PyArrow table, a Polars
DataFrame), applies the same rules and options as the SQL format, writes the archive
atomically and returns the number of features:

```python
cells = sd.sql("SELECT h3_index, mean FROM dem WHERE count >= 4")
dggs_stream_sedona.write_pmtiles(cells, "dem.pmtiles", min_zoom=5)
```

Invalid H3 values and bad options raise `ValueError`, and a file-system error raises
`OSError`. The capsule ABI follows the pinned SedonaDB revision, which matches the
`sedonadb` 0.5.0 wheel.

## Testing

```bash
# DataFusion / SedonaDB adapter, including the `scan` layer (standalone workspace)
cargo test --manifest-path crates/dggs-stream-sedona/Cargo.toml
cargo test --manifest-path crates/dggs-stream-sedona/Cargo.toml --features sedona-e2e  # inside a real SedonaContext
# SedonaDB Python bindings
(cd crates/dggs-stream-sedona/python && maturin develop --release --extras test && pytest)
```

The `scan` tests (unit tests in `src/scan` and the `tests/scan` binary) cover projection,
limit, filter narrowing (resolution and bbox), the Arrow C stream round trip and every UDF,
and check the providers against the core batch readers for each option.

---

<!-- page-nav: written by scripts/docs_nav.py; edit the page list there -->

[← PostgreSQL](postgresql.md) · [Back to README](../../README.md) · [Spark & Apache Sedona →](spark.md)
