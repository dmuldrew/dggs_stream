# Polars API Reference

[← Back to README](../README.md) · [← SQL API Reference](sql-api-reference.md)

> **Start here**
>
> - Scan a raster into a Polars `LazyFrame`: [`scan_raster`](#scan_raster), with every option in [Scan options](#scan-options).
> - What the columns mean: [Output schemas](#output-schemas).
> - Write files: [`raster_to_parquet`](#raster_to_parquet) and [`raster_to_pmtiles`](#raster_to_pmtiles).
> - Points, tracks and shapes: [`points_to_cells`](#points_to_cells), [`track_cells`](#track_cells) and [`geometries_to_cells`](#geometries_to_cells).
> - Something failed: [Errors at a glance](#errors-at-a-glance).

This document is the complete reference for the `dggs_stream` Python package
([Python & Polars deep dive](engines/python-polars.md)): the Polars IO source
(`scan_raster`, `read_raster`), the Arrow PyCapsule stream (`RasterArrowStream`),
the direct Parquet and PMTiles v3 exporters, and the H3 helper functions. For the DuckDB
extension, see the [SQL API Reference](sql-api-reference.md).

Statistic definitions, [cell geometry](sql-api-reference.md#cell-geometry) and
[band calibration](sql-api-reference.md#band-calibration-and-validity) are shared by every
engine and documented once in the SQL reference.

```python
import polars as pl
import dggs_stream

lf = dggs_stream.scan_raster("elevation.tif", 8)          # pl.LazyFrame
df = lf.filter(pl.col("count") > 10).select("h3_index", "mean").collect()
```

Polars and PyArrow are optional dependencies. Without Polars, the scan functions return a
[`RasterArrowStream`](#rasterarrowstream) that any Arrow PyCapsule consumer can read.

## Function summary

| Function | Returns | Purpose |
| :--- | :--- | :--- |
| [`scan_raster(path, resolutions=8, **opts)`](#scan_raster) | `pl.LazyFrame` | Lazy scan with projection, predicate and row-limit pushdown |
| [`read_raster(path, resolutions=8, **opts)`](#read_raster) | `pl.DataFrame` | Eager scan |
| [`scan_zarr(path, resolutions="auto", **opts)`](#scan_zarr) | `pa.Table` or `ZarrCellsReader` | Stream a Zarr v2/v3 cube or Kerchunk v1 JSON (with optional time axis, `time_agg`, `ground_area`, and rotated-pole CRS) onto DGGS cells |
| [`zarr_info(path, **opts)`](#scan_zarr) | `dict` | Inspect Zarr / Kerchunk variables, shapes, chunking, CRS, bounds, and CF time units without decoding data chunks |
| [`write_zarr_pyramid(source, output, max_level, **opts)`](#write_zarr_pyramid) | `dict[int, Path]` | Regrid a Zarr cube to HEALPix and write it as Zarr, one store per level |
| [`raster_to_cells(path, resolutions=8, **opts)`](#read_raster) | `pl.DataFrame` | `read_raster` under the name of DuckDB's `raster_to_cells` |
| [`RasterArrowStream(path, resolutions=8, **opts)`](#rasterarrowstream) | stream object | Arrow PyCapsule producer, batch iterator, PyArrow / dict conversion |
| [`raster_to_parquet(input_path, output_path, resolutions=8, ...)`](#raster_to_parquet) | `int` | Stream a raster straight to Parquet / GeoParquet 1.1 |
| [`raster_to_pmtiles(input_path, output_path, resolutions=8, ...)`](#raster_to_pmtiles) | `int` | Stream a raster straight to a PMTiles v3 vector archive |
| [`parquet_to_pmtiles(parquet_path, output_path, *, cell_column=None, grid=None)`](#parquet_to_pmtiles) | `int` | Transcode any cell-indexed Parquet file to a PMTiles v3 vector archive |
| [`points_to_cells(points, resolutions, *, lon="lon", lat="lat", ...)`](#points_to_cells) | `pa.Table`, or `PointCellsReader` with `stream=True` | Aggregate WGS84 point events onto cells, in the raster scans' schema |
| [`point_shares(points, resolutions, *, lon="lon", lat="lat", ...)`](#point_shares) | `pa.Table` | Each point's cells and fractions, before aggregation |
| [`sort_points(points, destination, *, lat="lat", memory_mb=512, ...)`](#sort_points) | `dict` | Sort point Parquet north to south, out of core, so scans stream |
| [`parquet_point_order(points, lat="lat")`](#parquet_point_order) | `str` | A Parquet file's order by latitude, from its metadata |
| [`enrich_points(points, cells, *, columns=None, ...)`](#enrich_points) | `pa.Table` | Tag points with the statistics of their cells from a raster scan, weighting points with an accuracy radius |
| [`CellLookup(cells, *, columns=None, resolution=None, grid=None)`](#celllookup) | lookup object | The same, built once and applied to many batches with `.enrich(points, ...)` |
| [`track_cells(fixes, resolution, *, time="time", track=None, ...)`](#track_cells) | `pa.Table` | The cells a track passes through between its fixes, with entry and exit times |
| [`stay_points(fixes, radius, min_duration, *, time="time", track=None, ...)`](#stay_points) | `pa.Table`, or `(pa.Table, pa.Table)` with `pending=True` | Where each track stopped: fixes within a radius for a minimum time, with each stay's center and cell |
| [`copc_info(path, *, crs=None)`](#point-clouds-copc--laz) | `dict` | Read COPC / LAZ / LAS header, octree hierarchy, and CRS metadata without point payloads |
| [`scan_copc(path, resolutions, *, mode="z", ...)`](#point-clouds-copc--laz) | `pa.Table`, or `CopcCellsReader` with `stream=True` | Stream COPC / LAZ / LAS point clouds onto DGGS cells (attributes, class fractions, or single-pass canopy height) |
| [`swath_to_cells(swath, resolutions, *, footprint="auto", ...)`](#satellite-swaths-sentinel-5p-modis-viirs) | `pa.Table`, or `SwathCellsReader` with `stream=True` | Aggregate 2D satellite swaths onto cells with scanline-block eviction, pixel footprint polygons, QA filtering, overlap rules, and UTC composites |
| [`geometries_to_cells(geometries, resolutions, *, geometry="geometry", ...)`](#geometries_to_cells) | `pa.Table`, or `GeometryCellsReader` with `stream=True` | Aggregate WKB polygons and lines onto cells by area, length, or dasymetric weights |
| [`geometry_shares(geometries, resolutions, *, geometry="geometry", ...)`](#geometry_shares) | `pa.Table` | Each polygon or line's cells, `fraction` and `measure` (`area_m2` or `length_m`) |
| [`sort_geometries(source, destination, *, geometry="geometry", ...)`](#sort_geometries) | `dict` | Sort WKB geometries north to south with GeoParquet 1.1 `bbox` covering metadata |
| [`parquet_geometry_order(geometries, *, geometry="geometry", ...)`](#parquet_geometry_order) | `str` | Inspect GeoParquet footer `bbox` statistics (`"north_to_south"`, `"unsorted"`, `"unknown"`) |
| [`rollup_k_anonymous(data, *, k, min_resolution=None, ...)`](#rollup_k_anonymous) | `pa.Table`, or `(pa.Table, dict)` with `return_stats=True` | Adaptive-resolution k-anonymity rollup over points, cells, or `entity_state` partials |
| `profile_raster(path, resolutions=8, **opts)` | `dict` | Run a scan with a runtime profile: `{"rows": ..., "profile": {...}}` ([Scan Options](scan-options.md#runtime-profile)) |
| `auto_resolution(path, grid="h3", *, offset=0, crs=None)` | `int` | The resolution `resolutions="auto"` picks ([Grids](grids.md#automatic-resolution)) |
| [H3 helpers](#h3-helper-functions) | scalars | `h3_to_string`, `string_to_h3`, `h3_to_lat`, `h3_to_lng`, `h3_get_resolution`, `h3_is_valid`, `h3_to_wkb`, `h3_cell_to_parent`, `h3_polygon_to_cells` |
| Grid helpers | scalars | `lonlat_to_cell`, `cell_to_string`, `string_to_cell`, `cell_is_valid`, `cell_to_lat`, `cell_to_lng`, `cell_resolution`, `cell_to_parent`, `cell_to_wkb`, `polygon_to_cells`, each with `grid="h3"` |

---

## Scan options

`scan_raster`, `read_raster` and `RasterArrowStream` take the same arguments.
`path` and `resolutions` may be positional; everything else is keyword-only.

### Positional parameters

| Parameter | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `path` | `str \| pathlib.Path` | **Yes** | — | GeoTIFF / Cloud-Optimized GeoTIFF. Also accepts an `http(s)://` or `s3://` URL, a folder (the `.tif` and `.tiff` files in it), a glob (`"tiles/*.tif"`), a comma-separated list of files, or a VRT; folders and globs leave subfolders out; multiple files are read as one mosaic. Put a name with a comma, or with a space at either end, in double quotes: `'"s3://bucket/east,west.tif"'`. A VRT must use whole files with their own band numbers, values, NoData and CRS. |
| `resolutions` | `int \| str \| Sequence[int]` | No | `8` | One or more H3 resolutions (0 to 15), aggregated in a single pass: `8`, `"7,8"`, `"7 8"` or `[7, 8]`. An empty string or empty sequence raises an error. |

### Keyword parameters

| Parameter | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `kind` | `str \| None` | `None` (`"continuous"`) | What the pixel values hold: `"continuous"` measurements (mean, stddev, min, max, sum), `"categorical"` class codes (majority, histogram, entropy), or `"auto"`, decided from the raster header: float values or a GDAL scale/offset are continuous, a color palette is categorical, and any other integer raster raises `ValueError` asking for one of the two. With `kind` given, an option only the other kind accepts raises `ValueError`. Same name and values as DuckDB's `kind :=`. |
| `categorical` | `bool \| None` | `None` (`False`) | Older spelling of `kind="categorical"`. Without `kind`, any `histogram*` option also makes the scan categorical. Contradicting `kind` raises `ValueError`. |
| `format` | `str` | `"wide"` | Categorical layout: `"wide"` (one row per cell) or `"long"` (one row per cell and class). Case-insensitive; an empty string means `"wide"`. Validated in both modes, so an invalid value raises even for a continuous scan, but only used for categorical scans. |
| `crs` | `str \| None` | `None` (auto) | Source CRS, e.g. `"EPSG:4326"`, `"EPSG:32610"`. Required if the raster has no embedded CRS; otherwise overrides it. |
| `nodata` | `float \| None` | `None` (auto) | NoData sentinel to exclude, matched against stored values. Overrides the file's `GDAL_NODATA` tag. |
| `bbox` | `str \| Sequence[float] \| None` | `None` | Region of interest as `(min_lon, min_lat, max_lon, max_lat)` or `"min_lon,min_lat,max_lon,max_lat"`. Exactly four numbers. Chunks outside the box are not read. |
| `columns` | `Sequence[str] \| None` | `None` (all) | Output columns, in this order. Projection is pushed into the engine, so unrequested columns (for example `wkb`, `h3_hex`) are never built. Names must come from the [output schema](#output-schemas) for the chosen mode. |
| `limit` | `int \| None` | `None` | Maximum rows to produce. |
| `band` | `int \| None` | `None` (band 1) | 1-indexed band to aggregate. A band the raster does not have raises an error. |
| `sampling` | `str \| None` | `None` (`"center"`) | Quadrature sampling pattern: `"center"`, `"5point"`, `"gaussian"`, `"rgss"`, `"hex"`, `"8rooks"`, `"9point"` or `"16point"` ([Super-Sampling](super-sampling.md)). Applies sub-pixel in `transfer="assign_centers"` (splitting edge pixels across cells) and sub-cell inside each projected cell polygon in `transfer="interpolate"` (not combinable with `transfer="overlay"`). |
| `overlap_rule` | `str \| None` | `None` (`"cutline"`) | How overlapping mosaic tiles are resolved: `"cutline"` (each ground point from one tile), `"first"` (earlier files win) or `"average"` (every tile's samples are kept). Pass the same value to [`plan_partitions`](engines/python-polars.md#partitioned-scans-spark-and-other-distributed-engines) for partitioned scans. |
| `formula` | `str \| None` | `None` | Continuous only (older name `spectral_formula`, still accepted): aggregate `"ndvi"`, `"ndwi"`, `"nbr"` or `"evi"`, computed per pixel from the bands named by `nir_band` (default 4), `red_band` (3), `green_band` (2), `blue_band` (1) and `swir_band` (6). |
| `quantiles` | `str \| Sequence[str \| float] \| None` | `None` | Continuous only: streaming quantile columns, in DuckDB's [`quantiles`](sql-api-reference.md) syntax: `"p50,p90"`, `["median", "iqr"]`, `[0.05, 0.95]`, or a preset (`"default"`, `"box"`, `"tails"`, `"deciles"`). Each distinct target adds a nullable `Float64` column named after it (`0.05` becomes `p05`) after `wkb`. Sketches are built only when a quantile column is selected. |
| `remap` | `str \| Mapping \| None` | `None` | Categorical only: class remapping applied to every pixel before aggregation. Either DuckDB's [`remap`](sql-api-reference.md) string (`"11..19: 1, 21: 2, else: null"`) or a mapping whose keys are class codes, `range`s of codes (step 1) or `"else"`, and whose values are the new code or `None` to drop the class: `{range(11, 20): 1, 21: 2, "else": None}`. Unmatched classes pass through unless `"else"` is given. |
| `min_count` | `float \| None` | `None` | Drop cells with fewer samples than this (`count`, or `total_count` for categorical scans). Inclusive: a cell with exactly `min_count` samples is kept. |
| `min_mean` / `max_mean` | `float \| None` | `None` | Continuous only: drop cells whose `mean` is below / above this value (inclusive). |
| `min_majority_fraction` | `float \| None` | `None` | Categorical only: drop cells whose majority class covers less than this fraction (0 to 1) of their samples. |
| `grid` | `str \| None` | `"h3"` | `"h3"`, `"a5"`, `"s2"` or `"healpix"`. Cell columns become `{grid}_index` / `{grid}_hex` and `resolutions` follow that grid's range (`GRIDS[grid]` is the finest). `resolutions` also accepts `"auto"`, `"auto-finer"`, `"auto-coarser"`, `"auto+N"`, `"auto-N"`. See [Grids](grids.md). |
| `nodata_policy` | `str \| None` | `"omit"` | `"emit"` keeps cells whose samples are all NoData: `count` 0, null statistics. Refused with `min_count`. |
| `emit_nodata_value` | `float \| None` | `None` | Under `"emit"`, the value of those statistics instead of null. |
| `decimals` | `int \| None` | `None` | Round floating-point statistics to 0–15 decimals. Polars filters on `mean` and `majority_fraction` are then not pushed into the engine. |
| `transfer` | `str \| None` | `"auto"` | `"auto"` (picks from cell-to-pixel area ratio and options), `"assign_centers"`, `"interpolate"` (value interpolated at each cell center, or across sub-cell `sampling` points) or `"overlay"` (pixels weighted by overlap). See [Transfer Modes](transfer-modes.md). |
| `interpolation` | `str \| None` | `"bilinear"` | With `"interpolate"`: `"nearest"`, `"bilinear"`, `"bicubic"`, `"lanczos"`. |
| `overlay_weighted` | `bool \| None` | `True` | With `"overlay"`: `False` counts every touched pixel once. |
| `mass_preserve` | `bool \| None` | `False` | With `"overlay"`: normalize each pixel's weights so `sum` adds up to the raster's total. |
| `ground_area` | `bool` | Off | For one raster with a single band (and optionally an alpha band) in any supported CRS, weight valid values by ellipsoidal area. Center assignment uses whole pixels, or shares of them with `sampling` (not `gaussian`). `quantiles` are weighted by area. With `transfer="overlay"`, partial pixels contribute their intersection area, `valid_coverage_threshold` compares square meters, and `decimals` preserves fractional pixel counts. Returns `pixel_count`, `retained_area_m2`, `area_weighted_sum` (value × m²), and `area_weighted_mean`. `min_count` filters by pixel count. With `kind="categorical"` (wide format, no histogram), classes are weighted instead: `pixel_count`, `retained_area_m2`, `majority_class`, `majority_area_m2`, `majority_fraction` (share of retained area), `unique_classes` and `class_areas_m2` (JSON of each class's m²); `min_majority_fraction` applies to the area share. |
| `aggregation_budget_mb` | `int` | `None` (64 MiB) | Center-assignment aggregation budget in MiB. Partial cell states spill to disk under memory pressure. Refused with any other transfer mode, including when `transfer="auto"` resolves to one for the raster and resolution, rather than silently ignored. |
| `decode_budget_mb` | `int` | `None` (256 MiB) | Decoded buffer budget in MiB, in every transfer mode. A single oversized chunk can proceed alone. |
| `workers` | `int \| None` | `None` (ambient pool) | Aggregation threads, on a dedicated pool of this size. |
| `decode_workers` | `int \| None` | `None` (4) | Chunk decompression threads. |
| `fetch_workers` | `int \| None` | `None` (8) | Concurrent HTTP range requests for remote tiles. |
| `scale_offset` | `bool \| None` | `None` (`True`) | `False` aggregates raw stored values instead of applying each band's GDAL `SCALE`/`OFFSET`. |
| `valid_coverage_threshold` | `float` | `None` | Minimum valid fraction (0–1) of selected raster overlap. Applies to overlay. Mass-preserving scans retain all contributions. |
| `histogram` | `str \| Sequence[float] \| None` | `None` | Categorical only: `"values"`, `"N:min:max"` or bin edges. The `histogram` column becomes `List(Struct({class, weight}))` or `List(Struct({lower, upper, weight}))`. |
| `histogram_weight` | `str \| None` | `"count"` | `"count"` or `"area"` (runs the weighted overlay). |
| `histogram_normalize` | `str \| None` | `"none"` | `"none"`, `"fraction"`, `"density"` (bins only). |

The filters (`min_count`, `min_mean`, `max_mean`, `min_majority_fraction`) run inside the
engine, so dropped cells never reach Python. A Polars `filter` on the same columns is pushed
into them automatically; see [Query optimization](#query-optimization).

### Fixed behavior

The scan options share their names with DuckDB's `raster_to_cells`. A test keeps the two in
step against the list in `dggs_stream_core::scan_options`, which also records the few
SQL-only options and why. The Python API always uses these settings; use the
[SQL API](sql-api-reference.md) (for example through the `duckdb` Python package) or the
Rust APIs when you need to change them.

| Setting | Python behavior | SQL equivalent |
| :--- | :--- | :--- |
| Single-cell pushdown | Use `bbox` or a Polars filter instead | `h3_cell`, `h3_hex` |
| Compaction | Not available | `compact` |
| Geometry column | `wkb` (`Binary`) only | `geom := true` (`GEOMETRY`) |

### Validation

Invalid options raise `RuntimeError` with the engine's message; they are never silently
ignored. A wrongly typed option raises `TypeError`, and a non-finite filter bound, an
out-of-range `min_majority_fraction` or a malformed `remap` mapping raises `ValueError`,
when the scan object is created. The one empty value that falls back to a default is `format=""`, which means `"wide"`.

| Input | Message (prefixed `Invalid parameter:`) |
| :--- | :--- |
| A resolution outside 0–15, an unparsable `resolutions` string, or an empty one (`""` or `[]`) | `Invalid resolutions '16': expected H3 resolutions between 0 and 15, e.g. 7,8` |
| `format` other than `wide` / `long` | `Invalid format 'tall': expected 'wide' or 'long'` |
| `bbox` without exactly four numbers | `Invalid bbox '1,2,3': expected four numbers min_lon,min_lat,max_lon,max_lat` |
| Unknown name in `columns` | `Column 'nope' not found in dggs_stream schema` |
| Unknown `sampling`, `overlap_rule` or `formula` name, invalid `quantiles` or `remap` | `Invalid sampling 'bilinear': expected one of center, 5point, ...` |
| `band` (or a spectral formula band) the raster does not have | `band 3 does not exist: the raster has 2 band(s), numbered from 1` |
| An option on the wrong kind of scan (`min_majority_fraction` or `remap` on a continuous scan; `formula`, `quantiles`, `min_mean` or `max_mean` on a categorical one) | `min_majority_fraction applies to categorical scans only`; with `kind=` given, a `ValueError`: `remap applies only to kind = 'categorical', but this scan is kind = 'continuous'` |
| `kind="auto"` on an integer raster with no color palette and no scale/offset (`ValueError`) | `kind = 'auto' cannot tell whether dem.tif holds measurements or class codes: ...` |
| Missing file | `Input file path does not exist: nope.tif` |

`read_raster` and the `RasterArrowStream` methods raise these directly.
`scan_raster` is lazy, so they surface when the frame is collected, wrapped by Polars in
a `polars.exceptions.ComputeError`. The exception is an option that changes the schema
the lazy frame advertises, `bands` and `ground_area`: their options and column
projection are checked when `scan_raster` is called, and raise the `RuntimeError`
immediately.

---

## `scan_raster`

```python
scan_raster(
    path, resolutions=8, *,
    kind=None, categorical=None, format="wide", crs=None, nodata=None,
    bbox=None, columns=None, limit=None,
) -> pl.LazyFrame | RasterArrowStream
```

Returns a Polars `LazyFrame` backed by an IO source
(`polars.io.plugins.register_io_source`). The schema is known without reading the raster,
so `collect_schema()` is free. Nothing is read until the frame is collected, sunk or
streamed, and each collection runs a new scan.

If Polars is not installed, or is too old to provide `register_io_source`, it returns the
[`RasterArrowStream`](#rasterarrowstream) for the same arguments instead.

### Query optimization

| Polars hint | Handling |
| :--- | :--- |
| Projection (`select`, column pruning) | Pushed into the engine as `columns`; only the selected columns are built. |
| Slice (`head`, `limit`, `n_rows`) with no filter | Pushed into the engine as `limit` (combined with your own `limit` by taking the smaller). |
| Slice after a filter | Applied after the filter, so it caps the rows that survive the filter. |
| Predicate (`filter`) | Comparisons with a literal, joined by `&`, are pushed into the engine (below). Polars then applies the full predicate to each batch, so the result is exactly that of filtering a full scan. It does not prune raster reads; use `bbox` for that. |
| Batch size | Passed to [`iter_batches`](#methods). |

Pushed predicates:

| Predicate on | Pushed as | Scans |
| :--- | :--- | :--- |
| `count` `>`, `>=`, `==` | `min_count` | Continuous |
| `total_count` `>`, `>=`, `==` | `min_count` | Categorical (both layouts) |
| `mean` `>`, `>=`, `==` / `<`, `<=`, `==`; `is_between` | `min_mean` / `max_mean` | Continuous |
| `majority_fraction` `>`, `>=`, `==` | `min_majority_fraction` (capped at 1) | Categorical, wide |
| `resolution` (any comparison, `is_between`) | Resolutions the predicate rejects are not aggregated at all | All |

Strict comparisons are pushed as the inclusive bound (`count > 10` as `min_count=10`),
and pushed bounds only tighten your own `min_count` / `min_mean` / ... arguments. Anything
else (`|`, `~`, casts, other columns, `is_in`) is simply evaluated by Polars. Narrowing the
resolutions can change `stddev` in the last bits (summation order); values are otherwise
identical. Pushdown reads the predicate through `Expr.meta.serialize`, so Polars versions
without it fall back to filtering in Polars.

**Polars before 1.22.** These versions hand an IO source no predicate for a filter they
cannot pass down (a strict `cast`, string functions such as `str.ends_with`, ...) and then
never apply that filter, so a plain IO source would return unfiltered rows. On these
versions `scan_raster` keeps every filter above the scan, where Polars applies it: results
are exact, projection is still pushed, but filters and `head(n)` no longer reach the engine,
so a filtered or limited query aggregates the whole raster first. Upgrade to Polars 1.22 or
later to get filter and slice pushdown back.

### Example

```python
lf = dggs_stream.scan_raster(
    "temperature.tif",
    [7, 8],
    crs="EPSG:4326",
    nodata=-9999.0,
    bbox=(-122.50, 37.70, -122.35, 37.85),
)
lf.collect_schema()   # no raster I/O

hot = (
    lf.filter((pl.col("resolution") == 8) & (pl.col("mean") > 30))
      .select("h3_index", "h3_hex", "mean", "count")
      .sort("mean", descending=True)
      .collect()
)
```

---

## `read_raster`

```python
read_raster(path, resolutions=8, **kwargs) -> pl.DataFrame | RasterArrowStream
```

Eager form of `scan_raster`, equivalent to
`RasterArrowStream(path, resolutions, **kwargs).to_polars()`. `kwargs` are the
[keyword parameters](#keyword-parameters) above. Returns the `RasterArrowStream` if Polars
is not installed. `raster_to_cells` is the same function under the name of DuckDB's
[`raster_to_cells`](sql-api-reference.md#any-grid-either-kind-raster_to_cellsfile_path-).

```python
df = dggs_stream.read_raster("landcover.tif", 8, kind="categorical", format="long")
df = dggs_stream.raster_to_cells("dem.tif", 12, grid="s2")   # same call as the SQL below
# SELECT * FROM raster_to_cells('dem.tif', resolution := 12, grid := 's2')
```

---

## `RasterArrowStream`

```python
RasterArrowStream(
    path, resolutions=8, *,
    kind=None, categorical=None, format="wide", crs=None, nodata=None,
    bbox=None, columns=None, limit=None,
)
```

A lazy description of a scan that implements the
[Arrow PyCapsule interface](https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html).
Construction does no I/O and no validation. Every method call starts a new scan, so one
object can be consumed several times.

### Methods

| Method | Returns | Behavior |
| :--- | :--- | :--- |
| `__arrow_c_schema__()` | `PyCapsule` (`"arrow_schema"`) | Output schema after `columns` projection. Does not open the raster. |
| `__arrow_c_stream__(requested_schema=None)` | `PyCapsule` (`"arrow_array_stream"`) | Streaming record batches, produced as the consumer pulls them. `requested_schema` is ignored. |
| `to_polars()` | `pl.DataFrame` | Reads the whole stream into Polars. Scan errors propagate. |
| `to_pyarrow()` | `pyarrow.Table` | `pyarrow.table(self)`. Requires PyArrow. |
| `iter_batches(batch_size=None)` | `Iterator[pl.DataFrame]` | Yields DataFrames of up to `batch_size` rows (default 2048) from one native reader, so memory stays bounded by the batch. |
| `to_dict()` | `dict[str, list]` | Whole result as column lists, keys in alphabetical order. Needs neither Polars nor PyArrow; intended for small results. |

The constructor arguments are kept as attributes of the same names (`path` as `str`,
`columns` as `list`).

### Consumers

Any PyCapsule-aware library can read the stream directly:

```python
stream = dggs_stream.RasterArrowStream("dem.tif", 8, columns=["h3_index", "mean", "wkb"])

pl.from_arrow(stream)          # Polars
pa.table(stream)               # PyArrow
duckdb.from_arrow(stream)      # DuckDB relation

for batch in stream.iter_batches(batch_size=50_000):
    process(batch)             # pl.DataFrame
```

---

## Output schemas

Column order matches the tables below unless `columns` sets another order. Every column is
non-null except `stddev`. `h3_index` is `UInt64`, so it joins directly with other
H3-indexed frames and with DuckDB `UBIGINT`.

### Continuous (`kind="continuous"`)

| Column | Polars dtype | Nullable | Description |
| :--- | :--- | :---: | :--- |
| `h3_index` | `UInt64` | | 64-bit H3 cell index. |
| `h3_hex` | `String` | | 15-character lowercase hex form, e.g. `"8828308281fffff"`. |
| `mean` | `Float64` | | Weighted mean of pixel values in the cell. |
| `stddev` | `Float64` | ✓ | Single-pass Welford reliability-weighted sample standard deviation, sqrt(M2 / (W - sum(w²) / W)); equals the usual sample standard deviation for unit pixel weights. `0.0` for one pixel, null if it cannot be computed. |
| `count` | `Float64` | | Weighted number of pixels contributing to the cell. |
| `min` | `Float64` | | Minimum pixel value in the cell. |
| `max` | `Float64` | | Maximum pixel value in the cell. |
| `sum` | `Float64` | | Sum of weighted pixel values. |
| `resolution` | `UInt8` | | H3 resolution (0 to 15) of the cell. |
| `wkb` | `Binary` | | OGC 2D WKB cell geometry in WGS84; see [cell geometry](sql-api-reference.md#cell-geometry). |
| `p50`, `iqr`, ... | `Float64` | ✓ | One column per [`quantiles`](#keyword-parameters) target, in the order given. |

See [Aggregation statistics](sql-api-reference.md#aggregation-statistics-mathematical-definitions--geospatial-use-cases)
for the formulas and when to use each statistic.

### Categorical, wide (`kind="categorical"`, `format="wide"`)

| Column | Polars dtype | Description |
| :--- | :--- | :--- |
| `h3_index` | `UInt64` | 64-bit H3 cell index. |
| `h3_hex` | `String` | Lowercase hex cell index. |
| `majority_class` | `Int64` | Most frequent class code in the cell. |
| `majority_fraction` | `Float64` | Share (0.0 to 1.0) of the cell held by the majority class. |
| `majority_count` | `Float64` | Weighted pixel count of the majority class. |
| `unique_classes` | `Int64` | Number of distinct classes in the cell. |
| `total_count` | `Float64` | Weighted count of all non-NoData pixels in the cell. |
| `histogram` | `String` | JSON object `{"class": fraction, ...}`. Read one class with `pl.col("histogram").str.json_path_match("$['10']")`. |
| `resolution` | `UInt8` | H3 resolution of the cell. |
| `shannon_entropy` | `Float64` | Shannon diversity, $-\sum p_i \ln p_i$. |
| `entropy` | `Float64` | Same value as `shannon_entropy`. |
| `distinct_classes` | `Int64` | Same value as `unique_classes`. |
| `wkb` | `Binary` | OGC 2D WKB cell geometry. |

### Categorical, long (`kind="categorical"`, `format="long"`)

| Column | Polars dtype | Description |
| :--- | :--- | :--- |
| `h3_index` | `UInt64` | 64-bit H3 cell index. |
| `h3_hex` | `String` | Lowercase hex cell index. |
| `category` | `Int64` | Class code present in the cell. |
| `count` | `Float64` | Weighted pixel count of this class in the cell. |
| `fraction` | `Float64` | Share (0.0 to 1.0) of the cell held by this class. |
| `total_count` | `Float64` | Weighted count of all non-NoData pixels in the cell. |
| `resolution` | `UInt8` | H3 resolution of the cell. |
| `shannon_entropy` | `Float64` | Shannon diversity of the whole cell (repeated on each of its rows). |
| `entropy` | `Float64` | Same value as `shannon_entropy`. |
| `distinct_classes` | `Int64` | Number of distinct classes in the whole cell. |
| `unique_classes` | `Int64` | Same value as `distinct_classes`. |
| `wkb` | `Binary` | OGC 2D WKB cell geometry. |

### Differences from the SQL schemas

- No `geom` column; convert `wkb` with `shapely.from_wkb`, `geopandas.GeoSeries.from_wkb`
  or DuckDB's `ST_GeomFromWKB`.
- No quantile columns, since quantiles cannot be requested from Python.
- Integer types use Polars names: `UBIGINT` → `UInt64`, `BIGINT` → `Int64`,
  `UTINYINT` → `UInt8`.

---

## `raster_to_parquet`

```python
raster_to_parquet(
    input_path, output_path, resolutions=8, *,
    kind=None, categorical=None, crs=None, geoparquet=True,
) -> int
```

Streams a raster straight to a Parquet file without building a DataFrame, so memory does
not grow with the number of cells. Returns the number of rows written (all resolutions
together).

| Parameter | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `input_path` | `str \| Path` | — | Raster path, URL, folder, glob, comma-separated list or VRT, as for [`path`](#positional-parameters). |
| `output_path` | `str \| Path` | — | Destination `.parquet` file; overwritten if it exists. |
| `resolutions` | `int \| str \| Sequence[int]` | `8` | One or more H3 resolutions, written to the same file. |
| `kind` | `str \| None` | `None` (`"continuous"`) | `"continuous"`, `"categorical"` or `"auto"`, as in [`scan_raster`](#keyword-parameters). |
| `categorical` | `bool \| None` | `None` | Older spelling of `kind="categorical"`. |
| `crs` | `str \| None` | `None` (auto) | Source CRS override. |
| `geoparquet` | `bool` | `True` | Add a `geometry` WKB column and OGC GeoParquet 1.1 `geo` metadata (CRS `OGC:CRS84`). |

The file uses Snappy compression and the compact exporter layout, with the scan's column
names:

| Mode | Columns |
| :--- | :--- |
| Continuous | `h3_index` (Int64), `geometry`\*, `min`, `max`, `sum`, `mean`, `count` |
| Categorical | `h3_index` (Int64), `geometry`\*, `majority_class`, `majority_fraction`, `total_count`, `distinct_classes`, `entropy` |

\* Only when `geoparquet=True`.

`h3_index` is stored as signed `Int64` (the same 64 bits); cast it to `UInt64` before
joining to scan output:

```python
cells = (pl.read_parquet("elevation_h3.parquet")
           .with_columns(pl.col("h3_index").cast(pl.UInt64)))
```

Files written by releases before the Parquet footer fix fail in Polars with
`Invalid thrift: bad data`; regenerate them or read them with `use_pyarrow=True`.

To write the scan schema itself, or a projection of it, use Polars:

```python
(dggs_stream.scan_raster("elevation.tif", 8, columns=["h3_index", "mean", "count"])
    .sink_parquet("elevation_h3_slim.parquet"))
```

---

## `raster_to_pmtiles`

```python
raster_to_pmtiles(
    input_path, output_path, resolutions=8, *,
    kind=None, categorical=None, crs=None,
) -> int
```

Builds a single-file PMTiles v3 vector archive of H3 cells. See [PMTiles export](pmtiles.md)
for how H3 resolutions map to map zoom levels. Returns the number of cells packaged across
all resolutions.

| Parameter | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `input_path` | `str \| Path` | — | Raster path, URL, folder, glob, comma-separated list or VRT. |
| `output_path` | `str \| Path` | — | Destination `.pmtiles` file. |
| `resolutions` | `int \| str \| Sequence[int]` | `8` | H3 resolutions to include, e.g. `[5, 6, 7, 8]`. |
| `kind` | `str \| None` | `None` (`"continuous"`) | `"continuous"`, `"categorical"` or `"auto"`, as in [`scan_raster`](#keyword-parameters). |
| `categorical` | `bool \| None` | `None` | Older spelling of `kind="categorical"`. |
| `crs` | `str \| None` | `None` (auto) | Source CRS override. |

---

## `parquet_to_pmtiles`

```python
parquet_to_pmtiles(parquet_path, output_path, *, cell_column=None, grid=None, h3_column=None) -> int
```

Transcodes a cell-indexed Parquet file (for example the output of
[`raster_to_parquet`](#raster_to_parquet) or Polars' `write_parquet`) into a PMTiles v3
archive with one cell feature per row and the other columns as properties, as DuckDB's
[`h3_parquet_to_pmtiles`](sql-api-reference.md#parquet-pmtiles-v3-export-h3_parquet_to_pmtilesparquet_path-output_pmtiles-)
does. Returns the number of cell features written; rows whose cell value is null or invalid
for the selected grid are skipped. A file with no valid cell, or one that cannot be read in
full, raises `RuntimeError`. Nested and binary columns are left out and listed in the
archive metadata as `omitted_columns`.

| Parameter | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `parquet_path` | `str \| Path` | — | Input Parquet file. |
| `output_path` | `str \| Path` | — | Destination `.pmtiles` file. |
| `cell_column` | `str \| None` | `None` (auto) | Cell column, integer or hex string, matched case-insensitively. By default the first `{grid}_index` / `{grid}_hex` column, else `h3`, `cell` or `hex`. A named column that does not exist raises `RuntimeError` listing the available columns. |
| `grid` | `str \| None` | `None` (from the column name) | The grid of the cells; by default read from the column's name (`s2_index`, `healpix_hex`, ...). Ambiguous custom columns require this argument. |
| `h3_column` | `str \| None` | `None` | Older name of `cell_column`. |

```python
(dggs_stream.scan_raster("landcover.tif", 9, kind="categorical")
    .filter(pl.col("majority_fraction") > 0.6)
    .select("h3_index", "majority_class")
    .sink_parquet("landcover.parquet"))
dggs_stream.parquet_to_pmtiles("landcover.parquet", "landcover.pmtiles")
```

### Exporter errors and warnings

Both exporters raise `RuntimeError` with the engine's message on failure (missing input,
invalid `resolutions`, unknown CRS, write errors). If valid pixels were dropped because
their coordinate transform failed or fell outside the valid latitude/longitude range, they
still write the file and emit a `RuntimeWarning`:

```
dggs_stream: N valid sample(s) were dropped because their coordinate transform failed or
fell outside the valid latitude/longitude range; check crs
```

This usually means `crs` is wrong; see
[transform-failure diagnostics](engines/core.md#transform-failure-diagnostics). Turn it into
an error with `warnings.simplefilter("error", RuntimeWarning)`.

---

## `points_to_cells`

```python
points_to_cells(
    points, resolutions, *, lon="lon", lat="lat", value=None, weight=None,
    accuracy=None, accuracy_model="disk", accuracy_samples=32, max_accuracy=None,
    order=None, grid="h3", kind="continuous", quantiles=None, min_count=None, columns=None,
    batch_size=1_000_000, stream=False, partial=False, aggregation_budget_mb=None,
    time=None, window=None, allowed_lateness=None, slide=None, session_gap=None,
    max_late_fraction=None, partition=None, partitions=None, idle_timeout=None,
    compact=False, compaction_tolerance=None,
) -> pa.Table | PointCellsReader
```

Aggregates point events, such as GPS fixes or geolocated requests, onto the cells of `grid`
at each of `resolutions` (an int, a list, or a string such as `"5,8"` or `"5-8"`). Each
point is assigned to the cell holding it at every resolution, indexed from the point itself
rather than rolled up, so it matches `lonlat_to_cell`.

| Parameter | Meaning |
| :--- | :--- |
| `points` | A PyArrow Table, RecordBatch or list of them, a RecordBatchReader, a Polars DataFrame, anything exposing `__arrow_c_stream__`, or Parquet: a file path, a directory of `*.parquet` files (in name order) or a list of paths, of which only the columns used are read |
| `lon`, `lat` | Coordinate columns, WGS84 degrees (any numeric type) |
| `value` | Column aggregated per cell. Without it, a continuous scan counts each point as 1, so `count` and `sum` are the number of points |
| `weight` | Positive point weights; `count` is then the sum of weights and every statistic is weighted |
| `accuracy` | Position error radii in meters. Each such point is split into `accuracy_samples` equal shares spread within its radius, so each cell gets the share of the point inside it. A null, zero or negative radius places the point at its coordinate |
| `accuracy_model` | `"disk"`: uniform within the radius, so cells get their share of the disk's area. `"gaussian"`: the radius is the 68% circle, the horizontal accuracy Android and iOS report, so about a third of the point lies beyond it. `"exact"`: like `"disk"`, but each cell's share of the area is computed instead of sampled ([compared below](#exact-or-sampled-accuracy)) |
| `accuracy_samples` | Shares per spread point (1–1024). Spreading costs about this many times an unspread point; 8–16 suffice when the radius covers only a few cells. Ignored by `"exact"` |
| `max_accuracy` | Largest radius spread, in meters; points with a larger one are skipped. Needed with `accuracy` and `order` |
| `order` | `None` (any order) or `"north_to_south"`: the points are sorted by latitude, descending, so cells complete while the input is read. Checked as the points are read: a point out of order raises |
| `kind` | `"continuous"`: the [continuous columns](#continuous-kindcontinuous) of `value`. `"categorical"`: `value` holds class codes: integer columns are kept exact up to the Int64 range, floats are rounded and cells get the [wide categorical columns](#categorical-wide-kindcategorical-formatwide) |
| `quantiles` | Quantile columns, as for raster scans (continuous only) |
| `min_count` | Drop cells with fewer (weighted) points, e.g. as a k-anonymity threshold before sharing aggregates |
| `columns` | Output columns to keep, in order |
| `batch_size` | Positive integer rows per batch when `points` is a table or Parquet |
| `stream` | `True` returns a [`PointCellsReader`](#pointcellsreader) that reads `points` only as its batches are asked for |
| `partial` | `True` adds a `partial_state` column of mergeable cell states, for [`merge_partials`](#merging-partial-runs). `min_count` then belongs to the merge, and `columns` must keep the index and `resolution` |
| `aggregation_budget_mb` | Memory for open cells, in MiB (default 64, as for raster scans). Past half of it, the largest resolution's cells are written to a sorted run on disk and merged back at the end |
| `time`, `window`, `allowed_lateness` | Aggregate per tumbling event-time window ([below](#event-time-windows)): `time` names a timestamp or integer column, `window` is the window length and `allowed_lateness` how far the watermark trails the latest time read (seconds for timestamps, else the time column's units; lateness defaults to 0, and `math.inf` keeps every window open until the input ends) |
| `max_late_fraction` | With windows: raise once the input ends if more than this fraction of the timed points were late (default 0.5; 1 accepts any number). See [late points](#event-time-windows) |
| `slide`, `session_gap` | `slide` (at most `window`) makes the windows [slide](#sliding-windows); `session_gap`, in place of `window`, aggregates per [session of each cell](#session-windows). Same units as `window` |
| `partition`, `partitions`, `idle_timeout` | With windows: an integer column naming the feed partition of each point, how many partitions there are, and the seconds after which a silent one is left out ([watermarks per partition](#watermarks-per-partition)) |
| `compact`, `compaction_tolerance` | `True` merges every complete set of sibling cells into their parent; `"identical"` only sets whose points hold one value (or class), or values within `compaction_tolerance` of each other ([below](#compaction)) |

With `accuracy`, `count` and the class counts hold expected numbers of points, and a
point near a cell edge counts partly on each side instead of all on one. Samples are
placed along a sunflower pattern of equal-mass rings, offset on the sphere, so spreads
cross the antimeridian and the poles.

#### Exact or sampled accuracy

Time per point and share of a point placed in the wrong cells, on H3 resolution 9 (cells
about 350 m across) with 4 CPUs
([`benchmark_accuracy_models.py`](../benchmarks/benchmark_accuracy_models.py)):

| Radius | Cells per point | 8 samples | 32 samples (default) | 1,024 samples | `"exact"` |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 20 m | 1.3 | 1.7 µs, 1.2% | 5.9 µs, 0.4% | 190 µs, 0.03% | 26 µs |
| 100 m | 2.5 | 1.6 µs, 5.7% | 6.1 µs, 2.0% | 175 µs, 0.13% | 31 µs |
| 400 m | 10.7 | 1.6 µs, 24% | 5.4 µs, 8.1% | 190 µs, 0.56% | 39 µs |
| 1,600 m | 100 | 2.0 µs, 91% | 6.7 µs, 62% | 176 µs, 3.4% | 183 µs |

Other grids, in µs per point for 32 samples and `"exact"`, with the cells `"exact"` found:

| Grid, resolution | 100 m | 400 m | 900 m |
| :--- | ---: | ---: | ---: |
| H3, 9 | 5.5, 28 (2.5 cells) | 5.4, 35 (11) | 6.5, 89 (37) |
| S2, 14 | 1.7, 28 (1.9) | 1.8, 28 (5.9) | 2.0, 35 (17) |
| HEALPix, 13 | 1.5, 32 (1.6) | 1.1, 33 (4) | 1.3, 51 (10) |
| A5, 12 | 5, 210 (1.3) | 8, 380 (2.4) | 11, 740 (4.9) |
| A5, 15 | 21, 900 (4.3) | 27, 5,900 (26) | 28, 23,000 (103) |

`"exact"` on A5 takes about 0.2 ms per cell, so keep to cells about as large as the circles
there, or use samples.

Sampling errors are random from point to point and largely cancel in a cell that many points
share, so the default stays at 32 samples. Use `"exact"` where single points matter: sparse
cells, shares joined back to each point, or `min_count` near the threshold. On H3 it
also costs no more than 1,024 samples for up to a hundred cells. A radius reaching more than about a million cells is an
error, and one that covers nearly the whole globe is sampled.

The output has the raster scans' columns, so point and raster aggregates join on the cell
id and resolution. It is sorted by resolution, then cell id (with `order`, each record
batch is: see below). Points with an invalid coordinate, a null or non-finite value, a
weight that is not positive, or a radius above `max_accuracy` are skipped; their number is
in the table's schema metadata under `skipped_points`, the most cells held at once
under `peak_cells`, and the runs spilled to disk under `spill_runs`.

A RecordBatchReader or other Arrow stream is read one batch at a time, so inputs larger
than memory work. Open cells live in the raster scans' cell maps, within
`aggregation_budget_mb`: when they outgrow it, the largest resolution's cells are written to
a sorted run on disk and merged back at the end, so memory stays bounded however many
distinct cells the points reach (merging groups floating-point sums differently, so `sum`,
`mean` and `stddev` can differ from an in-memory run in the last digits). With fractional
`weight`s, `count` and the quantile sketches' bin weights are such sums too: a cell whose
weighted count lands exactly on `min_count`, or a weighted quantile whose rank lands
exactly on a bin boundary, can come out differently after a spill, as after
`merge_partials` or a raster scan's own spill. Unit weights are exact. In any order, no
cell can be finished before the input ends. With `order="north_to_south"`, a
cell is complete once the southernmost point read so far (plus `max_accuracy`, for
spreads) lies south of it, the latitude rule the raster scans use, so memory holds a band
of cells rather than all of them. The record batches of the result are then the groups of
cells in the order they completed, each sorted by resolution and cell id. A resolution
that has spilled completes its cells only at the end, since part of a cell's state may be
on disk; the others keep completing as the input is read.

Parquet input is checked against its metadata before any point is read (see
[`parquet_point_order`](#parquet_point_order)). With `order="north_to_south"`, a file whose
row-group latitude statistics prove it unsorted raises at once rather than partway through.
A file that [`sort_points`](#sort_points) declared sorted, scanned without `order`, warns
that `order="north_to_south"` would let it stream (`order="none"` silences this).

### Compaction

`compact` works as in raster scans, one level up: a cell's siblings that all hold points are
replaced by their parent, whose statistics are the merged ones, so a scan at resolution 9
returns cells of resolutions 8 and 9. Use the `resolution` column when joining. `min_count`
is applied to the cells first, so a set missing a filtered cell stays as it is. With
`order="north_to_south"`, sets merge while the input is read. It does not combine with
`partial`, event-time windows, or adjacent `resolutions` such as `[8, 9]`, whose coarser
cells the parents would repeat. Rows are sorted within each record batch, not across them.

### Event-time windows

With `time` and `window`, the points are a live feed read in arrival order, and cells are
aggregated per tumbling window of event time, `[k * window, (k + 1) * window)` from time 0
(the epoch, for timestamps):

- **Watermark.** The latest time read minus `allowed_lateness`. A window closes once the
  watermark reaches its end; its cells are emitted then and its memory freed, so a scan
  holds only the windows still open (at most `allowed_lateness / window + 2`), and
  `aggregation_budget_mb` is shared among them.
- **Late points.** A point whose window had already closed when it arrived is dropped and
  counted under `late_points` (schema metadata, and on the reader). Lateness is judged
  point by point in input order, so the result does not depend on `batch_size` or on how
  a stream is batched. A null time skips the point (`skipped_points`).
- **Input far from time order.** If more than `max_late_fraction` of the timed points
  (default 0.5) turn out late, the scan raises once the input ends instead of returning
  windows that miss most of it; windows already streamed out stay out. Pass 1 to accept
  any number of drops.
- **Historical data in no time order.** `allowed_lateness=math.inf` keeps every window
  open until the input ends, so no point is late and each window holds all of its points,
  whatever their order. The open windows share `aggregation_budget_mb`, past which the
  largest spill to disk; on 1M shuffled pings this took 1.1–1.3× as long as a finite
  lateness covering the same disorder, so use one if you know how far out of order the
  input can be.
- **Output.** `window_start` and `window_end` (int64 for integer times, or the input timestamp type
  including its unit and time zone) come before the usual columns. Windows come out in time
  order, each sorted by resolution and cell id; `windows` in the metadata counts them.
  `columns` can name the window columns, in any position. At the limits of signed 64-bit
  time, output bounds are clipped to the representable range. A window ending beyond
  the last tick closes at end of input. An overlapping sliding window that starts
  before the first representable tick raises an error only if it is still open when
  the point arrives. The watermark excludes expired windows before this check.
- **Units.** For timestamps, `window` and `allowed_lateness` are seconds, converted
  exactly from the decimal as written (`0.1` is 100 ms); a window must be a whole number
  of the column's ticks, and a lateness is rounded up to one. For integer times (epoch
  milliseconds, say) they are in the column's units. Cast float times to integers first.
- **With other options.** `order` does not apply (the feed is read as it arrives).
  Accuracy spreads, weights, categorical values, quantiles and `min_count` work per window.
  With `partial=True`, merge partial states per window: group by `window_start` as well as
  the cell when calling `merge_partials`.

Each window's cells equal `points_to_cells` over the points of that window that were not
late.

```python
from dggs_stream import points_to_cells

# Pings with a millisecond timestamp, out of order by up to 30 s: per-minute footfall.
cells = points_to_cells(pings, 9, time="ts", window=60, allowed_lateness=30, stream=True)
for batch in cells:        # each window arrives as soon as the watermark passes it
    publish(batch)
print(cells.late_points, cells.windows)
```

#### Watermarks per partition

One watermark for a topic with several partitions makes points late whenever one partition is
read ahead of another, as after a restart. `partition` names an integer column with each
point's partition, and the watermark then follows the slowest one: the least of the
partitions' latest times. It never moves back.

- `partitions` is how many there are. No window closes until each has sent a point, so none
  is late for being read last. Without it only the partitions seen so far count.
- `idle_timeout` leaves out a partition that sent nothing for that many seconds, by the wall
  clock, until it sends again; a point it then sends for a closed window is late. With every
  partition idle, the watermark stays where it is. Idleness is noticed when a batch arrives,
  so pass an empty batch from time to time while the whole feed is quiet.

```python
cells = points_to_cells(records, 9, time="ts", window=60, partition="kafka_partition",
                        partitions=12, idle_timeout=30, stream=True)
```

This keeps no offsets: for results that survive a restart exactly once, use the
[micro-batch consumer](stream-processors.md#a-micro-batch-kafka-consumer-without-flink) or a
stream processor's windows.

#### Sliding windows

With `slide`, a window of length `window` starts every `slide`, so windows overlap and
each point is aggregated in every window holding it (`window / slide` of them, rounded
up or down). A window closes once the watermark reaches its end, as above, and a point is
late only once all of its windows have closed: one out of order by a little still counts
in its newer windows. At most `allowed_lateness / slide + window / slide + 1` windows are
open at once, sharing `aggregation_budget_mb`, and a window may hold at most 1,024 slides.
`slide == window` gives tumbling windows.

```python
# 10-minute windows every minute: a moving count of pings per cell.
cells = points_to_cells(pings, 9, time="ts", window=600, slide=60, allowed_lateness=30)
```

#### Session windows

With `session_gap`, each cell's points form sessions: a session is a run of the cell's
points each less than `session_gap` after the one before. `window_start` is its first
point's time and `window_end` its last point's time plus the gap, so two sessions of a cell
are at least a gap apart. A point that falls within the gap of two sessions joins them
into one. A session closes, and is emitted, once the watermark passes its end. Because a
point could otherwise reach a session that has already been emitted, a point earlier than
the watermark is late, which is stricter than for fixed windows: set `allowed_lateness` to
how far out of order the feed arrives. Each batch of output holds the sessions closed by
one input batch, sorted by start, resolution and cell id; `windows` counts the sessions
closed. Open sessions are held in memory, one accumulator per session, without spilling.

```python
# Visits per cell: a cell's pings at most 5 minutes apart are one visit.
visits = points_to_cells(pings, 10, time="ts", session_gap=300, allowed_lateness=60)
```

### `PointCellsReader`

`points_to_cells(..., stream=True)` returns a reader instead of a table. Each batch is
computed when asked for, reading as much of the input as it takes, so with
`order="north_to_south"` completed cells reach the caller while the input is still being
read and neither side holds them all. Without `order`, every cell completes when the
input ends, and the cells then arrive in batches of about 8,192, resolution by resolution
in cell-id order.

| Member | Meaning |
| :--- | :--- |
| `schema` | The `pyarrow.Schema` of the batches |
| `read_next_batch()` | The next `pyarrow.RecordBatch`; raises `StopIteration` at the end |
| iteration | Yields `pyarrow.RecordBatch`es |
| `read_all()` | The remaining batches as a `pa.Table`, with `skipped_points`, `peak_cells` and `spill_runs` in its schema metadata (and `late_points` and `windows` for a windowed scan) |
| `__arrow_c_stream__` | Read by Polars, DuckDB or PyArrow (`pa.table(reader)`, `pl.from_arrow(reader)`) |
| `skipped_points`, `peak_cells`, `spill_runs`, `late_points`, `windows` | Counts so far, final once the reader is exhausted (the last two for windowed scans) |
| `close()`, `with` | End the scan early and release the input |

The batches can be read once. An error, such as input out of the declared order, raises
from the read that meets it and ends the scan.

```python
import pyarrow.dataset as ds
from dggs_stream import points_to_cells

# Streamed from a directory of Parquet files, a batch at a time.
pings = ds.dataset("pings/").scanner(columns=["lon", "lat", "dwell_s"]).to_reader()
footfall = points_to_cells(
    pings, [7, 9], value="dwell_s", quantiles="p50,p90", min_count=10
)

# Pings pre-sorted north to south: write cells to Parquet as they complete.
import pyarrow.parquet as pq

sorted_pings = ds.dataset("pings_by_lat/").scanner(columns=["lon", "lat"]).to_reader()
cells = points_to_cells(sorted_pings, 9, order="north_to_south", stream=True)
with pq.ParquetWriter("footfall.parquet", cells.schema) as writer:
    for batch in cells:
        writer.write_batch(batch)
```

### Merging partial runs

With `partial=True`, each row also holds the cell's state in a `partial_state` column, in
the format of partitioned raster scans. Runs over different parts of the points (windows
on parallel workers, Spark tasks, days of a backfill) then combine with `merge_partials`
into exactly the table one run over all of them gives, up to floating-point summation
order. Quantile sketches and categorical counts merge as well. Filters such as
`min_count` apply to merged cells only, which matters for a k-anonymity threshold: a cell
too small in every part can pass once merged, and must not be dropped before.

```python
import pyarrow as pa
from dggs_stream import merge_partials, points_to_cells

pings = pa.table({
    "lon": [2.3522, 2.3525, 2.3530, 2.3528],
    "lat": [48.8566, 48.8568, 48.8570, 48.8569],
    "dwell_s": [30.0, 120.0, 45.0, 60.0],
})
# Each worker aggregates its own share of the points...
parts = [
    points_to_cells(share, 9, value="dwell_s", quantiles="p50", partial=True)
    for share in (pings.slice(0, 2), pings.slice(2))
]
# ...and one merge gives the final cells, with the threshold applied after merging.
cells = merge_partials(parts, quantiles="p50", min_count=3)
```

Pass `merge_partials` the scan's `quantiles`, filters and grid; whether the states are
continuous or categorical is read from the states themselves.

[Stream Processors](stream-processors.md) uses this to merge per-window partials across
Flink tasks or Kafka micro-batches.

---

## `plan_point_partitions`

```python
plan_point_partitions(points, *, target_rows=20_000_000) -> list[str]
write_point_partition(partition, parts, resolutions, *, parent_resolution, ...) -> str
merge_point_partitions(parts, output, *, min_count=None, columns=None,
                       compression="zstd") -> dict
```

Split a large backfill of point Parquet between workers, and write its cells as Parquet
partitioned by parent cell.

1. `plan_point_partitions` reads only the files' footers and returns one JSON string per
   part: runs of whole row groups holding about `target_rows` rows.
2. Each worker calls `write_point_partition` with one of them and the directory `parts` that
   all share. It takes the options of `points_to_cells` (except windows, `compact`, `partial`
   and the filters), writes its cells' partial states grouped by their parent at
   `parent_resolution`, and writes a manifest last. A worker that fails leaves no finished
   part, and running the part again replaces it.
3. `merge_point_partitions` merges one parent at a time into
   `output/h3_05=<parent>/part-000000.parquet`, applying `min_count` to the merged cells, and
   returns the number of `cells`, `parents` and `skipped_points`. `output` appears once it is
   complete.

The result is what one scan of all the points gives, up to floating-point summation order.
Nothing is merged unless every part is there exactly once: the plan's fingerprint covers the
files' sizes, modification times and footers and how they were split, so a missing or repeated part, a part of
another plan or of other options, a lost file, and an input file changed since the plan are
all refused. The data itself is not hashed, and a copy with a new modification time counts
as changed. Column types are those of `points_to_cells` over all the files. Paths are local or
mounted. `parent_resolution` may not be finer than any of
`resolutions`.

```python
from concurrent.futures import ProcessPoolExecutor
from functools import partial
from dggs_stream import merge_point_partitions, plan_point_partitions, write_point_partition

plan = plan_point_partitions("pings/", target_rows=20_000_000)
work = partial(write_point_partition, parts="work/", resolutions=[7, 9],
               parent_resolution=5, value="speed", quantiles="p50,p90")
with ProcessPoolExecutor() as pool:
    list(pool.map(work, plan))
merge_point_partitions("work/", "cells/", min_count=10)
```

DuckDB then opens only the parents a query filters on:
`read_parquet('cells/*/*.parquet', hive_partitioning = true)`.

---

## `sort_points`

```python
sort_points(points, destination, *, lat="lat", memory_mb=512, row_group_size=131_072,
            temp_dir=None)
```

Writes `points` to the Parquet file `destination`, sorted by latitude from north to south,
so `points_to_cells(destination, ..., order="north_to_south")` completes cells while it
reads. A backfill of a country's pings then holds a band of cells at a time rather than
every cell at once.

`points` is a Parquet file, a directory of `*.parquet` files (read in name order), a list
of files, or a PyArrow Table. It is read more than once, so a stream is refused. Every
column is kept, with the schema's metadata (GeoParquet's `geo` included). The columns of
several files are unified: a column some files lack is null in their rows, and
incompatible types raise. Points with equal latitudes keep their input order, and rows
without a finite `lat` (null, NaN, infinite) come last, where scans skip them. Row groups
hold at most `row_group_size` rows, fewer where that many would take more than a quarter
of `memory_mb` (wide rows). With pyarrow 15 or later, they also declare the sort order
(Parquet `sorting_columns`), which [`parquet_point_order`](#parquet_point_order) reads.
`destination` is written beside its final name and replaced only once the sort succeeds,
so a failed sort leaves an earlier file in place. A destination that is (or links to) an
input file is refused.

Input larger than `memory_mb` is sorted out of core:

1. A first pass counts the points per latitude bin, about 19 m of latitude wide.
2. A second pass writes each point to a band of consecutive bins, each band about half of
   `memory_mb`, in spill files under `temp_dir` (the system's temporary directory by
   default).
3. Each band is sorted in memory, from north to south. A band still too large (one bin
   alone, such as a city center) is split again over its own range.

A level writes at most 128 bands, so it keeps at most 129 spill files open (with one for
rows without a finite latitude); larger inputs take more levels.

The spill files take about the input's size on disk and are removed at the end. Memory
use is about `memory_mb`.

Returns `{"rows", "invalid_rows", "row_groups", "spilled_bytes", "levels"}`, where
`levels` counts sorting passes and is 1 when the input fit in memory. Requires numpy.

```python
from dggs_stream import points_to_cells, sort_points

sort_points("pings/", "pings_sorted.parquet", memory_mb=2048)
cells = points_to_cells("pings_sorted.parquet", [7, 9], order="north_to_south",
                        batch_size=100_000, stream=True)
```

---

## `parquet_point_order`

```python
parquet_point_order(points, lat="lat")
```

What the Parquet metadata of `points` (a file, a directory or a list of files) says about
their order by `lat`. Only the metadata is read:

| Result | Meaning |
| :--- | :--- |
| `"north_to_south"` | Every row group declares itself sorted by `lat`, descending, as `sort_points` writes with pyarrow 15 or later |
| `"unsorted"` | The row groups' latitude statistics prove the points are not sorted north to south: a row group reaches north of a point earlier in the file |
| `"unknown"` | Neither. The order within a row group cannot be seen from metadata, or a multi-group file lacks valid min/max bounds for all row groups |

A row group with missing min/max statistics or latitudes outside [-90, 90] (which scans
skip) is inconclusive: a multi-row-group file with any inconclusive group reports `"unknown"`
even if its row groups carry `sorting_columns`. `points_to_cells` runs this check on Parquet input.

---

## `point_shares`

```python
point_shares(
    points, resolutions, *, lon="lon", lat="lat", accuracy=None, accuracy_model="disk",
    accuracy_samples=32, max_accuracy=None, grid="h3", keep=None, batch_size=1_000_000,
) -> pa.Table
```

The cells each point falls in, before any aggregation: one row per point, resolution and
cell with the `fraction` of the point in the cell. This is what `points_to_cells` adds to
each cell, as rows, for engines that keep their own state, such as a stream processor's
windows. Grouped by cell (and window), `sum(fraction)` is `points_to_cells`' `count`, and
`sum(fraction * value)` its `sum`.

A point placed at its coordinate has one row per resolution with fraction 1, the cell
`lonlat_to_cell` gives. A point with an `accuracy` radius is spread as in
`points_to_cells`, over rows whose fractions sum to 1 per resolution. Points with an
invalid coordinate or a radius above `max_accuracy` have no rows.

The table holds the `keep` columns of each point's input row, then `point` (the row's
index in `points`), `resolution`, the grid's index column and `fraction`, ordered by point,
resolution and cell. `points` takes the same inputs as `points_to_cells`, and the other
parameters mean the same.

```python
import pyarrow as pa
from dggs_stream import point_shares

pings = pa.table({
    "device": ["a", "b"],
    "lon": [2.3522, 2.3530],
    "lat": [48.8566, 48.8570],
    "acc_m": [80.0, None],
})
rows = point_shares(pings, 10, accuracy="acc_m", keep=["device"])
visits = rows.group_by(["h3_index"]).aggregate([("fraction", "sum")])
```

---

## `enrich_points`

```python
enrich_points(
    points, cells, *,
    columns=None, resolution=None, grid=None,
    lon="lon", lat="lat",
    accuracy=None, accuracy_model="disk", accuracy_samples=32, max_accuracy=None,
    prefix="", coverage=None, batch_size=1_000_000,
)
```

Tags each point with the statistics of the cell it falls in, from per-cell statistics
such as a `raster_to_cells` result: land cover, population, elevation, protected-area
fraction. `points` takes the same inputs as `points_to_cells`, and `cells` is a PyArrow
Table, Polars DataFrame or Arrow stream with the grid's index column (`h3_index`, ...;
Spark's signed ids work) and, for a multi-resolution scan, a `resolution` column (choose
one with `resolution`). Returns the points as a PyArrow Table with `prefix` + each of
`columns` appended; the default `columns` are the scan's numeric columns and `histogram`.

| Point | Value |
| :--- | :--- |
| No accuracy radius | The values of its cell: exactly a join on the cell id |
| Accuracy radius (spread as in [`point_shares`](#point_shares)) | Each statistic combined over the point's cells, weighted by its fraction in each |
| In no cell of `cells`, invalid, or radius above `max_accuracy` | Nulls |

How spread points combine each column:

| Column | Combination |
| :--- | :--- |
| Floating point (`mean`, `max`, `majority_fraction` without a histogram, ...) | Fraction-weighted mean |
| `histogram` (categorical scans: JSON text, or a histogram spec's list of `{class, weight}` or `{lower, upper, weight}`) | Fraction-weighted mean of each cell's shares, in the same layout. Weights (counts, areas) become shares, so every point's histogram sums to 1; a point in one cell keeps its cell's histogram as written only if the scan's histograms are shares already |
| `majority_class`, `majority_fraction` with a `histogram` in `cells` | The largest class of the combined histogram, and its share (scans round histogram shares to 4 decimals, so this share is good to about 1e-4) |
| Other integer, boolean and string columns | The value with the largest total fraction (ties go to the smaller value) |

Cells without a value for a column are left out of that column's combination (as are
cells whose histogram is empty, a categorical scan's NoData cells, for the histogram and the
majority statistics read from it), and a point
whose remaining shares lie in one cell takes that cell's value as is. `coverage` names an
optional column with the fraction of each point lying in cells of `cells` (0 to 1): a
point with a 400 m radius at the edge of the raster may be half covered.

```python
import pyarrow as pa
from dggs_stream import enrich_points, raster_to_cells

landcover = raster_to_cells("landcover.tif", 9, kind="categorical")
pings = pa.table({
    "device": ["a", "b"],
    "lon": [2.3522, 2.3530],
    "lat": [48.8566, 48.8570],
    "acc_m": [80.0, None],
})
tagged = enrich_points(
    pings, landcover,
    columns=["majority_class", "majority_fraction"],
    accuracy="acc_m", prefix="landcover_", coverage="landcover_coverage",
)
```

### `CellLookup`

`CellLookup(cells, columns=..., resolution=..., grid=...)` indexes the cells once, and
`lookup.enrich(points, ...)` takes the rest of `enrich_points`' arguments. Build one per
worker when enriching a stream batch by batch; [Stream
Processors](stream-processors.md#enrichment) uses it in a vectorized Flink UDF.

---

## `hour_of_week`

```python
hour_of_week(times, timezone="UTC") -> pa.Int32Array
```

The local hour of the week of each timestamp: 0 for Monday 00:00 to 01:00, 167 for Sunday
23:00 to 24:00. `timezone` is an IANA name for all of them (`"Europe/Paris"`), or a column
with a name for each, for points spread over several zones. Daylight saving is applied. Times
without a zone are UTC, and a null time or zone gives null. As the class column of a
categorical scan it gives each cell's hour-of-week histogram:

```python
from dggs_stream import hour_of_week, points_to_cells

pings = pings.append_column("hour", hour_of_week(pings["ts"], "Europe/Paris"))
hours = points_to_cells(pings, 9, value="hour", kind="categorical")
```

---

## `cell_fingerprints`

```python
cell_fingerprints(hours, *, min_count, dwell=None, origins=None, visits=None, by=None,
                  grid="h3") -> pa.Table
```

One row per cell or site describing who comes when, from aggregates per cell only, such as
the merged windows of a stream. No device trace is needed.

| Input | Holds | Output |
| :--- | :--- | :--- |
| `hours` | A categorical scan of `hour_of_week`, or a table of `hour_of_week` and `count`; rows of one cell add up | `count`, and `hours`: 168 shares summing to 1, Monday first |
| `dwell` | A continuous scan of stay durations with `quantiles`, one row per cell (merge windows with `merge_partials`) | `dwell_p50`, ... |
| `origins` | `origin` and `count`; rows of one cell and origin add up | `origins`: a list of `{origin, share}`, largest first |
| `visits` | `visitors` (distinct) and `visits`, one row per cell | `repeat_rate`: `1 - visitors / visits` |

The tables are keyed by `resolution` and the grid's index column, or by the column(s) `by`
names. `min_count` has no default: cells with fewer points, or fewer `visitors`, are left out;
dwell quantiles over fewer stays are null; and rarer origins are folded into one share with a
null origin, which takes in further origins until it holds `min_count` itself. Points are not
people, so give `visits` to hold the threshold against distinct visitors.

[`site_fingerprints.py`](../examples/streaming/site_fingerprints.py) builds all four tables
from windowed aggregates and compares sites in two time zones.

---

## `track_cells`

```python
track_cells(
    fixes, resolution, *,
    lon="lon", lat="lat", time="time", track=None,
    max_gap=None, step=None, grid=None,
)
```

The cells a track passes through between its fixes, as visits: one row per stay in a
cell. Where pings are sparse (AIS every few minutes, low-rate GPS), a vessel crosses
cells no fix lands in; aggregating the fixes alone gives those cells no time and no
transit. `track_cells` joins consecutive fixes of each track by the great circle between
them, traveled at constant speed, and finds where the path enters and leaves each cell.

`fixes` takes the same inputs as `points_to_cells`. Fixes of one track share the `track`
column(s) (a device or vessel id; `None` makes all fixes one track) and are joined in
`time` order. `time` is a timestamp column or numbers in any unit.

| Argument | Meaning |
| :--- | :--- |
| `max_gap` | Fixes further apart in time are not joined: the track restarts at the later one. Seconds for timestamps (converted to exact whole ticks), else the time column's unit |
| `step` | Sample spacing along each segment, in meters; defaults to 1/16 of the side of a mean-area cell. Cell changes are located by bisection to 1/256 of a step, so only a path clipping a cell corner for less than a step can miss it |

Returns a PyArrow Table, ordered by track and time:

| Column | Meaning |
| :--- | :--- |
| the `track` columns | The track |
| `h3_index` (`{grid}_index`) | The cell, `uint64` |
| `enter`, `exit` | When the path entered and left the cell: timestamps keep their type (and unit, to the nearest unit), numbers come out as `float64` |
| `duration` | `exit - enter`: seconds for timestamps, else the time column's unit |
| `distance` | Meters traveled in the cell |
| `entered` | The visit began by crossing into the cell, not at the track's first fix (or a restart after `max_gap`) |
| `exited` | The visit ended by crossing out of the cell, not at the track's last fix |

A stay that spans fixes is one row. Sum `duration` per cell for time in cell, and count
rows with `entered` for transits. Fixes with an invalid coordinate or time are skipped; a
fix joined to no other has no visits. Requires numpy.

```python
import pyarrow as pa
from dggs_stream import track_cells

pings = pa.table({
    "mmsi": [111, 111, 111],
    "time": pa.array([0, 300_000, 600_000], pa.timestamp("ms", tz="UTC")),
    "lon": [4.00, 4.12, 4.25],
    "lat": [52.00, 52.05, 52.07],
})
visits = track_cells(pings, 8, track="mmsi", max_gap=3600)
per_cell = visits.group_by("h3_index").aggregate([("duration", "sum"), ("entered", "sum")])
```

For a stream, keep each track's previous fix in keyed state and call `track_cells` on
`[previous, new]` for each new fix: the visits of all pairs add up to those of the whole
track (a stay spanning a fix comes out as one piece per segment, with `entered` false
after the fix), so per-cell sums of `duration` and `entered` are the same. [Stream
Processors](stream-processors.md#track-interpolation) has a Flink job, and its [worked
example](stream-processors.md#worked-example-port-calls-and-shipping-lanes) measures lane
traffic from AIS tracks.

---

## `stay_points`

```python
stay_points(
    fixes, radius, min_duration, *,
    lon="lon", lat="lat", time="time", track=None,
    max_gap=None, resolution=None, grid=None, pending=False,
)
```

Where each track stopped: runs of consecutive fixes that all lie within `radius` meters
(great-circle) of the run's first fix and span at least `min_duration`, one row per stay.
This is the stay-point scan of Li et al. (2008): each fix in turn anchors a run, which
extends while the next fix is within the radius of the anchor. A run long enough is a
stay and the scan resumes after it; otherwise the next fix becomes the anchor. A fix
belongs to at most one stay. The scan runs in native code (about 0.2 s per million
fixes).

`fixes` takes the same inputs as `points_to_cells`, with the same `track` and `time`
columns as [`track_cells`](#track_cells).

| Argument | Meaning |
| :--- | :--- |
| `radius` | Meters: every fix of a stay is within this distance of the stay's first fix |
| `min_duration` | A stay lasts at least this long, from its first fix to its last. Seconds for timestamps, else the time column's unit. For timestamps the bound is a whole number of ticks, taken from the decimal as written: `0.1` is exactly 100,000 µs, and a span of exactly that many ticks qualifies |
| `max_gap` | Consecutive fixes further apart in time end a run, so a device switched off for hours in one place is not one long stay. Same units and exactness: fixes exactly `max_gap` apart are joined |
| `resolution`, `grid` | Also return the cell of each stay's center (H3 by default) |
| `pending` | For streams: leave each track's last run undecided (see below) |

Returns a PyArrow Table, ordered by track and time:

| Column | Meaning |
| :--- | :--- |
| the `track` columns | The track |
| `arrive`, `depart` | The times of the stay's first and last fixes, in the time column's type |
| `duration` | `depart - arrive`: seconds for timestamps, else the time column's unit |
| `fixes` | How many fixes the stay has |
| `lon`, `lat` | The stay's center: the normalized mean of its fixes' positions on the sphere |
| `h3_index` (`{grid}_index`) | With `resolution`: the cell of the center, `uint64` |

Fixes with an invalid coordinate or time are skipped. Requires numpy.

```python
import pyarrow as pa
from dggs_stream import stay_points

pings = pa.table({
    "device": [7, 7, 7, 7, 7],
    "time": pa.array([0, 120, 300, 480, 900], pa.timestamp("s", tz="UTC")),
    "lon": [2.29450, 2.29452, 2.29447, 2.29451, 2.30500],
    "lat": [48.85820, 48.85823, 48.85819, 48.85818, 48.86000],
})
stays = stay_points(pings, 50, 300, track="device", max_gap=1800, resolution=10)
visits = stays.group_by("h3_index").aggregate([("device", "count_distinct")])
```

For a stream, pass `pending=True`. Each track's last run, which later fixes could still
extend, is then not decided, and the call returns `(stays, pending_fixes)`, where
`pending_fixes` holds that run's input rows. Pass them again with the track's next fixes.
The stays of all calls add up to those of one call over the whole track. Once no later
fix can join them (more than `max_gap` has passed, or the stream ends), call without
`pending` on what is left. [Stream Processors](stream-processors.md#stay-points) has a
Flink job, and its [worked
example](stream-processors.md#worked-example-port-calls-and-shipping-lanes) turns AIS
stays into port calls.

---

## `geometries_to_cells`

```python
geometries_to_cells(
    geometries, resolutions, *,
    geometry="geometry", value=None, weight=None, weight_by="fraction",
    dasymetric_weights=None, dasymetric_column=None, dasymetric_fallback="area",
    order=None, grid=None, kind="continuous", quantiles=None, min_count=None,
    columns=None, batch_size=65_536, stream=False, partial=False,
    aggregation_budget_mb=None,
)
```

Aggregate WKB `POLYGON`, `MULTIPOLYGON`, `LINESTRING`, and `MULTILINESTRING` features in
WGS84 degrees onto `grid` cells, in the same output schema as `points_to_cells`.

- **`weight_by`:** `"fraction"` (default; splits totals conservatively over cells by area
  or geodesic length fraction), `"area"` (polygons only; area in m²), or `"length"`
  (lines only; great-circle length in meters without double-counting shared boundaries).
- **`dasymetric_weights`:** cell table (`<grid>_index` + `dasymetric_column`, defaulting
  to `"weight"`, `"mean"`, `"fraction"`, or `"count"`) used to reweight `"fraction"` splits
  proportionally to ancillary weights (e.g. built-up land cover) so zero population or
  emissions land in uninhabited cells. `dasymetric_fallback` chooses `"area"` (conserve
  totals uniformly when a feature's cells all have weight 0) or `"drop"`.
- **`order`:** on GeoParquet paths, `None` auto-detects GeoParquet 1.1 `bbox` covering
  statistics, warns when row groups are unsorted, and streams north-to-south when sorted;
  `"north_to_south"` enforces covering stats; `"none"` forces unordered scanning.

`stream=True` returns a `GeometryCellsReader` exposing `geometries`, `skipped_geometries`,
`peak_cells`, `spill_runs`, `dasymetric_fallbacks`, and `dasymetric_dropped`. See
[`examples/streaming/geoparquet_dasymetric.py`](../examples/streaming/geoparquet_dasymetric.py).

## `geometry_shares`

```python
geometry_shares(geometries, resolutions, *, geometry="geometry", grid=None, keep=None, batch_size=65_536)
```

Per-feature cell shares before aggregation: `keep` columns, `feature`, `resolution`,
`<grid>_index`, `fraction` (summing to 1 per feature), and `measure` (`area_m2` for
polygons, `length_m` for lines).

## `sort_geometries`

```python
sort_geometries(source, destination, *, geometry="geometry", row_group_size=16_384,
                bbox_column="bbox", memory_mb=512, temp_dir=None)
```

Compute WGS84 `(xmin, ymin, xmax, ymax)` bounding boxes for WKB features, sort rows north
to south (`ymax` descending), attach GeoParquet 1.1 `bbox` covering metadata, and write
`destination`. Choose an unused `bbox_column` when the default name is already in use.
Sorting can reuse a four-field bounding box dedicated to the selected geometry.
It rejects collisions with other columns before writing the destination.

The sorter requires NumPy and stages the input in a temporary Parquet
file under `temp_dir`. It spills latitude bands to disk when needed. Allow space for
the staged input and spilled bands. The memory budget is approximate and individual
input batches can exceed it.

Lines follow the shorter great-circle arc between vertices, including across the
antimeridian. Add an intermediate vertex for antipodal endpoints. The clipper
approximates arcs with short chords. Sorting includes interior latitude extrema
in line bounds. Automatic eviction requires complete bounds for the selected
geometry column and either polygon-only metadata or bounds produced by this sorter.

## `parquet_geometry_order`

```python
parquet_geometry_order(geometries, *, geometry="geometry", bbox_column=None)
```

Inspect GeoParquet 1.1 row-group `bbox` statistics without reading geometry rows; returns
`"north_to_south"`, `"unsorted"`, or `"unknown"`.
## `rollup_k_anonymous`

```python
rollup_k_anonymous(
    data, *, k, min_resolution=None, resolution=None, grid=None,
    lon="lon", lat="lat", entity="entity", value=None, weight=None,
    kind=None, quantiles=None, mode="collapse", partial=False,
    aggregation_budget_mb=None, batch_size=8192, return_stats=False,
)
```

Roll sparse DGGS cells up to coarser parent cells until every emitted cell holds at least `k`
distinct entities, down to `min_resolution`, or emit mergeable partial states when
`partial=True`.

Accepts three input shapes automatically:

1. **Raw points** (`lon`, `lat`, `entity`, plus optional `value` and `weight`): requires `resolution`.
2. **Pre-indexed cells** (`<grid>_index`, `entity`, plus optional `resolution`, `value`, `weight`).
3. **Entity-tracked partials** (`resolution`, `<grid>_index`, `partial_state`, `entity_state`): merges batches produced by prior `rollup_k_anonymous(..., partial=True)` calls.

Use the same entity representation across workers. DGGE v2 records whether IDs are
integers or strings and rejects mixed representations. Regenerate v1 partials from
source data. Partial tables contain sensitive fine-resolution data and entity hashes.
Keep them private until finalization.

`aggregation_budget_mb` (default 64 MiB) limits estimated live input cell state
and the combined serialized size of each partial row. Exceeding either limit raises
an error. Allow additional memory for Arrow buffers, hierarchy traversal and output.

`mode="collapse"` (default; also `"disjoint"`) collapses all children under a parent
whenever any non-empty child is below `k`, avoiding differencing leaks across siblings.
`mode="preserve_dense"` keeps dense (`>= k`) children at fine resolution and suppresses
sparse siblings next to dense ones, while rolling up sparse-only parents. In both modes
cells are index-disjoint; polygons are disjoint on `s2` and `healpix`, while on `h3` and
`a5` cross-resolution polygons can overlap geometrically. No point is counted twice, but the
overlap matters for maps and area sums, so a `UserWarning` says so when an `h3` or `a5` result
mixes resolutions.

`table.schema.metadata` records only the non-sensitive release policy (`k_anonymity`,
`min_resolution`, `rollup_mode`) so suppressed counts cannot leak in published tables. Pass
`return_stats=True` to receive `(table, stats)` with the operator-facing counters
(`input_cells`, `output_cells`, `rolled_up_cells`, `suppressed_cells`, `suppressed_points`,
`skipped_points`). Requires pyarrow. See the
[worked example](stream-processors.md#worked-example-privacy-preserving-mobility-and-signal-maps).

---

## H3 helper functions

The helpers take and return single Python values and share their implementation with every
other engine. Invalid input returns a sentinel rather than raising.

| Function | Signature | Returns | On invalid input |
| :--- | :--- | :--- | :--- |
| `h3_to_string` | `(cell: int)` | `str \| None` | `None` for `0` |
| `string_to_h3` | `(hex_str: str)` | `int` | `0` |
| `h3_to_lat` | `(cell: int)` | `float` | `nan` |
| `h3_to_lng` | `(cell: int)` | `float` | `nan` |
| `h3_get_resolution` | `(cell: int)` | `int` | `-1` |
| `h3_is_valid` | `(cell_or_hex: int \| str)` | `bool` | `False` |
| `h3_to_wkb` | `(cell_or_hex: int \| str)` | `bytes \| None` | `None` |
| `h3_cell_to_parent` | `(cell_or_hex: int \| str, parent_res: int)` | `int \| str \| None` (same kind as the input) | `None`, also when `parent_res` is finer than the cell |
| `h3_polygon_to_cells` | `(wkb: bytes, resolution: int, containment: str = "contains_centroid")` | `list[int] \| None` | See [below](#h3_polygon_to_cells) |

- `h3_to_lat` / `h3_to_lng` give the cell centroid in WGS84 degrees.
- `h3_is_valid` checks the mode, base cell (0 to 121), resolution, direction digits and
  unused-digit padding.
- `h3_to_wkb` returns 125 bytes for a hexagon `Polygon`, a `MultiPolygon` for cells crossing
  the antimeridian and a polar-cap `Polygon` for the two pole cells; see
  [cell geometry](sql-api-reference.md#cell-geometry).

```python
cell = dggs_stream.string_to_h3("8828308281fffff")   # 613196570331971583
dggs_stream.h3_to_string(cell)                        # '8828308281fffff'
dggs_stream.h3_get_resolution(cell)                   # 8
dggs_stream.h3_cell_to_parent(cell, 6)                # 604189371209351167
dggs_stream.h3_cell_to_parent("8828308281fffff", 6)   # '86283082fffffff'
dggs_stream.h3_is_valid("not a cell")                 # False
```

### Applying helpers to columns

The helpers are not Polars expressions. Apply them to a column with `map_elements`, or
avoid them where the scan already provides the value (`h3_hex`, `resolution`, `wkb`):

```python
df = dggs_stream.read_raster("elevation.tif", 8, columns=["h3_index", "mean"])
df = df.with_columns(
    pl.col("h3_index").map_elements(dggs_stream.h3_to_lat, return_dtype=pl.Float64).alias("lat"),
    pl.col("h3_index").map_elements(dggs_stream.h3_to_lng, return_dtype=pl.Float64).alias("lng"),
    pl.col("h3_index")
      .map_elements(lambda c: dggs_stream.h3_cell_to_parent(c, 6), return_dtype=pl.UInt64)
      .alias("parent_6"),
)
```

### `h3_polygon_to_cells`

```python
h3_polygon_to_cells(wkb: bytes, resolution: int, containment: str = "contains_centroid")
    -> list[int] | None
```

Returns every H3 cell at `resolution` that belongs to the polygon, sorted ascending with
duplicates removed. It wraps h3o's
[`ToCells`](https://docs.rs/h3o/0.6/h3o/geom/trait.ToCells.html) polyfill.

| Parameter | Type | Description |
| :--- | :--- | :--- |
| `wkb` | `bytes` | A `POLYGON` or `MULTIPOLYGON` in WGS84 longitude/latitude, as ISO/OGC WKB (2D, Z, M, ZM) or PostGIS EWKB in either byte order, e.g. `shapely.to_wkb(geom)`. Z/M values are ignored and the SRID is not checked, so reproject to EPSG:4326 first. Holes are respected. |
| `resolution` | `int` | H3 resolution `0` (coarsest) to `15` (finest). |
| `containment` | `str` | Which cells belong to the polygon (below). Case-insensitive; `-` and `_` are interchangeable. |

| Mode | Alias | A cell is returned when… |
| :--- | :--- | :--- |
| `contains_centroid` (default) | `center` | its centroid lies inside the polygon |
| `contains_boundary` | `full` | its whole boundary lies inside the polygon |
| `intersects_boundary` | — | any part of it overlaps the polygon |
| `covers` | `overlapping` | same as `intersects_boundary`, including polygons smaller than a cell |

The [SQL reference](sql-api-reference.md#containment-modes) compares the modes' coverage and
how they share cells between adjacent polygons.

| Input | Result |
| :--- | :--- |
| `wkb` is not a valid polygonal WKB (e.g. a `POINT`), or has non-finite coordinates | `None` |
| `resolution` outside `0..=15` | `None` |
| An empty polygon | `[]` |
| Unknown `containment` | `ValueError: unknown containment mode 'bogus'` |
| More than 10,000,000 cells estimated | `ValueError`; use a coarser resolution or split the polygon |

```python
import shapely

aoi = shapely.box(-122.47, 37.73, -122.37, 37.81)
cells = dggs_stream.h3_polygon_to_cells(shapely.to_wkb(aoi), 8)

# Keep only the raster cells inside the area of interest
inside = (
    dggs_stream.scan_raster("elevation.tif", 8, bbox=aoi.bounds)
    .filter(pl.col("h3_index").is_in(cells))
    .collect()
)

# One row per (region, cell) from a GeoDataFrame
regions = pl.DataFrame({
    "name": gdf["name"],
    "h3_index": [dggs_stream.h3_polygon_to_cells(shapely.to_wkb(g), 7, "covers") for g in gdf.geometry],
}).explode("h3_index").with_columns(pl.col("h3_index").cast(pl.UInt64))
```

---

## Point clouds (COPC / LAZ)

See [Worked example 6](worked-examples.md#6-canopy-height-and-forest-structure-from-airborne-lidar--python-and-cli-on-h3) for an end-to-end LiDAR canopy height and stand-polygon join walkthrough.

```python
info = dggs_stream.copc_info("forest.copc.laz")
chm = dggs_stream.scan_copc(
    "forest.copc.laz",
    resolutions=9,
    mode="canopy",
    canopy_quantile=0.95,
    target_spacing=2.0,
)
```

| Function / Class | Description |
| :--- | :--- |
| `copc_info(path, *, crs=None)` | Inspect LAS version, point count, octree node count / `max_depth` / `root_spacing`, horizontal `epsg` / `proj_str`, `vertical_crs`, `bounds_certified`, and WGS84 bounds over local files or `http(s)://`/`s3://` URLs without downloading point payloads. |
| `scan_copc(path, resolutions, *, grid=None, mode="z", kind=None, quantiles=None, canopy_quantile=None, classes=None, exclude_classes=None, ground_classes=None, canopy_classes=None, returns="all", exclude_withheld=True, exclude_synthetic=False, exclude_overlap=False, min_z=None, max_z=None, crs=None, bbox=None, max_depth=None, target_spacing=None, min_count=None, partial=False, aggregation_budget_mb=None, columns=None, stream=False)` | Stream `.copc.laz` octree voxels north-to-south (pruned by `bbox` and `max_depth`/`target_spacing`) or read plain `.las`/`.laz` sequentially. `mode` accepts `"z"`, `"intensity"`, `"classification"` (defaults to `kind="categorical"`), `"return_number"`, `"number_of_returns"`, `"density"`, or single-pass `"canopy"` (emitting `point_count`, `first_return_count`, `ground_count`, `ground_min`, `ground_mean`, `canopy_count`, `canopy_max`, `canopy_mean`, `canopy_top`, `canopy_height`). |
| `CopcCellsReader` | Returned by `scan_copc(..., stream=True)`. Exposes `schema`, `read_next_batch()`, `__iter__()`, `read_all()`, `__arrow_c_stream__()`, `stats`, `nodes_planned`, `nodes_read`, `peak_cells`, `bytes_read`, `range_requests`, and `evicting`. |

With `canopy_quantile`, the percentile sketch uses elevations above the LAS header’s minimum Z across all chunks and spill runs. Its approximation error scales with elevation above that file minimum, so areas with large relief can still have larger errors. Elevation columns retain the source datum. Omit `canopy_quantile` for the exact maximum.

## Satellite swaths (Sentinel-5P, MODIS, VIIRS)

See [Worked example 7](worked-examples.md#7-sentinel-5p-no2-composites-and-modis-bow-tie-overlap--python-and-cli-on-h3) for a polar-orbit Sentinel-5P NO2 composite and MODIS/VIIRS bow-tie overlap walkthrough.

```python
daily = dggs_stream.swath_to_cells(
    [orbit_day1, orbit_day2],
    resolutions=5,
    footprint="polygon",
    qa_min=0.75,
    composite="daily",
    overlap_rule="average",
)
```

Each Parquet file defaults to its own granule in input order. Directory scans use filename order.
Generated file and mapping IDs remain distinct from explicit IDs, even when the numbers match.
Set an integer `granule_id` to join partitions of the same orbit. Each
`(granule_id, scanline, pixel)` must be unique. Use zero-based scanline and pixel indices.
Arrow Float32 and Float64 coordinates and measurements are supported. Supply `time` as
UTC epoch milliseconds or an Arrow timestamp. A missing time excludes the pixel from a
composite, and a granule without any times is rejected for compositing. Missing QA values
or flags fail the corresponding active filter. Auto mode selects footprints per granule.

Center-only scans use unit weights. If auto mode or missing corners produce a mix of
centers and polygons, set `footprint_weight="fraction"` to keep weights in pixel units.
Area weighting rejects mixed units. For polygons, `first` and `cutline` keep the
uncovered part of each lower-priority footprint. They retain footprint coordinates in
the cell accumulators until the cell closes, which can increase spill volume.

Python and the CLI stage input in temporary files before returning results. Each block
includes one neighboring scanline on each side where available. The reader retains block
bounds and time-bin metadata in memory and loads a block at a time. Allow temporary disk
space proportional to the uncompressed input. Closing the reader removes the files.
`aggregation_budget_mb` applies to cell accumulators. `peak_cells` measures open cells
and excludes input buffers, block metadata and queued output.

| Function / Class | Description |
| :--- | :--- |
| `swath_to_cells(swath, resolutions, *, grid=None, kind="continuous", quantiles=None, footprint="auto", footprint_weight="area", overlap_rule="average", qa_min=None, qa_max=None, qa_mask_zero=None, qa_mask_one=None, nodata=None, composite=None, bbox=None, min_count=None, block_scanlines=64, detector_rows=None, aggregation_budget_mb=None, columns=None, stream=False)` | Stream one or more 2D swath granules (`{"lon", "lat", "value", ...}` mappings or Parquet/Arrow tables with `scanline`, `pixel`, `lon`, `lat`, `value`) using `EvictionKey::Scanline`. Clips 4-corner `lon_bounds`/`lat_bounds` footprints (across ±180°), enforces quality thresholds/bitmasks and `overlap_rule` (`"average"`, `"first"`, `"cutline"`), and groups into UTC `composite` periods (`"hourly"`, `"daily"`, `"monthly"`, `"6h"`, ...). |
| `SwathCellsReader` | Returned by `swath_to_cells(..., stream=True)`. Exposes `schema`, `read_next_batch()`, `__iter__()`, `read_all()`, `__arrow_c_stream__()`, `stats`, `peak_cells`, `pixels_qa_filtered`, and `evicting`. |

## `scan_zarr`

```python
zarr_info(
    path, *, variable=None, x_dim=None, y_dim=None, time_dim=None,
    sel=None, crs=None, nodata=None, scale_offset=True,
)
scan_zarr(
    path, resolutions="auto", *, variable=None,
    x_dim=None, y_dim=None, time_dim=None, sel=None,
    grid="h3", kind=None, transfer=None, interpolation=None,
    overlay_weighted=None, mass_preserve=None, ground_area=False,
    crs=None, nodata=None, bbox=None, scale_offset=True,
    statistics=None, rollup=False, time_agg=None, time_slice=None, traversal="auto",
    batch_size=65536, min_count=None, min_mean=None, max_mean=None,
    nodata_policy=None, emit_nodata_value=None, decimals=None, stream=False,
)
write_zarr_pyramid(
    source, output, max_level, *, min_level=0, variables=None,
    statistics=("mean",), rollup="equal_area", dtype="float32", chunks=None,
    time_slice=None, x_dim=None, y_dim=None, time_dim=None, sel=None,
    crs=None, nodata=None, bbox=None, resume=False, progress=None,
)
```

`scan_zarr` streams a Zarr v2 directory, Zarr v3 directory (including `sharding_indexed`), remote HTTP/S3 Zarr store, or Kerchunk v1 / VirtualiZarr JSON reference file onto DGGS cells via `zarrs` without Python `zarr`, `xarray`, or C NetCDF/HDF5 libraries.

* **Transfer, resolution & CRS:** Supports `"auto"` / explicit resolutions, `assign_centers`, `interpolate`, `overlay` (`mass_preserve=True`), `ground_area=True` (ellipsoidal WGS84 pixel area weighting), CF `scale_factor`/`add_offset`, and CF `grid_mapping` including analytical rotated-pole (`rotated_latitude_longitude` / `+proj=ob_tran +o_proj=longlat`).
* Use `variable` to open one array directly. Unsupported sibling arrays are omitted from the inspection listing. Errors in the selected array or its required coordinates still stop the scan.
* `scale_offset=False` returns raw measurement values. Spatial and time coordinates always use their CF scale and offset.
* For geographic WKT2 (`GEOGCRS`), the reader can use compatible CF latitude/longitude or rotated-pole parameters. Supply `crs` explicitly for a datum or unit conversion the reader cannot represent.
* A projected `grid_mapping` keeps its ellipsoid (`earth_radius`, `semi_major_axis` with `semi_minor_axis` or `inverse_flattening`), and WGS84 is assumed when it names none. Latitudes on a sphere are used as they are, as PROJ does. Projected coordinates in `km`, `m` or feet are converted to the CRS's unit.
* Samples equal to `_FillValue` or to any `missing_value` are missing, as in xarray; the `nodata` argument replaces them all. A Zarr v2 array without `_FillValue` uses its storage fill value. In v3 the storage fill supplies absent chunks and can be a valid observation.
* `_Unsigned` reads signed integers as unsigned, or the reverse.
* For continuous time series with `time_agg=None` and `ground_area=False`, use `statistics=["mean", "stddev", "p95"]` to select columns in that order. The grid index, resolution, time and hex identifier remain. Omitting `statistics` keeps the default schema.
  * Choose from `count`, `sum`, `mean`, `min`, `max`, `variance`, `stddev`, `rms`, `coverage`, `median`, `iqr` and percentiles such as `p90` and `p99.5`. Each name may appear once.
  * Weighted overlay counts valid pixel fractions. Variance uses the same sample correction as standard deviation. RMS is the square root of the weighted mean of squared values. Derived statistics use unrounded values.
  * `coverage` is the fraction of overlapping pixel area with valid data. It requires weighted `transfer="overlay"` without mass preservation. A cell containing only NoData has zero coverage when emitted.
  * `rollup=True` overlays only the finest requested resolution and merges its cells into the coarser ones. It needs `grid="healpix"` or `"s2"`, weighted overlay, no cell filters, and `statistics` chosen from `count`, `sum`, `mean`, `min`, `max`, `rms` and `coverage`; the others cannot be merged exactly or need sketches. On 48 hourly ERA5 steps, HEALPix levels 0-7 take 1.7 s instead of 2.8 s, about as long as level 7 alone. Coarse cells take the outline of their finest descendants, and levels over 500 km across are area-weighted instead of taking whole pixels by center, so values differ slightly from a scan without it: for 2 m temperature by up to 0.04 K at levels 5-6 and 0.45 K at level 4. Against an exact reference the mean error is about the same at levels 5-6 and lower at level 4 (0.029 K against 0.036 K).
  * `rollup="equal_area"` (HEALPix only) weighs the finest cells equally, each by its fraction of valid data, instead of by the pixels they hold (`rollup=True`, or `"pixels"`). Use it for coarse means of global longitude-latitude grids: their pixels shrink towards the poles, so counting pixels pulls a cell's mean poleward. On ERA5 2 m temperature it lowers the mean error from 0.0084 K to 0.0003 K at level 5 and from 0.029 K to 0.0002 K at level 4, and at level 0 the two differ by 5.8 K on average. It offers `mean`, `min`, `max`, `rms` and `coverage`; `count` and `sum` stay pixel totals, so they are refused. It scans one time step at a time.
  * Percentiles and IQR use streaming sketches. Coverage and sketch requests process one time step at a time and can reuse decoded chunks.
* **Time axis (`time_agg`, `traversal`):**
  * `time_agg=None` emits a long `({grid}_index, resolution, time, ...)` table (`time` converted to UTC `timestamp("us", tz="UTC")` when CF units specify a Gregorian datum). Signed timezone offsets are applied. In the `standard` calendar, the default, unit dates before 1582-10-15 are Julian; `proleptic_gregorian` has no such change. Other calendars retain numeric coordinates, using Float64 for fractional steps.
  * `time_agg="mean" | "min" | "max" | "sum"` folds each cell's step value across time steps into `({grid}_index, resolution, value, time_count, {grid}_hex)`; `time_agg="pool"` merges per-step accumulators into the standard continuous schema. Pooling is unavailable with `ground_area=True`. Multi-pass folds and pooling consume all selected steps before returning the first batch and can spill sorted runs to temporary storage.
  * `traversal="auto"` picks `"space_major"` when `time_steps > 1` and `chunk_t > 1`, and `"time_major"` (one spatial pass per step) otherwise. Space-major scans runs of consecutive steps as the bands of one pass, so each chunk is decoded once; a run may span time chunks, up to what the decoded-chunk cache holds, and rows then come cell by cell, each cell's steps together. Either way an overlay scan of several steps computes each cell's overlaps with the pixels once and reuses them for every step (up to 1 GiB of overlaps; blocks past that are clipped per step). On hourly 0.25-degree ERA5 this makes overlay 1.6-2.5x faster per step on HEALPix levels 5-7, about 2x on S2 levels 7-8 and 5-12x on H3 resolutions 3-4 than clipping every step, for 20-110 MB more memory. Time-major overlay and interpolation scans run the steps after the first in parallel, one per worker, in the same row order, while their rows and decoded chunks stay within an estimated 512 MB. Ground-area and interpolation scans report `"time_major"` and can reuse decoded chunks across steps.
  * `stream=True` returns a `ZarrCellsReader` implementing `__iter__` and `__arrow_c_stream__`, with `.chunks_read`, `.time_steps`, `.traversal`, and `.transfer`.

### `write_zarr_pyramid`

Regrids variables of a Zarr cube to HEALPix and writes them as a Zarr pyramid (one [Zarr](../README.md#climate-cubes-to-zarr-pyramids) store per level), the layout of DKRZ's WaterPark and grid_doctor. No Python `zarr` or `xarray` is needed to write it.

```python
levels = dggs_stream.write_zarr_pyramid(
    "era5.zarr", "era5_healpix", 7, variables=["2m_temperature", "total_precipitation"])
xarray.open_zarr(levels[7])["2m_temperature"]  # (time, cell)
```

* `output` is a local directory with one Zarr v2 store per level from `min_level` to `max_level` (12 at most): `level_0.zarr`, `level_1.zarr` and so on. The function returns their paths by level. To put a pyramid on S3, copy the finished directory.
* Each store holds `time`, `cell`, `latitude`, `longitude`, `crs` (CF grid mapping `healpix`) and one array over `(time, cell)` per variable. `cell` is every nested index of the level in order, so a cell's index is its position. The `healpix_index` of cell tables is another number for the same cell: `healpix_index = cell + 4 * 4**level`. Cells without data are NaN, and chunks without any data are not stored. For xdggs, use `xdggs.decode(ds, name="cell")`.
* `variables` must share one time axis. `None` takes the store's only data variable. A variable without a time dimension is refused.
* `statistics` are those of `scan_zarr`. The mean keeps the variable's name; the others are added to it, such as `2m_temperature_max`. Units, names and other attributes are copied from the source where they still hold.
* `rollup` is that of `scan_zarr`, but `"equal_area"` by default: the finest level is overlaid and the coarser ones are area means of it. Use `rollup=False` for statistics that do not merge, such as `stddev`.
* `chunks=(time steps, cells)` applies to every level. By default a chunk holds up to 2 million values, with more time steps on coarser levels (85 steps by 16,384 cells at level 7, for a long series). The writer keeps one time chunk per level and statistic in memory, by default up to 16 million values (64 MB as `float32`) each, or a single step where that is larger.
* The output appears under its name only once complete, and an existing one is never overwritten. An error or Ctrl-C removes what was written; a killed process leaves a `.dggs-stream-pyramid-*` directory beside the output.
* `resume=True` makes a long run restartable. It builds the pyramid in `<output>.partial`, saves its progress there every minute, and also after an error or Ctrl-C. Repeat the same call to continue: a killed process redoes at most about the last minute, and the result is the same as that of an uninterrupted run.
  * Another source or other options, time steps or version of dggs_stream are refused, as is a directory another process is writing. Delete `<output>.partial` to start again. Changes to values already read from the source are not noticed.
  * Once the pyramid is complete, repeating the call fails because `output` exists. A finished pyramid cannot be extended with more time steps, so write a growing series as pyramids of, say, one year each with `time_slice`.
* `progress(done, total)` is called as time steps are written, counted over all variables.

---

## Errors at a glance

| Exception | Raised by | Cause |
| :--- | :--- | :--- |
| `RuntimeError` | `read_raster`, `RasterArrowStream` methods, exporters | Invalid option, missing file, unreadable raster, missing or unsupported CRS (`No CRS detected`, `Unsupported EPSG code`), write failure |
| `polars.exceptions.ComputeError` | `LazyFrame.collect()` / `sink_*` on a `scan_raster` frame | The same `RuntimeError`, raised inside the Polars IO source |
| `ValueError` | `h3_polygon_to_cells` | Unknown containment mode, or too many cells |
| `RuntimeWarning` | `raster_to_parquet`, `raster_to_pmtiles` | Valid pixels dropped by failed coordinate transforms |
| `RuntimeError: Could not locate libdggs_stream_python shared library` | First call of any function | Native library not found; see [Install](engines/python-polars.md#install) |

---

<!-- page-nav: written by scripts/docs_nav.py; edit the page list there -->

[← SQL API Reference](sql-api-reference.md) · [Back to README](../README.md) · [Engines Overview →](engines/README.md)
