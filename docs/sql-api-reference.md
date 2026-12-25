# SQL API Reference (DuckDB)

[← Back to README](../README.md) · [Polars API Reference →](polars-api-reference.md)

> **Start here**
>
> - One function for every grid and both kinds of raster: [`raster_to_cells`](#any-grid-either-kind-raster_to_cellsfile_path-).
> - Every scan option: [Named Parameters](#named-parameters), and what each statistic means: [Aggregation Statistics](#aggregation-statistics-mathematical-definitions--geospatial-use-cases).
> - Land cover and other classes: [Categorical Rasters](#categorical-rasters-h3_raster_categorical_aggregatefile_path-).
> - Write files: [Parquet](#direct-parquet-export-h3_raster_to_parquetfile_path-output_parquet-) and [PMTiles](#pmtiles-v3-export-h3_raster_to_pmtilesfile_path-output_pmtiles-).
> - Cell IDs, parents and points: [Scalar Helper Functions](#scalar-helper-functions).

This document is the complete **SQL** reference for the `dggs_stream` DuckDB extension ([DuckDB deep dive](engines/duckdb.md)), including table functions for continuous and categorical raster aggregation, direct Parquet and PMTiles v3 vector export, and scalar utility functions. For the Python package (Polars `LazyFrame`s, Arrow streams and Python helpers) see the [Polars API Reference](polars-api-reference.md).

The other engines accept a subset of these parameters; see their deep dives under [Engines](engines/README.md). Statistic definitions and output column meanings apply to every engine.

Sections marked **DuckDB 2.0 build** need the extension built against the v1.5.6 C API, which ships under `v2.0.0/<platform>/` and loads on DuckDB 2.0 and later (see [extension builds](engines/duckdb.md#extension-builds)). The v1.2.0 build used by DuckDB 1.2–1.5 doesn't have them.

## Any grid, either kind: `raster_to_cells(file_path, ...)`

```sql
SELECT * FROM raster_to_cells('dem.tif', resolution := 12, grid := 's2');
SELECT * FROM raster_to_cells('landcover.tif', resolution := 8, kind := 'categorical');
SELECT * FROM raster_to_cells('unknown.tif', resolution := 8, kind := 'auto');
```

One table function for every grid and both kinds of raster, with the same name and options
as Python's `raster_to_cells` / `read_raster` (`dggs_stream.raster_to_cells("dem.tif", 12,
grid="s2")`). It takes every named parameter of
[`h3_raster_continuous_aggregate`](#continuous-rasters-h3_raster_continuous_aggregatefile_path-)
and [`h3_raster_categorical_aggregate`](#categorical-rasters-h3_raster_categorical_aggregatefile_path-),
plus `kind`, and returns the same rows as the grid- and kind-specific function it stands
for. Those functions stay as shorthands with the grid and kind preset.

| Parameter | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `kind` | `VARCHAR` | `'continuous'` | What the pixel values hold. `'continuous'`: measurements, aggregated to `mean`, `stddev`, `count`, `min`, `max`, `sum` ([continuous schema](#output-schema)). `'categorical'`: class codes, aggregated to the majority class, class fractions and diversity ([categorical schemas](#wide-format-output-schema-format--wide-default)). `'auto'`: decided from the raster header when the query is bound: float values or a GDAL `SCALE`/`OFFSET` on the band are continuous, a color palette (TIFF palette photometric) is categorical, and any other integer raster is an error asking for one of the two. Case-insensitive. |
| `grid` | `VARCHAR` | `'h3'` | `'h3'`, `'a5'`, `'s2'` or `'healpix'`. |

An option that only the other kind reads is an error rather than ignored, e.g. `remap applies
only to kind = 'categorical', but this scan is kind = 'continuous'`. Continuous-only:
`bands`, `formula` and its `*_band`s, `min_mean`, `max_mean`, `quantiles` / `percentiles`.
Categorical-only: `format`, `remap`, `min_majority_fraction`, `histogram`,
`histogram_weight`, `histogram_normalize`.

The resolution is a named parameter (`resolution := 8` or `resolutions := '7,8'`); DuckDB
table functions registered through its C API cannot take an optional positional one.

## Continuous Rasters: `h3_raster_continuous_aggregate(file_path, ...)`
*(Alias: `h3_raster_continuous`)*

### Positional Parameters
| Parameter | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `file_path` | `VARCHAR` | **Yes** | — | Path to the GeoTIFF / Cloud-Optimized GeoTIFF file. |

### Named Parameters
| Parameter | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `resolution` | `BIGINT` | `8` | Target H3 grid resolution level (0 to 15). |
| `resolutions` | `VARCHAR` | `None` | Comma/space-delimited multiple H3 resolutions (e.g. `'7,8'`), or a list such as `[7, 8]`, in a single pass. |
| `min_resolution` | `BIGINT` | `None` | Minimum H3 resolution for multi-resolution pyramid range. Requires `max_resolution`. |
| `max_resolution` | `BIGINT` | `None` | Maximum H3 resolution for multi-resolution pyramid range. |
| `band` | `BIGINT` | `1` | 1-indexed band to extract and aggregate. |
| `source_crs` | `VARCHAR` | `None` (auto) | Raster Coordinate Reference System (e.g. `'EPSG:4326'`, `'EPSG:3857'`, `'EPSG:32633'`). Required if raster lacks embedded CRS metadata; otherwise acts as override. Alias: `crs`. |
| `nodata` | `DOUBLE` | `None` (auto) | Custom NoData sentinel value to exclude from aggregations. |
| `scale_offset` | `BOOLEAN` | `true` | Convert stored values to physical values with each band's GDAL `SCALE`/`OFFSET` before statistics and spectral indices. `false` aggregates raw stored values. See [Band calibration and validity](#band-calibration-and-validity). |
| `chunk_size` | `BIGINT` | `None` | Deprecated: accepted so existing queries still run, and ignored. The scan sizes its own read windows. |
| `sampling` | `VARCHAR` | `'center'` | Quadrature sampling preset (`'center'`, `'rgss'`, `'hex'`, `'gaussian'`, `'5point'`, `'8rooks'`, `'9point'`, `'16point'`). Applies sub-pixel for `'assign_centers'` and sub-cell for `'interpolate'`; rejected by `'overlay'`. Unknown names are rejected. See [Super-Sampling](super-sampling.md). |
| `min_lon`, `min_lat`, `max_lon`, `max_lat` | `DOUBLE` | `None` | Region of Interest (ROI) bounding box coordinates for chunk pruning. All four or none. |
| `bbox` | `VARCHAR` | `None` | Bounding box as a single string, `'min_lon,min_lat,max_lon,max_lat'`, or a list of the four numbers (alternative to individual coordinate parameters). |
| `h3_cell` | `BIGINT` | `None` | Single H3 cell index for predicate pushdown (only process chunks intersecting this cell). |
| `h3_hex` | `VARCHAR` | `None` | Single H3 hex string for predicate pushdown (alternative to `h3_cell`). |
| `compact` | `VARCHAR` | `false` | `true`: compact output format (omits `h3_hex` VARCHAR) and merge complete sets of seven H3 children into a parent. `'identical'`: the same, but only for groups whose children all hold one identical value (every sample of every child; a single shared class for categorical scans), so no child's value is lost; other groups stay as children. Works with every `transfer` mode. Cannot be combined with adjacent requested resolutions, which would duplicate parent cells. |
| `overlap_rule` | `VARCHAR` | `'cutline'` | Mosaic tile overlap resolution: `'cutline'` (among tiles whose footprint contains the point, the one with the nearest center pixel by great-circle distance), `'first'` (first tile in input order whose footprint contains the point; its nodata is not filled from later tiles), `'average'` (accumulate every observation, so denser or finer overlapping grids carry more weight). |
| `workers` / `threads` | `BIGINT` | ambient | Aggregation (kernel) threads. When set, the query runs kernel windows on a dedicated pool of this size, shared by concurrent queries that request the same size. When unset, windows use the caller's Rayon pool, capped at 8 per wave. Ground-area overlay clips each window's cells on the same pool. |
| `decode_workers` | `BIGINT` | `4` | Chunk decompression threads. |
| `fetch_workers` | `BIGINT` | `8` | Concurrent HTTP range requests for remote tiles. |
| `decode_budget_mb` | `BIGINT` | `256` | Memory for decoded chunks held at once (decoding, queued, being aggregated, idle for reuse), in MiB. Decoding waits for room; a single chunk larger than the budget is decoded only when no other is held. |
| `aggregation_budget_mb` | `BIGINT` | `64` | Center-assignment aggregation budget in MiB; partial cell states spill to disk beyond it. Requires center assignment, including when `'auto'` selects the mode. Same option as Python's `aggregation_budget_mb`. |
| `compaction_budget_mb` | `BIGINT` | `None` | Opt-in limit on pending `compact` sibling groups, in MiB. Past it, the groups nearest completion are emitted as individual children. Samples and totals are unchanged, but which groups compact can vary between runs. Unset keeps compaction deterministic and its memory unbounded. |
| `compaction_tolerance` | `DOUBLE` | `0` | With `compact := 'identical'`: how far apart, in the raster's units, a group's values may be and still compact. A group compacts when all its values (every sample of every child, per band) lie within this distance of each other, so each child's `mean`, `min` and `max` are within it of the parent's. `0` asks for one identical value. Refused without `compact := 'identical'`. |
| `strict_transforms` | `BOOLEAN` | `false` | Fail the query when a valid sample point cannot be transformed to WGS84 (wrong or out-of-domain CRS) instead of skipping it. See [transform-failure diagnostics](engines/core.md#transform-failure-diagnostics). |
| `ground_area` | `BOOLEAN` | false | Continuous scans of one raster with a single band (and optionally an alpha band) in any supported CRS. Returns pixel count, retained square meters, weighted sum and weighted mean, plus area-weighted `quantiles` when asked for (not with `partition`). Supports sub-pixel `sampling` (not `gaussian`), center assignment and weighted `transfer := 'overlay'` with omitted NoData. For overlay, count is the sum of valid pixel fractions and coverage uses square meters. |
| `bands` | `VARCHAR` | omitted | Ordered band numbers (e.g. '3,1') or 'all' for wide continuous statistics on one interleaved or band-separated raster with center assignment or overlay. |
| `formula` | `VARCHAR` | `None` | Spectral index formula: `'ndvi'`, `'ndwi'`, `'nbr'`, `'evi'`. Requires multi-band raster. |
| `nir_band`, `red_band`, `green_band`, `blue_band`, `swir_band` | `BIGINT` | `auto` | 1-indexed band assignments for spectral index formulas. |
| `min_count` | `DOUBLE` | `None` | Minimum weighted pixel count threshold — cells below this are excluded from output. |
| `min_mean` | `DOUBLE` | `None` | Minimum mean value filter — cells with mean below this are excluded. |
| `max_mean` | `DOUBLE` | `None` | Maximum mean value filter — cells with mean above this are excluded. |
| `geom` | `BOOLEAN` | `false` | Emit a `geometry` column of the cell geometries (enables DuckDB Spatial interop); see [cell geometry](#cell-geometry). |
| `quantiles` | `VARCHAR` | `None` | Streaming quantile targets: percentiles such as `'p50,p90,p99.5'` or `'0.05'`, aliases `median`/`q1`/`q2`/`q3`/`iqr`, or presets `'default'`, `'box'` (p25, p50, p75, iqr), `'tails'`, `'deciles'`. Percentiles must be finite and strictly between 0 and 100 (decimals between 0 and 1). Adds one nullable column per target; per-cell sketches are only built when the query selects or filters on one of these columns. |
| `percentiles` | `VARCHAR` | `None` | Alias for `quantiles`. |
| `grid` | `VARCHAR` | `'h3'` | Grid to index onto: `'h3'`, `'a5'`, `'s2'` or `'healpix'`. The `a5_`, `s2_` and `healpix_` table functions default to their own grid. The cell columns are then `{grid}_index` / `{grid}_hex`, and `resolution(s)` follow that grid's range (A5 and S2 0–30, HEALPix 0–29). See [Grids](grids.md). |
| `resolutions := 'auto'` | `VARCHAR` | — | `'auto'`, `'auto-finer'`, `'auto-coarser'`, `'auto+N'` or `'auto-N'`: the resolution whose mean cell area best matches the raster's ground pixel area; `auto+N` the N-th with cells smaller than a pixel, `auto-N` the N-th with cells at least pixel-sized. |
| `nodata_policy` | `VARCHAR` | `'omit'` | `'emit'` returns every cell a pixel falls in; cells without a valid sample have `count` 0 and NULL statistics. Refused with `min_count` or `compact`. |
| `emit_nodata_value` | `DOUBLE` | `None` | Under `'emit'`, the value of those statistics instead of NULL. |
| `decimals` | `BIGINT` | `None` | Round floating-point statistics to 0–15 decimals (counts and class codes are left alone). |
| `transfer` | `VARCHAR` | `'auto'` | How pixels map onto cells: `'auto'` (picks from the cell-to-pixel area ratio and options), `'assign_centers'`, `'interpolate'` (value interpolated at each cell center, for cells finer than the pixels) or `'overlay'` (pixels weighted by the fraction each cell overlaps). See [Transfer Modes](transfer-modes.md). |
| `interpolation` | `VARCHAR` | `'bilinear'` | With `transfer := 'interpolate'`: `'nearest'`, `'bilinear'`, `'bicubic'` or `'lanczos'`. |
| `overlay_weighted` | `BOOLEAN` | `true` | With `transfer := 'overlay'`: `false` counts every touched pixel once. |
| `mass_preserve` | `BOOLEAN` | `false` | With `transfer := 'overlay'`: normalize each pixel's weights so `sum` adds up to the raster's total. |
| `valid_coverage_threshold` | `DOUBLE` | unset | Minimum valid fraction (0–1) of selected raster overlap. Applies to overlay. Mass-preserving scans retain all contributions. |
| `profile` | `BOOLEAN` | `false` | Print a runtime profile of the scan on stderr ([Scan Options](scan-options.md#runtime-profile)). |

A resolution, spatial filter, `band`, `formula` or `format` that is malformed or out of range is
an error, here and in the categorical scan and the Parquet and PMTiles exports, as is a bounding
box or resolution range given only in part. A `NULL` argument counts as not passed. If several resolution parameters are
given, `resolutions` wins over the range and the range over `resolution`; the box coordinates win
over `bbox`, and both over a cell.

On the DuckDB 2.0 build, `workers`, `fetch_workers` and `decode_budget_mb` can also come from [session options](#session-options-duckdb-20-build); an argument passed here takes precedence.

![Three panels explaining H3 hierarchical compaction. Left: when all 7 children of a parent H3 cell are present, compact := true merges them into 1 parent row (up to 7× fewer rows in uniform interiors, omitting h3_hex). Middle: when a coastline, NoData, or bbox edge leaves fewer than 7 children (5 of 7), the group stays emitted as individual children without fabricating coverage. Right: when compaction_budget_mb is set and pending sibling groups hit the cap, the groups nearest completion flush early as individual children with zero samples dropped or duplicated.](../assets/h3_compaction.svg)

### Output Schema
| Column Name | Logical Type | Description |
| :--- | :--- | :--- |
| `h3_index` | `UBIGINT` | Native 64-bit unsigned integer H3 cell index (fast for joins). |
| `h3_hex` | `VARCHAR` | 15/16-character lowercase hexadecimal representation (e.g. `'8828308281fffff'`). |
| `mean` | `DOUBLE` | Weighted arithmetic mean of pixel values in the cell. |
| `stddev` | `DOUBLE` | Single-pass Welford reliability-weighted sample standard deviation of pixel values (see [definitions](#aggregation-statistics-mathematical-definitions--geospatial-use-cases)). |
| `count` | `DOUBLE` | Weighted count of pixels contributing to the cell. |
| `min` | `DOUBLE` | Minimum pixel value observed within the cell. |
| `max` | `DOUBLE` | Maximum pixel value observed within the cell. |
| `sum` | `DOUBLE` | Sum of all weighted pixel values in the cell. |
| `resolution` | `UTINYINT` | H3 resolution level (0 to 15) of the cell. |
| `wkb` | `BLOB` | OGC 2D Well-Known Binary (WKB) cell geometry; see [cell geometry](#cell-geometry). |
| `geom` | `GEOMETRY` | Native DuckDB Spatial Polygon geometry (emitted when `geom := true`). |

---

## Aggregation Statistics: Mathematical Definitions & Geospatial Use Cases

| Statistic | Mathematical Formula | Geospatial Analytics Use Case | Why & When to Use |
| :--- | :--- | :--- | :--- |
| **`mean`** | sum(w_i * x_i) / sum(w_i) | **Continuous Surfaces**: Average elevation, mean surface temperature, average NDVI / vegetation health. | Primary metric for summarizing continuous physical phenomena across a geographic area. |
| **`stddev`** | sqrt(M2 / (W - sum(w_i²) / W)), W = sum(w_i), M2 = sum(w_i (x_i - mean)²) | **Spatial Heterogeneity & Terrain Ruggedness**: Terrain roughness (TRI), micro-climate variability, canopy height variation. | Quantifies internal cell diversity. High `stddev` in a DEM indicates steep terrain; low `stddev` indicates flat plains. With unit pixel weights this is the usual sample standard deviation, sqrt(M2 / (n - 1)); with fractional super-sampling weights it treats each pixel as one observation weighted by its share in the cell, and does not change if all weights are rescaled. `0.0` for a single pixel. |
| **`count`** | sum(w_i) | **Coverage Completeness & QC**: Area weighting verification, boundary completeness, filtering out clipped edge cells. | In single-point sampling, returns integer count of pixels in cell. In super-sampling, returns fractional area coverage. |
| **`min`** | min(x_i) | **Extreme Lows**: Valley floor elevation, minimum winter temperature, lowest water table level. | Use to detect extremes that a mean hides, such as a single deep sink or a localized cold pocket. |
| **`max`** | max(x_i) | **Extreme Peaks**: Mountain ridge summits, peak heatwave index, maximum building height. | Use to detect isolated peaks that a mean smooths away, such as a lone tower or a hot spot. |
| **`sum`** | sum(w_i * x_i) | **Cumulative Physical Quantities**: Total precipitation volume, solar radiation flux, biomass carbon stock. | Used whenever raster pixel values represent density or rate per unit area that integrates across the hexagon. |

### Cell geometry

Every engine writes H3 cells (`wkb`, `geom`, `h3_to_wkb`, GeoParquet `geometry`) as OGC
2D WKB in WGS84 longitude/latitude, valid for planar GIS tools:

- Ordinary cells are a `Polygon` of H3's 5–10 vertices plus the closing point (125 bytes
  for a hexagon, 109 for a pentagon, up to 189 at odd resolutions), counter-clockwise.
- A cell crossing the antimeridian is a `MultiPolygon` of its eastern and western parts,
  cut at ±180°. Longitudes always stay within [-180, 180].
- The two cells containing a pole are polar-cap `Polygon`s: the cell ring unrolled from
  -180° to 180° and closed along both meridians and ±90°.
- Edges are straight lines in longitude/latitude, approximating H3's great-circle edges;
  GeoParquet metadata declares `"edges": "planar"` and `geometry_types`
  `["Polygon", "MultiPolygon"]`. Its `bbox` is the extent of the cell geometries actually
  written (wider than the raster, since cells extend past its edges); it spans -180 to 180
  when a written cell crosses the antimeridian.

PMTiles vector tiles use the same rules in Web Mercator tile coordinates: every exterior ring
has positive area as MVT 2.1 requires, a cell crossing the antimeridian is drawn on the
tile's side of the seam (and on both sides in the z0 world tile), and the two pole cells are
polar caps closed along the map's top or bottom edge. Cells lying wholly beyond Web
Mercator's ±85.05° limit flatten onto that edge.

### Single-pass multi-band output

![Left: multi-band overlay (bands := 'all') clips each cell–pixel intersection once with Edge-DDA (shared weight w = 0.62) and fans that weight out across Red, Green (independent NoData skip), and NIR accumulators in a single pass. Right: spectral index fusion (formula := 'ndvi') calibrates Red and NIR bands (scale and offset) and computes NDVI in CPU registers directly into cell accumulators without writing an intermediate GeoTIFF.](../assets/multiband_and_spectral.svg)

```sql
SELECT h3_index, band_3_mean, band_1_count
FROM h3_raster_continuous_aggregate('imagery.tif', resolution := 8, bands := '3,1');
```

The grid index, hex ID, resolution and WKB appear once per cell. Each selected band adds mean, stddev, count, min, max, sum and any requested quantiles in selection order. Under the default NoData policy a cell appears when at least one selected band has data. A band with no valid samples has zero count and sum, with NULL mean, extrema and standard deviation. Use SQL predicates on the prefixed columns to filter individual bands.

### Band calibration and validity

Every engine reads these from the GeoTIFF and applies them the same way:

- **Scale/offset.** GDAL stores per-band `SCALE` and `OFFSET` in the `GDAL_METADATA` tag
  (42112). Continuous statistics (`mean`, `min`, `max`, `stddev`, `sum`, quantiles) and
  spectral indices use the physical value `stored * scale + offset`, computed per band and,
  in a mosaic, per file. A negative scale swaps `min` and `max`. A scale that is zero or not
  finite, an offset that is not finite, or an item for a band the file does not have is an
  error when the file is opened. Non-numeric scale/offset values are also rejected.
  DuckDB's `scale_offset := false`, the CLI's `--raw-values`, and DataFusion's
  `with_scale_offset(false)` aggregate stored values instead, but do not bypass metadata
  validation: invalid calibration metadata is rejected in all modes, including categorical
  aggregation.
- **NoData.** The `GDAL_NODATA` tag and the `nodata` override are matched against
  *stored* values, before scaling, as GDAL does.
- **Alpha.** A sample declared as associated or unassociated alpha by the TIFF
  `ExtraSamples` tag makes every pixel whose alpha is `0` transparent: it contributes to no
  statistic, continuous or categorical. Extra samples declared as unspecified (for
  example a fourth NIR band) are ordinary data.
- **Not read.** Internal or external mask bands (`.msk`, `NewSubfileType` mask IFDs) and
  per-band NoData values other than the single `GDAL_NODATA` sentinel are not read yet.
- **Categorical classes** are never scaled.

---

## Categorical Rasters: `h3_raster_categorical_aggregate(file_path, ...)`
*(Alias: `h3_raster_categorical`)*

### Named Parameters
| Parameter | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `resolution` | `BIGINT` | `8` | Target H3 grid resolution level (0 to 15). |
| `resolutions` | `VARCHAR` | `None` | Comma/space-delimited multiple H3 resolutions (e.g. `'7,8'`), or a list such as `[7, 8]`, in a single pass. |
| `min_resolution` | `BIGINT` | `None` | Minimum H3 resolution for multi-resolution pyramid range. Requires `max_resolution`. |
| `max_resolution` | `BIGINT` | `None` | Maximum H3 resolution for multi-resolution pyramid range. |
| `format` | `VARCHAR` | `'wide'` | Output layout: `'wide'` (majority + histogram) or `'long'` (normalized rows). |
| `band` | `BIGINT` | `1` | 1-indexed band to extract and aggregate. |
| `source_crs` | `VARCHAR` | `None` (auto) | Raster Coordinate Reference System (e.g. `'EPSG:4326'`, `'EPSG:3857'`). Required if raster lacks embedded CRS metadata; otherwise acts as override. Alias: `crs`. |
| `nodata` | `DOUBLE` | `None` (auto) | Custom NoData sentinel value. |
| `scale_offset` | `BOOLEAN` | `true` | Accepted for symmetry and ignored: class codes are never scaled. |
| `chunk_size` | `BIGINT` | `None` | Deprecated: accepted so existing queries still run, and ignored. The scan sizes its own read windows. |
| `sampling` | `VARCHAR` | `'center'` | Quadrature sampling preset (`'center'`, `'rgss'`, `'hex'`, `'gaussian'`, `'5point'`, `'8rooks'`, `'9point'`, `'16point'`). Sub-pixel for `'assign_centers'`, sub-cell for `'interpolate'`; rejected by `'overlay'`. See [Super-Sampling](super-sampling.md). |
| `min_lon`, `min_lat`, `max_lon`, `max_lat` | `DOUBLE` | `None` | Bounding box coordinates for spatial Region of Interest (ROI) chunk pruning. All four or none. |
| `bbox` | `VARCHAR` | `None` | Bounding box as a single string, `'min_lon,min_lat,max_lon,max_lat'`, or a list of the four numbers. |
| `h3_cell` | `BIGINT` | `None` | Single H3 cell index for predicate pushdown. |
| `h3_hex` | `VARCHAR` | `None` | Single H3 hex string for predicate pushdown. |
| `compact` | `VARCHAR` | `false` | `true`: compact output format (omits `h3_hex` VARCHAR) and merge complete sets of seven H3 children into a parent. `'identical'`: only groups whose children all hold the same single class. Cannot be combined with adjacent requested resolutions. |
| `overlap_rule` | `VARCHAR` | `'cutline'` | Mosaic tile overlap resolution: `'cutline'`, `'first'`, `'average'` (see above). |
| `workers` / `threads` | `BIGINT` | ambient | Aggregation (kernel) threads. When set, the query runs kernel windows on a dedicated pool of this size, shared by concurrent queries that request the same size. When unset, windows use the caller's Rayon pool, capped at 8 per wave. |
| `decode_workers` | `BIGINT` | `4` | Chunk decompression threads. |
| `fetch_workers` | `BIGINT` | `8` | Concurrent HTTP range requests for remote tiles. |
| `decode_budget_mb` | `BIGINT` | `256` | Memory for decoded chunks held at once (decoding, queued, being aggregated, idle for reuse), in MiB. Decoding waits for room; a single chunk larger than the budget is decoded only when no other is held. |
| `aggregation_budget_mb` | `BIGINT` | `64` | Center-assignment aggregation budget in MiB; partial cell states spill to disk beyond it. Requires center assignment, including when `'auto'` selects the mode. Same option as Python's `aggregation_budget_mb`. |
| `compaction_budget_mb` | `BIGINT` | `None` | Opt-in limit on pending `compact` sibling groups, in MiB. Past it, the groups nearest completion are emitted as individual children. Samples and totals are unchanged, but which groups compact can vary between runs. Unset keeps compaction deterministic and its memory unbounded. |
| `strict_transforms` | `BOOLEAN` | `false` | Fail the query when a valid sample point cannot be transformed to WGS84 (wrong or out-of-domain CRS) instead of skipping it. See [transform-failure diagnostics](engines/core.md#transform-failure-diagnostics). |
| `min_count` | `DOUBLE` | `None` | Minimum weighted pixel count threshold for output. |
| `min_majority_fraction` | `DOUBLE` | `None` | Minimum majority class fraction — cells below this threshold are excluded. |
| `remap` | `VARCHAR` | `None` | Category remapping rules: exact (`'10=Forest,20=Urban'`), range (`'20-29=Urban'`), wildcard (`'*=Other'`). |
| `ground_area` | `BOOLEAN` | false | Wide-format scans of one raster with a single band (and optionally an alpha band) in any supported CRS, weighted by ground area: returns `pixel_count`, `retained_area_m2`, `majority_class`, `majority_area_m2`, `majority_fraction` (share of retained area), `unique_classes` and `class_areas_m2` (JSON of each class's m²). Center assignment or weighted `transfer := 'overlay'`; no histogram. `min_count` counts pixels and `min_majority_fraction` applies to the area share. Partitions merge with `h3_merge_categorical_ground_area_partials`. |
| `geom` | `BOOLEAN` | `false` | Emit a `geometry` column with OGC WKB 2D Polygon hexagons. |
| `grid` | `VARCHAR` | `'h3'` | Grid to index onto: `'h3'`, `'a5'`, `'s2'` or `'healpix'`. The `a5_`, `s2_` and `healpix_` table functions default to their own grid. The cell columns are then `{grid}_index` / `{grid}_hex`, and `resolution(s)` follow that grid's range (A5 and S2 0–30, HEALPix 0–29). See [Grids](grids.md). |
| `resolutions := 'auto'` | `VARCHAR` | — | `'auto'`, `'auto-finer'`, `'auto-coarser'`, `'auto+N'` or `'auto-N'`: the resolution whose mean cell area best matches the raster's ground pixel area; `auto+N` the N-th with cells smaller than a pixel, `auto-N` the N-th with cells at least pixel-sized. |
| `nodata_policy` | `VARCHAR` | `'omit'` | `'emit'` returns every cell a pixel falls in; cells without a valid sample have `count` 0 and NULL statistics. Refused with `min_count` or `compact`; the long format does not return the empty cells. |
| `emit_nodata_value` | `DOUBLE` | `None` | Under `'emit'`, the value of those statistics (and class) instead of NULL. |
| `decimals` | `BIGINT` | `None` | Round floating-point statistics to 0–15 decimals (counts and class codes are left alone). |
| `transfer` | `VARCHAR` | `'auto'` | How pixels map onto cells: `'auto'` (picks from the cell-to-pixel area ratio and options), `'assign_centers'`, `'interpolate'` (value interpolated at each cell center, for cells finer than the pixels) or `'overlay'` (pixels weighted by the fraction each cell overlaps). See [Transfer Modes](transfer-modes.md). |
| `interpolation` | `VARCHAR` | `'bilinear'` | With `transfer := 'interpolate'`: `'nearest'`, `'bilinear'`, `'bicubic'` or `'lanczos'`. |
| `overlay_weighted` | `BOOLEAN` | `true` | With `transfer := 'overlay'`: `false` counts every touched pixel once. |
| `mass_preserve` | `BOOLEAN` | `false` | With `transfer := 'overlay'`: normalize each pixel's weights so `sum` adds up to the raster's total. |
| `valid_coverage_threshold` | `DOUBLE` | unset | Minimum valid fraction (0–1) of selected raster overlap. Applies to overlay. Mass-preserving scans retain all contributions. |
| `profile` | `BOOLEAN` | `false` | Print a runtime profile of the scan on stderr ([Scan Options](scan-options.md#runtime-profile)). |
| `histogram` | `VARCHAR` | `None` | Per-cell histogram: `'values'`, `'N:min:max'` (N equal bins) or `'e0,e1,...'` (bin edges). The `histogram` column then holds it as JSON: `{"class": weight}` or `[[lower, upper, weight], ...]`. |
| `histogram_weight` | `VARCHAR` | `'count'` | `'count'` or `'area'` (overlapped area in pixels; runs the weighted `overlay` transfer). |
| `histogram_normalize` | `VARCHAR` | `'none'` | `'none'`, `'fraction'` or `'density'` (bins only). |

On the DuckDB 2.0 build, `workers`, `fetch_workers` and `decode_budget_mb` can also come from [session options](#session-options-duckdb-20-build); an argument passed here takes precedence.

### Wide Format Output Schema (`format := 'wide'`, Default)

![Top: three 16-pixel land-cover hexagons showing homogeneous forest (majority_fraction 1.00, shannon_entropy 0.00), a two-class forest–grassland border (0.69, entropy 0.62), and a fragmented 4-class urban mosaic (0.25, max entropy 1.39). Bottom: how the two-class hexagon maps to 1 row in wide format (including a JSON histogram) versus 2 rows in long format (one row per class in the cell).](../assets/categorical_metrics_layouts.svg)

| Column Name | Logical Type | Description |
| :--- | :--- | :--- |
| `h3_index` | `UBIGINT` | Native 64-bit unsigned integer H3 cell index. |
| `h3_hex` | `VARCHAR` | 15/16-character lowercase hexadecimal representation. |
| `majority_class` | `BIGINT` | Most frequent category ID in the hexagon. |
| `majority_fraction` | `DOUBLE` | Fraction (0.0 to 1.0) of the hexagon occupied by majority class. |
| `majority_count` | `DOUBLE` | Weighted pixel count of the majority category. |
| `unique_classes` | `BIGINT` | Number of distinct categories present in the hexagon (richness). |
| `total_count` | `DOUBLE` | Total non-nodata pixels in the hexagon. |
| `histogram` | `VARCHAR` | JSON map of `{category_id: fraction, ...}`. |
| `resolution` | `UTINYINT` | H3 resolution level (0 to 15) of the cell. |
| `shannon_entropy` | `DOUBLE` | Shannon-Wiener entropy index ($-\sum p_i \ln p_i$), measuring landscape diversity. |
| `entropy` | `DOUBLE` | Alias for `shannon_entropy`. |
| `distinct_classes`| `BIGINT` | Number of distinct categories present in the hexagon (alias for `unique_classes`). |
| `wkb` | `BLOB` | OGC 2D Well-Known Binary (WKB) cell geometry; see [cell geometry](#cell-geometry). |
| `geom` | `GEOMETRY` | Native DuckDB Spatial Polygon geometry (emitted when `geom := true`). |

### Long Format Output Schema (`format := 'long'`)
| Column Name | Logical Type | Description |
| :--- | :--- | :--- |
| `h3_index` | `UBIGINT` | Native 64-bit unsigned integer H3 cell index. |
| `h3_hex` | `VARCHAR` | 15/16-character lowercase hexadecimal representation. |
| `category` | `BIGINT` | Category ID present in this hexagon. |
| `count` | `DOUBLE` | Weighted pixel count for this category. |
| `fraction` | `DOUBLE` | Proportion (0.0 to 1.0) of this category in the hexagon. |
| `total_count` | `DOUBLE` | Total pixels in the hexagon across all categories. |
| `resolution` | `UTINYINT` | H3 resolution level (0 to 15) of the cell. |
| `shannon_entropy` | `DOUBLE` | Shannon-Wiener entropy index of the parent hexagon. |
| `entropy` | `DOUBLE` | Alias for `shannon_entropy`. |
| `distinct_classes`| `BIGINT` | Number of distinct categories in the parent hexagon. |
| `unique_classes`  | `BIGINT` | Alias for `distinct_classes`. |
| `wkb` | `BLOB` | OGC 2D Well-Known Binary (WKB) cell geometry; see [cell geometry](#cell-geometry). |
| `geom` | `GEOMETRY` | Native DuckDB Spatial Polygon geometry (emitted when `geom := true`). |

---

## Direct Parquet Export: `h3_raster_to_parquet(file_path, output_parquet, ...)`

Stream a GeoTIFF directly into a native Parquet file in a single command, with optional OGC GeoParquet 1.1 metadata.

```sql
SELECT * FROM h3_raster_to_parquet(
    'elevation.tif',
    'elevation_h3.parquet',
    resolution := 8,
    sampling := 'rgss',
    geoparquet := true,
    compression := 'zstd'
);
```

### Positional Parameters
| Parameter | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `file_path` | `VARCHAR` | **Yes** | — | Input GeoTIFF / Cloud-Optimized GeoTIFF file path or URL. |
| `output_parquet` | `VARCHAR` | **Yes** | — | Destination path for the output `.parquet` file. |

### Named Parameters
| Parameter | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `resolution` | `BIGINT` | `8` | Target H3 grid resolution level (0 to 15). |
| `sampling` | `VARCHAR` | `'center'` | Sub-pixel super-sampling preset. |
| `bands` | `VARCHAR` | omitted | Select distinct one-based bands in order (for example `'3,1'`) or `'all'` from one raster. Available on the H3, A5, S2 and HEALPix exporters for continuous center or overlay scans. |
| `band` | `BIGINT` | `1` | 1-indexed band to extract and aggregate. |
| `nodata` | `DOUBLE` | `None` (auto) | Custom NoData sentinel value. |
| `scale_offset` | `BOOLEAN` | `true` | Calibrate continuous values with GDAL band `SCALE`/`OFFSET`; ignored for categorical exports. |
| `kind` | `VARCHAR` | `'continuous'` | `'continuous'`, `'categorical'` or `'auto'`, as in [`raster_to_cells`](#any-grid-either-kind-raster_to_cellsfile_path-). |
| `categorical` | `BOOLEAN` | `false` | Older spelling of `kind := 'categorical'`; contradicting `kind` is an error. |
| `compact` | `VARCHAR` | `false` with `bands`, otherwise `true` | `true` or `false` (`'identical'` is refused here). With `bands`, setting this to true omits the grid hex string. |
| `compression` | `VARCHAR` | `'snappy'` | Parquet compression codec: `'snappy'`, `'zstd'`, `'gzip'`, `'lz4'` (raw LZ4 framing), `'brotli'`, `'none'`. |
| `row_group_size` | `BIGINT` | `131072` | Target rows per Parquet row group. With `bands`, wide selections write smaller groups so buffered values stay near 64 MiB. |
| `min_lon`, `min_lat`, `max_lon`, `max_lat` | `DOUBLE` | `None` | Spatial bounding box for chunk pruning. All four or none. |
| `bbox` | `VARCHAR` | `None` | Bounding box as a single string, `'min_lon,min_lat,max_lon,max_lat'`, or a list of the four numbers. |
| `h3_cell` | `BIGINT` | `None` | Single H3 cell predicate pushdown filter. |
| `h3_hex` | `VARCHAR` | `None` | Single H3 hex string predicate pushdown filter. |
| `geoparquet` | `BOOLEAN` | `false` | Emit OGC GeoParquet 1.1 metadata in Parquet FileMetaData with PROJJSON `OGC:CRS84` datum. |
| `geom` | `BOOLEAN` | `false` | Emit a `geometry` column of the cell geometries; see [cell geometry](#cell-geometry). |
| `source_crs` / `crs` | `VARCHAR` | `None` (auto) | CRS override (e.g. `'EPSG:4326'`). Required if raster lacks embedded CRS. |
| `strict_transforms` | `BOOLEAN` | `false` | Stop the export when a valid sample point cannot be transformed to WGS84; `status` then reads `'ERROR: strict_transforms: ...'` and `transform_failures` holds the count so far. |

### Output Schema (1 Summary Row)
| Column Name | Logical Type | Description |
| :--- | :--- | :--- |
| `total_cells` | `BIGINT` | Total grid cells written to the Parquet file. |
| `parquet_size_bytes` | `BIGINT` | File size of the generated `.parquet` file in bytes. |
| `elapsed_ms` | `DOUBLE` | Total end-to-end execution time in milliseconds. |
| `cells_per_sec` | `DOUBLE` | Throughput rate in cells processed per second. |
| `output_path` | `VARCHAR` | Path to the created `.parquet` file. |
| `status` | `VARCHAR` | Execution status (`'SUCCESS'` or error message). |
| `transform_failures` | `BIGINT` | Valid sample points dropped because their coordinate transform failed or fell outside the valid latitude/longitude range (0 when the CRS is right); see [transform-failure diagnostics](engines/core.md#transform-failure-diagnostics). |

---

## PMTiles v3 Export: `h3_raster_to_pmtiles(file_path, output_pmtiles, ...)`

### Positional Parameters
| Parameter | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `file_path` | `VARCHAR` | **Yes** | — | Input GeoTIFF file path. |
| `output_pmtiles` | `VARCHAR` | **Yes** | — | Destination path for the single-file `.pmtiles` archive. |

### Named Parameters
| Parameter | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `resolution` | `BIGINT` | `8` | Target H3 resolution for single-zoom export. |
| `min_resolution` | `BIGINT` | `None` | Minimum H3 resolution for multi-zoom pyramid export. Requires `max_resolution`. |
| `max_resolution` | `BIGINT` | `None` | Maximum H3 resolution for multi-zoom pyramid export. |
| `sampling` | `VARCHAR` | `'center'` | Sub-pixel super-sampling preset (`'center'`, `'rgss'`, `'hex'`, `'gaussian'`, etc.). |
| `band` | `BIGINT` | `1` | 1-indexed band to extract and aggregate. |
| `nodata` | `DOUBLE` | `None` (auto) | Custom NoData sentinel value. |
| `scale_offset` | `BOOLEAN` | `true` | Calibrate continuous values with GDAL band `SCALE`/`OFFSET`; ignored for categorical exports. |
| `kind` | `VARCHAR` | `'continuous'` | `'continuous'`, `'categorical'` or `'auto'`, as in [`raster_to_cells`](#any-grid-either-kind-raster_to_cellsfile_path-). |
| `categorical` | `BOOLEAN` | `false` | Older spelling of `kind := 'categorical'`; contradicting `kind` is an error. |
| `properties` | `VARCHAR` | `None` (all) | Selective property whitelist (e.g. `'mean,count'` or `'majority,entropy'`). Reduces MVT protobuf encoding overhead and shrinks `.pmtiles` archive size by 15–30%. A name that raster tiles never have is an error, and so is a list with none of the properties of this `kind`. |
| `strict_transforms` | `BOOLEAN` | `false` | Stop the export when a valid sample point cannot be transformed to WGS84; `status` then reads `'ERROR: strict_transforms: ...'` and `transform_failures` holds the count so far. |

### Output Schema (1 Summary Row)
| Column Name | Logical Type | Description |
| :--- | :--- | :--- |
| `total_cells` | `BIGINT` | Total grid cells aggregated and packaged across all zoom levels. |
| `pmtiles_size_bytes` | `BIGINT` | Total file size of the generated `.pmtiles` archive in bytes. |
| `min_zoom` | `BIGINT` | Minimum Web Mercator tile zoom level in the archive. |
| `max_zoom` | `BIGINT` | Maximum Web Mercator tile zoom level in the archive. |
| `elapsed_ms` | `DOUBLE` | Total end-to-end execution time in milliseconds. |
| `output_path` | `VARCHAR` | Path to the created `.pmtiles` file. |
| `status` | `VARCHAR` | Execution status (`'SUCCESS'` or error message). |
| `transform_failures` | `BIGINT` | Valid sample points dropped by failed coordinate transforms; see [transform-failure diagnostics](engines/core.md#transform-failure-diagnostics). |

---

## Parquet PMTiles v3 Export: `h3_parquet_to_pmtiles(parquet_path, output_pmtiles, ...)`

Convert any H3-indexed Parquet dataset directly into an optimized PMTiles v3 vector archive from SQL.

```sql
SELECT * FROM h3_parquet_to_pmtiles(
    'census_h3.parquet',
    'census_h3.pmtiles',
    h3_column := 'h3_index'
);
```

### Positional Parameters
| Parameter | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `parquet_path` | `VARCHAR` | **Yes** | — | Input Parquet file path containing H3 indices and properties. |
| `output_pmtiles` | `VARCHAR` | **Yes** | — | Destination path for the single-file `.pmtiles` archive. |

### Named Parameters
| Parameter | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `h3_column` | `VARCHAR` | `None` (auto-detect) | Name of the H3 index column (supports BIGINT/UBIGINT integer or hex VARCHAR; matching is case-insensitive). An explicitly named column that is not found is an error listing available columns. Alias: `h3_col`. |

### Output Schema (1 Summary Row)
Returns the same 8-column summary schema as `h3_raster_to_pmtiles` (`total_cells`, `pmtiles_size_bytes`, `min_zoom`, `max_zoom`, `elapsed_ms`, `output_path`, `status`, `transform_failures`); `transform_failures` is always 0 because Parquet input is already indexed.

A file with no valid cell, or one that cannot be read in full, gives an `ERROR:` status. Nested and binary columns are left out of the tiles and listed in the archive metadata as `omitted_columns`.

---

## COPY to PMTiles: `COPY (query) TO path (FORMAT pmtiles, ...)` (DuckDB 2.0 build)

Writes the rows of any query to a PMTiles v3 vector archive, one hexagon feature per row.

```sql
COPY (
    SELECT h3_index, mean, count FROM h3_stats WHERE count > 10
) TO 'stats.pmtiles' (FORMAT pmtiles, min_zoom 8, max_zoom 13);

-- Remote destinations go through DuckDB's file system (httpfs + CREATE SECRET)
COPY (SELECT cell, population FROM census_cells)
TO 's3://my-bucket/census.pmtiles' (FORMAT pmtiles);
```

### Input columns
| Column | Accepted types | Meaning |
| :--- | :--- | :--- |
| First | `UBIGINT`, `BIGINT` or hex `VARCHAR` | The H3 cell. Rows where it is `NULL` are skipped. Any other value that is not a valid H3 cell (a negative `BIGINT`, unparsable hex, or an invalid index) fails the `COPY`. |
| Every other | `UBIGINT`, `BIGINT`, `UINTEGER`, `INTEGER`, `USMALLINT`, `SMALLINT`, `UTINYINT`, `TINYINT`, `DOUBLE`, `FLOAT`, `BOOLEAN`, `VARCHAR` | A feature property. The stable C API does not expose column names, so the property is named `column_<n>`, where `n` is the column's 1-based position (the first property column is `column_2`). `NULL` values and columns of other types are left out of the feature. |

Every feature also gets `h3_index`, `h3_hex` and `resolution` properties, like the other PMTiles exports. Cells go in the `dggs_cells` layer. Each resolution present fills a band of zooms, so there are no empty zooms between resolutions (see [zoom bands for H3 tables](pmtiles.md#zoom-bands-for-h3-tables)).

### Options
| Option | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `min_zoom` | integer 0–255 | `None` | Drop rows whose cell's tile zoom (`h3_res_to_zoom`) is below this, and write no tile below this zoom. |
| `max_zoom` | integer 0–255 | `None` | Drop rows whose cell's tile zoom (`h3_res_to_zoom`) is above this, and write no tile above this zoom. Must be ≥ `min_zoom`. |
| `memory_budget_mb` | integer 1–1048576 | `256` | Approximate memory for buffered input rows, in MiB. Beyond it, rows are sorted into temporary files and merged at the end, so inputs larger than memory work. The archive bytes do not depend on the budget. |

Option names are case-insensitive. Any other option is rejected with an error naming the supported ones.

### Behavior
- Rows can arrive in any order. The export sorts them by latitude (north first) and writes each tile as soon as no later row can reach it, so peak memory is about `memory_budget_mb` plus the tiles of one latitude band.
- Temporary files go to DuckDB's `temp_directory` (created only when the budget is exceeded, as DuckDB does) and fall back to the system temp directory if it is unset or can't be created.
- The destination is opened through DuckDB's file system when the `COPY` starts and replaced if it exists. The archive streams straight to it, with no local copy first.

---

## Session Options (DuckDB 2.0 build)

The DuckDB 2.0 build registers these options, so a session can `SET` them once instead of passing arguments to every call:

```sql
SET dggs_stream_use_duckdb_fs = true;   -- read rasters through DuckDB's file system
SET dggs_stream_fetch_workers = 16;
SET dggs_stream_decode_budget_mb = 512;
SET dggs_stream_workers = 8;
SELECT current_setting('dggs_stream_fetch_workers');
```

| Option | Type | Default | Environment fallback | Effect |
| :--- | :--- | :--- | :--- | :--- |
| `dggs_stream_use_duckdb_fs` | `BOOLEAN` | `false` | `DGGS_STREAM_USE_DUCKDB_FS` (`1`, `true`, `on`, `yes`) | Open every raster through DuckDB's file system instead of the built-in readers. Remote paths then use the loaded `httpfs` configuration and `CREATE SECRET` credentials, and any scheme DuckDB serves works (`s3://`, `gs://`, `az://`, `abfss://`, `hf://`, `http(s)://`, …). Local files are read through DuckDB too, so they lose the memory-mapped fast path. A `+nadgrids` grid file in a CRS override is read through DuckDB too ([Grid shifts](crs-and-projection.md#grid-shifts)). See [DuckDB file system](engines/duckdb.md#duckdb-file-system--secrets-duckdb-20-build). |
| `dggs_stream_fetch_workers` | `BIGINT` | `0` (unset) | `DGGS_STREAM_FETCH_WORKERS` | Default for the `fetch_workers` argument. |
| `dggs_stream_decode_budget_mb` | `BIGINT` | `0` (unset) | `DGGS_STREAM_DECODE_BUDGET_MB` | Default for the `decode_budget_mb` argument. |
| `dggs_stream_workers` | `BIGINT` | `0` (unset) | `DGGS_STREAM_WORKERS` | Default for the `workers` argument. |

They apply to `h3_raster_continuous_aggregate`, `h3_raster_categorical_aggregate`, `h3_raster_to_parquet` and `h3_raster_to_pmtiles`, and are read when the query is planned. For the worker and budget options the order is: the function's own argument, then a positive session value, then the environment variable, then the built-in default. `dggs_stream_use_duckdb_fs` is on when the session sets it to `true` or the environment variable is set. The environment variables are read only by the DuckDB 2.0 build.

---

## Points: `point_shares` and the point aggregates

Point events (GPS fixes, AIS pings, geolocated requests) aggregate in plain SQL: `point_shares`
lists the cells a point falls in, and the point aggregates compute cell statistics over them.
A query unnests the shares and groups by cell, and by `time_bucket(...)` for windows. These are
the same shares and accumulators as Python's `points_to_cells`, so the results match it (see
the [Polars reference](polars-api-reference.md#points_to_cells)).

```sql
-- Mean speed and ping count per resolution-9 cell and 5-minute window,
-- each ping spread over its accuracy radius
SELECT s.cell AS h3_index,
       time_bucket(INTERVAL 5 MINUTE, ts) AS window_start,
       point_stats(speed, s.fraction) AS st
FROM pings, UNNEST(point_shares(lon, lat, 9, accuracy_m)) AS u(s)
GROUP BY ALL;
```

### `point_shares(lon, lat, resolution [, accuracy [, grid [, model, samples]]])`

Returns `STRUCT(cell UBIGINT, fraction DOUBLE)[]`: one entry of fraction 1 for a point at its
coordinate, or one per cell its accuracy disk reaches, with fractions summing to 1.

| Argument | Type | Description |
| :--- | :--- | :--- |
| `lon`, `lat` | `DOUBLE` | WGS84 degrees |
| `resolution` | `BIGINT` | One resolution of `grid` (H3 0–15, A5 and S2 0–30, HEALPix 0–29) |
| `accuracy` | `DOUBLE` | Accuracy radius in meters. The point is split into `samples` equal samples over the radius. A NULL, non-finite or non-positive radius places the point at its coordinate |
| `grid` | `VARCHAR` | `'h3'` (default), `'a5'`, `'s2'` or `'healpix'` |
| `model` | `VARCHAR` | `'disk'` (default: uniform over the disk) or `'gaussian'` (68% within the radius, as phones report horizontal accuracy) or `'exact'` (uniform over the disk, by area instead of samples) |
| `samples` | `BIGINT` | Samples per spread point, 1–1024 (default 32); `'exact'` ignores them |

A NULL `lon`, `lat`, `resolution`, `grid`, `model` or `samples` gives NULL. An invalid
coordinate (latitude outside ±90°, non-finite longitude) gives an empty list, so `UNNEST`
drops the point either way. An out-of-range resolution, an unknown grid or model and a
sample count outside 1–1024 are errors.

### Point aggregates

| Aggregate | Returns | Description |
| :--- | :--- | :--- |
| `point_stats(value DOUBLE [, weight DOUBLE])` | `STRUCT(mean, stddev, count, min, max, sum)` | Weighted continuous statistics, the columns of `h3_merge_partials`. `count` is the sum of weights |
| `point_class_stats(class BIGINT [, weight DOUBLE])` | `STRUCT(majority_class, majority_fraction, majority_count, unique_classes, total_count, histogram, shannon_entropy, entropy, distinct_classes)` | Weighted class counts, the columns of `h3_merge_categorical_partials` |
| `point_partial(value DOUBLE [, weight DOUBLE])` | `BLOB` | The mergeable state of `point_stats`, for `h3_merge_partials` |
| `point_class_partial(class BIGINT [, weight DOUBLE])` | `BLOB` | The mergeable state of `point_class_stats`, for `h3_merge_categorical_partials` |

Pass `s.fraction` (times any point weight) as the weight, so a spread point adds its share
to each cell and `count` holds expected numbers of points. To count points without a value,
use `point_stats(1, s.fraction)` or `sum(s.fraction)`. A row with a NULL or non-finite value,
or a NULL, non-finite or non-positive weight, adds nothing. A group to which nothing was
added is NULL.

### Windows and merging

Tumbling windows are a `GROUP BY time_bucket(...)`. Partial states give longer or sliding
windows without rescanning the points: aggregate small buckets once, then merge them.

```sql
-- One-minute partial states...
CREATE TABLE minute_cells AS
SELECT s.cell, time_bucket(INTERVAL 1 MINUTE, ts) AS minute,
       point_partial(speed, s.fraction) AS partial_state
FROM pings, UNNEST(point_shares(lon, lat, 9, accuracy_m)) AS u(s)
GROUP BY ALL;

-- ...merged into 15-minute windows that slide by one minute
SELECT c.cell, w.minute AS window_end, h3_merge_partials(c.partial_state) AS st
FROM minute_cells c
JOIN (SELECT DISTINCT minute FROM minute_cells) w
  ON c.minute > w.minute - INTERVAL 15 MINUTE AND c.minute <= w.minute
GROUP BY ALL;

-- Categorical: land-use class of each ping, dominant class per cell
SELECT s.cell, point_class_stats(land_use, s.fraction).majority_class
FROM pings, UNNEST(point_shares(lon, lat, 8)) AS u(s)
GROUP BY s.cell;
```

The aggregates also work as window functions (`point_stats(...) OVER (...)`), including
sliding frames.

`partial_state` columns written by `dggs-stream-cli points --partial` merge the same way;
in JSON Lines they are hex, so unhex them first: `h3_merge_partials(unhex(partial_state))`.

### Tracks and stay points

Two aggregates read the position fixes of a group, in any order, as one track. They return
what Python's [`track_cells`](polars-api-reference.md#track_cells) and
[`stay_points`](polars-api-reference.md#stay_points) do, as a list in time order.

| Aggregate | Returns a list of |
| :--- | :--- |
| `track_cells(lon, lat, time, resolution [, grid [, max_gap [, step]]])` | `STRUCT(cell, enter, exit, duration, distance, entered, exited)`: the cells the track passes through between its fixes |
| `stay_points(lon, lat, time, radius, min_duration [, max_gap])` | `STRUCT(arrive, depart, duration, fixes, lon, lat)`: where it stopped within `radius` meters for at least `min_duration` |

`time` is a `TIMESTAMP`, a `TIMESTAMPTZ` or a `DOUBLE` in any unit; `max_gap`, `min_duration`
and `duration` are in seconds for timestamps, else in that unit. The arguments after `time`
are one value per group. Invalid fixes are skipped, and a group's fixes are held in memory.

```sql
-- Hours and transits per cell, from sparse AIS fixes
SELECT v.cell, sum(v.duration) / 3600 AS hours, count(*) FILTER (v.entered) AS transits
FROM (SELECT mmsi, UNNEST(track_cells(lon, lat, ts, 8, 'h3', 7200)) AS v
      FROM ais GROUP BY mmsi)
GROUP BY v.cell;
```

### Enriching points from cells

A point in one cell needs only a join on the cell id. For a point spread over its accuracy
radius, these aggregates combine the values of its cells, weighted by its fraction in each, as
Python's [`enrich_points`](polars-api-reference.md#enrich_points) does:

| Aggregate | Returns |
| :--- | :--- |
| `cell_mean(value DOUBLE, fraction)` | Fraction-weighted mean |
| `cell_mode(value, fraction)` | The `BIGINT`, `VARCHAR` or `BOOLEAN` with the largest total fraction, the smaller of equals |
| `cell_histogram(histogram VARCHAR, fraction)` | The mixed histogram, as shares in the same JSON layout |
| `cell_majority(histogram VARCHAR, fraction)` | `STRUCT(majority_class, majority_fraction)` of that mix |

```sql
SELECT p.id, cell_mean(c.mean, s.fraction) AS elevation, sum(s.fraction) AS coverage
FROM pings p, UNNEST(point_shares(lon, lat, 9, accuracy_m)) AS u(s)
JOIN dem_cells c ON c.h3_index = s.cell
GROUP BY p.id;
```

NULL values and fractions that are not positive add nothing; points in no cell have no row.

## Scalar Helper Functions

### Grid-generic functions

The same names and argument order as the Python helpers (`dggs_stream.cell_to_lat(cell,
grid="s2")`). The grid is an optional trailing `VARCHAR`, H3 when left out; each call runs
the per-grid function listed below (`cell_to_lat(c, 's2')` is `s2_to_lat(c)`). One call
names one grid: rows of the grid argument that disagree are an error, and a NULL grid
gives NULL.

| Function | Signature | Same as |
| :--- | :--- | :--- |
| `lonlat_to_cell` | `(DOUBLE lon, DOUBLE lat, BIGINT resolution [, VARCHAR grid])` → `UBIGINT` | `{grid}_lonlat_to_cell` |
| `cell_to_string` / `string_to_cell` | `(UBIGINT [, grid])` → `VARCHAR` / `(VARCHAR [, grid])` → `UBIGINT` | `{grid}_to_string` / `string_to_{grid}` |
| `cell_is_valid` | `(UBIGINT or VARCHAR [, grid])` → `BOOLEAN` | `{grid}_is_valid` |
| `cell_to_lat` / `cell_to_lng` | `(UBIGINT [, grid])` → `DOUBLE` | `{grid}_to_lat` / `{grid}_to_lng` |
| `cell_resolution` | `(UBIGINT [, grid])` → `BIGINT` | `{grid}_get_resolution` |
| `cell_to_parent` | `(UBIGINT or VARCHAR, BIGINT [, grid])` → same type as the cell | `{grid}_cell_to_parent` |
| `cell_to_wkb` / `cell_to_geometry` | `(UBIGINT or VARCHAR [, grid])` → `BLOB` / `GEOMETRY` | `{grid}_to_wkb` / `{grid}_to_geometry` |
| `polygon_to_cells` | `(geometry, BIGINT [, VARCHAR containment [, VARCHAR grid]])` → `UBIGINT[]` | `{grid}_polygon_to_cells` |

```sql
SELECT cell_to_lat(s2_index, 's2'), cell_to_parent(s2_index, 10, 's2')
FROM raster_to_cells('dem.tif', resolution := 14, grid := 's2');
```

### H3 functions

| Function | Signature | Return Type | Description |
| :--- | :--- | :--- | :--- |
| `h3_to_string` | `(UBIGINT)` | `VARCHAR` | Zero-allocation hexadecimal string formatter. |
| `string_to_h3` | `(VARCHAR)` | `UBIGINT` | Fast ASCII hexadecimal to 64-bit integer parser. |
| `h3_to_lat` | `(UBIGINT)` | `DOUBLE` | Centroid latitude in WGS84 decimal degrees. |
| `h3_to_lng` | `(UBIGINT)` | `DOUBLE` | Centroid longitude in WGS84 decimal degrees. |
| `h3_get_resolution` | `(UBIGINT)` | `BIGINT` | Single-cycle bitshift extraction of H3 resolution level (0 to 15). |
| `h3_is_valid` | `(UBIGINT)` / `(VARCHAR)` | `BOOLEAN` | Validates mode, base cell range (0 to 121), resolution (0 to 15), directional digits, and padding. |
| `h3_to_wkb` | `(UBIGINT)` / `(VARCHAR)` | `BLOB` | Emits the cell's OGC 2D Well-Known Binary (WKB) geometry; see [cell geometry](#cell-geometry). |
| `h3_to_geometry` | `(UBIGINT)` / `(VARCHAR)` | `GEOMETRY` | Converts H3 index directly to native DuckDB Spatial polygon geometry (compatible with `ST_Area`, `ST_Intersects`, etc.). |
| `h3_cell_to_geometry` | `(UBIGINT)` / `(VARCHAR)` | `GEOMETRY` | Standard DuckDB spatial compatibility alias for `h3_to_geometry`. |
| `h3_cell_to_parent` | `(UBIGINT, BIGINT)` / `(VARCHAR, BIGINT)` | `UBIGINT` / `VARCHAR` | Truncates H3 cell to coarser parent resolution level. Returns null if requested resolution is finer. |
| `h3_lonlat_to_cell` | `(DOUBLE, DOUBLE, BIGINT)` | `UBIGINT` | The H3 cell holding a WGS84 longitude/latitude at a resolution; NULL outside the valid ranges. Like the other grids' `{grid}_lonlat_to_cell`. |
| `h3_polygon_to_cells` | `(BLOB, BIGINT)` / `(BLOB, BIGINT, VARCHAR)`; also `GEOMETRY` on DuckDB ≥ 1.5 | `UBIGINT[]` | Fills a polygon or multipolygon with H3 cells using h3o's polyfill. See [below](#h3_polygon_to_cells). |

### `h3_polygon_to_cells`

```sql
h3_polygon_to_cells(geometry, resolution [, containment]) -> UBIGINT[]
```

Returns every H3 cell at `resolution` that belongs to the polygon, as a list sorted
ascending with duplicates removed. It wraps h3o's
[`ToCells`](https://docs.rs/h3o/0.6/h3o/geom/trait.ToCells.html) polyfill (the h3o
counterpart of H3's `polygonToCells`).

The same function is available in Apache DataFusion and SedonaDB through
[`dggs-stream-sedona`](engines/datafusion.md#using-with-apache-datafusion-and-sedonadb)
(`register_all` in Rust, `sd.register(dggs_stream_sedona.scalar_functions())` in Python). There it
returns `List<UInt64>`, takes `Binary` WKB or a geometry column, and refuses at planning a
geometry whose CRS is set to something other than lon/lat. The containment modes, NULL
handling and limits below are the same, except that an out-of-range `resolution` is always
`NULL` there, even as a constant.

| Parameter | Type | Description |
| :--- | :--- | :--- |
| `geometry` | `BLOB` (WKB) or `GEOMETRY` | A `POLYGON` or `MULTIPOLYGON` in WGS84 longitude/latitude degrees (x = longitude, y = latitude). The `BLOB` form accepts ISO/OGC WKB (2D, Z, M, ZM) and PostGIS EWKB (including an embedded SRID) in either byte order. Z/M values are ignored and the SRID is not checked, so reproject other CRSs to EPSG:4326 first. Holes (interior rings) are respected. The `GEOMETRY` overload is registered on DuckDB 1.5+, where `GEOMETRY` is a built-in type. On older versions with the spatial extension, pass `ST_AsWKB(geom)`. |
| `resolution` | `BIGINT` | H3 resolution `0` (coarsest) to `15` (finest). |
| `containment` | `VARCHAR`, optional | How to decide whether a cell belongs to the polygon. Defaults to `'contains_centroid'`. Case-insensitive; `-` and `_` are interchangeable. |

#### Containment modes

| Mode | Alias (H3 C API name) | A cell is returned when… | Coverage | Shared cells between adjacent polygons |
| :--- | :--- | :--- | :--- | :--- |
| `contains_centroid` (default) | `center` | its centroid lies inside the polygon | Can overshoot the edge and leave slivers uncovered | None. Each cell goes to exactly one of two polygons that touch without overlapping |
| `contains_boundary` | `full` | its whole boundary lies inside the polygon | Never overshoots; leaves the most area uncovered | None |
| `intersects_boundary` | — | any part of it overlaps the polygon | Covers the polygon completely and overshoots the edge | Possible |
| `covers` | `overlapping` | same as `intersects_boundary` | Complete, even for polygons smaller than a cell | Possible |

![The same lake-shaped polygon and a tiny islet over a hexagonal grid under each mode. contains_centroid keeps the 25 cells whose centers are inside, missing 17% of the polygon and reaching 5% beyond it. contains_boundary keeps the 17 cells wholly inside, missing 40% and never reaching beyond. intersects_boundary and covers keep all 43 overlapping cells, missing nothing but reaching 53% beyond the edge; only they keep the islet's cell. Below, two polygons sharing an edge: contains_centroid gives each cell to exactly one, while intersects_boundary and covers give 7 edge cells to both.](../assets/polygon_fill_modes.svg)

The result sets are nested: `contains_boundary` ⊆ `contains_centroid` ⊆ `intersects_boundary` ⊆
`covers`. Since h3o 0.11, `intersects_boundary` tests overlap with the whole cell rather than with
its edges, so a polygon that fits inside one cell returns that cell under both `intersects_boundary`
and `covers` (and an empty list under `contains_boundary`); the two modes are kept as distinct
names for compatibility. H3's `CONTAINMENT_OVERLAPPING_BBOX` mode has no h3o equivalent and is
not supported.

#### NULLs, invalid input and limits

| Input | Result |
| :--- | :--- |
| Any argument `NULL` | `NULL` |
| `geometry` is not a valid WKB `POLYGON`/`MULTIPOLYGON` (e.g. a `POINT`), or has non-finite coordinates | `NULL` |
| `resolution` outside `0..=15` | `NULL`. On the DuckDB 2.0 build a constant `resolution` outside the range is a query error at plan time instead. |
| `POLYGON EMPTY` / `MULTIPOLYGON EMPTY` | `[]` |
| Unknown `containment` name | Query error that lists the accepted names. On the DuckDB 2.0 build a constant name is checked when the query is planned, before any row runs. |
| h3o's pre-tiling estimate exceeds 10,000,000 cells for a row | Query error. Use a coarser resolution or split the polygon (for example with `ST_Subdivide`-style tiling) |

#### Examples

```sql
-- Cells whose centroid falls in a bounding box (DuckDB 1.5+ GEOMETRY literal)
SELECT unnest(h3_polygon_to_cells(
    'POLYGON((-122.47 37.73, -122.37 37.73, -122.37 37.81, -122.47 37.81, -122.47 37.73))'::GEOMETRY,
    8)) AS h3_index;

-- Full coverage of each county, one row per (county, cell), via the spatial extension
SELECT name, unnest(h3_polygon_to_cells(ST_AsWKB(geom), 7, 'covers')) AS h3_index
FROM counties;

-- Join raster aggregates to the cells inside an area of interest
SELECT r.*
FROM h3_raster_continuous_aggregate('elevation.tif', resolution := 8) r
WHERE r.h3_index IN (SELECT unnest(h3_polygon_to_cells(ST_AsWKB(aoi.geom), 8)) FROM aoi);
```

---

<!-- page-nav: written by scripts/docs_nav.py; edit the page list there -->

[← Stream Processors](stream-processors.md) · [Back to README](../README.md) · [Polars API Reference →](polars-api-reference.md)
