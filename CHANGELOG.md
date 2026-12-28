# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.10.1] - 2026-12-28

**In short.** Results, SQL functions and options are the same as in 0.10.0.

- **New: ready-built wheels for SedonaDB** on Linux and macOS, so its Python bindings no longer
  need a Rust toolchain.
- **DuckDB:** the release files still cover DuckDB 1.2 and later. If you build the extension
  yourself with `make release`, it now makes the DuckDB 2.0 build.
- **PostgreSQL:** the functions have not changed. After installing the new library and scripts,
  `ALTER EXTENSION dggs_stream UPDATE;` moves a database to 0.10.1.

### Added

- **Ready-built SedonaDB bindings.** Releases now include `dggs-stream-sedona` wheels for Linux
  and macOS (x86_64 and ARM), for Python 3.10 and later. They install `sedonadb` 0.5.0, the
  version they are built for.
- **Workflow for publishing to PyPI.** Started by hand, it uploads a GitHub release's wheels to
  TestPyPI or PyPI after checking their platforms, checksums and build attestations
  ([Publishing to PyPI](CONTRIBUTING.md#publishing-to-pypi)).
- **Workflow for publishing `dggs-stream-core` to crates.io**, also started by hand, for the
  versions after the first ([Publishing to crates.io](CONTRIBUTING.md#publishing-to-cratesio)).
  The crate has its own README, with an example that CI compiles.

### Changed

- **The DuckDB community-extension build is the DuckDB 2.0 build**, with
  `COPY ... (FORMAT pmtiles)`, session options and DuckDB's file system and secrets. DuckDB 1.2
  to 1.5 keep the build from the GitHub release.
- **The DuckDB extension uses DuckDB's generated C API bindings** (`libduckdb-sys`, from
  duckdb-rs) in place of declarations copied by hand. SQL functions, results and supported
  DuckDB versions stay the same. The extension now refuses to load when DuckDB hands it no
  function table, where it used to look the functions up in the running process.

### Fixed

- **Example SQL in the DuckDB community-extension manifest.** It used option names that no
  longer exist (`h3_res`, `min_res`, `max_res`). CI now runs it.

## [0.10.0] - 2026-12-26

**In short.** The detailed entries below are written for developers; this is what they mean
if you use dggs_stream.

- **New: more for points and tracks.** Accuracy circles can be split over cells exactly, not
  only by samples. Track cells, stay points and enrichment work in DuckDB and on the command
  line as well as in Python, and point statistics in DataFusion and SedonaDB. Point scans can
  follow each partition of a feed, compact their cells, be split between workers, and, in
  command-line builds with the `kafka` feature, read from Kafka.
- **New: ground area for any raster.** Projected, rotated and south-up rasters can be weighted
  by the true area of their pixels, now also in PostgreSQL, DataFusion, SedonaDB and in Parquet
  and PMTiles exports.
- **New: HEALPix pyramids from climate cubes.** `write_zarr_pyramid` writes one Zarr store per
  level, and `scan_zarr(rollup=True)` builds coarse levels from the finest.
- **Your results may change.**
  - Under the default `transfer="auto"`, a scan that mixes resolutions over 500 km across with
    finer ones now weighs the finer ones by overlap instead of by pixel centers, as do HEALPix
    level 5 scans. Set `transfer="assign_centers"` for the old behavior.
  - `tiles/*.tif` reads only the files in `tiles`, no longer those in its subfolders.
  - Pixels very close to the NoData value, but not equal to it, are now counted.
  - Zarr scans apply fill values, unsigned types, coordinate units, ellipsoids and old calendar
    dates that they ignored, so affected cells get other values, places or times.
  - Overlay scans of polar rasters that contain the pole no longer count pixels twice, and
    sub-cell sampling is complete for cells with a corner at the pole.
  - In DataFusion and SedonaDB, filters now also apply to the empty cells of
    `nodata_policy=emit`. DuckDB returns NULL instead of NaN for the statistics of such cells.
  - PMTiles built from Parquet no longer mix up columns after a nested one, and hold decimal,
    date and time columns that were left out. `resolution_stats` in PMTiles metadata is corrected.
- **Now an error, where a setting was ignored or data was lost without a message.**
  - VRT files that change values, NoData, CRS or position, show part of a file, or select or
    reorder bands. Pass the source files instead, or write the result to a GeoTIFF first.
  - DuckDB scan parameters that are malformed or out of range, and unknown `overlap_rule` names.
  - `--limit` and `--columns` on the command line's `pmtiles`, and on `parquet` without `--bands`.
  - Parquet files whose cells cannot be read, when building PMTiles, and remote Zarr chunks that
    fail to load for any reason but a 404.
- **Action needed.**
  - PostgreSQL: install the new library and scripts, then run
    `ALTER EXTENSION dggs_stream UPDATE;` in each database to get the ground-area functions.
  - S3 keys are now percent-encoded for you. Write them as S3 lists them; a key that is already
    encoded, or has a `?versionId=` query, no longer works.
  - Spark: `stream_points_to_cells` needs a new checkpoint when a query moves to PySpark 4.2, and
    refuses to restart with another `merge_shards` or `window_ms`.
  - Rust users: `OverlapRule::parse` returns a `Result`, `ColumnArray` has a `CellHex` variant,
    and public configuration structs have new fields.
- **Faster, with less memory.** Overlay of hourly climate data is about twice as fast on HEALPix
  and more on H3, and PMTiles exports that needed gigabytes now take a few hundred megabytes.

### Added

- **Exact accuracy circles.** `accuracy_model="exact"` (`--accuracy-model exact`, and the
  `model` argument of SQL's `point_shares`) gives each cell its share of the area of a
  point's accuracy circle instead of counting samples in it. Shares sum to 1 everywhere,
  the poles and the antimeridian included. The time grows
  with the cells a circle covers and depends on the grid: for circles of 100-900 m over cells
  of a few hundred meters, 5-14 times the default 32 samples on H3, about 16 on S2, 20-40 on
  HEALPix, and 40-70 on A5, whose finer cells cost more still (over 800 times for a hundred
  cells). The default stays: 32 samples put 2% of a 100 m circle in the wrong resolution-9 H3
  cell, and 8% of a 400 m one.
- **Tracks, stay points and enrichment outside Python.** DuckDB has the aggregates
  `track_cells` and `stay_points`, and `cell_mean`, `cell_mode`, `cell_histogram` and
  `cell_majority` to combine a cell table over a point's shares. The command line has
  `tracks`, `stays` and `enrich`. They share one implementation in Rust with Python, whose
  `track_cells` now runs in it.
- **Points in DataFusion and SedonaDB:** `point_shares`, and in DataFusion the aggregates
  `point_stats`, `point_class_stats`, `point_partial` and `point_class_partial`, whose
  states merge with every other engine's.
- **Watermarks per partition.** `points_to_cells(partition=..., partitions=...,
  idle_timeout=...)` (`--partition-column`, `--partitions`, `--idle-timeout`) follows the
  slowest partition of a feed instead of the latest time read, and leaves out partitions
  gone quiet. `examples/streaming/kafka_microbatch.py` has an idleness timeout too.
- **Arrow and Kafka input for the command line's point commands.** They read Arrow IPC
  files and streams (stdin included), and `kafka://brokers/topic` in builds with the `kafka`
  feature. Kafka input commits no offsets, so a restart is not exactly-once.
- **Compaction of points.** `points_to_cells(compact=True)` (`--compact`) merges complete
  sets of sibling cells into their parent, and `compact="identical"` only those holding one
  value, within `compaction_tolerance`.
- **Point backfills split between workers.** `plan_point_partitions` splits Parquet files by
  row groups, `write_point_partition` aggregates one part, and `merge_point_partitions`
  writes Parquet partitioned by parent cell, refusing missing, repeated or mixed parts.
- **`hour_of_week` and `cell_fingerprints`** describe places by when people come, how long
  they stay, from where, and how often they return, from cell aggregates alone and with a
  minimum count. Hours are local to the time zone you name, one for all points or one each.
- **Two worked examples:** `site_fingerprints.py` and `request_origins.py`, which maps
  requests from IP geolocation without keeping an address.
- **Ground area for any raster.** `ground_area` scans accept every supported CRS (UTM, Albers,
  Web Mercator, polar stereographic, PROJ strings) and rotated, sheared or south-up rasters.
  Pixel areas match PROJ and GeographicLib to about 1e-9, or a few 1e-8 for pixels of a meter
  (#341). They also accept an alpha band (#340), sub-pixel `sampling` other than `gaussian`,
  and `quantiles` weighted by area (#339).
- **Ground area in more engines and files.** DataFusion/SedonaDB tables take
  `'ground_area=true'` (`with_ground_area`, `RasterTable(ground_area=True)`) with
  `h3_merge_ground_area_partials` and `h3_merge_categorical_ground_area_partials`. PostgreSQL
  has `{grid}_raster_ground_area` and `{grid}_raster_categorical_ground_area`, which
  `ALTER EXTENSION dggs_stream UPDATE` adds to databases created at 0.8.0 or 0.9.0. The CLI's `parquet` and `pmtiles` take
  `--ground-area`. Parquet and PMTiles files name the weighting and units in their metadata
  (#338).
- **`write_zarr_pyramid`** (`zarr::ZarrPyramidWriter` in Rust) regrids variables of a Zarr
  time series to HEALPix and writes one Zarr v2 store per level, `level_<n>.zarr`, with every
  cell in nested order: the layout of DKRZ's WaterPark, which xarray and xdggs open. Coarser
  levels are area means of the finest. The output appears once it is complete, and an existing
  one is never overwritten. Regridding and writing levels 0-7 of 48 hourly ERA5 steps of two
  variables takes 3.4 s and 330 MB of memory with 4 CPUs.
  `resume=True` (`ZarrPyramidConfig::resume`) keeps an interrupted pyramid in
  `<output>.partial`, saved every minute, and the same call continues it.
- **`scan_zarr(rollup=True)`** overlays only the finest HEALPix or S2 resolution of a
  continuous time series and merges its cells into the coarser ones (`ZarrScanConfig::rollup`
  in Rust). It takes `statistics` that merge exactly: `count`, `sum`, `mean`, `min`, `max`,
  `rms` and `coverage`. On 48 hourly ERA5 steps, HEALPix levels 0-7 take 1.7 s instead of
  2.8 s, about as long as level 7 alone. It is off by default because coarse values change
  slightly (2 m temperature by up to 0.04 K at levels 5-6 and 0.45 K at level 4, where it is
  closer to an exact reference). `rollup="equal_area"` (`Rollup::EqualArea`, HEALPix only)
  weighs the finest cells equally, each by its fraction of valid data, instead of by their
  pixels, which on longitude-latitude grids pull coarse means towards the poles. On ERA5 the
  mean error falls from 0.0084 K to 0.0003 K at level 5 and from 0.029 K to 0.0002 K at
  level 4, at the same speed. It offers `mean`, `min`, `max`, `rms` and `coverage`.

### Changed

- **`rollup_k_anonymous` warns when cells can overlap.** An `h3` or `a5` result that mixes
  resolutions raises a `UserWarning`, because children cross their parent's edge on those
  grids. The cells returned are the same (#426).
- **Projected rasters are no longer refused by `ground_area` scans.** Code that relied on the
  error for a raster outside EPSG:4326 now gets its ground areas.
- **Faster ground-area, mosaic and partitioned scans.** Ground-area center scans of
  EPSG:4326 rasters compute one area per row (about 25% less time at three resolutions).
  Overlay checks which file of a mosaic owns a pixel only where files meet, and once per pixel
  (about 20% less time for two files side by side). A partition of a wide raster with several bands or alpha
  holds only the columns it reads (#234).
- **Zarr overlay reuses each cell's overlaps across time steps.** An overlay scan of several
  steps projects and clips each cell against the pixel grid once, keeps the pixel spans it
  covers (up to 1 GiB; blocks past that are clipped per step) and accumulates every later
  step from them, in either traversal. On 0.25-degree hourly ERA5 this makes overlay 1.6-2.5x
  faster per step on HEALPix levels 5-7, about 2x on S2 levels 7-8 and 5-12x on H3
  resolutions 3-4, for 20-110 MB more memory. Results are bit-identical. Space-major runs of
  consecutive steps may now also span Zarr time chunks (up to a quarter of the decoded-chunk
  cache); `traversal="auto"` still scans step by step when each chunk holds one step, which
  with the cache is as fast at half the memory. `MultiResolutionConfig::overlap_cache` and
  `transfer::OverlapCache` share overlaps between other scans of one raster geometry in Rust.
- **Compact overlay weights.** Each cached block stores cell offsets into one array of
  pixel runs. A run holds its first pixel, length and overlap weight. Weighted overlays
  can read these offsets directly from contiguous floating-point windows and reuse a
  run across a batch of time steps. Other layouts and statistics such as percentiles
  still use the general accumulator. The output schema and traversal defaults are unchanged.
- **Zarr time steps run in parallel.** Time-major overlay and interpolation scans that
  return a time series read the first step alone, then one step per worker, and still
  return the same rows in the same order and batches. On 48 hourly 0.25-degree ERA5 steps
  with 4 CPUs, HEALPix level 7 takes 1.4 s instead of 2.4 s, levels 0-7 2.7 s instead of
  5.2 s and H3 resolution 4 2.5 s instead of 4.4 s, for 110-210 MB more memory. Steps at
  once are limited to an estimated 512 MB of rows and decoded chunks; larger steps run one
  at a time. `aggregation_workers` sets the workers, and 1 turns this off. Center
  assignment, ground-area scans and scans over time (`time_agg`) are unchanged.
- **Zarr time series write cell ids as text once.** Their hexadecimal id column is now a
  `ColumnArray::CellHex`, which holds the ids and is formatted straight into Arrow, IPC or
  JSON output instead of as one string per row, and hexadecimal formatting itself is
  30-45% faster. ERA5 scans of 48 steps take about 10% less time; the output is the same.
  Rust code that matches every `ColumnArray` variant, or reads this column as `Utf8`,
  needs a case for `CellHex`.
- **`transfer="auto"` overlays mixed coarse and fine resolutions.** A request that mixes
  resolutions over 500 km across with finer ones, such as HEALPix levels 0-7, used to run
  center assignment for every level. It now runs overlay, which assigns the coarse levels'
  pixels by center (to the same values) and clips the finer ones; only scans whose
  resolutions are all coarse keep center assignment. Overlay now groups the pixels of coarse
  and pole cells in one pass over each block instead of one pass per cell, and Zarr scans of
  several steps cache them with the other overlaps. On 48 hourly ERA5 steps, HEALPix levels
  0-7 take 9.9 s instead of 26.0 s, with levels 5-7 now area-weighted; a single step takes
  0.49 s instead of 0.27 s.

### Fixed

- **`transfer = "auto"` at the finest resolutions.** Where cells are so much smaller than the
  pixels that `interpolate` or `overlay` refuses the scan ("a block of the raster holds ...
  cells"), `auto`, the default, now runs `assign_centers`, as it did before `auto` was the
  default. A mode you ask for is still refused.
- **Raster names with commas or outer spaces.** `s3://bucket/east,west.tif` was read as a list
  of two files, and a key that ends in a space was requested without it. A name in double
  quotes is now taken literally, alone or in a list, in every engine:
  `'"s3://bucket/east,west.tif"'`. An existing local file with a comma in its name needs no
  quotes.
- **Kafka micro-batch example.** `kafka_microbatch.py` closed windows when a rebalance revoked
  a partition, and then dropped that partition's unread, on-time records as late. A revoked
  partition now holds its windows open until its next owner has read on;
  `CellStore.remove_partitions` is for partitions that will get no more records.
- **Viewer recording scripts.** `capture.js` and `compare.js` no longer append old frames when
  a `--frames` directory is reused, and `--file` works without a leading slash and with `+`,
  `&`, `#` or `%` in the name.
- **Parquet to PMTiles.**
  - A nested column, such as a GeoParquet `bbox`, shifted every later column, so values were
    written under the wrong names or rows were skipped. Columns are now matched by name.
  - A row group whose cell column could not be read was left out without a message. It is now
    an error, as is a row that cannot be decoded.
  - A cell column of another type (`DOUBLE`, `DECIMAL`, ...), or one without a single valid
    cell, gave an empty archive. It is now an error. Hexadecimal ids may start with `0x`.
  - Decimal, date, time, timestamp and half-float columns were dropped while the metadata
    listed them. They are now written, times as ISO 8601 text. Nested and binary columns are
    still left out, but are named in the metadata (`omitted_columns`), in
    `PmtilesExportSummary::omitted_columns` and on the CLI's stderr.
- **PMTiles `resolution_stats`.** `class_frequencies` cut each cell's weight to a whole number,
  so overlay archives (the categorical default) reported too few pixels, or 0 for cells smaller
  than a pixel. Under `nodata_policy = emit`, averages and extremes included the empty cells;
  they now cover the cells with data, whose number is `valid_cell_count`.
- **S3 keys with special characters.** `s3://bucket/a#b.tif` requested the object `a`, and
  keys with `?`, `%`, `+` or a space failed or named another object. Keys are now
  percent-encoded, and so are the names inside remote Zarr stores. Write them as S3 lists
  them: a key that is already encoded, or one with a `?versionId=` query, no longer works.
  Schemes may be written in upper case (`S3://`, `HTTP://`).
- **Blank zooms in raster PMTiles.** Resolutions that skip some, such as `-r 5,8`, left zooms
  10-12 without tiles. Each resolution now serves the zooms up to the start of the next finer
  one, as table exports already did.
- **Memory of PMTiles exports with widely spaced resolutions** (#478). An export with
  `-r 5,11` held a feature for every small tile that a large cell covers: 2.2 GB for a raster
  of 1 by 20 degrees, and 3.3 GB for a table of the same cells. The tiles between two
  resolutions are now built in batches from cells sorted by tile, with buffers that spill to
  disk, in 81 and 90 MB and about half the time. The archives are unchanged.
- **Memory of PMTiles exports of dense resolutions.** Tiles that cells might still reach
  stayed in memory, often all of them: resolutions 5 and 10 over a raster of 1 by 20 degrees
  with 0.05 degree pixels took 12.4 GB. Past about 256 MiB of open tiles, raster and table
  exports now sort their cells in temporary files, which takes 360 MB and half the time for
  that raster. The archives are unchanged.
- **Permissions of exported files.** Parquet and PMTiles files were readable by their owner
  only, also when they replaced a shared file, and a symbolic link given as the output was
  replaced by the file. New files now get the default permissions, existing ones keep theirs
  and their group, and links are followed.
- **Ignored options are errors.** `dggs-stream-cli pmtiles` and `parquet` (without `--bands`)
  ignored `--limit` and `--columns`, and raster PMTiles exports ignored unknown names in
  `properties`.
- **Failed remote Zarr chunks are errors.** A chunk or metadata request that failed, for example
  with HTTP 403 or 503, was read as missing data when its URL contained "404". Only an HTTP 404
  response now means that an object is missing.
- **Infinite values in `plain_windowed_points`.** The Spark helper now skips infinite values, as
  `points_to_cells` does, instead of returning an infinite `sum`, `mean`, `min` or `max`.
- **Filters on emitted empty cells in DataFusion and SedonaDB.** With `nodata_policy=emit`, a
  filter such as `mean >= 60` or `majority_fraction >= 0.5` also returned every cell without
  data. DataFusion now applies these filters to the rows, so a NULL statistic fails them.
- **Spark restarts with other shards or windows.** Restarting `stream_points_to_cells` from its
  checkpoint with another `merge_shards` or `window_ms` returned cells of open windows in
  partial rows. The query now stops with an error that names both values.
- **Pings without a speed in the Flink example.** `DggsFlinkJobs.plainSql` counted pings whose
  speed is NaN, as `Ping` holds a missing one, and returned a NaN mean. It now leaves them and
  infinite speeds out.
- **Sub-cell sampling at the poles.** On polar projections, S2, A5 and HEALPix cells with a
  corner at the pole took one sample at their center instead of the whole pattern.
- **Polar overlay.** `overlay` scans of a polar stereographic raster containing its pole could
  count every pixel twice, the second time in cells around the other pole, and took far longer
  than needed. proj4rs maps the opposite pole to the projection center;
  `CrsTransformer::wgs84_to_source` now refuses it.
- **Globs read subfolders.** `tiles/*.tif` also read the matching files in every folder below
  `tiles`, such as older versions of the tiles, and mixed them into the cells. It now matches
  only files in `tiles`, as a shell does, and a folder that cannot be read is an error.
- A folder is accepted as a raster input, as the README says: the `.tif` and `.tiff` files in
  it, without subfolders.
- **VRT windows and bands.** A VRT that shows only part of a source file, selects or reorders
  bands, or builds its bands from different files (`gdalbuildvrt -te`, `-b`, `-separate`) is
  now an error. The windows and bands were ignored and the whole files scanned. Mosaics of
  whole files still work, and one with several bands no longer lists each file once per
  band, which made `overlap_rule="average"` count its pixels several times. Mask bands and
  overviews in a VRT are no longer taken for source files.
- **VRT values, NoData, CRS, position and left-out bands.** A VRT is now an error if it
  - changes values (scaling, a lookup table, a kernel filter, a pixel function) or stores them
    as a type that cannot hold them all (`gdal_translate -scale`, `-ot`);
  - sets a scale, offset, NoData value or CRS that its source files do not have, or removes
    their NoData value (`gdal_translate -a_nodata`, `-a_srs`, `gdalbuildvrt -srcnodata`,
    `-vrtnodata`);
  - places files elsewhere than their own georeferencing does (`gdal_translate -a_ullr`).

  So is reading a band that the VRT leaves out (`gdalbuildvrt -b 1`, then `band=2`). All of
  these were ignored and the files read as they are. Settings that match the files still work,
  as `gdalbuildvrt` copies them. A mosaic of files with different NoData values is an error too
  if a file can hold the VRT's value, that of the first file, as a valid one: GDAL hides those
  pixels, and a scan counted them. To mask each file by its own value only, or to set `nodata`
  or the CRS in the scan, pass the source files as a glob or list instead of the VRT. In Rust, `resolve_raster_sources_with` reads the headers of remote files through a
  `RemoteSourceFactory`, as DuckDB scans do with `dggs_stream_use_duckdb_fs`.
- **NoData is compared exactly**, after rounding it to the raster's type. Float pixels within
  0.000001 of it were dropped, such as small rainfall amounts beside a NoData of 0.
- **DuckDB no longer ignores scan parameters it cannot use.** A malformed `bbox`, some but not all
  of `min_lon`, `min_lat`, `max_lon` and `max_lat`, or an invalid `h3_cell`, `h3_hex` or other
  grid's cell scanned the whole raster. An out-of-range `resolution` and a lone `min_resolution`
  scanned at resolution 8, an unknown `formula` returned the raw band, `band := 0` read band 1 and
  an unknown `format` was wide. All are now errors, in the exports too, and so is a box whose
  `min_lat` is greater than its `max_lat`, which returned no rows. Lists
  (`bbox := [-119, 36, -118, 37]`, `resolutions := [3, 5]`) now work, and a `NULL` argument
  counts as not passed instead of aborting the process.
- **DuckDB returns NULL, not NaN, for `stddev` and quantiles of cells without data** under
  `nodata_policy := 'emit'`, so `avg(stddev)` is no longer NaN. `h3_merge_partials` returns NULL
  for every statistic of such a cell but `count` and `sum`; its `mean` was NaN.
- **Unknown `overlap_rule` names are errors** in DuckDB and swath scans, as they already were
  in Python raster scans, instead of meaning `cutline`. `OverlapRule::parse` returns a
  `Result`.
- **PMTiles viewer, categorical archives.** The legend and class chips show the colors drawn
  on the map; they were shifted when a class was hidden as NoData. Class 0 is drawn like any
  other class instead of being hidden, since exports already leave NoData out. The labels
  that a Landfire file name selects no longer stay for the next archive, which gets the
  user's own labels back. Statistics an archive does not have show as `-` instead of made-up
  values (85.0% purity, 1.4 classes, 0.35 entropy).
  Applying labels written as `id: label, color`, the form the label editor shows, keeps their
  names, which it dropped. An archive's labels and colors are escaped, so they cannot run
  scripts in the page.
- **Zarr metadata that xarray and netCDF tools write.** `scan_zarr` and `write_zarr_pyramid` now
  - read the base64 `_FillValue` of Zarr v3 float arrays, whose missing samples were averaged in;
  - treat samples equal to either `_FillValue` (or a v2 storage fill value) or `missing_value` as
    missing, where only one of them was used;
  - apply `_Unsigned`, which was ignored;
  - convert projected coordinates in km or feet, which were read as meters;
  - use a `grid_mapping`'s ellipsoid or `earth_radius` instead of always WGS84, which moved
    HRRR's corners by about 7 km, and a Mercator `scale_factor_at_projection_origin`;
  - read `standard`-calendar unit dates before 1582-10-15 as Julian, so times counted from
    `0001-01-01` are no longer two days late.
- **HEALPix cell diameter bound.** `max_cell_diameter_km` bounded HEALPix cells by four times
  their north-south reach (240 degrees of arc / 2^level), nearly twice the widest cell
  (122 / 2^level). `transfer="auto"` therefore took level 5 (cells up to 420 km) for coarser
  than the 500 km limit and assigned pixels by center; it now uses overlay there. The bound
  is 128 / 2^level, tested against densely sampled cell edges. On ERA5 at level 5 the mean
  2 m temperature error against an exact reference falls from 0.026 K to 0.0086 K.
- **Swath eviction in large composite bins.** The search for the last scanline block that can
  still reach a cell now skips whole groups of 32 blocks whose combined bounds are out of
  reach, and leaves blocks outside the scan's `bbox` out of the index. Unbinned scans and long
  daily or monthly bins no longer test every remaining block for each new cell (#433).
- **Spark point streams on PySpark 4.2 and later.** `points_to_partials` and
  `stream_points_to_cells` failed on every call there: PySpark 4.2 changed `to_arrow_schema`
  and cannot read an array in `applyInPandasWithState` state. `stream_points_to_cells` keeps
  binary state on those versions, so a query needs a new checkpoint when it moves to them;
  up to 4.1 its checkpoints are unchanged.
- `stream_points_to_cells` dropped the window that starts at 0 ms (1970-01-01T00:00Z), which
  streams with relative times use, because Spark reports a watermark of 0 before it has one.
- **Compaction across mosaic tiles.** `interpolate` and `overlay` scans with `compact` now
  break up an incomplete sibling group once no unread block can reach it by position, not
  only by latitude. Tiles side by side, and the column bands of one tile, no longer hold
  each other's incomplete groups until the last of them is read; groups along a shared
  edge still wait for the tile that completes them (#424).
- **PMTiles header zoom.** The header center zoom of a raster export is now the coarsest
  zoom that holds the requested resolutions' own cells, not the middle of the zoom range,
  so clients that open on the header center without fitting start on the data's cells
  rather than overview parents (#373). The viewer's browser test gains an archive across
  the antimeridian, whose wrapped `data_bounds` must open on the data.
- **CI on stacked pull requests.** The CI and Coverage workflows now run on pull requests
  to any base branch, so a pull request based on another pull request's branch is tested
  from its first push (#372).
- **PMTiles exports release tiles while the scan runs.** The center-assignment stream now
  publishes a new latitude horizon whenever it has passed a chunk, also while finished
  records wait to be drained; the horizon covers those records. Large drains used to leave it
  at the raster's north edge until the end, so the tiler kept every tile in memory (#369).
- **Reproducible stay centers.** `stay_points` now computes each stay's center in the native
  library, summing the stay's own fixes in a fixed order, so the `lon` and `lat` of a stay are
  the same to the last bit in every process, however the fixes are batched. NumPy's vectorized
  sums and trigonometry could round them differently from run to run (#408). Older native
  libraries keep the NumPy computation.
- **Track positions independent of memory layout.** The positions `track_cells` interpolates
  between fixes could differ in the last bit from one call to the next with NumPy 1.26, whose
  `arctan2` can switch between its SIMD and scalar loops depending on where the arrays sit in
  memory. They are now computed from contiguous copies. No change in the returned cells was
  observed, but a sample almost exactly on a cell boundary could have changed cell.

## [0.9.0] - 2026-12-18

**In short.** The detailed entries below are written for developers; this is what they mean
if you use dggs_stream.

- **New: points, tracks and shapes.** Besides rasters, dggs_stream now puts points (GPS fixes,
  phone pings, live feeds), lines and polygons onto cells. Points can be grouped into tumbling,
  sliding or session time windows, in Python, DuckDB, the command line and Spark Structured
  Streaming. Python also gains track interpolation between sparse pings, stay-point detection,
  tagging points with raster cell statistics, and k-anonymity rollups that coarsen cells until
  each holds enough distinct people or devices. See
  [Points, Tracks and Live Feeds](README.md#points-tracks-and-live-feeds) and
  [Stream Processors](docs/stream-processors.md).
- **New: climate cubes.** Weather and climate grids that change over time, in Zarr v2/v3 or
  Kerchunk references, can be scanned onto cells from Python and the command line, either
  folded over time or kept per time step
  ([`zarr_climate_cube.py`](examples/streaming/zarr_climate_cube.py)). NetCDF and GRIB files
  are not read directly yet.
- **New: lidar point clouds.** COPC, LAZ and LAS files can be scanned onto cells from Python
  and the command line, including canopy height and the share of ground, vegetation and
  buildings in each cell; a COPC file can be previewed at a coarse level of detail without
  downloading every point
  ([worked example](docs/worked-examples.md#6-canopy-height-and-forest-structure-from-airborne-lidar--python-and-cli-on-h3)).
- **New: one interface for DuckDB and Python.** `raster_to_cells` works for every grid and both
  kinds of raster, `kind := 'auto'` decides whether a raster holds values or classes, and the
  cell helper functions (`cell_to_parent`, `lonlat_to_cell` and others) have the same names and
  options in both.
- **New: more ways to shrink output.** `compact` now works with every transfer mode, and
  `compact := 'identical'` merges only sibling cells that hold exactly the same values.
- **New: local datum grids.** A CRS override can name a local NTv2 (`.gsb`) grid file for
  older datums such as NAD27.
- **New: docs.** A [Getting Started](docs/getting-started.md) guide built around a small
  elevation raster of Kauai that ships in `examples/sample-data/`, and a
  [Glossary](docs/glossary.md).
- **Your results may change.**
  - Raster scans now pick a transfer mode for you (`transfer := 'auto'`): cells larger than
    the pixels take the pixels they overlap, in proportion to the overlap, and smaller cells
    get an interpolated value. Counts can now have fractions. Set
    `transfer := 'assign_centers'` for the old behavior. PostgreSQL keeps the old behavior.
  - A few results that were wrong are now right: projections whose ellipsoid is given by its
    minor axis (such as Clarke 1866) were off by meters; categorical rasters with very large
    64-bit class codes could lose cells; and a cell's mean could fall just outside its own
    min and max through rounding.
  - PMTiles maps now open centered on the data instead of zoomed far out.
  - Windowed point scans used to drop late points almost silently; a run where most points
    are late now fails with an explanation, and `allowed_lateness=math.inf` handles
    historical data in any order.
- **Action needed.**
  - Parquet exports name their statistics `min`, `max`, `sum`, `mean` and `count` (were
    `min_value`, `max_value`, `sum_value`, `avg_value` and `pixel_count`), and categorical
    exports use `majority_class` and `total_count` (were `majority` and `pixel_count`).
    Update queries on newly exported files; older files keep the old names.
  - DuckDB's `chunk_size` parameter never did anything and is now deprecated.
  - Rust users: `EventTimeWindows` has a `kind` in place of `size`, and the NTv2 grid types
    changed (see Changed).
- **Faster.** The command line's point scans take about half the time, sliding windows are
  about four times faster, and JSON Lines output is formatted on several threads.

### Fixed

- Windowed point scans (`points_to_cells(time=..., window=...)`, `dggs-stream-cli points --window`) dropped late points with only a count to show for it, and the default allowed lateness is 0, so input in no time order lost nearly everything: 1M shuffled pings in 1-minute windows kept 5,559 points (0.6%) and returned 1,970 of 130,898 cells, with one line on stderr and no error. A run in which more than half of the timed points were late now fails once the input ends, with a message naming the remedies. `max_late_fraction` (Python) and `--max-late-fraction` (CLI) set the limit (1 accepts any number of drops), and `EventTimeBatches::with_max_late_fraction` in core. For historical data in no time order, `allowed_lateness=math.inf` (Python), `--allowed-lateness inf` (CLI) or `UNBOUNDED_LATENESS` (core) keeps every window open until the input ends, so no point is late; it returns the same cells as the input sorted by time, at 1.2–1.5× the time of a finite lateness covering the same disorder. Unbounded lateness has no watermark at all, so times any distance apart (more than `i64::MAX` nanoseconds, about 292 years) stay in their windows, and the input is not cut into a chunk per window, since none can close before the end. Point scans write spill runs to named temporary files that are closed once written and reopened to be read (`SpillRuns::with_closed_runs`), so windows that spilled while held open no longer keep a file each open and cannot exhaust the process's file limit; a process killed outright leaves them in the spill directory.
- `ContinuousAccumulator::mean()` is now clamped within the cell's observed `[min, max]` range when finite, so floating-point summation rounding in `sum / count` cannot push a constant-valued cell's mean outside its own bounds (a constant `0.99` raster now passes `min_mean = max_mean = 0.99` in every cell).
- The partial-state merge aggregates (`h3_merge_partials`, `h3_merge_categorical_partials` and the ground-area merges) gave wrong results as window functions over sliding frames: their combine step consumed the source state, which DuckDB's window executor reuses across frames, so later frames lost those rows (454 of 500 frames of `ROWS BETWEEN 63 PRECEDING AND CURRENT ROW` were short). Combining now leaves the source intact.
- Raster PMTiles archives (`PmtilesTiler`, `dggs-stream-cli pmtiles`) recorded no extent but the header bounds and center, which covered the coarse overview parents of the low zooms rather than the data: a 0.1° raster near San Francisco at resolutions 7–9 got bounds of about 28°×21°, and a small island near the antimeridian got the full longitude range, so the viewer and other clients that fit to the header opened at zoom 1–4 on a single continent-sized cell. The archive metadata now has `data_bounds`, the extent of the requested-resolution cells, and the header center is its midpoint. The viewer and its recorder (`capture.js`) fit to `data_bounds`, falling back to the header bounds; when the fitted zoom has no tiles (an archive of nonconsecutive resolutions such as 5 and 9 has none between their zoom bands), the viewer steps down to the nearest zoom that has them. The header bounds still cover the overview parents, because MapLibre skips tiles outside a source's bounds and would otherwise clip the parents at low zooms; `min_zoom` and the overview tiles are unchanged. `resolution_stats.<res>.zooms` likewise lists only the zooms that hold that resolution's own cells (for the coarsest resolution it used to start at zoom 0, where the tiles hold its parents), so the viewer no longer applies that resolution's statistics to the overview zooms.
- Categorical scans of UInt64/Int64 rasters gave a pixel a different class depending on which path read it: the general overlay worker rounds the sample through `f64` (saturating UInt64 codes above `i64::MAX`), while the native paths dropped such UInt64 pixels and kept Int64 exact, so fully covered cells could vanish and edge and interior cells disagree (#358). Every overlay path now maps 64-bit codes the same way: exact within ±2^53, the nearest `f64` beyond, saturating at the `i64` range. Center assignment, which reads native samples throughout, keeps Int64 codes exact (UInt64 saturates at `i64::MAX` instead of being dropped), so it remains the fallback for codes that ground-area overlay rejects.
- The README's worked example looked for low-canopy tracts with `majority_class = 41 AND canopy_purity < 0.30`, which kept only hexagons where deciduous forest was the most common class yet covered under 30% of the cell, and returned hexagon rows rather than tracts. It now sums the forest classes (41, 42, 43) per resolution-8 hexagon from the long layout, so hexagons with no forest count as 0, and averages them per tract, keeping tracts under 30% canopy.
- PROJ definitions whose ellipsoid is given by its minor axis (`+b=`, or `+ellps=clrk66`, `mod_airy`, `new_intl`, `plessis`, `SEasia`, `walbeck`) were transformed with the wrong flattening, because proj4rs 0.1.10 computes it as `(a - b) / b`. Transverse Mercator on Clarke 1866 was off by 2.6 m at 1 degree north. Such definitions are now restated with the equivalent inverse flattening before proj4rs reads them, and match PROJ to 1 mm. This includes ellipsoids named through a datum (`+datum=NAD27`, `ire65`).
- The DuckDB documentation showed table-function calls with a positional resolution (`h3_raster_continuous_aggregate('dem.tif', 8)`). DuckDB only accepts `resolution := 8` or `resolutions := '7,8'`, because a table function registered through its C API cannot take an optional second positional parameter. The SQL reference, the DuckDB engine guide and the examples now use the named form (PostgreSQL, DataFusion and SedonaDB do take it positionally), and the unused positional-index path in the bind code is gone.

### Changed

- **Breaking:** Parquet exports (`dggs-stream-cli parquet`, DuckDB's `h3_raster_to_parquet` and the other grids' `*_raster_to_parquet`, Python's `raster_to_parquet`) name their continuous statistics `min`, `max`, `sum`, `mean` and `count`, as every scan does, instead of `min_value`, `max_value`, `sum_value`, `avg_value` and `pixel_count`. Queries on exported files need the new names; files written before keep the old ones. PMTiles built from these files with `parquet-to-pmtiles` now carry `mean` and `count`, the property names raster PMTiles use. Categorical exports likewise rename `majority` and `pixel_count` to the categorical scan's `majority_class` and `total_count`. `parquet-to-pmtiles` writes those two columns as the tile properties `majority` and `count`, as raster PMTiles do, so PMTiles Grid Studio still colors the cells by class; a file that already has a `majority` or `count` column keeps its names.
- Point scans skip sorting cells already drained in window, resolution and cell order. Scans that complete cells early by latitude still sort them. The last group of updates in each window now uses the final spill check alone.
- Windowed point scans look up a window's slots in the shared cell store once per run of up to 1024 cell updates (`CellStore::writer`), instead of once per update. The lookup sits in the serial step between the parallel indexing steps. On 1M in-order points with 60 s windows it removes about half of the instructions the shared store added over the per-window aggregators it replaced (7.10 G to 7.05 G, against 6.99 G before), with identical output.
- Windowed point scans (`points_to_cells(time=..., window=...)`, `dggs-stream-cli points --window`) keep every open window in one cell store, keyed by (window start, resolution), instead of one aggregator per window with `aggregation_budget_mb` divided among the windows that could be open. The open windows now share the whole budget, and past it the largest are spilled to disk, whichever windows they belong to. Before, each window got at least 64 KiB per resolution, so many open windows could exceed the budget: 3,600 one-second windows held open to the end of 1M shuffled pings took 113 MB under the default 64 MB budget, and now take 73 MB, in about 1.1× the time (with a 192 MB budget, 108 MB and slightly faster than before). Unbounded lateness (`--allowed-lateness inf`) over the same pings with 1-minute windows takes about 25% less time over a Paris-sized area (0.6–0.7 s instead of 0.9–1.0 s) and 5–10% less over the contiguous US, where most cells are new; scans in time order are within noise. Output rows and their order are unchanged; sums merged from spilled windows can differ in the last digits. The store (`cells.rs`, crate-private) is also what unwindowed point scans use, with one time bin, in place of their own spill and drain code.
- The HTTP/S3 byte-range client moved from `dggs_stream_core::raster::http_range` to `dggs_stream_core::io::http_range`, with its re-exports (`RemoteHttpSource`, `HttpRangeReader`, `is_remote_url`, ...) also at `dggs_stream_core::io`. It never depended on the raster code, and NTv2 grid shifts, the Parquet and PMTiles writers and the future Zarr, COPC and GeoParquet readers use it too. `raster::http_range` and the `raster::` re-exports still work.
- The Python crate's partial merge (`dggs_stream_py_merge_partials_v2`) builds its configuration with its own `build_merge_config` and resolves output columns on `PyScanConfig`, instead of going through the raster scan's config builder and a `PyRasterScanner`. Merging behaves the same, since it never opened a raster at runtime, but it no longer references the raster readers, HTTP range reads or TLS. A native library that exports only the point and merge functions the Flink JNI bridge loads now links to 1.8 MB stripped instead of 6.7 MB, and to 25 MB with every export.
- The PyFlink example's `partial_quantiles` (`examples/streaming/pyflink_cells.py`) merges partial states per (window, merge shard), a mixed hash of the cell, in one `merge_partials` call per key, instead of one call per (window, resolution, cell). The per-cell merge dominated the job and grew slower with parallelism (100k pings: 272 s at parallelism 1, 321 s at 4). The new `merge_shards` parameter (default 32) bounds the merge's parallelism per window. The cell is hashed with the SplitMix64 finalizer because `cell % n` puts every H3 cell below resolution 15 in the same shard.
- JSON Lines output (`write_jsonl_stream`, the CLI's `jsonl`, `merge --jsonl` and `points` output) writes rows straight to text, formatting large batches on several threads, instead of building a `serde_json` object per row. The bytes written are unchanged. The new `columnar::json::write_jsonl_batch` writes one batch.
- `dggs-stream-cli points` and `point-shares` read NDJSON input on several threads and parse only the wanted keys of each line, skipping the rest unparsed. On 1M points, `points` takes 0.37 s instead of 0.67 s; with 1-minute windows, 0.56 s instead of 1.18 s; with 10-minute windows sliding every minute, 0.77 s instead of 1.41 s.
- Windowed point scans index each point once and hand its cell shares to every window it goes to, instead of copying the point into each window and indexing every copy. A 10-minute window sliding every minute over 1M points takes 0.49 s instead of 2.15 s (3.56 s with accuracy spread, now 0.49 s), and tumbling windows are about 15% faster. `EventTimeBatches` now returns each point kept once, with its `time` and, in `window_start`, its earliest window still open. Cells are keyed by latitude only when a scan completes them by latitude, so unordered and windowed scans no longer compute each new cell's southern bound.
- `EventTimeWindows` now has a `kind` (`WindowKind::Tumbling`, `Sliding` or `Session`) in place of its `size` field. `EventTimeWindows::new(size, allowed_lateness)` still makes tumbling windows.
- The "Beyond Rasters" plan moved from `docs/architecture-evolution.md` to its own deep dive, [Future Directions](docs/future-directions.md) (summarised in the README), with each input source's status (sorted point Parquet shipped, live feeds partly shipped) and directions beyond new inputs. The README also gains a [Points, Tracks and Live Feeds](README.md#points-tracks-and-live-feeds) section and states that local NTv2 grid shifts are accepted.
- Raster scans now default to `transfer="auto"`. The same call can return different cells, counts, and aggregates. Set `transfer="assign_centers"` to reproduce the previous pixel-centre behavior. PostgreSQL and the legacy Rust compatibility export wrappers retain centre assignment.

- `MultiResolutionConfig::column_band_eviction` (default `true`) lets a center-assignment scan finish cells by column band when one tile row of cells would not fit its aggregation map. The PMTiles raster exporters turn it off, because they release tiles by the latitude horizon alone and would otherwise buffer every band's finished tiles.
- A5 overlays skip per-cell edge tracing again where it cannot matter (#357). The window bound now accounts for distance to the nearest dodecahedron face centre, where A5 edges bend like `1 / d` (and only linearly through a centre); windows that contain or approach a centre keep adaptive tracing.
- Wide overlays split into column bands finish each cell once no remaining block overlaps its own rows and columns, instead of waiting for the chunk row (#356). Coverage-filtered, nested-rollup and multi-tile overlays may now use column bands within `decode_budget_bytes`; overlays with `min_mean`/`max_mean` keep full-width blocks so inclusive mean bounds stay independent of the budget.
- Faster and parallel candidate cell enumeration (`cells_in_bbox` / `cells_in_bboxes`) for `overlay` and `interpolate` transfer scans: H3 rectangles (`resolution >= 2`, `-85° < lat < 85°`) now use a direct rectangle fill (`fill_h3_rect`) instead of `geo::PreparedGeometry` DE-9IM topology graphs, large longitude spans slice and fill in parallel across `OverlapParallelism`, and ordinary `overlay` prunes absent and `AllNoData` chunk columns upfront via `RowWindow::data_col_runs`.
- Interpolation samples beyond a block's window margin (sub-cell sampling, stencils reaching into a neighbouring file) are now read within `decode_budget_bytes`. Their on-demand windows reuse chunks the block's window already decoded instead of decoding them again, span no more chunk rows than the budget the block's window leaves (and at most the fixed value count as before), and are charged to the prefetcher's budget until the block ends, which holds back its lookahead meanwhile. They are dropped at the end of each block. Results are unchanged. `PrefetchedChunkReader::charge` and `decode_budget_limit`, and `DecodeBudget::charge`, are new.
- Transfer scans (`interpolate`, overlay and ground-area overlay) now honour `decode_budget_bytes` when reading without a prefetcher (#337): blocks are planned so that the chunk rows each window reads fit the budget, counting masked and multi-band windows at their widened `f64` size. A window still reads at least one chunk row, plus an interpolation margin. A widened window's `f64` copies also come out of the prefetcher's share of the budget, since they stay resident after it recycles their raw buffers. Before, a window's chunks were held without a byte limit whenever no prefetcher ran. Results are unchanged up to floating-point summation order; a small budget only means more, smaller blocks. The test-only byte-capped chunk cache is removed.
- Ground-area overlay (`scan_ground_area_overlay`, `scan_ground_area_categorical_overlay` and the `ground_area` overlay of every engine) now runs through `TransferStream`, the driver of ordinary overlay, instead of its own block loop: its clipped spans also carry their ellipsoidal area, and `AreaAccumulator` and `CategoricalAreaAccumulator` implement `TransferAccumulator`. Results are unchanged up to floating-point summation order, as are the options it refuses. It now reads chunks as ordinary overlay does, holding only the current window's chunks, instead of a byte-limited cache.
- **Breaking (Rust API):** `crs::ntv2::Ntv2Grid` describes a whole file: its extent fields (`south`, `north`, `east`, `west`, steps, `rows`, `columns`) and `node` moved to `Ntv2Subgrid`, reached through `Ntv2Grid::subgrids()`. `CrsTransformer::Proj4` has a new `grid` field; code that builds the variant or matches it without `..` must add it.

### Deprecated

- DuckDB's `chunk_size` parameter on the continuous and categorical scans did nothing. It is still accepted so existing queries run, and is documented as ignored; the tuning tip that recommended it is removed.

### Added

- Satellite swath aggregation in Rust (`scan_swaths`), Python (`swath_to_cells`) and the CLI (`swath`). Scanline blocks support polar turns, explicit or inferred pixel footprints, quality masks, overlapping orbits and UTC composites. Python and the CLI stage blocks on temporary disk so multiple granules can be processed without retaining every pixel in memory.
- `examples/streaming/duckdb_triggers.py` (#449): windowed cell statistics from a live feed inside DuckDB 2.0, with no stream processor. Statement-level triggers with `REFERENCING NEW TABLE` fold each inserted batch of pings into per-minute `point_partial` states (`point_shares` spreads each ping over its accuracy disk), keep live counts with `MERGE`, close 5-minute windows into an outbox table with `h3_merge_partials` once the watermark (kept in its own clock table, so gaps in the feed and pings without a position are handled) passes them, and prune the state of closed windows, all in the transaction that inserts the batch. `test_duckdb_triggers_example.py` checks each window against `points_to_cells` over its on-time pings, along with rollback and bounded state; CI's pytest job builds the v1.5.6-API extension and runs it on DuckDB 2.x.
- LiDAR point clouds onto cells (#431). `scan_copc` and `copc_info` in Python, `dggs-stream-cli copc` on the command line and `dggs_stream_core::copc` in Rust read COPC 1.0 files, local or over HTTP and S3, and plain LAS and LAZ files, read sequentially. `copc_info` (`--info`) reports the LAS version, point count, octree depth and spacing, horizontal and vertical CRS and WGS84 bounds without downloading any points. A COPC scan uses the octree to skip pages and nodes outside `bbox` or deeper than `max_depth` or `target_spacing`, so an area can be previewed at a coarse level of detail; when the projection gives certified bounds it reads nodes from north to south and releases each cell once no unread node can reach it, within `aggregation_budget_mb`. `mode` aggregates `z`, `intensity`, return numbers or point `density` per cell, `classification` as categorical class fractions, or, in one pass, `canopy`: ground and canopy statistics and `canopy_height` (canopy top above mean ground, or a percentile with `canopy_quantile`). Points can be filtered by class, return, elevation range and the withheld, synthetic and overlap flags (withheld points are skipped by default). Every grid, `quantiles`, `min_count` and `partial` states for merging runs are supported; `stream=True` returns a `CopcCellsReader` (Arrow C stream) with read statistics, and the CLI writes JSON Lines or Columnar IPC. Elevations keep the file's vertical datum. See [worked example 6](docs/worked-examples.md#6-canopy-height-and-forest-structure-from-airborne-lidar--python-and-cli-on-h3), [`examples/streaming/copc_canopy_height.py`](examples/streaming/copc_canopy_height.py) and the [Polars API Reference](docs/polars-api-reference.md#point-clouds-copc--laz).
- Zarr and Kerchunk climate and weather cubes onto cells (#430). `scan_zarr` and `zarr_info` in Python, `dggs-stream-cli zarr` on the command line and `dggs_stream_core::zarr` in Rust read Zarr v2 and v3 stores (local, HTTP or S3; v3 sharding; Blosc, Zstd, gzip/zlib, bz2, crc32c, bitround, fixedscaleoffset and transpose codecs) and Kerchunk v1 / VirtualiZarr JSON references, through `zarrs`, with no Python `zarr`, `xarray` or NetCDF/HDF5 libraries. `zarr_info` lists variables, shapes, chunking, CRS, bounds and CF time units without decoding data chunks. Scans use the raster scans' transfer modes (`assign_centers`, `interpolate`, `overlay`, `mass_preserve`), `auto` resolution, every grid, `ground_area`, CF `scale_factor`/`add_offset` (`scale_offset=False` or `--raw-values` for raw values), CF `_FillValue`/`missing_value` and CF `grid_mapping`, with an analytical path for rotated-pole grids (`rotated_latitude_longitude`, `+proj=ob_tran +o_proj=longlat`). A time axis gives one row per cell and step, with CF `units since ...` times as UTC timestamps for Gregorian calendars, or is folded with `time_agg` (`mean`, `min`, `max`, `sum`, or `pool` into the continuous schema); `time_slice` and `sel` pick steps and other dimensions. `traversal` reads time bands together (`space_major`) or one step at a time (`time_major`); `auto` chooses. `stream=True` returns a `ZarrCellsReader` (Arrow C stream), and the CLI writes JSON Lines or Columnar IPC. [`examples/streaming/zarr_climate_cube.py`](examples/streaming/zarr_climate_cube.py) runs standalone. NetCDF4/HDF5 and GRIB2 files are not read directly yet. See the [Polars API Reference](docs/polars-api-reference.md#scan_zarr).
- A [Getting Started](docs/getting-started.md) guide that goes from a sample raster to cells, SQL, a join and a web map, around a 191 KB Copernicus elevation raster of Kauai in `examples/sample-data/` that the README's Quick Start also uses. A [Glossary](docs/glossary.md), "Start here" boxes on the longest pages, previous and next links at the bottom of every docs page (`scripts/docs_nav.py`), and a README troubleshooting table organized by symptom. CI runs the README and Getting Started examples marked `<!-- check -->` against the sample and compares their printed output (`scripts/check_doc_snippets.py`).
- Lines and Python bindings for polygons and lines onto cells (#428). `dggs_stream_core::geometries::line_shares` (and `line_shares_wkb`, `line_shares_into`) clips `LineString` and `MultiLineString` geometries to the cells of any grid and returns each cell's length (haversine metres) and its fraction of the line's length, the fractions summing to 1; WKB decoding (`WkbGeometry`, `wkb_to_multilinestring`, `wkb_to_geometry`, `wkb_bbox`) reads lines as well as polygons. `GeometryWeight::Length` weights a line's value by its length in each cell, and the CLI's `geometries` takes `--weight-by length`. `source::BoundedBatches` reads batches in descending order of their north bounds, checks that order while reading, and bounds the unread batches by `EvictionKey::Latitude`, so a north-to-south input completes cells as it goes. Dasymetric weighting (`CellWeights`, `with_dasymetric`) splits each polygon's total by per-cell weights, such as a raster scan's output, instead of by area; polygons that overlap no weighted cell fall back to area (`DasymetricFallback::Area`, the default) or are dropped (`DasymetricFallback::Drop`), counted by `dasymetric_fallbacks` and `dasymetric_dropped`. In Python, `geometries_to_cells(geometries, resolutions, weight_by=..., dasymetric_weights=..., stream=..., partial=...)` aggregates WKB polygons and lines in WGS84 degrees (lazily with `stream=True`, through `GeometryCellsReader`), and `geometry_shares` lists each geometry's cells and fractions. `parquet_geometry_order` reads the row-group order from a GeoParquet 1.1 `bbox` covering, and a scan warns when the file has no covering or its row groups are unsorted; `sort_geometries` writes a file sorted north to south by `ymax`, with the `bbox` covering column and `geo` metadata, out of core. Worked example: `examples/streaming/geoparquet_dasymetric.py`.
- Adaptive-resolution k-anonymity rollups (#425): `rollup_k_anonymous(data, k=..., min_resolution=..., mode=...)` in Python (`dggs_stream_core::anonymize::rollup_k_anonymous_stream` in Rust) rolls sparse cells up to coarser parents until every emitted cell holds at least `k` distinct entities (devices, users), down to `min_resolution`; cells still under `k` there are suppressed. It reads raw `(lon, lat, entity)` points, pre-indexed `(<grid>_index, entity)` rows, or its own `partial=True` output, so batches and windows merge in two stages. Distinct entities are counted exactly with `CappedEntitySet`, a mergeable set of 64-bit entity hashes that stops growing once it reaches `k`, so dense cells cost constant memory and a device seen in several batches or child cells counts once. Cell statistics (continuous with quantiles, or categorical) merge exactly from child to parent. `mode="collapse"` (the default) merges all siblings under a parent whenever any non-empty child is under `k`, so a sparse cell cannot be recovered by subtracting its siblings from their parent; `mode="preserve_dense"` keeps children at or above `k` and suppresses the sparse ones beside them. In both modes no output cell is another's ancestor (on H3 and A5, whose children cross their parent's boundary, cells kept at different resolutions can still overlap geometrically). Partials built with a smaller `k` are refused. `table.schema.metadata` records only the release policy (`k_anonymity`, `min_resolution`, `rollup_mode`); the input, output, rolled-up and suppressed cell counts and the suppressed and skipped point counts are withheld from it, so a published table cannot reveal a withheld cell's contribution, and come back only with `return_stats=True`. Worked example: `examples/streaming/anonymous_telemetry.py` and the [stream-processor guide](docs/stream-processors.md).
- `compact := 'identical'` (DuckDB; `CompactionRule::Identical` in Rust, `with_compact_identical()` in DataFusion) compacts only the sibling groups whose children all hold one identical value (every sample, every band; one shared class for categorical scans), so each child's mean, min, max, spread, quantiles and majority class can be read off the parent; only per-child `count` and `sum` are added together. Other complete groups stay as children. It works with every transfer mode. `compaction_tolerance` (DuckDB `compaction_tolerance := 0.05`, `with_compact_tolerance` in DataFusion) also compacts continuous groups whose values, across every sample of every child and per band, all lie within that distance of each other, so each child's mean, min and max are within it of the parent's; class codes are never compared by distance. DuckDB's `compact` parameter is now `VARCHAR` and still takes `true` and `false`; on the Parquet export, where it selects the column layout, `'identical'` is refused.
- `compact` (`compact_children`, DuckDB `compact := true`) now works with `transfer = 'interpolate'` and `transfer = 'overlay'` (all overlay options, continuous, categorical and multi-band), which used to refuse it. Finished cells are grouped by immediate parent, as in centre assignment: a group whose children all come out becomes one parent row merging their statistics, and groups missing a child are output as children once the unread blocks can no longer reach them, or earlier past `compaction_budget_bytes`. `transfer = 'auto'` no longer falls back to `assign_centers` for compacted scans (except `ground_area`, whose overlay does not compact, mosaics under `overlap_rule = 'average'`, whose files each emit their own record of a cell, and scans with `aggregation_budget_mb`, which only the centre kernel takes), so compacted output now gets overlay's exact edges and interpolation's filled fine cells. A compacted overlay parent's `stddev` counts the parts of a pixel split between its children as separate weighted samples. Partitioned and ground-area overlay scans still refuse compaction. See [compaction](docs/transfer-modes.md#compaction).
- Spark Structured Streaming for points in `dggs_stream.spark`: `cell_udf`, `plain_windowed_points` (SQL tumbling windows), `points_to_partials` and `merge_windowed_partials` (two-stage merge, for batch and `foreachBatch` sinks), and `stream_points_to_cells` (`applyInPandasWithState` across triggers, with RocksDB state from `configure_streaming`). All but `stream_points_to_cells` work on Spark 3.5 and 4.x; `stream_points_to_cells` needs Spark 4.0 and refuses older PySpark with an error naming the `foreachBatch` alternative, because PySpark 3.5's `applyInPandasWithState` fails on a micro-batch with several rows for one key. CI runs the streaming tests on Spark 4.0 and on PySpark 3.5.
- Polygons onto cells by area share: `dggs_stream_core::geometries::polygon_shares` (and `polygon_shares_wkb`) returns each cell a polygon overlaps at a resolution of any grid, with the polygon's area there and its fraction of the polygon's area, the fractions summing to exactly 1. `points::GeometryAggregator` aggregates batches of polygons (WKB or `geo_types`) into the point scans' output schema, through the same cell store, budget, spilling and partial states, weighting each polygon's value by its area fraction (`GeometryWeight::Fraction`: `sum` splits and conserves totals such as population) or its area in m² (`GeometryWeight::Area`: `mean` is the area-weighted average of densities, and categorical counts are class areas). The CLI's `geometries` command reads it from a WKB column of a Parquet or GeoParquet file (`--geometry`, `--weight-by`). Areas are measured on the sphere with edges straight in Lambert's cylindrical equal-area projection. Cells wholly inside a polygon take their whole area, and only the cells along its rings are clipped. Those are found by sampling the rings rather than by the grid's boundary-exact fill, which h3o runs as a geometric relate test per cell. On 1M parcel-sized polygons the CLI takes 6.9 s at H3 resolution 9; on 20k 64-vertex tracts, 1.3 s at resolution 7 and 17 s at resolution 9 (7.1M cells). Input is unordered: every cell completes at the end. Sorted streaming, lines and the Python bindings followed in #428 (above); DuckDB bindings are still to do. Polygons are indexed in parallel windows that hold at most the aggregator's share window (aggregation budget / 128, capped at 2^20 shares) plus one polygon per thread, however polygon sizes vary, so a run of large footprints cannot queue gigabytes of shares before the cell store's budget is checked.

- Sliding and session windows for point scans, in core (`EventTimeWindows::sliding`, `EventTimeWindows::session`), Python (`points_to_cells(..., slide=...)`, `session_gap=...`) and the CLI (`--slide`, `--session-gap`). A sliding window aggregates each point in every window holding it, and a point is late only once all of them have closed. Sessions are per cell: a run of the cell's points each less than the gap after the one before, with `window_end` the last point plus the gap. A late point between two sessions within the gap of both joins them, and a session closes once the watermark passes its end. Session scans drop points earlier than the watermark and hold open sessions in memory without spilling.
- DuckDB point functions: `point_shares(lon, lat, resolution [, accuracy [, grid [, model, samples]]])` returns each point's cells and fractions as `STRUCT(cell, fraction)[]`, spread over the accuracy radius when there is one (a NULL accuracy places the point at its coordinate). The aggregates `point_stats` and `point_class_stats` (value or class, optional weight) give the continuous and categorical cell statistics of `h3_merge_partials` and `h3_merge_categorical_partials`, and `point_partial` / `point_class_partial` give their mergeable states. `UNNEST` the shares and `GROUP BY` cell (and `time_bucket` for windows) to aggregate points in SQL; results match `points_to_cells`.
- `dggs-stream-cli points` and `point-shares`: points from a Parquet file, an NDJSON file or NDJSON on stdin onto cells, with values, weights, categorical classes, accuracy spreading, quantiles, `--partial` states and `--order north_to_south`. `--time` with `--window` and `--allowed-lateness` runs tumbling event-time windows; Parquet TIMESTAMP (including INT96), DATE and numeric times, signed or unsigned integer columns, and NDJSON seconds or RFC 3339 strings are read, and `window_start`/`window_end` are epoch milliseconds. NDJSON is read in batches of what has arrived and JSON Lines output is flushed per batch, so a live feed's windows are written as they close.

- `points_to_cells` in Python (#378): aggregates WGS84 point events (GPS fixes, geolocated requests) onto H3, A5, S2 or HEALPix cells at several resolutions, in the raster scans' continuous or wide categorical schema, with optional values, weights, quantiles and a `min_count` threshold. An `accuracy` column (radius in metres) spreads each point over the cells its position error reaches, uniformly over the disk or as a circular normal whose 68% circle is the radius, so a cell gets the expected share of the point inside it. Arrow streams are read one batch at a time. With `order="north_to_south"` (input sorted by latitude, checked as it is read), cells complete while the input streams, by the raster scans' latitude rule. `stream=True` returns a `PointCellsReader` that computes each batch when asked for, so completed cells reach the caller while the input is read. The core is `dggs_stream_core::points::PointAggregator` (`run`, or `next_output` to pull batches), reached from Python through the `dggs_stream_py_points_*` reader exports; `ArrowArrayStream::for_each_batch`, `read_schema`, `next_batch` and `into_batches` read a stream without collecting it.
- `point_shares` in Python (#378): each point's cells and fractions before aggregation, one row per point, resolution and cell, for engines with their own state (stream processors' windows) to sum per cell. Spread points use `points_to_cells`' accuracy spread; `keep` carries input columns along. The core is `dggs_stream_core::points::point_shares`, reached through `dggs_stream_py_point_shares`.
- `points_to_cells(partial=True)`: adds the `partial_state` column of partitioned raster scans, so runs over parts of the points (parallel windows, backfill days) combine with `merge_partials` into the single-run result, with `min_count` applied after the merge.
- Streaming integration guide ([Stream Processors](docs/stream-processors.md)) and examples (#378): a micro-batch Kafka consumer whose results are exactly-once through one sink transaction per batch (partials, offsets, per-partition watermarks, quarantined records), and PyFlink jobs for plain cells, accuracy spread via `point_shares`, and quantiles via partial states merged per cell. Tests check each windowed result against a batch run over the window's points, including a replay after a crash and different poll boundaries and partition interleavings.
- `enrich_points` and `CellLookup` in Python (#378): tag points with the statistics of their cells from a raster scan's output (land cover, population, elevation). Plain points get exactly their cell's values; points with an accuracy radius get each statistic combined over the cells they may lie in, weighted by their fraction in each (weighted means; a weighted class mix with its majority class for categorical scans; the largest-weight value otherwise), with an optional coverage column. `CellLookup` is built once and applied batch by batch, as in the PyFlink enrichment UDF of the stream-processor guide.
- `sort_points` and `parquet_point_order` in Python (#378): `sort_points` writes point Parquet (a file, a directory, a list of files or a table) sorted by latitude from north to south, so `points_to_cells(..., order="north_to_south")` completes cells while it reads. Input larger than `memory_mb` is sorted out of core: a latitude histogram, then bands of about half the budget in spill files, each sorted in memory and split again if one bin alone is too large. Equal latitudes keep their input order, rows without a finite latitude come last, every column and the schema metadata (GeoParquet's `geo`) are kept, and with pyarrow 15 or later each row group declares the sort order. `parquet_point_order` reads a file's order from its metadata: declared sorted, proven unsorted by row-group statistics, or unknown. The point functions (`points_to_cells`, `point_shares`, `enrich_points`) now take Parquet paths, reading only the columns they use; `points_to_cells` checks the order first, raising at once for `order="north_to_south"` on a file proven unsorted and warning when a file declared sorted is scanned without `order`.
- `track_cells` in Python (#378): track interpolation for sparse pings (AIS, low-rate GPS). Consecutive fixes of each track are joined by the great circle between them, at constant speed, and the result is one row per stay in a cell: when the path entered and left it, the time and distance in it, and whether it crossed in and out, so time in cell and transits per cell count the cells between fixes. `max_gap` keeps tracks from being joined across long silences. Calls on [previous fix, new fix] add up to the whole track, so a stream processor needs only each device's previous fix in keyed state; the stream-processor guide has a PyFlink job.
- `stay_points` in Python (#378): stay-point detection, the scan of Li et al. (2008). Runs of consecutive fixes within a radius (great-circle metres) of the run's first fix for at least a minimum time become stays, one row each with arrival and departure times, duration, fix count, centre and, optionally, the centre's cell. `max_gap` ends a run at a long silence. With `pending=True` each track's last run is handed back undecided, to be passed again with the next fixes; the stays of every call add up to one call over the whole track, so a stream processor keeps only those fixes in keyed state, as the PyFlink job in the stream-processor guide does. The scan is `dggs_stream_core::stays::find_stays`, reached through `dggs_stream_py_stays`.
- `points_to_cells` keeps open cells within a memory budget (#378): cells live in the raster engine's horizon maps and spill runs instead of a separate hash map, so when they outgrow `aggregation_budget_mb` (Python; `PointsConfig::aggregation_budget_bytes` in Rust, default 64 MiB as for raster scans) the largest resolution is written to a sorted run on disk and merged at the end. Unordered points with many distinct cells no longer grow memory without bound. A spilled resolution completes its cells only at the end; with `order="north_to_south"` the others keep completing as the input is read. Spill merges add floating-point sums in a different order, so with fractional weights a weighted count exactly at `min_count`, or a weighted quantile rank exactly on a bin boundary, can differ from an in-memory run, as with `merge_partials`; this is documented under `points_to_cells`. The output schema metadata (and `PointCellsReader.spill_runs`) counts the runs. Cells left at the end now come out in batches of about 8,192 rather than one batch.
- Tumbling event-time windows for point scans: `points_to_cells(time=..., window=..., allowed_lateness=...)` in Python aggregates a live feed, read in arrival order, per window and emits each window's cells (with `window_start` and `window_end`, int64 for integer times or the original timestamp type) as soon as the watermark (the latest time read minus the allowed lateness) passes its end. Points whose window had already closed are dropped and counted (`late_points`), judged point by point so the result does not depend on batching. In Rust: `source::EventTimeBatches` and `EventTimeWindows`, a new `EvictionKey::EventTime`, and `points::WindowedPointAggregator`. Windows for timestamps are in seconds, converted exactly to the column's ticks.
- The raster reader of `interpolate` and `overlay` scans is behind `ChunkSource`: `dggs_stream_core::source::TransferBlocks` returns each planned block with the window its transfer mode reads (`TransferChunk`), owns the per-tile prefetcher and chunk cache, and bounds the blocks not yet read by the northernmost latitude their cells can reach (`EvictionKey::Latitude`). `TransferStream` reads its blocks, windows and horizon from the source alone (`TransferStream::source`), so every raster and point scan now reads through the trait. Results are unchanged.
- The raster reader of center-assignment scans is behind `ChunkSource` (#378): `dggs_stream_core::source::RasterChunks` returns a mosaic's decoded chunks in batches with bounds on the unread ones, in the mosaic's eviction space (`EvictionKey::Latitude`, and the new `RasterRows` and `ColumnBands`). `MultiHorizonStreamer` reads its chunks and horizon from it. Results are unchanged.
- A port-call and lane-traffic worked example in the [stream-processor guide](docs/stream-processors.md#worked-example-port-calls-and-shipping-lanes) (#378): AIS stays become port calls and anchorage waits (`stay_points`, with harbour polygons filled by `polygon_to_cells`), and AIS tracks give vessel-hours, transits and vessels per cell, including cells no fix lands in (`track_cells`). `examples/streaming/vessel_traffic.py` runs on its own synthetic AIS, and its `VesselStreams` does both one batch at a time without a stream processor, matching one batch run.
- A streaming enrichment worked example in the [stream-processor guide](docs/stream-processors.md#worked-example-wildfire-hazard-alerts) (#378): wildfire hazard classes (categorical overlay) and population (mass-preserving overlay) become one H3 resolution-9 lookup table, and a PyFlink job tags each ping with its high-hazard share, majority hazard class, people and coverage through a ROW-typed vectorized UDF, then raises alerts and counts exposure per minute. `examples/streaming/wildfire_lookup.py` and `pyflink_wildfire.py`, with a figure (`assets/example_stream_wildfire.svg`) and tests against `enrich_points` and a batch run.
- `dggs_stream_core::source`: the `ChunkSource` trait from "Beyond Rasters" in `docs/architecture-evolution.md` (ordered chunks, a bound on the chunks still unread, and an `EvictionKey`), with `PointBatches` as its first implementation. `PointAggregator::run` consumes any source of point batches. The raster reader is not yet behind it.
- Detailed `RunProfile` breakdown for `overlay` and `interpolate` transfer scans: `kernel` now reports measured sub-phases (`window_load`, `cell_list`, `worker` with summed worker wall and CPU time, and `reduce_finish`), `cells_skipped` counts all-NoData cells fast-skipped during overlay, and `peak_active_bytes` and `peak_decoded_bytes` are populated from `TransferStream` pending state and `ChunkCache`.
- Illustrations of the transfer modes in the documentation: the same pixels under `assign_centers`, `interpolate` and `overlay` (README and [Transfer Modes](docs/transfer-modes.md#choosing-a-mode)), sub-pixel against sub-cell `sampling`, the four interpolation kernels' stencils and how each reconstructs a step, the overlay modes (weighted, touch count, mass-preserving, ground area, class areas and valid coverage) on one pair of cells, how overlay traces curved cell edges to 1/64 px, and, in [Grids](docs/grids.md), the `auto`/`auto±N` resolution ladder and how each grid meets the poles and the antimeridian, the polygon-fill containment modes (also in the SQL reference), and, in [CRS](docs/crs-and-projection.md#bounding-boxes-and-pruning), why bbox-pruning bounds must enclose a chunk's whole footprint, a figure for the README's worked example (tracts joined to land cover on H3, forest share on hexagons a third of a pixel, canopy within 100 m of a home), figures for worked examples 1 (A5 wetland class areas, change per cell, protected land by centre), 2 (H3 flood overlay, parcels joined on the cell id, roads joined on shape), 3 (S2 roll-up, sub-basins, snow-cover bounds) and 4 (HEALPix rings, coastal cells, city-scale interpolation), and charts of centre assignment's speed and of each mode's accuracy against overlay by pixels per cell (the accuracy chart reads its data from the doc's tables), and how sub-cell samples improve a smooth field's cell mean and give fine cells class shares ([Super-Sampling](docs/super-sampling.md)). `scripts/generate_transfer_figures.py` draws them from computed overlaps and the engine's kernel weights.
- Local NTv2 datum grids in CRS overrides (#129): a PROJ string may name one local NTv2 (`.gsb`) file with `+nadgrids=<file>`, for example `+proj=longlat +datum=NAD27 +nadgrids=/data/ntv2_0.gsb`, in every engine. The grid shifts coordinates from the definition's datum to its target datum, taken as WGS84 as PROJ does. The file is read and checked before scanning, including that its source ellipsoid matches the definition's and its target ellipsoid is WGS84 or GRS80. Files with several or nested subgrids are supported, with PROJ's subgrid selection, and the results match PROJ 9.8.1 to 1 mm. Points outside the grid count as transform failures (or stop a `strict_transforms` scan), bbox and mosaic pruning fail open, transfer modes plan blocks with the grid's largest shift as a margin, and the grid's content is part of the partition fingerprint. Grid files are read the way the raster was opened: through DuckDB's file system, and so under its `allowed_directories` and other access settings, while `dggs_stream_use_duckdb_fs` is on (#333), and otherwise from the local file system. `CrsTransformer::from_crs_or_epsg_with` and `from_proj_string_with` take the `RemoteSourceFactory` to read a grid through, `GeoTiffStreamReader::remote_source_factory` returns the one a raster was opened through, and `RemoteSourceFactory::id` identifies a factory and its clones, which share the grids they read. Grids are never searched for or downloaded; optional grids (`@name`), grid lists and other formats are rejected, as is `+datum=NAD27` without a grid. `crs::ntv2::Ntv2Grid` reads files with several subgrids (`subgrids()`, `subgrid_at`, `digest`, and the header's ellipsoid axes), and `CrsTransformer::datum_grid` returns the grid a transformer applies. See [Grid shifts](docs/crs-and-projection.md#grid-shifts).
- One interface for DuckDB and Python. The same names and options now work in both:
  - `raster_to_cells(path, resolution := ..., grid := ..., kind := ...)` in DuckDB scans any grid and either kind of raster and returns the same rows as the matching `{grid}_raster_{continuous,categorical}_aggregate` function, which stays as a shorthand. Python's `raster_to_cells` is `read_raster` under the same name.
  - `kind` (`'continuous'`, `'categorical'` or `'auto'`) says what the pixel values hold, on `raster_to_cells`, `h3_raster_to_parquet` and `h3_raster_to_pmtiles` (and their grid variants) in DuckDB, and on `scan_raster`, `read_raster`, `RasterArrowStream`, `profile_raster`, `raster_to_parquet` and `raster_to_pmtiles` in Python. `'auto'` decides from the raster header: float values or a GDAL scale/offset are continuous, a colour palette is categorical, and any other integer raster is an error asking for one of the two (`dggs_stream_core::kind`). With `kind` given, an option that only the other kind reads (for example `remap` on a continuous scan) is an error instead of being ignored. `categorical` stays as the older spelling; contradicting `kind` is an error.
  - Grid-generic scalar functions in DuckDB with the Python helpers' names and argument order: `lonlat_to_cell`, `cell_to_string`, `string_to_cell`, `cell_is_valid`, `cell_to_lat`, `cell_to_lng`, `cell_resolution`, `cell_to_parent`, `cell_to_wkb`, `cell_to_geometry` and `polygon_to_cells`, each with an optional trailing grid argument (H3 by default). `h3_lonlat_to_cell` fills the one gap in the per-grid set.
  - Option names line up: Python accepts `formula` (DuckDB's name; `spectral_formula` still works), `workers`, `decode_workers`, `fetch_workers` and `scale_offset`; DuckDB accepts `aggregation_budget_mb`. `dggs_stream_core::scan_options` lists the shared options and, with a reason, the few that only one binding has; tests on both sides fail when a binding gains an option the other lacks.

## [0.8.0] - 2026-12-02

- **Breaking (PMTiles viewer server):** `pmtiles_viewer/server.py` listens on `127.0.0.1` by default instead of every interface, because it serves the whole repository without authentication (#323). Pass a host to reach it from other machines (`server.py 8080 0.0.0.0`); the Docker examples and `docker-compose.yml` do.
- **Breaking:** partial-state magic is now `DGGP` instead of `RH3P`; regenerate saved partial states, including Python and Spark overlay partials, and use matching releases across workers. State layout and version are unchanged.

- **Breaking (binary IPC and partition files):** the eight-byte headers are now `DGGSIPC1` and `DGGSPRT1`, replacing `RH3IPC01` and `RH3PART1`. Regenerate old files and update readers and writers together. Payload layouts are unchanged; legacy headers are rejected.
- **Breaking (DuckDB export summaries):** `total_hexagons` is now `total_cells` and `hexagons_per_sec` is now `cells_per_sec` for all grids. Update SQL projections and clients consuming these summaries.
- **Breaking (Rust, DuckDB crate):** the categorical table-function callbacks in `dggs_stream_duckdb::functions::categorical_table_function` (also reachable through the `dggs_stream` facade) were renamed: `raster_h3_categorical_bind` → `h3_categorical_bind`, `raster_h3_categorical_init` → `h3_categorical_init`, `raster_h3_categorical_init_local` → `h3_categorical_init_local` and `raster_h3_categorical_scan` → `h3_categorical_scan`. Rust code that registers or calls these callbacks directly must use the new names. SQL function names are unchanged.

### Added

- Categorical ground-area scans (#129): class fractions by retained ground area rather than pixel count, for single-band, north-up EPSG:4326 rasters. `scan_ground_area_categorical` (center assignment) and `transfer::scan_ground_area_categorical_overlay` (weighted overlay) give each cell's pixel count and the area of each class in m² (`CategoricalAreaAccumulator`, partial state kind 4), with the optional remap, `min_count` on pixels and `min_majority_fraction` on the area share. `GroundAreaBatchReader::open_categorical` streams `categorical_ground_area_schema` (`pixel_count`, `retained_area_m2`, `majority_class`, `majority_area_m2`, `majority_fraction`, `unique_classes`, `class_areas_m2` as JSON); partitioned center scans merge with `PartialScanKind::GroundAreaCategorical`. The CLI accepts `--ground-area --categorical`, including partition files that `merge` recognises from their headers. The ground-area overlay is now generic over its statistics. DuckDB's `h3_raster_categorical` takes `ground_area := true`, with `h3_merge_categorical_ground_area_partials(partial_state [, decimals])` for partitions; Python's `RasterArrowStream`, `scan_raster` and the Spark data source accept `ground_area=True` with `categorical=True`, and `merge_partials` and `dggs_stream_merge` merge their partitions, filling whichever of `categorical` and `ground_area` is not given from the scan's columns or, for key-only projections, the partial states. Categorical ground-area overlay refuses class IDs of 2^53 or more in magnitude, which its f64 windows cannot tell apart (center assignment reads them exactly).
- A headless browser test for the PMTiles viewer (#305): `cd pmtiles_viewer/debug && npm test` loads `index.html` in Chromium through Playwright against a small committed archive served by `server.py`, and checks that it uses the archive's declared layer, renders cells and logs no errors. CI runs it when `pmtiles_viewer/**` changes. It replaces the Puppeteer and MVT scripts that `CONTRIBUTING.md` listed but the repository never contained.
- The Spark data source takes `ground_area` (#294): `spark.read.format("dggs_stream").option("ground_area", "true")` scans ground-area center partitions, and `dggs_stream.spark.merge_partials(..., ground_area=True)`, `dggs_stream.spark.read(..., ground_area=True)` and the `dggs_stream_merge` SQL table function (which recognises the ground-area columns) merge them into the single scan's rows.
- `transfer = "interpolate"` with sub-cell `sampling` reads every stencil sample that a block's window does not hold, instead of falling back to the centre sample or refusing the scan (#232). Under the `first` and `cutline` overlap rules each sample comes from the mosaic file that owns its point, so with `nearest` cells at file edges and in overlaps match a single raster composed by the same rule (wider kernels repeat each file's edge pixel). Stencils reaching more rows than the window margin holds (very wide rasters with coarse cells), and polar stencils reaching the unread middle of a 360° raster's seam window, are read on demand too. Such cells are evaluated serially after the rest of their block, through a separate chunk cache, so results do not depend on the worker count. Under `average`, whose records are per file, stencils reaching another file still fall back to the centre sample.
- `transfer = "interpolate"` wraps across the west/east seam of a north-up lon/lat or Web Mercator raster spanning exactly 360° of longitude (other global projections, such as EPSG:6933, still clamp). Blocks near either edge also read the columns their stencils reach at the other edge (the chunks in between stay undecoded, so antimeridian bboxes still prune), sub-cell `sampling` stencils and kernel taps wrap instead of clamping, and seam cells keep their full sample count and intra-cell spread (`stddev`, `min`, `max`) rather than falling back to a single centre sample. Single-point interpolation near the seam now blends both edges too. Stencils reaching into another mosaic file, or near a pole into the unread middle of a seam window, still fall back to the centre sample.
- Partitioned ground-area center scans in core: `scan_ground_area` accepts `MultiResolutionConfig::partition`, and `GroundAreaKernel::partial_merger(&config)` merges boundary-cell `AreaAccumulator` states, applying `min_count` and the area-weighted mean filters after the merge. Ground-area overlay still rejects partitions.
- Partitioned ground-area center scans end to end. `GroundAreaBatchReader` accepts `MultiResolutionConfig::partition` and appends the nullable `partial_state` column (the projection must keep the cell index and `resolution`); `columnar::merge_partial_batches_for` takes an explicit `PartialScanKind` (`Continuous`, `Categorical`, `GroundArea`) and returns the kind's schema even for empty input, with `merge_partial_batches` kept as its two-kind form. The CLI writes `ipc --ground-area --partition` files that `merge` combines (the partition header records `ground_area`); DuckDB accepts `ground_area := true, partition := ...` with the new `h3_merge_ground_area_partials(partial_state)` aggregate; Python accepts `RasterArrowStream(..., ground_area=True, partition=...)`, `plan_partitions` (one plan serves every scan kind, so it takes no `ground_area`), and `merge_partials(..., ground_area=True)`. Sedona, which has no ground-area scans, re-exports the new merge API. Ground-area overlay partitions stay rejected, and `transfer = "auto"` resolves to center assignment for a partitioned scan. Merged results match the single scan.
- Renamed grid-generic Rust APIs away from H3-specific names: `compact_h3_children` is now `compact_children`, `compute_cell_south_lat` is now the explicit `compute_h3_cell_south_lat`, PMTiles property/method identifiers use cell terminology, profiling fields use `index_*`, and the duplicate `MultiResolutionConfig::compact` field was removed. SQL function names and output column names are unchanged.
- CLI raster scans and exports accept `--overview auto` for approximate COG previews with center assignment and interpolation. Native pixels remain the default.
- Named automatic resolutions `auto-finer` (the largest mean cell area at most the ground pixel area) and `auto-coarser` (the smallest at least it), both including an exact match, in every engine that accepts `auto` (`ResolutionSpec::Directional` in core). A grid that cannot meet the bound is an error naming the pixel area and the grid's cell-area range.
- `PmtilesExportSummary::capped_cells` reports the `(cell, zoom)` pairs skipped by the per-cell tile cap, which `ExternalFeatureExport`, `PmtilesTiler::export_features` and the Parquet transcoder previously wrote only to the archive metadata (`cells_over_tile_cap`). Code that builds the summary with a struct literal must add the field. `convert_to_pmtiles` prints the count when nonzero.
- CLI `polyfill` writes GeoJSON polygons as feature-to-cell JSON Lines on H3, A5, S2 and HEALPix.
- CLI `parquet --compression` selects Snappy, Zstandard, raw LZ4, gzip, Brotli or uncompressed output for ordinary, multiband and parent-partitioned files.
- Opt-in `transfer = "auto"` (`TransferMode::Auto` in core, `--transfer auto` in CLI, `transfer="auto"` in Python/Polars/DuckDB/Sedona): inspects local ground pixel size against requested cell areas and runs bilinear `interpolate` for continuous scans whose cells are all smaller than a pixel, and weighted `overlay` otherwise, including categorical scans at every ratio and `ground_area` and `bands` scans, which can't interpolate. Centre assignment is chosen only where an option needs it (`compact`, `spectral_formula`, partitioning) or for cells over 500 km across. With a non-`center` `sampling`, which `overlay` refuses, cells finer than the pixels run `interpolate` with sub-cell samples (`nearest` for categorical scans) and larger cells `assign_centers` with sub-pixel samples; `valid_coverage_threshold` and `histogram_weight="area"` keep overlay. The thresholds come from `benchmarks/benchmark_transfer_modes.py` on H3, S2, A5 and HEALPix: between 1 and 16 pixels per cell, centre assignment was 2.2–3.9× faster than overlay at about one pixel per cell, but left up to 26% of the cells empty and put cell areas 4–38% off.
- `benchmarks/benchmark_transfer_modes.py` with the `transfer_compare` core example times centre assignment, sub-pixel and sub-cell sampling, overlay, interpolation and `auto` across cell-to-pixel ratios, for continuous and categorical scans, and scores each against weighted overlay and, with `--field-reference`, against the test field's true cell means. Results are in [Transfer Modes](docs/transfer-modes.md#comparing-the-modes).
- Rust CLI library direct raster exports accept shared `RasterExportOptions` through `export_raster_to_parquet_with_options` and `export_raster_to_pmtiles_with_options`; the existing positional and `with_config` functions remain compatibility shims.
- Rust core exposes grid-neutral `POLYGON_TO_CELLS_MAX_CELLS` for the polygon-fill output budget; `H3_POLYGON_TO_CELLS_MAX_CELLS` remains a compatibility alias.

- Ordinary and ground-area overlay adaptively trace native grid edges in raster pixel coordinates before clipping on all four grids. Cells with a pole vertex keep their straight pole sides but trace the rest, so a polar cell no longer counts pixels between its chord and the curve its non-polar neighbour follows.

- Python and Polars scans accept `ground_area=True, transfer="overlay"` for partial-pixel ellipsoidal areas and density totals on all four grids.

- DuckDB continuous scans accept `ground_area := true, transfer := 'overlay'` to integrate valid partial-pixel areas and densities on all four grids.

- Spark and Python partitioned scans support single-band continuous weighted overlay. Workers finalize H3 cells whose WGS84 footprints are clear of other partitions. Boundary cells receive valid coverage and statistics filters after merging. With a caller-persisted Spark DataFrame, only partial rows enter the exchange.

- Rust core `scan_ground_area_overlay` integrates densities over clipped pixel footprints on north-up, single-band WGS84 rasters.

- The H3 CLI GeoParquet export accepts `--partition-by-parent-res R` to write a Hive-partitioned dataset for parent-filtered queries.

- Python and Polars `RasterArrowStream`, `read_raster` and `scan_raster` accept `ground_area=True` for ground-area-weighted center scans of one north-up, single-band EPSG:4326 raster, with `pixel_count`, `retained_area_m2`, `area_weighted_sum` and `area_weighted_mean` columns. A `bbox` that misses the raster is an error.

- Fine-resolution overlay scans can project and clip cells in parallel when `aggregation_workers` is set to two or more. The default stays serial.

- Rust core `GroundAreaBatchReader::open_mosaic` runs a ground-area scan over a prepared single-raster mosaic, so callers that already indexed the raster's chunks do not index them again. DuckDB `ground_area` scans use it.

- DuckDB continuous raster table functions accept `ground_area := true` for ellipsoidal area-weighted center scans on all four grids.

- CLI IPC and JSONL scans accept `--ground-area` for continuous center assignment on north-up, single-band EPSG:4326 rasters. The output includes valid pixel count, retained square metres, area-weighted sum and mean.

- Python and Polars scans accept `aggregation_budget_mb` and `decode_budget_mb` in whole MiB. The decode budget applies in every transfer mode; the aggregation budget applies to centre assignment and is refused with any other mode, including when `transfer="auto"` resolves to one for the raster and resolution.

- Rust core `scan_ground_area` streams continuous statistics weighted by each valid pixel's ellipsoidal footprint, assigned by pixel center, for single-band north-up EPSG:4326 GeoTIFFs on H3, A5, S2 and HEALPix. Records carry valid pixel count, retained area in m², the area-weighted sum and mean. Weighted statistics that overflow, within a window or after cells merge, fail the stream. Partitioned scans are not supported.

- The DuckDB direct Parquet exporters for H3, A5, S2 and HEALPix accept `bands` for wide continuous output.

- Python and CLI Parquet exporters can stream selected raster bands into a single GeoParquet file with the multi-band scan schema and per-band nulls.

- Multi-band overlay shares pixel–cell intersections across selected bands. Each band has its own valid coverage and statistics. Mass-preserving overlay conserves each band’s valid pixel sum.

- Rust, CLI, DuckDB, and Python/Polars overlay scans support a minimum valid coverage fraction. Ordinary overlay now buffers overlaps one cell at a time to reduce peak memory when cells span many pixels.

- CLI IPC and JSONL, DuckDB, and DataFusion/SedonaDB now expose multi-band continuous scans. Select bands in order or request all bands for one row per cell with band-prefixed statistics.

- The Rust core can aggregate selected bands of one interleaved or band-separated GeoTIFF in a single pass with `MultiBandStreamer`. Each cell carries continuous statistics in the requested band order. Python and Polars expose the same ordering through `scan_raster(..., bands=[3, 1])`.

- **Google S2 and HEALPix grids** alongside H3 and A5 in core (`GridKind::S2`, `GridKind::Healpix`), DuckDB and the CLI. S2 cells are cube-face quadrilaterals at levels 0–30, identified by the 64-bit S2 cell id (the top bit can be set, so columns are `UBIGINT`). HEALPix cells are equal-area quadrilaterals of the nested scheme at depths 0–29, identified by their NUNIQ id `4 * 4^depth + nested_pixel`. DuckDB: `s2_raster_continuous_aggregate` / `healpix_raster_continuous_aggregate` (aliases `{grid}_raster_continuous`, `read_raster_{grid}`, `raster_to_{grid}`, `raster_{grid}`), the matching `{grid}_raster_categorical_aggregate`, `{grid}_raster_to_parquet` and `{grid}_raster_to_pmtiles`, and the scalars `{grid}_to_string`, `string_to_{grid}`, `{grid}_to_lat`, `{grid}_to_lng`, `{grid}_get_resolution`, `{grid}_is_valid` (alias `{grid}_is_valid_cell`), `{grid}_to_wkb`, `{grid}_to_geometry` / `{grid}_cell_to_geometry`, `{grid}_cell_to_parent`, `{grid}_lonlat_to_cell` and `{grid}_polygon_to_cells`. Their output columns are `{grid}_index` / `{grid}_hex`, and the H3 functions also take `grid :=`. CLI: `--grid h3|a5|s2|healpix`, with `-r` checked against the grid's range. Core: `scalar_ops::grid_*` helpers and `grid_polygon_to_cells_wkb_into`; S2 and HEALPix polygon fills test cells against the polygon in lon/lat degrees.
- **Every grid in every engine.** `grid` (`h3`, `a5`, `s2`, `healpix`) is now available in the Python package (`scan_raster(..., grid=)`, `read_raster`, `merge_partials`, `raster_to_parquet`, `raster_to_pmtiles`, `parquet_to_pmtiles(cell_column=, grid=)` and scalar helpers such as `lonlat_to_cell`, `cell_to_parent`, `polygon_to_cells`), in DataFusion / SedonaDB (`{a5,s2,healpix}_raster_{continuous,categorical}_aggregate`, a grid-name argument on every table function, per-grid scalar UDFs under DuckDB's names, `{grid}_polygon_to_cells`, `{grid}_lonlat_to_cell`, spatial pushdown, and `COPY ... TO '*.pmtiles'` detecting `{grid}_{index,hex}` columns with `grid` / `cell_column` options) and in PostgreSQL (`{grid}_raster_*_aggregate` SRFs and the scalar set per grid). Cell columns are `{grid}_index` and `{grid}_hex` everywhere. PostgreSQL keeps cell ids as `bigint`, the signed reading of the id's 64 bits (S2 ids on faces 4 and 5 and half of A5's are negative); the conversion is lossless and the hex text is the unsigned id.
- `GridSpec` (`GridKind::spec()`): one table of each grid's properties and invariants (names, resolution range, base cells, aperture, equal-area and sign-bit flags, edge model for latitude bounds, pole model, row-space eviction support, PMTiles zoom model, cell-radius bound, polygon-fill engine, Parquet index annotation). Pipeline stages read it instead of matching on grid variants. `GridKind::wgs84_bbox`, `GridKind::base_cells_into` and `GridSpec::max_cell_diameter_km` are new.
- **Automatic resolution.** `auto` picks the resolution whose mean cell area is closest (in ratio) to the raster's ground pixel area, measured at the raster's centre through its geotransform and CRS; `auto+N` is the N-th resolution with cells smaller than a pixel and `auto-N` the N-th with cells at least pixel-sized (equality counts as coarse), so `auto+1` never overshoots when `auto` already landed under a pixel; past the grid's range the choice clamps, and an empty side is an error. CLI `-r auto`, DuckDB `resolutions := 'auto'`, Python `resolutions="auto"` and `auto_resolution()`, DataFusion `'auto'` argument, PostgreSQL `{grid}_auto_resolution(path [, offset [, crs]])`. Core: `dggs_stream_core::resolution`.
- **Transfer modes.** `transfer` chooses how pixels map onto cells, independently of the grid. `assign_centers` (the default) is the existing single-pass kernel and is unchanged. `interpolate` gives each cell whose centre lies on the raster the value interpolated there (`interpolation`: `nearest`, `bilinear`, `bicubic`, `lanczos`), for cells finer than the pixels. `overlay` aggregates, for each cell, the pixels it overlaps, weighted by the exact overlapped fraction of each pixel (`overlay_weighted := false` counts every touched pixel once); `mass_preserve` normalises each pixel's weights so the `sum` column adds up to the raster's total. Both walk the raster in bands of rows and hold one band plus the cells open across band edges. Available in core (`MultiResolutionConfig::transfer`, `dggs_stream_core::transfer`), the CLI (`--transfer`, `--interpolation`, `--overlay-weighted`, `--mass-preserve`), DuckDB (named parameters of the same names), Python / Polars (keywords on scans and exporters) and DataFusion / SedonaDB (`with_transfer`, `'transfer=overlay'`-style arguments, binding keywords). Categorical scans take `overlay` and `interpolate` with `nearest`. In `overlay` a `bbox` selects pixels by their centres, as the default mode does, so cells larger than the box are kept; cells with a diameter bound above 500 km (the coarsest two or three resolutions of each grid) take whole pixels by centre, since their edges are far from straight in pixel space. Both modes treat zero-alpha pixels as missing, as the default mode does. Not combinable with partitions, compaction, spectral formulas or sub-pixel sampling; PostgreSQL does not expose them yet.
- **Histograms.** `HistogramSpec` (`dggs_stream_core::histogram`, `MultiResolutionConfig::set_histogram`) describes a per-cell histogram of a categorical scan: its classes (`values`: one per pixel value; `N:min:max`: N equal bins; `e0,e1,...`: explicit bin edges, for continuous rasters), the weight of a pixel (`count`, or `area`: the overlapped area in pixels, which runs the `overlay` transfer mode) and a normalisation (`none`, `fraction`, or `density`, bins only). A binned histogram streams through the categorical kernel with bin indices as classes (calibrated values are binned; a bin holds `lower <= v < upper`, the last also its upper edge; values outside the edges are not counted), so it keeps the single-pass memory profile, and at most 4096 bins are accepted. With a spec the wide format's `histogram` column is a list of structs, `{class, weight}` or `{lower, upper, weight}` with every bin listed, instead of JSON text: a nested column type in the columnar layer (`ArrowDataType::ValueHistogram` / `BinHistogram`, `ColumnArray::Histogram`) carried by the Arrow C Data Interface, the IPC stream and JSON Lines. Engines: CLI `--histogram`, `--histogram-weight`, `--histogram-normalize` (`ipc` and `jsonl`; implies `-c`); Python / Polars `histogram=`, `histogram_weight=`, `histogram_normalize=` (a `List(Struct)` column); DataFusion / Sedona `'histogram=...'` option strings on the categorical table functions and `CategoricalRasterTableProvider::with_histogram` (a `List<Struct>` column); DuckDB `histogram :=`, `histogram_weight :=`, `histogram_normalize :=` on the categorical function, whose `histogram` column stays `VARCHAR` and holds the spec's histogram as JSON (`{"class": weight}` or `[[lower, upper, weight], ...]`). Not available in the Parquet / PMTiles exports (their files have no histogram column), partitioned scans or PostgreSQL. Area weights need a weighted overlay: `overlay_weighted=false` is refused.
- **Runtime profile.** Opt-in telemetry of a scan (`dggs_stream_core::run_profile`, set through `MultiResolutionConfig::profile`): wall time summed over worker threads, and CPU time where the platform reports per-thread clocks, for `fetch`, `tiff_decode`, `kernel` (split into `crs_transform`, `grid_index` and `accumulate` on the pixel-centre path; the split is a sampled estimate), `horizon` (with `spill`), `stall` and `serialize` (Parquet / PMTiles), with pixels read, samples indexed, cells emitted, chunks, stall share, spill runs, forced compaction flushes and peak bytes. Timers wrap chunks, windows and batches, never pixels, and a scan without a profile takes no clock readings for it. Available in release builds: CLI `--profile` (report on stderr), Python `profile_raster(...)` (a dict), DuckDB `profile := true` (report on stderr, and `run_profile::last_report()` for embedders), DataFusion / Sedona `with_profile(Arc<RunProfile>)` on the table providers, and `ProfileReport::to_json()`.
- **NoData policy and rounding.** `nodata_policy` (`omit`, the default, or `emit`), `emit_nodata_value` and `decimals` in core (`MultiResolutionConfig`, `OutputPolicy`) and every engine: CLI `--nodata-policy` / `--emit-nodata-value` / `--decimals`, DuckDB and PostgreSQL parameters of the same names, Python keyword arguments, DataFusion `'nodata_policy=emit'`-style arguments and `with_output_policy`. `emit` returns every cell a pixel falls in; a cell without a valid sample has count 0 and NULL `mean` / `min` / `max` (or `majority_class` / `category`), or the NoData value when one is given. Formats without NULL statistics (the direct Parquet exporter, PMTiles properties) write NaN. `decimals` rounds floating-point statistics (not counts or class codes) half away from zero. Limits of `emit`: it cannot be combined with `min_count` or compaction; chunks a sparse TIFF does not store are not output; DuckDB's long categorical format does not yet return the empty cells. Under `emit` the class `i64::MIN` stands for NoData pixels, so a remap targeting it is refused. With `decimals`, Polars and SedonaDB do not push `mean` / `majority_fraction` predicates into the scan (they compare the rounded values the rows show). CLI partition files record these settings, and `merge` applies them to boundary cells.

- The `dggs_stream` Python package ships a `py.typed` marker (PEP 561), so type checkers use its annotations instead of treating it as untyped.
- Test infrastructure: four new cargo-fuzz targets (IPC stream, Arrow array import, remap parser, `Content-Range` parsing), a wider Miri scope (columnar, categorical and predictor unsafe code), a ThreadSanitizer job over the prefetch and aggregation suites, a `cargo llvm-cov` coverage workflow uploading to Codecov, and new proptest invariants in `core/properties.rs`.
- PR benchmark comparisons: `.github/workflows/benchmarks.yml` compares base vs. PR Criterion `streaming` runs on core, Cargo, or benchmark changes and publishes an informational summary table (`scripts/criterion_summary.py`) plus artifact without gating merges. `crates/dggs-stream-core/benches/streaming.rs` now covers all four grids (`grids`), transfer modes (`transfer`), interleaved/planar multi-band scans (`multiband`), tiled compression/predictors (`codecs`), HTTP/remote range coalescing (`remote`), and IPC/GeoParquet output sinks (`sinks`).
- `HorizonStreamKernel::worker_bytes_per_sample`: the worst-case worker bytes one sample can add to one resolution's cell map (a new table entry, its owned accumulator state and its eviction key). Kernel worker windows are sized from it, so it must not understate. The default keeps the previous 1 KiB allowance, so custom kernels are unaffected. `inline_worker_bytes_per_sample::<A>()` gives the bound for accumulators that own no heap state.

### Changed

- Python and Spark `merge_partials` and Spark's `dggs_stream_merge` treat `categorical` and `ground_area` as `True`, `False` or not given (`None`, the new default) (#324). A flag not given is still inferred from the scan's columns or the partial states; a flag given as `False` is now authoritative, so states of another kind are refused instead of merged as their own kind. The `_v2` merge entry point reads `"categorical": false` and `"ground_area": false` from its options JSON (a `categorical` argument of 1 together with `"categorical": false` is refused).
- PMTiles overview aggregation now rolls completed parent accumulators up one resolution at a time instead of merging every detail cell independently into every coarse zoom level. Eviction-free merge maps also accept borrowed accumulators and clone them only for newly inserted cells. This removes repeated histogram/statistic merging; aggregated floating-point statistics remain lossless but their internal merge order can differ slightly from the previous flat ordering.
- Mosaic overlap planning compares chunk and tile footprints in their shared source CRS before falling back to conservative WGS84 bounds, including integer longitude-period branch translations for cylindrical rasters. Disjoint same-CRS projected tiles no longer pay per-sample ownership checks when uncertified WGS84 bounds fail open; in the 16-tile EPSG:2154 `First` pruning benchmark the overlap count dropped from 16 to 0 and mean scan time improved from 454 ms to 199 ms (about 56%) on an 8-core VM. Cylindrical longitude periods are refined against forward projection repeatability, so nonlinear datum shifts cannot produce an inaccurate branch translation.
- Mosaic overlap ownership now reuses one inverse projection across consecutive candidate tiles built from the same CRS definition instead of inverse-projecting once per candidate tile. In the Criterion EPSG:2154 disjoint-tile `First` benchmark this made a 16-tile scan about 40% faster on an 8-core VM; ownership semantics are unchanged.
- **Breaking (Rust API):** `PartialMerger::finish` now returns `Result<Vec<_>>` and fails with any error the kernel recorded while finalizing merged cells, such as merged ground-area statistics overflowing `f64`, instead of silently dropping those cells.
- Parquet-to-PMTiles transcoding no longer treats ambiguous cell columns (`cell`, `hex`, or custom names) as H3 by default. Grid-specific column names still infer their grid; otherwise pass the grid explicitly (`parquet-to-pmtiles --grid`, Python `grid=`, or Rust `process_parquet_to_pmtiles_for`). The CLI option is now `--cell-column` (`--h3-column` remains an alias), and the H3-only DuckDB/legacy converter paths pass H3 explicitly.
- The CLI library is split into focused modules for streaming orchestration, partition planning/headers, merge, direct exports, argument parsing, and tests; command behavior and public APIs are unchanged.
- The Apache Arrow C Data/Stream implementation is split into focused `columnar::arrow_c` child modules for schema ownership, array buffer ownership/import validation, stream lifecycle, and tests; ABI behavior and public APIs are unchanged.
- Remote HTTP range reading is split into focused `raster::http_range` child modules for authentication policy, transport/retry logic, byte caching, source orchestration, and tests; remote read behavior and public APIs are unchanged.
- Core grid support is split into focused `grid` child modules for static indexing backends and tests; grid behavior and public APIs are unchanged.
- Core transfer streaming is split into focused `transfer::stream` child modules for accumulators, block planning, raster/cell geometry, interpolation and overlay cell workers, ground-area overlay, edge geometry, and tests; scan behavior and public APIs are unchanged.
- Python C-ABI scan implementations are consolidated behind the options-driven `_v2` entry points; the older positional, `_ex`, and `_partitioned` functions remain ABI-compatible shims.
- Generalized `SamplingPattern` to `TransferMode::Interpolate` via a stack-allocated, constant-Jacobian `CellPolygonSampler` (`aggregator::sampling`), enabling area-preserving sub-cell polygon quadrature (`rgss`, `5point`, `gaussian`, `hex`, `8rooks`, `9point`, `16point`) across all four grids (`H3`, `A5`, `S2`, `HEALPix`), updating `TransferMode::Auto` to keep non-default `sampling` when resolving to `Interpolate`, and exposing `--sampling <PRESET>` on `dggs-stream-cli` (leaving `TransferMode::Overlay` rejecting non-default `sampling`). Normalized weights sum to exactly `1.0` in accumulation order, so a fully valid stencil passes `min_count = 1`; cells containing a pole on geographic and Web Mercator rasters, and cells whose stencil would reach data the centre's file cannot supply (across a 360° raster's seam or into another mosaic file), use a single centre sample; and a scan whose stencil would reach beyond a block's window margin is refused rather than returning cells with missing samples.
- Spark scans accept `grid` and both merge APIs infer the grid from the cell index column. Spark represents cell IDs as signed `BIGINT` values with the original 64 bits. The Spark classes now use `Raster` in place of `RasterH3` in their names.
- Shared Rust APIs use grid-neutral names for Sedona scalar functions and polygon fills, DuckDB raster scan state, and Parquet row-group sorting (`sort_by_cell_id`).
- The native Python ABI uses the `dggs_stream_py_` prefix. Rebuild the native library when using the updated Python wrapper.

- Categorical `TransferStream` scans (`transfer = 'overlay'` with `weighted = true, mass_preserve = false`) now clip and accumulate raster pixels only at the finest requested resolution for strictly nested partition grids (`S2` and `HEALPix`) when all requested resolutions are distinct and non-coarse, rolling up completed cell accumulators, `touched` flags, and `BandCoverage` to all coarser requested resolutions in `finish_cells` before filtering. Continuous scans still clip every resolution: a pixel split across several children must count once in the parent's variance, which merged child states cannot reproduce. A parent waits until none of its finest children are pending, and Polars and SedonaDB keep resolution predicates out of scans that may roll up. Custom accumulators opt in with `TransferAccumulator::NESTED_ROLLUP`.
- `MultiHorizonStreamer` (`assign_centers` center-assignment pipeline) now partitions large worker maps by shard in workers, merges wave batches across the 32 independent horizon shards in parallel while preserving strict window merge order, sorts oversized spill shards across workers with zero-copy k-way run emission (`KWayStripeMerge`), packs accumulator spill binary headers, scales spill I/O buffers up to 64 KiB, and streams k-way across binary-carry spill levels in `SpillRuns::finish` without rewriting a final merged temp file.
- `walker` center-assignment now uses row-hoisted and 64-pixel batched indexing (`RowBatchBackend`) for S2 and HEALPix on constant-latitude affine-longitude WGS84 and Web Mercator rows (including guaranteed-interior `bbox` columns, computing coarser parent resolutions only at cell-run boundaries) and handles `bbox` filtering inline in batch mode without per-pixel `Vec` allocations.
- `TransferStream` (`transfer = 'overlay'` and `'interpolate'`) and WGS84 ground-area overlay (`scan_ground_area_overlay`) now execute in a single pass across all requested `resolutions` — planning blocks once per tile and sharing each decoded `RowWindow` across resolutions — and `MultiScanHorizonStreamer` / `MultiCategoricalHorizonStreamer` resolve `config.transfer` before constructing `MultiHorizonStreamer` so non-`AssignCenters` scans avoid spawning an unused chunk prefetcher.
- `TransferStream` now prunes planned blocks and decoded chunks to `config.bbox` (`prune_blocks_to_bbox` and shared `filter_blocks_by_chunks`), trimming `block.cols` to contiguous intersecting chunk runs, narrowing `Interpolate` horizontal chunk reads to `block.cols ± method.margin()`, and pruning `ground_area_overlay_tile` window columns to intersecting chunks.
- Nested-descent polygon fill (`polygon_fill` for S2 and HEALPix) now indexes large rings (`>= 32` vertices) with a y-monotone `EdgeSlabIndex` and AABB checks, short-circuits interior coarse cells (`level >= 1` away from poles and `|lat| < 85°`) via direct `u64` descendant range emission, and fills axis-aligned rectangles directly (`fill_nested_grid_rect`) in `cells_in_bbox` without WKB serialization.

- Local GeoTIFF chunk reads on Unix now use position-independent `pread` (`FileExt::read_exact_at`) into reusable per-worker scratch buffers instead of faulting large `mmap` pages, paired with ARM NEON `i16` horizontal predictor acceleration (`apply_horizontal_predictor_i16`), hardware-scaled default `decode_workers` (`(cpus - 2).clamp(4, 12)` via `MultiResolutionConfig::default_decode_workers()`), and `--decode-workers` / `--aggregation-workers` CLI flags.

- `SimdSpanAccumulate` kernels (`f32`, `f64`, and integer types) now use all-lane-valid fast paths, branchless lane masking, all-invalid chunk skipping, and unconditional Pass-2 variance loops; `TransferStream::interpolate_block` and `ground_area_overlay_tile` now run in parallel across Rayon workers, with direct native SIMD unit-span merging (`AreaAccumulator::merge_unit_span`), All-NoData bbox skipping, chunk-row native windows, and CLI `--ground-area --transfer overlay` support via `GroundAreaBatchReader::open_mosaic`.

- `TransferStream` (`transfer = 'overlay'` with `mass_preserve = false`) now runs end-to-end cell clipping and accumulation in parallel across Rayon workers — using the ambient Rayon pool by default when `aggregation_workers` is `None` (`Some(1)` runs serial; `Some(n)` uses a dedicated pool) — eliminating intermediate `OverlapRun` buffers, serial oversized-cell retries, and full-block selection mask allocations. Single-band native overlay windows (`RowWindow`) also expand up to full chunk rows (capped at 1024 rows) and cache all-NoData chunks without retaining buffers so cells whose bounding boxes touch only NoData/sparse chunks skip polygon clipping cleanly.

- `TransferStream` (`transfer = 'overlay'` and `'interpolate'`) and WGS84 ground-area overlay now decode and prefetch chunks asynchronously across `decode_workers` / `fetch_workers` via `PrefetchedChunkReader` with buffer recycling, align small overlay blocks to chunk-row boundaries, and back single-band unmasked `RowWindow`s directly with native `DecodingResult` tile slices for zero-copy SIMD and RLE span accumulation without `f64` widening.

- Overlay scans now use an Edge-DDA and Green's-theorem prefix-sum clipper with reusable per-worker scratch buffers, horizontal `OverlapRun` span encoding, and SIMD unit-slice accumulation for interior runs (including WGS84 ground-area overlay via ellipsoidal segment quadrature). Public APIs (`pixel_overlaps`, `polygon_area`) and output statistics are unchanged within floating-point tolerance (`< 1e-12`).

- Overlay seam pieces (cells split at the antimeridian) are merged at run level, so worker memory stays bounded by `MAX_PREPARED_OVERLAPS` runs, and ground-area overlay keeps clipped spans as runs instead of per-pixel entries. Bbox-filtered and multi-tile overlays route selected interior stretches through the slice accumulator too. `pixel_overlaps` visits nothing for a polygon with a non-finite vertex or zero area.

- Overlay keeps per-pixel accumulation when `min_mean` or `max_mean` is set, so a cell whose mean sits exactly on an inclusive bound still passes. `pixel_overlaps` and ground-area overlay skip overlaps of at most `1e-14` of a pixel (documented; previously only exact zeros were skipped). Parallel overlay workers also cap the clipper's buffered edge events and hand an over-limit cell to the serial path.

- GeoTIFF CRS detection honours `GTModelTypeGeoKey`: a projected or geocentric raster that carries only a base geographic code now requires an explicit CRS.

- Overlay skips polygon clipping for pixels wholly inside a full-height trapezoidal row slice. Boundary pixels retain their fractional weights.

- Rust PMTiles feature properties now take `cell_id` in place of `h3_index` on the `Continuous` and `Categorical` variants of `FeatureProperties`. Encoded tiles retain grid-specific index and hex keys.

- Rust cell hashing helpers `H3BuildHasher`, `H3Hasher`, and `mix_h3` are now `CellIdBuildHasher`, `CellIdHasher`, and `mix_cell_id`. Hash values and shard assignment are preserved.

- Rust callers now use `ContinuousAccumulator` in place of `H3Accumulator` for continuous cell statistics on every grid.

- **Denser categorical accumulators, fewer spills and worker windows.** `CategoricalAccumulator` stores 4 classes inline (was 16) and moves more to a boxed overflow list kept in insertion order, which becomes an Fx hash map past 64 classes (`INLINE_CAPACITY`, `LIST_CAPACITY`). It shrinks from 280 to 88 bytes, so cell maps charge 194 bytes per slot instead of 578, and a 40-class cell takes about 1.2 KB instead of about 2.3 KB. `CategoricalKernel::worker_bytes_per_sample` is now the inline slot cost plus `OVERFLOW_BYTES_PER_CLASS` (460 B per sample instead of 2,240), so worker windows hold about 5× more samples. On a synthetic 50-Mpixel, 40-class land-cover raster (all four grids, H3 res 8–9 equivalents) this cut worker windows 8×, system CPU 1.6–7×, wall time 5–29% and spill runs at res 9 from 7–33 to 0–8; peak RSS moved by -2% to +8%. Outputs are unchanged except Shannon entropy in cells with more than 16 classes, which can differ in the last few ULPs: those classes are now summed in insertion order rather than hash-map order. The spill and partial-state formats are unchanged. **API:** the `inline_entries`, `inline_len` and `heap_counts` fields are now private (use `for_each_class`, `unique_classes`, `get_class_count`, and the new `is_inline` and `heap_bytes`), `PartialEq` compares class counts regardless of storage order, and the serde layout of the struct changed. New example: `cargo run --release -p dggs-stream-core --example categorical_density`.
- Rust PostgreSQL consumers of `PgContinuousRow` and `PgCategoricalRow` now use `cell_id` and `cell_hex` in place of `h3_index` and `h3_hex`.
- Rust scan consumers now read the unsigned cell identifier from `cell_id` on `MultiContinuousRecord`, `MultiCategoricalRecord` and `PartialCell`. This replaces the `h3_index` field. SQL, Arrow and Parquet retain their grid-specific column names.
- Rust: `H3ParquetWriter` is now `ParquetWriter`. The writer uses the grid in the scan configuration or streamer.
- Rust PMTiles exports now take an explicit grid: use `PmtilesTiler::export_features(grid, features, path)` and `CellFeature { cell_id, properties }` in place of `H3PmtilesTiler::export_h3_features` and `H3Feature`. Pass `GridKind::H3` for existing H3 inputs.

- **Breaking A5 index change:** upgraded `a5` from 0.10.1 to 1.0.0. A5 uses a new cell-ID ordering. Rebuild existing A5 raster aggregates and polygon indexes together before joining them, or explicitly migrate stored 0.x IDs with upstream Rust `a5::migrate`. Validity checks cannot identify which ID version a value came from. Polygon fills expand the new compacted covering to the requested resolution and exclude its compaction marker from the allocation budget.
- **Renamed: raster_h3 is now dggs_stream.** The names you install, import or load changed; retired names are no longer supported:
  - Rust crates `raster-h3-{core,cli,duckdb,python,pg,sedona}` → `dggs-stream-*` (directories `crates/dggs-stream-*`), the root crate `raster_h3` → `dggs_stream`. No alias (the crates are not published).
  - Python distribution `raster-h3` → `dggs-stream`, module `raster_h3` → `dggs_stream`. The Spark data source is `spark.read.format("dggs_stream")`. The SedonaDB binding `raster_h3_sedona` → `dggs_stream_sedona` (built from source; no alias).
  - Python scans now use `scan_raster`, `read_raster`, and `RasterArrowStream` in place of `scan_raster_h3`, `read_raster_h3`, and `RasterH3ArrowStream`. Use `import dggs_stream` for all grids.
  - DuckDB uses the `dggs_stream_` prefix for the `workers`, `fetch_workers`, `decode_budget_mb`, and `use_duckdb_fs` settings. Spark registers the `dggs_stream_merge` SQL table function.
  - Rust: `RasterH3Error` → `DggsStreamError`, `RasterH3Table` → `RasterTable`, and `RasterH3ScalarUdf` → `H3ScalarUdf`.
  - Raster PMTiles archives use `dggs_stream_pmtiles` or `dggs_stream_categorical_pmtiles`, identify the selected grid in their description, and store per-resolution statistics under `resolution_stats`. All PMTiles exporters write the `dggs_cells` vector layer and report skipped cell–zoom pairs under `cells_over_tile_cap`. The viewer selects the layer declared by the archive.
  - CLI binaries `raster-h3-cli` → `dggs-stream-cli` and `raster-h3` → `dggs-stream`. The wheel installs `dggs-stream-cli`.
  - **Breaking:** Environment variables `RASTER_H3_*` → `DGGS_STREAM_*`. Runtime, build and test variables no longer fall back to the former prefix. Update authentication, resource limits, DuckDB settings and Python library overrides to their `DGGS_STREAM_*` names.
  - DuckDB extension `raster_h3` → `dggs_stream` (`LOAD dggs_stream`, `dggs_stream.duckdb_extension`, `libdggs_stream.{so,dylib,dll}`). **Breaking:** the former-name entry points `raster_h3_init_c_api`, `raster_h3_init` and `raster_h3_version` are no longer exported, so a copy named `raster_h3.duckdb_extension` no longer loads; use `LOAD dggs_stream` and `dggs_stream_version()`. The community-extension listing must be resubmitted under the new name.
  - **Breaking:** PostgreSQL extension `raster_h3` → `dggs_stream` (`CREATE EXTENSION dggs_stream`, library `dggs_stream_pg`). Former-name control, install and upgrade scripts are removed. Existing former-name databases require a planned migration; see the [PostgreSQL guide](docs/engines/postgresql.md).
  - Grid-specific SQL function names (`h3_raster_*`, `{grid}_*`, ...) retain their existing names, except DuckDB's `raster_h3(...)` alias of the continuous scan, which is removed (**breaking**: use `h3_raster_continuous_aggregate` or `h3_raster_continuous`). PMTiles metadata descriptions, log prefixes and profile reports now say `dggs_stream`.
- Docs: the README introduction now covers all four grids and adds a [Choosing a grid](README.md#choosing-a-grid) guide comparing H3, A5, S2 and HEALPix (shape, resolutions, equal area, nesting, neighbours, typical uses) and how to pick a resolution.
- Docs: new [Worked Examples](docs/worked-examples.md) deep dive with four examples that each pair an engine with the grid that suits the question: wetland loss inside vs. outside protected areas (Python / Polars on A5, equal-area totals), flood depth at parcels and Overture roads from S3 (DuckDB on H3), snowpack per sub-basin rolled up to the basin (SedonaDB on S2, spatial pushdown and exact nesting) and land temperature by latitude band (CLI on HEALPix). The README's canopy example keeps its DuckDB version (the Polars and SedonaDB versions are removed) and gains a step that scores tree canopy within 100 m of each home, using Overture building footprints buffered by 100 m and filled with resolution-11 hexagons by centroid.
- A5 cells within 0.001 degrees of a pole are indexed without the `a5` crate's last-cell shortcut. That shortcut returned whichever polar cell was looked up previously for a point within about 1e-5 degrees of a pole, even a cell at the opposite pole, so the cell of such a pixel depended on the pixel before it.
- PostgreSQL: the aggregate SRFs take three more optional arguments (`nodata_policy`, `emit_nodata_value`, `decimals`), and the install script defines the A5 / S2 / HEALPix functions and `{grid}_auto_resolution`. Databases that already installed extension version 0.7.0 need these definitions from an upgrade script at the next version; the shared library still serves the five-argument SRFs they have.
- The missing-column error of `parquet_to_pmtiles` reads "Cell column '...' not found" (it was "H3 column").
- PMTiles exports of pre-indexed H3 tables (`parquet-to-pmtiles`, `h3_parquet_to_pmtiles`, Python `parquet_to_pmtiles`, DuckDB `COPY ... (FORMAT pmtiles)`, SedonaDB `STORED AS PMTILES` and `H3PmtilesTiler::export_h3_features`) no longer leave empty zooms. Each cell used to be written at the single zoom of `h3_res_to_zoom`, so a table with resolutions 0-5 had no tiles at z1, z3, z6 or z9 and web maps went blank there. Each resolution present now fills a band of zooms (`pyramid::zoom_bands_for_resolutions`): from the start of its band in `zooms_for_h3_res` (the raster tilers' bands) to the zoom before the next finer resolution present, and the finest resolution fills its whole band. Resolutions 0-5 give z0-1, z2-3, z4, z5, z6-7 and z8-9, the same bands as the raster tilers; with gaps (resolutions 2 and 4 only) resolution 2 stretches to z4-5. Zooms below the coarsest resolution's band stay empty, as before. Archives are larger, since cells are written at more zooms: a synthetic table at resolutions 0-5 (about 85,000 cells) grew from 10.9 MB to 24.4 MB, mostly from resolution 5 now also filling z9. The archive's `min_zoom`/`max_zoom` change to match: a table holding only resolution 4 now starts at z6 instead of z7. The `min_zoom`/`max_zoom` options of `COPY` and SedonaDB still choose rows by `h3_res_to_zoom`, and now also clip every band (`ExternalFeatureExport::with_zoom_limits`), so no tile falls outside the requested range. `RowGroupExtent` gains a `resolutions` bitmask, and its `min_zoom`/`max_zoom` follow the bands.

- On x86-64 CPUs with FMA (Intel Haswell / AMD Piledriver and later), the continuous and categorical scan kernels run a copy compiled with hardware fused multiply-add, chosen at run time. h3o's cell-indexing math calls `f64::mul_add`, which in a portable x86-64 build is a software routine; it cost 11-16% of all instructions in the streaming benchmarks. Output is unchanged bit for bit (hardware and software FMA are both correctly rounded): the worker-scaling digests match `main` exactly and a new test compares the two kernel copies. Measured on a 4-core Xeon VM (interleaved A/B, medians): the criterion `streaming` benchmarks run 13-28% faster (continuous -22.7%, multi-resolution -13.1%, supersampling -27.5%, categorical -19.6%), and `worker_scaling` streams 16-28% faster at resolutions 7 and 9 (3-7% at resolution 11, where merging and spilling dominate). Other CPUs and architectures keep the portable kernels. The DuckDB extension grows by 0.5 MB (+4.3%) for the second kernel copy.
- The DuckDB extension (`libdggs_stream`, packaged as `dggs_stream.duckdb_extension`) exports only its three DuckDB entry points. It previously also exported the 46 `dggs_stream_py_*` C functions of the Python bindings and 13 PostgreSQL fmgr symbols, because the root crate linked those adapters. The root `dggs_stream` crate's `datafusion`, `python` and `pg` re-exports are now behind opt-in features of the same names (`full` enables all three); code using `dggs_stream::datafusion`, `dggs_stream::python` or `dggs_stream::pg` must enable them. The root crate also drops eight dependencies it did not use. The Python wheel and PostgreSQL module are built from their own crates and are unaffected.
- The built-in HTTP client moves from ureq 2 to ureq 3 (3.5). Retry and backoff (jitter, `Retry-After`), `Content-Range` validation, the full-body fallback cap, ETag pinning and auth-header host scoping are unchanged, and the agent keeps ureq 2's settings: proxy environment variables (`HTTPS_PROXY`, `ALL_PROXY`, ...) are still ignored, at most 5 redirects are followed, and the 60 s read timeout still applies per read rather than to the whole body. Small differences: request header names are sent in lowercase (header names are case-insensitive); an HTTP error message gives the standard reason phrase for its status instead of the server's own text (for example `HTTP 503 - Service Unavailable` for a server that sent `503 SlowDown`); and network error messages are worded by ureq 3. Each connection's buffers are 16 KiB for reading and 8 KiB for writing (ureq 3 defaults to 128 KiB each, which quadrupled heap use under eight concurrent prefetch workers), so a request's headers must fit in about 7 KiB, which matches the 8 KiB request-header limit of S3 and common servers. A longer `DGGS_STREAM_AUTH_TOKEN` or `AWS_SESSION_TOKEN` now fails before sending with an error naming the limit. Response heads must be under 16 KiB (ureq 2 accepted up to 100 KiB); larger ones fail with "response header is too big". **Breaking (`dggs-stream-core`):** `HttpTransport::execute_request` is no longer public; its signature exposed ureq 2 types, and keeping it private stops future ureq upgrades from changing the public API.
- Continuous streams without quantiles size kernel worker windows by `inline_worker_bytes_per_sample::<ContinuousAccumulator>()` (260 B per sample and resolution) instead of 1 KiB, so windows are larger under the same `aggregation_budget_bytes` and worker maps still fit their allowance when every sample is a new cell. With 5-point sampling at r9 on `BP_CONUS.tif`, system CPU (Rayon workers sleeping and waking between tiny waves) drops by about 62% and wall time from 39.0 to 36.0 min. Per-cell `count` and `sum` can differ from earlier releases in the last bits, because windows group samples differently; cells, `min`, `max` and totals are unchanged. Categorical and quantile streams keep the 1 KiB allowance.
- Kernel windows run as a pipeline instead of waves. Each batch's windows go to long-lived workers that take a job as soon as they are free, and the calling thread merges finished map sets strictly in window order while later windows still run, so output is unchanged by timing (a run matches the serial run of the same windows bit for bit). Previously every wave of up to `worker_tasks` windows waited for its slowest window, and workers idled during the serial merge. Two map sets per worker share the worker allowance, so windows are half as large. New cells' eviction keys are computed by the workers as extra jobs instead of being filtered against the horizon maps, which the merging thread now writes concurrently; `eviction_key_fallbacks` stays 0. `waves`, `bridged_waves` and `serial_waves` now count batches. Windows are cut lazily as they are dispatched, and sets finished out of order wait in a ring of one slot per map set, so scheduling memory is bounded by the map-set count, not the number of windows in a tile.
- Rasters (and mosaics) whose tiles all use the same Albers projection evict horizon-map cells by raster row instead of latitude. Albers rows curve across parallels, so under the latitude rule cells near the east and west edges of a CONUS raster stayed in memory for thousands of rows, overflowed the map budget and spilled, which also stopped eviction for the rest of the scan. A cell is now evicted once the scan passes a certified upper bound of the rows its points project to (`multi_horizon::eviction_space`). Grids reaching past the projection's longitude cut keep latitude keys. On `BP_CONUS.tif` (5-point, r9, default budget) nothing spills any more: wall time drops from 39.0 to 36.6 min, and peak horizon-map memory halves on a 10,000-row crop. The latitude horizon published to tilers and used by compaction still covers every cell not yet emitted. Per-cell `count` and `sum` can differ from earlier releases in the last bits, because cells no longer pass through spill runs; cells, `min`, `max` and totals are unchanged.
- `ShardedResolutionMap::merge_owned_with` takes a closure returning `eviction_space::CellKeys` (eviction key and southern-latitude bound) instead of a latitude. `ShardedResolutionMap::set_lat_tracking` and `held_south_lat_bound` are new.
- Remote files served by HTTP servers without `Range` support are now capped at 1 GiB (`DEFAULT_MAX_FULL_BODY_BYTES`), because a full-body probe response is held in memory. Larger files now fail at open unless the limit is raised through the `DGGS_STREAM_MAX_FULL_BODY_BYTES` environment variable or `HttpTransport::with_max_full_body_bytes`.
- **Breaking:** the built-in HTTP client no longer sends credentials from the environment to every URL it is given. `DGGS_STREAM_AUTH_TOKEN` is sent only to hosts listed in the new `DGGS_STREAM_AUTH_HOSTS` variable (comma-separated; `.example.com` or `*.example.com` covers a domain and its subdomains), and `AWS_SESSION_TOKEN` only to S3 endpoints (`*.amazonaws.com`, `*.amazonaws.com.cn`, or the configured `AWS_ENDPOINT_URL` / `AWS_S3_ENDPOINT` host). Neither is sent over plain `http://` except to a loopback host. Previously any URL passed to a scan, including one supplied through SQL, received them. Deployments that rely on `DGGS_STREAM_AUTH_TOKEN` must set `DGGS_STREAM_AUTH_HOSTS`; a 401 or 403 from a server the token was withheld from says so in its error. The scope follows the transport's current `url`, so a retargeted `HttpTransport` does not carry a token to another host.
- `ChunkDecoder` no longer hides chunk read and decode failures behind the generic TIFF decoder. A chunk that cannot be read from the source now fails with that read's error instead of being requested a second time, and a stored chunk whose bytes do not decode to its declared layout fails with the accelerated decoder's error. The generic decoder is still used for layouts the accelerated kernels do not cover, for Deflate streams that inflate past their declared layout, and to re-read a chunk from the source when a caller-supplied payload (`read_chunk_from_compressed_bytes`) fails to decode.

### Removed

- **Breaking (git dependents only; the crates are not published):** the `dggs-stream-datafusion` crate. Despite its name it did not use Apache DataFusion: its `TableProvider`, `ExecutionPlan` and `ScalarUDFImpl` were its own traits named after DataFusion's, and its only user was `dggs-stream-sedona`, the real DataFusion adapter. The code now lives there as `dggs_stream_sedona::scan`, with the traits renamed `RasterScan`, `RasterScanExec` and `H3ScalarFn` so they cannot be mistaken for DataFusion's (the providers, plans, filter types and scalar functions keep their names). `RasterH3SessionCatalog` and `register_all` are gone; `scan::find_scalar_udf(name)` looks up a scalar function by name or alias, and the providers' own `try_new` replaces the catalog's constructors. The root crate's `datafusion` feature and `dggs_stream::datafusion` re-export are removed (`full` now enables `python` and `pg`), and `dggs-stream-python` no longer depends on the crate, which it never used. DataFusion and SedonaDB users are unaffected.
- `aggregator::accumulator::FastRunAccumulator`, which had no callers. Its `sum_sq - sum²/n` variance was also numerically unstable for values with a large mean.
- The `serde::Serialize` / `Deserialize` implementations of `ContinuousAccumulator`. They skipped the quantile sketch, so a round trip silently lost it, and nothing used them; spill runs and partial states have their own lossless encoding (`multi_horizon::spill`, `encode_partial_state`).
- The free functions `pmtiles::tiler::evict_and_write_tiles` and `pmtiles::tiler::flush_all_tiles`, which had no callers; use the `TilePyramidAccumulator` methods `evict_and_write_tiles` and `flush_all` instead.

### Fixed

- Python `scan_raster(..., limit=N)` followed by a filter on the frame (`.filter(pl.col("mean") >= 10)`, `majority_fraction`, `count`, `resolution`, ...) filters the scan's first `N` rows, as the limit asks. The filter was pushed into the scan ahead of the limit, so later rows that passed it could fill the prefix. With an explicit `limit`, filters now run after it.
- Transfer scans (`interpolate`, `overlay`) and WGS84 ground-area overlay keep their decoded chunks within `decode_budget_bytes` (#236). Queued, decoding, window-held and idle prefetch buffers now share the budget, as in horizon scans; previously the queue held at least 16 chunks uncharged, so a small budget could be exceeded several times over. A run of blocks prefetches only when its largest window plus one chunk fits the budget, and otherwise reads serially; a window that wraps across the seam of a 360° raster evicts cached chunks in its unread middle, so it holds only the chunks it reads. A decode worker reuses an idle buffer only if it holds the chunk's reservation (in horizon scans too), so reusing a clipped edge chunk's buffer no longer grows it past the budget. `PrefetchedChunkReader::spawn_with_budget` takes the budget (`release`, `charged_decoded_bytes` and `peak_decoded_bytes` go with it), and transfer scans report `PeakDecodedBytes` in run profiles. Results are unchanged.
- Python's `merge_partials`, and with it the Spark `merge_partials` and `dggs_stream_merge`, read the scan kind (continuous, categorical, ground area) from the partial states' headers when neither `categorical` nor `ground_area` is given, so key-only projections (`columns=h3_index,resolution`) of categorical and ground-area scans merge without the option (#313). Options are checked against the inferred kind, so a categorical merge takes `min_majority_fraction` and refuses `quantiles` and mean bounds as an explicit one does. An explicit kind stays authoritative and refuses states of another kind; states of different kinds are refused together. Core adds `partial_state_kind` and `PartialScanKind::of_state` / `of_batches`.
- `transfer = "interpolate"` wraps across the west/east seam of global rasters in every cylindrical CRS, including EPSG:6933 (EASE-Grid 2.0), not only lon/lat and Web Mercator (#296): a north-up tile wraps when one longitude period, along x, is its width. Seam cells keep their full sample count and spread, and kernel taps wrap instead of clamping.
- Interpolate and overlay scans of rasters in projected cylindrical CRSs such as EPSG:6933 no longer drop cells when a block spans more than half a turn of longitude: its extent aliased the east edge (+180°) to -180°, leaving out a band west of the antimeridian (about 150°E to 165°E on a global raster).
- DuckDB's `h3_merge_partials`, `h3_merge_categorical_partials` and `h3_merge_ground_area_partials` take an optional second argument, the scan's `decimals`, and round merged boundary cells as the scan rounds its other rows (#291). Without it they return unrounded statistics, as before, so a partitioned scan with `decimals` no longer has to mix precisions.
- Sub-cell `interpolate` scans of a mosaic with a `bbox` read stencil samples from files outside the bbox under the `first` and `cutline` rules, so cells inside the bbox match the full scan. Such files stream no chunks; `MosaicReader` keeps their path and bounds, opens one only when a stencil reaches it (across a gap between files too), keeps at most four open, and fails the scan if one lacks a requested band.

- Full-containment polygon fills on S2, HEALPix and A5 include cells covered jointly by parts of a feature split at the antimeridian. Holes and gaps still exclude cells.
- Remote HTTP reads share one retry budget between transient-status/transport retries and truncated-body retries, so a single probe or range fetch sends at most five requests (plus redirect hops) instead of up to 25.
- Remap specifications with deeply nested comma-free brackets (`[[[…7…]]]`) now parse in linear time instead of quadratic.
- The Docker image documents that the extension footer records the compiled C API version (v1.2.0, loadable by DuckDB 1.2 through 1.5), not the runtime release: `DUCKDB_VERSION` selects the runtime and the platform tag, and a DuckDB 2.0 runtime, which needs the `duckdb-api-v1_5_6` build, now fails the image build with an explanation instead of producing an extension that cannot load.

- A5 `cells_in_bbox` polygon fills now slice wide longitude spans (`MAX_A5_FILL_LON_SPAN = 10.0`, shrunk further at fine resolutions to fit `check_a5_fill_budget`'s spherical cap), densify north/south edges, and pad by the chord sagitta so `overlay`, `ground_area` overlay, and `interpolate` retain every cell across wide, thin raster strips.

- DuckDB `COUNT(*)` over a `bands` scan no longer fails on DuckDB 1.2.0, which projects only its synthetic row-ID column for row counts.

- Standard 8-bit JPEG/YCbCr GeoTIFF scans now report RGB band values. Earlier versions exposed the JPEG luminance and chroma components as three bands.

- DuckDB direct Parquet exports write `compression := 'lz4'` as raw LZ4, which DuckDB can read back, and honour `compression := 'brotli'` instead of falling back to Snappy.

- Interpolate and overlay scans latch a failed block, so a retry after an error is rejected instead of resuming with that block's contribution missing. Multi-band scans record cells and indexed samples in run profiles. DataFusion area histograms accept `valid_coverage_threshold` without an explicit `transfer=overlay`.
- Parquet-to-PMTiles exports accept 32-bit grid indexes, including unsigned HEALPix indexes. PMTiles table exports report cells skipped by the per-zoom tile cap in archive metadata.
- **Security:** credential headers no longer follow HTTP redirects to hosts they are not scoped to. The HTTP client strips only `Authorization` and `Cookie` when it follows a redirect, so an `AWS_SESSION_TOKEN` sent to an S3 endpoint as `x-amz-security-token` was forwarded to whatever host the endpoint redirected to, even over plain `http://` (ureq 2 behaved the same). Redirects are now followed by dggs_stream itself (still at most 5), and each hop gets only the credentials its own URL is entitled to under the `DGGS_STREAM_AUTH_HOSTS` / S3-endpoint / https-or-loopback rules; `Range`, `Accept-Encoding` and the pinned `If-Match` carry over. A side effect: a listed host reached through a redirect now receives `DGGS_STREAM_AUTH_TOKEN`, which the client used to strip on every redirect. Too many redirects, a redirect without a usable `Location`, and a redirect to a non-http(s) URL now fail at once with a specific message instead of being retried as transport errors.
- Remote rasters whose chunks the accelerated decoder does not cover (for example PackBits or ZSTD compression) no longer download each chunk again. The prefetch queue fetched the chunk, the accelerated decoder turned its layout down, and the generic TIFF decoder then read the same bytes from the server, through 128 KiB cache blocks. A PackBits raster with 528 KB of strips moved 1.84 MB; it now moves 528 KB. The fetched bytes are now staged for the generic decoder (`http_range::ReadOverlay`, `HttpRangeReader::with_overlay`). A prefetched copy that fails to decode is still re-read from the server.
- Python: the native PyCapsule destructors stored the registered `PyCapsule_GetName` / `PyCapsule_GetPointer` addresses as integers and turned them back into function pointers, which loses pointer provenance; calling the result is undefined behaviour under Rust's memory model (Miri reports it), although it worked in practice. They are now stored as pointers.
- The remote block cache (`http_range::ByteCache`) no longer grows without limit. Every 128 KiB block read outside the prefetch queue, including each chunk the accelerated decoder hands to the generic TIFF decoder, stayed in memory for the life of the source, so reading a large remote file that way could keep most of it in memory. The cache now holds at most `DEFAULT_MAX_CACHED_BLOCKS` (512 blocks, 64 MiB) and drops the least recently used block past that. `ByteCache::with_max_blocks` and `ByteCache::cached_blocks` are new.
- Decoding a partial state (`decode_partial_state`, used by `merge_partials` in Python, Spark and SedonaDB) or a spill run now rejects states no accumulator can reach instead of merging them into the results: a NaN, negative or infinite count, total or `sum_w2`; a negative `m2`; `min > max` once anything is counted; a quantile bucket or class weight that is not finite and positive; and a bucket or class listed twice. A corrupt categorical class weight was previously dropped silently, leaving `total_count` inconsistent with the classes. Sums, a NaN `m2` and infinite bounds are still accepted, since extreme inputs can overflow them.
- Python: on Polars 1.4 to 1.21, `scan_raster(...).filter(...)` could return unfiltered rows. Those Polars versions hand an IO source no predicate for a filter they cannot pass down (a strict `cast`, string functions such as `str.ends_with`, ...) and then never apply it. On those versions `scan_raster` now keeps every filter above the scan, where Polars applies it, so results are exact; the cost is that filter bounds and `head(n)` no longer reach the engine there. Polars 1.22 and later are unchanged.
- Deflate tiles clipped by the bottom image edge are decoded once. The direct-decode path sized its output for the clipped tile while the stored tile inflates whole, so libdeflate rejected it and every such tile was decoded a second time by the generic TIFF decoder. Output was correct; only the bottom tile row of rasters whose height is not a multiple of the tile height was slower.
- `PmtilesWriter::finish_into` rejects duplicate tile IDs instead of writing both entries into the directory, where readers would see only one and silently lose the other's features.
- Python: a scan error raised through the Arrow stream (for example `strict_transforms=True` with untransformable samples) reached PyArrow callers as `SystemError: ... returned NULL without setting an exception`, and the stream was leaked. PyArrow drops the stream capsule while the error is propagating, and the capsule destructor, written in Python, could not run in that state without clearing the pending exception. `pa.table(stream)` was affected with every PyArrow version, and `to_polars()` / `read_raster()` on Polars versions that read through PyArrow. Capsules now use destructors exported by the native library (`dggs_stream_py_stream_capsule_destructor`, `dggs_stream_py_schema_capsule_destructor`, registered through `dggs_stream_py_set_capsule_api`); the Python destructors remain as a fallback for an older library.
- Python: `merge_partials` accepts a Polars `DataFrame` when the installed PyArrow cannot import Polars' Arrow stream (PyArrow 14 rejects the string-view format `vu`); Polars frames are converted with `DataFrame.to_arrow()`.
- `CategoricalAccumulator::update_weighted` ignores NaN and infinite weights, as `ContinuousAccumulator::update_weighted` and `QuantileSketch::update` already do. NaN slipped through the `weight <= 0.0` guard and turned `total_count`, the class count and every fraction derived from them into NaN; an infinite weight made its class the permanent majority.
- Documentation: `QuantileSketch` bounds the relative error of a quantile at about 2.02% (`gamma - 1`), not the 1% (`alpha`) the module docs, `QUANTILE_ALPHA` and the core guide claimed. It interpolates inside a logarithmic bucket instead of returning DDSketch's fixed per-bucket estimate, so the 1% guarantee does not apply. No behaviour changes.
- `QuantileSketch::update` ignores NaN and infinite weights; they previously slipped through the `weight <= 0.0` guard and turned `total_count` into NaN or infinity.
- Remote range reads retry a response body that fails mid-read or arrives shorter than announced (an io error while reading, or fewer bytes than the requested range or the stated `Content-Length`), using the same backoff as request-level retries instead of failing the whole scan.
- `QuantileSketch` no longer counts every value below 1e-7 in magnitude as zero, so quantiles of small values keep their documented 1% relative error instead of collapsing to the minimum. Streams with many such values now keep more sketch buckets, so their quantile state is larger; only zero and subnormal magnitudes use the exact zero bucket.
- `PmtilesWriter` leaf directories now grow (through `build_directories`) until the root directory fits the PMTiles v3 limit of 16,384 bytes minus the 127-byte header; the root was not checked once leaf directories were in use, so an archive with tens of millions of tiles could exceed it.
- Remote retry delays now use random jitter between half and the full exponential backoff, so concurrent workers no longer retry in lockstep, and a numeric `Retry-After` response header (up to 30 s) is honoured when it is longer than the backoff.

- Arrow C Data import (`ArrowArray::to_record_batch`) rejects Utf8/Binary columns whose offsets are negative or decreasing, or that reference data through a null data buffer, with `InvalidParameter`. Such input used to panic or slice the wrong bytes.
- `IpcStreamReader` no longer allocates from declared lengths. A row count, string length, validity length or field-name length larger than the bytes that follow now fails as a truncated stream instead of requesting up to gigabytes first.
- A panic inside an aggregation batch no longer leaves `MultiHorizonStreamer` without its worker maps. The pool is restored to full size before the panic continues, so a caller that catches it cannot go on to drop every later sample silently. The stream is also latched as failed: the batch in flight is lost, so later reads return an error instead of continuing without its samples.
- PMTiles tiling skips a cell at any zoom where it would cover more than 65,536 tiles (`MAX_TILE_OPS_PER_CELL_ZOOM`), which only happens for cells containing a pole at fine zooms, where the old enumeration produced millions of features per cell. `for_each_cell_tile_mercator` now returns the number of tiles emitted, and the continuous and categorical tilers report each skipped `(cell, zoom)` pair, overview parents included, as `cells_over_tile_cap` in the archive metadata.

## [0.7.0] - 2026-11-06

### Added

- Python scan options `band`, `sampling`, `overlap_rule`, `min_majority_fraction` and `spectral_formula` (with `nir_band`, `red_band`, `green_band`, `blue_band`, `swir_band`) on `scan_raster_h3`, `read_raster_h3` and `RasterH3ArrowStream`, with DuckDB's names and defaults. Unknown names raise instead of falling back to a default. `plan_partitions` takes `overlap_rule` so partitioned scans can use it. The options travel as a JSON object through new `raster_h3_py_*_v2` C entry points; the older symbols keep their signatures.
- Python `quantiles` (DuckDB's syntax, or a list such as `[0.05, 0.95]`; one `Float64` column per target), `remap` (DuckDB's string, or a mapping with `int`, `range` and `"else"` keys) and the cell filters `min_count`, `min_mean` and `max_mean`. `merge_partials` takes `quantiles` and the filters, so partitioned scans support all of them, including `min_majority_fraction`. New C entry points `raster_h3_py_merge_partials_v2`, `raster_h3_py_create_arrow_schema_v2` and `raster_h3_py_quantile_columns`.
- Polars predicate pushdown in `scan_raster_h3`: comparisons with a literal on `count` / `total_count`, `mean`, `majority_fraction` and `resolution`, joined by `&` (and `is_between`), become `min_count`, `min_mean`, `max_mean`, `min_majority_fraction` and a narrower set of scanned resolutions. Polars still applies the whole predicate, so results are unchanged; other expressions are evaluated by Polars as before.
- `raster-h3-sedona` PMTiles output: `register_all` registers a write-only `pmtiles` file format, so DataFusion and SedonaDB SQL can `COPY (query) TO 'cells.pmtiles'` (or `STORED AS PMTILES`) with options `h3_column`, `min_zoom`, `max_zoom` and `memory_budget_mb`. Each row becomes a hexagon feature with the other columns as named properties (binary geometry columns left out); NULL H3 values are skipped and invalid ones fail the write. Rows are external-sorted with bounded memory through core's `ExternalFeatureExport` on a blocking thread, and the archive is uploaded through the session's object store. Rust: `write_pmtiles(DataFrame, path, options)`, `write_record_batches`. Python: `raster_h3_sedona.write_pmtiles(data, path, ...)` for any `__arrow_c_stream__` source (SedonaDB DataFrame, PyArrow, Polars), since SedonaDB's extension ABI cannot register file formats. Core: `ExternalFeatureExport::with_layer_fields` lists property names and types in the archive's `vector_layers` metadata.
- `raster-h3-cli parquet-to-pmtiles <in.parquet> -o <out.pmtiles> [--h3-column NAME]` transcodes any H3-indexed Parquet file (from `raster-h3-cli parquet`, DuckDB, Spark, Polars) to PMTiles v3, reporting rows with a null or invalid H3 value on stderr. Library: `transcode_parquet_to_pmtiles`, `parse_parquet_to_pmtiles_args`.
- Python `parquet_to_pmtiles(parquet_path, output_path, h3_column=None)`, the counterpart of DuckDB's `h3_parquet_to_pmtiles`.
- `worker_scaling` example and `profile.yml` job: wall, kernel, merge and spill time for six workloads at 1/2/4/8 aggregation workers, with output-equality checks (`--budget-mb`, `--only`, `--quick`). Results and the decision not to parallelise the merge yet are in `docs/worker-scaling.md`: the serial merge's main cost is computing each new cell's eviction latitude (~584 ns per cell). `metrics()` on `MultiCategoricalHorizonStreamer`.
- `raster-h3-core` partitioned scans, so one mosaic can be split across independent workers (e.g. Spark tasks) without reading any chunk twice: `plan_partitions` builds serializable `ScanPartition`s (chunk-grid rectangles plus a mosaic fingerprint) from metadata, `MultiResolutionConfig::partition` restricts a stream to one partition, and `drain_partitioned_into` returns completed interior cells as records and cells that other partitions may also reach as unfiltered `PartialCell`s. `encode_partial_state` / `decode_partial_state` exchange partial states in the lossless spill format, and `PartialMerger` merges them and applies the filters. Results match a single scan for tiled and striped rasters, geographic and projected CRSs, mosaics under every overlap rule, quantiles, categorical data, filters and spilling. Child compaction is not supported with partitions.
- Python partitioned scans: `raster_h3.plan_partitions(path, target_chunks=...)` returns serializable partition specs, `RasterH3ArrowStream(..., partition=spec)` scans one of them with an extra nullable `partial_state` column marking cells that other partitions also reach, and `raster_h3.merge_partials(rows)` merges those rows into final cells (accepting PyArrow, Polars or Spark-typed input). Core gains `columnar::PartitionedBatchReader` and `merge_partial_batches` for engines. `examples/partition_overhead` measures the CPU cost of partitioning against a single scan.
- Partitioned scans in the DuckDB, DataFusion and SedonaDB adapters. DuckDB: `h3_raster_plan_partitions(path, target_chunks := ...)`, a `partition := spec` parameter on `h3_raster_continuous_aggregate` / `h3_raster_categorical_aggregate` (adds a `partial_state` BLOB column) and the `h3_merge_partials` / `h3_merge_categorical_partials` aggregates, which return a STRUCT of the scan's statistics. DataFusion: `with_partition` / `plan_partitions` on both providers (only `resolution` filters are pushed into partitioned scans). SedonaDB SQL: `h3_raster_plan_partitions`, a partition spec argument to the aggregate table functions, and the same two merge aggregates.
- `raster-h3-cli` partitioned scans for shell fan-outs (`xargs -P`, batch jobs): `plan <input> [--target-chunks N]` prints one partition spec per line, `ipc --partition <SPEC|@FILE> [--partition-index K]` scans one partition (adding the `partial_state` column), and `merge <part>... [--jsonl]` writes the final rows of all partition files plus their merged partial rows, equal to a single scan. Partition files carry an `RH3PART1` header, so `merge` refuses an incomplete or repeated set of partitions, or files from another plan, input or option set, before writing anything; it streams each file instead of loading it. Library: `plan_raster_partitions`, `read_partition_spec`, `merge_partition_files`. Core: `columnar::ipc::IpcStreamReader` reads an `RH3IPC01` stream one batch at a time (`read_ipc_stream` now uses it).
- `raster_h3.spark`: a Spark 4.0+ data source (Python Data Source API). `raster_h3.spark.register(spark)` then `spark.read.format("raster_h3").option("resolutions", "8,9").load(path)` (or `CREATE TEMPORARY VIEW ... USING raster_h3 OPTIONS (...)`) scans each partition planned by `plan_partitions` in its own Spark task, with the scan options of `RasterH3ArrowStream` as Spark options and Spark's signed types. `raster_h3.spark.merge_partials(df, ...)` merges the edge cells into final cells, equal to one unpartitioned scan; `raster_h3.spark.read(spark, path, **options)` does both, scanning the raster once. In SQL, `SELECT * FROM raster_h3_merge(TABLE(t) [, 'quantiles=p50, min_count=20'])` (a Python UDTF registered with the data source) merges a `raster_h3` scan without Python code. On Spark 4.1+, `register(spark, pushdown=True)` pushes `resolution` comparisons and `partial_state IS [NOT] NULL` into the scan; filters on statistics stay in Spark, because before the merge they would see a partition's share of a cell. PySpark is imported only by this module. Tested on Apache Sedona 1.9.1 (Spark 4.0.1), and with PySpark 4.1 for pushdown, in the `sedona-spark` CI job, together with the Apache Sedona demo's `mapInArrow` pipeline (`examples/sedona_spark/tests`). New guide: `docs/engines/spark.md`.

### Changed

- Horizon batches are sized by pixels (about two waves of worker windows, at least one chunk) instead of `aggregation_workers × 2` chunks. A horizon map holds a whole batch of cells, so with large strips or tiles each extra worker added whole chunks of cells, and a three-resolution run spilled even at a 2 GiB budget. That run is now 1.5× faster at 4 workers with no spill, and resolution 9 with quantiles no longer spills under the 64 MiB default (2.1× faster at 4 workers). Peak horizon-map memory no longer grows with the worker count. `docs/engineering.md` adds an aggregation-budget sizing estimate for fine resolutions.
- Horizon eviction keys (`compute_cell_south_lat`, a cell-boundary computation of ~584 ns) are now computed in the parallel aggregation workers instead of on the serial merge thread. Keys and output are unchanged. At resolution 11 with 4 workers the merge drops from 12.1 s to 2.0 s and the stream from 18.0 s to 10.6 s; see `docs/worker-scaling.md`. `StreamProfile::eviction_key_fallbacks` counts keys the merge still had to compute itself (normally 0).

### Fixed

- Built-in remote HTTP reads pin strong ETags per URL and send `If-Match` on subsequent range requests. Same-size object replacements, changed/missing response validators, and HTTP 412 fail instead of mixing cached metadata with another version’s pixels. Clones and retries retain each URL's validator, even when transports are retargeted; sources without strong ETags remain supported without a snapshot guarantee.
- `RasterH3Table` no longer passes a premature `LIMIT` to the inner reader or `StreamingTableExec` when any supplied filter is inexact or unsupported. Compacted scans and strict comparisons now leave enough rows for caller-side filtering; unfiltered and exact-filter scans retain limit pushdown.
- Continuous `stddev` (and `H3Accumulator::variance`) is now a reliability-weighted sample estimate, `M2 / (W - sum(w_i^2) / W)` with `W = sum(w_i)`, instead of `M2 / (W - 1)`. Fractional weights from super-sampling or bbox clipping made `W - 1` meaningless: two pixels of 100 and 200 with weights 0.4 and 0.6 reported a `stddev` of 0. The new estimator is invariant to rescaling the weights and equals the previous result whenever every pixel has weight one (center sampling, and super-sampled pixels wholly inside one cell), so most outputs are unchanged. Each pixel is one observation per cell: its sample weights in the same cell are combined before entering `sum(w_i^2)`, with or without quantiles, so a pixel's contribution does not depend on the number of sample points. `H3Accumulator` gains a public `sum_w2` field and `from_weighted_stats`; `from_stats` assumes unit weights. Spill runs and partial states carry `sum_w2`; the `RH3P` partial-state encoding is now version 2, and version 1 states are rejected because their weighted variance cannot be recovered, so all workers of a partitioned scan must run the same release.
- A `band` (or spectral formula band) the raster does not have is now an error when the stream opens, in every engine. The sample kernels clamped it to the last band, so `band := 5` on an RGBA raster silently aggregated the alpha band.
- `h3_parquet_to_pmtiles` (and the new Python `parquet_to_pmtiles`) wrote an empty archive when the H3 column was nullable, the default for Parquet written by Polars, PyArrow and DuckDB: the row-group pre-scan read it without a definition-level buffer, and the resulting error was swallowed.
- DataFusion-style providers leave predicates to the caller when compaction is enabled, and defer limits until after those predicates. Resolution and aggregate filters no longer discard compacted parents or change their statistics by filtering children. Applies to both compaction flags and continuous/categorical scans. The SedonaDB/DataFusion `RasterH3Table` now caps each filter's pushdown at the wrapped provider's status, so compacted SQL queries keep their `WHERE` clauses as DataFusion filters instead of returning unfiltered rows.
- A GeoTIFF whose WKT carries a nonzero `TOWGS84[...]` datum shift, or whose user-defined GeoKeys carry a nonzero `GeogTOWGS84GeoKey` (2062), no longer yields a CRS that silently drops the shift; no CRS is reconstructed from it. All-zero shifts (which GDAL commonly writes for NAD83 and WGS84) and CRS names that merely contain `TOWGS84` are still accepted.
- Calibrated (`scale`/`offset`) values and spectral indices that overflow to a non-finite value are now excluded the same way in every path: per-sample, same-cell spans and quantile sketches. Previously a span could fold an infinite sum or extreme into a cell that the per-sample path would have skipped.
- PMTiles `h3_hex` feature properties were written with a leading NUL and without their last digit; they now hold the full hex index.
- Malformed `remap` strings (an empty source token, a multibyte first character, or deeply nested brackets) return an error instead of panicking or exhausting the stack. They were reachable from DuckDB SQL.
- A deflate or zlib chunk that decompresses to fewer bytes than the chunk size is now an error. The short tail previously kept stale bytes from a recycled buffer, which were decoded as pixels.
- Remote reads from servers that ignore `Range` (answering the probe with the whole file) are served from the cached body instead of failing every later range request.
- Multi-band TIFFs with `PlanarConfiguration=Planar` (one band per strip or tile) are rejected when opened instead of being decoded as interleaved samples.

## [0.6.0] - 2026-11-06

### Added

- `raster-h3-sedona`: a real Apache DataFusion adapter (DataFusion `=54.1.0`, arrow `58`, matching SedonaDB) that registers into a plain `SessionContext` or SedonaDB's `SedonaContext::ctx`. It provides `RasterH3Table` (a `TableProvider` with projection, `LIMIT` and `Expr` filter pushdown, streamed zero-copy over the Arrow C Stream), the `h3_raster_continuous_aggregate` / `h3_raster_categorical_aggregate` table functions (with an optional CRS argument), and the H3 scalar UDFs. `wkb` and `h3_to_wkb` output are `geoarrow.wkb` fields in `OGC:CRS84`, so Sedona's `ST_*` functions accept them directly. It is a standalone workspace, so it adds nothing to the root `Cargo.lock`. A `sedona-e2e` feature runs the tests inside a real `SedonaContext`.
- `raster-h3-sedona` `h3_polygon_to_cells(geometry, resolution [, containment])` UDF returning `List<UInt64>`, with DuckDB's containment modes and NULL handling (the rows of a batch are polyfilled in parallel on the rayon pool), so polygons can be polyfilled and joined to raster cells on `h3_index` in DataFusion and SedonaDB.
- `raster-h3-sedona` spatial pushdown: `ST_Intersects`-style predicates and `ST_DWithin(..., d)` between a cell's geometry (`wkb` or `h3_to_wkb(h3_index)`) and a constant lon/lat geometry (a `geoarrow.wkb` literal or `h3_to_wkb(<cell>)`) push the constant's envelope, grown by `d` degrees for `ST_DWithin`, into the scan as a `Bbox`. `raster-h3-datafusion` widens it past the largest cell, so results match an unpruned scan.
- `raster-h3-sedona` Python bindings (`crates/raster-h3-sedona/python`, module `raster_h3_sedona`): `RasterH3Table.continuous(...)` / `.categorical(...)` implement SedonaDB's `__sedonadb_table_provider__` protocol (a `sedonadb_table_provider` capsule wrapping `sedona_extension::ExportedTableProvider`), so `sedonadb.connect().create_data_frame(table)` scans a raster with the same projection, limit and filter pushdown. `raster_h3_sedona.scalar_functions()` exports the scalar UDFs (with their aliases) as `sedonadb_scalar_kernel` capsules for `sd.register`. Tested against the `sedonadb` 0.5.0 wheel.
- Second DuckDB extension build targeting the stable **v1.5.6 C extension API**, shipped alongside the existing v1.2.0-API build (#76). Release artifacts now carry two trees: `v1.2.0/<platform>/` keeps the v1.2.0-API build (runs on DuckDB 1.2 through 1.5), while `v2.0.0/<platform>/` now ships a real v1.5.6-API build instead of a copy. Enable it with `cargo build --features duckdb-api-v1_5_6`.
  - `SET raster_h3_use_duckdb_fs = true` routes raster byte-range reads through DuckDB's file system, so `s3://`, `gs://`, `azure://` and `http(s)://` sources use the loaded httpfs configuration and `CREATE SECRET` credentials. The new `RASTER_H3_USE_DUCKDB_FS` environment variable enables it too.
  - `SET raster_h3_fetch_workers`, `SET raster_h3_decode_budget_mb` and `SET raster_h3_workers` configure the fetch/decode/aggregation pools per session. Values default to 0 (unset); an unset option falls back to the new `RASTER_H3_FETCH_WORKERS`, `RASTER_H3_DECODE_BUDGET_MB` and `RASTER_H3_WORKERS` environment variables. Explicit table-function arguments take precedence over both. These options and environment variables exist only in the v1.5.6-API build.
  - `COPY (...) TO '<path>' (FORMAT pmtiles, min_zoom N, max_zoom N)` writes a PMTiles pyramid through DuckDB's file system, replacing any existing file. The first column is the H3 index (`UBIGINT`, `BIGINT` or hex `VARCHAR`): rows with a NULL index are skipped and any other value that is not a valid H3 cell fails the COPY. Every other column becomes a feature property named `column_<position>`. Unknown options are rejected. Memory is bounded by `MEMORY_BUDGET_MB` (default 256): larger inputs are sorted through temporary files in DuckDB's `temp_directory`, and the archive streams straight to the destination without a temporary copy.
  - `h3_polygon_to_cells` validates a constant `resolution` (0..=15) and containment mode at plan time via a scalar bind callback and expression folding.
  - `h3_cell_to_geometry`/`h3_to_geometry`, the `h3_polygon_to_cells` geometry argument and the table functions' geometry column use the native `GEOMETRY` type unconditionally (the v1.2.0 build still falls back to `BLOB`/alias on DuckDB < 1.5).
  - `H3PmtilesTiler::export_h3_features` accepts features in any order with bounded memory (an external sort by latitude through temporary files, 256 MiB buffer by default) instead of holding every feature until the end. `pmtiles::ExternalFeatureExport` exposes the budget, spill directory and an output `Write` target; `PmtilesWriter` gains `new_in` (spill directory) and `finish_into` (stream to any writer).
  - Raster paths with any `scheme://` prefix other than `file://` (for example `gs://`, `az://`, `hf://`) are now treated as remote in every build. Without the DuckDB file system, schemes other than `http(s)://` and `s3://` fail with an "Unsupported remote protocol" error instead of a missing-file error.
- DuckDB 2.0 extension signing and custom repository support: `package_extension` gains `--signing-key` (`-k`, or `DUCKDB_EXTENSION_SIGNING_KEY`), `--public-key` (`-K`, or `DUCKDB_EXTENSION_PUBLIC_KEY`), `--repo-manifest` (`-m`), `--verify` and `--print-platform` to compute DuckDB's 1 MiB chunked SHA-256 tree hash, sign the 256-byte footer slot (`footer[278..534]`) with RSA-2048 PKCS#1 v1.5, verify signed `.duckdb_extension[.gz]` binaries, and generate `.well-known/duckdb-extension-repo.json` (`signature_keys`) for `CREATE EXTENSION REPOSITORY`. CI packages both `linux_amd64` (DuckDB ≥ 1.3 & 2.0+) and `linux_amd64_gcc4` (DuckDB 1.2) on Linux x86_64 and runs `duckdb_sql_smoke` against DuckDB v2.0.0, plus `duckdb_trusted_repository`, which installs and loads a signed build through `CREATE EXTENSION REPOSITORY` with signature checking on and rejects unsigned and wrong-key builds. The release repository bundle adds a `v2.0.0/<platform>` tree, the directory DuckDB 2.0 requests.
- Memory benchmark suite (`cargo test --release -p raster-h3-core --test memory`): seven scenarios (spill-run construction, forced spills with quantile sketches and high-cardinality categories, slow HTTP and Parquet consumers, many tiny chunks, concurrent streams), each variant in its own process, with allocator, request-count and spill checks that run in CI on every platform; RSS and wall time are reported only. `docs/testing.md` records a before/after measurement of the #60 prefetch byte budget. The counting allocator is shared with `profile_hotspots`.

### Changed

- Index each sample at every resolution through `h3o::LatLngIndexer`, sharing H3's resolution-independent projection and reusing the last cell per resolution while consecutive samples stay in the same face `IJK` cell; cells are identical. Requires h3o 0.11.1, the first release with `LatLngIndexer`. Add opt-in `.cargo/fma.toml` for x86_64 CPUs with FMA3.

### Fixed

- DataFusion: a pushed `FilterPredicate::Bbox` that misses every raster tile now scans empty instead of failing with "No mosaic tiles intersect the requested bounding box", so a spatial filter over an area without data returns no rows. A table-definition `with_bbox` that misses the raster still errors. Core exports the message as `raster::mosaic::NO_TILES_IN_BBOX`.
- DataFusion `FilterPredicate::Bbox` pushdown no longer changes the aggregates of cells straddling the box edge. The pushed box is widened by more than the largest cell diameter at the coarsest resolution, so every cell intersecting the box keeps the values of an unfiltered scan and the pushdown is a true `Inexact` superset. It is not pushed when compaction is on. `with_bbox` keeps its pixel-clipping semantics.

## [0.5.0] - 2026-10-28

### Added

- Strict transform mode: `MultiResolutionConfig::strict_transforms` fails the stream with the new `RasterH3Error::TransformFailures` as soon as a valid sample point is dropped by a failed coordinate transform. Exposed as DuckDB `strict_transforms := true` (every table function; exports report it in `status`), Python `strict_transforms=True` (`scan_raster_h3`, `read_raster_h3`, `RasterH3ArrowStream`) and DataFusion `with_strict_transforms(true)`. Off by default.
- Lenient scans report dropped samples too: Python `scan_raster_h3`, `RasterH3ArrowStream.iter_batches()` and `.to_dict()` emit a `RuntimeWarning` once the scan completes, and DataFusion providers take `with_transform_failure_counter`. The Python native library adds `raster_h3_py_create_arrow_stream_ex`, `raster_h3_py_open_batch_reader_ex`, `raster_h3_py_scan_json_ex` and `raster_h3_py_batch_reader_transform_failures`; the existing scan symbols keep their signatures.
- Transform-failure counts reach the engines: a `transform_failures` column in DuckDB's `h3_raster_to_parquet` / `h3_raster_to_pmtiles` (and `h3_parquet_to_pmtiles`, always 0) summary rows, one PostgreSQL `WARNING` at the end of the aggregate SRFs, a Python `RuntimeWarning` from `raster_to_parquet` / `raster_to_pmtiles`, and a CLI stderr warning from `parquet` / `pmtiles`. Core adds `MultiResolutionConfig::transform_failure_counter` for pipelines that own the streamer. The Python native library adds `raster_h3_py_export_parquet_with_stats` / `raster_h3_py_export_pmtiles_with_stats`; the existing export symbols keep their signatures.
- `transform_failures()` on the continuous and categorical streamers and batch readers: valid sample points dropped because their coordinate transform failed or left the valid latitude/longitude range (previously silent). Counted in every build. The CLI warns on stderr when it is non-zero.
- `profile_hotspots` example and `profile.yml` workflow measuring mosaic tile-scan scaling and nested-Rayon wave dispatch, with a counting allocator. `StreamProfile` gains `waves`, `bridged_waves` and `serial_waves` counters.
- GDAL band `SCALE`/`OFFSET` calibration: continuous statistics, quantiles and spectral indices now use `stored * scale + offset` per band (and per mosaic file). NoData is still matched on stored values. Opt out with DuckDB `scale_offset := false`, CLI `--raw-values`, DataFusion `with_scale_offset(false)` or `MultiResolutionConfig::apply_scale_offset`. Malformed scale/offset metadata is rejected when the file is opened.
- TIFF alpha: pixels whose `ExtraSamples` alpha sample is zero are excluded from continuous and categorical aggregation.

- `QuantilePlan` evaluates a list of `QuantileTarget`s with one sketch sweep per cell; `ContinuousBatchReader::tracks_quantiles()` and `columnar::quantiles_projected()` expose the quantile pushdown decision.
- Release quality gates covering lint, MSRV, engine/community builds, blocking dependency policy, package/version checks, wheels, fuzzing and Miri; weekly advisory and safety checks.
- GitHub release SHA-256 checksums and build provenance, validated wheel assets, contributor issue forms and PR checklist.
- WKB/EWKB, GeoTIFF metadata and chunk-predictor fuzz targets, generated conservation/merge/CRS tests, scoped Arrow Miri checks and Criterion streaming baselines.
- Core-only crates.io package policy and automated release metadata consistency checks (without publishing packages).

- CI `lint` job (rustfmt, Clippy with `-D warnings` including the `pg-extension` feature, rustdoc with `-D warnings`) and `msrv` job.
- Workspace `rust-version = "1.94"` (required by h3o 0.11) and shared `[workspace.lints]`.
- `SECURITY.md` and Dependabot configuration for Cargo, GitHub Actions and pip.
- `raster_h3_core::error::catch_unwind_or` for panic-safe `extern "C"` entry points.
- `CrsTransformer::bounds_certified` and certified (Lipschitz-enclosure) WGS84 bounds for transverse Mercator sources (`utm`, `etmerc`, exact `tmerc` on named ellipsoids), so bbox pruning stays sound for them. Explicit `+towgs84` shifts are certified only up to 1.5 km translation, 10″ rotation and 50 ppm scale.
- `spill_run_counts()` on the continuous and categorical multi-resolution streamers: spill runs per configured resolution.
- pytest suite for the Python package (`crates/raster-h3-python/tests/pytest`) against real Polars and PyArrow, and a `python-polars` engine in `manual-tests.yml` covering Polars 1.0, 1.4 and latest.

### Changed

- Workspace, Python package, PostgreSQL extension and DuckDB community-extension manifest versions bumped to `0.5.0` (PostgreSQL install script renamed to `sql/raster_h3--0.5.0.sql`; its definitions are unchanged from 0.4.0, and `sql/raster_h3--0.4.0--0.5.0.sql` lets existing databases run `ALTER EXTENSION raster_h3 UPDATE`). The community-extension manifest's `repo.ref` points at the 0.5.0 version-bump commit.
- Upgraded tiff to 0.11. 16-bit floating-point GeoTIFFs, which tiff 0.9 could not decode, are now read and widened to `f32`; the TIFF floating-point predictor (Predictor 3) is now implemented in `raster_h3_core::raster::predictor` because tiff no longer exports it.
- Upgraded h3o to 0.11 (polyfill now uses `h3o::geom::TilerBuilder`) and parquet to 60 (`flate2-rust_backend` codec feature). With h3o 0.11, `h3_polygon_to_cells(..., 'intersects_boundary')` returns the enclosing cell for a polygon that fits inside one cell, matching `covers`, instead of an empty list.
- The DuckDB reference moved to [`docs/sql-api-reference.md`](docs/sql-api-reference.md) (SQL API Reference) and a new [Polars API Reference](docs/polars-api-reference.md) documents the Python package's scan options, output schemas, `RasterH3ArrowStream`, exporters and H3 helpers. `docs/api-reference.md` now links to both.
- Python scans and exporters reject an empty `resolutions` (`""` or `[]`) with `Invalid resolutions` instead of silently using resolution 8. A NULL `resolutions` pointer in the C ABI still means `[8]`.
- Remote COG prefetching is bounded by bytes instead of chunk count: each range's size is reserved against `RemotePrefetchConfig::max_buffered_bytes` (new, default 32 MiB) before its request, covering requests in flight, and stays charged until the last chunk sliced from the response is dropped. Chunks share the response buffer instead of being copied out under the lock, and workers wait on a condition variable instead of a 5 ms polling loop. `get_chunk_payload`/`try_get_chunk_payload` now return `PrefetchedChunk` (derefs to `[u8]`) instead of `Arc<Vec<u8>>`; `held_bytes()`/`peak_held_bytes()` report budget use. Blocking requests are prioritized in any order, evicting unrequested prefetched responses when necessary and refetching their untaken chunks on demand without exceeding the byte budget (or one oversized range).
- `Cutline` overlap ownership caches each tile's centre unit vector and computes the sample's once per call, removing 8 trig calls per tile per overlapping sample (about 29 ns → 1.3 ns per tile); decisions are bit-identical. Documented the cost of driving streamers from a Rayon pool and when to set `aggregation_workers`.
- Continuous readers (core `ContinuousBatchReader::open`, and so the CLI, Python and DataFusion paths, plus the DuckDB scan) build per-cell quantile sketches only when a quantile column is projected, and compute all projected quantile columns of a cell in one sorted sweep instead of one sweep (and bin-key sort) per column. `H3Accumulator::iqr` uses one sweep for p25/p75.
- Keep Albers inverse constants in an immutable walker-local prepared projection, preserving public source-field construction and mutation without stale caches. Use portable multiply/add series evaluation, share row terms and exact cell-run advancement, and retain row hoisting for horizontal shear and `stream-profile` builds. The series can differ from the previous Newton iteration at sub-nanometre scale, which moves pixels lying on a cell edge (1 of 28.4M pixels in the Hawaii CFL Albers benchmark); the Hawaii WGS84 outputs were bit-for-bit identical.
- Label withdrawn stride-probing benchmark results as historical row-count comparisons only; use a monotonic benchmark timer and the direct Parquet exporter when the Polars IO plugin is unavailable.

- Long-format categorical output (core `CategoricalBatchReader` and the DuckDB `format := 'long'` scan) now expands one cell at a time and only as far as each batch needs, instead of eagerly queueing every category of a whole batch of cells (e.g. ~2M rows for 2,048 cells × 1,000 classes). Shannon entropy is skipped when no entropy column is projected.
- Restore safe bbox and mosaic-overlap pruning for built-in EPSG:3413/3031 using analytic radial/angular bounds; skip discarded bounds estimates for uncertified bbox tests. Add end-to-end pruning benchmarks with Lambert/LAEA controls.

- Python C ABI: a malformed `bbox`, invalid `resolutions` or unknown `format` now raises instead of scanning the whole raster, falling back to resolution 8 or treating the format as `wide`; Parquet and PMTiles exports reject invalid resolutions the same way.
- Python `scan_raster_h3` works on Polars 1.4–1.24 (positional `register_io_source` argument) and returns an empty frame with the schema instead of panicking on Polars before 1.28 when nothing matches.

- TM rejection certificates now follow proj4rs scale precedence (`k0`, then `k`) and fail open for duplicate or non-canonical PROJ parameters, preventing incorrect bbox pruning.

- Mosaic decode workers keep at most `MAX_OPEN_DECODERS_PER_WORKER` (16) tile decoders open, evicting the tile needed furthest in the future instead of using LRU, which thrashes on latitude bands wider than the cache. The next-use index is shared across workers; chunk delivery order and decoded-buffer budgets are unchanged.
- WKB export looks up the two pole cells per resolution from a precomputed table instead of indexing both poles for every emitted polygon, and only when a ring spans more than 180° of longitude.

- Replaced unmaintained `fxhash` with maintained `rustc-hash`, removed obsolete advisory exceptions, and denied wildcard dependency requirements.
- Replaced brittle two-second streaming test assertions with correctness-only tests and separate informational benchmarks.

### Fixed

- Polars' native Parquet reader (`pl.read_parquet` / `pl.scan_parquet`) failed with "Invalid thrift: bad data" on every Parquet / GeoParquet file from `raster_to_parquet`, the CLI `parquet` subcommand and DuckDB `h3_raster_to_parquet`. parquet 60 writes the `IEEE_754_TOTAL_ORDER` column order for FLOAT/DOUBLE columns with no way to opt out; Polars cannot decode it and PyArrow ignores those columns' min/max statistics. The export pipeline now rewrites those footer entries as the type-defined order after closing the file (`parquet::column_order::restore_type_defined_float_orders`). Files written before this fix still need `use_pyarrow=True`, or have to be regenerated.
- PMTiles vector-tile rings now have positive area in tile coordinates, as MVT 2.1 requires for exterior rings (they were all reversed), and the two pole cells are polar caps reaching the map edge instead of rings jumping back across the tile. `MvtFeature` holds up to `MAX_FEATURE_POINTS` (14) points.
- The GeoParquet `bbox` covers the cell geometries actually written instead of the raster's bounds, which cells extend past; the `geo` metadata is appended when the file is closed. Adds `encoding::extend_wkb_bounds`.
- WKB cell geometries are valid for planar GIS tools: cells crossing the antimeridian are written as a `MultiPolygon` cut at ±180° (instead of a ring with longitudes beyond ±180°), and the two pole cells are written as counter-clockwise polar-cap polygons (instead of an unchanged ring that self-intersects in longitude/latitude). Ordinary cells are unchanged. `WKB_BUF_LEN` grows from 192 to 771 bytes, and GeoParquet `geometry_types` now lists `Polygon` and `MultiPolygon`. Python's `h3_to_wkb` sizes its buffer from the new `raster_h3_py_wkb_buf_len()` instead of a hard-coded 192 bytes.
- Uncompressed GeoTIFFs with unspecified extra samples (for example RGB plus NIR) failed with "decoded chunk shorter than its declared dimensions" because the `tiff` decoder drops those samples; uncompressed chunks are now decoded from the `SamplesPerPixel` layout. Unrecognised compression codes are no longer mapped to uncompressed.
- Single-probability `QuantilePlan` evaluations use the scalar sketch query, avoiding batch result/rank-vector allocations per cell; empty plans skip sketch evaluation. Added p50/p90 scalar/batch/plan Criterion comparisons.
- `QuantileSketch::quantiles_batch` now returns exactly what `quantile()` returns for every target: NaN targets yield NaN instead of corrupting the sort (which could misorder results or panic), and degenerate `min`/`max` ranges match `q <= 0`/`q >= 1` handling.
- Quantile specs reject NaN percentiles (`'nan'`, `'pnan'`), which previously parsed because NaN fails both range comparisons. The DuckDB API reference lists the real presets (`'box'`, not the unsupported `'quartiles'`).
- Remote COG prefetch no longer reports a chunk as unavailable while its range request is still in flight. The queue previously treated "all ranges claimed" as "all ranges fetched", so decoders near the end of a scan could re-download chunk bytes and leave the late payload orphaned in the ready map.
- TIFF sample unpacking now rejects truncated buffers, overflowing dimensions, invalid strides and undersized destinations before indexing or copying; the new fuzz target caught the truncated-input regression.

- PostgreSQL scalar functions, `pg_srf_continuous_next`, the `fmgr` text/bytea functions, Python scalar and `h3_polygon_to_cells` exports, and Arrow stream / batch-reader release no longer abort the host process if Rust code panics.
- Replaced `AtomicUsize::try_update` (Rust 1.95) with `fetch_update` so the crate builds on its declared MSRV.
- Broken rustdoc link in `RemoteHttpSource::read_exact_range`; all Clippy warnings.
- `GeoTransform::coord_to_pixel` used an absolute determinant cutoff that rejected valid fine-resolution grids (e.g. 1e-8 degree pixels); it is now scale-relative and rejects non-finite affines. Opening a GeoTIFF now rejects a non-finite or singular affine transform.
- Sampled PROJ bounds could reject valid data: `transform_rect_bounds` now returns the whole globe if any probe fails, and `rejection_bounds` fails open for uncertified bounds instead of padding them by 10%.
- WGS84 and Web Mercator rect bounds kept unwrapped corner longitudes while per-sample bbox tests wrap every longitude, so a sample on a chunk edge could fall one ulp outside its chunk's rejection bounds; the corners are now wrapped the same way, and a corner just below 180° that rounds to -180° falls back to full longitude instead of reversing the bounds.

## [0.4.0] - 2026-10-21

### Added
- DuckDB community-extension build scaffolding: root `Makefile` and `extension-ci-tools` submodule (DuckDB's `c_api_extensions` makefiles), so `make configure && make release` produces `build/release/raster_h3.duckdb_extension` (stable C API, minimum DuckDB v1.2.0); `test/sql/raster_h3.test` sqllogictest run by `make test_release` ([DuckDB](docs/engines/duckdb.md#community-extension-build)).
- `h3_polygon_to_cells(geometry, resolution [, containment])` scalar (h3o polyfill) in DuckDB (`BLOB`/`GEOMETRY` → `UBIGINT[]`) and Python, with the `contains_centroid` (default), `contains_boundary`, `intersects_boundary` and `covers` containment modes ([API Reference](docs/sql-api-reference.md#h3_polygon_to_cells)). Backed by `raster_h3_core::scalar_ops::h3_polygon_to_cells_wkb` and a new WKB polygon reader.
- **Multi-engine Cargo workspace** ([Engines Overview](docs/engines/README.md)): the engine moved to `crates/raster-h3-core`; the DuckDB extension to `crates/raster-h3-duckdb`. The root `raster_h3` crate re-exports every member and still builds `libraster_h3` for DuckDB.
- `raster-h3-core` `columnar` module: `RecordBatch`/`ColumnSchema` model, `ContinuousBatchReader` / `CategoricalBatchReader`, Arrow C Data and C Stream interface, `RH3IPC01` binary stream and NDJSON writer; `scalar_ops` module with H3 helpers shared by all engines ([Core](docs/engines/core.md)).
- `raster-h3-datafusion`: DataFusion-style `TableProvider` / `ExecutionPlan` / `ScalarUDFImpl` with projection, filter and limit pushdown ([DataFusion](docs/engines/datafusion.md)).
- `raster-h3-python` and the `raster-h3` Python package: Arrow PyCapsule stream, Polars IO source (`scan_raster_h3`, `read_raster_h3`), H3 helpers, Parquet/PMTiles exporters; `py3-none-<platform>` wheels built by `.github/workflows/wheels.yml` ([Python & Polars](docs/engines/python-polars.md)).
- `raster-h3-pg`: PostgreSQL 13–18 extension with `h3_raster_continuous_aggregate` / `h3_raster_categorical_aggregate` SRFs and H3 scalar functions, plus a Docker-based real-server test (`scripts/pg_e2e.sh`, `tests/it/pg_extension_e2e.rs`) ([PostgreSQL](docs/engines/postgresql.md)).
- `raster-h3-cli`: `ipc`, `jsonl`, `parquet` and `pmtiles` subcommands with strict argument validation ([CLI](docs/engines/cli.md)).
- `tests/it/multi_engine_e2e.rs`: cross-engine parity on shared synthetic rasters.
- Built-in European national-grid EPSG codes with Helmert datum shifts: `27700` (OSGB36), `28992` (Amersfoort / RD New), `31466`–`31469` (DHDN Gauss-Kruger), `23028`–`23038` (ED50 / UTM); and ETRS89 codes treated as WGS84: `2154`, `3035`, `25828`–`25838` ([Datum Shifts](docs/crs-and-projection.md#datum-shifts)).

### Changed
- Workspace, Python package and PostgreSQL extension versions bumped to `0.4.0` (PostgreSQL install script renamed to `sql/raster_h3--0.4.0.sql`).
- The DuckDB community-extension manifest moved from `community_extension/` to `packaging/duckdb-community/description.yml`; it now points at `dmuldrew/raster_h3`, declares version `0.4.0` and excludes the opt-in musl and `windows_amd64_rtools` platforms.
- Repository and homepage URLs point to `github.com/dmuldrew/raster_h3` (previously `raster_h3_hexification`).
- `h3_parquet_to_pmtiles` (and `process_parquet_to_pmtiles` / `convert_to_pmtiles`) now return an error naming the available columns when an explicit `h3_column` is not found, instead of silently falling back to auto-detection or column 0.
- PROJ strings with 3- or 7-parameter Helmert shifts (`+towgs84=...`, or a named datum that implies one such as `+datum=OSGB36`) are now transformed via proj4rs instead of rejected. Grid-based datums (`+nadgrids` other than `@null`, `+datum=NAD27`) and unknown `+datum` names are still rejected with `CrsError`; a non-zero shift never takes a fast path ([Datum Shifts](docs/crs-and-projection.md#datum-shifts)).
- DuckDB scalar overloads (`h3_is_valid`, `h3_to_wkb`, `h3_cell_to_parent`, `h3_to_geometry`, `h3_cell_to_geometry`, `h3_polygon_to_cells`) are registered as scalar function sets. DuckDB before 1.5 rejected the second registration under a name, so only the first overload (e.g. `h3_is_valid(UBIGINT)`) was available there.
- Reorganise the documentation for the multi-engine workspace: the README is engine-neutral (Engines section after the introduction, topic deep dives at the end), the worked example has DuckDB and Polars versions, DuckDB install/Docker/SQL recipes/client examples moved to the [DuckDB deep dive](docs/engines/duckdb.md), and the Python, PostgreSQL, CLI and DataFusion deep dives gained matching recipes and troubleshooting sections. `docs/api-reference.md` is now titled the DuckDB SQL API Reference.

## [0.3.0] - 2026-10-15

### Added
- **Single-Pass Multi-Resolution Fusion**:
  - Concurrent multi-resolution aggregation (e.g. H3 Res 8 + Res 9) in a single unified scanline pass over each row slice.
  - Common sub-span stepping ($\text{step\_end} = \min_i(\text{span\_ends}[i])$) with single SIMD vectorized accumulation across active resolutions.
  - Multi-resolution super-sampling core intersection lookahead with boundary isolation.
  - Unified categorical run-length and class frequency evaluation.
  - Zero-overhead fast path preserved for single-resolution aggregation (`num_res == 1`).
  - Delivers up to 1.31× speedup on in-memory rasters and 1.17× speedup on 257-Megapixel datasets while halving I/O reads and tile decompression passes.
- **Parallel Background Decompression & Ingestion Optimization (Option 25)**:
  - **Lock-Free Buffer Recycling Pool**: Integrated `crossbeam_deque::Injector<DecodingResult>` for concurrent work-stealing buffer reuse across worker threads, eliminating continuous buffer allocation and deallocation across 15,840+ chunks.
  - **Single-Hop Bounded In-Order Queue (`OrderedPrefetchQueue<T>`)**: Removed the intermediate OS collector thread and dual-channel bottleneck in favor of direct worker-to-ring-buffer deposits, reducing thread context switches and providing zero-allocation batch drains (`drain_chunk_batch_into`).
  - **Adaptive Batch Horizon Sizing & Fixed-Array Sharding**: Scaled chunk batch horizons based on hardware parallelism (`(threads * 8).clamp(64, 256)`) and replaced dynamic shard allocation with fixed-size arrays (`std::array::from_fn`), eliminating 250k+ allocations.
  - **Hawaii Benchmark Throughput Gains**: Delivers +8.3% speedup on continuous scans (`CFL_HI.tif`), +5.7% speedup on categorical scans (`LF2024_FBFM40_HI.tif`), +9.7% speedup on dual-pyramid generation, and +21.1% faster Shannon entropy calculation.
- **Remote Cloud-Optimized GeoTIFF (COG) & S3 Streaming**:
  - Direct zero-copy streaming from remote HTTP, HTTPS, and AWS S3 sources without downloading full raster files to local disk.
  - HTTP range request prefetching and spatial chunk request coalescing with retry/backoff resilience.
- **Multi-File Raster Mosaics & Cutline Overlap Resolution**:
  - Multi-file mosaic ingestion via glob patterns, comma-separated lists, and GDAL VRT XML specifications.
  - Flexible spatial overlap rules: `Cutline` (Voronoi bisector partitioning with zero double-counting), `First` (painter's algorithm precedence), and `Average` (multi-observation blending).
  - Multi-threaded `PrefetchedMosaicReader` providing globally latitude-interleaved chunk decoding.
- **OGC GeoParquet 1.1 Specification Support**:
  - Built-in Parquet streaming writer emitting 125-byte closed WKB 2D Polygon hexagon geometries.
  - Generates compliant OGC GeoParquet 1.1 JSON metadata with PROJJSON `OGC:CRS84` datum ensemble and coordinate systems in Parquet FileMetaData.
  - Supports both standard (10-column) and compact (7-column) formats for continuous and categorical exports.
- **On-the-Fly Multi-Band Spectral Index Formulas**:
  - Streaming calculation of `NDVI`, `NDWI`, `NBR`, and `EVI` directly during raster ingestion.
  - $|denom| \le 10^{-12}$ division-by-zero singularity protection preventing `NaN` and `Inf` emissions.
- **DuckDB C-FFI String & Memory Safety**:
  - Verified 16-byte ABI layout for `duckdb_string_t` across inlined (lengths 0..=12), boundary (13, 15), and heap-allocated (32) strings.
  - Safe null-pointer and invalid UTF-8 fallback, with verified `delete_boxed` destructor lifecycle on custom bind state.
- **Comprehensive Test Suite Hardening**:
  - *Category 1*: `PrefetchedMosaicReader` multi-worker concurrency, in-order job delivery, buffer recycling, and clean early drop.
  - *Category 2*: OGC GeoParquet 1.1 JSON metadata deep validation and column projection row reading.
  - *Category 3*: Antimeridian crossing ($\pm 180^\circ$) UTM zone continuity, Arctic/Antarctic polar stereographic projections, and malformed PROJ handling.
  - *Category 4*: Categorical histogram 16-slot inline array vs heap `HashMap` spillover and Shannon entropy theoretical bounds ($\ln K$, $0.0$).
  - *Category 5*: SIMD Deflate and fast LZW corrupted byte stream fuzzing, truncated payload detection, and buffer auto-resizing.
- **Streaming Quantile Sketches**:
  - DDSketch-inspired log-key histogram (`QuantileSketch`) for streaming P50, P90, P95, P99, IQR, deciles, and custom percentile targets with sub-1% relative error.
  - Configurable via `quantiles` parameter (e.g. `quantiles := 'p50,p90,p99'`, `quantiles := 'iqr'`, `quantiles := 'deciles'`).
  - Zero-cost disabled path when quantiles are not requested.
- **Category Remapping**:
  - `CategoryRemapper` supporting exact (`10=Forest`), range (`20-29=Urban`), and wildcard (`*=Other`) mapping syntax for reclassifying categorical rasters during ingestion.
  - Configurable via `remap` / `remapping` / `classes` parameter.
- **Predicate Pushdown & Query Filters**:
  - Server-side filtering via `h3_cell`, `h3_hex`, `min_mean`, `max_mean`, `min_count`, and `min_majority_fraction` parameters.
  - `bbox` string parameter for bounding box specification (alternative to individual coordinate parameters).
- **Native WKB Geometry Emission**:
  - 125-byte OGC-compliant closed WKB 2D Polygon hexagon geometries via `geom := true` parameter.
  - Enables direct DuckDB Spatial extension interop and GeoParquet output.
- **Direct Native Parquet Export**:
  - `h3_raster_to_parquet` table function for single-command GeoTIFF → Parquet streaming export.
  - Supports OGC GeoParquet 1.1 metadata, compact format, and configurable compression (`snappy`, `zstd`, `gzip`, `lz4`, `brotli`).

### Changed
- Bound decoded chunk memory in bytes, not only by queue length: the mosaic prefetcher charges buffers being decoded, queued, aggregated and idle against `decode_budget_bytes` (SQL `decode_budget_mb`, default 256 MiB). Reservations are granted in job order before decoding; a chunk larger than the budget is decoded only when no other is held. Peak usage is reported as `StreamProfile::peak_decoded_bytes`.
- Account pending compaction groups in bytes; they now count toward `peak_active_bytes`, and `StreamProfile` reports `peak_compaction_bytes` and `forced_compaction_flushes`. An opt-in `compaction_budget_bytes` (SQL `compaction_budget_mb`) decomposes the groups nearest completion into child records once exceeded. Samples and totals are unchanged, but which groups compact then depends on batch timing and can vary between runs; unset, compaction stays deterministic.
- Index pending compaction groups with per-resolution heaps, so streaming completion checks and the published horizon cost O(log n) per finished group instead of a scan of every pending group per batch. Streaming completion flushes stop once the output buffer reaches its byte limit and resume on the next call.
- Fuse supersample projection, H3 assignment, and accumulation with reusable per-pixel scratch buffers; avoid repeated certification work and preserve individual quantile sample updates.
- Use absolute pixel coordinates consistently for indexing, sequential span discovery, and supersampling; remove incremental coordinate stepping and obsolete width-prediction state.
- Remove unused profiling counters, sampling-bound helpers, and the `raster_h3::h3` compatibility alias. Rust callers should use `h3o` directly; callers of removed scanline helpers must migrate to the stateless indexing/span functions.
- Replace Hawaii aggregation goldens with per-pixel reference comparisons. External-data tests remain ignored by default and fail explicitly if invoked without their datasets.
- Document aggregation budgets, spill behavior, and uncertified projected eviction without unconditional process-memory or geometric-skip claims.
- **Rust API change:** `fetch_next_batch`, `drain_completed_into`, and `advance_until_completed` now return `Result`; callers must propagate or handle failures (for example, `streamer.fetch_next_batch(2048)?`). The `ParquetStreamer` and record-queue interfaces also propagate `Result`.
- Removed the approximate `H3NeighborDiskCache` and `can_use_neighbor_cache` helpers and their unused per-row geometry fields. Boundary-heavy supersampling may be slower with exact indexing; center-sampled scanline aggregation retains its existing fast path.
- **Strict CRS Validation on GeoTIFF Ingestion**:
  - Eliminated silent fallback to `Wgs84Identity` when GeoTIFF metadata lacks embedded CRS definitions or uses unrecognized projection codes.
  - Ingestion now fails immediately with `RasterH3Error::CrsError` instructing the user to supply `crs` or `source_crs` explicitly (e.g. `crs := 'EPSG:4326'`, `crs := 'EPSG:5070'`).
  - Prevents silent data corruption, invalid hexagon emission, or empty result sets when ingesting rasters in projected meter coordinates.
  - User-specified `custom_crs` / `crs` now takes strict priority over any embedded raster metadata.
- **`bind_utils` Modularization**:
  - Split monolithic bind state management into focused submodules: `bind_helper`, `chunk_writer`, `lifecycle`, `parsing`, `record_queue`, and `registration`.
- **Codebase Refactoring**:
  - Centralized NoData casting and dispatch into `src/aggregator/nodata.rs` with unified `dispatch_decoding!` macro.
  - Macro-collapsed 10-arm buffer decoding and 6-arm direct-decoding branches in `src/raster/geotiff.rs`.
  - Added structured `RasterH3Error::UnsupportedEpsg { code, detail }` error variant.
  - Unified continuous and categorical scanline loops into generic `ScanlineEngine` trait with `scanline_walk` in `src/aggregator/multi_horizon/walker.rs`.
  - Consolidated test GeoTIFF generation across all integration test suites into generic `TestGeoTiffBuilder`.

### Fixed
- Reject fractional, nonfinite, and out-of-range integer NoData markers instead of truncating or saturating them to valid pixel values.
- Return complete remote byte reads across cache blocks and use a cached full-file HTTP response for large reads.
- Preserve supersamples that fall inside a bounding box when their pixel center falls outside it.
- Reject compact multi-resolution requests that would emit both a requested parent cell and a compacted child-cell parent.
- Validate HTTP partial-content status, range offsets, total size, and body length before accepting remote COG bytes.
- Preserve finite Float32 values when the NoData marker is NaN, including span statistics and variance.
- Apply full affine coordinates to rotated/sheared raster centers and subpixel samples, including WGS84 and Web Mercator. Disable north-up scanline shortcuts for these rasters.
- Mix all 64 bits of H3 indices when choosing aggregation shards, preventing resolutions 0–13 from collapsing into a single shard. Added distribution tests across resolutions 0–15 and local neighborhoods, plus continuous/categorical merge and eviction checks with one and four Rayon threads.
- Propagate chunk decoding and remote prefetch errors through continuous/categorical streamers, DuckDB table functions, and Parquet/PMTiles exporters. Failed streams continue returning an error on subsequent reads instead of reporting successful EOF.
- Deliver prefetch initialization failures even when earlier chunk slots are still empty.
- Replace approximate nearest-centroid subpixel assignment and core-span checks with direct H3 indexing.
- Publish Parquet exports only after successful completion, preserving an existing destination on stream failure.

## [0.2.0] - 2026-08-30

### Added
- **PMTiles v3 Leaf Directories Implementation**:
  - Implemented automatic chunking of PMTiles directory indices into 4,096-entry leaf directory blocks with `run_length = 0` root pointer entries.
  - Compressed root directories from ~87 KB down to ~122 bytes, strictly adhering to the PMTiles v3 initial 16 KB HTTP range request specification (`bytes=0-16383`) and eliminating `unexpected EOF` buffer truncation in `pmtiles.js`.
- **Per-Resolution Statistical Metadata (`h3_resolution_stats`)**:
  - Automatically computes and embeds multi-resolution statistical envelopes (cell count, min, max, mean, stddev, sum, purity, distinct classes, Shannon entropy) directly in PMTiles JSON metadata.
- **Enhanced PMTiles Studio Viewer (`pmtiles_viewer/`)**:
  - Dual Continuous and Categorical visualization modes with auto-detection from metadata.
  - LANDFIRE FBFM40 fuel model preset colormaps, custom category label/color editor, and class-level filtering.
  - Offline local file drag-and-drop and file picker support via `pmtiles.FileSource` (FileReader API) allowing 100% offline inspection on `file://` URLs.
  - Interactive 3D hexagon extrusion, wireframe mesh overlay, and resolution-adaptive color normalization.
  - Python HTTP server with wildcard CORS and byte-range request streaming support.

### Changed
- **Single-Pass Multi-Resolution Vector Tiler**:
  - Eliminated premature mid-stream tile eviction to ensure all vector tiles are accumulated across the entire raster and encoded with unique Hilbert/ZXY tile IDs.
  - Expanded categorical class frequency tracking from 20 up to 256 classes per hexagon.

### Fixed
- **PMTiles v3 Web Compatibility**:
  - Resolved `Search engine null is not supported` extension collisions and added solid fallbacks in WebGL shaders for unmapped categorical classes.
  - Added MapLibre GL error interceptors and diagnostic visual wireframes for instant debugging.

## [0.1.0] - 2026-08-26

### Added
- **Continuous raster aggregation** via `h3_raster_continuous_aggregate` (alias: `h3_raster_continuous`)
  - Single-pass Welford online statistics: mean, stddev, count, min, max, sum
  - Southernmost Scan-Line Horizon Eviction for constant O(scan front) memory (~15 MB)
  - Row-constant latitude hoisting eliminating 99.8% of coordinate projection math
  - Linear longitude stepping with single-cycle addition per pixel
  - In-register run accumulation eliminating ~98% of hash table probes
  - Scanline run-skipping for 8–16 pixels per CPU cycle throughput
  - Branchless hardware min/max via `minsd`/`maxsd` instructions
- **Categorical raster aggregation** via `h3_raster_categorical_aggregate` (alias: `h3_raster_categorical`)
  - Wide format: majority class, majority fraction, unique class count, JSON histogram
  - Long format: normalized (hex, category, count, fraction) rows
  - Shared streaming engine with categorical-specific `CategoricalAccumulator`
  
### Changed
- Replaced `SpatialCoherenceCache` with `H3ScanlineLookahead` algorithm, resolving a massive spherical trigonometry bottleneck by using exponential jump-guessing and binary search, resulting in a ~2.6x overall throughput speedup.

### Added
- **Sub-pixel super-sampling** with 8 presets: center, RGSS, hexagonal, Gaussian PSF, 5-point quincunx, 8-rooks, 9-point grid, 16-point grid
- **Scalar helper functions**: `h3_to_string`, `string_to_h3`, `h3_to_lat`, `h3_to_lng`, `h3_get_resolution`
- **Spatial ROI bounding box pruning** via `min_lon`, `min_lat`, `max_lon`, `max_lat` parameters
- **CRS override support** via `source_crs` parameter with proj4rs pure-Rust reprojection
- **Zero-copy I/O** via `memmap2` with async double-buffered prefetching
- **Docker container** with multi-stage build, bundled DuckDB CLI, and demo script
- **Query planner integration**: cardinality estimation and parallel `init_local` distribution

[Unreleased]: https://github.com/dmuldrew/dggs_stream/compare/v0.10.1...HEAD
[0.10.1]: https://github.com/dmuldrew/dggs_stream/compare/v0.10.0...v0.10.1
[0.10.0]: https://github.com/dmuldrew/dggs_stream/compare/v0.9.0...v0.10.0
[0.9.0]: https://github.com/dmuldrew/dggs_stream/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/dmuldrew/dggs_stream/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/dmuldrew/dggs_stream/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/dmuldrew/dggs_stream/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/dmuldrew/dggs_stream/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/dmuldrew/dggs_stream/compare/c63dd46...v0.4.0
[0.3.0]: https://github.com/dmuldrew/dggs_stream/tree/c63dd46
