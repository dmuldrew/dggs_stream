# CLI Deep Dive: `dggs-stream-cli`

[← Engines Overview](README.md) · [← Back to README](../../README.md)

> **Start here**
>
> - Every command and option: [Usage](#usage).
> - First run: [Basic continuous aggregation](#basic-continuous-aggregation) and [Categorical aggregation](#categorical-aggregation).
> - What each output looks like: [Output Formats](#output-formats).
> - Files for other tools and web maps: [Export to GeoParquet and PMTiles](#export-to-geoparquet-and-pmtiles).
> - Climate and weather data in Zarr: [Climate cubes](#climate-cubes-zarr).
> - Many machines or a shell pipeline: [Partitioned scans](#partitioned-scans) and [Shell pipelines](#shell-pipelines).

**Environment migration:** rename any `RASTER_H3_*` variables in shell scripts or job configuration to `DGGS_STREAM_*`, preserving suffixes and values. The old names are ignored. See the [core guide](core.md) for remote raster settings.


`dggs-stream-cli` ([`crates/dggs-stream-cli`](../../crates/dggs-stream-cli)) is a single
executable that streams raster aggregations to stdout or writes Parquet/PMTiles files. It
is meant for shell pipelines, batch jobs and engines that can run an external command,
such as ClickHouse executable table functions.

The same source ([`src/bin/dggs_stream.rs`](../../crates/dggs-stream-cli/src/bin/dggs_stream.rs))
builds two binaries:

| Binary | Built by |
| :--- | :--- |
| `dggs-stream-cli` | `cargo build --release -p dggs-stream-cli`; also installed onto `PATH` by the `dggs-stream` Python wheel |
| `dggs-stream` | the root crate (`cargo build --release` / `cargo install --path .`) |


**Binary stream migration:** regenerate old `RH3IPC01` streams and `RH3PART1` partition files using the current release. New files use `DGGSIPC1` and `DGGSPRT1` respectively; old headers are rejected. Use `.dggs` for new example filenames (the extension is not the format discriminator). Update producers and consumers together.

## Usage

```text
dggs-stream-cli ipc     <input> [options]        Stream DGGSIPC1 batches to stdout or -o <file>
dggs-stream-cli jsonl   <input> [options]        Stream JSONEachRow (NDJSON) to stdout or -o <file>
dggs-stream-cli polyfill <input.geojson|-> [options]  Write feature-to-cell rows as JSON Lines
dggs-stream-cli zarr    <store|kerchunk.json> [options]  Zarr climate cube to cells, see Climate cubes
dggs-stream-cli parquet <input> -o <out> [opts]  Write GeoParquet
dggs-stream-cli pmtiles <input> -o <out> [opts]  Write a PMTiles v3 archive
dggs-stream-cli parquet-to-pmtiles <in.parquet> -o <out> [--cell-column NAME] [--grid GRID]
                                               Transcode any cell-indexed Parquet file to PMTiles v3
dggs-stream-cli plan    <input> [options]        Print partition specs (JSON Lines), see Partitioned scans
dggs-stream-cli merge   <part>... [options]      Combine partitioned `ipc` outputs into final cells
```

For raster commands, `<input>` can be a path, folder, glob, comma-separated list or VRT (it may also be
given with `-i/--input`). A folder means the `.tif` and `.tiff` files in it. Folders and globs leave
subfolders out. Mosaic overlaps use the `cutline` rule.

`polyfill` reads GeoJSON, not rasters, and takes only `--grid`, `-r/--resolution` (a single
resolution), `--containment` and `-o`; it rejects every other option. In the table below, "all"
means the raster commands.

| Option | Applies to | Meaning |
| :--- | :--- | :--- |
| `--grid <h3\|a5\|s2\|healpix>` | all | Grid to index onto (default `h3`); the index columns are `{grid}_index` / `{grid}_hex` |
| `-r, --resolutions <LIST>` (alias `--resolution`) | all; `polyfill` takes one resolution as `-r/--resolution` | Resolutions of the grid, e.g. `8` or `7,8,9` (default `8`); H3 0–15, A5 and S2 0–30, HEALPix 0–29. `auto`, `auto-finer`, `auto-coarser`, `auto+N`, `auto-N`: the resolution whose cells match the pixel size ([Grids](../grids.md#automatic-resolution)) |
| `-c, --categorical` | all | Categorical aggregation |
| `--format <wide\|long>` | `ipc`, `jsonl` | Categorical layout (default `wide`) |
| `--crs <CRS>` (alias `--source-crs`) | all | Source CRS override, e.g. `EPSG:4326` |
| `--nodata <FLOAT>` | all | NoData override |
| `--nodata-policy <omit\|emit>` | all (ground-area scans require `omit`) | `emit` outputs every cell a pixel falls in, with count 0 and null statistics where every sample is NoData |
| `--emit-nodata-value <NUM>` | all | Under `emit`, the value of those statistics instead of null |
| `--decimals <N>` | all | Round floating-point statistics to `N` decimals (0–15) |
| `--transfer <assign_centers\|interpolate\|overlay\|auto>` | all except partitioned `ipc` | How pixels map onto cells ([Transfer Modes](../transfer-modes.md)); defaults to `auto`, which picks bilinear `interpolate` for continuous scans with cells finer than pixels, weighted `overlay` from `1:1` up (and for all categorical scans), and `assign_centers` where required (`--formula`, `--strict-transforms`, `--overview auto`, count histograms, partitioned scans, non-`center` `--sampling`, or only `> 500 km` cells). Explicit `--transfer auto` reports the choice on stderr |
| `--overview <native\|auto>` | raster scans and exports | Select native pixels (default) or a reduced COG image for approximate center assignment or interpolation. |
| `--interpolation <nearest\|bilinear\|bicubic\|lanczos>` | `--transfer interpolate` | Interpolation (default `bilinear`) |
| `--sampling <center\|rgss\|5point\|gaussian\|hex\|8rooks\|9point\|16point>` | `assign_centers`, `--transfer interpolate`, `--transfer auto` | Quadrature sampling pattern ([Super-Sampling](../super-sampling.md)): sub-pixel for `assign_centers`, sub-cell polygon sampling for `interpolate` (`--transfer overlay` rejects non-`'center'`) |
| `--overlay-weighted <true\|false>` | `--transfer overlay` | `false` counts every touched pixel once |
| `--valid-coverage-threshold <0..1>` | `--transfer overlay` | Minimum valid fraction of selected overlap, measured by area even for unweighted statistics. Mass-preserving scans are exempt. |
| `--mass-preserve` | `--transfer overlay` | Normalize each pixel's weights so `sum` adds up to the raster's total |
| `--histogram <values\|N:min:max\|e0,e1,...>` | `ipc`, `jsonl` | Structured per-cell histogram (implies `-c`) |
| `--histogram-weight <count\|area>` | with `--histogram` | `area` weights by overlap and runs `--transfer overlay` |
| `--histogram-normalize <none\|fraction\|density>` | with `--histogram` | `density` needs bins |
| `--decode-workers <N>` | all | Chunk decode threads (default `(cpus - 2)` clamped to 4–12) |
| `--aggregation-workers <N>` | `--transfer overlay`, `--transfer interpolate` | Threads clipping and accumulating cells; `1` runs serially, the default uses the ambient Rayon pool |
| `--profile` | all | Print a runtime profile on stderr ([Scan Options](../scan-options.md#runtime-profile)) |
| `--raw-values` | all | Aggregate stored values without GDAL band scale/offset calibration |
| `--bbox <min_lon,min_lat,max_lon,max_lat>` | all | WGS84 bounding box |
| `--ground-area` | `ipc`, `jsonl`, `parquet`, `pmtiles` | Compute area-weighted statistics for one raster with a single band (and optionally an alpha band) in any supported CRS: continuous, or with `--categorical` the retained area of each class. With `--transfer overlay`, integrate over partial pixels. Parquet and PMTiles files record the weighting and units in their metadata. A PMTiles file holds only the resolutions given, without coarser overview cells, so add coarse ones for low zooms (`-r 4-8`). Both formats take no partitions, `--columns`, `--limit` or `--bands`. |
| `--compression <codec>` | `parquet` | snappy (default), zstd, lz4 (raw), gzip, brotli or none. Applies to each file in a parent-partitioned dataset and to multiband output. |
| `--bands <list or all>` | `ipc`, `jsonl`, `parquet` | Select one-based bands of an interleaved or band-separated raster with center assignment or `--transfer overlay`, e.g. `--bands 3,1 --columns h3_hex,wkb,band_3_mean,band_1_count`. |
| `--columns <c1,c2,…>` | `ipc`, `jsonl`, multi-band `parquet` | Column projection, in the given order. Include `wkb` when projecting GeoParquet. |
| `--limit <N>` | `ipc`, `jsonl`, multi-band `parquet` | Maximum rows |
| `--partition <SPEC\|@FILE>` | `ipc` | Scan one partition (see [Partitioned scans](#partitioned-scans)) |
| `--partition-index <K>` | `ipc` | Line `K` of the plan file given as `--partition @FILE` |
| `-o, --output <PATH\|->` | all | Output file; `-` or omitted means stdout (required for `parquet`, `pmtiles` and `parquet-to-pmtiles`, which cannot write to stdout) |
| `--cell-column <NAME>` (aliases `--h3-column`, `--h3-col`) | `parquet-to-pmtiles` | Cell column, integer or hex string, matched case-insensitively (default: the first `{grid}_index` / `{grid}_hex` column, else `cell` or `hex`). The grid is read from the column's name (`s2_index`, `healpix_hex`, ...); ambiguous names require `--grid` |
| `-h, --help` | | Help |

Arguments are validated strictly: unknown flags, missing values, resolutions outside
the grid's range, malformed numbers, a bbox without exactly four numbers, an unknown column name
and a second positional input are all errors. Errors go to stderr with exit status `1`.
Every subcommand also prints a warning to stderr when valid samples were dropped because
their coordinate transform failed (see [transform-failure diagnostics](core.md#transform-failure-diagnostics)).

Column names come from the core schemas (see the
[overview](README.md#output-schemas)); `--columns` with a name that does not
exist in the selected schema fails before any raster is read.

## Approximate reads from COG overviews

![Left: internal COG overview pyramid (IFD 0 native 30 m through IFD 3 240 m) overlaid to scale against a ~28,000 m² target cell; --overview auto selects IFD 2 (120 m, 6.25% I/O) as the coarsest overview pixel fitting inside the cell while rejecting IFD 3. Right: compatibility rules noting that assign_centers and interpolate read the selected overview, overlay and partitioned scans always stay on native IFD 0, auto resolution/transfer measure native pixels first, and categorical previews require nearest or mode overviews.](../../assets/cog_overview_selection.svg)

```sh
dggs-stream-cli jsonl imagery.tif --grid h3 -r 8 --overview auto --columns h3_hex,count,mean
```

For each input tile, `--overview auto` selects the coarsest compatible internal image whose
estimated ground pixel area fits within the smallest requested mean cell area. It measures
native pixels near the bbox center when supplied. Stderr reports the selected TIFF image
directory (IFD) and dimensions for each tile. IFD 0 is the native image. Auto transfer and
auto resolution are determined from native pixels before this selection.

The reader uses reduced images in the primary TIFF directory chain, as written by GDAL's
COG driver. A masked base image requires a matching overview mask. If no suitable image is
available, the scan uses native pixels. Overlay always uses native pixels. Partition plans
refer to native chunks and cannot be combined with automatic overview selection.

Each overview pixel counts as one observation in `assign_centers`. Cell coverage, sums,
extrema and class frequencies can change. Interpolation samples the chosen image, so even
nearest-neighbor values can differ. For categorical previews, use overviews built with a
class-preserving method such as nearest or mode. The CLI uses the samples stored in the COG.

To compare HTTP response bytes, wall time, cell counts, and mean differences on a local
pyramid, run the loopback benchmark with a release build:

```sh
python3 benchmarks/benchmark_cog_overview.py target/release/dggs-stream-cli imagery.tif --resolution 8
```

## Vector polygon fill

```sh
dggs-stream-cli polyfill parcels.geojson --grid s2 -r 12 --containment covers -o cells.jsonl
```

Supply WGS84 longitude/latitude GeoJSON polygons, multipolygons, Features or FeatureCollections.
Use a single Feature per line and `-` for stdin to process large inputs one feature at a time.
A FeatureCollection is read as one JSON document. The command writes one row per feature and
cell with `feature_id`, `resolution`, and the grid's numeric and hexadecimal index columns.
It preserves string and numeric feature IDs and uses the zero-based input feature position
when the ID is missing. Null geometry yields zero rows. Cells are sorted and deduplicated
within each feature. Overlapping features retain their separate rows.

Select one integer resolution (default 8) and one of the four [containment modes](../grids.md#polygon-fill)
with `--containment` (default `center`). The default grid is H3.
With `--containment full`, S2, HEALPix and A5 can return cells covered jointly by parts
of one feature that share an edge at ±180°. Holes and gaps still exclude cells.

## Points

`points` aggregates point events onto cells, as Python's
[`points_to_cells`](../polars-api-reference.md#points_to_cells) does, and `point-shares` lists
each point's cells and fractions, as [`point_shares`](../polars-api-reference.md#point_shares)
does. Both read a Parquet file, an Arrow IPC file or stream, an NDJSON file (one JSON object
per line), or Arrow IPC or NDJSON on stdin (`-`) for a live feed; which of the two is told
from the first bytes. Builds with the `kafka` feature also read [Kafka topics](#kafka-input).

```sh
# Mean speed per resolution-8 and -9 cell, each ping spread over its accuracy radius
dggs-stream-cli points pings.parquet -r 8,9 --value speed --accuracy accuracy_m -o cells.jsonl

# Dominant land-use class of the pings per cell, columns named x and y
dggs-stream-cli points pings.parquet -r 8 --lon x --lat y --value land_use --kind categorical

# A live feed: 5-minute windows, written as each closes; points up to 30 s late still count
tail -f pings.ndjson | dggs-stream-cli points - -r 9 --value speed --time ts \
    --window 300 --allowed-lateness 30

# Visits per cell: pings in a cell at most 5 minutes apart are one session
tail -f pings.ndjson | dggs-stream-cli points - -r 10 --time ts --session-gap 300 \
    --allowed-lateness 60

# Each ping's cells, to join back to the pings by their row number (`point`)
dggs-stream-cli point-shares pings.parquet -r 9 --accuracy accuracy_m -o shares.jsonl
```

**Columns.** `--lon` and `--lat` name the coordinate columns (default `lon` and `lat`).
`--value`, `--weight`, `--accuracy` and `--time` are optional; without `--value` each point
counts 1, so `count` and `sum` are (weighted) point counts. Parquet columns must be top-level
INT32, INT64, FLOAT or DOUBLE, signed or unsigned (write DECIMAL columns as DOUBLE); a
categorical `--value` keeps integer class codes exact. A point with a null coordinate, value or weight, an invalid
coordinate, or a non-positive weight is skipped, and the skipped count is printed on stderr.

**Accuracy.** `--accuracy` gives a radius in meters: the point is split into
`--accuracy-samples` equal samples (default 32) over a disk (`--accuracy-model disk`, the
default) or a circular normal with 68% within the radius (`gaussian`). `exact` gives each cell
its share of the disk's area without sampling. `--max-accuracy`
skips points with a larger radius.

**Windows.** `--time` with `--window SECONDS` aggregates tumbling event-time windows aligned
to the epoch, adding `window_start` and `window_end` columns in epoch milliseconds. A window
closes once the latest time read, less `--allowed-lateness`, passes its end, and its cells
are written then. A point whose window has closed is dropped and counted on stderr; if more
than `--max-late-fraction` of the timed points (default 0.5) were late, the run fails
instead, since the input is far from time order. For input in no time order, such as a
historical file, `--allowed-lateness inf` keeps every window open until the input ends, so
no point is late (the open windows share `--aggregation-budget-mb`, past which the largest
spill to disk; a finite lateness that covers the disorder is faster).
`--slide SECONDS` (at most `--window`) starts a window that often, so windows overlap and
each point counts in every window holding it; it is late only once all of them have closed.
`--session-gap SECONDS`, in place of `--window`, aggregates sessions per cell: runs of the
cell's points each less than the gap after the one before, from the first point
(`window_start`) to the last plus the gap (`window_end`). A point within the gap of two
sessions joins them, a session is written once the latest time read, less
`--allowed-lateness`, passes its end, and a point earlier than that is late. Open sessions
are held in memory. The time
column may be a Parquet TIMESTAMP (any unit, or Spark's legacy INT96), DATE or a number of
seconds, or in NDJSON a
number of seconds or an RFC 3339 string (`2024-05-01T12:00:00Z`; no offset means UTC).

**Partitions.** For a feed read from several partitions, `--partition-column` names an integer
column with each point's partition, and the watermark follows the slowest one. No window
closes before `--partitions N` of them have sent a point, and `--idle-timeout SECONDS` leaves
out one that has gone quiet (see [watermarks per
partition](../polars-api-reference.md#watermarks-per-partition)).

**Live feeds.** NDJSON on stdin is read in batches of whatever has arrived, so a slow feed is
not held back to fill a batch. JSON Lines output (the default, `--format jsonl`) is flushed
after every batch, so each window appears as soon as it closes; `--format ipc` writes one
binary stream. With stdin input, `-o file` writes the file in place, so it grows as windows
close (other inputs write a temporary file and rename it at the end). Without `--window`, cells are complete only at the end of the input, unless the
input is sorted north to south and `--order north_to_south` says so.

**Other options** mirror `points_to_cells`: `--grid`, `--quantiles`, `--min-count`,
`--compact true|identical` with `--compaction-tolerance`,
`--aggregation-budget-mb` (memory for open cells before they spill to disk) and `--partial`,
which adds a mergeable `partial_state` column (hex in JSON Lines). Merge partial outputs, for
example several days or shards, in DuckDB:

```sql
SELECT h3_index, resolution, h3_merge_partials(unhex(partial_state)) AS cell
FROM read_json_auto(['day1.jsonl', 'day2.jsonl'])
GROUP BY ALL;
```

`point-shares` writes `point` (the row number in the input), `resolution`, the grid's index
column and `fraction`, in point order. Points it would skip have no rows.

### Kafka input

```sh
cargo build --release -p dggs-stream-cli --features kafka      # kafka-tls adds TLS and SASL SCRAM
dggs-stream-cli points kafka://broker-1:9092,broker-2:9092/pings -r 9 --value speed --time ts \
    --window 60 --allowed-lateness 10 --idle-timeout 30
```

Each message's value is one JSON object. Every partition is read, or those listed in
`--kafka-partitions`, each with its own watermark. `--kafka-from earliest|latest` says where
to start (default `latest`), `--kafka-until-end` stops at the end of the topic (its
`-o` file is replaced only once the replay succeeds), and
`--kafka-config FILE` passes librdkafka settings, one `key=value` per line. The features build
librdkafka (and OpenSSL) from C source, so they are off by default.

The reader joins no consumer group and commits no offsets: a restart starts where
`--kafka-from` says, and may write a window again or miss points. For exactly-once results use
the [micro-batch consumer](../stream-processors.md#a-micro-batch-kafka-consumer-without-flink).

## Tracks, stay points and enrichment

`tracks` lists the cells moving things pass through between their fixes, `stays` where they
stopped, and `enrich` adds the statistics of each point's cells, as Python's
[`track_cells`](../polars-api-reference.md#track_cells),
[`stay_points`](../polars-api-reference.md#stay_points) and
[`enrich_points`](../polars-api-reference.md#enrich_points) do.

```sh
# Cells crossed by each vessel, not drawn across gaps of more than two hours
dggs-stream-cli tracks ais.parquet --track mmsi --time ts -r 8 --max-gap 7200 -o visits.jsonl

# Stops of an hour or more within 300 m, with the cell of each
dggs-stream-cli stays ais.parquet --track mmsi --time ts --radius 300 --min-duration 3600 -r 9

# Each ping with the elevation of the cells it may lie in
dggs-stream-cli parquet dem.tif -r 9 -o dem_cells.parquet
dggs-stream-cli enrich pings.parquet --cells dem_cells.parquet --columns mean --prefix dem_ \
    --accuracy accuracy_m --coverage dem_coverage
```

`tracks` and `stays` read the inputs of `points`, hold all fixes in memory to sort them, and
write times in epoch milliseconds and durations in seconds. `enrich` reads the points as
Parquet or NDJSON (stdin included, so it works on a live feed) and writes one JSON object per
point: its own fields, then the statistics.

## Lines and polygons

`geometries` aggregates lines and polygons onto cells, splitting each polygon by the share of
its area in each cell and each line by the share of its length, with the output columns of
`points`. It reads a Parquet or GeoParquet file whose `--geometry` column (default
`geometry`) holds WKB `POLYGON`, `MULTIPOLYGON`, `LINESTRING` or `MULTILINESTRING` values in
WGS84 longitude/latitude degrees.

```sh
# Census tract population onto resolution-8 hexagons: sum per cell adds back up to the
# tracts' total (areal interpolation)
dggs-stream-cli geometries tracts.parquet -r 8 --value population -o cells.jsonl

# Area-weighted mean of a density (price per m², a modeled rate) over the covered part of
# each cell; count is the covered area in m²
dggs-stream-cli geometries zones.parquet -r 9 --value price_m2 --weight-by area

# Land-use class coverage per cell: class areas, majority class and purity
dggs-stream-cli geometries parcels.parquet --geometry geom -r 10 --value land_use \
    --kind categorical --weight-by area

# Road length per cell: count is the meters of road in each cell
dggs-stream-cli geometries roads.parquet -r 9 --weight-by length
```

**Weights.** `--weight-by fraction` (the default) adds each feature's value to a cell with the
fraction of the polygon's area (or the line's length) there as its weight: `sum` splits values
that are totals and conserves them, and `count` is the expected number of features.
`--weight-by area` (polygons) uses the area in m² instead: `mean` is the area-weighted average
of the values over the part of the cell the polygons cover, and `count` (or a categorical
scan's class counts) is covered area. `--weight-by length` (lines) uses the length in meters
along the sphere: `mean` is the length-weighted average and `count` is total line length.
`--weight` multiplies any of them.

**Areas** are measured on the sphere (radius 6,371,008.8 m) with polygon and cell edges taken
as straight lines in Lambert's cylindrical equal-area projection, which matches published
cell geometry to within slivers for anything smaller than a continent. A polygon's fractions
sum to exactly 1. Cells wholly inside a polygon take their whole area; only the cells along
its rings are clipped, so the work grows with the polygon's boundary. Split a polygon that
crosses the antimeridian at ±180°, or give it continuous longitudes beyond ±180°. Line lengths
are great-circle lengths on the same sphere, and a line's fractions also sum to exactly 1.

A row with a null geometry, value or weight, WKB that is not a line or polygon, or a feature
with no area or length is skipped and counted on stderr; a polygon that would cover more than the polygon-fill
limit at a resolution fails the run. Every cell completes at the end of the input, spilling
to disk past `--aggregation-budget-mb`. `--value`, `--weight`, `--kind`, `--quantiles`,
`--min-count`, `--partial`, `--grid` and `--format` work as for `points`; the point-only
options (`--lon`, `--lat`, `--accuracy*`, `--time`, windows and `--order`) are refused.

## Climate cubes (Zarr)

`zarr` puts a climate or weather cube, a variable over time, latitude and longitude, onto cells,
as Python's [`scan_zarr`](../polars-api-reference.md#scan_zarr) does. It reads Zarr v2 and v3
stores from a local directory, HTTP or S3, and Kerchunk JSON references. [What Zarr
is](../../README.md#climate-cubes-to-zarr-pyramids)

```sh
# Every time step: one row per cell and hour
dggs-stream-cli zarr era5.zarr -v 2m_temperature -r 2 -o hourly.jsonl

# The mean over time of each cell, with cells about the size of the cube's pixels
dggs-stream-cli zarr era5.zarr -v 2m_temperature -r auto --time-agg mean

# The highest of the first 3 steps, on HEALPix, pixels split between the cells they overlap
dggs-stream-cli zarr era5.zarr -v 2m_temperature --grid healpix -r 2 \
    --time-slice 0:3 --time-agg max --transfer overlay

# One pressure level of a cube that has several
dggs-stream-cli zarr levels.zarr -v t -r 1 --sel level=1 --time-agg mean
```

| Option | Meaning |
| :--- | :--- |
| `-v, --variable <NAME>` | Variable to read; may be left out when the store has only one |
| `-r, --resolutions <LIST>` | As for rasters, but `auto` by default |
| `--time-agg <none\|mean\|min\|max\|sum\|pool>` | `none` (default) writes a row per cell and time step. `mean`, `min`, `max` and `sum` fold each cell's step values into one; `pool` merges the statistics of all steps |
| `--time-slice <START:END>` | Time steps to read, counted from 0, without `END` |
| `--sel <DIM=INDEX>` | Position, counted from 0, on a dimension other than time and space; repeat for each. Needed when that dimension is longer than 1 |
| `--x-dim`, `--y-dim`, `--time-dim <NAME>` | Names of the dimensions, if they are not recognized |
| `--traversal <auto\|time_major\|space_major>` | Order in which chunks are read; affects speed, not values |
| `--grid`, `--transfer`, `--interpolation`, `--overlay-weighted`, `--mass-preserve`, `--ground-area`, `--crs`, `--nodata`, `--raw-values`, `--bbox` | As for [rasters](#usage). `--ground-area` refuses a grid whose outer pixels reach past the poles, such as one with pixel centers at 90° |
| `--kind <auto\|continuous\|categorical>` | Cubes with a time axis must be continuous |
| `--format <jsonl\|ipc>`, `-o, --output <FILE>` | JSON Lines (default) or `DGGSIPC1`, to stdout unless `-o` is given |

**Output.** Without folding, rows have the cell, `resolution`, `time` and the usual statistics
(with `--ground-area`, the area and area-weighted ones).
`time` is in microseconds since 1970-01-01 UTC, or the cube's own numbers for calendars that have
no such date, such as `360_day`. With `--time-agg mean`, `min`, `max` or `sum`, rows have `value`
and `time_count`, the number of steps with data. `pool` gives the usual statistics.

The command takes no other raster options, such as `--columns`, `--limit` or `--decimals`, and it
does not write Zarr. Choosing statistics, rollups and writing a
[Zarr pyramid](python-polars.md#write-a-climate-cube-as-a-zarr-pyramid) are in Python.

## Output Formats

### `jsonl`

One JSON object per row. Non-finite floats and nulls become `null`; `wkb` is a lowercase
hex string. Keys are emitted in alphabetical order (not `--columns` order); consumers that
match by name, such as ClickHouse `JSONEachRow`, are unaffected.

```bash
dggs-stream-cli jsonl dem.tif -r 8 --columns h3_hex,mean,count --limit 3
# {"count":64.0,"h3_hex":"8828308281fffff","mean":42.0}
```

### `ipc`

`DGGSIPC1`, the workspace's binary columnar stream. It is **not** Apache Arrow IPC; read it
with `dggs_stream_core::columnar::ipc::read_ipc_stream` or against the layout in the
[Core deep dive](core.md#dggsipc1-stream-and-ndjson). Use `jsonl`, or the Python Arrow
stream, when the consumer expects standard formats.

### `parquet` and `pmtiles`

`parquet` always writes GeoParquet 1.1 (WKB geometry, see [cell geometry](../sql-api-reference.md#cell-geometry), + `geo` metadata) and reports nothing
on stdout. `pmtiles` writes one zoom range per requested resolution (see
[PMTiles & Multi-Resolution](../pmtiles.md)).

```bash
dggs-stream-cli parquet dem.tif -r 7,8 -o dem_h3.parquet
dggs-stream-cli pmtiles landcover.tif -c -r 5,6,7,8 -o landcover.pmtiles
```

#### Hive-partitioned H3 output

Pass `--partition-by-parent-res R` to write a new directory. Choose an H3
resolution no finer than the coarsest requested output. For example, this
places resolution 8 and 9 cells in directories named `h3_06=<parent hex>`.

```bash
dggs-stream-cli parquet dem.tif -r 8,9 --partition-by-parent-res 6 -o dem_by_parent
```

DuckDB can filter on the Hive column before opening individual files.

```sql
SELECT h3_index, mean
FROM read_parquet('dem_by_parent/*/*.parquet', hive_partitioning = true)
WHERE h3_06 = '862830827ffffff';
```

Each part has the single-file export's columns and GeoParquet metadata, with
bounds for its own geometries. A parent can contain several part files. Coarser
parents reduce the number of small files. The CLI stages the complete dataset
before publishing it and requires a fresh output path for each run. Empty
results include one schema-only part. Categorical and selected-band exports use
the same layout.

### `parquet-to-pmtiles`

Turns any Parquet file with a DGGS cell column into a PMTiles v3 archive, one cell feature per
row with the other columns as properties, the same transcoder as DuckDB's
[`h3_parquet_to_pmtiles`](../sql-api-reference.md#parquet-pmtiles-v3-export-h3_parquet_to_pmtilesparquet_path-output_pmtiles-)
and Python's `parquet_to_pmtiles`. The input can come from `dggs-stream-cli parquet`, or from
any engine that writes Parquet (DuckDB `COPY`, Spark, Polars), so cells can be filtered,
joined or aggregated there before tiling. Zoom levels follow the cells' resolutions (see
[PMTiles & Multi-Resolution](../pmtiles.md)). Raster options (`-r`, `--crs`, ...) do not
apply and are rejected.

Rows whose cell value is null or invalid for the selected grid are skipped, and their count is reported
on stderr; nothing is written to stdout. A file with no valid cell at all, a cell column that is
neither an integer nor hexadecimal text (with or without `0x`), and a damaged row group are errors.

Dates and times become ISO 8601 text and decimals become numbers. Nested columns (structs, lists,
maps) and binary columns have no tile property type: they are left out, named on stderr and listed
in the archive metadata as `omitted_columns`. A binary `wkb`, `geometry` or `geom` column is left out
without a message, because tiles draw the cell from its id.

```bash
dggs-stream-cli parquet-to-pmtiles census_h3.parquet -o census_h3.pmtiles --cell-column cell_id --grid h3
```

## Recipes

These mirror the [DuckDB SQL recipes](duckdb.md#sql-usage--recipes) for the options the CLI
exposes.

### Basic continuous aggregation

```bash
dggs-stream-cli jsonl elevation.tif -r 8 --columns h3_index,h3_hex,mean,count,min,max,sum
```

### CRS, NoData and bounding box

```bash
dggs-stream-cli jsonl temperature_global.tif -r 9 \
  --crs EPSG:4326 --nodata -9999 \
  --bbox -122.50,37.70,-122.35,37.85 \
  --columns h3_hex,mean,count
```

### Multiple resolutions in one pass

```bash
dggs-stream-cli jsonl elevation.tif -r 6,7,8 --columns resolution,h3_hex,mean \
  | jq -c 'select(.resolution == 8)'
```

### Other grids and pixel-sized cells

```bash
dggs-stream-cli jsonl elevation.tif --grid s2 -r 15 --columns s2_index,mean
dggs-stream-cli jsonl elevation.tif --grid healpix -r auto      # cells about one pixel in size
dggs-stream-cli parquet elevation.tif --grid a5 -r auto-1 -o a5.parquet
```

### Fine cells, area weighting, histograms and empty cells

```bash
# Cells finer than the pixels: interpolate a value at each cell center
dggs-stream-cli jsonl elevation.tif -r auto+2 --transfer interpolate --interpolation bicubic
# Crossover cells or intra-cell spread: sub-cell quadrature with bicubic interpolation
dggs-stream-cli jsonl elevation.tif -r auto --transfer interpolate --interpolation bicubic --sampling rgss
# Population counts: split each pixel across the cells it overlaps, keeping the total
dggs-stream-cli parquet population.tif -r 7 --transfer overlay --mass-preserve -o pop.parquet
# Per-cell histogram of a continuous raster in four bins, as fractions
dggs-stream-cli jsonl elevation.tif -r 8 --histogram 4:0:2000 --histogram-normalize fraction
# Keep all-NoData cells (count 0), round statistics, and see where the time went
dggs-stream-cli jsonl elevation.tif -r 8 --nodata-policy emit --decimals 2 --profile
```

### Sampling the output

```bash
dggs-stream-cli jsonl elevation.tif -r 8 --limit 5      # stops aggregation after 5 rows
```

### Categorical aggregation

```bash
# Wide: majority class, dominance and the JSON histogram
dggs-stream-cli jsonl worldcover_2021.tif -c -r 8 \
  --columns h3_hex,majority_class,majority_fraction,unique_classes,total_count,histogram

# Histogram lookups with jq (histogram is a JSON string)
dggs-stream-cli jsonl worldcover_2021.tif -c -r 8 --columns h3_hex,histogram \
  | jq -c '{h3_hex, urban: (.histogram | fromjson | .["50"])} | select(.urban != null)'

# Long: one row per (cell, class)
dggs-stream-cli jsonl worldcover_2021.tif -c --format long -r 8 \
  --columns h3_hex,category,count,fraction \
  | jq -c 'select(.category == 50 and .fraction >= 0.25)'
```

### Export to GeoParquet and PMTiles

```bash
dggs-stream-cli parquet elevation.tif -r 8 -o elevation_h3.parquet
dggs-stream-cli pmtiles california_elevation.tif -r 6,7,8 -o california_elevation.pmtiles
dggs-stream-cli pmtiles worldcover_2021.tif -c -r 5,6,7,8 -o worldcover.pmtiles

# Filter or join in another engine, then tile the result
dggs-stream-cli parquet elevation.tif -r 8 -o elevation_h3.parquet
duckdb -c "COPY (SELECT h3_index, mean FROM 'elevation_h3.parquet' WHERE mean > 500)
           TO 'highlands.parquet'"
dggs-stream-cli parquet-to-pmtiles highlands.parquet -o highlands.pmtiles
```

### Remote COG & S3 streaming

```bash
dggs-stream-cli jsonl https://example.com/rasters/cog_elevation.tif -r 8 --limit 10
dggs-stream-cli parquet s3://my-geospatial-bucket/landsat/scene_01.tif -r 9 -o scene_01_h3.parquet
```

### Multi-file mosaics

Quote globs so the shell does not expand them; overlaps use the `cutline` rule.

```bash
dggs-stream-cli jsonl 'tiles/tile_*.tif' -r 8
dggs-stream-cli jsonl tile_west.tif,tile_east.tif -c -r 8
```

### Joins

The CLI has no join of its own; stream into an engine that does. With DuckDB (no extension
needed):

```bash
dggs-stream-cli jsonl california_elevation.tif -r 8 --columns h3_index,mean | duckdb -c "
  SELECT r.h3_index, r.mean, p.total_population
  FROM read_ndjson_auto('/dev/stdin') r
  JOIN 'population_h3.parquet' p USING (h3_index)
  WHERE r.mean > 500"
```

## Integrations

### ClickHouse executable table function

```sql
SELECT h3_hex, mean, count
FROM executable(
    'dggs-stream-cli jsonl /data/dem.tif -r 8 --columns h3_hex,mean,count',
    JSONEachRow,
    'h3_hex String, mean Float64, count Float64'
)
ORDER BY count DESC
LIMIT 10;
```

For ClickHouse's `executable`, the command must be in the server's `user_scripts`
directory (or referenced through a wrapper script there).

### Partitioned scans

One raster or mosaic can be split across processes (`xargs -P`, GNU parallel, batch-job
arrays), each reading a disjoint set of TIFF tiles or strips. The result has exactly the
cells and values of a single scan.

```bash
# 1. Plan from metadata: one JSON spec per line, ~256 tiles/strips each.
dggs-stream-cli plan dem.tif --target-chunks 256 -o plan.jsonl

# 2. Scan each partition (any process or machine that can read dem.tif).
seq 0 $(( $(wc -l < plan.jsonl) - 1 )) | xargs -P 8 -I{} \
  dggs-stream-cli ipc dem.tif -r 8 --partition @plan.jsonl --partition-index {} -o parts/{}.dggs

# 3. Merge: final rows pass through, cells split across partitions are combined.
dggs-stream-cli merge parts/*.dggs -o dem_r8.dggs          # or --jsonl
```

- `plan` takes `--target-chunks <N>` (default 256), `--crs`, `--bbox` and `-o`. Plan and
  scan with the same input, `--crs` and `--bbox`: a raster with another layout, or a scan
  with another bbox, refuses the spec (`different mosaic`). Rasters that differ only in
  pixel values share a layout, so one plan serves them all.
- `--partition` takes a spec inline (one line of the plan, e.g. from
  `xargs -d '\n' -I{} … --partition '{}'`) or `@FILE`: a file with one spec, or a plan file
  with `--partition-index`.
- A partition file is a small `DGGSPRT1` header (magic, `u32` length, JSON naming the
  partition spec, the input and the value-changing options) followed by the normal
  `DGGSIPC1` stream with a nullable `partial_state` column: null rows are final cells, set
  rows are this partition's share of a cell that other partitions also reach. Only `ipc`
  output is accepted (that is what `merge` reads);
  `--limit`, `--format long`, `parquet` and `pmtiles` are refused with `--partition`, and
  `--columns` must keep `h3_index` and `resolution`.
- `merge` first checks the headers and columns of all files, and refuses before writing
  anything unless they are every partition of one plan exactly once (it names missing or
  repeated partitions), scanned from the same input with the same resolutions, `--crs`,
  `--nodata`, `--raw-values`, `--bbox`, categorical mode and `--columns`. It then streams
  the files one batch at a time, writing every final row, then the merged rows; only
  partial rows are kept in memory.
  Categorical input is recognized from its columns; pass `-c` when the projection has
  only shared columns (`h3_index`, `h3_hex`, `resolution`, `wkb`). The output's columns
  are the scan's, without `partial_state`, so it can be used as an unpartitioned `ipc`
  result (rows in a different order).
- `--ground-area` center scans partition the same way (`ipc --ground-area --partition ...`).
  Their header records `ground_area`, so `merge` combines the partial rows of boundary cells
  into the ground-area columns (`pixel_count`, `retained_area_m2`, `area_weighted_sum`,
  `area_weighted_mean`) and refuses to mix them with ordinary partitions. Categorical
  ground-area partitions (`--ground-area -c`) record `categorical` too and merge into the
  categorical ground-area columns. `--columns` must keep the index column and
  `resolution`; `--transfer overlay` is refused with `--partition`.

### Shell pipelines

```bash
dggs-stream-cli jsonl dem.tif -r 8 --columns h3_index,mean | duckdb -c \
  "SELECT count(*), avg(mean) FROM read_ndjson_auto('/dev/stdin')"

dggs-stream-cli jsonl dem.tif -r 8 | jq -c 'select(.count > 100)'
```

## Library API

The binary is a thin wrapper over [`src/lib.rs`](../../crates/dggs-stream-cli/src/lib.rs), the public facade over implementation modules `stream.rs` (scan streaming and multiband output), `partition.rs` (plans and partition headers), `merge.rs` (partition-file merging), `export.rs` (direct Parquet/PMTiles export and transcoding), `args.rs` (subcommand parsing), and internal `ground_area.rs` (area-weighted output). Its re-exported public API is:

| Item | Purpose |
| :--- | :--- |
| `parse_stream_args(args, default_format)` | Parse arguments into `CliStreamOptions` and an optional output path |
| `CliStreamOptions` | `input_path`, `resolutions`, `categorical`, `categorical_format`, `source_crs`, `nodata`, `apply_scale_offset` (true), `bbox`, `columns`, `batch_size` (2048), `limit`, `output_format`, `partition` |
| `stream_raster_to_writer(&opts, &mut impl Write)` | Stream IPC or JSONL to any writer; returns rows written |
| `export_raster_to_parquet(...)`, `export_raster_to_pmtiles(...)` | File exports |
| `plan_raster_partitions(input, target_chunks, crs, bbox)`, `write_plan(&plan, w)` | Plan partitions; write them as JSON Lines |
| `read_partition_spec(spec, index)` | Parse a spec, or `@FILE` (with `index` for a plan file); sets `CliStreamOptions::partition` |
| `merge_partition_files(&CliMergeOptions, w)` | Merge partition files; `parse_plan_args` / `parse_merge_args` parse the subcommands |

## Testing

```bash
cargo test -p dggs-stream-cli        # argument parsing, IPC round trip, JSONL, plan/partition/merge vs one scan
cargo test -p dggs_stream --test it multi_engine_e2e # runs the built binary for all four subcommands
```

### Ground-area-weighted statistics

For a north-up, single-band WGS84 raster, this command assigns each valid pixel
to the grid cell containing its center. Its ellipsoidal footprint supplies the
weight. The same option works with H3, A5, S2 and HEALPix.

```sh
dggs-stream-cli jsonl temperature.tif --ground-area --grid h3 -r 8 \
  --columns h3_hex,pixel_count,retained_area_m2,area_weighted_mean
```

Each row includes the grid-specific index and hex ID, resolution, valid pixel
count, retained area in square meters, area-weighted sum (value × m²), and
area-weighted mean (original units). The mean divides the weighted sum by
the retained area. Ground-area scans require `--nodata-policy omit` (the default). NoData pixels contribute neither count nor area. Use
`--ground-area` with `ipc` to stream the same columns in binary form.

For a land-cover raster, add `--categorical` to weigh each class by the ground it covers
rather than by its pixel count:

```sh
dggs-stream-cli jsonl landcover.tif --ground-area -c --grid h3 -r 6 \
  --columns h3_hex,majority_class,majority_fraction,class_areas_m2
```

Each row has the index, hex ID and resolution, `pixel_count`, `retained_area_m2`,
`majority_class` with its area (`majority_area_m2`) and share of the retained area
(`majority_fraction`), `unique_classes`, and `class_areas_m2`, a JSON object mapping
each class to its retained area in square meters. `--transfer overlay` measures each
class's area on the exact cell polygons. Class remapping and the pixel-count and
majority-share filters are available through the [core API](core.md#categorical-ground-area-scans).

---

<!-- page-nav: written by scripts/docs_nav.py; edit the page list there -->

[← Spark & Apache Sedona](spark.md) · [Back to README](../../README.md) · [Rust Core →](core.md)
