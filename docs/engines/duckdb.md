# DuckDB Deep Dive: `dggs-stream-duckdb`

[← Engines Overview](README.md) · [← Back to README](../../README.md)

> **Start here**
>
> - Install: [Pre-compiled binaries](#pre-compiled-binaries), or try it in [Docker](#docker-quickstart).
> - First queries: [Basic continuous aggregation](#basic-continuous-aggregation) and [Categorical aggregation](#categorical-aggregation).
> - Join cells to your tables: [Spatial joins](#spatial-joins).
> - Save results: [Export to GeoParquet](#export-to-geoparquet) and [PMTiles v3 export](#pmtiles-v3-export).
> - It won't load: [Troubleshooting](#troubleshooting). Every function and option is in the [SQL API Reference](../sql-api-reference.md).

**Environment migration:** replace the `RASTER_H3_` prefix with `DGGS_STREAM_` for `WORKERS`, `FETCH_WORKERS`, `DECODE_BUDGET_MB`, `USE_DUCKDB_FS` and shared core settings (see [core guide](core.md)). Preserve values and restart the process after updating its environment. The old names are ignored; SQL session settings are unchanged by this environment cleanup.


`dggs-stream-duckdb` ([`crates/dggs-stream-duckdb`](../../crates/dggs-stream-duckdb)) is the
DuckDB loadable extension. It talks to DuckDB only through the stable C API (no
`libduckdb` link, no C++). The crate itself is an `rlib`; the root `dggs_stream` crate
re-exports it and builds the `libdggs_stream.{so,dylib,dll}` that `LOAD` opens.

DuckDB is the engine with the widest parameter coverage: every option of the core engine
(sampling, bands, spectral formulas, quantiles, remapping, compaction, worker and memory
budgets) is a named SQL parameter, and it is the only engine that transcodes
pre-aggregated Parquet into PMTiles. For every parameter and output column, see the
[DuckDB SQL API Reference](../sql-api-reference.md).

- [Install](#install)
- [Docker Quickstart](#docker-quickstart)
- [SQL Usage & Recipes](#sql-usage--recipes)
- [Client Languages (Python, Node.js, R)](#client-languages-python-nodejs-r)
- [Build, Package, Load](#build-package-load)
  - [Community Extension Build](#community-extension-build)
- [Internals](#entry-points) — entry points, registered functions, table function lifecycle, geometry output, FFI safety
- [Troubleshooting](#troubleshooting)
- [Testing](#testing)


**DuckDB export summary migration:** use `total_cells` instead of `total_hexagons` and `cells_per_sec` instead of `hexagons_per_sec` (Parquet throughput). These columns describe cells of any supported grid.

## Install

### Pre-compiled binaries

Pre-compiled extensions are published for all major platforms:

| Platform | Compatible Environments | Asset Filename |
| :--- | :--- | :--- |
| **`osx_arm64`** | macOS Apple Silicon (M1/M2/M3/M4) | `dggs_stream-osx_arm64.duckdb_extension.gz` |
| **`osx_amd64`** | macOS Intel x86_64 | `dggs_stream-osx_amd64.duckdb_extension.gz` |
| **`linux_amd64`** | Ubuntu, Debian, CentOS, Fedora (glibc, DuckDB ≥ 1.3 & 2.0+) | `dggs_stream-linux_amd64.duckdb_extension.gz` |
| **`linux_amd64_gcc4`** | Ubuntu, Debian, CentOS, Fedora (glibc, DuckDB 1.2) | `dggs_stream-linux_amd64_gcc4.duckdb_extension.gz` |
| **`linux_arm64`** | AWS Graviton, Raspberry Pi 4/5, AArch64 | `dggs_stream-linux_arm64.duckdb_extension.gz` |
| **`windows_amd64`** | Windows 10/11, Windows Server (x64) | `dggs_stream-windows_amd64.duckdb_extension.gz` |

The release builds are not signed by DuckDB, so DuckDB must be allowed to load unsigned
extensions. `allow_unsigned_extensions` can only be set when DuckDB starts, not with `SET` in a
running session (that fails with *Cannot change allow_unsigned_extensions setting while database
is running*):

| Client | How to allow unsigned extensions |
| :--- | :--- |
| Command line | Start it with `duckdb -unsigned` |
| Python | `duckdb.connect(config={'allow_unsigned_extensions': 'true'})` |
| Node.js | `new duckdb.Database(':memory:', { allow_unsigned_extensions: 'true' })` |
| R | `dbConnect(duckdb::duckdb(), config = list(allow_unsigned_extensions = "true"))` |

The same applies to an extension you build yourself. A signed extension installed from a
[trusted repository](#option-b-install-via-custom-repository) on DuckDB 2.0+ needs none of this.

#### Option A: Install via release URL

```sql
-- In a session started with `duckdb -unsigned`
-- Replace <platform> with your platform identifier (e.g. osx_arm64, linux_amd64)
INSTALL 'https://github.com/dmuldrew/dggs_stream/releases/latest/download/dggs_stream-<platform>.duckdb_extension.gz';
LOAD 'dggs_stream';

SELECT extension_name, loaded FROM duckdb_extensions() WHERE extension_name = 'dggs_stream';
```

#### Option B: Install via custom repository

**DuckDB 2.0+ (Trusted Custom Extension Repository with Key Pinning):**

When hosting the signed `duckdb-extension-repository-v1.2.0.zip` bundle (which includes `.well-known/duckdb-extension-repo.json` and `v2.0.0/<platform>/dggs_stream.duckdb_extension.gz`; DuckDB requests the directory named after its own version), DuckDB 2.0 pins the repository's RSA-2048 public key at `CREATE` time, prints its SHA-256 fingerprint, and verifies the extension signature on every `INSTALL` and `LOAD` without needing `allow_unsigned_extensions`. The prefix can be an `https://` URL or a local directory. The bundle only contains the manifest when the release was signed:

```sql
SET allow_extension_repositories = 'allowed';
CREATE EXTENSION REPOSITORY IF NOT EXISTS dggs_stream_repo
    WITH PREFIX 'https://your-extension-host.example.org/duckdb-repository';

INSTALL dggs_stream FROM dggs_stream_repo;
LOAD dggs_stream FROM dggs_stream_repo;
```

Later sessions only need `LOAD dggs_stream FROM dggs_stream_repo;` (no opt-in). A plain `LOAD dggs_stream;` does not find extensions installed from a custom repository.

**DuckDB 1.2–1.5 (Legacy `custom_extension_repository`):**

```sql
-- In a session started with `duckdb -unsigned`
SET custom_extension_repository = 'https://github.com/dmuldrew/dggs_stream/releases/latest/download';
INSTALL dggs_stream;
LOAD dggs_stream;
```

#### Option C: Manual download & local load

Download from [Releases](https://github.com/dmuldrew/dggs_stream/releases), unzip it, then:

```sql
-- In a session started with `duckdb -unsigned`
LOAD '/path/to/dggs_stream-<platform>.duckdb_extension';
```

To build the extension from source instead, see [Build, Package, Load](#build-package-load).

## Docker Quickstart

The [`Dockerfile`](../../Dockerfile) builds the workspace, packages the DuckDB extension,
installs the DuckDB CLI and a sample GeoTIFF (`/data/sample_sf.tif`), and uses
[`entrypoint.sh`](../../entrypoint.sh) to pre-load the extension for every query.

### Build the container

```bash
docker build -t dggs_stream:latest .
```

### Run an interactive session

```bash
docker run -it dggs_stream:latest   # runs sql/demo.sql, then opens a DuckDB shell
```

### Run SQL one-liners

```bash
# Continuous raster aggregation
docker run --rm -v $(pwd):/data dggs_stream:latest \
  "SELECT h3_hex, round(mean, 2) AS avg_elevation, count FROM raster_to_cells('/data/sample_sf.tif', resolution := 8) LIMIT 5;"

# Categorical aggregation
docker run --rm -v $(pwd):/data dggs_stream:latest \
  "SELECT h3_hex, majority_class, round(majority_fraction * 100, 1) AS dominance_pct, total_count FROM raster_to_cells('/data/sample_sf.tif', resolution := 8, kind := 'categorical') LIMIT 5;"

# PMTiles v3 export
docker run --rm -v $(pwd):/data dggs_stream:latest \
  "SELECT * FROM h3_raster_to_pmtiles('/data/sample_sf.tif', '/data/sample_sf.pmtiles', min_resolution := 6, max_resolution := 8);"
```

### Pipe SQL scripts

```bash
cat my_analysis.sql | docker run --rm -i -v $(pwd):/data dggs_stream:latest
```

### Standalone converters

The image also contains the `raster_to_pmtiles` and `parquet_to_pmtiles` example binaries:

```bash
# GeoTIFF → PMTiles
docker run --rm -v $(pwd):/data dggs_stream:latest \
  raster_to_pmtiles \
    --input /data/sample_sf.tif \
    --output /data/sample_sf.pmtiles \
    --resolutions 6,7,8 \
    --sampling rgss

# Parquet → PMTiles
docker run --rm -v $(pwd):/data dggs_stream:latest \
  parquet_to_pmtiles \
    --input /data/demographics_h3.parquet \
    --output /data/demographics.pmtiles \
    --h3-col h3_index
```

### Launch the PMTiles web viewer

Using Docker Compose (recommended):

```bash
docker compose up viewer        # foreground
docker compose up -d viewer     # detached
```

Using standalone Docker:

```bash
docker run --rm -p 8080:8080 -v $(pwd):/app python:3.11-slim python3 -u /app/pmtiles_viewer/server.py 8080 0.0.0.0
```

Open **`http://localhost:8080/pmtiles_viewer/`** to visualize any `.pmtiles` file.

## SQL Usage & Recipes

### Load the extension

```sql
-- In a session started with `duckdb -unsigned`; a local build is packaged first
-- (Build, Package, Load)
LOAD 'target/release/dggs_stream.duckdb_extension';
```

### Basic continuous aggregation

```sql
SELECT h3_index, h3_hex, mean, count, min, max, sum
FROM raster_to_cells('elevation.tif', resolution := 8);
```

### Advanced parameters

```sql
SELECT
    h3_hex,
    round(mean, 2) AS avg_temp_c,
    round(count, 2) AS weighted_pixel_count
FROM raster_to_cells(
    'temperature_global.tif',
    resolution := 9,
    source_crs := 'EPSG:4326',
    nodata := -9999.0,
    sampling := 'rgss',
    min_lon := -122.50, min_lat := 37.70,
    max_lon := -122.35, max_lat := 37.85
)
ORDER BY weighted_pixel_count DESC;
```

### Multiple bands in one pass

Use one-based band numbers to aggregate several bands of an interleaved or band-separated TIFF with center assignment or overlay. For example, combine `bands := '3,1'` with `transfer := 'overlay'` and `valid_coverage_threshold := 0.5`. The output follows the requested band order. Use `bands := 'all'` to request every band.

```sql
SELECT h3_hex, band_3_mean, band_1_count
FROM raster_to_cells('imagery.tif', resolution := 8, bands := '3,1');
```

With the default NoData policy, a cell appears if any selected band has a valid sample. A band with no valid samples in that cell has a count and sum of zero and a NULL mean.

### Multiple resolutions and quantiles in one pass

```sql
SELECT resolution, h3_hex, mean, p50, p95, iqr
FROM raster_to_cells(
    'elevation.tif', resolutions := '7,8,9', quantiles := 'p50,p95,iqr'
);
```

### Other grids and pixel-sized cells

`raster_to_cells` takes the grid as `grid :=` (H3 when left out). Each grid also has its own
shorthand functions, named like the H3 ones (`s2_raster_continuous_aggregate`, ...).
`resolutions := 'auto'` picks the resolution whose cells match the pixel size on whichever
grid; `'auto-finer'` takes the largest cells at most a pixel and `'auto-coarser'` the smallest
at least a pixel ([Grids](../grids.md#automatic-resolution)).

```sql
SELECT s2_index, s2_hex, mean
FROM raster_to_cells('elevation.tif', resolutions := 'auto', grid := 's2');

SELECT healpix_index, majority_class
FROM raster_to_cells('landcover.tif', resolution := 14, kind := 'categorical', grid := 'healpix');

SELECT a5_lonlat_to_cell(-122.4, 37.8, 10) AS cell,
       a5_to_string(a5_lonlat_to_cell(-122.4, 37.8, 10)) AS hex;
```

### Transfer modes, histograms, empty cells and profiling

See [Transfer Modes](../transfer-modes.md) and [Scan Options](../scan-options.md) for what each option does.

```sql
-- Let the engine pick cells about one pixel in size and the mode that suits them
SELECT h3_index, mean
FROM raster_to_cells('elevation.tif', resolutions := 'auto', transfer := 'auto');

-- Cells finer than the pixels: a bicubic value at each cell center
SELECT h3_index, mean
FROM raster_to_cells('elevation.tif', resolutions := 'auto+2',
                     transfer := 'interpolate', interpolation := 'bicubic');

-- Cells about the size of pixels: 16 bicubic samples across each cell polygon, so stddev,
-- min and max describe the field inside the cell (see Super-Sampling)
SELECT h3_index, mean, stddev
FROM raster_to_cells('elevation.tif', resolutions := 'auto',
                     transfer := 'interpolate', interpolation := 'bicubic',
                     sampling := '16point');

-- Population: each pixel split across the cells it overlaps; sum adds up to the raster total
SELECT h3_index, sum AS population
FROM raster_to_cells('population.tif', resolution := 7,
                     transfer := 'overlay', mass_preserve := true);

-- Keep cells with valid values across at least half of their selected raster overlap
SELECT h3_index, mean FROM raster_to_cells('elevation.tif', resolution := 10,
    transfer := 'overlay', valid_coverage_threshold := 0.5);

-- A binned histogram per cell (the histogram column holds it as JSON text)
SELECT h3_index, histogram
FROM raster_to_cells('elevation.tif', resolution := 8, kind := 'categorical',
                     histogram := '4:0:2000', histogram_normalize := 'fraction');

-- Keep all-NoData cells (count 0, NULL statistics), round, and print a runtime profile
SELECT h3_index, count, mean
FROM raster_to_cells('elevation.tif', resolution := 8,
                     nodata_policy := 'emit', decimals := 2, profile := true);
```

### Helper scalar functions

```sql
SELECT
    h3_to_string(h3_index) AS h3_str,
    string_to_h3('8828308281fffff') AS h3_int,
    h3_to_lat(h3_index) AS center_lat,
    h3_to_lng(h3_index) AS center_lng,
    h3_get_resolution(h3_index) AS res,
    h3_cell_to_parent(h3_index, 6) AS parent,
    mean
FROM raster_to_cells('elevation.tif', resolution := 8);
```

### Points and windows

`point_shares` lists each point's cells, spread over its accuracy radius when it has one. The
point aggregates compute the cell statistics, and `time_bucket` makes the windows
([reference](../sql-api-reference.md#points-point_shares-and-the-point-aggregates)):

```sql
SELECT s.cell AS h3_index,
       time_bucket(INTERVAL 5 MINUTE, ts) AS window_start,
       point_stats(speed, s.fraction).mean AS mean_speed,
       sum(s.fraction) AS pings
FROM read_parquet('pings.parquet'), UNNEST(point_shares(lon, lat, 9, accuracy_m)) AS u(s)
GROUP BY ALL;
```

`point_partial` and `point_class_partial` keep mergeable states instead, which
`h3_merge_partials` and `h3_merge_categorical_partials` combine into longer or sliding windows.

`track_cells` and `stay_points` aggregate each track's fixes into the cells it crossed and the
places it stopped, and `cell_mean`, `cell_mode`, `cell_histogram` and `cell_majority` combine a
cell table over a spread point's shares
([reference](../sql-api-reference.md#tracks-and-stay-points)):

```sql
SELECT mmsi, UNNEST(stay_points(lon, lat, ts, 300, 3600), recursive := true)
FROM read_parquet('ais.parquet') GROUP BY mmsi;
```

### Spatial joins

```sql
SELECT
    r.h3_hex,
    r.mean AS avg_elevation,
    p.total_population,
    p.median_income
FROM raster_to_cells('california_elevation.tif', resolution := 8) r
JOIN population_h3_table p ON r.h3_index = p.h3_index
WHERE r.mean > 500.0;
```

### Export to GeoParquet

Through DuckDB's own `COPY`:

```sql
COPY (
    SELECT h3_index, h3_hex, mean, count, min, max,
           h3_to_lat(h3_index) AS centroid_lat,
           h3_to_lng(h3_index) AS centroid_lng
    FROM raster_to_cells('elevation.tif', resolution := 8, sampling := 'rgss')
) TO 'elevation_h3.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);
```

Or with the streaming exporter, which writes WKB geometry and GeoParquet 1.1 metadata:

```sql
SELECT * FROM h3_raster_to_parquet(
    'elevation.tif', 'elevation_h3.parquet', resolution := 8, geoparquet := true
);
```

All four direct exporters accept the same ordered band selector as the continuous scan.
For example, to export bands 3 and 1 to S2 cells:

```sql
SELECT status, total_cells
FROM s2_raster_to_parquet(
    'imagery.tif', 'imagery_s2.parquet',
    resolution := 16, bands := '3,1', geoparquet := true
);
```

Use `h3_raster_to_parquet`, `a5_raster_to_parquet`, or `healpix_raster_to_parquet` for the other grids.
Wide files contain shared grid columns and one set of statistics per band, in selection order.
The primary GeoParquet geometry is `wkb`.

### Remote COG & S3 streaming

```sql
-- HTTPS
SELECT * FROM raster_to_cells(
    'https://example.com/rasters/cog_elevation.tif',
    resolution := 8, sampling := 'rgss'
);

-- AWS S3
SELECT * FROM raster_to_cells(
    's3://my-geospatial-bucket/landsat/scene_01.tif',
    resolution := 9
);
```

> 💡 **Tip**: For optimal remote streaming and maximum local throughput, source rasters should be formatted as tiled WGS84 COGs with $512 \times 512$ blocks. See [Optimal Raster Format & Ingestion Speed](../optimal-raster-format.md).

These reads use the extension's built-in HTTP/S3 client, configured through `AWS_*`
and `DGGS_STREAM_AUTH_*` environment variables (see
[Remote credentials](core.md#remote-credentials) for which hosts receive them), and
accept `http(s)://` and `s3://` paths only. Other schemes
such as `gs://` fail with an "Unsupported remote protocol" error unless the DuckDB file
system below is enabled.

### DuckDB file system & secrets (DuckDB 2.0 build)

On the [DuckDB 2.0 build](#extension-builds), `SET dggs_stream_use_duckdb_fs = true` opens
rasters through DuckDB's own file system instead. Remote reads then follow the loaded
`httpfs` configuration and `CREATE SECRET` credentials, and any scheme DuckDB serves works:

```sql
INSTALL httpfs; LOAD httpfs;
CREATE SECRET (TYPE gcs, KEY_ID '...', SECRET '...');
SET dggs_stream_use_duckdb_fs = true;

SELECT * FROM raster_to_cells('gs://my-bucket/dem.tif', resolution := 8);
```

Byte ranges are still coalesced and prefetched by the extension (`fetch_workers` reads in
parallel, each on its own DuckDB file handle). With the option on, local files are read
through DuckDB too, so they lose the memory-mapped fast path; leave it off for local-only
work. The `DGGS_STREAM_USE_DUCKDB_FS` environment variable turns it on as well. While it is on,
a `+nadgrids` grid file named in a `crs` override is read through DuckDB as well, so
`allowed_directories` and the other file-access settings apply to it as they do to the raster
([Grid shifts](../crs-and-projection.md#grid-shifts)). See
[session options](../sql-api-reference.md#session-options-duckdb-20-build) for the related
`dggs_stream_fetch_workers`, `dggs_stream_decode_budget_mb` and `dggs_stream_workers` settings.

### Multi-file mosaics

```sql
-- Voronoi cutline partitioning (zero double-counting)
SELECT * FROM raster_to_cells(
    'tiles/tile_*.tif', resolution := 8, overlap_rule := 'cutline'
);

-- Painter's Algorithm (first tile takes precedence)
SELECT * FROM raster_to_cells(
    'tile_west.tif,tile_east.tif', resolution := 8, kind := 'categorical', overlap_rule := 'first'
);
```

### Spectral indices (NDVI, NBR, NDWI, EVI)

```sql
SELECT * FROM raster_to_cells(
    'sentinel2_l2a.tif', resolution := 9, formula := 'ndvi'
);
```

### Categorical aggregation

#### Majority class & dominance (wide format)

```sql
SELECT h3_hex, majority_class,
       round(majority_fraction * 100, 1) AS dominance_pct,
       unique_classes, total_count, histogram
FROM raster_to_cells('worldcover_2021.tif', resolution := 8, kind := 'categorical');
```

#### JSON histogram queries

```sql
SELECT h3_hex, majority_class,
       json_extract(histogram, '$."10"') AS forest_fraction,
       json_extract(histogram, '$."50"') AS urban_fraction
FROM raster_to_cells('worldcover_2021.tif', resolution := 8, kind := 'categorical')
WHERE json_extract(histogram, '$."50"') IS NOT NULL;
```

#### Long-form filtering

```sql
SELECT h3_hex, category AS urban_class, count AS urban_pixel_count,
       round(fraction * 100, 2) AS urban_coverage_pct
FROM raster_to_cells('worldcover_2021.tif', resolution := 8, kind := 'categorical', format := 'long')
WHERE category = 50 AND fraction >= 0.25
ORDER BY fraction DESC;
```

### PMTiles v3 export

```sql
SELECT * FROM h3_raster_to_pmtiles(
    'california_elevation.tif', 'california_elevation.pmtiles',
    min_resolution := 6, max_resolution := 8, sampling := 'rgss'
);

-- Pre-aggregated H3 Parquet → PMTiles
SELECT * FROM h3_parquet_to_pmtiles('demographics_h3.parquet', 'demographics.pmtiles');
```

`h3_column` (alias `h3_col`) selects the H3 column case-insensitively; if omitted,
`h3_index`/`h3_hex`/`h3`/`cell`/`hex` is auto-detected, else column 0; an explicit
name that doesn't exist returns `status = 'ERROR: H3 column ... not found ...; available columns: ...'`
with `total_cells = 0` and writes no file.

See [PMTiles & Multi-Resolution](../pmtiles.md) for zoom mapping and viewer setup.

### COPY to PMTiles (DuckDB 2.0 build)

Any query whose first column is an H3 cell can be written straight to PMTiles; the other
columns become feature properties named `column_2`, `column_3`, …:

```sql
COPY (
    SELECT h3_index, mean, count
    FROM raster_to_cells('dem.tif', resolution := 8)
    WHERE count > 4
) TO 'dem_filtered.pmtiles' (FORMAT pmtiles);

-- Keep zoom 10-13 only, cap row buffering at 64 MiB, write to S3
COPY (SELECT cell, population FROM census_cells)
TO 's3://my-bucket/census.pmtiles' (FORMAT pmtiles, min_zoom 10, max_zoom 13, memory_budget_mb 64);
```

Inputs larger than `memory_budget_mb` (default 256) are sorted through temporary files in
DuckDB's `temp_directory`. See the
[reference](../sql-api-reference.md#copy-to-pmtiles-copy-query-to-path-format-pmtiles--duckdb-20-build)
for accepted column types and NULL/invalid-cell handling.

### Partitioned scans

One raster can be split across independent DuckDB processes (serverless jobs, batch
workers) or processed piece by piece, with results identical to a single scan up to
floating-point summation order. Plan from metadata, scan each partition, then merge the
rows of cells that straddle a partition edge:

```sql
-- 1. Plan: one row per partition (pass the scans' crs / bbox / overlap_rule here too).
SELECT partition_index, spec
FROM h3_raster_plan_partitions('dem.tif', target_chunks := 256);

-- 2. Scan one partition per worker; a `partial_state` BLOB column is appended.
COPY (SELECT * FROM raster_to_cells('dem.tif', resolution := 8,
                                                    partition := '<spec>'))
  TO 'out/part_042.parquet';

-- 3. Merge: rows with a NULL partial_state are final; the others are merged per cell.
SELECT h3_index, resolution, mean, stddev, count, min, max, sum
FROM 'out/*.parquet' WHERE partial_state IS NULL
UNION ALL
SELECT h3_index, resolution, cell.mean, cell.stddev, cell.count, cell.min, cell.max, cell.sum
FROM (SELECT h3_index, resolution, h3_merge_partials(partial_state) AS cell
      FROM 'out/*.parquet' WHERE partial_state IS NOT NULL GROUP BY ALL);
```

`h3_merge_categorical_partials` does the same for categorical scans, returning
`majority_class`, `majority_fraction`, `majority_count`, `unique_classes`, `total_count`,
`histogram`, `shannon_entropy`, `entropy` and `distinct_classes`. If the scans set
`decimals`, pass the same value as the aggregates' second argument, e.g.
`h3_merge_partials(partial_state, 2)`: merged cells are then rounded as the scan rounds its
other rows (means, spreads, extremes, sums, fractions, entropies and areas, but not counts).
Without it the aggregates return unrounded statistics. Value filters
(`min_count`, `min_mean`, ...) on a partitioned scan apply to final rows only; filter the
merged rows for the same result. The scans filter before rounding, so test the bounds on the
one-argument form (e.g. `HAVING h3_merge_partials(partial_state).mean >= 20`) and take the
values from the rounded one: a rounded mean of 20 can come from 19.6. `partition` cannot be combined with `quantiles` or the long
categorical format, and table function arguments are constants, so the fan-out over specs
runs in the client or orchestrator. See [Partitioned scans](core.md#partitioned-scans).

Ground-area center scans (`ground_area := true`, center assignment or `transfer := 'auto'`,
which resolves to center assignment with a partition) partition too. Merge their partial rows
with `h3_merge_ground_area_partials(partial_state)`, which returns `pixel_count`,
`retained_area_m2`, `area_weighted_sum` and `area_weighted_mean` and fails if a merged cell's
statistics overflow. As above, apply `min_count`, `min_mean` and `max_mean` to merged rows
yourself; the mean filters compare the area-weighted mean. Ground-area overlay has no partial
states and refuses `partition`.

```sql
SELECT h3_index, resolution, cell.pixel_count, cell.retained_area_m2,
       cell.area_weighted_sum, cell.area_weighted_mean
FROM (SELECT h3_index, resolution, h3_merge_ground_area_partials(partial_state) AS cell
      FROM 'out/*.parquet' WHERE partial_state IS NOT NULL GROUP BY ALL);
-- Scans run with decimals := 0? Merge with h3_merge_ground_area_partials(partial_state, 0).
```

Categorical ground-area scans (`raster_to_cells(..., kind := 'categorical', ground_area := true)`) weigh each
class by the ground its pixels cover. Merge their partial rows with
`h3_merge_categorical_ground_area_partials(partial_state [, decimals])`, which returns
`pixel_count`, `retained_area_m2`, `majority_class`, `majority_area_m2`, `majority_fraction`,
`unique_classes` and `class_areas_m2`; apply `min_count` and `min_majority_fraction` to the
merged rows yourself.

## Client Languages (Python, Node.js, R)

These examples load the extension from each language's DuckDB client. For the native
Python package that does not need DuckDB (Arrow streams, Polars `LazyFrame`s), see
[Python & Polars](python-polars.md).

### Python

```python
import duckdb

con = duckdb.connect(config={'allow_unsigned_extensions': 'true'})
con.load_extension('target/release/dggs_stream.duckdb_extension')

df = con.execute("""
    SELECT h3_hex, round(mean, 2) AS mean_elevation, count AS pixel_count
    FROM raster_to_cells('california_elevation.tif', resolution := 8, sampling := 'rgss')
    ORDER BY pixel_count DESC LIMIT 10;
""").df()

print(df)
```

### Node.js

```javascript
const duckdb = require('duckdb');
const db = new duckdb.Database(':memory:', { allow_unsigned_extensions: 'true' });

db.all("LOAD 'target/release/dggs_stream.duckdb_extension';", (err) => {
  if (err) throw err;
  db.all(`SELECT h3_hex, round(mean, 2) AS avg_elevation, count
    FROM raster_to_cells('california_elevation.tif', resolution := 8) LIMIT 5;`,
    (err, rows) => { if (err) throw err; console.table(rows); });
});
```

### R

```r
library(DBI); library(duckdb)
con <- dbConnect(duckdb::duckdb(), config = list("allow_unsigned_extensions" = "true"))
dbExecute(con, "LOAD 'target/release/dggs_stream.duckdb_extension';")
res <- dbGetQuery(con, "SELECT h3_hex, majority_class, majority_fraction, total_count
    FROM raster_to_cells('worldcover_2021.tif', resolution := 8, kind := 'categorical') LIMIT 10;")
print(res)
```

## Build, Package, Load

```bash
# Loadable library (root crate links dggs-stream-duckdb)
cargo build --release
# -> target/release/libdggs_stream.dylib (macOS) / .so (Linux) / .dll (Windows)

# Append the 534-byte DuckDB extension metadata footer (unsigned); DuckDB refuses the bare
# library without it
cargo run --release --bin package_extension -- \
    --input target/release/libdggs_stream.so \
    --output target/release/dggs_stream.duckdb_extension

# Optional: sign with a 2048-bit RSA private key (or DUCKDB_EXTENSION_SIGNING_KEY env),
# emit DuckDB 2.0's `.well-known/duckdb-extension-repo.json`, and verify the signature
cargo run --release --bin package_extension -- \
    --input target/release/libdggs_stream.so \
    --output target/release/dggs_stream.duckdb_extension \
    --signing-key signing_key.pem \
    --repo-manifest dist/.well-known/duckdb-extension-repo.json \
    --verify target/release/dggs_stream.duckdb_extension
```

When `--signing-key` (`-k`) or `DUCKDB_EXTENSION_SIGNING_KEY` is provided, `package_extension`
computes DuckDB's two-level 1 MiB chunked SHA-256 hash over the library and 278-byte metadata
prefix, signs the composite digest with RSA-2048 PKCS#1 v1.5 (`openssl pkeyutl -sign -pkeyopt digest:sha256`),
and writes the 256-byte signature into the trailing slot (`footer[278..534]`) before optional
gzip compression (`--gzip`). `--repo-manifest` (`-m`) writes the public key into
`.well-known/duckdb-extension-repo.json` (`signature_keys`) and prints its DER SHA-256
fingerprint to match DuckDB 2.0's `CREATE EXTENSION REPOSITORY` output.

```sql
-- Unsigned local builds: start DuckDB with `duckdb -unsigned` (other clients: see Install)
LOAD 'target/release/dggs_stream.duckdb_extension';
SELECT * FROM raster_to_cells('dem.tif', resolution := 8) LIMIT 5;
```

### Community Extension Build

The root [`Makefile`](../../Makefile) wraps DuckDB's
[`extension-ci-tools`](https://github.com/duckdb/extension-ci-tools) `c_api_extensions`
makefiles (git submodule), which is what the
[DuckDB community-extensions](https://github.com/duckdb/community-extensions) CI runs for
`build: cargo`. It builds the root crate and appends the footer with DuckDB's own
`append_extension_metadata.py` (stable `C_STRUCT` ABI, C API `v1.5.6`).

DuckDB builds community extensions only for its latest stable release, so this is the
DuckDB 2.0 build of the two [extension builds](#extension-builds). On DuckDB 1.2 to 1.5,
install the extension from the [GitHub release](#pre-compiled-binaries) instead.

```bash
git submodule update --init
make configure      # Python venv (duckdb + sqllogictest runner), platform and version detection
make release        # -> build/release/dggs_stream.duckdb_extension
make test_release   # runs test/sql/*.test (skipped on linux_amd64 by extension-ci-tools)

# The manifest's example SQL, which DuckDB shows on the extension's page (needs pyyaml)
./configure/venv/bin/python3 scripts/check_community_manifest.py build/release/dggs_stream.duckdb_extension
```

The submission manifest is [`packaging/duckdb-community/description.yml`](../../packaging/duckdb-community/description.yml).
It is a copy of the file submitted to `duckdb/community-extensions` as
`extensions/dggs_stream/description.yml`; `repo.ref` must name a commit on this repository that
contains the `Makefile` and submodule. A release bumps the manifest's `version` before its tag
exists, so `repo.ref` is set to the tag's commit afterwards, before the manifest is submitted
(see the release checklist in `CONTRIBUTING.md`).

### Extension builds

Two builds of the extension ship in each release repository:

| Directory | Built with | C API version (footer) | Loads on | Adds |
| :--- | :--- | :--- | :--- | :--- |
| `v1.2.0/<platform>/` | `cargo build --release --lib` | `v1.2.0` | DuckDB 1.2 – 1.5 | — |
| `v2.0.0/<platform>/` | `cargo build --release --lib --features duckdb-api-v1_5_6` | `v1.5.6` | DuckDB 2.0+ | [DuckDB file system & secrets](#duckdb-file-system--secrets-duckdb-20-build), [session options](../sql-api-reference.md#session-options-duckdb-20-build), [`COPY ... (FORMAT pmtiles)`](#copy-to-pmtiles-duckdb-20-build), plan-time validation of constant `h3_polygon_to_cells` arguments, and native `GEOMETRY` everywhere |

DuckDB asks a repository for `<prefix>/<its own version>/<platform>/`, so DuckDB 2.0
fetches the `v2.0.0` tree. Package the DuckDB 2.0 build with the C API version it was
built against; DuckDB rejects `v2.0.0` in the footer:

```bash
cargo build --release --lib --features duckdb-api-v1_5_6
cargo run --release --bin package_extension -- \
  --input target/release/libdggs_stream.so \
  --output dist/v2.0.0/linux_amd64/dggs_stream.duckdb_extension \
  --platform linux_amd64 --duckdb-version v1.5.6
```

CI builds it into a separate `target-v156/` directory so both builds come from one job.

## Entry Points

| Symbol | Called by | Behavior |
| :--- | :--- | :--- |
| `dggs_stream_init_c_api(info, access)` | DuckDB ≥ 1.2 (C-API extensions) | Fetches the database handle from the access table and calls `dggs_stream_init`. A panic is reported through `access->set_error`. |
| `dggs_stream_init(db)` | Older loaders, and `dggs_stream_init_c_api` | Opens a connection (closed by an RAII guard on every path) and registers all functions; the DuckDB 2.0 build also registers its session options and the `pmtiles` COPY format there. Returns `false` if any function registration fails. A session option that DuckDB refuses (because an option of that name already exists) is reported on stderr and does not stop loading. |
| `dggs_stream_version()` | DuckDB | Returns the C-API version string `v0.0.1`. |

The root crate keeps these symbols in the shared library through
`dggs_stream::_keep_duckdb_c_api_symbols`.

## Registered Functions

| SQL name | Kind | Source |
| :--- | :--- | :--- |
| `raster_to_cells` (`grid :=`, `kind := 'continuous' \| 'categorical' \| 'auto'`) | table; runs the continuous or categorical scan below | [`raster_to_cells.rs`](../../crates/dggs-stream-duckdb/src/functions/raster_to_cells.rs) |
| `h3_raster_continuous_aggregate` | table | [`table_function.rs`](../../crates/dggs-stream-duckdb/src/functions/table_function.rs) |
| `h3_raster_categorical_aggregate` | table (`format := 'wide' \| 'long'`) | [`categorical_table_function.rs`](../../crates/dggs-stream-duckdb/src/functions/categorical_table_function.rs) |
| `h3_raster_to_parquet` | table (1 summary row) | [`parquet_table_function.rs`](../../crates/dggs-stream-duckdb/src/functions/parquet_table_function.rs) |
| `h3_raster_to_pmtiles`, `h3_parquet_to_pmtiles` | table (1 summary row) | [`pmtiles_table_function.rs`](../../crates/dggs-stream-duckdb/src/functions/pmtiles_table_function.rs) |
| `h3_to_string`, `string_to_h3`, `h3_to_lat`, `h3_to_lng`, `h3_get_resolution`, `h3_is_valid` (UBIGINT/VARCHAR), `h3_to_wkb` (UBIGINT/VARCHAR), `h3_cell_to_parent` (UBIGINT/VARCHAR), `h3_to_geometry` / `h3_cell_to_geometry` (UBIGINT/VARCHAR), `h3_polygon_to_cells` (BLOB, plus GEOMETRY on DuckDB ≥ 1.5; returns `UBIGINT[]`; on the DuckDB 2.0 build a bind callback rejects invalid constant arguments at plan time) | scalar | [`scalar.rs`](../../crates/dggs-stream-duckdb/src/functions/scalar.rs) |
| `a5_*`, `s2_*`, `healpix_*` | the same table functions and scalars on the A5, Google S2 and HEALPix grids: `{grid}_raster_continuous_aggregate` (aliases `{grid}_raster_continuous`, `read_raster_{grid}`, `raster_to_{grid}`, `raster_{grid}`), `{grid}_raster_categorical_aggregate`, `{grid}_raster_to_parquet`, `{grid}_raster_to_pmtiles`; `{grid}_to_string`, `string_to_{grid}`, `{grid}_to_lat`, `{grid}_to_lng`, `{grid}_get_resolution`, `{grid}_is_valid` / `{grid}_is_valid_cell`, `{grid}_to_wkb`, `{grid}_to_geometry` / `{grid}_cell_to_geometry`, `{grid}_cell_to_parent`, `{grid}_lonlat_to_cell`, `{grid}_polygon_to_cells`. Resolutions: A5 and S2 0–30, HEALPix 0–29 (H3 0–15). Cell ids are `UBIGINT` (S2 ids can have the top bit set); HEALPix ids are NUNIQ, `4 * 4^depth + nested_pixel`. Output columns are `{grid}_index` / `{grid}_hex`; the `h3_` table functions also take `grid := 'a5' \| 's2' \| 'healpix'`. | table / scalar | [`table_function.rs`](../../crates/dggs-stream-duckdb/src/functions/table_function.rs), [`scalar.rs`](../../crates/dggs-stream-duckdb/src/functions/scalar.rs) |
| `lonlat_to_cell`, `cell_to_string`, `string_to_cell`, `cell_is_valid`, `cell_to_lat`, `cell_to_lng`, `cell_resolution`, `cell_to_parent`, `cell_to_wkb`, `cell_to_geometry`, `polygon_to_cells` | scalar, with an optional trailing grid name (H3 when left out) | [`scalar.rs`](../../crates/dggs-stream-duckdb/src/functions/scalar.rs), [`generic_scalar.rs`](../../crates/dggs-stream-duckdb/src/functions/generic_scalar.rs) |
| `h3_raster_plan_partitions`; `h3_merge_partials`, `h3_merge_categorical_partials`, `h3_merge_ground_area_partials`, `h3_merge_categorical_ground_area_partials` | table; aggregates | [`partition_functions.rs`](../../crates/dggs-stream-duckdb/src/functions/partition_functions.rs) |
| `point_shares` (`STRUCT(cell, fraction)[]`); `point_stats`, `point_class_stats`, `point_partial`, `point_class_partial` | scalar; aggregates | [`point_functions.rs`](../../crates/dggs-stream-duckdb/src/functions/point_functions.rs) |
| `track_cells`, `stay_points` (lists of structs) | aggregates | [`track_functions.rs`](../../crates/dggs-stream-duckdb/src/functions/track_functions.rs) |
| `cell_mean`, `cell_mode`, `cell_histogram`, `cell_majority` | aggregates | [`enrich_functions.rs`](../../crates/dggs-stream-duckdb/src/functions/enrich_functions.rs) |
| `pmtiles` (DuckDB 2.0 build) | `COPY ... TO ... (FORMAT pmtiles)` format | [`copy_function.rs`](../../crates/dggs-stream-duckdb/src/functions/copy_function.rs) |
| `dggs_stream_use_duckdb_fs`, `dggs_stream_fetch_workers`, `dggs_stream_decode_budget_mb`, `dggs_stream_workers` (DuckDB 2.0 build) | session options (`SET`) | [`config.rs`](../../crates/dggs-stream-duckdb/src/functions/config.rs) |

The scalar kernels call `dggs_stream_core::scalar_ops`, so their results match the other
engines (with the `0` vs `NULL` differences listed in the
[overview](README.md#scalar-helpers)).

## Table Function Lifecycle

```mermaid
sequenceDiagram
    participant D as DuckDB
    participant B as bind
    participant I as init (global)
    participant L as init_local
    participant S as scan (per thread)
    D->>B: positional + named parameters
    B->>B: parse into ContinuousRasterBindData, resolve sources
    B->>D: output columns + estimate_raster_cardinality
    D->>I: projected column ids
    I->>I: MosaicReader::open + MultiScanHorizonStreamer::new_mosaic
    D->>L: one per worker thread
    loop until EOF
        D->>S: request DataChunk (STANDARD_VECTOR_SIZE rows)
        S->>S: ConcurrentRecordQueue::pop_or_refill (drain streamer under lock)
        S->>D: write projected columns via ChunkWriter
    end
```

- **Bind** (`BindHelper`, [`bind_utils/`](../../crates/dggs-stream-duckdb/src/functions/bind_utils))
  reads arguments through RAII `OwnedValue` guards, resolves paths/globs/VRTs, declares
  output columns (including one column per requested quantile) and reports a cardinality
  estimate from `dggs_stream_core::scalar_ops::estimate_raster_cardinality`.
- **Init** builds `MultiResolutionConfig` from the bind data (resolutions, CRS, NoData,
  bbox, sampling, band, spectral formula, quantiles, value filters, compaction, execution
  budgets) and opens the shared streamer.
- **Projection pushdown** is enabled; only projected columns are written, so unselected
  `h3_hex`, `wkb` or `histogram` columns are never formatted.
- **Scan** threads share one `ConcurrentRecordQueue`. Refill is demand-driven: a thread
  that finds the queue empty drains up to a few vectors of completed cells from the
  streamer; nothing runs in the background while DuckDB is not pulling, so `LIMIT` stops
  aggregation promptly.

## Geometry Output

[`spatial_detect.rs`](../../crates/dggs-stream-duckdb/src/ffi/spatial_detect.rs) asks the
host DuckDB for its version at runtime and can probe whether the
`spatial` extension is loaded. `h3_to_geometry` / `h3_cell_to_geometry` return the native
`GEOMETRY` type on DuckDB ≥ 1.5; on older versions they return a WKB `BLOB` aliased as
`GEOMETRY`, the convention the `spatial` extension uses. The DuckDB 2.0 build always uses
the native type (for these functions, the `geom` column of the table functions and the
`GEOMETRY` overload of `h3_polygon_to_cells`), so `typeof(...)` reads `GEOMETRY`. `h3_to_wkb` always returns a
plain `BLOB`. Cells crossing the antimeridian are `MULTIPOLYGON`s and the two pole cells
are polar-cap polygons; see [cell geometry](../sql-api-reference.md#cell-geometry).

## FFI Safety

- Function signatures, handles and constants of the C API come from `libduckdb-sys` (duckdb-rs),
  which generates them from DuckDB's own header, so the compiler checks every callback and call
  against it. Its version names a DuckDB release (`1.20001` is 2.0.1), but both builds only use
  functions of the stable C API version they request.
- Every callback (bind, init, init_local, scan, scalar, destructors) runs inside
  `ffi_*_guard` wrappers that catch panics and convert them to DuckDB errors; secondary
  panics during error reporting are contained as well.
- Scalar functions report errors with `duckdb_scalar_function_set_error`, table functions
  with the bind/init/function error setters.
- Early termination (`LIMIT`, cancellation) runs the registered destructors, which close
  the prefetch queues and join decode/HTTP worker threads before freeing buffers.

## Troubleshooting

### Missing pixels near a projection's edge

`h3_raster_to_parquet` and `h3_raster_to_pmtiles` return a `transform_failures` count in their
summary row: valid pixels dropped because their coordinate transform failed or fell outside
the valid latitude/longitude range. A non-zero value usually means a wrong `source_crs`. The
streaming aggregate functions cannot report a count (DuckDB table functions have no warnings
channel); pass `strict_transforms := true` to make any of them fail instead of silently
skipping those pixels. See
[transform-failure diagnostics](core.md#transform-failure-diagnostics).

### Unsigned extension loading errors

`IO Error: Extension ".../dggs_stream.duckdb_extension" could not be loaded because its signature is either missing or invalid and unsigned extensions are disabled by configuration (allow_unsigned_extensions)`

**Resolution**: Launch DuckDB with `-unsigned`, or set the option when connecting:

```python
con = duckdb.connect(config={'allow_unsigned_extensions': 'true'})
con.load_extension('target/release/dggs_stream.duckdb_extension')
```

`Cannot change allow_unsigned_extensions setting while database is running`

**Resolution**: The option only takes effect at startup, so `SET allow_unsigned_extensions` in
an open session fails. Restart with `duckdb -unsigned`, or pass it as connection config as
above ([how, per client](#pre-compiled-binaries)).

`Invalid Input Error: Failed to load '.../libdggs_stream.so', The file is not a DuckDB extension. The metadata at the end of the file is invalid`

**Resolution**: DuckDB loads only packaged extensions. Run `package_extension` on the library
([Build, Package, Load](#build-package-load)) and load the `.duckdb_extension` file it writes.

### Missing CRS

Pass `source_crs` (alias `crs`) when a GeoTIFF has no embedded projection tags:

```sql
SELECT * FROM raster_to_cells(
    'unprojected_grid.tif', resolution := 8, source_crs := 'EPSG:32610'
);
```

Engine-independent issues (CRS detection, antimeridian, codecs, `mmap`) are covered in the
README's [Troubleshooting](../../README.md#troubleshooting--common-pitfalls) section.

## Testing

| Test | Scope |
| :--- | :--- |
| `crates/dggs-stream-duckdb/tests/it/ffi_sql/` | Mock C-API harness emulating the v1.2.0 function table; compiled only for the default build |
| `tests/it/duckdb_sql_smoke.rs` | SQL through a real DuckDB CLI when available; `real_sql_v156_features` covers the DuckDB 2.0 build (session options, DuckDB file-system reads, `COPY ... (FORMAT pmtiles)` including spilling and overwrite, plan-time validation, native `GEOMETRY`) and runs when `DUCKDB_VERSION=v1.5.6` |
| `tests/it/package_extension.rs` | Extension footer packaging |
| `tests/it/multi_engine_e2e.rs` | DuckDB results compared with the other engines when `duckdb` is on `PATH` |
| `cargo test -p dggs-stream-duckdb` | Crate unit tests and its `tests/it` binary (uses the core `test-hooks` feature) |

### Ground-area-weighted center scans

For one raster with a single band (and optionally an alpha band) in any supported CRS, `ground_area := true` assigns each valid pixel to the cell containing its center and weights its value by its ellipsoidal footprint. The four statistics are `pixel_count`, `retained_area_m2`, `area_weighted_sum` (value × m²) and `area_weighted_mean` (original units). `min_count` filters by pixel count. `quantiles` are weighted by area, and a `sampling` pattern other than `gaussian` splits each pixel's area between its sample points. NoData is omitted. Cell IDs, resolution and WKB are available on all four grids.

```sql
SELECT h3_hex, pixel_count, retained_area_m2, area_weighted_mean
FROM raster_to_cells('temperature.tif', resolution := 8, ground_area := true);
```

Add `transfer := 'overlay'` to integrate partial pixels. The overlay reports the
sum of valid pixel fractions in `pixel_count` and the ellipsoidal intersection
area in `retained_area_m2`. A coverage threshold compares valid square meters
with the cell's selected raster-overlap square meters. For population density
per km², divide the area-weighted sum by one million to obtain population:

```sql
SELECT h3_index, area_weighted_sum / 1000000 AS population
FROM raster_to_cells('population_per_km2.tif', resolution := 8,
               ground_area := true, transfer := 'overlay');
```

Ground-area overlay clips each window's cells on the `workers` pool (the caller's pool when unset);
results do not depend on the worker count.
The overlay adaptively traces grid edges in raster pixel coordinates. It requires
a resolution with a maximum cell diameter of at most 500 km and errors on
pole-containing candidate cells. See the [core geometry and units](core.md#ground-area-weighted-overlay).

---

<!-- page-nav: written by scripts/docs_nav.py; edit the page list there -->

[← Engines Overview](README.md) · [Back to README](../../README.md) · [Python & Polars →](python-polars.md)
