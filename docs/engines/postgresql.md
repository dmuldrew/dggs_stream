# PostgreSQL Deep Dive: `dggs-stream-pg`

[← Engines Overview](README.md) · [← Back to README](../../README.md)

`dggs-stream-pg` ([`crates/dggs-stream-pg`](../../crates/dggs-stream-pg)) is a native PostgreSQL
extension written directly against the V1 function-manager (`fmgr`) C ABI. It has no
`pgrx` dependency and no C shim. It adds raster aggregation set-returning functions (SRFs)
and H3 scalar helpers to PostgreSQL 13 through 18.

The crate has two layers:

| Layer | Built when | Contents |
| :--- | :--- | :--- |
| [`src/lib.rs`](../../crates/dggs-stream-pg/src/lib.rs) | always | fmgr ABI structs (`Datum`, `NullableDatum`, `FunctionCallInfoBaseData`, `Pg_finfo_record`), the pure-Rust SRF iterators `PgContinuousSrf` / `PgCategoricalSrf`, the integer/float scalar entry points, and a C SRF API (`pg_srf_continuous_open/next/close`). Testable without a server. |
| [`src/fmgr.rs`](../../crates/dggs-stream-pg/src/fmgr.rs) | `--features pg-extension` | `PG_MODULE_MAGIC`, the `text`/`bytea` functions, and the value-per-call SRF glue that calls server symbols (`palloc`, `ereport`, `funcapi`). Only links inside a PostgreSQL backend. Split into `fmgr/magic.rs` (ABI version block), `fmgr/abi.rs` (raw server declarations and memory/error/call primitives), `fmgr/scalars.rs` (scalar entry points), and `fmgr/srf.rs` (scan arguments, row conversion, and the SRF driver). |

## Build & Install

The magic block layout and the `ERROR` level differ between PostgreSQL majors, so the
module must be compiled for the server's major version.
[`build.rs`](../../crates/dggs-stream-pg/build.rs) reads `DGGS_STREAM_PG_MAJOR`, or else runs
`$PG_CONFIG --version` (default `pg_config`), and rejects majors outside 13–18.

```bash
# Build for the server on PATH
cargo build --release -p dggs-stream-pg --features pg-extension

# Or pin the major explicitly (e.g. cross-building in CI)
DGGS_STREAM_PG_MAJOR=16 cargo build --release -p dggs-stream-pg --features pg-extension
```

Install the library, control file and SQL scripts where the server looks for them:

```bash
cp target/release/libdggs_stream_pg.so  "$(pg_config --pkglibdir)/dggs_stream_pg.so"
cp crates/dggs-stream-pg/dggs_stream.control       "$(pg_config --sharedir)/extension/"
cp crates/dggs-stream-pg/sql/dggs_stream--*.sql   "$(pg_config --sharedir)/extension/"
```

On macOS the library is `libdggs_stream_pg.dylib`; install it as `dggs_stream_pg.dylib` (or
the suffix your server expects). Then:

```sql
CREATE EXTENSION dggs_stream;
```

**Breaking change for former `raster_h3` installations:** the old control file,
SQL scripts and library alias are no longer shipped or supported. New databases
must use `CREATE EXTENSION dggs_stream`. Existing databases require a planned
migration before removing old binaries: back up the database, inventory dependent
objects and grants, and recreate the extension and affected objects under the
canonical name. Do not use `DROP EXTENSION ... CASCADE` as an automatic migration.
There is no supported in-place upgrade from the former extension name.

A `pg_dump` of a database that still has `raster_h3` installed records
`CREATE EXTENSION raster_h3`, so restoring it needs the retired `raster_h3`
control file, SQL scripts and `raster_h3_pg` library from a release that shipped
them. Migrate to `dggs_stream` before taking the backups you intend to keep, or
keep a copy of those legacy artifacts until every such dump has been restored
and migrated.

[`dggs_stream.control`](../../crates/dggs-stream-pg/dggs_stream.control) declares version `0.10.1`,
`module_pathname = '$libdir/dggs_stream_pg'`, `relocatable = true` and `superuser = true`.

The raster aggregation functions read files with the server's OS privileges, so `EXECUTE` on
them is revoked from `PUBLIC` and granted only to `pg_read_server_files` (as with
`COPY ... FROM` a file). Grant that role to users who need them:

```sql
GRANT pg_read_server_files TO analyst;
```

The module requires a little-endian, 64-bit target (pass-by-value `float8`/`int8` Datums);
other targets fail to compile.

## SQL API

All definitions are in [`sql/dggs_stream--0.10.1.sql`](../../crates/dggs-stream-pg/sql/dggs_stream--0.10.1.sql).

### Raster aggregation

```sql
h3_raster_continuous_aggregate(
    raster_path text,
    h3_res      integer          DEFAULT 8,
    source_crs  text             DEFAULT NULL,
    nodata      double precision DEFAULT NULL,
    bbox        text             DEFAULT NULL,  -- 'min_lon,min_lat,max_lon,max_lat'
    nodata_policy     text             DEFAULT 'omit',
    emit_nodata_value double precision DEFAULT NULL,
    decimals          integer          DEFAULT NULL
) RETURNS TABLE (...)

h3_raster_categorical_aggregate(same arguments) RETURNS TABLE (...)
```

Both are `VOLATILE PARALLEL SAFE` and return one resolution per call. Validation errors
are raised as PostgreSQL `ERROR`s:

- `raster_path` must be non-empty (globs, comma-separated lists and VRTs are accepted;
  overlaps use the `cutline` rule).
- `h3_res` must be in `0..=15`; `NULL` means 8.
- An empty `source_crs` or `bbox` string is treated as `NULL`; a malformed `bbox` is an error.
- `nodata_policy => 'emit'` returns every cell a pixel falls in; a cell without a valid
  sample has `count` 0 and `mean` / `min` / `max` (or `majority_class`) equal to
  `emit_nodata_value`, or `NULL` when that is `NULL`. `decimals` (0–15) rounds the
  floating-point statistics. See [Scan Options](../scan-options.md#nodata-policy-and-rounding).

Transfer modes other than those of the ground-area functions below, histograms and the
runtime profile are not exposed in PostgreSQL.

#### Ground area

```sql
h3_raster_ground_area(
    raster_path text,
    h3_res integer DEFAULT 8,
    source_crs text DEFAULT NULL,
    nodata double precision DEFAULT NULL,
    bbox text DEFAULT NULL,
    transfer text DEFAULT 'auto',
    valid_coverage_threshold double precision DEFAULT NULL,
    decimals integer DEFAULT NULL
) RETURNS TABLE (h3_index, h3_hex, resolution, pixel_count, retained_area_m2,
                 area_weighted_sum, area_weighted_mean, wkb)
h3_raster_categorical_ground_area(same arguments) RETURNS TABLE (...)
```

These weigh each pixel of one single-band raster, in any supported CRS, by its area on the
WGS84 ellipsoid. `transfer` is `'assign_centers'` (whole pixels), `'overlay'` (the part of each
pixel inside the cell) or `'auto'`, which chooses overlay wherever it can run. The categorical function returns
`majority_class`, `majority_area_m2`, `majority_fraction`, `unique_classes` and
`class_areas_m2` (JSON, m² per class). `EXECUTE` is granted to `pg_read_server_files`, as above.

```sql
-- Population from a people-per-km² raster
SELECT h3_index, area_weighted_sum / 1e6 AS population
FROM h3_raster_ground_area('/data/population_per_km2.tif', 8, transfer => 'overlay');
```

These functions are new in 0.10.0. A database that created the extension at 0.8.0 or 0.9.0
gets them from `ALTER EXTENSION dggs_stream UPDATE` (see [below](#upgrading)).

`raster_path` is opened **by the server process**, so it must be readable by the
PostgreSQL OS user on the database host (or be an HTTP(S)/S3 URL the server can reach).

### Output columns

| Continuous | Type | | Categorical | Type |
| :--- | :--- | :- | :--- | :--- |
| `h3_index` | `bigint` | | `h3_index` | `bigint` |
| `h3_hex` | `text` | | `h3_hex` | `text` |
| `mean` | `double precision` | | `majority_class` | `bigint` |
| `stddev` | `double precision` (NULL when undefined) | | `majority_fraction` | `double precision` |
| `count` | `double precision` | | `majority_count` | `double precision` |
| `min`, `max`, `sum` | `double precision` | | `unique_classes` | `bigint` |
| `resolution` | `smallint` | | `total_count` | `double precision` |
| `wkb` | `bytea` (WKB polygon) | | `histogram` | `text` (JSON) |
| | | | `resolution` | `smallint` |
| | | | `shannon_entropy` | `double precision` |
| | | | `wkb` | `bytea` |

`wkb` (and `h3_to_wkb`) is a `MULTIPOLYGON` for cells crossing the antimeridian and a
polar-cap polygon for the two pole cells, so `ST_GeomFromWKB` works without wrapping; see
[cell geometry](../sql-api-reference.md#cell-geometry).

`h3_index` is the unsigned H3 index reinterpreted as `bigint` (the `h3-pg` convention);
valid cells are always positive.

### Scalar helpers

| Function | Notes |
| :--- | :--- |
| `h3_to_string(bigint) → text` | |
| `string_to_h3(text) → bigint` | `NULL` when the text is not hexadecimal |
| `h3_to_lat(bigint)`, `h3_to_lng(bigint) → double precision` | `NaN` for invalid cells |
| `h3_get_resolution(bigint) → bigint` | `-1` for invalid cells |
| `h3_is_valid(bigint) → boolean`, `h3_is_valid(text) → boolean` | |
| `h3_to_wkb(bigint) → bytea` | |
| `h3_cell_to_parent(bigint, bigint) → bigint` | `NULL` when the target resolution is invalid or finer than the cell |

All are `IMMUTABLE STRICT PARALLEL SAFE`.

### Other grids: A5, S2 and HEALPix

Every function above also exists for the other grids, under the grid's prefix:
`a5_raster_continuous_aggregate`, `s2_raster_categorical_aggregate`,
`healpix_to_string`, `string_to_s2`, `a5_cell_to_parent`, `s2_to_wkb`, and so on, plus
`{grid}_lonlat_to_cell(lon, lat, res)` (for `h3` too). The SRFs take the same arguments
(the resolution argument is named `{grid}_res`: `0..30` for A5 and S2, `0..29` for
HEALPix) and return the same columns, with the cell columns named `{grid}_index` and
`{grid}_hex`.

```sql
SELECT s2_hex, mean, count
FROM s2_raster_continuous_aggregate('/data/dem.tif', 14);

SELECT healpix_to_string(healpix_cell_to_parent(healpix_index, 8)) AS parent, avg(mean)
FROM healpix_raster_continuous_aggregate('/data/dem.tif', 13)
GROUP BY 1;
```

`{grid}_auto_resolution(raster_path [, res_offset [, source_crs]])` returns the
resolution whose cells are closest in area to the raster's ground pixels (`-r auto` in
the CLI, `resolutions := 'auto'` in DuckDB), or with `res_offset` N > 0 the N-th resolution
whose cells are smaller than a pixel and N < 0 the N-th whose cells are at least pixel-sized,
clamped to the grid's range. Since the grids number their resolutions on
unrelated scales, it is the way to get comparable cells on each:

```sql
SELECT * FROM s2_raster_continuous_aggregate(
    '/data/dem.tif', s2_auto_resolution('/data/dem.tif'));
SELECT h3_auto_resolution('/data/dem.tif', 1);   -- one step finer than the match
```

**Cell ids are `bigint`, the signed reading of the id's 64 bits**, as for H3. PostgreSQL
has no unsigned 64-bit type, and A5 and S2 ids use all 64 bits: an S2 id on cube faces 4
and 5 (roughly longitudes 90°W to 180° at the equator, and the south polar face) has
the top bit set and so reads as a negative `bigint`. Nothing is lost: equal cells have
equal `bigint`s, every function takes and returns that form, and `{grid}_to_string` and
the `{grid}_hex` column give the unsigned hexadecimal id that other engines print. Two
things to keep in mind: `ORDER BY` on the `bigint` is not the unsigned order, and for the
unsigned decimal value use
`CASE WHEN id < 0 THEN id::numeric + 18446744073709551616 ELSE id END`.

Version 0.8.0 is the first release of the extension as `dggs_stream` (0.7.0 shipped it under
its former name), and its install script defines every function above. A database that ran
`CREATE EXTENSION dggs_stream` from a development build labeled 0.7.0 has no upgrade path:
`DROP EXTENSION dggs_stream; CREATE EXTENSION dggs_stream;` re-creates it at 0.8.0. The
extension holds no data, only function definitions, so nothing is lost.

### Upgrading

A database at 0.8.0 or later moves to 0.10.1 with `ALTER EXTENSION dggs_stream UPDATE;` once
the new library, the control file and every script in
[`sql/`](../../crates/dggs-stream-pg/sql) are installed: PostgreSQL runs the upgrade scripts
from the database's version on, such as `dggs_stream--0.10.0--0.10.1.sql`, in turn. 0.10.0
added the ground-area functions; 0.9.0 and 0.10.1 declare the same functions as the version
before them.

## Recipes

These mirror the [DuckDB SQL recipes](duckdb.md#sql-usage--recipes) for the arguments the
PostgreSQL functions accept. Paths are read by the server process (see above).

### Basic continuous aggregation

```sql
CREATE EXTENSION dggs_stream;

SELECT h3_index, h3_hex, mean, count, min, max, sum
FROM h3_raster_continuous_aggregate('/data/elevation.tif', 8);
```

### CRS, NoData and bounding box

```sql
SELECT h3_hex, round(mean::numeric, 2) AS avg_temp_c, count
FROM h3_raster_continuous_aggregate(
    '/data/temperature_global.tif',
    h3_res     => 9,
    source_crs => 'EPSG:4326',
    nodata     => -9999,
    bbox       => '-122.50,37.70,-122.35,37.85'
)
ORDER BY count DESC;
```

### Several resolutions

Each call aggregates one resolution, so a multi-resolution result is one call (one raster
pass) per resolution:

```sql
SELECT r.*
FROM generate_series(6, 8) AS res,
     LATERAL h3_raster_continuous_aggregate('/data/elevation.tif', res) AS r;
```

### Helper scalar functions

```sql
SELECT
    h3_to_string(h3_index)              AS h3_str,
    string_to_h3('8828308281fffff')     AS h3_int,
    h3_to_lat(h3_index)                 AS center_lat,
    h3_to_lng(h3_index)                 AS center_lng,
    h3_get_resolution(h3_index)         AS res,
    h3_cell_to_parent(h3_index, 6)      AS parent,
    mean
FROM h3_raster_continuous_aggregate('/data/elevation.tif', 8);
```

### Joins and PostGIS

```sql
-- Join with an H3-indexed table (bigint h3_index)
SELECT r.h3_hex, r.mean AS avg_elevation, p.total_population, p.median_income
FROM h3_raster_continuous_aggregate('/data/california_elevation.tif', 8) AS r
JOIN population_h3 AS p USING (h3_index)
WHERE r.mean > 500.0;

-- Materialize with PostGIS geometry and index it
CREATE TABLE landcover_h3 AS
SELECT h3_index, majority_class, majority_fraction,
       ST_GeomFromWKB(wkb, 4326) AS geom
FROM h3_raster_categorical_aggregate('/data/landcover.tif', h3_res => 8);

CREATE INDEX ON landcover_h3 (h3_index);
CREATE INDEX ON landcover_h3 USING gist (geom);

-- Roll up to a coarser parent resolution
SELECT h3_to_string(h3_cell_to_parent(h3_index, 5)) AS parent, avg(majority_fraction)
FROM landcover_h3
GROUP BY 1;
```

### Export

The PostgreSQL extension has no Parquet or PMTiles writer. Export with `COPY` (or `\copy`
from `psql` to write on the client):

```sql
\copy (SELECT h3_index, h3_hex, mean, count FROM h3_raster_continuous_aggregate('/data/elevation.tif', 8)) TO 'elevation_h3.csv' CSV HEADER
```

For GeoParquet or PMTiles, run the [CLI](cli.md) or [Python](python-polars.md) exporters on
the same raster.

### Remote COG & S3 streaming

```sql
SELECT * FROM h3_raster_continuous_aggregate('https://example.com/rasters/cog_elevation.tif', 8);
SELECT * FROM h3_raster_continuous_aggregate('s3://my-geospatial-bucket/landsat/scene_01.tif', 9);
```

### Multi-file mosaics

```sql
SELECT * FROM h3_raster_continuous_aggregate('/data/tiles/tile_*.tif', 8);              -- cutline
SELECT * FROM h3_raster_categorical_aggregate('/data/tile_west.tif,/data/tile_east.tif', 8);
```

### Categorical aggregation

```sql
-- Majority class & dominance
SELECT h3_hex, majority_class,
       round((majority_fraction * 100)::numeric, 1) AS dominance_pct,
       unique_classes, total_count, histogram
FROM h3_raster_categorical_aggregate('/data/worldcover_2021.tif', 8);

-- Histogram queries (histogram is JSON text)
SELECT h3_hex, majority_class,
       (histogram::jsonb ->> '10')::float8 AS forest_fraction,
       (histogram::jsonb ->> '50')::float8 AS urban_fraction
FROM h3_raster_categorical_aggregate('/data/worldcover_2021.tif', 8)
WHERE histogram::jsonb ? '50';

-- Long form: there is no format argument, so unnest the histogram
SELECT c.h3_hex, h.key::bigint AS category, h.value::float8 AS fraction
FROM h3_raster_categorical_aggregate('/data/worldcover_2021.tif', 8) AS c,
     LATERAL jsonb_each_text(c.histogram::jsonb) AS h
WHERE h.key = '50' AND h.value::float8 >= 0.25
ORDER BY fraction DESC;
```

## Troubleshooting

| Error | Cause / fix |
| :--- | :--- |
| `permission denied for function h3_raster_continuous_aggregate` | `EXECUTE` is granted only to `pg_read_server_files`; `GRANT pg_read_server_files TO <role>`. |
| `incompatible library "...dggs_stream_pg...": version mismatch` | The module was built for another major. Rebuild with `DGGS_STREAM_PG_MAJOR=<server major>` or the server's `pg_config` on `PATH`. |
| `WARNING: dggs_stream: N valid sample(s) were dropped ...` | Some valid pixels could not be placed because their coordinate transform failed or fell outside the valid latitude/longitude range. Check `source_crs`; see [transform-failure diagnostics](core.md#transform-failure-diagnostics). |
| File not found for a path that exists on your machine | The server opens the path on the database host as the PostgreSQL OS user. Copy the file there, mount it into the container, or use an HTTP(S)/S3 URL. |
| `No CRS detected` | Pass `source_crs => 'EPSG:…'`. |
| Need sampling, bands, spectral formulas, quantiles, `format => 'long'` or exports | Not exposed in PostgreSQL. Use [DuckDB](duckdb.md), [Python](python-polars.md) or the [CLI](cli.md). |

## Execution Model

```mermaid
sequenceDiagram
    participant PG as PostgreSQL executor
    participant F as fmgr glue (run_srf)
    participant S as PgContinuousSrf
    PG->>F: first call
    F->>F: init_MultiFuncCall, build TupleDesc / AttInMetadata
    F->>S: open(raster_path, [h3_res], crs, nodata, bbox)
    F->>F: register memory-context reset callback (drops S)
    loop each call
        PG->>F: next
        F->>S: next_row() (drains up to 2048 completed cells at a time)
        F->>PG: BuildTupleFromCStrings(row)
    end
    F->>PG: end_MultiFuncCall (SRF_RETURN_DONE)
```

- **Value-per-call SRF**: rows are produced one at a time from a 2048-record buffer that
  is refilled from the horizon streamer, so the server never materializes the whole result.
- **Cleanup**: the Rust state lives in the multi-call memory context and is dropped by a
  context reset callback. That covers normal completion, early termination (`LIMIT`,
  cursor close) and error aborts.
- **Errors**: PostgreSQL reports errors with `longjmp`, which would skip Rust destructors.
  Every entry point finishes its Rust work, copies the message into `palloc`'d memory, and
  only then calls `ereport(ERROR, ...)`. Panics are caught and turned into errors the same
  way.
- **Single resolution**: the SQL API passes one `h3_res`; use multiple calls (or
  `UNION ALL`) for several resolutions.

## Rust & C API Without a Server

`PgContinuousSrf::open(path, resolutions, crs, nodata, bbox)` and
`PgCategoricalSrf::open(...)` are ordinary iterators yielding `PgContinuousRow` /
`PgCategoricalRow` in PostgreSQL types, usable from Rust tests or other hosts. Both rows expose
`cell_id: i64` and `cell_hex: String`. Cast `cell_id` to `u64` to recover the unsigned
ID, including for cells with a negative PostgreSQL `bigint` value.

The C
functions `pg_srf_continuous_open`, `pg_srf_continuous_next` (`1` row, `0` EOF, `-1`
error) and `pg_srf_continuous_close` wrap the continuous iterator, and the scalar entry
points (`pg_h3_to_lat`, `pg_h3_get_resolution`, …) can be called with a
`FunctionCallInfoBaseData::with_args(...)`.

## Testing

| Test | Requires | Command |
| :--- | :--- | :--- |
| Crate unit tests | — | `cargo test -p dggs-stream-pg` |
| In-process SRF / fmgr parity | — | `cargo test -p dggs_stream --test it multi_engine_e2e` |
| Real server | Docker | `cargo test -p dggs_stream --test it pg_extension_e2e -- --ignored --nocapture` |

The real-server test runs [`scripts/pg_e2e.sh`](../../scripts/pg_e2e.sh) for each major in
`DGGS_STREAM_PG_VERSIONS` (comma-separated, default `16`). The script builds the module in
`rust:1-bookworm` with `DGGS_STREAM_PG_MAJOR` set, starts `postgres:<major>-bookworm`, installs
the library, control and SQL files using the container's `pg_config`, and waits for the
server. The test then compares `psql` output with the in-process SRF results and checks
error handling. Set `DGGS_STREAM_PG_E2E_KEEP=1` to keep the containers for manual sessions:

```bash
scripts/pg_e2e.sh 17                       # build + start, prints the container name
docker exec -it dggs-stream-pg-e2e-17 psql -U postgres
scripts/pg_e2e.sh 17 --stop
```

`DGGS_STREAM_PG_RUST_IMAGE` and `DGGS_STREAM_PG_IMAGE` override the build and server images.

---

<!-- page-nav: written by scripts/docs_nav.py; edit the page list there -->

[← Python & Polars](python-polars.md) · [Back to README](../../README.md) · [DataFusion & SedonaDB →](datafusion.md)
