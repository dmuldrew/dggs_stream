# Getting Started

[← Back to README](../README.md)

This guide is a first session with dggs_stream, start to finish, in about fifteen minutes. You
take the elevation map of Kauai that comes with the repository, turn it into H3 hexagons,
explore the result with SQL, join it to a table of places, and finish with a web map you can
zoom around.

You need a clone of the repository, `git clone https://github.com/dmuldrew/dggs_stream`, and
[Rust](https://rustup.rs/). Run every command from the repository's top folder.

- [1. Build the tools](#1-build-the-tools)
- [2. Meet the sample](#2-meet-the-sample)
- [3. Your first cells](#3-your-first-cells)
- [4. Pick a cell size](#4-pick-a-cell-size)
- [5. Explore with SQL](#5-explore-with-sql)
- [6. Join cells to a table](#6-join-cells-to-a-table)
- [7. Make a web map](#7-make-a-web-map)
- [Where to go next](#where-to-go-next)

## 1. Build the tools

```bash
cargo build --release -p dggs-stream-cli       # the command line
cargo build --release                          # the DuckDB extension
cargo run --release --bin package_extension -- \
    -i target/release/libdggs_stream.so -o target/release/dggs_stream.duckdb_extension
```

On macOS the library is `libdggs_stream.dylib`, and on Windows `dggs_stream.dll`. The last step
adds the metadata DuckDB checks before it loads an extension. For steps 5 and 6 you also need
the [DuckDB command line](https://duckdb.org/docs/installation/), version 1.2 or later.

If you'd rather work in Python, `pip install "./crates/dggs-stream-python[polars]"` installs
both the Python package and `dggs-stream-cli`; the Python version of each step is shown
alongside.

## 2. Meet the sample

[`examples/sample-data/kauai_dem.tif`](../examples/sample-data/kauai_dem.tif) is a GeoTIFF of
ground height over Kauai, the oldest of the main Hawaiian islands:

| | |
| :--- | :--- |
| Size | 190 KB, 624 × 480 pixels |
| Pixel size | 3 arc-seconds, about 90 m |
| Values | Height above sea level in meters, from sea level to 1,577 m near the summit |
| Ocean | NoData, so it is skipped |
| Projection | Latitude and longitude (EPSG:4326) |
| Source | Copernicus DEM GLO-30, averaged from 30 m to 90 m |

dggs_stream reads any GeoTIFF or Cloud-Optimized GeoTIFF, local or over HTTP, in most
projections ([CRS & Projections](crs-and-projection.md)), so the same commands work on your own
files.

## 3. Your first cells

<!-- check -->
```bash
./target/release/dggs-stream-cli jsonl examples/sample-data/kauai_dem.tif \
    -r 8 --columns h3_hex,mean,min,max,count --decimals 1 --limit 3
```

<!-- check-output -->
```json
{"count":104.59377830875101,"h3_hex":"88464e0001fffff","max":953.0,"mean":526.7,"min":277.0}
{"count":104.600092197218,"h3_hex":"88464e0003fffff","max":500.0,"mean":285.5,"min":128.0}
{"count":104.58762232700653,"h3_hex":"88464e0005fffff","max":986.0,"mean":647.9,"min":282.0}
```

Each line is one hexagon of H3 resolution 8, about 0.7 km² of ground:

- `h3_hex` is the cell's ID. The same place always gets the same ID, in any tool and in any
  dataset gridded on H3 resolution 8, which is what makes cells easy to join.
- `mean`, `min` and `max` summarize the heights of the pixels in the cell. `stddev` and `sum`
  are also available; leave out `--columns` to get every column, including each cell's outline
  as WKB.
- `count` is how many pixels went into the cell, about 105 here. It has a fraction because
  pixels on a cell's edge are split between the cells they overlap, in proportion to the area
  in each.

Leave out `--limit` and you get all 1,860 cells that cover the island.

## 4. Pick a cell size

`-r` sets the resolution. Each step down makes cells about 7 times smaller:

| H3 resolution | Cell area | Cells over the sample | A cell is about |
| :---: | :--- | :--- | :--- |
| 6 | 36 km² | 52 | A town |
| 7 | 5.2 km² | 295 | A neighborhood |
| 8 | 0.74 km² | 1,860 | 100 pixels at 90 m |
| 9 | 0.11 km² | 12,531 | 13 pixels |
| 10 | 0.015 km² | 86,397 | 2 pixels |

Cells much smaller than the pixels don't add detail, because neighboring cells share the same
pixels. `-r auto` picks the resolution whose cells are about one pixel in size and prints its
choice; `auto-1`, `auto-2` and so on give bigger cells:

<!-- check -->
```bash
./target/release/dggs-stream-cli jsonl examples/sample-data/kauai_dem.tif -r auto --limit 1
# dggs-stream: -r auto selected H3 resolution 10
```

Other grids work the same way: add `--grid a5`, `--grid s2` or `--grid healpix`
([Choosing a grid](../README.md#choosing-a-grid)).

## 5. Explore with SQL

Start DuckDB with `-unsigned`, so it can load an extension you built yourself, then load it:

```bash
duckdb -unsigned
```

<!-- check -->
```sql
LOAD 'target/release/dggs_stream.duckdb_extension';

-- The five highest cells
SELECT h3_hex, round(mean) AS mean_m, round(max) AS max_m
FROM raster_to_cells('examples/sample-data/kauai_dem.tif', resolution := 8)
ORDER BY mean DESC
LIMIT 5;
```

<!-- check-output -->
```text
┌─────────────────┬────────┬────────┐
│     h3_hex      │ mean_m │ max_m  │
├─────────────────┼────────┼────────┤
│ 88464e0e01fffff │ 1496.0 │ 1551.0 │
│ 88464e0e07fffff │ 1496.0 │ 1555.0 │
│ 88464e0e09fffff │ 1437.0 │ 1508.0 │
│ 88464e0e05fffff │ 1429.0 │ 1481.0 │
│ 88464e0e63fffff │ 1421.0 │ 1444.0 │
└─────────────────┴────────┴────────┘
```

`raster_to_cells` behaves like a table, so the rest of SQL works on it. To keep the cells, save
them once and query the file from then on:

<!-- check -->
```sql
COPY (SELECT * FROM raster_to_cells('examples/sample-data/kauai_dem.tif', resolution := 8))
TO 'kauai_cells.parquet';

SELECT count(*) AS cells, count(*) FILTER (WHERE mean > 1000) AS above_1000_m
FROM 'kauai_cells.parquet';
```

Of the 1,860 cells, 170 average more than 1,000 m.

The same in Python, with Polars:

<!-- check -->
```python
import polars as pl
import dggs_stream

cells = dggs_stream.scan_raster("examples/sample-data/kauai_dem.tif", 8).collect()
cells.sort("mean", descending=True).select("h3_hex", "mean", "max").head(5)
```

## 6. Join cells to a table

Cells are useful because anything with a location can be put on the same grid. Here a small
table of places is matched to the elevation cells by H3 ID:

<!-- check -->
```sql
CREATE TABLE places AS
SELECT * FROM (VALUES
    ('Kalalau Lookout',       -159.6463, 22.1514),
    ('Waimea Canyon Lookout', -159.6614, 22.0717),
    ('Lihue',                 -159.3710, 21.9790),
    ('Poipu',                 -159.4540, 21.8760),
    ('Hanalei',               -159.4990, 22.2040)
) AS t(name, lon, lat);

SELECT p.name, round(c.mean) AS cell_mean_m
FROM places p
JOIN 'kauai_cells.parquet' c ON c.h3_index = h3_lonlat_to_cell(p.lon, p.lat, 8)
ORDER BY cell_mean_m DESC;
```

<!-- check-output -->
```text
┌───────────────────────┬─────────────┐
│         name          │ cell_mean_m │
├───────────────────────┼─────────────┤
│ Kalalau Lookout       │      1106.0 │
│ Waimea Canyon Lookout │       810.0 │
│ Lihue                 │        67.0 │
│ Poipu                 │         8.0 │
│ Hanalei               │         5.0 │
└───────────────────────┴─────────────┘
```

`h3_lonlat_to_cell` finds the cell that holds each point. The result is the average height of
the 0.7 km² around each place, which is lower than either lookout itself, because each cell
also takes in the canyon below. The join is an ordinary equality on an integer, with no
geometry involved, so it stays fast with millions of rows on each side. The same works for
census tracts, sensor readings or GPS tracks ([Beyond Rasters](../README.md#beyond-rasters)).

## 7. Make a web map

Write a PMTiles archive with four resolutions, so the map shows big cells when zoomed out and
small ones when zoomed in:

<!-- check -->
```bash
./target/release/dggs-stream-cli pmtiles examples/sample-data/kauai_dem.tif \
    -r 6,7,8,9 -o kauai.pmtiles
```

Then open it in PMTiles Grid Studio, the map viewer in this repository:

```bash
python3 pmtiles_viewer/server.py 8080
```

Go to <http://localhost:8080/pmtiles_viewer/?file=/kauai.pmtiles>. The cells are colored by
mean height; zoom in to step down through the resolutions, hover over a cell to see its
statistics, and switch on **3D Cell Extrusion** in the sidebar to raise each cell by its height. The archive is a
single static file, so the same map works from any web host or object store, with no tile
server ([PMTiles & Multi-Resolution](pmtiles.md)).

## Where to go next

- **Terms.** The [Glossary](glossary.md) explains the words the docs use, from resolution and
  NoData to transfer modes and partial states.
- **Your own data.** Point the same commands at your own GeoTIFF. A land cover map needs
  `-c` (or `kind := 'categorical'` in SQL), which gives each cell's main class and the share of
  every class.
- **Your tool.** Each engine's page covers installing and recipes: [DuckDB](engines/duckdb.md),
  [Python & Polars](engines/python-polars.md), [PostgreSQL](engines/postgresql.md),
  [DataFusion & SedonaDB](engines/datafusion.md), [Spark](engines/spark.md),
  [command line](engines/cli.md) and [Rust](engines/core.md).
- **Real questions.** [Worked Examples](worked-examples.md) answers one question per engine and
  grid, such as wetland totals, flood exposure and snowpack.
- **How pixels are counted.** [Transfer Modes](transfer-modes.md) explains when a cell takes
  the pixels whose centers it holds, the pixels it overlaps or an interpolated value, and
  [Scan Options](scan-options.md) lists every option.

*Sample data: Copernicus DEM GLO-30, © DLR e.V. 2010–2014 and © Airbus Defence and Space GmbH
2014–2018, provided under COPERNICUS by the European Union and ESA; all rights reserved.*

---

<!-- page-nav: written by scripts/docs_nav.py; edit the page list there -->

[Back to README](../README.md) · [Worked Examples →](worked-examples.md)
