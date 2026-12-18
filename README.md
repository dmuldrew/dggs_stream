# dggs_stream: High-Performance Raster Aggregation onto Discrete Global Grids

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Rust: 2021](https://img.shields.io/badge/Rust-2021_Edition-orange.svg)](https://www.rust-lang.org)
[![DuckDB Extension](https://img.shields.io/badge/DuckDB-Loadable_Extension-blue.svg)](docs/engines/duckdb.md)
[![Python / Polars](https://img.shields.io/badge/Python-Polars_%7C_Arrow-3776AB.svg)](docs/engines/python-polars.md)
[![PostgreSQL 13–18](https://img.shields.io/badge/PostgreSQL-13–18-336791.svg)](docs/engines/postgresql.md)

A pure-Rust engine that streams multi-gigabyte geospatial raster files (GeoTIFF, Cloud-Optimized GeoTIFFs) in a single pass and aggregates them into the cells of a **Discrete Global Grid System (DGGS)**: [Uber H3](https://h3geo.org/) hexagons, [A5](https://a5geo.org/) pentagons, [Google S2](https://s2geometry.io/) cells or [HEALPix](https://healpix.sourceforge.io/) cells. Aggregation runs in a [bounded memory budget](docs/engineering.md#1-southernmost-scan-line-horizon-eviction) and spills to disk when needed, so large files don't run out of memory.

No GDAL. No intermediate files. The raster becomes a table you can query: a SQL table function in DuckDB, a `LazyFrame` in Polars, a table provider in SedonaDB, or a file in one command from the CLI, on whichever grid fits the question.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/global-grid-comparison-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="assets/global-grid-comparison.svg">
  <img alt="Global cell boundaries on four Equal Earth maps: H3 hexagons and pentagons, A5 pentagons, S2 quadrilaterals, and HEALPix curved-edge quadrilaterals." src="assets/global-grid-comparison.svg">
</picture>

The four supported grids, each covering the whole Earth with cells of one coarse level. Each grid numbers its levels differently, so the cell counts are the fairer comparison. [Compare the grids](docs/grids.md).

<details>
<summary>Watch cell resolution change while zooming to Kauai</summary>

<img src="assets/grid_zoom_kauai.webp" width="800" alt="Four panels, one per grid, follow the same 3D camera: the whole globe with North America in view and each grid at its coarsest level (H3 resolution 0, A5 resolution 0, S2 level 0, HEALPix depth 0), then a pan and zoom to Hawaii while each grid steps one level at a time to smaller cells, reaching Kauai at H3 resolution 7, A5 resolution 11, S2 level 11 and HEALPix depth 11, with cells of 5 to 20 km². The camera then tilts and the cell outlines fill with color and rise into 3D columns whose height and color show each cell's mean elevation, highest over the island's mountainous center.">

*Every DGGS is multi-resolution: a stack of levels over the same Earth, each with about 4 times as many smaller cells as the one above (7 for H3), so one grid serves both a whole-globe overview and a single island. The animation steps down that stack on each grid, from the coarsest level over the whole globe to Kauai, one level at a time, then the finest cells rise into columns of Kauai's mean elevation, computed by dggs_stream from the 30 m Copernicus DEM (heights exaggerated). Cell outlines come from dggs_stream's own grid code; land: Natural Earth; elevation: Copernicus DEM GLO-30, © DLR e.V. 2010–2014 and © Airbus Defence and Space GmbH 2014–2018, provided under COPERNICUS by the European Union and ESA; all rights reserved. Made with [`scripts/generate_grid_zoom.py`](scripts/generate_grid_zoom.py).*

</details>

### Why cells

Rasters and tables don't mix: a raster is a grid of pixels in its own projection and pixel size, while customers, parcels and GPS traces are rows in a database. Joining them normally takes a GIS overlay and large temporary files. A global grid gives every place on Earth a cell with a numeric ID, the same for every dataset, so once each dataset is turned into cells, combining them is an ordinary join on that ID, whatever their original projection or pixel size. The cell tables are also far smaller than the rasters, so later queries are fast. See [Motivation & Project Goals](#motivation--project-goals).

### What data goes in, what comes out

**In:**

- **Rasters:** GeoTIFFs and Cloud-Optimized GeoTIFFs, including files over 4 GB, read from a local disk, a web server or S3. A raster can be one file or many tiles read as one (a folder, a wildcard pattern or a VRT). Each pixel holds either a measurement (elevation, temperature, rainfall) or a class code (land cover, zoning, soil type); the `kind` option says which, or `'auto'` works it out from the file. Several bands can be read in one pass, and rasters in most map projections are converted to latitude and longitude for you. For the fastest reads, see [Optimal Raster Format & Projection](docs/optimal-raster-format.md).
- **Points:** locations such as GPS fixes or ship positions, from Parquet or NDJSON files or a live feed ([Points, Tracks and Live Feeds](#points-tracks-and-live-feeds)).
- **Lines and polygons:** roads, rivers, or boundaries such as census tracts, from Parquet or GeoParquet ([Lines and Polygons](#lines-and-polygons)).

**Out:** a table with one row per cell: the cell's ID and its statistics. Measurements get the mean, minimum, maximum and more; classes get each cell's main class and the share of every class. You can query it and join it with other data straight away, in SQL or a DataFrame, in every engine. It can also be saved as a file (DuckDB, Python and the CLI):

- **PMTiles**: a web map in a single file, which a browser can display straight from cloud storage, with no map server
- **GeoParquet**: the cell shapes with their statistics, for GIS tools such as QGIS, GeoPandas or BigQuery

### How pixels become cells

Pixels are squares and cells are hexagons or other shapes, so their edges never line up, and a cell can be much bigger or smaller than a pixel. The `transfer` option decides how pixel values are shared out among cells. The default, `auto`, picks a sensible mode for you, so most people never need to set it:

| `transfer` | How each cell gets its value | Good for |
| :--- | :--- | :--- |
| `auto` (default) | Picks one of the modes below | Most uses |
| `assign_centers` | From the pixels whose center falls inside it | Speed, when cells and pixels are similar in size |
| `interpolate` | Read from the raster at the cell's center | Cells smaller than a pixel |
| `overlay` | From every pixel it touches, weighted by how much of the pixel is inside | Exact edges, totals and areas |

![The same pixels and hexagonal cell under assign_centers, interpolate and overlay: center assignment counts edge pixels whole or not at all, interpolation serves cells smaller than a pixel, and overlay weights each pixel by the share of it inside the cell.](assets/transfer_modes_overview.svg)

Every grid and engine offers the same modes, except PostgreSQL, which uses `assign_centers` only. [Transfer Modes](docs/transfer-modes.md) explains each one in depth.

### Where it runs

Use it from tools you may already know. Each one runs the same engine, so the results match:

- **DuckDB** or **PostgreSQL**, in SQL
- **Python**, with Polars or PyArrow
- **Apache Spark** or **Apache Sedona**, across a cluster
- **DataFusion** or **SedonaDB**, from Rust or Python
- **The command line**, a single program with nothing else to install
- **Rust**, as a library inside your own program
- **Kafka**, **Flink** or **Spark Structured Streaming**, for live feeds of points ([Stream Processors](docs/stream-processors.md))

See [Engines](#engines) for what each one supports.

## 📖 Table of Contents

- [Motivation & Project Goals](#motivation--project-goals)
  - [Choosing a grid](#choosing-a-grid)
- [How It Works](#how-it-works)
- [Engines](#engines)
- [Beyond Rasters](#beyond-rasters)
- [Core Engineering Architecture](#core-engineering-architecture)
- [Architecture Diagram](#architecture-diagram)
- [Core Dependencies](#core-dependencies--architectural-contributions)
- [Troubleshooting & Common Pitfalls](#troubleshooting--common-pitfalls)
- [Building & Testing Locally](#building--testing-locally)
- [Deep Dives](#-deep-dives)
- [Future Directions](#future-directions)
- [License](#license)

---

## Motivation & Project Goals

### The Problem: The Raster-Tabular Divide

Geospatial data exists in two incompatible formats:

1. **Tabular / Vector Data**: Points, polygons, GPS traces, and demographic records in relational databases (DuckDB, Snowflake, BigQuery, PostgreSQL).
2. **Raster Grids**: 2D pixel matrices in GeoTIFF files — satellite imagery, elevation models, climate grids, land cover maps.

Joining raster values (elevation, temperature, land cover) with business entities (customers, routes, parcels) has traditionally required complex, slow, memory-intensive ETL pipelines.

### The Solution: Discrete Global Grid Systems

A **Discrete Global Grid System** (DGGS) divides the whole Earth into cells at a series of resolutions, from continent-sized down to centimeters, and gives every cell an integer ID. Pixels, points, lines and polygons can all be turned into cells, so the cell ID becomes a key they share. Turning a raster into cells:

* **Puts every raster on one grid.** A 10 m Sentinel scene, a 30 m Landsat image and a 1 km climate grid, each in its own projection, land on the same cells, with no reprojecting or resampling by hand.
* **Lets you choose the level of detail.** At a coarse resolution, many pixels become one row: an H3 resolution-8 cell (about 0.74 km²) summarizes about 820 thirty-meter pixels. Cells the size of the pixels keep the full detail, and smaller ones follow the edges of small features.
* **Summarizes every cell faithfully, whatever its size.** A large cell weights each pixel by how much of it lies inside and keeps the full distribution, not just the mean: variance (ruggedness) and min/max for terrain (right panel below), class purity and Shannon entropy (fragmentation) for land cover; a cell smaller than a pixel is interpolated from a smooth surface, not copied from one blocky pixel. See [How pixels become cells](#how-pixels-become-cells).
* **Turns overlays into joins.** Once both sides are cells, combining a raster with other data is a join on a number: `JOIN ON r.h3_index = v.h3_index`.

![Three-panel real-data output over Kauai, Hawaii from CFL_HI_wgs84_cog.tif (30 m wildfire flame length in feet). Left: 1.86 million raw 30 m float32 pixels. Middle: 292 exact H3 resolution-7 hexagons from dggs-stream-cli jsonl -r 7 --transfer overlay colored by area-weighted mean (~6,371 pixels per cell). Right: the same 292 hexagons colored by intra-cell stddev, highlighting steep ridge and valley variability preserved alongside min, max, and optional quantiles.](assets/real_raster_to_dggs.svg)

### Choosing a grid

Every engine supports all four grids, so the choice depends on the question, not the engine. Changing grids changes one argument (`raster_to_cells(..., grid := 's2')` in DuckDB, `grid="s2"` in Python, `.option("grid", "s2")` in Spark, `--grid s2` on the CLI) and the name of the cell column.

| | H3 | A5 | S2 | HEALPix |
| :--- | :--- | :--- | :--- | :--- |
| **Cell shape** | Hexagon (plus 12 pentagons per resolution) | Pentagon | Quadrilateral on a cube face | Quadrilateral ("diamond") |
| **Resolutions** | 0–15 | 0–30 | 0–30 | 0–29 |
| **Equal area** | No: cell area varies by about 2× across the globe | Yes, exactly | No: about 2.1× | Yes, exactly |
| **Children tile the parent** | Approximately (7 children) | No: the parent overlaps its children but doesn't cover them exactly | Exactly (4 children) | Exactly (4 children) |
| **Neighbors** | 6, all the same distance away | 5 sharing an edge | 4 sharing an edge, 4 sharing a corner | 4 sharing an edge, 4 sharing a corner |
| **Best known for** | Wide tool support, neighborhood and movement analysis | Unbiased area totals | Region coverings, exact roll-ups, Hilbert-curve ordering | Latitude rings, global science (astronomy, climate) |

**Which one should I use?** If you're not sure, start with H3.

- **H3** is the most widely used grid. Pick it to combine your results with data that already uses H3 (Databricks, Snowflake, Apache Sedona and DuckDB's `h3` extension all support it), or when neighbors matter, such as "the cells around this one", because each hexagon's six neighbors are the same distance away.
- **A5** gives every cell the same area. Pick it for totals and densities, such as hectares of forest or people per km², so a map doesn't look different just because some cells are bigger.
- **S2** nests perfectly: each cell splits into exactly four smaller ones, so adding small cells up into big ones is exact. Pick it to roll results up between levels, or to describe a region as a short list of cell ranges. Its cells vary in size, so it suits area totals less well.
- **HEALPix** gives every cell the same area and lines the cells up in rings of equal latitude. Pick it for whole-globe data such as climate or astronomy, or for averages by latitude band. It also nests perfectly.

**Picking a resolution.** Each grid has numbered levels, from a few huge cells covering the globe to tiny ones under a meter across. A good starting point is cells about the size of the raster's pixels, and setting the resolution to `auto` picks that for you (`resolutions := 'auto'` in DuckDB, `"auto"` in Python, `-r auto` on the CLI). `auto+1`, `auto+2` and so on give smaller cells; `auto-1`, `auto-2` and so on give bigger ones, for an overview. See [Grids](docs/grids.md#automatic-resolution) for the details.

[Worked Examples](docs/worked-examples.md) shows each grid on a question that suits it. For the grids' own documentation, see [H3](https://h3geo.org/docs/), [A5](https://a5geo.org/), [S2](https://s2geometry.io/devguide/s2cell_hierarchy) and [HEALPix](https://healpix.sourceforge.io/).

### Raster Meets Table: A Worked Example

A city planning department has two datasets:

1. **A land cover map**: the 30-meter NLCD raster, which labels every pixel as forest, grassland, pavement, water and so on.
2. **Census tracts**: a GeoJSON file of 4,200 neighborhood boundaries, each with its population and median income.

**The question**: *Which low-income, densely populated neighborhoods have the least tree canopy coverage?*

<img src="assets/readme_example.svg" width="700" alt="A made-up city: an irregular census tract's 28 resolution-9 hexagons, found with covers, join the land-cover hexagons on h3_index, each with its forest share; their mean, 0.28, is the tract's canopy share, under the 0.30 cutoff.">

Normally this takes a GIS overlay: reprojecting the raster, cutting it up by the polygons and juggling large temporary files. With dggs_stream, both datasets become the same H3 hexagons, and the question turns into an ordinary SQL join. In DuckDB:

```sql
-- Reading and polyfilling the tracts uses DuckDB's spatial extension alongside dggs_stream:
-- INSTALL spatial; LOAD spatial;

-- 1. Forest share of every H3 resolution-9 hexagon (about 0.11 km², ~117 NLCD pixels). In the
--    long layout each class in a hexagon is its own row; summing over all of them keeps
--    hexagons with no forest (0).
CREATE TABLE canopy_h3 AS
SELECT h3_index,
       sum(CASE WHEN category IN (41, 42, 43)     -- deciduous, evergreen, mixed forest
                THEN fraction ELSE 0 END) AS forest_share
FROM raster_to_cells(
    'nlcd_landcover_2021.tif', resolution := 9, kind := 'categorical', format := 'long'
)
GROUP BY h3_index;

-- 2. Polyfill vector census tracts into H3 cells & compute population density
-- 'covers' returns every hexagon that overlaps the tract, plus the enclosing hexagon for tracts
-- smaller than one cell, so no tract drops out (border hexagons count for both neighbors).

CREATE TABLE census_tracts_h3 AS
SELECT 
    tract_name,
    median_income,
    round(total_population / (ST_Area_Spheroid(ST_FlipCoordinates(geom)) / 1000000.0), 0) 
        AS pop_density_per_sqkm,
    unnest(h3_polygon_to_cells(ST_AsWKB(geom), 9, 'covers'))
        AS h3_index
FROM ST_Read('census_tracts.geojson');

-- 3. JOIN on the shared H3 index, then average each tract's hexagons. Neighboring H3 cells
--    are almost exactly the same size, so the plain mean is effectively area-weighted.
SELECT
    c.tract_name,
    c.median_income,
    c.pop_density_per_sqkm,
    round(avg(t.forest_share), 3) AS canopy_share
FROM census_tracts_h3 AS c
JOIN canopy_h3 AS t
  ON c.h3_index = t.h3_index
WHERE c.median_income < 45000         -- Low-income tracts
  AND c.pop_density_per_sqkm > 3000   -- Densely populated urban neighborhoods
GROUP BY c.tract_name, c.median_income, c.pop_density_per_sqkm
HAVING avg(t.forest_share) < 0.30     -- Less than 30% tree canopy
ORDER BY canopy_share;
```

A tract average hides differences from street to street. [Worked example 1: canopy around each home](docs/worked-examples.md#1-canopy-around-each-home--duckdb-on-h3-continued)
continues with steps 4–7, scoring every home on the tree canopy within 100 m, using hexagons
smaller than the raster's pixels.

The same SQL runs from the DuckDB command line or from Python, Node.js and R, and DuckDB can
read the census file, Parquet or cloud storage in the same query. To scan only part of a large
raster, pass `bbox := '...'`: a `WHERE` filter is applied only after the raster has been read.


### More worked examples

[Worked Examples](docs/worked-examples.md) pairs each engine with the grid and the [transfer mode](docs/transfer-modes.md) that suit a question:

| Question | Engine | Grid | Transfer or scan mode |
| :--- | :--- | :--- | :--- |
| [Canopy around each home](docs/worked-examples.md#1-canopy-around-each-home--duckdb-on-h3-continued) | DuckDB | H3 (cells smaller than a pixel) | Categorical overlay |
| [Wetland loss inside vs. outside protected areas](docs/worked-examples.md#2-wetland-loss-inside-vs-outside-protected-areas--polars-on-a5) | Python & Polars | A5 (equal-area) | Categorical overlay: exact class areas |
| [Flooded area at parcels and roads](docs/worked-examples.md#3-flooded-area-at-parcels-and-roads--duckdb-on-h3) | DuckDB | H3 | `auto` (picks area-weighted overlay) |
| [Snowpack per sub-basin, rolled up to the basin](docs/worked-examples.md#4-snowpack-per-sub-basin-rolled-up-to-the-basin--sedonadb-on-s2) | SedonaDB | S2 (exact nesting) | Weighted overlay |
| [Land temperature by latitude band and by city](docs/worked-examples.md#5-land-temperature-by-latitude-band-and-by-city--cli-on-healpix) | CLI | HEALPix (equal-area rings) | Ground-area overlay with `auto` resolution; `interpolate` (`nearest` vs. `bicubic`) |
| [Canopy height and forest structure from airborne LiDAR](docs/worked-examples.md#6-canopy-height-and-forest-structure-from-airborne-lidar--python-and-cli-on-h3) | Python & CLI | H3 | Single-pass canopy height and class fractions in separate scans |
| [Sentinel-5P NO2 composites and MODIS bow-tie overlap](docs/worked-examples.md#7-sentinel-5p-no2-composites-and-modis-bow-tie-overlap--python-and-cli-on-h3) | Python & CLI | H3 | `EvictionKey::Scanline` with 4-corner pixel footprint polygons, `qa_value` screening, `OverlapRule`, and daily composites |

> No GDAL. No intermediate files. The raster *becomes* a queryable table source — a SQL table function in DuckDB, a `LazyFrame` in Polars, a table provider in SedonaDB, a file in one command from the CLI — on whichever grid fits the question.

### Why Intermediate Cell Aggregations Change Everything

The worked example saves each dataset as a table of cells before joining them. Keeping that
cell table, in a database or a Parquet file, pays off:

* **Scan once, query many times.** Reading a large raster is the slow part; afterwards, queries
  on its cell table take milliseconds and never touch the pixels again. The table is also far
  smaller than the raster.
* **Shapes become cells once.** Census tracts or parcels with thousands of corner points are
  turned into cells once, so later queries skip slow geometry tests (`ST_Contains`,
  `ST_Intersects`).
* **Joins on a number.** Pixels and shapes share 64-bit cell IDs, so combining any number of
  layers is a plain, fast equality join (`JOIN ON c.h3_index = t.h3_index`), whatever their
  original projection or pixel size.
* **Update one side only.** When population figures or property lines change, re-index just that
  table and join it to the raster cells you already have.
* **Fair comparisons.** Cells are all about the same size (exactly equal-area on A5 and HEALPix),
  unlike tracts or ZIP codes, which can differ 1,000-fold.
* **Web maps from Parquet.** DuckDB's `h3_parquet_to_pmtiles` turns a saved cell table into a
  zoomable web map ([PMTiles](docs/pmtiles.md)).

### From Query to Web Map in One Step

A web map shows big cells when you zoom out and small ones when you zoom in, so it needs the
data at several resolutions. dggs_stream builds all of them in one pass over the raster and saves
them as a **PMTiles** file: a whole web map in a single file, which MapLibre, Kepler.gl or Felt
can show straight from cloud storage, with no map server.

Here resolutions 5 to 8 of a land cover raster become one map, from the command line, Python or
DuckDB:

```bash
dggs-stream-cli pmtiles nlcd_landcover_2021.tif -c -r 5,6,7,8 -o landcover_canopy.pmtiles
```

```python
dggs_stream.raster_to_pmtiles("nlcd_landcover_2021.tif", "landcover_canopy.pmtiles", [5, 6, 7, 8], kind="categorical")
```

```sql
-- DuckDB
SELECT * FROM h3_raster_to_pmtiles(
    'nlcd_landcover_2021.tif', 'landcover_canopy.pmtiles',
    min_resolution := 5, max_resolution := 8, kind := 'categorical'
);
```

Rust programs can also turn their own cell values into a map:

```rust
// Name the grid: H3, A5, S2 or HEALPix.
use dggs_stream_core::pmtiles::{CellFeature, MvtValue, PmtilesTiler};
use dggs_stream_core::GridKind;

let features = cells.iter().map(|&(cell_id, canopy)| {
    CellFeature::new(cell_id, vec![("canopy", MvtValue::Double(canopy))])
});
let summary = PmtilesTiler::export_features(GridKind::H3, features, "canopy.pmtiles")?;
```

Put `landcover_canopy.pmtiles` on S3, R2 or GitHub Pages, open it in MapLibre GL JS, and zoom
from a whole state down to city blocks.

<img src="assets/viewer_kauai_dem_zoom.webp" width="640" alt="PMTiles Grid Studio: zooming into an H3 elevation pyramid of Kauai built from the 30 m Copernicus DEM: resolution-6 hexagons covering the island give way to resolution 7 and then resolution 10 over Waimea Canyon, the cells extrude into 3D columns while the camera pulls back and rotates, and hovering one cell shows its mean, sum, min, max, pixel count and standard deviation.">

To look at a file without writing any code, use [PMTiles Grid Studio](pmtiles_viewer/README.md),
the browser viewer in this repository. Above, it zooms into Kauai elevation from resolution 6 to
10, raises the cells in 3D and shows one cell's numbers on hover. The same island on
[all four grids](#choosing-a-grid) is further up. Elevation: Copernicus DEM GLO-30 (© DLR e.V., © Airbus Defence and Space GmbH, provided under COPERNICUS by the EU and ESA).

[PMTiles & Multi-Resolution](docs/pmtiles.md) covers how resolutions map to zoom levels, the other
grids and the export options.

### Design Principles

| Principle | What it means for you |
| :--- | :--- |
| **Pure Rust** | No GDAL, PROJ or Python to install; each engine is a single library or program |
| **One core, many engines** | DuckDB, PostgreSQL, Python, DataFusion and the command line all run the same code, so they give the same cells |
| **Four grids** | H3, A5, S2 and HEALPix work the same way in every engine ([Grids](docs/grids.md)) |
| **Bounded memory** | Statistics are kept within a memory budget you can set, and spill to disk if needed; reading the file uses some memory on top ([Engineering](docs/engineering.md)) |
| **Uses every core** | Parts of the raster are processed in parallel |
| **Reads from the cloud** | Cloud-Optimized GeoTIFFs are read over HTTP or S3 a piece at a time, with no download first |
| **Your choice of transfer** | Assign pixels by center, interpolate for small cells, or overlay for exact edges ([Transfer Modes](docs/transfer-modes.md)), plus options such as class histograms and rounding ([Scan Options](docs/scan-options.md)) |
| **Optional sampling** | Several sample points per pixel or per cell in place of one, so a pixel on a cell edge can be split between cells ([Sampling](docs/super-sampling.md)) |
| **Maps and files built in** | Writes PMTiles web maps and GeoParquet files directly, with no Tippecanoe or tile server |

Remote reads are safe against files changing mid-scan: if the object at a URL is replaced during
a scan, the scan stops with an error rather than mixing two versions. Servers that don't support
this check, or don't support partial reads, have limits described in
[remote COG streaming](docs/engines/core.md#remote-cog-prefetching).

---

## How It Works

dggs_stream reads a raster like a document scanner: one strip at a time, from north to south.

- **Finished cells leave early.** Once the scan has passed a cell's southern
  edge, no later row can touch it, so its statistics are final and it is sent on and
  freed. Memory holds only the band of cells under the scanner, not the whole raster.
- **Results stream into your tool.** Cells arrive in DuckDB, Polars, PostgreSQL,
  DataFusion or the CLI as they finish, so joins and exports can start before the raster
  is fully read, and a `LIMIT` can stop the scan early.
- **Memory stays within budgets.** The cells in progress get a memory budget (64 MiB by
  default); if they outgrow it, partial results are saved to temporary files on disk and
  combined at the end. The rest of the pipeline uses memory too: decoded raster chunks have
  their own budget (256 MiB by default), files read from the cloud are fetched up to 32 MiB
  ahead, and output batches and the host tool, such as DuckDB, add their own. DuckDB's optional
  cell compaction is unbounded unless you give it a budget. So a scan needs more than the
  64 MiB alone, but its memory grows far more slowly than the file
  ([memory in detail](docs/engineering.md#downstream-backpressure-and-memory-limits)).
- **Some scans wait for the end.** After a spill to disk, and for some map projections
  where the scanner can't be sure which cells a part of the file reaches, it can't tell when
  a cell is finished. Those cells are held until the whole file is read, then sent on
  ([which projections](docs/crs-and-projection.md#bounding-boxes-and-pruning)).
- **One pass, every resolution.** Each pixel is located once and counted at every
  requested resolution, which is how a multi-zoom PMTiles pyramid comes from a
  single read.
- **Pixels shared across cells.** The `interpolate` and `overlay`
  [transfer modes](#how-pixels-become-cells) work the same streaming way: they read the
  raster in bands of rows, decode the next part ahead of time and use every CPU core
  ([performance](docs/transfer-modes.md#performance)). Overlay also has
  [variants](docs/transfer-modes.md#the-overlay-modes) for keeping totals, measuring true
  ground area and counting class areas. Every option is listed in
  [Scan Options](docs/scan-options.md).

See [Core Engineering Architecture](#core-engineering-architecture) for how each step is
implemented.

---

## Engines

dggs_stream runs inside the tools below. They all share one Rust core that reads the
raster, converts its projection and computes the statistics, so the same file gives the same
cells and numbers whichever tool you use. Start with the one you already work in.

| Engine | Good if you… | How to get it | Docs |
| :--- | :--- | :--- | :--- |
| **DuckDB** | want SQL on your own machine | Download the extension from [Releases](https://github.com/dmuldrew/dggs_stream/releases), use Docker, or build it with `cargo build --release` | [DuckDB](docs/engines/duckdb.md) · [SQL API Reference](docs/sql-api-reference.md) |
| **Python / Polars** | work in notebooks or with data frames | `pip install ./crates/dggs-stream-python` (not yet on PyPI) | [Python & Polars](docs/engines/python-polars.md) · [Polars API Reference](docs/polars-api-reference.md) |
| **PostgreSQL 13–18** | keep your data in a database | `cargo build -p dggs-stream-pg --features pg-extension` | [PostgreSQL](docs/engines/postgresql.md) |
| **Apache DataFusion / SedonaDB** | build query pipelines in Rust or SedonaDB | Add `dggs-stream-sedona` as a Cargo dependency; for SedonaDB in Python, run `maturin build` in `crates/dggs-stream-sedona/python` | [DataFusion & SedonaDB](docs/engines/datafusion.md#using-with-apache-datafusion-and-sedonadb) |
| **Apache Spark / Apache Sedona** | process many files across a cluster | Install the `dggs-stream` Python wheel on every worker (Spark 4.0+), or try it with `docker compose up --build sedona` | [Spark & Apache Sedona](docs/engines/spark.md) |
| **Command line** | want output files without writing code | `cargo build --release -p dggs-stream-cli` (also included in the Python wheel) | [CLI](docs/engines/cli.md) |
| **Rust library** | want to build it into your own program | Add `dggs-stream-core` as a Cargo dependency | [Core Engine](docs/engines/core.md) |

**Grids.** Every engine works with all four grids: H3 (the default), A5, S2 and HEALPix
([Choosing a grid](#choosing-a-grid)). You pick one with an option, such as
`grid := 's2'` in DuckDB, `grid=` in Python and SedonaDB, or `--grid s2` on the command line.
PostgreSQL, like DuckDB, also has one set of functions per grid, such as
`s2_raster_continuous_aggregate`. The cell ID columns are named after the grid, such as
`s2_index` ([DuckDB functions](docs/engines/duckdb.md#registered-functions)).

**What each one supports.** The basics work everywhere: the grid, `auto` resolution, what to
do with missing pixels (NoData) and rounding (`decimals`).

- **DuckDB and Python** have the most options, under the same names in both: sampling, band
  maths, quantiles, value remapping, transfer modes, worker counts and memory budgets. Tests
  keep the two in step. Only DuckDB can compact cells into coarser parents, and Python can
  pass Polars filters down into the scan.
- **DataFusion** offers most of the same options in Rust code.
- **PostgreSQL and the command line** cover the common options: resolution, projection,
  NoData, bounding box and the layout of class results. The command line also has transfer
  modes and histograms; PostgreSQL does not.

The [Engines Overview](docs/engines/README.md) has the full feature table, side-by-side
examples and the tests that check every engine gives the same results, and
[Scan Options](docs/scan-options.md#option-names-by-engine) lists each option's name per
engine. Each engine's own page covers installing, recipes and troubleshooting.

### Quick Start

Each tool below turns an elevation file, `dem.tif`, into H3 resolution-8 cells with the mean
elevation and pixel count of each. Pick the tool you already use; [Engines](#engines) says how to
install it.

**DuckDB**

```sql
LOAD 'target/release/libdggs_stream.dylib'; -- or INSTALL from a release, see the DuckDB deep dive

-- Mean elevation of each cell
SELECT h3_hex, mean, count
FROM raster_to_cells('dem.tif', resolution := 8)
LIMIT 5;

-- A land cover map on S2 cells: each cell's main class and the share of every class
SELECT * FROM raster_to_cells('landcover.tif', resolution := 12, grid := 's2', kind := 'categorical');

-- Let it pick the resolution: 'auto' is about pixel-sized cells, 'auto-3' three levels bigger
SELECT h3_hex, mean, count
FROM raster_to_cells('dem.tif', resolutions := 'auto-3');

-- The cells that cover each polygon
SELECT h3_polygon_to_cells(ST_AsWKB(geom), 8, 'covers') AS cells FROM areas;

-- A cell's latitude and its parent, on any grid (H3 when the grid is left out)
SELECT cell_to_lat(s2_index, 's2'), cell_to_parent(s2_index, 10, 's2') FROM s2_cells;
```

In DuckDB the resolution is always named: `resolution := 8`, or `resolutions := '7,8'` for
several. The [SQL API Reference](docs/sql-api-reference.md) lists every function, including the
[polygon fill options](docs/sql-api-reference.md#h3_polygon_to_cells).

**Python / Polars**

```python
import polars as pl
import dggs_stream

# Mean elevation of each cell with more than 10 pixels
df = (dggs_stream.scan_raster("dem.tif", 8)
        .filter(pl.col("count") > 10)
        .select("h3_hex", "mean", "count")
        .collect())

# Land cover on S2, with the same options as DuckDB's raster_to_cells
classes = dggs_stream.raster_to_cells("landcover.tif", 12, grid="s2", kind="categorical")

# People per cell from a people-per-km² map, using each cell's true ground area
pop = (dggs_stream.scan_raster("density_per_km2.tif", 8, ground_area=True, transfer="overlay")
         .select("h3_hex", (pl.col("area_weighted_sum") / 1e6).alias("population"))
         .collect())
```

**PostgreSQL**

```sql
CREATE EXTENSION dggs_stream;
SELECT h3_hex, mean, count FROM h3_raster_continuous_aggregate('/data/dem.tif', 8) LIMIT 5;
```

**Command line**

```bash
# The first 5 cells, as JSON lines
dggs-stream-cli jsonl dem.tif -r 8 --columns h3_hex,mean,count --limit 5
# Two resolutions, saved as Parquet
dggs-stream-cli parquet dem.tif -r 7,8 -o dem_h3.parquet
# Polygons from a GeoJSON file, as S2 cells
dggs-stream-cli polyfill parcels.geojson --grid s2 -r 12 -o cells.jsonl
# HEALPix cells at a resolution picked for you (the choice is printed)
dggs-stream-cli jsonl dem.tif --grid healpix -r auto
```

**Apache DataFusion / SedonaDB**

```rust
let ctx = sedona::context::SedonaContext::new_local_interactive().await?;
dggs_stream_sedona::register_all(&ctx.ctx); // or a plain datafusion SessionContext
ctx.sql("SELECT h3_index, mean FROM h3_raster_continuous_aggregate('dem.tif', 8) WHERE count >= 10")
    .await?
    .show()
    .await?;
```

**Rust library**

```rust
use dggs_stream_core::aggregator::multi_horizon::MultiResolutionConfig;
use dggs_stream_core::columnar::ContinuousBatchReader;
use dggs_stream_core::raster::mosaic::resolve_raster_sources;

let paths = resolve_raster_sources("dem.tif")?;
let reader = ContinuousBatchReader::open(&paths, &MultiResolutionConfig::new(vec![8]), None, 2048, None)?;
```

**Next steps.** Each engine's page goes further. Some places to start:

- Several bands of one file in a single pass: [DuckDB](docs/engines/duckdb.md#multiple-bands-in-one-pass), [Rust](docs/engines/core.md#multi-band-continuous-scans)
- Percentiles per cell: [core engine guide](docs/engines/core.md#batched-quantile-evaluation)
- Command-line options such as compression, COG overviews and partitioned GeoParquet: [CLI](docs/engines/cli.md)
- Scans without a DataFusion `SessionContext`: [table providers](docs/engines/datafusion.md#table-providers), and which filters are pushed into the scan: [pushdown](docs/engines/datafusion.md#pushdown)

### Partitioned scans (distributed workers)

A very large raster or mosaic can be split across many machines, such as Spark tasks or batch
jobs, and the result is the same as scanning it in one go. It takes three steps:

1. **Plan**: split the file into parts, using only its metadata.
2. **Scan**: each worker scans one part.
3. **Merge**: most cells are finished by one worker. Cells on the edge between two parts come
   back as pieces, each with a `partial_state` value (null on finished cells), and are merged
   into one row.

```python
import pyarrow as pa, pyarrow.compute as pc, dggs_stream

specs = dggs_stream.plan_partitions("dem.tif", target_chunks=256)          # driver
parts = [pa.table(dggs_stream.RasterArrowStream("dem.tif", 8, partition=s))  # workers
         for s in specs]
cells = pa.concat_tables(parts)
final = cells.filter(pc.is_null(cells["partial_state"])).drop(["partial_state"])      # finished
merged = dggs_stream.merge_partials(cells.filter(pc.is_valid(cells["partial_state"])))  # edge cells
```

In SQL, a `GROUP BY` gathers each cell's pieces and a merge function combines them:

```sql
-- DuckDB (SedonaDB SQL is the same, with the spec as a string argument)
SELECT spec FROM h3_raster_plan_partitions('dem.tif', target_chunks := 256);
SELECT * FROM raster_to_cells('dem.tif', resolution := 8, partition := '<spec>');
SELECT h3_index, resolution, h3_merge_partials(partial_state) AS cell
FROM partial_rows GROUP BY h3_index, resolution;   -- cell.mean, cell.count, ...
```

From a shell, `dggs-stream-cli plan`, `ipc --partition` and `merge` do the same steps, run in
parallel with `xargs -P` or batch jobs ([CLI guide](docs/engines/cli.md#partitioned-scans)).

A few scan types need matching options when merging: true ground-area scans
(`ground_area=True`), rounded results (`decimals`) and weighted overlay. Each engine's guide
covers these: [Python](docs/engines/python-polars.md#partitioned-scans-spark-and-other-distributed-engines),
[Spark & Apache Sedona](docs/engines/spark.md) (including
[weighted overlay](docs/engines/spark.md#partitioned-weighted-overlay)),
[DuckDB](docs/engines/duckdb.md#partitioned-scans),
[DataFusion / SedonaDB](docs/engines/datafusion.md#partitioned-scans) and
[Rust](docs/engines/core.md#partitioned-scans).

---

## Beyond Rasters

A raster rarely answers a question on its own. It has to meet other data: where ships or people go, which roads cross an area, which neighborhood a pixel falls in. Matching those against pixels usually takes a spatial join, shape by shape, in the raster's projection. Turned into the same cells, every layer becomes a table keyed by cell ID: combining them is an ordinary join, and each layer is indexed once and reused.

- **Points** such as GPS fixes or ship positions, from files or live feeds, are counted or averaged per cell: how many ships pass through each hexagon, next to its average water depth from a seafloor depth raster. Counts per cell also hide individual positions, and cells with too few points can be merged into larger ones before the data is shared ([Points, Tracks and Live Feeds](#points-tracks-and-live-feeds)).
- **Lines and polygons** such as roads, rivers and census tracts are split across the cells they cross, weighted by how much of each lies inside: meters of road per cell, or a tract's population split across its hexagons by area ([Lines and Polygons](#lines-and-polygons)).

Climate cubes in Zarr ([`zarr_climate_cube.py`](examples/streaming/zarr_climate_cube.py)), lidar point clouds ([canopy height per cell](docs/worked-examples.md#6-canopy-height-and-forest-structure-from-airborne-lidar--python-and-cli-on-h3)) and satellite swaths ([worked example 7](docs/worked-examples.md#7-sentinel-5p-no2-composites-and-modis-bow-tie-overlap--python-and-cli-on-h3)) work too ([Future Directions](#future-directions)).

### Points, Tracks and Live Feeds

Points land on the same cells, with the same columns, as raster results. Python has every tool
below; DuckDB and the command line count and average ([next part](#in-duckdb-and-the-command-line)).

```python
import dggs_stream as ds

hazard = ds.raster_to_cells("whp.tif", 9, kind="categorical", transfer="overlay")

# Pings per cell; fixes less accurate than 500 m are dropped, the rest spread over nearby cells
footfall = ds.points_to_cells("pings.parquet", [7, 9], accuracy="acc", max_accuracy=500)

tagged = ds.enrich_points(pings, hazard)                          # each ping with its cell's hazard
visits = ds.track_cells(ais, 8, time="ts", track="mmsi")          # cells crossed between fixes
stays  = ds.stay_points(ais, 500, 1800, time="ts", track="mmsi")  # stops of 30 min within 500 m
```

| Function | What it does |
| :--- | :--- |
| `points_to_cells` | Counts and averages points per cell, with weights, classes, GPS accuracy and time windows, within a memory budget |
| `point_shares` | Each point's cells and shares, for streaming tools that keep their own windows |
| `sort_points` | Sorts a large point file north to south, so scans can finish cells as they read |
| `enrich_points` | Adds each point's cell statistics from a raster, such as the hazard where a ping is |
| `track_cells` | Fills in the route between sparse fixes, with the time spent in each cell |
| `stay_points` | Finds where something stopped, such as a ship in port, even in a live feed |
| `rollup_k_anonymous` | Merges cells with too few points into larger ones before the data is shared |

[Stream Processors](docs/stream-processors.md) runs these in Flink, Spark Structured Streaming
and Kafka consumers, with worked examples on
[wildfire alerts](docs/stream-processors.md#worked-example-wildfire-hazard-alerts) and
[port calls](docs/stream-processors.md#worked-example-port-calls-and-shipping-lanes). Every
option is in the [Polars API reference](docs/polars-api-reference.md#points_to_cells).

#### In DuckDB and the command line

In SQL, `point_shares` gives each point's cells and `point_stats` averages a value per cell
([SQL reference](docs/sql-api-reference.md#points-point_shares-and-the-point-aggregates)). The
command line reads Parquet, NDJSON or a live feed on standard input, and writes each time window
as it closes ([CLI guide](docs/engines/cli.md#points)).

```sql
-- Average speed per cell, every 5 minutes (point_class_stats for classes)
SELECT s.cell AS h3_index, time_bucket(INTERVAL 5 MINUTE, ts) AS window_start,
       point_stats(speed, s.fraction) AS st
FROM pings, UNNEST(point_shares(lon, lat, 9, accuracy_m)) AS u(s)
GROUP BY ALL;
```

```sh
# The same from a live feed: one result per cell for every 5-minute window
tail -f pings.ndjson | dggs-stream-cli points - -r 9 --value speed --time ts --window 300
```

### Lines and Polygons

Lines, such as roads, rivers and pipelines, and polygons, such as census tracts, parcels and flood
outlines, can be moved onto cells too. Each shape is split over the cells it touches, and the
results have the same columns as point results.

- **Polygons are split by area.** If a tract with 1,000 people lies 30% in one cell and 70% in
  another, the cells get 300 and 700.
- **Lines are split by length.** If 40% of a road's length runs through a cell, that cell gets
  40% of the road's value, such as its traffic count. Lengths are measured along the Earth's
  surface.
- **Totals stay correct.** Every shape's shares add up to exactly 1, so nothing is lost or
  counted twice.
- **Other ways to weight.** Weighting by area in m² or length in meters instead gives averages,
  such as the area-weighted price per m², or how much of each cell every land use covers. In
  Python, a raster can also guide the split, so a tract's people go only to its built-up cells.

```sh
# Census tract population onto resolution-8 hexagons
dggs-stream-cli geometries tracts.parquet -r 8 --value population -o cells.jsonl
# Meters of road in each cell (the count column)
dggs-stream-cli geometries roads.parquet -r 9 --weight-by length -o road_cells.jsonl
```

The command line reads shapes from Parquet or GeoParquet ([CLI guide](docs/engines/cli.md#lines-and-polygons)),
Python has [`geometries_to_cells`](docs/polars-api-reference.md#geometries_to_cells), and Rust
has `GeometryAggregator`, `geometries::polygon_shares` and `geometries::line_shares`.

---

## Core Engineering Architecture

Every engine runs the same core, and seven design choices keep it fast and its memory small.
[Engineering](docs/engineering.md) explains each one in full.

| # | Idea | What it does |
| :---: | :--- | :--- |
| 1 | **Finish cells as the scan passes them** (scan-line horizon eviction) | The file is read from north to south. Once no unread part can reach a cell, the cell is sent on and its memory freed; past the budget, open cells spill to disk |
| 2 | **Add up runs of equal cells** (in-register accumulation) | Every pixel is looked up exactly, but neighboring pixels in the same cell are added up in CPU registers and written to the cell table once, cutting about 98% of table updates |
| 3 | **Skip what is outside the area** (bounding-box pruning) | Parts of the file outside a requested bounding box are never read or decompressed, for projections with certified bounds ([which ones](docs/crs-and-projection.md#bounding-boxes-and-pruning)) |
| 4 | **Use every core** (work-stealing parallelism) | Chunks are spread over all CPU cores in every engine and merged back in order ([measurements](docs/worker-scaling.md)); DuckDB also sends rows from every thread |
| 5 | **Read ahead within a budget** (bounded prefetch and decode) | Local files are memory-mapped, and chunks are decompressed in parallel ahead of the scan into recycled buffers, within `decode_budget_bytes` |
| 6 | **Fewer cloud requests** (coalesced range reads) | Neighboring tiles of a cloud file are fetched in one HTTP request, ahead of the decoders |
| 7 | **Exact projections, fast** (CRS fast paths) | Every pixel is converted at its true position; common projections (none, Web Mercator, Albers) use exact formulas that skip PROJ and give the bounds that ideas 1 and 3 rely on |

The same ideas now cover points, lines and polygons. Every input is read through one
`ChunkSource` interface, which hands out chunks along with a bound on everything still unread:
a latitude for raster tiles, sorted point files and GeoParquet shapes, or an event time for live
feeds. That bound is what tells the core a cell is finished.

> 📖 **Each idea in depth:** [docs/engineering.md](docs/engineering.md)  
> 🗺️ **Where each lives in the code:** [docs/module-architecture.md](docs/module-architecture.md)

---

## Architecture Diagram

How data flows from the inputs, through the core, to each engine:

```mermaid
flowchart TD
    subgraph INPUTS ["Inputs"]
        RASTER[("Rasters: GeoTIFF / COG<br/>local file, HTTP(S) or S3")]
        POINTS[("Points: Parquet, NDJSON<br/>or a live feed")]
        SHAPES[("Lines and polygons<br/>GeoParquet / WKB")]
    end

    subgraph READ ["Raster reading"]
        PREFETCH["Memory-mapped files and coalesced cloud reads,<br/>decoded in parallel ahead of the scan<br/>(recycled buffers, decode_budget_bytes)"]
    end

    subgraph SOURCES ["ChunkSource: chunks plus a bound on what is still unread"]
        RC["RasterChunks<br/>assign_centers"]
        TB["TransferBlocks<br/>interpolate / overlay"]
        PB["PointBatches<br/>sorted north to south"]
        ET["EventTimeBatches<br/>live feed, watermark"]
        BB["BoundedBatches<br/>GeoParquet bbox order"]
    end

    RASTER --> PREFETCH
    PREFETCH --> RC
    PREFETCH --> TB
    POINTS --> PB
    POINTS --> ET
    SHAPES --> BB

    subgraph CORE ["dggs-stream-core"]
        KERNEL["Pixel kernel: exact CRS transform,<br/>cell lookup on H3 / A5 / S2 / HEALPix,<br/>runs of equal cells added in registers"]
        TRANSFER["TransferStream: interpolation or<br/>area-weighted pixel overlap,<br/>cells open across block edges"]
        SHARES["Shares: each point, line or polygon<br/>split over its cells"]
        STORE["Open cells in hash maps,<br/>within the aggregation budget"]
        SPILL[("Spill runs on disk,<br/>merged at the end")]
        HORIZON{"Has the unread bound<br/>passed the cell?"}
        RC --> KERNEL --> STORE
        PB --> SHARES
        ET --> SHARES
        BB --> SHARES
        SHARES --> STORE
        STORE <-->|"over budget"| SPILL
        STORE --> HORIZON
        TB --> TRANSFER --> HORIZON
        HORIZON -- "not yet" --> KEEP["Stays open"]
    end

    subgraph OUTPUT ["Outputs"]
        DONE["Finished cells"]
        BATCH["Rows and batches: DuckDB DataChunk, Arrow RecordBatch,<br/>PostgreSQL rows, NDJSON, Arrow IPC"]
        FILES["Files: GeoParquet 1.1, PMTiles v3"]
        DONE --> BATCH
        DONE --> FILES
    end
    HORIZON -- "yes" --> DONE

    ENGINES["Engines: DuckDB · Python, Polars and Spark ·<br/>DataFusion and SedonaDB · PostgreSQL · command line"]
    BATCH --> ENGINES
```

> 🗺️ **Looking for a specific file?** [Source Module Architecture](docs/module-architecture.md)
> describes every file in the workspace.

---

## Core Dependencies & Architectural Contributions

Version requirements live in [Cargo.toml](Cargo.toml); resolved versions live in [Cargo.lock](Cargo.lock).

| Dependency | Purpose | Contribution |
| :--- | :--- | :--- |
| [`h3o`](https://crates.io/crates/h3o) | Pure-Rust H3 Engine | 100% Rust H3 DGGS — no C/C++ FFI overhead |
| [`memmap2`](https://crates.io/crates/memmap2) | Virtual Memory I/O | Zero-copy GeoTIFF mapping with sequential readahead |
| [`crossbeam-deque`](https://crates.io/crates/crossbeam-deque) | Lock-Free Buffer Pool | Concurrent work-stealing buffer recycling |
| [`libdeflater`](https://crates.io/crates/libdeflater) | SIMD Deflate | Hardware-accelerated decompression (AVX-512, NEON) |
| [`weezl`](https://crates.io/crates/weezl) | LZW Decoder | Fast streaming LZW for legacy GeoTIFFs |
| [`parquet`](https://crates.io/crates/parquet) | GeoParquet Engine | Streaming row-group writer with OGC GeoParquet 1.1 |
| [`tiff`](https://crates.io/crates/tiff) | GeoTIFF Decoder | Baseline TIFF, tiled TIFF, and BigTIFF support |
| [`proj4rs`](https://crates.io/crates/proj4rs) | Geodetic Reprojection | Pure-Rust PROJ.4 (UTM, Lambert, Albers → WGS84) |
| [`rustc-hash`](https://crates.io/crates/rustc-hash) | Fast Hasher | Maintained Fx hashing for numeric H3 cell keys (not a cryptographic hasher) |
| [`rayon`](https://crates.io/crates/rayon) | Work-Stealing Parallelism | Lock-free data parallelism across CPU cores |
| [`flate2`](https://crates.io/crates/flate2) | Tile Compression | Gzip for MVT payloads and PMTiles directories |
| [`thiserror`](https://crates.io/crates/thiserror) & [`serde`](https://crates.io/crates/serde) | Error & Serialization | Typed error propagation and JSON formatting |

---

## Troubleshooting & Common Pitfalls

Decoded TIFF chunks with invalid dimensions, overflowed layouts, or truncated source/destination
buffers return an error before sample unpacking rather than indexing unchecked layouts.

These apply to every engine. Engine-specific issues (DuckDB unsigned extensions, the
Python native library path, PostgreSQL privileges and version mismatches) are in each
deep dive's troubleshooting section: [DuckDB](docs/engines/duckdb.md#troubleshooting),
[Python](docs/engines/python-polars.md#troubleshooting),
[PostgreSQL](docs/engines/postgresql.md#troubleshooting).

### Missing or Non-Standard CRS

If a GeoTIFF lacks embedded projection tags, dggs_stream halts with:
```
CRS transformation error: No CRS detected in raster metadata. A CRS must be specified explicitly.
```

This prevents silent spatial corruption — meter-based coordinates treated as degrees would place hexagons in the wrong location. Specify the CRS explicitly:

| Engine | Override |
| :--- | :--- |
| DuckDB | `raster_to_cells('grid.tif', resolution := 8, crs := 'EPSG:32610')` |
| Python | `dggs_stream.scan_raster("grid.tif", 8, crs="EPSG:32610")` |
| PostgreSQL | `h3_raster_continuous_aggregate('/data/grid.tif', 8, source_crs => 'EPSG:32610')` |
| CLI | `dggs-stream-cli jsonl grid.tif -r 8 --crs EPSG:32610` |
| DataFusion | `ContinuousRasterTableProvider::try_new("grid.tif", vec![8])?.with_crs("EPSG:32610")` |

Valid pixels whose transform fails or lands outside the valid latitude/longitude range are dropped rather than aborting the stream; they are counted by `transform_failures()` (core streamers and batch readers) and reported by the engines: a `transform_failures` column in DuckDB's export summaries, a PostgreSQL `WARNING`, a Python `RuntimeWarning` from the exporters and `scan_raster`, and a CLI warning on stderr. DuckDB (`strict_transforms := true`), Python (`strict_transforms=True`) and DataFusion (`with_strict_transforms(true)`) can fail the query instead. See [transform-failure diagnostics](docs/engines/core.md#transform-failure-diagnostics).

For supported projection families, see [Supported CRS](docs/crs-and-projection.md). Helmert datum shifts (`+towgs84`, and built-in national grids such as `EPSG:27700` and `EPSG:28992`) are applied; grid-based shifts such as NAD27 need a local NTv2 file named with `+nadgrids=<file>` in a CRS override, and are rejected without one (see [Datum Shifts](docs/crs-and-projection.md#datum-shifts) and [Grid shifts](docs/crs-and-projection.md#grid-shifts)). To convert your dataset into zero-trig native WGS84 for maximum throughput, see [Optimal Raster Format & Ingestion Speed](docs/optimal-raster-format.md).

### Scaled Values (GDAL Scale/Offset) and Alpha

Bands that carry GDAL `SCALE`/`OFFSET` metadata (packed reflectance, temperatures) are
aggregated as physical values, `stored * scale + offset`, including quantiles and spectral
indices. NoData is matched on the stored value, categorical classes are never scaled, and
pixels whose TIFF alpha sample is `0` are excluded. Invalid scale/offset metadata (including
a zero or non-finite scale) is rejected when the file is opened, even in raw-value mode.
To aggregate stored values from files with valid metadata instead:

| Engine | Opt-out |
| :--- | :--- |
| DuckDB | `raster_to_cells('lst.tif', resolution := 8, scale_offset := false)` |
| Python | `dggs_stream.scan_raster("lst.tif", 8, scale_offset=False)` |
| CLI | `dggs-stream-cli jsonl lst.tif -r 8 --raw-values` |
| DataFusion | `ContinuousRasterTableProvider::try_new("lst.tif", vec![8])?.with_scale_offset(false)` |

PostgreSQL always calibrates. See [Band calibration and validity](docs/sql-api-reference.md#band-calibration-and-validity).

### Antimeridian Crossing

For datasets spanning ±180° longitude, dggs_stream automatically wraps coordinates. For ROI bounding box filters across the antimeridian, split into two queries (e.g., `[170.0, 180.0]` and `[-180.0, -170.0]`).

### BigTIFF & Codec Compatibility

For JPEG-compressed GeoTIFFs with three interleaved 8-bit YCbCr samples and standard full-range color parameters, bands 1, 2 and 3 are red, green and blue. Selecting bands `3,1` returns blue and red. The reader supports shared JPEG tables for local and HTTP scans.

Natively decodes TIFF 6.0 and BigTIFF (>4 GB) with: Raw, Deflate (Zlib), LZW, ZSTD, PackBits compression and `Float32/64`, `UInt8/16/32`, `Int8/16/32` pixel types. For unsupported codecs (JPEG2000, WebP, LERC), convert first:

```bash
gdal_translate -co COMPRESS=DEFLATE input.tif output.tif
```

For maximum ingestion throughput (up to 6× faster) and optimal L2 cache residency, see the recommended GDAL conversion recipes in the [Optimal Raster Format Deep Dive](docs/optimal-raster-format.md).

### Container Memory Mapping

dggs_stream uses `memmap2` for virtual memory mapping. Ensure container runtimes allow `mmap` system calls.

---

## Building & Testing Locally

### Prerequisites
- [Rust](https://rustup.rs/) (Edition 2021+, stable toolchain)
- Optional, for the engine tests that use them: [DuckDB CLI](https://duckdb.org/) 1.2.0+ on `PATH`, `python3` (with Polars/PyArrow for the Python tests), Docker (real PostgreSQL servers)

### Build
```bash
cargo build --release
```
Outputs: `target/release/libdggs_stream.dylib` (macOS) / `.so` (Linux) / `.dll` (Windows) — the DuckDB extension — and the `dggs-stream` CLI (`dggs-stream-cli` when built from its own crate).

To build the packaged `build/release/dggs_stream.duckdb_extension` the way the DuckDB community-extensions CI does, run `git submodule update --init && make configure && make release` ([Community Extension Build](docs/engines/duckdb.md#community-extension-build)).

To package, sign and verify the extension yourself, use the `package_extension` binary:

```bash
# Append the 534-byte DuckDB metadata footer (unsigned; load with allow_unsigned_extensions)
cargo run --release --bin package_extension -- \
    -i target/release/libdggs_stream.so -o target/release/dggs_stream.duckdb_extension

# Sign with an RSA-2048 key (-k, or DUCKDB_EXTENSION_SIGNING_KEY), write DuckDB 2.0's
# .well-known/duckdb-extension-repo.json (-m) for CREATE EXTENSION REPOSITORY, and verify
cargo run --release --bin package_extension -- \
    -i target/release/libdggs_stream.so -o target/release/dggs_stream.duckdb_extension \
    -k signing_key.pem -m dist/.well-known/duckdb-extension-repo.json \
    --verify target/release/dggs_stream.duckdb_extension
```

`--help` lists every flag (`--gzip`, `--public-key`, `--platform`, `--print-platform`, …); the DuckDB deep dive covers the [signing scheme](docs/engines/duckdb.md#build-package-load) and the [trusted-repository workflow](docs/engines/duckdb.md#option-b-install-via-custom-repository).

Other workspace members build individually:

```bash
cargo build --release -p dggs-stream-cli                         # dggs-stream-cli executable
cargo build --release -p dggs-stream-python                      # libdggs_stream_python (Python ctypes library)
cargo build --release -p dggs-stream-pg --features pg-extension  # PostgreSQL module (needs pg_config or DGGS_STREAM_PG_MAJOR)
```

| Crate | Path |
| :--- | :--- |
| `dggs-stream-core` | [`crates/dggs-stream-core`](crates/dggs-stream-core) |
| `dggs-stream-duckdb` | [`crates/dggs-stream-duckdb`](crates/dggs-stream-duckdb) |
| `dggs-stream-sedona` | [`crates/dggs-stream-sedona`](crates/dggs-stream-sedona) (standalone workspace; Python bindings in `python/`) |
| `dggs-stream-python` | [`crates/dggs-stream-python`](crates/dggs-stream-python) |
| `dggs-stream-pg` | [`crates/dggs-stream-pg`](crates/dggs-stream-pg) |
| `dggs-stream-cli` | [`crates/dggs-stream-cli`](crates/dggs-stream-cli) |

### Test

See [Test Coverage](docs/testing.md) for what each suite checks and which tests are gated.

```bash
cargo test --release --workspace

# Cross-engine parity (core, CLI, DataFusion, Python, PostgreSQL in-process, DuckDB if on PATH)
cargo test -p dggs_stream --test it multi_engine_e2e

# Real PostgreSQL servers in Docker (DGGS_STREAM_PG_VERSIONS=14,16,18 to pick majors)
cargo test -p dggs_stream --test it pg_extension_e2e -- --ignored --nocapture

# Python package against the locally built library
cargo build -p dggs-stream-python --lib && python -m pytest crates/dggs-stream-python/tests/pytest

# Or in Docker
docker run --rm -v "$(pwd)":/build -w /build rust:bookworm cargo test --release --workspace
```

### Profilers & Examples
```bash
cargo run --release --example benchmark_scaling
cargo run --release -p dggs-stream-core --example worker_scaling -- --quick  # kernel vs. serial-merge time per worker count
cargo run --release --example raster_to_pmtiles -- --input data/sample_sf.tif --output data/sample_sf.pmtiles
cargo run --release --example benchmark_grids -- --h3-res 8,10 --runs 3  # time and peak RSS per grid (Hawaii rasters in data/)
```

---

## 📖 Deep Dives

Topic guides that apply to every engine. Engine-specific documentation is listed under
[Engines](#engines).

| Document | What It Covers |
| :--- | :--- |
| [Grids](docs/grids.md) | H3, A5, S2 and HEALPix: resolutions, cell ids per engine, `GridSpec`, `auto` resolution, poles, polygon fill |
| [Scan Options](docs/scan-options.md) | Transfer modes (`assign_centers`, `interpolate`, `overlay`), histograms, NoData policy, rounding, runtime profile, and each engine's names for them (DuckDB and Python share theirs) |
| [Engineering Architecture](docs/engineering.md) | Streaming, memory budgets, disk spilling, and throughput |
| [Module Architecture](docs/module-architecture.md) | File-by-file source code map with GitHub links |
| [Architecture Evolution](docs/architecture-evolution.md) | Release-by-release history of the design and the lessons behind it |
| [Future Directions](docs/future-directions.md) | Input sources the streaming design could take on next (climate cubes and swaths) and their status, engine parity, distribution and the suggested order |
| [PMTiles & Multi-Resolution](docs/pmtiles.md) | Multi-resolution pyramids, zoom mapping, zero-server web maps |
| [Optimal Raster Formats](docs/optimal-raster-format.md) | Why tiled WGS84 COGs are 4.5–6× faster, GDAL recipes |
| [Worked Examples](docs/worked-examples.md) | One question per engine and grid: A5 wetland totals, H3 flood exposure, S2 snowpack roll-ups, HEALPix latitude bands, COPC LiDAR canopy height, Sentinel-5P/MODIS satellite swaths |
| [Stream Processors](docs/stream-processors.md) | Points from Kafka or Flink onto cells per event-time window: plain cells, accuracy spread, partial states for quantiles, enrichment from raster cell statistics, track interpolation between sparse pings, stay points, an exactly-once micro-batch consumer |
| [Transfer Modes](docs/transfer-modes.md) | Center assignment, interpolation (cell-center or sub-cell quadrature: nearest, bilinear, bicubic, Lanczos), area-weighted and mass-preserving overlay |
| [Super-Sampling](docs/super-sampling.md) | Sub-pixel (`assign_centers`) and sub-cell (`interpolate`) quadrature presets (`rgss`, `8rooks`, `16point`, …) and where each applies |
| [CRS & Projections](docs/crs-and-projection.md) | Supported projections, detection, 3-tier transform hierarchy |
| [Architecture Comparison](docs/architecture-comparison.md) | Benchmarks vs Python/PostGIS/GDAL, environment trade-offs |
| [Test Coverage](docs/testing.md) | Every test suite grouped by category (geodetic, threading, eviction, codecs, engines…), gated tests, CI coverage |

---

## Future Directions

dggs_stream started with rasters, but the idea behind it is broader. It reads data in a planned order, so it knows when a cell has seen all of its data. It can then write that cell out and free its memory, which is how it handles files far larger than memory. Any data source that can say up front roughly where each piece of it lies can work the same way. These are the directions the project could grow in.

**Already working beyond rasters:**
* **Points**, such as GPS fixes or phone pings, from files or live feeds, grouped into time windows (Python, the CLI, DuckDB and Spark).
* **Lines and polygons**, such as roads or census tracts, split across the cells they cross (Python and the CLI). A tract's population can be spread by area, or only onto the built-up cells a land cover raster finds.
* **LiDAR point clouds** from COPC, LAZ and LAS files, including [canopy height per cell](docs/worked-examples.md#6-canopy-height-and-forest-structure-from-airborne-lidar--python-and-cli-on-h3) in Python and the CLI.
* **Satellite swaths**, such as Sentinel-5P or MODIS, images taken along a satellite's path instead of on a regular map grid, with pixel footprints, quality masks and daily composites (Python and the CLI).
* **Weather and climate data** in Zarr v2/v3 or Kerchunk references: grids that change over time, folded over time or kept per step (Python and the CLI). NetCDF and GRIB files are not read directly yet.

**Making what exists easier to use:**
* The same features in every engine. Some work today only in Python or only in DuckDB.
* Installing without building from source: Python wheels on PyPI, and the DuckDB extension in DuckDB's community repository.
* Turning cell tables back into rasters, and live web maps that update as new data arrives.

[Future Directions](docs/future-directions.md) has the full plan: how far each idea has come, what it would reuse, what it still needs, and a suggested order.

---

## License

This project is licensed under the [MIT License](LICENSE).
