# dggs_stream: High-Performance Raster Aggregation onto Discrete Global Grids

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Rust: 2021](https://img.shields.io/badge/Rust-2021_Edition-orange.svg)](https://www.rust-lang.org)
[![DuckDB Extension](https://img.shields.io/badge/DuckDB-Loadable_Extension-blue.svg)](docs/engines/duckdb.md)
[![Python / Polars](https://img.shields.io/badge/Python-Polars_%7C_Arrow-3776AB.svg)](docs/engines/python-polars.md)
[![PostgreSQL 13–18](https://img.shields.io/badge/PostgreSQL-13–18-336791.svg)](docs/engines/postgresql.md)

A pure-Rust engine that streams multi-gigabyte geospatial raster files (GeoTIFF, Cloud-Optimized GeoTIFFs) in a single pass and aggregates them into the cells of a **Discrete Global Grid System (DGGS)**: [Uber H3](https://h3geo.org/) hexagons, [A5](https://a5geo.org/) pentagons, [Google S2](https://s2geometry.io/) cells or [HEALPix](https://healpix.sourceforge.io/) cells. It also generates cloud-native **PMTiles v3** vector pyramids for instant web visualization. Aggregation runs in a [bounded memory budget](docs/engineering.md#1-southernmost-scan-line-horizon-eviction) and spills to disk when needed. The same engine ships as a native DuckDB extension, DataFusion-style table providers, a Python/Polars package, a PostgreSQL extension and a command-line tool (see [Engines](#engines)). Point events land on the same cells: Python's `points_to_cells`, `enrich_points`, `track_cells` and `stay_points` aggregate GPS and AIS pings, tag them with raster cell statistics, and follow tracks between sparse fixes, in batch or inside a stream processor (see [Points, Tracks and Live Feeds](#points-tracks-and-live-feeds)).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/global-grid-comparison-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="assets/global-grid-comparison.svg">
  <img alt="Global cell boundaries on four Equal Earth maps: H3 hexagons and pentagons, A5 pentagons, S2 quadrilaterals, and HEALPix curved-edge quadrilaterals." src="assets/global-grid-comparison.svg">
</picture>

Each panel shows every cell at the indicated level. Cell counts give a common reference because each grid defines its own resolution scale. [Compare grid properties](docs/grids.md).

Supports **continuous** surfaces (elevation, temperature, NDVI, precipitation) and **categorical** classifications (land cover, zoning, soil types) with dedicated streaming engines. One `kind` option picks between them (`'continuous'`, `'categorical'`, or `'auto'` to read it from the raster header), and DuckDB and Python share one entry point for every grid and kind: `raster_to_cells` ([SQL](docs/sql-api-reference.md#any-grid-either-kind-raster_to_cellsfile_path-), [Python](docs/polars-api-reference.md#read_raster)).

**How pixels become cells** is a per-scan choice, the same on every grid and in every engine but PostgreSQL ([Transfer Modes](docs/transfer-modes.md)):

| `transfer` | Each cell gets | Best when |
| :--- | :--- | :--- |
| `auto` (default) | `interpolate` for continuous rasters with cells finer than pixels, `overlay` from 1:1 up (or `assign_centers` where required) | General use; pair with `resolutions="auto"` for pixel-sized cells |
| `assign_centers` | The pixels whose centres it holds | Speed in the ~1:1–16:1 px/cell band or horizon-only options (`formula`, count histograms) |
| `interpolate` | The value interpolated at its centre | Cells finer than the pixels |
| `overlay` | Every pixel it overlaps, weighted by the part inside it, with modes that [conserve totals](docs/transfer-modes.md#mass-preserving-mass_preserve), [weight by true ground area](docs/transfer-modes.md#ground-area-overlay-ground_area) on lon/lat rasters, or [measure class areas](docs/transfer-modes.md#categorical-overlay-class-areas) | Cells ≥ pixel size (`≥ 20` px/cell is also the fastest mode across all grids), or when edges, totals, or km² must be exact |

The modes differ in which side does the looking:

- **From the pixels.** `assign_centers` drops each pixel's centre into one cell. Sub-pixel [`sampling`](docs/super-sampling.md) (`rgss`, `5point`, ...) refines it by dropping several weighted points per pixel, so a pixel on an edge is split roughly by area and cell edges are anti-aliased.
- **From the cells.** `interpolate` asks the raster for its value at each cell's centre, or at sub-cell `sampling` points spread across the cell, so every cell gets one, however small.
- **Exactly, both ways.** `overlay` intersects each cell with each pixel, which is what sampling approximates. Prefer it whenever edges or totals matter. Sub-pixel sampling stays useful where only the default kernel runs: spectral formulas and partitioned scans other than single-band continuous overlay. Sub-cell sampling gives interpolated cells a spread and class shares, and with `bicubic` comes closest when pixels are point samples of a smooth field ([comparison](docs/transfer-modes.md#sub-cell-sampling-and-the-two-references)).

`sampling` works with `assign_centers` (points inside each pixel) and `interpolate` (points inside each cell); `overlay` refuses it, since it already integrates each pixel's exact share. `transfer = "sample"` is rejected with a pointer to both.

![The same pixels and hexagonal cell under assign_centers, interpolate and overlay: centre assignment counts edge pixels whole or not at all, interpolation serves cells smaller than a pixel, and overlay weights each pixel by the share of it inside the cell.](assets/transfer_modes_overview.svg)

CRS projection tolerances do not imply the same absolute WGS84 datum accuracy; NAD83 and ETRS89 paths include documented approximations. See [accuracy and weighting contracts](docs/testing.md#accuracy-and-weighting-contracts) for interpretation and regression coverage.

| Output | Use Case | Available In |
| :--- | :--- | :--- |
| **Cell table / Arrow stream** | SQL analytics, JOINs, DataFrames | DuckDB, Python/Polars, PostgreSQL, DataFusion, CLI (NDJSON / `DGGSIPC1`) |
| **PMTiles v3** | Web maps — zero servers, one file | DuckDB, Python, CLI |
| **GeoParquet 1.1** | GIS interchange (QGIS, GeoPandas, BigQuery) | DuckDB, Python, CLI |

---

A5 uses the 1.0 cell-ID system. Existing A5 0.x data needs re-indexing or explicit ID migration before use. See [A5 index version](docs/grids.md#a5-index-version).

## 📖 Table of Contents

- [Motivation & Project Goals](#motivation--project-goals)
  - [Choosing a grid](#choosing-a-grid)
- [How It Works](#how-it-works)
- [Engines](#engines)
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

A **Discrete Global Grid System** divides the whole Earth into cells at a series of resolutions, from continent-sized down to centimetres, and gives every cell a compact integer id. Raster pixels and vector features can both be expressed as cells, so the grid becomes a shared key between them.

Aggregating rasters into DGGS cells solves four fundamental challenges of working with raw imagery:
* **Normalizes Disparate Resolutions & Projections**: Rasters arrive with differing pixel sizes (10m Sentinel, 30m Landsat, 1km climate grids) and incompatible local projections. A global grid maps them all onto one standard set of cells without manual resampling.
* **Drastic 50×–100× Data Reduction**: A cell of about 0.7 km² (H3 resolution 8, for example) aggregates roughly 800 thirty-meter pixels into a single summary row, shrinking a multi-gigabyte raster by orders of magnitude on disk.
* **Preserves Rich Surface Distributions**: Rather than losing nuance to a simple average, the engine captures the full distribution per cell—including mean, variance/ruggedness, and min/max for continuous terrain, plus class purity and Shannon entropy (landscape fragmentation) for categorical maps.
* **Unlocks Relational Joins**: Every cell is addressed by a 64-bit integer (`UBIGINT` / `UInt64` / hex string). Once pixels become cells, rigid 2D raster matrices become standard relational tables joinable directly with tabular business data: `JOIN ON r.h3_index = v.h3_index` (or `a5_index`, `s2_index`, `healpix_index`).

![Three-panel real-data output over Kauai, Hawaii from CFL_HI_wgs84_cog.tif (30 m wildfire flame length in feet). Left: 1.86 million raw 30 m float32 pixels. Middle: 292 exact H3 resolution-7 hexagons from dggs-stream-cli jsonl -r 7 --transfer overlay coloured by area-weighted mean (~6,371 pixels per cell). Right: the same 292 hexagons coloured by intra-cell stddev, highlighting steep ridge and valley variability preserved alongside min, max, and optional quantiles.](assets/real_raster_to_dggs.svg)

### Choosing a grid

Every engine supports all four grids, so the choice depends on the question, not the engine. Changing grids changes one argument (`raster_to_cells(..., grid := 's2')` in DuckDB, `grid="s2"` in Python, `.option("grid", "s2")` in Spark, `--grid s2` on the CLI) and the name of the cell column.

| | H3 | A5 | S2 | HEALPix |
| :--- | :--- | :--- | :--- | :--- |
| **Cell shape** | Hexagon (plus 12 pentagons per resolution) | Pentagon | Quadrilateral on a cube face | Quadrilateral ("diamond") |
| **Resolutions** | 0–15 | 0–30 | 0–30 | 0–29 |
| **Equal area** | No: cell area varies by about 2× across the globe | Yes, exactly | No: about 2.1× | Yes, exactly |
| **Children tile the parent** | Approximately (7 children) | No: the parent overlaps its children but doesn't cover them exactly | Exactly (4 children) | Exactly (4 children) |
| **Neighbours** | 6, all the same distance away | 5 sharing an edge | 4 sharing an edge, 4 sharing a corner | 4 sharing an edge, 4 sharing a corner |
| **Best known for** | Wide tool support, neighbourhood and movement analysis | Unbiased area totals | Region coverings, exact roll-ups, Hilbert-curve ordering | Latitude rings, global science (astronomy, climate) |

The same Kauai elevation on each grid, extruded in 3D:

![The last frame of the comparison: west Kauai extruded in 3D at zoom 11.1 on H3 (hexagons, resolution 7), A5 (pentagons, resolution 11), S2 (quadrilaterals, level 11) and HEALPix (diamonds, depth 11).](assets/viewer_grid_compare_still.webp)

*One raster, one camera, four pyramids: H3 resolutions 6–10 and A5, S2 and HEALPix resolutions 11–16, built with `dggs-stream-cli pmtiles --grid` and shown in [PMTiles Grid Studio](pmtiles_viewer/README.md). A5, S2 and HEALPix serve resolution n at zoom n, so at a given zoom their cells differ in size from H3's and from each other's by up to about 3×: at zoom 12, 292 H3, 782 A5, 275 S2 and 632 HEALPix cells cover Kauai. See [Grids](docs/grids.md).*

*Elevation: Copernicus DEM GLO-30, © DLR e.V. 2010–2014 and © Airbus Defence and Space GmbH 2014–2018, provided under COPERNICUS by the European Union and ESA; all rights reserved. [How to record it](pmtiles_viewer/README.md#recording-the-previews).*

**Which one should I use?**

- **H3: the default.** Use it when you'll join with data that is already H3-indexed, since Databricks, Snowflake, Apache Sedona and DuckDB's `h3` extension all speak it. Use it too when neighbours matter, such as distance bands, flows or "the cells around this one", because all six neighbours are the same distance away.
- **A5: totals and densities that must be unbiased.** Hectares of forest, people per km², tonnes of carbon. Every cell at a resolution has the same area, so a cell count times one constant is an area and maps of per-cell values aren't skewed by cell size. Rolling A5 cells up to a parent is approximate, as it is with H3.
- **S2: exact hierarchies and region coverings.** Fine cells roll up into coarse ones with no gaps or overlaps, and cell ids follow a Hilbert curve, so a region becomes a few contiguous id ranges. Cell area varies about 2.1×, so it isn't the grid for area totals.
- **HEALPix: global and latitude-dependent analysis.** Cells are equal-area and arranged in rings of constant latitude, which makes zonal (latitude-band) averages exact and suits whole-globe climate and astronomy data. It also nests exactly. Cells are less compact near the poles and toward the corners of its base cells.

**Picking a resolution.** Aim for cells a little larger than the raster's pixels; much smaller cells come back empty. `resolutions := 'auto'` in DuckDB (Python `resolutions="auto"`, CLI `-r auto`) picks the resolution whose cells are closest in area to the pixels; `auto+1` is the closest with cells smaller than a pixel and `auto-1` the closest with cells at least pixel-sized. `auto-finer` and `auto-coarser` name the two sides with an exact match included: the largest cells at most a pixel, or the smallest at least a pixel.

[Worked Examples](docs/worked-examples.md) shows each grid on a question that suits it. For the grids' own documentation, see [H3](https://h3geo.org/docs/), [A5](https://a5geo.org/), [S2](https://s2geometry.io/devguide/s2cell_hierarchy) and [HEALPix](https://healpix.sourceforge.io/).

H3 is the default, not the only choice. The same scans index pixels onto A5 equal-area
pentagons, Google S2 cells and HEALPix equal-area quadrilaterals, in every engine; `auto`
picks the resolution whose cells match the pixel size on whichever grid you choose. See
[Grids](docs/grids.md).

### Raster Meets Table: A Worked Example

A city planning department has two datasets:

1. **A land cover raster** — a 30-meter NLCD GeoTIFF classifying every pixel as forest, grassland, impervious surface, water, etc.
2. **A census demographics table** — 4,200 census tract boundary polygons (GeoJSON / GeoParquet) with total population and median income.

**The question**: *Which low-income, densely populated neighborhoods have the least tree canopy coverage?*

![Three panels of a made-up city. Steps 1–3: a census tract's resolution-8 hexagons, found with covers, join the land-cover hexagons on h3_index, each with its forest share; their mean, 0.28, is the tract's canopy share, under the 0.30 cutoff. Step 4: 30 m pixels under resolution-12 hexagons a third of their size, shaded by forest share from overlay; only 12 of 42 hexagons hold a pixel centre, so centre assignment would drop the rest. Steps 5–7: a home's 100 m buffer filled with the 103 resolution-12 hexagons whose centres lie inside it; the mean of their forest shares, 0.18, is the canopy near that home.](assets/readme_example.svg)

Without a shared spatial index, answering this requires an expensive GIS overlay: reprojecting rasters, clipping polygons, rasterizing geometries, and managing gigabytes of temporary scratch files. With dggs_stream, both datasets meet on the H3 hexagonal grid. In DuckDB:

```sql
-- Reading and polyfilling the tracts uses DuckDB's spatial extension alongside dggs_stream:
-- INSTALL spatial; LOAD spatial;

-- 1. Forest share of every H3 resolution-8 hexagon (about 0.74 km², ~820 NLCD pixels). In the
--    long layout each class in a hexagon is its own row; summing over all of them keeps
--    hexagons with no forest (0).
CREATE TABLE canopy_h3 AS
SELECT h3_index,
       sum(CASE WHEN category IN (41, 42, 43)     -- deciduous, evergreen, mixed forest
                THEN fraction ELSE 0 END) AS forest_share
FROM raster_to_cells(
    'nlcd_landcover_2021.tif', resolution := 8, kind := 'categorical', format := 'long'
)
GROUP BY h3_index;

-- 2. Polyfill vector census tracts into H3 cells & compute population density
-- 'covers' returns every hexagon that overlaps the tract, plus the enclosing hexagon for tracts
-- smaller than one cell, so no tract drops out (border hexagons count for both neighbours).

CREATE TABLE census_tracts_h3 AS
SELECT 
    tract_name,
    median_income,
    round(total_population / (ST_Area_Spheroid(ST_FlipCoordinates(geom)) / 1000000.0), 0) 
        AS pop_density_per_sqkm,
    unnest(h3_polygon_to_cells(ST_AsWKB(geom), 8, 'covers'))
        AS h3_index
FROM ST_Read('census_tracts.geojson');

-- 3. JOIN on the shared H3 index, then average each tract's hexagons. Neighbouring H3 cells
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

DuckDB's advantage is reach: the same SQL runs from the DuckDB CLI or from Python, Node.js and
R, and one session joins the raster with vector files, Parquet and S3 data through DuckDB's
other extensions. It also exposes every engine option, including compaction and memory budgets.
Unlike SedonaDB, `WHERE` filters apply after aggregation, so narrow the scan with parameters
such as `bbox := '...'`.


#### Going further: canopy around each home

A tract-level join answers "which tracts", but a resident feels the trees on their own street.
Overture's building footprints narrow the question to *how much canopy lies within 100 m of each
home*. Each home is buffered by 100 m and the buffer is filled with resolution-12 hexagons
(about 20 m across, a third of an NLCD pixel each): roughly a hundred cells per home. Each home
is then scored on its own neighbourhood, not on its tract's average.

```sql
-- Overture is read straight from S3: INSTALL httpfs; LOAD httpfs; SET s3_region = 'us-west-2';

-- 4. Forest share of every resolution-12 hexagon (about 307 m², a third of an NLCD pixel).
--    transfer := 'overlay' splits each pixel across the hexagons it overlaps, so every
--    hexagon gets the exact share of its area in each class, even with no pixel centre
--    inside it. In the long layout each class in a hexagon is its own row; summing over
--    all of them keeps hexagons with no forest (0).
CREATE TABLE forest_h3 AS
SELECT h3_index,
       sum(CASE WHEN category IN (41, 42, 43)     -- deciduous, evergreen, mixed forest
                THEN fraction ELSE 0 END) AS forest_share
FROM raster_to_cells(
    'nlcd_landcover_2021.tif', resolution := 12, kind := 'categorical', format := 'long',
    transfer := 'overlay',
    bbox := '-90.32,38.53,-90.12,38.77'          -- the city's bounding box
)
GROUP BY h3_index;

-- 5. Homes in the low-income, dense tracts, from Overture's buildings theme
CREATE TABLE homes AS
SELECT b.id, t.tract_name, b.geometry
FROM read_parquet(
    's3://overturemaps-us-west-2/release/<release>/theme=buildings/type=building/*',
    hive_partitioning = true) AS b
JOIN ST_Read('census_tracts.geojson') AS t
  ON ST_Contains(t.geom, ST_Centroid(b.geometry))
WHERE t.tract_name IN (SELECT tract_name FROM census_tracts_h3
                       WHERE median_income < 45000 AND pop_density_per_sqkm > 3000)
  AND b.subtype = 'residential'                   -- many buildings have no subtype yet
  AND b.bbox.xmin > -90.32 AND b.bbox.xmax < -90.12
  AND b.bbox.ymin >  38.53 AND b.bbox.ymax <  38.77;

-- 6. Each home's neighbourhood: buffer 100 m in metres (EPSG:5070), back to lon/lat, then
--    every resolution-12 hexagon whose centre is inside the buffer. 'contains_centroid'
--    (the default) lets edge hexagons fall in or out, so the errors roughly cancel;
--    'covers' would keep every hexagon the buffer touches and overshoot 100 m.
CREATE TABLE home_hexes AS
SELECT id, tract_name,
       unnest(h3_polygon_to_cells(ST_AsWKB(ST_Transform(
           ST_Buffer(ST_Transform(geometry, 'EPSG:4326', 'EPSG:5070', always_xy := true), 100),
           'EPSG:5070', 'EPSG:4326', always_xy := true)), 12, 'contains_centroid')) AS h3_index
FROM homes;

-- 7. Canopy near each home, then per tract. With overlay every hexagon over the raster
--    has a row, so the inner join loses nothing inside the city.
WITH per_home AS (
    SELECT h.id, h.tract_name, avg(f.forest_share) AS canopy_near_home
    FROM home_hexes AS h
    JOIN forest_h3 AS f USING (h3_index)
    GROUP BY h.id, h.tract_name
)
SELECT tract_name,
       count(*)                                           AS homes,
       round(avg(canopy_near_home), 3)                    AS avg_canopy_near_home,
       round(avg((canopy_near_home < 0.10)::INTEGER), 2)  AS share_of_homes_under_10pct
FROM per_home
GROUP BY tract_name
ORDER BY avg_canopy_near_home;
```

The averages in step 7 count every hexagon the same; H3 cells next to each other are almost
exactly the same size, so within 100 m that is effectively area-weighted, and at about 20 m the
error at the edge of the buffer, where a hexagon is wholly in or out, is small. Cells this much
finer than the pixels only work because of the transfer mode: with the default centre
assignment, two of every three resolution-12 hexagons would hold no NLCD pixel centre and drop
out of the join, and the rest would be all-or-nothing. `overlay` gives each one its exact class
areas instead; `transfer := 'auto'` runs overlay for categorical scans too. The NLCD
[Tree Canopy Cover](https://www.mrlc.gov/data) product (percent canopy per pixel) is a more
direct measure than forest classes: aggregate it with `raster_to_cells` (`kind := 'continuous'`,
the default), use `mean` in place of `forest_share`, and `transfer := 'auto'` to interpolate it
smoothly.

### More worked examples

[Worked Examples](docs/worked-examples.md) pairs each engine with the grid and the [transfer mode](docs/transfer-modes.md) that suit a question:

| Question | Engine | Grid | Transfer mode |
| :--- | :--- | :--- | :--- |
| [Wetland loss inside vs. outside protected areas](docs/worked-examples.md#1-wetland-loss-inside-vs-outside-protected-areas--polars-on-a5) | Python & Polars | A5 (equal-area) | Categorical overlay: exact class areas |
| [Flooded area at parcels and roads](docs/worked-examples.md#2-flooded-area-at-parcels-and-roads--duckdb-on-h3) | DuckDB | H3 | `auto` (picks area-weighted overlay) |
| [Snowpack per sub-basin, rolled up to the basin](docs/worked-examples.md#3-snowpack-per-sub-basin-rolled-up-to-the-basin--sedonadb-on-s2) | SedonaDB | S2 (exact nesting) | Weighted overlay |
| [Land temperature by latitude band and by city](docs/worked-examples.md#4-land-temperature-by-latitude-band-and-by-city--cli-on-healpix) | CLI | HEALPix (equal-area rings) | Ground-area overlay with `auto` resolution; `interpolate` (`nearest` vs. `bicubic`) |

> No GDAL. No intermediate files. The raster *becomes* a queryable table source — a SQL table function in DuckDB, a `LazyFrame` in Polars, a table provider in SedonaDB, a file in one command from the CLI — on whichever grid fits the question.

### Why Intermediate Cell Aggregations Change Everything

Materializing both raster and vector datasets into intermediate cell tables (or Parquet files) provides fundamental architectural advantages over traditional GIS workflows:

#### 1. Benefits for Vector Datasets
* **Polyfill Once, Eliminate Geometry Math**: Administrative boundaries (census tracts, voting precincts, parcel lots) often contain thousands of vertices. Evaluating spatial containment (`ST_Contains`, `ST_Intersects`) across millions of records is computationally brutal. Polyfilling vector polygons into grid cells once eliminates all downstream polygonal math.
* **Decoupled Update Cycles**: Demographic tables, property boundaries, and customer records update frequently (daily, monthly, or annually), while foundational rasters (elevation DEMs, land cover) change rarely. Pre-indexing vectors into grid cells lets you incorporate updated vector tables with a 50ms hash join—without re-reading a 50 GB raster.
* **Standardizing Irregular Shapes (MAUP Mitigation)**: Census tracts and zip codes vary radically in area—a rural tract can be 1,000× larger than an urban one, severely distorting statistical comparisons. Polyfilling vectors into uniform cells discretizes irregular boundaries into near-equal spatial units (exactly equal-area on the A5 and HEALPix grids).

#### 2. Benefits for Raster Ingestion
* **Scan Once, Query Everywhere**: Decompressing and processing an 8–50 GB GeoTIFF (billions of pixels) is an intensive operation you only want to do once. Once aggregated into `canopy_h3` or exported to Parquet, downstream analyses query in milliseconds without touching raw raster pixels again.
* **Drastic Storage Reduction**: A multi-gigabyte raster compresses into a compact, columnar cell table that is 50×–100× smaller on disk. You can easily version-control it, store it in your cloud data lake (S3/R2), or query it from DuckDB, Polars, PostgreSQL, Snowflake, or BigQuery.

#### 3. Benefits for Spatial Joining & Visualization
* **$O(1)$ Hash Joins vs $O(N \times M)$ Geometry Math**: Converting both raster pixels and vector polygons to 64-bit integer cell ids replaces expensive topological intersection algorithms with hardware-speed **integer equality hash joins** (`JOIN ON c.h3_index = t.h3_index`).
* **Universal Lingua Franca**: Any number of disparate rasters (elevation, temperature, canopy) and vector layers (demographics, parcels, sensor points) can be joined together in a single multi-way query—eliminating projection mismatches, resolution differences, and resampling errors.
* **Direct PMTiles from Vector Parquet**: Intermediate cell tables stored in Parquet can be transcoded directly into multi-zoom web map pyramids (DuckDB `h3_parquet_to_pmtiles`) without Tippecanoe, GDAL, or GeoJSON scratch files. Zoom bands span the table's resolutions, and `COPY ... (min_zoom, max_zoom)` (Rust: `ExternalFeatureExport::with_zoom_limits`) clips the range.

### From Query to Web Map in One Step

dggs_stream can export results directly to a **PMTiles v3** single-file vector tile archive — a multi-resolution pyramid ready for MapLibre, Kepler.gl, or Felt with zero intermediate files and zero tile servers:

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

```rust
// Rust: tile your own cell features. The grid is explicit (H3, A5, S2 or HEALPix).
use dggs_stream_core::pmtiles::{CellFeature, MvtValue, PmtilesTiler};
use dggs_stream_core::GridKind;

let features = cells.iter().map(|&(cell_id, canopy)| {
    CellFeature::new(cell_id, vec![("canopy", MvtValue::Double(canopy))])
});
let summary = PmtilesTiler::export_features(GridKind::H3, features, "canopy.pmtiles")?;
```

Upload `landcover_canopy.pmtiles` to S3, R2, or GitHub Pages, open it in MapLibre GL JS, and zoom from state level to city block.

<img src="assets/viewer_kauai_dem_zoom.webp" width="640" alt="PMTiles Grid Studio: zooming into an H3 elevation pyramid of Kauai built from the 30 m Copernicus DEM: resolution-6 hexagons covering the island give way to resolution 7 and then resolution 10 over Waimea Canyon, the cells extrude into 3D columns while the camera pulls back and rotates, and hovering one cell shows its mean, sum, min, max, pixel count and standard deviation.">

The repository ships a browser viewer for these archives, [PMTiles Grid Studio](pmtiles_viewer/README.md). Above, it zooms through an H3 pyramid of Kauai elevation from resolution 6 to 10, extrudes the cells in 3D and reads one out on hover; the same raster on [all four grids side by side](#choosing-a-grid) is above. Elevation: Copernicus DEM GLO-30 (© DLR e.V., © Airbus Defence and Space GmbH, provided under COPERNICUS by the EU and ESA).

A web map needs tiles at every zoom level — from hemispheric overview down to street-level detail. dggs_stream builds this entire multi-resolution pyramid in a single pass over the raster, aggregating pixels simultaneously across all requested H3 resolutions. See [PMTiles & Multi-Resolution](docs/pmtiles.md) for the full deep dive.

### Design Principles

| Principle | What It Means |
| :--- | :--- |
| **Pure Rust, Zero C++ Dependencies** | No GDAL, PROJ or Python runtime; each engine ships as one native library or binary |
| **One Core, Many Engines** | DuckDB, DataFusion, Python/Polars, PostgreSQL and the CLI all drive the same streamers and return the same cells |
| **Budgeted aggregation** | Configurable accumulator budget with disk spilling; total RAM also includes decoding and prefetch buffers |
| **Multi-Core Throughput** | Raster chunks aggregated in parallel windows across CPU cores |
| **Native PMTiles v3 Export** | Single-file web maps — zero Tippecanoe, zero tile servers |
| **Native GeoParquet 1.1 Export** | Stack-allocated WKB polygons with PROJJSON metadata |
| **Cloud-Native Streaming** | HTTP/S3 COG range prefetching — no local copies needed |
| **Sub-Pixel Super-Sampling** | RGSS, Hex, Gaussian, 8-Rooks boundary anti-aliasing |
| **Four Grids, One Pipeline** | H3, A5, S2 and HEALPix behind one `GridSpec` table, in every engine ([Grids](docs/grids.md)) |
| **Choice of Pixel Transfer** | Pixel-centre assignment, interpolation at cell centres for fine cells, or area-weighted overlay (curved cell edges traced to a 1/64-pixel tolerance); per-cell histograms, NoData emission, rounding and an opt-in runtime profile ([Scan Options](docs/scan-options.md)) |

Built-in HTTP/S3 reads pin strong ETags per URL and use `If-Match`, failing if the
object changes during a scan. Rust `HttpTransport` clones share each URL's pin:
changing `url` selects an independent validator, and returning to a previous URL
retains its original pin. Servers with weak or missing ETags have no snapshot
guarantee; use immutable/versioned URLs. A server that ignores `Range` sends the
whole file into memory, so such downloads are capped at 1 GiB; raise the cap with
`DGGS_STREAM_MAX_FULL_BODY_BYTES`. See [remote COG streaming](docs/engines/core.md#remote-cog-prefetching).

---

## How It Works

dggs_stream reads a raster like a document scanner: one strip at a time, from north to south.

- **Finished cells leave early.** Once the scan has passed a cell's southern
  edge, no later row can touch it, so its statistics are final and it is sent on and
  freed. Memory holds only the band of cells under the scanner, not the whole raster.
- **Results stream into your tool.** Cells arrive in DuckDB, Polars, PostgreSQL,
  DataFusion or the CLI as they finish, so joins and exports can start before the raster
  is fully read, and a `LIMIT` can stop the scan early.
- **Memory stays within a budget.** If the active cells outgrow the aggregation
  budget (64 MiB by default), partial results spill to temporary files on disk and are
  merged at the end. On a 36-tile block of the 30 m Copernicus DEM, the raster grows 36×
  while the scan's peak heap grows 2.5×, to 156 MiB
  ([how it was measured](docs/engineering.md#measured-memory)).

  <img src="assets/memory_profile.svg" width="720" alt="Peak heap of a resolution-9 H3 scan on single GeoTIFFs of 1, 4, 16 and 36 Copernicus DEM tiles: 62, 122, 149 and 156 MiB, against decompressed raster sizes of 49 to 1780 MiB, and the heap over time for the 36-tile scan levelling off below its 156 MiB peak.">
- **Some inputs wait for the end.** After a spill, and for projections whose chunk bounds
  can't be certified (many PROJ-string projections, Albers chunks near the cone apex), the scanner
  can't prove a cell is finished, so cells are held until the whole file is read.
  See [Bounding boxes and pruning](docs/crs-and-projection.md#bounding-boxes-and-pruning)
  for which projections are certified.
- **One pass, every resolution.** Each pixel is located once and counted at every
  requested resolution, which is how a multi-zoom PMTiles pyramid comes from a
  single read.
- **Fine cells and partial pixels.** For cells finer than the pixels, `transfer=interpolate`
  interpolates a value at each cell's centre; `transfer=overlay` splits each pixel across the
  cells it overlaps, tracing curved cell edges to 1/64 of a pixel, with
  [modes](docs/transfer-modes.md#the-overlay-modes) for conserved totals, true ground area,
  class areas and valid-coverage filtering. `transfer=auto` picks between the two from the
  cell-to-pixel size ratio. Both stream the raster in bands of rows, decode chunks ahead of the
  scan, and clip fine cells in parallel ([details](docs/transfer-modes.md#performance)).
  Overlay accumulates runs of whole pixels as slices; Rust callers can hook that path with
  [`TransferAccumulator::add_band_unit_slice`](docs/engines/core.md#custom-transfer-accumulators).
  See [Scan Options](docs/scan-options.md).

See [Core Engineering Architecture](#core-engineering-architecture) for how each step is
implemented.

---

## Engines

The repository is a Cargo workspace: `dggs-stream-core` does all decoding, reprojection,
aggregation and export, and each engine crate is a thin adapter over it, so every engine
returns the same cells and statistics for the same input.

| Engine | Crate | Get it | Docs |
| :--- | :--- | :--- | :--- |
| **DuckDB** | `dggs-stream-duckdb` | Pre-built `.duckdb_extension` from [Releases](https://github.com/dmuldrew/dggs_stream/releases), Docker, or `cargo build --release` → `libdggs_stream.{so,dylib,dll}` | [DuckDB deep dive](docs/engines/duckdb.md) · [SQL API Reference](docs/sql-api-reference.md) |
| **Python / Polars** | `dggs-stream-python` | `pip install ./crates/dggs-stream-python` (wheels are built in CI; not yet on PyPI) | [Python & Polars](docs/engines/python-polars.md) · [Polars API Reference](docs/polars-api-reference.md) |
| **PostgreSQL 13–18** | `dggs-stream-pg` | `cargo build -p dggs-stream-pg --features pg-extension` | [PostgreSQL](docs/engines/postgresql.md) |
| **Apache DataFusion / SedonaDB** | `dggs-stream-sedona` | Cargo dependency (DataFusion pinned to SedonaDB's version); SedonaDB Python: `maturin build` in `crates/dggs-stream-sedona/python` | [DataFusion & SedonaDB](docs/engines/datafusion.md#using-with-apache-datafusion-and-sedonadb) |
| **Apache Spark / Apache Sedona** | `dggs-stream-python` (on every executor) | The `dggs-stream` wheel (`dggs_stream.spark` data source on Spark 4.0+); or `docker compose up --build sedona` (Apache Sedona 1.9.1, Spark 4.0) | [Spark & Apache Sedona](docs/engines/spark.md) |
| **CLI** | `dggs-stream-cli` | `cargo build --release -p dggs-stream-cli` (also in the Python wheel) | [CLI](docs/engines/cli.md) |
| **Rust library** | `dggs-stream-core` | Cargo dependency | [Core Engine](docs/engines/core.md) |

**Grids.** Every engine indexes pixels onto Uber H3 hexagons (resolutions 0–15, the default), A5
pentagons (0–30), Google S2 cells (levels 0–30, 64-bit cell ids) and HEALPix
cells (nested scheme, depths 0–29, NUNIQ ids `4 * 4^depth + pixel`); see [Choosing a grid](#choosing-a-grid). In DuckDB,
`raster_to_cells(path, grid := 's2', kind := ...)` and the grid-generic scalars
(`lonlat_to_cell`, `cell_to_lat`, `cell_to_parent`, ..., with the grid as an optional last
argument) take the grid as a value, with the same names as the Python helpers; each grid
also has its own functions (`s2_raster_continuous_aggregate`, `healpix_lonlat_to_cell`, ...).
Output columns are named for the grid (`s2_index`, `s2_hex`). The CLI takes
`--grid h3|a5|s2|healpix`, Python and SedonaDB a `grid` option, and PostgreSQL has
`{grid}_raster_*_aggregate` functions. See the [DuckDB registered functions](docs/engines/duckdb.md#registered-functions).

Feature coverage differs per engine. DuckDB and Python take the same scan options under the
same names (sampling, bands, spectral formulas, quantiles, remapping, transfer modes, worker
counts and budgets); a list in core (`dggs_stream_core::scan_options`) records them, and tests
on both sides fail if either binding drifts from it. Compaction is DuckDB-only. Python also
pushes Polars filters into the engine, and DataFusion exposes most options through builders.
PostgreSQL and the CLI expose the common subset (resolutions, CRS, NoData, bbox,
categorical layout). Every engine takes the grid, `auto` resolution, the NoData policy and
`decimals`; transfer modes and histograms are in every engine except PostgreSQL, and the
runtime profile in all but PostgreSQL ([Scan Options](docs/scan-options.md#option-names-by-engine)).
The [Engines Overview](docs/engines/README.md) has the
full capability matrix, shared output schemas, a side-by-side cheat sheet and the
cross-engine parity tests. Each engine deep dive covers install, recipes (basic and
advanced scans, scalar helpers, joins, exports, remote COGs, mosaics, categorical queries),
internals and troubleshooting.

### Quick Start

**DuckDB**

```sql
LOAD 'target/release/libdggs_stream.dylib'; -- or INSTALL from a release, see the DuckDB deep dive
SELECT h3_hex, mean, count
FROM raster_to_cells('dem.tif', resolution := 8)   -- = h3_raster_continuous_aggregate(...)
LIMIT 5;

-- Any grid, either kind ('auto' reads it from the header: float or scaled = continuous,
-- colour palette = categorical)
SELECT * FROM raster_to_cells('landcover.tif', resolution := 12, grid := 's2', kind := 'categorical');

-- The third resolution with cells at least pixel-sized; 'auto' picks area-weighted overlay for them
SELECT h3_hex, mean, count
FROM raster_to_cells('dem.tif', resolutions := 'auto-3', transfer := 'auto');

-- Polyfill a WKB polygon: list of UBIGINT cells; containment defaults to 'contains_centroid'
SELECT h3_polygon_to_cells(ST_AsWKB(geom), 8, 'covers') AS cells FROM areas;

-- Grid-generic scalars, named like the Python helpers (H3 when the grid is left out)
SELECT cell_to_lat(s2_index, 's2'), cell_to_parent(s2_index, 10, 's2') FROM s2_cells;
```

DuckDB table functions take the resolution as a named parameter (`resolution := 8` or
`resolutions := '7,8'`), never positionally. PostgreSQL, DataFusion and SedonaDB also accept it
as the second argument.

See [`h3_polygon_to_cells`](docs/sql-api-reference.md#h3_polygon_to_cells) for the containment modes and [grid-generic functions](docs/sql-api-reference.md#grid-generic-functions) for the scalars
(also available in Python as `dggs_stream.h3_polygon_to_cells`).
On S2, HEALPix and A5, [full containment](docs/grids.md#polygon-fill) includes cells
jointly covered by parts of a feature split at the antimeridian.
Rust callers can use `POLYGON_TO_CELLS_MAX_CELLS` for the polygon-fill output budget;
Rust APIs are grid-neutral where behavior spans grids; H3-specific convenience APIs use explicit `h3` names.
`H3_POLYGON_TO_CELLS_MAX_CELLS` remains a compatibility alias.

**Python / Polars**

```python
import polars as pl
import dggs_stream

df = (dggs_stream.scan_raster("dem.tif", 8)
        .filter(pl.col("count") > 10)
        .select("h3_hex", "mean", "count")
        .collect())

# The same entry point and options as DuckDB's raster_to_cells
classes = dggs_stream.raster_to_cells("landcover.tif", 12, grid="s2", kind="categorical")

# Population from a people-per-km² raster in lon/lat: integrate over each cell's true area
pop = (dggs_stream.scan_raster("density_per_km2.tif", 8, ground_area=True, transfer="overlay")
         .select("h3_hex", (pl.col("area_weighted_sum") / 1e6).alias("population"))
         .collect())
```

**PostgreSQL**

```sql
CREATE EXTENSION dggs_stream;
SELECT h3_hex, mean, count FROM h3_raster_continuous_aggregate('/data/dem.tif', 8) LIMIT 5;
```

**CLI**

```bash
dggs-stream-cli jsonl dem.tif -r 8 --columns h3_hex,mean,count --limit 5
dggs-stream-cli parquet dem.tif -r 7,8 -o dem_h3.parquet --compression zstd   # snappy by default
dggs-stream-cli polyfill parcels.geojson --grid s2 -r 12 -o cells.jsonl     # feature-to-cell rows
dggs-stream-cli jsonl dem.tif --grid healpix -r auto --transfer auto   # choices reported on stderr
dggs-stream-cli jsonl dem_cog.tif -r 8 --overview auto   # approximate: read a COG overview (default is native pixels)
```

**Raster scans without a `SessionContext`** (`dggs_stream_sedona::scan`)

```rust
use dggs_stream_sedona::scan::{ContinuousRasterTableProvider, FilterPredicate, RasterScan};

let provider = ContinuousRasterTableProvider::try_new("dem.tif", vec![8])?;
let plan = provider.scan(Some(&[0, 2]), &[FilterPredicate::MinCount(10.0)], Some(1000))?;
for batch in plan.execute()? { /* RecordBatch with h3_index, mean */ }
```

This is the layer under the DataFusion adapter below. Call `supports_filters_pushdown` to learn
which predicates you still have to apply to the scan's rows. With compaction on, it reports every predicate `Unsupported` and the scan returns
the full compacted table; `RasterTable` (below) then leaves those `WHERE` clauses to
DataFusion. The adapter defers `LIMIT` until after all residual filters, including inexact
pushdowns. See [filter pushdown](docs/engines/datafusion.md).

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

For continuous statistics from several bands of one interleaved or band-separated TIFF, `MultiBandStreamer` shares decoding and either center assignment or pixel–cell overlap calculations and returns one accumulator per band. [Rust multi-band scans](docs/engines/core.md#multi-band-continuous-scans)

Select bands 3 and 1 with `--bands 3,1` in CLI IPC, JSONL, or Parquet output, `bands := '3,1'` in DuckDB, `'bands=3,1'` in DataFusion and SedonaDB SQL, or `scan_raster(..., bands=[3, 1])` in Python and Polars. DuckDB exports them with `bands` and `geoparquet := true` on each grid’s direct Parquet exporter. Python also streams these columns to GeoParquet with `raster_to_parquet(src, dst, 12, bands=[3, 1])`. The CLI can write H3 GeoParquet as a Hive dataset split by parent cell with `--partition-by-parent-res R`, so a query on one parent reads one directory ([CLI guide](docs/engines/cli.md#hive-partitioned-h3-output)). Each cell has columns such as `band_3_mean` and `band_1_count`. [DuckDB example](docs/engines/duckdb.md#multiple-bands-in-one-pass)

Continuous readers build per-cell quantile sketches only when a configured quantile
column is projected (or the full schema is requested). The schema is unchanged;
`ContinuousBatchReader::tracks_quantiles()` reports the decision, and
`columnar::quantiles_projected()` exposes the projection rule.
`aggregator::multi_horizon::QuantilePlan` evaluates projected percentiles and IQR
with one sketch sweep per cell, sharing repeated probabilities. See the
[core engine guide](docs/engines/core.md#batched-quantile-evaluation) for details.

### Partitioned scans (distributed workers)

One raster or mosaic can be split across independent workers (Spark tasks, batch jobs)
that each read a disjoint set of TIFF tiles, with results identical to a single scan:
plan the partitions from metadata, scan each one, then merge the few cells that straddle
a partition edge. Rows whose `partial_state` column is null are final; the others are
merged per cell. A continuous weighted overlay scan (`transfer="overlay"`, Python and Spark)
differs in what is partial: a cell's coverage decision needs its total covered area, so
a cell that another partition might also touch stays partial, and the rest are finalized
by their worker on H3 and WGS84 tiles; projected overlay emits only partial rows (see
[Partitioned weighted overlay](docs/engines/spark.md#partitioned-weighted-overlay)).

```python
import pyarrow as pa, pyarrow.compute as pc, dggs_stream

specs = dggs_stream.plan_partitions("dem.tif", target_chunks=256)          # driver
parts = [pa.table(dggs_stream.RasterArrowStream("dem.tif", 8, partition=s))  # workers
         for s in specs]
cells = pa.concat_tables(parts)
final = cells.filter(pc.is_null(cells["partial_state"])).drop(["partial_state"])
merged = dggs_stream.merge_partials(cells.filter(pc.is_valid(cells["partial_state"])))
```

The SQL engines merge with an aggregate, so a `GROUP BY` gathers each cell's partial rows:

```sql
-- DuckDB (SedonaDB SQL is the same, with the spec as a string argument)
SELECT spec FROM h3_raster_plan_partitions('dem.tif', target_chunks := 256);
SELECT * FROM raster_to_cells('dem.tif', resolution := 8, partition := '<spec>');
SELECT h3_index, resolution, h3_merge_partials(partial_state) AS cell
FROM partial_rows GROUP BY h3_index, resolution;   -- cell.mean, cell.count, ...
```

From a shell, `dggs-stream-cli plan` / `ipc --partition` / `merge` fan out with `xargs -P`
or batch jobs ([CLI guide](docs/engines/cli.md#partitioned-scans)).

Ground-area center scans partition the same way, with the same plan: scan with
`ground_area=True` (Python), `ground_area := true` (DuckDB) or `ipc --ground-area --partition`
(CLI), and merge their partial rows with `merge_partials(partials, ground_area=True)`,
`h3_merge_ground_area_partials(partial_state)` or `merge` (CLI partition files record the scan
kind). In Rust, merge with `GroundAreaKernel::partial_merger(&config)`. Ground-area overlay has
no partial states and refuses `partition`. Spark takes `ground_area` too (data source option,
`dggs_stream.spark.merge_partials(..., ground_area=True)`, and `dggs_stream_merge`, which
recognises the columns); SedonaDB has no ground-area scans yet.

To round merged cells as a scan with `decimals` rounds its other rows, give the merge the
same value: `merge_partials(..., decimals=2)` in Python, or the second argument of DuckDB's
merge aggregates (`h3_merge_partials(partial_state, 2)`); the CLI `merge` reads it from the
partition files. Without it, Python and DuckDB return unrounded statistics. DuckDB's
aggregates apply no value filters, so filter merged rows there yourself, on the unrounded
statistics, as the scans do.

In Rust the same steps are `plan_partitions`, `MultiResolutionConfig::partition` and
`PartialMerger` (DataFusion providers: `plan_partitions` / `with_partition`). See
[Partitioned scans](docs/engines/core.md#partitioned-scans) and the
[Python](docs/engines/python-polars.md#partitioned-scans-spark-and-other-distributed-engines),
[Spark & Apache Sedona](docs/engines/spark.md),
[DuckDB](docs/engines/duckdb.md#partitioned-scans) and
[DataFusion / SedonaDB](docs/engines/datafusion.md#partitioned-scans) guides.

### Points, Tracks and Live Feeds

Point events (GPS fixes, AIS pings, geolocated requests) aggregate onto the same grids and
into the same schemas as raster scans, so the two join on the cell id. The Python package
has the full set below; DuckDB and the CLI have the aggregation and shares (next
subsection).

```python
import dggs_stream as ds

# Offline: raster statistics per cell, the lookup a live job reads
hazard = ds.raster_to_cells("whp.tif", 9, kind="categorical", transfer="overlay")

# Points onto cells; sorted north to south, cells complete while the file is read
ds.sort_points("pings/", "pings_sorted.parquet", memory_mb=2048)
footfall = ds.points_to_cells("pings_sorted.parquet", [7, 9], order="north_to_south",
                              accuracy="acc", max_accuracy=500)

tagged = ds.enrich_points(pings, hazard)                     # each ping + its cell's statistics
visits = ds.track_cells(ais, 8, time="ts", track="mmsi")     # cells crossed between sparse fixes
stays  = ds.stay_points(ais, 500, 1800, time="ts", track="mmsi")  # stops of 30 min within 500 m
```

| Function | What it does |
| :--- | :--- |
| `points_to_cells` | Points onto cells at several resolutions, with values, weights, quantiles, categorical classes and accuracy radii spread over the cells they cover; within `aggregation_budget_mb`, spilling past it; `partial=True` for states that `merge_partials` combines across windows or days; `time=`, `window=` for tumbling event-time windows emitted as the watermark passes them |
| `point_shares` | Each point's cells and fractions, for stream processors that keep their own window state |
| `sort_points` | Sorts point Parquet north to south out of core, so `order="north_to_south"` scans stream |
| `enrich_points` / `CellLookup` | Tags points with the statistics of their cells from a raster scan |
| `track_cells` | Great-circle interpolation between fixes: one row per stay in a cell, with entry and exit times |
| `stay_points` | Stay-point detection (Li et al., 2008), with `pending=True` for runs a live batch cannot close yet |

[Stream Processors](docs/stream-processors.md) shows them inside Flink, Arroyo or RisingWave
windows and in an exactly-once micro-batch Kafka consumer, with two worked examples:
[wildfire hazard alerts](docs/stream-processors.md#worked-example-wildfire-hazard-alerts) and
[port calls and shipping lanes](docs/stream-processors.md#worked-example-port-calls-and-shipping-lanes).
Reference: [Polars API](docs/polars-api-reference.md#points_to_cells).

**In DuckDB and the CLI.** SQL gets the shares and the aggregates; a `GROUP BY` with
`time_bucket` makes the windows ([SQL reference](docs/sql-api-reference.md#points-point_shares-and-the-point-aggregates)).
The CLI reads Parquet, NDJSON, or NDJSON on stdin for a live feed, and writes each window as
it closes ([CLI guide](docs/engines/cli.md#points)):

```sql
SELECT s.cell AS h3_index, time_bucket(INTERVAL 5 MINUTE, ts) AS window_start,
       point_stats(speed, s.fraction) AS st          -- point_class_stats for classes
FROM pings, UNNEST(point_shares(lon, lat, 9, accuracy_m)) AS u(s)
GROUP BY ALL;
```

```sh
tail -f pings.ndjson | dggs-stream-cli points - -r 9 --value speed --time ts --window 300
```

### Polygons by Area Share

Polygons (census tracts, parcels, flood footprints, another grid's cells) aggregate onto
cells by the share of each polygon's area in each cell, into the same schemas as points.
Fractions sum to exactly 1 per polygon, so totals such as population are split over cells
and conserved (areal interpolation); weighting by area instead gives area-weighted means of
densities, or class coverage for categorical values. The CLI reads WKB from Parquet or
GeoParquet ([CLI guide](docs/engines/cli.md#polygons)); Rust has `GeometryAggregator` and the
stateless `geometries::polygon_shares`.

```sh
dggs-stream-cli geometries tracts.parquet -r 8 --value population -o cells.jsonl
```

---

## Core Engineering Architecture

dggs_stream's throughput and memory profile come from seven principles, shared by every engine:

| # | Engineering Pillar | Impact |
| :---: | :--- | :--- |
| 1 | **Southernmost Scan-Line Horizon Eviction** | Bounded aggregation memory: cells are emitted as soon as they are certified complete; disk spilling otherwise |
| 2 | **Sequential H3 Spans & In-Register Run Accumulation** | One H3 lookup per pixel, but ~98% fewer hash table updates: equal-cell runs accumulate in registers and flush once |
| 3 | **ROI Bounding Box Chunk Pruning** | Non-intersecting chunks skipped before any read or decompression, for CRSs with certified bounds, including EPSG:3413/3031 polar grids ([details](docs/crs-and-projection.md#bounding-boxes-and-pruning)) |
| 4 | **Work-Stealing Parallelism** | Rayon kernel windows in every engine, which also compute each new cell's eviction key so the serial merge stays short ([measurements](docs/worker-scaling.md)); DuckDB additionally scans with one `init_local` state per thread |
| 5 | **Bounded Prefetch & Decode Pipeline** | `memmap2` zero-copy reads, parallel decompression into a single-hop in-order ring, and recycled buffers under `decode_budget_bytes` |
| 6 | **Coalesced Cloud Range Reads** | Adjacent COG/S3 tile ranges merged into single HTTP requests and prefetched ahead of the decoders |
| 7 | **Exact CRS Transformation with Analytical Fast Paths** | Every sample transformed at its true position; identity and analytical Web Mercator/Albers paths skip Proj4 and supply the certified bounds that pruning and eviction rely on |

> 📖 **Detailed explanations** of each architectural pillar — See [docs/engineering.md](docs/engineering.md)  
> 🗺️ **Source Module Architecture** — File-by-file breakdown of crate internals mapped to these principles: [docs/module-architecture.md](docs/module-architecture.md)

---

## Architecture Diagram

```mermaid
flowchart TD
    subgraph ENGINES ["Engine Adapters"]
        DUCK["DuckDB table functions<br/>bind -> init_local -> scan"]
        PY["Python / Polars<br/>Arrow PyCapsule + IO source"]
        DF["DataFusion / SedonaDB<br/>TableProvider + table functions"]
        PG["PostgreSQL<br/>value-per-call SRFs"]
        CLI["CLI<br/>jsonl / ipc / parquet / pmtiles"]
    end

    subgraph IO ["Zero-Copy Disk, Cloud & Buffer Layer"]
        FILE[("GeoTIFF / COG (Local NVMe, HTTP/S, or AWS S3)")]
        MMAP["memmap2: Userspace Virtual Memory Direct Mapping"]
        POOL["Lock-Free Buffer Pool (crossbeam_deque::Injector)"]
        QUEUE["OrderedPrefetchQueue: Single-Hop In-Order Ring Buffer"]
        FILE --> MMAP --> QUEUE
        POOL <.->|"Steal / Recycle"| QUEUE
    end

    subgraph PIPELINE ["dggs-stream-core: Scanline Horizon Processing Engine"]
        CHUNK["Decompressed Strip / Tile Batch Stream"]
        QUEUE --> CHUNK

        subgraph WORKER ["High-Throughput Chunk Processor"]
            NODATA{"100% NoData Chunk?"}
            CHUNK --> NODATA
            NODATA -- "Yes" --> SKIP["Instant O(1) Skip"]
            NODATA -- "No" --> HOIST["Absolute Pixel Coordinates"]
            HOIST --> STEP["CRS Transform at Sample Position"]
            STEP --> LOOKAHEAD["Exact Cell Indexing (GridSpec: H3 / A5 / S2 / HEALPix) and Sequential Spans"]
            LOOKAHEAD --> RUN["In-Register Run Accumulator (Registers)"]
        end

        subgraph HORIZON ["Southernmost Scan-Line Horizon Eviction"]
            ACTIVE_MAP["FxHashMap&lt;u64, Accumulator&gt; (Budgeted Active Front)"]
            PQUEUE["Priority Queue: HexEvictionEntry (Lat_south)"]
            RUN -->|"Flush Run Boundary"| ACTIVE_MAP
            RUN -->|"Register New Cell"| PQUEUE
            EVICT{"Lat_south > Lat_horizon?"}
            PQUEUE --> EVICT
            EVICT -- "Yes" --> POP["Evict Finished Hexagons (Free RAM)"]
            EVICT -- "No" --> KEEP["Retain in Active Front"]
        end

        subgraph TRANSFER ["transfer = interpolate / overlay"]
            BANDS["TransferStream: bands of rows, interpolation or area-weighted pixel overlap"]
            OPEN["Cells open across band edges"]
            CHUNK -.->|"instead of the horizon kernel"| BANDS
            BANDS --> OPEN
        end
    end

    subgraph OUTPUT ["Streaming Sinks"]
        BUFFER["Completed Hexagon Buffer"]
        POP --> BUFFER
        OPEN -->|"finished cells"| BUFFER
        BATCH["Columnar batches: DuckDB DataChunk / Arrow RecordBatch / PG rows / NDJSON / DGGSIPC1"]
        FILES["File exporters: GeoParquet 1.1 / PMTiles v3"]
        BUFFER -->|"drain on demand"| BATCH
        BUFFER --> FILES
    end

    BATCH --> ENGINES
```

> 🗺️ **Looking for source file responsibilities?** See the complete [Source Module Architecture](docs/module-architecture.md) for a guide to every file in the workspace.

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
| [PMTiles & Multi-Resolution](docs/pmtiles.md) | Multi-resolution pyramids, zoom mapping, zero-server web maps |
| [Optimal Raster Formats](docs/optimal-raster-format.md) | Why tiled WGS84 COGs are 4.5–6× faster, GDAL recipes |
| [Worked Examples](docs/worked-examples.md) | One question per engine and grid: A5 wetland totals, H3 flood exposure, S2 snowpack roll-ups, HEALPix latitude bands |
| [Stream Processors](docs/stream-processors.md) | Points from Kafka or Flink onto cells per event-time window: plain cells, accuracy spread, partial states for quantiles, enrichment from raster cell statistics, track interpolation between sparse pings, stay points, an exactly-once micro-batch consumer |
| [Transfer Modes](docs/transfer-modes.md) | Centre assignment, interpolation (cell-centre or sub-cell quadrature: nearest, bilinear, bicubic, Lanczos), area-weighted and mass-preserving overlay |
| [Super-Sampling](docs/super-sampling.md) | Sub-pixel (`assign_centers`) and sub-cell (`interpolate`) quadrature presets (`rgss`, `8rooks`, `16point`, …) and where each applies |
| [CRS & Projections](docs/crs-and-projection.md) | Supported projections, detection, 3-tier transform hierarchy |
| [Architecture Comparison](docs/architecture-comparison.md) | Benchmarks vs Python/PostGIS/GDAL, environment trade-offs |
| [Test Coverage](docs/testing.md) | Every test suite grouped by category (geodetic, threading, eviction, codecs, engines…), gated tests, CI coverage |

---

## Future Directions

Nothing here is scheduled. These are recorded so that later design decisions keep the paths open.

### Beyond Rasters: Input Sources the Same Design Could Stream

The engine's central rule never mentions pixels: *a cell is sealed once its certified bound passes the bound of every chunk still unread* ([Lesson 29](docs/architecture-evolution.md#lesson-29-key-eviction-by-the-scans-own-order-not-by-geography)). Any input that can say, before it is read, roughly where each of its pieces lies can stream the same way, with finished cells leaving memory early. This section records the input sources that fit that rule, what each would reuse, and what each would need.

#### Prerequisite: One Source Trait, Several Eviction Keys

Most of what a new input needs is already independent of the input. After the sample stage, spans, run accumulation, spilling, compaction, partitioning and the three outputs (Arrow, GeoParquet, PMTiles) are shared. `v0.8.0` made the grid a table (`GridSpec`) and the pixel-to-cell rule a parameter (`transfer`). The next step in that direction puts every reader behind a trait that supplies three things:

* **An ordered list of chunks**, each with a certified bound in some eviction space.
* **A bound for the chunks still unread**, the suffix bound the horizon already uses.
* **The samples in each chunk:** a location *or* a footprint polygon, one or more values, and optionally a timestamp.

**Status (unreleased).** The trait exists as `dggs_stream_core::source::ChunkSource`, with an `EvictionKey`. Every raster scan and point scan reads through it:

* `PointBatches` reads point batches sorted north to south, checks the order as it reads, and bounds the unread batches by the southernmost latitude read so far. `PointAggregator` (Python `points_to_cells(order="north_to_south")`, lazily with `stream=True`) completes cells as that bound passes them, keeps open cells in the raster engine's horizon maps and spill runs within `aggregation_budget_bytes`, and treats a new cell above the bound as an error, so a source that breaks its bound fails instead of emitting a cell twice. `sort_points` sorts Parquet into that order out of core.
* `RasterChunks` wraps the prefetcher of the center-assignment controller and bounds the unread chunks in the mosaic's eviction space (`Latitude`, `RasterRows` for Albers reference rows, or `ColumnBands`). The controller reads its chunks and its horizon from the source alone.
* `TransferBlocks` does the same for the `interpolate` and `overlay` transfer modes (and ground-area overlay): it returns each planned pixel block with the window the mode reads for it, owns the per-tile prefetcher and chunk cache, and bounds the unread blocks by the northernmost latitude their cells can reach. `TransferStream` reads its blocks, windows and horizon from it, and completes cells within a tile by the finer row and column-band floors the source reports.

* `EventTimeBatches` reads a live feed in arrival order with an `EvictionKey::EventTime` bound: the negated watermark (latest time read minus the allowed lateness). It assigns each point to its tumbling or sliding windows and drops points whose windows had all closed. `WindowedPointAggregator` keeps one point aggregator per open window and emits a window's cells once the watermark passes its end; with session windows it keeps each cell's open sessions instead, joining two when a point falls within the gap of both, and emits a session once the watermark passes its last point plus the gap (Python `points_to_cells(time=..., window=..., slide=..., session_gap=...)`, CLI `--window`, `--slide`, `--session-gap`).

* `BoundedBatches` reads GeoParquet lines and polygons in descending order of the row groups' north bounds (from the GeoParquet 1.1 bbox covering), checks that order as it reads, and bounds the unread batches by the northernmost latitude still to come, so `geometries_to_cells(..., stream=True)` completes cells as it goes.

Still to do: compaction and partitioned output for points, and the **scanline** key, which will arrive with the first swath reader.

| Source | Chunk | Certified bound from | Eviction key | Sample → cell | Status |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Sorted point Parquet | Row group / batch | Latitude order, checked while reading | Latitude | Point, accuracy spread | **Shipped** (Python, CLI) |
| Real-time feeds (AIS, GPS, IoT) | Batch of records | Event-time watermark | Event time | Point, track segment, stay | **Shipped** (Python, Spark Structured Streaming; CLI and DuckDB for point aggregation): tumbling, sliding and per-cell session windows in core |
| Climate/weather cubes (Zarr, NetCDF, GRIB) | Array chunk | Array metadata | Latitude (per time step) | `assign_centers`, `interpolate` or `overlay` | Strong fit, not started |
| Point clouds (COPC) | Octree node | Node cube in the hierarchy | Latitude | Point | Strong fit, not started |
| Spatially sorted GeoParquet lines and polygons | Row group | bbox covering-column statistics | Latitude | Line length, polygon area share, dasymetric | **Shipped** (Python, core, CLI `geometries`): exact line clipping (`length`), `sort_geometries`, footer order warning, bounded streaming eviction (`BoundedBatches`), and `dasymetric_weights`; not yet in DuckDB or SedonaDB |
| Satellite swaths (Sentinel-5P, MODIS, VIIRS) | Block of scanlines | Per-pixel geolocation arrays | Scanline index | Pixel-footprint `overlay` | Good fit, with new work |

#### 1. Real-Time Feeds (AIS, GPS, IoT)

**Where it stands.** Once listed last, this is the path that moved first. Python's point functions cover the per-event work, and the [Stream Processors](docs/stream-processors.md) guide shows how Flink, Arroyo, RisingWave or a plain micro-batch Kafka consumer supply the windows:

* `points_to_cells` and `point_shares`: points (optionally spread over an accuracy radius) onto cells, with `partial=True` states that `merge_partials` combines across windows and backfill days.
* `enrich_points` / `CellLookup`: tag each live position with precomputed raster statistics for its cell (hazard, land cover, population), the distinctive feature the original plan called for ([wildfire worked example](docs/stream-processors.md#worked-example-wildfire-hazard-alerts)).
* `track_cells`: great-circle interpolation between sparse pings, so time in cell and transits count the cells no fix lands in.
* `stay_points`: stay-point detection, with `pending=True` for runs a live batch cannot close yet ([port-call worked example](docs/stream-processors.md#worked-example-port-calls-and-shipping-lanes)).

**In core now.** The eviction rule with an event-time key: cells are keyed by (cell, window) and close when the **watermark** passes the end of their window, with memory bounded by open windows × their cells. `points_to_cells(time=..., window=..., allowed_lateness=...)` runs tumbling windows, drops and counts late points, and streams each window out as it closes. `slide=` makes them sliding windows (each point counted in every window holding it), and `session_gap=` gives session windows per cell: runs of a cell's points closer than the gap, emitted once the watermark passes the last point plus the gap.

**In DuckDB and the CLI.** DuckDB has `point_shares` and the point aggregates (`point_stats`, `point_class_stats`, and `point_partial` / `point_class_partial` for `h3_merge_partials`), so windows are a `GROUP BY time_bucket(...)` and sliding windows a merge of partial states. The CLI's `points` reads Parquet, NDJSON files or NDJSON on stdin, runs tumbling, sliding (`--slide`) or per-cell session (`--session-gap`) windows with allowed lateness, and flushes each closed window; `point-shares` lists the shares.

**In Spark.** `dggs_stream.spark` runs points through Structured Streaming: `cell_udf`, SQL tumbling windows (`plain_windowed_points`), and a two-stage merge of partial states (`points_to_partials`, `merge_windowed_partials`) for batch jobs and `foreachBatch` sinks.

**Still to do.** A per-partition watermark for multi-partition topics (the [micro-batch consumer](docs/stream-processors.md#a-micro-batch-kafka-consumer-without-flink) does this today); Arrow IPC on stdin for the CLI; and tracks, stay points and enrichment in DuckDB and the CLI, plus SedonaDB bindings. Kafka clients are C-backed, so native Kafka support belongs behind a feature flag.

#### 2. Climate and Weather Cubes (Zarr, NetCDF, GRIB)

**Why it fits:** Zarr and NetCDF metadata give every chunk's extent before any data is read, which is what pruning and eviction need. Regular latitude/longitude grids take the identity fast path. Rotated-pole grids (common in regional climate models such as CORDEX) use PROJ's `ob_tran`; supporting them means confirming the CRS path (`proj4rs`) handles it and adding correctness and eviction tests of their own.

**Already in place:** climate pixels (0.25° ERA5 is about 28 km) are coarser than most useful cells, which the `interpolate` and `overlay` / `mass_preserve` transfer modes now cover, with `auto` resolution picking a starting resolution. Ground-area overlay (`ground_area`) removes the high-latitude bias of global means on lon/lat grids.

**The design question is time.** Two chunk layouts are common, and they need opposite traversal orders:
* **One time step over a large area**, such as `(time=1, y=720, x=1440)`. Traverse time-major: each step is one raster pass, cells close per step, and memory is one step's horizon.
* **Many time steps over a small area**, such as `(time=365, y=32, x=32)`. Traverse space-major with one accumulator per (cell, step). Memory grows with the number of steps. Offer `time_agg := 'mean' | 'max' | ...` to fold time away, or a long `({grid}_index, time, ...)` output emitted as each cell closes.

**Dependencies.** Zarr can be read in pure Rust. NetCDF4 and HDF5 normally link the C libraries, so they belong behind a feature flag; kerchunk / VirtualiZarr reference files present NetCDF chunks as a Zarr store and avoid the C dependency. GRIB2 reduced Gaussian grids (native ERA5) are not regular, so they belong with swaths.

#### 3. Spatially Sorted GeoParquet (Lines and Polygons)

**Why it fits:** GeoParquet 1.1 bbox covering columns give each row group min/max statistics in the footer, so the reader can choose its own row-group order (descending north bound) before reading a row.

**Where it stands.** Shipped in core, Python and the CLI:

* `geometries_to_cells` and `geometry_shares` (CLI `geometries`): polygons onto cells by the share of their area in each cell (`polygon_shares`), and lines by their exactly clipped length in each cell, with `weight_by` choosing how totals are split.
* **Order detection.** `parquet_geometry_order` reads the row-group order from the footer, and a scan warns when row groups span the whole extent, where it falls back to spilling. `sort_geometries` is the geometry counterpart of `sort_points` and writes a file in north-to-south order.
* **Bounded memory.** With a sorted file, `stream=True` reads through `BoundedBatches` and emits cells as the bound passes them.
* **Dasymetric mapping.** `dasymetric_weights=` takes a raster scan's cell table and splits each polygon's total by those weights instead of by area, for example putting population only on built-up land-cover cells. It extends the [land cover and census tracts example](#raster-meets-table-a-worked-example) directly.

**Still to do.** DuckDB and SedonaDB bindings (DuckDB has `{grid}_polygon_to_cells` but not area shares, line lengths or dasymetric weights), and reading geometries from stdin in the CLI.

#### 4. Point Clouds (COPC / LAZ)

**Why it fits:** every node of a COPC file has a known cube, and the hierarchy is in the header, so the whole read order can be planned from metadata, as partition plans are today.

**Ordering is the subtle part.** COPC stores a subsample at every depth, so a cell is complete only when every node covering it, at every depth, has been read. Sorting all nodes by north bound, descending, with coarse nodes first among ties keeps the suffix-bound rule unchanged; the cost is that coarse nodes scatter points into cells that stay open longer.

**Statistics people want:** point density and return-number statistics; ground elevation (min or mean z of class 2 points); top of canopy (max z, or a high quantile from the existing sketch); class fractions through the categorical kernel; and canopy height (top of canopy minus ground), as two accumulators in one pass or a join against a DEM aggregated to the same cells.

**Open issues:** point clouds usually come in UTM or state plane with a vertical datum, so the [datum caveats](docs/crs-and-projection.md) extend to three dimensions. Run accumulation saves less, because points within a node are not in span order; sorting each node's points by cell first recovers most of it.

#### 5. Satellite Swaths (Sentinel-5P, MODIS, VIIRS)

**Why it fits:** the data still arrives in scanlines, and per-pixel latitude/longitude arrays give exact geolocation, so chunk bounds come from the coordinates themselves.

**New work:**
* **Eviction by scanline, not latitude.** An orbit runs north, crosses near a pole and comes back south, so latitude is not monotone across a granule. Either split each granule into monotone segments at the turning latitude, or key cells by scanline block, the way Lesson 29 keys Albers cells by row.
* **Footprints.** Sentinel-5P pixels are several kilometres across and come with corner coordinates; each pixel should be assigned by its footprint polygon, as `overlay` already does for regular pixels.
* **Overlap.** MODIS/VIIRS bow-tie overlap and the overlap between orbits go through the existing `OverlapRule`.
* **Quality masks.** A quality filter, such as Sentinel-5P's `qa_value` threshold, must be a first-class parameter.
* **Composites.** Daily or monthly means per cell across orbits depend on the time-binned accumulators from the climate cubes.

### Beyond New Inputs

Directions that are not new sources, roughly in order of reach per unit of work:

* **Engine parity.** Transfer modes and histograms in PostgreSQL (it still assigns pixels by centre only); ground-area scans in SedonaDB; partitioned weighted overlay finalised per worker on projected rasters, not only H3 and WGS84 tiles; tracks, stay points and enrichment outside Python; the line and polygon functions in DuckDB and SedonaDB.
* **Distribution.** Wheels on PyPI and the extension in DuckDB's community repository, so the first run needs no build. CI already builds the wheels and runs the community-extension build (`make release`); neither is published yet.
* **More codecs in pure Rust.** LERC (Esri elevation services), WebP and JPEG 2000 are the formats users most often have to convert with `gdal_translate` first.
* **Collections, not just files.** Scan a STAC search result as one mosaic per date, so the time-binned accumulators above serve Sentinel-2 and Landsat stacks as well as climate cubes; change detection then becomes a join of two cell tables.
* **Cells back to rasters.** The inverse transfer: write a cell table (or a join of several) to a COG at a chosen pixel size, so results reach tools that only read rasters.
* **Interoperable cell outputs.** Write [xdggs](https://github.com/xarray-contrib/xdggs)-compatible Zarr for xarray users, and serve cell tables through the OGC API – DGGS so other clients can request zones and data by cell.
* **Incremental PMTiles.** Rewrite only the tiles whose cells changed when a stream's window closes, so a live layer stays a single static file.
* **Cell neighbourhoods.** Focal statistics on cell tables (k-ring smoothing, hot spots), which are cheap once the cells exist and are what many analyses do next.

### Suggested Order

Done since this list was first written: the point aggregation functions in DuckDB and the CLI, tumbling, sliding and session windows in core, Python and the CLI, and GeoParquet lines and polygons with dasymetric weighting (formerly step 3).

1. **The rest of the point and geometry functions in DuckDB and the CLI** (tracks, stay points, enrichment; area shares, line lengths and dasymetric weights in DuckDB). The core functions exist; what is left is bindings.
2. **Zarr with a time axis.** The closest source to the raster path; pure Rust; reuses the transfer modes; serves a large climate audience.
3. **COPC.** Fits the eviction rule cleanly and makes a strong demonstration (canopy height per cell), but brings 3D datum work.
4. **Swaths.** They bring the scanline key. Footprint polygons can reuse `polygon_shares` from the GeoParquet work; composites depend on the time-binning work from step 2.

---

## License

This project is licensed under the [MIT License](LICENSE).
