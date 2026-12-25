# PMTiles v3 & Multi-Resolution Hexagon Pyramids

[← Back to README](../README.md)

This document covers PMTiles v3 as a distribution format, why multi-resolution aggregation is essential for web maps, the Aperture-7 ground-truth challenge, zoom level mapping, leaf directory architecture, embedded metadata, and end-to-end deployment.

## What is PMTiles?

**PMTiles** is an open single-file archive format for tiled map data. A `.pmtiles` file contains an entire multi-zoom vector tile pyramid — every tile for every zoom level — in one contiguous file. Web clients stream individual tiles on demand using HTTP `Range: bytes=...` requests, fetching only the few kilobytes needed for the current viewport.

This eliminates the traditional serving stack entirely:

| Approach | What You Need |
| :--- | :--- |
| **Folder of `.pbf` files** | Web server, directory structure of 100k+ files |
| **MBTiles (SQLite)** | Tile server (Martin, Tegola, TileServer GL) |
| **PMTiles v3** | **Nothing** — upload to S3, R2, or GitHub Pages and serve directly |

> 📖 **Specification**: [PMTiles v3 Spec](https://github.com/protomaps/PMTiles/blob/main/spec/v3/spec.md)

## Motivation: Closing the Analytics-to-Visualization Gap

While DuckDB and dggs_stream can aggregate hundreds of millions of raster pixels into H3 hexagonal summaries in seconds, **visualizing and serving** these massive spatial datasets to web clients has traditionally remained a slow, fragmented, and infrastructure-heavy bottleneck.

### Traditional 4-Step ETL Pipeline
```mermaid
flowchart LR
    T1["📁 GeoTIFF Raster"] --> T2["🦆 DuckDB SQL Aggregation"]
    T2 --> T3["💾 20 GB GeoJSON\n(Disk Clutter)"]
    T3 --> T4["⚙️ Tippecanoe\n(C++ Build)"]
    T4 --> T5["🌐 Tile Server\n(Martin / Tegola)"]
```

### dggs_stream Direct In-Memory Pipeline (Zero Intermediate Files)
```mermaid
flowchart LR
    R1["📁 GeoTIFF / Parquet"] --> R2["⚡ MultiScanHorizonStreamer + Pure-Rust MVT Encoder\n(Single-Pass In-Memory Stream < 25 MB RAM)"]
    R2 --> R3["📦 PMTiles v3 Single-File Archive\n(Instant Serverless Streaming for MapLibre / Kepler.gl / Felt)"]
```

## Why Multi-Resolution Matters for Web Maps

A web map spans zoom level 0 (the entire planet) down to zoom level 15+ (individual parcels). Each zoom level needs hexagons at a matching spatial density — coarse H3 resolution 5 cells for the state-level overview, fine resolution 8 cells for the neighborhood view. Without multi-resolution support, you'd need to run the raster aggregation **N separate times** — once per zoom level — and stitch the results together.

dggs_stream builds the entire multi-resolution pyramid in a **single pass** over the raster. It reads each pixel once and simultaneously aggregates it into every requested H3 resolution, streaming results directly into the PMTiles archive:

```sql
-- Single-pass multi-resolution PMTiles export: resolutions 5 through 8
SELECT * FROM h3_raster_to_pmtiles(
    'california_dem_30m.tif', 'california_elevation.pmtiles',
    min_resolution := 5, max_resolution := 8, sampling := 'rgss'
);
```

This produces a `.pmtiles` archive that is fully zoomable — from state-level overview down to city-block detail — without rereading the input file.

![Five views of one H3 elevation pyramid of Kauai at zooms 10, 11.5, 13.3, 14.3 and 15.3, served at resolutions 6, 7, 8, 9 and 10 with 52, 292, 1840, 12406 and 85554 cells in the archive; a box in each view marks the area the next view shows.](../assets/viewer_pyramid_ladder.webp)

*One archive, five resolutions, from a single read of the 30 m Copernicus DEM over Kauai. Each box marks the next view. Copernicus DEM GLO-30: © DLR e.V. 2010–2014 and © Airbus Defence and Space GmbH 2014–2018, provided under COPERNICUS by the European Union and ESA; all rights reserved.*

## The Aperture-7 Challenge & Ground-Truth Guarantee

Building multi-resolution pyramids for H3 is harder than for standard quadtree tile systems because H3 uses an **Aperture-7** hierarchy: each parent hexagon contains 7 child hexagons, but the children are **rotated** relative to the parent. This means parent hexagons are *not* the strict geometric union of their children — child boundaries slightly overlap neighboring parent boundaries.

![Direct Pixel Containment vs Hierarchical Parent Rollup](../assets/direct_vs_hierarchical.svg)

As a result:
* **Naive Parent Rollups (`cell.parent()`)**: Suffer from boundary distortion near cell edges because child hexagons slightly overlap neighboring parent boundaries. Rolling up child statistics introduces spatial error that compounds at coarser resolutions.
* **dggs_stream Direct Multi-Resolution Streaming**: Evaluates every pixel's exact coordinate center against the true polygon boundary of every requested resolution level simultaneously. No rollups, no approximation.

> [!TIP]
> **100.000% Exact Numerical Identity**: Running multi-resolution extraction on `[7, 8, 9]` produces cell indices, pixel counts, means, variances, mins, and maxes that are **100% identical** down to the exact pixel compared to running three separate single-resolution scans.

### Multi-Resolution SQL Examples

These examples use the [DuckDB](engines/duckdb.md) extension. Python (`scan_raster(path, [7, 8, 9])`) and the CLI (`-r 7,8,9`) take the same resolution lists; see the [Engines Overview](engines/README.md#same-task-every-engine).

**Continuous** — elevation across resolutions 7, 8, and 9:
```sql
SELECT 
    resolution,
    h3_hex,
    round(mean, 2) AS mean_elevation,
    round(stddev, 2) AS ruggedness,
    count AS pixels
FROM raster_to_cells(
    'california_dem.tif',
    resolutions := '7,8,9'
)
ORDER BY resolution ASC, pixels DESC;
```

**Categorical** — land cover across resolutions 7 and 8:
```sql
SELECT
    resolution,
    h3_hex,
    majority_class,
    round(majority_fraction * 100, 1) AS dominance_pct,
    unique_classes
FROM raster_to_cells(
    'nlcd_landcover_2021.tif',
    resolutions := '7,8', kind := 'categorical'
)
ORDER BY resolution ASC, dominance_pct DESC;
```

## H3 Resolution to PMTiles Zoom Level Mapping

![Top: zoom bands across Z0 to Z16 comparing H3 raster pyramids (1 to 2 Mercator zooms per Aperture-7 resolution), a sparse H3 table export for resolutions 2, 4 and 8 (stretching Res 4 across Z6 to Z12 so no zooms are empty), and Aperture-4 grids A5, S2 and HEALPix mapping 1:1 to Z0 through Z16. Bottom: PMTiles v3 single-file binary layout showing the 16 KB initial HTTP Range fetch (127-byte header and compressed root directory), JSON metadata with resolution_stats, 4,096-entry gzipped leaf directories, and Hilbert-ordered gzipped MVT tile data fetched in three Range requests without a tile server.](../assets/pmtiles_architecture.svg)

Because H3 uses an Aperture-7 hexagonal hierarchy (7x area reduction per step) while Web Mercator uses an Aperture-4 quadtree (4x area reduction per zoom level), the mathematical scaling ratio is:

$$\Delta \text{Zoom} / \Delta \text{Resolution} = \log_4(7) \approx 1.4037$$

To ensure optimal visual density on screen (150 to 2,500 hexagons per 512px tile) without WebGL frame drops, dggs_stream maps H3 resolutions to Web Mercator zoom levels as follows:

| H3 Res (R) | Avg Hexagon Area | Avg Edge Length | Geographic Scale | Recommended PMTiles Zoom | Hexagons / 512px Tile |
| :---: | :---: | :---: | :--- | :---: | :---: |
| **Res 0** | 4,357,449 km² | 1,107 km | Global / Hemispheric | **Z0 – Z1** | ~10 – 30 |
| **Res 1** | 609,788 km² | 418 km | Continental | **Z2 – Z3** | ~30 – 100 |
| **Res 2** | 86,801 km² | 158 km | Sub-Continental | **Z3 – Z4** | ~50 – 200 |
| **Res 3** | 12,393 km² | 59.8 km | State / Province | **Z5 – Z6** | ~100 – 400 |
| **Res 4** | 1,770 km² | 22.6 km | Metropolitan Area | **Z7 – Z8** | ~200 – 600 |
| **Res 5** | 252.9 km² | 8.54 km | County / Large City | **Z8 – Z9** | ~300 – 900 |
| **Res 6** | 36.13 km² | 3.23 km | Municipal / Urban District | **Z10 – Z11** | ~400 – 1,200 |
| **Res 7** | 5.16 km² | 1.22 km | Neighborhood / Watershed | **Z11 – Z12** | ~500 – 1,500 |
| **Res 8** | 0.737 km² (73.7 ha) | 461 m | City Block | **Z13 – Z14** | ~600 – 1,800 |
| **Res 9** | 0.105 km² (10.5 ha) | 174 m | Parcel / Intersection | **Z14 – Z15** | ~700 – 2,200 |
| **Res 10** | 0.015 km² (1.5 ha) | 65.9 m | Building Footprint / Lot | **Z16 – Z17** | ~800 – 2,500 |

### Other grids

A5, S2 and HEALPix are aperture-4 hierarchies like the tile pyramid itself, so each resolution
maps to the zoom of the same number, capped at 24 (`GridSpec::zoom`; `grid_res_to_zoom`,
`zooms_for_grid_res`). A tile then holds roughly 15 A5 cells or 6 S2 cells. The exports write
the grid's own properties (`a5_index` / `a5_hex`, `s2_index` / `s2_hex`, ...) and its cell
geometry. Every PMTiles exporter takes the grid: `--grid` in the CLI, `{grid}_raster_to_pmtiles`
in DuckDB, `grid=` in Python, and the cell columns of a `COPY` in SedonaDB. See
[Grids](grids.md).

### Zooms between resolutions

An archive holds a tile at every zoom from 0 to the last one of its finest resolution. Below the
coarsest resolution's own zooms the tiles hold its aggregated parents. When resolutions are
skipped, each one also serves the zooms up to the start of the next finer one: with `-r 5,8`,
resolution 5 covers Z8 – Z12 and resolution 8 starts at Z13. Tables exported to PMTiles fill
those gaps in the same way, but have no tiles below the coarsest resolution's zooms.

A large cell covers many small tiles at those zooms, so widely spaced resolutions make large
archives: `-r 5,11` over 1 by 20 degrees writes about 1.9 million tiles. The export holds only
the cells for them, in buffers that spill to temporary files, and builds the tiles in small
batches at the end, so memory does not grow with their number.

Tiles of the other zooms wait in memory until no cell can reach them any more. Once they take
more than about 256 MiB, as for a fine resolution over a wide area, the export sorts their cells
in temporary files too. The archive is the same, and an export just past that limit takes a
little longer. Leave free space in the temporary directory for the cells and the tiles.

## Exporting Any H3 Table

Rasters stream into tiles north to south, so a tile can be written as soon as the scan passes
its southern edge. Arbitrary H3 tables have no such order. Two routes write them to PMTiles:

* **SQL (DuckDB 2.0 build)**: `COPY (SELECT cell, ...) TO 'out.pmtiles' (FORMAT pmtiles)` writes
  any query, with `min_zoom`/`max_zoom` filters and an optional `memory_budget_mb`. See the
  [reference](sql-api-reference.md#copy-to-pmtiles-copy-query-to-path-format-pmtiles--duckdb-20-build).
  For a Parquet file on any DuckDB version, `h3_parquet_to_pmtiles` also works.
* **Rust**: `PmtilesTiler::export_features(grid, features, path)` takes `CellFeature`s in any order and interprets their `cell_id` values using the supplied `GridKind`.
  `pmtiles::ExternalFeatureExport` is the same exporter with a custom memory budget, spill
  directory, and output (`finish_into` streams to any `std::io::Write`).

Both sort the cells by latitude first. Input beyond the memory budget (256 MiB by default) is
written to temporary files as sorted runs and merged, and each tile is written out once the merge
has passed it. Memory therefore stays near the budget plus one latitude band of open tiles,
whatever the input size. The sort order is fixed (latitude, then H3 index), so the archive is
byte-for-byte the same whether or not it spilled.

### Zoom bands for H3 tables

A table can hold any mix of resolutions, so its exports give each resolution present a band of
zooms instead of one zoom (`pyramid::zoom_bands_for_resolutions`, or
`zoom_bands_for_grid_resolutions` for any grid; the table's grid comes from its cell column's
name, such as `s2_index`). A band starts where the
resolution's band in the raster tilers starts (`zooms_for_h3_res`) and runs to the zoom before
the next finer resolution present starts. The finest resolution fills its whole band. The bands
cover every zoom between the coarsest and finest resolution:

| Resolutions present | Bands |
| :--- | :--- |
| 0–5 | res 0: z0–1, res 1: z2–3, res 2: z4, res 3: z5, res 4: z6–7, res 5: z8–9 (the raster tilers' bands) |
| 2, 4, 8 | res 2: z4–5, res 4: z6–12, res 8: z13 |
| 8 | res 8: z13 |

Zooms below the coarsest resolution's band are left empty: a table's properties are arbitrary,
so there is nothing to aggregate into parent cells the way the raster tilers do. A cell is
written once per zoom in its band, so archives grow with the band widths. `COPY`'s `min_zoom` and
`max_zoom` clip the bands as well as filtering rows.

## Cell Geometry in Vector Tiles

Each feature's exterior ring has positive area in tile coordinates, as MVT 2.1 requires.
Cells crossing the antimeridian are drawn on the tile's side of the seam (in the z0 world tile,
on both sides). The two pole cells are polar caps closed along the map's top or bottom edge;
at fine resolutions they lie wholly beyond Web Mercator's ±85.05° limit and flatten onto that
edge. See [cell geometry](sql-api-reference.md#cell-geometry).

A pole cell's vertices span every longitude, so at fine zooms its tile range is the whole
width of the map (millions of tiles per cell). Tiling skips a cell at any zoom where it would
cover more than 65,536 tiles (`pyramid::MAX_TILE_OPS_PER_CELL_ZOOM`); it stays present at
coarser zooms. `pyramid::for_each_cell_tile_mercator` returns the number of tiles it emitted,
`0` for a skipped cell. Raster and table exporters record skipped `(cell, zoom)` pairs as
`cells_over_tile_cap` in the archive metadata when the count is greater than zero; the Rust
feature and Parquet exporters also return it as `PmtilesExportSummary::capped_cells`. A wide
gap between resolutions can also trigger the cap for nonpolar cells and leave a zoom empty.

## PMTiles v3 Leaf Directory Architecture

For massive multi-resolution archives containing tens of thousands or millions of vector tiles, dggs_stream automatically constructs **PMTiles v3 Leaf Directories**:
* **16 KB Root Fetch Budget**: The PMTiles v3 specification specifies that web clients (e.g. `pmtiles.js`) fetch only the first 16 KB (bytes 0 to 16383) during initialization to retrieve the archive header and root directory index.
* **4,096-Entry Leaf Chunks**: When tile counts exceed a single directory block, directory entries are partitioned into compressed leaf directory blocks (~4 to 8 KB each). The root directory retains lightweight pointer entries (`run_length = 0`, pointing to leaf byte offsets and lengths).
* **Root Always Fits**: `pmtiles::writer::build_directories(entries, max_root_bytes)` chooses the layout. If the compressed root of leaf pointers would exceed 16,257 bytes (about 30 million tiles), the leaf size grows in 20% steps until it fits, as go-pmtiles does; an archive whose root cannot fit fails instead of writing an out-of-spec root.
* **Instant Scalability**: Compressed root directories remain under 150 bytes regardless of dataset size (e.g., 60,000+ tiles compressed from 87 KB down to 122 bytes), ensuring instantaneous startup and sub-millisecond viewport tile lookups.

## Embedded Multi-Resolution Statistical Metadata (`resolution_stats`)

The archive metadata includes a `grid` field (`h3`, `a5`, `s2`, or `healpix`). For an exact cell ID in a JavaScript client, read the grid’s hex-string property, such as `s2_hex`.

dggs_stream automatically embeds rich statistical envelopes across all pyramid levels directly inside the PMTiles JSON metadata:
```json
{
  "resolution_stats": {
    "5": {
      "cell_count": 512,
      "zooms": [5, 6],
      "mean": { "min": 12.4, "max": 892.1, "avg": 341.2 },
      "avg_purity": 0.942,
      "distinct_classes": { "min": 1, "max": 8, "avg": 1.4 }
    }
  }
}
```
`zooms` lists the zooms whose tiles hold that resolution's own cells. The zooms below the coarsest requested resolution hold its aggregated parent cells, which belong to no entry. The averages count only cells with data, not the empty ones that `--nodata-policy emit` adds. Those parents can be far larger than the data (a resolution-0 H3 cell spans tens of degrees), so the bounds are split:

* The header bounds cover the parents too, so map clients that skip tiles outside the source bounds, as MapLibre does, still load every overview tile.
* `data_bounds` in the metadata, `[min_lon, min_lat, max_lon, max_lat]`, covers the requested-resolution cells only (`min_lon > max_lon` when it crosses the antimeridian). The header center is its midpoint. The viewer fits its camera to `data_bounds`, and to the header bounds when an archive has none.

Archives with ground-area statistics (`retained_area_m2` and the columns beside it) also carry a
`ground_area` object, `{"weighting": "ground_area", "units": {"retained_area_m2": "m2",
"area_weighted_sum": "value*m2", ...}}`. GeoParquet files written by `parquet --ground-area`
hold the same object under the footer key `dggs_stream:ground_area`.

This enables client applications to adaptively normalize color ramps, configure dynamic slider bounds, and inspect cross-resolution aggregation metrics without downloading raw feature data.

## What Can You Do With a `.pmtiles` File?

| Use Case | How |
| :--- | :--- |
| **Host a serverless web map** | Upload to Amazon S3, Cloudflare R2, Google Cloud Storage, or GitHub Pages. No tile servers, no Docker, no infrastructure. |
| **View offline** | Drag and drop into the [Hexagon Studio](../pmtiles_viewer/README.md) web viewer — works entirely client-side with no server or network connection. |
| **Embed in dashboards** | Add as a MapLibre GL JS vector source. Embedded `resolution_stats` auto-calibrate color ramps and slider bounds. |
| **Share with stakeholders** | Email or Slack a single file. Recipients open it in any PMTiles-compatible viewer. |
| **Version your maps** | `.pmtiles` files are immutable snapshots — ideal for Git LFS, S3 versioning, or CI/CD artifact pipelines. |

**Supported clients**: [MapLibre GL JS](https://maplibre.org/), [Mapbox GL JS](https://www.mapbox.com/), [Kepler.gl](https://kepler.gl/), [Protomaps](https://protomaps.com/), [Deck.gl](https://deck.gl/), and [Felt](https://felt.com/).

## End-to-End Walkthrough: GeoTIFF to Live Web Map

### Step 1 — Aggregate the Raster into PMTiles

```sql
SELECT * FROM h3_raster_to_pmtiles(
    'nlcd_landcover_2021.tif',
    'landcover.pmtiles',
    min_resolution := 5,
    max_resolution := 8,
    categorical := true,
    sampling := 'rgss'
);
```

Without DuckDB (default `center` sampling):

```bash
dggs-stream-cli pmtiles nlcd_landcover_2021.tif -c -r 5,6,7,8 -o landcover.pmtiles
# or: python -c "import dggs_stream; dggs_stream.raster_to_pmtiles('nlcd_landcover_2021.tif', 'landcover.pmtiles', [5, 6, 7, 8], categorical=True)"
```

### Step 2 — Upload to Cloud Storage

```bash
# Amazon S3
aws s3 cp landcover.pmtiles s3://my-maps-bucket/landcover.pmtiles

# Cloudflare R2
wrangler r2 object put my-maps-bucket/landcover.pmtiles --file landcover.pmtiles

# Or simply commit to a GitHub Pages repository
```

### Step 3 — Display in MapLibre GL JS

```javascript
import { Protocol } from 'pmtiles';
import maplibregl from 'maplibre-gl';

let protocol = new Protocol();
maplibregl.addProtocol('pmtiles', protocol.tile);

const map = new maplibregl.Map({
    container: 'map',
    style: 'https://demotiles.maplibre.org/style.json',
    center: [-122.4, 37.7],
    zoom: 10
});

map.on('load', () => {
    map.addSource('h3_raster', {
        type: 'vector',
        url: 'pmtiles://https://my-maps-bucket.s3.amazonaws.com/landcover.pmtiles'
    });
    map.addLayer({
        id: 'dggs_cells_layer',
        type: 'fill',
        source: 'h3_raster',
        'source-layer': 'dggs_cells',
        paint: {
            'fill-color': [
                'interpolate', ['linear'], ['get', 'mean'],
                0, '#2b83ba',
                500, '#abdda4',
                1500, '#fdae61',
                3000, '#d7191c'
            ],
            'fill-opacity': 0.75,
            'fill-outline-color': 'rgba(255, 255, 255, 0.2)'
        }
    });
});
```

That's it — GeoTIFF to interactive, zoomable web map in three steps.

---

## PMTiles Grid Studio Web Viewer

dggs_stream includes a browser-based visual exploration studio for inspecting continuous and categorical H3 vector pyramids. It runs entirely client-side via MapLibre GL JS with HTTP byte-range streaming or offline drag-and-drop.

<img src="../assets/viewer_kauai_dem_zoom.webp" width="800" alt="The studio zooming into an H3 elevation pyramid of Kauai built from the 30 m Copernicus DEM: resolution-6 hexagons covering the island give way to resolution 7 and then resolution 10 over Waimea Canyon, the cells extrude into 3D columns while the camera pulls back and rotates, and hovering one cell shows its mean, sum, min, max, pixel count and standard deviation.">

*One archive, five resolutions: each zoom band serves the H3 resolution in the [mapping above](#h3-resolution-to-pmtiles-zoom-level-mapping), and the legend's color ramp re-calibrates from the archive's [`resolution_stats`](#embedded-multi-resolution-statistical-metadata-resolution_stats) at each one. Elevation: Copernicus DEM GLO-30, © DLR e.V. 2010–2014 and © Airbus Defence and Space GmbH 2014–2018, provided under COPERNICUS by the European Union and ESA; all rights reserved.*

> 📖 **Full viewer documentation** — See [pmtiles_viewer/README.md](../pmtiles_viewer/README.md) for launch methods, data schemas, studio controls, and features.

---

<!-- page-nav: written by scripts/docs_nav.py; edit the page list there -->

[← Optimal Raster Formats](optimal-raster-format.md) · [Back to README](../README.md) · [Stream Processors →](stream-processors.md)
