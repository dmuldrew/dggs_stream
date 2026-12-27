# Grids: H3, A5, S2 and HEALPix

[← Back to README](../README.md)

`dggs_stream` indexes raster pixels onto four discrete global grids. They all go through the
same pipeline, but their cells, resolutions and cell ids differ. Every engine supports
every grid.

| Grid | Cells | Resolutions | Base cells | Aperture | Equal area | Cell id |
| :--- | :--- | :--- | ---: | ---: | :---: | :--- |
| `h3` (default) | Uber H3 hexagons (12 pentagons per resolution) | 0–15 | 122 | 7 | no | H3 index |
| `a5` | A5 dodecahedral pentagons | 0–30 | 12 | 4 (from resolution 2) | yes | A5 cell id |
| `s2` | Google S2 cube-face quadrilaterals | levels 0–30 | 6 | 4 | no | S2 cell id |
| `healpix` | HEALPix quadrilaterals, nested scheme | depths 0–29 | 12 | 4 | yes | NUNIQ `4 * 4^depth + nested_pixel` |

The resolution scales don't line up across grids: "resolution 9" is a different cell size on
each one. To ask for the same cell size on any grid, use [`auto`](#automatic-resolution).

![Four-panel local comparison of H3, A5, S2 and HEALPix. Top of each panel shows parent-to-child nesting: H3 has 7 rotated hexagons that extend slightly past the parent boundary (approximate), A5 has 4 equal-area pentagons overlapping the parent boundary (approximate), S2 divides into 4 exact cube-face quads linked by a Hilbert curve, and HEALPix divides into 4 exact equal-area diamonds along an iso-latitude ring. Bottom of each panel shows neighbors: H3 has 6 equidistant edge neighbors, A5 has 5 edge-sharing neighbors in an equal-area pentagonal tiling, and S2 and HEALPix each have 4 edge neighbors plus 4 corner-only neighbors.](../assets/grid_nesting_neighbors.svg)

## A5 index version

A5 uses the 1.0 cell-ID system. IDs generated with A5 0.x can refer to different cells
under 1.0, even when they pass validation. Rebuild raster aggregates and polygon indexes
from their source data together before joining them. To keep existing aggregates, migrate
each stored 0.x ID explicitly with the upstream Rust `a5::migrate(old_id)` function and
regenerate any geometry or archive derived from the IDs. Apply migration only to known
0.x data, because the ID itself carries no version. This project does not automatically
migrate imported IDs.

## Choosing a grid in each engine

| Engine | How to pick the grid |
| :--- | :--- |
| DuckDB | `grid := 's2'` on `raster_to_cells` (or on any table function) and a trailing grid argument on the scalar helpers (`cell_to_lat(cell, 's2')`, `lonlat_to_cell(lon, lat, res, 's2')`, ...), as in Python; or the per-grid functions (`s2_raster_continuous_aggregate`, `healpix_lonlat_to_cell`, ...) |
| PostgreSQL | Per-grid functions: `{grid}_raster_continuous_aggregate`, `{grid}_raster_categorical_aggregate`, `{grid}_auto_resolution` and the scalar set |
| Python / Polars | `grid=` on `scan_raster`, `read_raster` / `raster_to_cells`, `merge_partials`, the exporters and the scalar helpers (`lonlat_to_cell`, `cell_to_parent`, `polygon_to_cells`, ...); `GRIDS` maps each grid to its finest resolution |
| DataFusion / SedonaDB | `{grid}_raster_{continuous,categorical}_aggregate`, or a grid-name argument (`'s2'`) on any table function; `with_grid(GridKind::S2)` on the providers; per-grid scalar UDFs under DuckDB's names |
| Apache Spark | `grid` on the `dggs_stream` data source or `dggs_stream.spark.read`. Both merge APIs infer the grid from the index column. |
| CLI | `--grid h3\|a5\|s2\|healpix`; `-r` is checked against that grid's range |
| Rust (`dggs-stream-core`) | `MultiResolutionConfig::with_grid(GridKind::S2)`; `scalar_ops::grid_*` helpers |

The output always names its cell columns after the grid: `h3_index` / `h3_hex`, `a5_index` /
`a5_hex`, `s2_index` / `s2_hex`, `healpix_index` / `healpix_hex`.

## Cell ids and their types

Every cell id is a 64-bit unsigned integer. The `*_hex` columns and the `{grid}_to_string`
functions write it as lowercase hexadecimal without leading zeros; `string_to_{grid}` reads
that form back.

- **DuckDB, Arrow, Polars, DataFusion:** `UBIGINT` / `UInt64`.
- **Parquet exports:** A5, S2 and HEALPix index columns are annotated `UINT_64`. H3's stays a
  plain `INT64`, as in every earlier release; H3 ids never use the top bit.
- **PostgreSQL:** there is no unsigned 64-bit type, so ids are `bigint`, the signed reading of
  the same 64 bits. S2 ids on faces 4 and 5, and about half of A5's, are negative there. The
  conversion is lossless, and the hex text is always the unsigned id.
- **[Zarr pyramids](../README.md#climate-cubes-to-zarr-pyramids):** `cell` is the plain nested
  HEALPix index within its level, from 0, as xarray and xdggs expect. Add `4 * 4^level` to get
  the `healpix_index` of the other outputs.

## `GridSpec`: one table of grid properties

Each grid's fixed properties live in one place, `GridKind::spec()` in
[`grid.rs`](../crates/dggs-stream-core/src/grid.rs). Pipeline stages and engine adapters read
the spec instead of matching on the grid:

| Field | Meaning | H3 | A5 | S2 | HEALPix |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `edges` | How edges run between vertices; decides how far south of its vertices a cell can reach | great-circle | curved | great-circle | iso-latitude diamond |
| `poles` | Where the poles sit | inside one cell at every resolution | inside a base cell; finer cells meet there at a vertex | inside a base cell; finer cells meet there at a vertex | always a vertex |
| `row_space_eviction` | Whether cells may be evicted by raster row on Albers rasters | yes | no | no | no |
| `zoom` | PMTiles zoom model | hand-tuned table (1–2 zooms per resolution) | zoom = resolution, at most 24 | zoom = resolution, at most 24 | zoom = resolution, at most 24 |
| `polygon_fill` | Polygon-fill algorithm | `h3o` tiler | `a5` crate | nested descent in lon/lat | nested descent in lon/lat |
| `ids_use_sign_bit` | Whether ids use bit 63 | no | yes | yes | no |

The spec also holds each grid's names, resolution range, base-cell count, aperture,
equal-area flag, the Parquet index annotation, and a bound on how far a cell reaches north or
south of its center (`max_cell_radius_deg`). From that bound it derives
`max_cell_diameter_km`. Per-cell operations are methods of `GridKind`: `cell_at`,
`center_lat_lng`, `boundary_lng_lat`, `parent`, `children_into`, `wgs84_bbox`,
`base_cells_into` and `interior_pole`.

These bounds matter for correctness. The streaming kernel evicts a cell once the scan has
passed the cell's southernmost possible point. That bound comes from the edge model:
- Great-circle edges in the southern hemisphere and A5's curved edges are padded.
- A HEALPix cell's south vertex is already its southernmost point.
- Cells with a vertex on a pole are treated as reaching the pole.

## Automatic resolution

`auto` picks the resolution whose mean cell area is closest, in ratio, to the raster's ground
pixel area, measured at the raster's center through its geotransform and CRS. Because it
targets a size rather than an index, `auto` gives comparable cells on every grid.

![Two ladders of resolutions around one pixel. On S2, A5 and HEALPix, cells grow ×4 per step: for an example raster the rungs are 0.075, 0.3, 1.2 and 4.8 pixels, and auto picks 1.2, which is auto-1. On H3, cells grow ×7 per step: the rungs are 0.086, 0.6, 4.2 and 29 pixels, and auto picks 0.6, which is auto+1. Rungs smaller than a pixel interpolate under transfer = auto; rungs at least a pixel overlay.](../assets/auto_resolution.svg)

Use `auto-finer` for the largest mean cell area at or below the ground pixel area, or
`auto-coarser` for the smallest at or above it. Both select an exact match. If the grid
cannot satisfy the requested bound, the error reports the pixel area and the grid’s mean
cell area range. For mosaics, the finest native tile sets the pixel area. These selectors
work with any transfer mode and with any interface that accepts a resolution string.

`auto+N` and `auto-N` pick a side of the pixel first. `auto+1` is the closest resolution whose
cells are smaller than a pixel (cell area / pixel area below 1), `auto-1` the closest whose cells
are at least pixel-sized (ratio 1 or more; a cell exactly a pixel in size counts as coarse), and
`auto+2`, `auto-2`, ... go one step further on the same side. So `auto+1` never overshoots: if
`auto` already landed on a cell just under a pixel, `auto+1` is that same resolution, not the
next one down. Past the grid's finest or coarsest resolution the choice clamps to it, which
stays on the requested side; if no resolution is on that side at all (cells at the finest
resolution still at least a pixel, or at the coarsest still under one) it is an error.

| Engine | Syntax |
| :--- | :--- |
| CLI | `-r auto`, `-r auto+1` |
| DuckDB | `resolutions := 'auto'` |
| Python | `resolutions="auto"`; `auto_resolution(path, grid=...)` returns the choice |
| DataFusion / SedonaDB | an `'auto'` resolution argument; `ResolutionSpec` in Rust |
| PostgreSQL | `{grid}_auto_resolution(path [, offset [, crs]])` |
| Rust | `dggs_stream_core::resolution` (`ResolutionSpec::parse`, `area_matched_resolution`) |

Apache Spark's `resolutions` option takes integers only.

Pair `auto` with `transfer = "auto"` to have the mode follow the resolution: continuous scans
interpolate at every `auto+N` (cells under a pixel) and overlay at every `auto-N` (cells at
least a pixel); at `auto` it depends on which side the cells landed. Categorical scans overlay
at every offset. Both use the same ratio, but `transfer = "auto"` measures the pixel inside a
`bbox` when there is one, so with a `bbox` far from the raster's center the two can disagree. See
[Transfer Modes](transfer-modes.md#let-the-engine-choose-auto). The CLI reports the chosen
resolution and mode on stderr.

## Poles and the antimeridian

Whether a pole falls inside a cell or on a cell's corner depends on the grid and, for A5 and S2,
on the resolution. The two cases are handled differently, and every grid has cells crossing the
antimeridian:

![Top: north-polar views of each grid. H3 has a hexagon holding the pole at every resolution. A5 has a pentagon centered on the pole at resolution 0 and five cells meeting there from resolution 1. S2 has face 2 holding the pole at level 0 and four cells meeting there from level 1. HEALPix has four cells meeting at the pole at every depth. Bottom: a cell holding a pole is written as a polar cap spanning −180° to 180°; a pole vertex becomes two vertices joined along 90°; a cell crossing ±180° is split into two pieces and its bounding box has min_lon greater than max_lon.](../assets/poles_antimeridian.svg)

- **Pole cells.** A pole can sit inside a cell (`GridKind::interior_pole`). That cell's
  bounding box spans every longitude, and its geometry is written as a polar cap.
- **Pole vertices.** A vertex on a pole has no longitude of its own. `boundary_lng_lat` turns
  it into two vertices that run along the pole between the neighboring vertices' meridians,
  so the lon/lat ring still covers the cell. Polygon fills close the ring of a pole-holding
  cell over the full turn before closing it over the pole.
- **A5 near the poles.** Within 0.001° of a pole, A5 points are indexed without the `a5`
  crate's last-cell shortcut. That shortcut could return a stale polar cell
  (`A5_POLE_GUARD_DEG`).
- **Antimeridian.** Bounding boxes of cells that cross ±180° unwrap their longitudes, and
  geometries are split into a `MultiPolygon` at ±180°.

## Polygon fill

`{grid}_polygon_to_cells(geometry, resolution [, containment])` (Python:
`polygon_to_cells(wkb, resolution, containment, grid=...)`) returns the cells of a `POLYGON` or
`MULTIPOLYGON`, sorted and without repeats. The containment modes are the same on every
grid:

| Mode (aliases) | Keeps a cell when |
| :--- | :--- |
| `contains_centroid` (`center`) | the cell's center is inside the polygon |
| `contains_boundary` (`full`) | the whole cell is inside |
| `intersects_boundary` | the cell overlaps the polygon |
| `covers` (`overlapping`) | the cell overlaps the polygon, plus the enclosing cell of a polygon smaller than one cell |

![The same lake-shaped polygon and a tiny islet over a hexagonal grid under each mode. contains_centroid keeps the 25 cells whose centers are inside, missing 17% of the polygon and reaching 5% beyond it. contains_boundary keeps the 17 cells wholly inside, missing 40% and never reaching beyond. intersects_boundary and covers keep all 43 overlapping cells, missing nothing but reaching 53% beyond the edge; only they keep the islet's cell. Below, two polygons sharing an edge: contains_centroid gives each cell to exactly one, while intersects_boundary and covers give 7 edge cells to both.](../assets/polygon_fill_modes.svg)

The modes trade coverage against overshoot, and the sets nest: `contains_boundary` ⊆
`contains_centroid` ⊆ `intersects_boundary` = `covers`. Only the centroid test gives each cell to
exactly one of two polygons that share an edge.

- **H3** uses `h3o`'s tiler, with geodesic containment.
- **A5** uses the `a5` crate.
- **S2 and HEALPix** descend through the grid's 4-ary hierarchy from the base cells and test
  cells against the polygon in lon/lat degrees, the model their geometry is published in.

In full-containment mode, S2, HEALPix and A5 rejoin polygon parts that share an edge at
±180°. The full cell must be covered by the rejoined geometry, including when it crosses
the antimeridian. Holes and gaps remain outside the feature. Any two parts of the same
MultiPolygon that meet along overlapping latitudes at ±180° are joined, whether or not they
began as one cut polygon. For example, two islands that touch at the seam fill as one area,
so cells straddling the shared edge are included.

Polygon fills enforce `POLYGON_TO_CELLS_MAX_CELLS` (10,000,000) and reject oversized
requests using grid-specific estimates. S2 and HEALPix use the original part bounds to
estimate work and prune the descent when filling a rejoined feature.
`H3_POLYGON_TO_CELLS_MAX_CELLS` remains a compatibility alias. Rust APIs are grid-neutral where
behavior spans grids; H3-specific convenience APIs use explicit `h3` names.

## PMTiles zoom levels

Each grid maps its resolutions to Web Mercator zooms through the spec's zoom model:
- **H3** uses a hand-tuned table in which a resolution covers one or two zooms.
- **The aperture-4 grids** (A5, S2, HEALPix) put each resolution at the zoom of the same
  number, capped at 24.

Archives built from pre-indexed tables give each resolution present a band of zooms, so no
zoom between the coarsest and finest resolution is left empty. See
[PMTiles & Multi-Resolution](pmtiles.md).

<img src="../assets/viewer_grid_compare.webp" width="1000" alt="The same Kauai elevation filmed on four grids in step: H3 hexagons, A5 pentagons, S2 quadrilaterals and HEALPix diamonds, from the west of the island down to fine cells over Waimea Canyon and back out into 3D columns.">

*Kauai elevation on each grid in [PMTiles Grid Studio](../pmtiles_viewer/README.md) ([also in the README](../README.md#choosing-a-grid)), one camera for all four. Because the aperture-4 grids serve resolution n at zoom n, cells at the same zoom differ in size by up to about 3× across the grids. Elevation: Copernicus DEM GLO-30, © DLR e.V. 2010–2014 and © Airbus Defence and Space GmbH 2014–2018, provided under COPERNICUS by the European Union and ESA; all rights reserved.*

---

<!-- page-nav: written by scripts/docs_nav.py; edit the page list there -->

[← Glossary](glossary.md) · [Back to README](../README.md) · [Scan Options →](scan-options.md)
