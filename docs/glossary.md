# Glossary

[← Back to README](../README.md)

The terms the documentation uses, in plain words, with a link to where each is covered in
full. New to the project? Start with [Getting Started](getting-started.md).

[Grids and cells](#grids-and-cells) · [Rasters](#rasters) · [Statistics](#statistics) ·
[How pixels become cells](#how-pixels-become-cells) · [Scanning](#scanning) ·
[Points and streams](#points-and-streams) · [Files and maps](#files-and-maps)

## Grids and cells

**DGGS (discrete global grid system).** A way of dividing the whole Earth into cells, at many
levels of detail, each cell with a fixed ID. dggs_stream supports four: H3, A5, S2 and HEALPix.
[Choosing a grid](../README.md#choosing-a-grid)

**Cell.** One piece of a grid: a hexagon in H3, a pentagon in A5, a quadrilateral in S2 and a
diamond in HEALPix. Every output row describes one cell.

**Cell ID.** The number that names a cell, such as `613726362466779135`, or the same number in
hexadecimal (`88464e0001fffff`). The same place always gets the same ID, so data from different
sources can be joined on it. Columns are named after the grid: `h3_index` and `h3_hex`,
`s2_index` and `s2_hex`, and so on. [Cell ids and their types](grids.md#cell-ids-and-their-types)

**Resolution** (H3 and A5), **level** (S2), **depth** (HEALPix). How fine the cells are. Each step
finer makes cells about 4 times smaller, 7 for H3. `auto` picks the resolution whose cells are
about the size of a pixel. [Automatic resolution](grids.md#automatic-resolution)

**Parent and children.** The larger cell a cell sits in, one or more levels coarser, and the
smaller cells inside it. In S2 and HEALPix the children cover the parent exactly; in H3 and A5
only approximately.

**Compaction.** Replacing a full set of children by their parent, so uniform areas take fewer,
larger cells. DuckDB only. [Compaction](transfer-modes.md#compaction)

**Polygon fill (polyfill).** Finding the cells that cover a polygon, with a rule for cells on
its edge: their center inside, any overlap, or fully inside.
[Polygon fill](grids.md#polygon-fill)

## Rasters

**Raster.** A map stored as a grid of pixels, such as an elevation model, a satellite image or
a land cover map.

**Band.** One layer of values in a raster. A color image has three bands; an elevation map has
one.

**GeoTIFF.** The usual file format for rasters, with the map's location and projection stored
in the file.

**COG (Cloud-Optimized GeoTIFF).** A GeoTIFF laid out in tiles so that a program can read just
the part it needs over HTTP or from S3, without downloading the file.
[Optimal Raster Formats](optimal-raster-format.md)

**Mosaic.** Several raster files read as one, such as the tiles of a national elevation model.

**NoData.** The value a raster uses for "no measurement here", such as the ocean in an
elevation map. NoData pixels are skipped by default.
[NoData policy and rounding](scan-options.md#nodata-policy-and-rounding)

**CRS (coordinate reference system), projection.** How a raster's pixel positions relate to
places on Earth. `EPSG:4326` is plain latitude and longitude; others, such as UTM or Albers,
flatten the Earth onto a plane. dggs_stream converts every pixel to latitude and longitude
itself. [CRS & Projections](crs-and-projection.md)

**Scale and offset.** Factors some rasters store to turn their raw integers into real units,
such as `value × 0.01` for temperatures; applied automatically.

## Statistics

**Continuous.** Rasters of measurements, such as height, temperature or population density.
Each cell gets `mean`, `min`, `max`, `sum`, `stddev` (standard deviation, a measure of spread
such as terrain ruggedness) and `count`.

**Categorical.** Rasters of classes, such as land cover, where each number is a class code
rather than an amount. Each cell gets its majority class and the share of every class.

**Majority class and purity.** The most common class in a cell (`majority_class`) and the share
of the cell it covers (`majority_fraction`). A purity of 1 means the cell holds one class only.

**Shannon entropy.** How mixed the classes in a cell are: 0 for a single class, higher for many
classes in similar amounts. A measure of landscape fragmentation.

**Count.** How many pixels went into a cell. It can be fractional where pixels on a cell's edge
are split between the cells they overlap.

**Quantiles.** Values such as the median (`p50`) or 90th percentile (`p90`) of a cell's pixels.

**Ground area.** Weighting each pixel by its true area on the ground in square meters, rather
than counting every pixel the same. Matters for latitude-longitude rasters, whose pixels shrink
toward the poles. [Ground-area overlay](transfer-modes.md#ground-area-overlay-ground_area)

## How pixels become cells

**Transfer mode.** The rule for turning pixels into cell values.
[Transfer Modes](transfer-modes.md)

- **`assign_centers`.** Each pixel goes to the cell that holds its center. Fast; suited to
  cells larger than the pixels.
- **`interpolate`.** Each cell takes the value at its center, interpolated from nearby pixels.
  Suited to cells smaller than the pixels.
- **`overlay`.** Each cell takes the pixels it overlaps, weighted by how much of each pixel is
  inside. The most exact at cell edges.
- **`auto`.** Picks one of the above from the size of the cells compared with the pixels.

**Mass preservation.** An overlay option that splits each pixel's value among its cells so the
totals add up exactly, for amounts such as population counts.
[Mass-preserving](transfer-modes.md#mass-preserving-mass_preserve)

**Super-sampling.** Taking several sample points in each pixel or cell in place of one, for
smoother results at cell edges. [Super-Sampling](super-sampling.md)

## Scanning

**Scan.** One pass through a raster that produces cells. dggs_stream reads the raster from north
to south, a strip at a time. [How It Works](../README.md#how-it-works)

**Horizon and eviction.** Once the scan has passed a cell's southern edge, no later pixel can
reach it, so the cell is finished and sent on ("evicted"). This keeps memory to the band of
cells under the scan. [Engineering Architecture](engineering.md)

**Memory budget and spilling.** The memory open cells may use (64 MiB by default). Past it,
partial results are written to temporary files ("spilled") and combined at the end.

**Pushdown.** Passing a filter, such as a bounding box, into the scan so that parts of the
raster outside it are never read.

**Partial state.** A cell's statistics in a compact form that can be merged with another
partial state for the same cell, so separate pieces of work add up to the same answer as one.

**Partitioned scan.** Splitting a large raster between many workers, each scanning a part and
writing partial states, then merging them.
[Partitioned scans](../README.md#partitioned-scans-distributed-workers)

**Engine.** A tool dggs_stream runs inside: DuckDB, Python and Polars, PostgreSQL, DataFusion
and SedonaDB, Spark, the command line or Rust. All of them share one core, so they give the
same cells. [Engines](../README.md#engines)

## Points and streams

**Point aggregation.** Putting points, such as GPS fixes or sensor readings, onto cells and
summarizing each cell. [Beyond Rasters](../README.md#beyond-rasters)

**Accuracy spread.** Spreading a point over the cells within its accuracy radius, rather than
putting it all in one cell. [Accuracy Spread](stream-processors.md#2-accuracy-spread-fractions-per-cell)

**Event-time window.** A slice of time, such as every 5 minutes, by the time each point was
recorded rather than when it arrived. *Tumbling* windows follow one another, *sliding* windows
overlap, and *session* windows close after a gap with no points.

**Lateness and watermark.** How long a window stays open for points that arrive late, and the
running time up to which all windows are treated as complete.

**k-anonymity roll-up.** Merging cells with fewer than *k* points into larger cells before data
is shared, so no small cell identifies a few people.
[Privacy-preserving maps](stream-processors.md#worked-example-privacy-preserving-mobility-and-signal-maps)

## Files and maps

**Parquet and GeoParquet.** A columnar file format read by most data tools. GeoParquet adds each
cell's outline as a geometry column and metadata that GIS tools understand.

**WKB (well-known binary).** A standard binary encoding of shapes. The `wkb` and `geometry`
columns hold each cell's outline in it.

**PMTiles.** A single-file format for web maps that a browser reads directly from any web host
or object store, with no tile server. dggs_stream writes several resolutions into one file, so a
map shows large cells zoomed out and small ones zoomed in.
[PMTiles & Multi-Resolution](pmtiles.md)

**Zarr.** A format for large arrays with named dimensions, such as temperature by time and place.
An array is kept as many small compressed chunks with JSON metadata beside them, so a program can
read one region or period from a disk or cloud storage without the rest. dggs_stream reads
climate cubes from it, and can write them back regridded to cells.
[Climate cubes to Zarr pyramids](../README.md#climate-cubes-to-zarr-pyramids)

**Pyramid.** The same data at several resolutions, so a program can read coarse cells for an
overview and fine ones for detail. A PMTiles file holds one in a single file; a Zarr pyramid is
one Zarr store per level.

**MVT (Mapbox Vector Tiles).** The format of the map tiles inside a PMTiles file.

**PMTiles Grid Studio.** The map viewer in this repository for looking at PMTiles files of
cells. [PMTiles Grid Studio](../pmtiles_viewer/README.md)

---

<!-- page-nav: written by scripts/docs_nav.py; edit the page list there -->

[← Worked Examples](worked-examples.md) · [Back to README](../README.md) · [Grids →](grids.md)
