# PMTiles Grid Studio

[← Back to README](../README.md) · [PMTiles v3 Technical Details](../docs/pmtiles.md)

A lightweight, GPU-accelerated web studio built on [MapLibre GL JS](https://maplibre.org/) and the [PMTiles v3 specification](https://github.com/protomaps/PMTiles) for visual inspection of multi-resolution H3, A5, S2, and HEALPix vector tile pyramids.

<img src="../assets/viewer_kauai_dem_zoom.webp" width="800" alt="The studio zooming into an H3 elevation pyramid of Kauai built from the 30 m Copernicus DEM: resolution-6 hexagons covering the island give way to resolution 7 and then resolution 10 over Waimea Canyon, the cells extrude into 3D columns while the camera pulls back and rotates, and hovering one cell shows its mean, sum, min, max, pixel count and standard deviation.">

*Kauai elevation as a continuous H3 pyramid (resolutions 6–10). The legend's ramp re-calibrates at each resolution, the HUD tracks zoom, active resolution and pitch, and 3D extrusion scales each cell by its mean.*

![Three views of the Kauai pyramid: the whole island at resolution 6, resolution-10 cells over Waimea Canyon at zoom 15.4, and resolution-7 cells extruded in 3D with one cell's statistics shown on hover.](../assets/viewer_kauai_dem_triptych.webp)

![The same three views of a categorical pyramid of ESA WorldCover land cover over Kauai: majority classes in the built-in WorldCover palette at resolutions 6 and 10, then extruded by majority fraction with the hover showing the dominant class, its purity, distinct classes, Shannon entropy and pixel count.](../assets/viewer_kauai_worldcover_triptych.webp)

*Left to right: overview, finest resolution, 3D extrusion with the hover readout. Top: Kauai elevation. Bottom: 10 m ESA WorldCover 2021 as a categorical pyramid in the built-in WorldCover palette; open water (class 80) is NoData, so the ocean drops out. Copernicus DEM GLO-30: © DLR e.V. 2010–2014 and © Airbus Defence and Space GmbH 2014–2018, provided under COPERNICUS by the European Union and ESA; all rights reserved. WorldCover: © ESA WorldCover project 2021 / Contains modified Copernicus Sentinel data (2021) processed by ESA WorldCover consortium, CC BY 4.0.*

### The four grids side by side

<img src="../assets/viewer_grid_compare.webp" width="1000" alt="The same Kauai elevation filmed on four grids in step: H3 hexagons, A5 pentagons, S2 quadrilaterals and HEALPix diamonds, from the west of the island down to fine cells over Waimea Canyon and back out into 3D columns.">

*The same Kauai raster as H3, A5, S2 and HEALPix pyramids, filmed with one camera. Why the cell sizes differ at a given zoom, and a still of the last frame, are in the [main README](../README.md#choosing-a-grid).*

All previews are filmed offline, so no basemap is drawn. Elevation: Copernicus DEM GLO-30, © DLR e.V. 2010–2014 and © Airbus Defence and Space GmbH 2014–2018, provided under COPERNICUS by the European Union and ESA; all rights reserved. To record your own, see [Recording the previews](#recording-the-previews).

## Highlights

- **Zero Backend Services** — Runs entirely client-side via HTTP byte-range queries (`pmtiles.FetchSource`) or 100% offline via drag-and-drop (`pmtiles.FileSource`).
- **Auto-Detects Continuous vs. Categorical** — Dynamically switches between continuous surfaces (elevation, temperature, NDVI) and discrete classifications (land cover, zoning, LANDFIRE fuel models).
- **3D Cell Extrusion** — Extrude cells in WebGL with variable pitch, bearing, and property-based height scaling.
- **Resolution-Adaptive Color Calibration** — Automatically adapts color ramp min/max across pyramid zoom transitions.
- **Built-in Cartographic Colormaps** — Turbo, Viridis, Magma, Plasma, Inferno, Cividis, Spectral, Coolwarm, Thermal, and categorical color tables.
- **LANDFIRE FBFM40 Built-in** — Complete 40-class fire behavior palette with editable labels and live color pickers.
- **Real-Time HUD & Tooltips** — Live viewport coordinates, zoom level, active grid resolution, and cell attribute readouts on hover.

---

## Quickstart

### Docker Compose (Recommended)

```bash
docker compose up viewer          # foreground
docker compose up -d viewer       # detached
```

### Standalone Docker

```bash
docker run --rm -p 8080:8080 -v $(pwd):/app python:3.11-slim python3 -u /app/pmtiles_viewer/server.py 8080 0.0.0.0
```

### Local Python Server

```bash
python3 pmtiles_viewer/server.py 8080
```

The server serves the whole repository, so it listens on this machine only
(`127.0.0.1`) by default. To reach it from other machines, or from outside a container,
pass a host: `python3 pmtiles_viewer/server.py 8080 0.0.0.0`.

### Offline Drag-and-Drop (No Server)

Open `pmtiles_viewer/index.html` directly in your browser. Chrome blocks `fetch()` on `file://` URLs, so use the sidebar dropzone (**📁 Click to select file from disk**) or drag-and-drop any `.pmtiles` file to load it via the browser's native `FileReader` API.

---

**Once running**, open **`http://localhost:8080/pmtiles_viewer/`** (or **`http://localhost:8080/`**).

Enter any PMTiles path relative to the repo root in the sidebar input (e.g., `/data/sample_sf.pmtiles`). The viewer streams only the byte ranges needed for your current viewport — no full-file downloads.

---

## Supported Data Schemas

### Continuous Pyramids

Generated via `h3_raster_to_pmtiles(...)` or the `raster_to_pmtiles` CLI.

| Attribute | Type | Description |
| :--- | :--- | :--- |
| `mean` | Float | Average pixel value in the H3 cell |
| `min` | Float | Minimum pixel value |
| `max` | Float | Maximum pixel value |
| `sum` | Float | Total sum of pixel values |
| `count` | Float | Number of valid (non-NoData) samples |
| `stddev` | Float | Standard deviation of cell values |
| `resolution` | Integer | H3 grid resolution (e.g., 6–10) |

### Categorical Pyramids

Generated from classification rasters (LANDFIRE, ESA WorldCover, NLCD).

| Attribute | Type | Description |
| :--- | :--- | :--- |
| `majority_class` | Integer | Dominant raster category class ID |
| `majority_fraction` | Float | Dominance fraction (0.0 to 1.0) |
| `purity` | Float | Class purity ratio |
| `total_count` | Float | Total valid pixel count in cell |
| `distinct_classes` | Integer | Number of unique classes in cell |

---

## Studio Controls

### Layers (`📂 Data Source & Metric`)

- **Active PMTiles Archive** — Select preloaded demos or enter a custom path.
- **Fit Extent (`🎯`)** — Animate the camera to the dataset bounding box.
- **Colorize Attribute** — Choose which property drives fill colors.
- **Adaptive Scale** — Auto-adjusts thresholds as you zoom across H3 resolutions.
- **Visible Extent Calibration (`👁️`)** — Samples rendered viewport tiles for maximum local contrast.
- **3D Extrusion (`🏢`)** — Toggle volumetric polygons scaled by value or certainty.
- **Opacity & Wireframe** — Control polygon opacity and cell outline visibility.

### Colormaps (`🎨 Palettes & Categorical Styling`)

- **Continuous Palettes** — Turbo, Viridis, Magma, Plasma, Inferno, Cividis, Spectral, Coolwarm.
- **Invert Scale** — Reverse color gradient direction.
- **LANDFIRE Fuel Models** — Interactive table for 40 FBFM40 classes with color swatches and visibility toggles.

### Metadata (`ℹ️ Archive Header & Tile Stats`)

- PMTiles v3 header: min/max zoom, tile compression, layer names, field types.
- Bounding box coordinates.
- Multi-resolution histogram summaries.

### Basemap (`🗺️ Cartography`)

- Switch between dark, light, OpenStreetMap, and satellite backgrounds.

---

## Recording the Previews

`debug/capture.js` films the studio in headless Chromium, with no network, and writes
`<name>_zoom.webp` (a looping animated WebP) and `<name>_triptych.webp` to `assets/`.
`debug/compare.js` films the four Kauai pyramids with one camera path and writes
`viewer_grid_compare.webp` and its last frame, `viewer_grid_compare_still.webp`.
`debug/ladder.js` writes `viewer_pyramid_ladder.webp`, one view per pyramid level.
All three need ffmpeg with libwebp. Each frame is placed with `map.jumpTo` and taken once
the map is idle, so the motion is smooth however slow the software renderer is.

`make_showcase.py` downloads the two Copernicus DEM tiles that cover Kauai (about
6.5 MB, from the public `copernicus-dem-30m` bucket on AWS) and the ESA WorldCover
tile around it (from `esa-worldcover`) into `data/` once, then builds the archives into
`debug/showcase/`:

```bash
cargo build --release -p dggs-stream-cli
python3 pmtiles_viewer/debug/make_showcase.py target/release/dggs-stream-cli
cd pmtiles_viewer/debug && npm ci
node capture.js --bbox -159.80,21.86,-159.28,22.25 --focus -159.66,22.07 --height 3 --name viewer_kauai_dem
node capture.js --file /pmtiles_viewer/debug/showcase/kauai_worldcover_h3.pmtiles --preset worldcover \
  --bbox -159.80,21.86,-159.28,22.25 --focus -159.66,22.07 --name viewer_kauai_worldcover
node compare.js
node ladder.js
```

`capture.js` takes any archive under the repository root, the Hawaii pyramids in `data/` included:

```bash
node capture.js --file /data/CFL_HI_pyramid.pmtiles --bbox -159.825,21.835,-159.255,22.275
```

| Option | Default | Purpose |
|---|---|---|
| `--file` | `showcase/kauai_dem_h3.pmtiles` | Archive path under the repository root |
| `--bbox` | the archive's data extent | Opening view, `minLon,minLat,maxLon,maxLat`. Defaults to the archive's `data_bounds` metadata (its header bounds when absent), so pass it only to frame a different view |
| `--focus` | centre of `--bbox` | `lon,lat` the camera zooms into and hovers |
| `--height` | the studio's slider (250×) | 3D extrusion multiplier; values below the slider's minimum of 10 are allowed (Kauai uses 3) |
| `--preset` | none | Built-in class labels and palette for a categorical archive: `worldcover`, `nlcd`, `landfire_fbfm40` or `corine` |
| `--name` | `viewer_<archive name>` | Output file prefix |
| `--out` | `assets/` | Output directory |
| `--fps` | 12 | Frames per second |
| `--gif` | off | Also write a GIF, about three times the WebP's size |
| `--frames` | a temporary directory | Keep the PNG frames here |

`compare.js` takes `--prefix` (archive path before `<grid>.pmtiles`), `--bbox`, `--focus`, `--deep` (the deepest zoom, shared by all four), `--name`, `--out`, `--fps` and `--frames`; its defaults film west Kauai.
`ladder.js` takes `--file`, `--center` (`lon,lat`), `--zooms` (comma-separated, one view each), `--size` (pixels per square view), `--name` and `--out`.

---

## Directory Structure

```
pmtiles_viewer/
├── index.html        # Single-page MapLibre GL JS + PMTiles Studio
├── server.py         # Python HTTP server with Range and CORS headers
├── README.md         # This file
└── debug/            # Headless browser test and preview recorder
    ├── README.md     # How to run them
    ├── harness.js    # Shared: serves the repo and opens the viewer offline
    ├── test.js       # Playwright test: loads the viewer on the fixture archives
    ├── capture.js    # Records the animated WebP and triptych previews
    ├── compare.js    # Records the four-grid comparison
    ├── ladder.js     # Records one view per pyramid level
    ├── make_fixture.py   # Regenerates the fixtures/ archives with the CLI
    ├── make_showcase.py  # Downloads Kauai DEM and WorldCover, builds the archives the recorders film
    ├── fixtures/     # Small committed PMTiles archives
    └── package.json  # NPM dependencies (playwright, maplibre-gl, pmtiles)
```
