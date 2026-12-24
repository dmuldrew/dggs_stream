# Viewer browser test

`npm test` loads `../index.html` in headless Chromium and checks that the viewer
reads an archive the CLI wrote:

1. `server.py` serves the repository on a free local port.
2. The viewer opens each fixture in `fixtures/` (`?file=...`).
3. The test waits until cells render, then checks that the fill layer uses the
   archive's declared vector layer (`vector_layers[0].id`, `dggs_cells`), that the
   viewer opened at the data's extent (on `terrain_sparse.pmtiles`, at the nearest
   zoom with tiles; on `dateline.pmtiles`, near 180° rather than on the whole world), that the rendered cells carry a numeric `mean`, and that the
   page logged no errors.
4. On `classes.pmtiles` it checks that class 0 is drawn, that the legend and the class
   chips show the map's colors, and that the labels of a Landfire archive do not stay
   for the next one. In categorical mode, `terrain.pmtiles` must show `-` for the class
   statistics it does not have.

The page's CDN scripts (MapLibre GL JS 4.7.1 and PMTiles 3.2.0, the versions
`index.html` pins) are served from `node_modules`, basemap tiles get a blank tile and
other external requests are refused, so the test needs no network once packages are
installed.

```bash
cd pmtiles_viewer/debug
npm ci
npx playwright install chromium   # skip if CHROMIUM_PATH points at a Chromium binary
npm test
```

Environment variables:

| Variable | Default | Purpose |
|---|---|---|
| `CHROMIUM_PATH` | Playwright's own Chromium | Chromium binary to launch |
| `PYTHON` | `python3` | Interpreter for `server.py` |
| `VERBOSE` | unset | Show `server.py`'s request log |

CI runs the test (job *PMTiles viewer browser test*) when `pmtiles_viewer/**` changes.

## Fixtures

The first three are continuous H3 pyramids over a synthetic 256×256 float32 terrain
(about 0.1°):

- `fixtures/terrain.pmtiles` (about 150 KB): resolutions 7–9.
- `fixtures/terrain_sparse.pmtiles` (about 120 KB): resolutions 5 and 9, so it has
  tiles at zooms 0–9 and 14 only. The raster's extent fits at about zoom 11, where
  there are none.
- `fixtures/dateline.pmtiles` (about 210 KB): resolutions 7–9 over the same terrain
  moved across the antimeridian near Fiji (179.95° to −179.95°), so its `data_bounds`
  wrap (`west > east`).
- `fixtures/classes.pmtiles` (about 30 KB): a categorical pyramid at resolutions 7 and 8
  over vertical bands of the classes 0, 10, 20 and 30.

All but the dateline one are near San Francisco.

Regenerate them after changing the PMTiles writer's layout or properties:

```bash
cargo build -p dggs-stream-cli
python3 pmtiles_viewer/debug/make_fixture.py target/debug/dggs-stream-cli
```

`make_fixture.py` needs only the Python standard library.

## Preview recorder

`capture.js`, `compare.js` and `ladder.js` use the same offline setup (`harness.js`) to
record the animated WebP, triptych, grid-comparison and pyramid-ladder previews in
`assets/`. `make_showcase.py` downloads the Copernicus DEM and ESA WorldCover tiles over
Kauai into `data/` and builds the archives
they film (into `showcase/`, which git ignores). See
[Recording the Previews](../README.md#recording-the-previews).
