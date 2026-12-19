// Headless browser test of the PMTiles viewer (`pmtiles_viewer/index.html`).
//
// Serves the repository with `pmtiles_viewer/server.py`, opens the viewer on
// each fixture (regenerate with `make_fixture.py`) and checks that it reads the
// archive's metadata, uses its declared vector layer, opens at the data, renders cells
// and logs no errors. The page's CDN scripts are served from this package's node_modules
// (the versions index.html pins), basemap tiles get a blank tile, and every other
// external request is refused, so the test needs no network.
//
//   cd pmtiles_viewer/debug && npm install && npm test
//
// CHROMIUM_PATH selects a Chromium binary (default: Playwright's own); PYTHON the
// interpreter for server.py (default: python3).

'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { REPO, freePort, startServer, launchBrowser, routeOffline } = require('./harness');

const FIXTURES = {
  // Resolutions 7-9 over about 0.1 degrees: fitting to its data_bounds opens near
  // zoom 12. A continental zoom means the viewer fit to the header bounds, which
  // also cover the coarse overview parents of the low zooms.
  '/pmtiles_viewer/debug/fixtures/terrain.pmtiles': (zoom) =>
    assert.ok(zoom >= 10, `opened at zoom ${zoom.toFixed(1)}; fit to the header bounds?`),
  // Resolutions 5 and 9: tiles at zooms 0-9 and 14 only. The extent fits at about
  // zoom 11, so the viewer must step down to zoom 9 rather than open on empty tiles.
  '/pmtiles_viewer/debug/fixtures/terrain_sparse.pmtiles': (zoom) =>
    assert.ok(zoom >= 9 && zoom < 10, `opened at zoom ${zoom.toFixed(1)}; expected zoom 9`),
  // The same terrain across the antimeridian: its data_bounds wrap (west > east). The
  // viewer must open on the data near 180 degrees at a local zoom, not fit the globe.
  '/pmtiles_viewer/debug/fixtures/dateline.pmtiles': (zoom, center) => {
    assert.ok(zoom >= 10, `opened at zoom ${zoom.toFixed(1)}; fit to the whole world?`);
    const lng = ((center.lng + 540) % 360) - 180;
    assert.ok(Math.abs(lng) > 179.8, `opened at longitude ${center.lng}, not near 180`);
    assert.ok(Math.abs(center.lat + 16.75) < 0.2, `opened at latitude ${center.lat}`);
  },
};
const TIMEOUT_MS = 60000;

async function main() {
  for (const fixture of Object.keys(FIXTURES)) {
    assert.ok(fs.existsSync(path.join(REPO, fixture)), `missing fixture ${fixture}; run make_fixture.py`);
  }
  const port = await freePort();
  const server = await startServer(port, Object.keys(FIXTURES)[0]);
  const browser = await launchBrowser();
  try {
    for (const [fixture, checkZoom] of Object.entries(FIXTURES)) {
      await checkFixture(browser, port, fixture, checkZoom);
    }
  } finally {
    await browser.close();
    server.kill();
  }
}

async function checkFixture(browser, port, fixture, checkZoom) {
  const errors = [];
  const page = await browser.newPage({ viewport: { width: 1280, height: 800 } });
  try {
    page.on('console', (message) => {
      if (message.type() === 'error') errors.push(`console: ${message.text()}`);
    });
    page.on('pageerror', (error) => errors.push(`page: ${error.message}`));
    await routeOffline(page);

    await page.goto(`http://127.0.0.1:${port}/pmtiles_viewer/?file=${fixture}`);
    const layer = await page.waitForFunction(
      () => {
        const source = map.getSource('h3_source');
        const fill = map.getLayer('h3_fill');
        if (!source || !fill || !map.loaded()) return null;
        const rendered = map.queryRenderedFeatures({ layers: ['h3_fill'] });
        return rendered.length > 0
          ? {
            sourceLayer: fill.sourceLayer,
            rendered: rendered.length,
            zoom: map.getZoom(),
            center: map.getCenter().toArray(),
          }
          : null;
      },
      null,
      { timeout: TIMEOUT_MS, polling: 250 },
    ).catch(async (error) => {
      const state = await page.evaluate(() => ({
        source: Boolean(map.getSource('h3_source')),
        sourceLayer: map.getLayer('h3_fill')?.sourceLayer ?? null,
        declared: currentMetadata?.vector_layers?.map((l) => l.id) ?? null,
        loaded: map.loaded(),
      }));
      throw new Error(`${fixture}: no cells rendered within ${TIMEOUT_MS} ms: ${JSON.stringify(state)}; errors: ${JSON.stringify(errors)}`, { cause: error });
    });
    const result = await layer.jsonValue();

    // The viewer must use the layer the archive declares, not a hard-coded name.
    const declared = await page.evaluate(() => currentMetadata?.vector_layers?.map((l) => l.id));
    assert.ok(Array.isArray(declared) && declared.length > 0, 'archive metadata has no vector_layers');
    assert.equal(result.sourceLayer, declared[0], 'viewer did not use the declared vector layer');
    assert.ok(result.rendered > 0, 'no cells rendered');
    checkZoom(result.zoom, { lng: result.center[0], lat: result.center[1] });

    // Rendered cells carry the archive's statistics.
    const props = await page.evaluate(
      () => map.queryRenderedFeatures({ layers: ['h3_fill'] })[0].properties,
    );
    assert.ok(Number.isFinite(props.mean), `rendered cell has no numeric mean: ${JSON.stringify(props)}`);

    assert.deepEqual(errors, [], 'the viewer logged errors');
    console.log(
      `ok: ${path.basename(fixture)}: layer ${result.sourceLayer}, ${result.rendered} cells rendered at zoom ${result.zoom.toFixed(1)}`,
    );
  } finally {
    await page.close();
  }
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
