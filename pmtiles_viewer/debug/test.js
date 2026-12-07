// Headless browser test of the PMTiles viewer (`pmtiles_viewer/index.html`).
//
// Serves the repository with `pmtiles_viewer/server.py`, opens the viewer on
// `fixtures/terrain.pmtiles` (regenerate with `make_fixture.py`) and checks that it
// reads the archive's metadata, uses its declared vector layer, renders cells and logs
// no errors. The page's CDN scripts are served from this package's node_modules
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
const net = require('node:net');
const path = require('node:path');
const { spawn } = require('node:child_process');
const { chromium } = require('playwright');

const REPO = path.resolve(__dirname, '..', '..');
const FIXTURE = '/pmtiles_viewer/debug/fixtures/terrain.pmtiles';
const TIMEOUT_MS = 60000;
// 1 x 1 transparent PNG, for basemap tiles.
const BLANK_PNG = Buffer.from(
  'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==',
  'base64',
);

const LOCAL = {
  'unpkg.com/maplibre-gl@4.7.1/dist/maplibre-gl.js': ['maplibre-gl/dist/maplibre-gl.js', 'application/javascript'],
  'unpkg.com/maplibre-gl@4.7.1/dist/maplibre-gl.css': ['maplibre-gl/dist/maplibre-gl.css', 'text/css'],
  'unpkg.com/pmtiles@3.2.0/dist/pmtiles.js': ['pmtiles/dist/pmtiles.js', 'application/javascript'],
};

function freePort() {
  return new Promise((resolve, reject) => {
    const server = net.createServer();
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      server.close(() => resolve(port));
    });
    server.on('error', reject);
  });
}

async function startServer(port) {
  const python = process.env.PYTHON || 'python3';
  // Loopback only: the server exposes the whole checkout.
  const server = spawn(python, [path.join(REPO, 'pmtiles_viewer', 'server.py'), String(port), '127.0.0.1'], {
    cwd: REPO,
    stdio: ['ignore', 'ignore', process.env.VERBOSE ? 'inherit' : 'ignore'],
  });
  process.on('exit', () => server.kill());
  const deadline = Date.now() + 15000;
  for (;;) {
    try {
      const response = await fetch(`http://127.0.0.1:${port}${FIXTURE}`, { method: 'HEAD' });
      if (response.ok) return server;
    } catch (_) {
      // not listening yet
    }
    if (server.exitCode !== null || Date.now() > deadline) {
      server.kill();
      throw new Error(`server.py did not start on port ${port}`);
    }
    await new Promise((r) => setTimeout(r, 100));
  }
}

async function main() {
  assert.ok(fs.existsSync(path.join(REPO, FIXTURE)), `missing fixture ${FIXTURE}; run make_fixture.py`);
  const port = await freePort();
  const server = await startServer(port);
  const browser = await chromium.launch({
    executablePath: process.env.CHROMIUM_PATH || undefined,
    args: ['--use-gl=swiftshader', '--enable-unsafe-swiftshader'],
  });
  const errors = [];
  try {
    const page = await browser.newPage({ viewport: { width: 1280, height: 800 } });
    page.on('console', (message) => {
      if (message.type() === 'error') errors.push(`console: ${message.text()}`);
    });
    page.on('pageerror', (error) => errors.push(`page: ${error.message}`));
    await page.route('**/*', (route) => {
      const url = new URL(route.request().url());
      if (url.hostname === '127.0.0.1') return route.continue();
      const local = LOCAL[`${url.hostname}${url.pathname}`];
      if (local) {
        return route.fulfill({
          contentType: local[1],
          body: fs.readFileSync(path.join(__dirname, 'node_modules', local[0])),
        });
      }
      if (url.hostname === 'fonts.googleapis.com') {
        return route.fulfill({ contentType: 'text/css', body: '' });
      }
      if (route.request().resourceType() === 'image' || /\.png$|\/tile\//.test(url.pathname)) {
        return route.fulfill({ contentType: 'image/png', body: BLANK_PNG });
      }
      return route.abort();
    });

    await page.goto(`http://127.0.0.1:${port}/pmtiles_viewer/?file=${FIXTURE}`);
    const layer = await page.waitForFunction(
      () => {
        const source = map.getSource('h3_source');
        const fill = map.getLayer('h3_fill');
        if (!source || !fill || !map.loaded()) return null;
        const rendered = map.queryRenderedFeatures({ layers: ['h3_fill'] });
        return rendered.length > 0
          ? { sourceLayer: fill.sourceLayer, rendered: rendered.length, zoom: map.getZoom() }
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
      throw new Error(`no cells rendered within ${TIMEOUT_MS} ms: ${JSON.stringify(state)}; errors: ${JSON.stringify(errors)}`, { cause: error });
    });
    const result = await layer.jsonValue();

    // The viewer must use the layer the archive declares, not a hard-coded name.
    const declared = await page.evaluate(() => currentMetadata?.vector_layers?.map((l) => l.id));
    assert.ok(Array.isArray(declared) && declared.length > 0, 'archive metadata has no vector_layers');
    assert.equal(result.sourceLayer, declared[0], 'viewer did not use the declared vector layer');
    assert.ok(result.rendered > 0, 'no cells rendered');
    // The fixture spans about 0.1 degrees, so fitting to the header bounds opens near
    // zoom 12. A continental zoom means the bounds include the coarse overview parents.
    assert.ok(result.zoom >= 10, `opened at zoom ${result.zoom.toFixed(1)}; header bounds too large?`);

    // Rendered cells carry the archive's statistics.
    const props = await page.evaluate(
      () => map.queryRenderedFeatures({ layers: ['h3_fill'] })[0].properties,
    );
    assert.ok(Number.isFinite(props.mean), `rendered cell has no numeric mean: ${JSON.stringify(props)}`);

    assert.deepEqual(errors, [], 'the viewer logged errors');
    console.log(
      `ok: layer ${result.sourceLayer}, ${result.rendered} cells rendered at zoom ${result.zoom.toFixed(1)}`,
    );
  } finally {
    await browser.close();
    server.kill();
  }
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
