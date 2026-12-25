// Headless browser test of the PMTiles viewer (`pmtiles_viewer/index.html`).
//
// Serves the repository with `pmtiles_viewer/server.py`, opens the viewer on
// each fixture (regenerate with `make_fixture.py`) and checks that it reads the
// archive's metadata, uses its declared vector layer, opens at the data, renders cells
// and logs no errors, and that a categorical archive's classes, colors and labels are
// its own. The page's CDN scripts are served from this package's node_modules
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
const { REPO, freePort, startServer, viewerUrl, launchBrowser, routeOffline } = require('./harness');
const { openViewer } = require('./capture');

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
// Categorical, classes 0, 10, 20 and 30, with no labels of its own.
const CLASSES = '/pmtiles_viewer/debug/fixtures/classes.pmtiles';
// Served as the classes fixture, but its name selects the viewer's Landfire preset.
const LANDFIRE = '/pmtiles_viewer/debug/fixtures/LF2024_FBFM40.pmtiles';
const TIMEOUT_MS = 60000;

async function main() {
  for (const fixture of [...Object.keys(FIXTURES), CLASSES]) {
    assert.ok(fs.existsSync(path.join(REPO, fixture)), `missing fixture ${fixture}; run make_fixture.py`);
  }
  const port = await freePort();
  const server = await startServer(port, Object.keys(FIXTURES)[0]);
  const browser = await launchBrowser();
  try {
    for (const [fixture, checkZoom] of Object.entries(FIXTURES)) {
      await checkFixture(browser, port, fixture, checkZoom);
    }
    await checkClasses(browser, port);
    await checkClassLabels(browser, port);
    await checkMissingStatistics(browser, port);
    await checkCaptureFileNames();
  } finally {
    await browser.close();
    server.kill();
  }
}

// The recorder takes a path without its leading slash, and a name with characters that mean
// something else in a URL.
async function checkCaptureFileNames() {
  const terrain = Object.keys(FIXTURES)[0];
  const dir = fs.mkdtempSync(path.join(REPO, path.dirname(terrain), 'tmp-'));
  try {
    const copy = path.join(dir, 'a+b & c#1 50%.pmtiles');
    fs.copyFileSync(path.join(REPO, terrain), copy);
    // openViewer fails if the server or the viewer does not find the archive.
    const file = path.relative(REPO, copy).split(path.sep).join('/');
    const { page, close } = await openViewer({ file });
    try {
      await page.waitForFunction(
        () => map.queryRenderedFeatures({ layers: ['h3_fill'] }).length > 0,
        null,
        { timeout: TIMEOUT_MS, polling: 250 },
      );
    } finally {
      await close();
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
  console.log('ok: capture.js: file names with URL characters');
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

    await page.goto(viewerUrl(port, fixture));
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

// Opens the viewer on `fixture` in its own context, so with empty browser storage, runs
// `check` once cells render, and fails on anything the page logged as an error.
async function withViewer(browser, port, fixture, check) {
  const errors = [];
  const context = await browser.newContext({ viewport: { width: 1280, height: 800 } });
  try {
    const page = await context.newPage();
    page.on('console', (message) => {
      if (message.type() === 'error') errors.push(`console: ${message.text()}`);
    });
    page.on('pageerror', (error) => errors.push(`page: ${error.message}`));
    await routeOffline(page);
    const origin = `http://127.0.0.1:${port}`;
    await page.route(`${origin}${LANDFIRE}`, (route) => route.continue({ url: `${origin}${CLASSES}` }));
    await page.goto(`${origin}/pmtiles_viewer/?file=${fixture}`);
    await waitForCells(page);
    await check(page);
    assert.deepEqual(errors, [], 'the viewer logged errors');
  } finally {
    await context.close();
  }
}

function waitForCells(page) {
  return page.waitForFunction(
    () => Boolean(map.getLayer('h3_fill')) && map.loaded()
      && map.queryRenderedFeatures({ layers: ['h3_fill'] }).length > 0,
    null,
    { timeout: TIMEOUT_MS, polling: 250 },
  );
}

// Opens another archive in the same page, as the dataset picker does.
async function openNext(page, url) {
  await page.evaluate((next) => {
    removeHexSourceAndLayers();
    loadPMTilesUrl(next);
  }, url);
  await waitForCells(page);
}

// Each class's color on the map, in the legend and on its chip, and the classes drawn.
function classColors(page) {
  return page.evaluate(() => {
    const hex = (color) => {
      const context = document.createElement('canvas').getContext('2d');
      context.fillStyle = color;
      return context.fillStyle;
    };
    const swatches = (container, dot) => Object.fromEntries(
      [...document.querySelectorAll(container)].map((item) => [
        item.textContent.match(/\d+/)[0],
        hex(item.querySelector(dot).style.backgroundColor),
      ]),
    );
    const rendered = map.queryRenderedFeatures({ layers: ['h3_fill'] });
    const drawn = {};
    for (const cell of rendered) {
      const { r, g, b, a } = cell.layer.paint['fill-color'];
      const [red, green, blue] = [r, g, b].map((v) => Math.round((v / a) * 255));
      drawn[cell.properties.majority] = hex(`rgb(${red}, ${green}, ${blue})`);
    }
    return {
      drawn,
      legend: swatches('.legend-swatch-item', 'span'),
      chips: swatches('.category-chip', '.category-dot'),
    };
  });
}

// Class 0 is drawn like any other class, and the legend and chips show the map's colors,
// also when a class before it in order is hidden as NoData.
async function checkClasses(browser, port) {
  await withViewer(browser, port, CLASSES, async (page) => {
    let colors = await classColors(page);
    assert.deepEqual(Object.keys(colors.drawn), ['0', '10', '20', '30'], 'classes drawn');
    assert.equal(new Set(Object.values(colors.drawn)).size, 4, 'classes share a color');
    assert.deepEqual(colors.legend, colors.drawn, 'legend colors differ from the map');
    assert.deepEqual(colors.chips, colors.drawn, 'chip colors differ from the map');

    await page.evaluate(() => {
      detectedClasses = [-9999, ...detectedClasses];
      renderCategoryChips();
      renderCategoricalLegend();
      addOrUpdateHexLayers();
    });
    await waitForCells(page);
    colors = await classColors(page);
    assert.deepEqual(colors.legend, colors.drawn, 'legend colors shift when NoData is hidden');
    assert.deepEqual(colors.chips, colors.drawn, 'chip colors shift when NoData is hidden');

    // An archive's labels are text, not markup.
    const label = await page.evaluate(() => {
      currentMetadata.category_schema = { 0: { label: '<b>"Bare" & rock</b>' } };
      renderCategoryChips();
      renderCategoricalLegend();
      return ['.category-chip', '.legend-swatch-item'].map(
        (item) => document.querySelector(item).children[1].innerHTML,
      );
    });
    const escaped = '&lt;b&gt;"Bare" &amp; rock&lt;/b&gt;';
    assert.deepEqual(label, [escaped, escaped], 'class labels are inserted as HTML');
  });
  console.log('ok: classes.pmtiles: class 0 drawn, legend and chips match the map');
}

// The labels a Landfire file name selects apply to that archive only; the user's own
// labels come back for the next one.
async function checkClassLabels(browser, port) {
  const state = (page) => page.evaluate(() => ({
    classes: detectedClasses,
    label: getClassLabel(10),
    text: document.getElementById('custom-labels-textarea').value,
    preset: document.getElementById('preset-labels-select').value,
  }));
  await withViewer(browser, port, LANDFIRE, async (page) => {
    const landfire = await state(page);
    assert.equal(landfire.preset, 'landfire_fbfm40');
    assert.ok(landfire.classes.includes(101), 'the Landfire preset was not selected');

    await openNext(page, CLASSES);
    const plain = await state(page);
    assert.deepEqual(plain.classes, [0, 10, 20, 30], 'Landfire classes left over');
    assert.deepEqual([plain.text, plain.preset], ['', ''], 'Landfire labels left in the editor');

    await page.evaluate(() => {
      document.getElementById('custom-labels-textarea').value = '10: Orchard, #ff0000';
      document.getElementById('apply-custom-labels-btn').click();
    });
    await openNext(page, LANDFIRE);
    assert.notEqual((await state(page)).label, 'Orchard');
    await openNext(page, CLASSES);
    const own = await state(page);
    // The labels the editor shows must survive Apply, for a built-in set too.
    const roundTrips = await page.evaluate(() => Object.entries(LABEL_PRESETS).map(([key, preset]) => {
      const parsed = parseUserCategoryLabels(categorySchemaText(preset.data));
      const plain = (data) => Object.entries(data).map(([id, v]) => [id, v.label, v.color]);
      return [key, JSON.stringify(plain(parsed)) === JSON.stringify(plain(preset.data))];
    }));
    assert.ok(roundTrips.length > 0);
    for (const [key, same] of roundTrips) assert.ok(same, `applying the ${key} labels changes them`);
    assert.equal(own.label, 'Orchard', "the user's own labels were lost");
    assert.equal(own.text, '10: Orchard, #ff0000');
  });
  console.log('ok: classes.pmtiles: labels do not carry over from a Landfire archive');
}

// A continuous archive has no class statistics, so categorical mode shows none.
async function checkMissingStatistics(browser, port) {
  await withViewer(browser, port, Object.keys(FIXTURES)[0], async (page) => {
    const values = await page.evaluate(() => {
      document.getElementById('dataset-mode-btn').click();
      return [...document.querySelectorAll('#stats-container .stat-item')].map((item) => [
        item.querySelector('.stat-item-label').textContent.trim(),
        item.querySelector('.stat-item-val').textContent.trim(),
      ]);
    });
    assert.ok(values.length > 0, 'no statistics cards');
    for (const [label, value] of values) {
      if (label !== 'Avg Pixels/Hex') assert.equal(value, '-', `${label} shows a made-up value`);
    }
  });
  console.log('ok: terrain.pmtiles: class statistics it does not have show as "-"');
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
