// Shared by test.js and capture.js: serve the repository with server.py and open the
// viewer in Chromium with no network. The page's CDN scripts come from this package's
// node_modules (the versions index.html pins), basemap tiles get a blank tile, and
// every other external request is refused.

'use strict';

const fs = require('node:fs');
const net = require('node:net');
const path = require('node:path');
const { spawn } = require('node:child_process');
const { chromium } = require('playwright');

const REPO = path.resolve(__dirname, '..', '..');
// 1 x 1 transparent PNG, for basemap tiles.
const BLANK_PNG = Buffer.from(
  'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNgYGBgAAAABQABeqhXUAAAAABJRU5ErkJggg==',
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

// The URL path of `file`, a path under the repository root with or without its leading slash.
// Names are literal, so `%`, `#`, `?` and the like are escaped.
function urlPath(file) {
  return file.replace(/^\/*/, '/').split('/').map(encodeURIComponent).join('/');
}

// The viewer opened on `file` (as for urlPath). The viewer fetches its `file` parameter as a
// URL, so the escaped path is escaped again as a parameter.
function viewerUrl(port, file) {
  const url = new URL(`http://127.0.0.1:${port}/pmtiles_viewer/`);
  url.searchParams.set('file', urlPath(file));
  return url.href;
}

// Starts server.py and waits until `probe` (a repository path) answers.
async function startServer(port, probe) {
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
      const response = await fetch(`http://127.0.0.1:${port}${urlPath(probe)}`, { method: 'HEAD' });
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

function launchBrowser() {
  return chromium.launch({
    executablePath: process.env.CHROMIUM_PATH || undefined,
    args: ['--use-gl=swiftshader', '--enable-unsafe-swiftshader'],
  });
}

// Serves the page offline: see the comment at the top of this file.
function routeOffline(page) {
  return page.route('**/*', (route) => {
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
}

module.exports = { REPO, freePort, startServer, viewerUrl, launchBrowser, routeOffline };
