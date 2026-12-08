// Films PMTiles Grid Studio on one archive: a looping animated WebP of a zoom through
// the pyramid's resolutions into 3D extrusion and the hover readout, plus the three
// stills of a triptych. Same offline setup as test.js (see harness.js); compare.js
// reuses `record` to film several archives with one camera path.
//
//   cd pmtiles_viewer/debug && npm ci
//   node capture.js [--file /data/CFL_HI_pyramid.pmtiles] [--focus -159.5,22.05] \
//                   [--name viewer_cfl_hi] [--out ../../assets]
//
// Each frame is placed with map.jumpTo and taken once the map is idle, so the
// animation is smooth however slowly the software renderer runs. Needs ffmpeg with
// libwebp on PATH. Options:
//
//   --file   archive path under the repository root
//            (default: the Kauai H3 elevation pyramid make_showcase.py writes)
//   --bbox   minLon,minLat,maxLon,maxLat of the opening view (default: the archive
//            header's bounds, the extent of the data's requested-resolution cells)
//   --focus  lon,lat the camera zooms into (default: centre of the opening view)
//   --height extrusion height multiplier, the viewer's slider (default: the viewer's)
//   --preset categorical palette preset from the label editor's menu, such as
//            worldcover or nlcd (FBFM40 is picked from the file name)
//   --name   output file prefix (default: viewer_<archive name>)
//   --out    output directory (default: <repo>/assets)
//   --fps    frames per second (default 12)
//   --gif    also write a GIF
//   --frames keep the PNG frames in this directory

'use strict';

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const { REPO, freePort, startServer, launchBrowser, routeOffline } = require('./harness');

const OUT_WIDTH = 800; // animation width; stills keep the full viewport
const DEFAULT_FILE = '/pmtiles_viewer/debug/showcase/kauai_dem_h3.pmtiles';

const lerp = (a, b, t) => a + (b - a) * t;
const ease = (t) => (t < 0.5 ? 4 * t * t * t : 1 - (-2 * t + 2) ** 3 / 2);
const frameName = (f) => `f${String(f).padStart(4, '0')}.png`;
const OPACITY = 85; // percent

// The viewer can rebuild its layers after a control changes (when the archive's
// metadata lands, say), so check the opacity before each frame and re-apply it.
async function keepOpacity(page) {
  const stale = await page.evaluate((target) => {
    const layer = ['h3_extrusion', 'h3_fill'].find((id) => map.getLayer(id));
    const prop = layer === 'h3_extrusion' ? 'fill-extrusion-opacity' : 'fill-opacity';
    if (!layer || Math.abs(map.getPaintProperty(layer, prop) - target / 100) < 1e-6) return false;
    const slider = document.getElementById('opacity-slider');
    slider.value = target;
    slider.dispatchEvent(new Event('input'));
    return true;
  }, OPACITY);
  if (stale) await settle(page);
}

// Camera keyframes and the time in seconds each is reached. `deep` is the zoom that
// shows the finest resolution; the 3D view ends `pullback` zoom levels in from `fit`.
function cameraPath(fit, focus, deep, pullback) {
  const z = fit.zoom;
  // The 3D pull-back frames the island with the focus still in view.
  const mid = [(fit.center[0] + focus[0]) / 2, (fit.center[1] + focus[1]) / 2];
  return [
    { at: 0, cam: { center: fit.center, zoom: z, pitch: 0, bearing: 0 } },
    { at: 0.8, cam: { center: fit.center, zoom: z, pitch: 0, bearing: 0 } }, // hold
    { at: 2.6, cam: { center: focus, zoom: z + 2.2, pitch: 0, bearing: 0 } },
    { at: 4.2, cam: { center: focus, zoom: deep, pitch: 0, bearing: 0 } },
    { at: 4.8, cam: { center: focus, zoom: deep, pitch: 0, bearing: 0 }, extrude: true },
    { at: 7.0, cam: { center: mid, zoom: z + pullback - 0.2, pitch: 55, bearing: -30 } },
    { at: 9.0, cam: { center: mid, zoom: z + pullback, pitch: 58, bearing: 20 } },
  ];
}

function cameraAt(keys, t) {
  for (let i = 1; i < keys.length; i++) {
    const [a, b] = [keys[i - 1], keys[i]];
    if (t <= b.at) {
      const s = ease((t - a.at) / (b.at - a.at || 1));
      return {
        center: [lerp(a.cam.center[0], b.cam.center[0], s), lerp(a.cam.center[1], b.cam.center[1], s)],
        zoom: lerp(a.cam.zoom, b.cam.zoom, s),
        pitch: lerp(a.cam.pitch, b.cam.pitch, s),
        bearing: lerp(a.cam.bearing, b.cam.bearing, s),
        extrude: keys.slice(0, i).some((k) => k.extrude),
      };
    }
  }
  return { ...keys[keys.length - 1].cam, extrude: true };
}

async function settle(page) {
  await page.evaluate(
    () =>
      new Promise((resolve) => {
        const timer = setTimeout(resolve, 20000);
        map.once('idle', () => {
          clearTimeout(timer);
          resolve();
        });
        map.triggerRepaint();
      }),
  );
}

// Serves the repository, opens the viewer on `opts.file` in headless Chromium with no
// network, and prepares it for filming. Options as on the command line, and:
//   view    viewport { width, height } (default 1280 x 720)
//   label   text of a badge in the top-left corner
//   clean   hide the legend, navigation control and sidebar button
// Returns { page, close }.
async function openViewer(opts) {
  const { view = { width: 1280, height: 720 } } = opts;
  if (!fs.existsSync(path.join(REPO, opts.file))) {
    throw new Error(`missing ${opts.file}; run make_showcase.py or pass --file`);
  }
  const port = await freePort();
  const server = await startServer(port, opts.file);
  const browser = await launchBrowser();
  const close = async () => {
    await browser.close();
    server.kill();
  };
  try {
    const page = await browser.newPage({ viewport: view, deviceScaleFactor: 1 });
    page.on('pageerror', (error) => console.error(`page: ${error.message}`));
    await routeOffline(page);
    await page.goto(`http://127.0.0.1:${port}/pmtiles_viewer/?file=${opts.file}`);
    await page.waitForFunction(() => currentHeader && map.getLayer('h3_fill') && map.loaded(), null, {
      timeout: 60000,
      polling: 250,
    });

    // No basemap tiles are drawn offline, so drop their attribution.
    let css = '.maplibregl-ctrl-attrib { display: none !important; }';
    if (opts.clean) {
      css += '.viewer-legend, .maplibregl-ctrl-top-right, #expand-sidebar-btn { display: none !important; }';
    }
    if (opts.label) {
      css += `.capture-label { position: absolute; top: 14px; left: 16px; z-index: 10; padding: 6px 14px;
        border-radius: 8px; background: rgba(13, 17, 23, 0.82); border: 1px solid rgba(255, 255, 255, 0.18);
        color: #f8fafc; font: 600 26px Inter, system-ui, sans-serif; letter-spacing: 0.02em; }`;
    }
    await page.addStyleTag({ content: css });
    // Fuller fills read better on a blank basemap; collapse the sidebar for map room.
    await page.evaluate(
      ({ height, label, preset, target }) => {
        const opacity = document.getElementById('opacity-slider');
        opacity.value = target;
        opacity.dispatchEvent(new Event('input'));
        if (height) {
          const slider = document.getElementById('height-slider');
          // Terrain in metres needs less than the slider's minimum.
          if (height < Number(slider.min)) slider.min = height;
          slider.value = height;
          slider.dispatchEvent(new Event('input'));
        }
        if (preset) {
          // The same as picking it in the label editor's preset menu.
          const select = document.getElementById('preset-labels-select');
          select.value = preset;
          select.dispatchEvent(new Event('change'));
        }
        if (label) {
          const badge = document.createElement('div');
          badge.className = 'capture-label';
          badge.textContent = label;
          document.body.appendChild(badge);
        }
      },
      { height: opts.height, label: opts.label, preset: opts.preset, target: OPACITY },
    );
    await page.click('#collapse-sidebar-btn');
    await page.evaluate(() => map.resize());
    await settle(page);
    return { page, close };
  } catch (error) {
    await close();
    throw error;
  }
}

// Records one archive's frames into `frameDir` (f0000.png, ...), plus overview.png,
// zoomed.png and, with `hover`, hover.png. Options as for openViewer, and:
//   hover   end on the hover readout, held for two seconds (default true)
//   deep    zoom that shows the finest resolution (default: from resolution_stats)
//   pullback  zoom levels in from the opening view at which the 3D view ends (default 1.4)
// Returns the number of frames written.
async function record(opts, frameDir) {
  const { fps = 12, hover = true } = opts;
  fs.mkdirSync(frameDir, { recursive: true });
  const { page, close } = await openViewer(opts);
  try {
    const bbox =
      opts.bbox ||
      (await page.evaluate(() => [currentHeader.minLon, currentHeader.minLat, currentHeader.maxLon, currentHeader.maxLat]));
    const fit = await page.evaluate((b) => {
      const camera = map.cameraForBounds([[b[0], b[1]], [b[2], b[3]]], { padding: 40 });
      return { center: maplibregl.LngLat.convert(camera.center).toArray(), zoom: camera.zoom };
    }, bbox);
    const focus = opts.focus || [(bbox[0] + bbox[2]) / 2, (bbox[1] + bbox[3]) / 2];
    // First zoom of the finest resolution, from the archive's resolution_stats.
    const deep =
      opts.deep ??
      (await page.evaluate((fallback) => {
        const stats = currentMetadata?.resolution_stats || {};
        const finest = Object.keys(stats).map(Number).sort((a, b) => b - a)[0];
        const zooms = stats[finest]?.zooms;
        return zooms?.length ? Math.min(...zooms) + 0.4 : fallback;
      }, fit.zoom + 4));
    const keys = cameraPath(fit, focus, Math.max(deep, fit.zoom + 2.5), opts.pullback ?? 1.4);
    const total = Math.round(keys[keys.length - 1].at * fps);
    const stills = { [0]: 'overview', [Math.round(keys.find((k) => k.extrude).at * fps) - 1]: 'zoomed' };

    let extruded = false;
    for (let f = 0; f <= total; f++) {
      const cam = cameraAt(keys, f / fps);
      if (cam.extrude && !extruded) {
        extruded = true;
        await page.evaluate(() => {
          const toggle = document.getElementById('extrusion-toggle');
          toggle.checked = true;
          toggle.dispatchEvent(new Event('change'));
          map.stop(); // the viewer's own easeTo would fight the scripted camera
        });
      }
      const { center, zoom, pitch, bearing } = cam;
      await page.evaluate((c) => map.jumpTo(c), { center, zoom, pitch, bearing });
      await settle(page);
      await keepOpacity(page);
      await page.screenshot({ path: path.join(frameDir, frameName(f)) });
      if (stills[f]) fs.copyFileSync(path.join(frameDir, frameName(f)), path.join(frameDir, `${stills[f]}.png`));
      process.stdout.write(`\r${opts.label || opts.file}: frame ${f}/${total}`);
    }
    process.stdout.write('\n');
    if (!hover) return total + 1;

    // Hover the focus cell and hold so the readout can be read.
    const point = await page.evaluate((c) => map.project(c), focus);
    await page.mouse.move(point.x, point.y);
    await page.waitForSelector('.maplibregl-popup', { timeout: 10000 }).catch(() => {
      console.warn('no hover popup at the focus point; pass --focus over a cell');
    });
    await settle(page);
    await page.screenshot({ path: path.join(frameDir, 'hover.png') });
    const hold = Math.round(2.0 * fps);
    for (let h = 1; h <= hold; h++) {
      fs.copyFileSync(path.join(frameDir, 'hover.png'), path.join(frameDir, frameName(total + h)));
    }
    return total + hold + 1;
  } finally {
    await close();
  }
}

function ffmpeg(args) {
  execFileSync('ffmpeg', ['-hide_banner', '-loglevel', 'error', '-y', ...args], { stdio: 'inherit' });
}

// Encodes `inputs` (ffmpeg input arguments) through `filter` into a looping animated WebP.
function encodeWebp(inputs, filter, output) {
  ffmpeg([...inputs, '-filter_complex', filter, '-c:v', 'libwebp_anim', '-lossless', '0', '-q:v', '60',
    '-compression_level', '6', '-loop', '0', output]);
}

function report(files) {
  for (const file of files) console.log(`wrote ${path.relative(REPO, file)} (${(fs.statSync(file).size / 1024).toFixed(0)} KB)`);
}

function parseArgs(argv) {
  const opts = {
    file: DEFAULT_FILE,
    bbox: null,
    focus: null,
    height: null,
    preset: null,
    name: null,
    out: path.join(REPO, 'assets'),
    fps: 12,
    gif: false,
    frames: null,
  };
  for (let i = 0; i < argv.length; i++) {
    const key = argv[i].replace(/^--/, '');
    if (key === 'gif') opts.gif = true;
    else if (key in opts) opts[key] = argv[++i];
    else throw new Error(`unknown option ${argv[i]}`);
  }
  opts.fps = Number(opts.fps);
  if (opts.bbox) opts.bbox = opts.bbox.split(',').map(Number);
  if (opts.focus) opts.focus = opts.focus.split(',').map(Number);
  if (opts.height) opts.height = Number(opts.height);
  if (!opts.name) opts.name = `viewer_${path.basename(opts.file, '.pmtiles').replace(/_pyramid$/, '')}`;
  return opts;
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  fs.mkdirSync(opts.out, { recursive: true });
  const frameDir = opts.frames || fs.mkdtempSync(path.join(os.tmpdir(), 'viewer-frames-'));
  await record(opts, frameDir);

  const frames = ['-framerate', String(opts.fps), '-i', path.join(frameDir, 'f%04d.png')];
  const webp = path.join(opts.out, `${opts.name}_zoom.webp`);
  encodeWebp(frames, `scale=${OUT_WIDTH}:-2:flags=lanczos`, webp);
  const written = [webp];
  if (opts.gif) {
    const gif = path.join(opts.out, `${opts.name}_zoom.gif`);
    ffmpeg([...frames, '-vf', `fps=${opts.fps},scale=720:-2:flags=lanczos,split[a][b];[a]palettegen=max_colors=128[p];[b][p]paletteuse=dither=bayer:bayer_scale=4`, '-loop', '0', gif]);
    written.push(gif);
  }
  // Triptych: overview, deepest resolution, 3D extrusion with the hover readout.
  const triptych = path.join(opts.out, `${opts.name}_triptych.webp`);
  ffmpeg([
    ...['overview', 'zoomed', 'hover'].flatMap((s) => ['-i', path.join(frameDir, `${s}.png`)]),
    '-filter_complex', '[0][1][2]hstack=inputs=3,scale=2400:-2:flags=lanczos',
    '-c:v', 'libwebp', '-q:v', '80', triptych,
  ]);
  written.push(triptych);
  report(written);
  if (!opts.frames) fs.rmSync(frameDir, { recursive: true, force: true });
}

module.exports = { openViewer, record, settle, keepOpacity, ffmpeg, encodeWebp, report };

if (require.main === module) {
  main().catch((error) => {
    console.error(error);
    process.exit(1);
  });
}
