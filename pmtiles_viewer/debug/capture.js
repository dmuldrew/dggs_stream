// Films PMTiles Grid Studio on one archive: a looping animated WebP of a zoom through
// the pyramid's resolutions into 3D extrusion and the hover readout, plus the three
// stills of a triptych. Same offline setup as test.js (see harness.js).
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
//            (default: the island terrain make_showcase.py writes)
//   --bbox   minLon,minLat,maxLon,maxLat of the opening view (default: the archive
//            header's bounds, which include the coarse parent cells of low zooms)
//   --focus  lon,lat the camera zooms into (default: centre of the opening view)
//   --height extrusion height multiplier, the viewer's slider (default: the viewer's)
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

const VIEW = { width: 1280, height: 720 };
const OUT_WIDTH = 800; // animation width; stills keep the full viewport

function parseArgs(argv) {
  const opts = {
    file: '/pmtiles_viewer/debug/showcase/island_terrain.pmtiles',
    bbox: null,
    focus: null,
    height: null,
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
  if (!opts.name) opts.name = `viewer_${path.basename(opts.file, '.pmtiles').replace(/_pyramid$/, '')}`;
  return opts;
}

const lerp = (a, b, t) => a + (b - a) * t;
const ease = (t) => (t < 0.5 ? 4 * t * t * t : 1 - (-2 * t + 2) ** 3 / 2);

// Camera keyframes and how many seconds to move to each from the last. `deep` is
// the zoom that shows the finest resolution.
function cameraPath(fit, focus, deep) {
  const z = fit.zoom;
  // The 3D pull-back frames the island with the focus still in view.
  const mid = [(fit.center[0] + focus[0]) / 2, (fit.center[1] + focus[1]) / 2];
  return [
    { at: 0, cam: { center: fit.center, zoom: z, pitch: 0, bearing: 0 } },
    { at: 0.8, cam: { center: fit.center, zoom: z, pitch: 0, bearing: 0 } }, // hold
    { at: 2.6, cam: { center: focus, zoom: z + 2.2, pitch: 0, bearing: 0 } },
    { at: 4.2, cam: { center: focus, zoom: deep, pitch: 0, bearing: 0 } },
    { at: 4.8, cam: { center: focus, zoom: deep, pitch: 0, bearing: 0 }, extrude: true },
    { at: 7.0, cam: { center: mid, zoom: z + 0.7, pitch: 55, bearing: -30 } },
    { at: 9.0, cam: { center: mid, zoom: z + 0.9, pitch: 58, bearing: 20 } },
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
        extrude: Boolean(keys.slice(0, i).some((k) => k.extrude)),
      };
    }
  }
  return { ...keys[keys.length - 1].cam, extrude: true };
}

async function settle(page) {
  await page.evaluate(
    () =>
      new Promise((resolve) => {
        const done = () => resolve();
        const timer = setTimeout(done, 20000);
        map.once('idle', () => {
          clearTimeout(timer);
          done();
        });
        map.triggerRepaint();
      }),
  );
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  if (!fs.existsSync(path.join(REPO, opts.file))) {
    throw new Error(`missing ${opts.file}; run make_showcase.py or pass --file`);
  }
  fs.mkdirSync(opts.out, { recursive: true });
  const frameDir = opts.frames || fs.mkdtempSync(path.join(os.tmpdir(), 'viewer-frames-'));
  fs.mkdirSync(frameDir, { recursive: true });

  const port = await freePort();
  const server = await startServer(port, opts.file);
  const browser = await launchBrowser();
  try {
    const page = await browser.newPage({ viewport: VIEW, deviceScaleFactor: 1 });
    page.on('pageerror', (error) => console.error(`page: ${error.message}`));
    await routeOffline(page);
    await page.goto(`http://127.0.0.1:${port}/pmtiles_viewer/?file=${opts.file}`);
    await page.waitForFunction(() => currentHeader && map.getLayer('h3_fill') && map.loaded(), null, {
      timeout: 60000,
      polling: 250,
    });

    // Fuller fills read better on a blank basemap; collapse the sidebar for map room.
    // No basemap tiles are drawn offline, so drop their attribution too.
    await page.addStyleTag({ content: '.maplibregl-ctrl-attrib { display: none !important; }' });
    await page.evaluate((height) => {
      const opacity = document.getElementById('opacity-slider');
      opacity.value = 85;
      opacity.dispatchEvent(new Event('input'));
      if (height) {
        const slider = document.getElementById('height-slider');
        slider.value = height;
        slider.dispatchEvent(new Event('input'));
      }
    }, opts.height);
    await page.click('#collapse-sidebar-btn');
    await page.evaluate(() => map.resize());
    await settle(page);

    const bbox = opts.bbox ||
      (await page.evaluate(() => [currentHeader.minLon, currentHeader.minLat, currentHeader.maxLon, currentHeader.maxLat]));
    const fit = await page.evaluate((b) => {
      const camera = map.cameraForBounds([[b[0], b[1]], [b[2], b[3]]], { padding: 40 });
      return { center: maplibregl.LngLat.convert(camera.center).toArray(), zoom: camera.zoom };
    }, bbox);
    const focus = opts.focus || [(bbox[0] + bbox[2]) / 2, (bbox[1] + bbox[3]) / 2];
    // First zoom of the finest resolution, from the archive's resolution_stats.
    const deep = await page.evaluate((fallback) => {
      const stats = currentMetadata?.resolution_stats || {};
      const finest = Object.keys(stats).map(Number).sort((a, b) => b - a)[0];
      const zooms = stats[finest]?.zooms;
      return zooms?.length ? Math.min(...zooms) + 0.4 : fallback;
    }, fit.zoom + 4);
    const keys = cameraPath(fit, focus, Math.max(deep, fit.zoom + 2.5));
    const seconds = keys[keys.length - 1].at;
    const total = Math.round(seconds * opts.fps);
    const stills = { overview: 0, zoomed: Math.round(keys.find((k) => k.extrude).at * opts.fps) - 1 };

    let extruded = false;
    for (let f = 0; f <= total; f++) {
      const cam = cameraAt(keys, f / opts.fps);
      if (cam.extrude && !extruded) {
        extruded = true;
        await page.evaluate(() => {
          const toggle = document.getElementById('extrusion-toggle');
          toggle.checked = true;
          toggle.dispatchEvent(new Event('change'));
          map.stop(); // the viewer's own easeTo would fight the scripted camera
        });
      }
      await page.evaluate((c) => map.jumpTo(c), {
        center: cam.center,
        zoom: cam.zoom,
        pitch: cam.pitch,
        bearing: cam.bearing,
      });
      await settle(page);
      await page.screenshot({ path: path.join(frameDir, `f${String(f).padStart(4, '0')}.png`) });
      if (f === stills.overview || f === stills.zoomed) {
        const which = f === stills.overview ? 'overview' : 'zoomed';
        fs.copyFileSync(path.join(frameDir, `f${String(f).padStart(4, '0')}.png`), path.join(frameDir, `${which}.png`));
      }
      process.stdout.write(`\rframe ${f}/${total}`);
    }

    // Hover the focus cell and hold so the readout can be read.
    const point = await page.evaluate((c) => map.project(c), focus);
    await page.mouse.move(point.x, point.y);
    await page.waitForSelector('.maplibregl-popup', { timeout: 10000 }).catch(() => {
      console.warn('\nno hover popup at the focus point; pass --focus over a cell');
    });
    await settle(page);
    await page.screenshot({ path: path.join(frameDir, 'hover.png') });
    const hold = Math.round(2.0 * opts.fps);
    for (let h = 1; h <= hold; h++) {
      fs.copyFileSync(path.join(frameDir, 'hover.png'), path.join(frameDir, `f${String(total + h).padStart(4, '0')}.png`));
    }
    process.stdout.write('\n');
  } finally {
    await browser.close();
    server.kill();
  }

  const ffmpeg = (args) => execFileSync('ffmpeg', ['-hide_banner', '-loglevel', 'error', '-y', ...args], { stdio: 'inherit' });
  const frames = ['-framerate', String(opts.fps), '-i', path.join(frameDir, 'f%04d.png')];
  const scale = `scale=${OUT_WIDTH}:-2:flags=lanczos`;
  const webp = path.join(opts.out, `${opts.name}_zoom.webp`);
  ffmpeg([...frames, '-vf', scale, '-c:v', 'libwebp_anim', '-lossless', '0', '-q:v', '60', '-compression_level', '6', '-loop', '0', webp]);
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
  for (const file of written) console.log(`wrote ${path.relative(REPO, file)} (${(fs.statSync(file).size / 1024).toFixed(0)} KB)`);
  if (!opts.frames) fs.rmSync(frameDir, { recursive: true, force: true });
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
