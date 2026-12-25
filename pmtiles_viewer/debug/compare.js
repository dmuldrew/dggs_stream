// Films the same raster on H3, A5, S2 and HEALPix with one camera path and tiles the
// four recordings 2 x 2: a looping animated WebP and a still of its last, 3D frame.
// The archives are the four Kauai elevation pyramids make_showcase.py writes; see
// capture.js for how frames are recorded.
//
//   cd pmtiles_viewer/debug && npm ci && node compare.js [--out ../../assets]
//
// Options:
//   --prefix  archive path prefix, completed with <grid>.pmtiles
//             (default: /pmtiles_viewer/debug/showcase/kauai_dem_)
//   --bbox    opening view (default: west Kauai, Waimea Canyon to Kokee)
//   --focus   lon,lat the camera zooms into (default: Waimea Canyon)
//   --deep    deepest zoom, the same for every grid (default 14.4)
//   --name    output file prefix (default: viewer_grid_compare)
//   --out     output directory (default: <repo>/assets)
//   --fps     frames per second (default 12)
//   --frames  keep each grid's PNG frames in a subdirectory of this one

'use strict';

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { REPO } = require('./harness');
const { record, ffmpeg, encodeWebp, report } = require('./capture');

const GRIDS = [
  ['h3', 'H3'],
  ['a5', 'A5'],
  ['s2', 'S2'],
  ['healpix', 'HEALPix'],
];
const PANEL = { width: 800, height: 450 };

function parseArgs(argv) {
  const opts = {
    prefix: '/pmtiles_viewer/debug/showcase/kauai_dem_',
    bbox: '-159.78,21.95,-159.55,22.15',
    focus: '-159.66,22.07',
    deep: 14.4,
    name: 'viewer_grid_compare',
    out: path.join(REPO, 'assets'),
    fps: 12,
    frames: null,
  };
  for (let i = 0; i < argv.length; i++) {
    const key = argv[i].replace(/^--/, '');
    if (!(key in opts)) throw new Error(`unknown option ${argv[i]}`);
    opts[key] = argv[++i];
  }
  return {
    ...opts,
    bbox: String(opts.bbox).split(',').map(Number),
    focus: String(opts.focus).split(',').map(Number),
    deep: Number(opts.deep),
    fps: Number(opts.fps),
  };
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  fs.mkdirSync(opts.out, { recursive: true });
  const root = opts.frames || fs.mkdtempSync(path.join(os.tmpdir(), 'viewer-compare-'));

  // One browser at a time: the software renderer already uses every core.
  const counts = [];
  for (const [grid, label] of GRIDS) {
    counts.push(
      await record(
        {
          file: `${opts.prefix}${grid}.pmtiles`,
          bbox: opts.bbox,
          focus: opts.focus,
          deep: opts.deep,
          height: 3,
          pullback: 0.9,
          fps: opts.fps,
          view: PANEL,
          label,
          clean: true,
          hover: false,
        },
        path.join(root, grid),
      ),
    );
  }
  if (new Set(counts).size !== 1) throw new Error(`grids recorded different frame counts: ${counts}`);
  const last = `f${String(counts[0] - 1).padStart(4, '0')}.png`;

  const layout = '0_0|w0_0|0_h0|w0_h0';
  const animation = path.join(opts.out, `${opts.name}.webp`);
  encodeWebp(
    GRIDS.flatMap(([grid]) => ['-framerate', String(opts.fps), '-i', path.join(root, grid, 'f%04d.png')]),
    `[0][1][2][3]xstack=inputs=4:layout=${layout},scale=1000:-2:flags=lanczos`,
    counts[0],
    animation,
  );
  const still = path.join(opts.out, `${opts.name}_still.webp`);
  ffmpeg([
    ...GRIDS.flatMap(([grid]) => ['-i', path.join(root, grid, last)]),
    '-filter_complex', `[0][1][2][3]xstack=inputs=4:layout=${layout}`,
    '-c:v', 'libwebp', '-q:v', '80', still,
  ]);
  report([animation, still]);
  if (!opts.frames) fs.rmSync(root, { recursive: true, force: true });
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
