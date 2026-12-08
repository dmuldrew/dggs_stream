// One square panel per resolution of a pyramid, each at a zoom that serves it, all
// on one centre: a "powers of ten" strip of how the archive trades cell size for zoom.
// Each panel outlines the area the next one shows. Writes <name>.webp (a still) to
// assets/. Same offline setup as capture.js.
//
//   cd pmtiles_viewer/debug && npm ci && node ladder.js
//
// Options:
//   --file    archive path under the repository root
//             (default: the Kauai H3 elevation pyramid make_showcase.py writes)
//   --center  lon,lat shared by every panel (default: west Kauai)
//   --zooms   one zoom per resolution, coarsest first (default: 10,11.5,13.3,14.3,15.3,
//             the H3 zoom bands of resolutions 6-10)
//   --size    panel side in pixels (default 480)
//   --name    output file name without extension (default: viewer_pyramid_ladder)
//   --out     output directory (default: <repo>/assets)

'use strict';

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { REPO } = require('./harness');
const { openViewer, settle, keepOpacity, ffmpeg, report } = require('./capture');

function parseArgs(argv) {
  const opts = {
    file: '/pmtiles_viewer/debug/showcase/kauai_dem_h3.pmtiles',
    center: '-159.60,22.06',
    zooms: '10,11.5,13.3,14.3,15.3',
    size: 480,
    name: 'viewer_pyramid_ladder',
    out: path.join(REPO, 'assets'),
  };
  for (let i = 0; i < argv.length; i++) {
    const key = argv[i].replace(/^--/, '');
    if (!(key in opts)) throw new Error(`unknown option ${argv[i]}`);
    opts[key] = argv[++i];
  }
  return {
    ...opts,
    center: String(opts.center).split(',').map(Number),
    zooms: String(opts.zooms).split(',').map(Number),
    size: Number(opts.size),
  };
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  fs.mkdirSync(opts.out, { recursive: true });
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'viewer-ladder-'));
  const { page, close } = await openViewer({
    file: opts.file,
    view: { width: opts.size, height: opts.size },
    label: ' ',
    clean: true,
  });
  const panels = [];
  try {
    await page.addStyleTag({
      content: `.viewer-hud { display: none !important; }
        .capture-label { font-size: 20px; }
        .capture-sub { position: absolute; bottom: 14px; left: 16px; z-index: 10; padding: 4px 10px;
          border-radius: 6px; background: rgba(13, 17, 23, 0.82); color: #cbd5e1;
          font: 500 15px Inter, system-ui, sans-serif; }
        .capture-next { position: absolute; z-index: 9; border: 2px solid #f8fafc; border-radius: 2px;
          box-shadow: 0 0 0 2px rgba(13, 17, 23, 0.6); pointer-events: none; }`,
    });
    for (let i = 0; i < opts.zooms.length; i++) {
      const zoom = opts.zooms[i];
      const next = opts.zooms[i + 1];
      await page.evaluate((c) => map.jumpTo(c), { center: opts.center, zoom });
      await settle(page);
      await keepOpacity(page);
      const info = await page.evaluate(
        ({ zoom, next, size }) => {
          const res = resolutionAtZoom(zoom);
          const cells = currentMetadata?.resolution_stats?.[res]?.cell_count;
          document.querySelector('.capture-label').textContent = `Resolution ${res}`;
          let sub = document.querySelector('.capture-sub');
          if (!sub) {
            sub = document.createElement('div');
            sub.className = 'capture-sub';
            document.body.appendChild(sub);
          }
          sub.textContent = `zoom ${zoom.toFixed(1)} · ${cells?.toLocaleString('en-US') ?? '?'} cells in the archive`;
          document.querySelector('.capture-next')?.remove();
          if (next !== undefined) {
            // The next panel shares this centre at a higher zoom: a centred box 2^-dz the size.
            const side = size / 2 ** (next - zoom);
            const box = document.createElement('div');
            box.className = 'capture-next';
            Object.assign(box.style, {
              width: `${side}px`,
              height: `${side}px`,
              left: `${(size - side) / 2}px`,
              top: `${(size - side) / 2}px`,
            });
            document.body.appendChild(box);
          }
          return { res, cells };
        },
        { zoom, next, size: opts.size },
      );
      const shot = path.join(tmp, `p${i}.png`);
      await page.screenshot({ path: shot });
      panels.push(shot);
      console.log(`zoom ${zoom}: resolution ${info.res}, ${info.cells} cells`);
    }
  } finally {
    await close();
  }

  const output = path.join(opts.out, `${opts.name}.webp`);
  const gap = 8; // a dark gutter between panels
  const filter =
    panels.map((_, i) => `[${i}]pad=iw+${i < panels.length - 1 ? gap : 0}:ih:0:0:color=0x0f172a[p${i}]`).join(';') +
    `;${panels.map((_, i) => `[p${i}]`).join('')}hstack=inputs=${panels.length}`;
  ffmpeg([...panels.flatMap((p) => ['-i', p]), '-filter_complex', filter, '-c:v', 'libwebp', '-q:v', '80', output]);
  report([output]);
  fs.rmSync(tmp, { recursive: true, force: true });
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
