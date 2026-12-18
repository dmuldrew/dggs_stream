#!/usr/bin/env python3
"""Animated WebP for the README: four grids, a 3D flight from the globe down to Kauai.

Each panel follows the same camera. It starts on the whole globe, with North America in
view and every grid at its coarsest level, then pans and zooms to Hawaii while each grid
steps one level at a time to finer cells, and ends tilted over Kauai. Cells are drawn as
wireframes, like the README's world map, from this repository's own grid code
(``cargo run --example cell_boundaries``).

    cargo build --release -p dggs-stream-core --example cell_boundaries
    python3 scripts/generate_grid_zoom.py

writes ``assets/grid_zoom_kauai.webp``. Natural Earth land is downloaded once into
``target/grid_zoom_cache``.
"""

from __future__ import annotations

import json
import math
import subprocess
import sys
import urllib.request
from pathlib import Path

import numpy as np
from PIL import Image, ImageDraw, ImageFont

ROOT = Path(__file__).resolve().parents[1]
ASSETS = ROOT / "assets"
CACHE = ROOT / "target" / "grid_zoom_cache"
HELPER = ROOT / "target" / "release" / "examples" / "cell_boundaries"

NE = "https://raw.githubusercontent.com/nvkelso/natural-earth-vector/master/geojson/{}.geojson"
# Output: a 2 x 2 grid of panels, drawn at SS x and scaled down for smooth edges.
PW, PH, SS = 400, 280, 2
FPS = 12
BG = (15, 23, 42)
SPACE = (8, 12, 26)
OCEAN = (22, 34, 58)
LAND = (51, 65, 85)
TEXT = (248, 250, 252)
MUTED = (148, 163, 184)
GRIDS = [
    ("h3", "H3", (56, 189, 248), "Resolution"),
    ("a5", "A5", (251, 191, 36), "Resolution"),
    ("s2", "S2", (167, 139, 250), "Level"),
    ("healpix", "HEALPix", (52, 211, 153), "Depth"),
]
FOV = math.radians(40)
EARTH_KM = 6371.0088

START = (32.0, -118.0)  # the globe, with North America and Hawaii in view
END = (22.03, -159.56)  # Kauai
A_START = 4.2  # camera altitude in Earth radii: the whole globe fits a panel
A_END = 105 / EARTH_KM
PITCH_END = math.radians(48)
TARGET_PX = 26  # cell edge on screen at the final level


def fetch(url: str, name: str) -> Path:
    CACHE.mkdir(parents=True, exist_ok=True)
    path = CACHE / name
    if not path.exists():
        urllib.request.urlretrieve(url, path)
    return path


# ---------------------------------------------------------------- the engine's cells
class Cells:
    def __init__(self):
        self.p = subprocess.Popen(
            [str(HELPER)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
        )
        self.outlines: dict[tuple[str, str], np.ndarray] = {}

    def ask(self, line: str):
        self.p.stdin.write(line + "\n")
        self.p.stdin.flush()
        return json.loads(self.p.stdout.readline())

    def area(self, grid: str, res: int) -> float:
        return self.ask(f"area {grid} {res}")

    def at(self, grid: str, res: int, latlng: np.ndarray) -> list[str]:
        pts = " ".join(f"{a:.6f},{b:.6f}" for a, b in latlng)
        ids = []
        for cid, ring in self.ask(f"cells {grid} {res} {pts}"):
            key = (grid, cid)
            if key not in self.outlines:
                self.outlines[key] = unit(np.array(ring, dtype=float))
            ids.append(cid)
        return ids


def unit(lnglat: np.ndarray) -> np.ndarray:
    lng, lat = np.radians(lnglat[:, 0]), np.radians(lnglat[:, 1])
    return np.stack(
        [np.cos(lat) * np.cos(lng), np.cos(lat) * np.sin(lng), np.sin(lat)], axis=1
    )


def v3(lat: float, lng: float) -> np.ndarray:
    return unit(np.array([[lng, lat]]))[0]


# ---------------------------------------------------------------- the camera
class Camera:
    """A pinhole camera above a target point, pitched toward the north."""

    def __init__(self, lat, lng, alt, pitch, heading, w, h):
        t = v3(lat, lng)
        east = np.cross([0.0, 0.0, 1.0], t)
        east /= np.linalg.norm(east)
        north = np.cross(t, east)
        ch, sh = math.cos(heading), math.sin(heading)
        east, north = ch * east - sh * north, sh * east + ch * north
        self.pos = t + alt * (math.cos(pitch) * t - math.sin(pitch) * north)
        fwd = t - self.pos
        fwd /= np.linalg.norm(fwd)
        # The forward direction lies in the plane of t and north, so east stays square to it.
        self.fwd, self.right, self.up = fwd, east, np.cross(east, fwd)
        self.w, self.h = w, h
        self.f = (w / 2) / math.tan(FOV / 2)
        self.alt = alt

    def project(self, p: np.ndarray):
        d = p - self.pos
        z = d @ self.fwd
        x = d @ self.right
        y = d @ self.up
        z = np.maximum(z, 1e-9)
        return np.stack(
            [self.w / 2 + self.f * x / z, self.h / 2 - self.f * y / z], axis=-1
        ), z

    def clip_near(self, p: np.ndarray) -> np.ndarray:
        """Clip a closed polygon to the part in front of the camera."""
        near = self.alt * 0.02
        z = (p - self.pos) @ self.fwd - near
        if (z > 0).all():
            return p
        out = []
        m = len(p)
        for k in range(m):
            j = (k + 1) % m
            if z[k] > 0:
                out.append(p[k])
            if (z[k] > 0) != (z[j] > 0):
                s = z[k] / (z[k] - z[j])
                out.append(p[k] + s * (p[j] - p[k]))
        return np.array(out) if out else np.empty((0, 3))

    def in_front(self, p: np.ndarray) -> np.ndarray:
        return (p - self.pos) @ self.fwd > self.alt * 0.02

    def facing(self, p: np.ndarray) -> np.ndarray:
        """Surface points on the camera's side of the globe."""
        return np.einsum("ij,ij->i", p, self.pos - p) > 0

    def rays(self, step: float):
        """Where a grid of screen rays meets the globe, as (lat, lng) and distance."""
        xs = np.arange(step / 2, self.w, step)
        ys = np.arange(step / 2, self.h, step)
        gx, gy = np.meshgrid(xs, ys)
        d = (
            self.fwd[None, None, :]
            + ((gx - self.w / 2) / self.f)[..., None] * self.right
            - ((gy - self.h / 2) / self.f)[..., None] * self.up
        ).reshape(-1, 3)
        d /= np.linalg.norm(d, axis=1, keepdims=True)
        b = d @ self.pos
        c = self.pos @ self.pos - 1
        disc = b * b - c
        ok = disc > 0
        t = -b[ok] - np.sqrt(disc[ok])
        p = self.pos + t[:, None] * d[ok]
        lat = np.degrees(np.arcsin(np.clip(p[:, 2], -1, 1)))
        lng = np.degrees(np.arctan2(p[:, 1], p[:, 0]))
        return np.stack([lat, lng], axis=1), t


# ---------------------------------------------------------------- the flight
def ease(t: float) -> float:
    t = min(1.0, max(0.0, t))
    return t * t * (3 - 2 * t)


def slerp_latlng(a, b, t):
    va, vb = v3(*a), v3(*b)
    ang = math.acos(np.clip(va @ vb, -1, 1))
    v = (math.sin((1 - t) * ang) * va + math.sin(t * ang) * vb) / math.sin(ang)
    return math.degrees(math.asin(v[2])), math.degrees(math.atan2(v[1], v[0]))


def timeline():
    """The camera per frame: hold on the globe, fly to Kauai, then tilt."""
    hold, fly, tilt, turn = 12, 66, 22, 0
    frames = []
    for i in range(hold + fly + tilt + turn):
        if i < hold:
            t_fly, t_tilt, t_turn = 0.0, 0.0, 0.0
        elif i < hold + fly:
            t_fly, t_tilt, t_turn = (i - hold) / (fly - 1), 0.0, 0.0
        elif i < hold + fly + tilt:
            t_fly, t_tilt, t_turn = 1.0, (i - hold - fly) / (tilt - 1), 0.0
        else:
            t_fly, t_tilt, t_turn = 1.0, 1.0, (i - hold - fly - tilt) / max(1, turn - 1)
        pan = ease(t_fly / 0.62)
        lat, lng = slerp_latlng(START, END, pan)
        alt = math.exp(
            math.log(A_START) + (math.log(A_END) - math.log(A_START)) * ease(t_fly)
        )
        frames.append(
            dict(
                lat=lat,
                lng=lng,
                alt=alt,
                pitch=PITCH_END * ease(t_tilt),
                heading=math.radians(-14) * ease(t_turn),
                zoom=ease(t_fly),
            )
        )
    return frames


# ---------------------------------------------------------------- data
def load_land():
    def polys(name):
        gj = json.loads(fetch(NE.format(name), f"{name}.geojson").read_text())
        out = []
        for feat in gj["features"]:
            geom = feat["geometry"]
            rings = (
                [geom["coordinates"]]
                if geom["type"] == "Polygon"
                else geom["coordinates"]
            )
            for poly in rings:
                ring = np.array(poly[0], dtype=float)
                out.append(
                    (
                        ring[:, 0].min(),
                        ring[:, 1].min(),
                        ring[:, 0].max(),
                        ring[:, 1].max(),
                        unit(ring),
                    )
                )
        return out

    coarse = polys("ne_50m_land")
    fine = [
        p
        for p in polys("ne_10m_land")
        if p[0] > -161 and p[2] < -154 and p[1] > 18 and p[3] < 23
    ]
    return coarse, fine


# ---------------------------------------------------------------- drawing
def draw_panel(
    cam: Camera, fr, grid, label, color, word, cells: Cells, land, levels, font, small
):
    W, H = cam.w, cam.h
    img = Image.new("RGB", (W, H), SPACE)
    d = ImageDraw.Draw(img, "RGBA")

    # The globe's disk (its silhouette from the camera) and the land.
    n = cam.pos / np.linalg.norm(cam.pos)
    dist = np.linalg.norm(cam.pos)
    rr = math.sqrt(1 - 1 / dist**2)
    e1 = np.cross(n, [0, 0, 1.0])
    if np.linalg.norm(e1) < 1e-6:
        e1 = np.array([1.0, 0, 0])
    e1 /= np.linalg.norm(e1)
    e2 = np.cross(n, e1)
    ang = np.linspace(0, 2 * math.pi, 180)
    limb = n / dist + rr * (np.cos(ang)[:, None] * e1 + np.sin(ang)[:, None] * e2)
    lp, _ = cam.project(limb)
    if cam.alt > 0.4:
        d.polygon([tuple(p) for p in lp], fill=OCEAN)
    else:
        # Close in, the globe fills the panel.
        d.rectangle([0, 0, W, H], fill=OCEAN)

    def clamp(p):
        # Hidden points move onto the visible limb, so filled land stays inside the disk.
        vis = cam.facing(p)
        if vis.all():
            return p
        q = p.copy()
        h = q[~vis]
        h = h - (h @ n)[:, None] * n
        h /= np.maximum(np.linalg.norm(h, axis=1, keepdims=True), 1e-12)
        q[~vis] = n / dist + rr * h
        return q

    coarse, fine = land
    use = fine if cam.alt < 0.05 else coarse
    for *_, ring in use:
        if not cam.facing(ring).any():
            continue
        q = cam.clip_near(clamp(ring))
        if len(q) < 3:
            continue
        pp, _ = cam.project(q)
        if len(pp) >= 3:
            d.polygon([tuple(p) for p in pp], fill=LAND)

    # Cells as wireframes, crossfading between two levels while the grid steps finer.
    level, nxt, mix = levels
    for res, alpha in ((level, 1 - mix), (nxt, mix)):
        if alpha <= 0.02 or res is None:
            continue
        # Sample finely enough to catch every visible cell, even foreshortened ones.
        step = 4.0 * SS
        pts, tdist = cam.rays(step)
        if fr["pitch"] > 0.01:
            keep = tdist < cam.alt * 7
            pts = pts[keep]
        ids = cells.at(grid, res, pts) if len(pts) else []
        a = int(235 * alpha)
        for cid in ids:
            ring = cells.outlines[(grid, cid)]
            vis = cam.facing(ring) & cam.in_front(ring)
            pp, _ = cam.project(ring)
            m = len(pp)
            for k in range(m):
                j = (k + 1) % m
                if vis[k] and vis[j]:
                    d.line(
                        [tuple(pp[k]), tuple(pp[j])],
                        fill=color + (a,),
                        width=int(1.3 * SS),
                    )

    # Labels.
    d.rectangle([0, 0, W, 34 * SS], fill=(15, 23, 42, 200))
    d.text((12 * SS, 8 * SS), label, font=font, fill=color)
    shown = nxt if mix > 0.5 and nxt is not None else level
    area = cells.area(grid, shown) / 1e6
    area_s = f"{area:,.0f} km²" if area >= 10 else f"{area:.1f} km²"
    d.text(
        (W - 12 * SS, 11 * SS),
        f"{word} {shown} · {area_s} cells",
        font=small,
        fill=MUTED,
        anchor="ra",
    )
    return img


# ---------------------------------------------------------------- main
def main():
    cells = Cells()
    land = load_land()
    frames = timeline()
    font = ImageFont.truetype("/usr/share/fonts/opentype/inter/Inter-Bold.otf", 17 * SS)
    small = ImageFont.truetype(
        "/usr/share/fonts/opentype/inter/Inter-Medium.otf", 12 * SS
    )

    # Each grid's final level puts cells about TARGET_PX across over Kauai; on the way
    # there the level climbs from the coarsest, 0, in step with the zoom.
    areas = {g: [cells.area(g, r) for r in range(0, 21)] for g, *_ in GRIDS}
    f = (PW * SS / 2) / math.tan(FOV / 2)
    want = (TARGET_PX * SS / f * A_END * EARTH_KM * 1000) ** 2
    final = {
        g: min(range(21), key=lambda r: abs(math.log(areas[g][r] / want)))
        for g, *_ in GRIDS
    }

    # `--preview 0,40,90` renders just those frames, as PNGs in the cache directory.
    pick = None
    if "--preview" in sys.argv:
        pick = [int(x) for x in sys.argv[sys.argv.index("--preview") + 1].split(",")]
    out = []
    for i, fr in enumerate(frames):
        if pick is not None and i not in pick:
            continue
        canvas = Image.new("RGB", (2 * PW * SS, 2 * PH * SS), BG)
        for n, (g, label, color, word) in enumerate(GRIDS):
            cam = Camera(
                fr["lat"],
                fr["lng"],
                fr["alt"],
                fr["pitch"],
                fr["heading"],
                PW * SS,
                PH * SS,
            )
            level = final[g] * fr["zoom"]
            r = min(int(level), final[g])
            mix = ease((level - r - 0.55) / 0.45) if r < final[g] else 0.0
            panel = draw_panel(
                cam,
                fr,
                g,
                label,
                color,
                word,
                cells,
                land,
                (r, r + 1, mix),
                font,
                small,
            )
            canvas.paste(panel, ((n % 2) * PW * SS, (n // 2) * PH * SS))
        dd = ImageDraw.Draw(canvas)
        dd.line([(PW * SS, 0), (PW * SS, 2 * PH * SS)], fill=BG, width=3 * SS)
        dd.line([(0, PH * SS), (2 * PW * SS, PH * SS)], fill=BG, width=3 * SS)
        out.append(canvas.resize((2 * PW, 2 * PH), Image.LANCZOS))
        print(f"frame {i + 1}/{len(frames)}", end="\r", flush=True)
        if pick is not None:
            out[-1].save(CACHE / f"preview_{i:03d}.png")
    if pick is not None:
        return

    if "--keep" in sys.argv:
        for k, im in enumerate(out):
            im.save(CACHE / f"frame_{k:03d}.png")
    durations = [1000 // FPS] * len(out)
    durations[0] = 900  # a moment on the whole globe
    durations[-1] = 2200  # and on the tilted view of Kauai
    path = ASSETS / "grid_zoom_kauai.webp"
    out[0].save(
        path,
        save_all=True,
        append_images=out[1:],
        duration=durations,
        loop=0,
        quality=40,
        method=6,
    )
    print(f"\nwrote {path.relative_to(ROOT)} ({path.stat().st_size / 1e6:.1f} MB)")


if __name__ == "__main__":
    main()
