#!/usr/bin/env python3
"""Animated WebP for the README: four grids, a 3D flight from the globe down to Kauai.

Each panel follows the same camera. It starts on the whole globe, with North America in
view and every grid at its coarsest level, then pans and zooms to Hawaii while each grid
steps one level at a time to finer cells, then tilts over Kauai. Cells are drawn as
wireframes, like the README's world map, from this repository's own grid code
(``cargo run --example cell_boundaries``). At the end the wireframes fill in and rise into
columns of Kauai's mean elevation per cell, as in the README's four-grid view of the
island, with the elevations aggregated by this repository's own command line from the
Copernicus GLO-30 DEM.

    cargo build --release -p dggs-stream-core --example cell_boundaries -p dggs-stream-cli
    python3 scripts/generate_grid_zoom.py

writes ``assets/grid_zoom_kauai.webp``. Natural Earth land and the two DEM tiles are
downloaded once into ``target/grid_zoom_cache``.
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
CLI = ROOT / "target" / "release" / "dggs-stream-cli"

NE = "https://raw.githubusercontent.com/nvkelso/natural-earth-vector/master/geojson/{}.geojson"
# Kauai straddles 22°N, so it spans two Copernicus GLO-30 tiles.
DEM = (
    "https://copernicus-dem-30m.s3.amazonaws.com/Copernicus_DSM_COG_10_{0}_00_W160_00_DEM/"
    "Copernicus_DSM_COG_10_{0}_00_W160_00_DEM.tif"
)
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
END = (
    21.98,
    -159.6,
)  # just south of Kauai's middle, so the tilted view holds the island
A_START = 4.2  # camera altitude in Earth radii: the whole globe fits a panel
A_END = 80 / EARTH_KM
PITCH_WIRE = math.radians(45)  # the tilt over the wireframes
PITCH_END = math.radians(52)  # and over the elevation columns
TARGET_PX = 22  # cell edge on screen at the final level
EXAGGERATE = 8.0  # vertical exaggeration of the columns
FOCUS = (22.1, -159.55)  # as the columns rise the camera closes in on western Kauai
CLOSE_IN = 0.8  # to this fraction of its altitude
# Viridis, low to high, for the columns.
VIRIDIS = [
    (68, 1, 84),
    (72, 40, 120),
    (62, 74, 137),
    (49, 104, 142),
    (38, 130, 142),
    (31, 158, 137),
    (53, 183, 121),
    (110, 206, 88),
    (181, 222, 43),
    (253, 231, 37),
]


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
    """The camera per frame: hold on the globe, fly to Kauai, tilt, then the columns rise."""
    hold, fly, tilt, rise = 12, 66, 18, 26
    frames = []
    for i in range(hold + fly + tilt + rise):
        if i < hold:
            t_fly, t_tilt, t_rise = 0.0, 0.0, 0.0
        elif i < hold + fly:
            t_fly, t_tilt, t_rise = (i - hold) / (fly - 1), 0.0, 0.0
        elif i < hold + fly + tilt:
            t_fly, t_tilt, t_rise = 1.0, (i - hold - fly) / (tilt - 1), 0.0
        else:
            t_fly, t_tilt, t_rise = 1.0, 1.0, (i - hold - fly - tilt) / (rise - 1)
        pan = ease(t_fly / 0.62)
        lat, lng = slerp_latlng(START, END, pan)
        alt = math.exp(
            math.log(A_START) + (math.log(A_END) - math.log(A_START)) * ease(t_fly)
        )
        if t_rise > 0:
            lat, lng = slerp_latlng(END, FOCUS, ease(t_rise))
            alt *= 1 - (1 - CLOSE_IN) * ease(t_rise)
        frames.append(
            dict(
                lat=lat,
                lng=lng,
                alt=alt,
                pitch=PITCH_WIRE * ease(t_tilt)
                + (PITCH_END - PITCH_WIRE) * ease(t_rise),
                heading=0.0,
                zoom=ease(t_fly),
                rise=t_rise,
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


def elevations(grid: str, res: int) -> dict[str, float]:
    """Mean elevation per cell from the CLI, keyed like the helper's cell ids.

    Each DEM tile is scanned on its own; a cell on the tiles' shared edge combines its
    two partial means by their pixel counts.
    """
    total: dict[str, list[float]] = {}
    for tile in ("N21", "N22"):
        dem = fetch(DEM.format(tile), f"kauai_dem_{tile}.tif")
        rows = subprocess.run(
            [str(CLI), "jsonl", str(dem), "--grid", grid, "-r", str(res)],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.splitlines()
        for line in rows:
            row = json.loads(line)
            if row.get("mean") is None:
                continue
            key = row[f"{grid}_hex"].lower()
            acc = total.setdefault(key, [0.0, 0.0])
            acc[0] += row["mean"] * row["count"]
            acc[1] += row["count"]
    return {k: s / c for k, (s, c) in total.items() if c > 0}


def viridis(v: float) -> tuple[int, int, int]:
    x = min(1.0, max(0.0, v)) * (len(VIRIDIS) - 1)
    k = min(int(x), len(VIRIDIS) - 2)
    t = x - k
    a, b = VIRIDIS[k], VIRIDIS[k + 1]
    return tuple(int(a[i] + (b[i] - a[i]) * t) for i in range(3))


def draw_columns(d, cam, ids, grid, cells, elev, top_m, fill, grow):
    """Cells as columns of their mean elevation, drawn back to front."""
    prisms = []
    for cid in ids:
        ring = cells.outlines[(grid, cid)]
        if not (cam.facing(ring).all() and cam.in_front(ring).all()):
            continue
        h = max(0.0, elev.get(cid, 0.0))
        lift = 1 + h * EXAGGERATE * grow / (EARTH_KM * 1000)
        c = ring.mean(axis=0)
        prisms.append((np.linalg.norm(c * lift - cam.pos), ring, ring * lift, c, h))
    prisms.sort(key=lambda x: -x[0])
    a = int(255 * fill)
    for _, ring, top, c, h in prisms:
        col = viridis(h / top_m)
        pt, _ = cam.project(top)
        if h > 0 and grow > 0:
            pb, _ = cam.project(ring)
            m = len(ring)
            for k in range(m):
                j = (k + 1) % m
                mid = (ring[k] + ring[j]) / 2
                out = mid - c
                if out @ (cam.pos - mid) <= 0:
                    continue  # this wall faces away from the camera
                # Light from the north-west: walls facing it are brighter.
                light = 0.5 + 0.25 * (out @ cam.right < 0) + 0.1 * (out @ cam.up > 0)
                wall = tuple(int(v * light) for v in col)
                d.polygon(
                    [tuple(pb[k]), tuple(pb[j]), tuple(pt[j]), tuple(pt[k])],
                    fill=wall + (a,),
                )
        d.polygon([tuple(p) for p in pt], fill=col + (a,), outline=(0, 0, 0, a // 3))


# ---------------------------------------------------------------- drawing
def draw_panel(
    cam: Camera,
    fr,
    grid,
    label,
    color,
    word,
    cells: Cells,
    land,
    levels,
    font,
    small,
    elev=None,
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
        # At the end the wireframes fill in, then rise into elevation columns.
        fill = ease(fr["rise"] / 0.35)
        grow = ease((fr["rise"] - 0.2) / 0.8)
        if elev is not None and fill > 0:
            draw_columns(d, cam, ids, grid, cells, elev, 1300.0, fill, grow)
        a = int(235 * alpha * (1 - fill))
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

    elev = {g: elevations(g, final[g]) for g, *_ in GRIDS}
    print({g: final[g] for g in final})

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
                elev[g],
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
    durations[-1] = 2600  # and on Kauai's elevation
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
