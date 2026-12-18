#!/usr/bin/env python3
"""Generate the transfer-mode and sampling illustrations under ``assets/``.

The figures are drawn from real geometry rather than by hand: overlap fractions come from
clipping each cell polygon against the pixel squares, interpolated values and stencil
weights use the same Catmull-Rom and normalized Lanczos (a = 3) kernels as
``crates/dggs-stream-core/src/transfer/interp.rs``, and the numbers printed in the figures
are computed here. Run from the repository root::

    python3 scripts/generate_transfer_figures.py

It writes ``assets/transfer_modes_overview.svg``, ``assets/subpixel_vs_subcell.svg``,
``assets/interpolation_kernels.svg``, ``assets/subcell_sampling_benefit.svg``,
``assets/overlay_modes.svg``, ``assets/poles_antimeridian.svg``,
``assets/auto_resolution.svg``, ``assets/edge_tracing.svg``,
``assets/polygon_fill_modes.svg``, ``assets/bbox_pruning.svg``,
``assets/example_s2_snowpack.svg``, ``assets/example_healpix_temperature.svg``,
``assets/example_h3_flood.svg``, ``assets/example_a5_wetland.svg``, ``assets/readme_example.svg``,
``assets/example_h3_canopy.svg``,
``assets/example_stream_wildfire.svg``,
``assets/mode_speed_ratio.svg`` and
``assets/accuracy_vs_overlay.svg`` (whose data it reads
from the tables in ``docs/transfer-modes.md``).
"""

from __future__ import annotations

import math
import re
from pathlib import Path

ASSETS = Path(__file__).resolve().parent.parent / "assets"

# Palette shared with assets/sampling_patterns.svg.
BG = "#0f172a"
CARD = "#1e293b"
EDGE = "#334155"
GRID = "#475569"
TEXT = "#f8fafc"
MUTED = "#94a3b8"
CYAN = "#38bdf8"
AMBER = "#fbbf24"
EMERALD = "#34d399"
ROSE = "#fb7185"
VIOLET = "#a78bfa"
FONT = "ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif"
MONO = "ui-monospace, SFMono-Regular, Menlo, monospace"

RGSS = [(3 / 8, 1 / 8), (7 / 8, 3 / 8), (1 / 8, 5 / 8), (5 / 8, 7 / 8)]
GRID16 = [((i + 0.5) / 4, (j + 0.5) / 4) for j in range(4) for i in range(4)]


# --------------------------------------------------------------------------- geometry


def hexagon(cx: float, cy: float, r: float) -> list[tuple[float, float]]:
    """Pointy-top hexagon with circumradius ``r``."""
    return [
        (
            cx + r * math.cos(math.radians(90 + 60 * k)),
            cy + r * math.sin(math.radians(90 + 60 * k)),
        )
        for k in range(6)
    ]


def area(poly: list[tuple[float, float]]) -> float:
    s = 0.0
    for (x0, y0), (x1, y1) in zip(poly, poly[1:] + poly[:1]):
        s += x0 * y1 - x1 * y0
    return abs(s) / 2


def clip(poly, x0, y0, x1, y1):
    """Sutherland-Hodgman clip of ``poly`` to an axis-aligned box."""

    def side(pts, inside, cross):
        out = []
        for i, cur in enumerate(pts):
            prev = pts[i - 1]
            if inside(cur):
                if not inside(prev):
                    out.append(cross(prev, cur))
                out.append(cur)
            elif inside(prev):
                out.append(cross(prev, cur))
        return out

    def at_x(x):
        return lambda a, b: (x, a[1] + (b[1] - a[1]) * (x - a[0]) / (b[0] - a[0]))

    def at_y(y):
        return lambda a, b: (a[0] + (b[0] - a[0]) * (y - a[1]) / (b[1] - a[1]), y)

    pts = list(poly)
    for inside, cross in (
        (lambda p: p[0] >= x0, at_x(x0)),
        (lambda p: p[0] <= x1, at_x(x1)),
        (lambda p: p[1] >= y0, at_y(y0)),
        (lambda p: p[1] <= y1, at_y(y1)),
    ):
        if not pts:
            break
        pts = side(pts, inside, cross)
    return pts


def centroid(poly):
    a = cx = cy = 0.0
    for (x0, y0), (x1, y1) in zip(poly, poly[1:] + poly[:1]):
        c = x0 * y1 - x1 * y0
        a += c
        cx += (x0 + x1) * c
        cy += (y0 + y1) * c
    return cx / (3 * a), cy / (3 * a)


def inside(poly, x, y) -> bool:
    hit = False
    for (x0, y0), (x1, y1) in zip(poly, poly[1:] + poly[:1]):
        if (y0 > y) != (y1 > y) and x < x0 + (x1 - x0) * (y - y0) / (y1 - y0):
            hit = not hit
    return hit


def star_map(poly, cx, cy, u, v):
    """Map a ``[0, 1]^2`` offset radially from the unit square onto a star-shaped polygon."""
    dx, dy = 2 * u - 1, 2 * v - 1
    if dx == 0 and dy == 0:
        return cx, cy
    sq = max(abs(dx), abs(dy))  # distance to the square's edge along this ray, in units
    ang = math.atan2(dy, dx)
    ux, uy = math.cos(ang), math.sin(ang)
    reach = math.inf
    for (x0, y0), (x1, y1) in zip(poly, poly[1:] + poly[:1]):
        ex, ey = x1 - x0, y1 - y0
        den = ux * ey - uy * ex
        if abs(den) < 1e-12:
            continue
        t = ((x0 - cx) * ey - (y0 - cy) * ex) / den
        s = ((x0 - cx) * uy - (y0 - cy) * ux) / den
        if t > 0 and -1e-9 <= s <= 1 + 1e-9:
            reach = min(reach, t)
    # The square's edge (sq = 1) maps onto the polygon's edge along the same ray.
    return cx + ux * reach * sq, cy + uy * reach * sq


# ---------------------------------------------------------------------------- kernels


def cubic_weights(t):
    t2, t3 = t * t, t * t * t
    return [
        0.5 * (-t3 + 2 * t2 - t),
        0.5 * (3 * t3 - 5 * t2 + 2),
        0.5 * (-3 * t3 + 4 * t2 + t),
        0.5 * (t3 - t2),
    ]


def lanczos_weights(t):
    def k(x):
        if x == 0:
            return 1.0
        px = math.pi * x
        return 3 * math.sin(px) * math.sin(px / 3) / (px * px)

    w = [k(t - (i - 2)) for i in range(6)]
    s = sum(w)
    return [v / s for v in w]


def taps_1d(method: str, x: float):
    """``(first index, weights)`` for a point ``x`` in pixel-center units (centers at integers)."""
    if method == "nearest":
        return round(x), [1.0]
    base = math.floor(x)
    t = x - base
    if method == "bilinear":
        return base, [1 - t, t]
    if method == "bicubic":
        return base - 1, cubic_weights(t)
    return base - 2, lanczos_weights(t)


def interp_1d(values, method, x):
    first, w = taps_1d(method, x)
    n = len(values)
    return sum(wi * values[min(max(first + i, 0), n - 1)] for i, wi in enumerate(w))


def bilinear_2d(values, x, y):
    """Bilinear value at pixel-edge coordinates ``(x, y)``; ``values[row][col]``, edges repeat."""
    rows, cols = len(values), len(values[0])
    xc, yc = x - 0.5, y - 0.5
    i0, j0 = math.floor(xc), math.floor(yc)
    tx, ty = xc - i0, yc - j0

    def v(i, j):
        return values[min(max(j, 0), rows - 1)][min(max(i, 0), cols - 1)]

    return (
        v(i0, j0) * (1 - tx) * (1 - ty)
        + v(i0 + 1, j0) * tx * (1 - ty)
        + v(i0, j0 + 1) * (1 - tx) * ty
        + v(i0 + 1, j0 + 1) * tx * ty
    )


# ------------------------------------------------------------------------------- SVG


def mix(c0: str, c1: str, t: float) -> str:
    t = min(max(t, 0.0), 1.0)
    a = [int(c0[i : i + 2], 16) for i in (1, 3, 5)]
    b = [int(c1[i : i + 2], 16) for i in (1, 3, 5)]
    return "#" + "".join(f"{round(x + (y - x) * t):02x}" for x, y in zip(a, b))


def pts(poly) -> str:
    return " ".join(f"{x:.2f},{y:.2f}" for x, y in poly)


def esc(s: str) -> str:
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


KEY_H = 34  # height of the pixel / cell key strip at the foot of a figure


class Svg:
    """A figure. With ``key``, a strip below ``h`` explains how pixels and cells are drawn."""

    def __init__(self, w: int, h: int, title: str, key: bool = False):
        self.w, self.h, self.key = w, h, key
        total = h + (KEY_H if key else 0)
        self.parts = [
            f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {total}" width="100%" '
            f'role="img" aria-label="{esc(title)}" style="background-color: {BG}; font-family: {FONT};">',
            f"<title>{esc(title)}</title>",
            # Cells are thick, round-cornered outlines with a dark halo, so they stand out
            # from the thin grey pixel grid whatever is shaded underneath.
            "<style>.cell { stroke-width: 3px; stroke-linejoin: round; filter: url(#cellHalo); }</style>",
            f'<rect width="{w}" height="{total}" fill="{BG}"/>',
            "<defs>",
            f'<linearGradient id="cardGrad" x1="0%" y1="0%" x2="100%" y2="100%">'
            f'<stop offset="0%" stop-color="{CARD}"/><stop offset="100%" stop-color="{BG}"/>'
            "</linearGradient>",
            '<filter id="cellHalo" x="-20%" y="-20%" width="140%" height="140%">'
            '<feMorphology in="SourceAlpha" operator="dilate" radius="1.8" result="wide"/>'
            f'<feFlood flood-color="{BG}" flood-opacity="0.85"/>'
            '<feComposite in2="wide" operator="in" result="halo"/>'
            '<feMerge><feMergeNode in="halo"/><feMergeNode in="SourceGraphic"/></feMerge>'
            "</filter>",
            "</defs>",
        ]

    def add(self, s: str):
        self.parts.append(s)

    def text(
        self,
        x,
        y,
        s,
        size=12,
        fill=TEXT,
        weight=400,
        anchor="start",
        mono=False,
        italic=False,
    ):
        fam = f' font-family="{MONO}"' if mono else ""
        it = ' font-style="italic"' if italic else ""
        self.add(
            f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size}" font-weight="{weight}" fill="{fill}" '
            f'text-anchor="{anchor}"{fam}{it}>{s}</text>'
        )

    def card(self, x, y, w, h, badge, badge_color, title, subtitle):
        self.add(
            f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="14" fill="url(#cardGrad)" '
            f'stroke="{EDGE}" stroke-width="1.5"/>'
        )
        bw = 7.2 * len(badge) + 18
        self.add(
            f'<rect x="{x + 14}" y="{y + 14}" width="{bw:.0f}" height="22" rx="6" fill="{badge_color}" '
            f'fill-opacity="0.18" stroke="{badge_color}" stroke-width="1"/>'
        )
        self.text(x + 14 + bw / 2, y + 29, esc(badge), 11, badge_color, 700, "middle")
        self.text(x + 14, y + 60, title, 16, TEXT, 700)
        self.text(x + 14, y + 79, subtitle, 12, MUTED, 500)

    def lines(self, x, y, rows, size=12, gap=17, fill=MUTED):
        for i, row in enumerate(rows):
            self.text(x, y + i * gap, row, size, fill, 500)

    def save(self, name: str):
        if self.key:
            y = self.h + 4
            x = 24
            # Pixel: a 2 x 2 patch of the checkered raster.
            for j in range(2):
                for i in range(2):
                    shade = 0.10 if (i + j) % 2 == 0 else 0.02
                    self.add(
                        f'<rect x="{x + i * 11}" y="{y + j * 11}" width="11" height="11" fill="{TEXT}" '
                        f'fill-opacity="{shade}" stroke="{GRID}" stroke-width="1"/>'
                    )
            self.text(
                x + 30, y + 15, "pixels: thin grey squares, checkered", 12, MUTED, 600
            )
            hx = x + 300
            self.add(
                f'<polygon class="cell" points="{pts(hexagon(hx, y + 11, 11))}" fill="none" stroke="{TEXT}"/>'
            )
            self.text(
                hx + 20,
                y + 15,
                "cells: thick outlines (color marks the cell or its role)",
                12,
                MUTED,
                600,
            )
        self.add("</svg>")
        (ASSETS / name).write_text("\n".join(self.parts) + "\n", encoding="utf-8")
        print(f"wrote assets/{name}")


def code(s, color=CYAN):
    return f'<tspan font-family="{MONO}" fill="{color}">{s}</tspan>'


def tag(svg, x, y, s, size=10, fill=TEXT, weight=700, anchor="middle"):
    """Text on a small dark tab, so it stays legible on top of cell outlines and their halos."""
    w = 0.62 * size * len(s) + 6
    left = {"middle": x - w / 2, "end": x - w + 3}.get(anchor, x - 3)
    svg.add(
        f'<rect x="{left:.1f}" y="{y - size:.1f}" width="{w:.1f}" height="{size + 4}" rx="3" '
        f'fill="{BG}" fill-opacity="0.8"/>'
    )
    svg.text(x, y, s, size, fill, weight, anchor)


def dot(svg, x, y, r=3.5, fill=TEXT, stroke=None):
    st = f' stroke="{stroke}" stroke-width="1.5"' if stroke else ""
    svg.add(f'<circle cx="{x:.2f}" cy="{y:.2f}" r="{r}" fill="{fill}"{st}/>')


def pixel_grid(
    svg, ox, oy, n_cols, n_rows, p, stroke=GRID, dash=None, width=1, checker=True
):
    d = f' stroke-dasharray="{dash}"' if dash else ""
    if checker:
        # A faint checkerboard makes the pixels read as raster tiles, not as outlines.
        for j in range(n_rows):
            for i in range(n_cols):
                if (i + j) % 2 == 0:
                    svg.add(
                        f'<rect x="{ox + i * p:.1f}" y="{oy + j * p:.1f}" width="{p:.1f}" height="{p:.1f}" '
                        f'fill="{TEXT}" fill-opacity="0.055"/>'
                    )
    for i in range(n_cols + 1):
        svg.add(
            f'<line x1="{ox + i * p:.1f}" y1="{oy}" x2="{ox + i * p:.1f}" y2="{oy + n_rows * p}" '
            f'stroke="{stroke}" stroke-width="{width}"{d}/>'
        )
    for j in range(n_rows + 1):
        svg.add(
            f'<line x1="{ox}" y1="{oy + j * p:.1f}" x2="{ox + n_cols * p}" y2="{oy + j * p:.1f}" '
            f'stroke="{stroke}" stroke-width="{width}"{d}/>'
        )


# ------------------------------------------------------------- figure 1: the three modes


def overview():
    W, H = 1040, 610
    svg = Svg(
        W,
        H,
        "Transfer modes: assign_centers, interpolate and overlay on the same pixels",
        key=True,
    )
    cw, ch, top = 320, 440, 20
    p, n = 36, 6  # 6 x 6 pixels of 36 px for the two pixel-dense cards
    g = (cw - n * p) / 2  # left inset of the grid inside a card
    gy = top + 100

    # One hexagonal cell, about 7.7 pixels in area, offset so that its edges cut pixels.
    hx, hy, hr = n * p / 2 + 5, n * p / 2 - 4, 62
    cell = hexagon(hx, hy, hr)
    fracs = {}
    for j in range(n):
        for i in range(n):
            c = clip(cell, i * p, j * p, (i + 1) * p, (j + 1) * p)
            fracs[(i, j)] = area(c) / (p * p) if len(c) >= 3 else 0.0
    centred = {k for k in fracs if inside(cell, (k[0] + 0.5) * p, (k[1] + 0.5) * p)}
    lost = max((k for k in fracs if k not in centred), key=lambda k: fracs[k])
    gained = min(centred, key=lambda k: fracs[k])
    ratio = area(cell) / (p * p)

    def hex_outline(ox, oy, color=TEXT, width=2.2):
        svg.add(
            f'<polygon class="cell" points="{pts([(ox + x, oy + y) for x, y in cell])}" fill="none" '
            f'stroke="{color}" stroke-width="{width}" stroke-linejoin="round"/>'
        )

    # ---- card 1: assign_centers
    x0 = 20
    svg.card(
        x0,
        top,
        cw,
        ch,
        "DEFAULT",
        CYAN,
        "assign_centers",
        "each pixel goes to the cell holding its center",
    )
    ox, oy = x0 + g, gy
    for (i, j), _ in fracs.items():
        if (i, j) in centred:
            svg.add(
                f'<rect x="{ox + i * p}" y="{oy + j * p}" width="{p}" height="{p}" fill="{CYAN}" fill-opacity="0.35"/>'
            )
    pixel_grid(svg, ox, oy, n, n, p)
    for i, j in ((lost[0], lost[1]), (gained[0], gained[1])):
        color = AMBER if (i, j) == lost else ROSE
        svg.add(
            f'<rect x="{ox + i * p + 1.5}" y="{oy + j * p + 1.5}" width="{p - 3}" height="{p - 3}" '
            f'fill="none" stroke="{color}" stroke-width="2.5"/>'
        )
    hex_outline(ox, oy)
    for j in range(n):
        for i in range(n):
            fill = CYAN if (i, j) in centred else GRID
            dot(svg, ox + (i + 0.5) * p, oy + (j + 0.5) * p, 3, fill)
    for k, color in ((lost, AMBER), (gained, ROSE)):
        tag(
            svg,
            ox + (k[0] + 0.5) * p,
            oy + (k[1] + 0.5) * p - 6,
            f"{fracs[k] * 100:.0f}%",
            10,
            color,
        )
    svg.lines(
        x0 + 16,
        oy + n * p + 30,
        [
            f'<tspan fill="{CYAN}">■</tspan> center inside: counted whole',
            f'<tspan fill="{AMBER}">□</tspan> {fracs[lost] * 100:.0f}% inside, center outside: counted 0',
            f'<tspan fill="{ROSE}">□</tspan> {fracs[gained] * 100:.0f}% inside, center inside: counted 100%',
            "Fastest; edges are stair-stepped.",
        ],
    )

    # ---- card 2: interpolate
    x0 = 20 + cw + 20
    svg.card(
        x0,
        top,
        cw,
        ch,
        "CELLS < PIXELS",
        VIOLET,
        "interpolate",
        "each cell reads the field at its center",
    )
    P = 72  # 3 x 3 large pixels
    vals = [[20, 45, 70], [35, 60, 95], [55, 85, 100]]
    ox, oy = x0 + (cw - 3 * P) / 2, gy
    svg.add(
        f'<clipPath id="ipClip"><rect x="{ox}" y="{oy}" width="{3 * P}" height="{3 * P}"/></clipPath>'
    )
    r = 11
    dxh, dyh = math.sqrt(3) * r, 1.5 * r
    svg.add('<g clip-path="url(#ipClip)">')
    pick = None
    for row in range(-1, int(3 * P / dyh) + 2):
        for col in range(-1, int(3 * P / dxh) + 2):
            cx = col * dxh + (dxh / 2 if row % 2 else 0)
            cy = row * dyh
            v = bilinear_2d(vals, cx / P, cy / P)
            fill = mix("#1e3a8a", "#7dd3fc", (v - 20) / 80)
            svg.add(
                f'<polygon points="{pts(hexagon(ox + cx, oy + cy, r))}" fill="{fill}" stroke="{BG}" stroke-width="0.8"/>'
            )
            if row == 5 and col == 6:
                pick = (cx, cy, v)
    svg.add("</g>")
    pixel_grid(svg, ox, oy, 3, 3, P, stroke=TEXT, width=1.4)
    for j in range(3):
        for i in range(3):
            dot(svg, ox + (i + 0.5) * P, oy + (j + 0.5) * P, 3, TEXT)
    pcx, pcy, pv = pick
    i0, j0 = math.floor(pcx / P - 0.5), math.floor(pcy / P - 0.5)
    for di in (0, 1):
        for dj in (0, 1):
            svg.add(
                f'<line x1="{ox + pcx:.1f}" y1="{oy + pcy:.1f}" x2="{ox + (i0 + di + 0.5) * P:.1f}" '
                f'y2="{oy + (j0 + dj + 0.5) * P:.1f}" stroke="{AMBER}" stroke-width="1.4" stroke-dasharray="3,2"/>'
            )
    svg.add(
        f'<polygon class="cell" points="{pts(hexagon(ox + pcx, oy + pcy, r))}" fill="none" stroke="{AMBER}" stroke-width="2.2"/>'
    )
    dot(svg, ox + pcx, oy + pcy, 2.6, AMBER)
    svg.lines(
        x0 + 16,
        oy + 3 * P + 30,
        [
            f"Cells are about {1 / (2.598 * r * r / (P * P)):.0f}× smaller than a pixel here.",
            f'<tspan fill="{AMBER}">◇</tspan> one cell: the 4 nearest pixel centers,',
            f"   blended ({code('bilinear')}), give it {pv:.1f}.",
            "Every cell gets a value; no new detail.",
        ],
    )

    # ---- card 3: overlay
    x0 = 20 + 2 * (cw + 20)
    svg.card(
        x0,
        top,
        cw,
        ch,
        "EXACT",
        EMERALD,
        "overlay",
        "each pixel weighted by the part inside the cell",
    )
    ox, oy = x0 + g, gy
    for (i, j), f in fracs.items():
        if f > 0:
            svg.add(
                f'<rect x="{ox + i * p}" y="{oy + j * p}" width="{p}" height="{p}" fill="{EMERALD}" '
                f'fill-opacity="{0.08 + 0.42 * f:.3f}"/>'
            )
    pixel_grid(svg, ox, oy, n, n, p)
    hex_outline(ox, oy)
    for (i, j), f in fracs.items():
        if 0.005 < f < 0.995:
            color = AMBER if (i, j) == lost else ROSE if (i, j) == gained else TEXT
            tag(
                svg,
                ox + (i + 0.5) * p,
                oy + (j + 0.5) * p + 4,
                f"{f * 100:.0f}",
                10,
                color,
            )
    svg.lines(
        x0 + 16,
        oy + n * p + 30,
        [
            "Numbers: % of each edge pixel inside the cell,",
            "used as its weight; whole pixels weigh 1.",
            f'Same <tspan fill="{AMBER}">{fracs[lost] * 100:.0f}</tspan> and <tspan fill="{ROSE}">{fracs[gained] * 100:.0f}</tspan> pixels, now split exactly.',
            f"Weights add up to the cell's area ({ratio:.2f} px).",
        ],
    )

    # ---- size axis
    ay = top + ch + 20
    svg.add(
        f'<rect x="20" y="{ay}" width="{W - 40}" height="{H - ay - 20}" rx="14" fill="url(#cardGrad)" '
        f'stroke="{EDGE}" stroke-width="1.5"/>'
    )
    svg.text(36, ay + 26, "Which mode fits: cell area ÷ pixel area", 14, TEXT, 700)
    lx0, lx1, ly = 70, W - 70, ay + 72
    mid = lx0 + (lx1 - lx0) * 0.3
    svg.add(
        f'<rect x="{lx0}" y="{ly - 9}" width="{mid - lx0:.0f}" height="18" rx="4" fill="{VIOLET}" fill-opacity="0.35"/>'
    )
    svg.add(
        f'<rect x="{mid:.0f}" y="{ly - 9}" width="{lx1 - mid:.0f}" height="18" rx="4" fill="{EMERALD}" fill-opacity="0.3"/>'
    )
    svg.add(
        f'<line x1="{mid:.0f}" y1="{ly - 16}" x2="{mid:.0f}" y2="{ly + 16}" stroke="{TEXT}" stroke-width="2"/>'
    )
    svg.text(mid, ly + 30, "1 : 1", 12, TEXT, 700, "middle")
    svg.text(lx0, ly + 30, "cells smaller than pixels", 12, MUTED, 500)
    svg.text(lx1, ly + 30, "many pixels per cell", 12, MUTED, 500, "end")
    svg.text((lx0 + mid) / 2, ly + 4, "interpolate", 12, TEXT, 700, "middle")
    svg.text(
        (mid + lx1) / 2, ly + 4, "overlay (exact everywhere)", 12, TEXT, 700, "middle"
    )
    svg.text(
        (mid + lx1) / 2,
        ly - 18,
        f"{code('assign_centers', CYAN)}: faster from ~1 to ~12 pixels per cell, at the cost of edge errors",
        11,
        MUTED,
        500,
        "middle",
    )
    svg.save("transfer_modes_overview.svg")


# ------------------------------------------------- figure 2: sub-pixel vs sub-cell samples


def subpixel_vs_subcell():
    W, H = 1040, 580
    svg = Svg(
        W,
        H,
        "Sub-pixel sampling (assign_centers) versus sub-cell sampling (interpolate)",
        key=True,
    )
    cw, ch, top = 490, 540, 20

    # ---- left: sub-pixel
    x0 = 20
    svg.card(
        x0,
        top,
        cw,
        ch,
        "SUB-PIXEL",
        CYAN,
        "assign_centers + sampling",
        "points inside each pixel decide where its pieces go",
    )
    S = 170
    # A cell boundary crossing the pixel: cell B lies right of the polyline.
    border = [(0.5, 0.0), (0.72, 0.5), (1.0, 0.8)]
    region_b = [(0.5, 0.0), (1.0, 0.0), (1.0, 0.8), (0.72, 0.5)]
    share_b = area(region_b)
    region_a = [(0.0, 0.0), (0.5, 0.0), (0.72, 0.5), (1.0, 0.8), (1.0, 1.0), (0.0, 1.0)]

    def panel(px, py, samples, label):
        def sp(poly):
            return [(px + u * S, py + v * S) for u, v in poly]

        svg.add(
            f'<polygon points="{pts(sp(region_a))}" fill="{CYAN}" fill-opacity="0.16"/>'
        )
        svg.add(
            f'<polygon points="{pts(sp(region_b))}" fill="{AMBER}" fill-opacity="0.16"/>'
        )
        svg.add(
            f'<rect x="{px}" y="{py}" width="{S}" height="{S}" fill="none" stroke="{GRID}" stroke-width="1.5"/>'
        )
        svg.add(
            f'<polyline class="cell" points="{pts(sp(border))}" fill="none" stroke="{TEXT}" stroke-width="2.4" stroke-linejoin="round"/>'
        )
        svg.text(px + 14, py + S - 14, "cell A", 12, CYAN, 700)
        svg.text(px + S - 12, py + 22, "cell B", 12, AMBER, 700, "end")
        a = 0.0
        for u, v in samples:
            in_b = inside(region_b, u, v)
            a += 0 if in_b else 1 / len(samples)
            dot(svg, px + u * S, py + v * S, 6, AMBER if in_b else CYAN, BG)
        svg.text(px + S / 2, py - 12, label, 13, TEXT, 700, "middle")
        svg.text(
            px + S / 2,
            py + S + 24,
            f'<tspan fill="{CYAN}">A {a * 100:.0f}%</tspan>  ·  <tspan fill="{AMBER}">B {(1 - a) * 100:.0f}%</tspan>',
            13,
            TEXT,
            700,
            "middle",
        )

    py = top + 130
    panel(x0 + 50, py, [(0.5, 0.5)], f"{code('center')} (1 point)")
    panel(x0 + cw - 50 - S, py, RGSS, f"{code('rgss')} (4 points)")
    svg.text(
        x0 + cw / 2,
        py + S + 50,
        f"exact split (overlay): A {(1 - share_b) * 100:.0f}% · B {share_b * 100:.0f}%",
        12,
        MUTED,
        600,
        "middle",
    )
    svg.lines(
        x0 + 18,
        py + S + 92,
        [
            "One pixel, enlarged, with a cell edge running through it.",
            "Every sample carries the pixel's own value; the points only",
            "decide which cell each share of it lands in. More points =",
            "a finer split of edge pixels (anti-aliasing), never new values.",
            "Helps where cells hold a few pixels or more.",
        ],
    )

    # ---- right: sub-cell
    x0 = 20 + cw + 20
    svg.card(
        x0,
        top,
        cw,
        ch,
        "SUB-CELL",
        VIOLET,
        "interpolate + sampling",
        "points inside each cell read the interpolated field",
    )
    P = 130
    vals = [[30, 70], [50, 100]]
    ox, oy = x0 + (cw - 2 * P) / 2, top + 108
    for j in range(2):
        for i in range(2):
            fill = mix("#1e3a8a", "#7dd3fc", (vals[j][i] - 20) / 80)
            svg.add(
                f'<rect x="{ox + i * P}" y="{oy + j * P}" width="{P}" height="{P}" fill="{fill}" fill-opacity="0.55"/>'
            )
    pixel_grid(svg, ox, oy, 2, 2, P, stroke=TEXT, width=1.2)
    for j in range(2):
        for i in range(2):
            cx, cy = ox + (i + 0.5) * P, oy + (j + 0.5) * P
            dot(svg, cx, cy, 3.5, TEXT)
            svg.text(cx, cy - 9, str(vals[j][i]), 12, TEXT, 700, "middle")
    # A cell well under a pixel in size, between the four pixel centers.
    hcx, hcy, hr = P * 0.95, P * 1.08, 44
    cell = hexagon(hcx, hcy, hr)
    svg.add(
        f'<polygon class="cell" points="{pts([(ox + x, oy + y) for x, y in cell])}" fill="{BG}" fill-opacity="0.35" '
        f'stroke="{TEXT}" stroke-width="2.2"/>'
    )
    samples = [star_map(cell, hcx, hcy, u, v) for u, v in RGSS]
    sv = [bilinear_2d(vals, sx / P, sy / P) for sx, sy in samples]
    sx, sy = samples[1]
    for i in range(2):
        for j in range(2):
            svg.add(
                f'<line x1="{ox + sx:.1f}" y1="{oy + sy:.1f}" x2="{ox + (i + 0.5) * P:.1f}" y2="{oy + (j + 0.5) * P:.1f}" '
                f'stroke="{AMBER}" stroke-width="1.2" stroke-dasharray="3,3" stroke-opacity="0.9"/>'
            )
    for (sx, sy), v in zip(samples, sv):
        dot(svg, ox + sx, oy + sy, 6, EMERALD, BG)
        # Label each sample outward from the cell's center, on a dark tab.
        ang = math.atan2(sy - hcy, sx - hcx)
        lx, ly = ox + sx + 20 * math.cos(ang), oy + sy + 20 * math.sin(ang)
        svg.add(
            f'<rect x="{lx - 13:.1f}" y="{ly - 9:.1f}" width="26" height="16" rx="4" fill="{BG}" fill-opacity="0.85"/>'
        )
        svg.text(lx, ly + 4, f"{v:.0f}", 11, EMERALD, 700, "middle")
    centre = bilinear_2d(vals, hcx / P, hcy / P)
    mean = sum(sv) / len(sv)
    sd = math.sqrt(sum((v - mean) ** 2 for v in sv) / (len(sv) - 1))
    ty = oy + 2 * P + 30
    svg.text(
        x0 + 18,
        ty,
        f"{code('center', VIOLET)}: count 1 · mean {centre:.1f} · min = max · stddev 0",
        12,
        TEXT,
        600,
    )
    svg.text(
        x0 + 18,
        ty + 20,
        f"{code('rgss', EMERALD)}: count 1 · mean {mean:.1f} · min {min(sv):.0f} · max {max(sv):.0f} · stddev {sd:.1f}",
        12,
        TEXT,
        600,
    )
    svg.lines(
        x0 + 18,
        ty + 48,
        [
            "One cell, smaller than the pixels (values shown at their centers).",
            "Each sample is a position in the cell; its value is interpolated",
            f'from the pixels around it (<tspan fill="{AMBER}">dashed</tspan>: bilinear taps of one point).',
            "Weights still sum to 1, so the cell's count stays 1, but now it has",
            "a spread. (Bilinear is linear inside one pixel square, so the mean",
            "barely moves here; on curved surfaces it does, see the next figure.)",
        ],
    )
    svg.save("subpixel_vs_subcell.svg")


# --------------------------------------------------------- figure 3: interpolation kernels


def kernels():
    W, H = 1040, 520
    svg = Svg(
        W, H, "Interpolation kernels: stencils and how each one reconstructs a step"
    )
    methods = [
        (
            "nearest",
            "1 pixel",
            CYAN,
            "No new values. The only kernel for",
            "class codes.",
        ),
        (
            "bilinear",
            "2 × 2 pixels",
            EMERALD,
            "Default. Smooth; never overshoots",
            "its neighbors.",
        ),
        (
            "bicubic",
            "4 × 4 pixels",
            AMBER,
            "Sharper; exact for quadratics.",
            "Overshoots next to a step.",
        ),
        (
            "lanczos",
            "6 × 6 pixels",
            VIOLET,
            "Sharpest; rings next to abrupt",
            "changes.",
        ),
    ]
    cw, ch, top = 235, 480, 20
    p, n = 26, 6
    sx, sy = 2.8, 2.1  # sample point, in pixel-center units (centers at integers)
    step = [10, 10, 10, 10, 10, 30, 30, 30, 30, 30]
    for k, (name, footprint, color, line1, line2) in enumerate(methods):
        x0 = 20 + k * (cw + 20)
        svg.card(
            x0,
            top,
            cw,
            ch,
            footprint.upper(),
            color,
            f'<tspan font-family="{MONO}">{name}</tspan>',
            line1,
        )
        svg.text(x0 + 14, top + 96, line2, 12, MUTED, 500)
        ox, oy = x0 + (cw - n * p) / 2, top + 116
        fx, wx = taps_1d(name, sx)
        fy, wy = taps_1d(name, sy)
        wmax = max(abs(a * b) for a in wx for b in wy)
        neg = False
        for jj, b in enumerate(wy):
            for ii, a in enumerate(wx):
                w = a * b
                neg |= w < 0
                fill = ROSE if w < 0 else color
                svg.add(
                    f'<rect x="{ox + (fx + ii) * p}" y="{oy + (fy + jj) * p}" width="{p}" height="{p}" '
                    f'fill="{fill}" fill-opacity="{0.12 + 0.68 * abs(w) / wmax:.3f}"/>'
                )
        pixel_grid(svg, ox, oy, n, n, p)
        for j in range(n):
            for i in range(n):
                dot(svg, ox + (i + 0.5) * p, oy + (j + 0.5) * p, 1.6, GRID)
        dot(svg, ox + (sx + 0.5) * p, oy + (sy + 0.5) * p, 4.5, TEXT, BG)
        svg.text(
            x0 + cw / 2,
            oy + n * p + 20,
            "shade = tap weight"
            + (f' · <tspan fill="{ROSE}">red: negative</tspan>' if neg else ""),
            11,
            MUTED,
            500,
            "middle",
        )

        # 1-D reconstruction of a step through pixel samples.
        px0, py0, pw, ph = x0 + 18, top + 330, cw - 36, 110
        xs_lo, xs_hi = -0.5, len(step) - 0.5
        lo, hi = 4, 36

        def X(x, px0=px0, pw=pw, xs_lo=xs_lo, xs_hi=xs_hi):
            return px0 + (x - xs_lo) / (xs_hi - xs_lo) * pw

        def Y(v, py0=py0, ph=ph, lo=lo, hi=hi):
            return py0 + ph - (v - lo) / (hi - lo) * ph

        svg.add(
            f'<rect x="{px0}" y="{py0}" width="{pw}" height="{ph}" rx="4" fill="{BG}" fill-opacity="0.5" stroke="{EDGE}"/>'
        )
        for v in (10, 30):
            svg.add(
                f'<line x1="{px0}" y1="{Y(v):.1f}" x2="{px0 + pw}" y2="{Y(v):.1f}" stroke="{EDGE}" stroke-dasharray="2,3"/>'
            )
        curve = []
        steps = 400
        for s in range(steps + 1):
            x = xs_lo + (xs_hi - xs_lo) * s / steps
            curve.append((X(x), Y(interp_1d(step, name, x))))
        svg.add(
            f'<polyline points="{pts(curve)}" fill="none" stroke="{color}" stroke-width="2.4" stroke-linejoin="round"/>'
        )
        for i, v in enumerate(step):
            dot(svg, X(i), Y(v), 3.2, TEXT)
        peak = max(
            interp_1d(step, name, xs_lo + (xs_hi - xs_lo) * s / steps)
            for s in range(steps + 1)
        )
        over = (peak - 30) / 20 * 100
        svg.text(
            x0 + cw / 2,
            py0 + ph + 22,
            "pixels 10 → 30"
            + (
                f' · <tspan fill="{ROSE}">overshoot {over:.0f}%</tspan>'
                if over > 0.5
                else " · no overshoot"
            ),
            11,
            MUTED,
            500,
            "middle",
        )
    svg.save("interpolation_kernels.svg")


# ------------------------------------------------- figure 4: why sub-cell sampling helps


def subcell_benefit():
    W, H = 1040, 560
    svg = Svg(W, H, "How sub-cell sampling improves interpolated cells", key=True)
    cw, ch, top = 490, 520, 20

    # ---- left: continuous mean on a smooth field, 1-D, 2 pixels per cell
    x0 = 20
    svg.card(
        x0,
        top,
        cw,
        ch,
        "CONTINUOUS",
        AMBER,
        "A smooth field's cell mean",
        "one cell 2 pixels wide, pixels are point samples of the field",
    )

    def field(x):
        return 500 + 150 * math.sin(2 * math.pi * x / 8)

    pix = list(range(-3, 9))
    pv = [field(x) for x in pix]

    def recon(method, x):
        return interp_1d(pv, method, x - pix[0])

    c0, c1 = 1.0, 3.0  # the cell
    n_fine = 20000
    true_mean = (
        sum(field(c0 + (c1 - c0) * (s + 0.5) / n_fine) for s in range(n_fine)) / n_fine
    )
    centre = recon("bicubic", (c0 + c1) / 2)
    overlay = (0.5 * field(1) + field(2) + 0.5 * field(3)) / 2
    sub = [c0 + (c1 - c0) * (k + 0.5) / 4 for k in range(4)]
    sampled = sum(recon("bicubic", x) for x in sub) / 4

    px0, py0, pw, ph = x0 + 54, top + 108, cw - 80, 230
    xs_lo, xs_hi, lo, hi = -0.5, 4.5, 470, 668

    def X(x):
        return px0 + (x - xs_lo) / (xs_hi - xs_lo) * pw

    def Y(v):
        return py0 + ph - (v - lo) / (hi - lo) * ph

    svg.add(
        f'<clipPath id="plotClip"><rect x="{px0}" y="{py0}" width="{pw}" height="{ph}"/></clipPath>'
    )
    svg.add(
        f'<rect x="{px0}" y="{py0}" width="{pw}" height="{ph}" rx="4" fill="{BG}" fill-opacity="0.5" stroke="{EDGE}"/>'
    )
    svg.add(
        f'<rect x="{X(c0):.1f}" y="{py0}" width="{X(c1) - X(c0):.1f}" height="{ph}" fill="{TEXT}" fill-opacity="0.06"/>'
    )
    svg.text((X(c0) + X(c1)) / 2, py0 + ph - 10, "one cell", 12, TEXT, 700, "middle")
    for v in (500, 550, 600, 650):
        svg.add(
            f'<line x1="{px0}" y1="{Y(v):.1f}" x2="{px0 + pw}" y2="{Y(v):.1f}" stroke="{EDGE}" stroke-dasharray="2,3"/>'
        )
        svg.text(px0 - 6, Y(v) + 4, str(v), 10, MUTED, 500, "end")
    svg.add('<g clip-path="url(#plotClip)">')
    # Overlay's view: each pixel a flat square at its sample value.
    for x, v in zip(pix, pv):
        svg.add(
            f'<line x1="{X(x - 0.5):.1f}" y1="{Y(v):.1f}" x2="{X(x + 0.5):.1f}" y2="{Y(v):.1f}" '
            f'stroke="{VIOLET}" stroke-width="2" stroke-opacity="0.8"/>'
        )
    fine = [
        (
            X(xs_lo + (xs_hi - xs_lo) * s / 300),
            Y(field(xs_lo + (xs_hi - xs_lo) * s / 300)),
        )
        for s in range(301)
    ]
    svg.add(
        f'<polyline points="{pts(fine)}" fill="none" stroke="{TEXT}" stroke-width="1.4" stroke-dasharray="5,4"/>'
    )
    bic = [
        (
            X(xs_lo + (xs_hi - xs_lo) * s / 300),
            Y(recon("bicubic", xs_lo + (xs_hi - xs_lo) * s / 300)),
        )
        for s in range(301)
    ]
    svg.add(
        f'<polyline points="{pts(bic)}" fill="none" stroke="{CYAN}" stroke-width="2.2"/>'
    )
    svg.add("</g>")
    for x, v in zip(pix, pv):
        if xs_lo <= x <= xs_hi:
            dot(svg, X(x), Y(v), 3.5, TEXT)
    for _name, val, color in (
        ("overlay", overlay, VIOLET),
        ("center", centre, AMBER),
        ("sampled", sampled, EMERALD),
    ):
        svg.add(
            f'<line x1="{X(c0):.1f}" y1="{Y(val):.1f}" x2="{X(c1):.1f}" y2="{Y(val):.1f}" stroke="{color}" stroke-width="2.4"/>'
        )
    svg.add(
        f'<line x1="{X(c0):.1f}" y1="{Y(true_mean):.1f}" x2="{X(c1):.1f}" y2="{Y(true_mean):.1f}" '
        f'stroke="{TEXT}" stroke-width="1.4" stroke-dasharray="2,2"/>'
    )
    dot(svg, X((c0 + c1) / 2), Y(centre), 5.5, AMBER, BG)
    for x in sub:
        dot(svg, X(x), Y(recon("bicubic", x)), 5, EMERALD, BG)

    ly = py0 + ph + 24
    svg.text(
        px0,
        ly,
        f'<tspan fill="{TEXT}">- - -</tspan> true field  <tspan fill="{CYAN}">━</tspan> bicubic surface  <tspan fill="{VIOLET}">━</tspan> pixels as flat squares',
        11,
        MUTED,
        500,
    )
    rows = [
        ("true cell mean", true_mean, TEXT),
        (f"{code('bicubic', AMBER)}, center only", centre, AMBER),
        (f"{code('overlay', VIOLET)} (pixels as areas)", overlay, VIOLET),
        (f"{code('bicubic', EMERALD)} + 4 sub-cell samples", sampled, EMERALD),
    ]
    for i, (label, val, color) in enumerate(rows):
        y = ly + 28 + i * 20
        svg.add(
            f'<rect x="{x0 + 20}" y="{y - 9}" width="14" height="4" fill="{color}"/>'
        )
        svg.text(x0 + 42, y, label, 12, TEXT, 600)
        d = val - true_mean
        err = "" if i == 0 else f"{d:+.2f}" if abs(d) < 0.05 else f"{d:+.1f}"
        svg.text(x0 + 360, y, f"{val:.2f}", 12, TEXT, 600, "end", mono=True)
        svg.text(x0 + 420, y, err, 12, color, 700, "end", mono=True)
    svg.text(
        x0 + 20,
        ly + 28 + 4 * 20 + 8,
        "(per axis; 16point places 4 × 4 samples in a 2-D cell)",
        11,
        MUTED,
        500,
        italic=True,
    )

    # ---- right: class shares and spread
    x0 = 20 + cw + 20
    svg.card(
        x0,
        top,
        cw,
        ch,
        "CATEGORICAL",
        EMERALD,
        "Class shares in fine cells",
        f"{code('nearest', MUTED)}: each sample takes the class of the pixel under it",
    )
    P = 112
    classes = [[0, 0, 1], [0, 1, 1]]  # 0 forest, 1 water
    colors = {0: EMERALD, 1: CYAN}
    names = {0: "forest", 1: "water"}
    hcx, hcy, hr = P * 1.35, P * 0.9, 50
    cell = hexagon(hcx, hcy, hr)
    shares = {0: 0.0, 1: 0.0}
    for j in range(2):
        for i in range(3):
            c = clip(cell, i * P, j * P, (i + 1) * P, (j + 1) * P)
            if len(c) >= 3:
                shares[classes[j][i]] += area(c)
    tot = sum(shares.values())

    def cls(x, y):
        return classes[min(int(y // P), 1)][min(int(x // P), 2)]

    def panel(ox, oy, samples, label):
        s = 0.62  # scale the 3 x 2 pixel block into the panel
        for j in range(2):
            for i in range(3):
                svg.add(
                    f'<rect x="{ox + i * P * s:.1f}" y="{oy + j * P * s:.1f}" width="{P * s:.1f}" height="{P * s:.1f}" '
                    f'fill="{colors[classes[j][i]]}" fill-opacity="0.22" stroke="{GRID}"/>'
                )
        svg.add(
            f'<polygon class="cell" points="{pts([(ox + x * s, oy + y * s) for x, y in cell])}" fill="none" stroke="{TEXT}" stroke-width="2"/>'
        )
        count = {0: 0, 1: 0}
        for x, y in samples:
            c = cls(x, y)
            count[c] += 1
            dot(
                svg,
                ox + x * s,
                oy + y * s,
                4.2 if len(samples) > 1 else 5.5,
                colors[c],
                BG,
            )
        svg.text(ox + 1.5 * P * s, oy - 10, label, 13, TEXT, 700, "middle")
        n = len(samples)
        svg.text(
            ox + 1.5 * P * s,
            oy + 2 * P * s + 22,
            f'<tspan fill="{EMERALD}">{names[0]} {count[0] / n * 100:.0f}%</tspan> · '
            f'<tspan fill="{CYAN}">{names[1]} {count[1] / n * 100:.0f}%</tspan>',
            12,
            TEXT,
            700,
            "middle",
        )

    oy = top + 128
    panel(x0 + 22, oy, [(hcx, hcy)], f"{code('center')} (1 point)")
    pts16 = [star_map(cell, hcx, hcy, u, v) for u, v in GRID16]
    panel(x0 + cw - 22 - 3 * P * 0.62, oy, pts16, f"{code('16point')} (16 points)")
    svg.text(
        x0 + cw / 2,
        oy + 2 * P * 0.62 + 46,
        f"exact shares (overlay): forest {shares[0] / tot * 100:.0f}% · water {shares[1] / tot * 100:.0f}%",
        12,
        MUTED,
        600,
        "middle",
    )
    svg.lines(
        x0 + 18,
        oy + 2 * P * 0.62 + 84,
        [
            "Center-only interpolation labels the whole cell with one class.",
            "Sub-cell samples estimate each class's share of the cell, and",
            "approach overlay's exact shares as the preset gets denser.",
            "",
            f'<tspan fill="{TEXT}" font-weight="700">Continuous scans gain a spread too:</tspan> with one point a cell',
            "has stddev 0 and min = max; with samples, stddev, min, max and",
            "quantiles describe how the field varies inside the cell.",
        ],
    )
    svg.save("subcell_sampling_benefit.svg")


# ------------------------------------------------------------------ figure 5: overlay modes


def overlay_modes():
    W, H = 1040, 790
    svg = Svg(
        W,
        H,
        "Overlay modes: weighted, touch count, mass-preserving, ground area, categorical, valid coverage",
        key=True,
    )
    svg.add(
        '<defs><pattern id="nodata" patternUnits="userSpaceOnUse" width="7" height="7" '
        f'patternTransform="rotate(45)"><line x1="0" y1="0" x2="0" y2="7" stroke="{MUTED}" '
        'stroke-width="1.6" stroke-opacity="0.7"/></pattern></defs>'
    )
    cw, ch = 320, 365
    p, ncol, nrow = 42, 6, 3
    # Two neighboring cells, A and B. Their shared edge runs through pixel (2, 1) so that
    # 30% of that pixel lies in A and 70% in B, with the whole pixel inside the two cells.
    r = 38 / 32 * p
    x_edge = 2.3 * p
    cy = 1.5 * p
    cell_a = hexagon(x_edge - r * math.sqrt(3) / 2, cy, r)
    cell_b = hexagon(x_edge + r * math.sqrt(3) / 2, cy, r)
    focus = (2, 1)

    def overlaps(cell):
        out = {}
        for j in range(nrow):
            for i in range(ncol):
                c = clip(cell, i * p, j * p, (i + 1) * p, (j + 1) * p)
                out[(i, j)] = area(c) / (p * p) if len(c) >= 3 else 0.0
        return out

    fa, fb = overlaps(cell_a), overlaps(cell_b)
    keys = [(i, j) for j in range(nrow) for i in range(ncol)]

    def frame(k):
        col, row = k % 3, k // 3
        return 20 + col * (cw + 20), 20 + row * (ch + 20)

    def scene_origin(x0, y0):
        return x0 + (cw - ncol * p) / 2, y0 + 100

    def cells(ox, oy, labels=True):
        for cell, color, name in ((cell_a, CYAN, "A"), (cell_b, AMBER, "B")):
            svg.add(
                f'<polygon class="cell" points="{pts([(ox + x, oy + y) for x, y in cell])}" fill="none" '
                f'stroke="{color}" stroke-width="2.4" stroke-linejoin="round"/>'
            )
            if labels:
                top = min(cell, key=lambda q: q[1])
                svg.text(ox + top[0], oy + top[1] - 6, name, 13, color, 800, "middle")

    def tint(ox, oy, i, j, color, opacity):
        svg.add(
            f'<rect x="{ox + i * p}" y="{oy + j * p}" width="{p}" height="{p}" fill="{color}" '
            f'fill-opacity="{opacity:.3f}"/>'
        )

    def focus_box(ox, oy):
        i, j = focus
        svg.add(
            f'<rect x="{ox + i * p}" y="{oy + j * p}" width="{p}" height="{p}" fill="none" '
            f'stroke="{TEXT}" stroke-width="2.2" stroke-dasharray="4,3"/>'
        )

    def split_labels(ox, oy, left, right, size=10):
        i, j = focus
        for cell, label, color in ((cell_a, left, CYAN), (cell_b, right, AMBER)):
            cx_, cy_ = centroid(clip(cell, i * p, j * p, (i + 1) * p, (j + 1) * p))
            svg.add(
                f'<rect x="{ox + cx_ - 11:.1f}" y="{oy + cy_ - 8:.1f}" width="22" height="15" rx="3" '
                f'fill="{BG}" fill-opacity="0.85"/>'
            )
            svg.text(ox + cx_, oy + cy_ + 4, label, size, color, 800, "middle")

    def pieces(ox, oy, opacity=0.38):
        for cell, color in ((cell_a, CYAN), (cell_b, AMBER)):
            for i, j in keys:
                c = clip(cell, i * p, j * p, (i + 1) * p, (j + 1) * p)
                if len(c) >= 3:
                    svg.add(
                        f'<polygon points="{pts([(ox + x, oy + y) for x, y in c])}" fill="{color}" '
                        f'fill-opacity="{opacity}"/>'
                    )

    def results(x0, y0, rows):
        for n, row in enumerate(rows):
            svg.text(x0 + 16, y0 + 252 + n * 19, row, 12, TEXT, 600)

    def caption(x0, y0, rows):
        svg.lines(x0 + 16, y0 + 300, rows, 12, 17)

    # ---- 1. weighted
    temp = [[12 + 1.6 * i + 0.8 * j for i in range(ncol)] for j in range(nrow)]
    x0, y0 = frame(0)
    svg.card(
        x0,
        y0,
        cw,
        ch,
        "DEFAULT",
        EMERALD,
        "Weighted",
        "a pixel weighs the share of it inside the cell",
    )
    ox, oy = scene_origin(x0, y0)
    pieces(ox, oy)
    pixel_grid(svg, ox, oy, ncol, nrow, p)
    cells(ox, oy)
    focus_box(ox, oy)
    split_labels(ox, oy, f"{fa[focus]:.1f}", f"{fb[focus]:.1f}")

    def wmean(f):
        w = sum(f.values())
        return w, sum(f[k] * temp[k[1]][k[0]] for k in keys) / w

    (ca, ma), (cb, mb) = wmean(fa), wmean(fb)
    t = temp[focus[1]][focus[0]]
    results(
        x0,
        y0,
        [
            f"{t:.1f}° pixel: weight {fa[focus]:.1f} in A, {fb[focus]:.1f} in B",
            f'<tspan fill="{CYAN}">A</tspan> count {ca:.2f} px, mean {ma:.1f}° · '
            f'<tspan fill="{AMBER}">B</tspan> {cb:.2f} px, {mb:.1f}°',
        ],
    )
    caption(
        x0,
        y0,
        [
            "For values that don't scale with area:",
            f"temperature, elevation, depth. Read {code('mean', EMERALD)}.",
            f"{code('count', MUTED)} is the overlapped area in pixels.",
        ],
    )

    # ---- 2. touch count
    x0, y0 = frame(1)
    svg.card(
        x0,
        y0,
        cw,
        ch,
        "OVERLAY_WEIGHTED = FALSE",
        ROSE,
        "Touch count",
        "every pixel touched counts once, whole",
    )
    ox, oy = scene_origin(x0, y0)
    eps = 1e-9
    na = sum(1 for k in keys if fa[k] > eps)
    nb = sum(1 for k in keys if fb[k] > eps)
    both = sum(1 for k in keys if fa[k] > eps and fb[k] > eps)
    for i, j in keys:
        a_, b_ = fa[(i, j)] > eps, fb[(i, j)] > eps
        x, y = ox + i * p, oy + j * p
        if a_ and b_:
            svg.add(
                f'<polygon points="{pts([(x, y), (x + p, y), (x, y + p)])}" fill="{CYAN}" fill-opacity="0.4"/>'
            )
            svg.add(
                f'<polygon points="{pts([(x + p, y), (x + p, y + p), (x, y + p)])}" fill="{AMBER}" fill-opacity="0.4"/>'
            )
        elif a_:
            tint(ox, oy, i, j, CYAN, 0.32)
        elif b_:
            tint(ox, oy, i, j, AMBER, 0.32)
    pixel_grid(svg, ox, oy, ncol, nrow, p)
    cells(ox, oy)
    focus_box(ox, oy)
    split_labels(ox, oy, "1", "1", 11)
    results(
        x0,
        y0,
        [
            f'<tspan fill="{CYAN}">A</tspan> touches {na} pixels · <tspan fill="{AMBER}">B</tspan> touches {nb}',
            f"{both} pixels (split squares) count in both cells",
        ],
    )
    caption(
        x0,
        y0,
        [
            "Did any burned, built or flooded pixel reach",
            f"the cell? Read {code('count &gt; 0', ROSE)} or {code('max', ROSE)}.",
            "Don't add counts across cells: edges repeat.",
        ],
    )

    # ---- 3. mass-preserving
    pop = [
        [40, 60, 80, 70, 50, 30],
        [55, 90, 100, 85, 60, 35],
        [35, 50, 70, 65, 45, 25],
    ]
    x0, y0 = frame(2)
    svg.card(
        x0,
        y0,
        cw,
        ch,
        "MASS_PRESERVE = TRUE",
        VIOLET,
        "Mass-preserving",
        "a pixel's amount is shared out, not copied",
    )
    ox, oy = scene_origin(x0, y0)
    for i, j in keys:
        tint(ox, oy, i, j, VIOLET, 0.06 + 0.4 * pop[j][i] / 100)
    pixel_grid(svg, ox, oy, ncol, nrow, p)
    cells(ox, oy, labels=False)
    for i, j in keys:
        if (i, j) != focus:
            tag(
                svg,
                ox + (i + 1) * p - 5,
                oy + (j + 1) * p - 6,
                str(pop[j][i]),
                9,
                MUTED,
                600,
                "end",
            )
    # Cell names last, so the pixel values' tabs don't cover them.
    for cell, color, name in ((cell_a, CYAN, "A"), (cell_b, AMBER, "B")):
        top = min(cell, key=lambda q: q[1])
        tag(svg, ox + top[0], oy + top[1] - 6, name, 13, color, 800)
    focus_box(ox, oy)
    n_f = pop[focus[1]][focus[0]]
    tot = fa[focus] + fb[focus]
    split_labels(ox, oy, f"{n_f * fa[focus] / tot:.0f}", f"{n_f * fb[focus] / tot:.0f}")
    results(
        x0,
        y0,
        [
            f"{n_f} people: shares {fa[focus]:.2f} + {fb[focus]:.2f} = 1, so",
            f'<tspan fill="{CYAN}">{n_f * fa[focus] / tot:.0f} go to A</tspan>, '
            f'<tspan fill="{AMBER}">{n_f * fb[focus] / tot:.0f} to B</tspan>; none lost, none twice',
        ],
    )
    caption(
        x0,
        y0,
        [
            "For amounts per pixel: counts, biomass.",
            f"Every pixel's shares add to exactly 1, so {code('sum', VIOLET)}",
            "over all cells equals the raster's total.",
        ],
    )

    # ---- 4. ground area
    x0, y0 = frame(3)
    svg.card(
        x0,
        y0,
        cw,
        ch,
        "GROUND_AREA = TRUE",
        CYAN,
        "Ground area",
        "lon/lat pixels shrink toward the poles",
    )
    gx, gy = x0 + 24, y0 + 104
    side = 54
    svg.text(gx + side / 2, gy - 8, "in the raster", 11, MUTED, 600, "middle")
    svg.text(gx + 150, gy - 8, "on the ground (WGS84)", 11, MUTED, 600, "middle")
    for n, (lat, km2) in enumerate(((60, 62), (0, 123))):
        yy = gy + n * (side + 22)
        svg.add(
            f'<rect x="{gx}" y="{yy}" width="{side}" height="{side}" fill="{CYAN}" fill-opacity="0.25" stroke="{GRID}"/>'
        )
        svg.text(gx + side / 2, yy + side / 2 + 4, "0.1°", 11, TEXT, 700, "middle")
        svg.add(
            f'<line x1="{gx + side + 8}" y1="{yy + side / 2}" x2="{gx + 88}" y2="{yy + side / 2}" '
            f'stroke="{MUTED}" stroke-width="1.2" stroke-dasharray="3,3"/>'
        )
        # Ground footprint: same height, width scaled by cos(latitude) to the ground area.
        w = side * km2 / 123 * 1.0
        svg.add(
            f'<rect x="{gx + 96}" y="{yy}" width="{w:.1f}" height="{side}" fill="{EMERALD}" '
            f'fill-opacity="0.3" stroke="{EMERALD}"/>'
        )
        svg.text(gx + 96 + side + 12, yy + side / 2 - 3, f"{km2} km²", 13, TEXT, 700)
        svg.text(
            gx + 96 + side + 12, yy + side / 2 + 14, f"at {lat}° lat", 11, MUTED, 500
        )
    dens = 50
    results(
        x0,
        y0,
        [
            f"{dens} people/km² × true area: {dens * 123:,} people at",
            f"the equator, {dens * 62:,} at 60°, from the same pixel value",
        ],
    )
    caption(
        x0,
        y0,
        [
            "Weights every overlap by its m² on the ellipsoid.",
            f"For densities on lon/lat rasters: read {code('area_weighted_sum')}",
            f"(÷ 10⁶ for per-km²) and {code('area_weighted_mean')}.",
        ],
    )

    # ---- 5. categorical
    forest, water = 0, 1
    cls = [
        [forest if i + 0.9 * j < 2.2 else water for i in range(ncol)]
        for j in range(nrow)
    ]
    ccol = {forest: EMERALD, water: CYAN}
    x0, y0 = frame(4)
    svg.card(
        x0,
        y0,
        cw,
        ch,
        "CATEGORICAL SCAN",
        EMERALD,
        "Class areas",
        "each pixel adds its share to its class",
    )
    ox, oy = scene_origin(x0, y0)
    for i, j in keys:
        tint(ox, oy, i, j, ccol[cls[j][i]], 0.28)
    pixel_grid(svg, ox, oy, ncol, nrow, p)
    for cell, color in ((cell_a, TEXT), (cell_b, TEXT)):
        svg.add(
            f'<polygon class="cell" points="{pts([(ox + x, oy + y) for x, y in cell])}" fill="none" stroke="{color}" '
            'stroke-width="2.4" stroke-linejoin="round"/>'
        )
    for cell, name in ((cell_a, "A"), (cell_b, "B")):
        top = min(cell, key=lambda q: q[1])
        svg.text(ox + top[0], oy + top[1] - 6, name, 13, TEXT, 800, "middle")

    def class_area(f):
        out = {forest: 0.0, water: 0.0}
        for k in keys:
            out[cls[k[1]][k[0]]] += f[k]
        return out

    aa, ab = class_area(fa), class_area(fb)

    def share(d):
        t_ = sum(d.values())
        return (
            f'<tspan fill="{EMERALD}">forest {d[forest]:.2f} px ({d[forest] / t_ * 100:.0f}%)</tspan> · '
            f'<tspan fill="{CYAN}">water {d[water]:.2f} ({d[water] / t_ * 100:.0f}%)</tspan>'
        )

    results(x0, y0, [f"A: {share(aa)}", f"B: {share(ab)}"])
    caption(
        x0,
        y0,
        [
            "Class counts become overlapped areas in pixels;",
            f"{code('fraction', EMERALD)} is each class's share of the cell.",
            f'<tspan fill="{EMERALD}">■</tspan> forest  <tspan fill="{CYAN}">■</tspan> water pixels · same clip as weighted.',
        ],
    )

    # ---- 6. valid coverage
    nodata = {(4, 0), (5, 0), (3, 1), (4, 1), (5, 1), (3, 2), (4, 2), (5, 2), (0, 2)}
    x0, y0 = frame(5)
    svg.card(
        x0,
        y0,
        cw,
        ch,
        "VALID_COVERAGE_THRESHOLD",
        AMBER,
        "Valid coverage",
        "drop cells mostly covered by NoData",
    )
    ox, oy = scene_origin(x0, y0)
    for i, j in keys:
        if (i, j) in nodata:
            svg.add(
                f'<rect x="{ox + i * p}" y="{oy + j * p}" width="{p}" height="{p}" fill="url(#nodata)"/>'
            )
        else:
            tint(ox, oy, i, j, EMERALD, 0.18)
    pixel_grid(svg, ox, oy, ncol, nrow, p)

    def coverage(f):
        tot_ = sum(f.values())
        return sum(v for k, v in f.items() if k not in nodata) / tot_

    va, vb = coverage(fa), coverage(fb)
    thr = 0.5
    for cell, v, name in ((cell_a, va, "A"), (cell_b, vb, "B")):
        keep = v >= thr
        color = EMERALD if keep else ROSE
        dash = "" if keep else ' stroke-dasharray="6,4"'
        svg.add(
            f'<polygon class="cell" points="{pts([(ox + x, oy + y) for x, y in cell])}" fill="none" stroke="{color}" '
            f'stroke-width="2.4" stroke-linejoin="round"{dash}/>'
        )
        top = min(cell, key=lambda q: q[1])
        svg.text(ox + top[0], oy + top[1] - 6, name, 13, color, 800, "middle")
    results(
        x0,
        y0,
        [
            f"threshold {thr}: "
            f'<tspan fill="{EMERALD}">A {va * 100:.0f}% valid, kept</tspan> · '
            f'<tspan fill="{ROSE}">B {vb * 100:.0f}%, dropped</tspan>',
            f'<tspan fill="{MUTED}">▨</tspan> NoData counts in the denominator only',
        ],
    )
    caption(
        x0,
        y0,
        [
            "Without it, a cell that is mostly NoData reports",
            "a mean from a sliver. Applies on top of any",
            "overlay mode; coverage is measured by area.",
        ],
    )
    svg.save("overlay_modes.svg")


# ------------------------------------------------------- figure 6: poles and the antimeridian


def polar_xy(cx, cy, rv, lon, lat, lat_edge=30.0):
    """North-polar azimuthal equidistant view: the pole at the center, ``lat_edge`` on the rim."""
    r = rv * (90.0 - lat) / (90.0 - lat_edge)
    a = math.radians(lon)
    return cx + r * math.sin(a), cy + r * math.cos(a)


def poles_antimeridian():
    W, H = 1040, 780
    svg = Svg(W, H, "Poles and the antimeridian on H3, A5, S2 and HEALPix")
    gw, gh, top = 235, 345, 20
    rv = 46
    clip_n = [0]

    def view(cx, cy, draw, label, interior):
        clip_n[0] += 1
        cid = f"pv{clip_n[0]}"
        svg.add(
            f'<clipPath id="{cid}"><circle cx="{cx}" cy="{cy}" r="{rv}"/></clipPath>'
        )
        svg.add(
            f'<circle cx="{cx}" cy="{cy}" r="{rv}" fill="{BG}" stroke="{GRID}" stroke-width="1.2"/>'
        )
        svg.add(f'<g clip-path="url(#{cid})">')
        draw(cx, cy)
        svg.add("</g>")
        dot(svg, cx, cy, 4, ROSE, BG)
        svg.text(cx, cy - rv - 9, label, 11, TEXT, 700, "middle")
        chip = ("pole inside", ROSE) if interior else ("pole on vertex", EMERALD)
        w = 6.2 * len(chip[0]) + 10
        svg.add(
            f'<rect x="{cx - w / 2:.1f}" y="{cy + rv + 8}" width="{w}" height="18" rx="5" fill="{chip[1]}" '
            f'fill-opacity="0.16" stroke="{chip[1]}"/>'
        )
        svg.text(cx, cy + rv + 21, chip[0], 10.5, chip[1], 700, "middle")

    def line(points, color=TEXT, width=1.6, close=False, fill="none", opacity=1.0):
        tag = "polygon" if close else "polyline"
        svg.add(
            f'<{tag} points="{pts(points)}" fill="{fill}" fill-opacity="{opacity}" stroke="{color}" '
            f'stroke-width="{width}" stroke-linejoin="round"/>'
        )

    # ---- H3 (schematic): a hexagon holds the pole at every resolution.
    def h3_view(r_hex, off):
        def draw(cx, cy):
            dx, dy = math.sqrt(3) * r_hex, 1.5 * r_hex
            ox, oy = cx + off[0], cy + off[1]
            for row in range(-6, 7):
                for col in range(-6, 7):
                    hx = ox + col * dx + (dx / 2 if row % 2 else 0)
                    hy = oy + row * dy
                    line(hexagon(hx, hy, r_hex), TEXT, 1.2, True)
            line(hexagon(ox, oy, r_hex), ROSE, 2.2, True, ROSE, 0.22)

        return draw

    # ---- A5 (schematic): a pentagon centered on the pole at resolution 0, then a vertex.
    def a5_view(split):
        def draw(cx, cy):
            verts = [polar_xy(cx, cy, rv, 36 + 72 * k, 90 - 37.38) for k in range(5)]
            line(
                verts,
                TEXT,
                1.6,
                True,
                ROSE if not split else "none",
                0.22 if not split else 0,
            )
            for k, (vx, vy) in enumerate(verts):
                ex, ey = polar_xy(cx, cy, rv, 36 + 72 * k, 0)
                line([(vx, vy), (ex, ey)], TEXT, 1.4)
            if split:
                for k in range(5):
                    mx, my = polar_xy(cx, cy, rv, 72 * k, 90 - 31.72)
                    line([(cx, cy), (mx, my)], EMERALD, 1.8)

        return draw

    # ---- S2 (exact): face 2 is where z >= |x|, |y|; its children split along meridians.
    def s2_view(split):
        def draw(cx, cy):
            ring = []
            for d in range(0, 361, 3):
                a = math.radians(d)
                lat = math.degrees(math.atan(max(abs(math.cos(a)), abs(math.sin(a)))))
                ring.append(polar_xy(cx, cy, rv, d, lat))
            line(
                ring,
                TEXT,
                1.6,
                True,
                ROSE if not split else "none",
                0.22 if not split else 0,
            )
            corner = math.degrees(math.atan(1 / math.sqrt(2)))
            for d in (45, 135, 225, 315):
                line(
                    [polar_xy(cx, cy, rv, d, corner), polar_xy(cx, cy, rv, d, 0)],
                    TEXT,
                    1.4,
                )
            if split:
                for d in (0, 90, 180, 270):
                    line([(cx, cy), polar_xy(cx, cy, rv, d, 45)], EMERALD, 1.8)

        return draw

    # ---- HEALPix (exact): four base pixels meet at the pole at every depth.
    def healpix_view(nside):
        def z_lat(z):
            return math.degrees(math.asin(z))

        def draw(cx, cy):
            for q in range(4):
                b = 90 * q
                # Base-pixel edges: meridians to z = 2/3, then z = 2/3 - 8/(3π)·φ in the equatorial zone.
                line([(cx, cy), polar_xy(cx, cy, rv, b, z_lat(2 / 3))], TEXT, 1.6)
                for sgn in (1, -1):
                    seg = []
                    for k in range(21):
                        ph = math.pi / 4 * k / 20
                        seg.append(
                            polar_xy(
                                cx,
                                cy,
                                rv,
                                b + sgn * math.degrees(ph),
                                z_lat(2 / 3 - 8 / (3 * math.pi) * ph),
                            )
                        )
                    line(seg, TEXT, 1.6)
            if nside > 1:
                for q in range(4):
                    b = 90 * q
                    seg = []
                    for k in range(1, 41):
                        ph = math.pi / 2 * k / 40  # φ_t across the quadrant
                        if ph >= math.pi / 4:
                            z = 1 - (math.pi / (2 * ph)) ** 2 / (3 * nside**2)
                        else:
                            z = 1 - (math.pi / (2 * ph - math.pi)) ** 2 / (3 * nside**2)
                        seg.append(polar_xy(cx, cy, rv, b + math.degrees(ph), z_lat(z)))
                    first = 1 - 1 / (3 * nside**2)
                    line([polar_xy(cx, cy, rv, b, z_lat(first))] + seg, EMERALD, 1.8)
                    line(
                        [(cx, cy), polar_xy(cx, cy, rv, b, z_lat(first))], EMERALD, 1.8
                    )

        return draw

    grids = [
        (
            "H3",
            CYAN,
            "icosahedral hexagons",
            [
                ("res 0", h3_view(30, (6, -5)), True),
                ("res 1", h3_view(12, (3, -2)), True),
            ],
            [
                f'<tspan fill="{ROSE}">Pole inside</tspan> a cell at every',
                "resolution: one cell per pole.",
                "Never on a vertex.",
            ],
        ),
        (
            "A5",
            VIOLET,
            "dodecahedral pentagons",
            [("res 0", a5_view(False), True), ("res 1", a5_view(True), False)],
            [
                f'<tspan fill="{ROSE}">Inside</tspan> at resolution 0 (a face',
                f'centered on the pole); <tspan fill="{EMERALD}">a vertex</tspan>',
                "from resolution 1 (5 cells there).",
            ],
        ),
        (
            "S2",
            AMBER,
            "cube-face quadrilaterals",
            [("level 0", s2_view(False), True), ("level 1", s2_view(True), False)],
            [
                f'<tspan fill="{ROSE}">Inside</tspan> faces 2 and 5 at level 0;',
                f'<tspan fill="{EMERALD}">a vertex</tspan> of 4 cells from level 1,',
                "split along meridians.",
            ],
        ),
        (
            "HEALPix",
            EMERALD,
            "equal-area quadrilaterals",
            [("depth 0", healpix_view(1), False), ("depth 1", healpix_view(2), False)],
            [
                f'<tspan fill="{EMERALD}">Always a vertex</tspan>: 4 cells meet',
                "at each pole at every depth.",
                "Never inside a cell.",
            ],
        ),
    ]
    for g, (name, color, sub, views, rows) in enumerate(grids):
        x0 = 20 + g * (gw + 20)
        svg.card(x0, top, gw, gh, name.upper(), color, name, sub)
        vy = top + 160
        for n, (label, draw, interior) in enumerate(views):
            view(x0 + 62 + n * 111, vy, draw, label, interior)
        svg.lines(x0 + 14, top + 268, rows, 12, 17, MUTED)
    svg.text(
        W / 2,
        top + gh + 14,
        "North-polar views down to 30° latitude, pole in red. S2 and HEALPix edges are exact; H3 and A5 are schematic.",
        11,
        MUTED,
        500,
        "middle",
        italic=True,
    )

    # ---------------------------------------------------------------- what each case means
    cw, ch, y0 = 320, 370, top + gh + 30

    def lonlat_box(x, y, w, h, lat0, lat1, ticks=True):
        svg.add(
            f'<rect x="{x}" y="{y}" width="{w}" height="{h}" fill="{BG}" stroke="{GRID}"/>'
        )
        if ticks:
            svg.text(x, y + h + 13, "−180°", 10, MUTED, 500, "middle")
            svg.text(x + w, y + h + 13, "180°", 10, MUTED, 500, "middle")
            svg.text(x - 4, y + 4, f"{lat1:g}°", 10, MUTED, 500, "end")
            svg.text(x - 4, y + h + 3, f"{lat0:g}°", 10, MUTED, 500, "end")

        def to(lon, lat):
            return x + (lon + 180) / 360 * w, y + (lat1 - lat) / (lat1 - lat0) * h

        return to

    def arrow(x0_, y_, x1_):
        svg.add(
            f'<line x1="{x0_}" y1="{y_}" x2="{x1_ - 6}" y2="{y_}" stroke="{MUTED}" stroke-width="1.5"/>'
        )
        svg.add(
            f'<polygon points="{x1_},{y_} {x1_ - 7},{y_ - 4} {x1_ - 7},{y_ + 4}" fill="{MUTED}"/>'
        )

    def bullets(x, y, rows):
        for n, row in enumerate(rows):
            svg.text(x, y + n * 18, "•", 12, MUTED, 700)
            svg.text(x + 12, y + n * 18, row, 12, MUTED, 500)

    # ---- (a) a cell holding a pole
    x0 = 20
    svg.card(
        x0,
        y0,
        cw,
        ch,
        "H3 · A5 RES 0 · S2 LEVEL 0",
        ROSE,
        "Pole inside a cell",
        "the cell's ring goes all the way round",
    )
    pcx, pcy, prv = x0 + 58, y0 + 150, 40
    hexr = 26
    hx, hy = pcx + 5, pcy - 4
    svg.add(f'<circle cx="{pcx}" cy="{pcy}" r="{prv}" fill="{BG}" stroke="{GRID}"/>')
    line(hexagon(hx, hy, hexr), ROSE, 2, True, ROSE, 0.2)
    dot(svg, pcx, pcy, 3.5, ROSE, BG)
    arrow(pcx + prv + 8, pcy, pcx + prv + 40)
    to = lonlat_box(x0 + 150, y0 + 108, 152, 84, 60, 90)
    # Unroll the hexagon's ring into lon/lat around the pole (equidistant view: 30° per prv·1.5).
    ringll = []
    for k in range(361):
        a = math.radians(k)
        # Distance from the pole to the hexagon's edge along azimuth a (ray cast).
        best = math.inf
        hv = hexagon(hx - pcx, hy - pcy, hexr)
        for (x1, y1), (x2, y2) in zip(hv, hv[1:] + hv[:1]):
            ux, uy = math.sin(a), math.cos(a)
            ex, ey = x2 - x1, y2 - y1
            den = ux * ey - uy * ex
            if abs(den) < 1e-12:
                continue
            t = (x1 * ey - y1 * ex) / den
            u = (x1 * uy - y1 * ux) / den
            if t > 0 and -1e-9 <= u <= 1 + 1e-9:
                best = min(best, t)
        lat = 90 - best / prv * 30
        ringll.append(to(k - 180, lat))
    cap = [to(-180, 90)] + ringll + [to(180, 90)]
    line(cap, ROSE, 2, True, ROSE, 0.2)
    svg.text(x0 + 226, y0 + 100, "written as a polar cap", 10.5, TEXT, 600, "middle")
    bullets(
        x0 + 16,
        y0 + 236,
        [
            "Geometry: the ring unrolled from −180° to",
            "180°, closed along ±180° and the pole.",
            "Bounding box spans every longitude.",
            "Overlay takes the pixels whose centers it",
            "holds; sub-cell sampling uses the center;",
            f"{code('ground_area', ROSE)} rejects the cell.",
        ],
    )

    # ---- (b) a pole on a vertex
    x0 = 20 + cw + 20
    svg.card(
        x0,
        y0,
        cw,
        ch,
        "A5 RES ≥ 1 · S2 LEVEL ≥ 1 · HEALPIX",
        EMERALD,
        "Pole on a vertex",
        "one corner with no longitude of its own",
    )
    svg.add(
        f'<circle cx="{pcx + cw + 20}" cy="{pcy}" r="{prv}" fill="{BG}" stroke="{GRID}"/>'
    )
    vcx = pcx + cw + 20
    quad = [(vcx, pcy)]
    for d in range(0, 91, 5):
        a = math.radians(d)
        lat = math.degrees(math.atan(max(abs(math.cos(a)), abs(math.sin(a)))))
        if d in (0, 90):
            quad.append(polar_xy(vcx, pcy, prv, d, 45))
        quad.append(polar_xy(vcx, pcy, prv, d, lat)) if 0 < d < 90 else None
    line(quad, EMERALD, 2, True, EMERALD, 0.2)
    for d in (0, 90, 180, 270):
        line([(vcx, pcy), polar_xy(vcx, pcy, prv, d, 45)], GRID, 1.2)
    dot(svg, vcx, pcy, 3.5, ROSE, BG)
    arrow(vcx + prv + 8, pcy, vcx + prv + 40)
    to = lonlat_box(x0 + 150, y0 + 108, 152, 84, 30, 90)
    cell = [to(0, 45)]
    for d in range(0, 91, 3):
        a = math.radians(d)
        cell.append(
            to(d, math.degrees(math.atan(max(abs(math.cos(a)), abs(math.sin(a))))))
        )
    cell += [to(90, 45), to(90, 90), to(0, 90)]
    line(cell, EMERALD, 2, True, EMERALD, 0.2)
    for lon in (0, 90):
        dot(svg, *to(lon, 90), 4, ROSE, BG)
    svg.text(
        x0 + 226,
        y0 + 100,
        "pole vertex → two, at 0° and 90°",
        10.5,
        TEXT,
        600,
        "middle",
    )
    bullets(
        x0 + 16,
        y0 + 236,
        [
            "The pole vertex becomes two, on the",
            "neighboring vertices' meridians, so the",
            "lon/lat ring covers the cell (S2 level 1 shown).",
            "Overlay clips it like any cell, keeping the",
            "sides at the pole straight so neighbors",
            "share edges. Its box spans every longitude.",
        ],
    )

    # ---- (c) the antimeridian
    x0 = 20 + 2 * (cw + 20)
    svg.card(
        x0,
        y0,
        cw,
        ch,
        "EVERY GRID",
        CYAN,
        "Crossing ±180°",
        "one cell, two ends of the map",
    )
    # The two ends of the map, 30° of longitude each, side by side.
    bw_, bh_, by_ = 110, 84, y0 + 112
    lx_, rx_ = x0 + 30, x0 + cw - 30 - bw_
    hexll = [
        (
            179 + 9 * math.cos(math.radians(90 + 60 * k)),
            13 * math.sin(math.radians(90 + 60 * k)),
        )
        for k in range(6)
    ]

    def end_panel(x, lon0, lon1, shift, label_l, label_r, seam_x):
        svg.add(
            f'<rect x="{x}" y="{by_}" width="{bw_}" height="{bh_}" fill="{BG}" stroke="{GRID}"/>'
        )
        cid = f"am{lon0}"
        svg.add(
            f'<clipPath id="{cid}"><rect x="{x}" y="{by_}" width="{bw_}" height="{bh_}"/></clipPath>'
        )

        def to_(lon, lat):
            return x + (lon - lon0) / (lon1 - lon0) * bw_, by_ + (20 - lat) / 40 * bh_

        svg.add(f'<g clip-path="url(#{cid})">')
        line([to_(lon + shift, lat) for lon, lat in hexll], CYAN, 2, True, CYAN, 0.22)
        svg.add("</g>")
        svg.add(
            f'<line x1="{seam_x}" y1="{by_ - 6}" x2="{seam_x}" y2="{by_ + bh_ + 6}" stroke="{ROSE}" '
            'stroke-width="2.2" stroke-dasharray="4,3"/>'
        )
        svg.text(x, by_ + bh_ + 14, label_l, 10, MUTED, 500, "middle")
        svg.text(x + bw_, by_ + bh_ + 14, label_r, 10, MUTED, 500, "middle")

    end_panel(lx_, -180, -150, -360, "−180°", "−150°", lx_)
    end_panel(rx_, 150, 180, 0, "150°", "180°", rx_ + bw_)
    svg.text(x0 + cw / 2, by_ + bh_ / 2 + 4, "· · ·", 14, MUTED, 700, "middle")
    svg.text(lx_ + bw_ / 2, by_ - 10, "west end", 10.5, MUTED, 600, "middle")
    svg.text(rx_ + bw_ / 2, by_ - 10, "east end", 10.5, MUTED, 600, "middle")
    lo = min(lon for lon, _ in hexll)
    hi = max(lon for lon, _ in hexll) - 360
    svg.text(
        x0 + cw / 2,
        y0 + 222,
        f"bbox [{lo:.0f}°, …, {hi:.0f}°]: min_lon &gt; max_lon",
        11,
        TEXT,
        600,
        "middle",
    )
    bullets(
        x0 + 16,
        y0 + 252,
        [
            "Geometry: a MultiPolygon split at ±180°.",
            "Bounding box: longitudes unwrapped, so",
            "min_lon &gt; max_lon instead of all 360°.",
            "A vertex exactly on ±180° stays on the cell's",
            "side: touching the seam is not crossing it.",
            "360° rasters: overlay and taps wrap the seam.",
        ],
    )
    svg.save("poles_antimeridian.svg")


# ------------------------------------------------------ figure 7: automatic resolution ladder


def auto_resolution():
    W, H = 1040, 680
    svg = Svg(
        W,
        H,
        "Automatic resolution: auto, auto+N and auto-N against the pixel size",
        key=True,
    )
    rows = [
        ("S2 · A5 · HEALPix", AMBER, 4, [0.075, 0.3, 1.2, 4.8], "square"),
        ("H3", CYAN, 7, [0.6 / 7, 0.6, 4.2, 29.4], "hex"),
    ]
    scale = 112  # px per e-fold of the ratio
    x1 = 580  # where the ratio is 1
    box = 112
    cs = 40  # side of a square with the cell's area
    rh = 282
    for n, (name, color, step, ratios, shape) in enumerate(rows):
        y0 = 20 + n * (rh + 16)
        svg.add(
            f'<rect x="20" y="{y0}" width="{W - 40}" height="{rh}" rx="14" fill="url(#cardGrad)" '
            f'stroke="{EDGE}" stroke-width="1.5"/>'
        )
        auto_i = min(range(len(ratios)), key=lambda i: abs(math.log(ratios[i])))
        side = "auto+1" if ratios[auto_i] < 1 else "auto-1"
        svg.text(38, y0 + 34, name, 16, color, 700)
        svg.lines(
            38,
            y0 + 58,
            [
                f"×{step} in area per step",
                "Example raster:",
                "cells closest to a pixel",
                f"are ×{ratios[auto_i]:g} its area,",
                f'so <tspan fill="{TEXT}" font-weight="700">auto = {side}</tspan>.',
            ],
            12,
            18,
        )
        # Halves of the axis.
        ay = y0 + rh - 44
        lo_x, hi_x = 230, W - 40
        svg.add(
            f'<rect x="{lo_x}" y="{ay - 6}" width="{x1 - lo_x}" height="12" rx="3" fill="{VIOLET}" fill-opacity="0.3"/>'
        )
        svg.add(
            f'<rect x="{x1}" y="{ay - 6}" width="{hi_x - x1}" height="12" rx="3" fill="{EMERALD}" fill-opacity="0.28"/>'
        )
        svg.add(
            f'<line x1="{x1}" y1="{ay - 14}" x2="{x1}" y2="{ay + 14}" stroke="{TEXT}" stroke-width="2"/>'
        )
        svg.text(x1, ay + 28, "1 : 1 (one pixel)", 11, TEXT, 700, "middle")
        svg.text(
            lo_x + 6, ay + 28, "cells smaller than a pixel: auto+N", 11, MUTED, 500
        )
        svg.text(hi_x - 6, ay + 28, "at least a pixel: auto-N", 11, MUTED, 500, "end")
        names = ["auto+2", "auto+1", "auto-1", "auto-2"]
        for i, ratio in enumerate(ratios):
            bx = x1 + scale * math.log(ratio) - box / 2
            by = y0 + 26
            cid = f"rung{n}{i}"
            svg.add(
                f'<clipPath id="{cid}"><rect x="{bx:.1f}" y="{by}" width="{box}" height="{box}" rx="8"/></clipPath>'
            )
            svg.add(
                f'<rect x="{bx:.1f}" y="{by}" width="{box}" height="{box}" rx="8" fill="{BG}"/>'
            )
            svg.add(f'<g clip-path="url(#{cid})">')
            ps = cs / math.sqrt(ratio)
            cx, cy = bx + box / 2, by + box / 2
            # Pixel grid offset so the cell does not sit on a pixel corner.
            gx0 = cx - 0.37 * ps - ps * math.ceil(box / ps + 1)
            gy0 = cy - 0.58 * ps - ps * math.ceil(box / ps + 1)
            k = 0
            while gx0 + k * ps < bx + box:
                x = gx0 + k * ps
                svg.add(
                    f'<line x1="{x:.1f}" y1="{by}" x2="{x:.1f}" y2="{by + box}" stroke="{GRID}" stroke-width="1"/>'
                )
                k += 1
            k = 0
            while gy0 + k * ps < by + box:
                y = gy0 + k * ps
                svg.add(
                    f'<line x1="{bx:.1f}" y1="{y:.1f}" x2="{bx + box:.1f}" y2="{y:.1f}" stroke="{GRID}" stroke-width="1"/>'
                )
                k += 1
            if shape == "hex":
                r = math.sqrt(cs * cs / 2.598)
                poly = hexagon(cx, cy, r)
            else:
                h = cs / 2
                poly = [
                    (cx - h, cy - h),
                    (cx + h, cy - h),
                    (cx + h, cy + h),
                    (cx - h, cy + h),
                ]
            fill = VIOLET if ratio < 1 else EMERALD
            svg.add(
                f'<polygon class="cell" points="{pts(poly)}" fill="{fill}" fill-opacity="0.35" stroke="{TEXT}" stroke-width="2"/>'
            )
            svg.add("</g>")
            is_auto = i == auto_i
            svg.add(
                f'<rect x="{bx:.1f}" y="{by}" width="{box}" height="{box}" rx="8" fill="none" '
                f'stroke="{color if is_auto else EDGE}" stroke-width="{3 if is_auto else 1.5}"/>'
            )
            tx = bx + box / 2
            svg.text(tx, by + box + 20, names[i], 13, TEXT, 700, "middle", mono=True)
            svg.text(
                tx, by + box + 37, f"cell = {ratio:.2g} px", 11, MUTED, 500, "middle"
            )
            mode = "interpolate" if ratio < 1 else "overlay"
            svg.text(
                tx,
                by + box + 54,
                mode,
                11,
                VIOLET if ratio < 1 else EMERALD,
                700,
                "middle",
                mono=True,
            )
            if is_auto:
                svg.add(
                    f'<rect x="{tx - 24:.1f}" y="{by - 11}" width="48" height="20" rx="6" fill="{color}"/>'
                )
                svg.text(tx, by + 3, "auto", 12, BG, 800, "middle", mono=True)
            # Ratio tick on the axis.
            svg.add(
                f'<line x1="{x1 + scale * math.log(ratio):.1f}" y1="{ay - 6}" x2="{x1 + scale * math.log(ratio):.1f}" '
                f'y2="{ay + 6}" stroke="{TEXT}" stroke-width="1.5"/>'
            )
    svg.lines(
        38,
        H - 48,
        [
            f"{code('auto')} takes the resolution whose cells are closest to the pixel in ratio; {code('auto+1')} and {code('auto-1')} the closest on each side, "
            f"so {code('auto')} always equals one of them.",
            f"With {code('transfer = auto')}, continuous scans interpolate on the left and overlay on the right; categorical scans overlay everywhere.",
        ],
        12,
        18,
    )
    svg.save("auto_resolution.svg")


# ------------------------------------------------------------ figure 8: tracing curved edges


def edge_tracing():
    W, H = 1040, 470
    svg = Svg(W, H, "How overlay traces curved cell edges in pixel space", key=True)
    cw, ch, top = 320, 430, 20
    tol = 1 / 64

    # A side's parametric curve in pixel units: an S-bend, whose midpoint lies on its chord.
    def curve(t):
        return 6 * t, 1.2 + 0.55 * math.sin(2 * math.pi * t) + 0.25 * t

    def dist(q, a, b):
        dx, dy = b[0] - a[0], b[1] - a[1]
        x, y = q[0] - a[0], q[1] - a[1]
        l2 = dx * dx + dy * dy
        t = max(0.0, min(1.0, (x * dx + y * dy) / l2)) if l2 else 0.0
        return math.hypot(x - t * dx, y - t * dy)

    def refine(t0, t1, depth, out, max_depth=12):
        a, b = curve(t0), curve(t1)
        mid = (t0 + t1) / 2
        dev = max(dist(curve(t0 + f * (t1 - t0)), a, b) for f in (0.25, 0.5, 0.75))
        if depth < max_depth and dev > tol:
            refine(t0, mid, depth + 1, out, max_depth)
            refine(mid, t1, depth + 1, out, max_depth)
        else:
            out.append((t0, depth))

    final = []
    refine(0.0, 1.0, 0, final)
    final_ts = [t for t, _ in final] + [1.0]
    depth_max = max(d for _, d in final)

    p = 46  # screen px per pixel

    def scene(x0, y0):
        ox, oy = x0 + (cw - 6 * p) / 2, y0 + 108
        pixel_grid(svg, ox, oy, 6, 3, p)

        def S(q):
            return ox + q[0] * p, oy + q[1] * p

        return S

    def curve_pts(S, t0=0.0, t1=1.0, n=200):
        return [S(curve(t0 + (t1 - t0) * k / n)) for k in range(n + 1)]

    # ---- (a) the problem
    x0 = 20
    svg.card(
        x0,
        top,
        cw,
        ch,
        "PIXEL SPACE",
        CYAN,
        "Cell edges bend",
        "a straight chord would misplace slivers",
    )
    S = scene(x0, top)
    a, b = S(curve(0)), S(curve(1))
    sliver = curve_pts(S)
    svg.add(f'<polygon points="{pts(sliver)}" fill="{ROSE}" fill-opacity="0.3"/>')
    svg.add(
        f'<polyline class="cell" points="{pts(sliver)}" fill="none" stroke="{TEXT}" stroke-width="2.4"/>'
    )
    svg.add(
        f'<line x1="{a[0]:.1f}" y1="{a[1]:.1f}" x2="{b[0]:.1f}" y2="{b[1]:.1f}" stroke="{AMBER}" stroke-width="2" stroke-dasharray="6,4"/>'
    )
    for q in (a, b):
        dot(svg, *q, 4.5, TEXT, BG)
    # Area between the curve and its chord, in pixels².
    poly = [curve(k / 400) for k in range(401)]
    gap = 0.0
    for k in range(400):
        (xa, ya), (xb, yb) = poly[k], poly[k + 1]
        ca = ya - (curve(0)[1] + (curve(1)[1] - curve(0)[1]) * xa / 6)
        cb = yb - (curve(0)[1] + (curve(1)[1] - curve(0)[1]) * xb / 6)
        gap += (abs(ca) + abs(cb)) / 2 * (xb - xa)
    svg.lines(
        x0 + 16,
        top + 270,
        [
            f'<tspan fill="{TEXT}">━</tspan> the side, projected into the raster',
            f'<tspan fill="{AMBER}">╌</tspan> the straight chord between its corners',
            f'<tspan fill="{ROSE}">■</tspan> {gap:.2f} px² the chord gives the wrong cell',
            "",
            "Sides are curves in most raster CRSs (great",
            "circles on H3 and S2, native edges on A5 and",
            "HEALPix), so each is traced before clipping.",
        ],
        12,
        18,
    )

    # ---- (b) adaptive bisection
    x0 = 20 + cw + 20
    svg.card(
        x0,
        top,
        cw,
        ch,
        "TOLERANCE 1/64 PX",
        EMERALD,
        "Split until the chord fits",
        "test ¼, ½ and ¾ along each piece",
    )
    S = scene(x0, top)
    svg.add(
        f'<polyline points="{pts(curve_pts(S))}" fill="none" stroke="{TEXT}" stroke-width="1.2" stroke-dasharray="3,3"/>'
    )
    a, b = S(curve(0)), S(curve(1))
    svg.add(
        f'<line x1="{a[0]:.1f}" y1="{a[1]:.1f}" x2="{b[0]:.1f}" y2="{b[1]:.1f}" stroke="{AMBER}" stroke-width="1.6" stroke-dasharray="6,4"/>'
    )
    devs = []
    for f, lab in ((0.25, "¼"), (0.5, "½"), (0.75, "¾")):
        q = curve(f)
        d = dist(q, curve(0), curve(1))
        devs.append(d)
        qs = S(q)
        # Foot of the perpendicular on the chord.
        (ax_, ay_), (bx_, by_) = curve(0), curve(1)
        dx, dy = bx_ - ax_, by_ - ay_
        t = ((q[0] - ax_) * dx + (q[1] - ay_) * dy) / (dx * dx + dy * dy)
        foot = S((ax_ + t * dx, ay_ + t * dy))
        svg.add(
            f'<line x1="{qs[0]:.1f}" y1="{qs[1]:.1f}" x2="{foot[0]:.1f}" y2="{foot[1]:.1f}" stroke="{ROSE}" stroke-width="1.6"/>'
        )
        dot(svg, *qs, 4, ROSE if d > tol else MUTED, BG)
        svg.text(
            qs[0],
            qs[1] + (-10 if q[1] < (ay_ + t * dy) else 18),
            f"{lab}: {d:.2f}",
            10.5,
            ROSE if d > tol else MUTED,
            700,
            "middle",
        )
    fin = [S(curve(t)) for t in final_ts]
    svg.add(
        f'<polyline points="{pts(fin)}" fill="none" stroke="{EMERALD}" stroke-width="2.2"/>'
    )
    for q in fin:
        dot(svg, *q, 2.2, EMERALD)
    svg.lines(
        x0 + 16,
        top + 270,
        [
            f'<tspan fill="{AMBER}">╌</tspan> first chord: its midpoint is on the curve,',
            f"   but ¼ and ¾ miss by {devs[0]:.2f} px, so it splits",
            f'<tspan fill="{EMERALD}">━</tspan> result: {len(final)} pieces, at most {depth_max} splits deep,',
            "   each within 1/64 px of the curve",
            "",
            "Splits stop at 12 levels (4,096 pieces a side).",
            "Both cells on a side trace the same curve.",
        ],
        12,
        18,
    )

    # ---- (c) shortcuts and fallbacks
    x0 = 20 + 2 * (cw + 20)
    svg.card(
        x0,
        top,
        cw,
        ch,
        "WHEN IT DOESN'T TRACE",
        AMBER,
        "Shortcuts and fallbacks",
        "exactness only where it matters",
    )
    ox, oy = x0 + (cw - 6 * p) / 2, top + 108
    q = 23  # finer pixels for a very large cell
    ncol, nrow = int(6 * p / q), int(3 * p / q)
    big = [
        (
            ox + 138 + 120 * math.cos(math.radians(90 + 60 * k)) * 1.05,
            oy + 69 + 82 * math.sin(math.radians(90 + 60 * k)),
        )
        for k in range(6)
    ]
    for j in range(nrow):
        for i in range(ncol):
            cxp, cyp = ox + (i + 0.5) * q, oy + (j + 0.5) * q
            if inside(big, cxp, cyp):
                svg.add(
                    f'<rect x="{ox + i * q}" y="{oy + j * q}" width="{q}" height="{q}" fill="{AMBER}" fill-opacity="0.28"/>'
                )
    pixel_grid(svg, ox, oy, ncol, nrow, q)
    svg.add(
        f'<clipPath id="bigClip"><rect x="{ox}" y="{oy}" width="{ncol * q}" height="{nrow * q}"/></clipPath>'
    )
    svg.add(
        f'<polygon class="cell" points="{pts(big)}" fill="none" stroke="{TEXT}" stroke-width="2.2" clip-path="url(#bigClip)"/>'
    )
    for j in range(nrow):
        for i in range(ncol):
            cxp, cyp = ox + (i + 0.5) * q, oy + (j + 0.5) * q
            if inside(big, cxp, cyp):
                dot(svg, cxp, cyp, 1.8, AMBER)
    svg.lines(
        x0 + 16,
        top + 270,
        [
            f'<tspan fill="{TEXT}" font-weight="700">Corners suffice</tspan>: short great-circle sides on',
            "a north-up lon/lat raster, when a bound on",
            "their bend is under 1/64 px, skip tracing.",
            f'<tspan fill="{TEXT}" font-weight="700">Cells over 500 km</tspan> (shown) and cells',
            "holding a pole take whole pixels by center.",
            f'<tspan fill="{TEXT}" font-weight="700">Overlaps under 1e-12 px</tspan> are rounding',
            "noise and are skipped.",
        ],
        12,
        18,
    )
    svg.save("edge_tracing.svg")


# ------------------------------------------------------- figure 9: polygon-fill containment


def clip_convex(subject, clipper):
    """Sutherland-Hodgman clip of any simple polygon by a convex one (either orientation)."""
    ring = clipper[1:] + clipper[:1]
    sign = (
        1
        if sum(x0 * y1 - x1 * y0 for (x0, y0), (x1, y1) in zip(clipper, ring)) > 0
        else -1
    )

    def side(a, b, q):
        return sign * ((b[0] - a[0]) * (q[1] - a[1]) - (b[1] - a[1]) * (q[0] - a[0]))

    out = list(subject)
    for a, b in zip(clipper, ring):
        if not out:
            break
        src, out = out, []
        for k, cur in enumerate(src):
            prev = src[k - 1]
            d0, d1 = side(a, b, prev), side(a, b, cur)
            if (d0 >= 0) != (d1 >= 0):
                t = d0 / (d0 - d1)
                out.append(
                    (prev[0] + t * (cur[0] - prev[0]), prev[1] + t * (cur[1] - prev[1]))
                )
            if d1 >= 0:
                out.append(cur)
    return out


def overlap_area(subject, cell):
    c = clip_convex(subject, cell)
    return area(c) if len(c) >= 3 else 0.0


def polygon_fill_modes():
    W, H = 1040, 760
    svg = Svg(
        W,
        H,
        "Polygon fill containment modes: contains_centroid, contains_boundary, intersects_boundary and covers",
    )
    cw, ch, top = 320, 430, 20
    r = 19
    gw, gh = 284, 214  # drawing area
    dx, dy = math.sqrt(3) * r, 1.5 * r
    grid_cells = []
    for row in range(-1, int(gh / dy) + 2):
        for col in range(-1, int(gw / dx) + 2):
            cx = col * dx + (dx / 2 if row % 2 else 0)
            cy = row * dy
            grid_cells.append((cx, cy, hexagon(cx, cy, r)))
    # A lake-like feature, concave on its east side, and an islet smaller than one cell.
    lake = [
        (40, 60),
        (95, 28),
        (160, 36),
        (212, 22),
        (250, 62),
        (236, 104),
        (190, 112),
        (176, 140),
        (222, 168),
        (196, 196),
        (120, 188),
        (70, 170),
        (34, 128),
    ]
    islet_c = grid_cells[0]
    for cx, cy, poly in grid_cells:
        if abs(cx - 255) < dx / 2 and abs(cy - 171) < dy / 2:
            islet_c = (cx, cy, poly)
    icx, icy = islet_c[0] + 6, islet_c[1] - 7
    islet = [
        (icx - 6, icy + 4),
        (icx + 3, icy - 6),
        (icx + 8, icy + 3),
        (icx + 1, icy + 7),
    ]
    features = [lake, islet]
    feat_area = sum(area(f) for f in features)

    def classify(cell):
        cx, cy, poly = cell
        ov = sum(overlap_area(f, poly) for f in features)
        return {
            "contains_centroid": any(inside(f, cx, cy) for f in features),
            "contains_boundary": ov >= area(poly) * (1 - 1e-9),
            "intersects_boundary": ov > 1e-9,
        }, ov

    info = [(cell, *classify(cell)) for cell in grid_cells]

    modes = [
        (
            "contains_centroid",
            "DEFAULT · center",
            CYAN,
            "Center inside",
            "the cell's center lies in the polygon",
        ),
        (
            "contains_boundary",
            "full",
            AMBER,
            "Whole cell inside",
            "every part of the cell is in the polygon",
        ),
        (
            "intersects_boundary",
            "covers · overlapping",
            EMERALD,
            "Any overlap",
            "intersects_boundary and covers: same cells",
        ),
    ]
    for k, (mode, badge, color, title, sub) in enumerate(modes):
        x0 = 20 + k * (cw + 20)
        svg.card(
            x0,
            top,
            cw,
            ch,
            badge.upper(),
            color,
            f'<tspan font-family="{MONO}">{mode}</tspan>',
            sub,
        )
        svg.text(x0 + 14, top + 98, title, 12, color, 700)
        ox, oy = x0 + (cw - gw) / 2, top + 112
        cid = f"pf{k}"
        svg.add(
            f'<clipPath id="{cid}"><rect x="{ox}" y="{oy}" width="{gw}" height="{gh}" rx="6"/></clipPath>'
        )
        svg.add(
            f'<rect x="{ox}" y="{oy}" width="{gw}" height="{gh}" rx="6" fill="{BG}"/>'
        )
        svg.add(f'<g clip-path="url(#{cid})">')
        kept, covered, over = 0, 0.0, 0.0
        for (_cx, _cy, poly), flags, _ov in info:
            pp = [(ox + x, oy + y) for x, y in poly]
            if flags[mode]:
                svg.add(
                    f'<polygon points="{pts(pp)}" fill="{color}" fill-opacity="0.38"/>'
                )
            else:
                svg.add(
                    f'<polygon points="{pts(pp)}" fill="none" stroke="{GRID}" stroke-width="1"/>'
                )
        for f in features:
            svg.add(
                f'<polygon points="{pts([(ox + x, oy + y) for x, y in f])}" fill="{TEXT}" fill-opacity="0.10" '
                f'stroke="{TEXT}" stroke-width="1.6" stroke-dasharray="5,3"/>'
            )
        for (cx, cy, poly), flags, ov in info:
            if flags[mode]:
                pp = [(ox + x, oy + y) for x, y in poly]
                svg.add(
                    f'<polygon class="cell" points="{pts(pp)}" fill="none" stroke="{color}"/>'
                )
                if 0 <= cx <= gw and 0 <= cy <= gh:
                    kept += 1
                covered += ov
                over += area(poly) - ov
            if mode == "contains_centroid":
                dot(svg, ox + cx, oy + cy, 2.2, color if flags[mode] else GRID)
        svg.add("</g>")
        missed = (feat_area - covered) / feat_area * 100
        svg.text(
            x0 + 16,
            top + 352,
            f"{kept} cells · misses {missed:.0f}% of the polygon",
            12,
            TEXT,
            700,
        )
        svg.text(
            x0 + 16,
            top + 371,
            f"reaches {max(over, 0.0) / feat_area * 100:.0f}% of its area beyond the edge",
            12,
            TEXT,
            700,
        )
        islet_kept = next(
            fl[mode]
            for (c, fl, _) in info
            if c is islet_c or (c[0] == islet_c[0] and c[1] == islet_c[1])
        )
        svg.text(
            x0 + 16,
            top + 396,
            "islet (smaller than a cell): "
            + (
                '<tspan fill="%s">its cell kept</tspan>' % EMERALD
                if islet_kept
                else f'<tspan fill="{ROSE}">lost</tspan>'
            ),
            12,
            MUTED,
            600,
        )

    # ---- adjacent polygons
    y0 = top + ch + 20
    bh = H - y0 - 20
    svg.add(
        f'<rect x="20" y="{y0}" width="{W - 40}" height="{bh}" rx="14" fill="url(#cardGrad)" stroke="{EDGE}" stroke-width="1.5"/>'
    )
    svg.text(36, y0 + 30, "Two polygons sharing an edge", 15, TEXT, 700)
    svg.lines(
        36,
        y0 + 54,
        [
            f"With {code('contains_centroid')} each cell",
            "goes to exactly one polygon, so",
            "per-polygon totals add up.",
            f"With {code('intersects_boundary', EMERALD)} or",
            f"{code('covers', EMERALD)}, cells along the shared",
            "edge belong to both.",
            "",
            f"{code('contains_boundary', AMBER)} shares none,",
            "but leaves the edge cells out.",
        ],
        12,
        18,
    )
    pw_, ph_ = 300, 180
    west = [(10, 10), (150, 10), (128, 60), (162, 110), (138, 170), (10, 170)]
    east = [(150, 10), (290, 10), (290, 170), (138, 170), (162, 110), (128, 60)]
    sub = [c for c in grid_cells if -r <= c[0] <= pw_ + r and -r <= c[1] <= ph_ + r]
    for n, (mode, label, colr) in enumerate(
        (
            ("contains_centroid", "contains_centroid", CYAN),
            ("intersects_boundary", "intersects_boundary / covers", EMERALD),
        )
    ):
        ox, oy = 300 + n * (pw_ + 50), y0 + 52
        svg.text(ox + pw_ / 2, oy - 12, label, 12, colr, 700, "middle", mono=True)
        cid = f"adj{n}"
        svg.add(
            f'<clipPath id="{cid}"><rect x="{ox}" y="{oy}" width="{pw_}" height="{ph_}" rx="6"/></clipPath>'
        )
        svg.add(
            f'<rect x="{ox}" y="{oy}" width="{pw_}" height="{ph_}" rx="6" fill="{BG}"/>'
        )
        svg.add(f'<g clip-path="url(#{cid})">')
        shared = 0
        for cx, cy, poly in sub:
            pp = [(ox + x, oy + y) for x, y in poly]
            if mode == "contains_centroid":
                a_ = inside(west, cx, cy)
                b_ = inside(east, cx, cy)
            else:
                a_ = overlap_area(west, poly) > 1e-9
                b_ = overlap_area(east, poly) > 1e-9
            if a_ and b_:
                shared += 1
                svg.add(
                    f'<polygon points="{pts(pp)}" fill="{AMBER}" fill-opacity="0.4"/>'
                )
                svg.add(f'<polygon points="{pts(pp)}" fill="url(#bothHatch)"/>')
            elif a_:
                svg.add(
                    f'<polygon points="{pts(pp)}" fill="{CYAN}" fill-opacity="0.32"/>'
                )
            elif b_:
                svg.add(
                    f'<polygon points="{pts(pp)}" fill="{VIOLET}" fill-opacity="0.32"/>'
                )
            svg.add(
                f'<polygon points="{pts(pp)}" fill="none" stroke="{GRID}" stroke-width="1"/>'
            )
        for f in (west, east):
            svg.add(
                f'<polygon points="{pts([(ox + x, oy + y) for x, y in f])}" fill="none" stroke="{TEXT}" stroke-width="1.8" stroke-dasharray="5,3"/>'
            )
        svg.add("</g>")
        svg.text(
            ox + pw_ / 2,
            oy + ph_ + 20,
            f'<tspan fill="{CYAN}">■</tspan> west  <tspan fill="{VIOLET}">■</tspan> east  '
            f'<tspan fill="{AMBER}">■</tspan> both: {shared} cells',
            12,
            MUTED,
            600,
            "middle",
        )
    svg.add(
        '<defs><pattern id="bothHatch" patternUnits="userSpaceOnUse" width="6" height="6" patternTransform="rotate(45)">'
        f'<line x1="0" y1="0" x2="0" y2="6" stroke="{TEXT}" stroke-width="1.2" stroke-opacity="0.5"/></pattern></defs>'
    )
    svg.save("polygon_fill_modes.svg")


# -------------------------------------------------------- figure 10: bounding-box pruning


def bbox_pruning():
    W, H = 1040, 520
    svg = Svg(
        W,
        H,
        "Bounding-box pruning: why chunk bounds must enclose the chunk's true footprint",
    )
    cw, ch, top = 320, 480, 20
    R = 6371.0

    def inv(x, y):
        """Spherical north-polar stereographic (km) to (lon, lat) degrees; the pole at the origin."""
        rho = math.hypot(x, y)
        lat = 90 - 2 * math.degrees(math.atan(rho / (2 * R)))
        lon = math.degrees(math.atan2(x, -y))
        return lon, lat

    def edge_samples(x0, y0, x1, y1, n=40):
        out = []
        for a, b in (
            ((x0, y0), (x1, y0)),
            ((x1, y0), (x1, y1)),
            ((x1, y1), (x0, y1)),
            ((x0, y1), (x0, y0)),
        ):
            for k in range(n):
                t = k / n
                out.append(inv(a[0] + t * (b[0] - a[0]), a[1] + t * (b[1] - a[1])))
        return out

    def corner_box(x0, y0, x1, y1):
        c = [inv(x, y) for x, y in ((x0, y0), (x1, y0), (x1, y1), (x0, y1))]
        return [
            min(q[0] for q in c),
            min(q[1] for q in c),
            max(q[0] for q in c),
            max(q[1] for q in c),
        ]

    def certified_box(x0, y0, x1, y1):
        """Four corners plus the point of the rectangle closest to the origin (the pole)."""
        c = [inv(x, y) for x, y in ((x0, y0), (x1, y0), (x1, y1), (x0, y1))]
        nx, ny = min(max(0.0, x0), x1), min(max(0.0, y0), y1)
        top_lat = inv(nx, ny)[1]
        return [
            min(q[0] for q in c),
            min(q[1] for q in c),
            max(q[0] for q in c),
            max(max(q[1] for q in c), top_lat),
        ]

    # ---- (a) the idea
    x0c = 20
    svg.card(
        x0c,
        top,
        cw,
        ch,
        "TILES AND CHUNKS",
        CYAN,
        "Skip chunks outside the bbox",
        "tested by each chunk's WGS84 bounds",
    )
    query = [-14, 68.0, 10, 72.5]
    chunks = []
    for j in range(3):
        for i in range(4):
            cx0, cy0 = -1200 + i * 600, -3000 + j * 500
            chunks.append((cx0, cy0, cx0 + 600, cy0 + 500))
    lon_lo, lon_hi, lat_lo, lat_hi = -30, 30, 61, 77
    ox, oy, pw, ph = x0c + 30, top + 110, cw - 60, 200

    def LL(lon, lat):
        return ox + (lon - lon_lo) / (lon_hi - lon_lo) * pw, oy + (lat_hi - lat) / (
            lat_hi - lat_lo
        ) * ph

    svg.add(
        f'<rect x="{ox}" y="{oy}" width="{pw}" height="{ph}" fill="{BG}" stroke="{GRID}"/>'
    )
    svg.add(
        f'<clipPath id="bbA"><rect x="{ox}" y="{oy}" width="{pw}" height="{ph}"/></clipPath><g clip-path="url(#bbA)">'
    )
    read = 0
    for c in chunks:
        b = certified_box(*c)
        hit = not (
            b[2] < query[0] or b[0] > query[2] or b[3] < query[1] or b[1] > query[3]
        )
        read += hit
        foot = [LL(*q) for q in edge_samples(*c)]
        svg.add(
            f'<polygon points="{pts(foot)}" fill="{EMERALD if hit else TEXT}" fill-opacity="{0.3 if hit else 0.05}" '
            f'stroke="{EMERALD if hit else GRID}" stroke-width="1.2"/>'
        )
    qa, qb = LL(query[0], query[3]), LL(query[2], query[1])
    svg.add(
        f'<rect x="{qa[0]:.1f}" y="{qa[1]:.1f}" width="{qb[0] - qa[0]:.1f}" height="{qb[1] - qa[1]:.1f}" fill="none" stroke="{ROSE}" stroke-width="2.6"/>'
    )
    svg.add("</g>")
    svg.text(ox, oy + ph + 14, f"{lon_lo}°", 10, MUTED, 500, "middle")
    svg.text(ox + pw, oy + ph + 14, f"{lon_hi}°", 10, MUTED, 500, "middle")
    svg.text(ox - 4, oy + 4, f"{lat_hi}°", 10, MUTED, 500, "end")
    svg.text(ox - 4, oy + ph + 3, f"{lat_lo}°", 10, MUTED, 500, "end")
    svg.lines(
        x0c + 16,
        top + 348,
        [
            "12 chunks of a polar-stereographic raster,",
            "drawn in lon/lat: straight in the raster,",
            "curved here. Against the query",
            f'<tspan fill="{ROSE}">bbox</tspan>, <tspan fill="{EMERALD}">{read} are read</tspan>; the rest are never',
            "decoded. Boxes err on the generous side: a",
            "chunk may be read for nothing, never skipped",
            "wrongly. Pixels read are still checked exactly.",
        ],
        12,
        18,
    )

    # ---- (b) corners are not enough
    x0c = 20 + cw + 20
    svg.card(
        x0c,
        top,
        cw,
        ch,
        "THE SAFETY RULE",
        ROSE,
        "Bounds must enclose",
        "corners alone can cut off the footprint",
    )
    c = (-450, -1950, 450, -1500)
    cb, cert = corner_box(*c), certified_box(*c)
    lon_lo, lon_hi, lat_lo, lat_hi = -20, 20, 75.0, 77.2
    ox, oy, pw, ph = x0c + 34, top + 110, cw - 64, 200

    def LL2(lon, lat):
        return ox + (lon - lon_lo) / (lon_hi - lon_lo) * pw, oy + (lat_hi - lat) / (
            lat_hi - lat_lo
        ) * ph

    svg.add(
        f'<rect x="{ox}" y="{oy}" width="{pw}" height="{ph}" fill="{BG}" stroke="{GRID}"/>'
    )
    svg.add(
        f'<clipPath id="bbB"><rect x="{ox}" y="{oy}" width="{pw}" height="{ph}"/></clipPath><g clip-path="url(#bbB)">'
    )
    foot = [LL2(*q) for q in edge_samples(*c, n=80)]
    svg.add(
        f'<polygon points="{pts(foot)}" fill="{TEXT}" fill-opacity="0.12" stroke="{TEXT}" stroke-width="1.8"/>'
    )
    q2 = [-8, 76.15, 8, 77.0]
    # The part of the footprint inside the query box: what corner bounds would wrongly drop.
    above = [pt for pt in edge_samples(*c, n=200)]
    clipped = clip([LL2(*q) for q in above], *LL2(q2[0], q2[3]), *LL2(q2[2], q2[1]))
    if len(clipped) >= 3:
        svg.add(f'<polygon points="{pts(clipped)}" fill="{ROSE}" fill-opacity="0.75"/>')

    def box(b, color, dash, width):
        a_, b_ = LL2(b[0], b[3]), LL2(b[2], b[1])
        d = f' stroke-dasharray="{dash}"' if dash else ""
        svg.add(
            f'<rect x="{a_[0]:.1f}" y="{a_[1]:.1f}" width="{b_[0] - a_[0]:.1f}" height="{b_[1] - a_[1]:.1f}" fill="none" stroke="{color}" stroke-width="{width}"{d}/>'
        )

    box(cb, AMBER, "6,4", 2)
    box(cert, EMERALD, "", 2)
    box(q2, ROSE, "", 2.6)
    for x, y in ((c[0], c[3]), (c[2], c[3]), (c[0], c[1]), (c[2], c[1])):
        dot(svg, *LL2(*inv(x, y)), 3.5, AMBER, BG)
    dot(svg, *LL2(*inv(0, c[3])), 4, EMERALD, BG)
    svg.add("</g>")
    svg.text(ox - 4, oy + 4, f"{lat_hi}°", 10, MUTED, 500, "end")
    svg.text(ox - 4, oy + ph + 3, f"{lat_lo}°", 10, MUTED, 500, "end")
    svg.lines(
        x0c + 16,
        top + 348,
        [
            f'<tspan fill="{AMBER}">╌</tspan> box from the 4 corners: top at {cb[3]:.2f}°N',
            f'<tspan fill="{EMERALD}">━</tspan> with the point nearest the pole: {cert[3]:.2f}°N',
            f'<tspan fill="{ROSE}">■</tspan> data inside the query bbox that the',
            "   corner box would have pruned unread",
            "Latitude grows toward the pole, so the top",
            "edge's midpoint, not a corner, is northmost.",
        ],
        12,
        18,
    )

    # ---- (c) per CRS
    x0c = 20 + 2 * (cw + 20)
    svg.card(
        x0c,
        top,
        cw,
        ch,
        "PER CRS",
        EMERALD,
        "How each CRS gets its bounds",
        "prune only with bounds that are certified",
    )
    items = [
        (
            EMERALD,
            "Analytic",
            ["EPSG:4326, Web Mercator and the", "Albers fast path: exact bounds."],
        ),
        (
            EMERALD,
            "Polar stereographic (3413, 3031)",
            [
                "4 corners + the point closest to",
                "the pole: both latitude and",
                "longitude extremes.",
            ],
        ),
        (
            EMERALD,
            "Transverse Mercator (utm, …)",
            [
                "11 × 11 samples, widened by the",
                "most a side can bend (≈ 0.01–0.02°",
                "for a 512 px × 30 m chunk).",
            ],
        ),
        (
            ROSE,
            "Everything else",
            [
                "Sampled bounds aren't trusted:",
                "the whole globe, so every chunk",
                "is read and checked exactly.",
            ],
        ),
    ]
    y = top + 112
    for color, head, rows in items:
        svg.add(
            f'<rect x="{x0c + 16}" y="{y - 11}" width="10" height="10" rx="2" fill="{color}"/>'
        )
        svg.text(x0c + 34, y, head, 12.5, TEXT, 700)
        for n, row in enumerate(rows):
            svg.text(x0c + 34, y + 18 + n * 17, row, 12, MUTED, 500)
        y += 30 + 17 * len(rows)
    svg.text(
        x0c + 16, y + 6, "A rectangle that fails to project at all", 12, MUTED, 500
    )
    svg.text(x0c + 16, y + 23, "also gets whole-globe bounds.", 12, MUTED, 500)
    svg.save("bbox_pruning.svg")


# --------------------------------------------- figure 11: worked example 4, snowpack on S2


SERIES = [
    "#338ced",
    "#e76624",
    "#00a888",
    "#d28e05",
]  # dataviz dark categorical slots 1-4, validated


def example_s2_snowpack():
    W, H = 1040, 520
    svg = Svg(
        W,
        H,
        "Worked example 4: snowpack on S2, roll-up, one sub-basin per cell, and snow-cover bounds",
        key=True,
    )
    cw, ch, top = 320, 480, 20
    gw, gh = 284, 214

    def panel(x0, k):
        ox, oy = x0 + (cw - gw) / 2, top + 100
        svg.add(
            f'<clipPath id="s2p{k}"><rect x="{ox}" y="{oy}" width="{gw}" height="{gh}" rx="6"/></clipPath>'
        )
        svg.add(
            f'<rect x="{ox}" y="{oy}" width="{gw}" height="{gh}" rx="6" fill="{BG}"/>'
        )
        return ox, oy

    # ---- (a) roll-up: level-9 parents of 256 level-13 children
    x0 = 20
    svg.card(
        x0,
        top,
        cw,
        ch,
        "STEP 2 + STEP 4",
        CYAN,
        "Exact roll-up, level 13 → 9",
        "four children tile each parent, 4⁴ = 256",
    )
    ox, oy = panel(x0, 0)
    P, NC, NR = 48, 5, 4
    px0, py0 = ox + (gw - NC * P) / 2, oy + (gh - NR * P) / 2
    box = (px0 + 30, py0 + 28, px0 + 182, py0 + 150)  # the basin's bounding box
    c13 = P / 16
    svg.add('<g clip-path="url(#s2p0)">')
    for j in range(16 * NR):
        for i in range(16 * NC):
            x, y = px0 + i * c13, py0 + j * c13
            if x + c13 > box[0] and x < box[2] and y + c13 > box[1] and y < box[3]:
                svg.add(
                    f'<rect x="{x:.1f}" y="{y:.1f}" width="{c13:.2f}" height="{c13:.2f}" fill="{CYAN}" fill-opacity="0.22"/>'
                )
    for k in range(16 * NC + 1):
        svg.add(
            f'<line x1="{px0 + k * c13:.1f}" y1="{py0}" x2="{px0 + k * c13:.1f}" y2="{py0 + NR * P}" stroke="{GRID}" stroke-width="0.4" stroke-opacity="0.5"/>'
        )
    for k in range(16 * NR + 1):
        svg.add(
            f'<line x1="{px0}" y1="{py0 + k * c13:.1f}" x2="{px0 + NC * P}" y2="{py0 + k * c13:.1f}" stroke="{GRID}" stroke-width="0.4" stroke-opacity="0.5"/>'
        )
    kept = cut = 0
    for j in range(NR):
        for i in range(NC):
            x, y = px0 + i * P, py0 + j * P
            inside_box = (
                x >= box[0] and x + P <= box[2] and y >= box[1] and y + P <= box[3]
            )
            touches = x + P > box[0] and x < box[2] and y + P > box[1] and y < box[3]
            sq = [(x, y), (x + P, y), (x + P, y + P), (x, y + P)]
            if inside_box:
                kept += 1
                svg.add(
                    f'<polygon class="cell" points="{pts(sq)}" fill="{EMERALD}" fill-opacity="0.25" stroke="{EMERALD}"/>'
                )
            elif touches:
                cut += 1
                svg.add(
                    f'<polygon points="{pts(sq)}" fill="none" stroke="{ROSE}" stroke-width="2" stroke-dasharray="5,4"/>'
                )
            else:
                svg.add(
                    f'<polygon points="{pts(sq)}" fill="none" stroke="{GRID}" stroke-width="1.6"/>'
                )
    svg.add(
        f'<rect x="{box[0]:.1f}" y="{box[1]:.1f}" width="{box[2] - box[0]:.1f}" height="{box[3] - box[1]:.1f}" fill="none" stroke="{TEXT}" stroke-width="2" stroke-dasharray="6,3"/>'
    )
    svg.add("</g>")
    svg.lines(
        x0 + 16,
        top + 340,
        [
            f'<tspan fill="{CYAN}">■</tspan> level-13 cells touching the basin box: scanned',
            f'<tspan fill="{EMERALD}">■</tspan> {kept} parents wholly inside: all 256 children',
            "   present, so the mean equals a level-9 overlay",
            f'<tspan fill="{ROSE}">╌</tspan> {cut} parents cut by the box: children missing,',
            "   left out",
            "",
            "H3 children don't tile their parent, so this",
            "roll-up is exact on S2 and HEALPix only.",
        ],
        12,
        17,
    )

    # ---- (b) each cell to one sub-basin
    x0 = 20 + cw + 20
    svg.card(
        x0,
        top,
        cw,
        ch,
        "STEP 3",
        AMBER,
        "One sub-basin per cell",
        "by the cell's center, then GROUPING SETS",
    )
    ox, oy = panel(x0, 1)
    c = 17
    ncol, nrow = int(gw / c), int(gh / c)
    gx0, gy0 = ox + (gw - ncol * c) / 2, oy + (gh - nrow * c) / 2
    basins = [
        [(0, 0), (150, 0), (128, 70), (150, 120), (96, 214), (0, 214)],
        [(150, 0), (284, 0), (284, 96), (190, 110), (150, 120), (128, 70)],
        [(150, 120), (190, 110), (284, 96), (284, 214), (96, 214)],
    ]
    names = ["A", "B", "C"]
    counts = [0, 0, 0]
    for j in range(nrow):
        for i in range(ncol):
            cx = gx0 - ox + (i + 0.5) * c
            cy = gy0 - oy + (j + 0.5) * c
            owner = next((n for n, b in enumerate(basins) if inside(b, cx, cy)), None)
            x, y = gx0 + i * c, gy0 + j * c
            if owner is not None:
                counts[owner] += 1
                svg.add(
                    f'<rect x="{x:.1f}" y="{y:.1f}" width="{c}" height="{c}" fill="{SERIES[owner]}" fill-opacity="0.42"/>'
                )
            svg.add(
                f'<rect x="{x:.1f}" y="{y:.1f}" width="{c}" height="{c}" fill="none" stroke="{BG}" stroke-width="1"/>'
            )
            dot(svg, x + c / 2, y + c / 2, 1.3, TEXT)
    for n, b in enumerate(basins):
        svg.add(
            f'<polygon points="{pts([(ox + x, oy + y) for x, y in b])}" fill="none" stroke="{TEXT}" stroke-width="1.8" stroke-dasharray="5,3"/>'
        )
        cxb = sum(x for x, _ in b) / len(b)
        cyb = sum(y for _, y in b) / len(b)
        tag(svg, ox + cxb, oy + cyb + 5, f"HUC8 {names[n]}", 11, TEXT)
    svg.lines(
        x0 + 16,
        top + 340,
        [
            "Each level-13 cell (dot: its center) joins the",
            "one sub-basin holding its center, so no cell",
            "counts twice. GROUPING SETS then returns:",
        ],
        12,
        17,
    )
    rows_y = top + 398
    for n in range(3):
        svg.add(
            f'<rect x="{x0 + 20}" y="{rows_y + n * 18 - 9}" width="10" height="10" rx="2" fill="{SERIES[n]}"/>'
        )
        svg.text(
            x0 + 36,
            rows_y + n * 18,
            f"sub-basin {names[n]}: {counts[n]} cells",
            12,
            TEXT,
            600,
        )
    svg.text(x0 + 190, rows_y + 18, f"basin: {sum(counts)} cells", 12, TEXT, 700)
    svg.text(x0 + 190, rows_y + 36, "= A + B + C", 12, MUTED, 600)

    # ---- (c) snow cover bracketed by min and max
    x0 = 20 + 2 * (cw + 20)
    svg.card(
        x0,
        top,
        cw,
        ch,
        "STEP 3",
        VIOLET,
        "Snow cover, bracketed",
        "a cell's min and max bound its snowy pixels",
    )
    ox, oy = panel(x0, 2)
    p_ = 23
    ncol, nrow = 12, 8
    gx0, gy0 = ox + (gw - ncol * p_) / 2, oy + (gh - nrow * p_) / 2
    snow = [
        [(i + 0.8 * j + 0.9 * math.sin(1.7 * i + 2.3 * j)) > 7.2 for i in range(ncol)]
        for j in range(nrow)
    ]
    for j in range(nrow):
        for i in range(ncol):
            svg.add(
                f'<rect x="{gx0 + i * p_:.1f}" y="{gy0 + j * p_:.1f}" width="{p_}" height="{p_}" '
                f'fill="{"#bfdbfe" if snow[j][i] else "#3f3a32"}" fill-opacity="{0.75 if snow[j][i] else 0.6}"/>'
            )
    pixel_grid(svg, gx0, gy0, ncol, nrow, p_, checker=False)
    allc = mixc = 0
    total_snow = sum(map(sum, snow))
    for j in range(0, nrow, 2):
        for i in range(0, ncol, 2):
            block = [snow[j + b][i + a] for a in (0, 1) for b in (0, 1)]
            x, y = gx0 + i * p_, gy0 + j * p_
            sq = [(x, y), (x + 2 * p_, y), (x + 2 * p_, y + 2 * p_), (x, y + 2 * p_)]
            if all(block):
                allc += 4
                svg.add(
                    f'<polygon class="cell" points="{pts(sq)}" fill="none" stroke="{CYAN}"/>'
                )
            elif any(block):
                mixc += 4
                svg.add(
                    f'<polygon class="cell" points="{pts(sq)}" fill="none" stroke="{AMBER}"/>'
                )
            else:
                svg.add(
                    f'<polygon points="{pts(sq)}" fill="none" stroke="{MUTED}" stroke-width="1.6"/>'
                )
    n_pix = ncol * nrow
    svg.lines(
        x0 + 16,
        top + 340,
        [
            f'<tspan fill="{CYAN}">□</tspan> min &gt; 0: every pixel snowy',
            f'<tspan fill="{AMBER}">□</tspan> max &gt; 0, min = 0: some pixels snowy',
            f'<tspan fill="{MUTED}">□</tspan> max = 0: none',
            "",
            f'<tspan fill="{TEXT}" font-weight="700">snow share ≥ {allc / n_pix * 100:.0f}%</tspan> (cyan cells)',
            f'<tspan fill="{TEXT}" font-weight="700">snow share ≤ {(allc + mixc) / n_pix * 100:.0f}%</tspan> (cyan + amber)',
            f"true share here: {total_snow / n_pix * 100:.0f}% · 4 pixels per cell for",
            "clarity; the example has about 2.",
        ],
        12,
        17,
    )
    svg.save("example_s2_snowpack.svg")


# --------------------------------------- figure 12: worked example 5, temperature on HEALPix


def bicubic_2d(values, x, y):
    """Catmull-Rom value at pixel-edge coordinates ``(x, y)``; ``values[row][col]``, edges repeat."""
    rows, cols = len(values), len(values[0])
    xc, yc = x - 0.5, y - 0.5
    i0, j0 = math.floor(xc), math.floor(yc)
    wx, wy = cubic_weights(xc - i0), cubic_weights(yc - j0)
    total = 0.0
    for b in range(4):
        for a in range(4):
            v = values[min(max(j0 - 1 + b, 0), rows - 1)][
                min(max(i0 - 1 + a, 0), cols - 1)
            ]
            total += wx[a] * wy[b] * v
    return total


def example_healpix_temperature():
    W, H = 1040, 520
    svg = Svg(
        W,
        H,
        "Worked example 5: land temperature on HEALPix, rings, coastal cells and city-scale interpolation",
        key=True,
    )
    cw, ch, top = 320, 480, 20
    gw = 284

    # ---- (a) equal-area rings (HEALPix projection, depth 2, exact)
    x0 = 20
    svg.card(
        x0,
        top,
        cw,
        ch,
        "STEP 1 + STEP 3",
        EMERALD,
        "Equal-area rings",
        "every cell the same area, in rings of latitude",
    )
    nside = 4
    sc = gw / (2 * math.pi)
    ox, oy = x0 + (cw - gw) / 2, top + 112 + math.pi / 2 * sc

    def P_(x, y):
        return ox + x * sc, oy - y * sc

    def lat_of(y):
        if abs(y) <= math.pi / 4:
            z = 8 * y / (3 * math.pi)
        else:
            sig = 2 - 4 * abs(y) / math.pi
            z = math.copysign(1 - sig * sig / 3, y)
        return math.degrees(math.asin(max(-1.0, min(1.0, z))))

    bases = [(math.pi / 4 + k * math.pi / 2, math.pi / 4) for k in range(4)]
    bases += [
        (k * math.pi / 2, 0.0) for k in range(5)
    ]  # k = 4 wraps the first, clipped below
    bases += [(math.pi / 4 + k * math.pi / 2, -math.pi / 4) for k in range(4)]
    svg.add(
        f'<clipPath id="hpx"><rect x="{ox}" y="{oy - math.pi / 2 * sc - 1}" width="{gw}" height="{math.pi * sc + 2}"/></clipPath>'
    )
    svg.add('<g clip-path="url(#hpx)">')
    h = math.pi / 4  # half-diagonal of a base pixel
    band_cells = {}
    for bx, by in bases:
        # The base pixel's corners: east, north, west, south. Sub-pixels step along its two edge directions.
        for a in range(nside):
            for b in range(nside):

                def corner(u, v, bx=bx, by=by):
                    # From the north vertex: u steps toward the east vertex, v toward the west.
                    return bx + h * (u - v) / nside, by + h - h * (u + v) / nside

                cs = [
                    corner(a, b),
                    corner(a + 1, b),
                    corner(a + 1, b + 1),
                    corner(a, b + 1),
                ]
                cxp = sum(q[0] for q in cs) / 4
                cyp = sum(q[1] for q in cs) / 4
                band = math.floor(lat_of(cyp) / 30)
                band_cells[band] = band_cells.get(band, 0) + (
                    1 if 0 <= cxp < 2 * math.pi else 0
                )
                fill = mix("#164e63", "#67e8f9", (band + 3) / 5)
                svg.add(
                    f'<polygon points="{pts([P_(*q) for q in cs])}" fill="{fill}" fill-opacity="0.75" stroke="{BG}" stroke-width="1.2"/>'
                )
    svg.add("</g>")
    for lat in (60, 30, 0, -30, -60):
        # Latitude to projected y.
        z = math.sin(math.radians(lat))
        if abs(z) <= 2 / 3:
            y = 3 * math.pi / 8 * z
        else:
            y = math.copysign(math.pi / 4 * (2 - math.sqrt(3 * (1 - abs(z)))), z)
        yy = P_(0, y)[1]
        svg.add(
            f'<line x1="{ox - 4}" y1="{yy:.1f}" x2="{ox + gw}" y2="{yy:.1f}" stroke="{TEXT}" stroke-width="0.8" stroke-dasharray="2,3" stroke-opacity="0.6"/>'
        )
        svg.text(ox - 6, yy + 4, f"{lat}°", 10, MUTED, 500, "end")
    svg.lines(
        x0 + 16,
        top + 300,
        [
            "HEALPix at depth 2 (192 cells), drawn exactly;",
            "the example runs depth 8 (786,432 cells of",
            "about 649 km²). Shading groups cells by the",
            "latitude of their center, 30° bands here,",
            "10° in the example.",
            "",
            "Equal areas and constant-latitude rings make",
            "a band a plain GROUP BY. A cell straddling a",
            "band's edge counts wholly in one band.",
        ],
        12,
        17,
    )

    # ---- (b) coastal cell: retained land area
    x0 = 20 + cw + 20
    svg.card(
        x0,
        top,
        cw,
        ch,
        "GROUND-AREA OVERLAY",
        CYAN,
        "Coastal cells count their land",
        "ocean pixels are NoData",
    )
    p_ = 48
    ncol, nrow = 5, 4
    ox, oy = x0 + (cw - ncol * p_) / 2, top + 108
    ocean = {(i, j) for j in range(nrow) for i in range(ncol) if i + 0.7 * j > 3.5}
    for j in range(nrow):
        for i in range(ncol):
            if (i, j) in ocean:
                svg.add(
                    f'<rect x="{ox + i * p_}" y="{oy + j * p_}" width="{p_}" height="{p_}" fill="url(#oceanHatch)"/>'
                )
            else:
                svg.add(
                    f'<rect x="{ox + i * p_}" y="{oy + j * p_}" width="{p_}" height="{p_}" fill="{EMERALD}" fill-opacity="0.22"/>'
                )
    pixel_grid(svg, ox, oy, ncol, nrow, p_)
    hd = math.sqrt(649 / 242 * p_ * p_ / 2)  # cell area / 10' pixel area at about 45°
    ccx, ccy = 2.55 * p_, 2.0 * p_
    cell = [(ccx + hd, ccy), (ccx, ccy - hd), (ccx - hd, ccy), (ccx, ccy + hd)]
    land = 0.0
    for j in range(nrow):
        for i in range(ncol):
            if (i, j) not in ocean:
                cpart = clip(cell, i * p_, j * p_, (i + 1) * p_, (j + 1) * p_)
                land += area(cpart) if len(cpart) >= 3 else 0.0
    frac = land / area(cell)
    svg.add(
        f'<polygon class="cell" points="{pts([(ox + x, oy + y) for x, y in cell])}" fill="none" stroke="{TEXT}"/>'
    )
    svg.add(
        '<defs><pattern id="oceanHatch" patternUnits="userSpaceOnUse" width="7" height="7" patternTransform="rotate(45)">'
        f'<rect width="7" height="7" fill="#1e3a8a" fill-opacity="0.35"/><line x1="0" y1="0" x2="0" y2="7" stroke="{MUTED}" stroke-width="1.4" stroke-opacity="0.6"/></pattern></defs>'
    )
    svg.lines(
        x0 + 16,
        top + 320,
        [
            f'<tspan fill="{EMERALD}">■</tspan> land pixels  <tspan fill="{MUTED}">▨</tspan> ocean (NoData)',
            f"The cell is {frac * 100:.0f}% land, so its retained_area_m2",
            f"is about {frac * 649:.0f} km² of its 649 km²; counting",
            f"cells × 649 km² would overstate land by {(1 / frac - 1) * 100:.0f}%.",
            "",
            "Pixels are weighted by true area too: a 10′",
            "pixel is about 342 km² at the equator and",
            "171 km² at 60°.",
        ],
        12,
        17,
    )

    # ---- (c) city-scale cells: nearest vs bicubic
    x0 = 20 + 2 * (cw + 20)
    svg.card(
        x0,
        top,
        cw,
        ch,
        "STEP 4 + STEP 5",
        AMBER,
        "Alpine cities on fine cells",
        "depth 11: 24 cells per 10′ pixel",
    )
    temps = [[10.5, 9.0, 6.0, 3.5], [11.5, 10.0, 6.5, 4.5], [12.0, 11.0, 8.0, 6.0]]
    P = 46
    hdc = P / math.sqrt(48)  # a diamond with a 24th of the pixel's area
    city = (1.93, 1.45)  # pixel coordinates, just inside a pixel edge
    # Show a 3 x 2 pixel window; the kernels still read the pixels around it.
    for n, (kernel, fn_) in enumerate((("nearest", None), ("bicubic", bicubic_2d))):
        ox, oy = x0 + 16 + n * (3 * P + 12), top + 120
        svg.text(ox + 1.5 * P, oy - 10, kernel, 12, TEXT, 700, "middle", mono=True)
        cid = f"city{n}"
        svg.add(
            f'<clipPath id="{cid}"><rect x="{ox}" y="{oy}" width="{3 * P}" height="{2 * P}"/></clipPath>'
        )
        svg.add(f'<g clip-path="url(#{cid})">')
        for j in range(-1, int(2 * P / hdc) + 2):
            for i in range(-1, int(3 * P / (2 * hdc)) + 2):
                cx = 2 * hdc * i + (hdc if j % 2 else 0)
                cy = hdc * j
                xp, yp = cx / P, cy / P
                if fn_ is None:
                    v = temps[min(max(int(yp), 0), 2)][min(max(int(xp), 0), 3)]
                else:
                    v = fn_(temps, xp, yp)
                fill = mix("#1e3a8a", "#fbbf24", (v - 3) / 9.5)
                d = [(cx + hdc, cy), (cx, cy - hdc), (cx - hdc, cy), (cx, cy + hdc)]
                svg.add(
                    f'<polygon points="{pts([(ox + x, oy + y) for x, y in d])}" fill="{fill}" stroke="{BG}" stroke-width="0.3"/>'
                )
        svg.add("</g>")
        pixel_grid(svg, ox, oy, 3, 2, P, stroke=TEXT, width=1.4, checker=False)
        cxs, cys = ox + city[0] * P, oy + city[1] * P
        svg.add(
            f'<circle cx="{cxs:.1f}" cy="{cys:.1f}" r="6" fill="none" stroke="{TEXT}" stroke-width="2.2"/>'
        )
        dot(svg, cxs, cys, 2, TEXT)
    vn = temps[int(city[1])][int(city[0])]
    vb = bicubic_2d(temps, *city)
    svg.lines(
        x0 + 16,
        top + 260,
        [
            "Pixel values (°C) shade each tiny cell.",
            f'<tspan fill="{TEXT}" font-weight="700">○ a city</tspan> just inside a pixel edge:',
            f"  nearest {vn:.1f} °C · bicubic {vb:.1f} °C · difference {vb - vn:+.1f}",
            "",
            f"{code('nearest', AMBER)}: the cells in a pixel share one value,",
            "and a city takes whichever side it falls on.",
            f"{code('bicubic', AMBER)}: smooth from cell to cell (it can",
            "overshoot at sharp ridges). Center assignment",
            "would leave 23 of 24 cells, cities included,",
            "empty.",
        ],
        12,
        17,
    )
    svg.save("example_healpix_temperature.svg")


# ------------------------------------------------ figure 13: mode-comparison speed chart


def mode_speed_chart():
    W, H = 1040, 490
    svg = Svg(
        W,
        H,
        "assign_centers scan time divided by overlay scan time, by pixels per cell, on each grid",
    )
    ppc = [0.25, 0.5, 1, 1.5, 2, 3, 4, 6, 8, 12, 16, 24, 32, 64]
    data = {
        "continuous": {
            "H3": [
                0.18,
                0.25,
                0.34,
                0.54,
                0.53,
                0.53,
                0.58,
                0.65,
                0.85,
                1.09,
                1.29,
                1.69,
                1.67,
                2.90,
            ],
            "S2": [
                0.14,
                0.23,
                0.45,
                0.61,
                0.55,
                0.45,
                0.46,
                0.54,
                0.51,
                0.65,
                0.59,
                0.61,
                0.70,
                0.92,
            ],
            "A5": [
                0.21,
                0.24,
                0.35,
                0.55,
                1.09,
                0.89,
                0.94,
                1.42,
                0.82,
                1.34,
                1.55,
                4.43,
                4.68,
                5.58,
            ],
            "HEALPix": [
                0.13,
                0.19,
                0.26,
                0.33,
                0.40,
                0.32,
                0.35,
                0.42,
                0.42,
                0.41,
                0.46,
                0.45,
                0.56,
                0.64,
            ],
        },
        "categorical": {
            "H3": [
                0.14,
                0.21,
                0.36,
                0.47,
                0.50,
                0.54,
                0.55,
                0.72,
                0.76,
                1.11,
                1.12,
                1.25,
                1.76,
                2.73,
            ],
            "S2": [
                0.12,
                0.23,
                0.40,
                0.50,
                0.45,
                0.49,
                0.48,
                0.61,
                0.51,
                0.47,
                0.48,
                0.64,
                0.66,
                0.80,
            ],
            "A5": [
                0.14,
                0.21,
                0.34,
                0.45,
                0.67,
                0.59,
                0.66,
                0.99,
                1.15,
                3.07,
                3.32,
                4.07,
                4.08,
                5.63,
            ],
            "HEALPix": [
                0.10,
                0.20,
                0.27,
                0.33,
                0.40,
                0.36,
                0.35,
                0.39,
                0.38,
                0.38,
                0.37,
                0.45,
                0.49,
                0.65,
            ],
        },
    }
    grids = ["H3", "S2", "A5", "HEALPix"]
    svg.text(24, 34, "Is overlay faster than assign_centers?", 17, TEXT, 700)
    svg.text(
        24,
        56,
        "Center assignment's scan time ÷ overlay's, about 60,000 cells per grid (medians of five runs). Above 1, overlay is faster.",
        12,
        MUTED,
        500,
    )
    # Legend (identity is never color alone: lines are also labeled at their right ends).
    lx = 24
    for n, g in enumerate(grids):
        svg.add(
            f'<line x1="{lx}" y1="80" x2="{lx + 18}" y2="80" stroke="{SERIES[n]}" stroke-width="2.5"/>'
        )
        dot(svg, lx + 9, 80, 4, SERIES[n], BG)
        svg.text(lx + 24, 84, g, 12, TEXT, 600)
        lx += 34 + 8 * len(g) + 18
    pw, ph = 380, 290
    ylo, yhi = 0.1, 7.0
    for k, kind in enumerate(("continuous", "categorical")):
        px0, py0 = 70 + k * (pw + 120), 120
        svg.text(px0, py0 - 12, f"{kind.capitalize()} rasters", 13, TEXT, 700)

        def X(v, px0=px0):
            return (
                px0
                + (math.log(v) - math.log(0.25)) / (math.log(64) - math.log(0.25)) * pw
            )

        def Y(v, py0=py0):
            return (
                py0
                + ph
                - (math.log(v) - math.log(ylo)) / (math.log(yhi) - math.log(ylo)) * ph
            )

        svg.add(
            f'<rect x="{px0}" y="{Y(yhi):.1f}" width="{pw}" height="{Y(1) - Y(yhi):.1f}" fill="{EMERALD}" fill-opacity="0.07"/>'
        )
        svg.text(px0 + 8, Y(yhi) + 16, "overlay faster", 11, MUTED, 600)
        svg.text(
            px0 + pw - 8, Y(ylo) - 8, "assign_centers faster", 11, MUTED, 600, "end"
        )
        for v in (0.1, 0.2, 0.5, 1, 2, 5):
            svg.add(
                f'<line x1="{px0}" y1="{Y(v):.1f}" x2="{px0 + pw}" y2="{Y(v):.1f}" stroke="{EDGE}" stroke-width="{1.4 if v == 1 else 0.8}"/>'
            )
            svg.text(
                px0 - 6,
                Y(v) + 4,
                f"{v:g}×",
                10,
                TEXT if v == 1 else MUTED,
                600 if v == 1 else 500,
                "end",
            )
        for v in (0.25, 1, 4, 16, 64):
            svg.add(
                f'<line x1="{X(v):.1f}" y1="{py0}" x2="{X(v):.1f}" y2="{py0 + ph}" stroke="{EDGE}" stroke-width="0.6" stroke-dasharray="2,3"/>'
            )
            svg.text(X(v), py0 + ph + 16, f"{v:g}", 10, MUTED, 500, "middle")
        svg.text(
            px0 + pw / 2,
            py0 + ph + 34,
            "pixels per cell (log scale)",
            11,
            MUTED,
            500,
            "middle",
        )
        svg.add(
            f'<line x1="{px0}" y1="{py0 + ph}" x2="{px0 + pw}" y2="{py0 + ph}" stroke="{GRID}" stroke-width="1"/>'
        )
        ends = []
        for n, g in enumerate(grids):
            ys = data[kind][g]
            line_pts = [(X(v), Y(r)) for v, r in zip(ppc, ys)]
            svg.add(
                f'<polyline points="{pts(line_pts)}" fill="none" stroke="{SERIES[n]}" stroke-width="2" stroke-linejoin="round"/>'
            )
            for q in line_pts:
                svg.add(
                    f'<circle cx="{q[0]:.1f}" cy="{q[1]:.1f}" r="4" fill="{SERIES[n]}" stroke="{BG}" stroke-width="2"/>'
                )
            ends.append([line_pts[-1][1], g, ys[-1]])
        # Direct labels at the right end, nudged apart.
        ends.sort()
        for a in range(1, len(ends)):
            ends[a][0] = max(ends[a][0], ends[a - 1][0] + 14)
        for yv, g, r in ends:
            svg.text(px0 + pw + 8, yv + 4, f"{g} {r:g}×", 11, TEXT, 600)
    svg.text(
        24,
        H - 14,
        "Data: Transfer Modes → Comparing the modes → Fixed cell count. One machine, synthetic fields; real rasters may shift the crossovers.",
        11,
        MUTED,
        500,
        italic=True,
    )
    svg.save("mode_speed_ratio.svg")


# ------------------------------------------------- figure 14: accuracy against overlay chart


def comparison_tables():
    """The per-grid sweeps of docs/transfer-modes.md (Fixed cell count), parsed from the doc."""
    doc = (ASSETS.parent / "docs" / "transfer-modes.md").read_text(encoding="utf-8")
    out = {}
    pattern = r"<summary>(\w+) resolution \d+, (continuous|categorical), [\d,]+ cells</summary>\s*\n\s*\n(\|.*?\n)\s*\n"
    for m in re.finditer(pattern, doc, re.S):
        rows = [
            [c.strip() for c in r.split("|")[1:-1]]
            for r in m.group(3).strip().split("\n")
        ]
        header, body = rows[0], rows[2:]

        def column(name, header=header, body=body):
            k = header.index(name)
            return [float(r[k].rstrip("%").replace(",", "")) for r in body]

        out[(m.group(1), m.group(2))] = {
            "ppc": column("Pixels per cell"),
            "header": header,
            "column": column,
        }
    return out


def accuracy_chart():
    W, H = 1040, 750
    svg = Svg(
        W,
        H,
        "How close each mode comes to overlay, by pixels per cell, over the four grids",
    )
    tables = comparison_tables()
    grids = ["H3", "S2", "A5", "HEALPix"]
    ppc = tables[("H3", "continuous")]["ppc"]

    def series(kind, name):
        """Per pixels-per-cell: (min, median, max) over the four grids."""
        cols = [tables[(g, kind)]["column"](name) for g in grids]
        out = []
        for k in range(len(ppc)):
            vals = sorted(c[k] for c in cols)
            out.append((vals[0], (vals[1] + vals[2]) / 2, vals[-1]))
        return out

    svg.text(24, 34, "How close does each mode come to overlay?", 17, TEXT, 700)
    svg.text(
        24,
        56,
        "Lines: median over H3, S2, A5 and HEALPix; bands: their range. About 60,000 cells per grid, medians of five runs.",
        12,
        MUTED,
        500,
    )
    modes = [
        ("center", "assign_centers", SERIES[0]),
        ("16point", "assign_centers + 16point", SERIES[1]),
        ("interp", "interpolate (bilinear / nearest)", SERIES[2]),
    ]
    lx = 24
    for _, label, color in modes:
        svg.add(
            f'<line x1="{lx}" y1="80" x2="{lx + 18}" y2="80" stroke="{color}" stroke-width="2.5"/>'
        )
        dot(svg, lx + 9, 80, 4, color, BG)
        svg.text(lx + 24, 84, label, 12, TEXT, 600)
        lx += 40 + 7 * len(label)

    pw, ph = 380, 190
    panels = [
        (
            "Continuous: mean abs. error of cell means",
            "continuous",
            [
                ("center", "`center` mean abs. error"),
                ("16point", "`16point` mean abs. error"),
                ("interp", "`bilinear` mean abs. error"),
            ],
            (0.01, 30.0),
            True,
            "",
            "on a 0–150 field",
        ),
        (
            "Categorical: class-fraction error",
            "categorical",
            [
                ("center", "`center` class-fraction error"),
                ("16point", "`16point` class-fraction error"),
                ("interp", "`nearest` class-fraction error"),
            ],
            (0.001, 0.6),
            True,
            "",
            "0 identical, 1 disjoint",
        ),
        (
            "Cells missing (assign_centers)",
            "continuous",
            [("center", "`center` missing")],
            (0.0, 80.0),
            False,
            "%",
            "overlay's cells it leaves out",
        ),
        (
            "Cell area error (assign_centers)",
            "continuous",
            [("center", "`center` area error")],
            (1.0, 400.0),
            True,
            "%",
            "relative to overlay's area",
        ),
    ]
    colors = {k: c for k, _, c in modes}
    names = {"center": "center", "16point": "16point", "interp": "interp."}
    for n, (title, kind, cols, (ylo, yhi), logy, unit, sub) in enumerate(panels):
        px0 = 74 + (n % 2) * (pw + 120)
        py0 = 144 + (n // 2) * (ph + 96)
        svg.text(px0, py0 - 22, title, 13, TEXT, 700)
        svg.text(px0, py0 - 7, sub, 11, MUTED, 500)

        def X(v, px0=px0):
            return (
                px0
                + (math.log(v) - math.log(0.25)) / (math.log(64) - math.log(0.25)) * pw
            )

        def Y(v, py0=py0, ylo=ylo, yhi=yhi, logy=logy):
            v = max(v, ylo)
            if logy:
                t = (math.log(v) - math.log(ylo)) / (math.log(yhi) - math.log(ylo))
            else:
                t = (v - ylo) / (yhi - ylo)
            return py0 + ph - t * ph

        ticks = (
            [t for t in (0.001, 0.01, 0.1, 1, 10, 100) if ylo <= t <= yhi]
            if logy
            else [0, 20, 40, 60, 80]
        )
        if logy and unit == "%":
            ticks = [1, 3, 10, 30, 100, 300]
        for t in ticks:
            svg.add(
                f'<line x1="{px0}" y1="{Y(t):.1f}" x2="{px0 + pw}" y2="{Y(t):.1f}" stroke="{EDGE}" stroke-width="0.8"/>'
            )
            svg.text(px0 - 6, Y(t) + 4, f"{t:g}{unit}", 10, MUTED, 500, "end")
        for v in (0.25, 1, 4, 16, 64):
            svg.add(
                f'<line x1="{X(v):.1f}" y1="{py0}" x2="{X(v):.1f}" y2="{py0 + ph}" stroke="{EDGE}" stroke-width="0.6" stroke-dasharray="2,3"/>'
            )
            svg.text(X(v), py0 + ph + 15, f"{v:g}", 10, MUTED, 500, "middle")
        svg.add(
            f'<line x1="{px0}" y1="{py0 + ph}" x2="{px0 + pw}" y2="{py0 + ph}" stroke="{GRID}"/>'
        )
        svg.text(
            px0 + pw / 2,
            py0 + ph + 31,
            "pixels per cell (log scale)",
            10.5,
            MUTED,
            500,
            "middle",
        )
        ends = []
        for key, col in cols:
            data = series(kind, col)
            top_ = [(X(v), Y(d[2])) for v, d in zip(ppc, data)]
            bot_ = [(X(v), Y(d[0])) for v, d in zip(ppc, data)]
            svg.add(
                f'<polygon points="{pts(top_ + bot_[::-1])}" fill="{colors[key]}" fill-opacity="0.16"/>'
            )
            mid = [(X(v), Y(d[1])) for v, d in zip(ppc, data)]
            svg.add(
                f'<polyline points="{pts(mid)}" fill="none" stroke="{colors[key]}" stroke-width="2" stroke-linejoin="round"/>'
            )
            for q in mid:
                svg.add(
                    f'<circle cx="{q[0]:.1f}" cy="{q[1]:.1f}" r="4" fill="{colors[key]}" stroke="{BG}" stroke-width="2"/>'
                )
            ends.append([mid[-1][1], key, data[-1][1]])
        ends.sort()
        for a in range(1, len(ends)):
            ends[a][0] = max(ends[a][0], ends[a - 1][0] + 14)
        for yv, key, v in ends:
            svg.text(px0 + pw + 8, yv + 4, f"{names[key]} {v:.3g}{unit}", 11, TEXT, 600)
    svg.lines(
        24,
        H - 62,
        [
            "Errors are measured over the cells a mode returns, so center assignment's small error below 1 pixel per cell hides that it",
            "returns only about half to a quarter of the cells. Interpolation is shown at every ratio for comparison; transfer = auto uses it",
            "only below 1 pixel per cell. Values of 0 are drawn at the axis floor. Data: Transfer Modes → Comparing the modes.",
        ],
        11,
        16,
    )
    svg.save("accuracy_vs_overlay.svg")


# ---------------------------------------------- figure 15: worked example 3, flooding on H3


def clip_segment(a, b, poly):
    """The part of segment a-b inside convex ``poly`` (Cyrus-Beck), or None."""
    ring = poly[1:] + poly[:1]
    sign = (
        1
        if sum(x0 * y1 - x1 * y0 for (x0, y0), (x1, y1) in zip(poly, ring)) > 0
        else -1
    )
    t0, t1 = 0.0, 1.0
    dx, dy = b[0] - a[0], b[1] - a[1]
    for p0, p1 in zip(poly, ring):
        ex, ey = p1[0] - p0[0], p1[1] - p0[1]
        # Inside when sign * cross(e, q - p0) >= 0.
        num = sign * (ex * (a[1] - p0[1]) - ey * (a[0] - p0[0]))
        den = sign * (ex * dy - ey * dx)
        if abs(den) < 1e-12:
            if num < 0:
                return None
            continue
        t = -num / den
        if den > 0:
            t0 = max(t0, t)
        else:
            t1 = min(t1, t)
        if t0 > t1:
            return None
    return (a[0] + t0 * dx, a[1] + t0 * dy), (a[0] + t1 * dx, a[1] + t1 * dy)


def example_h3_flood():
    W, H = 1040, 520
    svg = Svg(
        W,
        H,
        "Worked example 3: flood depth on H3, parcels joined on the cell id and roads joined on shape",
        key=True,
    )
    cw, ch, top = 320, 480, 20
    gw, gh = 284, 214
    S = 2.0  # screen px per meter
    pix = 3.0  # flood-model pixel, meters
    R = math.sqrt(
        2150 / 2.598
    )  # resolution-11 hexagon circumradius, meters (~2,150 m²)
    ncol, nrow = int(gw / S / pix), int(gh / S / pix)

    def depth(x, y, level):
        """A flood: deepest in a channel running north-east, NoData (None) where the ground stays dry."""
        d = (
            level
            - abs((y - 0.55 * x) - 12) / 34
            + 0.05 * math.sin(x / 9) * math.cos(y / 7)
        )
        return d if d > 0 else None

    values = []
    dx, dy = math.sqrt(3) * R, 1.5 * R
    hexes = []
    for row in range(-1, int(gh / S / dy) + 2):
        for col in range(-1, int(gw / S / dx) + 2):
            cx = 6 + col * dx + (dx / 2 if row % 2 else 0)
            cy = 4 + row * dy
            hexes.append(hexagon(cx, cy, R))

    def stats(poly):
        """Weighted-overlay statistics of a hexagon: wet area in pixels, max, p90, and max by centers only."""
        cells = []
        best_centre = None
        for j in range(nrow):
            for i in range(ncol):
                v = values[j][i]
                if v is None:
                    continue
                c = clip(poly, i * pix, j * pix, (i + 1) * pix, (j + 1) * pix)
                f = area(c) / (pix * pix) if len(c) >= 3 else 0.0
                if f > 1e-9:
                    cells.append((v, f))
                    if inside(poly, (i + 0.5) * pix, (j + 0.5) * pix):
                        best_centre = v if best_centre is None else max(best_centre, v)
        if not cells:
            return None
        cells.sort()
        total = sum(f for _, f in cells)
        acc, p90 = 0.0, cells[-1][0]
        for v, f in cells:
            acc += f
            if acc >= 0.9 * total:
                p90 = v
                break
        return {
            "count": total,
            "max": cells[-1][0],
            "p90": p90,
            "max_centres": best_centre,
        }

    # The overlay-only case lives in a sliver under 1.5 m wide, so pick the flood's level (to the
    # nearest 5 mm) at which one hexagon's deepest water lies only in pixels centered next door.
    for k in range(60):
        level = 0.62 + 0.005 * (k // 2 + 1) * (1 if k % 2 else -1)
        values[:] = [
            [depth((i + 0.5) * pix, (j + 0.5) * pix, level) for i in range(ncol)]
            for j in range(nrow)
        ]
        info = [(h, stats(h)) for h in hexes]
        if any(
            st and st["max"] >= 0.3 and (st["max_centres"] or 0) < 0.3 for _, st in info
        ):
            break
    kept = [(h, st) for h, st in info if st and st["max"] >= 0.3]

    def M(ox, oy, q):
        return ox + q[0] * S, oy + q[1] * S

    def panel(x0, k):
        ox, oy = x0 + (cw - gw) / 2, top + 100
        svg.add(
            f'<clipPath id="fl{k}"><rect x="{ox}" y="{oy}" width="{gw}" height="{gh}" rx="6"/></clipPath>'
        )
        svg.add(
            f'<rect x="{ox}" y="{oy}" width="{gw}" height="{gh}" rx="6" fill="{BG}"/>'
        )
        svg.add(f'<g clip-path="url(#fl{k})">')
        return ox, oy

    def depth_fill(v):
        return mix("#1e3a8a", "#7dd3fc", v / 0.65)

    def draw_flood(ox, oy, opacity=0.85):
        for j in range(nrow):
            for i in range(ncol):
                v = values[j][i]
                if v is not None:
                    svg.add(
                        f'<rect x="{ox + i * pix * S:.1f}" y="{oy + j * pix * S:.1f}" width="{pix * S:.1f}" '
                        f'height="{pix * S:.1f}" fill="{depth_fill(v)}" fill-opacity="{opacity}"/>'
                    )
        pixel_grid(
            svg, ox, oy, ncol, nrow, pix * S, stroke=GRID, width=0.4, checker=False
        )

    # ---- (a) step 1: overlay into hexagons
    x0 = 20
    svg.card(
        x0,
        top,
        cw,
        ch,
        "STEP 1",
        CYAN,
        "Flood depth into hexagons",
        "transfer := 'auto' picks weighted overlay",
    )
    ox, oy = panel(x0, 0)
    draw_flood(ox, oy)
    saved = None
    for h, st in info:
        pp = [M(ox, oy, q) for q in h]
        if st and st["max"] >= 0.3:
            svg.add(
                f'<polygon class="cell" points="{pts(pp)}" fill="none" stroke="{TEXT}"/>'
            )
            if st["max_centres"] is None or st["max_centres"] < 0.3:
                saved = (h, st)
        else:
            svg.add(
                f'<polygon points="{pts(pp)}" fill="none" stroke="{MUTED}" stroke-width="1.4" stroke-dasharray="4,3"/>'
            )
    if saved:
        svg.add(
            f'<polygon class="cell" points="{pts([M(ox, oy, q) for q in saved[0]])}" fill="none" stroke="{AMBER}"/>'
        )
    svg.add("</g>")
    lines_a = [
        "3 m pixels (shade: depth; dry ground is NoData)",
        "into resolution-11 hexagons of about 2,150 m²,",
        "about 240 pixels each, drawn to scale.",
        f'<tspan fill="{TEXT}">━</tspan> kept: max ≥ 0.3 m  <tspan fill="{MUTED}">╌</tspan> dropped by WHERE',
    ]
    if saved:
        st = saved[1]
        lines_a += [
            f'<tspan fill="{AMBER}">━</tspan> kept only by overlay: its deepest water,',
            f"   {st['max']:.3f} m, sits in pixels centered next door",
            f"   (by centers alone its max is {(st['max_centres'] or 0):.3f} m)",
        ]
    st0 = max((st for _, st in kept), key=lambda q: q["count"])
    lines_a += [f"count × 9 m² is wet area: up to {st0['count'] * 9:,.0f} m² here"]
    svg.lines(x0 + 16, top + 340, lines_a, 12, 17)

    # ---- (b) steps 2 + 4a: parcels joined on the cell id
    x0 = 20 + cw + 20
    svg.card(
        x0,
        top,
        cw,
        ch,
        "STEP 2 + STEP 4A",
        AMBER,
        "Parcels: join on h3_index",
        "polyfilled with 'covers', then a hash join",
    )
    ox, oy = panel(x0, 1)
    draw_flood(ox, oy, 0.35)
    for h, st in kept:
        svg.add(
            f'<polygon points="{pts([M(ox, oy, q) for q in h])}" fill="{depth_fill(st["p90"])}" fill-opacity="0.45" stroke="{TEXT}" stroke-width="1.6"/>'
        )
    parcels = [
        ("A", [(30, 30), (92, 30), (92, 58), (30, 58)], SERIES[0]),
        ("B", [(100, 40), (112, 40), (112, 60), (100, 60)], SERIES[1]),
        ("C", [(18, 70), (60, 70), (60, 98), (18, 98)], SERIES[2]),
    ]
    kept_ids = {id(h): st for h, st in kept}
    results = []
    for name, poly, color in parcels:
        mine = [h for h in hexes if overlap_area(poly, h) > 1e-9]
        wet = [kept_ids[id(h)] for h in mine if id(h) in kept_ids]
        d = max((w["p90"] for w in wet), default=None)
        results.append((name, color, len(mine), len(wet), d, area(poly)))
        svg.add(
            f'<polygon points="{pts([M(ox, oy, q) for q in poly])}" fill="{color}" fill-opacity="0.35" stroke="{color}" stroke-width="2.4"/>'
        )
        cxp = sum(q[0] for q in poly) / 4
        cyp = sum(q[1] for q in poly) / 4
        tag(svg, *M(ox, oy, (cxp, cyp + 2)), name, 11, TEXT)
    svg.add("</g>")
    svg.lines(
        x0 + 16,
        top + 340,
        [
            "Each parcel's hexagons ('covers': any overlap,",
            "so a parcel smaller than a hexagon keeps one)",
            "join the kept flood hexagons on h3_index; depth",
            "is the deepest p90 among them:",
        ],
        12,
        17,
    )
    for n, (name, color, nh, nw, d, a_) in enumerate(results):
        y = top + 415 + n * 18
        svg.add(
            f'<rect x="{x0 + 18}" y="{y - 9}" width="10" height="10" rx="2" fill="{color}"/>'
        )
        dtxt = f"{d:.2f} m" if d is not None else "dry"
        svg.text(
            x0 + 34,
            y,
            f"{name}: {a_:,.0f} m² · {nh} hexagons, {nw} flooded · {dtxt}",
            11.5,
            TEXT,
            600,
        )

    # ---- (c) step 4b: roads joined on shape
    x0 = 20 + 2 * (cw + 20)
    svg.card(
        x0,
        top,
        cw,
        ch,
        "STEP 4B",
        ROSE,
        "Roads: join on shape",
        "lines can't be polyfilled, so intersect",
    )
    ox, oy = panel(x0, 2)
    draw_flood(ox, oy, 0.35)
    for h, _ in kept:
        svg.add(
            f'<polygon points="{pts([M(ox, oy, q) for q in h])}" fill="none" stroke="{TEXT}" stroke-width="1.6"/>'
        )
    roads = [
        ("primary", [(0, 88), (40, 80), (90, 62), (142, 40)]),
        ("residential", [(52, 0), (58, 40), (70, 107)]),
    ]
    totals = {}
    for cls_, line_ in roads:
        svg.add(
            f'<polyline points="{pts([M(ox, oy, q) for q in line_])}" fill="none" stroke="{MUTED}" stroke-width="3" stroke-linecap="round"/>'
        )
        total = 0.0
        for a, b in zip(line_, line_[1:]):
            for h, _ in kept:
                piece = clip_segment(a, b, h)
                if piece:
                    (x1, y1), (x2, y2) = piece
                    length = math.hypot(x2 - x1, y2 - y1)
                    if length > 1e-6:
                        total += length
                        svg.add(
                            f'<line x1="{M(ox, oy, piece[0])[0]:.1f}" y1="{M(ox, oy, piece[0])[1]:.1f}" '
                            f'x2="{M(ox, oy, piece[1])[0]:.1f}" y2="{M(ox, oy, piece[1])[1]:.1f}" stroke="{ROSE}" '
                            'stroke-width="4" stroke-linecap="round"/>'
                        )
        totals[cls_] = (
            total,
            sum(math.hypot(b[0] - a[0], b[1] - a[1]) for a, b in zip(line_, line_[1:])),
        )
    svg.add("</g>")
    svg.lines(
        x0 + 16,
        top + 340,
        [
            f'<tspan fill="{ROSE}">━</tspan> road inside kept flood hexagons',
            f'<tspan fill="{MUTED}">━</tspan> road elsewhere',
            *[
                f'<tspan fill="{TEXT}" font-weight="700">{c}: {t:.0f} m impassable</tspan> of {L:.0f} m shown'
                for c, (t, L) in totals.items()
            ],
            "",
            "Hexagons don't overlap, so summing each road's",
            "piece inside each hexagon counts no meter twice.",
            "A kept hexagon counts all its road, even over",
            "its dry pixels.",
        ],
        12,
        17,
    )
    svg.save("example_h3_flood.svg")


# ------------------------------------------- figure 16: worked example 2, wetland loss on A5


def cairo_pentagons(s, ncols, nrows, seg=0.36):
    """Equal-area pentagons of a Cairo tiling over squares of side ``s``: a stand-in for A5 cells.

    Each square carries a short center segment, horizontal and vertical in a checkerboard. A
    pentagon joins a half-square quadrilateral cut off by one segment with the triangle beside it
    in the neighboring square, so every pentagon covers exactly s² / 2.
    """
    L = seg * s
    out = []
    for j in range(-1, nrows + 1):
        for i in range(-1, ncols + 1):
            x, y = i * s, j * s
            tl, tr, bl, br = (x, y), (x + s, y), (x, y + s), (x + s, y + s)
            if (
                i + j
            ) % 2 == 0:  # horizontal segment: quadrilaterals above and below it
                le, re_ = (x + s / 2 - L / 2, y + s / 2), (x + s / 2 + L / 2, y + s / 2)
                # The square above has a vertical segment; its bottom triangle has apex at its lower end.
                apex_up = (x + s / 2, y - s / 2 + L / 2)
                apex_dn = (x + s / 2, y + s + s / 2 - L / 2)
                out.append([le, tl, apex_up, tr, re_])
                out.append([re_, br, apex_dn, bl, le])
            else:  # vertical segment: quadrilaterals left and right of it
                te, be = (x + s / 2, y + s / 2 - L / 2), (x + s / 2, y + s / 2 + L / 2)
                apex_l = (x - s / 2 + L / 2, y + s / 2)
                apex_r = (x + s + s / 2 - L / 2, y + s / 2)
                out.append([te, tl, apex_l, bl, be])
                out.append([be, br, apex_r, tr, te])
    return out


def example_a5_wetland():
    W, H = 1040, 520
    svg = Svg(
        W,
        H,
        "Worked example 2: wetland loss on A5, exact class areas per cell, change, and protected land by center",
        key=True,
    )
    cw, ch, top = 320, 480, 20
    gw, gh = 284, 214
    S = 0.2  # screen px per meter
    pix = 30.0  # NLCD pixel, meters
    ncol, nrow = int(gw / S / pix) + 1, int(gh / S / pix) + 1
    side = math.sqrt(2 * 127_000)  # a resolution-14 A5 cell is about 0.127 km²
    cells = cairo_pentagons(side, int(gw / S / side) + 1, int(gh / S / side) + 1)

    def hashf(i, j):
        v = math.sin(i * 12.9898 + j * 78.233) * 43758.5453
        return v - math.floor(v)

    protected_poly = [(60, 170), (560, 90), (720, 420), (520, 760), (110, 700)]

    def state(i, j):
        """0 never wetland, 1 wetland in both years, 2 wetland lost by 2021."""
        x, y = (i + 0.5) * pix, (j + 0.5) * pix
        wet01 = (
            math.sin(x / 210) + math.cos(y / 170) + 0.6 * math.sin((x + y) / 95) > 0.15
        )
        if not wet01:
            return 0
        coast = 760 + 120 * math.sin(
            x / 260
        )  # erosion front advancing from the south (bottom)
        p_loss = 0.85 if y > coast else 0.12
        if inside(protected_poly, x, y):
            p_loss *= 0.35
        return 2 if hashf(i, j) < p_loss else 1

    states = [[state(i, j) for i in range(ncol)] for j in range(nrow)]

    def cell_stats(poly):
        w01 = w21 = 0.0
        xs = [q[0] for q in poly]
        ys = [q[1] for q in poly]
        for j in range(max(0, int(min(ys) // pix)), min(nrow, int(max(ys) // pix) + 1)):
            for i in range(
                max(0, int(min(xs) // pix)), min(ncol, int(max(xs) // pix) + 1)
            ):
                st = states[j][i]
                if st == 0:
                    continue
                c = clip(poly, i * pix, j * pix, (i + 1) * pix, (j + 1) * pix)
                f = area(c) / (pix * pix) if len(c) >= 3 else 0.0
                w01 += f
                if st == 1:
                    w21 += f
        return w01, w21

    info = []
    for poly in cells:
        cx_ = sum(q[0] for q in poly) / 5
        cy_ = sum(q[1] for q in poly) / 5
        info.append((poly, (cx_, cy_), *cell_stats(poly)))

    def panel(x0, k):
        ox, oy = x0 + (cw - gw) / 2, top + 100
        svg.add(
            f'<clipPath id="wl{k}"><rect x="{ox}" y="{oy}" width="{gw}" height="{gh}" rx="6"/></clipPath>'
        )
        svg.add(
            f'<rect x="{ox}" y="{oy}" width="{gw}" height="{gh}" rx="6" fill="{BG}"/>'
        )
        svg.add(f'<g clip-path="url(#wl{k})">')
        return ox, oy

    def M(ox, oy, q):
        return ox + q[0] * S, oy + q[1] * S

    colors = {0: "#334155", 1: EMERALD, 2: ROSE}

    def draw_pixels(ox, oy, mode):
        for j in range(nrow):
            for i in range(ncol):
                st = states[j][i]
                if mode == 2001:
                    color, op = (EMERALD, 0.55) if st else ("#334155", 0.35)
                else:
                    color, op = colors[st], 0.55 if st else 0.35
                svg.add(
                    f'<rect x="{ox + i * pix * S:.1f}" y="{oy + j * pix * S:.1f}" width="{pix * S:.1f}" height="{pix * S:.1f}" fill="{color}" fill-opacity="{op}"/>'
                )
        pixel_grid(
            svg, ox, oy, ncol, nrow, pix * S, stroke=GRID, width=0.3, checker=False
        )

    visible = [c for c in info if 0 <= c[1][0] * S <= gw and 0 <= c[1][1] * S <= gh]

    # ---- (a) step 1: exact wetland area per cell
    x0 = 20
    svg.card(
        x0,
        top,
        cw,
        ch,
        "STEP 1",
        EMERALD,
        "Wetland area per cell",
        "categorical overlay: edge pixels split by area",
    )
    ox, oy = panel(x0, 0)
    draw_pixels(ox, oy, 2001)
    for poly, _, _, _ in info:
        svg.add(
            f'<polygon class="cell" points="{pts([M(ox, oy, q) for q in poly])}" fill="none" stroke="{TEXT}"/>'
        )
    for _poly, (cx_, cy_), w01, _ in visible:
        tag(svg, *M(ox, oy, (cx_, cy_ + 20)), f"{w01 * 900 / 1e6:.3f}", 9.5, TEXT)
    svg.add("</g>")
    svg.lines(
        x0 + 16,
        top + 340,
        [
            f'<tspan fill="{EMERALD}">■</tspan> wetland in 2001 (classes 90 and 95, remapped',
            "   to 1)  ■ everything else",
            "Numbers: wetland km² per cell = count × 900 m²,",
            "edge pixels counted by the share inside.",
            f"30 m pixels; cells of 0.127 km² hold about {side * side / 2 / 900:.0f}",
            "pixels each, drawn to scale.",
            "Cells: Cairo pentagons, a schematic stand-in",
            "for A5's equal-area pentagons.",
        ],
        12,
        17,
    )

    # ---- (b) step 1 again for 2021, joined: loss per cell
    x0 = 20 + cw + 20
    svg.card(
        x0,
        top,
        cw,
        ch,
        "STEP 1 × 2",
        ROSE,
        "Two years, one join",
        "share of each cell that stopped being wetland",
    )
    ox, oy = panel(x0, 1)
    draw_pixels(ox, oy, 2021)
    for poly, _, _, _ in info:
        svg.add(
            f'<polygon class="cell" points="{pts([M(ox, oy, q) for q in poly])}" fill="none" stroke="{TEXT}"/>'
        )
    for _poly, (cx_, cy_), w01, w21 in visible:
        share = (w01 - w21) * 900 / 127_000
        tag(svg, *M(ox, oy, (cx_, cy_ + 20)), f"{share * 100:.0f}%", 10, TEXT)
    svg.add("</g>")
    svg.lines(
        x0 + 16,
        top + 340,
        [
            f'<tspan fill="{EMERALD}">■</tspan> wetland both years  <tspan fill="{ROSE}">■</tspan> lost by 2021',
            "",
            "Each year is one lazy scan; a full join on",
            "a5_index lines the two up cell by cell.",
            "Numbers: lost km² ÷ the cell's 0.127 km². The",
            "same divisor for every cell makes this a fair",
            "density map: A5 cells all have one area.",
        ],
        12,
        17,
    )

    # ---- (c) steps 2 + 3: protected by center, then group_by
    x0 = 20 + 2 * (cw + 20)
    svg.card(
        x0,
        top,
        cw,
        ch,
        "STEP 2 + STEP 3",
        CYAN,
        "Inside vs. outside protection",
        "a cell is protected if its center is",
    )
    ox, oy = panel(x0, 2)
    draw_pixels(ox, oy, 2021)
    totals = {True: [0.0, 0.0], False: [0.0, 0.0]}
    for poly, (cx_, cy_), w01, w21 in info:
        prot = inside(protected_poly, cx_, cy_)
        if 0 <= cx_ * S <= gw and 0 <= cy_ * S <= gh:
            totals[prot][0] += w01 * 900 / 1e6
            totals[prot][1] += w21 * 900 / 1e6
        if prot:
            svg.add(
                f'<polygon class="cell" points="{pts([M(ox, oy, q) for q in poly])}" fill="{CYAN}" fill-opacity="0.18" stroke="{CYAN}"/>'
            )
        else:
            svg.add(
                f'<polygon points="{pts([M(ox, oy, q) for q in poly])}" fill="none" stroke="{MUTED}" stroke-width="1.4"/>'
            )
        if 0 <= cx_ * S <= gw and 0 <= cy_ * S <= gh:
            dot(svg, *M(ox, oy, (cx_, cy_)), 2.6, CYAN if prot else MUTED, BG)
    svg.add(
        f'<polygon points="{pts([M(ox, oy, q) for q in protected_poly])}" fill="none" stroke="{TEXT}" stroke-width="2" stroke-dasharray="6,3"/>'
    )
    svg.add("</g>")
    rows = []
    for prot, label in ((True, "protected"), (False, "outside")):
        a, b = totals[prot]
        rows.append(
            f'<tspan fill="{TEXT}" font-weight="700">{label}</tspan>: {a:.2f} → {b:.2f} km², lost {(1 - b / a) * 100:.0f}%'
        )
    svg.lines(
        x0 + 16,
        top + 340,
        [
            f'<tspan fill="{TEXT}">╌</tspan> a protected area (GAP 1 or 2)',
            f'<tspan fill="{CYAN}">⬠</tspan> cells whose center (dot) lies inside it',
            "",
            "group_by(protected), cells shown (made-up data):",
            *rows,
            "",
            "A boundary cell goes wholly to one side; equal",
            "areas mean neither side is favored.",
        ],
        12,
        17,
    )
    svg.save("example_a5_wetland.svg")


# ------------------------------------------------- figure 17: the README's worked example


def readme_example():
    """Two figures: steps 1-3 for the README, steps 4-7 for worked example 1."""
    H = 540
    svg = Svg(700, 420, "README worked example: land cover meets census tracts on H3")
    cw, ch, top = 320, 500, 20
    gw, gh = 284, 214
    pix = 30.0
    FOREST, DEVELOPED, GRASS, WATER = 41, 22, 71, 11
    ccol = {FOREST: "#2f9e5b", DEVELOPED: "#64748b", GRASS: "#b5a642", WATER: "#2563eb"}
    cname = {
        FOREST: "forest",
        DEVELOPED: "developed",
        GRASS: "grassland",
        WATER: "water",
    }

    def hashf(i, j):
        v = math.sin(i * 12.9898 + j * 78.233) * 43758.5453
        return v - math.floor(v)

    def landcover(x, y):
        """A made-up city: a river, a wooded park and ridge, streets of developed land."""
        if abs(y - (0.25 * x + 1500 + 120 * math.sin(x / 300))) < 70:
            return WATER
        park = math.hypot(x - 700, y - 650) < 380 or (
            y < 520 and x > 1500 + 200 * math.sin(y / 260)
        )
        trees = math.sin(x / 140) * math.cos(y / 110) > 0.55
        if park:
            return FOREST if hashf(int(x // pix), int(y // pix)) < 0.8 else GRASS
        if trees:
            return FOREST
        return GRASS if hashf(int(x // pix) + 7, int(y // pix)) < 0.15 else DEVELOPED

    def shares(poly, classes_at, size):
        out = {}
        xs = [q[0] for q in poly]
        ys = [q[1] for q in poly]
        for j in range(int(min(ys) // size), int(max(ys) // size) + 1):
            for i in range(int(min(xs) // size), int(max(xs) // size) + 1):
                c = clip(poly, i * size, j * size, (i + 1) * size, (j + 1) * size)
                if len(c) >= 3:
                    k = classes_at(i, j)
                    out[k] = out.get(k, 0.0) + area(c)
        tot = sum(out.values())
        return {k: v / tot for k, v in out.items()}

    def lc_ij(i, j):
        return landcover((i + 0.5) * pix, (j + 0.5) * pix)

    def frame(x0, k, w=None, h=None, at=None):
        w, h = w or gw, h or gh
        ox, oy = at or (x0 + (cw - gw) / 2, top + 100)
        svg.add(
            f'<clipPath id="rm{k}"><rect x="{ox}" y="{oy}" width="{w}" height="{h}" rx="6"/></clipPath>'
        )
        svg.add(
            f'<rect x="{ox}" y="{oy}" width="{w}" height="{h}" rx="6" fill="{BG}"/>'
        )
        svg.add(f'<g clip-path="url(#rm{k})">')
        return ox, oy

    def draw_landcover(ox, oy, S, x_lo, y_lo, opacity, grid=True, w=None, h=None):
        i0, j0 = int(x_lo // pix), int(y_lo // pix)
        ni, nj = int((w or gw) / S / pix) + 2, int((h or gh) / S / pix) + 2
        for j in range(j0, j0 + nj):
            for i in range(i0, i0 + ni):
                x, y = ox + (i * pix - x_lo) * S, oy + (j * pix - y_lo) * S
                svg.add(
                    f'<rect x="{x:.2f}" y="{y:.2f}" width="{pix * S + 0.05:.2f}" height="{pix * S + 0.05:.2f}" fill="{ccol[lc_ij(i, j)]}" fill-opacity="{opacity}"/>'
                )
        if grid:
            gx = ox + (i0 * pix - x_lo) * S
            gy = oy + (j0 * pix - y_lo) * S
            pixel_grid(
                svg, gx, gy, ni, nj, pix * S, stroke=BG, width=0.6, checker=False
            )

    # ---- (a) steps 1-3: tracts meet land cover on resolution-9 hexagons, as a wide card:
    # a square map on the left and the explanation beside it
    x0, top1, cw1, ch1 = 10, 10, 680, 400
    svg.card(
        x0,
        top1,
        cw1,
        ch1,
        "STEPS 1–3",
        CYAN,
        "Tracts meet land cover",
        "both indexed on H3 resolution 9, then joined",
    )
    MW = 292  # the square map, in px
    S = MW / 2000  # px per meter: the map spans 2 x 2 km
    x_lo, y_lo = 80, -95  # the map's corner in meters, so the tract sits in the middle
    mx, my = x0 + 14, top1 + 94
    ox, oy = frame(x0, 0, MW, MW, (mx, my))
    draw_landcover(ox, oy, S, x_lo, y_lo, 0.55, grid=False, w=MW, h=MW)

    def M(x, y):
        return ox + (x - x_lo) * S, oy + (y - y_lo) * S

    R9 = math.sqrt(105_332 / 2.598)  # a resolution-9 hexagon is about 0.105 km²
    HEX_DX, HEX_DY = 100, 150  # grid offset in meters, so the hexagons fit the map
    hx = []
    for row in range(-2, 12):
        for col in range(-2, 10):
            cx = (
                HEX_DX
                + col * math.sqrt(3) * R9
                + (math.sqrt(3) * R9 / 2 if row % 2 else 0)
            )
            cy = HEX_DY + row * 1.5 * R9
            hx.append(hexagon(cx, cy, R9))

    # A tract outline as a census map draws one: streets with jogs on the west and north,
    # a winding creek on the east and the river's north bank on the south.
    def bank(x):
        return 0.25 * x + 1500 + 120 * math.sin(x / 300) - 150

    tract = [(470, 290), (470, 690), (360, 690), (360, 1160), (520, 1160)]
    tract += [(x, bank(x)) for x in range(520, 1541, 60)]
    tract += [
        (1720 + 60 * math.sin(y / 150) + 20 * math.sin(y / 47), y)
        for y in range(int(bank(1540)) - 20, 239, -50)
    ]
    tract += [(1180, 200), (1180, 255), (800, 270), (790, 300)]
    joined, labels = [], []
    for h in hx:
        if overlap_area(tract, h) > 1e-6:
            f = shares(h, lc_ij, pix).get(FOREST, 0.0)
            joined.append(f)
            svg.add(
                f'<polygon class="cell" points="{pts([M(x, y) for x, y in h])}" fill="{mix("#3f3a32", "#34d399", f)}" fill-opacity="0.6" stroke="{TEXT}" stroke-width="1.5"/>'
            )
            labels.append((sum(q[0] for q in h) / 6, sum(q[1] for q in h) / 6, f))
        else:
            svg.add(
                f'<polygon points="{pts([M(x, y) for x, y in h])}" fill="none" stroke="{MUTED}" stroke-width="0.8" stroke-opacity="0.6"/>'
            )
    svg.add(
        f'<polygon points="{pts([M(x, y) for x, y in tract])}" fill="none" stroke="{AMBER}" stroke-width="2.2" stroke-dasharray="5,3"/>'
    )
    for cxh, cyh, f in labels:
        lx, ly = M(cxh, cyh)
        tag(svg, lx, ly + 3, f"{f * 100:.0f}", 8, TEXT)
    svg.add("</g>")
    tx = mx + MW + 22
    svg.lines(
        tx,
        my + 12,
        [
            f'<tspan fill="{TEXT}" font-weight="700">1.</tspan> The land cover becomes resolution-9 hexagons,',
            "each with its forest share (shade and number,",
            "in %), from about 117 pixels per 0.11 km².",
            "",
            f'<tspan fill="{TEXT}" font-weight="700">2.</tspan> The tract becomes the hexagons it touches',
            f"({code('covers')}: any overlap).",
            "",
            f'<tspan fill="{TEXT}" font-weight="700">3.</tspan> The two join on h3_index, and the tract\'s',
            "canopy share is the mean over its hexagons.",
            "",
            f'<tspan fill="{TEXT}" font-weight="700">canopy_share = {sum(joined) / len(joined):.2f}</tspan> over {len(joined)} hexagons:',
            "under 0.30, so this tract is on the list.",
        ],
        12.5,
        18,
    )
    y = top1 + ch1 - 20
    svg.add(
        f'<line x1="{tx}" y1="{y - 22}" x2="{tx + 18}" y2="{y - 22}" stroke="{AMBER}" stroke-width="2.2" stroke-dasharray="5,3"/>'
    )
    svg.text(tx + 24, y - 18, "census tract (median income, population density)", 11, MUTED, 600)
    lx = tx
    for k in (FOREST, DEVELOPED, GRASS, WATER):
        svg.add(
            f'<rect x="{lx}" y="{y - 9}" width="10" height="10" rx="2" fill="{ccol[k]}"/>'
        )
        svg.text(lx + 14, y, cname[k], 11, MUTED, 600)
        lx += 22 + 6.5 * len(cname[k]) + 8
    svg.save("readme_example.svg")

    def legend(tx, y, keys=()):
        """The land cover classes on the card's last line, with keys above them."""
        for n, (mark, label) in enumerate(reversed(keys)):
            yy = y - 22 * (n + 1)
            svg.add(mark(tx, yy))
            svg.text(tx + 24, yy + 4, label, 11, MUTED, 600)
        lx = tx
        for k in (FOREST, DEVELOPED, GRASS, WATER):
            svg.add(
                f'<rect x="{lx}" y="{y - 9}" width="10" height="10" rx="2" fill="{ccol[k]}"/>'
            )
            svg.text(lx + 14, y, cname[k], 11, MUTED, 600)
            lx += 22 + 6.5 * len(cname[k]) + 8

    def wide_card(y0, badge, color, title, subtitle):
        """A wide card like the README's: a square map on the left, text on the right."""
        svg.card(x0, y0, cw1, ch1, badge, color, title, subtitle)
        return x0 + 14, y0 + 94, x0 + 14 + MW + 22

    def bold(s):
        return f'<tspan fill="{TEXT}" font-weight="700">{s}</tspan>'

    # The closures above draw into whichever figure ``svg`` names when they run.
    svg = Svg(
        700,
        2 * ch1 + 3 * top1,
        "Worked example 1: forest share on fine H3 cells, then canopy near each home",
    )

    # ---- (b) step 4: forest share on resolution-12 hexagons by overlay
    y0 = top1
    mx, my, tx = wide_card(
        y0,
        "STEP 4",
        EMERALD,
        "Forest share, a third of a pixel",
        "resolution-12 hexagons of 307 m², by overlay",
    )
    S = 2.3  # px per meter: about 127 x 127 m
    span = MW / S

    def forest_frac(x_lo, y_lo, w, h):
        cells = [
            lc_ij(i, j)
            for j in range(int(y_lo // pix), int((y_lo + h) // pix) + 1)
            for i in range(int(x_lo // pix), int((x_lo + w) // pix) + 1)
        ]
        return sum(c == FOREST for c in cells) / len(cells)

    # A window on a forest edge, so the shares span 0 to 1.
    x_lo, y_lo = min(
        ((x, y) for x in range(0, 2400, 30) for y in range(0, 1800, 30)),
        key=lambda q: abs(forest_frac(q[0], q[1], span, span) - 0.5),
    )
    ox, oy = frame(x0, 1, MW, MW, (mx, my))
    draw_landcover(ox, oy, S, x_lo, y_lo, 0.55, w=MW, h=MW)
    R12 = math.sqrt(307 / 2.598)
    with_centre = total = 0
    for row in range(-1, int(span / (1.5 * R12)) + 2):
        for col in range(-1, int(span / (math.sqrt(3) * R12)) + 2):
            cx = (
                x_lo
                + col * math.sqrt(3) * R12
                + (math.sqrt(3) * R12 / 2 if row % 2 else 0)
            )
            cy = y_lo + row * 1.5 * R12
            h = hexagon(cx, cy, R12)
            sh = shares(h, lc_ij, pix)
            f = sum(v for k, v in sh.items() if k == FOREST)
            pp = [(ox + (x - x_lo) * S, oy + (y - y_lo) * S) for x, y in h]
            svg.add(
                f'<polygon points="{pts(pp)}" fill="{mix("#3f3a32", "#34d399", f)}" fill-opacity="0.85" stroke="{BG}" stroke-width="1.2"/>'
            )
            if 0 <= (cx - x_lo) * S <= MW and 0 <= (cy - y_lo) * S <= MW:
                total += 1
                has_centre = any(
                    inside(h, (i + 0.5) * pix, (j + 0.5) * pix)
                    for i in range(int((cx - R12) // pix), int((cx + R12) // pix) + 1)
                    for j in range(int((cy - R12) // pix), int((cy + R12) // pix) + 1)
                )
                with_centre += has_centre
    i0, j0 = int(x_lo // pix), int(y_lo // pix)
    npx = int(span / pix) + 2
    pixel_grid(
        svg,
        ox + (i0 * pix - x_lo) * S,
        oy + (j0 * pix - y_lo) * S,
        npx,
        npx,
        pix * S,
        stroke=TEXT,
        width=1.4,
        checker=False,
    )
    for j in range(j0, j0 + npx):
        for i in range(i0, i0 + npx):
            dot(
                svg,
                ox + ((i + 0.5) * pix - x_lo) * S,
                oy + ((j + 0.5) * pix - y_lo) * S,
                2.4,
                TEXT,
                BG,
            )
    svg.add("</g>")
    svg.lines(
        tx,
        my + 12,
        [
            "30 m pixels under hexagons a third of their size,",
            "each hexagon shaded by its forest share: dark",
            "none, green all.",
            "",
            f"{bold('Overlay')} splits every pixel across the hexagons it",
            "overlaps, so each hexagon gets its exact share of",
            "every class.",
            "",
            f"{bold('By pixel centers')}, only {with_centre} of these {total} hexagons would",
            "hold one; the rest would drop out of the join, and",
            "every share would be 0 or 1.",
        ],
        12.5,
        18,
    )
    legend(
        tx,
        y0 + ch1 - 20,
        [
            (
                lambda x, y: f'<rect x="{x}" y="{y - 6}" width="16" height="12" fill="none" stroke="{TEXT}" stroke-width="1.4"/>'
                f'<circle cx="{x + 8}" cy="{y}" r="2.4" fill="{TEXT}" stroke="{BG}"/>',
                "30 m pixel, dot at its center",
            )
        ],
    )

    # ---- (c) steps 5-7: canopy within 100 m of a home
    y0 = 2 * top1 + ch1
    mx, my, tx = wide_card(
        y0,
        "STEPS 5–7",
        AMBER,
        "Canopy within 100 m of a home",
        "buffer, polyfill by center, average",
    )
    S = 0.95  # px per meter: about 307 x 307 m
    span = MW / S

    def near_forest(c):
        ring = [
            (c[0] + dx, c[1] + dy)
            for dx in range(-100, 101, 10)
            for dy in range(-100, 101, 10)
            if dx * dx + dy * dy <= 10_000
        ]
        return sum(landcover(x, y) == FOREST for x, y in ring) / len(ring)

    # A home on a developed street with some trees within 100 m (about a fifth canopy).
    home_c = min(
        (
            (x, y)
            for x in range(200, 2300, 40)
            for y in range(200, 1700, 40)
            if landcover(x, y) == DEVELOPED
        ),
        key=lambda c: abs(near_forest(c) - 0.2),
    )
    x_lo, y_lo = home_c[0] - span / 2, home_c[1] - span / 2
    ox, oy = frame(x0, 2, MW, MW, (mx, my))
    draw_landcover(ox, oy, S, x_lo, y_lo, 0.3, w=MW, h=MW)
    buf = [
        (
            home_c[0] + 100 * math.cos(math.radians(a)),
            home_c[1] + 100 * math.sin(math.radians(a)),
        )
        for a in range(0, 360, 4)
    ]
    forest_vals = []
    for row in range(-1, int(span / (1.5 * R12)) + 2):
        for col in range(-1, int(span / (math.sqrt(3) * R12)) + 2):
            cx = (
                x_lo
                + col * math.sqrt(3) * R12
                + (math.sqrt(3) * R12 / 2 if row % 2 else 0)
            )
            cy = y_lo + row * 1.5 * R12
            if math.hypot(cx - home_c[0], cy - home_c[1]) <= 100:
                h = hexagon(cx, cy, R12)
                f = shares(h, lc_ij, pix).get(FOREST, 0.0)
                forest_vals.append(f)
                pp = [(ox + (x - x_lo) * S, oy + (y - y_lo) * S) for x, y in h]
                svg.add(
                    f'<polygon points="{pts(pp)}" fill="{mix("#3f3a32", "#34d399", f)}" fill-opacity="0.9" stroke="{BG}" stroke-width="0.8"/>'
                )
    svg.add(
        f'<polygon points="{pts([(ox + (x - x_lo) * S, oy + (y - y_lo) * S) for x, y in buf])}" fill="none" stroke="{AMBER}" stroke-width="2.2" stroke-dasharray="6,3"/>'
    )
    hb = [
        (home_c[0] - 9, home_c[1] - 6),
        (home_c[0] + 9, home_c[1] - 6),
        (home_c[0] + 9, home_c[1] + 6),
        (home_c[0] - 9, home_c[1] + 6),
    ]
    svg.add(
        f'<polygon points="{pts([(ox + (x - x_lo) * S, oy + (y - y_lo) * S) for x, y in hb])}" fill="{TEXT}" stroke="{BG}" stroke-width="1.5"/>'
    )
    svg.add("</g>")
    mean_f = sum(forest_vals) / len(forest_vals)
    svg.lines(
        tx,
        my + 12,
        [
            f"{bold('5.')} Homes in the chosen tracts come from",
            "Overture's building footprints.",
            "",
            f"{bold('6.')} Each home gets a 100 m buffer (made in",
            f"EPSG:5070) and the {len(forest_vals)} resolution-12 hexagons whose",
            "center lies in it ('contains_centroid'), shaded by",
            "the forest share from step 4.",
            "",
            f"{bold(f'canopy_near_home = {mean_f:.2f}')}: the mean of their shares.",
            "",
            f"{bold('7.')} Homes are averaged per tract. Equal-sized",
            "cells make the plain mean effectively area-weighted.",
        ],
        12.5,
        18,
    )
    legend(
        tx,
        y0 + ch1 - 20,
        [
            (
                lambda x, y: f'<rect x="{x + 2}" y="{y - 5}" width="14" height="10" fill="{TEXT}" stroke="{BG}" stroke-width="1.5"/>'
                f'<line x1="{x + 88}" y1="{y}" x2="{x + 106}" y2="{y}" stroke="{AMBER}" stroke-width="2.2" stroke-dasharray="5,3"/>'
                f'<text x="{x + 112}" y="{y + 4}" font-size="11" font-weight="600" fill="{MUTED}">its 100 m buffer</text>',
                "a home",
            ),
        ],
    )
    svg.save("example_h3_canopy.svg")

# ------------------------------------- streaming enrichment: wildfire hazard for live pings


def example_stream_wildfire():
    W, H = 1040, 540
    svg = Svg(
        W,
        H,
        "Streaming enrichment worked example: wildfire hazard classes into H3 hexagons, live "
        "pings tagged by the hexagons their accuracy radius covers, and the alert query",
        key=True,
    )
    cw, ch, top = 320, 500, 20
    gw, gh = 284, 214
    S = 0.11  # screen px per meter
    PIX = 270.0  # hazard pixel, meters
    R = math.sqrt(105_332 / 2.598)  # resolution-9 hexagon circumradius, meters (~0.105 km²)
    ncol, nrow = int(gw / S / PIX) + 1, int(gh / S / PIX) + 1
    names = {2: "low", 3: "moderate", 4: "high", 5: "very high", 6: "non-burnable"}
    colors = {2: EMERALD, 3: AMBER, 4: "#f97316", 5: ROSE, 6: MUTED}

    def hazard(i, j):
        """Hazard rising to the east along a wavy front, a non-burnable town in the south-west."""
        if i <= 1 and j >= 5:
            return 6
        x, y = (i + 0.5) * PIX, (j + 0.5) * PIX
        t = x + 160 * math.sin(y / 420)
        return 2 if t < 700 else 3 if t < 1250 else 4 if t < 1800 else 5

    classes = [[hazard(i, j) for i in range(ncol)] for j in range(nrow)]
    dx, dy = math.sqrt(3) * R, 1.5 * R
    hexes = []  # (center, polygon, class shares, pixel centers inside)
    for row in range(-1, int(gh / S / dy) + 2):
        for col in range(-1, int(gw / S / dx) + 2):
            cx, cy = col * dx + (dx / 2 if row % 2 else 0), row * dy
            h = hexagon(cx, cy, R)
            shares = {}
            for j in range(nrow):
                for i in range(ncol):
                    c = clip(h, i * PIX, j * PIX, (i + 1) * PIX, (j + 1) * PIX)
                    a = area(c) if len(c) >= 3 else 0.0
                    if a > 1e-6:
                        shares[classes[j][i]] = shares.get(classes[j][i], 0.0) + a
            total = sum(shares.values())
            centres = sum(
                inside(h, (i + 0.5) * PIX, (j + 0.5) * PIX)
                for j in range(nrow)
                for i in range(ncol)
            )
            hexes.append(((cx, cy), h, {k: v / total for k, v in shares.items()}, centres))
    visible = [
        e for e in hexes if 0 <= e[0][0] <= gw / S and 0 <= e[0][1] <= gh / S
    ]
    empty = [e for e in visible if e[3] == 0]

    def by_centres(h):
        """The high-hazard share of a hexagon counting whole pixels by their centers."""
        hits = [
            classes[j][i] in (4, 5)
            for j in range(nrow)
            for i in range(ncol)
            if inside(h, (i + 0.5) * PIX, (j + 0.5) * PIX)
        ]
        return sum(hits) / len(hits) if hits else None

    def high(shares):
        return shares.get(4, 0.0) + shares.get(5, 0.0)

    def hex_at(x, y):
        return min(hexes, key=lambda e: (e[0][0] - x) ** 2 + (e[0][1] - y) ** 2)

    def context(x, y, acc):
        """What `CellLookup.enrich` gives: each cell's shares weighted by the ping's fraction in it."""
        if acc is None:
            mixed = dict(hex_at(x, y)[2])
        else:
            mixed, n, k = {}, 40, 0
            for a in range(n):
                for b in range(n):
                    u, v = (a + 0.5) / n * 2 - 1, (b + 0.5) / n * 2 - 1
                    if u * u + v * v <= 1:
                        k += 1
                        for c, f in hex_at(x + u * acc, y + v * acc)[2].items():
                            mixed[c] = mixed.get(c, 0.0) + f
            mixed = {c: f / k for c, f in mixed.items()}
        majority = max(sorted(mixed), key=lambda c: mixed[c])
        return high(mixed), majority

    def M(ox, oy, q):
        return ox + q[0] * S, oy + q[1] * S

    def panel(x0, k):
        ox, oy = x0 + (cw - gw) / 2, top + 100
        svg.add(
            f'<clipPath id="wf{k}"><rect x="{ox}" y="{oy}" width="{gw}" height="{gh}" rx="6"/></clipPath>'
        )
        svg.add(f'<rect x="{ox}" y="{oy}" width="{gw}" height="{gh}" rx="6" fill="{BG}"/>')
        svg.add(f'<g clip-path="url(#wf{k})">')
        return ox, oy

    def draw_hazard(ox, oy, opacity):
        for j in range(nrow):
            for i in range(ncol):
                svg.add(
                    f'<rect x="{ox + i * PIX * S:.1f}" y="{oy + j * PIX * S:.1f}" width="{PIX * S:.1f}" '
                    f'height="{PIX * S:.1f}" fill="{colors[classes[j][i]]}" fill-opacity="{opacity}"/>'
                )
        pixel_grid(svg, ox, oy, ncol, nrow, PIX * S, stroke=GRID, width=0.6, checker=False)

    # ---- (a) offline: hazard classes into hexagons
    x0 = 20
    svg.card(x0, top, cw, ch, "OFFLINE · ONCE", CYAN, "Hazard into hexagons",
             "kind='categorical', transfer='overlay'")
    ox, oy = panel(x0, 0)
    draw_hazard(ox, oy, 0.55)
    for e in visible:
        if e[3] > 0:
            svg.add(
                f'<polygon class="cell" points="{pts([M(ox, oy, q) for q in e[1]])}" fill="none" '
                f'stroke="{TEXT}" style="stroke-width: 1.6px"/>'
            )
    off = [
        e for e in visible
        if e[3] > 0 and abs(by_centres(e[1]) - (e[2].get(4, 0.0) + e[2].get(5, 0.0))) > 0.25
    ]
    for e in empty + off:
        svg.add(
            f'<polygon class="cell" points="{pts([M(ox, oy, q) for q in e[1]])}" fill="none" '
            f'stroke="{CYAN}" style="stroke-width: 2.2px"/>'
        )
    svg.add("</g>")
    svg.lines(
        x0 + 16,
        top + 340,
        [
            "270 m hazard pixels under resolution-9 hexagons",
            "of 0.105 km² (about 1.4 pixels each), to scale.",
            f'<tspan fill="{CYAN}">━</tspan> {len(empty) + len(off)} of {len(visible)} hexagons where whole pixels',
            f"   counted by center miss: {len(empty)} get no pixel,",
            f"   {len(off)} a high-hazard share off by over 0.25.",
            "Overlay gives each hexagon every class's exact",
            "area share; high_hazard (high + very high) is",
            "added to the lookup. Population uses overlay",
            "with mass_preserve, so people add up exactly.",
        ],
        12,
        17,
    )

    # ---- (b) live: pings tagged by the hexagons they may be in
    x0 = 20 + cw + 20
    svg.card(x0, top, cw, ch, "LIVE · PER BATCH", AMBER, "Pings in context",
             "CellLookup.enrich in a vectorized UDF")
    ox, oy = panel(x0, 1)
    draw_hazard(ox, oy, 0.12)
    for e in hexes:
        svg.add(
            f'<polygon points="{pts([M(ox, oy, q) for q in e[1]])}" fill="{ROSE}" '
            f'fill-opacity="{0.08 + 0.62 * high(e[2]):.2f}" stroke="{GRID}" stroke-width="1"/>'
        )
    # A: an exact fix in a hexagon split by the front; B: a fix 30 m wide deep in high
    # hazard; C: a 400 m cell-tower fix centered on the front.
    a_hex = min(
        (e for e in visible if 0.35 < high(e[2]) < 0.65 and 40 < e[0][1] * S < gh - 60),
        key=lambda e: abs(high(e[2]) - 0.5),
    )
    b_hex = max(
        (e for e in visible if 50 < e[0][1] * S < gh - 50 and e[0][0] * S < gw - 40),
        key=lambda e: (high(e[2]), e[0][0]),
    )
    yc = 0.62 * gh / S
    xc = 1250 - 160 * math.sin(yc / 420) + 40  # just east of where high hazard starts
    pings = [
        ("A", a_hex[0][0], a_hex[0][1] - 0.3 * R, None),
        ("B", b_hex[0][0], b_hex[0][1] + 0.2 * R, 30.0),
        ("C", xc, yc, 400.0),
    ]
    rows = []
    for name, x, y, acc in pings:
        share, majority = context(x, y, acc)
        rows.append((name, acc, share, majority))
        px, py = M(ox, oy, (x, y))
        if acc:
            svg.add(
                f'<circle cx="{px:.1f}" cy="{py:.1f}" r="{acc * S:.1f}" fill="{CYAN}" fill-opacity="0.12" '
                f'stroke="{CYAN}" stroke-width="1.8" stroke-dasharray="4,3"/>'
            )
        dot(svg, px, py, 4, CYAN, BG)
        tag(svg, px + 12, py - 6, name, 11, TEXT, 700, "start")
    svg.add("</g>")
    svg.lines(
        x0 + 16,
        top + 340,
        [
            f'<tspan fill="{ROSE}">⬢</tspan> shade: the hexagon\'s high_hazard share',
            f'<tspan fill="{CYAN}">◌</tspan> the ping\'s accuracy radius, if any',
            "A ping takes each statistic of every hexagon its",
            "radius covers, weighted by its fraction in each:",
            "high_hazard is its share in high-hazard ground,",
            "hazard_class the majority of the mixed classes.",
            "The lookup loads once per worker, in open().",
        ],
        12,
        17,
    )

    # ---- (c) live: the alert and exposure queries
    x0 = 20 + 2 * (cw + 20)
    svg.card(x0, top, cw, ch, "LIVE · FLINK SQL", ROSE, "Alerts and exposure",
             "plain SQL over the enriched pings")
    ox, oy = x0 + (cw - gw) / 2, top + 100
    svg.add(f'<rect x="{ox}" y="{oy}" width="{gw}" height="{gh}" rx="6" fill="{BG}"/>')
    heads = [("ping", 14), ("acc", 60), ("high_hazard", 104), ("class", 196), ("alert", 248)]
    for label, dxh in heads:
        svg.text(ox + dxh, oy + 26, label, 11, MUTED, 700, mono=True)
    svg.add(
        f'<line x1="{ox + 10}" y1="{oy + 36}" x2="{ox + gw - 10}" y2="{oy + 36}" stroke="{EDGE}"/>'
    )
    for n, (name, acc, share, majority) in enumerate(rows):
        y = oy + 62 + n * 30
        alert = share >= 0.5
        svg.text(ox + 14, y, name, 12.5, TEXT, 700, mono=True)
        svg.text(ox + 60, y, "–" if acc is None else f"{acc:.0f} m", 12, TEXT, 500, mono=True)
        svg.text(ox + 104, y, f"{share:.2f}", 12, ROSE if alert else TEXT, 700, mono=True)
        svg.text(ox + 196, y, str(majority), 12, colors[majority], 700, mono=True)
        svg.text(ox + 248, y, "yes" if alert else "no", 12, ROSE if alert else MUTED, 700, mono=True)
    expected = sum(r[2] for r in rows)  # every ping here is wholly on the map: coverage 1
    svg.add(
        f'<line x1="{ox + 10}" y1="{oy + 142}" x2="{ox + gw - 10}" y2="{oy + 142}" stroke="{EDGE}"/>'
    )
    svg.text(ox + 14, oy + 166, "SUM(high_hazard * coverage)", 11, MUTED, 700, mono=True)
    svg.text(ox + 248, oy + 166, f"{expected:.2f}", 12, TEXT, 700, mono=True)
    svg.text(ox + 14, oy + 192, "expected pings in mapped high hazard", 11.5, MUTED, 500)
    svg.lines(
        x0 + 16,
        top + 340,
        [
            "alerts_sql: high_hazard >= 0.5 and coverage",
            ">= 0.9 (on the hazard map), stateless.",
            "exposure_sql: per minute and hazard_class,",
            "COUNT(DISTINCT device) and the sum above:",
            "a vague ping counts by its share, not as 0 or 1.",
            "",
            "classes: "
            + "  ".join(f'<tspan fill="{colors[c]}">■</tspan> {c} {names[c]}' for c in (2, 3, 4)),
            "        "
            + "  ".join(f'<tspan fill="{colors[c]}">■</tspan> {c} {names[c]}' for c in (5, 6)),
        ],
        12,
        17,
    )
    print("wildfire figure:", len(empty), len(off), "of", len(visible), rows)
    svg.save("example_stream_wildfire.svg")


if __name__ == "__main__":
    overview()
    subpixel_vs_subcell()
    kernels()
    subcell_benefit()
    overlay_modes()
    poles_antimeridian()
    auto_resolution()
    edge_tracing()
    polygon_fill_modes()
    bbox_pruning()
    example_s2_snowpack()
    example_healpix_temperature()
    mode_speed_chart()
    accuracy_chart()
    example_h3_flood()
    example_a5_wetland()
    readme_example()
    example_stream_wildfire()
