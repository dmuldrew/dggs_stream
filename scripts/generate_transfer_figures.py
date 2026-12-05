#!/usr/bin/env python3
"""Generate the transfer-mode and sampling illustrations under ``assets/``.

The figures are drawn from real geometry rather than by hand: overlap fractions come from
clipping each cell polygon against the pixel squares, interpolated values and stencil
weights use the same Catmull-Rom and normalised Lanczos (a = 3) kernels as
``crates/dggs-stream-core/src/transfer/interp.rs``, and the numbers printed in the figures
are computed here. Run from the repository root::

    python3 scripts/generate_transfer_figures.py

It writes ``assets/transfer_modes_overview.svg``, ``assets/subpixel_vs_subcell.svg``,
``assets/interpolation_kernels.svg``, ``assets/subcell_sampling_benefit.svg`` and
``assets/overlay_modes.svg``.
"""

from __future__ import annotations

import math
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
    """``(first index, weights)`` for a point ``x`` in pixel-centre units (centres at integers)."""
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


class Svg:
    def __init__(self, w: int, h: int, title: str):
        self.w, self.h = w, h
        self.parts = [
            f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="100%" '
            f'role="img" aria-label="{esc(title)}" style="background-color: {BG}; font-family: {FONT};">',
            f"<title>{esc(title)}</title>",
            f'<rect width="{w}" height="{h}" fill="{BG}"/>',
            "<defs>",
            f'<linearGradient id="cardGrad" x1="0%" y1="0%" x2="100%" y2="100%">'
            f'<stop offset="0%" stop-color="{CARD}"/><stop offset="100%" stop-color="{BG}"/>'
            "</linearGradient>",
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
        self.add("</svg>")
        (ASSETS / name).write_text("\n".join(self.parts) + "\n", encoding="utf-8")
        print(f"wrote assets/{name}")


def code(s, color=CYAN):
    return f'<tspan font-family="{MONO}" fill="{color}">{s}</tspan>'


def dot(svg, x, y, r=3.5, fill=TEXT, stroke=None):
    st = f' stroke="{stroke}" stroke-width="1.5"' if stroke else ""
    svg.add(f'<circle cx="{x:.2f}" cy="{y:.2f}" r="{r}" fill="{fill}"{st}/>')


def pixel_grid(svg, ox, oy, n_cols, n_rows, p, stroke=GRID, dash=None, width=1):
    d = f' stroke-dasharray="{dash}"' if dash else ""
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
            f'<polygon points="{pts([(ox + x, oy + y) for x, y in cell])}" fill="none" '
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
        "each pixel goes to the cell holding its centre",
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
        svg.text(
            ox + (k[0] + 0.5) * p,
            oy + (k[1] + 0.5) * p - 6,
            f"{fracs[k] * 100:.0f}%",
            10,
            color,
            700,
            "middle",
        )
    svg.lines(
        x0 + 16,
        oy + n * p + 30,
        [
            f'<tspan fill="{CYAN}">■</tspan> centre inside: counted whole',
            f'<tspan fill="{AMBER}">□</tspan> {fracs[lost] * 100:.0f}% inside, centre outside: counted 0',
            f'<tspan fill="{ROSE}">□</tspan> {fracs[gained] * 100:.0f}% inside, centre inside: counted 100%',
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
        "each cell reads the field at its centre",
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
        f'<polygon points="{pts(hexagon(ox + pcx, oy + pcy, r))}" fill="none" stroke="{AMBER}" stroke-width="2.2"/>'
    )
    dot(svg, ox + pcx, oy + pcy, 2.6, AMBER)
    svg.lines(
        x0 + 16,
        oy + 3 * P + 30,
        [
            f"Cells are about {1 / (2.598 * r * r / (P * P)):.0f}× smaller than a pixel here.",
            f'<tspan fill="{AMBER}">◇</tspan> one cell: the 4 nearest pixel centres,',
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
            svg.text(
                ox + (i + 0.5) * p,
                oy + (j + 0.5) * p + 4,
                f"{f * 100:.0f}",
                10,
                color,
                600,
                "middle",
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
            f'<polyline points="{pts(sp(border))}" fill="none" stroke="{TEXT}" stroke-width="2.4" stroke-linejoin="round"/>'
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
    # A cell well under a pixel in size, between the four pixel centres.
    hcx, hcy, hr = P * 0.95, P * 1.08, 44
    cell = hexagon(hcx, hcy, hr)
    svg.add(
        f'<polygon points="{pts([(ox + x, oy + y) for x, y in cell])}" fill="{BG}" fill-opacity="0.35" '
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
        # Label each sample outward from the cell's centre, on a dark tab.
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
            "One cell, smaller than the pixels (values shown at their centres).",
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
            "its neighbours.",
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
    sx, sy = 2.8, 2.1  # sample point, in pixel-centre units (centres at integers)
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
    svg = Svg(W, H, "How sub-cell sampling improves interpolated cells")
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
        ("centre", centre, AMBER),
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
        (f"{code('bicubic', AMBER)}, centre only", centre, AMBER),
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
            f'<polygon points="{pts([(ox + x * s, oy + y * s) for x, y in cell])}" fill="none" stroke="{TEXT}" stroke-width="2"/>'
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
            "Centre-only interpolation labels the whole cell with one class.",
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
    )
    svg.add(
        '<defs><pattern id="nodata" patternUnits="userSpaceOnUse" width="7" height="7" '
        f'patternTransform="rotate(45)"><line x1="0" y1="0" x2="0" y2="7" stroke="{MUTED}" '
        'stroke-width="1.6" stroke-opacity="0.7"/></pattern></defs>'
    )
    cw, ch = 320, 365
    p, ncol, nrow = 42, 6, 3
    # Two neighbouring cells, A and B. Their shared edge runs through pixel (2, 1) so that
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
                f'<polygon points="{pts([(ox + x, oy + y) for x, y in cell])}" fill="none" '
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
    for i, j in keys:
        if (i, j) != focus:
            svg.text(ox + i * p + 4, oy + j * p + 12, str(pop[j][i]), 9, MUTED, 600)
    cells(ox, oy)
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
            f'<polygon points="{pts([(ox + x, oy + y) for x, y in cell])}" fill="none" stroke="{color}" '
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
            f'<polygon points="{pts([(ox + x, oy + y) for x, y in cell])}" fill="none" stroke="{color}" '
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


if __name__ == "__main__":
    overview()
    subpixel_vs_subcell()
    kernels()
    subcell_benefit()
    overlay_modes()
