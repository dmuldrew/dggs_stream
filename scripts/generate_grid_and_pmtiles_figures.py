#!/usr/bin/env python3
"""Generate grid-nesting, PMTiles v3 architecture, and pipeline-mechanics SVGs under ``assets/``.

Uses the same dark-slate palette, typography, and XML-validated SVG conventions as
``scripts/generate_transfer_figures.py`` and ``scripts/generate_architecture_figures.py``.
Run from the repository root::

    python3 scripts/generate_grid_and_pmtiles_figures.py

Writes:
  - ``assets/grid_nesting_neighbors.svg`` (docs/grids.md)
  - ``assets/pmtiles_architecture.svg`` (docs/pmtiles.md)
  - ``assets/run_accumulation_and_prefetch.svg`` (docs/engineering.md)
  - ``assets/h3_compaction.svg`` (docs/sql-api-reference.md)
  - ``assets/global-grid-comparison-dark.svg`` (README.md dark-mode hero)
"""

from __future__ import annotations

import math
import xml.etree.ElementTree as ET
from pathlib import Path

ASSETS = Path(__file__).resolve().parent.parent / "assets"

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


# --------------------------------------------------------------------------- geometry


def hexagon(cx: float, cy: float, r: float, rot_deg: float = 0.0) -> list[tuple[float, float]]:
    """Pointy-top hexagon with circumradius ``r``, optionally rotated by ``rot_deg``."""
    return [
        (
            cx + r * math.cos(math.radians(90.0 + rot_deg + 60.0 * k)),
            cy + r * math.sin(math.radians(90.0 + rot_deg + 60.0 * k)),
        )
        for k in range(6)
    ]


def cairo_tiling(
    cx: float, cy: float, scale: float, i_range: range, j_range: range
) -> list[tuple[tuple[str, int, int], list[tuple[float, float]]]]:
    """Generate an exact, gap-free, equal-area Cairo pentagonal tiling around ``(cx, cy)``.

    Each unit square holds area 1.0 split into congruent convex pentagons of area 0.5,
    every pentagon sharing an exact edge with five neighbours.
    """
    s = (math.sqrt(3.0) - 1.0) / 2.0  # ~0.366025 -> equilateral-angle symmetric Cairo pentagon
    raw: list[tuple[tuple[str, int, int], list[tuple[float, float]]]] = []
    for i in i_range:
        for j in j_range:
            if (i + j) % 2 == 0:
                raw.append(
                    (("N", i, j), [(i - s, j), (i + s, j), (i + 0.5, j + 0.5), (i, j + 1 - s), (i - 0.5, j + 0.5)])
                )
                raw.append(
                    (("S", i, j), [(i + s, j), (i - s, j), (i - 0.5, j - 0.5), (i, j - 1 + s), (i + 0.5, j - 0.5)])
                )
            else:
                raw.append(
                    (("E", i, j), [(i, j - s), (i, j + s), (i + 0.5, j + 0.5), (i + 1 - s, j), (i + 0.5, j - 0.5)])
                )
                raw.append(
                    (("W", i, j), [(i, j + s), (i, j - s), (i - 0.5, j - 0.5), (i - 1 + s, j), (i - 0.5, j + 0.5)])
                )
    return [
        (key, [(cx + x * scale, cy - y * scale) for x, y in poly])
        for key, poly in raw
    ]


def cairo_pentagon(cx: float, cy: float, scale: float) -> list[tuple[float, float]]:
    """Single canonical north-facing Cairo pentagon centred at ``(cx, cy)``."""
    s = (math.sqrt(3.0) - 1.0) / 2.0
    raw = [(-s, 0.0), (s, 0.0), (0.5, 0.5), (0.0, 1.0 - s), (-0.5, 0.5)]
    pcx, pcy = poly_centroid(raw)
    return [(cx + (x - pcx) * scale, cy - (y - pcy) * scale) for x, y in raw]


def poly_centroid(poly: list[tuple[float, float]]) -> tuple[float, float]:
    n = len(poly)
    return sum(p[0] for p in poly) / n, sum(p[1] for p in poly) / n


def diamond(cx: float, cy: float, rx: float, ry: float) -> list[tuple[float, float]]:
    return [(cx, cy - ry), (cx + rx, cy), (cx, cy + ry), (cx - rx, cy)]


def pts(poly: list[tuple[float, float]]) -> str:
    return " ".join(f"{x:.2f},{y:.2f}" for x, y in poly)


def esc(s: str) -> str:
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def code(s: str, color: str = CYAN) -> str:
    return f'<tspan font-family="{MONO}" fill="{color}">{esc(s)}</tspan>'


# ------------------------------------------------------------------------------- SVG


class Svg:
    def __init__(self, w: int, h: int, title: str):
        self.w, self.h = w, h
        self.parts = [
            f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="100%" '
            f'role="img" aria-label="{esc(title)}" style="background-color: {BG}; font-family: {FONT};">',
            f"<title>{esc(title)}</title>",
            "<style>.cell { stroke-width: 2.2px; stroke-linejoin: round; filter: url(#cellHalo); }</style>",
            f'<rect width="{w}" height="{h}" fill="{BG}"/>',
            "<defs>",
            f'<linearGradient id="cardGrad" x1="0%" y1="0%" x2="100%" y2="100%">'
            f'<stop offset="0%" stop-color="{CARD}"/><stop offset="100%" stop-color="{BG}"/>'
            "</linearGradient>",
            '<filter id="cellHalo" x="-20%" y="-20%" width="140%" height="140%">'
            '<feMorphology in="SourceAlpha" operator="dilate" radius="1.3" result="wide"/>'
            f'<feFlood flood-color="{BG}" flood-opacity="0.85"/>'
            '<feComposite in2="wide" operator="in" result="halo"/>'
            '<feMerge><feMergeNode in="halo"/><feMergeNode in="SourceGraphic"/></feMerge>'
            "</filter>",
            '<marker id="arrowCyan" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">'
            f'<path d="M 0 1 L 10 5 L 0 9 z" fill="{CYAN}"/></marker>',
            '<marker id="arrowAmber" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">'
            f'<path d="M 0 1 L 10 5 L 0 9 z" fill="{AMBER}"/></marker>',
            '<marker id="arrowEmerald" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">'
            f'<path d="M 0 1 L 10 5 L 0 9 z" fill="{EMERALD}"/></marker>',
            '<marker id="arrowRose" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">'
            f'<path d="M 0 1 L 10 5 L 0 9 z" fill="{ROSE}"/></marker>',
            '<marker id="arrowViolet" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">'
            f'<path d="M 0 1 L 10 5 L 0 9 z" fill="{VIOLET}"/></marker>',
            '<pattern id="hatchMuted" width="8" height="8" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">'
            f'<line x1="0" y1="0" x2="0" y2="8" stroke="{MUTED}" stroke-width="1.4" stroke-opacity="0.30"/>'
            "</pattern>",
            "</defs>",
        ]

    def add(self, s: str) -> None:
        self.parts.append(s)

    def clip_rect(self, clip_id: str, x: float, y: float, w: float, h: float, rx: float = 0) -> None:
        r_attr = f' rx="{rx}"' if rx else ""
        self.add(
            f'<defs><clipPath id="{clip_id}"><rect x="{x:.1f}" y="{y:.1f}" '
            f'width="{w:.1f}" height="{h:.1f}"{r_attr}/></clipPath></defs>'
        )

    def text(
        self,
        x: float,
        y: float,
        s: str,
        size: float = 12,
        fill: str = TEXT,
        weight: int = 400,
        anchor: str = "start",
        mono: bool = False,
    ) -> None:
        fam = f' font-family="{MONO}"' if mono else ""
        self.add(
            f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size}" font-weight="{weight}" fill="{fill}" '
            f'text-anchor="{anchor}"{fam}>{s}</text>'
        )

    def tag(
        self,
        x: float,
        y: float,
        s: str,
        size: float = 10,
        fill: str = TEXT,
        weight: int = 700,
        anchor: str = "middle",
        mono: bool = False,
        border: str | None = None,
    ) -> None:
        char_w = 0.65 if mono else 0.57
        w = char_w * size * len(s) + 11
        h = size + 6.5
        left = {"middle": x - w / 2, "end": x - w + 5}.get(anchor, x - 5)
        st = f' stroke="{border}" stroke-width="1"' if border else f' stroke="{EDGE}" stroke-width="0.8"'
        self.add(
            f'<rect x="{left:.1f}" y="{y - size - 1.2:.1f}" width="{w:.1f}" height="{h:.1f}" rx="4" '
            f'fill="{BG}" fill-opacity="0.92"{st}/>'
        )
        self.text(x, y, esc(s), size, fill, weight, anchor, mono=mono)

    def card(
        self,
        x: float,
        y: float,
        w: float,
        h: float,
        badge: str,
        badge_color: str,
        title: str,
        subtitle: str,
    ) -> None:
        self.add(
            f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="14" fill="url(#cardGrad)" '
            f'stroke="{EDGE}" stroke-width="1.5"/>'
        )
        bw = 6.8 * len(badge) + 16
        self.add(
            f'<rect x="{x + 14}" y="{y + 14}" width="{bw:.0f}" height="21" rx="6" fill="{badge_color}" '
            f'fill-opacity="0.18" stroke="{badge_color}" stroke-width="1"/>'
        )
        self.text(x + 14 + bw / 2, y + 28.5, esc(badge), 10, badge_color, 700, "middle")
        self.text(x + 14, y + 56, title, 15.5, TEXT, 700)
        self.text(x + 14, y + 74, subtitle, 11.5, MUTED, 500)

    def save(self, name: str) -> None:
        self.add("</svg>")
        content = "\n".join(self.parts) + "\n"
        ET.fromstring(content)
        (ASSETS / name).write_text(content, encoding="utf-8")
        print(f"wrote assets/{name}")


# ------------------------------------------- figure 1: 4-grid nesting & neighbors


def grid_nesting_neighbors() -> None:
    """4-panel comparison of parent->child nesting and edge/corner neighbours for H3, A5, S2, HEALPix."""
    W, H = 1040, 580
    svg = Svg(
        W,
        H,
        "Local parent-child nesting and edge versus corner neighbours across H3, A5, S2 and HEALPix",
    )

    top, cw, ch, gap = 18, 235, 506, 20
    cards = [
        ("H3", "APERTURE 7 · HEXAGON", CYAN, "H3 · Hexagons", "6 equidistant neighbours"),
        ("A5", "APERTURE 4 · PENTAGON", EMERALD, "A5 · Pentagons", "equal area · 5 edge nbrs"),
        ("S2", "APERTURE 4 · CUBE QUAD", VIOLET, "S2 · Cube quads", "Hilbert-ordered exact tree"),
        ("HEALPix", "APERTURE 4 · DIAMOND", AMBER, "HEALPix · Diamonds", "iso-latitude rings + exact"),
    ]

    for idx, (grid_name, badge, col, title, sub) in enumerate(cards):
        x0 = 20 + idx * (cw + gap)
        svg.card(x0, top, cw, ch, badge, col, title, sub)

        # ---- Upper sub-box: Parent -> Children nesting
        bx, by, bw, bh = x0 + 14, top + 90, cw - 28, 166
        svg.add(
            f'<rect x="{bx}" y="{by}" width="{bw}" height="{bh}" rx="8" fill="{BG}" stroke="{EDGE}" stroke-width="1"/>'
        )
        svg.text(bx + 10, by + 17, "NESTING", 9.5, MUTED, 700, mono=True)
        cx, cy = bx + bw / 2.0, by + bh / 2.0 + 10.0

        if grid_name == "H3":
            # Exact H3 Aperture-7 geometry: r_child = r_parent / sqrt(7), rotated by arcsin(sqrt(3/28))
            rp = 52.0
            rc = rp / math.sqrt(7.0)
            rot = math.degrees(math.asin(math.sqrt(3.0 / 28.0)))  # 19.1066 deg
            # 1 center child + 6 outer children at distance sqrt(3)*rc around center, rotated by rot
            child_centers = [(cx, cy)]
            d_ring = math.sqrt(3.0) * rc
            for k in range(6):
                a = math.radians(rot + 60.0 * k)
                child_centers.append((cx + d_ring * math.cos(a), cy + d_ring * math.sin(a)))
            for ccx, ccy in child_centers:
                svg.add(
                    f'<polygon points="{pts(hexagon(ccx, ccy, rc, rot))}" '
                    f'fill="{CYAN}" fill-opacity="0.22" stroke="{CYAN}" stroke-width="1.3" stroke-linejoin="round"/>'
                )
            # Parent outline on top showing child protrusion
            svg.add(
                f'<polygon class="cell" points="{pts(hexagon(cx, cy, rp, 0.0))}" '
                f'fill="none" stroke="{TEXT}" stroke-width="2.2" stroke-dasharray="5 3"/>'
            )
            svg.tag(bx + bw - 10, by + 16, "7 children · approx", 9, AMBER, 700, "end", border=AMBER)

        elif grid_name == "A5":
            # Exact equal-area schematic: 1 parent Cairo pentagon (linear scale 2*s_c, area 4x)
            # overlaid on 4 adjacent unit-scale Cairo children (area 1x each, total area exact 4x)
            # cleanly showing equal-area children overlapping the parent boundary.
            s_c = 54.0
            child_keys = {("N", 0, 0), ("S", 0, 0), ("E", -1, 0), ("W", 1, 0)}
            # Find shared centroid of these 4 children around (0, 0)
            children_raw = [
                poly for k, poly in cairo_tiling(cx, cy, s_c, range(-1, 2), range(-1, 2))
                if k in child_keys
            ]
            for cpoly in children_raw:
                svg.add(
                    f'<polygon points="{pts(cpoly)}" fill="{EMERALD}" fill-opacity="0.22" '
                    f'stroke="{EMERALD}" stroke-width="1.35" stroke-linejoin="round"/>'
                )
            parent = cairo_pentagon(cx, cy, s_c * 2.0)
            svg.add(
                f'<polygon class="cell" points="{pts(parent)}" fill="none" '
                f'stroke="{TEXT}" stroke-width="2.2" stroke-dasharray="5 3"/>'
            )
            svg.tag(bx + bw - 10, by + 16, "4 children · approx", 9, AMBER, 700, "end", border=AMBER)

        elif grid_name == "S2":
            # Exact 2x2 quad subdivision + Hilbert U-curve connecting child centres 0->1->2->3
            sq = 94.0
            sx0, sy0 = cx - sq / 2.0, cy - sq / 2.0
            half = sq / 2.0
            quads = [
                (sx0, sy0 + half, "0"),
                (sx0, sy0, "1"),
                (sx0 + half, sy0, "2"),
                (sx0 + half, sy0 + half, "3"),
            ]
            hilbert_pts = []
            for qx, qy, qlbl in quads:
                svg.add(
                    f'<rect x="{qx:.1f}" y="{qy:.1f}" width="{half:.1f}" height="{half:.1f}" '
                    f'fill="{VIOLET}" fill-opacity="0.22" stroke="{VIOLET}" stroke-width="1.4"/>'
                )
                qcx, qcy = qx + half / 2.0, qy + half / 2.0
                hilbert_pts.append((qcx, qcy))
                svg.text(qx + 7, qy + 14, qlbl, 9.5, MUTED, 700, mono=True)
            d_hilb = "M " + " L ".join(f"{hx:.1f},{hy:.1f}" for hx, hy in hilbert_pts)
            svg.add(
                f'<path d="{d_hilb}" fill="none" stroke="{CYAN}" stroke-width="1.9" '
                f'stroke-dasharray="4 3" marker-end="url(#arrowCyan)"/>'
            )
            svg.add(
                f'<rect class="cell" x="{sx0:.1f}" y="{sy0:.1f}" width="{sq:.1f}" height="{sq:.1f}" '
                f'fill="none" stroke="{TEXT}" stroke-width="2.2"/>'
            )
            svg.tag(bx + bw - 10, by + 16, "4 children · exact", 9, EMERALD, 700, "end", border=EMERALD)

        else:
            # HEALPix: exact 4-child diamond subdivision with iso-latitude dashed band line
            rx, ry = 56.0, 50.0
            sub_offsets = [
                (0.0, ry / 2.0, "0"),
                (rx / 2.0, 0.0, "1"),
                (-rx / 2.0, 0.0, "2"),
                (0.0, -ry / 2.0, "3"),
            ]
            for ox, oy, dlbl in sub_offsets:
                svg.add(
                    f'<polygon points="{pts(diamond(cx + ox, cy + oy, rx / 2.0, ry / 2.0))}" '
                    f'fill="{AMBER}" fill-opacity="0.22" stroke="{AMBER}" stroke-width="1.4" stroke-linejoin="round"/>'
                )
                svg.text(cx + ox, cy + oy + 4, dlbl, 9.5, TEXT, 700, "middle", mono=True)
            # Iso-latitude ring line across the middle child centres
            svg.add(
                f'<line x1="{bx + 12}" y1="{cy:.1f}" x2="{bx + bw - 12}" y2="{cy:.1f}" '
                f'stroke="{CYAN}" stroke-width="1.1" stroke-dasharray="3 3" stroke-opacity="0.7"/>'
            )
            svg.add(
                f'<polygon class="cell" points="{pts(diamond(cx, cy, rx, ry))}" '
                f'fill="none" stroke="{TEXT}" stroke-width="2.2"/>'
            )
            svg.tag(bx + bw - 10, by + 16, "4 children · exact", 9, EMERALD, 700, "end", border=EMERALD)

        # ---- Lower sub-box: Neighbours (edge vs corner)
        nx, ny, nw, nh = x0 + 14, by + bh + 12, cw - 28, 154
        svg.clip_rect(f"clipNbr{idx}", nx, ny, nw, nh, rx=8)
        svg.add(
            f'<rect x="{nx}" y="{ny}" width="{nw}" height="{nh}" rx="8" fill="{BG}" stroke="{EDGE}" stroke-width="1"/>'
        )
        svg.text(nx + 10, ny + 17, "NEIGHBOURS", 9.5, MUTED, 700, mono=True)
        ncx, ncy = nx + nw / 2.0, ny + nh / 2.0 + 10.0

        svg.add(f'<g clip-path="url(#clipNbr{idx})">')
        if grid_name == "H3":
            rn = 22.0
            d_hex = math.sqrt(3.0) * rn
            for k in range(6):
                a = math.radians(60.0 * k)
                hx, hy = ncx + d_hex * math.cos(a), ncy + d_hex * math.sin(a)
                svg.add(
                    f'<polygon points="{pts(hexagon(hx, hy, rn))}" fill="{CYAN}" fill-opacity="0.22" '
                    f'stroke="{CYAN}" stroke-width="1.4"/>'
                )
                svg.add(
                    f'<line x1="{ncx:.1f}" y1="{ncy:.1f}" x2="{hx:.1f}" y2="{hy:.1f}" '
                    f'stroke="{CYAN}" stroke-width="1.0" stroke-opacity="0.55"/>'
                )
            svg.add(
                f'<polygon class="cell" points="{pts(hexagon(ncx, ncy, rn))}" fill="{CYAN}" '
                f'fill-opacity="0.48" stroke="{TEXT}" stroke-width="2.0"/>'
            )
            svg.tag(nx + nw - 10, ny + 16, "6 edge · all d=1", 9, CYAN, 700, "end")

        elif grid_name == "A5":
            # Exact gap-free Cairo tiling: highlight ("N", 0, 0) + its 5 exact edge-sharing neighbours
            sc = 40.0
            s_val = (math.sqrt(3.0) - 1.0) / 2.0
            t0_raw = [(-s_val, 0.0), (s_val, 0.0), (0.5, 0.5), (0.0, 1.0 - s_val), (-0.5, 0.5)]
            tcx, tcy = poly_centroid(t0_raw)
            ox, oy = ncx - tcx * sc, ncy + tcy * sc
            tiles = cairo_tiling(ox, oy, sc, range(-2, 3), range(-2, 3))
            target_poly = [poly for key, poly in tiles if key == ("N", 0, 0)][0]

            def shared_verts(p1: list[tuple[float, float]], p2: list[tuple[float, float]]) -> int:
                cnt = 0
                for a in p1:
                    for b in p2:
                        if math.hypot(a[0] - b[0], a[1] - b[1]) < 0.8:
                            cnt += 1
                            break
                return cnt

            for key, poly in tiles:
                if key == ("N", 0, 0):
                    continue
                sv = shared_verts(target_poly, poly)
                if sv >= 2:
                    svg.add(
                        f'<polygon points="{pts(poly)}" fill="{EMERALD}" fill-opacity="0.25" '
                        f'stroke="{EMERALD}" stroke-width="1.5" stroke-linejoin="round"/>'
                    )
                else:
                    svg.add(
                        f'<polygon points="{pts(poly)}" fill="none" stroke="{GRID}" '
                        f'stroke-width="0.8" stroke-opacity="0.45"/>'
                    )
            svg.add(
                f'<polygon class="cell" points="{pts(target_poly)}" fill="{EMERALD}" '
                f'fill-opacity="0.52" stroke="{TEXT}" stroke-width="2.0"/>'
            )
            svg.tag(nx + nw - 10, ny + 16, "5 edge-sharing", 9, EMERALD, 700, "end")

        elif grid_name == "S2":
            sq = 32.0
            for di in (-1, 0, 1):
                for dj in (-1, 0, 1):
                    if di == 0 and dj == 0:
                        continue
                    qx = ncx + di * sq - sq / 2.0
                    qy = ncy + dj * sq - sq / 2.0
                    is_edge = abs(di) + abs(dj) == 1
                    if is_edge:
                        svg.add(
                            f'<rect x="{qx:.1f}" y="{qy:.1f}" width="{sq:.1f}" height="{sq:.1f}" '
                            f'fill="{VIOLET}" fill-opacity="0.25" stroke="{VIOLET}" stroke-width="1.4"/>'
                        )
                    else:
                        svg.add(
                            f'<rect x="{qx:.1f}" y="{qy:.1f}" width="{sq:.1f}" height="{sq:.1f}" '
                            f'fill="{MUTED}" fill-opacity="0.10" stroke="{MUTED}" stroke-width="1.1" '
                            f'stroke-dasharray="3 2"/>'
                        )
            svg.add(
                f'<rect class="cell" x="{ncx - sq / 2:.1f}" y="{ncy - sq / 2:.1f}" '
                f'width="{sq:.1f}" height="{sq:.1f}" fill="{VIOLET}" fill-opacity="0.50" stroke="{TEXT}" stroke-width="2.0"/>'
            )
            svg.tag(nx + nw - 10, ny + 16, "4 edge + 4 corner", 9, VIOLET, 700, "end")

        else:
            rx, ry = 23.0, 20.0
            # Edge neighbours at (±rx, ±ry), corner neighbours at (±2rx, 0) and (0, ±2ry)
            for ox, oy in ((-2 * rx, 0), (2 * rx, 0), (0, -2 * ry), (0, 2 * ry)):
                svg.add(
                    f'<polygon points="{pts(diamond(ncx + ox, ncy + oy, rx, ry))}" '
                    f'fill="{MUTED}" fill-opacity="0.10" stroke="{MUTED}" stroke-width="1.1" stroke-dasharray="3 2"/>'
                )
            for ox, oy in ((-rx, -ry), (rx, -ry), (-rx, ry), (rx, ry)):
                svg.add(
                    f'<polygon points="{pts(diamond(ncx + ox, ncy + oy, rx, ry))}" '
                    f'fill="{AMBER}" fill-opacity="0.25" stroke="{AMBER}" stroke-width="1.4"/>'
                )
            svg.add(
                f'<polygon class="cell" points="{pts(diamond(ncx, ncy, rx, ry))}" '
                f'fill="{AMBER}" fill-opacity="0.50" stroke="{TEXT}" stroke-width="2.0"/>'
            )
            svg.tag(nx + nw - 10, ny + 16, "4 edge + 4 corner", 9, AMBER, 700, "end")

        svg.add("</g>")

        # ---- Compact 3-row spec footer inside each card
        fy = ny + nh + 20
        specs = {
            "H3": [
                ("Equal area:", "No (~2× range)", ROSE),
                ("Roll-up:", "Approximate (×7)", AMBER),
                ("Best for:", "Joins &amp; distance", TEXT),
            ],
            "A5": [
                ("Equal area:", "Yes, exact", EMERALD),
                ("Roll-up:", "Approximate (×4)", AMBER),
                ("Best for:", "Unbiased totals", TEXT),
            ],
            "S2": [
                ("Equal area:", "No (~2.1× range)", ROSE),
                ("Roll-up:", "Exact (×4)", EMERALD),
                ("Best for:", "Coverings &amp; roll-ups", TEXT),
            ],
            "HEALPix": [
                ("Equal area:", "Yes, exact", EMERALD),
                ("Roll-up:", "Exact (×4)", EMERALD),
                ("Best for:", "Zonal / global", TEXT),
            ],
        }[grid_name]
        for r_i, (k_txt, v_txt, v_col) in enumerate(specs):
            ry_row = fy + r_i * 18
            svg.text(x0 + 16, ry_row, k_txt, 11, MUTED, 600)
            svg.text(x0 + cw - 16, ry_row, v_txt, 11, v_col, 700, "end")

    # Bottom shared legend
    ly = top + ch + 20
    legend = [
        (TEXT, "Parent outline (dashed = non-exact child boundary)"),
        (CYAN, "Edge-sharing neighbours"),
        (MUTED, "Corner-only neighbours (dashed, d = √2)"),
    ]
    lx = 24
    for col, lbl in legend:
        svg.add(
            f'<rect x="{lx}" y="{ly}" width="13" height="13" rx="3" fill="{col}" '
            f'fill-opacity="0.28" stroke="{col}" stroke-width="1.5"/>'
        )
        svg.text(lx + 19, ly + 11, lbl, 11.5, MUTED, 600)
        lx += 6.7 * len(lbl) + 46

    svg.save("grid_nesting_neighbors.svg")


# ------------------------------------------- figure 2: PMTiles v3 architecture


def pmtiles_architecture() -> None:
    """Two-part figure: H3 vs Mercator zoom bands + PMTiles v3 16 KB root/leaf binary layout."""
    W, H = 1040, 595
    svg = Svg(
        W,
        H,
        "PMTiles v3 resolution-to-zoom bands and 16 KB root plus leaf directory binary layout",
    )

    # ---- Top card: Zoom mapping tracks across Z0..Z16
    x0, y0, cw, ch1 = 20, 18, 1000, 260
    svg.card(
        x0,
        y0,
        cw,
        ch1,
        "MULTI-RESOLUTION ZOOM MAPPING",
        CYAN,
        "Resolution-to-zoom bands: Aperture-7 (H3) vs. Aperture-4 (A5, S2, HEALPix)",
        "H3 shrinks ×7 per step against Mercator's ×4 (log₄ 7 ≈ 1.40 zooms/res); table exports stretch bands to leave no empty zooms",
    )

    # Zoom ruler Z0..Z16 (17 columns)
    lx_lbl = x0 + 178
    rx_end = x0 + cw - 24
    n_z = 17
    zw = (rx_end - lx_lbl) / n_z
    ry_ruler = y0 + 104

    for z in range(n_z):
        zx = lx_lbl + z * zw
        svg.text(zx + zw / 2.0, ry_ruler, f"Z{z}", 10, MUTED, 700, "middle", mono=True)
        svg.add(
            f'<line x1="{zx:.1f}" y1="{ry_ruler + 8}" x2="{zx:.1f}" y2="{y0 + ch1 - 24}" '
            f'stroke="{GRID}" stroke-width="0.7" stroke-opacity="0.4"/>'
        )
    svg.add(
        f'<line x1="{rx_end:.1f}" y1="{ry_ruler + 8}" x2="{rx_end:.1f}" y2="{y0 + ch1 - 24}" '
        f'stroke="{GRID}" stroke-width="0.7" stroke-opacity="0.4"/>'
    )

    def draw_band(row_y: float, z0: int, z1: int, lbl: str, col: str, dashed: bool = False) -> None:
        bx = lx_lbl + z0 * zw + 2
        bw = (z1 - z0 + 1) * zw - 4
        bh = 24
        if dashed:
            svg.add(
                f'<rect x="{bx:.1f}" y="{row_y:.1f}" width="{bw:.1f}" height="{bh}" rx="5" '
                f'fill="url(#hatchMuted)" stroke="{GRID}" stroke-width="1" stroke-dasharray="3 2"/>'
            )
            svg.text(bx + bw / 2.0, row_y + 15.5, lbl, 9.5, MUTED, 600, "middle")
        else:
            svg.add(
                f'<rect x="{bx:.1f}" y="{row_y:.1f}" width="{bw:.1f}" height="{bh}" rx="5" '
                f'fill="{col}" fill-opacity="0.26" stroke="{col}" stroke-width="1.3"/>'
            )
            svg.text(bx + bw / 2.0, row_y + 15.5, lbl, 10, TEXT, 700, "middle", mono=True)

    # Track 1: H3 raster pyramid (exact start zooms from pyramid.rs: 0,2,4,5,7,8,10,11,13,14,16)
    t1_y = ry_ruler + 16
    svg.text(x0 + 18, t1_y + 16, "H3 raster pyramid", 11.5, CYAN, 700)
    h3_bands = [
        (0, 1, "R0"),
        (2, 3, "R1"),
        (4, 4, "R2"),
        (5, 6, "R3"),
        (7, 7, "R4"),
        (8, 9, "R5"),
        (10, 10, "R6"),
        (11, 12, "R7"),
        (13, 13, "R8"),
        (14, 15, "R9"),
        (16, 16, "R10"),
    ]
    for i, (za, zb, lbl) in enumerate(h3_bands):
        draw_band(t1_y, za, zb, lbl, CYAN if i % 2 == 0 else VIOLET)

    # Track 2: Sparse H3 table export (resolutions = [2, 4, 8] from docs/pmtiles.md)
    t2_y = t1_y + 38
    svg.text(x0 + 18, t2_y + 16, "H3 table [2, 4, 8]", 11.5, AMBER, 700)
    draw_band(t2_y, 0, 3, "empty", MUTED, dashed=True)
    draw_band(t2_y, 4, 5, "Res 2 (Z4–5)", AMBER)
    draw_band(t2_y, 6, 12, "Res 4 stretched across Z6–Z12 (no gap)", AMBER)
    draw_band(t2_y, 13, 13, "R8", AMBER)
    draw_band(t2_y, 14, 16, "empty", MUTED, dashed=True)

    # Track 3: Aperture-4 grids (A5, S2, HEALPix): 1:1 Res k = Zk
    t3_y = t2_y + 38
    svg.text(x0 + 18, t3_y + 16, "A5 / S2 / HEALPix", 11.5, EMERALD, 700)
    for z in range(n_z):
        draw_band(t3_y, z, z, f"R{z}", EMERALD)

    svg.text(
        x0 + 18,
        y0 + ch1 - 12,
        "Single-pass streaming writes every requested resolution simultaneously — no parent roll-up distortion on H3.",
        11.2,
        MUTED,
        500,
    )

    # ---- Bottom card: PMTiles v3 binary layout + 3-request HTTP Range lookup
    y1, ch2 = y0 + ch1 + 18, 280
    svg.card(
        x0,
        y1,
        cw,
        ch2,
        "PMTILES V3 ARCHIVE ANATOMY",
        EMERALD,
        "Single-file serverless lookup: 16 KB root → leaf directory → MVT tile",
        "web clients (MapLibre / pmtiles.js) read only the bytes needed for the current viewport via HTTP Range requests",
    )

    # Contiguous archive byte bar (extra vertical margin below subtitle + sleek bottom sub-track for target slices)
    bx, by, bw, bh = x0 + 24, y1 + 114, cw - 48, 48
    svg.add(
        f'<rect x="{bx}" y="{by}" width="{bw}" height="{bh}" rx="6" fill="{BG}" stroke="{EDGE}" stroke-width="1.3"/>'
    )

    sections = [
        (0.00, 0.08, "Header", "127 B", CYAN),
        (0.08, 0.17, "Root Dir", "&lt; 150 B*", CYAN),
        (0.17, 0.29, "JSON Metadata", "grid + stats", VIOLET),
        (0.29, 0.50, "Leaf Directories", "4,096-entry gzip (~4–8 KB)", AMBER),
        (0.50, 1.00, "Hilbert-Ordered Gzip MVT Tile Data (Z0 … Z16)", "millions of tiles", EMERALD),
    ]
    for s0, s1, l1, l2, col in sections:
        sx = bx + s0 * bw
        sw = (s1 - s0) * bw
        svg.add(
            f'<rect x="{sx + 1:.1f}" y="{by + 1}" width="{sw - 2:.1f}" height="{bh - 2}" rx="4" '
            f'fill="{col}" fill-opacity="0.20" stroke="{col}" stroke-width="1.3"/>'
        )
        svg.text(sx + sw / 2.0, by + 17, l1, 10.5, TEXT, 700, "middle")
        svg.text(sx + sw / 2.0, by + 31, l2, 9.5, col, 600, "middle", mono=True)

    # Highlight the 16 KB initial fetch bracket above Header + Root Dir
    x_16k = bx + 0.17 * bw
    svg.add(
        f'<path d="M {bx + 2} {by - 4} L {bx + 2} {by - 10} L {x_16k - 2:.1f} {by - 10} L {x_16k - 2:.1f} {by - 4}" '
        f'fill="none" stroke="{CYAN}" stroke-width="1.5"/>'
    )
    svg.text((bx + x_16k) / 2.0, by - 14, "first 16 KB (bytes 0–16383)", 9.5, CYAN, 700, "middle", mono=True)

    # Highlight one target leaf block and one target tile slice along the clean bottom strip of the bar
    leaf_cx = bx + 0.40 * bw
    tile_cx = bx + 0.76 * bw
    svg.add(
        f'<rect x="{leaf_cx - 20:.1f}" y="{by + bh - 11}" width="40" height="8" rx="2" '
        f'fill="{AMBER}" fill-opacity="0.85"/>'
    )
    svg.add(
        f'<rect x="{tile_cx - 16:.1f}" y="{by + bh - 11}" width="32" height="8" rx="2" '
        f'fill="{EMERALD}" fill-opacity="0.85"/>'
    )

    # Three step boxes underneath showing the 3 HTTP Range requests
    sy = by + bh + 28
    sw_box = 292
    sgap = (bw - 3 * sw_box) / 2.0
    steps = [
        (
            CYAN,
            "1. Init: GET Range 0–16383",
            "Loads header + compressed root directory",
            "plus resolution_stats for color ramps.",
            (bx + 0.125 * bw),
        ),
        (
            AMBER,
            "2. Leaf: GET Range (4–8 KB)",
            "Root pointer (run_length = 0) jumps to",
            "the leaf block holding the viewport tile ID.",
            leaf_cx,
        ),
        (
            EMERALD,
            "3. Tile: GET Range (MVT gzip)",
            "Leaf gives exact (offset, length); MapLibre",
            "renders vector cells directly — zero server.",
            tile_cx,
        ),
    ]
    for i, (col, head, l1, l2, target_x) in enumerate(steps):
        sx = bx + i * (sw_box + sgap)
        box_cx = sx + sw_box / 2.0
        svg.add(
            f'<rect x="{sx:.1f}" y="{sy:.1f}" width="{sw_box}" height="74" rx="8" '
            f'fill="{BG}" stroke="{col}" stroke-width="1.3"/>'
        )
        svg.text(sx + 12, sy + 21, head, 11, col, 700, mono=True)
        svg.text(sx + 12, sy + 41, l1, 11, TEXT, 500)
        svg.text(sx + 12, sy + 58, l2, 11, MUTED, 500)

        # Arrow from box top up to archive segment
        mk = {CYAN: "arrowCyan", AMBER: "arrowAmber", EMERALD: "arrowEmerald"}[col]
        svg.add(
            f'<path d="M {box_cx:.1f} {sy:.1f} C {box_cx:.1f} {sy - 14:.1f}, '
            f'{target_x:.1f} {by + bh + 14:.1f}, {target_x:.1f} {by + bh + 3:.1f}" '
            f'fill="none" stroke="{col}" stroke-width="1.8" marker-end="url(#{mk})"/>'
        )

    svg.save("pmtiles_architecture.svg")


# ------------------------------------ figure 3: run accumulation & bounded prefetch


def run_accumulation_and_prefetch() -> None:
    """Pillar 2 (in-register sequential runs) + Pillar 5 (single-hop OrderedPrefetchQueue)."""
    W, H = 1040, 565
    svg = Svg(
        W,
        H,
        "In-register sequential run accumulation and bounded single-hop prefetch ring buffer",
    )

    # ---- Top card: Pillar 2 - Sequential H3/DGGS Spans & In-Register Run Accumulation
    x0, y0, cw, ch1 = 20, 18, 1000, 232
    svg.card(
        x0,
        y0,
        cw,
        ch1,
        "PILLAR 2 · IN-REGISTER RUN ACCUMULATION",
        CYAN,
        "Contiguous equal-cell pixels accumulate in CPU registers (~98% fewer map updates)",
        "every pixel is indexed exactly; Welford stats stay in registers until the cell id changes, then flush once",
    )

    # 24 pixels along a single scanline row: Cell A (9 px), Cell B (8 px), Cell C (7 px)
    px_x0, px_y0 = x0 + 28, y0 + 100
    n_px = 24
    pw = (cw - 56) / n_px  # 39.33 px
    ph = 28

    runs = [
        (0, 9, "Cell A", CYAN),
        (9, 17, "Cell B", AMBER),
        (17, 24, "Cell C", EMERALD),
    ]
    for start, end, lbl, col in runs:
        for i in range(start, end):
            rx = px_x0 + i * pw
            svg.add(
                f'<rect x="{rx:.1f}" y="{px_y0}" width="{pw:.1f}" height="{ph}" '
                f'fill="{col}" fill-opacity="0.22" stroke="{col}" stroke-width="1.0"/>'
            )
            svg.text(rx + pw / 2.0, px_y0 + 18, str(i), 9.5, MUTED, 600, "middle", mono=True)
        # Bold span bracket above
        xa = px_x0 + start * pw + 2
        xb = px_x0 + end * pw - 2
        svg.add(
            f'<path d="M {xa:.1f} {px_y0 - 4} L {xa:.1f} {px_y0 - 9} L {xb:.1f} {px_y0 - 9} L {xb:.1f} {px_y0 - 4}" '
            f'fill="none" stroke="{col}" stroke-width="1.6"/>'
        )
        svg.text((xa + xb) / 2.0, px_y0 - 13, f"{lbl} · {end - start} contiguous px", 10, col, 700, "middle")

        # Register accumulator box below each run
        reg_y = px_y0 + ph + 16
        reg_w = xb - xa - 8
        reg_x = xa + 4
        svg.add(
            f'<rect x="{reg_x:.1f}" y="{reg_y}" width="{reg_w:.1f}" height="32" rx="6" '
            f'fill="{BG}" stroke="{col}" stroke-width="1.2"/>'
        )
        svg.text(
            reg_x + reg_w / 2.0,
            reg_y + 14,
            f"CPU registers: n={end - start}, mean, M₂, min/max",
            9.8,
            TEXT,
            600,
            "middle",
            mono=True,
        )
        svg.text(
            reg_x + reg_w / 2.0,
            reg_y + 26.5,
            "0 hash lookups during run",
            9.3,
            MUTED,
            500,
            "middle",
        )

        # Single batched flush arrow at the right end of each run into the horizon FxHashMap bar
        fx_bar_y = reg_y + 46
        mk = {CYAN: "arrowCyan", AMBER: "arrowAmber", EMERALD: "arrowEmerald"}[col]
        flush_x = xb - 18
        svg.add(
            f'<line x1="{flush_x:.1f}" y1="{reg_y + 32}" x2="{flush_x:.1f}" y2="{fx_bar_y - 3}" '
            f'stroke="{col}" stroke-width="2" marker-end="url(#{mk})"/>'
        )
        svg.tag(flush_x - 42, reg_y + 42, "1 flush", 9, col, 700, "middle", border=col)

    # Horizon FxHashMap bar at bottom of top card
    hy = px_y0 + ph + 62
    svg.add(
        f'<rect x="{px_x0}" y="{hy}" width="{cw - 56}" height="28" rx="6" fill="{CARD}" '
        f'stroke="{EDGE}" stroke-width="1.3"/>'
    )
    svg.text(
        px_x0 + 14,
        hy + 18,
        f"Active horizon {code('FxHashMap<u64, CellAccumulator>', CYAN)} — receives only 3 batched updates for 24 pixels (real 30 m spans: ~98% fewer updates)",
        11.2,
        MUTED,
        600,
    )

    # ---- Bottom card: Pillar 5 - Bounded Single-Hop Prefetch Ring & Buffer Recycling
    y1, ch2 = y0 + ch1 + 18, 282
    svg.card(
        x0,
        y1,
        cw,
        ch2,
        "PILLAR 5 · BOUNDED PREFETCH & RECYCLING",
        EMERALD,
        "Single-hop OrderedPrefetchQueue&lt;T&gt; &amp; byte-budgeted buffer reuse",
        "decoders deposit straight into an in-order ring (no collector thread); owned buffers stay bounded by C + W + B + P under decode_budget_bytes",
    )

    # Pipeline row y coordinates
    row_y = y1 + 110
    box_h = 84

    # Stage 1: Zero-copy Source (mmap / S3)
    s1x, s1w = x0 + 20, 138
    svg.add(
        f'<rect x="{s1x}" y="{row_y}" width="{s1w}" height="{box_h}" rx="8" fill="{BG}" stroke="{CYAN}" stroke-width="1.3"/>'
    )
    svg.text(s1x + s1w / 2, row_y + 24, "Zero-Copy Source", 11, CYAN, 700, "middle")
    svg.text(s1x + s1w / 2, row_y + 44, "memmap2 (&amp;[u8])", 9.8, TEXT, 500, "middle", mono=True)
    svg.text(s1x + s1w / 2, row_y + 60, "or S3 / HTTP range", 9.8, MUTED, 500, "middle")
    svg.text(s1x + s1w / 2, row_y + 74, "(32 MiB net budget)", 9.2, MUTED, 500, "middle")

    # Stage 2: W parallel decode workers
    s2x, s2w = s1x + s1w + 26, 152
    svg.add(
        f'<rect x="{s2x}" y="{row_y}" width="{s2w}" height="{box_h}" rx="8" fill="{BG}" stroke="{AMBER}" stroke-width="1.3"/>'
    )
    svg.text(s2x + s2w / 2, row_y + 22, "W Decode Workers", 11, AMBER, 700, "middle")
    for wi in range(3):
        wy = row_y + 33 + wi * 15
        svg.add(
            f'<rect x="{s2x + 12}" y="{wy}" width="{s2w - 24}" height="11" rx="3" '
            f'fill="{AMBER}" fill-opacity="0.20" stroke="{AMBER}" stroke-width="0.9"/>'
        )
        svg.text(s2x + s2w / 2, wy + 8.5, f"worker {wi}: decode", 8.8, TEXT, 600, "middle", mono=True)

    # Arrow Stage 1 -> Stage 2
    svg.add(
        f'<line x1="{s1x + s1w}" y1="{row_y + box_h / 2}" x2="{s2x - 3}" y2="{row_y + box_h / 2}" '
        f'stroke="{CYAN}" stroke-width="2" marker-end="url(#arrowCyan)"/>'
    )

    # Stage 3: OrderedPrefetchQueue ring buffer (capacity C = 8 slots)
    s3x, s3w = s2x + s2w + 82, 276
    svg.add(
        f'<rect x="{s3x}" y="{row_y}" width="{s3w}" height="{box_h}" rx="8" fill="{BG}" stroke="{EMERALD}" stroke-width="1.5"/>'
    )
    svg.text(s3x + s3w / 2, row_y + 20, "OrderedPrefetchQueue (cap C)", 11, EMERALD, 700, "middle")
    svg.text(s3x + s3w / 2, row_y + 34, "direct slot deposit: job_id % C", 9.5, MUTED, 600, "middle", mono=True)

    slot_x0 = s3x + 14
    slot_w = (s3w - 28) / 8.0
    slot_states = [
        ("0", EMERALD, "ready"),
        ("1", EMERALD, "ready"),
        ("2", EMERALD, "ready"),
        ("3", EMERALD, "ready"),
        ("4", AMBER, "busy"),
        ("5", AMBER, "busy"),
        ("6", GRID, "free"),
        ("7", GRID, "free"),
    ]
    for si, (slbl, scol, st) in enumerate(slot_states):
        sx = slot_x0 + si * slot_w
        op = "0.30" if st != "free" else "0.08"
        svg.add(
            f'<rect x="{sx + 1.5:.1f}" y="{row_y + 42}" width="{slot_w - 3:.1f}" height="24" rx="4" '
            f'fill="{scol}" fill-opacity="{op}" stroke="{scol}" stroke-width="1.1"/>'
        )
        svg.text(sx + slot_w / 2.0, row_y + 57.5, slbl, 9.5, TEXT if st != "free" else MUTED, 700, "middle", mono=True)
    svg.text(s3x + 14, row_y + 77, "ready (drain in order)", 8.8, EMERALD, 600)
    svg.text(s3x + s3w - 14, row_y + 77, "in-flight / free", 8.8, MUTED, 600, "end")

    # Arrow Stage 2 -> Stage 3 + Backpressure arrow back (in clean 82 px channel)
    mid_23 = (s2x + s2w + s3x) / 2.0
    svg.add(
        f'<line x1="{s2x + s2w}" y1="{row_y + 26}" x2="{s3x - 3}" y2="{row_y + 26}" '
        f'stroke="{AMBER}" stroke-width="2" marker-end="url(#arrowAmber)"/>'
    )
    svg.text(mid_23, row_y + 18, "push()", 9, AMBER, 700, "middle", mono=True)
    svg.add(
        f'<line x1="{s3x}" y1="{row_y + 54}" x2="{s2x + s2w + 3}" y2="{row_y + 54}" '
        f'stroke="{ROSE}" stroke-width="1.6" stroke-dasharray="4 3" marker-end="url(#arrowRose)"/>'
    )
    svg.tag(mid_23, row_y + 73, "not_full wait", 8.8, ROSE, 700, "middle", border=ROSE)

    # Stage 4: Aggregator consumer (batch B)
    s4x, s4w = s3x + s3w + 32, 214
    svg.add(
        f'<rect x="{s4x}" y="{row_y}" width="{s4w}" height="{box_h}" rx="8" fill="{BG}" stroke="{VIOLET}" stroke-width="1.3"/>'
    )
    svg.text(s4x + s4w / 2, row_y + 22, "Consumer (batch B)", 11.5, VIOLET, 700, "middle")
    svg.text(s4x + s4w / 2, row_y + 42, "drain_into() bulk pull", 10, TEXT, 600, "middle", mono=True)
    svg.text(s4x + s4w / 2, row_y + 58, "Rayon kernel windows", 10, MUTED, 500, "middle")
    svg.text(s4x + s4w / 2, row_y + 73, "→ horizon merge &amp; emit", 10, MUTED, 500, "middle")

    svg.add(
        f'<line x1="{s3x + s3w}" y1="{row_y + box_h / 2}" x2="{s4x - 3}" y2="{row_y + box_h / 2}" '
        f'stroke="{EMERALD}" stroke-width="2" marker-end="url(#arrowEmerald)"/>'
    )

    # Bottom recycling loop: Consumer -> DecodeBudget / DecodingBufferPool (P) -> Decode Workers
    pool_y = row_y + box_h + 24
    pool_w = 382
    pool_x = (s2x + s2w / 2.0 + s4x + s4w / 2.0 - pool_w) / 2.0
    svg.add(
        f'<rect x="{pool_x:.1f}" y="{pool_y}" width="{pool_w}" height="42" rx="8" fill="{CARD}" '
        f'stroke="{EMERALD}" stroke-width="1.3" stroke-dasharray="5 3"/>'
    )
    svg.text(
        pool_x + pool_w / 2.0,
        pool_y + 17,
        "DecodeBudget / DecodingBufferPool (idle pool P)",
        10.5,
        EMERALD,
        700,
        "middle",
    )
    svg.text(
        pool_x + pool_w / 2.0,
        pool_y + 33,
        "recycles chunk Vecs under decode_budget_bytes (256 MiB)",
        9.8,
        MUTED,
        500,
        "middle",
    )

    # Recycle arrows (Consumer -> Pool -> Workers)
    c_mid = s4x + s4w / 2.0
    w_mid = s2x + s2w / 2.0
    svg.add(
        f'<path d="M {c_mid:.1f} {row_y + box_h} L {c_mid:.1f} {pool_y + 21} '
        f'L {pool_x + pool_w + 3:.1f} {pool_y + 21}" fill="none" stroke="{EMERALD}" stroke-width="1.8" '
        f'stroke-dasharray="5 3" marker-end="url(#arrowEmerald)"/>'
    )
    svg.add(
        f'<path d="M {pool_x:.1f} {pool_y + 21} L {w_mid:.1f} {pool_y + 21} '
        f'L {w_mid:.1f} {row_y + box_h + 3}" fill="none" stroke="{EMERALD}" stroke-width="1.8" '
        f'stroke-dasharray="5 3" marker-end="url(#arrowEmerald)"/>'
    )
    svg.tag((c_mid + pool_x + pool_w) / 2.0, pool_y + 15, "recycle_batch()", 8.8, EMERALD, 700, "middle", mono=True)
    svg.tag((w_mid + pool_x) / 2.0, pool_y + 15, "reuse buffer", 9, EMERALD, 700, "middle")

    svg.save("run_accumulation_and_prefetch.svg")


def h3_compaction() -> None:
    """Three-panel explanation of H3 hierarchical compaction and compaction_budget_mb."""
    W, H = 1040, 480
    svg = Svg(
        W,
        H,
        "H3 hierarchical compaction: complete 7-to-1 sibling merge, partial groups kept fine, and compaction_budget_mb early flush",
    )

    cw, ch, top, gap = 320, 444, 18, 20
    rp = 56.0
    rc = rp / math.sqrt(7.0)
    rot = math.degrees(math.asin(math.sqrt(3.0 / 28.0)))  # 19.1066 deg
    d_ring = math.sqrt(3.0) * rc

    def seven_children(cx: float, cy: float) -> list[tuple[float, float]]:
        out = [(cx, cy)]
        for k in range(6):
            a = math.radians(rot + 60.0 * k)
            out.append((cx + d_ring * math.cos(a), cy + d_ring * math.sin(a)))
        return out

    # ---- Card 1: Complete 7/7 sibling group compacts into 1 parent
    x0 = 20
    svg.card(
        x0,
        top,
        cw,
        ch,
        "COMPLETE GROUP · 7 → 1",
        EMERALD,
        "Full sibling group compacts",
        "7 present children merge into 1 parent row",
    )
    bx, by, bw, bh = x0 + 18, top + 98, cw - 36, 224
    svg.add(
        f'<rect x="{bx}" y="{by}" width="{bw}" height="{bh}" rx="8" fill="{BG}" stroke="{EDGE}" stroke-width="1"/>'
    )
    # Left mini-cluster (7 children) -> arrow -> Right single parent
    lx, ly = bx + 78, by + 114
    rx, ry = bx + bw - 74, by + 114
    r_small = 40.0
    rc_s = r_small / math.sqrt(7.0)
    d_s = math.sqrt(3.0) * rc_s
    for k, (ccx, ccy) in enumerate(
        [(lx, ly)]
        + [
            (lx + d_s * math.cos(math.radians(rot + 60.0 * i)), ly + d_s * math.sin(math.radians(rot + 60.0 * i)))
            for i in range(6)
        ]
    ):
        svg.add(
            f'<polygon points="{pts(hexagon(ccx, ccy, rc_s, rot))}" fill="{CYAN}" '
            f'fill-opacity="0.24" stroke="{CYAN}" stroke-width="1.3"/>'
        )
        svg.text(ccx, ccy + 3.5, str(k + 1), 8.5, TEXT, 700, "middle", mono=True)
    svg.text(lx, by + 26, "7/7 children (res r)", 10, CYAN, 700, "middle")

    # Merge arrow
    svg.add(
        f'<line x1="{lx + 48:.1f}" y1="{ly}" x2="{rx - 46:.1f}" y2="{ry}" '
        f'stroke="{EMERALD}" stroke-width="2.2" marker-end="url(#arrowEmerald)"/>'
    )
    svg.tag((lx + rx) / 2.0, ly - 12, "merge", 9.5, EMERALD, 700, "middle", border=EMERALD)

    # Compacted parent hexagon
    svg.add(
        f'<polygon class="cell" points="{pts(hexagon(rx, ry, r_small, 0.0))}" fill="{EMERALD}" '
        f'fill-opacity="0.30" stroke="{EMERALD}" stroke-width="2.2"/>'
    )
    svg.text(rx, ry + 4, "res r−1", 10, TEXT, 700, "middle", mono=True)
    svg.text(rx, by + 26, "1 parent row", 10, EMERALD, 700, "middle")
    svg.text(bx + bw / 2.0, by + bh - 14, "logical union of 7 children (not re-indexed)", 10, MUTED, 500, "middle")

    fy = by + bh + 24
    svg.text(x0 + 18, fy, f"Cuts output rows up to {code('7×', EMERALD)} in uniform interiors.", 11.4, MUTED, 500)
    svg.text(x0 + 18, fy + 19, f"Omits {code('h3_hex', CYAN)} and rejects adjacent requested", 11.4, MUTED, 500)
    svg.text(x0 + 18, fy + 38, "resolutions (which would duplicate parent ids).", 11.4, MUTED, 500)

    # ---- Card 2: Partial group (5/7 children) stays uncompacted
    x1 = x0 + cw + gap
    svg.card(
        x1,
        top,
        cw,
        ch,
        "PARTIAL GROUP · KEPT FINE",
        CYAN,
        "Incomplete group stays fine",
        "coastline, NoData or bbox edge leaves &lt; 7 children",
    )
    bx2, by2 = x1 + 18, top + 98
    svg.add(
        f'<rect x="{bx2}" y="{by2}" width="{bw}" height="{bh}" rx="8" fill="{BG}" stroke="{EDGE}" stroke-width="1"/>'
    )
    cx2, cy2 = bx2 + bw / 2.0, by2 + 118.0
    missing = {2, 3}
    for idx_c, (ccx, ccy) in enumerate(seven_children(cx2, cy2)):
        if idx_c in missing:
            svg.add(
                f'<polygon points="{pts(hexagon(ccx, ccy, rc, rot))}" fill="url(#hatchMuted)" '
                f'stroke="{GRID}" stroke-width="1.2" stroke-dasharray="3 2"/>'
            )
            svg.text(ccx, ccy + 3.5, "∅", 11, MUTED, 700, "middle")
        else:
            svg.add(
                f'<polygon points="{pts(hexagon(ccx, ccy, rc, rot))}" fill="{CYAN}" '
                f'fill-opacity="0.26" stroke="{CYAN}" stroke-width="1.5"/>'
            )
            svg.text(ccx, ccy + 3.5, "ok", 9, TEXT, 700, "middle", mono=True)
    svg.add(
        f'<polygon points="{pts(hexagon(cx2, cy2, rp, 0.0))}" fill="none" '
        f'stroke="{MUTED}" stroke-width="1.6" stroke-dasharray="5 4"/>'
    )
    svg.tag(bx2 + bw / 2.0, by2 + 24, "5 of 7 children present → emit 5 children", 9.8, CYAN, 700, "middle", border=CYAN)
    svg.text(bx2 + bw / 2.0, by2 + bh - 14, "never fabricates coverage over NoData / ocean", 10, MUTED, 500, "middle")

    svg.text(x1 + 18, fy, "Missing siblings keep the group at fine resolution.", 11.4, MUTED, 500)
    svg.text(x1 + 18, fy + 19, f"Refused with {code('nodata_policy=emit', ROSE)} and with", 11.4, MUTED, 500)
    svg.text(x1 + 18, fy + 38, "partitioned scans (siblings may span partitions).", 11.4, MUTED, 500)

    # ---- Card 3: compaction_budget_mb early flush
    x2 = x1 + cw + gap
    svg.card(
        x2,
        top,
        cw,
        ch,
        "OPT-IN CAP · BOUNDED RAM",
        AMBER,
        "compaction_budget_mb flush",
        "caps pending sibling groups without data loss",
    )
    bx3, by3 = x2 + 18, top + 98
    svg.add(
        f'<rect x="{bx3}" y="{by3}" width="{bw}" height="{bh}" rx="8" fill="{BG}" stroke="{EDGE}" stroke-width="1"/>'
    )

    # Pending compaction buffer meter + 3 queued parent groups
    svg.text(bx3 + 14, by3 + 22, "Pending sibling-group map", 10.5, TEXT, 700)
    mx, my, mw, mh = bx3 + 14, by3 + 30, bw - 28, 16
    svg.add(
        f'<rect x="{mx}" y="{my}" width="{mw}" height="{mh}" rx="4" fill="{CARD}" stroke="{EDGE}" stroke-width="1"/>'
    )
    svg.add(
        f'<rect x="{mx}" y="{my}" width="{mw * 0.86:.1f}" height="{mh}" rx="4" fill="{AMBER}" fill-opacity="0.45"/>'
    )
    # Budget cap line at 80%
    cap_x = mx + mw * 0.80
    svg.add(
        f'<line x1="{cap_x:.1f}" y1="{my - 4}" x2="{cap_x:.1f}" y2="{my + mh + 4}" '
        f'stroke="{ROSE}" stroke-width="2"/>'
    )
    svg.text(cap_x - 4, my + 12, "budget cap", 8.8, ROSE, 700, "end")

    # Three pending groups sorted by completeness
    groups = [
        ("Group A", 6, "6/7 · nearest done → flush 6 children", AMBER, True),
        ("Group B", 4, "4/7 · wait for remaining 3", CYAN, False),
        ("Group C", 2, "2/7 · wait for remaining 5", CYAN, False),
    ]
    for gi, (gname, n_have, gdesc, gcol, is_evict) in enumerate(groups):
        gy = by3 + 64 + gi * 46
        st_w = "1.5" if is_evict else "1.0"
        svg.add(
            f'<rect x="{mx}" y="{gy}" width="{mw}" height="36" rx="6" fill="{CARD}" '
            f'stroke="{gcol}" stroke-width="{st_w}"/>'
        )
        svg.text(mx + 10, gy + 15, gname, 10, TEXT, 700, mono=True)
        # 7 mini sibling dots
        for di in range(7):
            dx = mx + 72 + di * 15
            filled = di < n_have
            svg.add(
                f'<circle cx="{dx}" cy="{gy + 12}" r="4.5" fill="{gcol if filled else BG}" '
                f'fill-opacity="{0.75 if filled else 1.0}" stroke="{gcol if filled else GRID}" stroke-width="1.1"/>'
            )
        svg.text(mx + 10, gy + 29, gdesc, 9.4, gcol if is_evict else MUTED, 600 if is_evict else 500)

    svg.text(bx3 + bw / 2.0, by3 + bh - 14, "zero samples dropped or duplicated on flush", 10, EMERALD, 600, "middle")

    svg.text(x2 + 18, fy, f"Past {code('compaction_budget_mb', AMBER)}, nearly full groups", 11.4, MUTED, 500)
    svg.text(x2 + 18, fy + 19, "emit as children so pending RAM stays capped.", 11.4, MUTED, 500)
    svg.text(x2 + 18, fy + 38, "Unset = deterministic, unbounded pending map.", 11.4, MUTED, 500)

    svg.save("h3_compaction.svg")


def global_grid_comparison_dark() -> None:
    """Create a dark-slate (#0f172a) sibling of ``assets/global-grid-comparison.svg``."""
    src = ASSETS / "global-grid-comparison.svg"
    text = src.read_text(encoding="utf-8")
    # Exact 12-color palette remap matching the dark-slate documentation theme.
    remap = {
        "#fafaf6": BG,        # outer card background
        "#d4dcd5": EDGE,      # outer card border
        "#eff3ed": "#111c33", # Equal Earth ocean fill
        "#cad6c8": "#24344d", # muted land silhouettes
        "#99a99d": GRID,      # Equal Earth globe outline
        "#193239": TEXT,      # primary title
        "#486164": MUTED,     # subtitle & footer
        "#425b61": MUTED,     # per-panel captions
        "#18675e": CYAN,      # H3 cells & heading
        "#965123": AMBER,     # A5 cells & heading
        "#375d9c": VIOLET,    # S2 cells & heading
        "#7b427e": EMERALD,   # HEALPix cells & heading
    }
    for old, new in remap.items():
        text = text.replace(old, new)
    ET.fromstring(text)
    out = ASSETS / "global-grid-comparison-dark.svg"
    out.write_text(text, encoding="utf-8")
    print("wrote assets/global-grid-comparison-dark.svg")


def main() -> None:
    grid_nesting_neighbors()
    pmtiles_architecture()
    run_accumulation_and_prefetch()
    h3_compaction()
    global_grid_comparison_dark()


if __name__ == "__main__":
    main()
