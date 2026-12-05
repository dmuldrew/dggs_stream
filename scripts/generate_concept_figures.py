#!/usr/bin/env python3
"""Generate six conceptual documentation illustrations under ``assets/``.

Matches the dark-slate (``#0f172a``) palette, typography, computed-geometry approach, and
XML validation used across ``scripts/generate_transfer_figures.py``,
``scripts/generate_architecture_figures.py``, and
``scripts/generate_grid_and_pmtiles_figures.py``.

Run from the repository root::

    python3 scripts/generate_concept_figures.py

Writes:
  - ``assets/latitudinal_pixel_area.svg`` (docs/engineering.md, docs/transfer-modes.md)
  - ``assets/categorical_metrics_layouts.svg`` (docs/sql-api-reference.md, docs/polars-api-reference.md)
  - ``assets/histograms_and_nodata.svg`` (docs/scan-options.md)
  - ``assets/multiband_and_spectral.svg`` (docs/transfer-modes.md, docs/sql-api-reference.md)
  - ``assets/ntv2_nested_subgrids.svg`` (docs/crs-and-projection.md)
  - ``assets/cog_overview_selection.svg`` (docs/engines/cli.md)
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


# --------------------------------------------------------------------------- helpers


def hexagon(cx: float, cy: float, r: float) -> list[tuple[float, float]]:
    return [
        (
            cx + r * math.cos(math.radians(90.0 + 60.0 * k)),
            cy + r * math.sin(math.radians(90.0 + 60.0 * k)),
        )
        for k in range(6)
    ]


def pts(poly: list[tuple[float, float]]) -> str:
    return " ".join(f"{x:.2f},{y:.2f}" for x, y in poly)


def esc(s: str) -> str:
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def code(s: str, color: str = CYAN) -> str:
    return f'<tspan font-family="{MONO}" fill="{color}">{esc(s)}</tspan>'


def wgs84_deg_box_area_km2(lat_deg: float, d_deg: float = 0.1) -> float:
    """Exact WGS84 ellipsoidal area (km^2) of a ``d_deg x d_deg`` box centred at ``lat_deg``."""
    a = 6378.137
    f = 1.0 / 298.257223563
    e2 = f * (2.0 - f)
    e = math.sqrt(e2)
    b2 = a * a * (1.0 - e2)

    def q(phi: float) -> float:
        s = math.sin(phi)
        return s / (1.0 - e2 * s * s) + math.log((1.0 + e * s) / (1.0 - e * s)) / (2.0 * e)

    phi1 = math.radians(lat_deg - d_deg / 2.0)
    phi2 = math.radians(lat_deg + d_deg / 2.0)
    dlam = math.radians(d_deg)
    return 0.5 * b2 * dlam * (q(phi2) - q(phi1))


def shannon_entropy(counts: list[float]) -> float:
    tot = sum(counts)
    val = -sum((c / tot) * math.log(c / tot) for c in counts if c > 0.0)
    return 0.0 if abs(val) < 1e-12 else val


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
            f'<line x1="0" y1="0" x2="0" y2="8" stroke="{MUTED}" stroke-width="1.4" stroke-opacity="0.32"/>'
            "</pattern>",
            '<pattern id="hatchRose" width="8" height="8" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">'
            f'<line x1="0" y1="0" x2="0" y2="8" stroke="{ROSE}" stroke-width="1.5" stroke-opacity="0.45"/>'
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
            f'<rect x="{x + 16}" y="{y + 14}" width="{bw:.0f}" height="21" rx="6" fill="{badge_color}" '
            f'fill-opacity="0.18" stroke="{badge_color}" stroke-width="1"/>'
        )
        self.text(x + 16 + bw / 2, y + 28.5, esc(badge), 10, badge_color, 700, "middle")
        self.text(x + 16, y + 56, title, 15.5, TEXT, 700)
        self.text(x + 16, y + 74, subtitle, 11.5, MUTED, 500)

    def save(self, name: str) -> None:
        self.add("</svg>")
        content = "\n".join(self.parts) + "\n"
        ET.fromstring(content)
        (ASSETS / name).write_text(content, encoding="utf-8")
        print(f"wrote assets/{name}")


# -------------------------------------- figure 1: latitudinal pixel area distortion


def latitudinal_pixel_area() -> None:
    """True ground area vs latitude for EPSG:4326 (cos phi), EPSG:3857 (cos^2 phi) & equal-area."""
    W, H = 1040, 535
    svg = Svg(
        W,
        H,
        "Pixel ground area distortion by latitude across equal-area, EPSG:4326 and Web Mercator, plus ground_area weighting",
    )

    top, ch = 18, 498

    # ---- Left card: Exact curves + area-scaled footprints at 0°, 30°, 45°, 60°, 75°
    x0, lw = 20, 575
    svg.card(
        x0,
        top,
        lw,
        ch,
        "PIXEL AREA VS. LATITUDE",
        CYAN,
        "Same nominal pixel, very different km²",
        "relative ground area of one pixel as latitude rises from 0° to 75°N",
    )

    # Chart frame
    px, py, pw, ph = x0 + 58, top + 104, lw - 84, 212
    svg.add(
        f'<rect x="{px}" y="{py}" width="{pw}" height="{ph}" rx="6" fill="{BG}" stroke="{EDGE}" stroke-width="1"/>'
    )

    def to_xy(lat: float, frac: float) -> tuple[float, float]:
        return px + (lat / 78.0) * pw, py + ph - frac * (ph - 18) - 8

    # Horizontal gridlines at 0%, 25%, 50%, 75%, 100%
    for pct in (0, 25, 50, 75, 100):
        _, gy = to_xy(0.0, pct / 100.0)
        svg.add(
            f'<line x1="{px}" y1="{gy:.1f}" x2="{px + pw}" y2="{gy:.1f}" '
            f'stroke="{GRID}" stroke-width="0.7" stroke-opacity="0.45"/>'
        )
        svg.text(px - 8, gy + 3.5, f"{pct}%", 9.8, MUTED, 600, "end", mono=True)

    # Vertical gridlines at 0, 15, 30, 45, 60, 75
    for lat in (0, 15, 30, 45, 60, 75):
        gx, _ = to_xy(float(lat), 0.0)
        svg.add(
            f'<line x1="{gx:.1f}" y1="{py}" x2="{gx:.1f}" y2="{py + ph}" '
            f'stroke="{GRID}" stroke-width="0.7" stroke-opacity="0.35"/>'
        )
        svg.text(gx, py + ph + 16, f"{lat}°", 10, MUTED, 600, "middle", mono=True)

    # Plot three exact curves
    a0 = wgs84_deg_box_area_km2(0.0, 0.1)
    lats = [k * 1.5 for k in range(51)]  # 0..75 deg

    c_eq = [to_xy(la, 1.0) for la in lats]
    c_4326 = [to_xy(la, wgs84_deg_box_area_km2(la, 0.1) / a0) for la in lats]
    c_3857 = [to_xy(la, math.cos(math.radians(la)) ** 2) for la in lats]

    for curve, col in ((c_eq, EMERALD), (c_4326, AMBER), (c_3857, ROSE)):
        d = "M " + " L ".join(f"{x:.1f},{y:.1f}" for x, y in curve)
        svg.add(f'<path d="{d}" fill="none" stroke="{col}" stroke-width="2.6"/>')

    # Markers at 60°N (iconic 50% vs 25% reference point!)
    p60_4326 = to_xy(60.0, wgs84_deg_box_area_km2(60.0, 0.1) / a0)
    p60_3857 = to_xy(60.0, 0.25)
    p60_eq = to_xy(60.0, 1.0)
    for (mx, my), col in ((p60_eq, EMERALD), (p60_4326, AMBER), (p60_3857, ROSE)):
        svg.add(f'<circle cx="{mx:.1f}" cy="{my:.1f}" r="4.5" fill="{col}" stroke="{BG}" stroke-width="1.5"/>')

    # Clean direct curve labels
    svg.tag(px + pw * 0.42, p60_eq[1] + 18, "Equal-area (EPSG:5070 / 6933): 100%", 9.8, EMERALD, 700, "middle", border=EMERALD)
    svg.tag(p60_4326[0] - 8, p60_4326[1] - 14, "EPSG:4326 (cos φ): 50% at 60°", 9.8, AMBER, 700, "middle", border=AMBER)
    svg.tag(p60_3857[0] - 28, p60_3857[1] + 22, "EPSG:3857 (cos² φ): 25% at 60°", 9.8, ROSE, 700, "middle", border=ROSE)

    # Lower visual strip: true-scale 0.1° x 0.1° WGS84 pixel ground footprints (width ~ cos phi, height constant)
    sy = py + ph + 34
    svg.text(x0 + 24, sy, "0.1° × 0.1° EPSG:4326 pixel footprint (true ground shape &amp; WGS84 km²):", 11, TEXT, 600)
    sample_lats = [0, 30, 45, 60, 75]
    col_step = (lw - 48) / len(sample_lats)
    box_h = 46.0
    for idx, la in enumerate(sample_lats):
        cx = x0 + 24 + (idx + 0.5) * col_step
        area_km2 = wgs84_deg_box_area_km2(float(la), 0.1)
        bw = box_h * math.cos(math.radians(la))
        by_box = sy + 14
        svg.add(
            f'<rect x="{cx - bw / 2:.1f}" y="{by_box:.1f}" width="{bw:.1f}" height="{box_h:.1f}" rx="3" '
            f'fill="{AMBER}" fill-opacity="0.28" stroke="{AMBER}" stroke-width="1.6"/>'
        )
        svg.text(cx, by_box + box_h + 16, f"{la}°N", 10.5, TEXT, 700, "middle", mono=True)
        svg.text(cx, by_box + box_h + 31, f"{area_km2:.1f} km²", 10, AMBER, 600, "middle", mono=True)

    svg.text(
        x0 + 24,
        top + ch - 14,
        "Pixel counts treat all 5 footprints as equal weight (1.0) unless ground_area = true.",
        11.2,
        MUTED,
        500,
    )

    # ---- Right card: What ground_area = true computes on EPSG:4326
    x1, rw = 615, 405
    svg.card(
        x1,
        top,
        rw,
        ch,
        "ELLIPSOIDAL WEIGHTING",
        EMERALD,
        "ground_area = true",
        "integrates densities over true WGS84 m²",
    )

    # Example box: 10 pixels of 100 people/km^2 at 0°N vs 60°N
    bx, by, bw = x1 + 20, top + 100, rw - 40
    svg.add(
        f'<rect x="{bx}" y="{by}" width="{bw}" height="162" rx="8" fill="{BG}" stroke="{EDGE}" stroke-width="1.2"/>'
    )
    svg.text(bx + 14, by + 22, "Example: 10 pixels × 100 people/km² (0.1° grid)", 11, TEXT, 700)

    a60 = wgs84_deg_box_area_km2(60.0, 0.1)
    rows_ex = [
        ("Equator (0°N)", "10 px", f"{10 * a0:,.0f} km²", f"{10 * a0 * 100:,.0f} people", CYAN),
        ("Oslo (60°N)", "10 px", f"{10 * a60:,.0f} km²", f"{10 * a60 * 100:,.0f} people", AMBER),
    ]
    for i, (place, px_s, km_s, pop_s, rcol) in enumerate(rows_ex):
        ry = by + 40 + i * 54
        svg.add(
            f'<rect x="{bx + 12}" y="{ry}" width="{bw - 24}" height="44" rx="6" fill="{CARD}" '
            f'stroke="{rcol}" stroke-width="1.1"/>'
        )
        svg.text(bx + 22, ry + 18, place, 11, rcol, 700)
        svg.text(bx + bw - 22, ry + 18, f"pixel count: {px_s}", 10, MUTED, 600, "end", mono=True)
        svg.text(bx + 22, ry + 35, f"ground area: {km_s}", 10.2, TEXT, 500, mono=True)
        svg.text(bx + bw - 22, ry + 35, pop_s, 10.5, EMERALD, 700, "end", mono=True)

    # Formula box
    fy = by + 178
    svg.add(
        f'<rect x="{bx}" y="{fy}" width="{bw}" height="134" rx="8" fill="{BG}" stroke="{EMERALD}" stroke-width="1.2"/>'
    )
    svg.text(bx + 14, fy + 22, "Output columns (WGS84 ellipsoid):", 11, EMERALD, 700)
    formulas = [
        ("retained_area_m2", "Σ Aᵢ  (true m²)", CYAN),
        ("area_weighted_sum", "Σ valueᵢ × Aᵢ", EMERALD),
        ("area_weighted_mean", "Σ(valᵢ × Aᵢ) / Σ Aᵢ", AMBER),
        ("pixel_count", "valid overlapped px", MUTED),
    ]
    for i, (cname, expr, ccol) in enumerate(formulas):
        y_f = fy + 46 + i * 23
        svg.text(bx + 14, y_f, cname, 10.2, ccol, 700, mono=True)
        svg.text(bx + bw - 14, y_f, expr, 10.2, TEXT, 500, "end", mono=True)

    # Note at bottom of right card
    ny = fy + 152
    svg.text(x1 + 20, ny, "Works with center assignment &amp; weighted overlay", 11.2, MUTED, 500)
    svg.text(x1 + 20, ny + 18, f"on north-up {code('EPSG:4326', CYAN)} (continuous &amp; categorical).", 11.2, MUTED, 500)
    svg.text(x1 + 20, ny + 36, f"For {code('EPSG:3857', ROSE)} densities, reproject first.", 11.2, MUTED, 500)

    svg.save("latitudinal_pixel_area.svg")


# -------------------------------------- figure 2: categorical metrics & layouts


def categorical_metrics_layouts() -> None:
    """Three contrasting categorical hexagons (purity & Shannon entropy) + wide vs. long layouts."""
    W, H = 1040, 560
    svg = Svg(
        W,
        H,
        "Categorical hexagon metrics (majority_fraction and shannon_entropy) and wide versus long output schemas",
    )

    cw, ch1, top, gap = 320, 294, 18, 20

    # 4 land-cover classes: 41 Forest, 71 Grass, 23 Urban, 11 Water
    cls_color = {41: EMERALD, 71: AMBER, 23: ROSE, 11: CYAN}

    # Three 4x4 (16-pixel) grids clipped inside a regular hexagon
    cases = [
        (
            "PURE INTERIOR",
            EMERALD,
            "Homogeneous forest",
            "1 class · entropy = 0.00",
            [[41] * 4 for _ in range(4)],
        ),
        (
            "TWO-CLASS EDGE",
            AMBER,
            "Forest–grassland border",
            "2 classes · moderate diversity",
            [
                [41, 41, 41, 71],
                [41, 41, 41, 71],
                [41, 41, 41, 71],
                [41, 41, 71, 71],
            ],
        ),
        (
            "FRAGMENTED MOSAIC",
            ROSE,
            "4-class urban edge",
            "4 equal classes · max entropy (ln 4)",
            [
                [41, 41, 71, 71],
                [41, 41, 71, 71],
                [23, 23, 11, 11],
                [23, 23, 11, 11],
            ],
        ),
    ]

    for idx, (badge, bcol, title, sub, mat) in enumerate(cases):
        x0 = 20 + idx * (cw + gap)
        svg.card(x0, top, cw, ch1, badge, bcol, title, sub)

        # Compute exact metrics from the 16-pixel matrix
        counts: dict[int, int] = {}
        for row in mat:
            for c in row:
                counts[c] = counts.get(c, 0) + 1
        tot = 16.0
        maj_cls = max(counts, key=lambda k: counts[k])
        maj_frac = counts[maj_cls] / tot
        ent = shannon_entropy(list(counts.values()))

        # Left side of card body: clipped 4x4 pixel grid inside a hexagon
        hcx, hcy, hr = x0 + 86.0, top + 166.0, 56.0
        poly = hexagon(hcx, hcy, hr)
        clip_id = f"catHex{idx}"
        svg.add(f'<defs><clipPath id="{clip_id}"><polygon points="{pts(poly)}"/></clipPath></defs>')
        p = 28.0
        ox, oy = hcx - 2.0 * p, hcy - 2.0 * p
        svg.add(f'<g clip-path="url(#{clip_id})">')
        for j in range(4):
            for i in range(4):
                c = mat[j][i]
                svg.add(
                    f'<rect x="{ox + i * p:.1f}" y="{oy + j * p:.1f}" width="{p:.1f}" height="{p:.1f}" '
                    f'fill="{cls_color[c]}" fill-opacity="0.48" stroke="{BG}" stroke-width="1.2"/>'
                )
        svg.add("</g>")
        svg.add(
            f'<polygon class="cell" points="{pts(poly)}" fill="none" stroke="{TEXT}" stroke-width="2.2"/>'
        )

        # Right side of card body: computed metric readout
        mx = x0 + 162
        my = top + 114
        metrics = [
            ("majority_class", str(maj_cls), cls_color[maj_cls]),
            ("majority_frac", f"{maj_frac:.2f}", TEXT),
            ("unique_classes", str(len(counts)), CYAN),
            ("shannon_entropy", f"{ent:.2f}", bcol),
        ]
        for mi, (mk, mv, mcol) in enumerate(metrics):
            ry = my + mi * 28
            svg.text(mx, ry, mk, 9.8, MUTED, 600, mono=True)
            svg.text(x0 + cw - 16, ry, mv, 11.5, mcol, 700, "end", mono=True)

        # Mini stacked proportion bar at bottom of card
        bx_bar, by_bar, bw_bar = x0 + 18, top + ch1 - 36, cw - 36
        cur_x = bx_bar
        for cid in (41, 71, 23, 11):
            if cid not in counts:
                continue
            seg_w = bw_bar * counts[cid] / tot
            svg.add(
                f'<rect x="{cur_x:.1f}" y="{by_bar}" width="{seg_w:.1f}" height="12" '
                f'fill="{cls_color[cid]}" fill-opacity="0.72" stroke="{BG}" stroke-width="1"/>'
            )
            cur_x += seg_w

    # ---- Bottom full-width card: Wide vs. Long output schemas for Case 2 (11 Forest / 5 Grass)
    y_bot = top + ch1 + 18
    ch2 = 212
    svg.card(
        20,
        y_bot,
        W - 40,
        ch2,
        "OUTPUT SCHEMAS · TWO-CLASS CELL ABOVE",
        CYAN,
        "format := 'wide' (1 row per cell) vs. format := 'long' (1 row per cell × category)",
        "same aggregation engine; choose wide for cell-level joins or long for summing groups of classes across cells",
    )

    # Left table: wide (1 row) with aligned fixed columns
    wx, wy, ww = 38, y_bot + 94, 492
    svg.add(f'<rect x="{wx}" y="{wy}" width="{ww}" height="96" rx="8" fill="{BG}" stroke="{CYAN}" stroke-width="1.2"/>')
    svg.text(wx + 12, wy + 20, "format := 'wide' (default · 1 row per cell)", 10.8, CYAN, 700, mono=True)
    svg.add(f'<line x1="{wx}" y1="{wy + 29}" x2="{wx + ww}" y2="{wy + 29}" stroke="{EDGE}" stroke-width="1"/>')
    wide_cols = [
        (12, "h3_index", "88283082…"),
        (90, "maj_cls", "41"),
        (152, "maj_frac", "0.69"),
        (220, "uniq", "2"),
        (264, "entropy", "0.62"),
        (328, "histogram", '{"41":0.69,"71":0.31}'),
    ]
    svg.add(f'<rect x="{wx + 8}" y="{wy + 54}" width="{ww - 16}" height="24" rx="4" fill="{CYAN}" fill-opacity="0.14"/>')
    for dx_c, hdr, val in wide_cols:
        svg.text(wx + dx_c, wy + 46, hdr, 9.4, MUTED, 700, mono=True)
        svg.text(wx + dx_c, wy + 70, val, 9.4, TEXT, 600, mono=True)

    # Right table: long (2 rows) with aligned fixed columns
    lx, ly, lw2 = 550, y_bot + 94, 452
    svg.add(f'<rect x="{lx}" y="{ly}" width="{lw2}" height="96" rx="8" fill="{BG}" stroke="{AMBER}" stroke-width="1.2"/>')
    svg.text(lx + 12, ly + 20, "format := 'long' (1 row per class in cell)", 10.8, AMBER, 700, mono=True)
    svg.add(f'<line x1="{lx}" y1="{ly + 29}" x2="{lx + lw2}" y2="{ly + 29}" stroke="{EDGE}" stroke-width="1"/>')
    long_cols = [
        (12, "h3_index", "88283082…", "88283082…"),
        (106, "category", "41", "71"),
        (182, "count", "11.0", "5.0"),
        (244, "fraction", "0.69", "0.31"),
        (322, "entropy", "0.62", "0.62"),
    ]
    svg.add(f'<rect x="{lx + 8}" y="{ly + 52}" width="{lw2 - 16}" height="17" rx="3" fill="{EMERALD}" fill-opacity="0.16"/>')
    svg.add(f'<rect x="{lx + 8}" y="{ly + 72}" width="{lw2 - 16}" height="17" rx="3" fill="{AMBER}" fill-opacity="0.16"/>')
    for dx_c, hdr, v1, v2 in long_cols:
        svg.text(lx + dx_c, ly + 46, hdr, 9.4, MUTED, 700, mono=True)
        svg.text(lx + dx_c, ly + 64, v1, 9.4, TEXT, 600, mono=True)
        svg.text(lx + dx_c, ly + 84, v2, 9.4, TEXT, 600, mono=True)

    # Legend for class colours at very bottom
    ly_leg = y_bot + ch2 + 12
    leg_items = [(EMERALD, "41 Forest"), (AMBER, "71 Grassland"), (ROSE, "23 Urban"), (CYAN, "11 Water")]
    lx_leg = 28
    for col, lbl in leg_items:
        svg.add(f'<rect x="{lx_leg}" y="{ly_leg - 10}" width="11" height="11" rx="2" fill="{col}" fill-opacity="0.72"/>')
        svg.text(lx_leg + 16, ly_leg, lbl, 10.5, MUTED, 600)
        lx_leg += 116

    svg.save("categorical_metrics_layouts.svg")


# -------------------------------------- figure 3: histograms & nodata policies


def histograms_and_nodata() -> None:
    """NoData / 1-bit TIFF mask policies + uneven-bin histogram normalization (none/fraction/density)."""
    W, H = 1040, 545
    svg = Svg(
        W,
        H,
        "NoData policies and valid_coverage_threshold alongside histogram normalisation modes none, fraction and density",
    )

    top, cw, ch = 18, 490, 508

    # ---- Left card: NoData, 1-bit TIFF masks & valid_coverage_threshold
    x0 = 20
    svg.card(
        x0,
        top,
        cw,
        ch,
        "NODATA, MASKS & COVERAGE",
        ROSE,
        "nodata_policy &amp; valid_coverage_threshold",
        "1-bit TIFF masks exclude masked pixels across all bands before policies run",
    )

    # Three example cells stacked vertically with their outcome matrix
    cell_specs = [
        ("Cell A · 100% valid", 1.00, EMERALD, "keep", "keep", "keep"),
        ("Cell B · 35% valid / 65% NoData", 0.35, AMBER, "keep", "keep", "drop (< 0.5)"),
        ("Cell C · 0% valid (masked / NoData)", 0.00, ROSE, "drop", "count=0, NULL*", "drop"),
    ]
    bx, bw = x0 + 20, cw - 40
    # Column header strip
    hy = top + 102
    svg.text(bx + 12, hy, "Cell valid share", 10, MUTED, 700)
    svg.text(bx + 206, hy, "omit (def.)", 9.8, CYAN, 700, "middle", mono=True)
    svg.text(bx + 298, hy, "emit", 9.8, AMBER, 700, "middle", mono=True)
    svg.text(bx + 394, hy, "cov ≥ 0.5", 9.8, EMERALD, 700, "middle", mono=True)

    for idx, (lbl, valid_f, col, o_omit, o_emit, o_cov) in enumerate(cell_specs):
        ry = top + 114 + idx * 82
        svg.add(
            f'<rect x="{bx}" y="{ry}" width="{bw}" height="70" rx="8" fill="{BG}" stroke="{EDGE}" stroke-width="1.1"/>'
        )
        # Mini hexagon icon on left filled proportionally with valid vs hatched NoData
        hcx, hcy, hr = bx + 32, ry + 35, 22
        hpoly = hexagon(hcx, hcy, hr)
        cid = f"ndHex{idx}"
        svg.add(f'<defs><clipPath id="{cid}"><polygon points="{pts(hpoly)}"/></clipPath></defs>')
        svg.add(f'<g clip-path="url(#{cid})">')
        svg.add(f'<rect x="{hcx - hr}" y="{hcy - hr}" width="{2 * hr}" height="{2 * hr}" fill="url(#hatchRose)"/>')
        if valid_f > 0:
            vh = 2 * hr * valid_f
            svg.add(
                f'<rect x="{hcx - hr}" y="{hcy + hr - vh:.1f}" width="{2 * hr}" height="{vh:.1f}" '
                f'fill="{EMERALD}" fill-opacity="0.45"/>'
            )
        svg.add("</g>")
        svg.add(f'<polygon points="{pts(hpoly)}" fill="none" stroke="{col}" stroke-width="1.8"/>')

        svg.text(bx + 62, ry + 26, lbl, 10.5, TEXT, 700)
        svg.text(bx + 62, ry + 45, f"valid overlap: {int(valid_f * 100)}%", 9.8, MUTED, 600, mono=True)

        # Outcomes in 3 pills
        for px_c, txt in ((bx + 206, o_omit), (bx + 298, o_emit), (bx + 394, o_cov)):
            tcol = EMERALD if txt == "keep" else (AMBER if "count" in txt else ROSE)
            svg.tag(px_c, ry + 57, txt, 9.2, tcol, 700, "middle", mono=True, border=tcol)

    # Bottom explanation box inside left card
    ny = top + 368
    svg.add(f'<rect x="{bx}" y="{ny}" width="{bw}" height="118" rx="8" fill="{BG}" stroke="{EDGE}" stroke-width="1"/>')
    svg.text(bx + 14, ny + 22, "Key rules:", 11, TEXT, 700)
    notes_l = [
        f"* {code('emit_nodata_value', AMBER)} replaces NULL with a finite sentinel.",
        f"1-bit TIFF masks ({code('bit=0', ROSE)}) exclude pixels even if stored finite.",
        f"{code('valid_coverage_threshold', EMERALD)} measures valid / total raster overlap",
        "by area (or m² with ground_area) once a cell finishes.",
    ]
    for i, nline in enumerate(notes_l):
        svg.text(bx + 14, ny + 44 + i * 19, nline, 11, MUTED, 500)

    # ---- Right card: Histogram normalization modes on uneven bins [0, 10, 30, 100]
    x1 = 530
    svg.card(
        x1,
        top,
        cw,
        ch,
        "HISTOGRAM NORMALISATION",
        CYAN,
        "Uneven bins: none vs. fraction vs. density",
        "edges [0, 10, 30, 100] (widths 10, 20, 70) · weights [10, 6, 4] (total 20)",
    )

    edges = [0.0, 10.0, 30.0, 100.0]
    weights = [10.0, 6.0, 4.0]
    tot_w = sum(weights)
    widths = [edges[i + 1] - edges[i] for i in range(3)]
    fracs = [w / tot_w for w in weights]
    dens = [f / dw for f, dw in zip(fracs, widths)]

    panels = [
        ("none (raw count or area)", weights, [f"{w:.0f}" for w in weights], "sum = 20.0", CYAN, 10.0),
        ("fraction (sum of heights = 1)", fracs, [f"{f:.2f}" for f in fracs], "Σ h = 1.00", AMBER, 0.50),
        ("density (fraction / width → Σ area = 1)", dens, [f"{d:.3f}" for d in dens], "Σ (h·Δ) = 1.00", EMERALD, 0.05),
    ]

    bx2 = x1 + 22
    bw2 = cw - 44
    for pi, (ptitle, vals, lbls, sum_lbl, pcol, vmax) in enumerate(panels):
        py = top + 98 + pi * 118
        svg.add(
            f'<rect x="{bx2}" y="{py}" width="{bw2}" height="104" rx="8" fill="{BG}" stroke="{EDGE}" stroke-width="1"/>'
        )
        svg.text(bx2 + 12, py + 19, ptitle, 10.5, pcol, 700)
        svg.text(bx2 + bw2 - 12, py + 19, sum_lbl, 10, MUTED, 600, "end", mono=True)

        # True-width x axis [0..100] mapped to [gx0..gx0+gw]
        gx0, gw = bx2 + 16, bw2 - 32
        gy_base = py + 84
        max_bh = 48.0
        svg.add(f'<line x1="{gx0}" y1="{gy_base}" x2="{gx0 + gw}" y2="{gy_base}" stroke="{GRID}" stroke-width="1"/>')

        for bi in range(3):
            x_a = gx0 + (edges[bi] / 100.0) * gw
            x_b = gx0 + (edges[bi + 1] / 100.0) * gw
            bh = (vals[bi] / vmax) * max_bh
            svg.add(
                f'<rect x="{x_a + 1:.1f}" y="{gy_base - bh:.1f}" width="{x_b - x_a - 2:.1f}" height="{bh:.1f}" '
                f'rx="2" fill="{pcol}" fill-opacity="0.34" stroke="{pcol}" stroke-width="1.4"/>'
            )
            svg.text((x_a + x_b) / 2.0, gy_base - bh - 4, lbls[bi], 9.2, TEXT, 700, "middle", mono=True)

        # Edge ticks along x-axis
        for e in edges:
            ex = gx0 + (e / 100.0) * gw
            svg.text(ex, gy_base + 13, str(int(e)), 9, MUTED, 600, "middle", mono=True)

    # Bottom note inside right card
    svg.text(
        bx2,
        top + ch - 36,
        f"Bins hold {code('lower <= v < upper', CYAN)} (last bin closed); outside values dropped.",
        11,
        MUTED,
        500,
    )
    svg.text(
        bx2,
        top + ch - 17,
        f"{code('histogram_weight = area', EMERALD)} runs weighted overlay automatically.",
        11,
        MUTED,
        500,
    )

    svg.save("histograms_and_nodata.svg")


# -------------------------------------- figure 4: multi-band clip-once & spectral fusion


def multiband_and_spectral() -> None:
    """Multi-band clip-once overlay (bands) vs. on-the-fly spectral index fusion (formula)."""
    W, H = 1040, 495
    svg = Svg(
        W,
        H,
        "Single-pass multi-band clip-once overlay versus on-the-fly spectral index fusion in registers",
    )

    top, cw, ch = 18, 490, 458

    # ---- Left card: Multi-band clip-once overlay
    x0 = 20
    svg.card(
        x0,
        top,
        cw,
        ch,
        "MULTI-BAND · bands := 'all'",
        CYAN,
        "Clip geometry once, weight every band",
        "one polygon–pixel intersection feeds all selected bands independently",
    )

    bx, by, bw = x0 + 20, top + 98, cw - 40
    # Left sub-box: 1 geometric clip yielding exact weights
    svg.add(
        f'<rect x="{bx}" y="{by}" width="166" height="226" rx="8" fill="{BG}" stroke="{CYAN}" stroke-width="1.2"/>'
    )
    svg.text(bx + 83, by + 20, "1. Clip once", 11, CYAN, 700, "middle")
    svg.text(bx + 83, by + 35, "shared overlap weights", 9.5, MUTED, 500, "middle")

    # Pixel + clipped hex corner inside sub-box
    px_x, px_y, ps = bx + 38, by + 56, 90
    svg.add(
        f'<rect x="{px_x}" y="{px_y}" width="{ps}" height="{ps}" fill="{CARD}" stroke="{GRID}" stroke-width="1.2"/>'
    )
    # Shaded polygon slice covering ~62% of the pixel
    slice_poly = [(px_x, px_y), (px_x + 70, px_y), (px_x + 42, px_y + ps), (px_x, px_y + ps)]
    svg.add(
        f'<polygon points="{pts(slice_poly)}" fill="{CYAN}" fill-opacity="0.34" stroke="{CYAN}" stroke-width="2"/>'
    )
    svg.tag(px_x + 30, px_y + 50, "w = 0.62", 10.5, TEXT, 700, "middle", mono=True, border=CYAN)
    svg.text(bx + 83, by + 172, "exact Edge-DDA clip", 10, TEXT, 600, "middle")
    svg.text(bx + 83, by + 189, "runs once per pixel,", 9.8, MUTED, 500, "middle")
    svg.text(bx + 83, by + 204, "not once per band", 9.8, MUTED, 500, "middle")

    # Right sub-boxes: 3 independent band accumulators receiving the same weight w = 0.62
    bands = [
        ("Band 1 · Red", "val = 0.14", "count += 0.62", ROSE, True),
        ("Band 2 · Green", "NoData", "skip (band 2 only)", MUTED, False),
        ("Band 3 · NIR", "val = 0.58", "count += 0.62", EMERALD, True),
    ]
    rx_b = bx + 216
    rw_b = bw - 216
    for i, (bname, bval, bacc, bcol, valid) in enumerate(bands):
        ry_b = by + i * 78
        st = bcol if valid else GRID
        dash = "" if valid else ' stroke-dasharray="4 3"'
        svg.add(
            f'<rect x="{rx_b}" y="{ry_b}" width="{rw_b}" height="66" rx="8" fill="{BG}" '
            f'stroke="{st}" stroke-width="1.2"{dash}/>'
        )
        svg.text(rx_b + 12, ry_b + 21, bname, 11, bcol, 700)
        svg.text(rx_b + rw_b - 12, ry_b + 21, bval, 10, TEXT if valid else ROSE, 700, "end", mono=True)
        svg.text(rx_b + 12, ry_b + 44, bacc, 10.2, EMERALD if valid else MUTED, 600, mono=True)
        svg.text(rx_b + rw_b - 12, ry_b + 44, "own stats &amp; cov.", 9.3, MUTED, 500, "end")

        # Fan-out arrow from clip box to each band
        ay = ry_b + 33
        mk = {ROSE: "arrowRose", MUTED: "arrowCyan", EMERALD: "arrowEmerald"}[bcol]
        svg.add(
            f'<path d="M {bx + 166} {by + 113} C {bx + 190} {by + 113}, {rx_b - 22} {ay}, {rx_b - 3} {ay}" '
            f'fill="none" stroke="{CYAN}" stroke-width="1.7" marker-end="url(#{mk})"/>'
        )

    # Footer lines inside left card
    fy = by + 252
    svg.text(bx, fy, f"Emits {code('band_1_mean, band_2_mean, band_3_mean, ...', CYAN)}", 11.2, MUTED, 500)
    svg.text(bx, fy + 20, "Cell survives if any selected band passes coverage;", 11.2, MUTED, 500)
    svg.text(bx, fy + 38, f"{code('mass_preserve', EMERALD)} conserves each band's valid total separately.", 11.2, MUTED, 500)

    # ---- Right card: On-the-fly spectral index fusion (formula := 'ndvi')
    x1 = 530
    svg.card(
        x1,
        top,
        cw,
        ch,
        "SPECTRAL FUSION · formula := 'ndvi'",
        EMERALD,
        "Fused in registers — no intermediate GeoTIFF",
        "calibrates source bands and computes NDVI/NDWI/NBR/EVI per pixel",
    )

    bx2 = x1 + 20
    # Top row: 2 source bands (Red + NIR) with scale/offset calibration
    sbw = 204
    for si, (sname, sraw, scal, scol) in enumerate(
        [
            ("Band 4 · Red", "stored = 1400", "×0.0001 = 0.14", ROSE),
            ("Band 8 · NIR", "stored = 5800", "×0.0001 = 0.58", EMERALD),
        ]
    ):
        sx = bx2 + si * (bw - sbw)
        svg.add(
            f'<rect x="{sx}" y="{by}" width="{sbw}" height="66" rx="8" fill="{BG}" stroke="{scol}" stroke-width="1.2"/>'
        )
        svg.text(sx + 12, by + 20, sname, 11, scol, 700)
        svg.text(sx + 12, by + 39, sraw, 9.8, MUTED, 600, mono=True)
        svg.text(sx + 12, by + 55, f"calibrated: {scal}", 9.8, TEXT, 600, mono=True)

        # Downward arrow into fused register box
        ax = sx + sbw / 2.0
        svg.add(
            f'<line x1="{ax:.1f}" y1="{by + 66}" x2="{ax:.1f}" y2="{by + 85}" '
            f'stroke="{scol}" stroke-width="1.8" marker-end="url(#{"arrowRose" if si == 0 else "arrowEmerald"})"/>'
        )

    # Middle box: In-register formula evaluation
    my = by + 88
    svg.add(
        f'<rect x="{bx2}" y="{my}" width="{bw}" height="64" rx="8" fill="{CARD}" stroke="{AMBER}" stroke-width="1.4"/>'
    )
    svg.text(bx2 + bw / 2.0, my + 20, "In-register spectral index (zero scratch raster)", 11, AMBER, 700, "middle")
    svg.text(
        bx2 + bw / 2.0,
        my + 40,
        "NDVI = (NIR − Red) / (NIR + Red) = (0.58 − 0.14) / 0.72 = 0.611",
        10.2,
        TEXT,
        700,
        "middle",
        mono=True,
    )
    svg.text(bx2 + bw / 2.0, my + 56, "also supports NDWI, NBR, EVI (with auto band detection)", 9.6, MUTED, 500, "middle")

    # Arrow down to H3 cell accumulator
    svg.add(
        f'<line x1="{bx2 + bw / 2.0:.1f}" y1="{my + 64}" x2="{bx2 + bw / 2.0:.1f}" y2="{my + 84}" '
        f'stroke="{EMERALD}" stroke-width="2" marker-end="url(#arrowEmerald)"/>'
    )

    # Bottom box: Direct cell statistics output
    oy = my + 87
    svg.add(
        f'<rect x="{bx2}" y="{oy}" width="{bw}" height="50" rx="8" fill="{BG}" stroke="{EMERALD}" stroke-width="1.2"/>'
    )
    svg.text(bx2 + bw / 2.0, oy + 20, "Streamed directly into cell accumulators", 11, EMERALD, 700, "middle")
    svg.text(
        bx2 + bw / 2.0,
        oy + 38,
        "h3_index | mean_ndvi | stddev | min | max | quantiles",
        10,
        TEXT,
        600,
        "middle",
        mono=True,
    )

    svg.text(bx2, fy, f"Runs on the {code('assign_centers', CYAN)} kernel (supports sub-pixel", 11.2, MUTED, 500)
    svg.text(bx2, fy + 20, f"{code('sampling', CYAN)} such as {code('rgss', CYAN)}; excludes {code('overlay', AMBER)}).", 11.2, MUTED, 500)
    svg.text(bx2, fy + 38, "Skips writing multi-GB temporary NDVI GeoTIFFs to disk.", 11.2, MUTED, 500)

    svg.save("multiband_and_spectral.svg")


# -------------------------------------- figure 5: NTv2 nested datum-shift subgrids


def ntv2_nested_subgrids() -> None:
    """Coarse parent NTv2 grid + denser nested regional subgrid, bilinear shift, and rejection outside."""
    W, H = 1040, 495
    svg = Svg(
        W,
        H,
        "NTv2 nested horizontal datum-shift subgrid lookup, bilinear interpolation and out-of-coverage rejection",
    )

    top, ch = 18, 458

    # ---- Left card: Spatial diagram of Parent grid + Nested Subgrid + shift vectors + 3 query points
    x0, lw = 20, 575
    svg.card(
        x0,
        top,
        lw,
        ch,
        "LOCAL DATUM SHIFT · +nadgrids=<file.gsb>",
        CYAN,
        "Nested NTv2 subgrid lookup &amp; bilinear shift",
        "each point uses the deepest containing subgrid; out-of-coverage points fail",
    )

    gx, gy, gw, gh = x0 + 24, top + 98, lw - 48, 280
    svg.add(
        f'<rect x="{gx}" y="{gy}" width="{gw}" height="{gh}" rx="8" fill="#0b1526" stroke="{EDGE}" stroke-width="1.2"/>'
    )

    # Parent grid occupies interior [px0..px1] x [py0..py1], leaving margin outside to show out-of-coverage!
    px0, py0, pw, ph = gx + 36, gy + 32, 396, 216
    nx_p, ny_p = 6, 4
    dx_p, dy_p = pw / nx_p, ph / ny_p

    svg.add(
        f'<rect x="{px0}" y="{py0}" width="{pw}" height="{ph}" fill="{CYAN}" fill-opacity="0.08" '
        f'stroke="{CYAN}" stroke-width="1.8"/>'
    )
    for i in range(1, nx_p):
        lx = px0 + i * dx_p
        svg.add(f'<line x1="{lx:.1f}" y1="{py0}" x2="{lx:.1f}" y2="{py0 + ph}" stroke="{CYAN}" stroke-width="0.7" stroke-opacity="0.45"/>')
    for j in range(1, ny_p):
        ly = py0 + j * dy_p
        svg.add(f'<line x1="{px0}" y1="{ly:.1f}" x2="{px0 + pw}" y2="{ly:.1f}" stroke="{CYAN}" stroke-width="0.7" stroke-opacity="0.45"/>')

    # Nested finer subgrid covering parent cells [2..5) x [1..3) at 2x resolution
    sx0, sy0, sw, sh = px0 + 2 * dx_p, py0 + 1 * dy_p, 3 * dx_p, 2 * dy_p
    nx_s, ny_s = 6, 4
    dx_s, dy_s = sw / nx_s, sh / ny_s
    svg.add(
        f'<rect x="{sx0:.1f}" y="{sy0:.1f}" width="{sw:.1f}" height="{sh:.1f}" fill="{EMERALD}" fill-opacity="0.14" '
        f'stroke="{EMERALD}" stroke-width="2.0"/>'
    )
    for i in range(1, nx_s):
        lx = sx0 + i * dx_s
        svg.add(f'<line x1="{lx:.1f}" y1="{sy0:.1f}" x2="{lx:.1f}" y2="{sy0 + sh:.1f}" stroke="{EMERALD}" stroke-width="0.8" stroke-opacity="0.6"/>')
    for j in range(1, ny_s):
        ly = sy0 + j * dy_s
        svg.add(f'<line x1="{sx0:.1f}" y1="{ly:.1f}" x2="{sx0 + sw:.1f}" y2="{ly:.1f}" stroke="{EMERALD}" stroke-width="0.8" stroke-opacity="0.6"/>')

    # Draw subtle shift vectors at parent & subgrid nodes to evoke a real horizontal shift field
    for i in range(nx_p + 1):
        for j in range(ny_p + 1):
            nx = px0 + i * dx_p
            ny = py0 + j * dy_p
            if sx0 - 1 <= nx <= sx0 + sw + 1 and sy0 - 1 <= ny <= sy0 + sh + 1:
                continue
            vx = 9.0 + 1.2 * i
            vy = -6.0 - 0.8 * j
            svg.add(
                f'<line x1="{nx:.1f}" y1="{ny:.1f}" x2="{nx + vx:.1f}" y2="{ny + vy:.1f}" '
                f'stroke="{CYAN}" stroke-width="1.1" stroke-opacity="0.55" marker-end="url(#arrowCyan)"/>'
            )

    # Highlight one fine cell inside SUBGRID_A enclosing Point P1 (bilinear 4-node interpolation!)
    c_i, c_j = 3, 1
    cx0, cy0 = sx0 + c_i * dx_s, sy0 + c_j * dy_s
    svg.add(
        f'<rect x="{cx0:.1f}" y="{cy0:.1f}" width="{dx_s:.1f}" height="{dy_s:.1f}" '
        f'fill="{AMBER}" fill-opacity="0.22" stroke="{AMBER}" stroke-width="1.6"/>'
    )
    p1x, p1y = cx0 + dx_s * 0.62, cy0 + dy_s * 0.42
    for corner_x, corner_y in ((cx0, cy0), (cx0 + dx_s, cy0), (cx0, cy0 + dy_s), (cx0 + dx_s, cy0 + dy_s)):
        svg.add(f'<circle cx="{corner_x:.1f}" cy="{corner_y:.1f}" r="3" fill="{EMERALD}"/>')
        svg.add(
            f'<line x1="{corner_x:.1f}" y1="{corner_y:.1f}" x2="{p1x:.1f}" y2="{p1y:.1f}" '
            f'stroke="{AMBER}" stroke-width="1.0" stroke-dasharray="2 2"/>'
        )
    svg.add(f'<circle cx="{p1x:.1f}" cy="{p1y:.1f}" r="4.5" fill="{AMBER}" stroke="{BG}" stroke-width="1.4"/>')
    svg.tag(p1x - 10, p1y + 32, "P1: deepest subgrid (bilinear)", 9.5, EMERALD, 700, "middle", border=EMERALD)

    # Point P2 in PARENT outside SUBGRID_A
    p2x, p2y = px0 + dx_p * 1.15, py0 + dy_p * 2.55
    svg.add(f'<circle cx="{p2x:.1f}" cy="{p2y:.1f}" r="4.5" fill="{CYAN}" stroke="{BG}" stroke-width="1.4"/>')
    svg.tag(p2x + 12, p2y + 20, "P2: parent grid shift", 9.5, CYAN, 700, "middle", border=CYAN)

    # Point P3 outside all subgrids -> rejected!
    p3x, p3y = px0 + pw + 48, py0 + ph * 0.48
    svg.add(f'<circle cx="{p3x:.1f}" cy="{p3y:.1f}" r="4.5" fill="{ROSE}" stroke="{BG}" stroke-width="1.4"/>')
    svg.tag(p3x - 8, p3y + 22, "P3: rejected", 9.5, ROSE, 700, "middle", border=ROSE)
    svg.text(p3x - 8, p3y + 36, "(outside grid)", 9, ROSE, 600, "middle")

    # Grid labels (placed cleanly in open cells above subgrid)
    svg.tag(px0 + 62, py0 + 18, "PARENT GRID", 9.5, CYAN, 700, "middle", mono=True, border=CYAN)
    svg.tag(sx0 + 64, sy0 - 9, "NESTED SUBGRID", 9.5, EMERALD, 700, "middle", mono=True, border=EMERALD)

    svg.text(
        x0 + 24,
        gy + gh + 26,
        "Subgrid edges are inclusive; longitudes wrap ±360° so grids past 180°W work.",
        11.2,
        MUTED,
        500,
    )
    svg.text(
        x0 + 24,
        gy + gh + 46,
        f"Tested against PROJ 9.8.1 to {code('1 mm', EMERALD)} on geographic &amp; transverse Mercator inputs.",
        11.2,
        MUTED,
        500,
    )

    # ---- Right card: Validation, Inverse & Safety Pipeline
    x1, rw = 615, 405
    svg.card(
        x1,
        top,
        rw,
        ch,
        "PURE-RUST VALIDATION & SAFETY",
        AMBER,
        "No implicit downloads or fallbacks",
        "explicit local .gsb file, immutable per-transform ownership",
    )

    steps = [
        (
            CYAN,
            "1. Pre-scan header &amp; ellipsoid check",
            "Validates byte order, ≤ 2²⁴ nodes (128 MiB),",
            "MAJOR_F/MINOR_F ≤ 0.1 m, target = WGS84/GRS80.",
        ),
        (
            EMERALD,
            "2. Forward shift (pure Rust)",
            "Inverse-project on source ellipsoid → bilinear",
            "NTv2 arc-second shift → target taken as WGS84.",
        ),
        (
            AMBER,
            "3. Inverse shift (transfer modes)",
            "Fixed-point iteration (≤ 20 steps, 1e-11° tol.);",
            "non-convergence or exit from grid fails cleanly.",
        ),
        (
            ROSE,
            "4. Fail-open pruning &amp; fingerprints",
            "Bbox pruning fails open; transfer blocks widen by",
            "max shift; grid digest enters partition fingerprint.",
        ),
    ]
    bx2, bw2 = x1 + 20, rw - 40
    for i, (col, head, l1, l2) in enumerate(steps):
        sy = top + 98 + i * 86
        svg.add(
            f'<rect x="{bx2}" y="{sy}" width="{bw2}" height="74" rx="8" fill="{BG}" stroke="{col}" stroke-width="1.2"/>'
        )
        svg.text(bx2 + 14, sy + 21, head, 11, col, 700)
        svg.text(bx2 + 14, sy + 41, l1, 10.6, TEXT, 500)
        svg.text(bx2 + 14, sy + 58, l2, 10.6, MUTED, 500)

    svg.save("ntv2_nested_subgrids.svg")


# -------------------------------------- figure 6: COG overview selection


def cog_overview_selection() -> None:
    """COG internal overview pyramid (IFD 0..3) vs target cell area under --overview auto."""
    W, H = 1040, 490
    svg = Svg(
        W,
        H,
        "Automatic COG overview selection: choosing the coarsest internal TIFF IFD whose pixel area fits inside the target DGGS cell",
    )

    top, ch = 18, 454

    # ---- Left card: IFD 0..3 overview ladder vs target cell size
    x0, lw = 20, 585
    svg.card(
        x0,
        top,
        lw,
        ch,
        "COG INTERNAL PYRAMID · --overview auto",
        CYAN,
        "Coarsest overview pixel ≤ target cell area",
        "example: 30 m native COG scanned onto a ~28,000 m² cell (~180 m across)",
    )

    levels = [
        ("IFD 0 (native)", "30 m · 900 m²", 10.0, "100% I/O", "skipped (finer than needed)", MUTED, False),
        ("IFD 1 (2×)", "60 m · 3,600 m²", 18.0, "25% I/O", "skipped (finer than needed)", MUTED, False),
        ("IFD 2 (4×)", "120 m · 14,400 m²", 32.0, "6.25% I/O", "SELECTED (coarsest ≤ cell)", EMERALD, True),
        ("IFD 3 (8×)", "240 m · 57,600 m²", 52.0, "1.56% I/O", "rejected (pixel &gt; cell)", ROSE, False),
    ]

    bx, bw = x0 + 22, lw - 44
    cell_r = 25.0  # reference target cell hexagon (~43 px flat-to-flat -> represents ~180 m cell)
    for i, (ifd, res_txt, px_sz, io_txt, status, col, is_sel) in enumerate(levels):
        ry = top + 98 + i * 76
        st_w = "1.8" if is_sel else "1.0"
        bg_op = "0.10" if is_sel else "0.0"
        svg.add(
            f'<rect x="{bx}" y="{ry}" width="{bw}" height="64" rx="8" fill="{BG}" stroke="{col if is_sel else EDGE}" stroke-width="{st_w}"/>'
        )
        if is_sel:
            svg.add(
                f'<rect x="{bx}" y="{ry}" width="{bw}" height="64" rx="8" fill="{EMERALD}" fill-opacity="{bg_op}"/>'
            )

        # Left label
        svg.text(bx + 14, ry + 25, ifd, 11.2, col if is_sel else TEXT, 700, mono=True)
        svg.text(bx + 14, ry + 45, res_txt, 10, MUTED, 600, mono=True)

        # Middle visual: overview pixel square overlaid on the SAME target hexagon cell!
        vcx, vcy = bx + 228, ry + 32
        svg.add(
            f'<polygon points="{pts(hexagon(vcx, vcy, cell_r))}" fill="{CYAN}" fill-opacity="0.14" '
            f'stroke="{CYAN}" stroke-width="1.6"/>'
        )
        svg.add(
            f'<rect x="{vcx - px_sz / 2:.1f}" y="{vcy - px_sz / 2:.1f}" width="{px_sz:.1f}" height="{px_sz:.1f}" '
            f'rx="2" fill="{col}" fill-opacity="0.38" stroke="{col}" stroke-width="1.6"/>'
        )

        # Right I/O badge + decision text
        svg.tag(bx + 320, ry + 36, io_txt, 9.8, col if is_sel else TEXT, 700, "middle", mono=True, border=col if is_sel else EDGE)
        svg.text(bx + bw - 14, ry + 36, status, 10.5, col, 700 if is_sel else 500, "end")

    svg.text(
        bx,
        top + ch - 36,
        f"Legend: {code('cyan hex', CYAN)} = target cell (~28,000 m²); coloured square = overview pixel.",
        11,
        MUTED,
        500,
    )
    svg.text(
        bx,
        top + ch - 17,
        "stderr reports the chosen TIFF IFD and dimensions per tile (IFD 0 = native).",
        11,
        MUTED,
        500,
    )

    # ---- Right card: Compatibility & caveats
    x1, rw = 625, 395
    svg.card(
        x1,
        top,
        rw,
        ch,
        "WHEN IT RUNS & TRADE-OFFS",
        AMBER,
        "Fast approximate previews",
        "exact modes automatically stay on native IFD 0",
    )

    bx2, bw2 = x1 + 20, rw - 40
    rules = [
        (
            EMERALD,
            "Supported modes",
            "assign_centers &amp; interpolate read the selected",
            "overview directly (up to 16×–64× less remote I/O).",
        ),
        (
            CYAN,
            "Native-only modes",
            "transfer = overlay &amp; partitioned scans always",
            "read native IFD 0 to keep exact area &amp; plans.",
        ),
        (
            AMBER,
            "Auto resolution &amp; masks",
            "resolutions = auto &amp; transfer = auto measure",
            "native pixels first; masked base needs mask IFD.",
        ),
        (
            ROSE,
            "Approximation caveat",
            "Each overview pixel counts as 1 observation;",
            "categorical previews need nearest/mode overviews.",
        ),
    ]
    for i, (col, head, l1, l2) in enumerate(rules):
        sy = top + 98 + i * 84
        svg.add(
            f'<rect x="{bx2}" y="{sy}" width="{bw2}" height="72" rx="8" fill="{BG}" stroke="{col}" stroke-width="1.2"/>'
        )
        svg.text(bx2 + 14, sy + 20, head, 11, col, 700)
        svg.text(bx2 + 14, sy + 40, l1, 10.5, TEXT, 500)
        svg.text(bx2 + 14, sy + 57, l2, 10.5, MUTED, 500)

    svg.save("cog_overview_selection.svg")


def main() -> None:
    latitudinal_pixel_area()
    categorical_metrics_layouts()
    histograms_and_nodata()
    multiband_and_spectral()
    ntv2_nested_subgrids()
    cog_overview_selection()


if __name__ == "__main__":
    main()
