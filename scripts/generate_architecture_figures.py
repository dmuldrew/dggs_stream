#!/usr/bin/env python3
"""Generate architecture and distributed-execution illustrations under ``assets/``.

Complements ``scripts/generate_transfer_figures.py`` using the same dark-slate palette,
typography, and computed-geometry style. Run from the repository root::

    python3 scripts/generate_architecture_figures.py

Writes:
  - ``assets/horizon_eviction.svg`` (docs/engineering.md)
  - ``assets/mosaic_overlap_rules.svg`` (docs/engineering.md)
  - ``assets/partitioned_shuffle.svg`` (docs/engines/spark.md, docs/engines/core.md)
  - ``assets/raster_layout_locality.svg`` (docs/optimal-raster-format.md, docs/engineering.md)
"""

from __future__ import annotations

import math
import xml.etree.ElementTree as ET
from pathlib import Path

ASSETS = Path(__file__).resolve().parent.parent / "assets"

# Palette shared with assets/sampling_patterns.svg and generate_transfer_figures.py.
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


def hexagon(cx: float, cy: float, r: float) -> list[tuple[float, float]]:
    """Pointy-top hexagon with circumradius ``r``."""
    return [
        (
            cx + r * math.cos(math.radians(90 + 60 * k)),
            cy + r * math.sin(math.radians(90 + 60 * k)),
        )
        for k in range(6)
    ]


def hex_grid_centers(
    x0: float, y0: float, x1: float, y1: float, r: float
) -> list[tuple[float, float]]:
    """Pointy-top hex grid centers covering ``[x0, x1] x [y0, y1]``."""
    dx = math.sqrt(3) * r
    dy = 1.5 * r
    centers: list[tuple[float, float]] = []
    row = 0
    y = y0 - dy
    while y <= y1 + dy:
        x_start = x0 - dx + (0.5 * dx if row % 2 else 0.0)
        x = x_start
        while x <= x1 + dx:
            centers.append((x, y))
            x += dx
        y += dy
        row += 1
    return centers


def poly_bbox(poly: list[tuple[float, float]]) -> tuple[float, float, float, float]:
    xs = [p[0] for p in poly]
    ys = [p[1] for p in poly]
    return min(xs), min(ys), max(xs), max(ys)


def point_in_poly(x: float, y: float, poly: list[tuple[float, float]]) -> bool:
    """Ray-casting point-in-polygon test."""
    inside = False
    n = len(poly)
    for i in range(n):
        x1, y1 = poly[i]
        x2, y2 = poly[(i + 1) % n]
        if (y1 > y) != (y2 > y):
            x_int = x1 + (y - y1) * (x2 - x1) / (y2 - y1)
            if x < x_int:
                inside = not inside
    return inside


def albers_epsg5070_forward(lon_deg: float, lat_deg: float) -> tuple[float, float]:
    """Spherical-ellipsoid Albers Equal-Area Conic matching EPSG:5070 CONUS parameters.

    Standard parallels 29.5 N and 45.5 N, origin 23 N, central meridian 96 W.
    Returns ``(x_km, y_km)`` where ``+x`` is east and ``+y`` is north.
    """
    r_km = 6371.0088
    phi1 = math.radians(29.5)
    phi2 = math.radians(45.5)
    phi0 = math.radians(23.0)
    lam0 = math.radians(-96.0)
    n = 0.5 * (math.sin(phi1) + math.sin(phi2))
    c = math.cos(phi1) ** 2 + 2.0 * n * math.sin(phi1)
    rho0 = r_km * math.sqrt(c - 2.0 * n * math.sin(phi0)) / n

    phi = math.radians(lat_deg)
    lam = math.radians(lon_deg)
    theta = n * (lam - lam0)
    rho = r_km * math.sqrt(c - 2.0 * n * math.sin(phi)) / n
    x = rho * math.sin(theta)
    y = rho0 - rho * math.cos(theta)
    return x, y


def albers_epsg5070_inverse(x_km: float, y_km: float) -> tuple[float, float]:
    """Inverse of ``albers_epsg5070_forward`` returning ``(lon_deg, lat_deg)``."""
    r_km = 6371.0088
    phi1 = math.radians(29.5)
    phi2 = math.radians(45.5)
    phi0 = math.radians(23.0)
    lam0 = math.radians(-96.0)
    n = 0.5 * (math.sin(phi1) + math.sin(phi2))
    c = math.cos(phi1) ** 2 + 2.0 * n * math.sin(phi1)
    rho0 = r_km * math.sqrt(c - 2.0 * n * math.sin(phi0)) / n

    dy = rho0 - y_km
    rho = math.hypot(x_km, dy)
    theta = math.atan2(x_km, dy)
    sin_phi = (c - (rho * n / r_km) ** 2) / (2.0 * n)
    sin_phi = max(-1.0, min(1.0, sin_phi))
    lat = math.degrees(math.asin(sin_phi))
    lon = math.degrees(lam0 + theta / n)
    return lon, lat


# ------------------------------------------------------------------------------- SVG


def pts(poly: list[tuple[float, float]]) -> str:
    return " ".join(f"{x:.2f},{y:.2f}" for x, y in poly)


def esc(s: str) -> str:
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def code(s: str, color: str = CYAN) -> str:
    return f'<tspan font-family="{MONO}" fill="{color}">{esc(s)}</tspan>'


class Svg:
    """Shared SVG canvas matching ``generate_transfer_figures.py``."""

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
            '<feMorphology in="SourceAlpha" operator="dilate" radius="1.4" result="wide"/>'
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
            '<marker id="arrowMuted" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">'
            f'<path d="M 0 1 L 10 5 L 0 9 z" fill="{MUTED}"/></marker>',
            '<pattern id="hatchMuted" width="8" height="8" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">'
            f'<line x1="0" y1="0" x2="0" y2="8" stroke="{MUTED}" stroke-width="1.5" stroke-opacity="0.32"/>'
            "</pattern>",
            '<pattern id="hatchRose" width="8" height="8" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">'
            f'<line x1="0" y1="0" x2="0" y2="8" stroke="{ROSE}" stroke-width="1.6" stroke-opacity="0.45"/>'
            "</pattern>",
            '<pattern id="hatchDual" width="9" height="9" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">'
            f'<rect width="9" height="9" fill="{EMERALD}" fill-opacity="0.16"/>'
            f'<line x1="0" y1="0" x2="0" y2="9" stroke="{CYAN}" stroke-width="2.2" stroke-opacity="0.55"/>'
            f'<line x1="4.5" y1="0" x2="4.5" y2="9" stroke="{AMBER}" stroke-width="2.2" stroke-opacity="0.55"/>'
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
        italic: bool = False,
    ) -> None:
        fam = f' font-family="{MONO}"' if mono else ""
        it = ' font-style="italic"' if italic else ""
        self.add(
            f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size}" font-weight="{weight}" fill="{fill}" '
            f'text-anchor="{anchor}"{fam}{it}>{s}</text>'
        )

    def tag(
        self,
        x: float,
        y: float,
        s: str,
        size: float = 10.5,
        fill: str = TEXT,
        weight: int = 700,
        anchor: str = "middle",
        mono: bool = False,
        border: str | None = None,
    ) -> None:
        char_w = 0.65 if mono else 0.58
        w = char_w * size * len(s) + 12
        h = size + 7
        left = {"middle": x - w / 2, "end": x - w + 5}.get(anchor, x - 5)
        st = f' stroke="{border}" stroke-width="1"' if border else f' stroke="{EDGE}" stroke-width="0.8"'
        self.add(
            f'<rect x="{left:.1f}" y="{y - size - 1.5:.1f}" width="{w:.1f}" height="{h:.1f}" rx="4" '
            f'fill="{BG}" fill-opacity="0.9"{st}/>'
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
        bw = 6.9 * len(badge) + 18
        self.add(
            f'<rect x="{x + 16}" y="{y + 14}" width="{bw:.0f}" height="22" rx="6" fill="{badge_color}" '
            f'fill-opacity="0.18" stroke="{badge_color}" stroke-width="1"/>'
        )
        self.text(x + 16 + bw / 2, y + 29, esc(badge), 10.5, badge_color, 700, "middle")
        self.text(x + 16, y + 58, title, 16, TEXT, 700)
        self.text(x + 16, y + 77, subtitle, 12, MUTED, 500)

    def lines(
        self,
        x: float,
        y: float,
        rows: list[str],
        size: float = 12,
        gap: float = 17,
        fill: str = MUTED,
    ) -> None:
        for i, row in enumerate(rows):
            self.text(x, y + i * gap, row, size, fill, 500)

    def save(self, name: str) -> None:
        self.add("</svg>")
        content = "\n".join(self.parts) + "\n"
        # Fail fast if any unescaped XML character crept into an SVG.
        ET.fromstring(content)
        (ASSETS / name).write_text(content, encoding="utf-8")
        print(f"wrote assets/{name}")


# --------------------------------------------------------- figure 1: horizon eviction


def horizon_eviction() -> None:
    """North-up latitude horizon eviction vs. curved EPSG:5070 Albers row-space eviction."""
    W, H = 1040, 585
    svg = Svg(
        W,
        H,
        "Southernmost scan-line horizon eviction on WGS84 versus curved EPSG:5070 Albers rows",
    )

    top, cw, ch = 18, 490, 505

    # ---- Left card: North-up WGS84 / Web Mercator
    x0 = 20
    svg.card(
        x0,
        top,
        cw,
        ch,
        "NORTH-UP WGS84 / WEB MERCATOR",
        CYAN,
        "Latitude horizon: Lat_south &gt; Lat_horizon",
        "rows follow parallels, so cells seal immediately behind the scan",
    )

    bx, by, bw, bh = x0 + 24, top + 98, cw - 48, 290
    svg.clip_rect("clipWgs", bx, by, bw, bh, rx=8)
    svg.add(
        f'<rect x="{bx}" y="{by}" width="{bw}" height="{bh}" rx="8" fill="{BG}" stroke="{EDGE}" stroke-width="1.2"/>'
    )

    # 8 raster strips (chunks), rows 0..4 scanned, 5..7 unread
    n_strips = 8
    sh = bh / n_strips
    horizon_y = by + 5 * sh  # boundary between strip 4 (scanned) and strip 5 (remaining)

    svg.add('<g clip-path="url(#clipWgs)">')
    for i in range(n_strips):
        sy = by + i * sh
        is_unread = i >= 5
        fill_col = "#162235" if is_unread else "#17253a"
        op = "0.95" if is_unread else "0.55"
        svg.add(
            f'<rect x="{bx}" y="{sy:.1f}" width="{bw}" height="{sh:.1f}" '
            f'fill="{fill_col}" fill-opacity="{op}" stroke="{GRID}" stroke-width="0.9"/>'
        )
        label_col = MUTED if is_unread else "#64748b"
        svg.text(bx + 8, sy + 14, f"chunk {i}", 9.5, label_col, 600, mono=True)

    # Hex grid overlaid on the scan area
    r = 25.0
    centers = hex_grid_centers(bx + 18, by + 16, bx + bw - 18, by + bh - 10, r)
    demo_evicted = None
    demo_active = None

    for cx, cy in centers:
        poly = hexagon(cx, cy, r)
        _, y_min, _, y_max = poly_bbox(poly)
        if y_max < by + 4 or y_min > by + bh - 4:
            continue
        if cx < bx + 12 or cx > bx + bw - 12:
            continue
        if y_max < horizon_y - 1.5:
            # Certified south bound is strictly north of remaining chunks -> evicted
            svg.add(
                f'<polygon points="{pts(poly)}" fill="{EMERALD}" fill-opacity="0.22" '
                f'stroke="{EMERALD}" stroke-width="1.8" stroke-linejoin="round"/>'
            )
            if demo_evicted is None and abs(cx - (bx + bw * 0.62)) < 28 and horizon_y - y_max < 36:
                demo_evicted = (cx, cy, y_max)
        elif y_min < horizon_y - 1.5:
            # Touched scanned chunks, but south edge reaches into unread chunks -> active frontier
            svg.add(
                f'<polygon class="cell" points="{pts(poly)}" fill="{AMBER}" fill-opacity="0.28" '
                f'stroke="{AMBER}" stroke-width="2.2"/>'
            )
            if demo_active is None and abs(cx - (bx + bw * 0.36)) < 28:
                demo_active = (cx, cy, y_max)
        else:
            # Entirely in unread chunks
            svg.add(
                f'<polygon points="{pts(poly)}" fill="none" stroke="{GRID}" '
                f'stroke-width="1.0" stroke-opacity="0.45" stroke-dasharray="3 3"/>'
            )

    # Scan horizon line
    svg.add(
        f'<line x1="{bx}" y1="{horizon_y:.1f}" x2="{bx + bw}" y2="{horizon_y:.1f}" '
        f'stroke="{CYAN}" stroke-width="2.6" stroke-dasharray="7 4"/>'
    )

    # Downward scan direction arrow on the right edge
    ax = bx + bw - 22
    svg.add(
        f'<line x1="{ax}" y1="{by + 20}" x2="{ax}" y2="{horizon_y - 10:.1f}" '
        f'stroke="{CYAN}" stroke-width="2" marker-end="url(#arrowCyan)"/>'
    )
    svg.tag(ax - 36, by + 30, "scan N→S", 10, CYAN, 700, "middle")

    # Highlight south bound of one active cell dipping below horizon
    if demo_active is not None:
        cx, cy, ymax = demo_active
        svg.add(
            f'<circle cx="{cx:.1f}" cy="{ymax:.1f}" r="3.5" fill="{AMBER}" stroke="{BG}" stroke-width="1.2"/>'
        )
        svg.tag(cx, ymax + 16, "Lat_south ≤ horizon (keep)", 10, AMBER, 700, "middle", border=AMBER)

    # Highlight south bound of one evicted cell safely above horizon
    if demo_evicted is not None:
        cx, cy, ymax = demo_evicted
        svg.add(
            f'<circle cx="{cx:.1f}" cy="{ymax:.1f}" r="3.5" fill="{EMERALD}" stroke="{BG}" stroke-width="1.2"/>'
        )
        svg.tag(cx, cy - 2, "Lat_south > horizon", 10, EMERALD, 700, "middle", border=EMERALD)

    svg.tag(bx + bw - 92, horizon_y - 8, "Lat_horizon (max north left)", 10, CYAN, 700, "middle", border=CYAN)
    svg.text(bx + bw / 2, by + bh - 12, "unread chunks (not yet decoded)", 11, MUTED, 600, "middle")
    svg.add("</g>")

    # Left card footer text
    svg.lines(
        x0 + 24,
        by + bh + 26,
        [
            f"Active map holds only the thin {code('1-cell frontier', AMBER)} crossing the scan line.",
            f"Cells with {code('Lat_south > Lat_horizon', EMERALD)} seal and free RAM at once.",
            "Bounding the frontier keeps aggregation within the 64 MiB default budget.",
        ],
        size=11.6,
        gap=19,
    )

    # ---- Right card: Curved EPSG:5070 Albers rows
    x1 = 530
    svg.card(
        x1,
        top,
        cw,
        ch,
        "ALBERS EQUAL AREA (EPSG:5070)",
        AMBER,
        "Why curved parallels need row-space eviction",
        "a CONUS raster row sits ~3° further south at its ends than its centre",
    )

    bx2, by2, bw2, bh2 = x1 + 24, top + 98, cw - 48, 290
    svg.clip_rect("clipAlb", bx2, by2, bw2, bh2, rx=8)
    svg.add(
        f'<rect x="{bx2}" y="{by2}" width="{bw2}" height="{bh2}" rx="8" fill="{BG}" stroke="{EDGE}" stroke-width="1.2"/>'
    )

    # Real EPSG:5070 CONUS coordinates: x in [-2350, +2350] km, y in [1050, 3150] km (north at top)
    x_km_min, x_km_max = -2350.0, 2350.0
    y_km_min, y_km_max = 1050.0, 3150.0

    def alb_to_px(x_km: float, y_km: float) -> tuple[float, float]:
        px = bx2 + (x_km - x_km_min) / (x_km_max - x_km_min) * bw2
        py = by2 + (y_km_max - y_km) / (y_km_max - y_km_min) * bh2
        return px, py

    # Current raster scanline row sits at y_scan_km = 2250 km
    y_scan_km = 2250.0
    _, scan_py = alb_to_px(0.0, y_scan_km)
    # Exact latitude at central meridian vs ends of this horizontal row:
    _, lat_center = albers_epsg5070_inverse(0.0, y_scan_km)
    _, lat_edge = albers_epsg5070_inverse(2300.0, y_scan_km)
    lat_drop = lat_center - lat_edge

    # How far south (in y_km) must the scan go at central meridian before its lat drops to lat_edge?
    _, y_release_km = albers_epsg5070_forward(-96.0, lat_edge)
    _, release_py = alb_to_px(0.0, y_release_km)
    rows_waited_30m = round((y_scan_km - y_release_km) * 1000.0 / 30.0)

    svg.add('<g clip-path="url(#clipAlb)">')
    # Background: scanned above scan_py, unread below
    svg.add(
        f'<rect x="{bx2}" y="{by2}" width="{bw2}" height="{scan_py - by2:.1f}" '
        f'fill="#17253a" fill-opacity="0.55"/>'
    )
    svg.add(
        f'<rect x="{bx2}" y="{scan_py:.1f}" width="{bw2}" height="{by2 + bh2 - scan_py:.1f}" '
        f'fill="#162235" fill-opacity="0.95"/>'
    )

    # Faint horizontal raster rows (every 300 km)
    for yk in range(1200, 3100, 260):
        _, py = alb_to_px(0.0, float(yk))
        svg.add(
            f'<line x1="{bx2}" y1="{py:.1f}" x2="{bx2 + bw2}" y2="{py:.1f}" '
            f'stroke="{GRID}" stroke-width="0.8" stroke-opacity="0.55"/>'
        )

    # Draw actual curved parallels of latitude in EPSG:5070 raster space!
    for lat_par in (35, 40, 45):
        curve: list[tuple[float, float]] = []
        for k in range(41):
            lon = -126.0 + 60.0 * k / 40.0
            xk, yk = albers_epsg5070_forward(lon, float(lat_par))
            curve.append(alb_to_px(xk, yk))
        d = "M " + " L ".join(f"{px:.1f},{py:.1f}" for px, py in curve)
        svg.add(
            f'<path d="{d}" fill="none" stroke="{MUTED}" stroke-width="1.1" '
            f'stroke-dasharray="4 4" stroke-opacity="0.55"/>'
        )
        # Place each parallel label in an open spot without colliding with tags
        frac = {45: 0.50, 40: 0.14, 35: 0.28}[lat_par]
        mx, my = curve[int(len(curve) * frac)]
        svg.text(mx, my - 5, f"{lat_par}°N", 9.5, MUTED, 600, "middle")

    # Highlight the critical parallel lat = lat_center (the latitude horizon!)
    crit_curve: list[tuple[float, float]] = []
    for k in range(51):
        lon = -128.0 + 64.0 * k / 50.0
        xk, yk = albers_epsg5070_forward(lon, lat_center)
        crit_curve.append(alb_to_px(xk, yk))

    # Shade the "trapped under latitude eviction" pockets above scan_py where lat < lat_center.
    # Sample x across [x_km_min, x_km_max] to build the left and right trapped polygons cleanly.
    left_trap = []
    right_trap = []
    for k in range(81):
        xk = x_km_min + (x_km_max - x_km_min) * k / 80.0
        # Find y_km on the lat_center parallel for this x_km:
        # In Albers, rho(lat_center)^2 = x^2 + (rho0 - y)^2 -> y = rho0 - sqrt(rho^2 - x^2)
        r_km = 6371.0088
        phi1, phi2, phi0 = math.radians(29.5), math.radians(45.5), math.radians(23.0)
        n_a = 0.5 * (math.sin(phi1) + math.sin(phi2))
        c_a = math.cos(phi1) ** 2 + 2.0 * n_a * math.sin(phi1)
        rho0 = r_km * math.sqrt(c_a - 2.0 * n_a * math.sin(phi0)) / n_a
        rho_c = r_km * math.sqrt(c_a - 2.0 * n_a * math.sin(math.radians(lat_center))) / n_a
        if abs(xk) < rho_c:
            y_par = rho0 - math.sqrt(rho_c * rho_c - xk * xk)
            px, py = alb_to_px(xk, y_par)
            if xk < 0:
                left_trap.append((px, py))
            elif xk > 0:
                right_trap.append((px, py))

    # Shade trapped regions (between y_par curve and horizontal scan_py)
    if left_trap:
        poly_l = left_trap + [(alb_to_px(0.0, y_scan_km)[0], scan_py), (bx2, scan_py)]
        svg.add(
            f'<polygon points="{pts(poly_l)}" fill="{ROSE}" fill-opacity="0.22"/>'
        )
    if right_trap:
        poly_r = [(alb_to_px(0.0, y_scan_km)[0], scan_py)] + right_trap + [(bx2 + bw2, scan_py)]
        svg.add(
            f'<polygon points="{pts(poly_r)}" fill="{ROSE}" fill-opacity="0.22"/>'
        )

    # Draw representative scanned cells in the Albers raster to show trapped vs evicted
    r2 = 16.0
    for cx, cy in hex_grid_centers(bx2 + 16, by2 + 18, bx2 + bw2 - 16, scan_py + 2, r2):
        poly = hexagon(cx, cy, r2)
        _, ymin, _, ymax = poly_bbox(poly)
        if ymin < by2 + 4 or ymax > scan_py - 2:
            continue
        # Convert cell's southmost pixel back to Albers coords to check its latitude
        xk = x_km_min + (cx - bx2) / bw2 * (x_km_max - x_km_min)
        yk = y_km_max - (ymax - by2) / bh2 * (y_km_max - y_km_min)
        _, cell_south_lat = albers_epsg5070_inverse(xk, yk)
        if cell_south_lat < lat_center:
            # Trapped under latitude rule, but evicted immediately under row-space rule!
            svg.add(
                f'<polygon points="{pts(poly)}" fill="{ROSE}" fill-opacity="0.26" '
                f'stroke="{ROSE}" stroke-width="1.5" stroke-linejoin="round"/>'
            )
        else:
            svg.add(
                f'<polygon points="{pts(poly)}" fill="{EMERALD}" fill-opacity="0.18" '
                f'stroke="{EMERALD}" stroke-width="1.4" stroke-linejoin="round"/>'
            )

    # Draw the critical lat_center curve
    d_crit = "M " + " L ".join(f"{px:.1f},{py:.1f}" for px, py in crit_curve)
    svg.add(f'<path d="{d_crit}" fill="none" stroke="{ROSE}" stroke-width="2.2" stroke-dasharray="6 3"/>')

    # Draw the horizontal raster row scanline (row-space horizon)
    svg.add(
        f'<line x1="{bx2}" y1="{scan_py:.1f}" x2="{bx2 + bw2}" y2="{scan_py:.1f}" '
        f'stroke="{EMERALD}" stroke-width="2.6"/>'
    )

    # Mark the release row where latitude eviction would finally free the edge cells
    svg.add(
        f'<line x1="{bx2}" y1="{release_py:.1f}" x2="{bx2 + bw2}" y2="{release_py:.1f}" '
        f'stroke="{ROSE}" stroke-width="1.4" stroke-dasharray="4 4" stroke-opacity="0.8"/>'
    )
    # Vertical wait-distance bracket on right side
    brx = bx2 + bw2 - 22
    svg.add(
        f'<line x1="{brx}" y1="{scan_py + 4:.1f}" x2="{brx}" y2="{release_py - 4:.1f}" '
        f'stroke="{ROSE}" stroke-width="1.8" marker-start="url(#arrowRose)" marker-end="url(#arrowRose)"/>'
    )

    # Annotations (clean, non-overlapping)
    cx_mid = bx2 + bw2 / 2
    svg.tag(cx_mid, scan_py - 8, f"row horizon (centre {lat_center:.1f}°N)", 10, EMERALD, 700, "middle", border=EMERALD)
    svg.tag(bx2 + 70, scan_py - 34, f"ends {lat_edge:.1f}°N (−{lat_drop:.1f}°)", 9.5, ROSE, 700, "middle", border=ROSE)
    svg.tag(bx2 + bw2 - 74, scan_py - 34, "trapped by lat rule", 9.5, ROSE, 700, "middle", border=ROSE)
    svg.tag(
        cx_mid - 14,
        (scan_py + release_py) / 2 + 4,
        f"lat rule waits ~{rows_waited_30m:,} rows (30 m) → spills",
        10,
        ROSE,
        700,
        "middle",
        border=ROSE,
    )
    svg.tag(cx_mid, by2 + 22, "sealed under both rules", 10, EMERALD, 700, "middle", border=EMERALD)
    svg.add("</g>")

    svg.lines(
        x1 + 24,
        by2 + bh2 + 26,
        [
            f"Under a latitude rule, {code('east/west cells', ROSE)} wait ~{rows_waited_30m:,} rows for the centre.",
            f"Single-CRS Albers uses {code('eviction_space', EMERALD)} to key cells by certified max row.",
            "Every cell above the horizontal row horizon seals on time — no budget spill.",
        ],
        size=11.6,
        gap=19,
    )

    # Bottom legend strip
    ly = top + ch + 22
    items = [
        (EMERALD, "Evicted &amp; emitted (RAM freed)"),
        (AMBER, "Active frontier (straddling horizon)"),
        (ROSE, "Trapped by lat rule on Albers"),
        (CYAN, "Current scan horizon"),
    ]
    lx = 24
    for col, label in items:
        svg.add(
            f'<rect x="{lx}" y="{ly}" width="14" height="14" rx="3" fill="{col}" '
            f'fill-opacity="0.35" stroke="{col}" stroke-width="1.6"/>'
        )
        svg.text(lx + 20, ly + 11.5, label, 11.5, MUTED, 600)
        plain_len = len(label.replace("&amp;", "&"))
        lx += 6.6 * plain_len + 40

    svg.save("horizon_eviction.svg")


# --------------------------------------------------------- figure 2: mosaic overlap rules


def mosaic_overlap_rules() -> None:
    """Pixel ownership across two overlapping mosaic tiles under cutline, first and average."""
    W, H = 1040, 540
    svg = Svg(
        W,
        H,
        "Multi-file raster mosaic overlap rules: cutline Voronoi bisector, first and average",
    )

    cw, ch, top = 320, 445, 18
    gap = 20

    # Pixel grid coordinates inside each panel: 14 cols x 10 rows of 18 px
    p = 18.0
    cols, rows = 14, 10
    gw, gh = cols * p, rows * p  # 252 x 180

    # Two overlapping tiles (in pixel indices):
    # Tile A: cols [0..9), rows [0..8)   -> center (4.5, 4.0)
    # Tile B: cols [5..14), rows [2..10) -> center (9.5, 6.0)
    # Overlap: cols [5..9), rows [2..8) (4 x 6 = 24 pixels)
    ax0, ay0, ax1, ay1 = 0, 0, 9, 8
    bx0, by0, bx1, by1 = 5, 2, 14, 10
    ca = ((ax0 + ax1) / 2.0, (ay0 + ay1) / 2.0)  # (4.5, 4.0)
    cb = ((bx0 + bx1) / 2.0, (by0 + by1) / 2.0)  # (9.5, 6.0)

    def in_a(i: int, j: int) -> bool:
        return ax0 <= i < ax1 and ay0 <= j < ay1

    def in_b(i: int, j: int) -> bool:
        return bx0 <= i < bx1 and by0 <= j < by1

    # Count overlap ownership under cutline for computed subtitle/labels
    cut_a = cut_b = overlap_n = 0
    for j in range(rows):
        for i in range(cols):
            if in_a(i, j) and in_b(i, j):
                overlap_n += 1
                px, py = i + 0.5, j + 0.5
                da = (px - ca[0]) ** 2 + (py - ca[1]) ** 2
                db = (px - cb[0]) ** 2 + (py - cb[1]) ** 2
                if da <= db:
                    cut_a += 1
                else:
                    cut_b += 1

    # Perpendicular bisector line between ca and cb, clipped to grid box [0, cols] x [0, rows]
    mx, my = (ca[0] + cb[0]) / 2.0, (ca[1] + cb[1]) / 2.0  # (7.0, 5.0)
    dx, dy = cb[0] - ca[0], cb[1] - ca[1]  # (5.0, 2.0)
    # Bisector: dx*(x - mx) + dy*(y - my) = 0 -> x = mx - (dy/dx)*(y - my)
    bis_y0, bis_y1 = 0.0, float(rows)
    bis_x0 = mx - (dy / dx) * (bis_y0 - my)
    bis_x1 = mx - (dy / dx) * (bis_y1 - my)

    modes = [
        (
            "cutline",
            "DEFAULT",
            CYAN,
            "cutline (Voronoi bisector)",
            "each overlap pixel goes to its nearest tile centre",
            [
                f"{overlap_n} overlap px split evenly: {code(f'{cut_a} → A', CYAN)}, {code(f'{cut_b} → B', AMBER)}.",
                "Zero double-counting; seam stays away from",
                "distorted tile margins (ideal for imagery).",
            ],
        ),
        (
            "first",
            "PAINTER'S ORDER",
            VIOLET,
            "first (file-list precedence)",
            "earlier tile in the list owns the whole overlap",
            [
                f"Tile A claims all {code(f'{overlap_n} overlap px', CYAN)}; B's are skipped.",
                "Zero double-counting with deterministic priority.",
                "Best when newer or cloud-free scenes go first.",
            ],
        ),
        (
            "average",
            "MULTI-OBSERVATION",
            EMERALD,
            "average (blend overlaps)",
            "every overlapping tile contributes its pixels",
            [
                f"All {code(f'{overlap_n} overlap px', EMERALD)} contribute twice (A + B).",
                "Running mean blends repeated observations;",
                f"{code('count', EMERALD)} reflects total pixel observations.",
            ],
        ),
    ]

    for idx, (mode, badge, bcol, title, sub, footer) in enumerate(modes):
        x0 = 20 + idx * (cw + gap)
        svg.card(x0, top, cw, ch, badge, bcol, title, sub)

        ox = x0 + (cw - gw) / 2.0
        oy = top + 112

        # Draw subtle background
        svg.add(
            f'<rect x="{ox - 6:.1f}" y="{oy - 6:.1f}" width="{gw + 12:.1f}" height="{gh + 12:.1f}" '
            f'rx="8" fill="{BG}" stroke="{EDGE}" stroke-width="1"/>'
        )

        # Draw pixels colored by ownership
        for j in range(rows):
            for i in range(cols):
                a = in_a(i, j)
                b = in_b(i, j)
                if not a and not b:
                    continue
                px_x = ox + i * p
                px_y = oy + j * p
                if a and not b:
                    fill, op = CYAN, 0.25
                elif b and not a:
                    fill, op = AMBER, 0.25
                else:
                    # Overlap pixel
                    if mode == "cutline":
                        da = (i + 0.5 - ca[0]) ** 2 + (j + 0.5 - ca[1]) ** 2
                        db = (i + 0.5 - cb[0]) ** 2 + (j + 0.5 - cb[1]) ** 2
                        fill, op = (CYAN, 0.48) if da <= db else (AMBER, 0.48)
                    elif mode == "first":
                        fill, op = CYAN, 0.48
                    else:
                        fill, op = "url(#hatchDual)", 1.0

                svg.add(
                    f'<rect x="{px_x:.1f}" y="{px_y:.1f}" width="{p:.1f}" height="{p:.1f}" '
                    f'fill="{fill}" fill-opacity="{op}" stroke="{GRID}" stroke-width="0.7"/>'
                )

        # Tile A outline (cyan) and Tile B outline (amber)
        svg.add(
            f'<rect x="{ox + ax0 * p:.1f}" y="{oy + ay0 * p:.1f}" '
            f'width="{(ax1 - ax0) * p:.1f}" height="{(ay1 - ay0) * p:.1f}" '
            f'fill="none" stroke="{CYAN}" stroke-width="2.2" rx="2"/>'
        )
        svg.add(
            f'<rect x="{ox + bx0 * p:.1f}" y="{oy + by0 * p:.1f}" '
            f'width="{(bx1 - bx0) * p:.1f}" height="{(by1 - by0) * p:.1f}" '
            f'fill="none" stroke="{AMBER}" stroke-width="2.2" rx="2"/>'
        )

        # Tile labels in non-overlapping corners
        svg.tag(ox + 28, oy + 18, "Tile A", 10, CYAN, 700, "middle", border=CYAN)
        svg.tag(ox + gw - 28, oy + gh - 10, "Tile B", 10, AMBER, 700, "middle", border=AMBER)

        if mode == "cutline":
            # Draw tile centers and Voronoi perpendicular bisector
            cax, cay = ox + ca[0] * p, oy + ca[1] * p
            cbx, cby = ox + cb[0] * p, oy + cb[1] * p
            svg.add(
                f'<line x1="{cax:.1f}" y1="{cay:.1f}" x2="{cbx:.1f}" y2="{cby:.1f}" '
                f'stroke="{MUTED}" stroke-width="1.2" stroke-dasharray="3 3"/>'
            )
            svg.add(
                f'<line x1="{ox + bis_x0 * p:.1f}" y1="{oy + bis_y0 * p:.1f}" '
                f'x2="{ox + bis_x1 * p:.1f}" y2="{oy + bis_y1 * p:.1f}" '
                f'stroke="{TEXT}" stroke-width="2.4" stroke-dasharray="6 3"/>'
            )
            svg.add(f'<circle cx="{cax:.1f}" cy="{cay:.1f}" r="4" fill="{CYAN}" stroke="{BG}" stroke-width="1.5"/>')
            svg.add(f'<circle cx="{cbx:.1f}" cy="{cby:.1f}" r="4" fill="{AMBER}" stroke="{BG}" stroke-width="1.5"/>')
            svg.tag(ox + bis_x0 * p + 2, oy - 12, "Voronoi bisector", 10, TEXT, 700, "middle")
        elif mode == "first":
            # Indicate B's overlap pixels are masked by A
            svg.tag(ox + 7.0 * p, oy + 5.0 * p + 4, "A wins (1st)", 10, CYAN, 700, "middle", border=CYAN)
            svg.tag(ox + gw / 2, oy - 12, "file order: [Tile A, Tile B]", 10, VIOLET, 700, "middle")
        else:
            svg.tag(ox + 7.0 * p, oy + 5.0 * p + 4, "A + B (×2)", 10, EMERALD, 700, "middle", border=EMERALD)
            svg.tag(ox + gw / 2, oy - 12, "both tiles contribute", 10, EMERALD, 700, "middle")

        # Footer text
        svg.lines(x0 + 18, oy + gh + 32, footer, size=11.5, gap=18)

    # Bottom banner noting globally latitude-interleaved streaming
    by_bar = top + ch + 18
    svg.add(
        f'<rect x="20" y="{by_bar}" width="{W - 40}" height="42" rx="10" fill="{CARD}" '
        f'stroke="{EDGE}" stroke-width="1.2"/>'
    )
    svg.text(
        38,
        by_bar + 25,
        f"Streaming order: {code('PrefetchedMosaicReader', CYAN)} interleaves chunks from all tiles "
        f"North → South, preserving horizon eviction across the whole mosaic.",
        11.8,
        MUTED,
        500,
    )

    svg.save("mosaic_overlap_rules.svg")


# --------------------------------------------------------- figure 3: partitioned shuffle


def partitioned_shuffle() -> None:
    """Spatial view of partitioned scans: interior cells finalize locally, only seam cells shuffle."""
    W, H = 1040, 560
    svg = Svg(
        W,
        H,
        "Partitioned raster scans: interior cells finalize locally while only seam cells shuffle and merge",
    )

    top = 18
    ch = 524

    # ---- Left card: 2x2 partition grid overlaid with real hexagonal cells
    x0, lw = 20, 565
    svg.card(
        x0,
        top,
        lw,
        ch,
        "SPATIAL PARTITIONING",
        CYAN,
        "Disjoint chunk partitions, thin merge seam",
        "plan_partitions() divides TIFF tiles; interior cells never shuffle",
    )

    gx, gy = x0 + 26, top + 102
    # 12 x 8 TIFF tiles of 42 px -> 504 x 336 (fits cleanly inside lw=565)
    ts = 42.0
    nt_x, nt_y = 12, 8
    gw, gh = nt_x * ts, nt_y * ts  # 504 x 336
    mid_x = gx + (nt_x / 2) * ts
    mid_y = gy + (nt_y / 2) * ts

    svg.clip_rect("clipPart", gx, gy, gw, gh, rx=8)
    svg.add(
        f'<rect x="{gx}" y="{gy}" width="{gw}" height="{gh}" rx="8" fill="{BG}" stroke="{EDGE}" stroke-width="1.2"/>'
    )
    svg.add('<g clip-path="url(#clipPart)">')

    # Subtle tint per partition quadrant
    quads = [
        (gx, gy, gw / 2, gh / 2, CYAN, "Task 0 (P0)"),
        (mid_x, gy, gw / 2, gh / 2, VIOLET, "Task 1 (P1)"),
        (gx, mid_y, gw / 2, gh / 2, VIOLET, "Task 2 (P2)"),
        (mid_x, mid_y, gw / 2, gh / 2, CYAN, "Task 3 (P3)"),
    ]
    for qx, qy, qw, qh, qcol, _ in quads:
        svg.add(
            f'<rect x="{qx:.1f}" y="{qy:.1f}" width="{qw:.1f}" height="{qh:.1f}" '
            f'fill="{qcol}" fill-opacity="0.06"/>'
        )

    # TIFF tile grid lines
    for i in range(1, nt_x):
        lx = gx + i * ts
        svg.add(
            f'<line x1="{lx:.1f}" y1="{gy}" x2="{lx:.1f}" y2="{gy + gh}" '
            f'stroke="{GRID}" stroke-width="0.7" stroke-opacity="0.55"/>'
        )
    for j in range(1, nt_y):
        ly = gy + j * ts
        svg.add(
            f'<line x1="{gx}" y1="{ly:.1f}" x2="{gx + gw}" y2="{ly:.1f}" '
            f'stroke="{GRID}" stroke-width="0.7" stroke-opacity="0.55"/>'
        )

    # Hex grid overlaid on the 4 partitions; classify every cell strictly by its bbox vs partition seams!
    hr = 21.0
    centers = hex_grid_centers(gx + 10, gy + 10, gx + gw - 10, gy + gh - 10, hr)
    interior_cells = []
    boundary_cells = []
    for cx, cy in centers:
        poly = hexagon(cx, cy, hr)
        xmin, ymin, xmax, ymax = poly_bbox(poly)
        # Keep cells whose center is inside the raster
        if not (gx <= cx <= gx + gw and gy <= cy <= gy + gh):
            continue
        touches_left = xmin < mid_x
        touches_right = xmax > mid_x
        touches_top = ymin < mid_y
        touches_bot = ymax > mid_y
        parts_touched = (int(touches_left) + int(touches_right)) * (
            int(touches_top) + int(touches_bot)
        )
        if parts_touched > 1:
            boundary_cells.append((cx, cy, poly))
        else:
            interior_cells.append((cx, cy, poly))

    for _, _, poly in interior_cells:
        svg.add(
            f'<polygon points="{pts(poly)}" fill="{EMERALD}" fill-opacity="0.20" '
            f'stroke="{EMERALD}" stroke-width="1.35" stroke-linejoin="round"/>'
        )
    for _, _, poly in boundary_cells:
        svg.add(
            f'<polygon class="cell" points="{pts(poly)}" fill="{AMBER}" fill-opacity="0.34" '
            f'stroke="{AMBER}" stroke-width="2.0"/>'
        )

    # Bold partition cut lines
    svg.add(
        f'<line x1="{mid_x:.1f}" y1="{gy}" x2="{mid_x:.1f}" y2="{gy + gh}" '
        f'stroke="{TEXT}" stroke-width="2.4" stroke-dasharray="7 4"/>'
    )
    svg.add(
        f'<line x1="{gx}" y1="{mid_y:.1f}" x2="{gx + gw}" y2="{mid_y:.1f}" '
        f'stroke="{TEXT}" stroke-width="2.4" stroke-dasharray="7 4"/>'
    )

    # Partition badges in outer corners
    svg.tag(gx + 46, gy + 20, "Task 0 (P0)", 10.5, CYAN, 700, "middle", border=CYAN)
    svg.tag(gx + gw - 46, gy + 20, "Task 1 (P1)", 10.5, VIOLET, 700, "middle", border=VIOLET)
    svg.tag(gx + 46, gy + gh - 12, "Task 2 (P2)", 10.5, VIOLET, 700, "middle", border=VIOLET)
    svg.tag(gx + gw - 46, gy + gh - 12, "Task 3 (P3)", 10.5, CYAN, 700, "middle", border=CYAN)
    svg.add("</g>")

    total_cells = len(interior_cells) + len(boundary_cells)
    pct_int = 100.0 * len(interior_cells) / total_cells
    pct_bnd = 100.0 * len(boundary_cells) / total_cells

    # Legend + computed split under map
    ly = gy + gh + 24
    svg.add(
        f'<rect x="{gx}" y="{ly - 10}" width="13" height="13" rx="3" fill="{EMERALD}" '
        f'fill-opacity="0.30" stroke="{EMERALD}" stroke-width="1.5"/>'
    )
    svg.text(
        gx + 19,
        ly,
        f"Interior: {len(interior_cells)} cells ({pct_int:.0f}%) — {code('partial_state IS NULL', EMERALD)}",
        11.5,
        TEXT,
        600,
    )
    svg.add(
        f'<rect x="{gx}" y="{ly + 14}" width="13" height="13" rx="3" fill="{AMBER}" '
        f'fill-opacity="0.40" stroke="{AMBER}" stroke-width="1.5"/>'
    )
    svg.text(
        gx + 19,
        ly + 24,
        f"Boundary: {len(boundary_cells)} cells ({pct_bnd:.0f}%) — {code('partial_state', AMBER)} shuffled &amp; merged",
        11.5,
        TEXT,
        600,
    )
    svg.text(
        gx,
        ly + 48,
        "Boundary share is a perimeter effect: finer cells or larger partitions shrink it further.",
        11.2,
        MUTED,
        500,
    )

    # ---- Right card: Seam cell zoom + shuffle ratio
    x1, rw = 605, 415
    svg.card(
        x1,
        top,
        rw,
        ch,
        "SHUFFLE & MERGE",
        AMBER,
        "Only seam cells cross the network",
        "partial states merge losslessly before filters run",
    )

    # Top sub-box: Zoomed straddling cell on P0 | P1 seam
    zx, zy, zw, zh = x1 + 20, top + 102, rw - 40, 214
    svg.add(
        f'<rect x="{zx}" y="{zy}" width="{zw}" height="{zh}" rx="10" fill="{BG}" stroke="{EDGE}" stroke-width="1.2"/>'
    )

    # Draw zoomed split hexagon centered at (zx + zw/2, zy + 64)
    hcx, hcy, hrad = zx + zw / 2.0, zy + 64.0, 35.0
    hpoly = hexagon(hcx, hcy, hrad)
    # Clip left and right halves of the hexagon
    svg.clip_rect("clipHexL", zx, zy, zw / 2.0, zh)
    svg.clip_rect("clipHexR", hcx, zy, zw / 2.0, zh)
    svg.add(
        f'<polygon clip-path="url(#clipHexL)" points="{pts(hpoly)}" fill="{CYAN}" fill-opacity="0.28"/>'
    )
    svg.add(
        f'<polygon clip-path="url(#clipHexR)" points="{pts(hpoly)}" fill="{VIOLET}" fill-opacity="0.28"/>'
    )
    svg.add(
        f'<polygon class="cell" points="{pts(hpoly)}" fill="none" stroke="{AMBER}" stroke-width="2.4"/>'
    )
    # Seam line
    svg.add(
        f'<line x1="{hcx:.1f}" y1="{zy + 12}" x2="{hcx:.1f}" y2="{zy + 114}" '
        f'stroke="{TEXT}" stroke-width="1.8" stroke-dasharray="5 3"/>'
    )
    svg.text(zx + 14, zy + 24, "Task 0 (P0)", 11, CYAN, 700)
    svg.text(zx + zw - 14, zy + 24, "Task 1 (P1)", 11, VIOLET, 700, "end")

    # Partial state chips from Task 0 and Task 1
    p0x, p1x, py_box = zx + 14, zx + zw - 146, zy + 46
    svg.add(
        f'<rect x="{p0x}" y="{py_box}" width="118" height="44" rx="6" fill="{CARD}" stroke="{CYAN}" stroke-width="1"/>'
    )
    svg.text(p0x + 8, py_box + 17, "partial A (DGGP)", 10, CYAN, 700, mono=True)
    svg.text(p0x + 8, py_box + 33, "n₁, sum₁, M₂₁", 10.5, MUTED, 500, mono=True)

    svg.add(
        f'<rect x="{p1x + 14}" y="{py_box}" width="118" height="44" rx="6" fill="{CARD}" stroke="{VIOLET}" stroke-width="1"/>'
    )
    svg.text(p1x + 22, py_box + 17, "partial B (DGGP)", 10, VIOLET, 700, mono=True)
    svg.text(p1x + 22, py_box + 33, "n₂, sum₂, M₂₂", 10.5, MUTED, 500, mono=True)

    # Arrows converging to merge_partials() box
    mx_box, my_box, mw_box, mh_box = zx + 42, zy + 132, zw - 84, 66
    svg.add(
        f'<path d="M {p0x + 59:.1f} {py_box + 44} C {p0x + 59:.1f} {my_box - 12}, '
        f'{hcx - 28:.1f} {my_box - 18}, {hcx - 22:.1f} {my_box - 3}" '
        f'fill="none" stroke="{AMBER}" stroke-width="1.8" marker-end="url(#arrowAmber)"/>'
    )
    svg.add(
        f'<path d="M {p1x + 73:.1f} {py_box + 44} C {p1x + 73:.1f} {my_box - 12}, '
        f'{hcx + 28:.1f} {my_box - 18}, {hcx + 22:.1f} {my_box - 3}" '
        f'fill="none" stroke="{AMBER}" stroke-width="1.8" marker-end="url(#arrowAmber)"/>'
    )

    svg.add(
        f'<rect x="{mx_box}" y="{my_box}" width="{mw_box}" height="{mh_box}" rx="8" '
        f'fill="{CARD}" stroke="{AMBER}" stroke-width="1.5"/>'
    )
    svg.text(hcx, my_box + 20, "merge_partials() by cell_id", 11.5, AMBER, 700, "middle", mono=True)
    svg.text(hcx, my_box + 38, "Welford / area / class merge (lossless)", 11, TEXT, 500, "middle")
    svg.text(hcx, my_box + 54, "then apply min_count, coverage &amp; mean filters", 10.5, MUTED, 500, "middle")

    # Bottom sub-box: Measured real-world boundary share from docs/engines/core.md (partition_overhead)
    bx_m, by_m, bw_m, bh_m = x1 + 20, zy + zh + 18, rw - 40, 174
    svg.add(
        f'<rect x="{bx_m}" y="{by_m}" width="{bw_m}" height="{bh_m}" rx="10" fill="{BG}" stroke="{EDGE}" stroke-width="1.2"/>'
    )
    svg.text(
        bx_m + 14,
        by_m + 22,
        "Measured shuffle share (6144×6144 px, 4 partitions)",
        11.5,
        TEXT,
        700,
    )

    bars = [
        ("H3 res 8", 4.6, "95.4% local · 4.6% shuffled"),
        ("H3 res 7, 8, 9", 2.3, "97.7% local · 2.3% shuffled"),
        ("H3 res 10", 0.6, "99.4% local · 0.6% shuffled"),
    ]
    bar_x = bx_m + 14
    bar_w = bw_m - 28
    for idx, (lbl, bnd_pct, desc) in enumerate(bars):
        ry = by_m + 42 + idx * 38
        svg.text(bar_x, ry, lbl, 10.5, MUTED, 600, mono=True)
        svg.text(bar_x + bar_w, ry, desc, 10.5, MUTED, 500, "end")
        # Full bar (local emerald) + right cap (shuffled amber, min visible 4 px)
        bh_bar = 11
        y_bar = ry + 6
        shuf_w = max(4.0, bar_w * bnd_pct / 100.0)
        loc_w = bar_w - shuf_w
        svg.add(
            f'<rect x="{bar_x}" y="{y_bar}" width="{loc_w:.1f}" height="{bh_bar}" rx="3" '
            f'fill="{EMERALD}" fill-opacity="0.72"/>'
        )
        svg.add(
            f'<rect x="{bar_x + loc_w:.1f}" y="{y_bar}" width="{shuf_w:.1f}" height="{bh_bar}" rx="2" '
            f'fill="{AMBER}"/>'
        )

    svg.text(
        bx_m + 14,
        by_m + bh_m - 12,
        "Total CPU ≈ 0.99× single-node scan; res-10 merge &lt; 3 ms.",
        10.8,
        EMERALD,
        600,
    )

    svg.save("partitioned_shuffle.svg")


# --------------------------------------------------------- figure 4: raster layout & coalescing


def raster_layout_locality() -> None:
    """Striped projected GeoTIFF vs Tiled WGS84 COG locality, pruning and cloud range coalescing."""
    W, H = 1040, 585
    svg = Svg(
        W,
        H,
        "Striped projected GeoTIFF versus tiled WGS84 COG locality, ROI pruning and coalesced range reads",
    )

    top, cw, ch = 18, 490, 382

    # Stylized coastline / landmass polygon in normalized [0..1] x [0..1] box
    land_norm = [
        (0.08, 0.24),
        (0.22, 0.14),
        (0.45, 0.12),
        (0.68, 0.18),
        (0.84, 0.28),
        (0.91, 0.48),
        (0.82, 0.66),
        (0.64, 0.72),
        (0.48, 0.80),
        (0.28, 0.74),
        (0.14, 0.56),
    ]
    # ROI query bbox in normalized coords: [0.46, 0.74] x [0.28, 0.58]
    roi_norm = (0.46, 0.28, 0.74, 0.58)

    def draw_map_base(bx: float, by: float, bw: float, bh: float, clip_id: str) -> list[tuple[float, float]]:
        svg.clip_rect(clip_id, bx, by, bw, bh, rx=8)
        svg.add(
            f'<rect x="{bx}" y="{by}" width="{bw}" height="{bh}" rx="8" fill="#0b1526" '
            f'stroke="{EDGE}" stroke-width="1.2"/>'
        )
        land_px = [(bx + u * bw, by + v * bh) for u, v in land_norm]
        return land_px

    # ---- Left card: Striped projected GeoTIFF
    x0 = 20
    svg.card(
        x0,
        top,
        cw,
        ch,
        "BASELINE · 1× SPEED",
        ROSE,
        "Striped projected GeoTIFF (e.g. Albers)",
        "wide scanline strips defeat ROI pruning, cache locality and trig",
    )

    bx, by, bw, bh = x0 + 24, top + 98, cw - 48, 188
    land_l = draw_map_base(bx, by, bw, bh, "clipStrip")
    svg.add('<g clip-path="url(#clipStrip)">')

    # Landmass silhouette
    svg.add(
        f'<polygon points="{pts(land_l)}" fill="{CARD}" stroke="{GRID}" stroke-width="1.2"/>'
    )

    # 10 wide horizontal strips
    n_strips = 10
    sh = bh / n_strips
    rx0 = bx + roi_norm[0] * bw
    ry0 = by + roi_norm[1] * bh
    rx1 = bx + roi_norm[2] * bw
    ry1 = by + roi_norm[3] * bh

    strips_read = 0
    for i in range(n_strips):
        sy = by + i * sh
        sy1 = sy + sh
        hits_roi = not (sy1 <= ry0 or sy >= ry1)
        if hits_roi:
            strips_read += 1
            # Entire strip width must be read & decompressed!
            svg.add(
                f'<rect x="{bx}" y="{sy:.1f}" width="{bw}" height="{sh:.1f}" '
                f'fill="{ROSE}" fill-opacity="0.22" stroke="{ROSE}" stroke-width="0.9" stroke-opacity="0.7"/>'
            )
            # Scattered cell update dots across the whole strip width (cold cache)
            if i == 3:
                for k in range(11):
                    dx = bx + 20 + k * (bw - 40) / 10.0
                    svg.add(
                        f'<circle cx="{dx:.1f}" cy="{sy + sh / 2:.1f}" r="3" fill="{ROSE}" fill-opacity="0.85"/>'
                    )
        else:
            svg.add(
                f'<rect x="{bx}" y="{sy:.1f}" width="{bw}" height="{sh:.1f}" '
                f'fill="none" stroke="{GRID}" stroke-width="0.7" stroke-opacity="0.5"/>'
            )

    # ROI bbox
    svg.add(
        f'<rect x="{rx0:.1f}" y="{ry0:.1f}" width="{rx1 - rx0:.1f}" height="{ry1 - ry0:.1f}" '
        f'fill="none" stroke="{CYAN}" stroke-width="2.2" stroke-dasharray="6 3"/>'
    )
    svg.tag(rx0 + (rx1 - rx0) / 2, ry0 - 6, "ROI bbox", 10, CYAN, 700, "middle", border=CYAN)
    svg.tag(bx + 94, ry0 + (ry1 - ry0) / 2 + 4, "wasted decode & ocean", 10, ROSE, 700, "middle", border=ROSE)
    svg.text(bx + 10, by + bh - 8, "ocean (still stored &amp; decoded in strip)", 9.5, MUTED, 600)
    svg.add("</g>")

    svg.lines(
        x0 + 24,
        by + bh + 22,
        [
            f"Each strip spans the full width: {code(f'{strips_read}/{n_strips} strips', ROSE)} decode wasted columns.",
            f"Updates scatter across thousands of cells → {code('cold L1/L2 cache', ROSE)}.",
            f"Projected CRS adds per-pixel {code('atan2 / sqrt', ROSE)} trig on every sample.",
        ],
        size=11.5,
        gap=18,
    )

    # ---- Right card: Tiled WGS84 COG
    x1 = 530
    svg.card(
        x1,
        top,
        cw,
        ch,
        "OPTIMAL · 4.5×–6× FASTER",
        EMERALD,
        "Tiled WGS84 COG (512 × 512, ZSTD)",
        "localized cache residency, 0 ms sparse ocean skips, zero trig",
    )

    bx2, by2, bw2, bh2 = x1 + 24, top + 98, cw - 48, 188
    land_r = draw_map_base(bx2, by2, bw2, bh2, "clipTile")
    svg.add('<g clip-path="url(#clipTile)">')

    svg.add(
        f'<polygon points="{pts(land_r)}" fill="{CARD}" stroke="{GRID}" stroke-width="1.2"/>'
    )

    # 12 x 6 square-ish tile grid
    ntx, nty = 12, 6
    tw, th = bw2 / ntx, bh2 / nty
    rx0_r = bx2 + roi_norm[0] * bw2
    ry0_r = by2 + roi_norm[1] * bh2
    rx1_r = bx2 + roi_norm[2] * bw2
    ry1_r = by2 + roi_norm[3] * bh2

    tiles_read = 0
    tiles_sparse = 0
    tiles_pruned = 0

    for j in range(nty):
        for i in range(ntx):
            tx0 = bx2 + i * tw
            ty0 = by2 + j * th
            tx1, ty1 = tx0 + tw, ty0 + th
            # Check if tile overlaps land (sample 5 points)
            has_land = any(
                point_in_poly(px, py, land_r)
                for px, py in (
                    ((tx0 + tx1) / 2, (ty0 + ty1) / 2),
                    (tx0 + 3, ty0 + 3),
                    (tx1 - 3, ty0 + 3),
                    (tx0 + 3, ty1 - 3),
                    (tx1 - 3, ty1 - 3),
                )
            )
            hits_roi = not (tx1 <= rx0_r or tx0 >= rx1_r or ty1 <= ry0_r or ty0 >= ry1_r)

            if hits_roi and has_land:
                tiles_read += 1
                svg.add(
                    f'<rect x="{tx0:.1f}" y="{ty0:.1f}" width="{tw:.1f}" height="{th:.1f}" '
                    f'fill="{EMERALD}" fill-opacity="0.28" stroke="{EMERALD}" stroke-width="1.4"/>'
                )
                # Tight cluster of hexagons inside one decoded tile (L1/L2 cache!)
                if i == 7 and j == 2:
                    for ox_h, oy_h in ((-7, -5), (7, -5), (0, 6)):
                        svg.add(
                            f'<polygon points="{pts(hexagon((tx0 + tx1) / 2 + ox_h, (ty0 + ty1) / 2 + oy_h, 6.2))}" '
                            f'fill="{EMERALD}" fill-opacity="0.5" stroke="{TEXT}" stroke-width="0.9"/>'
                        )
            elif not has_land:
                tiles_sparse += 1
                svg.add(
                    f'<rect x="{tx0:.1f}" y="{ty0:.1f}" width="{tw:.1f}" height="{th:.1f}" '
                    f'fill="none" stroke="{GRID}" stroke-width="0.6" stroke-opacity="0.45"/>'
                )
            else:
                tiles_pruned += 1
                svg.add(
                    f'<rect x="{tx0:.1f}" y="{ty0:.1f}" width="{tw:.1f}" height="{th:.1f}" '
                    f'fill="url(#hatchMuted)" stroke="{GRID}" stroke-width="0.7" stroke-opacity="0.6"/>'
                )

    svg.add(
        f'<rect x="{rx0_r:.1f}" y="{ry0_r:.1f}" width="{rx1_r - rx0_r:.1f}" height="{ry1_r - ry0_r:.1f}" '
        f'fill="none" stroke="{CYAN}" stroke-width="2.2" stroke-dasharray="6 3"/>'
    )
    svg.tag(rx0_r + (rx1_r - rx0_r) / 2, ry0_r - 6, f"only {tiles_read}/{ntx * nty} tiles read", 10, EMERALD, 700, "middle", border=EMERALD)
    svg.tag(bx2 + 96, by2 + 86, f"{tiles_pruned} land tiles pruned", 10, MUTED, 700, "middle")
    svg.text(bx2 + 10, by2 + bh2 - 8, f"{tiles_sparse} sparse ocean tiles = 0 bytes (0 ms skip)", 9.5, MUTED, 600)
    svg.add("</g>")

    svg.lines(
        x1 + 24,
        by2 + bh2 + 22,
        [
            f"Only {code(f'{tiles_read} intersecting tiles', EMERALD)} are read; {tiles_pruned} pruned + {tiles_sparse} sparse skipped.",
            f"Each 512×512 tile hits a tight cell cluster → {code('L1/L2 cache resident', EMERALD)}.",
            f"Native WGS84 uses {code('lng += Δlng', EMERALD)} (1-cycle affine step, zero trig).",
        ],
        size=11.5,
        gap=18,
    )

    # ---- Bottom full-width card: Coalesced Cloud Range Reads
    y_bot = top + ch + 18
    bh_bot = 152
    svg.card(
        20,
        y_bot,
        W - 40,
        bh_bot,
        "REMOTE HTTP / S3 COGS",
        CYAN,
        "Coalesced cloud range reads (sparse header + merged byte ranges)",
        "adjacent tiles within the 32 KiB coalescing gap merge into single HTTP Range requests (≤ 2 MiB target, 32 MiB budget)",
    )

    # Byte-offset ribbon of a remote COG file
    rx, ry, rw_bar, rh_bar = 42, y_bot + 100, W - 84, 26
    svg.add(
        f'<rect x="{rx}" y="{ry}" width="{rw_bar}" height="{rh_bar}" rx="5" fill="{BG}" stroke="{EDGE}" stroke-width="1.2"/>'
    )

    # Segments along byte offset [0..1]: (start, end, label, color, kind)
    segs = [
        (0.00, 0.08, "Header/IFD", CYAN, "hdr"),
        (0.08, 0.21, "pruned", GRID, "skip"),
        (0.21, 0.30, "Tile 12", EMERALD, "read"),
        (0.30, 0.32, "", AMBER, "gap"),  # < 32 KiB gap
        (0.32, 0.41, "Tile 13", EMERALD, "read"),
        (0.41, 0.43, "", AMBER, "gap"),  # < 32 KiB gap
        (0.43, 0.52, "Tile 14", EMERALD, "read"),
        (0.52, 0.74, "pruned / sparse ocean (skipped)", GRID, "skip"),
        (0.74, 0.83, "Tile 28", EMERALD, "read"),
        (0.83, 0.85, "", AMBER, "gap"),  # < 32 KiB gap
        (0.85, 0.94, "Tile 29", EMERALD, "read"),
        (0.94, 1.00, "EOF", GRID, "skip"),
    ]
    for s0, s1, lbl, _col, kind in segs:
        sx = rx + s0 * rw_bar
        sw = (s1 - s0) * rw_bar
        if kind == "hdr":
            svg.add(
                f'<rect x="{sx:.1f}" y="{ry}" width="{sw:.1f}" height="{rh_bar}" rx="4" '
                f'fill="{CYAN}" fill-opacity="0.32" stroke="{CYAN}" stroke-width="1.2"/>'
            )
            svg.text(sx + sw / 2, ry + 17, lbl, 9.5, CYAN, 700, "middle", mono=True)
        elif kind == "read":
            svg.add(
                f'<rect x="{sx:.1f}" y="{ry}" width="{sw:.1f}" height="{rh_bar}" rx="3" '
                f'fill="{EMERALD}" fill-opacity="0.32" stroke="{EMERALD}" stroke-width="1.2"/>'
            )
            svg.text(sx + sw / 2, ry + 17, lbl, 10, TEXT, 700, "middle", mono=True)
        elif kind == "gap":
            svg.add(
                f'<rect x="{sx:.1f}" y="{ry + 2}" width="{sw:.1f}" height="{rh_bar - 4}" '
                f'fill="{AMBER}" fill-opacity="0.28"/>'
            )
            if abs(s0 - 0.30) < 0.01:
                svg.text(sx + sw / 2, ry - 5, "&lt; 32 KiB gap", 9.5, AMBER, 700, "middle")
        else:
            svg.add(
                f'<rect x="{sx:.1f}" y="{ry}" width="{sw:.1f}" height="{rh_bar}" '
                f'fill="url(#hatchMuted)" stroke="{EDGE}" stroke-width="0.8"/>'
            )
            if lbl and sw > 55:
                svg.text(sx + sw / 2, ry + 17, lbl, 9.5, MUTED, 500, "middle")

    # Brackets below ribbon showing only 3 HTTP requests total (1 header + 2 coalesced ranges)
    brackets = [
        (0.00, 0.08, "GET 1: 16 KB", CYAN),
        (0.21, 0.52, "GET 2: coalesced range (3 tiles in 1 round trip)", EMERALD),
        (0.74, 0.94, "GET 3: coalesced (2 tiles)", EMERALD),
    ]
    by_br = ry + rh_bar + 5
    for s0, s1, lbl, col in brackets:
        x_a = rx + s0 * rw_bar + 2
        x_b = rx + s1 * rw_bar - 2
        svg.add(
            f'<path d="M {x_a:.1f} {by_br} L {x_a:.1f} {by_br + 6} L {x_b:.1f} {by_br + 6} L {x_b:.1f} {by_br}" '
            f'fill="none" stroke="{col}" stroke-width="1.5"/>'
        )
        svg.text((x_a + x_b) / 2, by_br + 19, lbl, 10.5, col, 700, "middle")

    svg.save("raster_layout_locality.svg")


def main() -> None:
    horizon_eviction()
    mosaic_overlap_rules()
    partitioned_shuffle()
    raster_layout_locality()


if __name__ == "__main__":
    main()
