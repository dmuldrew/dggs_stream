#!/usr/bin/env python3
"""Generate ``assets/real_raster_to_dggs.svg`` from real Hawaii GeoTIFF data.

Runs ``dggs-stream-cli jsonl`` on Kauai from ``data/CFL_HI_wgs84_cog.tif`` (30 m USFS /
LANDFIRE Conditional Flame Length in feet) at H3 resolution 7 with ``--transfer overlay``,
renders the matching raw raster slice via ``gdal_translate``, and composes a three-panel
SVG triptych:

  1. Raw 30 m GeoTIFF pixels (~1.86M burnable/land pixels over Kauai)
  2. Exact H3 resolution-7 WKB polygons coloured by area-weighted ``mean`` flame length
  3. The same H3 resolution-7 polygons coloured by intra-cell ``stddev``

Run from the repository root (requires ``data/CFL_HI_wgs84_cog.tif``,
``target/release/dggs-stream-cli``, and ``gdal_translate``)::

    python3 scripts/generate_real_raster_triptych.py
"""

from __future__ import annotations

import base64
import json
import math
import struct
import subprocess
import tempfile
import xml.etree.ElementTree as ET
import zlib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ASSETS = ROOT / "assets"
RASTER = ROOT / "data" / "CFL_HI_wgs84_cog.tif"
CLI = ROOT / "target" / "release" / "dggs-stream-cli"

# Kauai, Hawaii bounding box (lon_min, lat_min, lon_max, lat_max)
LON_MIN, LAT_MIN, LON_MAX, LAT_MAX = -159.825, 21.835, -159.255, 22.275
COS_LAT = math.cos(math.radians(0.5 * (LAT_MIN + LAT_MAX)))

# Shared dark-slate palette
BG = "#0f172a"
CARD = "#1e293b"
EDGE = "#334155"
GRID = "#475569"
TEXT = "#f8fafc"
MUTED = "#94a3b8"
CYAN = "#38bdf8"
AMBER = "#fbbf24"
EMERALD = "#34d399"
FONT = "ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif"
MONO = "ui-monospace, SFMono-Regular, Menlo, monospace"


# --------------------------------------------------------------------------- colour ramps


def lerp_rgb(c0: tuple[int, int, int], c1: tuple[int, int, int], t: float) -> tuple[int, int, int]:
    t = max(0.0, min(1.0, t))
    return (
        round(c0[0] + (c1[0] - c0[0]) * t),
        round(c0[1] + (c1[1] - c0[1]) * t),
        round(c0[2] + (c1[2] - c0[2]) * t),
    )


def sample_ramp(stops: list[tuple[float, tuple[int, int, int]]], t: float) -> tuple[int, int, int]:
    t = max(0.0, min(1.0, t))
    for i in range(len(stops) - 1):
        t0, c0 = stops[i]
        t1, c1 = stops[i + 1]
        if t <= t1:
            return lerp_rgb(c0, c1, (t - t0) / max(t1 - t0, 1e-9))
    return stops[-1][1]


def rgb_hex(rgb: tuple[int, int, int]) -> str:
    return f"#{rgb[0]:02x}{rgb[1]:02x}{rgb[2]:02x}"


# Inferno-inspired flame-length ramp (0 -> deep navy-plum -> crimson -> amber -> bright gold)
FLAME_STOPS: list[tuple[float, tuple[int, int, int]]] = [
    (0.00, (30, 41, 68)),     # low / non-burnable land
    (0.18, (87, 36, 118)),    # deep violet
    (0.42, (186, 54, 85)),    # crimson
    (0.70, (245, 130, 42)),   # orange
    (1.00, (252, 232, 118)),  # bright gold
]

# Teal-to-emerald-to-gold ramp for intra-cell variability (stddev)
STDDEV_STOPS: list[tuple[float, tuple[int, int, int]]] = [
    (0.00, (26, 44, 72)),     # uniform cell
    (0.28, (24, 112, 148)),   # moderate teal
    (0.58, (46, 196, 152)),   # emerald
    (0.82, (248, 196, 58)),   # amber
    (1.00, (251, 113, 133)),  # high-contrast rose
]


# --------------------------------------------------------------------------- pure-Python PNG


def encode_png_rgba(width: int, height: int, rgba_rows: list[bytes]) -> bytes:
    """Encode raw RGBA scanlines (each ``4 * width`` bytes) into a standard PNG."""

    def chunk(tag: bytes, data: bytes) -> bytes:
        crc = zlib.crc32(tag + data) & 0xFFFFFFFF
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", crc)

    raw = b"".join(b"\x00" + row for row in rgba_rows)
    ihdr = struct.pack(">IIBBBBB", width, height, 8, 6, 0, 0, 0)
    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", ihdr)
        + chunk(b"IDAT", zlib.compress(raw, level=9))
        + chunk(b"IEND", b"")
    )


def render_raw_raster_png(width: int, height: int, vmax: float) -> tuple[str, int]:
    """Crop ``CFL_HI_wgs84_cog.tif`` to Kauai via ``gdal_translate`` and encode an RGBA PNG."""
    with tempfile.TemporaryDirectory() as tmp:
        raw_path = Path(tmp) / "kauai.bin"
        subprocess.run(
            [
                "gdal_translate",
                "-q",
                "-of",
                "ENVI",
                "-ot",
                "Float32",
                "-projwin",
                str(LON_MIN),
                str(LAT_MAX),
                str(LON_MAX),
                str(LAT_MIN),
                "-outsize",
                str(width),
                str(height),
                "-r",
                "average",
                str(RASTER),
                str(raw_path),
            ],
            check=True,
        )
        data = raw_path.read_bytes()
    vals = struct.unpack(f"<{width * height}f", data)
    rows: list[bytes] = []
    ocean_rgba = bytes((11, 21, 38, 255))
    nonzero = 0
    for j in range(height):
        row = bytearray()
        base = j * width
        for i in range(width):
            v = vals[base + i]
            if not math.isfinite(v) or v < 0.0 or v <= 0.01:
                row.extend(ocean_rgba)
            else:
                nonzero += 1
                # Gentle gamma curve so mid-range flame lengths (2..15 ft) have strong contrast
                t = math.pow(min(v / vmax, 1.0), 0.72)
                r, g, b = sample_ramp(FLAME_STOPS, t)
                row.extend((r, g, b, 255))
        rows.append(bytes(row))
    png = encode_png_rgba(width, height, rows)
    return base64.b64encode(png).decode("ascii"), nonzero


# --------------------------------------------------------------------------- WKB + CLI


def parse_wkb_polygon(hex_str: str) -> list[tuple[float, float]]:
    """Decode an OGC 2D WKB Polygon exterior ring into ``(lon, lat)`` pairs."""
    buf = bytes.fromhex(hex_str)
    bo = "<" if buf[0] == 1 else ">"
    gtype, _, npts = struct.unpack_from(bo + "III", buf, 1)
    assert gtype == 3, f"expected WKB Polygon (3), got {gtype}"
    ring = []
    for k in range(npts - 1):  # drop duplicate closing vertex for SVG <polygon>
        lon, lat = struct.unpack_from(bo + "dd", buf, 13 + 16 * k)
        ring.append((lon, lat))
    return ring


def fetch_kauai_cells() -> list[dict]:
    """Run ``dggs-stream-cli`` on Kauai at H3 res 7 with exact area-weighted overlay."""
    proc = subprocess.run(
        [
            str(CLI),
            "jsonl",
            str(RASTER),
            "-r",
            "7",
            "--transfer",
            "overlay",
            "--bbox",
            f"{LON_MIN},{LAT_MIN},{LON_MAX},{LAT_MAX}",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    rows = [json.loads(line) for line in proc.stdout.splitlines() if line.strip()]
    # Keep land/burnable cells (max > 0) so Kauai's island coastline reads sharply against ocean.
    return [r for r in rows if r["max"] > 0.0]


# --------------------------------------------------------------------------- SVG builder


def esc(s: str) -> str:
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def code(s: str, color: str = CYAN) -> str:
    return f'<tspan font-family="{MONO}" fill="{color}">{esc(s)}</tspan>'


def build_triptych() -> None:
    cells = fetch_kauai_cells()
    n_cells = len(cells)
    total_px = sum(r["count"] for r in cells)
    px_per_cell = total_px / n_cells

    # Compute exact projected box inside each panel (aspect-correct with cos(lat))
    W, H = 1040, 500
    cw, ch, top, gap = 320, 424, 18, 20
    map_w = cw - 32  # 288 px
    geo_aspect = ((LON_MAX - LON_MIN) * COS_LAT) / (LAT_MAX - LAT_MIN)
    map_h = round(map_w / geo_aspect)  # ~239 px

    mean_vmax = 18.0
    std_vmax = 16.0
    raster_b64, _ = render_raw_raster_png(map_w, map_h, vmax=mean_vmax)

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="100%" '
        f'role="img" aria-label="Real Kauai 30 m wildfire raster aggregated into 292 H3 resolution-7 hexagons showing mean and stddev" '
        f'style="background-color: {BG}; font-family: {FONT};">',
        "<title>Real-data raster to DGGS output triptych: Kauai 30 m flame length to H3 res-7 mean and stddev</title>",
        f'<rect width="{W}" height="{H}" fill="{BG}"/>',
        "<defs>",
        f'<linearGradient id="cardGrad" x1="0%" y1="0%" x2="100%" y2="100%">'
        f'<stop offset="0%" stop-color="{CARD}"/><stop offset="100%" stop-color="{BG}"/>'
        "</linearGradient>",
        '<linearGradient id="flameGrad" x1="0%" y1="0%" x2="100%" y2="0%">'
        + "".join(
            f'<stop offset="{int(t * 100)}%" stop-color="{rgb_hex(c)}"/>'
            for t, c in FLAME_STOPS
        )
        + "</linearGradient>",
        '<linearGradient id="stdGrad" x1="0%" y1="0%" x2="100%" y2="0%">'
        + "".join(
            f'<stop offset="{int(t * 100)}%" stop-color="{rgb_hex(c)}"/>'
            for t, c in STDDEV_STOPS
        )
        + "</linearGradient>",
        "</defs>",
    ]

    def text(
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
        parts.append(
            f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size}" font-weight="{weight}" '
            f'fill="{fill}" text-anchor="{anchor}"{fam}>{s}</text>'
        )

    def card(x: float, badge: str, bcol: str, title: str, sub: str) -> None:
        parts.append(
            f'<rect x="{x}" y="{top}" width="{cw}" height="{ch}" rx="14" '
            f'fill="url(#cardGrad)" stroke="{EDGE}" stroke-width="1.5"/>'
        )
        bw = 6.8 * len(badge) + 16
        parts.append(
            f'<rect x="{x + 16}" y="{top + 14}" width="{bw:.0f}" height="21" rx="6" '
            f'fill="{bcol}" fill-opacity="0.18" stroke="{bcol}" stroke-width="1"/>'
        )
        text(x + 16 + bw / 2.0, top + 28.5, esc(badge), 10, bcol, 700, "middle")
        text(x + 16, top + 56, title, 15.5, TEXT, 700)
        text(x + 16, top + 74, sub, 11.5, MUTED, 500)

    def map_frame(x: float, y: float, clip_id: str) -> None:
        parts.append(
            f'<defs><clipPath id="{clip_id}"><rect x="{x:.1f}" y="{y:.1f}" '
            f'width="{map_w}" height="{map_h}" rx="8"/></clipPath></defs>'
        )
        parts.append(
            f'<rect x="{x:.1f}" y="{y:.1f}" width="{map_w}" height="{map_h}" rx="8" '
            f'fill="#0b1526" stroke="{EDGE}" stroke-width="1.2"/>'
        )

    def colorbar(x: float, y: float, grad_id: str, lo: str, mid: str, hi: str) -> None:
        parts.append(
            f'<rect x="{x:.1f}" y="{y:.1f}" width="{map_w}" height="10" rx="4" '
            f'fill="url(#{grad_id})" stroke="{EDGE}" stroke-width="0.8"/>'
        )
        text(x, y + 23, lo, 9.8, MUTED, 600, "start", mono=True)
        text(x + map_w / 2.0, y + 23, mid, 9.8, MUTED, 600, "middle")
        text(x + map_w, y + 23, hi, 9.8, MUTED, 600, "end", mono=True)

    def proj(mx: float, my: float, lon: float, lat: float) -> tuple[float, float]:
        px = mx + (lon - LON_MIN) / (LON_MAX - LON_MIN) * map_w
        py = my + (LAT_MAX - lat) / (LAT_MAX - LAT_MIN) * map_h
        return px, py

    my = top + 90

    # ---- Panel 1: Raw 30 m GeoTIFF
    x0 = 20
    card(
        x0,
        "INPUT · 30 m GEOTIFF",
        CYAN,
        f"Raw raster ({total_px / 1e6:.2f}M pixels)",
        "Kauai, Hawaii · wildfire flame length (ft)",
    )
    mx0 = x0 + 16
    map_frame(mx0, my, "clipRaw")
    parts.append(
        f'<image clip-path="url(#clipRaw)" x="{mx0:.1f}" y="{my:.1f}" '
        f'width="{map_w}" height="{map_h}" preserveAspectRatio="none" '
        f'href="data:image/png;base64,{raster_b64}"/>'
    )
    parts.append(
        f'<rect x="{mx0:.1f}" y="{my:.1f}" width="{map_w}" height="{map_h}" rx="8" '
        f'fill="none" stroke="{EDGE}" stroke-width="1.2"/>'
    )
    text(mx0 + 10, my + map_h - 10, "Kauai (159.8°W–159.3°W)", 9.5, MUTED, 600)
    colorbar(mx0, my + map_h + 14, "flameGrad", "0 ft", "flame length", "18+ ft")
    text(x0 + 16, my + map_h + 60, "2D float32 pixel matrix — cannot JOIN directly", 11.2, MUTED, 500)
    text(x0 + 16, my + map_h + 77, "with tabular parcel or demographic datasets.", 11.2, MUTED, 500)

    # Pre-decode WKB rings once
    rings = [parse_wkb_polygon(r["wkb"]) for r in cells]

    # ---- Panel 2: H3 Res 7 area-weighted mean
    x1 = x0 + cw + gap
    card(
        x1,
        f"H3 RES 7 · {n_cells} CELLS",
        AMBER,
        "Area-weighted mean",
        f"~{px_per_cell:,.0f}× reduction ({px_per_cell:,.0f} px / cell)",
    )
    mx1 = x1 + 16
    map_frame(mx1, my, "clipMean")
    parts.append('<g clip-path="url(#clipMean)">')
    for row, ring in zip(cells, rings):
        t = math.pow(min(max(row["mean"], 0.0) / mean_vmax, 1.0), 0.72)
        fill = rgb_hex(sample_ramp(FLAME_STOPS, t))
        pts_str = " ".join(
            f"{px:.1f},{py:.1f}" for px, py in (proj(mx1, my, lon, lat) for lon, lat in ring)
        )
        parts.append(
            f'<polygon points="{pts_str}" fill="{fill}" stroke="{BG}" stroke-width="0.65" stroke-linejoin="round"/>'
        )
    parts.append("</g>")
    parts.append(
        f'<rect x="{mx1:.1f}" y="{my:.1f}" width="{map_w}" height="{map_h}" rx="8" '
        f'fill="none" stroke="{EDGE}" stroke-width="1.2"/>'
    )
    text(mx1 + 10, my + map_h - 10, f"{n_cells} H3 res-7 rows (transfer=overlay)", 9.5, MUTED, 600)
    colorbar(mx1, my + map_h + 14, "flameGrad", "0 ft", "cell mean", "18+ ft")
    text(x1 + 16, my + map_h + 60, "Single streaming pass; each row holds a 64-bit", 11.2, MUTED, 500)
    text(x1 + 16, my + map_h + 77, f"{code('h3_index', AMBER)} ready for SQL / Polars joins.", 11.2, MUTED, 500)

    # ---- Panel 3: H3 Res 7 intra-cell stddev (distribution preserved)
    x2 = x1 + cw + gap
    card(
        x2,
        "DISTRIBUTION PRESERVED",
        EMERALD,
        "Intra-cell stddev",
        "captures ridge/valley spread per cell (+ min, max)",
    )
    mx2 = x2 + 16
    map_frame(mx2, my, "clipStd")
    parts.append('<g clip-path="url(#clipStd)">')
    for row, ring in zip(cells, rings):
        t = math.pow(min(max(row["stddev"], 0.0) / std_vmax, 1.0), 0.78)
        fill = rgb_hex(sample_ramp(STDDEV_STOPS, t))
        pts_str = " ".join(
            f"{px:.1f},{py:.1f}" for px, py in (proj(mx2, my, lon, lat) for lon, lat in ring)
        )
        parts.append(
            f'<polygon points="{pts_str}" fill="{fill}" stroke="{BG}" stroke-width="0.65" stroke-linejoin="round"/>'
        )
    parts.append("</g>")
    parts.append(
        f'<rect x="{mx2:.1f}" y="{my:.1f}" width="{map_w}" height="{map_h}" rx="8" '
        f'fill="none" stroke="{EDGE}" stroke-width="1.2"/>'
    )
    text(mx2 + 10, my + map_h - 10, "bright cells = steep fuel / terrain gradients", 9.5, MUTED, 600)
    colorbar(mx2, my + map_h + 14, "stdGrad", "0 ft", "cell stddev", "16+ ft")
    text(x2 + 16, my + map_h + 60, f"Preserves {code('mean, stddev, min, max', EMERALD)} and optional", 11.2, MUTED, 500)
    text(x2 + 16, my + map_h + 77, "quantiles/histograms — not just a blurred average.", 11.2, MUTED, 500)

    # Bottom provenance banner
    by_bar = top + ch + 16
    parts.append(
        f'<rect x="20" y="{by_bar}" width="{W - 40}" height="32" rx="8" fill="{CARD}" '
        f'stroke="{EDGE}" stroke-width="1.1"/>'
    )
    text(
        34,
        by_bar + 20,
        f"Real output from {code('dggs-stream-cli jsonl CFL_HI_wgs84_cog.tif -r 7 --transfer overlay', CYAN)} "
        f"· {total_px:,.0f} pixels → {n_cells} H3 cells.",
        11.2,
        MUTED,
        500,
    )

    parts.append("</svg>")
    content = "\n".join(parts) + "\n"
    ET.fromstring(content)
    out = ASSETS / "real_raster_to_dggs.svg"
    out.write_text(content, encoding="utf-8")
    print(f"wrote assets/real_raster_to_dggs.svg ({len(content) / 1024:.1f} KB, {n_cells} cells)")


if __name__ == "__main__":
    build_triptych()
