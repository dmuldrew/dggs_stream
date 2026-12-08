#!/usr/bin/env python3
"""Draw ``assets/memory_profile.svg`` from ``benchmarks/results/memory_profile.json``.

Left: the scan's peak heap against the raster's decompressed size, for single GeoTIFFs
of 1 to 36 Copernicus DEM tiles. Right: the heap over time during the largest scan.
Regenerate the data with ``benchmarks/benchmark_memory.py``. Run from anywhere::

    python3 scripts/generate_memory_figure.py
"""

from __future__ import annotations

import json
from html import escape
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "benchmarks" / "results" / "memory_profile.json"
OUT = ROOT / "assets" / "memory_profile.svg"

# The repository's dark-slate figure palette; the two series colours pass the dataviz
# validator against CARD (lightness band, chroma, CVD and normal-vision separation, contrast).
BG = "#0f172a"
CARD = "#1e293b"
EDGE = "#334155"
GRID = "#334155"
TEXT = "#f8fafc"
MUTED = "#94a3b8"
HEAP = "#0ea5e9"
RASTER = "#d97706"
FONT = "ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif"
MONO = "ui-monospace, SFMono-Regular, Menlo, monospace"

W, H = 1200, 560


def text(x, y, s, size=13, fill=TEXT, anchor="start", weight=400, family=FONT):
    return (
        f'<text x="{x:.1f}" y="{y:.1f}" font-family="{family}" font-size="{size}" '
        f'font-weight="{weight}" fill="{fill}" text-anchor="{anchor}">{s}</text>'
    )


def nice_ticks(top, count=4):
    """Round tick values up to `top`, and `top` as the axis maximum."""
    step = top / count
    magnitude = 10 ** len(str(int(step))) / 10
    step = next(m * magnitude for m in (1, 2, 2.5, 5, 10) if m * magnitude >= step)
    return [i * step for i in range(int(top // step) + 1)], top


class Panel:
    """A plot area at (x, y, w, h) with linear scales to x_max and y_max."""

    def __init__(self, x, y, w, h, x_max, y_max):
        self.x, self.y, self.w, self.h = x, y, w, h
        self.x_max, self.y_max = x_max, y_max

    def px(self, v):
        return self.x + v / self.x_max * self.w

    def py(self, v):
        return self.y + self.h - v / self.y_max * self.h

    def axes(self, x_ticks, y_ticks, x_fmt, y_fmt, x_label, y_label):
        out = []
        for t in y_ticks:
            y = self.py(t)
            out.append(
                f'<line x1="{self.x}" y1="{y:.1f}" x2="{self.x + self.w}" y2="{y:.1f}" stroke="{GRID}" stroke-width="1"/>'
            )
            out.append(
                text(self.x - 10, y + 4, y_fmt(t), 12, MUTED, "end", family=MONO)
            )
        for t in x_ticks:
            out.append(
                text(
                    self.px(t),
                    self.y + self.h + 20,
                    x_fmt(t),
                    12,
                    MUTED,
                    "middle",
                    family=MONO,
                )
            )
        out.append(
            text(
                self.x + self.w / 2, self.y + self.h + 44, x_label, 13, MUTED, "middle"
            )
        )
        out.append(text(self.x, self.y - 14, y_label, 13, MUTED))
        return out


def main():
    data = json.loads(DATA.read_text())
    runs = data["results"]
    largest = runs[-1]
    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" role="img" '
        f'aria-labelledby="title desc">',
        '<title id="title">Peak heap against raster size, and heap over time during the largest scan</title>',
        f'<desc id="desc">Scanning single GeoTIFFs of 1, 4, 16 and 36 Copernicus DEM tiles with '
        f"{escape(data['command'])}: decompressed size grows from {runs[0]['raster_mib']:.0f} to "
        f"{largest['raster_mib']:.0f} MiB while peak heap grows from {runs[0]['peak_heap_mib']:.0f} to "
        f"{largest['peak_heap_mib']:.0f} MiB. During the largest scan the heap levels off within the first "
        f"seconds and stays there for the remaining {largest['seconds']:.0f} seconds.</desc>",
        f'<rect width="{W}" height="{H}" fill="{BG}"/>',
        f'<rect x="16" y="16" width="{W - 32}" height="{H - 32}" rx="14" fill="{CARD}" stroke="{EDGE}"/>',
        text(
            44,
            58,
            f"The raster grows {largest['raster_mib'] / runs[0]['raster_mib']:.0f}×; "
            f"the scan's heap grows {largest['peak_heap_mib'] / runs[0]['peak_heap_mib']:.1f}×",
            21,
            weight=600,
        ),
        text(
            44,
            82,
            "Single GeoTIFFs of 1, 4, 16 and 36 Copernicus DEM GLO-30 tiles over Colorado (30 m float32), "
            f'<tspan font-family="{MONO}">{escape(data["command"])}</tspan>, median of {data["runs"]} runs',
            13,
            MUTED,
        ),
    ]

    # Left: peak heap and raster size, one MiB axis.
    x_ticks, x_max = nice_ticks(largest["raster_mib"] * 1.05)
    left = Panel(110, 140, 440, 280, x_max, x_max)
    mib = lambda v: f"{v:,.0f}"  # noqa: E731
    out += left.axes(x_ticks, x_ticks, mib, mib, "Raster, decompressed (MiB)", "MiB")
    raster_pts = " ".join(
        f"{left.px(r['raster_mib']):.1f},{left.py(r['raster_mib']):.1f}" for r in runs
    )
    heap_pts = " ".join(
        f"{left.px(r['raster_mib']):.1f},{left.py(r['peak_heap_mib']):.1f}"
        for r in runs
    )
    out.append(
        f'<polyline points="{raster_pts}" fill="none" stroke="{RASTER}" stroke-width="2" stroke-dasharray="6 5"/>'
    )
    out.append(
        f'<polyline points="{heap_pts}" fill="none" stroke="{HEAP}" stroke-width="2"/>'
    )
    for r in runs:
        for value, color in ((r["raster_mib"], RASTER), (r["peak_heap_mib"], HEAP)):
            out.append(
                f'<circle cx="{left.px(r["raster_mib"]):.1f}" cy="{left.py(value):.1f}" r="4.5" '
                f'fill="{color}" stroke="{CARD}" stroke-width="2"/>'
            )
    end = left.px(largest["raster_mib"])
    out.append(
        text(
            end - 10,
            left.py(largest["raster_mib"]) + 4,
            f"Raster size, {largest['raster_mib']:,.0f} MiB",
            13,
            TEXT,
            "end",
        )
    )
    out.append(
        text(
            end - 10,
            left.py(largest["peak_heap_mib"]) - 14,
            f"Peak heap, {largest['peak_heap_mib']:.0f} MiB",
            13,
            TEXT,
            "end",
            600,
        )
    )
    # Right: heap over time during the largest scan.
    series = largest["series"]
    t_ticks, t_max = nice_ticks(series[-1][0] * 1.02)
    y_ticks, y_max = nice_ticks(largest["peak_heap_mib"] * 1.25)
    right = Panel(680, 140, 470, 280, t_max, y_max)
    out += right.axes(
        t_ticks,
        y_ticks,
        lambda v: f"{v:.0f}",
        mib,
        "Seconds into the scan",
        "Heap (MiB)",
    )
    line = " ".join(f"{right.px(t):.1f},{right.py(v):.1f}" for t, v in series)
    out.append(
        f'<polyline points="{line}" fill="none" stroke="{HEAP}" stroke-width="2" stroke-linejoin="round"/>'
    )
    out.append(
        text(
            right.x + right.w,
            right.py(largest["peak_heap_mib"]) - 12,
            f"{largest['tiles']} tiles ({largest['width']:,} × {largest['height']:,} px): "
            f"peak {largest['peak_heap_mib']:.0f} MiB",
            13,
            TEXT,
            "end",
            600,
        )
    )

    out.append(
        text(
            44,
            H - 44,
            "Heap is resident anonymous memory (RssAnon): cell accumulators plus decode and prefetch "
            "buffers; the kernel's page cache for the file is not counted.",
            12,
            MUTED,
        )
    )
    out.append(
        text(
            44,
            H - 26,
            "Elevation: Copernicus DEM GLO-30, © DLR e.V. 2010–2014 and © Airbus Defence and Space GmbH "
            "2014–2018, provided under COPERNICUS by the European Union and ESA; all rights reserved.",
            11,
            MUTED,
        )
    )
    out.append("</svg>")
    OUT.write_text("\n".join(out) + "\n")
    print(f"wrote {OUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
