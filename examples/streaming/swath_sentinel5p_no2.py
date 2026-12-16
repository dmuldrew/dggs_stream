"""Sentinel-5P NO2 & MODIS/VIIRS bow-tie swath streaming onto DGGS cells.

Demonstrates `swath_to_cells()` and `SwathCellsReader` with:
  1. Polar-turning Sentinel-5P orbits (ascending over 60N -> 88N -> descending 60N)
     using `eviction_key='scanline'` so finished cells leave memory mid-orbit.
  2. Explicit 4-corner pixel footprint polygons (unwrapped cleanly across +-180 deg)
     with `footprint='polygon'` and quality screening (`qa_min=0.75`).
  3. Two-day UTC compositing (`composite='daily'`) across multiple orbits.
  4. MODIS/VIIRS bow-tie sweep overlap comparison (`average`, `cutline`, `first`).

Run directly:
    PYTHONPATH=crates/dggs-stream-python/python python3 examples/streaming/swath_sentinel5p_no2.py
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import dggs_stream


def _synthetic_polar_orbit(
    granule_id: int,
    day: int,
    rows: int = 36,
    cols: int = 4,
) -> dict[str, Any]:
    """Generate a synthetic Sentinel-5P-style polar orbit with 4-corner pixel bounds."""
    base_ms = int(datetime(2025, 6, day, 11, 0, tzinfo=timezone.utc).timestamp() * 1000)
    lons: list[list[float]] = []
    lats: list[list[float]] = []
    vals: list[list[float]] = []
    qa: list[list[float]] = []
    lon_bounds: list[list[list[float]]] = []
    lat_bounds: list[list[list[float]]] = []
    times: list[int] = []

    for r in range(rows):
        t = r / max(1, rows - 1)
        # Orbit climbs 55N -> 88N then descends 88N -> 55N across the nightside antimeridian.
        lat_c = 55.0 + 33.0 * (2.0 * t) if t <= 0.5 else 88.0 - 33.0 * (2.0 * (t - 0.5))
        lon_c = -10.0 if t <= 0.5 else 179.9
        times.append(base_ms + r * 2_000)
        row_lo, row_la, row_v, row_q, row_lb, row_lab = [], [], [], [], [], []
        for c in range(cols):
            off = (c - (cols - 1) * 0.5) * 0.25
            lo = lon_c + off
            la = lat_c
            row_lo.append(lo)
            row_la.append(la)
            row_v.append(12.0 + 0.08 * la + 2.5 * granule_id)
            row_q.append(0.35 if (r + c) % 6 == 0 else 0.92)
            row_lb.append([lo - 0.12, lo + 0.12, lo + 0.12, lo - 0.12])
            row_lab.append([la - 0.12, la - 0.12, la + 0.12, la + 0.12])
        lons.append(row_lo)
        lats.append(row_la)
        vals.append(row_v)
        qa.append(row_q)
        lon_bounds.append(row_lb)
        lat_bounds.append(row_lab)

    return {
        "granule_id": granule_id,
        "lon": lons,
        "lat": lats,
        "value": vals,
        "lon_bounds": lon_bounds,
        "lat_bounds": lat_bounds,
        "qa": qa,
        "time": times,
    }


def run_demo() -> dict[str, Any]:
    orbit_day1 = _synthetic_polar_orbit(granule_id=0, day=14)
    orbit_day2 = _synthetic_polar_orbit(granule_id=1, day=15)

    # 1. Stream two polar-crossing Sentinel-5P orbits into daily H3 composites.
    with dggs_stream.swath_to_cells(
        [orbit_day1, orbit_day2],
        3,
        grid="h3",
        footprint="polygon",
        footprint_weight="area",
        qa_min=0.75,
        composite="daily",
        block_scanlines=4,
        stream=True,
    ) as reader:
        daily = reader.read_all()
        stats = reader.stats

    print(
        f"Sentinel-5P daily composite: {daily.num_rows} cell-day rows "
        f"(evicting={stats['evicting']}, key={stats['eviction_key']}, "
        f"peak_cells={stats['peak_cells']}/{daily.num_rows}, "
        f"qa_filtered={stats['pixels_qa_filtered']}/{stats['pixels_total']})"
    )

    # 2. MODIS/VIIRS bow-tie overlap between detector sweeps (detector_rows=2).
    bowtie = {
        "granule_id": 0,
        "lon": [[-122.4, -122.4], [-122.4, -122.4], [-122.4, -122.4], [-122.4, -122.4]],
        "lat": [[37.75, 37.75], [37.75, 37.75], [37.75, 37.75], [37.75, 37.75]],
        "value": [[10.0, 10.0], [10.0, 10.0], [50.0, 50.0], [50.0, 50.0]],
        "view_zenith": [[42.0, 42.0], [42.0, 42.0], [4.0, 4.0], [4.0, 4.0]],
    }
    means = {}
    for rule in ("average", "cutline", "first"):
        tbl = dggs_stream.swath_to_cells(
            bowtie,
            6,
            footprint="center",
            overlap_rule=rule,
            detector_rows=2,
        )
        means[rule] = tbl.column("mean").to_pylist()[0]
    print(f"MODIS/VIIRS bow-tie means by overlap_rule: {means}")
    return {"daily": daily, "stats": stats, "bowtie_means": means}


if __name__ == "__main__":
    run_demo()
