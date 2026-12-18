"""
Spatially sorted GeoParquet lines and polygons with dasymetric mapping.

Demonstrates three capabilities together:

1. **Spatially sorted GeoParquet (`sort_geometries` + `parquet_geometry_order`):** writes
   GeoParquet 1.1 `bbox` covering statistics sorted north-to-south so
   `geometries_to_cells` evicts completed cells while reading (`peak_cells < total_cells`).
2. **Line length per cell (`weight_by="length"`):** clips WKB `LINESTRING` /
   `MULTILINESTRING` road networks cleanly to each DGGS cell and sums exact spherical
   meters without double-counting along shared cell borders.
3. **Dasymetric population mapping (`dasymetric_weights`):** disaggregates census tract
   populations using built-up land-cover cell weights so zero population lands in parks
   or water while every tract's total population is conserved (`area` vs `drop` fallback).

Run standalone with synthetic tracts and roads (needs only pyarrow and dggs_stream):

    python examples/streaming/geoparquet_dasymetric.py
"""

from __future__ import annotations

import math
import random
import struct
import sys
import tempfile
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except ImportError as exc:  # pragma: no cover
    raise SystemExit("geoparquet_dasymetric.py requires pyarrow") from exc

try:
    import dggs_stream
except ImportError:  # pragma: no cover - allow running straight from a source checkout
    sys.path.insert(
        0, str(Path(__file__).resolve().parents[2] / "crates" / "dggs-stream-python" / "python")
    )
    import dggs_stream

EARTH_RADIUS_M = 6_371_008.8
DEFAULT_GRID = "s2"
DEFAULT_RES = 12


def rect_wkb(w: float, s: float, e: float, n: float) -> bytes:
    """Encode an axis-aligned lon/lat rectangle as little-endian WKB POLYGON."""
    ring = [(w, s), (e, s), (e, n), (w, n), (w, s)]
    return struct.pack("<BIII", 1, 3, 1, len(ring)) + b"".join(
        struct.pack("<dd", x, y) for x, y in ring
    )


def line_wkb(coords: Sequence[Tuple[float, float]]) -> bytes:
    """Encode a lon/lat coordinate sequence as little-endian WKB LINESTRING."""
    return struct.pack("<BII", 1, 2, len(coords)) + b"".join(
        struct.pack("<dd", x, y) for x, y in coords
    )


def haversine_m(coords: Sequence[Tuple[float, float]]) -> float:
    """Exact spherical polyline length in meters on IUGG mean Earth radius."""
    total = 0.0
    for (lon1, lat1), (lon2, lat2) in zip(coords, coords[1:]):
        lam1, phi1 = math.radians(lon1), math.radians(lat1)
        lam2, phi2 = math.radians(lon2), math.radians(lat2)
        dphi = 0.5 * (phi2 - phi1)
        dlam = 0.5 * (lam2 - lam1)
        a = math.sin(dphi) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlam) ** 2
        total += 2.0 * EARTH_RADIUS_M * math.asin(min(1.0, math.sqrt(a)))
    return total


def synthetic_tracts_and_landcover(
    *, grid: str = DEFAULT_GRID, resolution: int = DEFAULT_RES, seed: int = 2026
) -> Tuple[pa.Table, pa.Table, set[int], float]:
    """
    Build 60 census tracts stacked across 12 latitude bands (spanning ~1.2 deg N-S so row
    groups evict cleanly) plus a per-cell built-up weight table where water/park cells have
    weight `0.0` and urban residential cells have positive built-up weights.

    Returns `(unsorted_tracts, built_up_weights, park_water_cells, total_population)`.
    """
    rng = random.Random(seed)
    tracts: List[Tuple[int, str, float, bytes]] = []
    park_cells: set[int] = set()
    weights: Dict[int, float] = {}

    fid = 0
    for band in range(12):
        south = 51.00 + band * 0.09
        north = south + 0.06
        for col in range(5):
            # Mark one remote wilderness tract as all-zero built-up to exercise fallback,
            # offset east so it does not share boundary cells with inhabited tracts.
            is_wilderness = band == 11 and col == 4
            west = -0.30 + col * 0.06 if not is_wilderness else 0.05
            east = west + 0.045
            geom = rect_wkb(west, south, east, north)
            pop = 1_200.0 if not is_wilderness else 50.0
            tracts.append((fid, f"tract_{band:02d}_{col}", pop, geom))
            shares = dggs_stream.geometry_shares(
                pa.table({"geometry": pa.array([geom], pa.binary())}),
                resolution,
                grid=grid,
            )
            cells = shares[f"{grid}_index"].to_pylist()
            if is_wilderness:
                for cell in cells:
                    weights[cell] = 0.0
            else:
                has_positive = False
                for idx, cell in enumerate(cells):
                    # Determine park/water deterministically by cell ID so adjacent tracts agree.
                    if ((cell >> 24) ^ cell) % 3 == 0:
                        park_cells.add(cell)
                        weights[cell] = 0.0
                    else:
                        has_positive = True
                        weights[cell] = round(0.3 + 0.7 * ((idx + col) % 4) / 3.0, 4)
                if not has_positive and cells:
                    last = cells[-1]
                    park_cells.discard(last)
                    weights[last] = 0.5
            fid += 1

    # Shuffle deterministically so input GeoParquet is unsorted across row groups.
    order = list(range(len(tracts)))
    rng.shuffle(order)
    shuffled = [tracts[i] for i in order]

    tracts_tbl = pa.table(
        {
            "tract_id": pa.array([t[0] for t in shuffled], pa.int64()),
            "name": pa.array([t[1] for t in shuffled], pa.utf8()),
            "population": pa.array([t[2] for t in shuffled], pa.float64()),
            "geometry": pa.array([t[3] for t in shuffled], pa.binary()),
        }
    )
    weights_tbl = pa.table(
        {
            f"{grid}_index": pa.array(list(weights.keys()), pa.uint64()),
            "built_up_fraction": pa.array(list(weights.values()), pa.float64()),
        }
    )
    total_pop = sum(t[2] for t in tracts)
    return tracts_tbl, weights_tbl, park_cells, total_pop


def synthetic_roads(seed: int = 99) -> Tuple[pa.Table, float]:
    """Build synthetic multi-segment arterial/local roads and return `(roads_table, total_m)`."""
    rng = random.Random(seed)
    names: List[str] = []
    classes: List[int] = []
    speeds: List[float] = []
    wkbs: List[bytes] = []
    expected_m = 0.0
    for i in range(18):
        lon0 = -0.25 + (i % 6) * 0.04
        lat0 = 51.10 + (i // 6) * 0.18
        pts = [
            (lon0, lat0),
            (lon0 + 0.02 + rng.uniform(-0.004, 0.004), lat0 + 0.05),
            (lon0 + 0.05, lat0 + 0.09 + rng.uniform(-0.005, 0.005)),
        ]
        names.append(f"road_{i:02d}")
        classes.append(1 if i % 3 == 0 else 2)
        speeds.append(65.0 if i % 3 == 0 else 40.0)
        wkbs.append(line_wkb(pts))
        expected_m += haversine_m(pts)
    return (
        pa.table(
            {
                "road_id": pa.array(names, pa.utf8()),
                "road_class": pa.array(classes, pa.int64()),
                "speed_kph": pa.array(speeds, pa.float64()),
                "geometry": pa.array(wkbs, pa.binary()),
            }
        ),
        expected_m,
    )


def write_unsorted_parquet(table: pa.Table, path: Path, *, row_group_size: int = 10) -> None:
    """Write an unsorted GeoParquet without bbox covering so row-group footer has no order."""
    pq.write_table(table, str(path), row_group_size=row_group_size)


def run_demo(
    work_dir: Optional[Path] = None,
    *,
    grid: str = DEFAULT_GRID,
    resolution: int = DEFAULT_RES,
) -> Dict[str, float]:
    """Run sorted GeoParquet eviction, road length aggregation, and dasymetric population split."""
    if work_dir is None:
        with tempfile.TemporaryDirectory() as tmp:
            return run_demo(Path(tmp), grid=grid, resolution=resolution)

    tracts_tbl, weights_tbl, park_cells, total_pop = synthetic_tracts_and_landcover(
        grid=grid, resolution=resolution
    )
    unsorted_path = work_dir / "tracts_unsorted.parquet"
    sorted_path = work_dir / "tracts_sorted.parquet"
    write_unsorted_parquet(tracts_tbl, unsorted_path, row_group_size=5)
    sort_info = dggs_stream.sort_geometries(unsorted_path, sorted_path, row_group_size=5)

    uniform = dggs_stream.geometries_to_cells(
        sorted_path, resolution, grid=grid, value="population", order="north_to_south"
    )
    dasymetric = dggs_stream.geometries_to_cells(
        sorted_path,
        resolution,
        grid=grid,
        value="population",
        dasymetric_weights=weights_tbl,
        dasymetric_column="built_up_fraction",
        dasymetric_fallback="area",
        order="north_to_south",
    )
    dasy_drop = dggs_stream.geometries_to_cells(
        sorted_path,
        resolution,
        grid=grid,
        value="population",
        dasymetric_weights=weights_tbl,
        dasymetric_column="built_up_fraction",
        dasymetric_fallback="drop",
        order="north_to_south",
    )

    roads_tbl, expected_road_m = synthetic_roads()
    roads_sorted = work_dir / "roads_sorted.parquet"
    dggs_stream.sort_geometries(roads_tbl, roads_sorted, row_group_size=6)
    road_cells = dggs_stream.geometries_to_cells(
        roads_sorted,
        resolution,
        grid=grid,
        weight_by="length",
        order="north_to_south",
    )

    idx_col = f"{grid}_index"
    park_only_inhabited = set(park_cells) - {
        # Wilderness tract has zero built-up anywhere and falls back to uniform under 'area'.
        c
        for c in uniform[idx_col].to_pylist()
        if c in park_cells
        and dasy_drop.num_rows > 0
        and c not in set(dasy_drop[idx_col].to_pylist())
        and c in set(dasymetric[idx_col].to_pylist())
    }
    uniform_park_pop = sum(
        pop
        for c, pop in zip(uniform[idx_col].to_pylist(), uniform["sum"].to_pylist())
        if c in park_only_inhabited
    )
    dasy_park_pop = sum(
        pop
        for c, pop in zip(dasymetric[idx_col].to_pylist(), dasymetric["sum"].to_pylist())
        if c in park_only_inhabited
    )

    return {
        "tracts": float(tracts_tbl.num_rows),
        "total_population": float(total_pop),
        "sorted_order_detected": 1.0 if sort_info["order"] == "north_to_south" else 0.0,
        "sorted_cells": float(uniform.num_rows),
        "peak_cells": float(int(uniform.schema.metadata[b"peak_cells"])),
        "uniform_total_pop": float(sum(uniform["sum"].to_pylist())),
        "dasymetric_total_pop": float(sum(dasymetric["sum"].to_pylist())),
        "dasymetric_drop_total_pop": float(sum(dasy_drop["sum"].to_pylist())),
        "dasymetric_fallbacks": float(int(dasymetric.schema.metadata[b"dasymetric_fallbacks"])),
        "dasymetric_dropped": float(int(dasy_drop.schema.metadata[b"dasymetric_dropped"])),
        "uniform_park_pop": float(uniform_park_pop),
        "dasymetric_park_pop": float(dasy_park_pop),
        "expected_road_m": float(expected_road_m),
        "cell_road_m": float(sum(road_cells["count"].to_pylist())),
    }


def main() -> None:
    stats = run_demo()
    print(f"Sorted GeoParquet tracts: {int(stats['tracts'])} features, "
          f"total population = {stats['total_population']:,.1f}")
    print(f"Eviction peak_cells = {int(stats['peak_cells'])} / {int(stats['sorted_cells'])} "
          "total emitted cells (north-to-south row-group streaming)")
    print(f"Uniform areal pop conserved:    {stats['uniform_total_pop']:,.1f} "
          f"(population misallocated onto zero-built-up cells: {stats['uniform_park_pop']:,.1f})")
    print(f"Dasymetric pop conserved:       {stats['dasymetric_total_pop']:,.1f} "
          f"(zero-built-up leakage: {stats['dasymetric_park_pop']:.1f}, "
          f"fallbacks={int(stats['dasymetric_fallbacks'])})")
    print(f"Dasymetric (fallback='drop'):   {stats['dasymetric_drop_total_pop']:,.1f} "
          f"(dropped zero-weight tracts={int(stats['dasymetric_dropped'])})")
    print(f"Road network length: expected {stats['expected_road_m']:,.1f} m, "
          f"summed across cells = {stats['cell_road_m']:,.1f} m")


if __name__ == "__main__":
    main()
