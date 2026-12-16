"""
Privacy-preserving mobility and cellular signal maps with adaptive k-anonymity rollups.

Demonstrates why plain `min_count` filtering both leaks lone hyperactive devices (one
device emitting 200 pings passes `min_count=10`) and erases rural coverage, whereas
`rollup_k_anonymous` rolls sparse cells up their DGGS hierarchy (S2 by default for exact
4-to-1 containment) until every emitted cell holds at least `k` distinct devices.

Run standalone with synthetic telemetry (no external data or Kafka broker needed):

    python examples/streaming/anonymous_telemetry.py
"""

from __future__ import annotations

import math
import random
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

try:
    import pyarrow as pa
except ImportError as exc:  # pragma: no cover
    raise SystemExit("anonymous_telemetry.py requires pyarrow") from exc

try:
    import dggs_stream
except ImportError:  # pragma: no cover - allow running straight from a source checkout
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "crates" / "dggs-stream-python" / "python"))
    import dggs_stream

FINE_RESOLUTION = 14
MIN_RESOLUTION = 11
DEFAULT_GRID = "s2"
DEFAULT_K = 10


def synthetic_telemetry(seed: int = 2026) -> pa.Table:
    """
    Generate a deterministic synthetic handset RSRP (signal strength, dBm) telemetry feed
    covering five contrasting density regimes:

    1. **Downtown core**: ~80 devices spread tightly across S2 level-14 cells (~0.3 km²),
       dense enough to remain at `resolution=14`.
    2. **Suburban ring**: ~35 devices roaming across sibling level-14 cell boundaries so
       individual cells sit below `k=10` while each level-13 parent clears `k=10`
       without double-counting devices that crossed edges.
    3. **Rural valley**: ~18 devices scattered across a level-12/11 valley corridor.
    4. **Isolated remote hikers**: 3 devices far outside town; suppressed even at
       `min_resolution=11`.
    5. **Lone hyperactive device**: 1 stationary sensor/device far away emitting 200 pings
       into a single level-14 cell (`count=200`, `distinct_devices=1`) — passes a naive
       `min_count=10` filter, caught by `rollup_k_anonymous`.
    """
    rng = random.Random(seed)
    t0 = datetime(2026, 6, 1, 9, 0, tzinfo=timezone.utc)

    devices: List[str] = []
    times: List[datetime] = []
    lons: List[float] = []
    lats: List[float] = []
    rsrp_dbm: List[float] = []

    def add_ping(device: str, step_s: int, lon: float, lat: float, signal: float) -> None:
        devices.append(device)
        times.append(t0 + timedelta(seconds=step_s))
        lons.append(lon)
        lats.append(lat)
        rsrp_dbm.append(signal)

    # 1. Downtown core (~0.008 deg box -> several dense S2 level-14 cells around -122.41, 37.78).
    downtown_anchors = [
        (-122.4110, 37.7810, -76.0),
        (-122.4060, 37.7810, -78.0),
        (-122.4110, 37.7760, -74.0),
    ]
    for c_idx, (clon, clat, base_sig) in enumerate(downtown_anchors):
        for d in range(26):
            dev = f"dt_{c_idx}_{d:02d}"
            for p in range(6):
                add_ping(
                    dev,
                    p * 60 + rng.randint(0, 50),
                    clon + rng.uniform(-0.0012, 0.0012),
                    clat + rng.uniform(-0.0012, 0.0012),
                    base_sig + rng.gauss(0.0, 2.5),
                )

    # 2. Suburban ring (~0.025 deg east): 36 devices crossing sibling edges in the same S2 level-13 parent.
    suburb_center = (-122.378, 37.780)
    for d in range(36):
        dev = f"sub_{d:02d}"
        dx0 = rng.uniform(-0.0045, 0.0045)
        dy0 = rng.uniform(-0.0045, 0.0045)
        for p in range(8):
            add_ping(
                dev,
                p * 75 + rng.randint(0, 40),
                suburb_center[0] + dx0 + (p - 3.5) * 0.00055,
                suburb_center[1] + dy0 + ((p % 3) - 1) * 0.00045,
                -89.0 + rng.gauss(0.0, 3.0),
            )

    # 3. Rural valley (~0.07 deg south): 22 devices spread across a level-12/11 valley corridor.
    valley_center = (-122.330, 37.705)
    for d in range(22):
        dev = f"val_{d:02d}"
        lon = valley_center[0] + rng.uniform(-0.015, 0.015)
        lat = valley_center[1] + rng.uniform(-0.015, 0.015)
        for p in range(5):
            add_ping(
                dev,
                p * 120 + rng.randint(0, 60),
                lon + rng.uniform(-0.0008, 0.0008),
                lat + rng.uniform(-0.0008, 0.0008),
                -101.0 + rng.gauss(0.0, 3.5),
            )

    # 4. Isolated remote hikers (~0.35 deg north-east): only 3 distinct devices.
    for d in range(3):
        dev = f"hiker_{d:02d}"
        for p in range(5):
            add_ping(
                dev,
                p * 180,
                -122.020 + d * 0.002,
                38.120 + rng.uniform(-0.0005, 0.0005),
                -114.0 + rng.gauss(0.0, 2.0),
            )

    # 5. Lone stationary device far away emitting 200 pings from one spot.
    for p in range(200):
        add_ping(
            "lone_beacon_01",
            p * 10,
            -121.850,
            37.980,
            -68.0 + rng.gauss(0.0, 1.0),
        )

    # Shuffle deterministically to emulate out-of-order network arrivals.
    order = list(range(len(devices)))
    rng.shuffle(order)

    return pa.table(
        {
            "device_id": pa.array([devices[i] for i in order], pa.utf8()),
            "time": pa.array([times[i] for i in order], pa.timestamp("ms", tz="UTC")),
            "lon": pa.array([lons[i] for i in order], pa.float64()),
            "lat": pa.array([lats[i] for i in order], pa.float64()),
            "rsrp_dbm": pa.array([rsrp_dbm[i] for i in order], pa.float64()),
        }
    )


def naive_min_count(
    pings: pa.Table,
    *,
    k: int = DEFAULT_K,
    resolution: int = FINE_RESOLUTION,
    grid: str = DEFAULT_GRID,
) -> pa.Table:
    """
    Plain `points_to_cells(..., min_count=k)` baseline — counts raw pings, not distinct
    devices, so a single noisy device with >= k pings leaks through.
    """
    return dggs_stream.points_to_cells(
        pings,
        resolution,
        grid=grid,
        value="rsrp_dbm",
        min_count=float(k),
    )


def anonymous_map(
    pings: pa.Table,
    *,
    k: int = DEFAULT_K,
    resolution: int = FINE_RESOLUTION,
    min_resolution: int = MIN_RESOLUTION,
    grid: str = DEFAULT_GRID,
    mode: str = "collapse",
    quantiles: Optional[Sequence[str]] = ("p50", "p90"),
    return_stats: bool = False,
) -> Any:
    """One-shot adaptive k-anonymity rollup over a batch of telemetry pings."""
    return dggs_stream.rollup_k_anonymous(
        pings,
        k=k,
        min_resolution=min_resolution,
        resolution=resolution,
        grid=grid,
        entity="device_id",
        value="rsrp_dbm",
        quantiles=quantiles,
        mode=mode,
        return_stats=return_stats,
    )


class WindowedAnonymousRollup:
    """
    Two-stage streaming rollup across micro-batches or Kafka/Spark partitions:

    1. Each worker/micro-batch calls `update(batch)` to build compacted `(partial_state,
       entity_state)` rows without emitting fine cells.
    2. Once the window closes, `finalize()` runs the adaptive k-anonymity rollup across
       all accumulated partitions.
    """

    def __init__(
        self,
        *,
        k: int = DEFAULT_K,
        resolution: int = FINE_RESOLUTION,
        min_resolution: int = MIN_RESOLUTION,
        grid: str = DEFAULT_GRID,
        mode: str = "collapse",
        quantiles: Optional[Sequence[str]] = ("p50", "p90"),
    ) -> None:
        self.k = k
        self.resolution = resolution
        self.min_resolution = min_resolution
        self.grid = grid
        self.mode = mode
        self.quantiles = quantiles
        self._levels: List[Optional[pa.Table]] = []

    def update(self, batch: pa.Table) -> None:
        if batch.num_rows == 0:
            return
        part = dggs_stream.rollup_k_anonymous(
            batch,
            k=self.k,
            resolution=self.resolution,
            grid=self.grid,
            entity="device_id",
            value="rsrp_dbm",
            quantiles=self.quantiles,
            partial=True,
        )
        # Level i holds 2**i batches. Merge equal-sized runs and commit only
        # after every merge succeeds so failed updates preserve the window.
        level = 0
        while level < len(self._levels) and self._levels[level] is not None:
            part = dggs_stream.rollup_k_anonymous(
                [self._levels[level], part],
                k=self.k,
                grid=self.grid,
                quantiles=self.quantiles,
                partial=True,
            )
            level += 1
        self._levels[: level + 1] = [None] * level + [part]

    def finalize(self, *, return_stats: bool = False) -> Any:
        if not self._levels:
            empty = pa.table(
                {
                    "lon": pa.array([], pa.float64()),
                    "lat": pa.array([], pa.float64()),
                    "device_id": pa.array([], pa.utf8()),
                    "rsrp_dbm": pa.array([], pa.float64()),
                }
            )
            return anonymous_map(
                empty,
                k=self.k,
                resolution=self.resolution,
                min_resolution=self.min_resolution,
                grid=self.grid,
                mode=self.mode,
                quantiles=self.quantiles,
                return_stats=return_stats,
            )
        return dggs_stream.rollup_k_anonymous(
            [run for run in reversed(self._levels) if run is not None],
            k=self.k,
            min_resolution=self.min_resolution,
            grid=self.grid,
            quantiles=self.quantiles,
            mode=self.mode,
            return_stats=return_stats,
        )


def verify_k_anonymity(
    pings: pa.Table,
    result: pa.Table,
    *,
    k: int = DEFAULT_K,
    grid: str = DEFAULT_GRID,
    fine_resolution: Optional[int] = None,
) -> Dict[int, int]:
    """
    Independent auditor: recompute distinct `device_id` counts for every emitted cell from
    the raw pings, verify each cell holds `>= k` distinct devices, and verify no emitted cell
    is an ancestor of another. Returns `{cell_id: distinct_device_count}`.
    """
    idx_col = f"{grid}_index"
    emitted_res = result["resolution"].to_pylist()
    emitted_cells = result[idx_col].to_pylist()
    emitted_set = set(emitted_cells)
    assert len(emitted_set) == len(emitted_cells), "duplicate output cells"

    by_res: Dict[int, set[int]] = defaultdict(set)
    for res, cell in zip(emitted_res, emitted_cells):
        by_res[res].add(cell)
        for pr in range(res):
            ancestor = dggs_stream.cell_to_parent(cell, pr, grid=grid)
            assert ancestor not in emitted_set, (
                f"overlap: cell {cell} at res {res} shares emitted ancestor {ancestor} at res {pr}"
            )

    cell_devices: Dict[int, set[str]] = {c: set() for c in emitted_cells}
    resolutions = sorted(by_res)
    if fine_resolution is None:
        fine_res = max([FINE_RESOLUTION, *resolutions]) if grid == DEFAULT_GRID else (max(resolutions) if resolutions else 0)
    else:
        fine_res = max([fine_resolution, *resolutions]) if resolutions else fine_resolution
    for dev, lon, lat, signal in zip(
        pings["device_id"].to_pylist(),
        pings["lon"].to_pylist(),
        pings["lat"].to_pylist(),
        pings["rsrp_dbm"].to_pylist(),
    ):
        if (
            not resolutions
            or dev is None
            or lon is None
            or not math.isfinite(lon)
            or lat is None
            or not -90 <= lat <= 90
            or signal is None
            or not math.isfinite(signal)
        ):
            continue
        leaf = dggs_stream.lonlat_to_cell(lon, lat, fine_res, grid=grid)
        for res in resolutions:
            cell = leaf if res == fine_res else dggs_stream.cell_to_parent(leaf, res, grid=grid)
            if cell in by_res[res]:
                cell_devices[cell].add(dev)

    counts = {cell: len(devs) for cell, devs in cell_devices.items()}
    leaks = {cell: cnt for cell, cnt in counts.items() if cnt < k}
    assert not leaks, f"privacy violation: cells below k={k}: {leaks}"
    return counts


def _resolution_histogram(result: pa.Table) -> Dict[int, Tuple[int, float]]:
    hist: Dict[int, Tuple[int, float]] = {}
    for res, cnt in zip(result["resolution"].to_pylist(), result["count"].to_pylist()):
        n_cells, n_pings = hist.get(res, (0, 0.0))
        hist[res] = (n_cells + 1, n_pings + cnt)
    return dict(sorted(hist.items()))


def main() -> None:
    pings = synthetic_telemetry()
    naive = naive_min_count(pings)
    naive_leaks = {
        cell: cnt
        for cell, cnt in verify_raw_devices(pings, naive).items()
        if cnt < DEFAULT_K
    }

    collapsed, c_stats = anonymous_map(pings, mode="collapse", return_stats=True)
    preserved, p_stats = anonymous_map(pings, mode="preserve_dense", return_stats=True)

    c_devs = verify_k_anonymity(pings, collapsed)
    p_devs = verify_k_anonymity(pings, preserved)

    print(
        f"Input: {pings.num_rows} pings from "
        f"{len(set(pings['device_id'].to_pylist()))} devices "
        f"(S2 target res {FINE_RESOLUTION}, min_resolution {MIN_RESOLUTION}, k={DEFAULT_K})\n"
    )
    print(
        f"Naive min_count={DEFAULT_K}: {naive.num_rows} cells emitted, "
        f"PRIVACY LEAKS = {len(naive_leaks)} cell(s) with < {DEFAULT_K} distinct devices "
        f"(min distinct = {min(naive_leaks.values()) if naive_leaks else 'n/a'})"
    )

    for label, tbl, stats, devs in [
        ("rollup_k_anonymous(mode='collapse')", collapsed, c_stats, c_devs),
        ("rollup_k_anonymous(mode='preserve_dense')", preserved, p_stats, p_devs),
    ]:
        suppressed_pts = float(stats["suppressed_points"])
        suppressed_cells = int(stats["suppressed_cells"])
        kept_pings = sum(tbl["count"].to_pylist())
        print(
            f"\n{label}: {tbl.num_rows} cells, {int(kept_pings)} pings kept, "
            f"{suppressed_cells} suppressed ({int(suppressed_pts)} pings), "
            f"min distinct devices = {min(devs.values())}"
        )
        for res, (n_cells, n_pings) in _resolution_histogram(tbl).items():
            print(f"  S2 level {res}: {n_cells:2d} cell(s), {int(n_pings):4d} pings")


def verify_raw_devices(
    pings: pa.Table,
    result: pa.Table,
    *,
    grid: str = DEFAULT_GRID,
) -> Dict[int, int]:
    """Count distinct devices in each row of a single-resolution or mixed-resolution table."""
    idx_col = f"{grid}_index"
    by_res: Dict[int, set[int]] = defaultdict(set)
    for res, cell in zip(result["resolution"].to_pylist(), result[idx_col].to_pylist()):
        by_res[res].add(cell)
    cell_devices: Dict[int, set[str]] = {c: set() for c in result[idx_col].to_pylist()}
    for dev, lon, lat in zip(
        pings["device_id"].to_pylist(),
        pings["lon"].to_pylist(),
        pings["lat"].to_pylist(),
    ):
        for res, cells in by_res.items():
            cell = dggs_stream.lonlat_to_cell(lon, lat, res, grid=grid)
            if cell in cells:
                cell_devices[cell].add(dev)
    return {cell: len(devs) for cell, devs in cell_devices.items()}


if __name__ == "__main__":
    main()
