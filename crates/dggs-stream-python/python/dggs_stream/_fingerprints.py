"""Fingerprints of places: compact descriptions built from cell aggregates."""

from __future__ import annotations

import math
import numbers
import re
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union

from ._enrich import _Histograms
from ._options import _normalize_grid
from ._partitions import _as_pyarrow_table

HOURS_PER_WEEK = 168


def hour_of_week(times: Any, timezone: Union[str, Any] = "UTC") -> Any:
    """
    The local hour of the week of each time: 0 for Monday 00:00 to 01:00, 167 for Sunday
    23:00 to 24:00.

    `times` is a timestamp array or column; times without a zone are taken as UTC.
    `timezone` is an IANA name such as `"Europe/Paris"` for every time, or an array or
    column with the name for each, for points spread over several zones. Daylight saving is
    applied, so 9 in the morning is the same hour all year. A null time or zone gives null.

    Returns a PyArrow Int32 array, for use as the class column of
    `points_to_cells(..., value="hour_of_week", kind="categorical")`, whose `histogram` is
    then the hour-of-week histogram that `cell_fingerprints` takes. Requires pyarrow.
    """
    import pyarrow as pa  # type: ignore
    import pyarrow.compute as pc  # type: ignore

    def single(data: Any) -> Any:
        if hasattr(data, "to_arrow"):  # Polars
            data = data.to_arrow()
        if isinstance(data, pa.ChunkedArray):
            data = pa.concat_arrays(data.chunks) if data.num_chunks else pa.array([], data.type)
        return data if isinstance(data, pa.Array) else pa.array(data)

    times = single(times)
    if pa.types.is_null(times.type):
        times = times.cast(pa.timestamp("s"))
    if not pa.types.is_timestamp(times.type):
        raise ValueError(f"times must be timestamps, got {times.type}")
    unit = times.type.unit
    if times.type.tz is None:
        times = pc.assume_timezone(times, "UTC")

    def hours(values: Any, zone: str) -> Any:
        try:
            local = values.cast(pa.timestamp(unit, tz=zone))
            day = pc.day_of_week(local)
        except (pa.ArrowInvalid, pa.ArrowKeyError) as e:
            raise ValueError(f"unknown time zone {zone!r}: {e}") from e
        return pc.add(pc.multiply(day, 24), pc.hour(local)).cast(pa.int32())

    if isinstance(timezone, str):
        return hours(times, timezone)
    zones = single(timezone)
    if len(zones) != len(times):
        raise ValueError(f"timezone has {len(zones)} entries for {len(times)} times")
    if pa.types.is_dictionary(zones.type):
        zones = zones.dictionary_decode()
    out = pa.nulls(len(times), pa.int32())
    for zone in pc.unique(zones).to_pylist():
        if zone is None:
            continue
        if not isinstance(zone, str):
            raise ValueError(f"timezone entries must be zone names, got {zone!r}")
        mask = pc.fill_null(pc.equal(zones, zone), False)
        out = pc.replace_with_mask(out, mask, hours(times.filter(mask), zone))
    return out


def _rows(table: Any, by: Sequence[str], what: str, needed: Sequence[str]) -> List[Dict[str, Any]]:
    missing = [c for c in (*by, *needed) if c not in table.column_names]
    if missing:
        raise ValueError(f"{what} has no column(s) {missing}; columns: {table.column_names}")
    return table.select([*by, *needed]).to_pylist()


def _one_each(rows: List[Dict[str, Any]], by: Sequence[str], what: str) -> Dict[Tuple, Dict]:
    out = {}
    for row in rows:
        key = tuple(row[c] for c in by)
        if key in out:
            raise ValueError(
                f"{what} has several rows for {dict(zip(by, key))}, which cannot be added up: "
                "merge their partial states with merge_partials first"
            )
        out[key] = row
    return out


def _hour_counts(hours: Any, by: Sequence[str]) -> Dict[Tuple, List[float]]:
    """Points per hour of the week, by key; rows of one key add up."""
    counts: Dict[Tuple, List[float]] = {}

    def add(row: Dict[str, Any], hour: Any, weight: float) -> None:
        if not 0 <= int(hour) < HOURS_PER_WEEK:
            raise ValueError(f"hours of the week are 0 to {HOURS_PER_WEEK - 1}, got {hour}")
        key = tuple(row[c] for c in by)
        counts.setdefault(key, [0.0] * HOURS_PER_WEEK)[int(hour)] += weight

    if "hour_of_week" in hours.column_names:
        for row in _rows(hours, by, "hours", ["hour_of_week", "count"]):
            if row["hour_of_week"] is not None and row["count"]:
                add(row, row["hour_of_week"], float(row["count"]))
        return counts
    rows = _rows(hours, by, "hours", ["histogram", "total_count"])
    column = hours.column("histogram")
    histograms = _Histograms(column, column.type)
    if histograms.kind == "bins":
        raise ValueError("hours needs a histogram of classes (kind='categorical'), not of bins")
    for row, shares in zip(rows, histograms.shares):
        for hour, share in (shares or {}).items():
            add(row, hour, share * float(row["total_count"] or 0.0))
    return counts


def _origin_mix(counts: Dict[Any, float], min_count: float, other: Any) -> List[Dict[str, Any]]:
    """Shares of the origins with at least `min_count`, the rest together under `other`; an
    `other` below the threshold takes in the smallest origins until it reaches it, as its
    count would otherwise be what the rest leaves over."""
    total = sum(counts.values())
    kept = {k: v for k, v in counts.items() if k != other and v >= min_count}
    rest = sum(v for k, v in counts.items() if k not in kept)
    while rest and rest < min_count and kept:
        smallest = min(kept, key=lambda k: (kept[k], str(k)))
        rest += kept.pop(smallest)
    out = [
        {"origin": k, "share": v / total}
        for k, v in sorted(kept.items(), key=lambda kv: (-kv[1], str(kv[0])))
    ]
    if rest:
        out.append({"origin": other, "share": rest / total})
    return out


def cell_fingerprints(
    hours: Any,
    *,
    min_count: float,
    dwell: Any = None,
    origins: Any = None,
    visits: Any = None,
    by: Union[None, str, Sequence[str]] = None,
    grid: Optional[str] = None,
) -> Any:
    """
    One row per cell (or site) describing who comes when: the hour-of-week histogram, dwell
    quantiles, mix of origins and repeat rate, from aggregates per cell. No device trace is
    needed, so they can come from the windowed output of a stream.

    - `hours`: a categorical scan of the points with `hour_of_week` as the class
      (`total_count` and `histogram` columns), or a table with one row per cell and hour
      (`hour_of_week` and `count`). Rows of one cell add up, so the windows of a stream can
      be passed as they are. A scan's histogram holds shares to four decimals; the other
      form is exact.
    - `dwell`: a continuous scan of the stays' durations with `quantiles`, one row per cell.
      Its quantile columns come out as `dwell_p50`, ... Quantiles do not add up: merge
      windows with `merge_partials` first.
    - `origins`: `origin` (a home cell, a country, ...) and `count` columns, one row per cell
      and origin; repeated rows add up.
    - `visits`: `visitors` (distinct) and `visits` columns, one row per cell. The repeat rate
      is `1 - visitors / visits`, the share of visits by someone who had been before.

    `by` names the key columns, `resolution` and the grid's index column by default; pass
    `by="site"` for tables keyed by a site instead.

    `min_count` is the least number of points a row may rest on, and has no default. Cells
    with fewer points in `hours`, or fewer `visitors`, are left out. The dwell quantiles are
    null where the stays (their `count`) are fewer. Origins with fewer are folded into a
    share with a null `origin`, which itself holds at least that many. Points are not people:
    one device can send many, so pass `visits` to hold the threshold against distinct
    visitors, or see `rollup_k_anonymous`.

    Returns a PyArrow Table with the key columns, `count`, `hours` (168 shares summing to 1,
    Monday first) and, for the tables given, the dwell columns, `origins` (a list of
    `{origin, share}`, largest first, the null one last) and `repeat_rate`, sorted by key.
    Requires pyarrow.
    """
    import pyarrow as pa  # type: ignore

    if (
        isinstance(min_count, bool)
        or not isinstance(min_count, numbers.Real)
        or not (math.isfinite(min_count) and min_count >= 1)
    ):
        raise ValueError(f"min_count must be a number of at least 1, got {min_count!r}")
    if by is None:
        by = ["resolution", f"{_normalize_grid(grid)}_index"]
    elif isinstance(by, str):
        by = [by]
    by = list(by)
    tables = {
        name: None if data is None else _as_pyarrow_table(data)
        for name, data in [
            ("hours", hours), ("dwell", dwell), ("origins", origins), ("visits", visits)
        ]
    }
    if tables["hours"] is None:
        raise ValueError("hours is required")

    counts = _hour_counts(tables["hours"], by)
    counts = {key: h for key, h in counts.items() if sum(h) >= min_count}

    seen: Optional[Dict[Tuple, Dict]] = None
    if tables["visits"] is not None:
        seen = _one_each(
            _rows(tables["visits"], by, "visits", ["visitors", "visits"]), by, "visits"
        )
        for key, row in seen.items():
            if (row["visitors"] or 0) > (row["visits"] or 0):
                raise ValueError(f"visits has more visitors than visits for {dict(zip(by, key))}")
        counts = {
            key: h
            for key, h in counts.items()
            if key in seen and (seen[key]["visitors"] or 0) >= min_count
        }

    try:
        keys = sorted(counts)
    except TypeError:  # a null site, say
        keys = sorted(counts, key=lambda key: [str(k) for k in key])
    totals = {key: sum(counts[key]) for key in keys}
    key_types = tables["hours"].schema
    names = list(by)
    columns = [pa.array([key[i] for key in keys], key_types.field(c).type)
               for i, c in enumerate(by)]
    names += ["count", "hours"]
    columns += [
        pa.array([totals[key] for key in keys], pa.float64()),
        pa.array([[n / totals[key] for n in counts[key]] for key in keys],
                 pa.list_(pa.float64(), HOURS_PER_WEEK)),
    ]

    if tables["dwell"] is not None:
        quantiles = [c for c in tables["dwell"].column_names if re.fullmatch(r"p\d+(_\d+)?", c)]
        if not quantiles:
            raise ValueError("dwell has no quantile columns: scan the durations with quantiles=...")
        stays = _one_each(_rows(tables["dwell"], by, "dwell", ["count", *quantiles]), by, "dwell")
        for name in quantiles:
            names.append(f"dwell_{name}")
            columns.append(pa.array(
                [stays[key][name] if key in stays and (stays[key]["count"] or 0) >= min_count
                 else None for key in keys],
                pa.float64(),
            ))

    if tables["origins"] is not None:
        mixes: Dict[Tuple, Dict[Any, float]] = {}
        for row in _rows(tables["origins"], by, "origins", ["origin", "count"]):
            mix = mixes.setdefault(tuple(row[c] for c in by), {})
            if row["count"]:
                mix[row["origin"]] = mix.get(row["origin"], 0.0) + float(row["count"])
        origin_type = tables["origins"].schema.field("origin").type
        if pa.types.is_dictionary(origin_type):
            origin_type = origin_type.value_type

        def origin_mix(key: Tuple) -> Optional[List[Dict[str, Any]]]:
            mix = mixes.get(key)
            if not mix or sum(mix.values()) < min_count:
                return None
            return _origin_mix(mix, float(min_count), None)

        names.append("origins")
        columns.append(pa.array(
            [origin_mix(key) for key in keys],
            pa.list_(pa.struct([("origin", origin_type), ("share", pa.float64())])),
        ))

    if seen is not None:
        names.append("repeat_rate")
        columns.append(pa.array(
            [1.0 - seen[key]["visitors"] / seen[key]["visits"] for key in keys], pa.float64()
        ))
    return pa.table(dict(zip(names, columns)))
