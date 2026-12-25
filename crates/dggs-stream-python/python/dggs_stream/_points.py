"""Aggregate WGS84 point events (GPS fixes, geolocated requests, ...) onto DGGS cells."""

from __future__ import annotations

import ctypes
import json
import math
import numbers
import warnings
from fractions import Fraction
from typing import Any, Iterator, Optional, Sequence, Union

from . import _native
from ._arrow import _OwnedArrowStream
from ._native import _capsule_object_pointer, _get_lib, _raise_if_err
from ._options import _normalize_grid, _validate_batch_size
from ._partitions import _as_pyarrow_table
from ._sorting import _parquet_paths, _parquet_reader, parquet_point_order

_ACCURACY_MODELS = ("disk", "gaussian", "exact")


def _as_batch_reader(data: Any, batch_size: int,
                     columns: Optional[Sequence[str]] = None) -> Any:
    """`data` as a PyArrow RecordBatchReader, streaming where `data` streams; `None` for
    an empty list. Parquet paths (a file, a directory of `*.parquet` files or a list of
    files) are read in order, only `columns` of them if given."""
    import pyarrow as pa  # type: ignore

    chunk = max(1, int(batch_size))
    paths = _parquet_paths(data)
    if paths is not None:
        return _parquet_reader(paths, columns, chunk)
    if isinstance(data, pa.RecordBatchReader):
        return data
    if isinstance(data, pa.Table):
        return data.to_reader(max_chunksize=chunk)
    if hasattr(data, "__arrow_c_stream__") and not hasattr(data, "to_arrow"):
        if hasattr(pa.RecordBatchReader, "from_stream"):  # pyarrow >= 15
            return pa.RecordBatchReader.from_stream(data)
        if hasattr(pa.RecordBatchReader, "_import_from_c_capsule"):  # pyarrow 14
            return pa.RecordBatchReader._import_from_c_capsule(data.__arrow_c_stream__())
    table = _as_pyarrow_table(data)
    return None if table is None else table.to_reader(max_chunksize=chunk)


class PointCellsReader:
    """The cells of a `points_to_cells(..., stream=True)` scan, read one batch at a time.

    Each batch is computed when asked for, reading as much of the input as it takes.
    Iterate it for `pyarrow.RecordBatch`es, call `read_next_batch()` or `read_all()`, or
    pass it to anything that reads `__arrow_c_stream__` (Polars, DuckDB, PyArrow).
    `skipped_points`, `peak_cells` and `spill_runs` count the scan so far, and are final
    once it ends.
    The batches can be read once.
    """

    def __init__(self) -> None:
        raise TypeError("PointCellsReader is returned by points_to_cells(..., stream=True)")

    @classmethod
    def _open(cls, lib: Any, reader: Any, options: dict,
              time_type: Any = None) -> "PointCellsReader":
        import pyarrow as pa  # type: ignore

        self = cls.__new__(cls)
        self._lib = lib
        self._handle = None
        self._final = (0, 0)
        self._final_spills = 0
        self._final_windows = (0, 0)
        self._windowed = "window" in options or "session_gap" in options
        self._time_type = time_type
        capsule = reader.__arrow_c_stream__()
        stream = _capsule_object_pointer(capsule, b"arrow_array_stream")
        err = ctypes.c_void_p(0)
        handle = lib.dggs_stream_py_points_open(
            stream, json.dumps(options).encode(), ctypes.byref(err)
        )
        del capsule  # the native side moved the stream out; releasing the capsule is a no-op
        _raise_if_err(err)
        if not handle:
            raise RuntimeError("points_to_cells failed")
        self._handle = handle
        try:
            err = ctypes.c_void_p(0)
            empty = lib.dggs_stream_py_points_schema(handle, ctypes.byref(err))
            _raise_if_err(err)
            self._schema = self._convert(pa.table(_OwnedArrowStream(empty))).schema
        except Exception:
            self.close()
            raise
        return self

    def _convert(self, data: Any) -> Any:
        """`data` with its window columns in the time column's timestamp type."""
        if self._time_type is None:
            return data
        for name in ("window_start", "window_end"):
            index = data.schema.get_field_index(name)
            if index >= 0:
                field = data.schema.field(index).with_type(self._time_type)
                data = data.set_column(index, field, data.column(index).cast(self._time_type))
        return data

    @property
    def schema(self) -> Any:
        """The `pyarrow.Schema` of the batches."""
        return self._schema

    def _stats(self) -> "tuple[int, int]":
        skipped, peak = ctypes.c_uint64(0), ctypes.c_uint64(0)
        if self._handle:
            self._lib.dggs_stream_py_points_stats(
                self._handle, ctypes.byref(skipped), ctypes.byref(peak)
            )
        else:
            return self._final
        return skipped.value, peak.value

    @property
    def skipped_points(self) -> int:
        """Points skipped so far (invalid coordinate, value or weight, or a radius above
        `max_accuracy`)."""
        return self._stats()[0]

    @property
    def peak_cells(self) -> int:
        """The most cells held open at once so far."""
        return self._stats()[1]

    def _spills(self, handle: Any) -> int:
        runs = ctypes.c_uint64(0)
        if handle and hasattr(self._lib, "dggs_stream_py_points_spill_stats"):
            self._lib.dggs_stream_py_points_spill_stats(handle, ctypes.byref(runs), None)
        return runs.value

    def _window_stats(self, handle: Any = None) -> "tuple[int, int]":
        handle = handle or self._handle
        if not handle:
            return self._final_windows
        late, windows = ctypes.c_uint64(0), ctypes.c_uint64(0)
        if hasattr(self._lib, "dggs_stream_py_points_window_stats"):
            self._lib.dggs_stream_py_points_window_stats(
                handle, ctypes.byref(late), ctypes.byref(windows)
            )
        return late.value, windows.value

    @property
    def late_points(self) -> int:
        """Points dropped so far because their window had closed when they arrived
        (`window` scans only)."""
        return self._window_stats()[0]

    @property
    def windows(self) -> int:
        """Windows emitted so far (`window` scans only)."""
        return self._window_stats()[1]

    @property
    def spill_runs(self) -> int:
        """Sorted runs of cells written to disk so far because the open cells outgrew
        `aggregation_budget_mb`."""
        return self._spills(self._handle) if self._handle else self._final_spills

    def read_next_batch(self) -> Any:
        """The next `pyarrow.RecordBatch`; raises `StopIteration` at the end."""
        import pyarrow as pa  # type: ignore

        if not self._handle:
            raise StopIteration
        err = ctypes.c_void_p(0)
        ptr = self._lib.dggs_stream_py_points_next(self._handle, ctypes.byref(err))
        if err.value or not ptr:
            self.close()
            _raise_if_err(err)
            raise StopIteration
        table = self._convert(pa.table(_OwnedArrowStream(ptr)))
        batches = table.to_batches()
        return batches[0] if batches else pa.RecordBatch.from_pylist([], schema=self._schema)

    def __iter__(self) -> Iterator[Any]:
        while True:
            try:
                yield self.read_next_batch()
            except StopIteration:
                return

    def read_all(self) -> Any:
        """Every remaining batch as one `pyarrow.Table`, with `skipped_points`,
        `peak_cells` and `spill_runs` in its schema metadata."""
        import pyarrow as pa  # type: ignore

        table = pa.Table.from_batches(list(self), schema=self._schema)
        skipped, peak = self._stats()
        metadata = dict(table.schema.metadata or {})
        metadata[b"skipped_points"] = str(skipped).encode()
        metadata[b"peak_cells"] = str(peak).encode()
        metadata[b"spill_runs"] = str(self.spill_runs).encode()
        if self._windowed:
            late, windows = self._window_stats()
            metadata[b"late_points"] = str(late).encode()
            metadata[b"windows"] = str(windows).encode()
        return table.replace_schema_metadata(metadata)

    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any:
        import pyarrow as pa  # type: ignore

        reader = pa.RecordBatchReader.from_batches(self._schema, iter(self))
        return reader.__arrow_c_stream__(requested_schema)

    def close(self) -> None:
        """End the scan and release its input; the counters keep their last values."""
        handle, self._handle = self._handle, None
        if handle:
            skipped, peak = ctypes.c_uint64(0), ctypes.c_uint64(0)
            self._lib.dggs_stream_py_points_stats(handle, ctypes.byref(skipped), ctypes.byref(peak))
            self._final = (skipped.value, peak.value)
            self._final_spills = self._spills(handle)
            self._final_windows = self._window_stats(handle)
            self._lib.dggs_stream_py_points_free(handle)

    def __enter__(self) -> "PointCellsReader":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def __del__(self) -> None:
        if getattr(self, "_handle", None) and _native._LIB is not None:
            self.close()


_TICKS_PER_SECOND = {"s": 1, "ms": 1_000, "us": 1_000_000, "ns": 1_000_000_000}


def _ticks(length: Any, time_type: Any, name: str, whole: bool) -> int:
    """
    A window length or lateness in ticks of the time column: seconds for timestamps,
    converted exactly from the decimal as written, else the column's own units. A window
    must be a whole positive number of ticks; a lateness is rounded up, so at least the
    lateness asked for is allowed.
    """
    import pyarrow as pa  # type: ignore

    if isinstance(length, bool) or not isinstance(length, (int, float)) or not math.isfinite(
        length
    ):
        raise ValueError(f"{name} must be a finite number, got {length!r}")
    ticks = Fraction(length) if isinstance(length, int) else Fraction(repr(length))
    if pa.types.is_timestamp(time_type):
        ticks *= _TICKS_PER_SECOND[time_type.unit]
        unit = f"{time_type.unit} ticks"
    elif pa.types.is_integer(time_type):
        unit = "time units"
    else:
        raise ValueError(
            f"the time column must be a timestamp or integer column, got {time_type}; "
            "cast float times to integers (milliseconds, say)"
        )
    if whole:
        if ticks <= 0 or ticks.denominator != 1:
            raise ValueError(f"{name} must be a positive whole number of {unit}, got {length!r}")
        return int(ticks)
    if ticks < 0:
        raise ValueError(f"{name} must not be negative, got {length!r}")
    return math.ceil(ticks)


def points_to_cells(
    points: Any,
    resolutions: Union[int, str, Sequence[int]],
    *,
    lon: str = "lon",
    lat: str = "lat",
    value: Optional[str] = None,
    weight: Optional[str] = None,
    accuracy: Optional[str] = None,
    accuracy_model: str = "disk",
    accuracy_samples: int = 32,
    max_accuracy: Optional[float] = None,
    order: Optional[str] = None,
    grid: Optional[str] = None,
    kind: str = "continuous",
    quantiles: Optional[Union[str, Sequence[Union[str, float]]]] = None,
    min_count: Optional[float] = None,
    columns: Optional[Sequence[str]] = None,
    batch_size: int = 1_000_000,
    stream: bool = False,
    partial: bool = False,
    aggregation_budget_mb: Optional[int] = None,
    time: Optional[str] = None,
    window: Optional[float] = None,
    allowed_lateness: Optional[float] = None,
    slide: Optional[float] = None,
    session_gap: Optional[float] = None,
    max_late_fraction: Optional[float] = None,
    partition: Optional[str] = None,
    partitions: Optional[int] = None,
    idle_timeout: Optional[float] = None,
    compact: Union[bool, str] = False,
    compaction_tolerance: Optional[float] = None,
) -> Any:
    """
    Aggregate points onto the cells of `grid` at each of `resolutions`.

    `points` is a PyArrow Table, RecordBatch or list of them, a Polars DataFrame,
    anything exposing `__arrow_c_stream__`, or Parquet: a file path, a directory of
    `*.parquet` files (read in name order) or a list of paths, read `batch_size` rows at
    a time and only the columns used. A Parquet file's metadata is checked for its order
    before it is read: with `order="north_to_south"`, row-group statistics proving it
    unsorted raise at once, and a file that `sort_points` declared sorted, scanned with
    no `order`, warns that it could stream. `lon` and `lat` name its WGS84 coordinate
    columns in degrees. Each point is assigned to the cell holding it at every resolution,
    indexed from the point itself.

    With `kind="continuous"` (the default), each cell gets the statistics of the `value`
    column (`mean`, `stddev`, `count`, `min`, `max`, `sum` and any `quantiles`), as in
    `read_raster`. Without `value`, every point counts as 1, so `count` and `sum` are the
    number of points. With `kind="categorical"`, `value` holds class codes (integers, kept
    exact up to the Int64 range; floats are rounded) and each cell gets the categorical columns of `read_raster`
    (`majority_class`, `total_count`, `histogram`, ...).

    `accuracy` names a column of position error radii in meters. Each such point is
    split into `accuracy_samples` equal shares placed within its radius, so a cell gets
    the share of the point that falls inside it and `count` holds expected numbers of
    points. `accuracy_model="disk"` spreads a point uniformly over its radius;
    `"gaussian"` treats the radius as the 68% circle (the horizontal accuracy Android
    and iOS report), so about a third of the point lies beyond it. `"exact"` spreads it
    uniformly over its radius like `"disk"`, but computes each cell's share of the disk's
    area instead of sampling it, so `accuracy_samples` does not apply. A null, zero or
    negative accuracy places the point at its coordinate. `max_accuracy` (meters) skips
    points whose radius is larger.

    `order="north_to_south"` declares the points sorted by latitude, descending, across
    and within batches. Cells then complete while the input is read, once no later point
    can reach them, so memory holds a band of cells rather than all of them; the order is
    checked, and a point out of order raises. With `accuracy`, this needs `max_accuracy`,
    so that the band covers every spread. The returned table's schema metadata holds
    the most cells held at once under `peak_cells`.

    `weight` names a column of positive point weights (e.g. sampling weights); `count` is
    then the sum of weights. `min_count` drops cells with fewer (weighted) points, e.g. as
    a k-anonymity threshold. Points with an invalid coordinate, a missing or non-finite
    value, or a weight that is not positive are skipped; the returned table's schema
    metadata holds their number under `skipped_points`.

    A RecordBatchReader (or other Arrow stream) is read one batch at a time, so inputs
    larger than memory work; a table is passed in batches of `batch_size` rows. Open cells
    are held in the raster scans' cell maps within `aggregation_budget_mb` (default 64):
    when they outgrow it, the largest resolution's cells are written to a sorted run on
    disk and merged back at the end, so memory stays bounded however many distinct cells
    the points reach. The schema metadata counts the runs under `spill_runs`. Returns a
    PyArrow Table sorted by resolution and cell ID; with `order`, its record batches are
    the groups of cells in the order they completed, each sorted so.

    `partial=True` adds a `partial_state` column holding each cell's mergeable state, as
    partitioned raster scans do, so that runs over parts of the points (windows on parallel
    workers, say) combine with `merge_partials` into the table a single run over all of them
    would give. `min_count` then belongs to `merge_partials`, and `columns` must keep the
    index and `resolution` columns.

    `stream=True` returns a `PointCellsReader` instead, which reads `points` only as its
    batches are asked for: with `order`, completed cells reach the caller while the input
    is still being read, and neither side holds them all.

    `window` aggregates per tumbling event-time window instead, for a live feed: `time`
    names a timestamp or integer column, and `window` is the window length (seconds for
    timestamps, else in the time column's units; windows are aligned to time 0, the epoch
    for timestamps). The points are read in arrival order, which need not be time order.
    The watermark trails the latest time read by `allowed_lateness` (same units, default
    0), and a window closes once the watermark reaches its end: its cells are emitted then,
    with `window_start` and `window_end` ahead of the other columns (int64 for integer times,
    the original timestamp type for timestamps), so memory holds only the windows still open. A point whose window had already
    closed when it arrived is late: it is dropped and counted under `late_points` in the
    schema metadata (and on the reader). If more than `max_late_fraction` of the timed
    points (default 0.5) turn out late, the input is far from time order and the scan
    raises once the input ends rather than return windows missing most of it; pass 1 to
    accept any number of drops. For input in no time order, such as a historical file,
    pass `allowed_lateness=math.inf`: every window then stays open until the input ends
    (the open windows spill past `aggregation_budget_mb`), and no point is late. If you
    know how far out of order the input can be, a finite `allowed_lateness` covering it
    is faster. A point with a null time is skipped. Windows come
    out in time order, each sorted by resolution and cell ID; `aggregation_budget_mb` is
    shared by the windows open at once, the largest spilling first. `order` does not apply. With `partial=True`, merge
    partial states per window (group by `window_start` too).

    `slide` (same units, at most `window`) makes the windows slide: one starts every
    `slide`, so each point is aggregated in every window holding it, and is late only once
    all of them have closed. `session_gap` (same units, in place of `window`) aggregates
    per session of each cell instead: a run of the cell's points each less than
    `session_gap` after the one before, with `window_start` its first point's time and
    `window_end` its last point's time plus the gap. A point between two sessions within
    the gap of both joins them. A session closes once the watermark passes its end, and a
    point earlier than the watermark is late, since its session may already have closed.
    Open sessions are held in memory, without spilling.

    `partition` names an integer column holding the feed partition (the Kafka partition,
    say) each point came from, for a feed whose partitions run ahead of each other. Each
    partition then has its own latest time, and the watermark follows the slowest, so
    points of a partition catching up on a backlog are not late. `partitions` is how many
    there are: until every one has sent a point, no window closes (without it, only the
    partitions seen so far count). A partition that sent nothing for `idle_timeout`
    seconds, by the clock on the wall, is left out until it sends again, so a quiet one
    does not hold every window open; this is noticed when a batch arrives, so pass an empty
    batch now and then when the whole feed is quiet.

    `compact=True` merges every complete set of sibling cells into their parent, one level
    up, as `scan_raster` does, so rows of two resolutions come out for each requested one.
    `compact="identical"` merges only sets whose points all hold one value (or class), and
    `compaction_tolerance` widens that to values within it of each other. It does not
    combine with `partial`, windows, or adjacent `resolutions`. Rows are then sorted within
    each record batch only.

    Requires pyarrow.
    """
    import pyarrow as pa  # type: ignore

    lib = _get_lib()
    if not hasattr(lib, "dggs_stream_py_points_open"):
        raise RuntimeError("points_to_cells requires a newer dggs_stream native library")
    grid = _normalize_grid(grid)
    batch_size = _validate_batch_size(batch_size)
    if kind not in ("continuous", "categorical"):
        raise ValueError(f"kind must be 'continuous' or 'categorical', got {kind!r}")
    if kind == "categorical" and value is None:
        raise ValueError("kind='categorical' needs a value column of class codes")
    if min_count is not None:
        if (
            isinstance(min_count, bool)
            or not isinstance(min_count, numbers.Real)
            or not math.isfinite(min_count)
        ):
            raise ValueError(f"min_count must be a finite number, got {min_count!r}")
    if max_accuracy is not None:
        if (
            isinstance(max_accuracy, bool)
            or not isinstance(max_accuracy, numbers.Real)
            or not math.isfinite(max_accuracy)
        ):
            raise ValueError(f"max_accuracy must be finite, got {max_accuracy!r}")

    sources = {"lon": lon, "lat": lat}
    if value is not None:
        sources["value"] = value
    if weight is not None:
        sources["weight"] = weight
    if accuracy is not None:
        sources["accuracy"] = accuracy
    windowed = any(
        x is not None
        for x in (window, allowed_lateness, time, slide, session_gap, max_late_fraction)
    )
    if windowed:
        if window is not None and session_gap is not None:
            raise ValueError("pass window (fixed windows) or session_gap (sessions), not both")
        if slide is not None and window is None:
            raise ValueError("slide needs window")
        if time is None or (window is None and session_gap is None):
            raise ValueError(
                "windows need both a time column and a window length (or session_gap)"
            )
        if order not in (None, "none"):
            raise ValueError("windowed points are read in arrival order: leave order unset")
        sources["time"] = time
    if partition is not None:
        if not windowed:
            raise ValueError("partition needs windows (time and window or session_gap)")
        sources["partition"] = partition
    elif partitions is not None or idle_timeout is not None:
        raise ValueError("partitions and idle_timeout need partition, the feed partition column")
    if partitions is not None and (
        isinstance(partitions, bool) or not isinstance(partitions, int) or partitions <= 0
    ):
        raise ValueError(f"partitions must be a positive integer, got {partitions!r}")
    if idle_timeout is not None and (
        isinstance(idle_timeout, bool)
        or not isinstance(idle_timeout, numbers.Real)
        or not (math.isfinite(idle_timeout) and idle_timeout > 0)
    ):
        raise ValueError(f"idle_timeout must be a positive number of seconds, got {idle_timeout!r}")
    source = _as_batch_reader(points, batch_size, columns=list(sources.values()))
    if source is None:
        source = pa.table({src: pa.array([], type=pa.float64()) for src in sources.values()})
        source = source.to_reader()
    missing = [src for src in sources.values() if src not in source.schema.names]
    if missing:
        raise ValueError(f"points have no column(s) {missing}; columns: {source.schema.names}")
    paths = None if windowed else _parquet_paths(points)
    if paths is not None:
        # The file's metadata can show the order before any point is read.
        found = parquet_point_order(paths, lat)
        if order == "north_to_south" and found == "unsorted":
            raise ValueError(
                "points are not sorted north to south: the Parquet row groups' latitude "
                "statistics show a row group reaching north of an earlier point; sort the "
                "file with sort_points"
            )
        if order is None and found == "north_to_south":
            warnings.warn(
                "the points file is sorted north to south: pass order='north_to_south' to "
                "complete cells while it is read (or order='none' to silence this)",
                stacklevel=2,
            )
    # Integer class codes cross as Int64 so codes beyond 2^53 stay exact; everything
    # else crosses as Float64.
    types = {name: pa.float64() for name in sources}
    if kind == "categorical" and pa.types.is_integer(source.schema.field(value).type):
        types["value"] = pa.int64()
    time_type = None
    if windowed:
        time_type = source.schema.field(time).type
        types["time"] = pa.int64()
    if partition is not None:
        if not pa.types.is_integer(source.schema.field(partition).type):
            raise ValueError(
                f"the partition column must be an integer column, got "
                f"{source.schema.field(partition).type}"
            )
        types["partition"] = pa.int64()
    schema = pa.schema(list(types.items()))

    def narrowed() -> Any:
        # Only the coordinate, value and weight columns cross to the native side, one
        # batch at a time, so a streamed input is never held in memory whole.
        for batch in source:
            yield pa.RecordBatch.from_arrays(
                [batch.column(src).cast(types[name]) for name, src in sources.items()],
                schema=schema,
            )

    reader = pa.RecordBatchReader.from_batches(schema, narrowed())

    if not isinstance(resolutions, (str, int)):
        resolutions = ",".join(str(int(r)) for r in resolutions)
    options = {"grid": grid, "resolutions": str(resolutions), "kind": kind}
    if quantiles is not None:
        options["quantiles"] = (
            quantiles if isinstance(quantiles, str) else [str(q) for q in quantiles]
        )
    if min_count is not None:
        options["min_count"] = float(min_count)
    if accuracy is not None:
        if accuracy_model not in _ACCURACY_MODELS:
            raise ValueError(
                f"accuracy_model must be 'disk', 'gaussian' or 'exact', got {accuracy_model!r}"
            )
        options["accuracy_model"] = accuracy_model
        options["accuracy_samples"] = int(accuracy_samples)
    if max_accuracy is not None:
        options["max_accuracy"] = float(max_accuracy)
    if aggregation_budget_mb is not None:
        if isinstance(aggregation_budget_mb, bool) or int(aggregation_budget_mb) <= 0:
            raise ValueError(
                f"aggregation_budget_mb must be a positive integer, got {aggregation_budget_mb!r}"
            )
        options["aggregation_budget_mb"] = int(aggregation_budget_mb)
    if order is not None:
        if order not in ("none", "north_to_south"):
            raise ValueError(f"order must be 'none' or 'north_to_south', got {order!r}")
        options["order"] = order
    if columns is not None:
        options["columns"] = list(columns)
    if partial:
        options["partial"] = True
    if compact is not False and compact is not None:
        options["compact"] = "true" if compact is True else str(compact)
    if compaction_tolerance is not None:
        if (
            isinstance(compaction_tolerance, bool)
            or not isinstance(compaction_tolerance, numbers.Real)
            or not math.isfinite(compaction_tolerance)
        ):
            raise ValueError(
                f"compaction_tolerance must be a finite number, got {compaction_tolerance!r}"
            )
        options["compaction_tolerance"] = float(compaction_tolerance)
    if partition is not None:
        options["partitioned"] = True
        if partitions is not None:
            options["partitions"] = partitions
        if idle_timeout is not None:
            options["idle_timeout"] = float(idle_timeout)
    if windowed:
        if window is not None:
            options["window"] = _ticks(window, time_type, "window", whole=True)
        if slide is not None:
            options["slide"] = _ticks(slide, time_type, "slide", whole=True)
            if options["slide"] > options["window"]:
                raise ValueError(f"slide ({slide!r}) must not exceed the window ({window!r})")
        if session_gap is not None:
            options["session_gap"] = _ticks(session_gap, time_type, "session_gap", whole=True)
        if allowed_lateness == math.inf:
            options["allowed_lateness"] = "unbounded"
        elif allowed_lateness is not None:
            options["allowed_lateness"] = _ticks(
                allowed_lateness, time_type, "allowed_lateness", whole=False
            )
        if max_late_fraction is not None:
            if isinstance(max_late_fraction, bool) or not (
                isinstance(max_late_fraction, (int, float)) and 0 <= max_late_fraction <= 1
            ):
                raise ValueError(
                    f"max_late_fraction must be a number between 0 and 1, got {max_late_fraction!r}"
                )
            options["max_late_fraction"] = float(max_late_fraction)
        if not pa.types.is_timestamp(time_type):
            time_type = None

    cells = PointCellsReader._open(lib, reader, options, time_type)
    if stream:
        return cells
    with cells:
        return cells.read_all()


def point_shares(
    points: Any,
    resolutions: Union[int, str, Sequence[int]],
    *,
    lon: str = "lon",
    lat: str = "lat",
    accuracy: Optional[str] = None,
    accuracy_model: str = "disk",
    accuracy_samples: int = 32,
    max_accuracy: Optional[float] = None,
    grid: Optional[str] = None,
    keep: Optional[Sequence[str]] = None,
    batch_size: int = 1_000_000,
) -> Any:
    """
    The cells each point falls in, before any aggregation: one row per point, resolution
    and cell, with the `fraction` of the point in the cell.

    This is what `points_to_cells` adds to each cell, as rows, for engines that keep their
    own state, such as a stream processor's windows: group by cell (and window) and sum
    `fraction`, or `fraction` times a value. A point placed at its coordinate has one row
    per resolution with fraction 1; a point with an `accuracy` radius is spread as in
    `points_to_cells`, over rows whose fractions sum to 1 per resolution. Points with an
    invalid coordinate or a radius above `max_accuracy` have no rows.

    `points` takes the same inputs as `points_to_cells`. Returns a PyArrow Table with the
    `keep` columns of each point's row, then `point` (the row's index in `points`),
    `resolution`, the grid's index column (`h3_index`, ...) and `fraction`, ordered by
    point, resolution and cell. Requires pyarrow.
    """
    import pyarrow as pa  # type: ignore

    lib = _get_lib()
    if not hasattr(lib, "dggs_stream_py_point_shares"):
        raise RuntimeError("point_shares requires a newer dggs_stream native library")
    grid = _normalize_grid(grid)
    batch_size = _validate_batch_size(batch_size)
    if max_accuracy is not None:
        if (
            isinstance(max_accuracy, bool)
            or not isinstance(max_accuracy, numbers.Real)
            or not math.isfinite(max_accuracy)
        ):
            raise ValueError(f"max_accuracy must be finite, got {max_accuracy!r}")
    sources = {"lon": lon, "lat": lat}
    if accuracy is not None:
        sources["accuracy"] = accuracy
    keep = list(keep or [])
    source = _as_batch_reader(points, batch_size)
    if source is None:
        source = pa.table({src: pa.array([], type=pa.float64()) for src in sources.values()})
        source = source.to_reader()
    if len(set(keep)) != len(keep):
        raise ValueError(f"keep names repeat: {keep}")
    missing = [c for c in [*sources.values(), *keep] if c not in source.schema.names]
    if missing:
        raise ValueError(f"points have no column(s) {missing}; columns: {source.schema.names}")
    schema = pa.schema([(name, pa.float64()) for name in sources])

    if not isinstance(resolutions, (str, int)):
        resolutions = ",".join(str(int(r)) for r in resolutions)
    options: dict = {"grid": grid, "resolutions": str(resolutions)}
    if accuracy is not None:
        if accuracy_model not in _ACCURACY_MODELS:
            raise ValueError(
                f"accuracy_model must be 'disk', 'gaussian' or 'exact', got {accuracy_model!r}"
            )
        options["accuracy_model"] = accuracy_model
        options["accuracy_samples"] = int(accuracy_samples)
    if max_accuracy is not None:
        options["max_accuracy"] = float(max_accuracy)
    encoded = json.dumps(options).encode()

    def shares_of(batch: Any) -> Any:
        narrowed = pa.RecordBatch.from_arrays(
            [batch.column(src).cast(pa.float64()) for src in sources.values()], schema=schema
        )
        reader = pa.RecordBatchReader.from_batches(schema, [narrowed])
        capsule = reader.__arrow_c_stream__()
        stream = _capsule_object_pointer(capsule, b"arrow_array_stream")
        err = ctypes.c_void_p(0)
        out = lib.dggs_stream_py_point_shares(stream, encoded, ctypes.byref(err))
        del capsule  # the native side moved the stream out
        _raise_if_err(err)
        if not out:
            raise RuntimeError("point_shares failed")
        shares = pa.table(_OwnedArrowStream(out))
        local = shares.column("point")
        if keep:
            kept = pa.Table.from_batches([batch.select(keep)]).take(local)
            for name in reversed(keep):
                shares = shares.add_column(0, source.schema.field(name), kept.column(name))
        return shares

    # A zero-row run first: it checks the options and gives the output columns, so `keep`
    # names are checked before any points are read, and empty input has the same schema.
    empty = pa.RecordBatch.from_pylist([], schema=source.schema)
    tables = [shares_of(empty)]
    produced = tables[0].schema.names[len(keep):]
    clashes = sorted(set(keep) & set(produced))
    if clashes:
        raise ValueError(f"keep names {clashes} clash with output columns {produced}")

    offset = 0
    for batch in source:
        shares = shares_of(batch)
        if offset:
            index = shares.schema.get_field_index("point")
            shares = shares.set_column(
                index,
                pa.field("point", pa.uint64(), nullable=False),
                pa.compute.add(shares.column("point"), pa.scalar(offset, pa.uint64())),
            )
        tables.append(shares)
        offset += batch.num_rows
    return pa.concat_tables(tables)
