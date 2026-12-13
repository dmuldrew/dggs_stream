"""Sort point Parquet by latitude, so scans take the streaming (north-to-south) path."""

from __future__ import annotations

import math
import os
import shutil
import tempfile
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Union

PathLike = Union[str, "os.PathLike[str]"]

# Histogram bins over [-90, 90] at the first level (about 19 m of latitude each), and over
# a band's own range below it.
_TOP_BINS = 1 << 20
_BAND_BINS = 1 << 16
_READ_ROWS = 1 << 16
# Most bands one level splits its input into, so spill files open at once stay bounded:
# a larger input takes more levels instead.
_MAX_BANDS = 128


def _parquet_paths(data: Any) -> Optional[List[str]]:
    """The Parquet files `data` names, in order: a file, a directory of `*.parquet`
    files (by name), or a list of files; `None` if `data` is not a path."""
    if isinstance(data, (str, os.PathLike)):
        path = Path(data)
        if path.is_dir():
            return [str(p) for p in sorted(path.glob("*.parquet"))]
        return [str(path)]
    if isinstance(data, (list, tuple)) and data and all(
        isinstance(p, (str, os.PathLike)) for p in data
    ):
        return [str(p) for p in data]
    return None


def _parquet_reader(paths: Sequence[str], columns: Optional[Sequence[str]],
                    batch_size: int) -> Any:
    """
    The files' rows, in file and row order, as a RecordBatchReader. With `columns`, those
    columns (as the first file has them); without, the columns of every file, unified: a
    column some files lack is null in their rows. Incompatible types raise.
    """
    import pyarrow as pa  # type: ignore
    import pyarrow.parquet as pq  # type: ignore

    if not paths:
        raise ValueError("no Parquet files to read")
    first = pq.read_schema(paths[0])
    schemas = [first] + [pq.read_schema(p) for p in paths[1:]]
    if columns is not None:
        req = list(dict.fromkeys(columns))
        projected = [pa.schema([s.field(c) for c in req if c in s.names]) for s in schemas]
        # Each requested column as the first file holding it has it; later files' batches
        # are cast to that type (e.g. Int64 speeds into a Float64 column), as before.
        schema = pa.schema(
            [next(s.field(c) for s in projected if c in s.names)
             for c in req if any(c in s.names for s in projected)]
        )
    else:
        projected = schemas
        try:
            schema = pa.unify_schemas(projected)
        except (pa.ArrowInvalid, pa.ArrowTypeError) as e:
            raise ValueError(f"the Parquet files' columns do not match: {e}") from e
    partial = {n for n in schema.names if any(n not in s.names for s in projected)}
    schema = pa.schema(
        [f.with_nullable(True) if f.name in partial else f for f in schema],
        metadata=first.metadata,
    )

    def batches() -> Iterator[Any]:
        for path in paths:
            with pq.ParquetFile(path) as f:
                names = [n for n in schema.names if n in f.schema_arrow.names]
                if not names:
                    remaining = f.metadata.num_rows
                    while remaining > 0:
                        rows = min(remaining, batch_size)
                        yield pa.RecordBatch.from_arrays(
                            [pa.nulls(rows, field.type) for field in schema],
                            schema=schema,
                        )
                        remaining -= rows
                    continue
                for batch in f.iter_batches(batch_size=batch_size, columns=names):
                    yield pa.RecordBatch.from_arrays(
                        [
                            batch.column(field.name).cast(field.type)
                            if field.name in names
                            else pa.nulls(batch.num_rows, field.type)
                            for field in schema
                        ],
                        schema=schema,
                    )

    return pa.RecordBatchReader.from_batches(schema, batches())


def parquet_point_order(points: Union[PathLike, Sequence[PathLike]], lat: str = "lat") -> str:
    """
    What the Parquet metadata of `points` (a file, a directory of `*.parquet` files read
    in name order, or a list of files) says about their order by `lat`:

    - `"north_to_south"`: every row group declares itself sorted by `lat`, descending (as
      `sort_points` writes), so `points_to_cells(..., order="north_to_south")` streams.
    - `"unsorted"`: the row groups' latitude statistics prove the points are not sorted
      north to south: a row group reaches north of a point earlier in the file.
    - `"unknown"`: neither; the order within row groups cannot be seen from metadata.

    Only metadata is read. Latitudes outside [-90, 90], which scans skip, make a row
    group's statistics inconclusive.
    """
    import pyarrow.parquet as pq  # type: ignore

    paths = _parquet_paths(points)
    if paths is None:
        raise TypeError("parquet_point_order takes a Parquet file, directory or list of files")
    declared, groups, unbounded = True, 0, False
    south = float("inf")  # the southmost latitude seen so far
    for path in paths:
        meta = pq.ParquetFile(path).metadata
        names = [meta.schema.column(i).path for i in range(meta.num_columns)]
        if lat not in names:
            raise ValueError(f"{path} has no column {lat!r}; columns: {names}")
        index = names.index(lat)
        for g in range(meta.num_row_groups):
            group = meta.row_group(g)
            if group.num_rows == 0:
                continue
            groups += 1
            sorting = getattr(group, "sorting_columns", None) or ()
            if not (sorting and sorting[0].column_index == index and sorting[0].descending):
                declared = False
            stats = group.column(index).statistics
            if stats is None or not stats.has_min_max:
                unbounded = True
                continue
            lo, hi = float(stats.min), float(stats.max)
            if not (-90.0 <= lo <= hi <= 90.0):
                unbounded = True
                continue
            if hi > south:
                return "unsorted"
            south = min(south, lo)
    if groups > 1 and unbounded:
        declared = False
    return "north_to_south" if declared and groups else "unknown"


class _Output:
    """
    Batches written to `writer` in row groups of `rows` rows, or fewer where buffering
    that many would take more than `max_bytes` (wide rows).
    """

    def __init__(self, writer: Any, rows: int, max_bytes: int) -> None:
        self.writer, self.rows, self.max_bytes = writer, rows, max_bytes
        self.buffer: List[Any] = []
        self.buffered = 0
        self.buffered_bytes = 0
        self.written = 0

    def write(self, table: Any) -> None:
        import pyarrow as pa  # type: ignore

        if table.num_rows == 0:
            return
        self.buffer.append(table)
        self.buffered += table.num_rows
        self.buffered_bytes += table.nbytes
        if self.buffered_bytes >= self.max_bytes:
            self.close()
        elif self.buffered >= self.rows:
            whole = pa.concat_tables(self.buffer)
            cut = (self.buffered // self.rows) * self.rows
            self.writer.write_table(whole.slice(0, cut), row_group_size=self.rows)
            self.written += cut
            rest = whole.slice(cut)
            self.buffer = [rest] if rest.num_rows else []
            self.buffered, self.buffered_bytes = rest.num_rows, rest.nbytes

    def close(self) -> None:
        import pyarrow as pa  # type: ignore

        if self.buffered:
            self.writer.write_table(pa.concat_tables(self.buffer), row_group_size=self.rows)
            self.written += self.buffered
        self.buffer, self.buffered, self.buffered_bytes = [], 0, 0


class _Sorter:
    def __init__(self, schema: Any, lat: str, budget: int, work: str) -> None:
        self.schema, self.lat, self.budget, self.work = schema, lat, budget, work
        self.spilled_bytes = 0
        self.levels = 0
        self.files = 0
        self.peak_open = 0  # spill files open at once

    def latitudes(self, batch: Any) -> Any:
        """`lat` as float64, NaN where null."""
        import pyarrow as pa  # type: ignore
        import pyarrow.compute as pc  # type: ignore

        col = batch.column(self.lat).cast(pa.float64())
        return pc.fill_null(col, float("nan")).to_numpy(zero_copy_only=False)

    def sort_in_memory(self, batches: List[Any], out: _Output) -> None:
        """Sort rows with a finite latitude north to south (stably), then write them."""
        import numpy as np  # type: ignore
        import pyarrow as pa  # type: ignore

        if not batches:
            return
        table = pa.Table.from_batches(batches, schema=self.schema)
        lat = np.concatenate([self.latitudes(b) for b in batches])
        key = np.where(np.isfinite(lat), -lat, np.inf)  # non-finite last
        order = np.argsort(key, kind="stable")
        out.write(table.take(pa.array(order)))

    def spill(self, name: str) -> Any:
        import pyarrow.parquet as pq  # type: ignore

        self.files += 1
        return pq.ParquetWriter(os.path.join(self.work, name), self.schema)

    def read_spill(self, name: str) -> Callable[[], Iterator[Any]]:
        import pyarrow.parquet as pq  # type: ignore

        path = os.path.join(self.work, name)

        def read() -> Iterator[Any]:
            with pq.ParquetFile(path) as f:
                yield from f.iter_batches(batch_size=_READ_ROWS)

        return read

    def sort(self, read: Callable[[], Iterator[Any]], lo: float, hi: float, top: bool,
             out: _Output) -> int:
        """
        Write the rows `read()` yields, north to south, to `out`; at the top level, rows
        without a finite latitude follow. Below the top, every row's latitude is finite
        and within [lo, hi]. Returns the rows without a finite latitude.
        """
        import numpy as np  # type: ignore

        self.levels += 1
        bins = _TOP_BINS if top else _BAND_BINS
        counts = np.zeros(bins, dtype=np.int64)
        rows = nbytes = 0
        held: Optional[List[Any]] = []

        def bin_of(lat: Any) -> Any:
            if hi <= lo:
                return np.zeros(len(lat), dtype=np.int64)
            span = hi - lo
            if math.isinf(span):
                half_hi, half_lo = hi * 0.5, lo * 0.5
                f = ((half_hi - lat * 0.5) / (half_hi - half_lo)) * bins
            else:
                f = (hi - lat) / span * bins
            return np.clip(f, 0, bins - 1).astype(np.int64)

        # Pass 1: how many rows fall in each latitude bin, and how much the rows take.
        # Rows are held while they fit in half the budget (sorting copies them), so such
        # input is read once.
        for batch in read():
            lat = self.latitudes(batch)
            finite = np.isfinite(lat)
            counts += np.bincount(bin_of(lat[finite]), minlength=bins)
            rows += batch.num_rows
            nbytes += batch.nbytes
            if held is not None:
                held.append(batch)
                if nbytes > self.budget / 2:
                    held = None
        if held is not None:
            invalid = sum(int((~np.isfinite(self.latitudes(b))).sum()) for b in held)
            self.sort_in_memory(held, out)  # non-finite latitudes sort last
            return invalid
        if not top and lo == hi:  # one latitude: any order is sorted
            for batch in read():
                out.write(_table(batch))
            return 0

        # Bands of consecutive bins, north first, of at most half the budget each (one
        # bin may exceed it, and is split again below), so a band sorts within budget;
        # at most `_MAX_BANDS` of them, larger ones being split again at the next level.
        per_row = nbytes / max(rows, 1)
        target = max(self.budget / 2, counts.sum() * per_row / _MAX_BANDS)
        band_of_bin = np.empty(bins, dtype=np.int64)
        while True:
            band, size = 0, 0.0
            for b in np.flatnonzero(counts):
                weight = counts[b] * per_row
                if size and size + weight > target:
                    band, size = band + 1, 0.0
                band_of_bin[b] = band
                size += weight
            bands = band + 1
            # A bin larger than the target is a band of its own, so the grouping can
            # exceed the bound; larger bands then.
            if bands <= _MAX_BANDS:
                break
            target *= 2

        # Pass 2: each row to its band's spill file; rows without a finite latitude to
        # their own, written last.
        prefix = f"l{self.levels}_"
        writers: Dict[int, Any] = {}
        band_lo = np.full(bands, np.inf)
        band_hi = np.full(bands, -np.inf)
        invalid = 0
        try:
            for batch in read():
                table = _table(batch)
                lat = self.latitudes(batch)
                finite = np.isfinite(lat)
                ids = np.where(finite, band_of_bin[bin_of(np.where(finite, lat, lo))], bands)
                order = np.argsort(ids, kind="stable")
                ids, lat = ids[order], lat[order]
                table = table.take(order)
                cuts = np.flatnonzero(np.r_[True, ids[1:] != ids[:-1], True])
                for a, b in zip(cuts[:-1], cuts[1:]):
                    band = int(ids[a])
                    if band == bands:
                        invalid += int(b - a)
                    else:
                        band_lo[band] = min(band_lo[band], lat[a:b].min())
                        band_hi[band] = max(band_hi[band], lat[a:b].max())
                    if band not in writers:
                        writers[band] = self.spill(f"{prefix}{band}.parquet")
                        self.peak_open = max(self.peak_open, len(writers))
                    writers[band].write_table(table.slice(a, b - a))
        finally:
            for w in writers.values():
                w.close()
        for band in sorted(writers):
            path = os.path.join(self.work, f"{prefix}{band}.parquet")
            self.spilled_bytes += os.path.getsize(path)
            if band == bands:
                for batch in self.read_spill(f"{prefix}{band}.parquet")():
                    out.write(_table(batch))
            else:
                self.sort(self.read_spill(f"{prefix}{band}.parquet"), float(band_lo[band]),
                          float(band_hi[band]), False, out)
            os.remove(path)
        return invalid


def _leaves(typ: Any) -> int:
    """How many Parquet leaf columns an Arrow type becomes."""
    import pyarrow as pa  # type: ignore

    if pa.types.is_struct(typ):
        return sum(_leaves(typ.field(i).type) for i in range(typ.num_fields))
    if pa.types.is_map(typ):
        return _leaves(typ.key_type) + _leaves(typ.item_type)
    if pa.types.is_list(typ) or pa.types.is_large_list(typ) or pa.types.is_fixed_size_list(typ):
        return _leaves(typ.value_type)
    return 1


def _table(batch: Any) -> Any:
    import pyarrow as pa  # type: ignore

    return pa.Table.from_batches([batch])


def sort_points(
    points: Any,
    destination: PathLike,
    *,
    lat: str = "lat",
    memory_mb: int = 512,
    row_group_size: int = 131_072,
    temp_dir: Optional[PathLike] = None,
) -> Dict[str, int]:
    """
    Write `points` to the Parquet file `destination` sorted by latitude, north to south,
    so `points_to_cells(destination, ..., order="north_to_south")` completes cells while
    it reads, holding a band of cells rather than all of them.

    `points` is a Parquet file, a directory of `*.parquet` files (read in name order), a
    list of files, or a PyArrow Table. Every column is kept, with the schema's metadata
    (GeoParquet's `geo` included). Points with equal latitudes keep their input order;
    rows without a finite `lat` (null, NaN, infinite) come last. Several files are read
    with their columns unified (a column some lack is null in their rows). Row groups
    have at most `row_group_size` rows (fewer where that many would take more than a
    quarter of `memory_mb`) and, with pyarrow 15 or later, declare the sort order, which
    `parquet_point_order` reads. `destination` is written whole or not at all: it is
    replaced only once the sort succeeds.

    Inputs larger than `memory_mb` are sorted out of core: rows are split into latitude
    bands of about half that size, in spill files under `temp_dir` (the system's
    temporary directory by default), and each band is sorted in memory, split again if
    one latitude bin alone is too large. A level opens at most 128 spill files; larger
    inputs take more levels. Each level reads its input twice; the spill files take
    about the size of the input on disk. Memory use is about `memory_mb`.

    Returns counts: `rows`, `invalid_rows` (without a finite latitude), `row_groups`,
    `spilled_bytes` and `levels` (sorting passes, 1 when the input fit in memory).
    Requires pyarrow and numpy.
    """
    try:
        import numpy  # noqa: F401  # type: ignore
    except ImportError as e:  # pragma: no cover - pyarrow installs numpy in practice
        raise ImportError("sort_points requires numpy") from e
    import pyarrow as pa  # type: ignore
    import pyarrow.parquet as pq  # type: ignore

    if isinstance(memory_mb, bool) or not (isinstance(memory_mb, int) and memory_mb > 0):
        raise ValueError(f"memory_mb must be a positive integer, got {memory_mb!r}")
    if isinstance(row_group_size, bool) or not (isinstance(row_group_size, int) and row_group_size > 0):
        raise ValueError(f"row_group_size must be a positive integer, got {row_group_size!r}")
    paths = _parquet_paths(points)
    if paths is not None:
        source = _parquet_reader(paths, None, _READ_ROWS)
        schema = source.schema
        source.close()

        def read() -> Iterator[Any]:
            yield from _parquet_reader(paths, None, _READ_ROWS)
    elif isinstance(points, pa.Table):
        schema = points.schema

        def read() -> Iterator[Any]:
            yield from points.to_batches(max_chunksize=_READ_ROWS)
    else:
        raise TypeError("sort_points takes a Parquet file, directory or list of files, or a "
                        "PyArrow Table (it reads its input more than once)")
    if lat not in schema.names:
        raise ValueError(f"points have no column {lat!r}; columns: {schema.names}")
    lat_type = schema.field(lat).type
    if not (pa.types.is_floating(lat_type) or pa.types.is_integer(lat_type)
            or pa.types.is_decimal(lat_type)):
        raise ValueError(f"column {lat!r} must be numeric, got {lat_type}")
    destination = str(destination)
    if paths is not None and os.path.exists(destination) and any(
        os.path.exists(p) and os.path.samefile(p, destination) for p in paths
    ):
        raise ValueError("destination must not be one of the input files")

    options: Dict[str, Any] = {}
    sorting = getattr(pq, "SortingColumn", None)  # pyarrow >= 15
    if sorting is not None:
        leaf = sum(_leaves(schema.field(i).type) for i in range(schema.names.index(lat)))
        options["sorting_columns"] = [sorting(leaf, descending=True, nulls_first=False)]
    budget = memory_mb * (1 << 20)
    work: Optional[str] = None
    partial: Optional[str] = None
    try:
        work = tempfile.mkdtemp(prefix="dggs_sort_", dir=None if temp_dir is None else str(temp_dir))
        # Written beside the destination and moved over it only once complete, so a failed
        # sort leaves any earlier file (or a file the destination links to) untouched.
        fd, partial = tempfile.mkstemp(prefix=f".{os.path.basename(destination)}.",
                                       suffix=".tmp", dir=os.path.dirname(destination) or ".")
        os.close(fd)
        with pq.ParquetWriter(partial, schema, **options) as writer:
            out = _Output(writer, row_group_size, budget // 4)
            sorter = _Sorter(schema, lat, budget, work)
            invalid = sorter.sort(read, -90.0, 90.0, True, out)
            out.close()
        os.replace(partial, destination)
    finally:
        if work is not None:
            shutil.rmtree(work, ignore_errors=True)
        if partial is not None and os.path.exists(partial):
            os.remove(partial)
    return {
        "rows": out.written,
        "invalid_rows": invalid,
        "row_groups": pq.ParquetFile(destination).metadata.num_row_groups,
        "spilled_bytes": sorter.spilled_bytes,
        "levels": sorter.levels,
    }
