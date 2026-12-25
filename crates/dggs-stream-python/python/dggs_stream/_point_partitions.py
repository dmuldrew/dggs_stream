"""Point backfills split between workers, written as Parquet partitioned by parent cell."""

from __future__ import annotations

import base64
import bisect
import hashlib
import json
import os
import shutil
import tempfile
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple, Union

from ._grid import cell_to_parent, cell_to_string
from ._options import _normalize_grid
from ._partitions import PARTIAL_STATE_COLUMN, merge_partials
from ._points import points_to_cells
from ._sorting import _parquet_paths

PathLike = Union[str, Path]

# Where each worker records its finished part, below the parts directory.
_MANIFESTS = "_parts"
_VERSION = 1
# Cells a worker gathers before it writes them out by parent.
_FLUSH_ROWS = 1_000_000


def _digest(value: Any) -> str:
    text = json.dumps(value, separators=(",", ":"), sort_keys=True)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:32]


def _signature(path: str) -> str:
    """A digest of a Parquet file's name, size, modification time and footer (which holds the
    columns' statistics), so that a rewritten file differs without its data being read."""
    with open(path, "rb") as file:
        status = os.fstat(file.fileno())
        file.seek(max(status.st_size - 8, 0))
        length = int.from_bytes(file.read(4), "little")
        file.seek(max(status.st_size - 8 - length, 0))
        footer = hashlib.sha256(file.read(length)).hexdigest()
    return _digest([os.path.basename(path), status.st_size, status.st_mtime_ns, footer])


def _check_unchanged(entry: Dict[str, Any]) -> None:
    if _signature(entry["path"]) != entry["file"]:
        raise ValueError(f"{entry['path']} changed since the partitions were planned")


def plan_point_partitions(points: Any, *, target_rows: int = 20_000_000) -> List[str]:
    """
    Split the points of Parquet files into parts of about `target_rows` rows, for workers to
    aggregate on their own.

    `points` is a file, a directory of `*.parquet` files or a list of files; only their
    footers are read. A part is a run of whole row groups, so files with small row groups
    split more evenly. Returns one JSON string per part, for `write_point_partition`: every
    row belongs to exactly one part. A column has the type of the first file that has it, as
    in `points_to_cells`, and is null in files without it. Each string holds a fingerprint of the files and of the split,
    which `merge_point_partitions` uses to refuse parts of different plans.
    """
    import pyarrow as pa  # type: ignore
    import pyarrow.parquet as pq  # type: ignore

    if isinstance(target_rows, bool) or not isinstance(target_rows, int) or target_rows <= 0:
        raise ValueError(f"target_rows must be a positive integer, got {target_rows!r}")
    paths = _parquet_paths(points)
    if not paths:
        raise ValueError("points must be Parquet: a file, a directory of files or a list of files")
    signatures = []
    fields: Dict[str, Any] = {}
    parts: List[List[Dict[str, Any]]] = [[]]
    rows = 0
    for path in paths:
        # Before the footer is parsed, so that a file replaced in between is refused later.
        signature = _signature(path)
        signatures.append(signature)
        with pq.ParquetFile(path) as file:
            metadata = file.metadata
            for field in file.schema_arrow:
                fields.setdefault(field.name, field.with_nullable(True))
        for group in range(metadata.num_row_groups):
            n = metadata.row_group(group).num_rows
            if rows and rows + n > target_rows:
                parts.append([])
                rows = 0
            rows += n
            files = parts[-1]
            if files and files[-1]["path"] == path:
                files[-1]["row_groups"][1] = group + 1
            else:
                files.append({"path": path, "file": signature, "row_groups": [group, group + 1]})
    cuts = [[[f["file"], f["row_groups"]] for f in files] for files in parts]
    schema = base64.b64encode(pa.schema(list(fields.values())).serialize()).decode("ascii")
    fingerprint = _digest([signatures, cuts, schema])
    return [
        json.dumps(
            {
                "index": i,
                "count": len(parts),
                "fingerprint": fingerprint,
                "schema": schema,
                "files": files,
            },
            separators=(",", ":"),
        )
        for i, files in enumerate(parts)
    ]


def _part_reader(spec: Dict[str, Any], columns: Sequence[str], batch_size: int) -> Any:
    """The rows of a part's row groups, in order, as a RecordBatchReader with the types of the
    whole plan, so that a part reads as it would in one scan of all the files."""
    import pyarrow as pa  # type: ignore
    import pyarrow.parquet as pq  # type: ignore

    planned = pa.ipc.read_schema(pa.py_buffer(base64.b64decode(spec["schema"])))
    missing = [c for c in columns if c not in planned.names]
    if missing:
        raise ValueError(f"the points have no column(s) {missing}")
    schema = pa.schema([planned.field(c) for c in columns])
    entries = spec["files"]
    for entry in entries:
        _check_unchanged(entry)
    if not entries:
        return None

    def batches() -> Iterator[Any]:
        for entry in entries:
            with pq.ParquetFile(entry["path"]) as file:
                names = [c for c in columns if c in file.schema_arrow.names]
                # A file with none of the columns holds no valid point, but its rows count.
                for batch in file.iter_batches(
                    batch_size=batch_size,
                    row_groups=list(range(*entry["row_groups"])),
                    columns=names or file.schema_arrow.names[:1],
                ):
                    yield pa.RecordBatch.from_arrays(
                        [
                            batch.column(field.name).cast(field.type)
                            if field.name in names
                            else pa.nulls(batch.num_rows, field.type)
                            for field in schema
                        ],
                        schema=schema,
                    )
            # Again, for a file changed while it was read.
            _check_unchanged(entry)

    return pa.RecordBatchReader.from_batches(schema, batches())


def _runs(cells: Sequence[int], parent_resolution: int, grid: str) -> Iterator[Tuple[int, int, int]]:
    """`(parent, start, end)` of each run of `cells`, sorted ids of one resolution, that
    share a parent. Ids order cells along the hierarchy, so a parent has one run, whose end
    a binary search finds."""

    class _Differs:
        """Whether each cell from `start` on has another parent, for `bisect`."""

        def __init__(self, parent: int):
            self.parent = parent

        def __len__(self) -> int:
            return len(cells)

        def __getitem__(self, i: int) -> bool:
            return cell_to_parent(cells[i], parent_resolution, grid) != self.parent

    start = 0
    while start < len(cells):
        parent = cell_to_parent(cells[start], parent_resolution, grid)
        if parent is None:
            raise ValueError(f"cell {cells[start]} has no parent at resolution {parent_resolution}")
        end = bisect.bisect_left(_Differs(parent), True, start + 1)
        yield parent, start, end
        start = end


def _replace(path: Path, write: Any) -> None:
    """Write a file under another name and move it into place, so it is whole or absent."""
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, temporary = tempfile.mkstemp(dir=path.parent, prefix=".", suffix=".tmp")
    os.close(handle)
    try:
        write(temporary)
        os.replace(temporary, path)
    except BaseException:
        os.unlink(temporary)
        raise


def write_point_partition(
    partition: str,
    parts: PathLike,
    resolutions: Union[int, str, Sequence[int]],
    *,
    parent_resolution: int,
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
    batch_size: int = 1_000_000,
    aggregation_budget_mb: Optional[int] = None,
) -> str:
    """
    Aggregate one part of a plan from `plan_point_partitions` and write its cells' partial
    states below the directory `parts`, which every worker shares.

    The other arguments are those of `points_to_cells` and must be the same for every part.
    Cells are grouped by their parent at `parent_resolution`, which may not be finer than
    any of `resolutions`, so that `merge_point_partitions` can merge one parent at a time.

    The part counts as finished once its manifest is written, which happens last: a worker
    that fails leaves no finished part, and running the same part again replaces it. A
    directory that holds parts of another plan, or of other arguments, is refused. Returns
    the manifest's path.
    """
    import pyarrow as pa  # type: ignore
    import pyarrow.compute as pc  # type: ignore
    import pyarrow.parquet as pq  # type: ignore

    spec = json.loads(partition)
    index, count = int(spec["index"]), int(spec["count"])
    grid = _normalize_grid(grid)
    if quantiles is not None and not isinstance(quantiles, str):
        quantiles = [str(q) for q in quantiles]
    if not isinstance(resolutions, (int, str)):
        resolutions = ",".join(str(int(r)) for r in resolutions)
    scan = {
        "grid": grid,
        "resolutions": str(resolutions),
        "parent_resolution": int(parent_resolution),
        "kind": kind,
        "quantiles": quantiles,
        "columns": {"lon": lon, "lat": lat, "value": value, "weight": weight,
                    "accuracy": accuracy},
        "accuracy_model": accuracy_model if accuracy else None,
        "accuracy_samples": int(accuracy_samples) if accuracy else None,
        "max_accuracy": max_accuracy,
    }
    root = Path(parts)
    for path in sorted((root / _MANIFESTS).glob("*.json")):
        other = json.loads(path.read_text())
        if other["fingerprint"] != spec["fingerprint"] or other["scan"] != scan:
            raise ValueError(
                f"{root} holds parts of another plan or of other arguments ({path.name}); "
                "use another directory"
            )

    index_column = f"{grid}_index"
    columns = list(dict.fromkeys(c for c in (lon, lat, value, weight, accuracy) if c))
    reader = _part_reader(spec, columns, batch_size)
    files: List[Dict[str, Any]] = []

    def flush(batches: List[Any], number: int) -> None:
        table = pa.Table.from_batches(batches).select(
            ["resolution", index_column, PARTIAL_STATE_COLUMN]
        )
        table = table.sort_by([("resolution", "ascending"), (index_column, "ascending")])
        by_parent: Dict[int, List[Any]] = {}
        offset = 0
        for run in pc.run_end_encode(table.column("resolution").combine_chunks()).run_ends:
            end = run.as_py()
            cells = table.column(index_column).slice(offset, end - offset).to_pylist()
            for parent, first, last in _runs(cells, parent_resolution, grid):
                by_parent.setdefault(parent, []).append(table.slice(offset + first, last - first))
            offset = end
        for parent, slices in by_parent.items():
            name = (
                f"{grid}_{int(parent_resolution):02}={cell_to_string(parent, grid)}/"
                f"part-{index:05}-{number:04}.parquet"
            )
            rows = pa.concat_tables(slices)
            _replace(root / name, lambda path, rows=rows: pq.write_table(rows, path))
            files.append({"name": name, "size": (root / name).stat().st_size})

    skipped = 0
    if reader is not None:
        with points_to_cells(
            reader,
            resolutions,
            lon=lon,
            lat=lat,
            value=value,
            weight=weight,
            accuracy=accuracy,
            accuracy_model=accuracy_model,
            accuracy_samples=accuracy_samples,
            max_accuracy=max_accuracy,
            order=order,
            grid=grid,
            kind=kind,
            quantiles=quantiles,
            batch_size=batch_size,
            aggregation_budget_mb=aggregation_budget_mb,
            columns=["resolution", index_column],
            partial=True,
            stream=True,
        ) as cells:
            held: List[Any] = []
            rows = number = 0
            for batch in cells:
                if batch.num_rows:
                    held.append(batch)
                    rows += batch.num_rows
                if rows >= _FLUSH_ROWS:
                    flush(held, number)
                    held, rows, number = [], 0, number + 1
            if held:
                flush(held, number)
            skipped = cells.skipped_points
    manifest = {
        "version": _VERSION,
        "index": index,
        "count": count,
        "fingerprint": spec["fingerprint"],
        "scan": scan,
        "skipped_points": skipped,
        "files": files,
    }
    path = root / _MANIFESTS / f"{index:05}.json"
    _replace(path, lambda temporary: Path(temporary).write_text(json.dumps(manifest)))
    return str(path)


def _finished_parts(roots: Sequence[Path]) -> List[Tuple[Path, Dict[str, Any]]]:
    """The manifests below `roots`, checked to be every part of one plan exactly once."""
    found: List[Tuple[Path, Dict[str, Any]]] = []
    for root in roots:
        for path in sorted((root / _MANIFESTS).glob("*.json")):
            manifest = json.loads(path.read_text())
            if manifest.get("version") != _VERSION:
                raise ValueError(f"{path} was written by another version of dggs_stream")
            found.append((root, manifest))
    if not found:
        raise ValueError(f"no finished parts in {', '.join(map(str, roots))}")
    first_root, first = found[0]
    seen: Dict[int, Path] = {}
    for root, manifest in found:
        name = f"part {manifest['index']} in {root}"
        if (manifest["fingerprint"], manifest["count"]) != (first["fingerprint"], first["count"]):
            raise ValueError(f"{name} belongs to another plan than those in {first_root}")
        if manifest["scan"] != first["scan"]:
            raise ValueError(f"{name} was written with other arguments than those in {first_root}")
        if manifest["index"] in seen:
            raise ValueError(
                f"part {manifest['index']} is given twice, in {seen[manifest['index']]} and {root}"
            )
        seen[manifest["index"]] = root
        for file in manifest["files"]:
            path = root / file["name"]
            if not path.is_file() or path.stat().st_size != file["size"]:
                raise ValueError(f"{path} is missing or changed: write part "
                                 f"{manifest['index']} again")
    missing = [i for i in range(first["count"]) if i not in seen]
    if missing:
        shown = ", ".join(map(str, missing[:20])) + (", ..." if len(missing) > 20 else "")
        raise ValueError(f"{len(missing)} of {first['count']} parts are not finished: {shown}")
    return found


def merge_point_partitions(
    parts: Union[PathLike, Sequence[PathLike]],
    output: PathLike,
    *,
    min_count: Optional[float] = None,
    columns: Optional[Sequence[str]] = None,
    compression: str = "zstd",
) -> Dict[str, int]:
    """
    Merge the finished parts of a plan into the cells one scan of all the points would give,
    as Parquet partitioned by parent cell: `output/h3_05=<parent>/part-000000.parquet`.

    `parts` is the directory `write_point_partition` wrote to, or several. Nothing is
    written unless they hold every part of one plan exactly once, all of the same arguments.
    `min_count` and `columns` are those of `points_to_cells`. One parent's cells are held in
    memory at a time, sorted by resolution and cell. `output` must not exist, and appears
    only once it is complete. Returns the number of `cells`, `parents` and
    `skipped_points`.
    """
    import pyarrow as pa  # type: ignore
    import pyarrow.parquet as pq  # type: ignore

    roots = [Path(parts)] if isinstance(parts, (str, Path)) else [Path(p) for p in parts]
    destination = Path(output)
    if destination.exists():
        raise ValueError(f"{destination} already exists")
    found = _finished_parts(roots)
    scan = found[0][1]["scan"]
    grid = scan["grid"]
    by_parent: Dict[str, List[Path]] = {}
    for root, manifest in found:
        for file in manifest["files"]:
            by_parent.setdefault(os.path.dirname(file["name"]), []).append(root / file["name"])
    if not by_parent:  # still a readable dataset, with its schema
        by_parent[f"{grid}_{scan['parent_resolution']:02}=__HIVE_DEFAULT_PARTITION__"] = []

    destination.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(dir=destination.parent, prefix=f".{destination.name}-"))
    cells = parents = 0
    try:
        for name, paths in sorted(by_parent.items()):
            # ParquetFile, unlike read_table, does not add the directory's Hive column.
            tables: List[pa.Table] = [pq.ParquetFile(path).read() for path in paths]
            merged = merge_partials(
                tables,
                categorical=scan["kind"] == "categorical",
                quantiles=scan["quantiles"],
                min_count=min_count,
                columns=columns,
                grid=grid,
            )
            if paths and not merged.num_rows:
                continue  # every cell was below min_count
            (staging / name).mkdir()
            pq.write_table(merged, staging / name / "part-000000.parquet", compression=compression)
            cells += merged.num_rows
            parents += bool(paths)
        os.chmod(staging, 0o755)  # mkdtemp's directories are private
        os.rename(staging, destination)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    skipped = sum(manifest["skipped_points"] for _, manifest in found)
    return {"cells": cells, "parents": parents, "skipped_points": skipped}
