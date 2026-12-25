"""Point backfills split between workers: the merged dataset must equal one scan of all the
points, and incomplete or mixed sets of parts must be refused."""

from __future__ import annotations

import json
import os
import random
import shutil

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

from dggs_stream import (  # noqa: E402
    cell_to_parent,
    merge_point_partitions,
    plan_point_partitions,
    points_to_cells,
    string_to_cell,
    write_point_partition,
)
from dggs_stream._point_partitions import _runs  # noqa: E402


@pytest.fixture
def backfill(tmp_path):
    """Three files of points over a few degrees, in small row groups."""
    rng = random.Random(4)
    directory = tmp_path / "points"
    directory.mkdir()
    for k in range(3):
        n = 5000
        table = pa.table(
            {
                "id": list(range(n)),
                "x": [rng.uniform(-3, 3) for _ in range(n)],
                "y": [rng.uniform(-2, 2) if i % 50 else 99.0 for i in range(n)],
                "speed": [float(rng.randint(0, 40)) for _ in range(n)],
                "acc": [rng.choice([0.0, 3000.0]) for _ in range(n)],
                "mode": pa.array([rng.randint(1, 4) for _ in range(n)], pa.int32()),
            }
        )
        pq.write_table(table, directory / f"day-{k}.parquet", row_group_size=700)
    return directory


def rows(table, grid):
    """(resolution, cell) -> the other columns, with floats rounded."""
    out = {}
    for row in table.to_pylist():
        key = (row.pop("resolution"), row.pop(f"{grid}_index"))
        assert key not in out
        out[key] = {k: float(f"{v:.9g}") if isinstance(v, float) else v for k, v in row.items()}
    return out


@pytest.mark.parametrize(
    "grid, resolutions, parent, options",
    [
        ("h3", [5, 7], 3, {"value": "speed", "accuracy": "acc", "quantiles": "p50"}),
        ("s2", [9], 5, {"value": "mode", "kind": "categorical"}),
        ("healpix", [8], 8, {"weight": "acc"}),
        ("a5", [7], 4, {"value": "speed"}),
    ],
)
def test_merged_parts_equal_one_scan(backfill, tmp_path, grid, resolutions, parent, options):
    options = {"lon": "x", "lat": "y", "grid": grid, **options}
    plan = plan_point_partitions(backfill, target_rows=2000)
    assert len(plan) == 11
    parts, output = tmp_path / "parts", tmp_path / "cells"
    for spec in reversed(plan):
        write_point_partition(spec, parts, resolutions, parent_resolution=parent, **options)
    result = merge_point_partitions(parts, output, min_count=2)
    whole = points_to_cells(backfill, resolutions, min_count=2, **options)
    got = {}
    directories = sorted(output.iterdir())
    for directory in directories:
        key, _, name = directory.name.partition("=")
        assert key == f"{grid}_{parent:02}"
        table = pq.ParquetFile(directory / "part-000000.parquet").read()
        assert table.column_names == whole.column_names
        cells = rows(table, grid)
        assert list(cells) == sorted(cells)
        want = string_to_cell(name, grid)
        assert {cell_to_parent(c, parent, grid) for _, c in cells} == {want}
        got.update(cells)
    assert got == rows(whole, grid)
    assert result == {
        "cells": whole.num_rows,
        "parents": len(directories),
        "skipped_points": int(whole.schema.metadata[b"skipped_points"]),
    }
    assert not [p for p in tmp_path.iterdir() if p.name.startswith(".")]


@pytest.mark.parametrize("grid, res", [("h3", 4), ("s2", 6), ("healpix", 4), ("a5", 4)])
def test_a_parents_cells_are_one_run_of_ids_everywhere(grid, res):
    points = pa.table(
        {
            "lon": [lon + 0.5 for lon in range(-180, 180, 3) for _ in range(-90, 90, 3)],
            "lat": [lat + 0.5 for _ in range(-180, 180, 3) for lat in range(-90, 90, 3)],
        }
    )
    cells = points_to_cells(points, res, grid=grid).column(f"{grid}_index").to_pylist()
    for parent_res in range(res + 1):
        runs = list(_runs(cells, parent_res, grid))
        assert len({parent for parent, _, _ in runs}) == len(runs)
        assert [i for _, a, b in runs for i in range(a, b)] == list(range(len(cells)))
        for parent, a, b in runs:
            assert {cell_to_parent(c, parent_res, grid) for c in cells[a:b]} == {parent}


def test_incomplete_or_mixed_parts_are_refused(backfill, tmp_path):
    plan = plan_point_partitions(backfill, target_rows=5000)
    assert len(plan) == 3
    options = {"lon": "x", "lat": "y", "parent_resolution": 3}
    parts, output = tmp_path / "parts", tmp_path / "cells"
    with pytest.raises(ValueError, match="no finished parts"):
        merge_point_partitions(parts, output)
    for spec in plan[:2]:
        write_point_partition(spec, parts, 5, **options)
    with pytest.raises(ValueError, match="1 of 3 parts are not finished: 2"):
        merge_point_partitions(parts, output)

    # Other arguments, or another split of the same files, do not belong here.
    with pytest.raises(ValueError, match="another plan or of other arguments"):
        write_point_partition(plan[2], parts, 6, **options)
    other = plan_point_partitions(backfill, target_rows=4999)
    assert json.loads(other[0])["fingerprint"] != json.loads(plan[0])["fingerprint"]
    with pytest.raises(ValueError, match="another plan or of other arguments"):
        write_point_partition(other[0], parts, 5, **options)

    # Workers may write to directories of their own, but a part counts once.
    elsewhere = tmp_path / "elsewhere"
    write_point_partition(plan[2], elsewhere, 5, **options)
    write_point_partition(plan[1], elsewhere, 5, **options)
    with pytest.raises(ValueError, match="part 1 is given twice"):
        merge_point_partitions([parts, elsewhere], output)
    (elsewhere / "_parts" / "00001.json").unlink()
    mixed = tmp_path / "mixed"
    write_point_partition(plan[2], mixed, 6, **options)
    with pytest.raises(ValueError, match="other arguments"):
        merge_point_partitions([parts, mixed], output)
    assert not output.exists()

    # Running a part again replaces it.
    write_point_partition(plan[0], parts, 5, **options)
    whole = points_to_cells(backfill, 5, lon="x", lat="y")
    assert merge_point_partitions([parts, elsewhere], output)["cells"] == whole.num_rows
    with pytest.raises(ValueError, match="already exists"):
        merge_point_partitions([parts, elsewhere], output)

    lost = next(p for p in elsewhere.iterdir() if p.name != "_parts")
    shutil.rmtree(lost)
    with pytest.raises(ValueError, match="missing or changed: write part 2 again"):
        merge_point_partitions([parts, elsewhere], tmp_path / "again")


def test_changed_files_and_bad_arguments_are_refused(backfill, tmp_path):
    plan = plan_point_partitions(backfill)
    assert len(plan) == 1
    with pytest.raises(ValueError, match="no parent at resolution 6"):
        write_point_partition(plan[0], tmp_path / "p", 5, parent_resolution=6, lon="x", lat="y")
    with pytest.raises(ValueError, match="no column"):
        write_point_partition(plan[0], tmp_path / "p", 5, parent_resolution=3)
    day = backfill / "day-1.parquet"
    pq.write_table(pq.read_table(day).slice(1), day, row_group_size=700)
    with pytest.raises(ValueError, match="changed since the partitions were planned"):
        write_point_partition(plan[0], tmp_path / "p", 5, parent_resolution=3, lon="x", lat="y")
    for bad in (0, True, 1.5):
        with pytest.raises(ValueError, match="target_rows"):
            plan_point_partitions(backfill, target_rows=bad)
    with pytest.raises(ValueError, match="must be Parquet"):
        plan_point_partitions(pa.table({"lon": [0.0], "lat": [0.0]}))


def test_a_rewrite_of_equal_size_is_refused(tmp_path):
    source = tmp_path / "points.parquet"

    def write(speed):
        pq.write_table(pa.table({"lon": [1.0], "lat": [1.0], "speed": [speed]}), source)
        return source.stat()

    before = write(1.5)
    (spec,) = plan_point_partitions(source)
    after = write(2.5)
    assert after.st_size == before.st_size
    # Even with the time stamp restored, the footer's statistics differ.
    os.utime(source, ns=(before.st_atime_ns, before.st_mtime_ns))
    with pytest.raises(ValueError, match="changed since the partitions were planned"):
        write_point_partition(spec, tmp_path / "p", 5, parent_resolution=3, value="speed")
    # The same bytes written again later: only the time stamp differs.
    write(1.5)
    os.utime(source, ns=(before.st_atime_ns, before.st_mtime_ns + 1))
    with pytest.raises(ValueError, match="changed since the partitions were planned"):
        write_point_partition(spec, tmp_path / "p", 5, parent_resolution=3, value="speed")


def test_parts_read_columns_as_one_scan_of_all_the_files_does(tmp_path):
    """Single precision in the first file, double in the second, integers in the third, and
    no such column in the fourth: every split gives what the one scan gives."""
    source = tmp_path / "points"
    source.mkdir()
    speeds = [
        pa.array([1.1, 2.2], pa.float32()),
        pa.array([1.123456789, 7.7], pa.float64()),
        pa.array([3, 4], pa.int64()),
        None,
    ]
    for i, speed in enumerate(speeds):
        columns = {"lon": [1.0, 40.0 + i], "lat": [1.0, 2.0]}
        if speed is not None:
            columns["speed"] = speed
        pq.write_table(pa.table(columns), source / f"{i}.parquet")
    expected = rows(points_to_cells(source, 5, value="speed"), "h3")
    for target_rows in (2, 4, 100):
        plan = plan_point_partitions(source, target_rows=target_rows)
        parts, output = tmp_path / f"parts-{target_rows}", tmp_path / f"cells-{target_rows}"
        for spec in plan:
            write_point_partition(spec, parts, 5, parent_resolution=2, value="speed")
        merge_point_partitions(parts, output)
        merged = pa.concat_tables(pq.ParquetFile(f).read() for f in output.glob("*/*.parquet"))
        assert rows(merged, "h3") == expected, target_rows


def test_points_without_cells_leave_a_readable_dataset(tmp_path):
    source = tmp_path / "empty.parquet"
    pq.write_table(pa.table({"lon": pa.array([], pa.float64()), "lat": pa.array([], pa.float64())}),
                   source)
    (spec,) = plan_point_partitions(source)
    write_point_partition(spec, tmp_path / "parts", 6, parent_resolution=2)
    result = merge_point_partitions(tmp_path / "parts", tmp_path / "cells")
    assert result == {"cells": 0, "parents": 0, "skipped_points": 0}
    (file,) = (tmp_path / "cells").glob("*/*.parquet")
    assert "mean" in pq.read_schema(file).names
