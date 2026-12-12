"""sort_points and parquet_point_order: point Parquet sorted north to south."""

import os
import warnings

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
np = pytest.importorskip("numpy")

import dggs_stream  # noqa: E402

# Parquet sort-order declarations need pyarrow >= 15 to write and read.
DECLARES = hasattr(pq, "SortingColumn")
from dggs_stream import parquet_point_order, points_to_cells, sort_points  # noqa: E402


def points(n, seed=0, invalid=True):
    """A city hotspot, a world scatter, a block of one repeated latitude and, optionally,
    rows without a finite latitude; `id` is the input order."""
    rng = np.random.default_rng(seed)
    lat = np.r_[
        rng.normal(48.85, 0.02, n // 2),
        rng.uniform(-80, 80, n // 4),
        np.full(n - n // 2 - n // 4, 12.5),
    ]
    rng.shuffle(lat)
    lat = pa.array(lat)
    if invalid:
        values = lat.to_numpy().copy()
        values[7::997] = np.nan
        values[11::1999] = np.inf
        values[13::1999] = -np.inf
        mask = np.zeros(n, bool)
        mask[17::991] = True
        lat = pa.array(values, mask=mask)
    return pa.table(
        {
            "id": pa.array(np.arange(n), pa.int64()),
            "lon": pa.array(rng.uniform(2.0, 3.0, n)),
            "lat": lat,
            "name": pa.array([f"p{i % 31}" for i in range(n)]),
        }
    ).replace_schema_metadata({"geo": '{"version": "1.1.0"}'})


def check_sorted(path, original):
    out = pq.read_table(path)
    assert out.schema.equals(original.schema, check_metadata=True)
    assert out.num_rows == original.num_rows
    assert sorted(out.column("id").to_pylist()) == list(range(original.num_rows))
    lat = pa.compute.fill_null(out.column("lat"), float("nan")).to_numpy()
    finite = np.isfinite(lat)
    k = int(finite.sum())
    assert finite[:k].all(), "rows without a finite latitude come last"
    assert (np.diff(lat[:k]) <= 0).all(), "north to south"
    # Equal latitudes keep their input order.
    ids = out.column("id").to_numpy()[:k]
    same = np.diff(lat[:k]) == 0
    assert (np.diff(ids)[same] > 0).all()
    return out


def test_in_memory_sort(tmp_path):
    t = points(20_000)
    src, dst = tmp_path / "in.parquet", tmp_path / "out.parquet"
    pq.write_table(t, src, row_group_size=3_000)
    stats = sort_points(src, dst, row_group_size=4_096)
    check_sorted(dst, t)
    assert stats["levels"] == 1 and stats["spilled_bytes"] == 0
    lat = pa.compute.fill_null(t.column("lat"), float("nan")).to_numpy()
    assert stats["invalid_rows"] == int((~np.isfinite(lat)).sum()) > 0
    meta = pq.ParquetFile(dst).metadata
    assert [meta.row_group(i).num_rows for i in range(meta.num_row_groups)] == [4_096] * 4 + [
        20_000 - 4 * 4_096
    ]
    assert stats["row_groups"] == meta.num_row_groups


def test_out_of_core_sort_matches_and_cleans_up(tmp_path):
    t = points(400_000, seed=1)
    src, dst = tmp_path / "in.parquet", tmp_path / "out.parquet"
    pq.write_table(t, src, row_group_size=50_000)
    work = tmp_path / "work"
    work.mkdir()
    stats = sort_points(src, dst, memory_mb=1, temp_dir=work)
    out = check_sorted(dst, t)
    assert stats["levels"] > 2 and stats["spilled_bytes"] > 0
    assert list(work.iterdir()) == []
    # The same order as sorting in memory, row for row (ids are unique; NaN latitudes
    # make Table.equals false).
    in_memory = tmp_path / "memory.parquet"
    sort_points(src, in_memory)
    assert pq.read_table(in_memory).column("id").equals(out.column("id"))


def test_directories_lists_and_tables(tmp_path):
    t = points(9_000, seed=2, invalid=False)
    parts = tmp_path / "parts"
    parts.mkdir()
    for i in range(3):
        pq.write_table(t.slice(i * 3_000, 3_000), parts / f"{i}.parquet")
    want = tmp_path / "want.parquet"
    sort_points(t, want)
    check_sorted(want, t)
    for source in (parts, sorted(parts.iterdir())):
        got = tmp_path / "got.parquet"
        sort_points(source, got)
        assert pq.read_table(got).equals(pq.read_table(want))


def test_parquet_point_order(tmp_path):
    t = points(10_000, seed=3, invalid=False)
    src, dst = tmp_path / "in.parquet", tmp_path / "out.parquet"
    pq.write_table(t, src, row_group_size=1_000)
    assert parquet_point_order(src) == "unsorted"
    sort_points(src, dst, row_group_size=1_000)
    assert parquet_point_order(dst) == ("north_to_south" if DECLARES else "unknown")
    # Sorted, but written without the declaration: metadata cannot tell.
    plain = tmp_path / "plain.parquet"
    pq.write_table(pq.read_table(dst), plain, row_group_size=1_000)
    assert parquet_point_order(plain) == "unknown"
    # Latitudes outside [-90, 90] (skipped by scans) make a row group inconclusive.
    odd = tmp_path / "odd.parquet"
    pq.write_table(pa.table({"lat": [10.0, 95.0, 20.0, 30.0]}), odd, row_group_size=2)
    assert parquet_point_order(odd) == "unknown"
    with pytest.raises(ValueError, match="no column"):
        parquet_point_order(src, lat="latitude")


def test_points_to_cells_reads_parquet_and_checks_order(tmp_path):
    # A struct column of two fields first: `lat` is Parquet leaf 4, not column 3.
    t = points(30_000, seed=4, invalid=False).add_column(
        0, "extra", pa.array([{"a": i, "b": "x"} for i in range(30_000)])
    )
    src, dst = tmp_path / "in.parquet", tmp_path / "out.parquet"
    pq.write_table(t, src, row_group_size=5_000)
    sort_points(src, dst, row_group_size=5_000)
    want = points_to_cells(t, [5, 8])
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        unordered = points_to_cells(src, [5, 8])
        streamed = points_to_cells(dst, [5, 8], order="north_to_south", batch_size=2_000)
        points_to_cells(dst, [5, 8], order="none")
    assert unordered.equals(want)
    assert streamed.sort_by([("resolution", "ascending"), ("h3_index", "ascending")]).equals(
        want.select(streamed.column_names)
    )
    assert int(streamed.schema.metadata[b"peak_cells"]) < want.num_rows
    if DECLARES:  # the struct column before `lat` shifts its Parquet leaf index
        meta = pq.ParquetFile(dst).metadata
        assert meta.row_group(0).sorting_columns[0].column_index == 4
        with pytest.warns(UserWarning, match="sorted north to south"):
            points_to_cells(dst, 5)
    # An unsorted file fails before it is read.
    with pytest.raises(ValueError, match="sort the file with sort_points"):
        points_to_cells(src, 5, order="north_to_south")


def test_other_point_functions_take_parquet_paths(tmp_path):
    t = pa.table({"time": [0, 60, 120], "lon": [2.0] * 3, "lat": [48.0] * 3})
    path = tmp_path / "fixes.parquet"
    pq.write_table(t, path)
    assert dggs_stream.point_shares(path, 9).num_rows == 3
    cells = tmp_path / "cells.parquet"
    pq.write_table(points_to_cells(t, 9), cells)
    tagged = dggs_stream.enrich_points(path, cells, columns=["count"])
    assert tagged.column("count").to_pylist() == [3.0] * 3


def test_errors(tmp_path):
    t = points(100, invalid=False)
    src = tmp_path / "in.parquet"
    pq.write_table(t, src)
    with pytest.raises(ValueError, match="memory_mb"):
        sort_points(src, tmp_path / "o.parquet", memory_mb=0)
    with pytest.raises(ValueError, match="row_group_size"):
        sort_points(src, tmp_path / "o.parquet", row_group_size=0)
    with pytest.raises(ValueError, match="no column"):
        sort_points(src, tmp_path / "o.parquet", lat="y")
    with pytest.raises(ValueError, match="numeric"):
        sort_points(src, tmp_path / "o.parquet", lat="name")
    with pytest.raises(ValueError, match="must not be one of the input"):
        sort_points(src, src)
    with pytest.raises(TypeError, match="more than once"):
        sort_points(t.to_reader(), tmp_path / "o.parquet")
    assert os.path.exists(src)


def test_a_failed_sort_leaves_the_destination(tmp_path, monkeypatch):
    from dggs_stream import _sorting

    t = points(5_000, invalid=False)
    src, dst = tmp_path / "in.parquet", tmp_path / "out.parquet"
    pq.write_table(t, src)
    dst.write_bytes(b"earlier output")

    def fail(*args, **kwargs):
        raise OSError("disk went away")

    monkeypatch.setattr(_sorting._Sorter, "sort_in_memory", fail)
    with pytest.raises(OSError, match="disk went away"):
        sort_points(src, dst)
    assert dst.read_bytes() == b"earlier output"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["in.parquet", "out.parquet"]


@pytest.mark.skipif(not hasattr(os, "symlink"), reason="needs symlinks")
def test_a_destination_linked_to_an_input_is_refused(tmp_path):
    t = points(1_000, invalid=False)
    src, link = tmp_path / "in.parquet", tmp_path / "link.parquet"
    pq.write_table(t, src)
    try:
        os.symlink(src, link)
    except OSError:
        pytest.skip("symlinks not permitted")
    with pytest.raises(ValueError, match="must not be one of the input"):
        sort_points(src, link)
    assert pq.read_table(src).equals(t)


def test_columns_of_every_file_are_kept(tmp_path):
    parts = tmp_path / "parts"
    parts.mkdir()
    pq.write_table(pa.table({"lat": [10.0, 30.0], "lon": [1.0, 2.0]}), parts / "a.parquet")
    pq.write_table(
        pa.table({"lat": [20.0, 40.0], "lon": [3.0, 4.0], "accuracy": [5.0, 6.0]}),
        parts / "b.parquet",
    )
    out = tmp_path / "out.parquet"
    sort_points(parts, out)
    got = pq.read_table(out)
    assert got.column_names == ["lat", "lon", "accuracy"]
    assert got.column("lat").to_pylist() == [40.0, 30.0, 20.0, 10.0]
    assert got.column("accuracy").to_pylist() == [6.0, None, 5.0, None]
    pq.write_table(pa.table({"lat": [1.0], "lon": ["x"]}), parts / "c.parquet")
    with pytest.raises(ValueError, match="columns do not match"):
        sort_points(parts, out)


def test_projected_read_casts_later_files_to_the_first_type(tmp_path):
    # Speeds stored as Float64 in one file and Int64 in the next are read as Float64,
    # as the first file has them, when only the aggregated columns are read.
    parts = tmp_path / "parts"
    parts.mkdir()
    pq.write_table(
        pa.table({"lon": [8.54], "lat": [47.37], "speed": [1.5]}), parts / "a.parquet"
    )
    pq.write_table(
        pa.table({"lon": [8.54], "lat": [47.37], "speed": pa.array([3], pa.int64())}),
        parts / "b.parquet",
    )
    got = points_to_cells(parts, 7, value="speed")
    assert got.column("count").to_pylist() == [2]
    assert got.column("sum").to_pylist() == [4.5]


def test_spill_files_open_at_once_are_bounded(tmp_path, monkeypatch):
    from dggs_stream import _sorting

    sorters = []
    real = _sorting._Sorter

    class Watched(real):
        def __init__(self, *args):
            super().__init__(*args)
            sorters.append(self)

    monkeypatch.setattr(_sorting, "_Sorter", Watched)
    monkeypatch.setattr(_sorting, "_MAX_BANDS", 4)
    t = points(200_000, seed=6)
    src, dst = tmp_path / "in.parquet", tmp_path / "out.parquet"
    pq.write_table(t, src)
    stats = sort_points(src, dst, memory_mb=1)
    check_sorted(dst, t)
    # Four bands and the rows without a finite latitude, at any level.
    assert sorters[0].peak_open <= 5
    assert sorters[0].files > 5 and stats["levels"] > 2


def test_wide_rows_make_smaller_row_groups(tmp_path):
    n = 2_000
    t = pa.table(
        {
            "lat": pa.array(np.linspace(80, -80, n)[::-1].copy()),
            "payload": pa.array([bytes(4_096)] * n, pa.binary()),
        }
    )
    src, dst = tmp_path / "in.parquet", tmp_path / "out.parquet"
    pq.write_table(t, src)
    sort_points(src, dst, memory_mb=1)
    meta = pq.ParquetFile(dst).metadata
    sizes = [meta.row_group(i).num_rows for i in range(meta.num_row_groups)]
    assert sum(sizes) == n
    # A quarter of 1 MiB holds about 64 rows of 4 KiB, not the 131,072 asked for.
    assert max(sizes) <= 128, sizes


def test_parquet_point_order_and_partial_column_unification(tmp_path):
    # Multi-row-group file with sorting metadata but no min/max stats cannot prove
    # cross-group order. Writing sorting metadata needs pyarrow >= 15.
    if DECLARES:
        t = pa.table({"lat": [10.0, 0.0, 20.0, 15.0], "lon": [1.0] * 4})
        no_stats = tmp_path / "no_stats.parquet"
        with pq.ParquetWriter(
            no_stats,
            t.schema,
            write_statistics=False,
            sorting_columns=[pq.SortingColumn(0, descending=True)],
        ) as w:
            w.write_table(t.slice(0, 2))
            w.write_table(t.slice(2, 2))
        assert parquet_point_order(no_stats) == "unknown"

    # `_parquet_reader` unifies missing/duplicate requested columns across files.
    p1, p2 = tmp_path / "p1.parquet", tmp_path / "p2.parquet"
    pq.write_table(pa.table({"lon": [1.0], "lat": [2.0]}), p1)
    pq.write_table(pa.table({"lon": [3.0], "lat": [4.0], "v": [5.0]}), p2)
    out = dggs_stream.points_to_cells([str(p1), str(p2)], 5, value="v")
    assert out.num_rows == 1
    assert out.schema.metadata[b"skipped_points"] == b"1"
    assert out.column("mean").to_pylist() == [5.0]
