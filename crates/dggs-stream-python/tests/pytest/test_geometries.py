"""Tests for GeoParquet geometries (`geometries_to_cells`, `geometry_shares`, `sort_geometries`,
`parquet_geometry_order`), road lines (`weight_by='length'`), and dasymetric weights."""

from __future__ import annotations

import math
import struct
import warnings

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
pl = pytest.importorskip("polars")

import dggs_stream  # noqa: E402

EARTH_RADIUS_M = 6_371_008.8


def _rect_wkb(w: float, s: float, e: float, n: float) -> bytes:
    ring = [(w, s), (e, s), (e, n), (w, n), (w, s)]
    return struct.pack("<BIII", 1, 3, 1, len(ring)) + b"".join(
        struct.pack("<dd", x, y) for x, y in ring
    )


def _line_wkb(coords: list[tuple[float, float]]) -> bytes:
    return struct.pack("<BII", 1, 2, len(coords)) + b"".join(
        struct.pack("<dd", x, y) for x, y in coords
    )


def _haversine_m(coords: list[tuple[float, float]]) -> float:
    total = 0.0
    for (lon1, lat1), (lon2, lat2) in zip(coords, coords[1:]):
        lam1, phi1 = math.radians(lon1), math.radians(lat1)
        lam2, phi2 = math.radians(lon2), math.radians(lat2)
        dphi = 0.5 * (phi2 - phi1)
        dlam = 0.5 * (lam2 - lam1)
        a = math.sin(dphi) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlam) ** 2
        total += 2.0 * EARTH_RADIUS_M * math.asin(min(1.0, math.sqrt(a)))
    return total


@pytest.mark.parametrize("grid", ["h3", "a5", "s2", "healpix"])
def test_lines_and_polygons_conserve_length_area_and_fractions(grid: str) -> None:
    res = 8 if grid == "h3" else 11
    line = [(-0.15, 51.42), (0.05, 51.50), (0.20, 51.48)]
    poly = _rect_wkb(-0.10, 51.44, 0.08, 51.53)
    expected_m = _haversine_m(line)

    shares_line = dggs_stream.geometry_shares(
        pa.table({"id": [7], "geometry": [_line_wkb(line)]}),
        res,
        grid=grid,
        keep=["id"],
    )
    assert shares_line.num_rows >= 3
    assert set(shares_line["id"].to_pylist()) == {7}
    assert sum(shares_line["fraction"].to_pylist()) == pytest.approx(1.0, rel=1e-12)
    assert sum(shares_line["measure"].to_pylist()) == pytest.approx(expected_m, rel=1e-3)

    road_cells = dggs_stream.geometries_to_cells(
        pa.table({"speed": [50.0], "geometry": [_line_wkb(line)]}),
        res,
        grid=grid,
        value="speed",
        weight_by="length",
    )
    assert sum(road_cells["count"].to_pylist()) == pytest.approx(expected_m, rel=1e-3)

    poly_cells = dggs_stream.geometries_to_cells(
        pa.table({"pop": [1000.0], "geometry": [poly]}),
        res,
        grid=grid,
        value="pop",
        weight_by="fraction",
        quantiles="p50",
    )
    assert sum(poly_cells["sum"].to_pylist()) == pytest.approx(1000.0, rel=1e-9)
    assert "p50" in poly_cells.column_names


def test_sort_geometries_enables_streaming_eviction_and_unsorted_warns(tmp_path) -> None:
    rows = []
    # 10 latitude bands * 4 rectangles per band = 40 polygons, intentionally shuffled.
    for i in range(40):
        band = (i * 7) % 10
        col = i % 4
        south = 51.0 + band * 0.12
        north = south + 0.05
        west = -0.20 + col * 0.08
        east = west + 0.05
        rows.append((i, float(100 + i), _rect_wkb(west, south, east, north)))

    tbl = pa.table(
        {
            "fid": pa.array([r[0] for r in rows], pa.int64()),
            "pop": pa.array([r[1] for r in rows], pa.float64()),
            "geometry": pa.array([r[2] for r in rows], pa.binary()),
        }
    )
    unsorted_path = tmp_path / "unsorted.parquet"
    pq.write_table(tbl, str(unsorted_path), row_group_size=4)
    assert dggs_stream.parquet_geometry_order(unsorted_path) == "unknown"

    with pytest.warns(UserWarning, match="sort_geometries"):
        unordered_out = dggs_stream.geometries_to_cells(
            unsorted_path, 10, grid="s2", value="pop"
        )
    with pytest.raises(ValueError, match="sort_geometries"):
        dggs_stream.geometries_to_cells(
            unsorted_path, 10, grid="s2", value="pop", order="north_to_south"
        )

    sorted_path = tmp_path / "sorted.parquet"
    info = dggs_stream.sort_geometries(tbl, sorted_path, row_group_size=4)
    assert info["rows"] == 40
    assert info["row_groups"] == 10
    assert info["order"] == "north_to_south"
    assert dggs_stream.parquet_geometry_order(sorted_path) == "north_to_south"

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        ordered_out = dggs_stream.geometries_to_cells(
            sorted_path, 10, grid="s2", value="pop", order="north_to_south"
        )
    assert not caught
    ordered_rows = ordered_out.to_pylist()
    unordered_rows = unordered_out.to_pylist()
    assert len(ordered_rows) == len(unordered_rows)
    for got, exp in zip(ordered_rows, unordered_rows):
        assert got["s2_index"] == exp["s2_index"]
        assert got["resolution"] == exp["resolution"]
        assert got["s2_hex"] == exp["s2_hex"]
        for metric in ("count", "sum", "mean", "stddev", "min", "max"):
            assert got[metric] == pytest.approx(exp[metric], rel=1e-12)
    peak = int(ordered_out.schema.metadata[b"peak_cells"])
    assert peak < ordered_out.num_rows


def test_dasymetric_weights_and_fallbacks_with_polars_and_partials() -> None:
    poly_a = _rect_wkb(-0.05, 51.48, 0.05, 51.53)
    poly_b = _rect_wkb(0.20, 51.70, 0.25, 51.74)  # zero ancillary weights -> triggers fallback
    shares_a = dggs_stream.geometry_shares(
        pa.table({"geometry": [poly_a]}), 11, grid="s2"
    )
    cells_a = shares_a["s2_index"].to_pylist()
    assert len(cells_a) >= 4
    kept_cells = cells_a[:2]
    dropped_cells = cells_a[2:]

    weights_df = pl.DataFrame(
        {
            "s2_index": kept_cells + dropped_cells,
            "built_up": [1.0, 3.0] + [0.0] * len(dropped_cells),
        }
    )
    tracts = pl.DataFrame(
        {
            "pop": [400.0, 100.0],
            "geometry": [poly_a, poly_b],
        }
    )

    out_area = dggs_stream.geometries_to_cells(
        tracts,
        11,
        grid="s2",
        value="pop",
        dasymetric_weights=weights_df,
        dasymetric_column="built_up",
        dasymetric_fallback="area",
    )
    assert sum(out_area["sum"].to_pylist()) == pytest.approx(500.0, rel=1e-9)
    assert int(out_area.schema.metadata[b"dasymetric_fallbacks"]) == 1
    assert set(out_area["s2_index"].to_pylist()).isdisjoint(set(dropped_cells))

    out_drop = dggs_stream.geometries_to_cells(
        tracts,
        11,
        grid="s2",
        value="pop",
        dasymetric_weights=weights_df,
        dasymetric_column="built_up",
        dasymetric_fallback="drop",
    )
    assert sum(out_drop["sum"].to_pylist()) == pytest.approx(400.0, rel=1e-9)
    assert set(out_drop["s2_index"].to_pylist()) == set(kept_cells)
    assert int(out_drop.schema.metadata[b"dasymetric_dropped"]) == 1

    # Partial geometry batches merge cleanly via merge_partials.
    p1 = dggs_stream.geometries_to_cells(
        tracts.slice(0, 1),
        11,
        grid="s2",
        value="pop",
        dasymetric_weights=weights_df,
        dasymetric_column="built_up",
        partial=True,
    )
    p2 = dggs_stream.geometries_to_cells(
        tracts.slice(1, 1),
        11,
        grid="s2",
        value="pop",
        dasymetric_weights=weights_df,
        dasymetric_column="built_up",
        dasymetric_fallback="area",
        partial=True,
    )
    merged = dggs_stream.merge_partials([p1, p2], grid="s2")
    assert merged.to_pylist() == out_area.to_pylist()


@pytest.mark.parametrize("coords", [
    [(0, 60), (90, 60)],
    [(179, 0), (-179, 0)],
    [(-179, 0), (179, 0)],
])
def test_minor_arc_length_across_resolutions(coords):
    table = pa.table({"geometry": [_line_wkb(coords)]})
    for res in (5, 9):
        shares = dggs_stream.geometry_shares(table, res, grid="s2")
        assert sum(shares["measure"].to_pylist()) == pytest.approx(
            _haversine_m(coords), rel=1e-5
        )


def test_geometry_sort_spills_and_bounds_arcs(tmp_path):
    import json

    path = tmp_path / "lines.parquet"
    table = pa.table({
        "geometry": [_line_wkb([(0, lat), (90, lat)]) for lat in range(61)],
        "padding": [b"x" * 12000] * 61,
    })
    info = dggs_stream.sort_geometries(
        table.to_reader(), path, memory_mb=1, temp_dir=tmp_path, row_group_size=8
    )
    assert info["spilled_bytes"] > 0
    assert info["bbox"][3] == pytest.approx(67.7923457)
    result = pq.read_table(path)
    assert json.loads(result.schema.metadata[b"geo"])["columns"]["geometry"]["geometry_types"] == []
    assert result["geometry"].to_pylist() == table["geometry"].to_pylist()[::-1]


def test_incomplete_covering_and_split_batches(tmp_path):
    path = tmp_path / "polygons.parquet"
    table = pa.table({"geometry": [_rect_wkb(0, y, 0.1, y + 0.1) for y in (60, 60, 0, 0)]})
    dggs_stream.sort_geometries(table, path, row_group_size=2)
    expected = dggs_stream.geometries_to_cells(path, 8, grid="s2", order="none")

    def counts():
        actual = dggs_stream.geometries_to_cells(path, 8, grid="s2", batch_size=1)
        return sorted(zip(actual["s2_index"].to_pylist(), actual["count"].to_pylist()))

    rows = sorted(zip(expected["s2_index"].to_pylist(), expected["count"].to_pylist()))
    assert counts() == rows
    sorted_table = pq.read_table(path)
    boxes = sorted_table["bbox"].to_pylist()
    boxes[0]["ymax"] = None
    pq.write_table(sorted_table.set_column(1, "bbox", pa.array(boxes)), path, row_group_size=2)
    assert dggs_stream.parquet_geometry_order(path) == "unknown"
    with pytest.warns(UserWarning, match="sort_geometries"):
        assert counts() == rows


def test_ordered_file_handles_are_bounded(tmp_path, monkeypatch):
    paths = []
    for lat in range(20):
        path = tmp_path / f"{lat}.parquet"
        table = pa.table({"geometry": [_rect_wkb(0, lat, 0.01, lat + 0.01)]})
        dggs_stream.sort_geometries(table, path)
        paths.append(path)

    active = peak = 0
    original = pq.ParquetFile

    class TrackedFile(original):
        def __init__(self, *args, **kwargs):
            nonlocal active, peak
            super().__init__(*args, **kwargs)
            active += 1
            peak = max(peak, active)

        def close(self, *args, **kwargs):
            nonlocal active
            if not self.closed:
                active -= 1
            super().close(*args, **kwargs)

    monkeypatch.setattr(pq, "ParquetFile", TrackedFile)
    result = dggs_stream.geometries_to_cells(paths[::-1], 8, grid="s2")
    assert sum(result["count"].to_pylist()) == pytest.approx(20)
    assert 0 < peak <= 16
    assert active == 0


def test_custom_covering_leaf_names(tmp_path):
    import json

    src = tmp_path / "sorted.parquet"
    table = pa.table({"geometry": [_rect_wkb(0, y, 0.1, y + 0.1) for y in (60, 30, 0)]})
    dggs_stream.sort_geometries(table, src, row_group_size=1)
    assert dggs_stream.parquet_geometry_order(src) == "north_to_south"

    sorted_table = pq.read_table(src)
    boxes = [
        {"left": b["xmin"], "bottom": b["ymin"], "right": b["xmax"], "top": b["ymax"]}
        for b in sorted_table["bbox"].to_pylist()
    ]
    geo = json.loads(sorted_table.schema.metadata[b"geo"])
    geo["columns"]["geometry"]["covering"] = {
        "bbox": {
            "xmin": ["bounds", "left"],
            "ymin": ["bounds", "bottom"],
            "xmax": ["bounds", "right"],
            "ymax": ["bounds", "top"],
        }
    }
    custom = (
        pa.table({"geometry": sorted_table["geometry"], "bounds": pa.array(boxes)})
        .replace_schema_metadata(
            {**sorted_table.schema.metadata, b"geo": json.dumps(geo).encode()}
        )
    )
    path = tmp_path / "custom.parquet"
    pq.write_table(custom, path, row_group_size=1)
    assert dggs_stream.parquet_geometry_order(path) == "north_to_south"
    expected = dggs_stream.geometries_to_cells(src, 6, grid="s2", order="none")
    actual = dggs_stream.geometries_to_cells(path, 6, grid="s2")
    assert sorted(actual["s2_index"].to_pylist()) == sorted(
        expected["s2_index"].to_pylist()
    )


def test_geometry_shares_reports_oversized_polygons():
    table = pa.table({"geometry": [_rect_wkb(0, 0, 10, 10)]})
    coarse = dggs_stream.geometry_shares(table, 3)
    assert coarse.num_rows > 0
    with pytest.raises((RuntimeError, ValueError), match="polygon 0 at resolution 15"):
        dggs_stream.geometry_shares(table, [3, 15])


def test_resort_empty_geometry_removes_stale_file_bounds(tmp_path):
    import json

    path = tmp_path / "sorted.parquet"
    table = pa.table({"geometry": [_rect_wkb(0, 10, 1, 11)]})
    dggs_stream.sort_geometries(table, path)
    empty = pq.read_table(path).slice(0, 0)
    info = dggs_stream.sort_geometries(empty, path)
    assert info["bbox"] == []
    geo = json.loads(pq.read_schema(path).metadata[b"geo"])
    assert "bbox" not in geo["columns"]["geometry"]
    assert "bbox" in geo["columns"]["geometry"]["covering"]


def test_sort_preserves_unrelated_bbox_column(tmp_path):
    path = tmp_path / "data.parquet"
    table = pa.table({"geometry": [_rect_wkb(0, 10, 1, 11)], "bbox": ["user data"]})
    pq.write_table(table, path)
    with pytest.raises(ValueError, match="bbox_column"):
        dggs_stream.sort_geometries(path, path)
    assert pq.read_table(path).equals(table)
    dggs_stream.sort_geometries(path, path, bbox_column="bounds")
    assert pq.read_table(path)["bbox"].to_pylist() == ["user data"]
    assert dggs_stream.parquet_geometry_order(path) == "north_to_south"


def test_sort_protects_other_geometry_covering(tmp_path):
    path = tmp_path / "two.parquet"
    table = pa.table({
        "geometry": [_rect_wkb(0, 10, 1, 11)],
        "second": [_rect_wkb(0, 60, 1, 61)],
    })
    dggs_stream.sort_geometries(table, path)
    with pytest.raises(ValueError, match="bbox_column"):
        dggs_stream.sort_geometries(path, path, geometry="second")
    dggs_stream.sort_geometries(path, path, geometry="second", bbox_column="second_bounds")
    result = pq.read_table(path)
    assert result["bbox"][0].as_py()["ymax"] == 11
    assert result["second_bounds"][0].as_py()["ymax"] == 61


def test_sort_checks_covering_ownership_in_every_input(tmp_path):
    first, second = tmp_path / "first.parquet", tmp_path / "second.parquet"
    table = pa.table({
        "geometry": [_rect_wkb(0, 10, 1, 11)],
        "second": [_rect_wkb(0, 60, 1, 61)],
    })
    dggs_stream.sort_geometries(table, first)
    dggs_stream.sort_geometries(table, second, geometry="second")
    destination = tmp_path / "combined.parquet"
    with pytest.raises(ValueError, match="bbox_column"):
        dggs_stream.sort_geometries([first, second], destination)
    assert not destination.exists()


def test_sort_accepts_covering_owned_by_a_later_input(tmp_path):
    # The unified schema carries the first file's metadata; a covering that only a later
    # file owns is checked against that file, not rejected.
    first, second = tmp_path / "first.parquet", tmp_path / "second.parquet"
    pq.write_table(pa.table({"geometry": [_rect_wkb(0, 10, 1, 11)]}), first)
    dggs_stream.sort_geometries(pa.table({"geometry": [_rect_wkb(0, 60, 1, 61)]}), second)
    destination = tmp_path / "combined.parquet"
    info = dggs_stream.sort_geometries([first, second], destination)
    assert info["rows"] == 2
    result = pq.read_table(destination)
    assert [row["ymax"] for row in result["bbox"].to_pylist()] == [61, 11]
    assert dggs_stream.parquet_geometry_order(destination) == "north_to_south"
