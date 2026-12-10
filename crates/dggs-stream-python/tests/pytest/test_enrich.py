"""
Tests of `enrich_points` / `CellLookup`: plain points must equal a join on the cell id,
and spread points the fraction-weighted combination computed independently from
`point_shares`.
"""

from __future__ import annotations

import json
import random
from collections import defaultdict

import pytest

pa = pytest.importorskip("pyarrow")
pytest.importorskip("polars")

from conftest import ORIGIN, PIXEL, RES  # noqa: E402

# The fixture rasters cover 64×48 (gradient) and 48×48 (classes) pixels from ORIGIN.
SPAN_LON, SPAN_LAT = 48 * PIXEL, 48 * PIXEL


def cells_table(dggs_stream, path, kind="continuous"):
    return dggs_stream.raster_to_cells(str(path), RES, kind=kind).to_arrow()


def random_points(n, seed=1, accuracy=None, outside=0):
    rng = random.Random(seed)
    lon = [ORIGIN[0] + rng.uniform(0, SPAN_LON) for _ in range(n)]
    lat = [ORIGIN[1] - rng.uniform(0, SPAN_LAT) for _ in range(n)]
    lon += [ORIGIN[0] - 1.0] * outside  # a degree west: in no cell of the lookup
    lat += [ORIGIN[1]] * outside
    cols = {"id": list(range(len(lon))), "lon": lon, "lat": lat}
    if accuracy is not None:
        cols["acc"] = [rng.choice(accuracy) for _ in range(len(lon))]
    return pa.table(cols)


def by_cell(cells):
    index = cells.column("h3_index").to_pylist()
    return {cell: row for row, cell in enumerate(index)}


def test_plain_points_equal_a_join_on_the_cell(dggs_stream, gradient_tif, classes_tif):
    for path, kind in ((gradient_tif, "continuous"), (classes_tif, "categorical")):
        cells = cells_table(dggs_stream, path, kind)
        points = random_points(300, outside=5)
        points = pa.concat_tables(
            [points, pa.table({"id": [999], "lon": [ORIGIN[0]], "lat": [95.0]})]
        )
        out = dggs_stream.enrich_points(points, cells)
        lookup = by_cell(cells)
        columns = dggs_stream.CellLookup(cells).columns
        assert "histogram" in columns or kind == "continuous"
        assert out.column_names == points.column_names + columns
        for name in columns:
            want = []
            for x, y in zip(points.column("lon").to_pylist(), points.column("lat").to_pylist()):
                cell = dggs_stream.lonlat_to_cell(x, y, RES)
                row = lookup.get(cell)
                want.append(None if row is None else cells.column(name)[row].as_py())
            assert out.column(name).to_pylist() == want, name
        assert out.column(columns[0]).null_count >= 6  # outside points and lat 95


def expected_spread(dggs_stream, points, cells, name, combine):
    shares = dggs_stream.point_shares(points, RES, accuracy="acc")
    lookup = by_cell(cells)
    per_point = defaultdict(list)
    for p, cell, f in zip(
        shares.column("point").to_pylist(),
        shares.column("h3_index").to_pylist(),
        shares.column("fraction").to_pylist(),
    ):
        row = lookup.get(cell)
        if row is not None and cells.column(name)[row].as_py() is not None:
            per_point[p].append((cells.column(name)[row].as_py(), f, row))
    return [
        None if not per_point.get(i) else combine(per_point[i]) for i in range(points.num_rows)
    ]


def weighted_mean(items):
    if len({row for _, _, row in items}) == 1:
        return items[0][0]
    return sum(v * f for v, f, _ in items) / sum(f for _, f, _ in items)


def test_spread_points_take_fraction_weighted_means(dggs_stream, gradient_tif):
    cells = cells_table(dggs_stream, gradient_tif)
    points = random_points(200, seed=3, accuracy=[None, 20.0, 60.0, 400.0], outside=3)
    out = dggs_stream.enrich_points(
        points, cells, accuracy="acc", columns=["mean", "max"], coverage="coverage"
    )
    for name in ("mean", "max"):
        want = expected_spread(dggs_stream, points, cells, name, weighted_mean)
        got = out.column(name).to_pylist()
        assert [g is None for g in got] == [w is None for w in want]
        assert [g for g in got if g is not None] == pytest.approx(
            [w for w in want if w is not None], rel=1e-12
        )
    cover = expected_spread(dggs_stream, points, cells, "mean", lambda xs: sum(f for _, f, _ in xs))
    got = out.column("coverage").to_pylist()
    for g, w in zip(got, cover):
        assert g == pytest.approx(0.0 if w is None else w, abs=1e-12)
    # 400 m spreads reach past the edge cells of the raster: those points are partly covered.
    assert any(0 < c < 1 for c in got)


def test_spread_points_combine_class_histograms(dggs_stream, classes_tif):
    cells = cells_table(dggs_stream, classes_tif, "categorical")
    points = random_points(150, seed=5, accuracy=[None, 30.0, 80.0])
    out = dggs_stream.enrich_points(
        points, cells, accuracy="acc", columns=["histogram", "majority_class", "majority_fraction", "unique_classes"]
    )

    def mix(items):
        if len({row for _, _, row in items}) == 1:
            return ("verbatim", items[0][0])
        acc = defaultdict(float)
        w = sum(f for _, f, _ in items)
        for h, f, _ in items:
            for k, v in json.loads(h).items():
                acc[k] += f * v / w
        return ("mixed", dict(acc))

    hist = expected_spread(dggs_stream, points, cells, "histogram", mix)
    got_hist = out.column("histogram").to_pylist()
    got_cls = out.column("majority_class").to_pylist()
    got_share = out.column("majority_fraction").to_pylist()
    mixed = 0
    for i, want in enumerate(hist):
        how, value = want
        if how == "verbatim":
            assert got_hist[i] == value
            continue
        mixed += 1
        got = json.loads(got_hist[i])
        assert got.keys() == value.keys()
        assert list(got.values()) == pytest.approx([value[k] for k in got], abs=5e-5)
        best = max(value.values())
        assert got_share[i] == pytest.approx(best, rel=1e-12)
        assert value[str(got_cls[i])] == best
    assert mixed > 20

    # An integer column without a histogram: the value with the largest total fraction.
    def majority(items):
        if len({row for _, _, row in items}) == 1:
            return items[0][0]
        total = defaultdict(float)
        for v, f, _ in items:
            total[v] += f
        return min(total, key=lambda v: (-total[v], v))

    want = expected_spread(dggs_stream, points, cells, "unique_classes", majority)
    assert out.column("unique_classes").to_pylist() == want


def test_a_lookup_enriches_batches_and_streams(dggs_stream, gradient_tif):
    cells = cells_table(dggs_stream, gradient_tif)
    points = random_points(500, seed=8, accuracy=[None, 40.0])
    lookup = dggs_stream.CellLookup(cells, columns=["mean"])
    whole = lookup.enrich(points, accuracy="acc", prefix="dem_")
    parts = pa.concat_tables(
        [lookup.enrich(points.slice(i, 70), accuracy="acc", prefix="dem_") for i in range(0, 500, 70)]
    )
    streamed = lookup.enrich(points.to_reader(max_chunksize=33), accuracy="acc", prefix="dem_")
    assert parts.column("dem_mean").to_pylist() == whole.column("dem_mean").to_pylist()
    assert streamed.equals(whole)
    import polars as pl

    assert lookup.enrich(pl.from_arrow(points), accuracy="acc", prefix="dem_").equals(whole)
    empty = lookup.enrich(points.schema.empty_table(), accuracy="acc", prefix="dem_")
    assert empty.num_rows == 0 and empty.schema == whole.schema


def test_cells_from_other_engines(dggs_stream, gradient_tif):
    cells = cells_table(dggs_stream, gradient_tif)
    points = random_points(100, seed=9)
    want = dggs_stream.enrich_points(points, cells, columns=["mean"])
    # Spark writes cell ids as signed 64-bit integers; Polars frames work as they are.
    signed = cells.set_column(
        cells.schema.get_field_index("h3_index"),
        "h3_index",
        cells.column("h3_index").cast(pa.int64()),
    )
    assert dggs_stream.enrich_points(points, signed, columns=["mean"]).equals(want)
    import polars as pl

    assert dggs_stream.enrich_points(points, pl.from_arrow(cells), columns=["mean"]).equals(want)
    # A multi-resolution scan: choose the resolution.
    multi = dggs_stream.raster_to_cells(str(gradient_tif), [RES - 1, RES]).to_arrow()
    with pytest.raises(ValueError, match="resolution="):
        dggs_stream.CellLookup(multi)
    got = dggs_stream.enrich_points(points, multi, resolution=RES, columns=["mean"])
    assert got.column("mean").to_pylist() == want.column("mean").to_pylist()


def test_errors(dggs_stream, gradient_tif):
    cells = cells_table(dggs_stream, gradient_tif)
    points = random_points(10)
    with pytest.raises(ValueError, match="clash"):
        dggs_stream.enrich_points(points.append_column("mean", pa.array([0.0] * 10)), cells)
    with pytest.raises(ValueError, match="no column"):
        dggs_stream.enrich_points(points, cells, columns=["nope"])
    with pytest.raises(ValueError, match="not a cell statistic"):
        dggs_stream.enrich_points(points, cells, columns=["wkb"])
    with pytest.raises(ValueError, match="cannot be combined"):
        dggs_stream.CellLookup(cells.append_column("blob", cells.column("wkb")), columns=["blob"])
    with pytest.raises(ValueError, match="once"):
        dggs_stream.CellLookup(pa.concat_tables([cells, cells.slice(0, 1)]))
    with pytest.raises(ValueError, match="grid index"):
        dggs_stream.CellLookup(cells.drop(["h3_index"]))
    with pytest.raises(ValueError, match="no column"):
        dggs_stream.enrich_points(points, cells, lon="x")
    with pytest.raises(ValueError, match="resolution="):
        dggs_stream.CellLookup(cells.drop(["resolution"]))
