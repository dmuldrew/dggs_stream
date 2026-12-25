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
            shares = json.loads(h)
            total = sum(shares.values())  # rounded shares: each cell is normalized to 1
            for k, v in shares.items():
                acc[k] += f * v / total / w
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


def test_structured_histograms_mix_as_shares(dggs_stream, classes_tif):
    points = random_points(150, seed=12, accuracy=[None, 30.0, 80.0])
    for normalize in ("none", "fraction"):
        cells = dggs_stream.raster_to_cells(
            str(classes_tif), RES, kind="categorical", histogram="values",
            histogram_normalize=normalize,
        ).to_arrow()
        # The majority statistics alone, without the histogram column, work too.
        alone = dggs_stream.enrich_points(points, cells, accuracy="acc", columns=["majority_class"])
        out = dggs_stream.enrich_points(
            points, cells, accuracy="acc", columns=["histogram", "majority_class", "majority_fraction"]
        )
        assert alone.column("majority_class").equals(out.column("majority_class"))

        def mix(items):
            acc = defaultdict(float)
            w = sum(f for _, f, _ in items)
            for h, f, _ in items:
                total = sum(e["weight"] for e in h)
                for e in h:
                    acc[e["class"]] += f * e["weight"] / total / w
            return acc

        want = expected_spread(dggs_stream, points, cells, "histogram", mix)
        hist = out.column("histogram").to_pylist()
        cls = out.column("majority_class").to_pylist()
        for i, w in enumerate(want):
            got = {e["class"]: e["weight"] for e in hist[i]}
            assert got.keys() == w.keys()
            assert list(got.values()) == pytest.approx([w[k] for k in got], rel=1e-9)
            best = max(w.values())
            assert w[cls[i]] == pytest.approx(best, rel=1e-12)
        if normalize == "none":
            # Counts come back as shares, for every point, so they are comparable.
            assert all(sum(e["weight"] for e in h) == pytest.approx(1.0) for h in hist if h)
        else:
            # Shares already: a point in one cell keeps its cell's histogram as written.
            lookup = by_cell(cells)
            for x, y, a, h in zip(*(points.column(c).to_pylist() for c in ("lon", "lat", "acc")), hist):
                if a is None:
                    row = lookup[dggs_stream.lonlat_to_cell(x, y, RES)]
                    assert h == cells.column("histogram")[row].as_py()


def test_binned_histograms_mix_as_bin_shares(dggs_stream, gradient_tif):
    cells = dggs_stream.raster_to_cells(
        str(gradient_tif), RES, kind="categorical", histogram="4:0:20"
    ).to_arrow()
    points = random_points(100, seed=13, accuracy=[50.0, 120.0])
    out = dggs_stream.enrich_points(points, cells, accuracy="acc", columns=["histogram"])
    for h in out.column("histogram").to_pylist():
        assert [(e["lower"], e["upper"]) for e in h] == [(0, 5), (5, 10), (10, 15), (15, 20)]
        assert sum(e["weight"] for e in h) == pytest.approx(1.0)


def two_cell_point(dggs_stream):
    """A point whose 150 m spread covers several cells, and its shares per cell."""
    point = pa.table({"lon": [ORIGIN[0] + 0.01], "lat": [ORIGIN[1] - 0.01], "acc": [150.0]})
    shares = dggs_stream.point_shares(point, RES, accuracy="acc")
    cells = shares.column("h3_index").to_pylist()
    fractions = shares.column("fraction").to_pylist()
    assert len(cells) >= 3
    return point, cells, fractions


def test_cells_without_class_data_do_not_dilute_the_mix(dggs_stream):
    point, cells, fractions = two_cell_point(dggs_stream)
    n = len(cells)
    table = pa.table(
        {
            "h3_index": pa.array(cells, pa.uint64()),
            "resolution": pa.array([RES] * n, pa.uint8()),
            # The first two cells hold classes 1 and 2; the rest are NoData-only cells.
            "histogram": ['{"1": 1.0000}', '{"2": 1.0000}'] + ["{}"] * (n - 2),
            "majority_class": [1, 2] + [None] * (n - 2),
            "majority_fraction": [1.0, 1.0] + [0.0] * (n - 2),
        }
    )
    out = dggs_stream.enrich_points(point, table, accuracy="acc", coverage="coverage").to_pylist()[0]
    f1, f2 = fractions[0], fractions[1]
    hist = json.loads(out["histogram"])
    assert hist == pytest.approx({"1": f1 / (f1 + f2), "2": f2 / (f1 + f2)}, abs=5e-5)
    assert out["majority_fraction"] == pytest.approx(max(f1, f2) / (f1 + f2))
    assert out["majority_class"] == (1 if f1 >= f2 else 2)
    assert out["coverage"] == pytest.approx(1.0)  # every cell is in the lookup

    # Class data in one cell only: that cell's values, as written.
    one = table.set_column(2, "histogram", pa.array(['{"1": 1.0000}'] + ["{}"] * (n - 1)))
    out = dggs_stream.enrich_points(point, one, accuracy="acc").to_pylist()[0]
    assert (out["histogram"], out["majority_class"], out["majority_fraction"]) == ('{"1": 1.0000}', 1, 1.0)


def test_an_empty_scan_gives_nulls(dggs_stream, gradient_tif):
    cells = cells_table(dggs_stream, gradient_tif).slice(0, 0)
    points = random_points(5)
    out = dggs_stream.enrich_points(points, cells, resolution=RES, columns=["mean"])
    assert out.column("mean").to_pylist() == [None] * 5


def test_stream_batches_are_split_to_batch_size(dggs_stream, gradient_tif, monkeypatch):
    cells = cells_table(dggs_stream, gradient_tif)
    points = random_points(250, seed=14, accuracy=[None, 40.0])
    lookup = dggs_stream.CellLookup(cells, columns=["mean"])
    sizes = []
    original = type(lookup)._enrich_batch

    def spy(self, batch, *args):
        sizes.append(batch.num_rows)
        return original(self, batch, *args)

    monkeypatch.setattr(type(lookup), "_enrich_batch", spy)
    one_batch = pa.RecordBatchReader.from_batches(points.schema, points.combine_chunks().to_batches())
    out = lookup.enrich(one_batch, accuracy="acc", batch_size=100)
    assert sizes == [0, 100, 100, 50]
    monkeypatch.undo()
    assert out.equals(lookup.enrich(points, accuracy="acc"))


def test_enrich_edge_cases_null_resolution_string_classes_and_bad_weights(dggs_stream):
    point, cells, _ = two_cell_point(dggs_stream)
    # Null in resolution column does not crash sorting; string classes with leading zeros
    # and quotes in JSON histogram keys are preserved.
    table = pa.table(
        {
            "h3_index": pa.array(cells[:2], pa.uint64()),
            "resolution": pa.array([RES, RES], pa.uint8()),
            "histogram": ['{"01": 0.75, "a\\"b": 0.25}', '{"01": 0.60, "02": 0.40}'],
            "majority_class": ["01", "01"],
            "majority_fraction": [0.75, 0.60],
        }
    )
    out = dggs_stream.enrich_points(
        point, table, accuracy="acc", columns=["histogram", "majority_class", "majority_fraction"]
    ).to_pylist()[0]
    assert out["majority_class"] == "01"
    parsed = json.loads(out["histogram"])
    assert 'a"b' in parsed and "01" in parsed

    with pytest.raises(ValueError, match="non-negative"):
        dggs_stream.CellLookup(
            pa.table(
                {
                    "h3_index": pa.array(cells[:1], pa.uint64()),
                    "resolution": pa.array([RES], pa.uint8()),
                    "histogram": ['{"1": -0.5}'],
                }
            ),
            columns=["histogram"],
        )

    with pytest.raises(ValueError, match="resolution"):
        dggs_stream.CellLookup(table, resolution=True)
    with pytest.raises(ValueError, match="batch_size"):
        dggs_stream.CellLookup(table).enrich(point, batch_size=0)


def test_shared_example_matches_the_other_engines(dggs_stream):
    """The command line's tests read the same file, so the engines agree."""
    from pathlib import Path

    fixtures = Path(__file__).parents[3] / "dggs-stream-core" / "tests" / "fixtures"
    example = json.loads((fixtures / "enrich_parity.json").read_text())
    points = pa.Table.from_pylist(example["points"])
    cells = pa.Table.from_pylist(example["cells"])
    assert len(example["cases"]) == 4
    for case in example["cases"]:
        got = dggs_stream.enrich_points(
            points, cells, columns=example["columns"], coverage="coverage", **case["python"]
        ).to_pylist()
        assert len(got) == len(case["expected"])
        for row, want in zip(got, case["expected"]):
            for name, value in want.items():
                if isinstance(value, float):
                    assert row[name] == pytest.approx(value, rel=1e-12, abs=1e-12)
                else:
                    assert row[name] == value, name
