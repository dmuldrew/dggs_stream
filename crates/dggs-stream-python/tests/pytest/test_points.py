"""`points_to_cells`: point events aggregated onto cells. Expected cells come from the
scalar `lonlat_to_cell`, and expected statistics from plain Python sums."""

from __future__ import annotations

import math
import random
from collections import defaultdict

import pytest

pa = pytest.importorskip("pyarrow")

import dggs_stream  # noqa: E402
from dggs_stream import (  # noqa: E402
    cell_to_parent,
    lonlat_to_cell,
    point_shares,
    points_to_cells,
)

GRIDS = {"h3": [5, 8], "a5": [9, 13], "s2": [10, 14], "healpix": [9, 13]}


def random_points(n: int, seed: int = 7) -> "pa.Table":
    rng = random.Random(seed)
    # Clustered around a few sites so cells hold several points each.
    sites = [(-122.42, 37.77), (2.35, 48.86), (139.69, 35.69), (179.99, -16.5)]
    lons, lats, values, weights = [], [], [], []
    for i in range(n):
        lon, lat = sites[i % len(sites)]
        lons.append(lon + rng.uniform(-0.02, 0.02))
        lats.append(lat + rng.uniform(-0.02, 0.02))
        values.append(rng.uniform(0, 100))
        weights.append(rng.choice([0.5, 1.0, 2.0]))
    return pa.table({"x": lons, "y": lats, "v": values, "w": weights})


def expected_cells(table, grid, res, value=None, weight=None):
    """(cell -> [count, sum, min, max]) by indexing every point with `lonlat_to_cell`."""
    cells = defaultdict(lambda: [0.0, 0.0, math.inf, -math.inf])
    cols = table.to_pydict()
    for i, (lon, lat) in enumerate(zip(cols["x"], cols["y"])):
        cell = lonlat_to_cell(lon, lat, res, grid=grid)
        v = cols[value][i] if value else 1.0
        w = cols[weight][i] if weight else 1.0
        acc = cells[cell]
        acc[0] += w
        acc[1] += v * w
        acc[2] = min(acc[2], v)
        acc[3] = max(acc[3], v)
    return cells


@pytest.mark.parametrize("grid", sorted(GRIDS))
def test_counts_match_scalar_indexing_on_every_grid(grid):
    table = random_points(400)
    out = points_to_cells(table, GRIDS[grid], lon="x", lat="y", grid=grid)
    index = f"{grid}_index"
    assert out.column("resolution").to_pylist() == sorted(out.column("resolution").to_pylist())
    for res in GRIDS[grid]:
        rows = out.filter(pa.compute.equal(out.column("resolution"), res)).to_pydict()
        expected = expected_cells(table, grid, res)
        assert rows[index] == sorted(expected), (grid, res)
        assert rows["count"] == [expected[c][0] for c in rows[index]]
        assert rows[f"{grid}_hex"] == [format(c, "x") for c in rows[index]]
    assert out.schema.metadata[b"skipped_points"] == b"0"


def test_weighted_value_statistics():
    table = random_points(300)
    out = points_to_cells(
        table, 8, lon="x", lat="y", value="v", weight="w", quantiles="p50"
    ).to_pydict()
    expected = expected_cells(table, "h3", 8, value="v", weight="w")
    assert out["h3_index"] == sorted(expected)
    for i, cell in enumerate(out["h3_index"]):
        count, total, lo, hi = expected[cell]
        assert out["count"][i] == pytest.approx(count, rel=1e-12)
        assert out["sum"][i] == pytest.approx(total, rel=1e-12)
        assert out["mean"][i] == pytest.approx(total / count, rel=1e-12)
        assert (out["min"][i], out["max"][i]) == (lo, hi)
        assert lo <= out["p50"][i] <= hi


def test_output_schema_matches_raster_scans():
    out = points_to_cells(random_points(20), 6, lon="x", lat="y")
    assert out.column_names == [
        "h3_index", "h3_hex", "mean", "stddev", "count", "min", "max", "sum", "resolution", "wkb",
    ]
    projected = points_to_cells(random_points(20), 6, lon="x", lat="y", columns=["h3_index", "count"])
    assert projected.column_names == ["h3_index", "count"]


def test_categorical_and_min_count():
    table = pa.table(
        {
            "lon": [10.0, 10.0001, 10.0002, 10.0003, -70.0],
            "lat": [50.0, 50.0001, 50.0002, 50.0003, -30.0],
            "class": [1, 2, 2, 2, 4],
        }
    )
    out = points_to_cells(table, 6, value="class", kind="categorical", min_count=2).to_pydict()
    assert out["h3_index"] == [lonlat_to_cell(10.0, 50.0, 6)]
    assert (out["majority_class"], out["total_count"]) == ([2], [4.0])
    assert out["majority_fraction"] == [0.75]


def test_invalid_points_are_skipped_and_counted():
    table = pa.table(
        {
            "lon": [1.0, float("nan"), 1.0, 1.0, None],
            "lat": [1.0, 1.0, 91.0, 1.0, 1.0],
            "weight": [1.0, 1.0, 1.0, -1.0, 1.0],
        }
    )
    out = points_to_cells(table, 4, weight="weight")
    assert out.column("count").to_pylist() == [1.0]
    assert out.schema.metadata[b"skipped_points"] == b"4"


def test_streamed_input_matches_a_table():
    table = random_points(500)
    whole = points_to_cells(table, [6, 9], lon="x", lat="y", value="v")
    reader = pa.RecordBatchReader.from_batches(table.schema, table.to_batches(max_chunksize=37))
    streamed = points_to_cells(reader, [6, 9], lon="x", lat="y", value="v")
    small_batches = points_to_cells(table, [6, 9], lon="x", lat="y", value="v", batch_size=11)
    for other in (streamed, small_batches):
        assert other.column("h3_index").equals(whole.column("h3_index"))
        assert other.column("count").equals(whole.column("count"))
        assert other.column("sum").to_pylist() == pytest.approx(whole.column("sum").to_pylist())


def test_polars_input_and_integer_coordinates():
    pl = pytest.importorskip("polars")
    df = pl.DataFrame({"lon": [3, 3], "lat": [45, 45]})
    out = points_to_cells(df, 5)
    assert out.column("count").to_pylist() == [2.0]


def test_empty_input_and_errors():
    assert points_to_cells([], 5).num_rows == 0
    with pytest.raises(ValueError, match="no column"):
        points_to_cells(pa.table({"lon": [1.0]}), 5)
    with pytest.raises(ValueError, match="categorical"):
        points_to_cells(pa.table({"lon": [1.0], "lat": [1.0]}), 5, kind="categorical")
    with pytest.raises(Exception, match="resolution"):
        points_to_cells(pa.table({"lon": [1.0], "lat": [1.0]}), 16)
    assert "points_to_cells" in dggs_stream.__all__


def test_accuracy_spreads_points_over_cells():
    # One point with a 400 m radius, one exact, at H3 resolution 10 (~0.015 km² cells).
    table = pa.table(
        {"lon": [-0.1276, -0.1276], "lat": [51.5072, 51.5072], "acc": [400.0, None]}
    )
    centre = lonlat_to_cell(-0.1276, 51.5072, 10)
    for model in ("disk", "gaussian"):
        out = points_to_cells(
            table, [10, 6], accuracy="acc", accuracy_model=model, accuracy_samples=128
        )
        for res in (10, 6):
            rows = out.filter(pa.compute.equal(out.column("resolution"), res))
            assert sum(rows.column("count").to_pylist()) == pytest.approx(2.0, rel=1e-12)
        fine = out.filter(pa.compute.equal(out.column("resolution"), 10)).to_pydict()
        assert len(fine["h3_index"]) > 20
        share = dict(zip(fine["h3_index"], fine["count"]))[centre] - 1.0
        assert 0.0 < share < 0.2, (model, share)
        # Every cell a sample reached got whole samples: multiples of 1/128.
        for count in fine["count"]:
            assert round(count * 128) == pytest.approx(count * 128, abs=1e-9)


def test_gaussian_spread_reaches_beyond_the_radius():
    table = pa.table({"lon": [10.0], "lat": [50.0], "acc": [300.0]})

    def farthest(model):
        out = points_to_cells(
            table, 11, accuracy="acc", accuracy_model=model, accuracy_samples=200
        )
        cells = out.column("h3_index").to_pylist()
        return max(
            math.dist((10.0, 50.0), (dggs_stream.cell_to_lng(c), dggs_stream.cell_to_lat(c)))
            for c in cells
        )

    # In degrees: 300 m is about 0.0027° of latitude.
    assert farthest("disk") < 0.006
    assert farthest("gaussian") > farthest("disk")


def test_accuracy_option_errors():
    table = pa.table({"lon": [1.0], "lat": [1.0], "a": [10.0]})
    with pytest.raises(ValueError, match="accuracy_model"):
        points_to_cells(table, 5, accuracy="a", accuracy_model="box")
    with pytest.raises(Exception, match="accuracy_samples"):
        points_to_cells(table, 5, accuracy="a", accuracy_samples=0)


def test_large_integer_class_codes_stay_exact():
    big = 2**60
    table = pa.table(
        {
            "lon": [10.0] * 4,
            "lat": [50.0] * 4,
            "class": pa.array([big, big + 1, big + 1, None], type=pa.int64()),
        }
    )
    out = points_to_cells(table, 4, value="class", kind="categorical")
    assert out.column("majority_class").to_pylist() == [big + 1]
    assert out.column("total_count").to_pylist() == [3.0]
    assert out.schema.metadata[b"skipped_points"] == b"1"


def test_resolutions_from_any_sequence():
    table = random_points(40)
    as_list = points_to_cells(table, [5, 6, 7], lon="x", lat="y")
    for resolutions in (range(5, 8), (5, 6, 7), "5,6,7"):
        out = points_to_cells(table, resolutions, lon="x", lat="y")
        assert out.equals(as_list)


class _CapsuleOnly:
    """An Arrow stream exposing nothing but `__arrow_c_stream__`."""

    def __init__(self, reader):
        self._reader = reader

    def __arrow_c_stream__(self, requested_schema=None):
        return self._reader.__arrow_c_stream__(requested_schema)


def test_capsule_only_streams_are_read():
    table = random_points(300)
    reader = pa.RecordBatchReader.from_batches(table.schema, table.to_batches(max_chunksize=50))
    out = points_to_cells(_CapsuleOnly(reader), 6, lon="x", lat="y")
    assert out.column("count").equals(points_to_cells(table, 6, lon="x", lat="y").column("count"))


def sorted_points(n: int) -> "pa.Table":
    lats = [60.0 - 80.0 * i / n for i in range(n)]
    lons = [5.0 + (i % 13) * 0.01 for i in range(n)]
    return pa.table({"lon": lons, "lat": lats, "v": lats, "acc": [300.0] * n})


def test_north_to_south_input_completes_cells_early():
    table = sorted_points(30_000)
    unordered = points_to_cells(table, [4, 8], value="v", batch_size=500)
    ordered = points_to_cells(table, [4, 8], value="v", batch_size=500, order="north_to_south")
    key = [("resolution", "ascending"), ("h3_index", "ascending")]
    assert ordered.sort_by(key).equals(unordered.sort_by(key))
    assert ordered.num_rows == unordered.num_rows
    peak = int(ordered.schema.metadata[b"peak_cells"])
    assert peak * 10 < int(unordered.schema.metadata[b"peak_cells"])


def test_north_to_south_spreads_need_max_accuracy_and_checks_order():
    table = sorted_points(2_000)
    with pytest.raises(Exception, match="max_accuracy"):
        points_to_cells(table, 7, accuracy="acc", order="north_to_south")
    out = points_to_cells(
        table, 7, accuracy="acc", accuracy_samples=8, order="north_to_south", max_accuracy=300
    )
    expected = points_to_cells(table, 7, accuracy="acc", accuracy_samples=8)
    key = [("h3_index", "ascending")]
    assert out.sort_by(key).column("h3_index").equals(expected.sort_by(key).column("h3_index"))
    assert out.column("count").to_pylist() != []
    skipped = points_to_cells(table, 7, accuracy="acc", max_accuracy=100)
    assert skipped.schema.metadata[b"skipped_points"] == b"2000"
    with pytest.raises(Exception, match="not sorted north to south"):
        points_to_cells(table.take(list(range(1999, -1, -1))), 7, order="north_to_south")
    with pytest.raises(ValueError, match="order"):
        points_to_cells(table, 7, order="south")


def test_stream_returns_completed_cells_while_reading():
    table = sorted_points(30_000)
    batches_read = []

    def batches():
        for batch in table.to_batches(max_chunksize=500):
            batches_read.append(batch.num_rows)
            yield batch

    source = pa.RecordBatchReader.from_batches(table.schema, batches())
    reader = points_to_cells(source, [4, 8], value="v", order="north_to_south", stream=True)
    assert isinstance(reader, dggs_stream.PointCellsReader)
    assert batches_read == []  # nothing is read before the first batch is asked for
    assert "h3_index" in reader.schema.names
    first = reader.read_next_batch()
    assert first.num_rows > 0 and first.schema == reader.schema
    # The first cells came out before the input ended.
    assert 0 < sum(batches_read) < table.num_rows
    rest = list(reader)
    assert sum(batches_read) == table.num_rows
    streamed = pa.Table.from_batches([first, *rest])
    eager = points_to_cells(table, [4, 8], value="v", batch_size=500)
    key = [("resolution", "ascending"), ("h3_index", "ascending")]
    assert streamed.sort_by(key).equals(eager.sort_by(key).replace_schema_metadata(None))
    assert reader.skipped_points == 0
    assert reader.peak_cells * 10 < int(eager.schema.metadata[b"peak_cells"])
    with pytest.raises(StopIteration):
        reader.read_next_batch()


def test_stream_reader_feeds_arrow_consumers_and_reports_errors():
    table = sorted_points(2_000)
    reader = points_to_cells(table, 6, columns=["h3_index", "count"], stream=True)
    assert reader.schema.names == ["h3_index", "count"]
    out = pa.table(reader)
    assert out.equals(points_to_cells(table, 6, columns=["h3_index", "count"]).replace_schema_metadata(None))
    pl = pytest.importorskip("polars")
    df = pl.from_arrow(points_to_cells(table, 6, stream=True).read_all())
    assert df.height == out.num_rows

    unsorted = table.take(list(range(1999, -1, -1)))
    bad = points_to_cells(unsorted, 7, order="north_to_south", stream=True, batch_size=100)
    with pytest.raises(Exception, match="not sorted north to south"):
        bad.read_all()
    with pytest.raises(StopIteration):
        bad.read_next_batch()  # a failed scan has ended
    with points_to_cells(table, 6, stream=True) as closed:
        pass
    assert list(closed) == []
    with pytest.raises(TypeError):
        dggs_stream.PointCellsReader()


def _sorted_by_cell(table):
    return table.sort_by([("resolution", "ascending"), ("h3_index", "ascending")])


def test_partial_runs_merge_to_a_single_run():
    table = random_points(3_000)
    opts = dict(lon="x", lat="y", value="v", weight="w", quantiles="p50")
    single = points_to_cells(table, [5, 8], min_count=3, **opts)
    # Three workers each see a third of the points, interleaved.
    parts = [table.take(list(range(k, table.num_rows, 3))) for k in range(3)]
    partials = [points_to_cells(p, [5, 8], partial=True, **opts) for p in parts]
    assert all("partial_state" in p.column_names for p in partials)
    merged = dggs_stream.merge_partials(partials, quantiles="p50", min_count=3)
    assert merged.column_names == single.column_names
    a, b = _sorted_by_cell(merged), _sorted_by_cell(single)
    for name in ("h3_index", "resolution", "count", "min", "max"):
        assert a.column(name).equals(b.column(name)), name
    for name in ("sum", "mean", "stddev"):
        assert a.column(name).to_pylist() == pytest.approx(b.column(name).to_pylist(), rel=1e-9)


def test_partial_categorical_and_spread_runs_merge():
    rng = random.Random(3)
    n = 1_500
    table = pa.table(
        {
            "lon": [2.35 + rng.uniform(-0.05, 0.05) for _ in range(n)],
            "lat": [48.86 + rng.uniform(-0.05, 0.05) for _ in range(n)],
            "cls": [rng.choice([1, 2, 2, 7]) for _ in range(n)],
            "acc": [rng.choice([None, 50.0, 300.0]) for _ in range(n)],
        }
    )
    opts = dict(value="cls", kind="categorical", accuracy="acc", accuracy_samples=16)
    single = points_to_cells(table, 7, **opts)
    halves = [table.slice(0, n // 2), table.slice(n // 2)]
    partials = [points_to_cells(h, 7, partial=True, **opts) for h in halves]
    merged = dggs_stream.merge_partials(partials)
    a, b = _sorted_by_cell(merged), _sorted_by_cell(single)
    for name in ("h3_index", "majority_class"):
        assert a.column(name).equals(b.column(name)), name
    assert a.column("total_count").to_pylist() == pytest.approx(
        b.column("total_count").to_pylist(), rel=1e-12
    )


def test_partial_option_errors():
    table = random_points(50)
    with pytest.raises(Exception, match="min_count"):
        points_to_cells(table, 5, lon="x", lat="y", partial=True, min_count=2)
    with pytest.raises(Exception, match="resolution"):
        points_to_cells(table, 5, lon="x", lat="y", partial=True, columns=["h3_index", "count"])


def test_point_shares_sum_to_points_to_cells():
    table = sorted_points(400)
    shares = dggs_stream.point_shares(
        table, [6, 9], accuracy="acc", accuracy_samples=16, keep=["v"], batch_size=150
    )
    assert shares.column_names == ["v", "point", "resolution", "h3_index", "fraction"]
    # Every point appears, its fractions summing to 1 per resolution, and `keep` follows it.
    by_point = defaultdict(float)
    for p, r, f in zip(*(shares.column(c).to_pylist() for c in ("point", "resolution", "fraction"))):
        by_point[(p, r)] += f
    assert len(by_point) == 2 * table.num_rows
    assert all(abs(f - 1.0) < 1e-12 for f in by_point.values())
    lats = table.column("lat").to_pylist()
    assert shares.column("v").to_pylist() == [lats[p] for p in shares.column("point").to_pylist()]
    # Summed per cell, the fractions are points_to_cells' counts.
    summed = shares.group_by(["resolution", "h3_index"]).aggregate([("fraction", "sum")])
    cells = points_to_cells(table, [6, 9], accuracy="acc", accuracy_samples=16)
    got = dict(zip(zip(summed["resolution"].to_pylist(), summed["h3_index"].to_pylist()),
                   summed["fraction_sum"].to_pylist()))
    want = dict(zip(zip(cells["resolution"].to_pylist(), cells["h3_index"].to_pylist()),
                    cells["count"].to_pylist()))
    assert got.keys() == want.keys()
    assert all(got[k] == pytest.approx(want[k], rel=1e-12) for k in want)


def test_point_shares_plain_points_match_lonlat_to_cell_and_skip_invalid():
    table = pa.table({"lon": [10.0, None, 20.0, -70.0], "lat": [50.0, 1.0, 95.0, -30.0]})
    shares = dggs_stream.point_shares(table, 7, grid="s2").to_pydict()
    assert shares["point"] == [0, 3]
    assert shares["fraction"] == [1.0, 1.0]
    assert shares["s2_index"] == [
        lonlat_to_cell(10.0, 50.0, 7, grid="s2"),
        lonlat_to_cell(-70.0, -30.0, 7, grid="s2"),
    ]
    assert dggs_stream.point_shares([], 5).num_rows == 0
    with pytest.raises(ValueError, match="no column"):
        dggs_stream.point_shares(table, 5, keep=["device"])
    with pytest.raises(Exception, match="max_accuracy"):
        dggs_stream.point_shares(table, 5, max_accuracy=-1)


def test_partial_states_of_equal_weighted_values_merge():
    # Equal values with unequal weights round m2 a hair below zero; partials still merge.
    table = pa.table({"lon": [2.35, 2.35], "lat": [48.86, 48.86], "v": [0.1, 0.1], "w": [0.1, 0.3]})
    single = points_to_cells(table, 7, value="v", weight="w")
    partial = points_to_cells(table, 7, value="v", weight="w", partial=True)
    merged = dggs_stream.merge_partials([partial])
    assert merged.column("stddev").to_pylist() == pytest.approx(
        single.column("stddev").to_pylist(), abs=1e-12
    )
    assert merged.column("mean").to_pylist() == pytest.approx([0.1])


def test_point_shares_keep_names_must_not_clash():
    table = pa.table({"lon": [2.35], "lat": [48.86], "point": [7], "fraction": [0.5]})
    consumed = []

    def batches():
        consumed.append(True)
        yield from table.to_batches()

    for keep in (["point"], ["fraction"], ["lon", "lon"]):
        reader = pa.RecordBatchReader.from_batches(table.schema, batches())
        with pytest.raises(ValueError):
            dggs_stream.point_shares(reader, 7, keep=keep)
    assert not consumed
    with pytest.raises(ValueError):
        dggs_stream.point_shares(
            pa.table({"lon": [2.35], "lat": [48.86], "h3_index": [1]}),
            7,
            keep=["h3_index"],
        )


def test_point_shares_of_empty_input_match_the_native_schema():
    full = dggs_stream.point_shares(
        pa.table({"lon": [2.35], "lat": [48.86], "id": ["a"]}), [5, 7], keep=["id"]
    )
    empty = dggs_stream.point_shares(
        pa.table(
            {
                "lon": pa.array([], pa.float64()),
                "lat": pa.array([], pa.float64()),
                "id": pa.array([], pa.string()),
            }
        ),
        [5, 7],
        keep=["id"],
    )
    assert empty.num_rows == 0
    assert empty.schema == full.schema
    assert pa.concat_tables([empty, full]).num_rows == 2
    with pytest.raises((ValueError, RuntimeError)):
        dggs_stream.point_shares(
            pa.table({"lon": pa.array([], pa.float64()), "lat": pa.array([], pa.float64())}),
            16,
        )
    # Several batches: points number across them.
    table = pa.table({"lon": [2.35, 2.36, 2.37], "lat": [48.86, 48.87, 48.88]})
    many = dggs_stream.point_shares(table, 7, batch_size=1)
    assert many.column("point").to_pylist() == [0, 1, 2]


def test_a_small_budget_spills_and_merges_to_the_same_cells():
    rng = random.Random(3)
    n = 60_000
    table = pa.table(
        {
            "x": [rng.uniform(-10, 10) for _ in range(n)],
            "y": [rng.uniform(40, 55) for _ in range(n)],
            "v": [rng.uniform(0, 100) for _ in range(n)],
        }
    )
    args = dict(lon="x", lat="y", value="v", quantiles="p50", batch_size=4_000)
    memory = points_to_cells(table, [5, 9], aggregation_budget_mb=1024, **args)
    assert memory.schema.metadata[b"spill_runs"] == b"0"
    spilled = points_to_cells(table, [5, 9], aggregation_budget_mb=1, **args)
    assert int(spilled.schema.metadata[b"spill_runs"]) > 0
    key = [("resolution", "ascending"), ("h3_index", "ascending")]
    a, b = spilled.sort_by(key), memory.sort_by(key)
    for name in ("resolution", "h3_index", "count", "min", "max", "p50"):
        assert a.column(name).equals(b.column(name)), name
    for name in ("sum", "mean"):
        assert a.column(name).to_pylist() == pytest.approx(b.column(name).to_pylist(), rel=1e-12)
    reader = points_to_cells(table, [5, 9], aggregation_budget_mb=1, stream=True, **args)
    assert sum(batch.num_rows for batch in reader) == memory.num_rows
    assert reader.spill_runs > 0
    with pytest.raises(ValueError, match="aggregation_budget_mb"):
        points_to_cells(table, 5, lon="x", lat="y", aggregation_budget_mb=0)


def test_points_validation_rejects_bad_batch_size_and_non_finite_limits():
    table = pa.table({"lon": [2.35], "lat": [48.86]})
    for bad in (0, -1, True):
        with pytest.raises(ValueError, match="batch_size"):
            points_to_cells(table, 5, batch_size=bad)
        with pytest.raises(ValueError, match="batch_size"):
            dggs_stream.point_shares(table, 5, batch_size=bad)
    for bad in (float("nan"), float("inf"), True):
        with pytest.raises(ValueError, match="min_count"):
            points_to_cells(table, 5, min_count=bad)
        with pytest.raises(ValueError, match="max_accuracy"):
            points_to_cells(table, 5, max_accuracy=bad)
        with pytest.raises(ValueError, match="max_accuracy"):
            dggs_stream.point_shares(table, 5, max_accuracy=bad)


def test_exact_spreads_give_each_cell_its_share_of_the_disk():
    table = pa.table(
        {
            "lon": [2.3522, 179.9999, 45.0, -45.0],
            "lat": [48.8566, 0.01, 89.9995, -90.0],
            "acc": [250.0, 400.0, 300.0, 300.0],
        }
    )
    exact = point_shares(table, [6, 9], accuracy="acc", accuracy_model="exact")
    dense = point_shares(table, [6, 9], accuracy="acc", accuracy_samples=1024)

    def shares(out):
        keys = zip(*(out.column(c).to_pylist() for c in ("point", "resolution", "h3_index")))
        return dict(zip(keys, out.column("fraction").to_pylist()))

    exact, dense = shares(exact), shares(dense)
    for point in range(4):
        for res in (6, 9):
            total = sum(v for k, v in exact.items() if k[:2] == (point, res))
            assert total == pytest.approx(1.0, abs=1e-12)
    assert max(len([k for k in exact if k[0] == p and k[1] == 9]) for p in range(4)) > 3
    for key in exact.keys() | dense.keys():
        assert exact.get(key, 0.0) == pytest.approx(dense.get(key, 0.0), abs=0.01), key
    # The aggregation adds the same shares.
    cells = points_to_cells(table, 9, accuracy="acc", accuracy_model="exact")
    assert sum(cells.column("count").to_pylist()) == pytest.approx(4.0, abs=1e-12)


def test_compaction_merges_complete_sets_of_cells():
    """Against a roll-up of the plain scan's cells in Python."""
    rng = random.Random(8)
    n = 30_000
    lat = sorted((48.0 + rng.random() * 0.5 for _ in range(n)), reverse=True)
    table = pa.table(
        {
            "lon": [2.0 + rng.random() * 0.5 for _ in range(n)],
            "lat": lat,
            "v": [7.0 if y > 48.25 else float(rng.randint(0, 9)) for y in lat],
        }
    )
    plain = points_to_cells(table, [5, 7], value="v").to_pylist()

    def rolled_up(accept):
        sets = {}
        for row in plain:
            res = row["resolution"]
            sets.setdefault((res - 1, cell_to_parent(row["h3_index"], res - 1)), []).append(row)
        out = {}
        for key, rows in sets.items():
            if len(rows) == 7 and accept(rows):
                out[key] = (sum(r["count"] for r in rows), min(r["min"] for r in rows))
            else:
                out.update({(r["resolution"], r["h3_index"]): (r["count"], r["min"])
                            for r in rows})
        return out

    whole = rolled_up(lambda rows: True)
    same = rolled_up(lambda rows: all(r["min"] == r["max"] == 7.0 for r in rows))
    assert len(whole) < len(same) < len(plain)
    for options, want in [
        ({"compact": True}, whole),
        ({"compact": True, "order": "north_to_south"}, whole),
        ({"compact": "identical"}, same),
        ({"compact": "identical", "order": "north_to_south", "batch_size": 500}, same),
        ({"compact": "identical", "compaction_tolerance": 9}, whole),
    ]:
        got = points_to_cells(table, [5, 7], value="v", **options).to_pylist()
        assert len(got) == len(want)
        assert {(r["resolution"], r["h3_index"]): (r["count"], r["min"]) for r in got} == want

    for options in (
        {"compact": "some"},
        {"compact": True, "partial": True},
        {"compact": True, "compaction_tolerance": 1.0},
        {"compaction_tolerance": 1.0},
        {"compact": "identical", "compaction_tolerance": float("nan")},
    ):
        with pytest.raises((ValueError, RuntimeError)):
            points_to_cells(table, 5, value="v", **options)
    with pytest.raises((ValueError, RuntimeError), match="adjacent"):
        points_to_cells(table, [5, 6], value="v", compact=True)
