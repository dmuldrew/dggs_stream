"""`points_to_cells`: point events aggregated onto cells. Expected cells come from the
scalar `lonlat_to_cell`, and expected statistics from plain Python sums."""

from __future__ import annotations

import math
import random
from collections import defaultdict

import pytest

pa = pytest.importorskip("pyarrow")

import dggs_stream  # noqa: E402
from dggs_stream import lonlat_to_cell, points_to_cells  # noqa: E402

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
