"""Tests for `swath_to_cells` and `SwathCellsReader`."""

from __future__ import annotations

import random
from datetime import datetime, timezone

import h3
import pyarrow as pa
import pytest

import dggs_stream


def _polar_granule(
    granule_id: int = 0, day: int = 14, rows: int = 40, cols: int = 4
) -> dict:
    base_ms = int(datetime(2025, 6, day, 12, 0, tzinfo=timezone.utc).timestamp() * 1000)
    lons, lats, vals, qa, times = [], [], [], [], []
    for r in range(rows):
        t = r / max(1, rows - 1)
        lat_c = 60.0 + 27.0 * (2.0 * t) if t <= 0.5 else 87.0 - 27.0 * (2.0 * (t - 0.5))
        lon_c = -10.0 if t <= 0.5 else 170.0
        times.append(base_ms + r * 1_000)
        r_lo, r_la, r_v, r_q = [], [], [], []
        for c in range(cols):
            r_lo.append(lon_c + (c - 1.5) * 0.4)
            r_la.append(lat_c)
            r_v.append(20.0 + lat_c * 0.1 + granule_id * 5.0)
            r_q.append(0.2 if (r + c) % 5 == 0 else 0.9)
        lons.append(r_lo)
        lats.append(r_la)
        vals.append(r_v)
        qa.append(r_q)
    return {
        "granule_id": granule_id,
        "lon": lons,
        "lat": lats,
        "value": vals,
        "qa": qa,
        "time": times,
    }


def test_swath_polar_scanline_eviction_and_qa_filter() -> None:
    g = _polar_granule(rows=60, cols=4)
    with dggs_stream.swath_to_cells(
        g,
        3,
        footprint="center",
        qa_min=0.5,
        block_scanlines=4,
        stream=True,
    ) as reader:
        batches = list(reader)
        stats = reader.stats

    assert stats["evicting"] is True
    assert stats["eviction_key"] == "scanline"
    assert stats["pixels_qa_filtered"] > 0
    tbl = pa.Table.from_batches(batches, schema=reader.schema)
    assert tbl.num_rows > 10
    assert stats["peak_cells"] < tbl.num_rows


def test_swath_antimeridian_quad_mass_conservation_and_grids() -> None:
    quad = {
        "lon": [[179.95]],
        "lat": [[10.0]],
        "value": [[12.0]],
        "lon_bounds": [[[179.8, -179.8, -179.8, 179.8]]],
        "lat_bounds": [[[9.8, 9.8, 10.2, 10.2]]],
    }
    for grid, res in (("h3", 5), ("a5", 7), ("s2", 7), ("healpix", 7)):
        tbl = dggs_stream.swath_to_cells(
            quad,
            res,
            grid=grid,
            footprint="polygon",
            footprint_weight="fraction",
        )
        assert tbl.schema.names[0] == f"{grid}_index"
        assert sum(tbl.column("count").to_pylist()) == pytest.approx(1.0, abs=1e-6)
        assert sum(tbl.column("sum").to_pylist()) == pytest.approx(12.0, abs=1e-6)


def test_swath_overlap_rules_composites_and_arrow_stream() -> None:
    bowtie = {
        "lon": [[-122.4, -122.4], [-122.4, -122.4], [-122.4, -122.4], [-122.4, -122.4]],
        "lat": [[37.75, 37.75], [37.75, 37.75], [37.75, 37.75], [37.75, 37.75]],
        "value": [[10.0, 10.0], [10.0, 10.0], [50.0, 50.0], [50.0, 50.0]],
        "view_zenith": [[40.0, 40.0], [40.0, 40.0], [5.0, 5.0], [5.0, 5.0]],
    }
    assert (
        dggs_stream.swath_to_cells(
            bowtie, 6, footprint="center", overlap_rule="average", detector_rows=2
        )
        .column("mean")
        .to_pylist()[0]
        == 30.0
    )
    assert (
        dggs_stream.swath_to_cells(
            bowtie, 6, footprint="center", overlap_rule="first", detector_rows=2
        )
        .column("mean")
        .to_pylist()[0]
        == 10.0
    )
    assert (
        dggs_stream.swath_to_cells(
            bowtie, 6, footprint="center", overlap_rule="cutline", detector_rows=2
        )
        .column("mean")
        .to_pylist()[0]
        == 50.0
    )

    g0 = _polar_granule(granule_id=0, day=14, rows=12, cols=2)
    g1 = _polar_granule(granule_id=1, day=15, rows=12, cols=2)
    comp = dggs_stream.swath_to_cells(
        [g0, g1], 3, footprint="center", composite="daily"
    )
    assert pa.types.is_timestamp(comp.schema.field("time_bin_start").type)
    assert len(set(comp.column("time_bin_start").to_pylist())) == 2

    with dggs_stream.swath_to_cells(g0, 3, footprint="center", stream=True) as r:
        if hasattr(pa.RecordBatchReader, "from_stream"):  # pyarrow >= 15
            pa_r = pa.RecordBatchReader.from_stream(r)
        else:  # pyarrow 14
            pa_r = pa.RecordBatchReader._import_from_c_capsule(r.__arrow_c_stream__())
        streamed = pa_r.read_all()
        assert streamed.num_rows > 0


def test_swath_categorical_quantiles_and_errors() -> None:
    cat = {
        "lon": [[10.0, 10.01], [10.0, 10.01]],
        "lat": [[50.0, 50.0], [50.01, 50.01]],
        "value": [[1.0, 2.0], [2.0, 2.0]],
    }
    tbl = dggs_stream.swath_to_cells(cat, 5, kind="categorical", footprint="center")
    assert tbl.column("majority_class").to_pylist()[0] == 2

    q_tbl = dggs_stream.swath_to_cells(
        cat, 5, footprint="center", quantiles=["p50", "p90"]
    )
    assert "p50" in q_tbl.schema.names and "p90" in q_tbl.schema.names

    with pytest.raises(RuntimeError, match="composite scans require"):
        dggs_stream.swath_to_cells(cat, 5, composite="daily")


@pytest.mark.parametrize("mode", ["polygon", "auto"])
def test_synthesized_footprints_are_independent_of_block_size(mode):
    g = {
        "lon": [[0, 0.04]] * 3,
        "lat": [[y, y] for y in (0, 0.04, 0.08)],
        "value": [[v, v] for v in (1, 2, 3)],
    }

    def results(size):
        t = dggs_stream.swath_to_cells(
            g,
            9,
            footprint=mode,
            block_scanlines=size,
            columns=["h3_index", "count", "mean"],
        )
        assert len(set(t["h3_index"].to_pylist())) == t.num_rows
        return t.sort_by("h3_index")

    reference = results(64)
    assert reference.num_rows > 100
    assert results(1).equals(reference)
    assert results(2).equals(reference)


def test_parquet_file_identity_and_nullable_columns(tmp_path):
    import pyarrow.parquet as pq

    for i, value in enumerate((1, 3)):
        table = pa.table(
            {
                "scanline": pa.array([0], pa.int32()),
                "pixel": [0],
                "lon": [0.0],
                "lat": [0.0],
                "value": pa.array([value], pa.float32()),
                "time": pa.array([None if i else 1700000000000], pa.int64()),
                "qa_flags": pa.array([None if i else 0], pa.uint64()),
            }
        )
        pq.write_table(table, tmp_path / f"{i}.parquet")
    result = dggs_stream.swath_to_cells(tmp_path, 5)
    assert result["mean"].to_pylist() == [2]
    assert result["count"].to_pylist() == [2]


def test_missing_times_and_flags_never_become_zero():
    t = pa.table(
        {
            "scanline": [0, 1],
            "pixel": [0, 0],
            "lon": [0.0, 0.0],
            "lat": [0.0, 0.0],
            "value": [1.0, 100.0],
            "time": [1700000000000, None],
            "qa_flags": [0, None],
        }
    )
    daily = dggs_stream.swath_to_cells(t, 5, composite="daily", block_scanlines=1)
    assert daily["mean"].to_pylist() == [1.0]
    assert daily["time_bin_start"][0].as_py().year == 2023
    with dggs_stream.swath_to_cells(t, 5, qa_mask_zero=1, stream=True) as reader:
        assert reader.read_all()["mean"].to_pylist() == [1.0]
        assert reader.pixels_qa_filtered == 1
    with pytest.raises(RuntimeError, match="duplicate swath pixel"):
        dggs_stream.swath_to_cells(pa.concat_tables([t, t]), 5)
    with pytest.raises((ValueError, RuntimeError), match="value"):
        dggs_stream.swath_to_cells(t.drop(["value"]), 5)
    with pytest.raises(RuntimeError, match="Invalid overlap_rule 'avrage'"):
        dggs_stream.swath_to_cells(t, 5, overlap_rule="avrage")


def test_auto_honors_later_granule_corners():
    a = {"lon": [[10.0]], "lat": [[10.0]], "value": [[1.0]]}
    b = {
        "lon": [[0.0]],
        "lat": [[0.0]],
        "value": [[2.0]],
        "lon_bounds": [[[-0.2, 0.2, 0.2, -0.2]]],
        "lat_bounds": [[[-0.2, -0.2, 0.2, 0.2]]],
    }
    with pytest.raises(RuntimeError, match="footprint_weight='fraction'"):
        dggs_stream.swath_to_cells([a, b], 6)
    t = dggs_stream.swath_to_cells([a, b], 6, footprint_weight="fraction")
    assert t["mean"].to_pylist().count(2.0) > 1
    assert t.num_rows == 1 + dggs_stream.swath_to_cells(b, 6).num_rows


def test_mapping_bbox_datetime64_and_masked_pixels() -> None:
    np = pytest.importorskip("numpy")
    g = {
        "lon": [[10.0, 10.01], [10.0, 10.01]],
        "lat": [[50.0, 50.0], [50.01, 50.01]],
        "value": [[1.0, 3.0], [1.0, 3.0]],
    }
    full = dggs_stream.swath_to_cells(g, 5, footprint="center")
    for bbox in ((9.0, 49.0, 11.0, 51.0), "9,49,11,51"):
        boxed = dggs_stream.swath_to_cells(g, 5, footprint="center", bbox=bbox)
        assert boxed.num_rows == full.num_rows

    # datetime64[ns] scanline times land in the right UTC day.
    day = np.datetime64("2025-06-14T12:00:00", "ns")
    g_ns = dict(g, time=np.array([day, day + np.timedelta64(1, "s")]))
    daily = dggs_stream.swath_to_cells(g_ns, 5, footprint="center", composite="daily")
    starts = {v.date().isoformat() for v in daily["time_bin_start"].to_pylist()}
    assert starts == {"2025-06-14"}

    # Masked measurements are dropped instead of aborting the scan.
    masked = np.ma.masked_array(
        np.array([[1.0, 3.0], [1.0, 3.0]]), mask=[[False, True], [False, True]]
    )
    out = dggs_stream.swath_to_cells(dict(g, value=masked), 5, footprint="center")
    assert sum(out["count"].to_pylist()) == 2


@pytest.mark.parametrize("rule", ["first", "cutline"])
@pytest.mark.parametrize("offset", [0.0, 0.005, 0.02])
def test_polygon_overlap_keeps_uncovered_fraction(rule, offset):
    def pixel(x, value, zenith):
        return {
            "lon": [[x + 0.005]],
            "lat": [[37.755]],
            "lon_bounds": [[[x, x + 0.01, x + 0.01, x]]],
            "lat_bounds": [[[37.75, 37.75, 37.76, 37.76]]],
            "value": [[value]],
            "view_zenith": [[zenith]],
        }

    result = dggs_stream.swath_to_cells(
        [pixel(-122.4, 10, 40), pixel(-122.4 + offset, 50, 5)],
        2,
        footprint="polygon",
        footprint_weight="fraction",
        overlap_rule=rule,
    )
    retained = min(offset / 0.01, 1.0)
    winner, other = (10, 50) if rule == "first" else (50, 10)
    assert sum(result["count"].to_pylist()) == pytest.approx(1 + retained)
    assert sum(result["sum"].to_pylist()) == pytest.approx(winner + other * retained)


def test_implicit_and_explicit_granule_ids_are_distinct(tmp_path):
    import pyarrow.parquet as pq

    g = {"lon": [[1.0]], "lat": [[2.0]], "value": [[3.0]]}
    explicit = dict(g, granule_id=0)
    table = pa.table(
        {"scanline": [0], "pixel": [0], "lon": [1.0], "lat": [2.0], "value": [3.0]}
    )
    pq.write_table(table, tmp_path / "a.parquet")
    pq.write_table(
        table.append_column("granule_id", pa.array([0])), tmp_path / "b.parquet"
    )
    for source in ([g, explicit], tmp_path):
        result = dggs_stream.swath_to_cells(source, 3, footprint="center")
        assert result["count"].to_pylist() == [2]
    with pytest.raises(RuntimeError, match="duplicate swath pixel"):
        dggs_stream.swath_to_cells([explicit, explicit], 3)


def test_area_weighting_rejects_unit_fallback_in_polygon_block():
    pixels = {
        "lon": [[1.0, 1.0]],
        "lat": [[2.0, 2.0]],
        "value": [[10.0, 20.0]],
        "lon_bounds": [[[0.99, 1.01, 1.01, 0.99], [1.0] * 4]],
        "lat_bounds": [[[1.99, 1.99, 2.01, 2.01], [2.0] * 4]],
    }
    with pytest.raises(RuntimeError, match="footprint_weight='fraction'"):
        dggs_stream.swath_to_cells(pixels, 3, footprint="polygon")
    units = dggs_stream.swath_to_cells(pixels, 3, footprint="center")
    assert units["count"].to_pylist() == [2.0]


def test_area_overlap_across_antimeridian():
    def quad(x):
        return {
            "lon": [[x]],
            "lat": [[10.0]],
            "value": [[1.0]],
            "lon_bounds": [[[x - 0.2, x + 0.2, x + 0.2, x - 0.2]]],
            "lat_bounds": [[[9.8, 9.8, 10.2, 10.2]]],
        }

    for grid in ("h3", "s2", "a5", "healpix"):
        one = dggs_stream.swath_to_cells(quad(179.9), 5, grid=grid)
        both = dggs_stream.swath_to_cells(
            [quad(179.9), quad(-179.9)], 5, grid=grid, overlap_rule="first"
        )
        assert sum(both["count"].to_pylist()) == pytest.approx(
            1.5 * sum(one["count"].to_pylist())
        )


_DAY_MS = 86_400_000


@pytest.fixture(scope="module")
def week_swath():
    """A week-long descending swath over the end of a February, and each pixel's cell."""
    rng = random.Random(3)
    start = int(datetime(2024, 2, 27, tzinfo=timezone.utc).timestamp() * 1000)
    columns = {n: [] for n in ("scanline", "pixel", "lon", "lat", "value", "time")}
    for scanline in range(1500):
        for pixel in range(40):
            columns["scanline"].append(scanline)
            columns["pixel"].append(pixel)
            columns["lon"].append(10 + pixel * 0.1 + scanline * 0.002)
            columns["lat"].append(60 - scanline * 0.05 + pixel * 0.002)
            columns["value"].append(rng.gauss(50, 10))
            columns["time"].append(start + scanline * 400_000)
    cells = [
        h3.str_to_int(h3.latlng_to_cell(lat, lon, 6))
        for lat, lon in zip(columns["lat"], columns["lon"])
    ]
    return pa.table(columns), cells


def _month_start(ms: int) -> int:
    day = datetime.fromtimestamp(ms / 1000, timezone.utc)
    return int(datetime(day.year, day.month, 1, tzinfo=timezone.utc).timestamp() * 1000)


def _swath_table(source, res, **options):
    with dggs_stream.swath_to_cells(
        source, res, footprint="center", stream=True, **options
    ) as reader:
        table = pa.Table.from_batches(list(reader), schema=reader.schema)
        return table, reader.stats


@pytest.mark.parametrize("budget", [{}, {"aggregation_budget_mb": 1}])
@pytest.mark.parametrize(
    ("composite", "bin_start"),
    [
        ("hourly", lambda ms: ms - ms % (_DAY_MS // 24)),
        ("6h", lambda ms: ms - ms % (_DAY_MS // 4)),
        ("3d", lambda ms: ms - ms % (3 * _DAY_MS)),
        ("monthly", _month_start),
    ],
)
def test_composites_match_a_direct_calculation(
    week_swath, composite, bin_start, budget
) -> None:
    source, cells = week_swath
    expected: dict[tuple[int, int], list[float]] = {}
    for ms, cell, value in zip(
        source["time"].to_pylist(), cells, source["value"].to_pylist()
    ):
        expected.setdefault((bin_start(ms), cell), []).append(value)
    table, stats = _swath_table(source, 6, composite=composite, **budget)
    assert (stats["spill_runs"] > 0) == bool(budget)
    starts = table["time_bin_start"].cast(pa.timestamp("ms", "UTC")).cast(pa.int64())
    keys = list(zip(starts.to_pylist(), table["h3_index"].to_pylist()))
    assert len(keys) == len(set(keys))
    got = dict(zip(keys, zip(table["count"].to_pylist(), table["mean"].to_pylist())))
    assert got == {
        key: (len(values), pytest.approx(sum(values) / len(values)))
        for key, values in expected.items()
    }


@pytest.mark.parametrize("rule", ["average", "first", "cutline"])
def test_overlap_rules_give_the_same_cells_when_spilling(week_swath, rule) -> None:
    source, _ = week_swath
    # A second granule over the same ground, so that the rules have something to choose.
    second = source.set_column(
        source.schema.get_field_index("value"),
        "value",
        pa.array([value + 100 for value in source["value"].to_pylist()]),
    )
    both = pa.concat_tables(
        table.append_column("granule_id", pa.array([i] * table.num_rows))
        for i, table in enumerate((source, second))
    )
    options = {"overlap_rule": rule, "quantiles": ["p50"]}
    whole, stats = _swath_table(both, [4, 5], **options)
    assert stats["spill_runs"] == 0
    spilled, stats = _swath_table(both, [4, 5], aggregation_budget_mb=1, **options)
    assert stats["spill_runs"] > 0
    whole, spilled = (t.sort_by("h3_index").to_pydict() for t in (whole, spilled))
    assert whole["h3_index"] == spilled["h3_index"]
    assert whole["count"] == spilled["count"]
    assert whole["mean"] == pytest.approx(spilled["mean"])
    assert whole["p50"] == pytest.approx(spilled["p50"])
    if rule == "first":
        first_only = _swath_table(source, [4, 5])[0].sort_by("h3_index")
        assert whole["mean"] == pytest.approx(first_only["mean"].to_pylist())
