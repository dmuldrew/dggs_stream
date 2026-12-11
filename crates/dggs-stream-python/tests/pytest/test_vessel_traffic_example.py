"""
Tests of the port-call and lane-traffic worked example (examples/streaming/vessel_traffic.py):
stays become port calls and anchorage waits, tracks reach cells no fix lands in and are
not drawn across a gap, and the per-batch `VesselStreams` adds up to one batch run.
"""

from __future__ import annotations

import math
import sys
from pathlib import Path

import pytest

pa = pytest.importorskip("pyarrow")
pytest.importorskip("numpy")
import pyarrow.compute as pc  # noqa: E402

import dggs_stream  # noqa: E402

EXAMPLES = Path(__file__).resolve().parents[4] / "examples" / "streaming"
sys.path.insert(0, str(EXAMPLES))

import vessel_traffic as vt  # noqa: E402


@pytest.fixture(scope="module")
def fixes():
    return vt.synthetic_ais()


@pytest.fixture(scope="module")
def ports():
    return vt.port_cells(vt.HARBOURS)


@pytest.fixture(scope="module")
def calls(fixes, ports):
    return vt.port_calls(fixes, ports)


def metres(a, b):
    return vt._metres(a, b)


def test_port_cells_lie_inside_their_harbour(ports):
    assert set(ports["port"].to_pylist()) == set(vt.HARBOURS)
    boxes = {"North Harbour": (3.000, 51.990, 3.030, 52.010),
             "South Harbour": (3.380, 51.590, 3.410, 51.610)}
    for cell, port in zip(ports["h3_index"].to_pylist(), ports["port"].to_pylist()):
        west, south, east, north = boxes[port]
        assert dggs_stream.cell_resolution(cell) == vt.PORT_RESOLUTION
        assert west <= dggs_stream.cell_to_lng(cell) <= east
        assert south <= dggs_stream.cell_to_lat(cell) <= north


def test_every_berth_and_anchorage_stay_is_a_call(calls):
    rows = calls.to_pylist()
    assert len(rows) >= 30
    for c in rows:
        assert c["hours"] >= vt.MIN_STAY_S / 3_600
        where = (c["lon"], c["lat"])
        if c["port"] is None:
            assert metres(where, vt.ANCHORAGE) < 100
        else:
            assert metres(where, vt.BERTHS[c["port"]]) < 100
    # Each vessel alternates between the harbours, waiting at anchor only before South.
    for mmsi in set(calls["mmsi"].to_pylist()):
        seq = [c["port"] for c in rows if c["mmsi"] == mmsi]
        berths = [p for p in seq if p is not None]
        assert all(a != b for a, b in zip(berths, berths[1:])), seq
        for i, p in enumerate(seq):
            if p is None and i + 1 < len(seq):
                assert seq[i + 1] == "South Harbour", seq


def joined_spans_s(times_ms, max_gap_s):
    """Seconds between consecutive fixes `track_cells` joins: those at most `max_gap` apart."""
    gaps = [(b - a) / 1_000 for a, b in zip(times_ms, times_ms[1:])]
    return sum(g for g in gaps if g <= max_gap_s), [g for g in gaps if g > max_gap_s]


def test_tracks_are_not_drawn_across_a_silent_gap(fixes):
    dark = 244_000_100 + 5
    mine = fixes.filter(pc.equal(fixes["mmsi"], dark))
    times = mine["time"].cast(pa.int64()).to_pylist()
    joined, skipped = joined_spans_s(times, vt.MAX_GAP_S)
    assert skipped and max(skipped) > vt.MAX_GAP_S  # the synthetic feed has its gap
    visits = dggs_stream.track_cells(mine, vt.LANE_RESOLUTION, track="mmsi",
                                     max_gap=vt.MAX_GAP_S)
    assert sum(visits["duration"].to_pylist()) == pytest.approx(joined, rel=1e-9)
    # No visit spans the gap.
    gap_at = max(range(len(times) - 1), key=lambda i: times[i + 1] - times[i])
    start, end = times[gap_at], times[gap_at + 1]
    for enter, exit_ in zip(visits["enter"].cast(pa.int64()).to_pylist(),
                            visits["exit"].cast(pa.int64()).to_pylist()):
        assert exit_ <= start + 1 or enter >= end - 1


def test_lane_traffic_reaches_cells_no_fix_lands_in(fixes):
    traffic = vt.lane_traffic(fixes)
    pings = vt.ping_counts(fixes)
    crossed = set(traffic["h3_index"].to_pylist())
    seen = set(pings["h3_index"].to_pylist())
    assert seen <= crossed  # every fix is on its track
    assert len(crossed - seen) >= 10
    for cell in crossed - seen:  # cells between fixes: passed through, not lain in
        row = traffic.filter(pc.equal(traffic["h3_index"], cell)).to_pylist()[0]
        assert row["transits"] >= 1
    # Time in cells adds up to the joined time of every track.
    total = 0.0
    for mmsi in set(fixes["mmsi"].to_pylist()):
        times = fixes.filter(pc.equal(fixes["mmsi"], mmsi))["time"].cast(pa.int64())
        total += joined_spans_s(sorted(times.to_pylist()), vt.MAX_GAP_S)[0]
    assert sum(traffic["vessel_hours"].to_pylist()) == pytest.approx(total / 3_600, rel=1e-9)


@pytest.mark.parametrize("minutes", [7, 30, 180])
def test_streamed_batches_equal_one_batch_run(fixes, ports, calls, minutes):
    streams = vt.VesselStreams(ports)
    visits, streamed = [], []
    for batch in vt.batches_of(fixes, minutes):
        v, c = streams.update(batch)
        visits.append(v)
        streamed.append(c)
        # Nothing is held longer than a run that a later fix could extend.
        if streams.run.num_rows:
            held = streams.run.group_by("mmsi").aggregate([("time", "max")])
            for t in held["time_max"].cast(pa.int64()).to_pylist():
                assert t > streams.watermark - streams.max_gap_ms
    streamed.append(streams.flush())
    assert streams.dropped == 0
    got = pa.concat_tables(streamed).sort_by([("mmsi", "ascending"), ("arrive", "ascending")])
    assert got.equals(calls)

    want = vt.lane_traffic(fixes)
    got = vt.traffic_by_cell(pa.concat_tables(visits))
    assert got.num_rows == want.num_rows
    want_by_cell = {r["h3_index"]: r for r in want.to_pylist()}
    for row in got.to_pylist():
        other = want_by_cell[row["h3_index"]]
        assert row["transits"] == other["transits"]
        assert row["vessels"] == other["vessels"]
        assert math.isclose(row["vessel_hours"], other["vessel_hours"], rel_tol=1e-9,
                            abs_tol=1e-9)


def test_late_and_repeated_fixes_are_dropped(fixes, ports):
    batches = list(vt.batches_of(fixes, 60))
    streams = vt.VesselStreams(ports)
    for batch in batches[:4]:
        streams.update(batch)
    again = batches[3]
    visits, calls = streams.update(again)
    assert streams.dropped == again.num_rows
    assert visits.num_rows == 0 and calls.num_rows == 0


def test_a_poll_ending_in_an_invalid_position_keeps_the_last_valid_fix(fixes, ports):
    vessel = fixes.filter(pc.equal(fixes["mmsi"], 244_000_100)).slice(0, 40)
    want = vt.traffic_by_cell(dggs_stream.track_cells(
        vessel, vt.LANE_RESOLUTION, track="mmsi", max_gap=vt.MAX_GAP_S))
    head, tail = vessel.slice(0, 20), vessel.slice(20)
    t = head["time"].cast(pa.int64())[-1].as_py() + 1_000
    bad = pa.table({"mmsi": [244_000_100] * 3,
                    "time": pa.array([t, t + 1, t + 2], vt.FIX_SCHEMA.field("time").type),
                    "lon": [None, float("nan"), 3.0], "lat": [52.0, 52.0, 91.0]},
                   schema=vt.FIX_SCHEMA)
    streams = vt.VesselStreams(ports)
    first, _ = streams.update(pa.concat_tables([head, bad]))
    second, _ = streams.update(tail)
    assert streams.dropped == 3
    got = vt.traffic_by_cell(pa.concat_tables([first, second]))
    assert got["h3_index"].to_pylist() == want["h3_index"].to_pylist()
    assert got["transits"].to_pylist() == want["transits"].to_pylist()


def test_a_repeated_fix_counts_once_within_or_across_polls(fixes, ports):
    vessel = fixes.filter(pc.equal(fixes["mmsi"], 244_000_100)).slice(0, 40)
    repeat = vessel.slice(10, 1)
    within = vt.VesselStreams(ports)
    a = [within.update(pa.concat_tables([vessel.slice(0, 11), repeat]))[1],
         within.update(vessel.slice(11))[1], within.flush()]
    across = vt.VesselStreams(ports)
    b = [across.update(vessel.slice(0, 11))[1], across.update(repeat)[1],
         across.update(vessel.slice(11))[1], across.flush()]
    assert within.dropped == across.dropped == 1
    got, want = pa.concat_tables(a), pa.concat_tables(b)
    assert got.num_rows >= 1 and got.equals(want)
    assert got.equals(vt.port_calls(vessel, ports))


def test_harbours_too_small_for_a_cell_leave_every_stay_unnamed(fixes):
    ports = vt.port_cells({"Jetty": vt.box_wkb(3.0150, 52.0000, 3.0151, 52.0001)})
    assert ports.num_rows == 0
    calls = vt.port_calls(fixes, ports)
    assert calls.num_rows > 0 and calls["port"].null_count == calls.num_rows


def test_the_script_runs(capsys):
    vt.main()
    out = capsys.readouterr().out
    assert "cells have transits but no fix" in out
    assert "equal to the batch run" in out
