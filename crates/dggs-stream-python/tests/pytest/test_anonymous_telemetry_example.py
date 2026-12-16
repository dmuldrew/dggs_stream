"""
Tests for the privacy-preserving mobility/signal worked example
(`examples/streaming/anonymous_telemetry.py`).
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

pa = pytest.importorskip("pyarrow")

EXAMPLES = Path(__file__).resolve().parents[4] / "examples" / "streaming"
sys.path.insert(0, str(EXAMPLES))

import anonymous_telemetry as at  # noqa: E402


@pytest.fixture(scope="module")
def pings():
    return at.synthetic_telemetry()


def test_naive_min_count_leaks_while_rollup_is_k_anonymous(pings) -> None:
    naive = at.naive_min_count(pings)
    raw_counts = at.verify_raw_devices(pings, naive)
    assert any(cnt < at.DEFAULT_K for cnt in raw_counts.values())
    assert 1 in raw_counts.values(), "lone 200-ping beacon should leak past min_count"

    collapsed, c_stats = at.anonymous_map(pings, mode="collapse", return_stats=True)
    devs_c = at.verify_k_anonymity(pings, collapsed, k=at.DEFAULT_K, grid=at.DEFAULT_GRID)
    assert collapsed.num_rows > 0
    assert min(devs_c.values()) >= at.DEFAULT_K
    # Contrasting resolution tiers: downtown at res 14, rolled-up tiers below 14.
    res_set = set(collapsed["resolution"].to_pylist())
    assert 14 in res_set
    assert any(r < 14 for r in res_set)
    # Isolated hikers + lone 200-ping device are suppressed in operator stats, not metadata.
    assert c_stats["suppressed_cells"] >= 2
    assert c_stats["suppressed_points"] >= 215.0
    assert b"suppressed_cells" not in collapsed.schema.metadata
    assert b"suppressed_points" not in collapsed.schema.metadata

    preserved = at.anonymous_map(pings, mode="preserve_dense")
    devs_p = at.verify_k_anonymity(pings, preserved, k=at.DEFAULT_K, grid=at.DEFAULT_GRID)
    assert min(devs_p.values()) >= at.DEFAULT_K
    fine_c = sum(1 for r in collapsed["resolution"].to_pylist() if r == at.FINE_RESOLUTION)
    fine_p = sum(1 for r in preserved["resolution"].to_pylist() if r == at.FINE_RESOLUTION)
    assert fine_p >= fine_c


def test_worked_example_also_passes_on_h3(pings) -> None:
    h3_out = at.anonymous_map(pings, grid="h3", resolution=9, min_resolution=6, mode="collapse")
    devs = at.verify_k_anonymity(
        pings, h3_out, k=at.DEFAULT_K, grid="h3", fine_resolution=9
    )
    assert h3_out.num_rows > 0
    assert min(devs.values()) >= at.DEFAULT_K


@pytest.mark.parametrize("n_batches", [3, 7, 20])
def test_streamed_partial_batches_match_one_shot_rollup(pings, n_batches: int) -> None:
    expected, exp_stats = at.anonymous_map(pings, mode="collapse", return_stats=True)

    acc = at.WindowedAnonymousRollup(mode="collapse")
    total = pings.num_rows
    step = (total + n_batches - 1) // n_batches
    for start in range(0, total, step):
        acc.update(pings.slice(start, step))
    actual, act_stats = acc.finalize(return_stats=True)

    assert actual.num_rows == expected.num_rows
    assert dict(actual.schema.metadata) == dict(expected.schema.metadata)
    assert act_stats == exp_stats
    for a, b in zip(actual.to_pylist(), expected.to_pylist()):
        assert a["resolution"] == b["resolution"]
        assert a["s2_index"] == b["s2_index"]
        assert a["count"] == pytest.approx(b["count"], rel=1e-12)
        assert a["mean"] == pytest.approx(b["mean"], rel=1e-12)
        assert a["sum"] == pytest.approx(b["sum"], rel=1e-12)
        assert a["min"] == pytest.approx(b["min"], rel=1e-12)
        assert a["max"] == pytest.approx(b["max"], rel=1e-12)


def test_audit_excludes_invalid_contributors() -> None:
    data = pa.table({
        "lon": [0.0] * 5,
        "lat": [0.0] * 5,
        "device_id": ["a", None, "b", "c", "d"],
        "rsrp_dbm": [-80.0, -81.0, None, float("nan"), float("inf")],
    })
    result = at.anonymous_map(data, k=1)
    assert result.num_rows == 1
    with pytest.raises(AssertionError, match="privacy violation"):
        at.verify_k_anonymity(data, result, k=2)
