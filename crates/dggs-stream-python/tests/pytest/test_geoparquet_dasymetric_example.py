"""Tests for examples/streaming/geoparquet_dasymetric.py."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

pytest.importorskip("pyarrow")

EXAMPLES = Path(__file__).resolve().parents[4] / "examples" / "streaming"
sys.path.insert(0, str(EXAMPLES))

import geoparquet_dasymetric as gd  # noqa: E402


def test_geoparquet_dasymetric_worked_example(tmp_path) -> None:
    stats = gd.run_demo(tmp_path)
    assert stats["sorted_order_detected"] == 1.0
    assert stats["peak_cells"] < stats["sorted_cells"]
    assert stats["uniform_total_pop"] == pytest.approx(stats["total_population"], rel=1e-9)
    assert stats["dasymetric_total_pop"] == pytest.approx(stats["total_population"], rel=1e-9)
    assert stats["uniform_park_pop"] > 1_000.0
    assert stats["dasymetric_park_pop"] == pytest.approx(0.0, abs=1e-9)
    assert stats["dasymetric_fallbacks"] == 1.0
    assert stats["dasymetric_dropped"] == 1.0
    assert stats["dasymetric_drop_total_pop"] == pytest.approx(
        stats["total_population"] - 50.0, rel=1e-9
    )
    assert stats["cell_road_m"] == pytest.approx(stats["expected_road_m"], rel=1e-3)
