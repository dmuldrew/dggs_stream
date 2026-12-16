"""Tests for the Zarr climate cube worked example."""

from __future__ import annotations

import importlib.util
from pathlib import Path


def _load_example():
    path = Path(__file__).resolve().parents[4] / "examples/streaming/zarr_climate_cube.py"
    spec = importlib.util.spec_from_file_location("zarr_climate_cube", path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_zarr_climate_example(tmp_path: Path) -> None:
    mod = _load_example()
    res = mod.run_demo(str(tmp_path))
    assert res["v3_traversal"] == "space_major"
    assert res["v3_chunks_read"] == 4
    assert res["v2_chunks_read"] == 48
    assert res["long_rows"] > 0
    assert res["kerchunk_cells"] > 0
    assert res["ground_area_global_mean"] < res["unweighted_global_mean"]
    assert res["cordex_cells"] > 0
