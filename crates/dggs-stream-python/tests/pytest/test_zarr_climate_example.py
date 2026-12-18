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


def test_v3_zeros_missing_chunks_and_cf_sentinel(tmp_path: Path) -> None:
    import json

    import dggs_stream

    mod = _load_example()
    mod._write_climate_v3(
        tmp_path,
        times=[0, 1],
        lats=[0, 1],
        lons=[10, 11],
        chunks=(2, 1, 2),
        raw_i16=[0, 10, 9, 9, -32768, 20, 9, 9],
        scale_factor=1,
        add_offset=0,
    )
    metadata = tmp_path / "t2m/zarr.json"
    doc = json.loads(metadata.read_text())
    doc["fill_value"] = 0
    metadata.write_text(json.dumps(doc))
    (tmp_path / "t2m/c/0/1/0").unlink()
    for traversal in ["space_major", "time_major"]:
        table = dggs_stream.scan_zarr(
            tmp_path, 3, kind="continuous", transfer="assign_centers", traversal=traversal
        )
        assert sum(table["count"].to_pylist()) == 7
        assert sum(table["sum"].to_pylist()) == 30
