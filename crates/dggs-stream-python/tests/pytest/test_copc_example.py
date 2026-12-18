"""Test the COPC canopy-height worked example."""

from __future__ import annotations

import importlib.util
from pathlib import Path

EXAMPLE_PATH = (
    Path(__file__).resolve().parents[4] / "examples" / "streaming" / "copc_canopy_height.py"
)


def test_copc_worked_example_runs(capsys) -> None:
    spec = importlib.util.spec_from_file_location("copc_canopy_height", EXAMPLE_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    result = mod.summarize_copc(str(mod.DEFAULT_SAMPLE), resolution=7, canopy_quantile=0.95)
    assert result["info"]["epsg"] == 32610
    assert result["lod_nodes_read"] == 3
    assert result["chm_table"].num_rows == 5
    assert result["cls_table"].num_rows == 5
    out = capsys.readouterr().out
    assert "NAVD88 height" in out
    assert "Canopy height scan" in out
