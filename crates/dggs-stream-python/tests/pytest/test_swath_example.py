"""Test the satellite swath worked example."""

from __future__ import annotations

import importlib.util
from pathlib import Path

EXAMPLE_PATH = (
    Path(__file__).resolve().parents[4] / "examples" / "streaming" / "swath_sentinel5p_no2.py"
)


def test_swath_worked_example_runs(capsys) -> None:
    spec = importlib.util.spec_from_file_location("swath_sentinel5p_no2", EXAMPLE_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    res = mod.run_demo()
    assert res["stats"]["evicting"] is True
    assert res["stats"]["eviction_key"] == "scanline"
    assert res["stats"]["peak_cells"] < res["daily"].num_rows
    assert res["bowtie_means"] == {"average": 30.0, "cutline": 50.0, "first": 10.0}
    out = capsys.readouterr().out
    assert "Sentinel-5P daily composite" in out
    assert "MODIS/VIIRS bow-tie" in out
