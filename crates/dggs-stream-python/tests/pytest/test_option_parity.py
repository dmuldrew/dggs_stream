"""The Python scan options match DuckDB's `raster_to_cells` through the shared catalogue
in `dggs_stream_core::scan_options` (checked against DuckDB in its registration tests)."""

from __future__ import annotations

import ctypes
import inspect
import json


def catalogue(dggs_stream):
    lib = dggs_stream._native._get_lib()
    ptr = lib.dggs_stream_py_scan_option_catalogue()
    try:
        return json.loads(ctypes.string_at(ptr).decode("utf-8"))
    finally:
        lib.dggs_stream_py_free_string(ptr)


def parameters(func):
    return {
        name
        for name, p in inspect.signature(func).parameters.items()
        if name != "self" and p.kind is not inspect.Parameter.VAR_KEYWORD
    }


def test_scan_options_match_duckdb(dggs_stream):
    cat = catalogue(dggs_stream)
    expected = set(cat["shared"]) | set(cat["python_only"])
    accepted = parameters(dggs_stream.RasterArrowStream.__init__)
    assert sorted(accepted - expected) == [], "accepted but not in the shared catalogue"
    assert sorted(expected - accepted) == [], "in the shared catalogue but not accepted"
    # `scan_raster` takes the same options except `partition` (a stream-level option).
    assert parameters(dggs_stream.scan_raster) == accepted - {"partition"}


def test_every_scan_option_reaches_the_native_options(dggs_stream):
    from dggs_stream._options import _SCAN_OPTIONS

    cat = catalogue(dggs_stream)
    # The positional C-ABI arguments and options handled in Python itself.
    direct = {"resolutions", "kind", "categorical", "format", "crs", "nodata", "bbox",
              "columns", "limit", "strict_transforms", "partition", "path", "formula"}
    for name in set(cat["shared"]) | set(cat["python_only"]):
        assert name in _SCAN_OPTIONS or name in direct, name
