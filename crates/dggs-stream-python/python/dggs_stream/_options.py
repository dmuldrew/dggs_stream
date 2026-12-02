"""Scan-option validation and encoding shared by the Python binding surfaces."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from typing import Any, Dict, Optional, Sequence, Union


def _encode_resolutions(resolutions: Union[int, str, Sequence[int]]) -> bytes:
    if isinstance(resolutions, int):
        return str(resolutions).encode("utf-8")
    if isinstance(resolutions, str):
        return resolutions.encode("utf-8")
    return ",".join(str(r) for r in resolutions).encode("utf-8")


def _encode_bbox(bbox: Optional[Union[str, Sequence[float]]]) -> Optional[bytes]:
    if bbox is None:
        return None
    if isinstance(bbox, str):
        return bbox.encode("utf-8")
    return ",".join(str(x) for x in bbox).encode("utf-8")


def _encode_columns(columns: Optional[Sequence[str]]) -> Optional[bytes]:
    if not columns:
        return None
    return ",".join(columns).encode("utf-8")


#: Scan options sent to the `_v2` entry points as one JSON object, beyond the original
#: positional C-ABI arguments. Every one defaults to `None` (unset).
_SCAN_OPTIONS = (
    "aggregation_budget_mb",
    "decode_budget_mb",
    "grid",
    "band",
    "bands",
    "ground_area",
    "sampling",
    "overlap_rule",
    "spectral_formula",
    "nir_band",
    "red_band",
    "green_band",
    "blue_band",
    "swir_band",
    "quantiles",
    "remap",
    "min_count",
    "min_mean",
    "max_mean",
    "min_majority_fraction",
    "nodata_policy",
    "emit_nodata_value",
    "decimals",
    "transfer",
    "interpolation",
    "overlay_weighted",
    "mass_preserve",
    "valid_coverage_threshold",
    "histogram",
    "histogram_weight",
    "histogram_normalize",
)

_INT_OPTIONS = (
    "aggregation_budget_mb",
    "decode_budget_mb",
    "band",
    "nir_band",
    "red_band",
    "green_band",
    "blue_band",
    "swir_band",
    "decimals",
)
_STR_OPTIONS = (
    "sampling",
    "overlap_rule",
    "spectral_formula",
    "nodata_policy",
    "transfer",
    "interpolation",
    "histogram_weight",
    "histogram_normalize",
)
_BOOL_OPTIONS = ("ground_area", "categorical", "overlay_weighted", "mass_preserve")
_FLOAT_OPTIONS = (
    "valid_coverage_threshold",
    "min_count",
    "min_mean",
    "max_mean",
    "min_majority_fraction",
    "emit_nodata_value",
)

#: The supported grids and their finest resolution.
GRIDS: Dict[str, int] = {"h3": 15, "a5": 30, "s2": 30, "healpix": 29}


def _may_roll_up_nested(grid: str, categorical: bool, options: Dict[str, Any]) -> bool:
    """Whether a scan may roll fine overlay cells up into coarser ones.

    Mirrors the core's condition: categorical, weighted, non-mass-preserving overlay on a
    strictly nested grid. Resolution predicates are then left to Polars.
    """
    return (
        categorical
        and grid in ("s2", "healpix")
        and str(options.get("transfer") or "").strip().lower() == "overlay"
        and options.get("overlay_weighted") is not False
        and not options.get("mass_preserve")
    )


def _normalize_grid(grid: Optional[str]) -> str:
    """A grid name in canonical form; `None` is H3."""
    if grid is None:
        return "h3"
    if not isinstance(grid, str):
        raise TypeError(f"grid must be a str, got {type(grid).__name__}")
    name = grid.strip().lower()
    if name not in GRIDS:
        raise ValueError(f"unknown grid {grid!r}: expected one of {', '.join(GRIDS)}")
    return name


def _encode_quantiles(value: Union[str, Sequence[Union[str, float]]]) -> str:
    """`"p50,p90"`, `["p50", "iqr"]` or `[0.5, 0.9]` as DuckDB's `quantiles :=` string."""
    if isinstance(value, str):
        return value
    items = list(value)
    for item in items:
        if isinstance(item, bool) or not isinstance(item, (str, int, float)):
            raise TypeError(
                f"quantiles entries must be str or float, got {type(item).__name__}"
            )
    # An empty sequence asks for no quantile columns.
    return ",".join(str(item) for item in items) or "none"


def _encode_remap(value: Union[str, Mapping[Any, Optional[int]]]) -> str:
    """A remap spec string, or a mapping as DuckDB's `remap :=` string.

    Keys are class codes (`int`), `range`s of codes (step 1), or `"else"` / `"default"` for
    every other class; values are the new class code, or `None` to drop the class.
    """
    if isinstance(value, str):
        return value
    if not isinstance(value, Mapping):
        raise TypeError(f"remap must be a str or a mapping, got {type(value).__name__}")
    entries = []
    for key, target in value.items():
        if isinstance(key, bool):
            raise TypeError("remap keys must be int, range or 'else'")
        if isinstance(key, int):
            src = str(key)
        elif isinstance(key, range):
            if key.step != 1 or len(key) == 0:
                raise ValueError(f"remap range keys must be non-empty with step 1, got {key!r}")
            src = f"{key.start}..={key.stop - 1}"
        elif isinstance(key, str) and key.strip().lower() in ("else", "default", "*", "_"):
            src = key.strip()
        else:
            raise TypeError(f"remap keys must be int, range or 'else', got {key!r}")
        if target is None:
            dst = "null"
        elif isinstance(target, int) and not isinstance(target, bool):
            dst = str(target)
        else:
            raise TypeError(f"remap targets must be int or None, got {target!r}")
        entries.append(f"{src}: {dst}")
    if not entries:
        raise ValueError("remap mapping is empty")
    return ", ".join(entries)


def _encode_histogram(value: Union[str, Sequence[float]]) -> str:
    """`"values"`, `"10:0:100"` or bin edges (`[0, 1, 5]` or `"0,1,5"`) as the native
    `histogram` string."""
    if isinstance(value, str):
        return value
    edges = list(value)
    if any(isinstance(e, bool) or not isinstance(e, (int, float)) for e in edges):
        raise TypeError("histogram bin edges must be numbers")
    return ",".join(repr(float(e)) for e in edges)


def _wants_histogram(*options: Any) -> bool:
    """Whether any histogram option is set: such a scan is categorical."""
    return any(o is not None for o in options)


def _encode_scan_options(options: Mapping[str, Any]) -> Optional[bytes]:
    """The options JSON of the `_v2` entry points, or None when every option is unset.

    Types are checked here; names, ranges and which scans accept an option are checked by
    the native side.
    """
    opts: Dict[str, Any] = {}
    for key, value in options.items():
        if value is None:
            continue
        if key == "grid":
            # H3 is the native default; leaving it out keeps older libraries usable.
            name = _normalize_grid(value)
            if name != "h3":
                opts[key] = name
        elif key == "bands":
            if not isinstance(value, Sequence) or isinstance(value, (str, bytes, bytearray)):
                raise TypeError("bands must be a sequence of integers")
            if any(isinstance(b, bool) or not isinstance(b, int) for b in value):
                raise TypeError("bands must be a sequence of integers")
            if not value or min(value) < 1 or len(set(value)) != len(value):
                raise ValueError("bands must contain distinct positive band numbers")
            opts[key] = list(value)
        elif key == "histogram":
            opts[key] = _encode_histogram(value)
        elif key in _INT_OPTIONS:
            if isinstance(value, bool) or not isinstance(value, int):
                raise TypeError(f"{key} must be an int, got {type(value).__name__}")
            opts[key] = value
        elif key in _STR_OPTIONS:
            if not isinstance(value, str):
                raise TypeError(f"{key} must be a str, got {type(value).__name__}")
            opts[key] = value
        elif key in _FLOAT_OPTIONS:
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise TypeError(f"{key} must be a number, got {type(value).__name__}")
            number = float(value)
            # JSON has no NaN or infinity, so these are checked here rather than natively.
            if not math.isfinite(number):
                raise ValueError(f"{key} must be finite, got {number}")
            if key == "min_majority_fraction" and not 0.0 <= number <= 1.0:
                raise ValueError(f"min_majority_fraction must be between 0 and 1, got {number}")
            opts[key] = number
        elif key in _BOOL_OPTIONS:
            if not isinstance(value, bool):
                raise TypeError(f"{key} must be a bool, got {type(value).__name__}")
            opts[key] = value
        elif key == "quantiles":
            opts[key] = _encode_quantiles(value)
        elif key == "remap":
            opts[key] = _encode_remap(value)
        else:
            raise TypeError(f"unknown scan option {key!r}")
    return json.dumps(opts).encode("utf-8") if opts else None
