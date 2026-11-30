"""Native scan-option and Polars predicate-pushdown helpers."""

from __future__ import annotations

import ctypes
import json
import math
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple, Union

from ._native import _get_lib, _raise_if_err
from ._options import _encode_quantiles


def _polars_drops_unpushed_predicates(version: str) -> bool:
    """Whether this Polars version silently drops IO-source predicates it cannot push
    down (1.x before 1.22). Unparseable versions are treated as affected."""
    try:
        major, minor = (int(part) for part in version.split(".")[:2])
    except ValueError:
        return True
    return (major, minor) < (1, 22)


def _quantile_columns(quantiles: Union[str, Sequence[Union[str, float]]]) -> List[str]:
    """Output column names of a `quantiles` option, from the native parser."""
    lib = _get_lib()
    if not hasattr(lib, "dggs_stream_py_quantile_columns"):
        raise RuntimeError("quantiles require a newer dggs_stream native library")
    err = ctypes.c_void_p(0)
    ptr = lib.dggs_stream_py_quantile_columns(
        _encode_quantiles(quantiles).encode("utf-8"), ctypes.byref(err)
    )
    _raise_if_err(err)
    if not ptr:
        raise RuntimeError("Failed to parse quantiles")
    try:
        return list(json.loads(ctypes.string_at(ptr).decode("utf-8")))
    finally:
        lib.dggs_stream_py_free_string(ptr)


def _resolution_list(
    resolutions: Union[int, str, Sequence[int]], max_resolution: int = 15
) -> Optional[List[int]]:
    """The scan's resolutions as ints when they are valid (non-empty, each 0 to
    `max_resolution`, the grid's finest; repeats
    are dropped, as the native parser does), else None. Pushdown narrows only a valid set, so an invalid one still
    reaches the native scan and raises its usual error instead of being filtered away."""
    try:
        if isinstance(resolutions, bool):
            return None
        if isinstance(resolutions, int):
            values = [resolutions]
        elif isinstance(resolutions, str):
            values = [int(t) for t in resolutions.replace(",", " ").split()]
        else:
            values = [int(r) for r in resolutions]
    except (TypeError, ValueError):
        return None
    if not values or any(not 0 <= r <= max_resolution for r in values):
        return None
    return sorted(set(values))


def _native_has_scan_options() -> bool:
    """Whether the native library takes scan options (the `_v2` entry points). Pushdown
    adds filter options only then: with an older library the predicate is simply applied
    by Polars, as before."""
    return hasattr(_get_lib(), "dggs_stream_py_create_arrow_stream_v2")


_FLIPPED = {"Gt": "Lt", "GtEq": "LtEq", "Lt": "Gt", "LtEq": "GtEq", "Eq": "Eq", "NotEq": "NotEq"}
_COMPARE = {
    "Gt": lambda a, b: a > b,
    "GtEq": lambda a, b: a >= b,
    "Lt": lambda a, b: a < b,
    "LtEq": lambda a, b: a <= b,
    "Eq": lambda a, b: a == b,
    "NotEq": lambda a, b: a != b,
}


def _literal_number(node: Any) -> Optional[float]:
    """The number in a serialized Polars literal (`{"Dyn": {"Int": 10}}`,
    `{"Scalar": {"UInt8": 4}}`, ...), or None for anything else."""
    for _ in range(8):
        if isinstance(node, bool):
            return None
        if isinstance(node, (int, float)):
            number = float(node)
            return number if math.isfinite(number) else None
        if not isinstance(node, dict):
            return None
        if "value" in node:
            node = node["value"]
        elif len(node) == 1:
            node = next(iter(node.values()))
        else:
            return None
    return None


def _comparisons(node: Any) -> Iterable[Tuple[str, str, float]]:
    """`(column, op, number)` for every `column <op> literal` joined by AND at the top of a
    serialized Polars expression. Other terms (OR, casts, functions) yield nothing, which is
    safe: they only make the pushed bounds looser than the predicate."""
    if not isinstance(node, dict):
        return
    if "Function" in node:
        # `col.is_between(lo, hi)`: whatever its `closed`, the inclusive bounds keep a superset.
        func = node["Function"]
        if not isinstance(func, dict) or "IsBetween" not in json.dumps(func.get("function")):
            return
        args = func.get("input")
        if (
            isinstance(args, list)
            and len(args) == 3
            and isinstance(args[0], dict)
            and set(args[0]) == {"Column"}
            and isinstance(args[0]["Column"], str)
            and all(isinstance(a, dict) and set(a) == {"Literal"} for a in args[1:])
        ):
            lo, hi = (_literal_number(a["Literal"]) for a in args[1:])
            if lo is not None:
                yield args[0]["Column"], "GtEq", lo
            if hi is not None:
                yield args[0]["Column"], "LtEq", hi
        return
    if "BinaryExpr" not in node:
        return
    expr = node["BinaryExpr"]
    if not isinstance(expr, dict):
        return
    op, left, right = expr.get("op"), expr.get("left"), expr.get("right")
    if op in ("And", "LogicalAnd"):
        yield from _comparisons(left)
        yield from _comparisons(right)
        return
    if op not in _COMPARE:
        return
    for col_side, lit_side, cmp in ((left, right, op), (right, left, _FLIPPED[op])):
        if isinstance(col_side, dict) and set(col_side) == {"Column"}:
            if isinstance(lit_side, dict) and set(lit_side) == {"Literal"}:
                number = _literal_number(lit_side["Literal"])
                if number is not None and isinstance(col_side["Column"], str):
                    yield col_side["Column"], cmp, number
            return


def _pushdown_bounds(
    predicate: Any, categorical: bool, format: str, max_resolution: int = 15
) -> Dict[str, Any]:
    """Scan bounds implied by a Polars predicate: `min_count`, `min_mean`, `max_mean`,
    `min_majority_fraction` and the set of allowed `resolutions`.

    Every bound keeps a superset of the rows the predicate keeps (the engine's filters are
    inclusive: `count >= min_count`, ...), so applying the predicate afterwards gives the
    exact result. An expression this cannot read pushes nothing. `max_resolution` is the
    grid's finest resolution.
    """
    try:
        tree = json.loads(predicate.meta.serialize(format="json"))
    except Exception:  # older Polars, or an expression that cannot be serialized
        return {}
    count_col = "total_count" if categorical else "count"
    lower: Dict[str, float] = {}
    upper: Dict[str, float] = {}
    resolutions: Optional[set] = None
    for column, op, value in _comparisons(tree):
        if column == "resolution":
            allowed = {r for r in range(max_resolution + 1) if _COMPARE[op](r, value)}
            resolutions = allowed if resolutions is None else resolutions & allowed
            continue
        if column == count_col:
            key_lo, key_hi = "min_count", None
        elif column == "mean" and not categorical:
            key_lo, key_hi = "min_mean", "max_mean"
        elif column == "majority_fraction" and categorical and format.lower() != "long":
            if value < 0.0:
                continue  # every fraction passes; nothing to push
            key_lo, key_hi = "min_majority_fraction", None
            value = min(value, 1.0)  # `> 1.5` keeps nothing; `>= 1` keeps a superset
        else:
            continue
        if op in ("Gt", "GtEq", "Eq"):
            lower[key_lo] = max(lower.get(key_lo, value), value)
        if key_hi is not None and op in ("Lt", "LtEq", "Eq"):
            upper[key_hi] = min(upper.get(key_hi, value), value)
    bounds: Dict[str, Any] = {**lower, **upper}
    if resolutions is not None:
        bounds["resolutions"] = resolutions
    return bounds


def _narrow_options(options: Dict[str, Any], pushed: Mapping[str, Any]) -> Dict[str, Any]:
    """`options` with pushed bounds combined into the caller's: lower bounds take the max,
    upper bounds the min, so pushdown only ever narrows the scan."""
    out = dict(options)
    for key in ("min_count", "min_mean", "min_majority_fraction"):
        if key in pushed:
            out[key] = pushed[key] if out.get(key) is None else max(out[key], pushed[key])
    if "max_mean" in pushed:
        out["max_mean"] = (
            pushed["max_mean"] if out.get("max_mean") is None else min(out["max_mean"], pushed["max_mean"])
        )
    return out
