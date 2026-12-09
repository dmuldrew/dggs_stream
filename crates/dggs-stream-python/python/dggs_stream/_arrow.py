"""Arrow PyCapsule stream objects and batch readers."""

from __future__ import annotations

import ctypes
import json
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple, Union

from . import _native
from ._native import (
    _capsule_destructor,
    _get_lib,
    _raise_if_err,
    _warn_transform_failures,
)
from ._options import (
    _SCAN_OPTIONS,
    _alias,
    _encode_bbox,
    _encode_columns,
    _encode_resolutions,
    _encode_scan_options,
    _kind_option_names,
    _normalize_grid,
    _resolve_kind,
    _wants_histogram,
)


class _OwnedArrowStream:
    """Owns one native `ArrowArrayStream*` and hands it out once via `__arrow_c_stream__`."""

    def __init__(self, ptr: int) -> None:
        self._ptr: Optional[int] = ptr

    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any:
        ptr, self._ptr = self._ptr, None
        if not ptr:
            raise RuntimeError("Arrow stream was already consumed")
        return ctypes.pythonapi.PyCapsule_New(
            ptr, b"arrow_array_stream", _capsule_destructor("stream")
        )

    def __del__(self) -> None:
        if self._ptr and _native._LIB is not None:
            _native._LIB.dggs_stream_py_free_arrow_stream(self._ptr)
            self._ptr = None


def _polars_from_stream(obj: Any) -> Any:
    """Build a Polars DataFrame from an object exposing `__arrow_c_stream__`."""
    import polars as pl  # type: ignore

    try:
        result = pl.from_arrow(obj)
    except TypeError:
        # Polars predating Arrow PyCapsule support rejects the object before reading it.
        import pyarrow as pa  # type: ignore

        result = pl.from_arrow(pa.table(obj))
    if isinstance(result, pl.Series):
        # Polars 2 reads a struct-typed Arrow stream as one struct Series.
        result = result.struct.unnest()
    return result


# -----------------------------------------------------------------------------
# Arrow PyCapsule Stream Object
# -----------------------------------------------------------------------------

class RasterArrowStream:
    """
    Lazy Arrow C Stream producer implementing the Arrow PyCapsule Protocol
    (`__arrow_c_schema__` and `__arrow_c_stream__`).

    Can be passed directly to:
    - `polars.from_arrow(stream)`
    - `pyarrow.table(stream)`
    - `duckdb.from_arrow(stream)`
    - `lonboard.viz(stream)`
    """

    def __init__(
        self,
        path: Union[str, Path],
        resolutions: Union[int, str, Sequence[int]] = 8,
        *,
        kind: Optional[str] = None,
        categorical: Optional[bool] = None,
        format: str = "wide",
        crs: Optional[str] = None,
        nodata: Optional[float] = None,
        bbox: Optional[Union[str, Sequence[float]]] = None,
        columns: Optional[Sequence[str]] = None,
        limit: Optional[int] = None,
        strict_transforms: bool = False,
        partition: Optional[str] = None,
        grid: Optional[str] = None,
        band: Optional[int] = None,
        bands: Optional[Sequence[int]] = None,
        ground_area: Optional[bool] = None,
        aggregation_budget_mb: Optional[int] = None,
        decode_budget_mb: Optional[int] = None,
        workers: Optional[int] = None,
        decode_workers: Optional[int] = None,
        fetch_workers: Optional[int] = None,
        scale_offset: Optional[bool] = None,
        sampling: Optional[str] = None,
        overlap_rule: Optional[str] = None,
        formula: Optional[str] = None,
        spectral_formula: Optional[str] = None,
        nir_band: Optional[int] = None,
        red_band: Optional[int] = None,
        green_band: Optional[int] = None,
        blue_band: Optional[int] = None,
        swir_band: Optional[int] = None,
        quantiles: Optional[Union[str, Sequence[Union[str, float]]]] = None,
        remap: Optional[Union[str, Mapping[Any, Optional[int]]]] = None,
        min_count: Optional[float] = None,
        min_mean: Optional[float] = None,
        max_mean: Optional[float] = None,
        min_majority_fraction: Optional[float] = None,
        nodata_policy: Optional[str] = None,
        emit_nodata_value: Optional[float] = None,
        decimals: Optional[int] = None,
        transfer: Optional[str] = None,
        interpolation: Optional[str] = None,
        overlay_weighted: Optional[bool] = None,
        mass_preserve: Optional[bool] = None,
        valid_coverage_threshold: Optional[float] = None,
        histogram: Optional[Union[str, Sequence[float]]] = None,
        histogram_weight: Optional[str] = None,
        histogram_normalize: Optional[str] = None,
    ) -> None:
        # `formula` is the DuckDB name; `spectral_formula` is the older Python one.
        spectral_formula = _alias("formula", formula, "spectral_formula", spectral_formula)
        del formula
        self.path = str(path)
        #: The grid scanned onto (`h3`, `a5`, `s2` or `healpix`); it names the cell
        #: columns `{grid}_index` and `{grid}_hex`.
        self.grid = _normalize_grid(grid)
        grid = None if self.grid == "h3" else self.grid
        self.resolutions = resolutions
        self.format = format
        self.crs = crs
        self.nodata = nodata
        self.bbox = bbox
        self.columns = list(columns) if columns is not None else None
        self.limit = limit
        self.strict_transforms = strict_transforms
        # A partition spec from `plan_partitions`: scan only that part of the raster. The
        # output gains a `partial_state` column; see `merge_partials`.
        self.partition = partition
        # Options beyond the original positional C-ABI arguments, sent as one JSON object
        # to the `_v2` entry points. Encoding here rejects wrongly typed values early; the
        # native side validates names and ranges.
        _locals = locals()
        #: The set scan options (see `_SCAN_OPTIONS`), by name.
        self.options: Dict[str, Any] = {
            k: _locals[k] for k in _SCAN_OPTIONS if _locals[k] is not None
        }
        if kind is None and _wants_histogram(histogram, histogram_weight, histogram_normalize):
            categorical = True
        #: Whether the scan is categorical, from `kind` (or the older `categorical` flag).
        self.categorical = _resolve_kind(
            kind,
            categorical,
            path=self.path,
            band=band,
            set_options=_kind_option_names(self.options, format),
        )
        self._options = _encode_scan_options(self.options)

    def _resolved_transfer(self) -> Optional[str]:
        """The transfer mode this scan runs with, `"auto"` resolved for the raster and
        options (reading only its header), or `None` when the native library cannot tell."""
        lib = _get_lib()
        if not hasattr(lib, "dggs_stream_py_resolve_transfer_v2"):
            return None
        err = ctypes.c_void_p(0)
        ptr = lib.dggs_stream_py_resolve_transfer_v2(
            *self._scan_args(),
            1 if self.strict_transforms else 0,
            self._options,
            ctypes.byref(err),
        )
        _raise_if_err(err)
        if not ptr:
            return None
        try:
            return ctypes.string_at(ptr).decode("utf-8")
        finally:
            lib.dggs_stream_py_free_string(ptr)

    def _has_v2(self, lib: ctypes.CDLL) -> bool:
        """Whether to call the `_v2` scan variants; the extra scan options require them."""
        if hasattr(lib, "dggs_stream_py_create_arrow_stream_v2"):
            return True
        if self._options is not None:
            raise RuntimeError(
                f"the scan options {sorted(self.options)} require a newer dggs_stream native "
                "library"
            )
        return False

    def _partition_arg(self, lib: ctypes.CDLL) -> bytes:
        if not hasattr(lib, "dggs_stream_py_merge_partials"):
            raise RuntimeError("partitioned scans require a newer dggs_stream native library")
        assert self.partition is not None
        return self.partition.encode("utf-8")

    def _scan_args(self) -> Tuple[Any, ...]:
        return (
            self.path.encode("utf-8"),
            _encode_resolutions(self.resolutions),
            1 if self.categorical else 0,
            self.format.encode("utf-8"),
            self.crs.encode("utf-8") if self.crs else None,
            1 if self.nodata is not None else 0,
            float(self.nodata) if self.nodata is not None else 0.0,
            _encode_bbox(self.bbox),
            _encode_columns(self.columns),
            int(self.limit) if self.limit is not None else -1,
        )

    def _has_ex(self, lib: ctypes.CDLL) -> bool:
        """Whether to call the `_ex` scan variants; `strict_transforms` requires them."""
        if hasattr(lib, "dggs_stream_py_scan_json_ex"):
            return True
        if self.strict_transforms:
            raise RuntimeError(
                "strict_transforms requires a newer dggs_stream native library"
            )
        return False

    def __arrow_c_schema__(self) -> Any:
        lib = _get_lib()
        err = ctypes.c_void_p(0)
        if hasattr(lib, "dggs_stream_py_create_arrow_schema_v2"):
            if self.partition is not None:
                self._partition_arg(lib)
            ptr = lib.dggs_stream_py_create_arrow_schema_v2(
                1 if self.categorical else 0,
                self.format.encode("utf-8"),
                _encode_columns(self.columns),
                1 if self.partition is not None else 0,
                self._options,
                ctypes.byref(err),
            )
            _raise_if_err(err)
            if not ptr:
                raise RuntimeError("Failed to create ArrowSchema")
            return ctypes.pythonapi.PyCapsule_New(
                ptr, b"arrow_schema", _capsule_destructor("schema")
            )
        self._has_v2(lib)  # raises when options need a newer library
        create = lib.dggs_stream_py_create_arrow_schema
        if self.partition is not None:
            self._partition_arg(lib)
            create = lib.dggs_stream_py_create_arrow_schema_partitioned
        ptr = create(
            1 if self.categorical else 0,
            self.format.encode("utf-8"),
            _encode_columns(self.columns),
            ctypes.byref(err),
        )
        _raise_if_err(err)
        if not ptr:
            raise RuntimeError("Failed to create ArrowSchema")
        return ctypes.pythonapi.PyCapsule_New(
            ptr, b"arrow_schema", _capsule_destructor("schema")
        )

    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any:
        lib = _get_lib()
        err = ctypes.c_void_p(0)
        if self._has_v2(lib):
            ptr = lib.dggs_stream_py_create_arrow_stream_v2(
                *self._scan_args(),
                1 if self.strict_transforms else 0,
                self._partition_arg(lib) if self.partition is not None else None,
                self._options,
                ctypes.byref(err),
            )
        elif self.partition is not None:
            ptr = lib.dggs_stream_py_create_arrow_stream_partitioned(
                *self._scan_args(),
                1 if self.strict_transforms else 0,
                self._partition_arg(lib),
                ctypes.byref(err),
            )
        elif self._has_ex(lib):
            ptr = lib.dggs_stream_py_create_arrow_stream_ex(
                *self._scan_args(), 1 if self.strict_transforms else 0, ctypes.byref(err)
            )
        else:
            ptr = lib.dggs_stream_py_create_arrow_stream(*self._scan_args(), ctypes.byref(err))
        _raise_if_err(err)
        if not ptr:
            raise RuntimeError("Failed to create ArrowArrayStream")
        return ctypes.pythonapi.PyCapsule_New(
            ptr, b"arrow_array_stream", _capsule_destructor("stream")
        )

    def to_dict(self) -> Dict[str, List[Any]]:
        """Materialize the scan into a Python dictionary of column lists."""
        if self.partition is not None:
            # The JSON path has no partial-state column; go through Arrow (needs pyarrow),
            # batch by batch so the transform-failure count is reported like other scans.
            return self._partition_table(stacklevel=4).to_pydict()
        lib = _get_lib()
        err = ctypes.c_void_p(0)
        failures = ctypes.c_uint64(0)
        if self._has_v2(lib):
            json_ptr = lib.dggs_stream_py_scan_json_v2(
                *self._scan_args(),
                1 if self.strict_transforms else 0,
                self._options,
                ctypes.byref(failures),
                ctypes.byref(err),
            )
        elif self._has_ex(lib):
            json_ptr = lib.dggs_stream_py_scan_json_ex(
                *self._scan_args(),
                1 if self.strict_transforms else 0,
                ctypes.byref(failures),
                ctypes.byref(err),
            )
        else:
            json_ptr = lib.dggs_stream_py_scan_json(*self._scan_args(), ctypes.byref(err))
        _raise_if_err(err)
        if not json_ptr:
            raise RuntimeError("Failed to execute scan_json")
        try:
            raw = ctypes.string_at(json_ptr).decode("utf-8")
            result = json.loads(raw)
        finally:
            lib.dggs_stream_py_free_string(json_ptr)
        # Warn only once the native result is freed: the warning may be raised as an error.
        _warn_transform_failures(failures.value, stacklevel=3)
        return result

    def _partition_table(self, stacklevel: int) -> Any:
        """A partitioned scan as a PyArrow Table, warning about dropped samples at the end."""
        import pyarrow as pa  # type: ignore

        lib = _get_lib()
        reader = self._open_reader(lib, None)
        tables = []
        try:
            while True:
                err = ctypes.c_void_p(0)
                ptr = lib.dggs_stream_py_batch_reader_next(reader, ctypes.byref(err))
                _raise_if_err(err)
                if not ptr:
                    failures = lib.dggs_stream_py_batch_reader_transform_failures(reader)
                    break
                tables.append(pa.table(_OwnedArrowStream(ptr)))
        finally:
            lib.dggs_stream_py_free_batch_reader(reader)
        table = pa.concat_tables(tables) if tables else pa.schema(self).empty_table()
        _warn_transform_failures(failures, stacklevel=stacklevel)
        return table

    def to_polars(self) -> Any:
        """Convert to a Polars DataFrame via the Arrow PyCapsule stream.

        Scan errors propagate; the scan is never re-run through another path.
        """
        return _polars_from_stream(self)

    def iter_batches(self, batch_size: Optional[int] = None) -> Iterable[Any]:
        """Yield the scan incrementally as Polars DataFrames of up to `batch_size` rows."""
        lib = _get_lib()
        has_ex = self._has_ex(lib)
        reader = self._open_reader(lib, batch_size)
        try:
            while True:
                err = ctypes.c_void_p(0)
                ptr = lib.dggs_stream_py_batch_reader_next(reader, ctypes.byref(err))
                _raise_if_err(err)
                if not ptr:
                    if has_ex:
                        _warn_transform_failures(
                            lib.dggs_stream_py_batch_reader_transform_failures(reader),
                            stacklevel=3,
                        )
                    return
                yield _polars_from_stream(_OwnedArrowStream(ptr))
        finally:
            lib.dggs_stream_py_free_batch_reader(reader)

    def _open_reader(self, lib: ctypes.CDLL, batch_size: Optional[int]) -> int:
        """Open a native batch reader (free with `dggs_stream_py_free_batch_reader`)."""
        err = ctypes.c_void_p(0)
        size = int(batch_size) if batch_size else 0
        strict = 1 if self.strict_transforms else 0
        if self._has_v2(lib):
            reader = lib.dggs_stream_py_open_batch_reader_v2(
                *self._scan_args(),
                size,
                strict,
                self._partition_arg(lib) if self.partition is not None else None,
                self._options,
                ctypes.byref(err),
            )
        elif self.partition is not None:
            reader = lib.dggs_stream_py_open_batch_reader_partitioned(
                *self._scan_args(), size, strict, self._partition_arg(lib), ctypes.byref(err)
            )
        elif self._has_ex(lib):
            reader = lib.dggs_stream_py_open_batch_reader_ex(
                *self._scan_args(), size, strict, ctypes.byref(err)
            )
        else:
            reader = lib.dggs_stream_py_open_batch_reader(
                *self._scan_args(), size, ctypes.byref(err)
            )
        _raise_if_err(err)
        if not reader:
            raise RuntimeError("Failed to open dggs_stream batch reader")
        return reader

    def to_pyarrow(self) -> Any:
        """Convert to a PyArrow Table via zero-copy `__arrow_c_stream__`."""
        import pyarrow as pa  # type: ignore

        return pa.table(self)
