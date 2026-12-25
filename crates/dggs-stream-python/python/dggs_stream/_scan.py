"""Polars IO-source scans, predicate pushdown, eager reads, and scan profiling."""

from __future__ import annotations

import ctypes
import json
from pathlib import Path
from typing import (
    Any,
    Callable,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Union,
)

from ._arrow import RasterArrowStream
from ._native import _get_lib, _raise_if_err
from ._options import (
    _SCAN_OPTIONS,
    GRIDS,
    _alias,
    _encode_bbox,
    _encode_columns,
    _encode_resolutions,
    _encode_scan_options,
    _kind_option_names,
    _may_roll_up_nested,
    _normalize_grid,
    _resolve_kind,
    _wants_histogram,
)
from ._pushdown import (
    _narrow_options,
    _native_has_scan_options,
    _polars_drops_unpushed_predicates,
    _pushdown_bounds,
    _quantile_columns,
    _resolution_list,
)


def _narrowing_keeps_rows(
    stream_for: Callable[[Sequence[int]], Any],
    configured: Sequence[int],
    kept: Sequence[int],
    grid: str,
    categorical: bool,
    options: Dict[str, Any],
) -> bool:
    """Whether scanning only the `kept` resolutions returns exactly their rows of the scan
    of all `configured` ones, so a resolution predicate may narrow the scan.

    `transfer="auto"` (also when omitted) picks its mode from the scanned resolutions, so
    narrowing is safe only when both lists resolve to the same mode; the native library
    resolves them from the raster's header (`stream_for(resolutions)` builds the scan).
    Categorical overlay on nested grids (S2, HEALPix) rolls the finest resolution into the
    coarser ones, so it is never narrowed. When in doubt, Polars filters the rows instead.
    """
    transfer = options.get("transfer")
    if transfer is not None and str(transfer).strip().lower() != "auto":
        return not _may_roll_up_nested(grid, categorical, options)
    if list(kept) == list(configured):
        return True
    try:
        full = stream_for(configured)._resolved_transfer()
        narrowed = stream_for(kept)._resolved_transfer()
    except Exception:  # the scan itself reports a bad raster or option
        return False
    if full is None or full != narrowed:
        return False
    return not _may_roll_up_nested(grid, categorical, {**options, "transfer": full})


def scan_raster(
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
) -> Any:
    """
    Scan a GeoTIFF / COG into the cells of a discrete global grid (H3 by default).

    `grid` selects the grid: `"h3"` (hexagons, resolutions 0 to 15, the default), `"a5"`
    (equal-area pentagons, 0 to 30), `"s2"` (0 to 30) or `"healpix"` (equal-area, nested
    scheme, NUNIQ ids, 0 to 29). The cell columns are named for it: `{grid}_index`
    (`UInt64`) and `{grid}_hex` (lowercase hexadecimal string). Every other option,
    column and pushdown works the same on each grid. `scan_raster` is the same function
    under a grid-neutral name.

    `kind` says what the pixel values hold: `"continuous"` (the default) measurements,
    aggregated to `mean`, `stddev`, `count`, `min`, `max` and `sum`; `"categorical"`
    class codes, aggregated to the majority class, class fractions and diversity; or
    `"auto"`, decided from the raster header (float values or a GDAL scale/offset are
    continuous, a color palette is categorical, and any other integer raster is an error
    asking for one of the two). With `kind` given, an option that only the other kind
    accepts is an error. `categorical=True` is the older spelling of
    `kind="categorical"`.

    `resolutions` is an int, a list of ints, or `"auto"`: the resolution whose cells are
    closest in area to the raster's ground pixels (measured at the raster's center through
    its geotransform and CRS). `"auto-finer"` and `"auto-coarser"` select the closest
    cell size on the requested side, including equality. `"auto+1"` is the closest resolution whose cells are
    smaller than a pixel, `"auto-1"` the closest whose cells are at least pixel-sized
    (`"auto+2"`, `"auto-2"` one step further on the same side); past the grid's range
    the result clamps, and a side with no resolution is an error. Since the grids number their
    resolutions on unrelated scales, `"auto"` is the way to ask for comparable cells on
    each. `auto_resolution(path, grid)` returns the resolution it picks.

    If `polars` is installed with `register_io_source`, returns a Polars `LazyFrame`
    with column projection (`with_columns`) and row-slice (`n_rows`) pushdown.
    Otherwise returns a `RasterArrowStream` implementing `__arrow_c_stream__`.

    Valid samples whose coordinate transform fails are skipped with a
    `RuntimeWarning` once the scan completes; `strict_transforms=True` raises instead.

    Further options, matching the DuckDB table functions' named parameters:

    - `band`: 1-indexed band to aggregate (default 1).
    - `ground_area=True`: weight continuous values by WGS84 ground area. With `transfer="overlay"`,
      each cell receives the area of its intersection with each valid pixel.
      Requires one single-band raster, optionally with an alpha band, in any supported
      CRS. With `kind="categorical"`, each
      class receives its pixels' ground area instead: `pixel_count`, `retained_area_m2`,
      `majority_class`, `majority_area_m2`, `majority_fraction` (the majority class's share
      of retained area), `unique_classes` and `class_areas_m2` (JSON of class areas in m²).
      Center assignment accepts every `sampling` pattern but `gaussian`: each point carries
      an equal share of its pixel's area. `quantiles` are weighted by area.
    - `bands`: select ordered bands from one raster, e.g. `[3, 1]` for
      `band_3_mean` and `band_1_mean` in a continuous center-assignment scan.
    - `aggregation_budget_mb`, `decode_budget_mb`: positive whole MiB. The aggregation
      budget applies to center assignment, where aggregation may spill to disk; any other
      transfer mode refuses it, including one `transfer="auto"` resolves to. The decode
      budget applies in every mode: it controls prefetched sample buffers and permits one
      oversized chunk to proceed alone.
    - `workers`, `decode_workers`, `fetch_workers`: aggregation threads (on a dedicated
      pool), chunk decompression threads (default 4) and concurrent remote range requests
      (default 8), each a positive int.
    - `scale_offset=False`: aggregate raw stored values instead of applying each band's
      GDAL `SCALE`/`OFFSET`.
    - `sampling`: quadrature pattern, one of `center` (default), `5point`,
      `gaussian`, `rgss`, `hex`, `8rooks`, `9point`, `16point`. Samples sub-pixel
      positions in `"assign_centers"` and area-preserving sub-cell polygon positions
      in `"interpolate"`.
    - `overlap_rule`: how overlapping mosaic tiles are resolved: `cutline` (default),
      `first` or `average`.
    - `min_majority_fraction` (categorical): drop cells whose majority class covers less
      than this fraction of their samples.
    - `formula` (continuous; older name `spectral_formula`): aggregate `ndvi`, `ndwi`, `nbr` or `evi` computed
      per pixel from several bands, chosen with `nir_band` (default 4), `red_band` (3),
      `green_band` (2), `blue_band` (1) and `swir_band` (6).
    - `quantiles` (continuous): streaming quantile columns, e.g. `"p50,p90"`,
      `["median", "iqr"]`, `[0.05, 0.95]` or a preset (`"default"`, `"box"`, `"tails"`,
      `"deciles"`). Each target adds a nullable `Float64` column named after it.
    - `remap` (categorical): class remapping applied to every pixel, as DuckDB's
      `remap :=` string or a mapping such as `{range(11, 20): 1, 21: 2, "else": None}`
      (`None` drops the class).
    - `min_count`, `min_mean` / `max_mean` (continuous) and `min_majority_fraction`
      (categorical): drop cells outside these bounds inside the engine.
    - `nodata_policy`: `"omit"` (default) skips NoData samples and returns no row for a
      cell without a valid sample. `"emit"` returns every cell a pixel falls in: NoData
      still adds nothing to the statistics, and a cell without a valid sample has `count`
      0 (`total_count` for categorical scans) and null `mean` / `min` / `max` (or
      `majority_class` / `category`), or `emit_nodata_value` when that is given (an
      integer for categorical scans). Not combinable with `min_count`.
    - `decimals`: round the floating-point statistics (not counts or class codes) to
      this many decimals, 0 to 15.
    - `transfer`: how pixels map onto cells. `"auto"` (default) chooses `"interpolate"`
      for continuous scans when cells are finer than pixels, weighted `"overlay"` when
      cells are at least pixel-sized (or for categorical scans), and `"assign_centers"` for
      features that require it (`spectral_formula`, partitions, sub-pixel `sampling`,
      count-weighted histograms, or only `> 500 km` cells). `"assign_centers"`
      aggregates each pixel into the cell holding its center. `"interpolate"` gives each
      cell whose center lies on the raster the value interpolated there with
      `interpolation` (`"nearest"`, `"bilinear"` (default), `"bicubic"`, `"lanczos"`); use
      it when the cells are finer than the pixels, where center assignment leaves most
      cells empty.
      `"overlay"` aggregates, for each cell, the pixels it overlaps, weighted by the
      overlapped fraction of each pixel (`overlay_weighted=False` counts every touched
      pixel once); `count` is then the overlapped area in pixels. With
      `mass_preserve=True` each pixel's weights are normalized to sum to one, so the
      `sum` column adds up to the raster's total. Categorical scans take `"overlay"`
      and `"interpolate"` with `interpolation="nearest"`. Not combinable with
      `formula` or partitions (`"overlay"` also rejects non-default `sampling`).
    - `valid_coverage_threshold`: minimum valid fraction (0 to 1) of the selected
      raster overlap. Mass-preserving overlay retains all contributions.

    `histogram` asks for a structured per-cell histogram of a categorical scan (without
    `kind`, it makes the scan categorical):
    the wide format's `histogram` column is then a list of structs instead of JSON text.
    `"values"` gives a weight per pixel value (`{class, weight}`); `"N:min:max"` (N equal
    bins) or a sequence of bin edges bins the calibrated values of a continuous raster
    (`{lower, upper, weight}`, every bin listed; a bin holds `lower <= v < upper`, the
    last also its upper edge; values outside the edges are not counted). The class
    columns (`majority_class`, `category`) then hold bin indices. `histogram_weight` is
    `"count"` (default) or `"area"` (the overlapped area in pixels; runs
    `transfer="overlay"`), and `histogram_normalize` is `"none"`, `"fraction"` (weights
    sum to 1) or `"density"` (fractions per unit of value; bins only). Not combinable
    with `remap` when binned, or with partitions.

    A Polars `filter` on `count` (`total_count` for categorical scans), `mean`,
    `majority_fraction` or `resolution`, combined with `&`, is also pushed into the scan
    as these bounds; Polars still applies the full predicate afterwards. Before Polars
    1.22 filters are not pushed into the scan at all, because those versions drop some
    filters they hand to IO sources; Polars applies them after the scan instead.
    """
    grid = _normalize_grid(grid)
    index_col, hex_col = f"{grid}_index", f"{grid}_hex"
    spectral_formula = _alias("formula", formula, "spectral_formula", spectral_formula)
    del formula
    structured = _wants_histogram(histogram, histogram_weight, histogram_normalize)
    _locals = locals()
    extra = {k: _locals[k] for k in _SCAN_OPTIONS}
    if kind is None and structured:
        categorical = True
    categorical = _resolve_kind(
        kind,
        categorical,
        path=path,
        band=band,
        set_options=_kind_option_names(extra, format),
    )
    stream = RasterArrowStream(
        path=path,
        resolutions=resolutions,
        categorical=categorical,
        format=format,
        crs=crs,
        nodata=nodata,
        bbox=bbox,
        columns=columns,
        limit=limit,
        strict_transforms=strict_transforms,
        **extra,
    )
    try:
        import polars as pl  # type: ignore
        from polars.io.plugins import register_io_source  # type: ignore

        # Build Polars schema from field names
        if ground_area and categorical:
            stream.__arrow_c_schema__()
            pl_schema = {
                index_col: pl.UInt64,
                hex_col: pl.String,
                "resolution": pl.UInt8,
                "pixel_count": pl.Float64,
                "retained_area_m2": pl.Float64,
                "majority_class": pl.Int64,
                "majority_area_m2": pl.Float64,
                "majority_fraction": pl.Float64,
                "unique_classes": pl.Int64,
                "class_areas_m2": pl.String,
                "wkb": pl.Binary,
            }
        elif ground_area:
            stream.__arrow_c_schema__()
            pl_schema = {
                index_col: pl.UInt64,
                hex_col: pl.String,
                "resolution": pl.UInt8,
                "pixel_count": pl.Float64,
                "retained_area_m2": pl.Float64,
                "area_weighted_sum": pl.Float64,
                "area_weighted_mean": pl.Float64,
                "wkb": pl.Binary,
            }
        elif not categorical:
            pl_schema = {
                index_col: pl.UInt64,
                hex_col: pl.String,
                "mean": pl.Float64,
                "stddev": pl.Float64,
                "count": pl.Float64,
                "min": pl.Float64,
                "max": pl.Float64,
                "sum": pl.Float64,
                "resolution": pl.UInt8,
                "wkb": pl.Binary,
            }
        elif format.lower() == "long":
            pl_schema = {
                index_col: pl.UInt64,
                hex_col: pl.String,
                "category": pl.Int64,
                "count": pl.Float64,
                "fraction": pl.Float64,
                "total_count": pl.Float64,
                "resolution": pl.UInt8,
                "shannon_entropy": pl.Float64,
                "entropy": pl.Float64,
                "distinct_classes": pl.Int64,
                "unique_classes": pl.Int64,
                "wkb": pl.Binary,
            }
        else:
            pl_schema = {
                index_col: pl.UInt64,
                hex_col: pl.String,
                "majority_class": pl.Int64,
                "majority_fraction": pl.Float64,
                "majority_count": pl.Float64,
                "unique_classes": pl.Int64,
                "total_count": pl.Float64,
                "histogram": pl.String,
                "resolution": pl.UInt8,
                "shannon_entropy": pl.Float64,
                "entropy": pl.Float64,
                "distinct_classes": pl.Int64,
                "wkb": pl.Binary,
            }

        if structured and "histogram" in pl_schema:
            binned = histogram is not None and not (
                isinstance(histogram, str)
                and histogram.strip().lower() in ("values", "categorical")
            )
            entry = (
                {"lower": pl.Float64, "upper": pl.Float64, "weight": pl.Float64}
                if binned
                else {"class": pl.Int64, "weight": pl.Float64}
            )
            pl_schema["histogram"] = pl.List(pl.Struct(entry))

        if not categorical and quantiles is not None:
            for name in _quantile_columns(quantiles):
                pl_schema[name] = pl.Float64

        if bands is not None:
            # Validate options and projections before advertising a lazy schema.
            stream.__arrow_c_schema__()
            # Snapshot the selection for later execution of the lazy source.
            extra["bands"] = tuple(bands)
            shared = (index_col, hex_col, "resolution", "wkb")
            stats = {k: v for k, v in pl_schema.items() if k not in shared}
            pl_schema = {k: pl_schema[k] for k in shared}
            pl_schema.update({f"band_{b}_{k}": v for b in bands for k, v in stats.items()})

        if columns:
            pl_schema = {k: pl_schema[k] for k in columns if k in pl_schema}

        def _source_gen(
            with_columns: Optional[List[str]],
            predicate: Optional[Any],
            n_rows: Optional[int],
            batch_size: Optional[int],
        ) -> Iterable[Any]:
            empty = True
            for df in _scan_batches(with_columns, predicate, n_rows, batch_size):
                empty = False
                yield df
            if empty:
                # Polars before 1.28 panics on an IO source that yields no frames.
                names = with_columns if with_columns is not None else list(pl_schema)
                yield pl.DataFrame(schema={k: pl_schema[k] for k in names})

        def _scan_batches(
            with_columns: Optional[List[str]],
            predicate: Optional[Any],
            n_rows: Optional[int],
            batch_size: Optional[int],
        ) -> Iterable[Any]:
            pushed_cols = with_columns if with_columns is not None else columns
            # `n_rows` can only be pushed into the scan when no predicate runs after it;
            # otherwise it caps the rows that survive the filter.
            if predicate is None:
                # Narrow, never widen, the caller's explicit `limit`.
                scan_limit = (
                    limit if n_rows is None else n_rows if limit is None else min(limit, n_rows)
                )
                remaining = None
            else:
                scan_limit = limit
                remaining = n_rows
            options = dict(extra)
            scan_resolutions: Union[int, str, Sequence[int]] = resolutions
            # An explicit `limit` caps the scan's own rows, before any filter on the frame:
            # narrowing the scan by the filter would let later rows into the prefix. Polars
            # then applies the whole predicate to the limited rows below.
            if predicate is not None and limit is None:
                pushed = _pushdown_bounds(predicate, categorical, format, GRIDS[grid])
                if options.get("decimals") is not None:
                    # The engine's statistic bounds compare unrounded values, so a row
                    # whose rounded statistic passes the predicate could be dropped.
                    for key in ("min_mean", "max_mean", "min_majority_fraction"):
                        pushed.pop(key, None)
                if _native_has_scan_options():
                    if str(options.get("nodata_policy") or "").strip().lower() == "emit":
                        # `emit` scans cannot take a count bound (their all-NoData cells
                        # have count 0); Polars applies the filter to the rows instead.
                        pushed = {k: v for k, v in pushed.items() if k != "min_count"}
                    options = _narrow_options(options, pushed)
                allowed = pushed.get("resolutions")
                if allowed is not None:
                    configured = _resolution_list(resolutions, GRIDS[grid])
                    if configured is not None:
                        kept = [r for r in configured if r in allowed]
                        if not kept:
                            return  # the predicate rejects every scanned resolution
                        def stream_for(res: Sequence[int]) -> RasterArrowStream:
                            return RasterArrowStream(
                                path=path,
                                resolutions=list(res),
                                categorical=categorical,
                                format=format,
                                crs=crs,
                                nodata=nodata,
                                bbox=bbox,
                                strict_transforms=strict_transforms,
                                **options,
                            )

                        if _narrowing_keeps_rows(stream_for, configured, kept, grid, categorical, options):
                            scan_resolutions = kept
            s = RasterArrowStream(
                path=path,
                resolutions=scan_resolutions,
                categorical=categorical,
                format=format,
                crs=crs,
                nodata=nodata,
                bbox=bbox,
                columns=pushed_cols,
                limit=scan_limit,
                strict_transforms=strict_transforms,
                **options,
            )
            if remaining is not None and remaining <= 0:
                return
            for df in s.iter_batches(batch_size):
                if predicate is not None:
                    df = df.filter(predicate)
                if remaining is not None:
                    df = df.head(remaining)
                    remaining -= df.height
                yield df
                if remaining is not None and remaining <= 0:
                    return

        # Positional: the parameter is `callable` before Polars 1.25 and `io_source` after.
        lazy = register_io_source(_source_gen, schema=pl_schema)
        if _polars_drops_unpushed_predicates(pl.__version__):
            # Polars before 1.22 hands an IO source `predicate=None` for a filter it cannot
            # pass down (a strict cast, a string function, ...) and then never applies it,
            # so the scan would return unfiltered rows. A pass-through node that predicates
            # may not cross keeps every filter above the source, where Polars applies it.
            # Projection and slice pushdown still reach the scan; filter bounds do not.
            lazy = lazy.map_batches(lambda df: df, predicate_pushdown=False)
        return lazy
    except ImportError:
        return stream




def read_raster(
    path: Union[str, Path],
    resolutions: Union[int, str, Sequence[int]] = 8,
    **kwargs: Any,
) -> Any:
    """Eagerly read a GeoTIFF / COG into a Polars DataFrame (or `RasterArrowStream` if Polars is not installed).

    Takes the options of `scan_raster`. `raster_to_cells` is the same function under the
    name of DuckDB's `raster_to_cells` table function.
    """
    stream = RasterArrowStream(path=path, resolutions=resolutions, **kwargs)
    try:
        return stream.to_polars()
    except ImportError:
        return stream


#: `read_raster` under the name of DuckDB's `raster_to_cells` table function.
raster_to_cells = read_raster


def profile_raster(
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
    **options: Any,
) -> Dict[str, Any]:
    """Run a scan to completion, discarding its rows, and report where the time went.

    Takes the arguments and options of `scan_raster`. Returns `{"rows": n,
    "profile": {...}}`; the profile has `elapsed_ms`, a tree of `phases` (`fetch`,
    `tiff_decode`, `kernel` with its `crs_transform` / `grid_index` / `accumulate` split,
    `horizon` with `spill`, `stall`, `serialize`), each with `wall_ms` summed over worker
    threads and `cpu_ms` where the platform reports it, and counters: `pixels_read`,
    `samples_indexed`, `indexed_pct`, `cells`, `stall_pct`, `chunks`, `spill_runs`,
    `forced_compaction_flushes` and peak bytes. The kernel split is a sampled upper estimate
    (`accumulate` is left out when it cannot be resolved).
    Telemetry is collected per chunk, never per pixel.
    """
    if "formula" in options:
        options["spectral_formula"] = _alias(
            "formula", options.pop("formula"), "spectral_formula", options.get("spectral_formula")
        )
    histogram_options = (options.get(k) for k in _SCAN_OPTIONS if k.startswith("histogram"))
    if kind is None and _wants_histogram(*histogram_options):
        categorical = True
    categorical = _resolve_kind(
        kind,
        categorical,
        path=path,
        band=options.get("band"),
        set_options=_kind_option_names(options, format),
    )
    lib = _get_lib()
    if not hasattr(lib, "dggs_stream_py_profile_scan_v2"):
        raise RuntimeError("profile_raster requires a newer dggs_stream native library")
    unknown = [k for k in options if k not in _SCAN_OPTIONS]
    if unknown:
        raise TypeError(f"unknown scan option(s) {sorted(unknown)}")
    err = ctypes.c_void_p(0)
    ptr = lib.dggs_stream_py_profile_scan_v2(
        str(path).encode("utf-8"),
        _encode_resolutions(resolutions),
        1 if categorical else 0,
        format.encode("utf-8"),
        crs.encode("utf-8") if crs else None,
        1 if nodata is not None else 0,
        float(nodata) if nodata is not None else 0.0,
        _encode_bbox(bbox),
        _encode_columns(columns),
        int(limit) if limit is not None else -1,
        _encode_scan_options(options),
        ctypes.byref(err),
    )
    _raise_if_err(err)
    if not ptr:
        raise RuntimeError("Failed to profile the scan")
    try:
        return json.loads(ctypes.string_at(ptr).decode("utf-8"))
    finally:
        lib.dggs_stream_py_free_string(ptr)
