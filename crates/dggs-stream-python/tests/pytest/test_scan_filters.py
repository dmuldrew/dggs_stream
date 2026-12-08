"""Quantile columns, category remapping, cell filters (`min_count`, `min_mean`, `max_mean`,
`min_majority_fraction`) and the pushdown of Polars predicates into those filters.

Pushdown is checked two ways: the rows must equal a full scan filtered in Polars, and the
scan the IO source opens must carry the expected bounds.
"""

from __future__ import annotations

from collections import defaultdict

import pytest

pl = pytest.importorskip("polars")
pytest.importorskip("pyarrow")
pytest.importorskip("polars.io.plugins", reason="register_io_source needs polars >= 1.4")

from conftest import (  # noqa: E402
    RES,
    assert_frames_close,
    class_value,
    pixel_cells,
    sort,
    sort_cells,
)

MULTI = [8, RES]
POLARS = tuple(int(x) for x in pl.__version__.split(".")[:2])
# Before Polars 1.22, `scan_raster` keeps filters out of the scan (those versions drop
# some filters they hand to IO sources), so nothing is pushed and Polars filters instead.
PUSHDOWN = POLARS >= (1, 22)


@pytest.fixture
def scans(dggs_stream, monkeypatch):
    """Resolutions and options of every `RasterArrowStream` the IO source reads batches
    from; clear it between building the LazyFrame and collecting. Streams built only to
    resolve `transfer="auto"` read the raster's header, not its batches, and are left out."""
    calls = []
    original = dggs_stream.RasterArrowStream

    class Recording(original):
        def iter_batches(self, *args, **kwargs):
            calls.append({"resolutions": self.resolutions, "options": dict(self.options)})
            return super().iter_batches(*args, **kwargs)

    monkeypatch.setattr(dggs_stream._scan, "RasterArrowStream", Recording)
    return calls


# -----------------------------------------------------------------------------
# quantiles
# -----------------------------------------------------------------------------


def test_quantile_columns_follow_the_base_schema(dggs_stream, gradient_tif):
    lf = dggs_stream.scan_raster(gradient_tif, RES, quantiles="p10,median,iqr")
    schema = lf.collect_schema() if hasattr(lf, "collect_schema") else lf.schema
    assert list(schema)[-4:] == ["wkb", "p10", "median", "iqr"]
    df = lf.collect()
    assert list(df.columns) == list(schema)
    assert all(schema[name] == pl.Float64 for name in ("p10", "median", "iqr"))
    assert df.filter(
        (pl.col("p10") < pl.col("min"))
        | (pl.col("median") > pl.col("max"))
        | (pl.col("p10") > pl.col("median"))
        | (pl.col("iqr") < 0)
    ).is_empty()


def test_single_pixel_cells_have_exact_quantiles(dggs_stream, gradient_tif):
    df = dggs_stream.scan_raster(gradient_tif, 13, quantiles="p50").collect()
    single = df.filter(pl.col("count") == 1)
    assert single.height > 0
    assert single["p50"].to_list() == single["mean"].to_list()


@pytest.mark.parametrize(
    "spec, names",
    [
        ("box", ["p25", "p50", "p75", "iqr"]),
        (["p95", 0.05], ["p95", "p05"]),
        ("p50,p50,median", ["p50", "median"]),
        ([], []),
        ("none", []),
    ],
)
def test_quantile_specs(dggs_stream, gradient_tif, spec, names):
    df = dggs_stream.read_raster(gradient_tif, RES, quantiles=spec)
    assert df.columns[df.columns.index("wkb") + 1 :] == names
    lazy = dggs_stream.scan_raster(gradient_tif, RES, quantiles=spec).collect()
    assert lazy.columns == df.columns


def test_quantile_projection(dggs_stream, gradient_tif):
    full = dggs_stream.read_raster(gradient_tif, RES, quantiles="p90")
    lf = dggs_stream.scan_raster(gradient_tif, RES, quantiles="p90")
    assert_frames_close(lf.select("h3_index", "p90").collect(), full.select("h3_index", "p90"))
    assert_frames_close(lf.select("h3_index", "mean").collect(), full.select("h3_index", "mean"))
    stream = dggs_stream.RasterArrowStream(gradient_tif, RES, quantiles="p90", columns=["p90", "h3_index"])
    assert stream.to_polars().columns == ["p90", "h3_index"]


def test_arrow_schema_carries_quantile_columns(dggs_stream, gradient_tif):
    pa = pytest.importorskip("pyarrow")
    stream = dggs_stream.RasterArrowStream(gradient_tif, RES, quantiles="q1,q3")
    assert pa.schema(stream).names[-2:] == ["q1", "q3"]
    assert pa.table(stream).schema.names == pa.schema(stream).names


@pytest.mark.parametrize(
    "kwargs, error, match",
    [
        ({"quantiles": "p150"}, RuntimeError, "p150"),
        ({"quantiles": "p50", "categorical": True}, RuntimeError, "continuous scans only"),
        ({"quantiles": [True]}, TypeError, "quantiles entries must be str or float"),
    ],
)
def test_quantile_errors(dggs_stream, gradient_tif, kwargs, error, match):
    with pytest.raises(error, match=match):
        dggs_stream.RasterArrowStream(gradient_tif, RES, **kwargs).to_dict()


# -----------------------------------------------------------------------------
# remap
# -----------------------------------------------------------------------------


def remapped_counts(mapping):
    """Per cell, the sample count of each class after `mapping` (None drops the class)."""
    acc = defaultdict(lambda: defaultdict(float))
    for (c, r), cell in pixel_cells(48, 48, RES).items():
        target = mapping(class_value(c, r))
        if target is not None:
            acc[cell][target] += 1.0
    return {cell: dict(classes) for cell, classes in acc.items()}


@pytest.mark.parametrize(
    "remap",
    [
        {range(1, 3): 10, 3: 30, "else": None},
        "1..2: 10, 3: 30, else: null",
        "{1: 10, 2: 10, 3: 30, default: nodata}",
    ],
    ids=["mapping", "range-string", "braces"],
)
def test_remap_merges_and_drops_classes(dggs_stream, classes_tif, remap):
    df = dggs_stream.scan_raster(
        classes_tif, RES, categorical=True, format="long", remap=remap, transfer="assign_centers"
    ).collect()
    got = defaultdict(dict)
    for row in df.iter_rows(named=True):
        got[row["h3_index"]][row["category"]] = row["count"]
    expected = remapped_counts(lambda v: {1: 10, 2: 10, 3: 30}.get(v))
    assert dict(got) == expected


def test_remap_passes_unmatched_classes_through(dggs_stream, classes_tif):
    df = dggs_stream.read_raster(classes_tif, RES, categorical=True, format="long", remap={5: 4})
    assert set(df["category"].unique().to_list()) == {1, 2, 3, 4}


@pytest.mark.parametrize(
    "kwargs, error, match",
    [
        ({"remap": {1: 2}}, RuntimeError, "categorical scans only"),
        ({"remap": "1 2", "categorical": True}, RuntimeError, "missing ':' separator"),
        ({"remap": {1.5: 2}, "categorical": True}, TypeError, "remap keys must be int"),
        ({"remap": {1: "a"}, "categorical": True}, TypeError, "remap targets must be int or None"),
        ({"remap": {range(1, 9, 2): 1}, "categorical": True}, ValueError, "step 1"),
        ({"remap": {}, "categorical": True}, ValueError, "empty"),
    ],
)
def test_remap_errors(dggs_stream, gradient_tif, kwargs, error, match):
    with pytest.raises(error, match=match):
        dggs_stream.RasterArrowStream(gradient_tif, RES, **kwargs).to_dict()


# -----------------------------------------------------------------------------
# Explicit filters
# -----------------------------------------------------------------------------


@pytest.mark.parametrize(
    "kwargs, expr",
    [
        ({"min_count": 20}, pl.col("count") >= 20),
        ({"min_mean": 8.0}, pl.col("mean") >= 8.0),
        ({"max_mean": 8.0}, pl.col("mean") <= 8.0),
        ({"min_count": 10, "min_mean": 6, "max_mean": 11}, pl.col("count").ge(10) & pl.col("mean").is_between(6, 11)),
    ],
)
def test_continuous_filters_are_inclusive(dggs_stream, gradient_tif, kwargs, expr):
    full = dggs_stream.read_raster(gradient_tif, RES)
    got = dggs_stream.read_raster(gradient_tif, RES, **kwargs)
    expected = full.filter(expr)
    assert 0 < expected.height < full.height
    assert_frames_close(got, expected)


def test_categorical_min_count_uses_total_count(dggs_stream, classes_tif):
    full = dggs_stream.read_raster(classes_tif, RES, categorical=True)
    got = dggs_stream.read_raster(classes_tif, RES, categorical=True, min_count=20)
    assert sort(got).equals(sort(full.filter(pl.col("total_count") >= 20)))


@pytest.mark.parametrize(
    "kwargs, error, match",
    [
        ({"min_mean": 1.0, "categorical": True}, RuntimeError, "min_mean applies to continuous scans only"),
        ({"max_mean": 1.0, "categorical": True}, RuntimeError, "max_mean applies to continuous scans only"),
        ({"min_count": float("inf")}, ValueError, "min_count must be finite"),
        ({"min_mean": "3"}, TypeError, "min_mean must be a number"),
    ],
)
def test_filter_errors(dggs_stream, gradient_tif, kwargs, error, match):
    with pytest.raises(error, match=match):
        dggs_stream.RasterArrowStream(gradient_tif, RES, **kwargs).to_dict()


# -----------------------------------------------------------------------------
# Predicate pushdown
# -----------------------------------------------------------------------------


@pytest.mark.parametrize(
    "expr, pushed",
    [
        ((pl.col("count") > 10) & (pl.col("mean") <= 9), {"min_count": 10.0, "max_mean": 9.0}),
        (pl.col("mean").is_between(5, 8), {"min_mean": 5.0, "max_mean": 8.0}),
        (9 > pl.col("mean"), {"max_mean": 9.0}),
        (pl.col("mean") == 7.5, {"min_mean": 7.5, "max_mean": 7.5}),
        ((pl.col("count") >= 4) & (pl.col("count") >= 12), {"min_count": 12.0}),
        # OR, NOT-equal and comparisons on other columns push nothing.
        ((pl.col("count") > 10) | (pl.col("mean") < 3), {}),
        (pl.col("count") != 3, {}),
        (pl.col("sum") > 100, {}),
        # Polars before 1.22 drops this filter if the IO source sees it (a strict cast
        # cannot be handed down); `scan_raster` keeps it in Polars on those versions.
        (pl.col("count").cast(pl.Int64) > 10, {}),
    ],
)
def test_continuous_predicates(dggs_stream, gradient_tif, scans, expr, pushed):
    lf = dggs_stream.scan_raster(gradient_tif, RES)
    expected = lf.collect().filter(expr)
    scans.clear()
    got = lf.filter(expr).collect()
    assert_frames_close(got, expected)
    assert scans, "the IO source never opened a scan"
    want = pushed if PUSHDOWN else {}
    assert all(s["options"] == want for s in scans), scans


def test_pushdown_combines_with_explicit_filters(dggs_stream, gradient_tif, scans):
    lf = dggs_stream.scan_raster(gradient_tif, RES, min_count=15, max_mean=10)
    expected = dggs_stream.read_raster(gradient_tif, RES, min_count=15, max_mean=10).filter(
        (pl.col("count") > 5) & (pl.col("mean") < 12) & (pl.col("mean") > 6)
    )
    scans.clear()
    got = lf.filter((pl.col("count") > 5) & (pl.col("mean") < 12) & (pl.col("mean") > 6)).collect()
    assert sort(got).equals(sort(expected))
    assert {s["options"]["min_count"] for s in scans} == {15}
    assert {s["options"]["max_mean"] for s in scans} == {10}
    assert {s["options"].get("min_mean") for s in scans} == ({6.0} if PUSHDOWN else {None})


@pytest.mark.parametrize(
    "expr, resolutions",
    [
        (pl.col("resolution") == RES, [RES]),
        (pl.col("resolution") < RES, [8]),
        (pl.col("resolution") >= 8, MULTI),
        (pl.col("resolution").is_between(RES, 15), [RES]),
        ((pl.col("resolution") == 8) & (pl.col("count") > 50), [8]),
    ],
)
def test_resolution_predicates_narrow_the_scan(dggs_stream, gradient_tif, scans, expr, resolutions):
    lf = dggs_stream.scan_raster(gradient_tif, MULTI, transfer="assign_centers")
    expected = lf.collect().filter(expr)
    scans.clear()
    got = lf.filter(expr).collect()
    assert_frames_close(got, expected)
    want = resolutions if PUSHDOWN else MULTI
    assert scans and all(s["resolutions"] == want for s in scans), scans


def test_default_auto_keeps_resolution_predicate_in_polars(dggs_stream, gradient_tif, scans):
    # r8 (~700k m^2) overlays while r13 (~44 m^2) interpolates, so pushing `resolution == 13`
    # down into a default (`transfer="auto"`) scan would change the resolved mode.
    resolutions = [8, 13]
    lf = dggs_stream.scan_raster(gradient_tif, resolutions)
    expr = pl.col("resolution") == 13
    expected = lf.collect().filter(expr)
    scans.clear()
    got = lf.filter(expr).collect()
    assert_frames_close(got, expected)
    assert scans and all(s["resolutions"] == resolutions for s in scans), scans


def test_default_auto_narrows_resolutions_that_keep_its_mode(dggs_stream, gradient_tif, scans):
    # Resolutions 8 and 9 are both coarser than the pixels, so `auto` overlays with or
    # without resolution 8: the filter narrows the scan and the rows are unchanged.
    lf = dggs_stream.scan_raster(gradient_tif, MULTI)
    expr = pl.col("resolution") == RES
    expected = lf.collect().filter(expr)
    scans.clear()
    got = lf.filter(expr).collect()
    assert_frames_close(got, expected)
    want = [RES] if PUSHDOWN else MULTI
    assert scans and all(s["resolutions"] == want for s in scans), scans


def test_resolution_predicate_rejecting_every_resolution(dggs_stream, gradient_tif, scans):
    lf = dggs_stream.scan_raster(gradient_tif, MULTI)
    scans.clear()
    got = lf.filter(pl.col("resolution") == 12).collect()
    assert got.is_empty()
    assert dict(got.schema) == dict(lf.collect_schema() if hasattr(lf, "collect_schema") else lf.schema)
    if PUSHDOWN:
        assert scans == []


@pytest.mark.parametrize(
    "expr, pushed",
    [
        (pl.col("majority_fraction") > 0.5, {"min_majority_fraction": 0.5}),
        (pl.col("majority_fraction") >= 1.5, {"min_majority_fraction": 1.0}),
        (pl.col("majority_fraction") > -1, {}),
        (pl.col("total_count") >= 20, {"min_count": 20.0}),
        # `count` and `mean` are not columns of a categorical scan's cells.
        (pl.col("unique_classes") > 1, {}),
    ],
)
def test_categorical_wide_predicates(dggs_stream, classes_tif, scans, expr, pushed):
    lf = dggs_stream.scan_raster(classes_tif, RES, categorical=True)
    expected = lf.collect().filter(expr)
    scans.clear()
    got = lf.filter(expr).collect()
    assert sort(got).equals(sort(expected))
    want = pushed if PUSHDOWN else {}
    assert all(s["options"] == want for s in scans), scans


def test_categorical_long_count_is_per_class(dggs_stream, classes_tif, scans):
    """In the long layout `count` is one class's share of a cell, so it bounds nothing."""
    lf = dggs_stream.scan_raster(classes_tif, RES, categorical=True, format="long")
    expr = (pl.col("count") > 8) & (pl.col("total_count") > 10)
    expected = lf.collect().filter(expr)
    scans.clear()
    got = lf.filter(expr).collect()
    assert sort_cells(got).equals(sort_cells(expected))
    want = {"min_count": 10.0} if PUSHDOWN else {}
    assert all(s["options"] == want for s in scans), scans


def test_pushdown_with_row_limit(dggs_stream, gradient_tif):
    lf = dggs_stream.scan_raster(gradient_tif, RES)
    expr = pl.col("mean") > 9
    got = lf.filter(expr).head(5).collect()
    assert got.height == 5
    assert got.filter(~expr).is_empty()


@pytest.mark.parametrize("resolutions", [[16], [8, 16], [], "8,x"])
def test_resolution_pushdown_keeps_invalid_resolutions_an_error(dggs_stream, gradient_tif, resolutions):
    """A resolution filter must not hide an invalid `resolutions` argument."""
    lf = dggs_stream.scan_raster(gradient_tif, resolutions)
    # Polars wraps the native error in a ComputeError in some versions, not in others.
    with pytest.raises(Exception, match="Invalid resolutions"):
        lf.filter(pl.col("resolution") == 8).collect()


def test_pushdown_without_native_scan_options(dggs_stream, gradient_tif, scans, monkeypatch):
    """With a native library predating the `_v2` entry points, filters are applied by Polars
    only: no options are pushed, so the scan does not fail for lack of them."""
    monkeypatch.setattr(dggs_stream._scan, "_native_has_scan_options", lambda: False)
    lf = dggs_stream.scan_raster(gradient_tif, MULTI, transfer="assign_centers")
    expr = (pl.col("count") > 10) & (pl.col("mean") < 9) & (pl.col("resolution") == RES)
    expected = lf.collect().filter(expr)
    scans.clear()
    got = lf.filter(expr).collect()
    assert_frames_close(got, expected)
    # Narrowing the resolutions needs no new native entry point, so it still happens.
    want = [RES] if PUSHDOWN else MULTI
    assert scans and all(
        s["options"] == {"transfer": "assign_centers"} and s["resolutions"] == want for s in scans
    ), scans
