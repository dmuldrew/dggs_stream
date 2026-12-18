"""`kind=`: one option, shared with DuckDB's `raster_to_cells`, for what a raster holds."""

from __future__ import annotations

from pathlib import Path

import pytest

from conftest import RES, class_value, write_geotiff


def table(stream):
    # to_polars() works on every supported Polars; pl.from_arrow(stream) needs 1.x newer
    # than the declared minimum.
    df = stream.to_polars()
    return df.sort(df.columns[0])


def test_kind_matches_the_categorical_flag(dggs_stream, classes_tif, gradient_tif):
    pl = pytest.importorskip("polars")
    by_kind = dggs_stream.RasterArrowStream(classes_tif, RES, kind="categorical")
    by_flag = dggs_stream.RasterArrowStream(classes_tif, RES, categorical=True)
    assert by_kind.categorical and by_flag.categorical
    assert table(by_kind).equals(table(by_flag))
    assert not dggs_stream.RasterArrowStream(gradient_tif, RES, kind="Continuous").categorical
    # Polars < 1.4 has no IO-source plugins, so scan_raster returns the stream there.
    scan = dggs_stream.scan_raster(classes_tif, RES, kind="categorical")
    out = scan.collect() if isinstance(scan, pl.LazyFrame) else scan.to_polars()
    assert "majority_class" in out.columns


def test_raster_to_cells_is_read_raster(dggs_stream, gradient_tif):
    pytest.importorskip("polars")
    assert dggs_stream.raster_to_cells is dggs_stream.read_raster
    df = dggs_stream.raster_to_cells(gradient_tif, RES, kind="continuous")
    assert {"h3_index", "mean", "count"} <= set(df.columns)


def test_auto_reads_the_header(dggs_stream, gradient_tif, tmp_path: Path):
    assert not dggs_stream.RasterArrowStream(gradient_tif, RES, kind="auto").categorical
    palette = tmp_path / "palette.tif"
    write_geotiff(palette, 16, 16, class_value, dtype="u8", photometric=3)
    assert dggs_stream.RasterArrowStream(palette, RES, kind="auto").categorical
    plain = tmp_path / "plain.tif"
    write_geotiff(plain, 16, 16, class_value, dtype="u8")
    with pytest.raises(ValueError, match="kind = 'continuous' or kind = 'categorical'"):
        dggs_stream.RasterArrowStream(plain, RES, kind="auto")


@pytest.mark.parametrize(
    "kind, options, message",
    [
        ("continuous", {"remap": "1=2"}, "remap applies only to kind = 'categorical'"),
        ("continuous", {"format": "long"}, "format applies only to kind = 'categorical'"),
        ("categorical", {"quantiles": "p50"}, "quantiles applies only to kind = 'continuous'"),
        ("categorical", {"formula": "ndvi"}, "formula applies only to kind = 'continuous'"),
        ("continuous", {"histogram": "values"}, "histogram applies only"),
    ],
)
def test_kind_refuses_options_of_the_other_kind(dggs_stream, gradient_tif, kind, options, message):
    with pytest.raises(ValueError, match=message):
        dggs_stream.RasterArrowStream(gradient_tif, RES, kind=kind, **options)
    with pytest.raises(ValueError, match=message):
        dggs_stream.scan_raster(gradient_tif, RES, kind=kind, **options)


def test_kind_errors(dggs_stream, gradient_tif):
    with pytest.raises(ValueError, match="'continuous', 'categorical' or 'auto'"):
        dggs_stream.RasterArrowStream(gradient_tif, RES, kind="classes")
    with pytest.raises(ValueError, match="contradicts"):
        dggs_stream.RasterArrowStream(gradient_tif, RES, kind="continuous", categorical=True)
    with pytest.raises(TypeError, match="pass formula alone"):
        dggs_stream.RasterArrowStream(gradient_tif, RES, formula="ndvi", spectral_formula="nbr")


def test_new_execution_options_are_accepted(dggs_stream, gradient_tif):
    pytest.importorskip("polars")
    base = table(dggs_stream.RasterArrowStream(gradient_tif, RES))
    tuned = table(
        dggs_stream.RasterArrowStream(
            gradient_tif, RES, workers=2, decode_workers=1, fetch_workers=2, scale_offset=False
        )
    )
    assert tuned.equals(base)
    with pytest.raises(RuntimeError, match="workers must be a positive integer"):
        dggs_stream.RasterArrowStream(gradient_tif, RES, workers=0).to_polars()


def test_exporters_take_kind(dggs_stream, classes_tif, tmp_path: Path):
    pl = pytest.importorskip("polars")
    out = tmp_path / "classes.parquet"
    assert dggs_stream.raster_to_parquet(classes_tif, out, RES, kind="categorical") > 0
    assert "majority_class" in pl.read_parquet(out).columns
