"""Samples dropped by failed coordinate transforms: lenient scans warn once the scan
completes, and `strict_transforms=True` raises instead of returning partial results.
"""

from __future__ import annotations

import warnings

import pytest

from conftest import write_geotiff

pl = pytest.importorskip("polars")
pytest.importorskip("pyarrow")


@pytest.fixture(scope="module")
def past_pole_tif(tmp_path_factory):
    # 10 x 20 one-degree pixels from 95N: the top 5 rows (50 pixels) lie beyond the pole.
    path = tmp_path_factory.mktemp("rasters") / "past_pole.tif"
    write_geotiff(path, 10, 20, lambda c, r: 3.0, origin=(0.0, 95.0), pixel=1.0)
    return path


def test_lenient_scans_warn_with_the_count(dggs_stream, past_pole_tif):
    stream = dggs_stream.RasterArrowStream(past_pole_tif, 3, transfer="assign_centers")
    with pytest.warns(RuntimeWarning, match=r"50 valid sample\(s\) were dropped"):
        frames = list(stream.iter_batches())
    assert sum(df.height for df in frames) > 0

    with pytest.warns(RuntimeWarning, match=r"50 valid sample\(s\)"):
        assert stream.to_dict()["h3_index"]

    lazy = dggs_stream.scan_raster(past_pole_tif, 3, transfer="assign_centers")
    if isinstance(lazy, pl.LazyFrame):
        with pytest.warns(RuntimeWarning, match=r"50 valid sample\(s\)"):
            assert lazy.collect().height > 0


def test_warnings_as_errors_still_free_the_result(dggs_stream, past_pole_tif, monkeypatch):
    lib = dggs_stream._native._get_lib()
    freed = []
    real_free = lib.dggs_stream_py_free_string

    def recording_free(ptr):
        freed.append(ptr)
        real_free(ptr)

    monkeypatch.setattr(lib, "dggs_stream_py_free_string", recording_free)
    with warnings.catch_warnings():
        warnings.simplefilter("error", RuntimeWarning)
        with pytest.raises(RuntimeWarning, match=r"50 valid sample\(s\)"):
            dggs_stream.RasterArrowStream(past_pole_tif, 3, transfer="assign_centers").to_dict()
    assert len(freed) == 1


def test_valid_rasters_do_not_warn(dggs_stream, gradient_tif):
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        list(dggs_stream.RasterArrowStream(gradient_tif, 9).iter_batches())
        dggs_stream.RasterArrowStream(gradient_tif, 9, strict_transforms=True).to_polars()


def test_strict_scans_raise(dggs_stream, past_pole_tif):
    stream = dggs_stream.RasterArrowStream(past_pole_tif, 3, strict_transforms=True)
    with pytest.raises(Exception, match="strict_transforms"):
        list(stream.iter_batches())
    with pytest.raises(Exception, match="strict_transforms"):
        stream.to_dict()
    with pytest.raises(Exception, match="strict_transforms"):
        stream.to_polars()
    with pytest.raises(Exception, match="strict_transforms"):
        dggs_stream.read_raster(past_pole_tif, 3, strict_transforms=True)

    lazy = dggs_stream.scan_raster(past_pole_tif, 3, strict_transforms=True)
    if isinstance(lazy, pl.LazyFrame):
        with pytest.raises(Exception, match="strict_transforms"):
            lazy.collect()


# PyArrow raises the stream's error and then drops the capsule while that exception is
# still propagating. A capsule destructor that disturbs the pending exception turns it
# into `SystemError: ... returned NULL without setting an exception`.
@pytest.mark.filterwarnings("error::pytest.PytestUnraisableExceptionWarning")
def test_stream_errors_survive_pyarrow_dropping_the_capsule(dggs_stream, past_pole_tif):
    import pyarrow as pa

    stream = dggs_stream.RasterArrowStream(past_pole_tif, 3, strict_transforms=True)
    with pytest.raises(OSError, match="strict_transforms"):
        pa.table(stream)
    if hasattr(pa.RecordBatchReader, "from_stream"):
        with pytest.raises(OSError, match="strict_transforms"):
            pa.RecordBatchReader.from_stream(stream).read_all()

    # Capsules nobody consumes are destroyed without complaint.
    del stream
    for _ in range(3):
        fresh = dggs_stream.RasterArrowStream(past_pole_tif, 3)
        fresh.__arrow_c_stream__()
        fresh.__arrow_c_schema__()
