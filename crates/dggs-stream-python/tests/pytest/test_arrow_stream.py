"""`RasterArrowStream` (Arrow PyCapsule protocol) read by real PyArrow and Polars:
values against a direct per-pixel H3 reference, projection and limit, batches,
categorical wide/long, and errors raised as Python exceptions.
"""

from __future__ import annotations

import pytest

pl = pytest.importorskip("polars")
pa = pytest.importorskip("pyarrow")

from conftest import RES, frame, sort  # noqa: E402

KEY = ["h3_index", "mean", "count"]


def semi(df, keys):
    """Rows of `df` whose `h3_index` appears in `keys`."""
    return df.join(keys.select("h3_index"), on="h3_index", how="semi")


def test_values_match_direct_h3_reference(dggs_stream, gradient_tif, gradient_expected):
    df = sort(frame(pa.table(dggs_stream.RasterArrowStream(gradient_tif, RES, transfer="assign_centers"))))
    assert df.height == len(gradient_expected)
    assert df["resolution"].unique().to_list() == [RES]
    for row in df.iter_rows(named=True):
        want = gradient_expected[row["h3_index"]]
        assert row["count"] == want["count"]
        assert row["sum"] == want["sum"]
        assert row["min"] == want["min"] and row["max"] == want["max"]
        assert row["mean"] == pytest.approx(want["mean"], rel=1e-12)
    assert df["h3_hex"].to_list() == [format(c, "x") for c in df["h3_index"]]


def test_polars_from_arrow_equals_pyarrow_table(dggs_stream, gradient_tif, eager):
    stream = dggs_stream.RasterArrowStream(gradient_tif, RES)
    try:
        df = frame(stream)
    except TypeError:
        pytest.skip(f"polars {pl.__version__} from_arrow does not accept __arrow_c_stream__")
    assert sort(df).equals(eager)
    # Every `__arrow_c_stream__` call is a fresh scan.
    assert sort(frame(stream)).equals(eager)


def test_to_polars_and_read_raster_equal_pyarrow_table(dggs_stream, gradient_tif, eager):
    assert sort(dggs_stream.RasterArrowStream(gradient_tif, RES).to_polars()).equals(eager)
    assert sort(dggs_stream.read_raster(gradient_tif, RES)).equals(eager)


def test_pyarrow_table_types(dggs_stream, gradient_tif):
    table = dggs_stream.RasterArrowStream(gradient_tif, RES).to_pyarrow()
    assert table.schema.field("h3_index").type == pa.uint64()
    assert table.schema.field("h3_hex").type in (pa.string(), pa.large_string())
    assert table.schema.field("count").type == pa.float64()
    assert table.schema.field("wkb").type in (pa.binary(), pa.large_binary())


def test_arrow_schema_capsule_matches_stream(dggs_stream, gradient_tif):
    stream = dggs_stream.RasterArrowStream(gradient_tif, RES, columns=KEY)
    schema = pa.schema(stream)
    assert schema.names == KEY
    assert schema.equals(pa.table(stream).schema)


def test_projection_and_limit(dggs_stream, gradient_tif, eager):
    table = pa.table(dggs_stream.RasterArrowStream(gradient_tif, RES, columns=KEY))
    assert table.column_names == KEY
    assert sort(frame(table)).equals(eager.select(KEY))

    table = pa.table(dggs_stream.RasterArrowStream(gradient_tif, RES, columns=KEY, limit=3))
    assert table.column_names == KEY and table.num_rows == 3
    out = frame(table)
    assert sort(out).equals(semi(eager, out).select(KEY))


def test_iter_batches_concatenate_to_full_scan(dggs_stream, gradient_tif, eager):
    batches = list(dggs_stream.RasterArrowStream(gradient_tif, RES).iter_batches(batch_size=7))
    assert len(batches) > 1 and all(b.height <= 7 for b in batches)
    assert sort(pl.concat(batches)).equals(eager)


def test_categorical_long_matches_reference(dggs_stream, classes_tif, classes_expected):
    stream = dggs_stream.RasterArrowStream(
        classes_tif, RES, categorical=True, format="long", transfer="assign_centers"
    )
    out = frame(pa.table(stream))
    got = {(r["h3_index"], r["category"]): r for r in out.iter_rows(named=True)}
    want = {
        (cell, cls): (n, sum(classes.values()))
        for cell, classes in classes_expected.items()
        for cls, n in classes.items()
    }
    assert set(got) == set(want)
    for key, (n, total) in want.items():
        assert got[key]["count"] == n
        assert got[key]["total_count"] == total
        assert got[key]["fraction"] == pytest.approx(n / total)


def test_categorical_wide_matches_reference(dggs_stream, classes_tif, classes_expected):
    out = frame(
        pa.table(
            dggs_stream.RasterArrowStream(
                classes_tif, RES, categorical=True, transfer="assign_centers"
            )
        )
    )
    assert out.height == len(classes_expected)
    for row in out.iter_rows(named=True):
        classes = classes_expected[row["h3_index"]]
        total = sum(classes.values())
        top = max(classes.values())
        assert row["majority_count"] == top
        assert classes[row["majority_class"]] == top
        assert row["unique_classes"] == len(classes)
        assert row["total_count"] == total
        assert row["majority_fraction"] == pytest.approx(top / total)


def test_missing_file_raises(dggs_stream, tmp_path):
    missing = tmp_path / "missing.tif"
    with pytest.raises(RuntimeError):
        pa.table(dggs_stream.RasterArrowStream(missing, RES))
    with pytest.raises(RuntimeError):
        dggs_stream.RasterArrowStream(missing, RES).to_polars()
    with pytest.raises(RuntimeError):
        list(dggs_stream.RasterArrowStream(missing, RES).iter_batches())


def test_unknown_column_raises(dggs_stream, gradient_tif):
    with pytest.raises(RuntimeError, match="nope"):
        pa.table(dggs_stream.RasterArrowStream(gradient_tif, RES, columns=["h3_index", "nope"]))
    with pytest.raises(RuntimeError, match="nope"):
        pa.schema(dggs_stream.RasterArrowStream(gradient_tif, RES, columns=["nope"]))


def test_bad_input_raises(dggs_stream, gradient_tif, tmp_path):
    not_tiff = tmp_path / "not_a.tif"
    not_tiff.write_bytes(b"definitely not a TIFF")
    with pytest.raises(RuntimeError):
        pa.table(dggs_stream.RasterArrowStream(not_tiff, RES))
    # A bbox that misses the raster is an error, with or without area weighting.
    for options in ({}, {"ground_area": True}):
        with pytest.raises(RuntimeError, match="bounding box"):
            pa.table(
                dggs_stream.RasterArrowStream(gradient_tif, RES, bbox=[5, 5, 6, 6], **options)
            )
    for bbox in ["1,2,3", "x,y,z,w", [1, 2, 3]]:
        with pytest.raises(RuntimeError, match="Invalid bbox"):
            pa.table(dggs_stream.RasterArrowStream(gradient_tif, RES, bbox=bbox))
    for res in [99, "abc", [8, 16], "", []]:
        with pytest.raises(RuntimeError, match="Invalid resolutions"):
            pa.table(dggs_stream.RasterArrowStream(gradient_tif, res))
    with pytest.raises(RuntimeError, match="Invalid format"):
        pa.table(
            dggs_stream.RasterArrowStream(gradient_tif, RES, categorical=True, format="tall")
        )
