"""Partitioned scans (`plan_partitions`, `RasterArrowStream(partition=...)`,
`merge_partials`) produce exactly the cells and values of one unpartitioned scan.
"""

from __future__ import annotations

import json

import pytest

pa = pytest.importorskip("pyarrow")
pc = pytest.importorskip("pyarrow.compute")

from conftest import class_value, gradient_value, write_geotiff  # noqa: E402

RESOLUTIONS = [8, 9]
MERGE_OPTIONS = (
    "quantiles",
    "min_count",
    "min_mean",
    "max_mean",
    "min_majority_fraction",
    "ground_area",
    "decimals",
)


@pytest.fixture(scope="module")
def striped_gradient(tmp_path_factory):
    path = tmp_path_factory.mktemp("partitions") / "gradient.tif"
    write_geotiff(path, 160, 120, gradient_value, rows_per_strip=8)  # 15 strips
    return path


@pytest.fixture(scope="module")
def striped_classes(tmp_path_factory):
    path = tmp_path_factory.mktemp("partitions") / "classes.tif"
    write_geotiff(path, 160, 120, class_value, dtype="u8", rows_per_strip=8)
    return path


def sort(table):
    return table.sort_by([("resolution", "ascending"), ("h3_index", "ascending")])


def run_partitioned(dggs_stream, path, target_chunks, **kwargs):
    """Scan every partition, merge the partial rows, and return all final rows."""
    plan = dggs_stream.plan_partitions(path, target_chunks=target_chunks)
    finals, partials = [], []
    for spec in plan:
        table = pa.table(dggs_stream.RasterArrowStream(path, RESOLUTIONS, partition=spec, **kwargs))
        assert table.column_names[-1] == dggs_stream.PARTIAL_STATE_COLUMN
        is_partial = pc.is_valid(table.column(dggs_stream.PARTIAL_STATE_COLUMN))
        finals.append(table.filter(pc.invert(is_partial)).drop([dggs_stream.PARTIAL_STATE_COLUMN]))
        partials.append(table.filter(is_partial))
    # The merge must see the scans' cell options; the pixel options (remap, band, ...) are
    # already applied to the partial states.
    merge_options = {k: kwargs[k] for k in MERGE_OPTIONS if k in kwargs}
    merged = dggs_stream.merge_partials(
        partials,
        categorical=kwargs.get("categorical", False),
        columns=kwargs.get("columns"),
        **merge_options,
    )
    combined = sort(pa.concat_tables(finals + [merged]))
    return combined, len(plan), sum(p.num_rows for p in partials)


def assert_tables_match(single, combined):
    assert combined.column_names == single.column_names
    assert combined.num_rows == single.num_rows
    keys = list(zip(single["resolution"].to_pylist(), single["h3_index"].to_pylist()))
    assert len(set(keys)) == len(keys)
    assert list(zip(combined["resolution"].to_pylist(), combined["h3_index"].to_pylist())) == keys
    for name in single.column_names:
        a, b = single[name].to_pylist(), combined[name].to_pylist()
        if pa.types.is_floating(single.schema.field(name).type):
            assert b == pytest.approx(a, rel=1e-9, abs=1e-12, nan_ok=True), name
        elif name == "histogram":
            assert [json.loads(x) for x in b] == [json.loads(x) for x in a], name
        else:
            assert b == a, name


@pytest.mark.parametrize("target_chunks", [1, 4, 1000])
def test_continuous_partitions_match_single_scan(dggs_stream, striped_gradient, target_chunks):
    single = sort(pa.table(dggs_stream.RasterArrowStream(striped_gradient, RESOLUTIONS)))
    combined, partitions, partials = run_partitioned(dggs_stream, striped_gradient, target_chunks)
    assert_tables_match(single, combined)
    assert (partials > 0) == (partitions > 1)


def test_categorical_partitions_match_single_scan(dggs_stream, striped_classes):
    single = sort(pa.table(dggs_stream.RasterArrowStream(striped_classes, RESOLUTIONS, categorical=True)))
    combined, partitions, _ = run_partitioned(dggs_stream, striped_classes, 3, categorical=True)
    assert partitions > 1
    assert_tables_match(single, combined)


def test_projection_carries_through_the_merge(dggs_stream, striped_gradient):
    columns = ["h3_index", "resolution", "mean", "count"]
    single = sort(pa.table(dggs_stream.RasterArrowStream(striped_gradient, RESOLUTIONS, columns=columns)))
    combined, _, _ = run_partitioned(dggs_stream, striped_gradient, 4, columns=columns)
    assert_tables_match(single, combined)


def test_merge_accepts_spark_style_types_and_inputs(dggs_stream, striped_gradient):
    """Spark has no unsigned types: h3_index arrives as int64 and resolution as int16."""
    spec = dggs_stream.plan_partitions(striped_gradient, target_chunks=4)[1]
    table = pa.table(dggs_stream.RasterArrowStream(striped_gradient, RESOLUTIONS, partition=spec))
    partial = table.filter(pc.is_valid(table.column("partial_state")))
    assert partial.num_rows > 0
    spark_like = pa.table(
        {
            "h3_index": partial["h3_index"].cast(pa.int64()),
            "resolution": partial["resolution"].cast(pa.int16()),
            "partial_state": partial["partial_state"].cast(pa.large_binary()),
        }
    )
    expected = dggs_stream.merge_partials(partial)
    for data in (spark_like, spark_like.to_batches(), spark_like.to_batches()[0]):
        assert dggs_stream.merge_partials(data).equals(expected)
    assert dggs_stream.merge_partials([]).num_rows == 0


def test_batches_and_dict_output(dggs_stream, striped_gradient):
    pytest.importorskip("polars")
    spec = dggs_stream.plan_partitions(striped_gradient, target_chunks=4)[0]
    stream = dggs_stream.RasterArrowStream(striped_gradient, RESOLUTIONS, partition=spec)
    rows = sum(df.height for df in stream.iter_batches(64))
    as_dict = stream.to_dict()
    assert rows == len(as_dict["h3_index"]) == pa.table(stream).num_rows
    assert "partial_state" in as_dict
    assert pa.schema(stream).names[-1] == "partial_state"


def test_merge_accepts_the_scans_columns_including_partial_state(dggs_stream, striped_gradient):
    columns = ["h3_index", "resolution", "mean", "partial_state"]
    spec = dggs_stream.plan_partitions(striped_gradient, target_chunks=4)[1]
    table = pa.table(dggs_stream.RasterArrowStream(striped_gradient, RESOLUTIONS, columns=columns, partition=spec))
    assert table.column_names == columns
    partial = table.filter(pc.is_valid(table.column("partial_state")))
    merged = dggs_stream.merge_partials(partial, columns=columns)
    assert merged.column_names == ["h3_index", "resolution", "mean"]
    assert merged.num_rows > 0


def test_partitioned_to_dict_warns_about_dropped_samples(dggs_stream, tmp_path):
    # 10 x 20 one-degree pixels from 95N: the top 5 rows (50 pixels) lie beyond the pole.
    path = tmp_path / "past_pole.tif"
    write_geotiff(path, 10, 20, lambda c, r: 3.0, origin=(0.0, 95.0), pixel=1.0, rows_per_strip=4)
    spec = dggs_stream.plan_partitions(path, target_chunks=100)[0]
    stream = dggs_stream.RasterArrowStream(path, 3, partition=spec)
    with pytest.warns(RuntimeWarning, match=r"50 valid sample\(s\) were dropped"):
        result = stream.to_dict()
    assert len(result["h3_index"]) > 0 and "partial_state" in result


def test_misuse_raises(dggs_stream, striped_gradient, striped_classes, tmp_path):
    spec = dggs_stream.plan_partitions(striped_gradient, target_chunks=4)[0]
    stream = dggs_stream.RasterArrowStream
    with pytest.raises(RuntimeError, match="limit"):
        pa.table(stream(striped_gradient, 9, partition=spec, limit=5))
    with pytest.raises(RuntimeError, match="h3_index"):
        pa.table(stream(striped_gradient, 9, partition=spec, columns=["mean"]))
    with pytest.raises(RuntimeError, match="wide"):
        pa.table(stream(striped_classes, 9, partition=spec, categorical=True, format="long"))
    # The spec identifies the chunk layout: a raster with another layout refuses it.
    other = tmp_path / "other.tif"
    write_geotiff(other, 160, 121, gradient_value, rows_per_strip=8)
    with pytest.raises(RuntimeError, match="different mosaic"):
        pa.table(stream(other, 9, partition=spec))
    with pytest.raises(RuntimeError, match="target_chunks"):
        dggs_stream.plan_partitions(striped_gradient, target_chunks=0)

    table = pa.table(stream(striped_gradient, 9, partition=spec))
    with pytest.raises(ValueError, match="only partial rows"):
        dggs_stream.merge_partials(table)  # includes final rows
    with pytest.raises(ValueError, match="missing"):
        dggs_stream.merge_partials(table.drop(["partial_state"]))


@pytest.mark.parametrize("target_chunks", [1, 4, 1000])
@pytest.mark.parametrize(
    "options",
    [
        {},
        {"min_count": 30.0, "min_mean": 6.0, "max_mean": 12.0, "decimals": 3},
        {"columns": ["area_weighted_mean", "h3_index", "resolution", "pixel_count", "wkb"]},
    ],
    ids=["plain", "filters-decimals", "projection"],
)
def test_ground_area_partitions_match_single_scan(
    dggs_stream, striped_gradient, target_chunks, options
):
    options = dict(options, ground_area=True)
    single = sort(pa.table(dggs_stream.RasterArrowStream(striped_gradient, RESOLUTIONS, **options)))
    assert "pixel_count" in single.column_names
    combined, partitions, partials = run_partitioned(
        dggs_stream, striped_gradient, target_chunks, **options
    )
    assert single.num_rows > 20
    assert_tables_match(single, combined)
    assert (partials > 0) == (partitions > 1)


def test_ground_area_partition_misuse_raises(dggs_stream, striped_gradient):
    spec = dggs_stream.plan_partitions(striped_gradient, target_chunks=4)[0]
    stream = dggs_stream.RasterArrowStream
    with pytest.raises(RuntimeError, match="center assignment"):
        pa.table(stream(striped_gradient, 9, partition=spec, ground_area=True, transfer="overlay"))
    with pytest.raises(RuntimeError, match="limit"):
        pa.table(stream(striped_gradient, 9, partition=spec, ground_area=True, limit=3))
    with pytest.raises(RuntimeError, match="resolution"):
        pa.table(stream(striped_gradient, 9, partition=spec, ground_area=True, columns=["h3_index"]))
    plan = dggs_stream.plan_partitions(striped_gradient, target_chunks=1)
    tables = [pa.table(stream(striped_gradient, 9, partition=s, ground_area=True)) for s in plan]
    partials = pa.concat_tables(t.filter(pc.is_valid(t.column("partial_state"))) for t in tables)
    assert partials.num_rows > 0
    # Ground-area states are not continuous states.
    with pytest.raises(RuntimeError):
        dggs_stream.merge_partials(partials, categorical=False, ground_area=False)
    with pytest.raises(RuntimeError):
        dggs_stream.merge_partials(partials, ground_area=True, categorical=True)
    merged = dggs_stream.merge_partials(partials, ground_area=True)
    assert "area_weighted_mean" in merged.column_names
    empty = dggs_stream.merge_partials([], ground_area=True, columns=["h3_index", "pixel_count"])
    assert empty.num_rows == 0
    assert empty.column_names == ["h3_index", "pixel_count"]


def boundary_partials(dggs_stream, path, **kwargs):
    """The partial rows of every partition of a scan, in one table."""
    plan = dggs_stream.plan_partitions(path, target_chunks=1)
    assert len(plan) > 1
    tables = [pa.table(dggs_stream.RasterArrowStream(path, RESOLUTIONS, partition=s, **kwargs)) for s in plan]
    partials = pa.concat_tables(t.filter(pc.is_valid(t.column("partial_state"))) for t in tables)
    assert partials.num_rows > 0
    return partials


def test_merge_infers_the_kind_from_the_states(dggs_stream, striped_gradient, striped_classes):
    kinds = {
        "continuous": (striped_gradient, {}),
        "categorical": (striped_classes, {"categorical": True}),
        "ground_area": (striped_gradient, {"ground_area": True}),
        "overlay": (striped_gradient, {"transfer": "overlay"}),
    }
    partials = {}
    for name, (path, options) in kinds.items():
        rows = boundary_partials(dggs_stream, path, **options)
        partials[name] = rows
        state = rows.column("partial_state")[0].as_py()
        expected = "continuous" if name == "overlay" else name
        assert dggs_stream.partial_state_kind(state) == expected
        assert dggs_stream.partial_state_kind(memoryview(state)) == expected
        merge_options = {k: v for k, v in options.items() if k != "transfer"}
        explicit = dggs_stream.merge_partials(rows, **merge_options)
        # Only the keys and the states: nothing but the states says which kind they are.
        keys = rows.select(["resolution", "h3_index", "partial_state"])
        inferred = dggs_stream.merge_partials(keys)
        assert inferred.equals(explicit), name
        # Spark's signed types and one chunk per partition.
        spark = pa.Table.from_batches(
            [b.cast(pa.schema([("resolution", pa.int16()), ("h3_index", pa.int64()), ("partial_state", pa.binary())]), safe=False)
             for b in keys.to_batches(max_chunksize=7)]
        )
        assert dggs_stream.merge_partials(spark).equals(explicit), name

    # Explicit options are authoritative: an omitted flag is inferred, a given one stands.
    assert dggs_stream.merge_partials(partials["categorical"], ground_area=False).equals(
        dggs_stream.merge_partials(partials["categorical"], categorical=True)
    )
    assert dggs_stream.merge_partials(partials["ground_area"], categorical=False).equals(
        dggs_stream.merge_partials(partials["ground_area"], ground_area=True)
    )
    for name in ("categorical", "ground_area"):
        with pytest.raises(RuntimeError, match="state kind"):
            dggs_stream.merge_partials(partials[name], categorical=False, ground_area=False)
    with pytest.raises(RuntimeError, match="state kind"):
        dggs_stream.merge_partials(partials["continuous"], categorical=True)

    # Mixed kinds fail whichever comes first.
    keys = ["resolution", "h3_index", "partial_state"]
    for first, second in [
        ("continuous", "categorical"),
        ("categorical", "ground_area"),
        ("ground_area", "continuous"),
        ("overlay", "continuous"),
        ("continuous", "overlay"),
    ]:
        mixed = pa.concat_tables([partials[first].select(keys), partials[second].select(keys)])
        with pytest.raises(RuntimeError, match="partial state"):
            dggs_stream.merge_partials(mixed)

    # Malformed states fail, natively validated.
    with pytest.raises(RuntimeError, match="DGGP prefix"):
        dggs_stream.partial_state_kind(b"junk")
    with pytest.raises(RuntimeError, match="truncated header"):
        dggs_stream.partial_state_kind(b"DGGP\x02")
    with pytest.raises(RuntimeError, match="unsupported version"):
        dggs_stream.partial_state_kind(b"DGGP\x01\x01")
    with pytest.raises(RuntimeError, match="unknown state kind 7"):
        dggs_stream.partial_state_kind(b"DGGP\x02\x07")
    with pytest.raises(RuntimeError, match="DGGP prefix"):
        dggs_stream.partial_state_kind(b"")
    junk = pa.table(
        {
            "resolution": pa.array([9], pa.uint8()),
            "h3_index": pa.array([partials["continuous"]["h3_index"][0].as_py()], pa.uint64()),
            "partial_state": pa.array([b"junk"], pa.binary()),
        },
        schema=partials["continuous"].select(keys).schema,
    )
    with pytest.raises(RuntimeError, match="DGGP prefix"):
        dggs_stream.merge_partials(junk)
    with pytest.raises(RuntimeError, match="DGGP prefix"):
        dggs_stream.merge_partials(pa.concat_tables([junk, partials["continuous"].select(keys)]))
    # A null first state is skipped; nulls still fail the merge.
    with_null = pa.concat_tables(
        [junk.set_column(2, "partial_state", pa.array([None], pa.binary())), partials["categorical"].select(keys)]
    )
    with pytest.raises(ValueError, match="only partial rows"):
        dggs_stream.merge_partials(with_null)
    # No rows: nothing to infer, an empty continuous table.
    assert dggs_stream.merge_partials([]).num_rows == 0


@pytest.mark.parametrize(
    "options",
    [
        {"quantiles": "p10,median,iqr"},
        {"min_count": 30.0, "min_mean": 6.0, "max_mean": 12.0},
        {"quantiles": [0.9], "min_count": 20.0, "columns": ["h3_index", "resolution", "p90"]},
    ],
    ids=["quantiles", "filters", "quantiles-filters-projection"],
)
def test_continuous_options_survive_the_merge(dggs_stream, striped_gradient, options):
    single = sort(pa.table(dggs_stream.RasterArrowStream(striped_gradient, RESOLUTIONS, **options)))
    combined, partitions, partials = run_partitioned(dggs_stream, striped_gradient, 4, **options)
    assert partitions > 1 and partials > 0
    assert_tables_match(single, combined)


@pytest.mark.parametrize(
    "options",
    [{"min_majority_fraction": 0.6}, {"remap": {1: 10, 2: 10, "else": None}}, {"min_count": 40.0}],
    ids=["majority", "remap", "min_count"],
)
def test_categorical_options_survive_the_merge(dggs_stream, striped_classes, options):
    single = sort(
        pa.table(
            dggs_stream.RasterArrowStream(striped_classes, RESOLUTIONS, categorical=True, **options)
        )
    )
    combined, partitions, partials = run_partitioned(
        dggs_stream, striped_classes, 3, categorical=True, **options
    )
    assert partitions > 1 and partials > 0
    assert_tables_match(single, combined)


def test_merge_without_the_scans_filters_keeps_merged_cells(dggs_stream, striped_gradient):
    """The filters are applied to merged cells only when passed to `merge_partials` too."""
    plan = dggs_stream.plan_partitions(striped_gradient, target_chunks=4)
    partials = []
    for spec in plan:
        table = pa.table(
            dggs_stream.RasterArrowStream(striped_gradient, RESOLUTIONS, partition=spec, min_count=1e9)
        )
        partials.append(table.filter(pc.is_valid(table.column(dggs_stream.PARTIAL_STATE_COLUMN))))
        # No interior cell has a billion samples.
        assert table.filter(pc.is_null(table.column(dggs_stream.PARTIAL_STATE_COLUMN))).num_rows == 0
    assert dggs_stream.merge_partials(partials, min_count=1e9).num_rows == 0
    assert dggs_stream.merge_partials(partials).num_rows > 0


@pytest.mark.parametrize("threshold,keep", [(0.65, True), (0.68, False)])
def test_overlay_merges_nodata_coverage_across_three_strips(dggs_stream, tmp_path, threshold, keep):
    path = tmp_path / "three-strips.tif"
    write_geotiff(path, 4, 3, lambda c, r: (2, -999, 8)[r], pixel=0.000001, rows_per_strip=1)
    options = dict(transfer="overlay", nodata=-999, valid_coverage_threshold=threshold,
                   min_count=7, columns=["resolution", "h3_index", "count", "sum", "mean"])
    scan = dggs_stream.RasterArrowStream
    serial = pa.table(scan(path, 8, **options))
    specs = dggs_stream.plan_partitions(path, target_chunks=1)
    assert len(specs) == 3
    parts = [pa.table(scan(path, 8, partition=spec, **options)) for spec in specs]
    assert all(part.num_rows == 1 and part["partial_state"].null_count == 0 for part in parts)
    assert sorted(part["count"][0].as_py() for part in parts) == pytest.approx([0, 4, 4])
    merged = dggs_stream.merge_partials(parts[::-1], columns=options["columns"], min_count=7)
    assert_tables_match(serial, merged)
    assert merged.num_rows == int(keep)
    if keep:
        assert [merged[name][0].as_py() for name in ("count", "sum", "mean")] == pytest.approx([8, 40, 5])


def test_partitioned_overlay_fractional_edges(dggs_stream, striped_gradient):
    options = dict(transfer="overlay", columns=["resolution", "h3_index", "count", "sum", "mean"])
    serial = sort(pa.table(dggs_stream.RasterArrowStream(striped_gradient, RESOLUTIONS, **options)))
    merged, partitions, partials = run_partitioned(dggs_stream, striped_gradient, 4, **options)
    assert partitions > 1 and partials > 0
    assert any(0 < count < 1 for count in serial["count"].to_pylist())
    assert_tables_match(serial, merged)


def test_overlay_empty_cell_policy_after_merge(dggs_stream, tmp_path):
    path = tmp_path / "missing.tif"
    write_geotiff(path, 4, 3, lambda c, r: -999, pixel=0.000001, rows_per_strip=1)
    specs = dggs_stream.plan_partitions(path, target_chunks=1)
    columns = ["resolution", "h3_index", "count", "sum", "mean"]
    for policy, expected_rows in (("omit", 0), ("emit", 1)):
        options = dict(transfer="overlay", nodata=-999, columns=columns, nodata_policy=policy)
        scan = dggs_stream.RasterArrowStream
        serial = pa.table(scan(path, 8, **options))
        parts = [pa.table(scan(path, 8, partition=spec, **options)) for spec in specs]
        merged = dggs_stream.merge_partials(parts, columns=columns, nodata_policy=policy)
        assert merged.num_rows == expected_rows
        assert merged.equals(serial)


def test_overlay_interior_filters_and_boundary_rows(dggs_stream, striped_gradient):
    options = dict(transfer="overlay", columns=["resolution", "h3_index", "count", "sum", "mean"],
                   min_count=2, valid_coverage_threshold=0.8)
    serial = sort(pa.table(dggs_stream.RasterArrowStream(striped_gradient, RESOLUTIONS, **options)))
    merged, _, partials = run_partitioned(dggs_stream, striped_gradient, 1000, **options)
    assert partials == 0 and serial.num_rows > 0
    assert_tables_match(serial, merged)

    specs = dggs_stream.plan_partitions(striped_gradient, target_chunks=4)
    final_keys, boundary_keys = [], set()
    for spec in specs:
        table = pa.table(dggs_stream.RasterArrowStream(striped_gradient, RESOLUTIONS, partition=spec, **options))
        for row in table.to_pylist():
            key = (row["resolution"], row["h3_index"])
            if row["partial_state"] is None:
                final_keys.append(key)
            else:
                boundary_keys.add(key)
    assert final_keys and boundary_keys
    assert len(final_keys) == len(set(final_keys))
    assert set(final_keys).isdisjoint(boundary_keys)
    merged, _, _ = run_partitioned(dggs_stream, striped_gradient, 4, **options)
    assert_tables_match(serial, merged)


def test_overlay_interior_nodata_threshold(dggs_stream, tmp_path):
    path = tmp_path / "missing-strip.tif"
    write_geotiff(path, 4, 3, lambda c, r: (2, -999, 8)[r], pixel=0.000001, rows_per_strip=1)
    spec, = dggs_stream.plan_partitions(path, target_chunks=3)
    for threshold, expected in [(0.65, 1), (0.68, 0)]:
        options = dict(transfer="overlay", nodata=-999, valid_coverage_threshold=threshold)
        serial = pa.table(dggs_stream.RasterArrowStream(path, 8, **options))
        table = pa.table(dggs_stream.RasterArrowStream(path, 8, partition=spec, **options))
        assert table.num_rows == table["partial_state"].null_count == expected
        assert_tables_match(serial, table.drop(["partial_state"]))


def test_projected_overlay_keeps_partial_states(dggs_stream, striped_gradient):
    crs = "EPSG:3857"
    spec, = dggs_stream.plan_partitions(striped_gradient, crs=crs, target_chunks=1000)
    options = dict(crs=crs, transfer="overlay")
    table = pa.table(dggs_stream.RasterArrowStream(striped_gradient, 8, partition=spec, **options))
    assert table.num_rows > 0 and table["partial_state"].null_count == 0
    serial = pa.table(dggs_stream.RasterArrowStream(striped_gradient, 8, **options))
    assert_tables_match(sort(serial), sort(dggs_stream.merge_partials(table)))
