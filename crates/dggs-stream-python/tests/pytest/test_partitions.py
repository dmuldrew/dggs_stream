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
        elif name == "class_areas_m2":
            for x, y in zip(a, b):
                want, got = json.loads(x), json.loads(y)
                assert got.keys() == want.keys(), name
                assert [got[k] for k in want] == pytest.approx(list(want.values()), rel=1e-9)
        else:
            assert b == a, name


@pytest.mark.parametrize("target_chunks", [1, 4, 1000])
def test_continuous_partitions_match_single_scan(dggs_stream, striped_gradient, target_chunks):
    single = sort(
        pa.table(dggs_stream.RasterArrowStream(striped_gradient, RESOLUTIONS, transfer="assign_centers"))
    )
    combined, partitions, partials = run_partitioned(dggs_stream, striped_gradient, target_chunks)
    assert_tables_match(single, combined)
    assert (partials > 0) == (partitions > 1)


def test_categorical_partitions_match_single_scan(dggs_stream, striped_classes):
    single = sort(
        pa.table(
            dggs_stream.RasterArrowStream(
                striped_classes, RESOLUTIONS, categorical=True, transfer="assign_centers"
            )
        )
    )
    combined, partitions, _ = run_partitioned(dggs_stream, striped_classes, 3, categorical=True)
    assert partitions > 1
    assert_tables_match(single, combined)


def test_projection_carries_through_the_merge(dggs_stream, striped_gradient):
    columns = ["h3_index", "resolution", "mean", "count"]
    single = sort(
        pa.table(
            dggs_stream.RasterArrowStream(
                striped_gradient, RESOLUTIONS, columns=columns, transfer="assign_centers"
            )
        )
    )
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
    single = sort(
        pa.table(
            dggs_stream.RasterArrowStream(
                striped_gradient, RESOLUTIONS, transfer="assign_centers", **options
            )
        )
    )
    assert "pixel_count" in single.column_names
    combined, partitions, partials = run_partitioned(
        dggs_stream, striped_gradient, target_chunks, **options
    )
    assert single.num_rows > 20
    assert_tables_match(single, combined)
    assert (partials > 0) == (partitions > 1)


@pytest.mark.parametrize("target_chunks", [1, 4])
@pytest.mark.parametrize(
    "options",
    [
        {},
        {"min_count": 5.0, "min_majority_fraction": 0.5, "decimals": 3},
        {"columns": ["class_areas_m2", "h3_index", "resolution", "majority_class", "wkb"]},
    ],
    ids=["plain", "filters-decimals", "projection"],
)
def test_categorical_ground_area_partitions_match_single_scan(
    dggs_stream, striped_classes, target_chunks, options
):
    options = dict(options, ground_area=True, categorical=True)
    single = sort(
        pa.table(
            dggs_stream.RasterArrowStream(
                striped_classes, RESOLUTIONS, transfer="assign_centers", **options
            )
        )
    )
    assert single.num_rows > 20
    if "majority_fraction" in single.column_names:
        assert pc.min(single["majority_fraction"]).as_py() < 1.0, "no mixed cell"
    combined, partitions, partials = run_partitioned(
        dggs_stream, striped_classes, target_chunks, **options
    )
    assert_tables_match(single, combined)
    assert (partials > 0) == (partitions > 1)


def test_categorical_ground_area_merges_infer_the_missing_kind(dggs_stream, striped_classes):
    plan = dggs_stream.plan_partitions(striped_classes, target_chunks=1)
    tables = [
        pa.table(
            dggs_stream.RasterArrowStream(
                striped_classes, 9, partition=s, ground_area=True, categorical=True
            )
        )
        for s in plan
    ]
    partials = pa.concat_tables(t.filter(pc.is_valid(t.column("partial_state"))) for t in tables)
    assert partials.num_rows > 0
    merged = dggs_stream.merge_partials(partials, ground_area=True, categorical=True)
    assert "class_areas_m2" in merged.column_names
    # Either flag alone, or neither, merges the same rows: the states name their kind.
    for kwargs in ({}, {"ground_area": True}, {"categorical": True}):
        assert dggs_stream.merge_partials(partials, **kwargs).equals(merged), kwargs
    # Continuous ground-area options do not apply to class areas.
    with pytest.raises(RuntimeError, match="continuous"):
        dggs_stream.merge_partials(partials, min_mean=1.0)
    # A flag given as False is authoritative: these states are categorical ground area.
    for kwargs in (
        {"categorical": False},
        {"ground_area": False},
        {"categorical": True, "ground_area": False},
        {"categorical": False, "ground_area": True},
    ):
        with pytest.raises(RuntimeError, match="state kind"):
            dggs_stream.merge_partials(partials, **kwargs)

    # Without partial rows the states cannot say the kind; the scan's columns do, so an
    # empty merge keeps the schema of the partitions' final rows.
    one = pa.table(
        dggs_stream.RasterArrowStream(
            striped_classes, 9, partition=plan[0], ground_area=True, categorical=True
        )
    )
    empty = one.filter(pc.is_valid(one.column("partial_state"))).slice(0, 0)
    finals = one.filter(pc.is_null(one.column("partial_state"))).drop(["partial_state"])
    for kwargs in ({}, {"ground_area": True}, {"categorical": True}):
        merged = dggs_stream.merge_partials(empty, **kwargs)
        assert merged.num_rows == 0
        assert merged.schema == finals.schema, kwargs
        pa.concat_tables([finals, merged])


def test_explicit_false_merge_flags_accept_matching_states(dggs_stream, striped_gradient):
    plan = dggs_stream.plan_partitions(striped_gradient, target_chunks=1)
    tables = [pa.table(dggs_stream.RasterArrowStream(striped_gradient, 9, partition=s)) for s in plan]
    partials = pa.concat_tables(t.filter(pc.is_valid(t.column("partial_state"))) for t in tables)
    assert partials.num_rows > 0
    merged = dggs_stream.merge_partials(partials)
    both_false = dggs_stream.merge_partials(partials, categorical=False, ground_area=False)
    assert both_false.equals(merged)
    with pytest.raises(RuntimeError, match="state kind"):
        dggs_stream.merge_partials(partials, ground_area=True)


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
    # Ground-area states are not categorical states; an explicit kind is authoritative.
    with pytest.raises(RuntimeError):
        dggs_stream.merge_partials(partials, categorical=True)
    with pytest.raises(RuntimeError):
        dggs_stream.merge_partials(partials, ground_area=True, categorical=True)
    merged = dggs_stream.merge_partials(partials, ground_area=True)
    assert "area_weighted_mean" in merged.column_names
    # Without a kind, the states' headers say which merge to run.
    assert dggs_stream.merge_partials(partials).equals(merged)
    empty = dggs_stream.merge_partials([], ground_area=True, columns=["h3_index", "pixel_count"])
    assert empty.num_rows == 0
    assert empty.column_names == ["h3_index", "pixel_count"]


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
    single = sort(
        pa.table(
            dggs_stream.RasterArrowStream(
                striped_gradient, RESOLUTIONS, transfer="assign_centers", **options
            )
        )
    )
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
            dggs_stream.RasterArrowStream(
                striped_classes, RESOLUTIONS, categorical=True, transfer="assign_centers", **options
            )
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


def test_merge_partials_partial_true_compacts_tree_and_preserves_metadata(
    dggs_stream, striped_gradient, striped_classes
):
    # Continuous & categorical raster tree compaction, plus ground_area and weighted overlay.
    for raster, scan_opts in (
        (striped_gradient, {}),
        (striped_classes, {"categorical": True}),
        (striped_gradient, {"ground_area": True}),
        (striped_classes, {"ground_area": True, "categorical": True}),
        (striped_gradient, {"transfer": "overlay", "valid_coverage_threshold": 0.5}),
    ):
        specs = dggs_stream.plan_partitions(raster, target_chunks=4)
        parts = [
            pa.table(dggs_stream.RasterArrowStream(raster, RESOLUTIONS, partition=s, **scan_opts))
            for s in specs
        ]
        state_col = dggs_stream.PARTIAL_STATE_COLUMN
        partials = [p.filter(pc.is_valid(p.column(state_col))) for p in parts if p.num_rows > 0]
        assert len(partials) >= 2
        merge_kwargs = {
            k: scan_opts[k] for k in ("categorical", "ground_area") if k in scan_opts
        }
        compact_left = dggs_stream.merge_partials(partials[: len(partials) // 2], partial=True, **merge_kwargs)
        compact_right = dggs_stream.merge_partials(partials[len(partials) // 2 :], partial=True, **merge_kwargs)
        assert compact_left.schema.equals(
            pa.schema(
                [
                    pa.field("resolution", pa.uint8(), False),
                    pa.field("h3_index", pa.uint64(), False),
                    pa.field(state_col, pa.binary(), False),
                ]
            )
        )
        assert compact_left.num_rows == len(
            {(r, idx) for r, idx in zip(compact_left["resolution"].to_pylist(), compact_left["h3_index"].to_pylist())}
        )
        two_stage = dggs_stream.merge_partials([compact_left, compact_right], **merge_kwargs)
        one_stage = dggs_stream.merge_partials(partials, **merge_kwargs)
        assert_tables_match(sort(one_stage), sort(two_stage))

    # Point stream compaction with quantiles + Spark signed int64 cell IDs + non-H3 grid.
    pts = pa.table(
        {
            "lon": pa.array([2.35, 2.3502, 2.3504, 2.35, 2.3502], type=pa.float64()),
            "lat": pa.array([48.86, 48.8601, 48.8602, 48.86, 48.8601], type=pa.float64()),
            "speed": pa.array([10.0, 20.0, 30.0, 40.0, 50.0], type=pa.float64()),
            "acc": pa.array([50.0, 50.0, 50.0, 50.0, 50.0], type=pa.float64()),
        }
    )
    p1 = dggs_stream.points_to_cells(
        pts.slice(0, 2), [9], grid="s2", value="speed", accuracy="acc", quantiles="p50,p90", partial=True
    )
    p2 = dggs_stream.points_to_cells(
        pts.slice(2, 2), [9], grid="s2", value="speed", accuracy="acc", quantiles="p50,p90", partial=True
    )
    p3 = dggs_stream.points_to_cells(
        pts.slice(4, 1), [9], grid="s2", value="speed", accuracy="acc", quantiles="p50,p90", partial=True
    )
    # Signed int64 round-trip on S2 cell IDs (which set the high bit cleanly) mixed with uint64.
    p1_signed = p1.set_column(p1.schema.get_field_index("s2_index"), "s2_index", p1["s2_index"].cast(pa.int64(), safe=False))
    compacted_pt = dggs_stream.merge_partials([p1_signed, p2], grid="s2", partial=True)
    assert compacted_pt.schema.equals(
        pa.schema(
            [
                pa.field("resolution", pa.uint8(), False),
                pa.field("s2_index", pa.uint64(), False),
                pa.field("partial_state", pa.binary(), False),
            ]
        )
    )

    def sort_s2(t):
        return t.sort_by([("resolution", "ascending"), ("s2_index", "ascending")])

    two_stage_pts = sort_s2(
        dggs_stream.merge_partials([compacted_pt, p3], grid="s2", quantiles="p50,p90")
    )
    one_stage_pts = sort_s2(dggs_stream.merge_partials([p1, p2, p3], grid="s2", quantiles="p50,p90"))
    assert two_stage_pts.column_names == one_stage_pts.column_names
    assert two_stage_pts.num_rows == one_stage_pts.num_rows
    for name in one_stage_pts.column_names:
        a, b = one_stage_pts[name].to_pylist(), two_stage_pts[name].to_pylist()
        if pa.types.is_floating(one_stage_pts.schema.field(name).type):
            assert b == pytest.approx(a, rel=1e-9, abs=1e-12, nan_ok=True), name
        else:
            assert b == a, name

    # Empty input with partial=True yields empty compacted schema.
    empty_s2 = dggs_stream.merge_partials([], grid="s2", partial=True)
    assert empty_s2.num_rows == 0
    assert empty_s2.schema.equals(compacted_pt.schema)

    # Rejects incompatible arguments and wrong types.
    with pytest.raises(TypeError):
        dggs_stream.merge_partials(p1, grid="s2", partial=1)
    for bad_kwargs in (
        {"columns": ["h3_index", "mean"]},
        {"min_count": 2},
        {"min_mean": 1.0},
        {"max_mean": 10.0},
        {"min_majority_fraction": 0.5},
        {"decimals": 2},
        {"nodata_policy": "emit"},
    ):
        with pytest.raises((RuntimeError, ValueError)):
            dggs_stream.merge_partials(p1, grid="s2", partial=True, **bad_kwargs)
    with pytest.raises((RuntimeError, TypeError)):
        dggs_stream.RasterArrowStream(striped_gradient, 8, partial=True)
