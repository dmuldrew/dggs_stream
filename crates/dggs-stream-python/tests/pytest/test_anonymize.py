"""Tests for adaptive-resolution k-anonymity rollups (`rollup_k_anonymous`)."""

from __future__ import annotations

import warnings

import pytest

pa = pytest.importorskip("pyarrow")
pl = pytest.importorskip("polars")

import dggs_stream  # noqa: E402


def _assert_disjoint(grid: str, rows: list[tuple[int, int]]) -> None:
    seen = {cell for _, cell in rows}
    assert len(seen) == len(rows), "duplicate cells emitted"
    for res, cell in rows:
        for pr in range(res):
            parent = dggs_stream.cell_to_parent(cell, pr, grid=grid)
            assert parent not in seen, (
                f"overlap on {grid}: res={res} cell={cell} shares ancestor {parent} at res={pr}"
            )


@pytest.mark.parametrize("grid", ["s2", "h3", "a5", "healpix"])
def test_raw_points_preindexed_and_partial_match_across_grids(grid: str) -> None:
    fine = 9 if grid == "h3" else 12
    min_res = fine - 2

    lons: list[float] = []
    lats: list[float] = []
    entities: list[str] = []
    vals: list[float] = []
    for i in range(80):
        lons.append(-122.42 + (i % 8) * 0.0025)
        lats.append(37.76 + (i // 8) * 0.0025)
        entities.append(f"user_{i % 20}")
        vals.append(float(10 + (i % 9)))

    raw = pa.table(
        {
            "lon": pa.array(lons, pa.float64()),
            "lat": pa.array(lats, pa.float64()),
            "entity": pa.array(entities, pa.utf8()),
            "val": pa.array(vals, pa.float64()),
        }
    )
    direct = dggs_stream.rollup_k_anonymous(
        raw,
        k=5,
        min_resolution=min_res,
        resolution=fine,
        grid=grid,
        value="val",
        quantiles="p50,p90",
    )
    assert direct.num_rows > 0
    _assert_disjoint(
        grid,
        list(
            zip(
                direct["resolution"].to_pylist(),
                direct[f"{grid}_index"].to_pylist(),
            )
        ),
    )

    # Pre-indexed rows give the exact same result.
    cells = [
        dggs_stream.lonlat_to_cell(lon, lat, fine, grid=grid)
        for lon, lat in zip(lons, lats)
    ]
    preindexed = pa.table(
        {
            f"{grid}_index": pa.array(cells, pa.uint64()),
            "entity": pa.array(entities, pa.utf8()),
            "val": pa.array(vals, pa.float64()),
        }
    )
    from_cells = dggs_stream.rollup_k_anonymous(
        preindexed,
        k=5,
        min_resolution=min_res,
        grid=grid,
        value="val",
        quantiles=["p50", "p90"],
    )
    assert from_cells.to_pylist() == direct.to_pylist()

    # Split raw points across 3 batches with partial=True, compact, then finalize.
    p1 = dggs_stream.rollup_k_anonymous(
        raw.slice(0, 27),
        k=5,
        resolution=fine,
        grid=grid,
        value="val",
        quantiles="p50,p90",
        partial=True,
    )
    p2 = dggs_stream.rollup_k_anonymous(
        raw.slice(27, 27),
        k=5,
        resolution=fine,
        grid=grid,
        value="val",
        quantiles="p50,p90",
        partial=True,
    )
    p3 = dggs_stream.rollup_k_anonymous(
        raw.slice(54),
        k=5,
        resolution=fine,
        grid=grid,
        value="val",
        quantiles="p50,p90",
        partial=True,
    )
    assert dggs_stream.ENTITY_STATE_COLUMN in p1.column_names
    assert dggs_stream.PARTIAL_STATE_COLUMN in p1.column_names

    compacted = dggs_stream.rollup_k_anonymous(
        [p1, p2], k=5, grid=grid, quantiles="p50,p90", partial=True
    )
    merged = dggs_stream.rollup_k_anonymous(
        [compacted, p3],
        k=5,
        min_resolution=min_res,
        grid=grid,
        quantiles="p50,p90",
    )
    assert merged.num_rows == direct.num_rows
    for a, b in zip(merged.to_pylist(), direct.to_pylist()):
        assert a["resolution"] == b["resolution"]
        assert a[f"{grid}_index"] == b[f"{grid}_index"]
        assert a["count"] == pytest.approx(b["count"], rel=1e-12)
        assert a["mean"] == pytest.approx(b["mean"], rel=1e-12)
        assert a["sum"] == pytest.approx(b["sum"], rel=1e-12)
        assert a["min"] == pytest.approx(b["min"], rel=1e-12)
        assert a["max"] == pytest.approx(b["max"], rel=1e-12)
        assert a["p50"] == pytest.approx(b["p50"], abs=1e-6)
        assert a["p90"] == pytest.approx(b["p90"], abs=1e-6)


def test_categorical_and_integer_or_nullable_entity_ids() -> None:
    pts = pa.table(
        {
            "lon": pa.array([-122.41 + (i % 4) * 0.0005 for i in range(24)], pa.float64()),
            "lat": pa.array([37.77 + (i // 4) * 0.0005 for i in range(24)], pa.float64()),
            "device": pa.array([None if i == 0 else (i % 6) + 1 for i in range(24)], pa.int32()),
            "mode_cls": pa.array([1 if i % 3 else 2 for i in range(24)], pa.int64()),
        }
    )
    # 23 valid rows after dropping 1 null entity, 6 distinct entities -> k=4 succeeds at parent/fine.
    res, stats = dggs_stream.rollup_k_anonymous(
        pts,
        k=4,
        min_resolution=10,
        resolution=13,
        grid="s2",
        entity="device",
        value="mode_cls",
        kind="categorical",
        return_stats=True,
    )
    assert res.num_rows >= 1
    assert "majority_class" in res.column_names
    assert stats["skipped_points"] == 1
    assert b"skipped_points" not in res.schema.metadata
    assert sum(res["total_count"].to_pylist()) == pytest.approx(23.0)

    # Round-trip categorical through partial=True.
    p = dggs_stream.rollup_k_anonymous(
        pts,
        k=4,
        resolution=13,
        grid="s2",
        entity="device",
        value="mode_cls",
        kind="categorical",
        partial=True,
    )
    assert set(p.schema.metadata) == {b"k_anonymity", b"rollup_mode"}
    final = dggs_stream.rollup_k_anonymous(p, k=4, min_resolution=10, grid="s2")
    assert final.to_pylist() == res.to_pylist()


def test_single_entity_200_pings_is_suppressed() -> None:
    tbl = pa.table(
        {
            "lon": pa.array([-122.41] * 200, pa.float64()),
            "lat": pa.array([37.77] * 200, pa.float64()),
            "entity": pa.array(["prolific_device"] * 200, pa.utf8()),
            "value": pa.array([42.0] * 200, pa.float64()),
        }
    )
    out = dggs_stream.rollup_k_anonymous(
        tbl, k=2, min_resolution=5, resolution=9, grid="h3", value="value"
    )
    assert out.num_rows == 0
    assert set(out.schema.metadata) == {b"k_anonymity", b"min_resolution", b"rollup_mode"}

    out2, stats = dggs_stream.rollup_k_anonymous(
        tbl,
        k=2,
        min_resolution=5,
        resolution=9,
        grid="h3",
        value="value",
        return_stats=True,
    )
    assert out2.equals(out)
    assert out2.schema.metadata == out.schema.metadata
    assert stats["input_cells"] == 1
    assert stats["output_cells"] == 0
    assert stats["suppressed_cells"] == 1
    assert stats["suppressed_points"] == pytest.approx(200.0)


def test_one_suppressed_cell_alongside_published_cells_does_not_leak_in_metadata() -> None:
    dense = [(-122.410, 37.770, f"d{i % 5}", 10.0) for i in range(15)]
    withheld = [(-121.500, 38.500, "isolated", 99.0) for _ in range(37)]
    rows = dense + withheld
    tbl = pa.table(
        {
            "lon": pa.array([r[0] for r in rows], pa.float64()),
            "lat": pa.array([r[1] for r in rows], pa.float64()),
            "entity": pa.array([r[2] for r in rows], pa.utf8()),
            "value": pa.array([r[3] for r in rows], pa.float64()),
        }
    )
    published = dggs_stream.rollup_k_anonymous(
        tbl, k=5, min_resolution=9, resolution=12, grid="s2", value="value"
    )
    assert published.num_rows == 1
    assert set(published.schema.metadata) == {b"k_anonymity", b"min_resolution", b"rollup_mode"}
    for key in (
        b"input_cells",
        b"output_cells",
        b"rolled_up_cells",
        b"suppressed_cells",
        b"suppressed_points",
        b"skipped_points",
    ):
        assert key not in published.schema.metadata
    assert all(b"37" not in v for v in published.schema.metadata.values())

    also_published, stats = dggs_stream.rollup_k_anonymous(
        tbl,
        k=5,
        min_resolution=9,
        resolution=12,
        grid="s2",
        value="value",
        return_stats=True,
    )
    assert also_published.equals(published)
    assert stats["suppressed_cells"] == 1
    assert stats["suppressed_points"] == pytest.approx(37.0)


def test_collapse_vs_preserve_dense_and_polars_input() -> None:
    base = dggs_stream.lonlat_to_cell(-122.41, 37.77, 10, grid="s2")
    # Build two S2 level-12 children under different level-11 branches of level-10 `base`.
    # Move enough degrees so they land cleanly in separate level-11 branches.
    pts_a = [(-122.410, 37.770, f"a{i}", 10.0) for i in range(6)]
    pts_b = [(-122.380, 37.770, f"b{i}", 20.0) for i in range(6)]
    # Check both actually share an ancestor around level 9/10; even simpler: use Polars DataFrame!
    rows = pts_a + pts_b + [(-122.410, 37.785, "lone", 99.0)]
    df = pl.DataFrame(
        {
            "lon": [r[0] for r in rows],
            "lat": [r[1] for r in rows],
            "entity": [r[2] for r in rows],
            "value": [r[3] for r in rows],
        }
    )
    # Fine res 12 -> min_resolution 8 so everything can reach common ancestor.
    _ = base
    c_out = dggs_stream.rollup_k_anonymous(
        df, k=5, min_resolution=8, resolution=12, grid="s2", value="value", mode="collapse"
    )
    p_out = dggs_stream.rollup_k_anonymous(
        df, k=5, min_resolution=8, resolution=12, grid="s2", value="value", mode="preserve_dense"
    )
    assert c_out.num_rows >= 1
    assert p_out.num_rows >= 2
    assert any(r == 12 for r in p_out["resolution"].to_pylist())
    _assert_disjoint(
        "s2", list(zip(c_out["resolution"].to_pylist(), c_out["s2_index"].to_pylist()))
    )
    _assert_disjoint(
        "s2", list(zip(p_out["resolution"].to_pylist(), p_out["s2_index"].to_pylist()))
    )


@pytest.mark.parametrize("grid", ["h3", "a5", "s2", "healpix"])
def test_mixed_resolutions_warn_where_cells_can_overlap(grid: str) -> None:
    dense = [(10.0, 45.0, f"d{i}") for i in range(6)]
    # Eight entities, each in a fine cell of its own, far from the dense place.
    sparse = [(20.0 + 0.5 * i, 45.0, f"s{i}") for i in range(8)]

    def roll(rows):
        lon, lat, entity = zip(*rows)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            out = dggs_stream.rollup_k_anonymous(
                pa.table({"lon": lon, "lat": lat, "entity": entity}),
                k=5,
                min_resolution=2,
                resolution=8,
                grid=grid,
            )
        return set(out["resolution"].to_pylist()), [str(w.message) for w in caught]

    levels, messages = roll(dense + sparse)
    assert len(levels) > 1 and 8 in levels
    if grid in ("h3", "a5"):
        assert len(messages) == 1 and "can overlap" in messages[0]
        assert str(sorted(levels)) in messages[0]
    else:
        assert messages == []
    assert roll(dense) == ({8}, [])


def test_partial_limit_below_target_k_raises_and_empty_input() -> None:
    pts = pa.table(
        {
            "lon": pa.array([-122.41, -122.41], pa.float64()),
            "lat": pa.array([37.77, 37.77], pa.float64()),
            "entity": pa.array(["d1", "d2"], pa.utf8()),
        }
    )
    p = dggs_stream.rollup_k_anonymous(
        pts, k=3, resolution=12, grid="s2", partial=True
    )
    with pytest.raises(RuntimeError, match="cap limit 3 < requested k 5"):
        dggs_stream.rollup_k_anonymous(p, k=5, min_resolution=9, grid="s2")

    empty = pts.slice(0, 0)
    res_empty, empty_stats = dggs_stream.rollup_k_anonymous(
        empty, k=5, min_resolution=9, resolution=12, grid="s2", return_stats=True
    )
    assert res_empty.num_rows == 0
    assert "s2_index" in res_empty.column_names
    assert set(res_empty.schema.metadata) == {b"k_anonymity", b"min_resolution", b"rollup_mode"}
    assert empty_stats["output_cells"] == 0


@pytest.mark.parametrize("raw", [True, False])
def test_empty_list_honours_configured_column_names(raw: bool) -> None:
    kwargs = dict(
        k=2, min_resolution=9, grid="s2", entity="device_id", value="rsrp_dbm",
        weight="w", return_stats=True,
    )
    if raw:
        kwargs.update(resolution=12, lon="x", lat="y")
    out, stats = dggs_stream.rollup_k_anonymous([], **kwargs)
    assert out.num_rows == 0
    assert "s2_index" in out.column_names
    assert set(out.schema.metadata) == {b"k_anonymity", b"min_resolution", b"rollup_mode"}
    assert stats["output_cells"] == 0
    # Configuration mistakes still raise on empty input.
    with pytest.raises(ValueError, match="categorical"):
        dggs_stream.rollup_k_anonymous(
            [], k=2, min_resolution=9, grid="s2", kind="categorical"
        )


def test_dictionary_encoded_entity_ids_match_plain_strings() -> None:
    n = 60
    tbl = pa.table(
        {
            "lon": pa.array([-122.41 + (i % 5) * 1e-4 for i in range(n)], pa.float64()),
            "lat": pa.array([37.77] * n, pa.float64()),
            "entity": pa.array([f"dev_{i % 9}" for i in range(n)], pa.utf8()),
            "value": pa.array([float(i % 7) for i in range(n)], pa.float64()),
        }
    )
    dict_tbl = tbl.set_column(
        tbl.schema.get_field_index("entity"), "entity",
        tbl.column("entity").dictionary_encode(),
    )
    kwargs = dict(k=3, min_resolution=7, resolution=9, grid="h3", value="value")
    plain = dggs_stream.rollup_k_anonymous(tbl, **kwargs)
    encoded = dggs_stream.rollup_k_anonymous(dict_tbl, **kwargs)
    assert plain.num_rows > 0
    assert encoded.equals(plain)


def test_mixed_worker_entity_types_rejected_even_after_compaction() -> None:
    def worker(entity):
        data = pa.table({"lon": [1.0], "lat": [2.0], "entity": [entity]})
        return dggs_stream.rollup_k_anonymous(
            data, grid="s2", resolution=12, k=2, partial=True
        )

    numeric = worker(42)
    text = dggs_stream.rollup_k_anonymous(worker("42"), grid="s2", k=2, partial=True)
    with pytest.raises((ValueError, RuntimeError), match="incompatible entity types"):
        dggs_stream.rollup_k_anonymous([numeric, text], grid="s2", k=2, min_resolution=10)


@pytest.mark.parametrize("partial", ["false", 1, None])
def test_partial_requires_boolean(partial) -> None:
    with pytest.raises(TypeError, match="partial must be a bool"):
        dggs_stream.rollup_k_anonymous([], k=2, partial=partial)


def test_aggregation_budget_raw_and_partial() -> None:
    n = 10000
    data = pa.table({
        "lon": [i / 100 for i in range(n)],
        "lat": [0.0] * n,
        "entity": list(range(n)),
    })
    partials = dggs_stream.rollup_k_anonymous(
        data, grid="s2", resolution=20, k=2, partial=True
    )
    for source in (data, partials):
        with pytest.raises((ValueError, RuntimeError), match="aggregation budget"):
            dggs_stream.rollup_k_anonymous(
                source, grid="s2", resolution=20, min_resolution=10,
                k=2, aggregation_budget_mb=1,
            )


def test_dense_level_still_merges_direct_ancestor() -> None:
    leaf = dggs_stream.lonlat_to_cell(0.0, 0.0, 14, grid="s2")
    parent = dggs_stream.cell_to_parent(leaf, 10, grid="s2")
    data = pa.table({
        "s2_index": pa.array([leaf, leaf, parent], type=pa.uint64()),
        "entity": [1, 2, 3],
    })
    result = dggs_stream.rollup_k_anonymous(data, grid="s2", min_resolution=8, k=2)
    assert result["s2_index"].to_pylist() == [parent]
    assert result["count"].to_pylist() == [3.0]
