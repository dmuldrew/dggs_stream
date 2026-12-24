"""Zarr v2 scans, temporal folding and pyramids through the Python API.

Zarr v3, Kerchunk and rotated-pole stores are tested in Rust (`dggs-stream-core`).
"""

from __future__ import annotations

import json
import struct
import subprocess
import sys
import zlib
from pathlib import Path
from typing import Any, Dict, Sequence, Tuple

import pyarrow as pa  # type: ignore
import pytest

import dggs_stream


def _write_v2_cube(
    root: Path,
    *,
    times: Sequence[float] | None,
    lats: Sequence[float],
    lons: Sequence[float],
    chunks: Tuple[int, ...],
    values: Sequence[float],
    extra_level: int | None = None,
    dtype: str = "<f4",
    fill: float = float("nan"),
) -> None:
    root.mkdir(parents=True, exist_ok=True)
    (root / ".zgroup").write_text(json.dumps({"zarr_format": 2}))

    def w1d(name: str, arr: Sequence[float], attrs: Dict[str, Any]) -> None:
        d = root / name
        d.mkdir(parents=True, exist_ok=True)
        (d / ".zarray").write_text(
            json.dumps(
                {
                    "zarr_format": 2,
                    "shape": [len(arr)],
                    "chunks": [len(arr)],
                    "dtype": "<f8",
                    "compressor": None,
                    "fill_value": None,
                    "filters": None,
                    "order": "C",
                }
            )
        )
        (d / ".zattrs").write_text(json.dumps(attrs))
        (d / "0").write_bytes(struct.pack(f"<{len(arr)}d", *arr))

    w1d("lat", lats, {"_ARRAY_DIMENSIONS": ["lat"], "units": "degrees_north"})
    w1d("lon", lons, {"_ARRAY_DIMENSIONS": ["lon"], "units": "degrees_east"})
    dims = []
    shape = []
    if times is not None:
        w1d(
            "time",
            times,
            {
                "_ARRAY_DIMENSIONS": ["time"],
                "units": "hours since 2025-02-01 00:00:00",
                "calendar": "standard",
            },
        )
        dims.append("time")
        shape.append(len(times))
    if extra_level is not None:
        w1d("level", [float(k) for k in range(extra_level)], {"_ARRAY_DIMENSIONS": ["level"]})
        dims.append("level")
        shape.append(extra_level)
    dims.extend(["lat", "lon"])
    shape.extend([len(lats), len(lons)])

    vdir = root / "temp"
    vdir.mkdir(parents=True, exist_ok=True)
    (vdir / ".zarray").write_text(
        json.dumps(
            {
                "zarr_format": 2,
                "shape": shape,
                "chunks": list(chunks),
                "dtype": dtype,
                "compressor": {"id": "zlib", "level": 1},
                "fill_value": "NaN" if fill != fill else fill,
                "filters": None,
                "order": "C",
            }
        )
    )
    (vdir / ".zattrs").write_text(json.dumps({"_ARRAY_DIMENSIONS": dims}))

    if times is None and extra_level is None:
        ny, nx = len(lats), len(lons)
        cy, cx = chunks
        for yc in range((ny + cy - 1) // cy):
            for xc in range((nx + cx - 1) // cx):
                buf = bytearray()
                for dy in range(cy):
                    for dx in range(cx):
                        y, x = yc * cy + dy, xc * cx + dx
                        v = values[y * nx + x] if y < ny and x < nx else fill
                        buf.extend(struct.pack("<f", v))
                (vdir / f"{yc}.{xc}").write_bytes(zlib.compress(bytes(buf), level=1))
    elif times is not None and extra_level is None:
        nt, ny, nx = len(times), len(lats), len(lons)
        ct, cy, cx = chunks
        for tc in range((nt + ct - 1) // ct):
            for yc in range((ny + cy - 1) // cy):
                for xc in range((nx + cx - 1) // cx):
                    buf = bytearray()
                    for dt in range(ct):
                        for dy in range(cy):
                            for dx in range(cx):
                                t, y, x = tc * ct + dt, yc * cy + dy, xc * cx + dx
                                v = values[(t * ny + y) * nx + x] if (t < nt and y < ny and x < nx) else fill
                                buf.extend(struct.pack("<f", v))
                    (vdir / f"{tc}.{yc}.{xc}").write_bytes(zlib.compress(bytes(buf), level=1))
    else:
        assert times is not None and extra_level is not None
        nt, nl, ny, nx = len(times), extra_level, len(lats), len(lons)
        buf = struct.pack(f"<{len(values)}f", *values)
        assert chunks == (nt, nl, ny, nx)
        (vdir / "0.0.0.0").write_bytes(zlib.compress(buf, level=1))


def test_zarr_2d_info_and_grid_variants(tmp_path: Path) -> None:
    lats = [50.0, 51.0, 52.0, 53.0]
    lons = [1.0, 2.0, 3.0, 4.0]
    vals = [20.0 + y + 0.5 * x for y in range(4) for x in range(4)]
    store = tmp_path / "surface.zarr"
    _write_v2_cube(store, times=None, lats=lats, lons=lons, chunks=(4, 4), values=vals)

    info = dggs_stream.zarr_info(store)
    assert info["format"] == "v2"
    assert info["selected_variable"] == "temp"
    assert info["time_steps"] == 0

    for grid in ("h3", "a5", "s2", "healpix"):
        tbl = dggs_stream.scan_zarr(store, 4, grid=grid, transfer="interpolate")
        assert tbl.num_rows > 0
        assert f"{grid}_index" in tbl.column_names


def test_zarr_temporal_traversals_folding_and_sel(tmp_path: Path) -> None:
    times = [0.0, 6.0, 12.0, 18.0]
    lats = [40.0, 41.0, 42.0, 43.0]
    lons = [-4.0, -3.0, -2.0, -1.0, 0.0, 1.0]
    vals = [
        10.0 + t * 2.0 + y * 0.5 + x * 0.1
        for t in range(4)
        for y in range(4)
        for x in range(6)
    ]
    store = tmp_path / "cube3d.zarr"
    _write_v2_cube(store, times=times, lats=lats, lons=lons, chunks=(4, 2, 3), values=vals)

    with dggs_stream.scan_zarr(
        store, 4, traversal="space_major", transfer="overlay", stream=True
    ) as reader:
        sm_tbl = pa.Table.from_batches(list(reader), schema=reader.schema)
        assert reader.chunks_read == 4
        assert reader.traversal == "space_major"
        assert reader.is_utc_timestamp

    with dggs_stream.scan_zarr(
        store, 4, traversal="time_major", transfer="overlay", stream=True
    ) as reader:
        tm_tbl = dggs_stream.scan_zarr(store, 4, traversal="time_major", transfer="overlay")
        _ = reader

    assert sm_tbl.num_rows == tm_tbl.num_rows
    # Arrow PyCapsule export round-trip works with PyArrow RecordBatchReader
    with dggs_stream.scan_zarr(
        store, 4, traversal="space_major", transfer="overlay", stream=True
    ) as stream_r:
        if hasattr(pa.RecordBatchReader, "from_stream"):  # pyarrow >= 15
            cap_tbl = pa.RecordBatchReader.from_stream(stream_r).read_all()
        else:  # pyarrow 14
            cap_tbl = pa.RecordBatchReader._import_from_c_capsule(
                stream_r.__arrow_c_stream__()
            ).read_all()
        assert cap_tbl.num_rows == sm_tbl.num_rows

    # Test time_agg variants & time_slice
    agg_mean = dggs_stream.scan_zarr(store, 4, time_agg="mean", transfer="overlay")
    agg_min = dggs_stream.scan_zarr(store, 4, time_agg="min", transfer="overlay")
    agg_max = dggs_stream.scan_zarr(store, 4, time_agg="max", transfer="overlay")
    agg_sum = dggs_stream.scan_zarr(store, 4, time_agg="sum", transfer="overlay")
    agg_pool = dggs_stream.scan_zarr(store, 4, time_agg="pool", transfer="overlay")
    assert set(agg_mean.column("time_count").to_pylist()) == {4}
    m_map = {r["h3_index"]: r["value"] for r in agg_mean.to_pylist()}
    lo_map = {r["h3_index"]: r["value"] for r in agg_min.to_pylist()}
    hi_map = {r["h3_index"]: r["value"] for r in agg_max.to_pylist()}
    s_map = {r["h3_index"]: r["value"] for r in agg_sum.to_pylist()}
    for cid in m_map:
        assert lo_map[cid] <= m_map[cid] <= hi_map[cid]
        assert s_map[cid] == pytest.approx(m_map[cid] * 4.0, rel=1e-12)
    assert "mean" in agg_pool.column_names

    sliced = dggs_stream.scan_zarr(store, 4, time_slice=(1, 3), transfer="overlay")
    assert len(set(sliced.column("time").to_pylist())) == 2

    # 4D cube with extra dimension requires `sel`
    vals4 = [
        (100.0 if lvl == 1 else 10.0) + t + 0.1 * y
        for t in range(4)
        for lvl in range(2)
        for y in range(4)
        for x in range(6)
    ]
    store4 = tmp_path / "cube4d.zarr"
    _write_v2_cube(
        store4,
        times=times,
        lats=lats,
        lons=lons,
        chunks=(4, 2, 4, 6),
        values=vals4,
        extra_level=2,
    )
    with pytest.raises(RuntimeError, match="sel="):
        dggs_stream.scan_zarr(store4, 4)
    lvl1 = dggs_stream.scan_zarr(store4, 4, sel={"level": 1}, time_agg="mean")
    assert min(lvl1.column("value").to_pylist()) >= 100.0


def test_multichunk_folds_and_numeric_time(tmp_path: Path) -> None:
    store = tmp_path / "subdaily.zarr"
    times = [0.0, 0.25, 0.5, 0.75]
    values = [1.0, 4.0, 2.0, 9.0]
    _write_v2_cube(
        store,
        times=times,
        lats=[40.0, 41.0],
        lons=[2.0, 3.0],
        chunks=(2, 2, 2),
        values=[v for v in values for _ in range(4)],
    )
    attrs_path = store / "time/.zattrs"
    attrs = json.loads(attrs_path.read_text())
    attrs.update(units="days since 2001-01-01", calendar="360_day")
    attrs_path.write_text(json.dumps(attrs))
    for traversal in ("space_major", "time_major"):
        options = dict(
            traversal=traversal, transfer="assign_centers", kind="continuous", batch_size=2
        )
        table = dggs_stream.scan_zarr(store, 4, **options)
        assert sorted(set(table["time"].to_pylist())) == times
        for agg, expected in [("mean", 4), ("sum", 16), ("min", 1), ("max", 9), ("pool", 4)]:
            folded = dggs_stream.scan_zarr(store, 4, time_agg=agg, **options)
            assert folded.num_rows == 4
            column = "mean" if agg == "pool" else "value"
            assert folded[column].to_pylist() == [expected] * 4


def test_packed_axes_match_physical_coordinates_with_string_sibling(tmp_path: Path) -> None:
    packed = tmp_path / "packed"
    physical = tmp_path / "physical"
    for path, times, lats in [(packed, [0, 1], [5000, 5001]), (physical, [1, 7], [50, 50.01])]:
        _write_v2_cube(
            path,
            times=times,
            lats=lats,
            lons=[1, 1.01],
            chunks=(2, 2, 2),
            values=list(range(1, 9)),
        )

    for axis, scale, offset in [("lat", 0.01, 0), ("time", 6, 1), ("temp", 2, 10)]:
        attrs = packed / axis / ".zattrs"
        doc = json.loads(attrs.read_text())
        doc.update(scale_factor=scale, add_offset=offset)
        attrs.write_text(json.dumps(doc))

    sibling = packed / "station_name"
    sibling.mkdir()
    metadata = json.loads((packed / "lat/.zarray").read_text())
    metadata.update(dtype="|S8", fill_value=None)
    (sibling / ".zarray").write_text(json.dumps(metadata))
    assert dggs_stream.zarr_info(packed, variable="temp")["selected_variable"] == "temp"

    def scan(path: Path) -> pa.Table:
        table = dggs_stream.scan_zarr(
            path,
            9,
            variable="temp",
            kind="continuous",
            transfer="assign_centers",
            scale_offset=False,
        )
        return table.sort_by([("time", "ascending"), ("h3_index", "ascending")])

    expected = scan(physical)
    assert expected.num_rows > 0
    assert scan(packed).equals(expected)


def test_zarr_rollup_merges_the_finest_level(tmp_path: Path) -> None:
    store = tmp_path / "rollup.zarr"
    _write_v2_cube(
        store,
        times=[0.0, 1.0],
        lats=[53.0, 52.0, 51.0, 50.0],
        lons=[1.0, 2.0, 3.0, 4.0],
        chunks=(1, 4, 4),
        values=[float(i * 7 % 11) for i in range(32)],
    )
    opts = dict(grid="healpix", transfer="overlay", statistics=["count", "sum", "mean"])
    rolled = dggs_stream.scan_zarr(store, [5, 7], rollup=True, **opts).to_pylist()
    finest = [r for r in rolled if r["resolution"] == 7]
    assert finest == dggs_stream.scan_zarr(store, 7, **opts).to_pylist()
    coarse = [r for r in rolled if r["resolution"] == 5]
    assert coarse and len(coarse) + len(finest) == len(rolled)
    for time in {r["time"] for r in rolled}:
        for name in ("count", "sum"):
            totals = [sum(r[name] for r in rows if r["time"] == time) for rows in (coarse, finest)]
            assert totals[0] == pytest.approx(totals[1])
    for row in coarse:
        assert row["mean"] == pytest.approx(row["sum"] / row["count"])
    opts["statistics"] = ["mean"]
    assert dggs_stream.scan_zarr(store, [5, 7], rollup="pixels", **opts).num_rows == len(rolled)
    equal = dggs_stream.scan_zarr(store, [5, 7], rollup="equal_area", **opts).to_pylist()
    assert [r["mean"] for r in equal if r["resolution"] == 7] == [r["mean"] for r in finest]
    means = {(r["healpix_index"], r["time"]): r["mean"] for r in equal if r["resolution"] == 5}
    assert means.keys() == {(r["healpix_index"], r["time"]) for r in coarse}
    for row in coarse:
        assert means[row["healpix_index"], row["time"]] == pytest.approx(row["mean"], abs=1.0)
    for bad in (dict(rollup="median"), dict(rollup="equal_area", statistics=["sum"])):
        with pytest.raises(RuntimeError, match="rollup"):
            dggs_stream.scan_zarr(store, [5, 7], **{**opts, **bad})
    with pytest.raises(RuntimeError, match="rollup requires"):
        dggs_stream.scan_zarr(store, [5, 7], grid="healpix", transfer="overlay", rollup=True)


def test_write_zarr_pyramid(tmp_path: Path) -> None:
    store = tmp_path / "cube.zarr"
    _write_v2_cube(
        store,
        times=[0.0, 1.0, 2.0],
        lats=[53.0, 52.0, 51.0, 50.0],
        lons=[1.0, 2.0, 3.0, 4.0],
        chunks=(1, 4, 4),
        values=[float(i * 7 % 11) for i in range(48)],
    )
    out = tmp_path / "pyramid"
    seen = []
    levels = dggs_stream.write_zarr_pyramid(
        store, out, 5, min_level=4, dtype="float64", progress=lambda *step: seen.append(step)
    )
    assert levels == {4: out / "level_4.zarr", 5: out / "level_5.zarr"}
    assert seen[-1] == (3, 3) and seen == sorted(seen)

    name = dggs_stream.zarr_info(store)["selected_variable"]
    scan = dict(grid="healpix", transfer="overlay", rollup="equal_area", statistics=["mean"])
    rows = dggs_stream.scan_zarr(store, [4, 5], **scan).to_pylist()
    times = sorted({row["time"] for row in rows})
    zarr = pytest.importorskip("zarr")
    for level, path in levels.items():
        group = zarr.open_group(path, mode="r")
        values = group[name][:]
        assert values.shape == (3, 12 * 4**level)
        assert group[name].attrs["cell_methods"] == "area: mean"
        assert group["cell"][:].tolist() == list(range(12 * 4**level))
        assert group["time"][:].tolist() == [0, 1, 2]
        want = [row for row in rows if row["resolution"] == level]
        for row in want:
            cell = row["healpix_index"] - 4 * 4**level
            assert values[times.index(row["time"]), cell] == pytest.approx(row["mean"])
        assert (values == values).sum() == len(want)


def test_write_zarr_pyramid_leaves_nothing_behind(tmp_path: Path) -> None:
    store = tmp_path / "cube.zarr"
    _write_v2_cube(
        store,
        times=[0.0, 1.0],
        lats=[52.0, 51.0],
        lons=[1.0, 2.0],
        chunks=(1, 2, 2),
        values=[1.0] * 8,
    )
    out = tmp_path / "pyramid"

    def interrupt(done: int, total: int) -> None:
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        dggs_stream.write_zarr_pyramid(store, out, 3, progress=interrupt)
    with pytest.raises(RuntimeError, match="rollup requires"):
        dggs_stream.write_zarr_pyramid(store, out, 3, statistics=["stddev"])
    with pytest.raises(RuntimeError, match="local directory"):
        dggs_stream.write_zarr_pyramid(store, "s3://bucket/pyramid", 3)
    assert [p.name for p in tmp_path.iterdir()] == ["cube.zarr"]

    # Statistics that do not merge need every level overlaid.
    dggs_stream.write_zarr_pyramid(store, out, 3, statistics=["stddev"], rollup=False)
    with pytest.raises(RuntimeError, match="already exists"):
        dggs_stream.write_zarr_pyramid(store, out, 3)


def test_write_zarr_pyramid_resumes(tmp_path: Path) -> None:
    store = tmp_path / "cube.zarr"
    _write_v2_cube(
        store,
        times=[float(t) for t in range(6)],
        lats=[53.0, 52.0, 51.0, 50.0],
        lons=[1.0, 2.0, 3.0, 4.0],
        chunks=(1, 4, 4),
        values=[float(i * 7 % 11) for i in range(96)],
    )
    whole, out, partial = (tmp_path / name for name in ("whole", "out", "out.partial"))
    dggs_stream.write_zarr_pyramid(store, whole, 4)

    def interrupt(done: int, total: int) -> None:
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        dggs_stream.write_zarr_pyramid(store, out, 4, resume=True, progress=interrupt)
    assert partial.is_dir() and not out.exists()

    # A process that dies leaves its lock and what it saved.
    script = (
        "import os, sys\n"
        "sys.path.insert(0, sys.argv[3])\n"
        "import dggs_stream\n"
        "dggs_stream.write_zarr_pyramid(sys.argv[1], sys.argv[2], 4, resume=True,\n"
        "    progress=lambda done, total: os._exit(7))\n"
    )
    # pytest may have found the package by a path the child does not inherit.
    package = Path(dggs_stream.__file__).parents[1]
    args = [str(path) for path in (store, out, package)]
    died = subprocess.run([sys.executable, "-c", script, *args], check=False)
    assert died.returncode == 7
    assert partial.is_dir() and not out.exists()

    with pytest.raises(RuntimeError, match="another dtype"):
        dggs_stream.write_zarr_pyramid(store, out, 4, dtype="float64", resume=True)
    levels = dggs_stream.write_zarr_pyramid(store, out, 4, resume=True)
    assert levels[4] == out / "level_4.zarr"
    assert not partial.exists()

    def files(root: Path) -> dict:
        return {p.relative_to(root): p.read_bytes() for p in root.rglob("*") if p.is_file()}

    assert files(out) == files(whole)
    with pytest.raises(RuntimeError, match="already exists"):
        dggs_stream.write_zarr_pyramid(store, out, 4, resume=True)


def test_zarr_projected_statistics(tmp_path: Path) -> None:
    store = tmp_path / "stats.zarr"
    _write_v2_cube(
        store,
        times=[0.0, 1.0, 2.0],
        lats=[53.0, 52.0, 51.0, 50.0],
        lons=[1.0, 2.0, 3.0, 4.0],
        chunks=(1, 4, 4),
        values=[3.0] * 16 + [float("nan")] * 16 + [-4.0] * 16,
    )
    opts = dict(grid="healpix", transfer="overlay", nodata_policy="emit")
    full = dggs_stream.scan_zarr(store, 5, **opts)
    assert full.num_rows > 0
    for names in (
        ["mean", "count", "sum", "coverage"],
        ["stddev", "mean", "max", "min", "variance", "rms"],
        ["mean", "p95", "median", "iqr", "coverage"],
    ):
        table = dggs_stream.scan_zarr(store, 5, statistics=names, batch_size=3, **opts)
        assert table.column_names == full.column_names[:3] + names + full.column_names[-1:]
        assert table.num_rows == full.num_rows
        assert table["mean"].to_pylist() == pytest.approx(full["mean"].to_pylist())
        assert table["mean"].null_count > 0
        for row in table.to_pylist():
            mean = row["mean"]
            if "coverage" in names:
                assert row["coverage"] == pytest.approx(float(mean is not None))
            if "variance" in names:
                assert row["variance"] == (None if mean is None else 0.0)
                assert row["rms"] == (None if mean is None else abs(mean))
            if "p95" in names:
                assert row["p95"] == row["median"] == mean

    with pytest.raises(RuntimeError, match="duplicate"):
        dggs_stream.scan_zarr(store, 5, statistics=["min", "min"], **opts)
    with pytest.raises(RuntimeError, match="coverage"):
        dggs_stream.scan_zarr(store, 5, statistics=["coverage"], transfer="interpolate")
    with pytest.raises(RuntimeError, match="rollup"):
        dggs_stream.scan_zarr(store, [4, 5], grid="healpix", transfer="overlay", rollup="")


def test_write_zarr_pyramid_validation_and_unscaled_int16(tmp_path: Path) -> None:
    import json
    import struct

    store = tmp_path / "int16.zarr"
    store.mkdir()
    (store / ".zgroup").write_text(json.dumps({"zarr_format": 2}))

    def write_1d(name: str, values: list[float], units: str) -> None:
        d = store / name
        d.mkdir()
        (d / ".zarray").write_text(
            json.dumps(
                {
                    "zarr_format": 2,
                    "shape": [len(values)],
                    "chunks": [len(values)],
                    "dtype": "<f8",
                    "compressor": None,
                    "fill_value": None,
                    "filters": None,
                    "order": "C",
                }
            )
        )
        (d / ".zattrs").write_text(json.dumps({"_ARRAY_DIMENSIONS": [name], "units": units}))
        (d / "0").write_bytes(struct.pack(f"<{len(values)}d", *values))

    write_1d("time", [0.0, 1.0], "hours since 2025-01-01")
    write_1d("lat", [52.0, 51.0], "degrees_north")
    write_1d("lon", [1.0, 2.0], "degrees_east")
    v = store / "dem"
    v.mkdir()
    (v / ".zarray").write_text(
        json.dumps(
            {
                "zarr_format": 2,
                "shape": [2, 2, 2],
                "chunks": [1, 2, 2],
                "dtype": "<i2",
                "compressor": None,
                "fill_value": None,
                "filters": None,
                "order": "C",
            }
        )
    )
    (v / ".zattrs").write_text(
        json.dumps({"_ARRAY_DIMENSIONS": ["time", "lat", "lon"], "units": "m"})
    )
    (v / "0.0.0").write_bytes(struct.pack("<4h", 10, 20, 30, 40))
    (v / "1.0.0").write_bytes(struct.pack("<4h", 15, 25, 35, 45))

    out = tmp_path / "pyramid"
    with pytest.raises(ValueError, match="variables must not be empty"):
        dggs_stream.write_zarr_pyramid(store, out, 3, variables=[])
    with pytest.raises(RuntimeError, match="rollup"):
        dggs_stream.write_zarr_pyramid(store, out, 3, rollup="")

    levels = dggs_stream.write_zarr_pyramid(store, out, 4, min_level=3, variables=["dem"])
    assert set(levels) == {3, 4}
    assert all(p.is_dir() for p in levels.values())
