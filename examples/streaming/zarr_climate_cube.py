"""Zarr v2/v3, Kerchunk v1, and Rotated-Pole Climate Cube Worked Example.

Demonstrates `zarrs`-backed Zarr ingestion without `zarr`, `xarray`, or NetCDF/HDF5 C deps:
1. Zarr v2 time-major cube (`chunks=(1, 8, 12)`), south-up `lat`, CF `scale_factor`/`add_offset`,
   and CF `days since 2025-01-01` time coordinates -> UTC timestamps.
2. Zarr v3 space-major cube (`chunks=(12, 8, 12)`) showing `traversal="space_major"` reading
   4 chunks instead of 48 (`time_major`), with identical long and `time_agg="mean"` outputs.
3. Kerchunk v1 virtual reference JSON (`[uri, offset, length]` byte ranges into a packed
   binary file) matching the Zarr store bit-for-bit.
4. Ellipsoidal `ground_area=True` on a latitude-gradient global grid, removing high-latitude
   oversampling bias on regular lon/lat grids.
5. CORDEX-style `rotated_latitude_longitude` (`ob_tran`) Zarr cube mapped onto WGS84 cells.

Run directly with:
    python examples/streaming/zarr_climate_cube.py
"""

from __future__ import annotations

import json
import os
import struct
import tempfile
import zlib
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import pyarrow as pa  # type: ignore

import dggs_stream


def _pack_f64(vals: Sequence[float]) -> bytes:
    return struct.pack(f"<{len(vals)}d", *vals)


def _gzip_compress(raw: bytes) -> bytes:
    comp = zlib.compressobj(level=1, wbits=16 + zlib.MAX_WBITS)
    return comp.compress(raw) + comp.flush()


def _write_v2_f64_1d(root: Path, name: str, vals: Sequence[float], attrs: Dict[str, Any]) -> None:
    arr_dir = root / name
    arr_dir.mkdir(parents=True, exist_ok=True)
    (arr_dir / ".zarray").write_text(
        json.dumps(
            {
                "zarr_format": 2,
                "shape": [len(vals)],
                "chunks": [len(vals)],
                "dtype": "<f8",
                "compressor": None,
                "fill_value": None,
                "filters": None,
                "order": "C",
            }
        )
    )
    (arr_dir / ".zattrs").write_text(json.dumps(attrs))
    (arr_dir / "0").write_bytes(_pack_f64(vals))


def _write_climate_v2(
    root: Path,
    *,
    times: Sequence[float],
    lats: Sequence[float],
    lons: Sequence[float],
    chunks: Tuple[int, int, int],
    raw_i16: Sequence[int],
    scale_factor: float = 0.01,
    add_offset: float = 273.15,
) -> None:
    root.mkdir(parents=True, exist_ok=True)
    (root / ".zgroup").write_text(json.dumps({"zarr_format": 2}))
    _write_v2_f64_1d(
        root,
        "time",
        times,
        {
            "_ARRAY_DIMENSIONS": ["time"],
            "units": "days since 2025-01-01 00:00:00",
            "calendar": "proleptic_gregorian",
        },
    )
    _write_v2_f64_1d(root, "lat", lats, {"_ARRAY_DIMENSIONS": ["lat"], "units": "degrees_north"})
    _write_v2_f64_1d(root, "lon", lons, {"_ARRAY_DIMENSIONS": ["lon"], "units": "degrees_east"})

    nt, ny, nx = len(times), len(lats), len(lons)
    ct, cy, cx = chunks
    vdir = root / "t2m"
    vdir.mkdir(parents=True, exist_ok=True)
    (vdir / ".zarray").write_text(
        json.dumps(
            {
                "zarr_format": 2,
                "shape": [nt, ny, nx],
                "chunks": [ct, cy, cx],
                "dtype": "<i2",
                "compressor": {"id": "zlib", "level": 1},
                "fill_value": -32768,
                "filters": None,
                "order": "C",
            }
        )
    )
    (vdir / ".zattrs").write_text(
        json.dumps(
            {
                "_ARRAY_DIMENSIONS": ["time", "lat", "lon"],
                "units": "K",
                "scale_factor": scale_factor,
                "add_offset": add_offset,
            }
        )
    )
    for tc in range((nt + ct - 1) // ct):
        for yc in range((ny + cy - 1) // cy):
            for xc in range((nx + cx - 1) // cx):
                buf = bytearray()
                for dt in range(ct):
                    t = tc * ct + dt
                    for dy in range(cy):
                        y = yc * cy + dy
                        for dx in range(cx):
                            x = xc * cx + dx
                            val = (
                                raw_i16[(t * ny + y) * nx + x]
                                if t < nt and y < ny and x < nx
                                else -32768
                            )
                            buf.extend(struct.pack("<h", val))
                (vdir / f"{tc}.{yc}.{xc}").write_bytes(zlib.compress(bytes(buf), level=1))


def _write_climate_v3(
    root: Path,
    *,
    times: Sequence[float],
    lats: Sequence[float],
    lons: Sequence[float],
    chunks: Tuple[int, int, int],
    raw_i16: Sequence[int],
    scale_factor: float = 0.01,
    add_offset: float = 273.15,
) -> Dict[Tuple[int, int, int], bytes]:
    root.mkdir(parents=True, exist_ok=True)
    (root / "zarr.json").write_text(json.dumps({"zarr_format": 3, "node_type": "group"}))

    def _v3_1d(name: str, vals: Sequence[float], attrs: Dict[str, Any]) -> None:
        d = root / name
        (d / "c").mkdir(parents=True, exist_ok=True)
        (d / "zarr.json").write_text(
            json.dumps(
                {
                    "zarr_format": 3,
                    "node_type": "array",
                    "shape": [len(vals)],
                    "data_type": "float64",
                    "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [len(vals)]}},
                    "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
                    "codecs": [{"name": "bytes", "configuration": {"endian": "little"}}],
                    "fill_value": "NaN",
                    "dimension_names": [name],
                    "attributes": attrs,
                }
            )
        )
        (d / "c" / "0").write_bytes(_pack_f64(vals))

    _v3_1d(
        "time",
        times,
        {"units": "days since 2025-01-01 00:00:00", "calendar": "proleptic_gregorian"},
    )
    _v3_1d("lat", lats, {"units": "degrees_north"})
    _v3_1d("lon", lons, {"units": "degrees_east"})

    nt, ny, nx = len(times), len(lats), len(lons)
    ct, cy, cx = chunks
    vdir = root / "t2m"
    vdir.mkdir(parents=True, exist_ok=True)
    (vdir / "zarr.json").write_text(
        json.dumps(
            {
                "zarr_format": 3,
                "node_type": "array",
                "shape": [nt, ny, nx],
                "data_type": "int16",
                "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [ct, cy, cx]}},
                "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
                "codecs": [
                    {"name": "bytes", "configuration": {"endian": "little"}},
                    {"name": "gzip", "configuration": {"level": 1}},
                ],
                "fill_value": -32768,
                "dimension_names": ["time", "lat", "lon"],
                "attributes": {
                    "_FillValue": -32768,
                    "units": "K",
                    "scale_factor": scale_factor,
                    "add_offset": add_offset,
                },
            }
        )
    )
    chunk_blobs: Dict[Tuple[int, int, int], bytes] = {}
    for tc in range((nt + ct - 1) // ct):
        for yc in range((ny + cy - 1) // cy):
            for xc in range((nx + cx - 1) // cx):
                buf = bytearray()
                for dt in range(ct):
                    t = tc * ct + dt
                    for dy in range(cy):
                        y = yc * cy + dy
                        for dx in range(cx):
                            x = xc * cx + dx
                            val = (
                                raw_i16[(t * ny + y) * nx + x]
                                if t < nt and y < ny and x < nx
                                else -32768
                            )
                            buf.extend(struct.pack("<h", val))
                gz = _gzip_compress(bytes(buf))
                chunk_dir = vdir / "c" / str(tc) / str(yc)
                chunk_dir.mkdir(parents=True, exist_ok=True)
                (chunk_dir / str(xc)).write_bytes(gz)
                chunk_blobs[(tc, yc, xc)] = gz
    return chunk_blobs


def _write_kerchunk_for_v3(
    json_path: Path,
    bin_path: Path,
    v3_root: Path,
    chunk_blobs: Dict[Tuple[int, int, int], bytes],
) -> None:
    """Pack Zarr v3 metadata + compressed chunks into one binary file referenced via Kerchunk v1."""
    refs: Dict[str, Any] = {
        "zarr.json": (v3_root / "zarr.json").read_text(),
        "time/zarr.json": (v3_root / "time/zarr.json").read_text(),
        "lat/zarr.json": (v3_root / "lat/zarr.json").read_text(),
        "lon/zarr.json": (v3_root / "lon/zarr.json").read_text(),
        "t2m/zarr.json": (v3_root / "t2m/zarr.json").read_text(),
    }
    blob = bytearray(b"NCVIRTUAL_BLOB_V1")
    for name in ("time", "lat", "lon"):
        raw = (v3_root / name / "c" / "0").read_bytes()
        off = len(blob)
        blob.extend(raw)
        refs[f"{name}/c/0"] = ["{{archive}}", off, len(raw)]
    for (tc, yc, xc), gz in sorted(chunk_blobs.items()):
        off = len(blob)
        blob.extend(gz)
        refs[f"t2m/c/{tc}/{yc}/{xc}"] = ["{{archive}}", off, len(gz)]
    bin_path.write_bytes(bytes(blob))
    doc = {"version": 1, "templates": {"archive": bin_path.name}, "refs": refs}
    json_path.write_text(json.dumps(doc))


def _write_cordex_rotated_pole(root: Path) -> None:
    """Create a 2-step CORDEX-style rotated-pole Zarr v2 cube over Western/Central Europe."""
    root.mkdir(parents=True, exist_ok=True)
    (root / ".zgroup").write_text(json.dumps({"zarr_format": 2}))
    times = [0.0, 1.0]
    rlats = [-4.0 + i * 1.0 for i in range(8)]
    rlons = [-8.0 + j * 1.0 for j in range(12)]
    _write_v2_f64_1d(
        root,
        "time",
        times,
        {"_ARRAY_DIMENSIONS": ["time"], "units": "days since 2025-06-01"},
    )
    _write_v2_f64_1d(root, "rlat", rlats, {"_ARRAY_DIMENSIONS": ["rlat"]})
    _write_v2_f64_1d(root, "rlon", rlons, {"_ARRAY_DIMENSIONS": ["rlon"]})

    gm_dir = root / "rotated_pole"
    gm_dir.mkdir(parents=True, exist_ok=True)
    (gm_dir / ".zarray").write_text(
        json.dumps(
            {
                "zarr_format": 2,
                "shape": [1],
                "chunks": [1],
                "dtype": "|u1",
                "compressor": None,
                "fill_value": 0,
                "filters": None,
                "order": "C",
            }
        )
    )
    (gm_dir / ".zattrs").write_text(
        json.dumps(
            {
                "grid_mapping_name": "rotated_latitude_longitude",
                "grid_north_pole_latitude": 39.25,
                "grid_north_pole_longitude": -162.0,
                "north_pole_grid_longitude": 0.0,
            }
        )
    )

    vdir = root / "tas"
    vdir.mkdir(parents=True, exist_ok=True)
    (vdir / ".zarray").write_text(
        json.dumps(
            {
                "zarr_format": 2,
                "shape": [2, 8, 12],
                "chunks": [2, 8, 12],
                "dtype": "<f4",
                "compressor": None,
                "fill_value": "NaN",
                "filters": None,
                "order": "C",
            }
        )
    )
    (vdir / ".zattrs").write_text(
        json.dumps(
            {
                "_ARRAY_DIMENSIONS": ["time", "rlat", "rlon"],
                "grid_mapping": "rotated_pole",
                "units": "K",
            }
        )
    )
    buf = bytearray()
    for t in range(2):
        for y in range(8):
            for x in range(12):
                val = 285.0 + 1.5 * t + 0.2 * y - 0.1 * x
                buf.extend(struct.pack("<f", val))
    (vdir / "0.0.0").write_bytes(bytes(buf))


def _write_global_gradient_v2(root: Path) -> List[float]:
    """Create a 2D northern high-latitude lon/lat cube where value = lat to show ground_area."""
    root.mkdir(parents=True, exist_ok=True)
    (root / ".zgroup").write_text(json.dumps({"zarr_format": 2}))
    lats = [50.5 + i * 1.0 for i in range(25)]
    lons = [-4.5 + j * 1.0 for j in range(20)]
    _write_v2_f64_1d(root, "lat", lats, {"_ARRAY_DIMENSIONS": ["lat"], "units": "degrees_north"})
    _write_v2_f64_1d(root, "lon", lons, {"_ARRAY_DIMENSIONS": ["lon"], "units": "degrees_east"})
    vdir = root / "albedo_proxy"
    vdir.mkdir(parents=True, exist_ok=True)
    (vdir / ".zarray").write_text(
        json.dumps(
            {
                "zarr_format": 2,
                "shape": [25, 20],
                "chunks": [25, 20],
                "dtype": "<f4",
                "compressor": None,
                "fill_value": "NaN",
                "filters": None,
                "order": "C",
            }
        )
    )
    (vdir / ".zattrs").write_text(json.dumps({"_ARRAY_DIMENSIONS": ["lat", "lon"]}))
    buf = bytearray()
    for lat in lats:
        for _lon in lons:
            buf.extend(struct.pack("<f", lat))
    (vdir / "0.0").write_bytes(bytes(buf))
    return lats


def run_demo(work_dir: Optional[str] = None) -> Dict[str, Any]:
    """Run all Zarr v2/v3/Kerchunk/rotated-pole/ground-area demonstrations and return metrics."""
    tmp_ctx = tempfile.TemporaryDirectory() if work_dir is None else None
    try:
        base = Path(work_dir) if work_dir is not None else Path(tmp_ctx.name)  # type: ignore[union-attr]
        base.mkdir(parents=True, exist_ok=True)

        times = [float(i) for i in range(12)]
        lats = [36.5 + i * 1.0 for i in range(16)]  # south-up
        lons = [-6.5 + j * 1.0 for j in range(24)]
        raw_i16: List[int] = []
        for t in range(12):
            for y in range(16):
                for x in range(24):
                    raw_i16.append(1200 + 25 * t - 30 * y + 5 * x)

        v2_path = base / "era5_v2.zarr"
        v3_path = base / "era5_v3.zarr"
        _write_climate_v2(
            v2_path, times=times, lats=lats, lons=lons, chunks=(1, 8, 12), raw_i16=raw_i16
        )
        chunk_blobs = _write_climate_v3(
            v3_path, times=times, lats=lats, lons=lons, chunks=(12, 8, 12), raw_i16=raw_i16
        )

        # 1. Long stream comparison: V2 TimeMajor (48 chunks) vs V3 SpaceMajor (4 chunks)
        with dggs_stream.scan_zarr(
            v2_path, 3, transfer="overlay", traversal="time_major", stream=True
        ) as r_v2:
            tbl_v2 = r_v2.read_all()
            v2_chunks = r_v2.chunks_read

        with dggs_stream.scan_zarr(
            v3_path, 3, transfer="overlay", traversal="auto", stream=True
        ) as r_v3:
            tbl_v3 = r_v3.read_all()
            v3_chunks = r_v3.chunks_read
            v3_traversal = r_v3.traversal

        assert v3_traversal == "space_major"
        assert v3_chunks == 4
        assert v2_chunks == 48
        assert pa.types.is_timestamp(tbl_v3.schema.field("time").type)

        map_v2 = {
            (r["h3_index"], r["time"]): r["mean"] for r in tbl_v2.to_pylist()
        }
        map_v3 = {
            (r["h3_index"], r["time"]): r["mean"] for r in tbl_v3.to_pylist()
        }
        assert len(map_v2) == len(map_v3) > 0
        for k, val in map_v2.items():
            assert abs(val - map_v3[k]) < 1e-9

        # 2. Temporal fold + Kerchunk v1 byte-range reference store
        fold_v3 = dggs_stream.scan_zarr(
            v3_path, "auto", time_agg="mean", transfer="overlay"
        )
        kc_json = base / "era5_kerchunk.json"
        kc_bin = base / "archive.bin"
        _write_kerchunk_for_v3(kc_json, kc_bin, v3_path, chunk_blobs)
        fold_kc = dggs_stream.scan_zarr(
            kc_json, "auto", time_agg="mean", transfer="overlay"
        )
        m_v3 = {r["h3_index"]: r["value"] for r in fold_v3.to_pylist()}
        m_kc = {r["h3_index"]: r["value"] for r in fold_kc.to_pylist()}
        assert m_v3 == m_kc

        # 3. Ground-area weighting removes high-latitude lon/lat bias
        glob_path = base / "global_grad.zarr"
        grad_lats = _write_global_gradient_v2(glob_path)
        unweighted = dggs_stream.scan_zarr(glob_path, 3, transfer="overlay")
        weighted = dggs_stream.scan_zarr(
            glob_path, 3, transfer="overlay", ground_area=True
        )
        raw_grid_mean = sum(grad_lats) / len(grad_lats)
        uw_vals = unweighted.column("mean").to_pylist()
        uw_global_mean = sum(uw_vals) / len(uw_vals)
        ga_vals = weighted.column("area_weighted_mean").to_pylist()
        ga_areas = weighted.column("retained_area_m2").to_pylist()
        ga_global_mean = sum(v * a for v, a in zip(ga_vals, ga_areas)) / sum(ga_areas)
        assert ga_global_mean < uw_global_mean < raw_grid_mean

        # 4. Rotated-pole CORDEX cube
        cordex_path = base / "cordex_eur11.zarr"
        _write_cordex_rotated_pole(cordex_path)
        cordex_info = dggs_stream.zarr_info(cordex_path)
        assert "+proj=ob_tran" in cordex_info["crs"]
        cordex_cells = dggs_stream.scan_zarr(cordex_path, 3, time_agg="mean")
        lat_center = dggs_stream.h3_to_lat(cordex_cells.column("h3_index")[0].as_py())
        assert 35.0 <= lat_center <= 60.0

        return {
            "v2_chunks_read": v2_chunks,
            "v3_chunks_read": v3_chunks,
            "v3_traversal": v3_traversal,
            "long_rows": tbl_v3.num_rows,
            "kerchunk_cells": fold_kc.num_rows,
            "unweighted_global_mean": uw_global_mean,
            "ground_area_global_mean": ga_global_mean,
            "cordex_cells": cordex_cells.num_rows,
            "cordex_crs": cordex_info["crs"],
        }
    finally:
        if tmp_ctx is not None:
            tmp_ctx.cleanup()


def main() -> None:
    res = run_demo(os.environ.get("ZARR_DEMO_DIR"))
    print(
        f"Long output (12 steps): {res['long_rows']} rows | "
        f"time_major read {res['v2_chunks_read']} Zarr chunks vs "
        f"{res['v3_traversal']} read {res['v3_chunks_read']} Zarr chunks"
    )
    print(f"Kerchunk v1 exact match: {res['kerchunk_cells']} cells folded across 12 steps")
    print(
        f"Global lon/lat gradient: unweighted cell mean = {res['unweighted_global_mean']:.2f} vs "
        f"ellipsoidal ground_area mean = {res['ground_area_global_mean']:.2f}"
    )
    print(
        f"CORDEX rotated-pole cube ({res['cordex_crs']}): "
        f"{res['cordex_cells']} WGS84 H3 cells"
    )


if __name__ == "__main__":
    main()
