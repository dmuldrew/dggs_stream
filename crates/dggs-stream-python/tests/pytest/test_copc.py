"""Tests for `copc_info`, `scan_copc`, and `CopcCellsReader`."""

from __future__ import annotations

import struct
from pathlib import Path

import pyarrow as pa
import pytest

import dggs_stream

SAMPLE_COPC = Path(__file__).resolve().parents[1] / "data" / "sample_forest.copc.laz"


def _build_vlr(user_id: str, record_id: int, payload: bytes) -> bytes:
    uid = user_id.encode("ascii")[:16].ljust(16, b"\x00")
    return struct.pack("<H16sHH32s", 0, uid, record_id, len(payload), b"\x00" * 32) + payload


def _write_uncompressed_las(path: Path, with_geokeys: bool = True) -> None:
    scale = (0.001, 0.001, 0.001)
    offset = (500_000.0, 4_200_000.0, 0.0)
    points = [
        # (x, y, z, intensity, ret, nret, cls, flags)
        (505_000.0, 4_250_000.0, 100.0, 200, 1, 1, 2, 0),
        (505_002.0, 4_250_002.0, 118.0, 420, 1, 2, 5, 0),
        (505_002.0, 4_250_002.0, 100.4, 150, 2, 2, 2, 0),
        (505_002.0, 4_250_002.0, 999.0, 999, 1, 1, 5, 0b100),  # withheld (LAS 1.0..1.3 bit 7 of cls)
    ]
    vlrs = b""
    num_vlrs = 0
    if with_geokeys:
        geokeys = struct.pack("<12H", 1, 1, 0, 2, 1024, 0, 1, 1, 3072, 0, 1, 32610)
        vlrs += _build_vlr("LASF_Projection", 34735, geokeys)
        num_vlrs = 1

    header_size = 227
    off_pts = header_size + len(vlrs)
    header = bytearray(header_size)
    header[0:4] = b"LASF"
    header[24:26] = struct.pack("<BB", 1, 2)
    struct.pack_into("<HII", header, 94, header_size, off_pts, num_vlrs)
    struct.pack_into("<BHI", header, 104, 0, 20, len(points))
    struct.pack_into("<3d", header, 131, *scale)
    struct.pack_into("<3d", header, 155, *offset)
    xs = [p[0] for p in points]
    ys = [p[1] for p in points]
    zs = [p[2] for p in points]
    struct.pack_into("<6d", header, 179, max(xs), min(xs), max(ys), min(ys), max(zs), min(zs))

    recs = bytearray()
    for x, y, z, inten, ret, nret, cls, flags in points:
        ix = round((x - offset[0]) / scale[0])
        iy = round((y - offset[1]) / scale[1])
        iz = round((z - offset[2]) / scale[2])
        ret_b = (ret & 0x07) | ((nret & 0x07) << 3)
        cls_b = (cls & 0x1F) | ((flags & 0x07) << 5)
        recs.extend(struct.pack("<iiiHBBBBH", ix, iy, iz, inten, ret_b, cls_b, 0, 0, 0))
    path.write_bytes(bytes(header) + vlrs + bytes(recs))


def test_copc_info_metadata_and_vertical_crs() -> None:
    info = dggs_stream.copc_info(str(SAMPLE_COPC))
    assert info["is_copc"] is True
    assert info["is_compressed"] is True
    assert info["version"] == "1.4"
    assert info["point_format"] == 6
    assert info["point_count"] == 30
    assert info["hierarchy_nodes"] == 5
    assert info["max_depth"] == 2
    assert info["epsg"] == 32610
    assert info["vertical_crs"] == "NAVD88 height"
    assert info["bounds_certified"] is True
    assert info["header_bytes_read"] < info["file_bytes"]


def test_copc_canopy_height_and_early_eviction() -> None:
    with dggs_stream.scan_copc(
        str(SAMPLE_COPC),
        7,
        mode="canopy",
        canopy_quantile=0.95,
        stream=True,
    ) as reader:
        batches = list(reader)
        stats = reader.stats

    assert stats["evicting"] is True
    table = pa.Table.from_batches(batches, schema=reader.schema)
    assert table.num_rows == 5
    # Withheld point at 999m and noise point at 300m are excluded.
    rows = table.to_pylist()
    heights = sorted(r["canopy_height"] for r in rows)
    assert heights[0] == pytest.approx(2.966666, abs=0.5)
    assert heights[-1] >= 25.0
    assert all(r["point_count"] >= 3 for r in rows)
    assert all(r["first_return_count"] >= 1 for r in rows)
    # Streaming eviction kept fewer peak cells open than emitted overall.
    assert 0 < stats["peak_cells"] < table.num_rows


def test_copc_lod_bbox_filters_and_arrow_stream() -> None:
    full = dggs_stream.scan_copc(str(SAMPLE_COPC), 7, mode="z", quantiles=["p50", "p95"])
    full_meta = full.schema.metadata
    assert full_meta[b"evicting"] == b"True"
    assert int(full_meta[b"nodes_read"]) == 5

    # target_spacing=1000 selects depth 0 only (northern stands only -> fewer nodes & bytes).
    coarse = dggs_stream.scan_copc(str(SAMPLE_COPC), 7, mode="z", target_spacing=1000.0)
    coarse_meta = coarse.schema.metadata
    assert int(coarse_meta[b"nodes_read"]) == 1
    assert int(coarse_meta[b"bytes_read"]) < int(full_meta[b"bytes_read"])

    # Returns & class filter match density mode.
    first_only = dggs_stream.scan_copc(
        str(SAMPLE_COPC),
        7,
        mode="density",
        returns="first",
        classes=[2],
    )
    assert first_only.num_rows == 5
    assert sum(first_only.column("count").to_pylist()) == 12.0

    # Stream capsule interoperability with pyarrow.RecordBatchReader.from_stream.
    with dggs_stream.scan_copc(str(SAMPLE_COPC), 7, mode="intensity", stream=True) as r:
        if hasattr(pa.RecordBatchReader, "from_stream"):  # pyarrow >= 15
            pa_reader = pa.RecordBatchReader.from_stream(r)
        else:  # pyarrow 14
            pa_reader = pa.RecordBatchReader._import_from_c_capsule(
                r.__arrow_c_stream__()
            )
        streamed = pa_reader.read_all()
        assert streamed.num_rows == full.num_rows


def test_copc_categorical_all_grids_and_partials() -> None:
    for grid in ("h3", "a5", "s2", "healpix"):
        tbl = dggs_stream.scan_copc(str(SAMPLE_COPC), 4, grid=grid, mode="classification")
        assert tbl.num_rows >= 1
        assert tbl.schema.names[0] == f"{grid}_index"
        assert all(f > 0.0 and f <= 1.0 for f in tbl.column("majority_fraction").to_pylist())

    part = dggs_stream.scan_copc(str(SAMPLE_COPC), 7, mode="z", partial=True)
    merged = dggs_stream.merge_partials(part)
    direct = dggs_stream.scan_copc(str(SAMPLE_COPC), 7, mode="z")
    assert merged.sort_by("h3_index").column("mean") == direct.sort_by("h3_index").column("mean")


def test_plain_las_fallback_and_errors(tmp_path: Path) -> None:
    las_path = tmp_path / "sample.las"
    _write_uncompressed_las(las_path, with_geokeys=True)

    info = dggs_stream.copc_info(str(las_path))
    assert info["is_copc"] is False
    assert info["epsg"] == 32610

    chm = dggs_stream.scan_copc(str(las_path), 7, mode="canopy")
    assert chm.num_rows == 1
    assert chm.column("canopy_height").to_pylist()[0] == pytest.approx(17.8, abs=0.05)

    no_crs = tmp_path / "no_crs.las"
    _write_uncompressed_las(no_crs, with_geokeys=False)
    with pytest.raises(RuntimeError, match="CRS"):
        dggs_stream.scan_copc(str(no_crs), 7)

    with_override = dggs_stream.scan_copc(str(no_crs), 7, crs="EPSG:32610", mode="canopy")
    assert with_override.num_rows == 1

    with pytest.raises(ValueError, match="unknown grid"):
        dggs_stream.scan_copc(str(las_path), 7, grid="bad_grid")


@pytest.mark.parametrize("mode", ["z", "classification", "canopy"])
def test_empty_projection_retains_cell_count(mode: str) -> None:
    path = str(SAMPLE_COPC)
    expected = dggs_stream.scan_copc(path, 7, mode=mode).num_rows
    assert expected > 0
    table = dggs_stream.scan_copc(path, 7, mode=mode, columns=[])
    assert table.num_columns == 0
    assert table.num_rows == expected
    assert table.schema.metadata[b"nodes_read"] == b"5"
    with dggs_stream.scan_copc(path, 7, mode=mode, columns=[], stream=True) as reader:
        assert sum(batch.num_rows for batch in reader) == expected


def test_canopy_repeated_projection() -> None:
    columns = ["canopy_top", "point_count", "canopy_top"]
    table = dggs_stream.scan_copc(str(SAMPLE_COPC), 7, mode="canopy", columns=columns)
    assert table.column_names == columns
    assert table.column(0).equals(table.column(2))
