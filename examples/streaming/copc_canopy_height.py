"""COPC / LAZ LiDAR canopy height & ground elevation on DGGS cells.

Demonstrates streaming a Cloud-Optimized Point Cloud (`.copc.laz`) over HTTP/S3 or
from local disk onto H3 cells with:
  1. Metadata & octree inspection (`copc_info`) — header + hierarchy only, zero points read.
  2. Coarse LOD preview (`target_spacing` / `max_depth`) — skips deep octree voxels.
  3. Single-pass canopy height model (`mode="canopy"`, `canopy_quantile=0.95`) — computes
     bare-earth elevation (`ground_min`, `ground_mean`), canopy top height, `canopy_height`,
     point density, and first-return counts while evicting completed cells north-to-south.
  4. Categorical ASPRS land-cover / classification fractions (`mode="classification"`).

Run with the bundled synthetic multi-depth forest COPC fixture:
    python3 examples/streaming/copc_canopy_height.py

Or point it at any local `.copc.laz` / `.laz` / `.las` file or `https://` / `s3://` URL:
    python3 examples/streaming/copc_canopy_height.py path/to/tile.copc.laz --res 9
"""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

import dggs_stream

DEFAULT_SAMPLE = (
    Path(__file__).resolve().parents[2]
    / "crates"
    / "dggs-stream-python"
    / "tests"
    / "data"
    / "sample_forest.copc.laz"
)


def summarize_copc(
    path: str,
    *,
    resolution: int = 7,
    grid: str = "h3",
    canopy_quantile: float = 0.95,
) -> dict[str, Any]:
    """Run metadata inspection, coarse LOD preview, full canopy-height scan, and class mix."""
    info = dggs_stream.copc_info(path)
    print(f"File: {path}")
    print(
        f"  Format: LAS {info['version']} (point format {info['point_format']}, "
        f"compressed={info['is_compressed']}, copc={info['is_copc']})"
    )
    print(
        f"  Points: {info['point_count']:,} | Octree nodes: {info['hierarchy_nodes']} "
        f"(max_depth={info['max_depth']}, root_spacing={info['root_spacing']})"
    )
    print(
        f"  CRS: EPSG:{info['epsg']} | Vertical datum: {info['vertical_crs']} "
        f"(bounds_certified={info['bounds_certified']})"
    )
    print(
        f"  Metadata-only bytes read: {info['header_bytes_read']:,} / "
        f"{info['file_bytes']:,} ({info['header_range_requests']} range reqs)"
    )

    # 1. Coarse LOD preview (stops once octree spacing <= target_spacing).
    lod_spacing = (info.get("root_spacing") or 500.0) * 0.5
    lod_table = dggs_stream.scan_copc(
        path,
        resolutions=resolution,
        grid=grid,
        mode="z",
        target_spacing=lod_spacing,
    )
    lod_meta = {k.decode(): v.decode() for k, v in (lod_table.schema.metadata or {}).items()}
    print(
        f"\nCoarse LOD preview (target_spacing={lod_spacing}): "
        f"{lod_table.num_rows} cells from {lod_meta['nodes_read']}/"
        f"{info['hierarchy_nodes']} nodes ({lod_meta['bytes_read']} bytes)"
    )

    # 2. Full single-pass Canopy Height Model (CHM) with north-to-south eviction.
    chm_batches = []
    with dggs_stream.scan_copc(
        path,
        resolutions=resolution,
        grid=grid,
        mode="canopy",
        canopy_quantile=canopy_quantile,
        stream=True,
    ) as reader:
        for batch in reader:
            if batch.num_rows > 0:
                chm_batches.append(batch)
        chm_stats = reader.stats

    import pyarrow as pa  # type: ignore

    chm_table = pa.Table.from_batches(chm_batches, schema=reader.schema)
    index_col = chm_table.schema.names[0]
    print(
        f"\nCanopy height scan (evicting={chm_stats['evicting']}, "
        f"peak_cells={chm_stats['peak_cells']}/{chm_table.num_rows}, "
        f"nodes_read={chm_stats['nodes_read']}/{chm_stats['nodes_planned']}):"
    )
    for row in chm_table.to_pylist():
        h_str = f"{row['canopy_height']:.2f} m" if row["canopy_height"] is not None else "n/a"
        g_str = f"{row['ground_mean']:.2f} m" if row["ground_mean"] is not None else "n/a"
        c_str = f"{row['canopy_top']:.2f} m" if row["canopy_top"] is not None else "n/a"
        print(
            f"  cell={row[index_col]} pts={row['point_count']} "
            f"(1st={row['first_return_count']}) ground={g_str} canopy_top={c_str} chm={h_str}"
        )

    # 3. Categorical ASPRS class breakdown per cell.
    cls_table = dggs_stream.scan_copc(
        path,
        resolutions=resolution,
        grid=grid,
        mode="classification",
    )
    print("\nASPRS classification breakdown:")
    for row in cls_table.to_pylist():
        print(
            f"  cell={row[index_col]} majority_class={row['majority_class']} "
            f"fraction={row['majority_fraction']:.2f} total={row['total_count']:.0f}"
        )

    return {
        "info": info,
        "lod_nodes_read": int(lod_meta["nodes_read"]),
        "chm_table": chm_table,
        "chm_stats": chm_stats,
        "cls_table": cls_table,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "path",
        nargs="?",
        default=str(DEFAULT_SAMPLE),
        help="Path or HTTP/S3 URL to a .copc.laz, .laz, or .las point cloud",
    )
    parser.add_argument("--grid", default="h3", choices=["h3", "a5", "s2", "healpix"])
    parser.add_argument("--res", type=int, default=7, help="Target DGGS resolution")
    parser.add_argument(
        "--canopy-quantile",
        type=float,
        default=0.95,
        help="Quantile (0..=1) used for canopy_top in mode='canopy'",
    )
    args = parser.parse_args()
    summarize_copc(
        args.path,
        resolution=args.res,
        grid=args.grid,
        canopy_quantile=args.canopy_quantile,
    )


if __name__ == "__main__":
    main()
