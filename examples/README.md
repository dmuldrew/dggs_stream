# Examples

Example binaries demonstrating the dggs_stream library capabilities. Run any example with:

```bash
cargo run --example <name> --release
```

## Production CLI Utilities

| Example | Description |
|:---|:---|
| `raster_to_pmtiles` | Convert a GeoTIFF to a multi-resolution PMTiles v3 vector hexagon archive. |
| `parquet_to_pmtiles` | Convert an H3-indexed Parquet file to a PMTiles v3 archive. |

## Benchmarks

| Example | Description |
|:---|:---|
| `benchmark_e2e` | Comprehensive 6-suite end-to-end benchmark (continuous, categorical, supersampling, ROI, multi-res, concurrency). |
| `benchmark_scaling` | Rayon multi-core worker thread scaling on synthetic rasters of varying sizes. |
| `benchmark_deflate` | SIMD-accelerated `libdeflater` vs standard `flate2` decompression. |
| `benchmark_lzw` | `weezl`-accelerated LZW decompression vs standard TIFF decoder paths. |
| `benchmark_multi_resolution` | Single-pass multi-resolution fusion vs sequential multi-pass scans. |
| `benchmark_sampling_lookahead` | Sub-pixel super-sampling patterns and scanline lookahead acceleration. |
| `benchmark_features` | Multi-band spectral indices, H3 compaction, and predicate pushdown filtering. |

## Test & Verification

| Example | Description |
|:---|:---|
| `test_hawaii_files` | Real-world benchmark on Hawaii CFL and LANDFIRE FBFM40 datasets. |
| `benchmark_grids` | Time and peak memory of a full Hawaii scan on each grid (H3, A5, S2, HEALPix), one process per case, resolutions matched by cell area. |
| `test_mosaic_burn_probability` | Multi-tile mosaic ingestion using USFS Burn Probability GeoTIFF tiles. |
| `verify_pushdown` | Verifies spatial bounding box predicate pushdown with chunk-level pruning statistics. |
| `generate_sample` | Generates a synthetic WGS84 GeoTIFF with a radial elevation gradient for testing. |

## Sample data

[`sample-data/kauai_dem.tif`](sample-data/kauai_dem.tif) is a 190 KB elevation map of Kauai
(90 m pixels, EPSG:4326, ocean as NoData), averaged from the Copernicus DEM GLO-30. The
README's Quick Start and the [Getting Started](../docs/getting-started.md) guide run on it.
Copernicus DEM GLO-30: © DLR e.V. 2010–2014 and © Airbus Defence and Space GmbH 2014–2018,
provided under COPERNICUS by the European Union and ESA; all rights reserved.

## Streaming (Python)

[`streaming/`](streaming/README.md) holds a micro-batch Kafka consumer and PyFlink jobs that aggregate points onto cells per event-time window, tested against batch runs.

## Debug Utilities

The `debug/` subdirectory contains developer diagnostic tools. See [`debug/README.md`](debug/README.md) for details.
