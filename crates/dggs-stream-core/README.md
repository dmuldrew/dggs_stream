# dggs-stream-core

The Rust engine of [dggs_stream](https://github.com/dmuldrew/dggs_stream). It streams geospatial
data and aggregates it into the cells of a discrete global grid: [H3](https://h3geo.org),
[A5](https://a5geo.org), [S2](https://s2geometry.io) or
[HEALPix](https://healpix.sourceforge.io). It does not need GDAL.

- **Reads** GeoTIFFs and Cloud-Optimized GeoTIFFs, mosaics, Zarr cubes, LiDAR point clouds
  (COPC, LAZ, LAS), satellite swaths, points, tracks and polygons, from a local disk, HTTP or S3.
- **Writes** Arrow record batches, Parquet and GeoParquet, and PMTiles web maps.
- **Bounds memory:** finished cells leave as the scan passes them, and open cells spill to disk
  above a set budget.

To use it from SQL, Python or the command line instead, see the
[engines](https://github.com/dmuldrew/dggs_stream/blob/main/docs/engines/README.md).

## Example

Mean elevation of each H3 resolution-8 cell of a GeoTIFF:

```rust,no_run
use dggs_stream_core::aggregator::multi_horizon::{MultiResolutionConfig, MultiScanHorizonStreamer};
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let reader = GeoTiffStreamReader::open("elevation.tif")?;
    let mut stream = MultiScanHorizonStreamer::new(reader, &MultiResolutionConfig::single(8))?;
    while !stream.is_finished() {
        for cell in stream.fetch_next_batch(1024)? {
            println!("{:x} {} {}", cell.cell_id, cell.accumulator.mean(), cell.accumulator.count);
        }
    }
    Ok(())
}
```

## More

- [Guide to this crate](https://github.com/dmuldrew/dggs_stream/blob/main/docs/engines/core.md):
  batch readers, remote files, partitioned scans, points and polygons
- [Grids](https://github.com/dmuldrew/dggs_stream/blob/main/docs/grids.md) and
  [transfer modes](https://github.com/dmuldrew/dggs_stream/blob/main/docs/transfer-modes.md):
  how pixels are shared out among cells
- [Changelog](https://github.com/dmuldrew/dggs_stream/blob/main/CHANGELOG.md)

Before 1.0, a minor release can change the API. The minimum Rust version is 1.94.

Licensed under the [MIT License](https://github.com/dmuldrew/dggs_stream/blob/main/LICENSE).
