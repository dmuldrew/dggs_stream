# ERA5 onto H3: dggs_stream against pixel-center tagging

`benchmarks/benchmark_era5_cells.py --resolutions 2,3,4,5 --sample 1500 --seam-sample 150 --markdown`
on a 4-CPU (Xeon 2.30 GHz) Linux container, dggs_stream release build, h3-py 4.5.1, Python 3.13.
Data: ERA5 from Google's ARCO-ERA5 store, 2023-07-15 00:00-05:00 UTC, hourly, 0.25 degrees
(721 x 1440, longitude 0-359.75), `2m_temperature` and `total_precipitation`, copied to a
local Zarr v2 store. Errors are against an independent shapely/pyproj reference: each ERA5
value stands for the 0.25-degree box centered on it, and a cell's reference value is the
geodesic-area-weighted mean of the boxes it overlaps. One run each.

| res | method | cells | missing | t2m MAE (K) | t2m p99 | t2m max | seam MAE | precip total | time (s) | peak RSS (MB) |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | `center` | 100.0% | 0.0% | 0.0199 | 0.222 | 1.417 | 0.0184 | +0.050% | 1.1 | 108 |
| 2 | `dggs_auto` | 100.0% | 0.0% | 0.0199 | 0.222 | 1.417 | 0.0184 | +0.050% | 1.4 | 254 |
| 3 | `center` | 100.0% | 0.0% | 0.0306 | 0.293 | 0.495 | 0.0224 | -0.029% | 1.1 | 108 |
| 3 | `dggs_auto` | 100.0% | 0.0% | 0.0014 | 0.021 | 0.110 | 0.0007 | -0.001% | 5.9 | 303 |
| 4 | `center` | 100.0% | 0.0% | 0.0584 | 0.713 | 2.512 | 0.0509 | +0.146% | 1.3 | 110 |
| 4 | `dggs_auto` | 100.0% | 0.0% | 0.0002 | 0.003 | 0.009 | 0.0001 | -0.000% | 7.5 | 368 |
| 4 | `dggs_area` | 99.7% | 0.0% | 0.0001 | 0.003 | 0.010 | 0.0001 | n/a | 5.0 | 333 |
| 5 | `center` | 42.1% | 57.2% | 0.0356 | 0.639 | 1.713 | 0.0100 | -59.763% | 1.3 | 139 |
| 5 | `dggs_auto` | 100.0% | 0.0% | 0.0495 | 0.582 | 1.532 | 0.0309 | -0.001% | 11.3 | 754 |
| 5 | `dggs_area` | 99.7% | 0.0% | 0.0000 | 0.000 | 0.002 | 0.0000 | n/a | 28.2 | 701 |

H3 cells at resolutions 2-5 are about 110, 16, 2.3 and 0.33 ERA5 pixels at the equator (more
toward the poles, where pixels shrink). `auto` chose `assign_centers` at resolution 2, weighted
`overlay` at 3 and 4, and bilinear `interpolate` at 5.

## What the numbers say

- **Cells about the size of a pixel (resolution 4):** pixel-center tagging is off by 0.058 K on
  average and up to 2.5 K, and the global precipitation total by +0.15%. dggs_stream's overlay is
  within 0.0002 K on average and 0.01 K at worst, and the total within 0.0005%.
- **Cells smaller than a pixel (resolution 5):** pixel-center tagging returns only 42% of the cells,
  so 57% of sampled cells are missing and the global precipitation total is 60% short.
  dggs_stream returns every cell.
- **Many pixels per cell (resolution 2):** both are center assignment and give identical results
  (`auto` treats H3 resolution 2 as coarse; see below). Mean error 0.02 K, worst 1.4 K.
- **Overlay against the reference:** at resolution 5, ground-area overlay matches the reference to
  0.002 K at worst. The two implement the same definition independently, so this checks both.
- **Interpolation at resolution 5** (`dggs_auto`) is scored against box averages, which favors
  methods that copy box values; bilinear interpolation assumes a smooth field sampled at points
  and is 0.05 K from box averages on average. Under that point-sample view it would be the more
  faithful choice; this benchmark does not decide between the two views.
- **The 0/360 longitude seam:** every cell is covered and seam cells are no worse than others.
- **Speed and memory:** the baseline tags 1 million pixel centers once per resolution and then
  needs only a numpy `bincount` per hour, so it is fastest here (about 1.2 s for 6 hours of both
  variables against 1.4-28 s) and smallest (110-140 MB against 250-750 MB). dggs_stream's cost
  buys overlay clipping or interpolation per hour; this benchmark does not test larger inputs
  where its streaming and spilling matter.

## dggs_stream issues found

1. `ground_area` overlay refuses ERA5's first and last rows: they are centered on the poles, so
   they reach half a pixel past +-90 degrees (`raster/ground_area.rs`, `wgs84_pixel_area`, which
   allows 1e-9 degrees of overshoot; the test `pixel_edges_tolerate_rounding_at_the_poles_only`
   asserts that a pole-centered pixel is rejected). Clipping such a pixel at the pole would
   give its real area.
2. `ground_area` cannot cover the globe: explicit overlay refuses cells around a pole, and under
   `auto` the whole scan falls back to center assignment. `bbox` does not avoid either, so the
   `dggs_area` rows scan a copy cut to +-85 degrees (hence 99.7% of cells, and no global total).
3. On that +-85-degree copy, resolution 3 overlay still fails on cell `830326fffffffff` at
   89.6 degrees N, which no pixel touches.
4. `auto`'s coarse-cell rule (cell diameter bound over 500 km, `transfer/mod.rs`) picks
   `assign_centers` regardless of pixel size, on the grounds that "a pixel is negligible next
   to the cell". For 0.25-degree data at H3 resolution 2, a cell holds only about 110 pixels.
   At resolution 3 (about 16 pixels per cell), overlay's mean error is 0.0014 K against center
   assignment's 0.031 K, so overlay would likely help at resolution 2 too; overlay itself takes
   whole pixels by center above 500 km, so this run cannot measure it there.
