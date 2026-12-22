# ERA5 on HEALPix: dggs_stream vs DKRZ WaterPark (and grid_doctor)

Produced by `benchmarks/benchmark_era5_healpix.py` (cell values) and
`benchmarks/benchmark_grid_doctor.py` (cost), on 2023-07-15 00-05 UTC ERA5,
`2m_temperature` and `total_precipitation`, on a 4-CPU, 15 GB machine.

- **WaterPark** (https://waterpark.dkrz.de) publishes ERA5 on nested HEALPix
  levels 0-7 as Zarr on S3. Level 7 is a conservative remap of ERA5's native
  reduced Gaussian N320 grid made with DKRZ's open-source `grid_doctor`
  (BSD-3; ESMF weights, cells as great-circle polygons on a sphere); levels
  6-0 are averages of the level below.
- **dggs_stream** reads the 0.25-degree lon/lat product (ARCO-ERA5), which
  ECMWF interpolates from N320; it cannot read N320 itself (no 2-D raster).

So the two start from different source grids. Temperature is scored on every
cell of each level against two exact references: `ll` from the 0.25-degree
boxes, `n320` from the native N320 cells (bands with Gaussian-weight areas).
Polygon clipping is exact in the (longitude, sin latitude) plane; reference
cell areas match HEALPix's to 1.5e-5 or better.

## Cell values

ERA5 2023-07-15T00, first hour scored on every cell; 6 h timed. `ll` = exact reference from the 0.25-degree grid, `n320` = from native N320.

| level | method | cells | t2m MAE ll | p99 ll | max ll | t2m MAE n320 | p99 n320 | max n320 | seam MAE ll | precip MAE (mm/h) | precip total | time (s) | peak RSS (MB) |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | `waterpark` | 100.0% | 0.0045 | 0.033 | 0.086 | 0.0003 | 0.003 | 0.026 | 0.0036 | 0.0012 | -0.056% | n/a | n/a |
| 4 | `center` | 100.0% | 0.0358 | 0.413 | 5.681 | 0.0365 | 0.412 | 5.672 | 0.0108 | 0.0016 | -0.023% | 0.6 | 146 |
| 4 | `dggs_auto (old bound)` | 100.0% | 0.0359 | 0.413 | 5.681 | 0.0366 | 0.412 | 5.672 | 0.0110 | 0.0016 | -0.022% | 0.5 | 178 |
| 4 | `dggs_auto` | 100.0% | 0.0359 | 0.413 | 5.681 | 0.0366 | 0.412 | 5.672 | 0.0110 | 0.0016 | -0.022% | 0.6 | 180 |
| 4 | `dggs_overlay` | 100.0% | 0.0359 | 0.413 | 5.681 | 0.0366 | 0.412 | 5.672 | 0.0110 | 0.0016 | -0.022% | 37.0 | 202 |
| 5 | `waterpark` | 100.0% | 0.0094 | 0.081 | 0.210 | 0.0003 | 0.004 | 0.049 | 0.0054 | 0.0021 | -0.056% | n/a | n/a |
| 5 | `center` | 100.0% | 0.0259 | 0.230 | 2.452 | 0.0272 | 0.230 | 2.448 | 0.0172 | 0.0026 | -0.015% | 0.7 | 146 |
| 5 | `dggs_auto (old bound)` | 100.0% | 0.0260 | 0.230 | 2.452 | 0.0273 | 0.230 | 2.448 | 0.0175 | 0.0026 | -0.014% | 0.8 | 195 |
| 5 | `dggs_auto` | 100.0% | 0.0086 | 0.118 | 2.192 | 0.0147 | 0.136 | 2.188 | 0.0017 | 0.0003 | -0.005% | 0.7 | 193 |
| 5 | `dggs_overlay` | 100.0% | 0.0086 | 0.118 | 2.192 | 0.0147 | 0.136 | 2.188 | 0.0017 | 0.0003 | -0.005% | 0.6 | 196 |
| 6 | `waterpark` | 100.0% | 0.0187 | 0.184 | 0.725 | 0.0004 | 0.005 | 0.073 | 0.0116 | 0.0038 | -0.056% | n/a | n/a |
| 6 | `center` | 100.0% | 0.0342 | 0.313 | 1.639 | 0.0372 | 0.339 | 1.642 | 0.0333 | 0.0050 | -0.084% | 0.7 | 146 |
| 6 | `dggs_auto (old bound)` | 100.0% | 0.0022 | 0.030 | 0.746 | 0.0192 | 0.187 | 0.752 | 0.0007 | 0.0001 | -0.001% | 1.1 | 220 |
| 6 | `dggs_auto` | 100.0% | 0.0022 | 0.030 | 0.746 | 0.0192 | 0.187 | 0.752 | 0.0007 | 0.0001 | -0.001% | 1.0 | 222 |
| 6 | `dggs_overlay` | 100.0% | 0.0022 | 0.030 | 0.746 | 0.0192 | 0.187 | 0.752 | 0.0007 | 0.0001 | -0.001% | 1.0 | 223 |
| 7 | `waterpark` | 100.0% | 0.0358 | 0.390 | 2.544 | 0.0005 | 0.006 | 0.141 | 0.0177 | 0.0068 | -0.056% | n/a | n/a |
| 7 | `center` | 100.0% | 0.0534 | 0.527 | 3.338 | 0.0592 | 0.587 | 2.988 | 0.0457 | 0.0081 | -0.044% | 0.6 | 146 |
| 7 | `dggs_auto (old bound)` | 100.0% | 0.0004 | 0.006 | 0.330 | 0.0359 | 0.390 | 2.539 | 0.0002 | 0.0000 | +0.000% | 2.2 | 277 |
| 7 | `dggs_auto` | 100.0% | 0.0004 | 0.006 | 0.330 | 0.0359 | 0.390 | 2.539 | 0.0002 | 0.0000 | +0.000% | 2.4 | 278 |
| 7 | `dggs_overlay` | 100.0% | 0.0004 | 0.006 | 0.330 | 0.0359 | 0.390 | 2.539 | 0.0002 | 0.0000 | +0.000% | 2.2 | 273 |
`dggs_auto (old bound)` is the default before commit 61cce7c9; `dggs_auto` and
`dggs_overlay` (`transfer="overlay"`) use the corrected HEALPix diameter bound.
How far apart the two exact references themselves are (2 m temperature, K):

| level | mean | max |
| ---: | ---: | ---: |
| 4 | 0.0045 | 0.086 |
| 5 | 0.0094 | 0.210 |
| 6 | 0.0187 | 0.724 |
| 7 | 0.0358 | 2.543 |

## Cost

ERA5 from 2023-07-15T00, 6 h; level 7 = 196,608 cells; 4 CPUs. `ll` reads 2 variables, `n320` reads 1.

| tool | input | step | time (s) | per field-hour (s) | peak RSS (MB) | t2m MAE vs ref (K) | max | MAE vs WaterPark (K) | max |
| :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| grid_doctor | ll | weights | 35.8 | 2.987 | 2529 | 0.0005 | 0.223 | 0.0358 | 2.542 |
| grid_doctor | ll | apply | 1.9 | 0.157 | 453 | 0.0005 | 0.223 | 0.0358 | 2.542 |
| grid_doctor | ll | pyramid | 2.1 | 0.175 | 455 | 0.0005 | 0.223 | 0.0358 | 2.542 |
| grid_doctor | n320 | weights | 39.5 | 6.582 | 2061 | 0.0004 | 0.121 | 0.0001 | 0.024 |
| grid_doctor | n320 | apply | 2.5 | 0.409 | 402 | 0.0004 | 0.121 | 0.0001 | 0.024 |
| grid_doctor | n320 | pyramid | 2.2 | 0.372 | 402 | 0.0004 | 0.121 | 0.0001 | 0.024 |
| dggs_stream | ll | level 7 | 2.3 | 0.193 | 167 | n/a | n/a | n/a | n/a |
| dggs_stream | ll | levels 0-7 | 3.5 | 0.289 | 181 | n/a | n/a | n/a | n/a |

Times are wall clock for a fresh process that reads the hours, remaps and
returns all cells (`ll`: 2 variables x 6 h = 12 field-hours; `n320`: 6). The
grid_doctor `weights` step is a one-off per source grid and level; `apply` and
`pyramid` reuse the stored weights. Error columns score the first hour at
level 7 against the exact references above and against WaterPark's values.

## What it shows

1. **Each tool is exact to its own source.** WaterPark matches the N320
   reference to 0.0003-0.0005 K mean; dggs_stream's overlay matches the
   0.25-degree reference to 0.0004 K at level 7. Against the other source each
   is off by the gap between the references, which grows with level (0.036 K
   mean, 2.5 K max at level 7, in steep terrain). Which ERA5 grid you start
   from matters more than which tool remaps it, and N320 is the better start.
2. **grid_doctor reproduces WaterPark.** Run here on N320 for the same hour,
   it matches WaterPark to 0.0001 K mean (0.024 K max), so the N320 cell bounds
   used here are close to DKRZ's and the comparison is like for like.
3. **On the same input, accuracy and speed are similar.** On the 0.25-degree
   data, grid_doctor scores 0.0005 K mean / 0.22 K max against the exact
   reference and dggs_stream 0.0004 K / 0.33 K. Applying stored weights takes
   1.9 s for 12 field-hours, dggs_stream's level-7 scan 2.3 s; a level 0-7
   pyramid 2.1 s vs 3.5 s (dggs_stream computes every level from the pixels,
   grid_doctor averages them from level 7). grid_doctor first spends 36-40 s
   and 2-2.5 GB building the weights; dggs_stream peaks at 170-180 MB against
   400-450 MB for grid_doctor's apply.
4. **Full-archive estimate.** WaterPark's hourly product is about 11.4 million
   field-hours (760,392 h x 15 fields). At 0.16-0.4 s per field-hour (either
   tool, this machine, including reading) that is roughly 500-1,300 hours of
   wall time on 4 CPUs, before GRIB decoding and writing, which this test does
   not include. WaterPark's metadata shows only its routine updates (all
   levels and products rewritten within about 12 minutes on 2026-09-29).
5. **Precipitation totals.** dggs_stream's overlay conserves the global total
   (+0.000% at levels 6-7); WaterPark is -0.056% at every level (its levels
   are exact averages of level 7). Whether that is the remap or a difference
   between the N320 and 0.25-degree fields cannot be told here: native
   precipitation is stored as forecast accumulations.

## dggs_stream issues found

- **Fixed: HEALPix diameter bound was twice too loose.** It was 240 degrees /
  2^level of arc against a measured 122 / 2^level, so `auto` treated level 5
  (cells up to 420 km) as wider than the 500 km coarse-cell limit and used
  center assignment. Now 128 / 2^level (commit 61cce7c9): level 5 mean error
  0.026 -> 0.0086 K, precipitation total -0.014% -> -0.005%. Level 4 cells
  really are up to 830 km wide and still use center assignment.
- **Forced overlay on coarse cells is slow.** `transfer="overlay"` at level 4
  gives exactly the center-assignment result but takes 37 s instead of 0.6 s:
  above the coarse limit the scan turns off empty-area pruning and column
  splitting while still assigning by center.
- **South-pole cells.** dggs_stream's largest errors are all within about 6
  degrees of the south pole (0.75 K at level 6, 2.19 K at level 5); north of
  80 S its level-6 maximum is 0.13 K. Pixel-center assignment has the same
  weakness more strongly (5.7 K at level 4): ERA5's pole row repeats one value
  in 1,440 pixels of near-zero area.
- **No N320 input and no Zarr pyramid output.** A WaterPark-style product from
  dggs_stream would need reading unstructured grids, a Zarr writer with CF and
  xdggs metadata, and building coarse levels by averaging children.

## Notes on WaterPark

- Cell centers match `astropy-healpix` to 1e-13 degrees (standard nested
  HEALPix, latitude taken as spherical). The stored `lat_vertices` /
  `lon_vertices` are lon/lat rectangles, not the HEALPix cell outlines.
- `pr` is a flux in kg m-2 s-1 (hourly total / 3600 s); its time stamps match
  ARCO's hour-ending accumulation with no shift.
- grid_doctor 2612.0.0 was used here; WaterPark records 2604.0.0.

## Reusing overlaps across hours (48 h)

grid_doctor computes its weights once and reuses them for every hour; dggs_stream used
to clip every cell again for every hour. A Zarr overlay scan of several steps now keeps
each cell's pixel spans from the first step it meets (an `OverlapCache`, up to 1 GiB) and
only accumulates later steps. Per-hour cost in one process, 2 m temperature, 48 hours
(the 6 hours repeated), `transfer="overlay"`, 4 CPUs:

| grid, level | clipped per hour | cached, `time_major` | speedup | cached, `space_major` | extra memory |
| :--- | ---: | ---: | ---: | ---: | ---: |
| HEALPix 5 | 27 ms | 17 ms | 1.6x | 37 ms | 17 MB |
| HEALPix 6 | 51 ms | 29 ms | 1.8x | 39 ms | 36 MB |
| HEALPix 7 | 165 ms | 65 ms | 2.5x | 68 ms | 76 MB |
| H3 3 | 429 ms | 36 ms | 12x | 48 ms | 21 MB |
| H3 4 | 555 ms | 111 ms | 5.0x | 96 ms | 93 MB |
| S2 7 | 81 ms | 38 ms | 2.1x | 49 ms | 48 MB |
| S2 8 | 215 ms | 111 ms | 1.9x | 96 ms | 94 MB |

Cached and clipped results are bit-identical. With the cache, scanning step by step
(`traversal="auto"` with one step per chunk) is about as fast as the longer space-major
runs, and needs about half their memory (240-290 MB against 470-500 MB at the finest
levels), so run length no longer decides the speed. The H3 gain is largest because its
polar cells were found by locating every pixel center of the polar blocks again each
hour; the cache keeps those pixels too.

Against grid_doctor on the same 48 hours (`benchmark_grid_doctor.py --steps 48
--inputs ll`, 2 variables = 96 field-hours, level 7, fresh processes, 4 CPUs, best of 3
except grid_doctor's weights, run once). grid_doctor produces the mean alone; dggs_stream's
default schema also has count, sum, min, max and stddev, so it is timed both ways
(`statistics=["mean"]`):

| tool | step | time (s) | per field-hour (s) | peak RSS (MB) |
| :--- | :--- | ---: | ---: | ---: |
| grid_doctor | weights | 67.0 | 0.698 | 3135 |
| grid_doctor | apply | 2.9 | 0.030 | 1686 |
| grid_doctor | pyramid (levels 0-7) | 3.2 | 0.033 | 1690 |
| dggs_stream, before the overlap cache | level 7 | 7.9 | 0.083 | 382 |
| dggs_stream, before parallel steps | level 7, mean only | 5.0 | 0.052 | 246 |
| dggs_stream | level 7 | 3.0 | 0.031 | 393 |
| dggs_stream | level 7, mean only | 2.7 | 0.028 | 374 |
| dggs_stream | levels 5-7, mean only | 3.5 | 0.037 | 541 |
| dggs_stream, before auto overlaid mixed levels | levels 0-7 | 26.0 | 0.271 | 171 |
| dggs_stream, before parallel steps | levels 0-7 | 9.9 | 0.103 | 330 |
| dggs_stream | levels 0-7 | 5.5 | 0.057 | 546 |
| dggs_stream | levels 0-7, mean only | 5.3 | 0.055 | 539 |
| dggs_stream | levels 0-7, mean only, rollup | 3.1 | 0.032 | 410 |

With time steps scanned in parallel, dggs_stream's mean at level 7 costs about as much per
field-hour as applying stored weights (0.028 s against 0.030 s; single runs vary by more
than that). Counting the weight build, dggs_stream finishes this job about 26x sooner
(2.7 s against 69.9 s for weights and apply). grid_doctor holds all 48 hours in memory
(1.7 GB) and needs 3.1 GB to build the weights; dggs_stream streams in under 560 MB, up
from about 330 MB before, since each worker now holds one step's rows.

Levels 0-7 used to be slow because `auto` assigned pixels by center at every level once any
requested level was coarse (> 500 km), which also bypassed the overlap cache. It now
overlays such a mix: the coarse levels still take whole pixels by center, cached with the
other overlaps, and levels 5-7 are area-weighted. Against grid_doctor's weights and
pyramid (70.2 s), dggs_stream builds all eight levels about 13x sooner.

With `rollup=True` dggs_stream overlays level 7 alone and merges its cells into levels 0-6,
as grid_doctor's pyramid does: 3.1 s for all eight levels, about as much per field-hour as
grid_doctor (0.032 s against 0.033 s), and about 23x sooner counting the weight build. 2 m
temperature against the exact 0.25-degree reference (one step, MAE / max in K):

| level | each level overlaid | rolled up from level 7 | largest difference between them |
| ---: | ---: | ---: | ---: |
| 6 | 0.0022 / 0.75 | 0.0023 / 0.75 | 0.04 |
| 5 | 0.0086 / 2.19 | 0.0084 / 2.19 | 0.03 |
| 4 | 0.0359 / 5.68 (pixel centers) | 0.0292 / 5.35 | 0.45 |

Both weigh pixels by their planar fraction, so where pixels shrink toward the poles a cell
leans toward its poleward part. `rollup="equal_area"` weighs the level-7 cells equally
instead, each by its fraction of valid data, at the same speed. HEALPix cells have equal
areas, so this is the area mean, and what WaterPark's levels 0-6 are:

| level | `rollup=True` | `rollup="equal_area"` | mean / largest difference between them |
| ---: | ---: | ---: | ---: |
| 6 | 0.0023 / 0.75 | 0.0004 / 0.17 | 0.002 / 0.57 |
| 5 | 0.0084 / 2.19 | 0.0003 / 0.11 | 0.008 / 2.08 |
| 4 | 0.0292 / 5.35 | 0.0002 / 0.06 | 0.029 / 5.29 |
| 3 | n/a | n/a | 0.10 / 4.63 |
| 2 | n/a | n/a | 0.34 / 8.24 |
| 1 | n/a | n/a | 1.54 / 13.06 |
| 0 | n/a | n/a | 5.82 / 14.80 |

There is no reference below level 4, but the difference there is the pixel weighting: a
scan without rollup has it as well.

### Writing the pyramid

The timings above stop at values in memory. Here each tool also saves levels 0-7 as Zarr v2
stores on local disk, for the same 96 field-hours (best of 3, runs alternating, grid_doctor's
weights already built):

| tool | time (s) | per field-hour (s) | peak RSS (MB) | on disk (MB) |
| :--- | ---: | ---: | ---: | ---: |
| grid_doctor `create_healpix_pyramid` + `save_pyramid` | 5.5 | 0.058 | 1686 | 151 |
| dggs_stream `write_zarr_pyramid` | 3.4 | 0.036 | 329 | 70 |

grid_doctor stores `float64` and dggs_stream `float32` by default; with `dtype="float64"`
dggs_stream takes as long (3.0-3.5 s) and 154 MB on disk. The values are those of
`rollup="equal_area"` above: read back with xarray, their errors against the reference are
the same at levels 4-7.
