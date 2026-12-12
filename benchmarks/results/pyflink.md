# Windowed point aggregation: dggs_stream against PyFlink

`benchmarks/benchmark_pyflink.py --points 1000000 --spread-points 50000 --minutes 60 --runs 3 --markdown`
on a 4-CPU, 15 GiB Linux container: PyFlink 2.3.1 (local mini-cluster, parallelism 4,
OpenJDK 21, Python 3.11), dggs_stream release build. Wall clock, best of 3 (runs within
about 5%). Each Flink job includes 1-2 s of job start-up; the built-in row is that floor
plus JSON reading and windowing without Python. Every engine produced the same
(window, cell) rows and point totals.
### plain

| Engine | Seconds | Points/s | Rows | Points counted | Matches |
| --- | --- | --- | --- | --- | --- |
| Flink, built-ins only (floor; no cells) | 2.17 | 461,421 | 14,685 | 1,000,000.0 | n/a |
| Flink + scalar Python UDF | 8.86 | 112,928 | 129,272 | 1,000,000.0 | yes |
| Flink + pandas UDF | 7.26 | 137,718 | 129,272 | 1,000,000.0 | yes |
| dggs_stream points_to_cells | 0.51 | 1,949,370 | 129,272 | 1,000,000.0 | yes |
| dggs-stream-cli points | 1.21 | 828,678 | 129,272 | 1,000,000.0 | yes |

### spread

| Engine | Seconds | Points/s | Rows | Points counted | Matches |
| --- | --- | --- | --- | --- | --- |
| Flink + table function | 12.84 | 3,893 | 70,418 | 100,000.0 | yes |
| dggs_stream points_to_cells | 0.41 | 122,553 | 70,418 | 100,000.0 | yes |
| dggs-stream-cli points | 0.63 | 79,647 | 70,418 | 100,000.0 | yes |

### sliding

| Engine | Seconds | Points/s | Rows | Points counted | Matches |
| --- | --- | --- | --- | --- | --- |
| Flink, built-ins only (floor; no cells) | 2.18 | 457,668 | 16,845 | 10,000,000.0 | n/a |
| Flink + scalar Python UDF | 8.71 | 114,774 | 150,572 | 10,000,000.0 | yes |
| Flink + pandas UDF | 8.12 | 123,103 | 150,572 | 10,000,000.0 | yes |
| dggs_stream points_to_cells | 0.72 | 1,386,560 | 150,572 | 10,000,000.0 | yes |
| dggs-stream-cli points | 1.52 | 659,256 | 150,572 | 10,000,000.0 | yes |

Sliding windows (10 minutes, every minute) index each point once and hand its cells to
all 10 windows. Before that change, which copied each point into every window and indexed
each copy, the sliding rows were 2.41 s (dggs_stream) and 3.33 s (CLI).
