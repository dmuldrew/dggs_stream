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
| Flink, built-ins only (floor; no cells) | 2.40 | 416,064 | 14,685 | 1,000,000.0 | n/a |
| Flink + scalar Python UDF | 9.77 | 102,367 | 129,272 | 1,000,000.0 | yes |
| Flink + pandas UDF | 7.87 | 127,058 | 129,272 | 1,000,000.0 | yes |
| dggs_stream points_to_cells | 0.54 | 1,861,291 | 129,272 | 1,000,000.0 | yes |
| dggs-stream-cli points | 1.25 | 797,678 | 129,272 | 1,000,000.0 | yes |

### spread

| Engine | Seconds | Points/s | Rows | Points counted | Matches |
| --- | --- | --- | --- | --- | --- |
| Flink + table function | 13.03 | 3,838 | 70,418 | 100,000.0 | yes |
| dggs_stream points_to_cells | 0.49 | 102,757 | 70,418 | 100,000.0 | yes |
| dggs-stream-cli points | 0.72 | 69,062 | 70,418 | 100,000.0 | yes |

### sliding

| Engine | Seconds | Points/s | Rows | Points counted | Matches |
| --- | --- | --- | --- | --- | --- |
| Flink, built-ins only (floor; no cells) | 2.28 | 438,286 | 16,845 | 10,000,000.0 | n/a |
| Flink + scalar Python UDF | 9.63 | 103,831 | 150,572 | 10,000,000.0 | yes |
| Flink + pandas UDF | 7.53 | 132,765 | 150,572 | 10,000,000.0 | yes |
| dggs_stream points_to_cells | 2.41 | 414,300 | 150,572 | 10,000,000.0 | yes |
| dggs-stream-cli points | 3.33 | 300,330 | 150,572 | 10,000,000.0 | yes |
