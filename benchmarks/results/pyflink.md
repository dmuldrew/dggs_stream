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
| Flink, built-ins only (floor; no cells) | 2.20 | 454,006 | 14,685 | 1,000,000.0 | n/a |
| Flink + scalar Python UDF | 9.14 | 109,371 | 129,272 | 1,000,000.0 | yes |
| Flink + pandas UDF | 7.29 | 137,258 | 129,272 | 1,000,000.0 | yes |
| dggs_stream points_to_cells | 0.50 | 2,017,621 | 129,272 | 1,000,000.0 | yes |
| dggs-stream-cli points | 0.58 | 1,721,944 | 129,272 | 1,000,000.0 | yes |

### spread

| Engine | Seconds | Points/s | Rows | Points counted | Matches |
| --- | --- | --- | --- | --- | --- |
| Flink + table function | 12.59 | 3,972 | 70,418 | 100,000.0 | yes |
| dggs_stream points_to_cells | 0.40 | 123,923 | 70,418 | 100,000.0 | yes |
| dggs-stream-cli points | 0.44 | 114,332 | 70,418 | 100,000.0 | yes |

### sliding

| Engine | Seconds | Points/s | Rows | Points counted | Matches |
| --- | --- | --- | --- | --- | --- |
| Flink, built-ins only (floor; no cells) | 2.17 | 461,648 | 16,845 | 10,000,000.0 | n/a |
| Flink + scalar Python UDF | 9.29 | 107,650 | 150,572 | 10,000,000.0 | yes |
| Flink + pandas UDF | 7.40 | 135,092 | 150,572 | 10,000,000.0 | yes |
| dggs_stream points_to_cells | 0.69 | 1,452,496 | 150,572 | 10,000,000.0 | yes |
| dggs-stream-cli points | 0.76 | 1,316,245 | 150,572 | 10,000,000.0 | yes |

Sliding windows (10 minutes, every minute) index each point once and hand its cells to
all 10 windows. Before that change, which copied each point into every window and indexed
each copy, the sliding rows were 2.41 s (dggs_stream) and 3.33 s (CLI). The CLI reads
NDJSON on several threads, parsing only the columns it needs, and writes JSON Lines
straight from its batches; before that, it took 1.21 s (plain), 0.63 s (spread) and
1.52 s (sliding).
