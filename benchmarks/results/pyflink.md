# Windowed point aggregation: dggs_stream against PyFlink

`benchmarks/benchmark_pyflink.py --points 1000000 --spread-points 50000 --minutes 60 --runs 3 --memory --markdown`
on a 4-CPU, 15 GiB Linux container: PyFlink 2.3.1 (local mini-cluster, parallelism 4,
OpenJDK 21, Python 3.11), dggs_stream release build. Wall clock, best of 3 (runs within
about 5%). Each Flink job includes 1-2 s of job start-up; the built-in row is that floor
plus JSON reading and windowing without Python. Every engine produced the same
(window, cell) rows and point totals.

Peak memory is the PSS of one more run of each engine in a fresh process, sampled every
20 ms, with default Flink settings. "Of which" gives each kind's own peak, so the parts
can add up to more than the peak of the whole. The dggs_stream Python rows include about
50 MiB of imports and about 235 MiB for reading the whole file with `pyarrow.json`; the
aggregation itself adds about 70 MiB. The CLI streams its input, so its memory follows
the open windows and their cells, not the number of points.

### plain

| Engine | Seconds | Points/s | Rows | Points counted | Matches | Peak memory (MiB) | Of which |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Flink, built-ins only (floor; no cells) | 2.47 | 404,831 | 14,685 | 1,000,000.0 | n/a | 941 | JVM 808, Python 134 |
| Flink + scalar Python UDF | 9.74 | 102,680 | 129,272 | 1,000,000.0 | yes | 1,142 | JVM 766, Python UDF workers 432, Python 140, other 4 |
| Flink + pandas UDF | 7.98 | 125,323 | 129,272 | 1,000,000.0 | yes | 1,141 | JVM 763, Python UDF workers 432, Python 143, other 4 |
| dggs_stream points_to_cells | 0.51 | 1,971,825 | 129,272 | 1,000,000.0 | yes | 320 | Python 320 |
| dggs-stream-cli points | 0.59 | 1,708,213 | 129,272 | 1,000,000.0 | yes | 14 | CLI 14 |

### spread

| Engine | Seconds | Points/s | Rows | Points counted | Matches | Peak memory (MiB) | Of which |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Flink + table function | 13.07 | 3,824 | 70,418 | 100,000.0 | yes | 1,130 | JVM 807, Python UDF workers 433, Python 143, other 4 |
| dggs_stream points_to_cells | 0.40 | 125,792 | 70,418 | 100,000.0 | yes | 115 | Python 115 |
| dggs-stream-cli points | 0.44 | 112,693 | 70,418 | 100,000.0 | yes | 12 | CLI 12 |

### sliding

| Engine | Seconds | Points/s | Rows | Points counted | Matches | Peak memory (MiB) | Of which |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Flink, built-ins only (floor; no cells) | 2.35 | 426,150 | 16,845 | 10,000,000.0 | n/a | 743 | JVM 610, Python 134 |
| Flink + scalar Python UDF | 9.22 | 108,518 | 150,572 | 10,000,000.0 | yes | 1,133 | JVM 873, Python UDF workers 433, Python 140, other 4 |
| Flink + pandas UDF | 7.65 | 130,686 | 150,572 | 10,000,000.0 | yes | 1,131 | JVM 887, Python UDF workers 432, Python 143, other 4 |
| dggs_stream points_to_cells | 0.69 | 1,459,177 | 150,572 | 10,000,000.0 | yes | 310 | Python 310 |
| dggs-stream-cli points | 0.75 | 1,326,963 | 150,572 | 10,000,000.0 | yes | 17 | CLI 17 |

Sliding windows (10 minutes, every minute) index each point once and hand its cells to
all 10 windows. Before that change, which copied each point into every window and indexed
each copy, the sliding rows were 2.41 s (dggs_stream) and 3.33 s (CLI). The CLI reads
NDJSON on several threads, parsing only the columns it needs, and writes JSON Lines
straight from its batches; before that, it took 1.21 s (plain), 0.63 s (spread) and
1.52 s (sliding).
