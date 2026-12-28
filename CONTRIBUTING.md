# Contributing to dggs_stream

Thank you for your interest in contributing! This guide will help you get started.

## Development Setup

### Prerequisites
- [Rust](https://rustup.rs/) (Edition 2021+, stable toolchain)
- Optional, for the engine tests that use them: [DuckDB CLI](https://duckdb.org/) 1.2.0+ on `PATH`, `python3` (with Polars/PyArrow for the Python tests), [Docker](https://www.docker.com/) (real PostgreSQL servers and container testing)

### Build & Test
```bash
# Build the DuckDB extension (root crate) and the `dggs-stream` CLI
cargo build --release

# Run the full workspace test suite
cargo test --release --workspace

# Core engine only (does not compile DuckDB, DataFusion, PostgreSQL or Python)
cargo test -p dggs-stream-core

# One module of a crate's integration binary (tests/it/<module>.rs)
cargo test -p dggs-stream-core --test it pmtiles

# Cross-engine parity (core, CLI, DataFusion, Python, PostgreSQL in-process, DuckDB if on PATH)
# and real PostgreSQL servers in Docker (DGGS_STREAM_PG_VERSIONS=14,16,18 to pick majors)
cargo test -p dggs_stream --test it multi_engine_e2e
cargo test -p dggs_stream --test it pg_extension_e2e -- --ignored --nocapture

# Run tests with output visible
cargo test --workspace -- --nocapture

# Lint every Python file (rules in ruff.toml; CI pins the version)
pipx run ruff==0.17.4 check .
```

See [Test Coverage](docs/testing.md) for what each suite checks and which tests are gated.
The Python package's tests run against the locally built library:

```bash
cargo build -p dggs-stream-python --lib && python -m pytest crates/dggs-stream-python/tests/pytest
```

### Build outputs and packaging
`cargo build --release` writes `target/release/libdggs_stream.dylib` (macOS) / `.so` (Linux) / `.dll` (Windows), the DuckDB extension, and the `dggs-stream` CLI (`dggs-stream-cli` when built from its own crate).

To build the packaged `build/release/dggs_stream.duckdb_extension` the way the DuckDB community-extensions CI does, run `git submodule update --init && make configure && make release` ([Community Extension Build](docs/engines/duckdb.md#community-extension-build)).

To package, sign and verify the extension yourself, use the `package_extension` binary:

```bash
# Append the 534-byte DuckDB metadata footer (unsigned; load it in `duckdb -unsigned`)
cargo run --release --bin package_extension -- \
    -i target/release/libdggs_stream.so -o target/release/dggs_stream.duckdb_extension

# Sign with an RSA-2048 key (-k, or DUCKDB_EXTENSION_SIGNING_KEY), write DuckDB 2.0's
# .well-known/duckdb-extension-repo.json (-m) for CREATE EXTENSION REPOSITORY, and verify
cargo run --release --bin package_extension -- \
    -i target/release/libdggs_stream.so -o target/release/dggs_stream.duckdb_extension \
    -k signing_key.pem -m dist/.well-known/duckdb-extension-repo.json \
    --verify target/release/dggs_stream.duckdb_extension
```

`--help` lists every flag (`--gzip`, `--public-key`, `--platform`, `--print-platform`, …); the DuckDB deep dive covers the [signing scheme](docs/engines/duckdb.md#build-package-load) and the [trusted-repository workflow](docs/engines/duckdb.md#option-b-install-via-custom-repository).

Other workspace members build individually:

```bash
cargo build --release -p dggs-stream-cli                         # dggs-stream-cli executable
cargo build --release -p dggs-stream-python                      # libdggs_stream_python (Python ctypes library)
cargo build --release -p dggs-stream-pg --features pg-extension  # PostgreSQL module (needs pg_config or DGGS_STREAM_PG_MAJOR)
```

| Crate | Path |
| :--- | :--- |
| `dggs-stream-core` | [`crates/dggs-stream-core`](crates/dggs-stream-core) |
| `dggs-stream-duckdb` | [`crates/dggs-stream-duckdb`](crates/dggs-stream-duckdb) |
| `dggs-stream-sedona` | [`crates/dggs-stream-sedona`](crates/dggs-stream-sedona) (standalone workspace; Python bindings in `python/`) |
| `dggs-stream-python` | [`crates/dggs-stream-python`](crates/dggs-stream-python) |
| `dggs-stream-pg` | [`crates/dggs-stream-pg`](crates/dggs-stream-pg) |
| `dggs-stream-cli` | [`crates/dggs-stream-cli`](crates/dggs-stream-cli) |

### Profilers & Examples
```bash
cargo run --release --example benchmark_scaling
cargo run --release -p dggs-stream-core --example worker_scaling -- --quick  # kernel vs. serial-merge time per worker count
cargo run --release --example raster_to_pmtiles -- --input data/sample_sf.tif --output data/sample_sf.pmtiles
cargo run --release --example benchmark_grids -- --h3-res 8,10 --runs 3  # time and peak RSS per grid (Hawaii rasters in data/)
```

### Docker
The Docker build automatically runs the entire test suite in an isolated container environment:

```bash
# Build and run test suite in Docker
docker build -t dggs_stream:latest .

# Run the interactive DuckDB CLI container with the preloaded extension and demo dataset
docker run -it --rm dggs_stream:latest
```

## Project Structure

```
Cargo.toml                   # Workspace manifest + root `dggs_stream` facade crate
src/                         # Root crate: libdggs_stream (DuckDB extension) and `dggs-stream` CLI binary
├── lib.rs                   # Re-exports workspace crates, keeps DuckDB entry symbols
└── bin/                     # Standalone CLI utilities
    ├── conus_batch_and_evict.rs  # CONUS-scale batch ingestion with eviction tracking
    ├── convert_to_pmtiles.rs     # High-speed standalone TIFF-to-PMTiles converter
    ├── download_burn_probability.rs # USFS Burn Probability tile downloader
    ├── inspect_tif.rs       # GeoTIFF metadata & CRS inspection tool
    └── package_extension.rs # Pure-Rust DuckDB extension packager, RSA-2048 signer & repo manifest generator

crates/
├── dggs-stream-core/          # Engine: raster I/O, CRS, aggregation, columnar, Parquet, PMTiles
├── dggs-stream-duckdb/        # DuckDB C-API extension (ffi/, functions/)
├── dggs-stream-python/        # C-ABI cdylib, python/dggs_stream package, hatch wheel build
├── dggs-stream-pg/            # PostgreSQL fmgr extension, dggs_stream.control, sql/
├── dggs-stream-test-support/  # Dev-only shared test fixtures (not a runtime crate)
└── dggs-stream-cli/           # dggs-stream-cli executable (ipc, jsonl, parquet, pmtiles)

scripts/pg_e2e.sh            # Build + run the PostgreSQL extension in Docker

crates/dggs-stream-core/src/
├── aggregator/              # Core aggregation & scanline horizon streaming
│   ├── accumulator.rs       # Welford online statistics (continuous)
│   ├── categorical.rs       # Categorical frequency accumulator & streamer
│   ├── h3_scanline.rs       # Exact H3 indexing & sequential span discovery
│   ├── horizon_streamer.rs  # Southernmost scanline horizon eviction engine
│   ├── multi_horizon/       # Multi-resolution concurrent horizon aggregator
│   │   ├── config.rs        # Configuration & quantile targets
│   │   ├── continuous.rs    # Continuous numeric chunk aggregation
│   │   ├── continuous_streamer.rs # Multi-resolution continuous horizon streamer
│   │   ├── categorical.rs   # Categorical landcover chunk aggregation
│   │   ├── categorical_streamer.rs # Multi-resolution categorical horizon streamer
│   │   ├── controller/      # Resolution controller & batch horizon sizing
│   │   │   ├── mod.rs       # MultiHorizonStreamer, HorizonStreamKernel, RecordStreamer, drains
│   │   │   ├── construct.rs # Streamer construction over a mosaic
│   │   │   ├── batch.rs     # One prefetched batch: windows, horizon merge, eviction, spill
│   │   │   ├── advance.rs   # Batch sizing, EOF finalization, failure latching
│   │   │   └── pipeline.rs  # Worker windows and the in-order merge pipeline
│   │   ├── sharded_map.rs   # Fixed-array sharded accumulator map
│   │   ├── spectral.rs      # On-the-fly spectral formulas (NDVI, NDWI, NBR, EVI)
│   │   └── walker.rs        # Generic ScanlineEngine trait & unified scanline_walk
│   ├── nodata.rs            # NodataCast trait, dispatch_decoding! macro, all-nodata checks
│   ├── quantiles.rs         # DDSketch-inspired streaming QuantileSketch (P50, P90, IQR)
│   ├── remap.rs             # CategoryRemapper: exact, range, wildcard mapping rules
│   ├── sampling.rs          # Sub-pixel super-sampling presets (RGSS, Hex, 8-Rooks, Gaussian)
│   └── simd.rs              # SIMD-vectorized span accumulation for Welford statistics
├── crs/                     # Geodetic reprojection layer
│   ├── mod.rs
│   └── transformer/         # 3-tier CRS reprojection (Identity → Analytical → PROJ4)
│       ├── mod.rs           # CrsTransformer, EPSG/PROJ-string resolution, point transforms
│       ├── albers.rs        # Closed-form Albers Equal Area Conic fast path
│       ├── bounds.rs        # WGS84 bounds of pixel rectangles and their certification
│       ├── proj_tokens.rs   # PROJ-string tokenizing and fast-path parameter checks
│       ├── tm.rs            # Certified transverse Mercator bounds
│       └── tests.rs         # Unit tests
├── encoding/                # Shared zero-allocation encoding & geometry serialization
│   ├── fast_hex.rs          # Zero-allocation SIMD/LUT hex formatter & parser
│   ├── wkb.rs               # Stack-allocated OGC WKB 2D Polygon hexagon geometry serialization
│   └── mod.rs
├── parquet/                 # Native OGC GeoParquet 1.1 streaming exporter
│   ├── geoparquet_metadata.rs # Specification-compliant GeoParquet 1.1 JSON metadata builder
│   ├── pipeline.rs          # Double-buffered channel streaming pipeline & row-group buffers
│   ├── writer.rs            # High-level ParquetWriter facade & columnar schema buffers
│   └── mod.rs
├── pmtiles/                 # Native PMTiles v3 & Mapbox Vector Tile (MVT) generation
│   ├── features.rs          # H3 feature property extraction & JSON encoding
│   ├── mvt.rs               # Pure-Rust Protobuf MVT vector tile encoder
│   ├── pyramid.rs           # Multi-resolution zoom-level pyramid builder
│   ├── tiler.rs             # Multi-resolution pyramid tiling & Hilbert indexer
│   ├── writer.rs            # PMTiles v3 container writer & header serializer
│   └── mod.rs               # Re-exports parquet_tiler from crate::transcode
├── io/                      # Format-independent byte input shared by every reader
│   ├── http_range/          # HTTP/S3 byte-range client, retries, ETag pinning & block cache
│   └── mod.rs
├── raster/                  # GeoTIFF, COG, and Mosaic streaming
│   ├── geotiff.rs           # Streaming chunk reader with SIMD Deflate & fast LZW
│   ├── geotransform.rs      # Affine geotransform & coordinate mapping
│   ├── metadata.rs          # GeoTIFF tag & IFD parser (GeoKeys, EPSG, WKT)
│   ├── mosaic.rs            # Multi-file mosaic reader & overlap rules
│   ├── predictor.rs         # Horizontal & floating-point TIFF predictor decoders
│   ├── prefetch/            # Decode queue, byte budget, buffer pool, decoder cache & readers
│   ├── remote_prefetch/     # COG range coalescing, byte budget, workers & prefetch queue
│   └── mod.rs
├── transcode/               # Cross-format dataset transcoding pipelines
│   ├── parquet_tiler.rs     # Parquet-to-PMTiles conversion with streaming horizon eviction
│   └── mod.rs
├── columnar/                # RecordBatch model, Arrow C Data/Stream, DGGSIPC1 & NDJSON
│   ├── arrow_c/             # ArrowSchema / ArrowArray / ArrowArrayStream ownership
│   ├── ipc.rs               # DGGSIPC1 binary stream + JSONEachRow writer
│   └── mod.rs               # Schemas, ColumnArray, Continuous/CategoricalBatchReader
├── scalar_ops.rs            # Engine-neutral H3 helpers & parameter parsers
├── error.rs                 # Error types & conversions
└── lib.rs                   # Engine module declarations

crates/dggs-stream-duckdb/src/
├── ffi/                     # DuckDB C-FFI bindings
│   ├── duckdb_c.rs          # DuckDB C API bindings (generated, from libduckdb-sys) & helpers
│   ├── spatial_detect.rs    # DuckDB Spatial extension detection & geometry interop
│   └── mod.rs
├── functions/               # DuckDB table & scalar function registrations
│   ├── bind_utils/          # Shared bind state management & parameter infrastructure
│   │   ├── bind_helper.rs   # BindHelper: common bind lifecycle and parameter extraction
│   │   ├── chunk_writer.rs  # ChunkWriter: DuckDB DataChunk row emission
│   │   ├── lifecycle.rs     # Init/cleanup state management & thread-local allocation
│   │   ├── parsing.rs       # Parameter parsing (CRS, bbox, sampling, spectral formulas)
│   │   ├── record_queue.rs  # Bounded record queue for streaming row emission
│   │   ├── registration.rs  # Named/positional parameter registration helpers
│   │   └── mod.rs
│   ├── categorical_table_function.rs  # h3_raster_categorical_aggregate registration
│   ├── parquet_table_function.rs      # h3_raster_to_parquet registration
│   ├── pmtiles_table_function.rs      # h3_raster_to_pmtiles registration
│   ├── scalar.rs            # Scalar helper functions (h3_to_string, string_to_h3, etc.)
│   ├── table_function.rs    # h3_raster_continuous_aggregate registration
│   └── mod.rs               # Re-exports fast_hex and wkb from crate::encoding
└── lib.rs                   # DuckDB entry points (dggs_stream_init, dggs_stream_init_c_api, dggs_stream_version)

crates/dggs-stream-core/tests/it/      # Core engine suites (no DuckDB/DataFusion/pg)
├── main.rs                  # One test binary per crate: declares every module below
├── support/mvt.rs           # MVT protobuf decoder for PMTiles assertions
├── accumulators.rs          # Welford/SIMD span and categorical accumulators
├── analytic_south_lat.rs    # Cell south-latitude bounds for eviction
├── antimeridian_bbox.rs     # ±180° bboxes, tile wrap and polar clamping
├── categorical_remap.rs     # Category remapping engine tests
├── chunks_and_prefetch.rs   # Chunk layout, bbox chunk pruning, prefetched readers
├── codecs.rs                # SIMD Deflate and fast LZW decompression parity
├── compaction_streaming.rs  # Compacted stream eviction
├── conic_horizon_soundness.rs  # Albers/conic horizon bounds
├── conus_pipeline.rs        # CONUS-scale pipeline smoke tests
├── exact_cell_assignment.rs # Exhaustive per-sample cell assignment reference
├── geodetic_reference.rs    # PROJ golden points within 0.01 m
├── geoparquet.rs            # OGC GeoParquet 1.1 metadata & geometry tests
├── geotiff_crs.rs           # GeoTransform and CRS detection/reprojection
├── horizon_streaming.rs     # Scan-horizon streaming, NoData and error paths
├── memory_budgets.rs        # Decoded-chunk and compaction budgets
├── mosaic.rs                # Multi-file mosaics, overlap rules and footprints
├── multi_resolution.rs      # Multi-resolution fusion & conservation tests
├── multiband_and_query_pushdown.rs  # Multi-band, spectral formulas & predicate pushdown
├── performance.rs           # Performance regression guards
├── pmtiles.rs               # PMTiles v3 archive & MVT encoding tests
├── projected_eviction.rs    # Projected-CRS eviction soundness
├── quantiles.rs             # Streaming quantile sketch tests
├── remote_cog/              # Remote COG/S3 streaming tests
├── rotated_grid_correctness.rs  # Sheared/rotated grids vs exhaustive reference
├── sharding.rs              # H3 shard balance and sharded merges
├── sparse_chunks_and_spilling.rs  # Sparse COG chunks and aggregation spilling
├── streaming_failures.rs    # Corrupt chunks reach stream consumers and exporters
├── super_sampling.rs        # Super-sampling conservation & fused path parity
└── threading.rs             # Multi-threaded determinism & stress tests

crates/dggs-stream-duckdb/tests/it/    # DuckDB binding suites
├── cell_bbox_pushdown.rs    # cell_wgs84_bbox pushdown soundness
├── ffi_sql/                 # Mock C-API callbacks for every registered function
├── prefetch_resilience.rs   # Prefetch queues under panics and remote mosaics
├── record_queue.rs          # Bind-side record queue propagates stream failures
└── spatial_geometry.rs      # WKB geometry emission and hex formatting

tests/it/                    # Root crate: needs the dggs_stream cdylib or bins
├── duckdb_sql_smoke.rs      # Real SQL through the DuckDB CLI (ignored by default)
├── multi_engine_e2e.rs      # Cross-engine parity (core, CLI, DataFusion, Python, PostgreSQL, DuckDB)
├── package_extension.rs     # DuckDB extension packaging tests
└── pg_extension_e2e.rs      # Real PostgreSQL servers in Docker (ignored by default)

examples/                    # CLI conversion & benchmark examples
├── benchmark_deflate.rs     # SIMD Deflate vs flate2 benchmark
├── benchmark_e2e.rs         # End-to-end performance suite
├── benchmark_features.rs    # Multi-band, compaction, pushdown benchmark
├── benchmark_lzw.rs         # LZW decompression benchmark
├── benchmark_multi_resolution.rs  # Single-pass vs multi-pass benchmark
├── benchmark_sampling_lookahead.rs  # Super-sampling evaluation
├── benchmark_scaling.rs     # Multi-core scaling benchmark
├── generate_sample.rs       # Synthetic GeoTIFF generator
├── parquet_to_pmtiles.rs    # CLI: Parquet to PMTiles converter
├── raster_to_pmtiles.rs     # CLI: GeoTIFF to PMTiles converter
├── test_hawaii_files.rs     # Hawaii real-world dataset benchmark
├── benchmark_grids.rs       # Hawaii time and peak memory per grid (H3, A5, S2, HEALPix)
├── test_mosaic_burn_probability.rs  # Multi-tile mosaic benchmark
├── verify_pushdown.rs       # Predicate pushdown verification
└── debug/                   # Developer diagnostics (inspect_pmtiles, etc.)

pmtiles_viewer/              # MapLibre GL JS + PMTiles Studio Web Viewer
├── index.html               # Web interface with colormaps, 3D extrusion, HUD
├── server.py                # Python HTTP Range & CORS server
└── debug/                   # Headless browser test (Playwright + Chromium)
    ├── test.js              # Loads the viewer on the fixture and checks it renders
    ├── make_fixture.py      # Regenerates the fixtures/ archives with the CLI
    └── fixtures/            # Small committed PMTiles archives
```

## How to Contribute

### Reporting Bugs
Open a GitHub Issue with:
- DuckDB version and OS (`uname -a`)
- Minimal reproducing SQL query or CLI command
- Sample GeoTIFF (or description of raster dimensions, CRS, and band layout)
- Full error message or unexpected output

### Suggesting Features
Open a GitHub Issue describing:
- The use case and expected SQL interface
- Whether it affects continuous, categorical, or PMTiles export paths
- Any relevant geospatial standards or references

### Submitting Pull Requests
1. Fork the repository and create a feature branch from `main`
2. Write or update tests in the matching module of the owning crate's `tests/it/` binary (add a `mod` line to its `main.rs` for a new suite) ([Test Coverage](docs/testing.md) lists each suite by category)
3. Ensure all tests pass:
   ```bash
   cargo test --workspace
   ```
4. Ensure no compiler warnings or clippy lints:
   ```bash
   cargo clippy --workspace --all-targets --locked -- -D warnings
   ```
5. Ensure documentation builds cleanly:
   ```bash
   RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --locked
   ```
6. If modifying `pmtiles_viewer/`, run the browser test ([pmtiles_viewer/debug](pmtiles_viewer/debug/README.md); CI runs it too):
   ```bash
   cd pmtiles_viewer/debug && npm ci && npx playwright install chromium && npm test
   ```
7. Update `README.md`, `CHANGELOG.md` and the affected [engine deep dive](docs/engines/README.md) if your change affects a public API
8. Open a pull request with a clear description of what changed and why

### Examples in the docs

CI runs the code blocks of `README.md` and `docs/getting-started.md` that have `<!-- check -->`
on the line before them, against the sample raster in `examples/sample-data/`. A block with
`<!-- check-output -->` before it holds the output the block above must print: JSON lines, or a
DuckDB table compared row by row. If your change alters that output, update the docs in the same
pull request. Mark a new example the same way when it runs on the sample; examples that need
files of your own stay unmarked. To run the check locally:

```bash
python3 scripts/check_doc_snippets.py --cli target/release/dggs-stream \
    --duckdb duckdb --extension target/release/dggs_stream.duckdb_extension \
    README.md docs/getting-started.md
# The Python blocks
DGGS_STREAM_PYTHON_LIB=target/release/libdggs_stream_python.so \
PYTHONPATH=crates/dggs-stream-python/python \
python3 scripts/check_doc_snippets.py --python python3 README.md docs/getting-started.md
```

### Docs page footers

Every page under `docs/` ends with links to the previous and next page and back to the README,
in the reading order listed in `scripts/docs_nav.py`. When you add, move or rename a page, add it
to that list and run `python3 scripts/docs_nav.py`; CI fails if a footer is missing or out of
date.

### Code Style
- Follow standard Rust formatting: run `cargo fmt` before committing
- Use `thiserror` for error types — no panics across FFI boundaries
- Prefer zero-allocation patterns in hot paths (scan loop, hex formatting)
- Document public APIs with `///` doc comments
- Add `//!` module-level documentation when creating new modules

### Dependency and package policy

- Only `dggs-stream-core` is intended to be packageable for crates.io. The facade, CLI,
  and database/Python adapters are `publish = false`; distribute them through GitHub
  release assets and Python wheels, not independent crates.io packages.
- Package verification does **not** publish anything: run `cargo package --locked -p dggs-stream-core`.
  Publishing is a separate maintainer decision:
  [`publish-crate.yml`](.github/workflows/publish-crate.yml) and
  [`publish-pypi.yml`](.github/workflows/publish-pypi.yml) run only when started by hand.
- `crates/dggs-stream-core/README.md` is the crate's page on crates.io. Use full URLs in it,
  because crates.io does not resolve links to files outside the crate.
- Workspace path dependencies also carry the workspace version. Run
  `python3 scripts/check_versions.py` before a version bump PR.
- Dependency policy is enforced by `deny.toml`. Do not blanket-ignore advisories or
  enable `continue-on-error`; any temporary exception must identify the advisory,
  explain its applicability/mitigation, and state the removal condition.
- Parser/ownership changes should extend the generated tests or fuzz corpus and the
  scoped Miri tests as appropriate; see [test coverage](docs/testing.md#fuzzing-and-unsafe-code-validation).
- Keep throughput thresholds out of correctness tests. Use Criterion baselines on
  comparable hardware rather than treating shared CI runner timing as a guarantee.

### Release checklist

1. Bump the workspace version, every internal path requirement, Python wheel metadata,
   PostgreSQL control/magic/install SQL, and community-extension manifest together.
   DuckDB's C-API `dggs_stream_version()` is separate and must not be synchronized blindly.
2. Update the changelog and run `python3 scripts/check_versions.py`, package verification,
   formatting, strict Clippy/rustdoc, and tests (including the PostgreSQL feature).
3. Merge the reviewed release PR, then tag that commit `v<workspace version>`.
   Tag CI must pass lint, MSRV, platform builds/tests, community-extension validation,
   adapter tests, cargo-deny, package/version checks, wheel build/smoke tests, and safety checks
   before the GitHub release is created. Do not bypass these gates to ship a failing release.
4. The release includes validated wheels, extension bundles, CLI binaries, `SHA256SUMS`,
   and GitHub artifact attestations. After downloading assets, verify:
   ```bash
   sha256sum --check SHA256SUMS
   gh attestation verify <downloaded-asset> --repo dmuldrew/dggs_stream
   ```
   Checksums detect corruption; attestations establish the publishing workflow's identity,
   not a guarantee of correctness. PyPI/crates.io publication remains a separate decision
   (see [Publishing to PyPI](#publishing-to-pypi) and [Publishing to crates.io](#publishing-to-cratesio)).
5. Before submitting the DuckDB community-extension manifest upstream, set `repo.ref` in
   `packaging/duckdb-community/description.yml` to the release tag's commit (a release PR
   cannot name its own merge commit), commit that change, and build and load-test that
   exact revision (`make release && make test_release`).

### Publishing to PyPI

The **Publish to PyPI** workflow uploads the wheels of a finished GitHub release, one package at
a time: `dggs-stream` or `dggs-stream-sedona`. It does not rebuild them. It checks that all of
the package's platforms are there, that they match `SHA256SUMS` and
that this repository's CI built them from the tag. Only wheels are uploaded, because building
from source needs the whole repository.

Set this up once, on both [TestPyPI](https://test.pypi.org) and [PyPI](https://pypi.org),
which have separate accounts:

1. Add a pending trusted publisher for each project, `dggs-stream` and `dggs-stream-sedona`: owner `dmuldrew`, repository
   `dggs_stream`, workflow `publish-pypi.yml`, environment `testpypi` on TestPyPI and `pypi` on
   PyPI. This does not reserve a name until the first upload.
2. In the repository's settings, create the environments `testpypi` and `pypi`. In both, set
   **Deployment branches and tags** to selected branches and allow only `main`: the workflow's
   own check for `main` could be edited out on another branch. Add yourself as a required
   reviewer of `pypi`, so that an upload waits for your approval.

For each release and package, from the `main` branch in GitHub Actions:

1. Run the workflow with the tag, the package and `testpypi`, then install the result in a new environment:
   ```bash
   pip install --index-url https://test.pypi.org/simple/ --no-deps dggs-stream==<version>
   dggs-stream-cli --help
   ```
   For `dggs-stream-sedona`, install `sedonadb` at the version in its `pyproject.toml` first,
   then run `python -c "import dggs_stream_sedona"`.
2. Run it again with `pypi`. A version on PyPI can be yanked but never replaced, so fix a bad
   release with a new version.

### Publishing to crates.io

Only `dggs-stream-core` is published. crates.io needs the first version to come from a
maintainer's computer; later ones use the **Publish to crates.io** workflow.

**First version**, once its GitHub release is out:

1. Sign in to [crates.io](https://crates.io) with GitHub, confirm your email address in the
   account settings, and create an API token that may publish new crates and expires soon.
2. Publish from a clean copy of the tag:
   ```bash
   git fetch origin tag v<version>
   git worktree add ../dggs-stream-release v<version>
   cd ../dggs-stream-release
   cargo login
   cargo publish --locked -p dggs-stream-core
   ```
3. Run `cargo logout` and revoke the token.
4. In the crate's settings on crates.io, add a trusted publisher: owner `dmuldrew`, repository
   `dggs_stream`, workflow `publish-crate.yml`, environment `crates-io`.
5. In the repository's settings, create the environment `crates-io`. Allow only `main` to
   deploy to it, and add yourself as a required reviewer.

**Later versions:** run the workflow from `main` with the release tag and approve the upload.
A published version can be yanked but never replaced.

## Architecture Notes

The aggregation engines share the same I/O pipeline (`memmap2` → prefetch → chunk decode) and scan-line traversal logic (latitude hoisting, longitude stepping, scanline lookahead). They diverge at the accumulator level:

- **Continuous** (`ScanHorizonStreamer`): Uses `ContinuousAccumulator` with Welford online stats
- **Categorical** (`CategoricalHorizonStreamer`): Uses `CategoricalAccumulator` with `HashMap<i64, f64>` frequency tracking
- **Multi-Resolution Pyramids** (`MultiHorizonStreamer` / `pmtiles`): Single-pass concurrent aggregation across multiple H3 resolutions directly generating MVT protobuf tiles and PMTiles v3 archives.

All engines use certified horizon eviction where available and a configurable aggregation budget with disk spilling. The default budget is 64 MiB; decoding and prefetching require additional RAM.

## License

By contributing, you agree that your contributions will be licensed under the [MIT License](LICENSE).

### Retired project name guard

Run `python3 scripts/check_renames.py` before submitting changes. CI checks tracked UTF-8 text and paths, including documentation-only changes. Historical changelog entries, migration notices and negative regression tests are intentional exceptions. Do not add exceptions for new production aliases. Genuine grid-specific H3 APIs are not restricted.
