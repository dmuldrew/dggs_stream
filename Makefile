.PHONY: clean clean_all

PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

EXTENSION_NAME=dggs_stream

# Stable C extension API only, so the build is not pinned to one DuckDB version.
USE_UNSTABLE_C_API=0

# C API version written to the extension footer. It must match the version that the
# `duckdb-api-v1_5_6` feature requests (crates/dggs-stream-duckdb/src/ffi/duckdb_c.rs).
# Community extensions are built only for the latest stable DuckDB, so this is the
# DuckDB 2.0 build; DuckDB 1.2 to 1.5 use the v1.2.0 build from the GitHub release.
TARGET_DUCKDB_VERSION=v1.5.6

# rust.Makefile has no variable for Cargo features; this one is passed to `cargo build` as is.
CARGO_OVERRIDE_DUCKDB_RS_FLAG=--locked --lib --features duckdb-api-v1_5_6

all: configure debug

# Include makefiles from DuckDB
include extension-ci-tools/makefiles/c_api_extensions/base.Makefile
include extension-ci-tools/makefiles/c_api_extensions/rust.Makefile

configure: venv platform extension_version

debug: build_extension_library_debug build_extension_with_metadata_debug
release: build_extension_library_release build_extension_with_metadata_release

test: test_debug
test_debug: test_extension_debug
test_release: test_extension_release

clean: clean_build clean_rust
clean_all: clean_configure clean
