//! Cross-engine and packaging tests that need the root `dggs_stream` cdylib or bins.

pub use dggs_stream_test_support as helpers;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Mutex, OnceLock};

/// `target/[<triple>/]<profile>`: the directory where Cargo places uplifted
/// binaries and cdylibs for the current test build.
///
/// Derived from `CARGO_BIN_EXE_dggs-stream` rather than `std::env::current_exe()`
/// so this works with both legacy `target/<profile>/deps/` and Cargo 1.100+'s
/// `target/<profile>/build/<pkg>/<hash>/out/` (and separate `build-dir`) layouts.
pub(crate) fn target_profile_dir() -> PathBuf {
    Path::new(env!("CARGO_BIN_EXE_dggs-stream"))
        .parent()
        .expect("CARGO_BIN_EXE_dggs-stream has a parent directory")
        .to_path_buf()
}

pub(crate) fn ensure_cdylib_built(pkg: &str, lib_stem: &str) -> PathBuf {
    // Build each cdylib at most once per test process. Tests in this binary run in parallel, and
    // a second `cargo build` can replace the copied library in `target/<profile>/` while another
    // test's subprocess is `dlopen`-ing it (seen on macOS as a spurious "no such file"). The lock
    // is held across the build so concurrent callers wait for the first build and reuse its path.
    static BUILT: OnceLock<Mutex<HashMap<String, PathBuf>>> = OnceLock::new();
    let mut built = BUILT
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(path) = built.get(pkg) {
        return path.clone();
    }

    let dir = target_profile_dir();
    let lib_path = dir.join(format!(
        "{}{}{}",
        std::env::consts::DLL_PREFIX,
        lib_stem,
        std::env::consts::DLL_SUFFIX
    ));
    // Always build, even when the file exists: `cargo test` refreshes the cdylib only under
    // `deps/` (or `build/`), so a copy left in the profile directory by an earlier build can be stale.
    // Cargo makes this a no-op when the library is already up to date.
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let mut cmd = Command::new(cargo);
    cmd.args(["build", "-p", pkg, "--lib"]);
    match dir.file_name().and_then(|n| n.to_str()) {
        Some("debug") | None => {}
        Some("release") => {
            cmd.arg("--release");
        }
        Some(profile) => {
            cmd.args(["--profile", profile]);
        }
    }
    // With `--target <triple>`, artifacts land in `target/<triple>/<profile>`.
    if let Some(triple) = dir
        .parent()
        .and_then(|p| p.file_name())
        .and_then(|n| n.to_str())
        .filter(|n| n.matches('-').count() >= 2)
    {
        cmd.args(["--target", triple]);
    }
    let status = cmd.status().expect("invoke cargo build");
    assert!(status.success(), "cargo build -p {pkg} failed");
    assert!(
        lib_path.exists(),
        "Expected shared library at {}",
        lib_path.display()
    );
    built.insert(pkg.to_string(), lib_path.clone());
    lib_path
}

// Linux only (uses `nm`); with the `python` or `pg` feature the cdylib exports their symbols by design.
#[cfg(all(target_os = "linux", not(any(feature = "python", feature = "pg"))))]
mod cdylib_exports;
mod duckdb_sql_smoke;
mod duckdb_trusted_repository;
mod multi_engine_e2e;
mod package_extension;
mod pg_extension_e2e;
