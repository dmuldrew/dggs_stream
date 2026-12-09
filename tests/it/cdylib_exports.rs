//! Guards the C symbols exported by the root cdylib, which CI packages as
//! `dggs_stream.duckdb_extension`. Only the DuckDB entry points belong there; the
//! Python and PostgreSQL adapters are opt-in features precisely so their
//! `#[no_mangle]` functions are not exported from the DuckDB extension.

use std::path::PathBuf;
use std::process::Command;

/// The exact set of non-underscore-prefixed dynamic symbols the extension defines.
/// Sorted, as the test compares against the sorted `nm` output.
const DUCKDB_ENTRY_POINTS: [&str; 3] = [
    "dggs_stream_init",
    "dggs_stream_init_c_api",
    "dggs_stream_version",
];

fn cdylib_path() -> PathBuf {
    // Under the legacy `deps/` layout, `cargo test` places the cdylib right next
    // to this test binary. Under Cargo 1.100+'s per-package `build/` layout, the
    // uplifted cdylib lives in the profile directory and may need to be built.
    let exe = std::env::current_exe().unwrap();
    let beside_exe = exe.parent().unwrap().join(format!(
        "{}dggs_stream{}",
        std::env::consts::DLL_PREFIX,
        std::env::consts::DLL_SUFFIX
    ));
    if beside_exe.exists() {
        beside_exe
    } else {
        crate::ensure_cdylib_built("dggs_stream", "dggs_stream")
    }
}

#[test]
fn cdylib_exports_only_duckdb_entry_points() {
    let library = cdylib_path();
    assert!(
        library.exists(),
        "cdylib not found at {}; build it with cargo build --lib",
        library.display()
    );
    let output = match Command::new("nm")
        .args(["-D", "--defined-only", "--format=posix"])
        .arg(&library)
        .output()
    {
        Ok(output) => output,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            eprintln!("skipping: `nm` is not installed");
            return;
        }
        Err(e) => panic!("failed to run nm: {e}"),
    };
    assert!(
        output.status.success(),
        "nm failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let mut exported: Vec<String> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        // Leading-underscore names are toolchain/runtime symbols, not our API.
        .filter(|name| !name.starts_with('_'))
        .map(str::to_owned)
        .collect();
    exported.sort();
    exported.dedup();
    assert_eq!(exported, DUCKDB_ENTRY_POINTS, "unexpected exported symbols");
}
