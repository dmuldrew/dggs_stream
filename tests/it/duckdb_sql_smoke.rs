//! Real-engine SQL smoke test. Run after `cargo build --lib` with
//! `cargo test -p dggs_stream --test it duckdb_sql_smoke -- --ignored`.
//! DUCKDB_BIN and DGGS_STREAM_LIBRARY optionally select the CLI and built library.
//! CI runs it explicitly against the DuckDB CLI it downloads (see ci.yml).
use crate::helpers;

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::Command;
use tempfile::TempDir;

fn quoted(path: &Path) -> String {
    format!("'{}'", path.to_string_lossy().replace('\'', "''"))
}

fn clean_stdout(raw: &[u8]) -> String {
    let text = String::from_utf8_lossy(raw).into_owned();
    // Strip ANSI escapes, then drop the CLI's Rosetta warning banner: it is
    // printed on every invocation when running under binary translation.
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' && chars.peek() == Some(&'[') {
            for c in chars.by_ref() {
                if c.is_ascii_alphabetic() {
                    break;
                }
            }
            continue;
        }
        out.push(c);
    }
    out.lines()
        .filter(|l| {
            let t = l.trim();
            t != "WARNING:" && !t.contains("binary translation")
        })
        .skip_while(|l| l.trim().is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

fn run_cli(cli: &str, sql: &str) -> String {
    let result = Command::new(cli)
        .args(["-unsigned", "-batch", "-csv", "-noheader", "-c", sql])
        .output()
        .expect("run DuckDB CLI");
    let stdout = clean_stdout(&result.stdout);
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(
        result.status.success() && !stderr.contains("Error:"),
        "DuckDB failed with status {:?}:\nstdout: {}\nstderr: {}",
        result.status.code(),
        stdout,
        stderr
    );
    stdout
}

struct DuckDbHarness {
    cli: String,
    extension: PathBuf,
    temp: TempDir,
}

impl DuckDbHarness {
    fn new() -> Self {
        let cli = std::env::var("DUCKDB_BIN").unwrap_or_else(|_| "duckdb".into());
        // The CLI may print warnings (e.g. a Rosetta notice) before the value;
        // the platform itself is the last line of plain identifier characters.
        // DUCKDB_PLATFORM overrides probing where the CLI output is unreliable.
        let platform = std::env::var("DUCKDB_PLATFORM")
            .ok()
            .filter(|p| !p.is_empty())
            .unwrap_or_else(|| {
                let platform_out = run_cli(&cli, "PRAGMA platform");
                platform_out
                    .lines()
                    .map(str::trim)
                    .rev()
                    .find(|line| {
                        !line.is_empty()
                            && line.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                    })
                    .unwrap_or_else(|| {
                        panic!("PRAGMA platform did not report a platform:\n{platform_out}")
                    })
                    .to_string()
            });
        let library = std::env::var_os("DGGS_STREAM_LIBRARY")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                crate::target_profile_dir().join(format!(
                    "{}dggs_stream{}",
                    std::env::consts::DLL_PREFIX,
                    std::env::consts::DLL_SUFFIX
                ))
            });
        assert!(
            library.exists(),
            "Build the cdylib first: cargo build --lib"
        );
        let temp = tempfile::tempdir().unwrap();
        let extension = temp.path().join("dggs_stream.duckdb_extension");
        let version = std::env::var("DUCKDB_VERSION").unwrap_or_else(|_| "v1.2.0".to_string());
        let result = Command::new(env!("CARGO_BIN_EXE_package_extension"))
            .arg("-i")
            .arg(library)
            .arg("-o")
            .arg(&extension)
            .args(["-p", platform.trim(), "-d", &version])
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "extension packaging failed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&result.stdout),
            String::from_utf8_lossy(&result.stderr)
        );
        Self {
            cli,
            extension,
            temp,
        }
    }

    fn query(&self, sql: &str) -> String {
        run_cli(
            &self.cli,
            &format!("LOAD {}; {sql}", quoted(&self.extension)),
        )
    }

    fn path(&self, name: &str) -> PathBuf {
        self.temp.path().join(name)
    }
}

fn gunzip(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    flate2::read::GzDecoder::new(bytes)
        .read_to_end(&mut out)
        .expect("gzip section");
    out
}

/// The gzipped tiles of a PMTiles archive without leaf directories, by tile id.
fn archive_tiles(archive: &[u8]) -> BTreeMap<u64, &[u8]> {
    let header = |at: usize| {
        usize::try_from(u64::from_le_bytes(archive[at..at + 8].try_into().unwrap())).unwrap()
    };
    let (root, root_len, tile_data) = (header(8), header(16), header(56));
    assert_eq!(header(48), 0, "the archive has leaf directories");
    let directory = gunzip(&archive[root..root + root_len]);
    let mut bytes = directory.iter();
    let mut varint = || {
        let (mut value, mut shift) = (0u64, 0);
        loop {
            let byte = *bytes.next().expect("directory entry");
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return value;
            }
            shift += 7;
        }
    };
    // Columns: tile id deltas, run lengths (all 1), lengths. The writer lays tiles out
    // back to back in this order, so the offsets column is not needed.
    let count = varint();
    let mut id = 0;
    let ids: Vec<u64> = (0..count)
        .map(|_| {
            id += varint();
            id
        })
        .collect();
    (0..count).for_each(|_| assert_eq!(varint(), 1));
    let mut start = tile_data;
    ids.into_iter()
        .map(|id| {
            let end = start + usize::try_from(varint()).unwrap();
            let tile = &archive[start..end];
            start = end;
            (id, tile)
        })
        .collect()
}

/// Where two PMTiles archives differ: which tiles, and whether in their content or only
/// in how it was compressed.
fn archive_difference(a: &[u8], b: &[u8]) -> String {
    let (tiles_a, tiles_b) = (archive_tiles(a), archive_tiles(b));
    let mut out = format!("{} and {} tiles", tiles_a.len(), tiles_b.len());
    let ids: BTreeSet<u64> = tiles_a.keys().chain(tiles_b.keys()).copied().collect();
    let mut differing = 0;
    for id in ids {
        let (gz_a, gz_b) = (tiles_a.get(&id), tiles_b.get(&id));
        if gz_a == gz_b {
            continue;
        }
        differing += 1;
        if differing > 5 {
            continue;
        }
        let name = dggs_stream_core::pmtiles::writer::tile_id_to_zxy(id);
        let (Some(gz_a), Some(gz_b)) = (gz_a, gz_b) else {
            out += &format!("\n  {name:?}: only in one archive");
            continue;
        };
        let (mvt_a, mvt_b) = (gunzip(gz_a), gunzip(gz_b));
        if mvt_a == mvt_b {
            out += &format!(
                "\n  {name:?}: same content, compressed to {} and {} bytes",
                gz_a.len(),
                gz_b.len()
            );
            continue;
        }
        let at = mvt_a.iter().zip(&mvt_b).take_while(|(x, y)| x == y).count();
        let around = |mvt: &[u8]| {
            let window = at.saturating_sub(16)..(at + 48).min(mvt.len());
            format!("{:02x?}", &mvt[window])
        };
        out += &format!(
            "\n  {name:?}: content of {} and {} bytes differs from byte {at}:\n    {}\n    {}",
            mvt_a.len(),
            mvt_b.len(),
            around(&mvt_a),
            around(&mvt_b)
        );
    }
    out + &format!("\n  {differing} tiles differ in all")
}

#[test]
fn archive_difference_tells_content_from_compression() {
    use dggs_stream_core::pmtiles::PmtilesWriter;
    let archive = |tiles: &[(u32, Vec<u8>)]| {
        let mut writer = PmtilesWriter::new(3, 3, [0.0, 0.0, 1.0, 1.0], "{}".into()).unwrap();
        for (x, gz) in tiles {
            writer.add_compressed_tile(3, *x, 1, gz).unwrap();
        }
        let mut out = Vec::new();
        writer.finish_into(&mut out).unwrap();
        out
    };
    let gz = |data: &[u8], level| {
        let mut out = Vec::new();
        flate2::read::GzEncoder::new(data, flate2::Compression::new(level))
            .read_to_end(&mut out)
            .unwrap();
        out
    };
    let (one, two) = ([7u8; 200], [[7u8; 100], [8u8; 100]].concat());
    let base = archive(&[(1, gz(&one, 6)), (2, gz(&one, 6))]);
    let diff = |tiles: &[(u32, Vec<u8>)]| archive_difference(&base, &archive(tiles));
    let same = diff(&[(1, gz(&one, 6)), (2, gz(&one, 6))]);
    assert!(same.contains("0 tiles differ"), "{same}");
    let compression = diff(&[(1, gz(&one, 6)), (2, gz(&one, 0))]);
    assert!(
        compression.contains("(3, 2, 1): same content"),
        "{compression}"
    );
    assert!(compression.contains("1 tiles differ"), "{compression}");
    let content = diff(&[(1, gz(&two, 6)), (2, gz(&one, 6))]);
    assert!(
        content.contains("(3, 1, 1): content of 200 and 200 bytes differs from byte 100"),
        "{content}"
    );
    let missing = diff(&[(1, gz(&one, 6))]);
    assert!(
        missing.contains("(3, 2, 1): only in one archive"),
        "{missing}"
    );
}

#[test]
#[ignore = "requires DuckDB CLI and a built cdylib (cargo build --lib)"]
fn real_sql_export_parameters_and_results() {
    let duckdb = DuckDbHarness::new();
    let (_file, tif) = helpers::TestGeoTiffBuilder::new(24, 24)
        .with_geokeys(false)
        .create_constant_tempfile(42.0_f32);
    let parquet = duckdb.path("export.parquet");
    let pmtiles = duckdb.path("export.pmtiles");
    let categorical = duckdb.path("categorical.pmtiles");
    let sql = format!(
        r#"
        SELECT status = 'SUCCESS' AND total_cells > 0
        FROM h3_raster_to_parquet({tif}, {parquet}, crs := 'EPSG:4326',
            resolutions := '7,8', compact := false, geoparquet := true, workers := 2);
        SELECT count(DISTINCT (h3_index >> 52) & 15) = 2 AND sum(count) = 1152
            AND min(mean) = 42
        FROM read_parquet({parquet});
        SELECT status = 'SUCCESS' AND total_cells > 0
        FROM h3_raster_to_pmtiles({tif}, {pmtiles}, source_crs := 'EPSG:4326',
            resolution := 8, bbox := '-123,37,-122,38', overlap_rule := 'first',
            workers := 2, properties := 'mean,count');
        SELECT status = 'SUCCESS' AND total_cells > 0
        FROM h3_raster_to_pmtiles({tif}, {categorical}, crs := 'EPSG:4326',
            resolution := 8, categorical := true);
    "#,
        tif = quoted(&tif),
        parquet = quoted(&parquet),
        pmtiles = quoted(&pmtiles),
        categorical = quoted(&categorical)
    );
    assert_eq!(
        duckdb.query(&sql).lines().collect::<Vec<_>>(),
        vec!["true"; 4]
    );
    for path in [&pmtiles, &categorical] {
        assert_eq!(&std::fs::read(path).unwrap()[..7], b"PMTiles");
    }

    // h3_polygon_to_cells on a hand-built WKB POLYGON (BLOB works on every DuckDB version).
    let ring = [
        (-122.47, 37.73),
        (-122.37, 37.73),
        (-122.37, 37.81),
        (-122.47, 37.81),
        (-122.47, 37.73),
    ];
    let mut wkb = vec![1u8];
    wkb.extend(3u32.to_le_bytes());
    wkb.extend(1u32.to_le_bytes());
    wkb.extend((ring.len() as u32).to_le_bytes());
    for (x, y) in ring {
        wkb.extend(f64::to_le_bytes(x));
        wkb.extend(f64::to_le_bytes(y));
    }
    let hex: String = wkb.iter().map(|b| format!("{b:02x}")).collect();
    let sql = format!(
        r#"
        SELECT len(h3_polygon_to_cells(from_hex('{hex}'), 8)),
            len(h3_polygon_to_cells(from_hex('{hex}'), 8, 'contains_boundary')),
            len(h3_polygon_to_cells(from_hex('{hex}'), 8, 'intersects_boundary')),
            len(h3_polygon_to_cells(from_hex('{hex}'), 8, 'covers')),
            h3_polygon_to_cells(from_hex('{hex}'), 8, 'center')
                = h3_polygon_to_cells(from_hex('{hex}'), 8, 'contains_centroid'),
            h3_polygon_to_cells(from_hex('{hex}'), 8, 'full')
                = h3_polygon_to_cells(from_hex('{hex}'), 8, 'contains_boundary'),
            h3_polygon_to_cells(from_hex('{hex}'), 8, 'overlapping')
                = h3_polygon_to_cells(from_hex('{hex}'), 8, 'covers'),
            h3_polygon_to_cells(from_hex('00'), 8) IS NULL;
    "#
    );
    assert_eq!(
        duckdb.query(&sql).trim(),
        "102,79,128,128,true,true,true,true"
    );
}

#[test]
#[ignore = "requires DuckDB CLI and a built cdylib (cargo build --lib)"]
fn real_sql_raster_scans_and_parquet_parity() {
    let duckdb = DuckDbHarness::new();
    let (_constant_file, constant_tif) = helpers::TestGeoTiffBuilder::new(24, 24)
        .with_geokeys(false)
        .create_constant_tempfile(42.0_f32);
    let parquet = duckdb.path("scan-parity.parquet");
    let sql = format!(
        r#"
        SELECT count(*) > 0 AND count(DISTINCT resolution) = 2
            AND bool_and(abs(mean - 42.0) < 1e-9)
        FROM h3_raster_continuous_aggregate({tif}, resolutions := '7,8',
            crs := 'EPSG:4326', compact := false, workers := 2);
        SELECT bool_and(pixel_total = 576)
        FROM (
            SELECT resolution, sum(count) AS pixel_total
            FROM h3_raster_continuous_aggregate({tif}, resolutions := '7,8',
                crs := 'EPSG:4326', compact := false, workers := 2)
            GROUP BY resolution
        );
        SELECT count(*) > 0 AND bool_and(abs(mean - 42.0) < 1e-9)
        FROM h3_raster_continuous({tif}, resolution := 8, crs := 'EPSG:4326');
        SELECT count(*) > 0 AND bool_and(abs(mean - 42.0) < 1e-9)
        FROM h3_raster_continuous_aggregate({tif}, resolution := 8, crs := 'EPSG:4326');
        SELECT status = 'SUCCESS' AND total_cells > 0
        FROM h3_raster_to_parquet({tif}, {parquet}, crs := 'EPSG:4326',
            resolutions := '7,8', compact := false, workers := 2);
        WITH scan AS (
            SELECT h3_index, mean, count, min, max, sum, resolution
            FROM h3_raster_continuous_aggregate({tif}, resolutions := '7,8',
                crs := 'EPSG:4326', compact := false, workers := 2)
        ),
        parquet AS (
            SELECT h3_index, mean, count, min, max, sum,
                CAST(((h3_index >> 52) & 15) AS UTINYINT) AS resolution
            FROM read_parquet({parquet})
        )
        SELECT NOT EXISTS (SELECT * FROM scan EXCEPT SELECT * FROM parquet)
            AND NOT EXISTS (SELECT * FROM parquet EXCEPT SELECT * FROM scan);
        "#,
        tif = quoted(&constant_tif),
        parquet = quoted(&parquet),
    );
    assert_eq!(
        duckdb.query(&sql).lines().collect::<Vec<_>>(),
        vec!["true"; 6]
    );

    let (_categories_file, categories_tif) = helpers::TestGeoTiffBuilder::new(24, 24)
        .with_geokeys(false)
        .create_tempfile(|x, y| if (x + y) % 2 == 0 { 10_u16 } else { 20_u16 });
    let sql = format!(
        r#"
        SELECT count(*) > 0
            AND bool_and(abs(class_total - total_count) <= 1e-9 * greatest(total_count, 1))
        FROM (
            SELECT h3_index, resolution, total_count,
                sum(count) OVER (PARTITION BY h3_index, resolution) AS class_total
            FROM h3_raster_categorical_aggregate({tif}, resolutions := '7,8',
                format := 'long', crs := 'EPSG:4326', workers := 2)
        );
        SELECT count(*) > 0
        FROM h3_raster_categorical({tif}, resolution := 8, format := 'long',
            crs := 'EPSG:4326');
        "#,
        tif = quoted(&categories_tif),
    );
    assert_eq!(
        duckdb.query(&sql).lines().collect::<Vec<_>>(),
        vec!["true"; 2]
    );

    let (_projected_file, projected_tif) = helpers::TestGeoTiffBuilder::new(32, 32)
        .epsg(5070)
        .origin(1_618_000.0, 1_927_000.0)
        .pixel_size(200.0)
        .create_constant_tempfile(7.0_f32);
    let sql = format!(
        r#"
        SELECT count(*) > 0 AND bool_and(
            abs(h3_to_lat(h3_index) - 38.9072) < 0.5
            AND abs(h3_to_lng(h3_index) - (-77.0369)) < 0.5
        )
        FROM h3_raster_continuous_aggregate({tif}, resolution := 7, crs := 'EPSG:5070');
        "#,
        tif = quoted(&projected_tif),
    );
    assert_eq!(duckdb.query(&sql).trim(), "true");
}

#[test]
#[ignore = "requires DuckDB CLI and a built cdylib (cargo build --lib)"]
fn real_sql_parquet_to_pmtiles() {
    let duckdb = DuckDbHarness::new();
    let (_file, tif) = helpers::TestGeoTiffBuilder::new(24, 24)
        .with_geokeys(false)
        .create_constant_tempfile(42.0_f32);
    let parquet = duckdb.path("pmtiles-input.parquet");
    let pmtiles = duckdb.path("from-parquet.pmtiles");
    let invalid_pmtiles = duckdb.path("missing-column.pmtiles");
    let sql = format!(
        r#"
        SELECT status = 'SUCCESS'
        FROM h3_raster_to_parquet({tif}, {parquet}, resolution := 7,
            crs := 'EPSG:4326', compact := false, workers := 2);
        SELECT status = 'SUCCESS' AND total_cells = (
            SELECT count(*) FROM read_parquet({parquet})
        )
        FROM h3_parquet_to_pmtiles({parquet}, {pmtiles},
            h3_column := 'h3_index', properties := 'mean,count');
        SELECT status LIKE 'ERROR:%missing_h3_column%' AND total_cells = 0
        FROM h3_parquet_to_pmtiles({parquet}, {invalid_pmtiles},
            h3_column := 'missing_h3_column');
        "#,
        tif = quoted(&tif),
        parquet = quoted(&parquet),
        pmtiles = quoted(&pmtiles),
        invalid_pmtiles = quoted(&invalid_pmtiles),
    );
    assert_eq!(
        duckdb.query(&sql).lines().collect::<Vec<_>>(),
        vec!["true"; 3]
    );
    let archive = std::fs::read(&pmtiles).unwrap();
    assert_eq!(&archive[..7], b"PMTiles");
    assert!(!invalid_pmtiles.exists());
}

#[test]
#[ignore = "requires DuckDB CLI and a built cdylib (cargo build --lib)"]
fn real_sql_h3_cell_to_geometry_alias() {
    let duckdb = DuckDbHarness::new();
    let version = duckdb.query("SELECT version()");
    let (spatial_setup, u64_wkb_eq, string_wkb_eq) = if version.starts_with("v1.2.") {
        (
            "",
            "hex(CAST(h3_cell_to_geometry(599686042433355775::UBIGINT) AS VARCHAR)) \
             = hex(CAST(h3_to_wkb(599686042433355775::UBIGINT) AS VARCHAR))",
            "hex(CAST(h3_cell_to_geometry('8828308281fffff') AS VARCHAR)) \
             = hex(CAST(h3_to_wkb('8828308281fffff') AS VARCHAR))",
        )
    } else {
        (
            "INSTALL spatial; LOAD spatial;",
            "ST_AsWKB(h3_cell_to_geometry(599686042433355775::UBIGINT)) \
             = h3_to_wkb(599686042433355775::UBIGINT)",
            "ST_AsWKB(h3_cell_to_geometry('8828308281fffff')) \
             = h3_to_wkb('8828308281fffff')",
        )
    };
    let sql = format!(
        r#"
        {spatial_setup}
        SELECT
            h3_cell_to_geometry(599686042433355775::UBIGINT) IS NOT NULL
            AND h3_cell_to_geometry(599686042433355775::UBIGINT)
                = h3_to_geometry(599686042433355775::UBIGINT)
            AND {u64_wkb_eq}
            AND h3_cell_to_geometry('8828308281fffff') IS NOT NULL
            AND h3_cell_to_geometry('8828308281fffff')
                = h3_to_geometry('8828308281fffff')
            AND {string_wkb_eq}
            AND h3_cell_to_geometry(0::UBIGINT) IS NULL
            AND h3_to_geometry(0::UBIGINT) IS NULL
            AND h3_cell_to_geometry('not-an-index') IS NULL
            AND h3_to_geometry('not-an-index') IS NULL;
    "#
    );
    assert_eq!(
        duckdb.query(&sql).trim(),
        "true",
        "DuckDB version: {version}"
    );
}

/// Like `query`, but returns `Err(stderr)` when DuckDB fails instead of
/// asserting — used for negative-path coverage.
/// Plan a raster, scan every partition with `partition :=`, merge the partial rows with
/// the merge aggregate, and compare the result with an unpartitioned scan, row for row.
/// Partitioned scans run `assign_centers` whatever the transfer default, so the single scan
/// names it.
fn assert_partitions_match_single_scan(
    duckdb: &DuckDbHarness,
    tif: &Path,
    function: &str,
    merge: &str,
    columns: &[&str],
    target: usize,
) -> usize {
    let path = quoted(tif);
    let specs: Vec<String> = duckdb
        .query(&format!(
            "SELECT spec FROM h3_raster_plan_partitions({path}, target_chunks := {target}) \
             ORDER BY partition_index"
        ))
        .lines()
        .map(|l| l.trim().trim_matches('"').replace("\"\"", "\""))
        .filter(|l| !l.is_empty())
        .collect();
    assert!(
        specs.len() > 1,
        "expected several partitions, got {specs:?}"
    );
    let parts = specs
        .iter()
        .map(|s| {
            format!("SELECT * FROM {function}({path}, resolutions := '8,9', partition := '{s}')")
        })
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    let cols = columns.join(", ");
    let fields = columns
        .iter()
        .map(|c| format!("cell.{c}"))
        .collect::<Vec<_>>()
        .join(", ");
    // Doubles are rounded: partial states merge in another order than the single scan.
    let rounded = columns
        .iter()
        .map(|c| match *c {
            "histogram" | "majority_class" | "unique_classes" => c.to_string(),
            _ => format!("round({c}, 9) AS {c}"),
        })
        .collect::<Vec<_>>()
        .join(", ");
    let out = duckdb.query(&format!(
        r#"
        WITH parts AS ({parts}),
        partitioned AS (
            SELECT resolution, h3_index, {cols} FROM parts WHERE partial_state IS NULL
            UNION ALL
            SELECT resolution, h3_index, {fields} FROM (
                SELECT resolution, h3_index, {merge}(partial_state) AS cell
                FROM parts WHERE partial_state IS NOT NULL GROUP BY ALL)),
        p AS (SELECT resolution, h3_index, {rounded} FROM partitioned),
        s AS (SELECT resolution, h3_index, {rounded}
              FROM {function}({path}, resolutions := '8,9', transfer := 'assign_centers'))
        SELECT (SELECT count(*) FROM p) = (SELECT count(*) FROM s)
           AND (SELECT count(DISTINCT (resolution, h3_index)) FROM p) = (SELECT count(*) FROM s)
           AND (SELECT count(*) FROM (SELECT * FROM p EXCEPT ALL SELECT * FROM s)) = 0
           AND (SELECT count(*) FROM (SELECT * FROM s EXCEPT ALL SELECT * FROM p)) = 0
           AND (SELECT count(*) FROM parts WHERE partial_state IS NOT NULL) > 0;
        "#
    ));
    assert_eq!(
        out.trim(),
        "true",
        "{function}: partitioned result differs from the single scan"
    );
    specs.len()
}

#[test]
#[ignore = "requires DuckDB CLI and a built cdylib (cargo build --lib)"]
fn real_sql_partitioned_scans_merge_to_the_single_scan() {
    use helpers::{write_geotiff, Crs, Layout};
    let duckdb = DuckDbHarness::new();
    let sf = Crs::Geographic {
        lon: -122.45,
        lat: 37.80,
        pixel_deg: 0.0005,
    };
    let gradient = duckdb.path("partition-gradient.tif");
    write_geotiff(
        &gradient,
        (160, 120),
        Layout::Tiles(32, 32),
        sf,
        "-9999",
        |c, r| ((c * 7 + r * 3) % 50) as f32 + 1.0,
    );
    let classes = duckdb.path("partition-classes.tif");
    write_geotiff(&classes, (160, 120), Layout::Strips(8), sf, "0", |c, r| {
        ((c / 5 + r / 7) % 4 + 1) as u8
    });
    assert_partitions_match_single_scan(
        &duckdb,
        &gradient,
        "h3_raster_continuous_aggregate",
        "h3_merge_partials",
        &["mean", "stddev", "count", "min", "max", "sum"],
        4,
    );
    assert_partitions_match_single_scan(
        &duckdb,
        &classes,
        "h3_raster_categorical_aggregate",
        "h3_merge_categorical_partials",
        &[
            "majority_class",
            "majority_fraction",
            "unique_classes",
            "total_count",
            "histogram",
            "shannon_entropy",
        ],
        3,
    );

    // Misuse fails at bind time; a group of only NULL states merges to NULL.
    let spec = duckdb
        .query(&format!(
            "SELECT spec FROM h3_raster_plan_partitions({}, target_chunks := 4) LIMIT 1",
            quoted(&gradient)
        ))
        .trim()
        .trim_matches('"')
        .replace("\"\"", "\"");
    let ext = quoted(&duckdb.extension);
    for (sql, expected) in [
        (
            format!("SELECT * FROM h3_raster_continuous_aggregate({}, partition := '{{oops')", quoted(&gradient)),
            "Invalid partition parameter",
        ),
        (
            format!(
                "SELECT * FROM h3_raster_continuous_aggregate({}, partition := '{spec}', quantiles := 'p50')",
                quoted(&gradient)
            ),
            "quantiles",
        ),
        (
            format!(
                "SELECT * FROM h3_raster_categorical_aggregate({}, format := 'long', partition := '{spec}')",
                quoted(&classes)
            ),
            "wide categorical format",
        ),
        (
            format!("SELECT * FROM h3_raster_continuous_aggregate({}, partition := '{spec}')", quoted(&classes)),
            "different mosaic",
        ),
    ] {
        let err = try_query_cli(&duckdb.cli, &format!("LOAD {ext}; {sql}")).unwrap_err();
        assert!(err.contains(expected), "expected {expected:?} in: {err}");
    }
    assert_eq!(
        duckdb
            .query("SELECT h3_merge_partials(NULL::BLOB) IS NULL")
            .trim(),
        "true"
    );
}

#[test]
#[ignore = "requires DuckDB CLI and a built cdylib (cargo build --lib)"]
fn real_sql_partitioned_categorical_ground_area_merges_to_the_single_scan() {
    use helpers::{write_geotiff, Crs, Layout};
    let duckdb = DuckDbHarness::new();
    let sf = Crs::Geographic {
        lon: -122.45,
        lat: 37.80,
        pixel_deg: 0.0005,
    };
    let tif = duckdb.path("partition-categorical-ground-area.tif");
    write_geotiff(&tif, (160, 120), Layout::Tiles(32, 32), sf, "0", |c, r| {
        ((c / 9 + r / 7) % 4 + 1) as u8
    });
    let path = quoted(&tif);
    let specs: Vec<String> = duckdb
        .query(&format!(
            "SELECT spec FROM h3_raster_plan_partitions({path}, target_chunks := 4) \
             ORDER BY partition_index"
        ))
        .lines()
        .map(|l| l.trim().trim_matches('"').replace("\"\"", "\""))
        .filter(|l| !l.is_empty())
        .collect();
    assert!(
        specs.len() > 1,
        "expected several partitions, got {specs:?}"
    );
    let floats = [
        "pixel_count",
        "retained_area_m2",
        "majority_area_m2",
        "majority_fraction",
    ];
    let ints = ["majority_class", "unique_classes"];
    let all: Vec<&str> = floats.iter().chain(&ints).copied().collect();
    let cols = all.join(", ");
    let fields = all
        .iter()
        .map(|c| format!("cell.{c} AS {c}"))
        .collect::<Vec<_>>()
        .join(", ");
    // Partial states merge in another order than the single scan: compare floats relatively.
    let close = floats
        .iter()
        .map(|c| format!("abs(p.{c} - s.{c}) <= 1e-9 * greatest(abs(s.{c}), 1)"))
        .chain(ints.iter().map(|c| format!("p.{c} = s.{c}")))
        .collect::<Vec<_>>()
        .join(" AND ");
    let options = ", remap := '4: 3', min_count := 3";
    let parts = specs
        .iter()
        .map(|s| {
            format!(
                "SELECT * FROM h3_raster_categorical({path}, resolutions := '8,9', \
                 ground_area := true, partition := '{s}'{options})"
            )
        })
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    let out = duckdb.query(&format!(
        r#"
        WITH parts AS ({parts}),
        merged AS (
            SELECT * FROM (
                SELECT resolution, h3_index,
                       h3_merge_categorical_ground_area_partials(partial_state) AS cell
                FROM parts WHERE partial_state IS NOT NULL GROUP BY ALL)
            -- The merge aggregate applies no filters: apply the scan's to merged cells.
            WHERE cell.pixel_count >= 3),
        p AS (
            SELECT resolution, h3_index, {cols} FROM parts WHERE partial_state IS NULL
            UNION ALL
            SELECT resolution, h3_index, {fields} FROM merged),
        s AS (SELECT resolution, h3_index, {cols}
              FROM h3_raster_categorical({path}, resolutions := '8,9', ground_area := true,
                                         transfer := 'assign_centers'{options}))
        SELECT (SELECT count(*) FROM p) = (SELECT count(*) FROM s)
           AND (SELECT count(DISTINCT (resolution, h3_index)) FROM p) = (SELECT count(*) FROM s)
           AND (SELECT count(*) FROM p JOIN s USING (resolution, h3_index) WHERE {close})
               = (SELECT count(*) FROM s)
           AND (SELECT count(*) FROM s WHERE unique_classes > 1) > 0
           AND (SELECT count(*) FROM s WHERE majority_class = 4) = 0
           AND (SELECT count(*) FROM parts WHERE partial_state IS NOT NULL) > 0;
        "#
    ));
    assert_eq!(
        out.trim(),
        "true",
        "partitioned categorical ground-area result differs from the single scan"
    );
}

#[test]
#[ignore = "requires DuckDB CLI and a built cdylib (cargo build --lib)"]
fn real_sql_partitioned_ground_area_merges_to_the_single_scan() {
    use helpers::{write_geotiff, Crs, Layout};
    let duckdb = DuckDbHarness::new();
    let sf = Crs::Geographic {
        lon: -122.45,
        lat: 37.80,
        pixel_deg: 0.0005,
    };
    let tif = duckdb.path("partition-ground-area.tif");
    write_geotiff(
        &tif,
        (160, 120),
        Layout::Tiles(32, 32),
        sf,
        "-9999",
        |c, r| ((c * 7 + r * 3) % 50) as f32 + 1.0,
    );
    let path = quoted(&tif);
    let specs: Vec<String> = duckdb
        .query(&format!(
            "SELECT spec FROM h3_raster_plan_partitions({path}, target_chunks := 4) \
             ORDER BY partition_index"
        ))
        .lines()
        .map(|l| l.trim().trim_matches('"').replace("\"\"", "\""))
        .filter(|l| !l.is_empty())
        .collect();
    assert!(
        specs.len() > 1,
        "expected several partitions, got {specs:?}"
    );
    let stats = [
        "pixel_count",
        "retained_area_m2",
        "area_weighted_sum",
        "area_weighted_mean",
    ];
    let cols = stats.join(", ");
    let fields = stats
        .iter()
        .map(|c| format!("cell.{c} AS {c}"))
        .collect::<Vec<_>>()
        .join(", ");
    // Partial states merge in another order than the single scan: compare relatively.
    let close = stats
        .iter()
        .map(|c| format!("abs(p.{c} - s.{c}) <= 1e-9 * greatest(abs(s.{c}), 1)"))
        .collect::<Vec<_>>()
        .join(" AND ");
    for (filters, geom) in [
        ("", ""),
        (", min_count := 3, min_mean := 20", ", geom := true"),
    ] {
        let parts = specs
            .iter()
            .map(|s| {
                format!(
                    "SELECT * FROM h3_raster_continuous({path}, resolutions := '8,9', ground_area := true, \
                     partition := '{s}'{filters}{geom})"
                )
            })
            .collect::<Vec<_>>()
            .join(" UNION ALL ");
        // The merge aggregate applies no filters: apply the scan's to merged cells.
        let filter = if filters.is_empty() {
            String::new()
        } else {
            "WHERE cell.pixel_count >= 3 AND cell.area_weighted_mean >= 20".into()
        };
        let merged = format!(
            "SELECT resolution, h3_index, h3_merge_ground_area_partials(partial_state) AS cell \
             FROM ({parts}) WHERE partial_state IS NOT NULL GROUP BY ALL"
        );
        let out = duckdb.query(&format!(
            r#"
            WITH parts AS ({parts}),
            merged AS (SELECT * FROM ({merged}) {filter}),
            p AS (
                SELECT resolution, h3_index, {cols} FROM parts WHERE partial_state IS NULL
                UNION ALL
                SELECT resolution, h3_index, {fields} FROM merged),
            s AS (SELECT resolution, h3_index, {cols}
                  FROM h3_raster_continuous({path}, resolutions := '8,9', ground_area := true,
                                            transfer := 'assign_centers'{filters}))
            SELECT (SELECT count(*) FROM p) = (SELECT count(*) FROM s)
               AND (SELECT count(DISTINCT (resolution, h3_index)) FROM p) = (SELECT count(*) FROM s)
               AND (SELECT count(*) FROM p JOIN s USING (resolution, h3_index) WHERE {close})
                   = (SELECT count(*) FROM s)
               AND (SELECT count(*) FROM parts WHERE partial_state IS NOT NULL) > 0;
            "#
        ));
        assert_eq!(
            out.trim(),
            "true",
            "filters {filters:?}: partitioned ground-area result differs from the single scan"
        );
    }
    // With the scan's `decimals` as the merge's second argument, boundary cells are
    // rounded as the scan rounds interior ones, so every row matches the single scan.
    let parts = specs
        .iter()
        .map(|s| {
            format!(
                "SELECT * FROM h3_raster_continuous({path}, resolutions := '8,9', ground_area := true, \
                 partition := '{s}', decimals := 0)"
            )
        })
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    let merged = |args: &str| {
        format!(
            "SELECT resolution, h3_index, h3_merge_ground_area_partials({args}) AS cell \
             FROM parts WHERE partial_state IS NOT NULL GROUP BY ALL"
        )
    };
    let out = duckdb.query(&format!(
        r#"
        WITH parts AS ({parts}),
        p AS (
            SELECT resolution, h3_index, {cols} FROM parts WHERE partial_state IS NULL
            UNION ALL
            SELECT resolution, h3_index, {fields} FROM ({rounded})),
        raw AS (SELECT cell.area_weighted_mean AS m FROM ({unrounded})),
        s AS (SELECT resolution, h3_index, {cols}
              FROM h3_raster_continuous({path}, resolutions := '8,9', ground_area := true,
                                        transfer := 'assign_centers', decimals := 0))
        SELECT (SELECT count(*) FROM p) = (SELECT count(*) FROM s)
           AND (SELECT count(*) FROM p JOIN s USING (resolution, h3_index) WHERE {close})
               = (SELECT count(*) FROM s)
           AND (SELECT count(*) FROM p WHERE area_weighted_mean <> round(area_weighted_mean)
                                          OR retained_area_m2 <> round(retained_area_m2)) = 0
           AND (SELECT count(*) FROM raw WHERE m <> round(m)) > 0;
        "#,
        rounded = merged("partial_state, 0"),
        unrounded = merged("partial_state"),
    ));
    assert_eq!(
        out.trim(),
        "true",
        "merged rows are not rounded as the single scan with decimals := 0"
    );
    // Rows of one cell must agree on `decimals`; NULL (no rounding) differs from a number.
    for d in [
        "row_number() OVER () % 2",
        "CASE WHEN row_number() OVER () % 2 = 0 THEN 0 END",
    ] {
        let err = try_query_cli(
            &duckdb.cli,
            &format!(
                "LOAD {ext}; SELECT h3_merge_ground_area_partials(partial_state, d) FROM \
                 (SELECT partial_state, {d} AS d FROM ({parts}) \
                  WHERE partial_state IS NOT NULL)",
                ext = quoted(&duckdb.extension),
            ),
        )
        .unwrap_err();
        assert!(err.contains("decimals must be the same"), "{d}: {err}");
    }
    // Only the selected columns (and COUNT(*)) still work on a partitioned scan.
    let spec = &specs[0];
    let total: usize = duckdb
        .query(&format!(
            "SELECT count(*) FROM h3_raster_continuous({path}, resolutions := '8', ground_area := true, \
             partition := '{spec}')"
        ))
        .trim()
        .parse()
        .unwrap();
    let selected = duckdb.query(&format!(
        "SELECT count(*), count(partial_state), count(pixel_count) FROM h3_raster_continuous({path}, \
         resolutions := '8', ground_area := true, partition := '{spec}')"
    ));
    let counts: Vec<usize> = selected
        .trim()
        .split(',')
        .map(|v| v.parse().unwrap())
        .collect();
    assert_eq!(counts[0], total);
    assert_eq!(counts[2], total);
    assert!(counts[1] > 0 && counts[1] < total, "{counts:?}");

    let ext = quoted(&duckdb.extension);
    let err = try_query_cli(
        &duckdb.cli,
        &format!(
            "LOAD {ext}; SELECT * FROM h3_raster_continuous({path}, ground_area := true, \
             transfer := 'overlay', partition := '{spec}')"
        ),
    )
    .unwrap_err();
    assert!(err.contains("center assignment"), "{err}");
    // A continuous state is not a ground-area state.
    let err = try_query_cli(
        &duckdb.cli,
        &format!(
            "LOAD {ext}; SELECT h3_merge_ground_area_partials(partial_state) FROM \
             h3_raster_continuous_aggregate({path}, partition := '{spec}') \
             WHERE partial_state IS NOT NULL"
        ),
    )
    .unwrap_err();
    assert!(!err.is_empty());
    assert_eq!(
        duckdb
            .query("SELECT h3_merge_ground_area_partials(NULL::BLOB) IS NULL")
            .trim(),
        "true"
    );
}

fn try_query_cli(cli: &str, sql: &str) -> Result<String, String> {
    let result = Command::new(cli)
        .args(["-unsigned", "-batch", "-csv", "-noheader", "-c", sql])
        .output()
        .expect("run DuckDB CLI");
    let stderr = String::from_utf8_lossy(&result.stderr).into_owned();
    if result.status.success() && !stderr.contains("Error:") {
        Ok(String::from_utf8(result.stdout).unwrap())
    } else {
        Err(format!(
            "{}{stderr}",
            String::from_utf8_lossy(&result.stdout)
        ))
    }
}

/// Coverage for the v1.5.6 C extension API build: session options, DuckDB
/// file-system raster reads, COPY output, and bind-time constant folding.
/// Runs only when the packaged library is the v1.5.6 build (signalled by
/// `DUCKDB_VERSION=v1.5.6`, the packaged C API version).
#[test]
#[ignore = "requires DuckDB CLI 2.0 and the v1.5.6-API cdylib"]
fn real_sql_v156_features() {
    if std::env::var("DUCKDB_VERSION").as_deref() != Ok("v1.5.6") {
        eprintln!("skipping: packaged library is not the v1.5.6-API build");
        return;
    }
    let duckdb = DuckDbHarness::new();

    // Session configuration options: SET + current_setting round-trip, and
    // a raster read routed through DuckDB's file system (local file here;
    // the same path covers httpfs/S3 secrets).
    let (_file, tif) = helpers::TestGeoTiffBuilder::new(24, 24)
        .with_geokeys(false)
        .create_constant_tempfile(42.0_f32);
    let parquet = duckdb.path("fs_export.parquet");
    let sql = format!(
        r#"
        SET dggs_stream_use_duckdb_fs = true;
        SET dggs_stream_workers = 2;
        SET dggs_stream_fetch_workers = 4;
        SET dggs_stream_decode_budget_mb = 8;
        SELECT current_setting('dggs_stream_use_duckdb_fs')::BOOLEAN = true
            AND current_setting('dggs_stream_workers')::INTEGER = 2
            AND current_setting('dggs_stream_fetch_workers')::INTEGER = 4
            AND current_setting('dggs_stream_decode_budget_mb')::INTEGER = 8;
        SELECT status = 'SUCCESS' AND total_cells > 0
        FROM h3_raster_to_parquet({tif}, {parquet}, crs := 'EPSG:4326',
            resolutions := '7');
    "#,
        tif = quoted(&tif),
        parquet = quoted(&parquet)
    );
    assert_eq!(
        duckdb.query(&sql).lines().collect::<Vec<_>>(),
        vec!["true"; 2]
    );

    // COPY ... (FORMAT pmtiles): H3 index in the first column, remaining
    // columns become feature properties, output through DuckDB's file system.
    // The destination already holds a larger file: COPY must truncate it, not
    // leave stale bytes after the new archive.
    let pmtiles = duckdb.path("copy_out.pmtiles");
    std::fs::write(&pmtiles, vec![0xAB_u8; 4 << 20]).unwrap();
    let sql = format!(
        r#"
        COPY (
            SELECT h3_cell::UBIGINT AS c, 4.5::DOUBLE AS mean, 7::INTEGER AS count
            -- 85283473fffffff (res 5, zoom 8) and its res-4 parent (zoom 7)
            FROM (VALUES (599686042433355775::BIGINT), (595182446027210751::BIGINT)) t(h3_cell)
        ) TO {pmtiles} (FORMAT pmtiles, min_zoom 7, max_zoom 9);
    "#,
        pmtiles = quoted(&pmtiles)
    );
    duckdb.query(&sql);
    let bytes = std::fs::read(&pmtiles).unwrap();
    assert_eq!(&bytes[..7], b"PMTiles");
    // PMTiles v3 header: tile data is the last section, at offset 56 with its
    // length at 64, so the archive must end exactly where the tile data ends.
    let le_u64 = |at: usize| u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
    assert_eq!(
        bytes.len() as u64,
        le_u64(56) + le_u64(64),
        "stale bytes left after the archive"
    );
    // Both cells survive the zoom filter, so the archive is not empty.
    assert!(le_u64(72) > 0, "no tiles written: {} addressed", le_u64(72));

    // A non-NULL value that is not an H3 cell fails the COPY instead of being
    // dropped silently.
    let err = try_query_cli(
        &duckdb.cli,
        &format!(
            "LOAD {}; COPY (SELECT 1::UBIGINT c, 2.0 v) TO {} (FORMAT pmtiles);",
            quoted(&duckdb.extension),
            quoted(&duckdb.path("invalid_cell.pmtiles"))
        ),
    )
    .unwrap_err();
    assert!(
        err.contains("not a valid H3 cell index"),
        "unexpected error: {err}"
    );

    // Unknown COPY option names are rejected, not silently ignored.
    let err = try_query_cli(
        &duckdb.cli,
        &format!(
            "LOAD {}; COPY (SELECT 1::UBIGINT c, 2.0 v) TO {} (FORMAT pmtiles, bogus_opt 1);",
            quoted(&duckdb.extension),
            quoted(&duckdb.path("never.pmtiles"))
        ),
    )
    .unwrap_err();
    assert!(err.contains("BOGUS_OPT"), "unexpected error: {err}");

    // Bind-time folding: invalid constant resolution / mode fail at plan time.
    for (args, needle) in [
        ("from_hex('00'), 99", "outside 0..=15"),
        (
            "from_hex('00'), 8, 'no_such_mode'",
            "unknown containment mode",
        ),
    ] {
        let err = try_query_cli(
            &duckdb.cli,
            &format!(
                "LOAD {}; SELECT h3_polygon_to_cells({args});",
                quoted(&duckdb.extension)
            ),
        )
        .unwrap_err();
        assert!(err.contains(needle), "missing {needle} in: {err}");
    }

    // Bounded memory: ~23k res-9 cells with a 1 MiB budget spill several
    // sorted runs, and the merged archive matches the unspilled one byte for
    // byte. Spill files go to DuckDB's temp_directory, which only the
    // spilling COPY creates (as DuckDB itself does).
    let polygon = "010300000001000000050000000000000000a05ec00000000000c042400000000000805ec0\
                   0000000000c042400000000000805ec000000000000043400000000000a05ec0000000000000\
                   43400000000000a05ec00000000000c04240";
    let spill_dir = duckdb.path("duckdb_spill");
    let unspilled = duckdb.path("unspilled.pmtiles");
    let spilled = duckdb.path("spilled.pmtiles");
    let cells = format!(
        "SELECT cell, 'cell-' || cell::VARCHAR AS name, (cell % 1000)::DOUBLE AS v \
         FROM (SELECT unnest(h3_polygon_to_cells(from_hex('{polygon}'), 9)) AS cell)"
    );
    duckdb.query(&format!(
        r#"
        SET temp_directory = {spill_dir};
        COPY ({cells}) TO {unspilled} (FORMAT pmtiles);
    "#,
        spill_dir = quoted(&spill_dir),
        unspilled = quoted(&unspilled),
    ));
    assert!(
        !spill_dir.exists(),
        "a COPY that fits in memory created temp_directory"
    );
    let spill = || {
        duckdb.query(&format!(
            "SET temp_directory = {spill_dir}; \
             COPY ({cells}) TO {spilled} (FORMAT pmtiles, memory_budget_mb 1);",
            spill_dir = quoted(&spill_dir),
            spilled = quoted(&spilled),
        ));
        std::fs::read(&spilled).unwrap()
    };
    let unspilled_bytes = std::fs::read(&unspilled).unwrap();
    let spilled_bytes = spill();
    assert_eq!(&spilled_bytes[..7], b"PMTiles");
    if spilled_bytes != unspilled_bytes {
        // Seen once, on osx_amd64 under Rosetta, and not reproduced elsewhere: report what
        // differs, and which archive a second spilling export agrees with.
        let again = spill();
        panic!(
            "spilled archive ({} bytes) differs from unspilled ({} bytes): {}\n\
             a second spilled export equals the first: {}, the unspilled one: {}",
            spilled_bytes.len(),
            unspilled_bytes.len(),
            archive_difference(&spilled_bytes, &unspilled_bytes),
            again == spilled_bytes,
            again == unspilled_bytes,
        );
    }
    assert!(
        spill_dir.is_dir(),
        "COPY did not use temp_directory {}",
        spill_dir.display()
    );

    // MEMORY_BUDGET_MB must be a positive integer.
    let err = try_query_cli(
        &duckdb.cli,
        &format!(
            "LOAD {}; COPY (SELECT 599686042433355775::UBIGINT c) TO {} (FORMAT pmtiles, memory_budget_mb 0);",
            quoted(&duckdb.extension),
            quoted(&duckdb.path("zero_budget.pmtiles"))
        ),
    )
    .unwrap_err();
    assert!(err.contains("MEMORY_BUDGET_MB"), "unexpected error: {err}");

    // Native GEOMETRY return type on the v1.5.6 build (no BLOB/alias fallback).
    let out = duckdb.query("SELECT typeof(h3_cell_to_geometry(599686042433355775::UBIGINT));");
    assert_eq!(out.trim(), "GEOMETRY");
}

#[test]
#[ignore = "requires DuckDB CLI and a built cdylib (cargo build --lib)"]
fn invalid_option_names_are_bind_errors_in_all_raster_entry_points() {
    let duckdb = DuckDbHarness::new();
    let (_file, tif) = helpers::TestGeoTiffBuilder::new(4, 4).create_constant_tempfile(42.0_f32);
    let source = quoted(&tif);
    let parquet = quoted(&duckdb.path("invalid.parquet"));
    let pmtiles = quoted(&duckdb.path("invalid.pmtiles"));
    for (option, value) in [("sampling", "rgsss"), ("overlap_rule", "avrage")] {
        let option_sql = format!("{option} := '{value}'");
        let queries = [
            format!("SELECT * FROM h3_raster_continuous_aggregate({source}, {option_sql})"),
            format!("SELECT * FROM h3_raster_categorical_aggregate({source}, {option_sql})"),
            format!("SELECT * FROM h3_raster_to_parquet({source}, {parquet}, {option_sql})"),
            format!("SELECT * FROM h3_raster_to_pmtiles({source}, {pmtiles}, {option_sql})"),
        ];
        for sql in queries {
            // The DuckDB CLI can exit 0 after a failed statement, so detect the
            // failure from stderr as the other negative-path tests do.
            let error = try_query_cli(
                &duckdb.cli,
                &format!("LOAD {}; {sql}", quoted(&duckdb.extension)),
            )
            .expect_err(&format!("{sql} unexpectedly succeeded"));
            assert!(
                error.contains(&format!("Invalid {option}")),
                "{sql}: {error}"
            );
            assert!(error.contains(value), "{sql}: {error}");
        }
    }
    assert!(!duckdb.path("invalid.parquet").exists());
    assert!(!duckdb.path("invalid.pmtiles").exists());
}

#[test]
#[ignore = "requires DuckDB CLI and a built extension"]
fn real_sql_multiband_parquet_all_grids() {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let db = DuckDbHarness::new();
    let fixtures =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("crates/dggs-stream-core/tests/fixtures");
    for layout in ["planar", "interleaved"] {
        let src = quoted(&fixtures.join(format!("multiband-12-{layout}.tif")));
        for (grid, res) in [("h3", 10), ("a5", 16), ("s2", 16), ("healpix", 15)] {
            let path = db.path(&format!("{layout}-{grid}.parquet"));
            let out = quoted(&path);
            let opts = format!("bands := '3,1', resolution := {res}, workers := 1");
            let status = db.query(&format!("SELECT status FROM {grid}_raster_to_parquet({src}, {out}, {opts}, geoparquet := true, compression := 'zstd', row_group_size := 8) WHERE total_cells > 0 AND cells_per_sec >= 0"));
            assert_eq!(status, "SUCCESS");
            let file = SerializedFileReader::new(std::fs::File::open(&path).unwrap()).unwrap();
            let metadata = file.metadata();
            assert!(metadata.num_row_groups() > 1);
            let group = metadata.row_group(0);
            assert_eq!(group.num_rows(), 8);
            assert!(matches!(
                group.column(0).compression(),
                parquet::basic::Compression::ZSTD(_)
            ));
            let geo = metadata
                .file_metadata()
                .key_value_metadata()
                .unwrap()
                .iter()
                .find(|kv| kv.key == "geo")
                .unwrap();
            let geo: serde_json::Value = serde_json::from_str(geo.value.as_ref().unwrap()).unwrap();
            assert_eq!(geo["primary_column"], "wkb");
            assert_eq!(geo["columns"]["wkb"]["crs"]["id"]["code"], "CRS84");
            let diff = db.query(&format!(
                "SET enable_geoparquet_conversion = false;
                 WITH expected AS (SELECT * FROM {grid}_raster_continuous({src}, {opts}, geom := false)),
                 actual AS (SELECT * FROM read_parquet({out}))
                 SELECT (SELECT count(*) FROM (FROM expected EXCEPT ALL FROM actual)) +
                        (SELECT count(*) FROM (FROM actual EXCEPT ALL FROM expected))"
            ));
            assert_eq!(diff, "0", "{layout} {grid}");
        }
    }
}

#[test]
#[ignore = "requires DuckDB CLI and a built extension"]
fn real_sql_multiband_parquet_selectors() {
    let db = DuckDbHarness::new();
    let src = quoted(
        &Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("crates/dggs-stream-core/tests/fixtures/multiband-12-planar.tif"),
    );
    let path = db.path("all.parquet");
    let out = quoted(&path);
    for invalid in [
        "bands := '3,3'",
        "bands := '13'",
        "bands := '3,1', band := 1",
        "bands := 'all', categorical := true",
    ] {
        let sql = format!(
            "LOAD {}; SELECT * FROM s2_raster_to_parquet({src}, {out}, {invalid})",
            quoted(&db.extension)
        );
        assert!(try_query_cli(&db.cli, &sql).is_err());
        assert!(!path.exists());
    }
    assert_eq!(db.query(&format!("SELECT status FROM h3_raster_to_parquet({src}, {out}, grid := 's2', bands := 'all', compact := true, resolution := 16)")), "SUCCESS");
    let names = db.query(&format!(
        "SELECT column_name FROM (DESCRIBE SELECT * FROM read_parquet({out}))"
    ));
    assert!(names.lines().any(|n| n == "s2_index"));
    assert!(names.lines().any(|n| n == "band_12_mean"));
    assert!(!names.lines().any(|n| n == "s2_hex"));
}

#[test]
#[ignore = "requires DuckDB CLI and a built extension"]
fn real_sql_ground_area_matches_core_on_all_grids() {
    use dggs_stream_core::aggregator::multi_horizon::{
        area_continuous::scan_ground_area, MultiResolutionConfig, QuantileTarget,
    };
    use dggs_stream_core::columnar::ground_area::{
        GroundAreaBatchReader, GROUND_AREA_QUANTILE_OFFSET,
    };
    use dggs_stream_core::columnar::ColumnArray;
    use dggs_stream_core::grid::GridKind;
    use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
    use dggs_stream_core::raster::mosaic::MosaicReader;
    use dggs_stream_core::transfer::TransferMode;
    use std::collections::HashMap;
    use std::sync::Arc;

    let engine = DuckDbHarness::new();
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("crates/dggs-stream-core/tests/fixtures/internal-mask.tif");
    for (grid, resolution) in [
        (GridKind::H3, 10),
        (GridKind::A5, 15),
        (GridKind::S2, 15),
        (GridKind::Healpix, 15),
    ] {
        for overlay in [false, true] {
            let mut config = MultiResolutionConfig::single(resolution).with_grid(grid);
            let raster = GeoTiffStreamReader::open(&path).unwrap();
            let mut expected = HashMap::new();
            let mode = if overlay {
                config.transfer = TransferMode::OVERLAY;
                config.valid_coverage_threshold = Some(0.5);
                for row in
                    dggs_stream_core::transfer::scan_ground_area_overlay(raster, &config).unwrap()
                {
                    let (_, id, a) = row.unwrap();
                    expected.insert(id, a);
                }
                ", transfer := 'overlay', valid_coverage_threshold := 0.5"
            } else {
                let mut scan = scan_ground_area(raster, &config).unwrap();
                loop {
                    let rows = scan.fetch_next_batch(64).unwrap();
                    if rows.is_empty() {
                        break;
                    }
                    for r in rows {
                        expected.insert(r.cell_id, r.accumulator);
                    }
                }
                // `scan_ground_area` assigns pixel centers; the SQL default is `auto`.
                ", transfer := 'assign_centers'"
            };
            let table = format!(
                "{}_raster_continuous({}, resolution := {resolution}, ground_area := true{mode})",
                grid.as_str(),
                quoted(&path)
            );
            let count = expected.len();
            assert!(count > 1);
            assert_eq!(
                engine.query(&format!("SELECT count(*) FROM {table}")),
                count.to_string()
            );
            if overlay {
                let row = engine.query(&format!(
                    "SELECT {id}, pixel_count FROM {}_raster_continuous({}, resolution := {resolution}, ground_area := true{mode}, decimals := 0) ORDER BY pixel_count, {id} LIMIT 1",
                    grid.as_str(), quoted(&path), id = grid.index_column_name()
                ));
                let (id, value) = row.trim().split_once(',').unwrap();
                let want = expected[&id.parse::<u64>().unwrap()].pixel_count();
                assert!(want > 0.0 && want.fract() != 0.0, "{grid} {want}");
                assert_eq!(value.parse::<f64>().unwrap(), want);
            }
            let filtered = expected
                .values()
                .filter(|a| a.pixel_count() >= 2.0 && a.area_stats().mean() >= 10.0)
                .count();
            let filtered_sql = format!("SELECT count(*) FROM {}_raster_continuous({}, resolution := {resolution}, ground_area := true{mode}, min_count := 2, min_mean := 10)", grid.as_str(),quoted(&path));
            assert_eq!(engine.query(&filtered_sql), filtered.to_string());
            let sql = format!("SELECT area_weighted_mean, {id}, retained_area_m2, pixel_count, area_weighted_sum, {hex}, resolution, octet_length(wkb) FROM {table}",id=grid.index_column_name(),hex=grid.hex_column_name());
            for line in engine.query(&sql).lines() {
                let v: Vec<_> = line.split(',').collect();
                let id = v[1].parse::<u64>().unwrap();
                let a = expected
                    .remove(&id)
                    .expect("unexpected or duplicate SQL cell");
                // Center assignment depends only on pixel positions, so both sides agree
                // to rounding. Overlay clips pixels against cell boundaries computed
                // with the platform's libm; on osx_amd64 the extension runs under
                // Rosetta while this test binary runs natively, so boundary vertices
                // can differ in their last bits and clipping scales that to about
                // 1e-12 of a statistic. A different algorithm would differ by far more.
                let tolerance = if overlay { 1e-9 } else { 1e-12 };
                for (actual, want) in [
                    (v[0], a.area_stats().mean()),
                    (v[2], a.retained_area_m2()),
                    (v[3], a.pixel_count()),
                    (v[4], a.area_weighted_sum()),
                ] {
                    assert!(
                        (actual.parse::<f64>().unwrap() - want).abs()
                            <= tolerance * want.abs().max(1.0),
                        "{grid} {id} overlay={overlay} {actual} vs {want}"
                    );
                }
                assert_eq!(v[5], format!("{id:x}"));
                assert_eq!(v[6], resolution.to_string());
                assert!(v[7].parse::<usize>().unwrap() > 0);
            }
            assert!(expected.is_empty());
        }
    }
    // Area-weighted medians agree with core for both assignments.
    for (transfer, mode) in [
        ("assign_centers", TransferMode::AssignCenters),
        ("overlay", TransferMode::OVERLAY),
    ] {
        let mut config = MultiResolutionConfig::single(10);
        config.transfer = mode;
        config.quantiles = QuantileTarget::parse_list("p50").unwrap();
        let mut expected = HashMap::new();
        let raster = GeoTiffStreamReader::open(&path).unwrap();
        let mosaic = MosaicReader::from_single_reader(raster, None, None).unwrap();
        for batch in GroundAreaBatchReader::open_mosaic(
            Arc::new(mosaic),
            &config,
            vec![0, GROUND_AREA_QUANTILE_OFFSET],
            256,
            None,
        )
        .unwrap()
        {
            let batch = batch.unwrap();
            let (
                ColumnArray::UInt64 { values: ids, .. },
                ColumnArray::Float64 {
                    values: medians, ..
                },
            ) = (&batch.columns[0], &batch.columns[1])
            else {
                panic!("unexpected column types");
            };
            expected.extend(ids.iter().copied().zip(medians.iter().copied()));
        }
        let rows = engine.query(&format!(
            "SELECT h3_index, p50 FROM h3_raster_continuous_aggregate({}, resolution := 10, ground_area := true, transfer := '{transfer}', quantiles := 'p50')",
            quoted(&path)
        ));
        assert!(expected.len() > 1);
        assert_eq!(rows.lines().count(), expected.len());
        for line in rows.lines() {
            let (id, median) = line.split_once(',').unwrap();
            let want = expected[&id.parse::<u64>().unwrap()];
            let got = median.parse::<f64>().unwrap();
            assert!(
                (got - want).abs() <= 1e-9 * want.abs().max(1.0),
                "{transfer} {id} {got} vs {want}"
            );
        }
    }
    for options in [
        "bands := '1'",
        "transfer := 'overlay', mass_preserve := true",
        "transfer := 'overlay', overlay_weighted := false",
        "transfer := 'interpolate'",
        "nodata_policy := 'emit'",
    ] {
        let sql = format!(
            "LOAD {}; SELECT * FROM h3_raster_continuous_aggregate({}, ground_area := true, {options})",
            quoted(&engine.extension),
            quoted(&path)
        );
        assert!(try_query_cli(&engine.cli, &sql).is_err(), "{options}");
    }
}

#[test]
#[ignore = "requires DuckDB CLI and a built cdylib (cargo build --lib)"]
fn real_sql_raster_to_cells_matches_the_grid_and_kind_specific_functions() {
    let duckdb = DuckDbHarness::new();
    let (_float_file, dem) = helpers::TestGeoTiffBuilder::new(24, 24)
        .with_geokeys(false)
        .create_constant_tempfile(42.0_f32);
    let (_class_file, classes) = helpers::TestGeoTiffBuilder::new(24, 24)
        .with_geokeys(false)
        .create_constant_tempfile(7_u8);
    let parquet = duckdb.path("values.parquet");
    let sql = format!(
        r#"
        SELECT NOT EXISTS (
            SELECT * FROM raster_to_cells({dem}, resolution := 8, crs := 'EPSG:4326', geom := false)
            EXCEPT SELECT * FROM h3_raster_continuous_aggregate({dem}, resolution := 8,
                crs := 'EPSG:4326', geom := false));
        SELECT NOT EXISTS (
            SELECT * FROM raster_to_cells({dem}, resolution := 10, grid := 's2', crs := 'EPSG:4326', geom := false)
            EXCEPT SELECT * FROM s2_raster_continuous_aggregate({dem}, resolution := 10,
                crs := 'EPSG:4326', geom := false));
        SELECT NOT EXISTS (
            SELECT * FROM raster_to_cells({classes}, resolution := 8, kind := 'categorical',
                crs := 'EPSG:4326', geom := false)
            EXCEPT SELECT * FROM h3_raster_categorical_aggregate({classes}, resolution := 8,
                crs := 'EPSG:4326', geom := false));
        SELECT bool_and(category = 7)
        FROM raster_to_cells({classes}, resolution := 8, kind := 'Categorical', format := 'long',
            crs := 'EPSG:4326');
        SELECT bool_and(abs(mean - 42) < 1e-9)
        FROM raster_to_cells({dem}, resolution := 8, kind := 'auto', crs := 'EPSG:4326',
            transfer := 'assign_centers', aggregation_budget_mb := 64);
        SELECT status = 'SUCCESS'
        FROM h3_raster_to_parquet({classes}, {parquet}, crs := 'EPSG:4326', resolution := 8,
            kind := 'categorical');
        SELECT bool_and(majority_class = 7) FROM read_parquet({parquet});
        "#,
        dem = quoted(&dem),
        classes = quoted(&classes),
        parquet = quoted(&parquet),
    );
    assert_eq!(
        duckdb.query(&sql).lines().collect::<Vec<_>>(),
        ["true"; 7],
        "{sql}"
    );

    let refused = |options: &str, tif: &Path, needle: &str| {
        let sql = format!(
            "LOAD {}; SELECT * FROM raster_to_cells({}, resolution := 8, crs := 'EPSG:4326', {options})",
            quoted(&duckdb.extension),
            quoted(tif)
        );
        let err = try_query_cli(&duckdb.cli, &sql).unwrap_err();
        assert!(err.contains(needle), "{options}: {err}");
    };
    refused(
        "kind := 'classes'",
        &dem,
        "'continuous', 'categorical' or 'auto'",
    );
    refused(
        "remap := '7=1'",
        &dem,
        "remap applies only to kind = 'categorical'",
    );
    refused(
        "kind := 'categorical', quantiles := 'p50'",
        &classes,
        "quantiles applies only to kind = 'continuous'",
    );
    refused("kind := 'auto'", &classes, "no color palette");
    refused(
        "transfer := 'overlay', aggregation_budget_mb := 64",
        &dem,
        "aggregation_budget_mb applies only",
    );
    let sql = format!(
        "LOAD {}; SELECT * FROM h3_raster_to_parquet({}, {}, crs := 'EPSG:4326', \
         categorical := true, kind := 'continuous')",
        quoted(&duckdb.extension),
        quoted(&classes),
        quoted(&parquet)
    );
    let err = try_query_cli(&duckdb.cli, &sql).unwrap_err();
    assert!(err.contains("contradicts"), "{err}");
}

/// Lists reach the extension as the text DuckDB casts them to, NULL counts as not passed,
/// and a filter or resolution that cannot be used fails the query and the exports.
#[test]
#[ignore = "requires DuckDB CLI and a built cdylib (cargo build --lib)"]
fn real_sql_filters_and_resolutions_are_applied_or_refused() {
    use helpers::{write_geotiff, Crs, Layout};
    let duckdb = DuckDbHarness::new();
    let tif = duckdb.path("half-empty.tif");
    write_geotiff(
        &tif,
        (160, 120),
        Layout::Tiles(32, 32),
        Crs::Geographic {
            lon: -122.45,
            lat: 37.80,
            pixel_deg: 0.0005,
        },
        "-9999",
        |c, r| if c < 80 { -9999.0 } else { (c + r) as f32 },
    );
    let tif = quoted(&tif);
    let bbox = "-122.40,37.76,-122.38,37.78";
    let count = |args: &str| -> u64 {
        duckdb
            .query(&format!(
                "SELECT count(*) FROM h3_raster_continuous_aggregate({tif}, geom := false, {args})"
            ))
            .trim()
            .parse()
            .unwrap()
    };
    let whole = count("resolution := 9");
    let filtered = count(&format!("resolution := 9, bbox := '{bbox}'"));
    assert!(filtered > 0 && filtered < whole);
    assert_eq!(
        count(&format!("resolution := 9, bbox := [{bbox}]")),
        filtered
    );
    assert_eq!(
        count("resolution := 9, bbox := NULL, min_lon := NULL"),
        whole
    );
    assert_eq!(
        count("resolutions := [7, 9]"),
        count("resolutions := '7,9'")
    );

    for function in ["h3_raster_to_parquet", "h3_raster_to_pmtiles"] {
        let out = quoted(&duckdb.path(function));
        let cells = duckdb.query(&format!(
            "SELECT total_cells FROM {function}({tif}, {out}, resolution := 9, bbox := [{bbox}])"
        ));
        assert_eq!(cells.trim(), filtered.to_string(), "{function}");
    }

    let refused = duckdb.path("refused");
    for (args, expected) in [
        ("bbox := [-122.40, 37.76]", "Invalid bbox"),
        ("min_lon := -122.40, max_lon := -122.38", "passed together"),
        ("h3_cell := -5", "Invalid h3_cell -5"),
        ("resolution := 99", "Invalid resolution 99"),
        ("min_resolution := 3", "passed together"),
        ("band := 0", "Invalid band 0"),
    ] {
        for call in [
            format!("h3_raster_continuous_aggregate({tif}, {args})"),
            format!("h3_raster_categorical_aggregate({tif}, {args})"),
            format!("h3_raster_to_parquet({tif}, {}, {args})", quoted(&refused)),
            format!("h3_raster_to_pmtiles({tif}, {}, {args})", quoted(&refused)),
        ] {
            let sql = format!("LOAD {}; SELECT * FROM {call}", quoted(&duckdb.extension));
            let error = try_query_cli(&duckdb.cli, &sql).expect_err(&call);
            assert!(error.contains(expected), "{call}: {error}");
        }
    }
    assert!(!refused.exists());

    // Cells without data have NULL statistics, in a scan and merged from partial states.
    let emit = "resolution := 9, geom := false, nodata_policy := 'emit', \
                transfer := 'assign_centers'";
    let nulls = duckdb.query(&format!(
        "SELECT count(*) FILTER (count = 0) > 0 AND isfinite(avg(stddev)) AND isfinite(avg(p50)) \
                AND count(*) FILTER (stddev IS NULL AND p50 IS NULL) = count(*) FILTER (count = 0) \
         FROM h3_raster_continuous_aggregate({tif}, {emit}, quantiles := 'p50')"
    ));
    assert_eq!(nulls.trim(), "true");
    let specs = duckdb.query(&format!(
        "SELECT replace(spec, '\"', '~') \
         FROM h3_raster_plan_partitions({tif}, target_chunks := 4)"
    ));
    let parts: Vec<String> = specs
        .lines()
        .map(|spec| {
            let spec = spec.trim().trim_matches('"').replace('~', "\"");
            format!(
                "SELECT h3_index, partial_state \
                 FROM h3_raster_continuous_aggregate({tif}, {emit}, partition := '{spec}')"
            )
        })
        .collect();
    assert!(parts.len() > 1, "{specs}");
    let merged = duckdb.query(&format!(
        "SELECT count(*) FILTER (st.count = 0) > 0 AND isfinite(avg(st.stddev)) \
                AND count(*) FILTER (st.count = 0 AND st.stddev IS NULL AND st.mean IS NULL \
                                     AND st.min IS NULL AND st.max IS NULL) \
                    = count(*) FILTER (st.count = 0) \
         FROM (SELECT h3_merge_partials(partial_state) st FROM ({}) \
               WHERE partial_state IS NOT NULL GROUP BY h3_index)",
        parts.join(" UNION ALL ")
    ));
    assert_eq!(merged.trim(), "true");
}

#[test]
#[ignore = "requires DuckDB CLI and a built cdylib (cargo build --lib)"]
fn real_sql_resolution_is_named_and_chunk_size_is_ignored() {
    let duckdb = DuckDbHarness::new();
    let (_file, dem) = helpers::TestGeoTiffBuilder::new(24, 24)
        .with_geokeys(false)
        .create_constant_tempfile(42.0_f32);
    // chunk_size is deprecated but still accepted, and changes nothing.
    let sql = format!(
        r#"
        SELECT NOT EXISTS (
            SELECT * FROM h3_raster_continuous_aggregate({dem}, resolution := 8,
                crs := 'EPSG:4326', geom := false)
            EXCEPT SELECT * FROM h3_raster_continuous_aggregate({dem}, resolution := 8,
                crs := 'EPSG:4326', geom := false, chunk_size := 64));
        SELECT count(*) > 0 FROM raster_to_cells({dem}, resolution := 8, crs := 'EPSG:4326',
            geom := false, chunk_size := 64);
    "#,
        dem = quoted(&dem)
    );
    assert_eq!(
        duckdb.query(&sql).lines().collect::<Vec<_>>(),
        vec!["true"; 2]
    );
    // The resolution cannot be positional: the documentation must not show it.
    for function in ["h3_raster_continuous_aggregate", "raster_to_cells"] {
        let sql = format!(
            "LOAD {}; SELECT * FROM {function}({}, 8)",
            quoted(&duckdb.extension),
            quoted(&dem)
        );
        let err = try_query_cli(&duckdb.cli, &sql).unwrap_err();
        assert!(err.contains("No function matches"), "{function}: {err}");
    }
}

#[test]
#[ignore = "requires DuckDB CLI and a built cdylib (cargo build --lib)"]
fn real_sql_generic_cell_scalars_match_the_grid_prefixed_ones() {
    let duckdb = DuckDbHarness::new();
    let mut checks = Vec::new();
    for (grid, res) in [("h3", 9), ("a5", 12), ("s2", 14), ("healpix", 12)] {
        let cell = format!("{grid}_lonlat_to_cell(-122.42, 37.77, {res})");
        checks.push(format!(
            "SELECT lonlat_to_cell(-122.42, 37.77, {res}, '{grid}') = {cell}
                AND cell_to_lat({cell}, '{grid}') = {grid}_to_lat({cell})
                AND cell_to_lng({cell}, '{grid}') = {grid}_to_lng({cell})
                AND cell_resolution({cell}, '{grid}') = {res}
                AND cell_is_valid({cell}, '{grid}')
                AND cell_is_valid(cell_to_string({cell}, '{grid}'), '{grid}')
                AND string_to_cell(cell_to_string({cell}, '{grid}'), '{grid}') = {cell}
                AND cell_to_parent({cell}, 4, '{grid}') = {grid}_cell_to_parent({cell}, 4)
                AND cell_to_wkb({cell}, '{grid}') = {grid}_to_wkb({cell})
                AND polygon_to_cells(cell_to_wkb({cell}, '{grid}'), {res}, 'covers', '{grid}')
                    = {grid}_polygon_to_cells({grid}_to_wkb({cell}), {res}, 'covers');"
        ));
    }
    // Without a grid the generic names are H3, as in Python.
    checks.push(
        "SELECT cell_to_lat(lonlat_to_cell(-122.42, 37.77, 9)) = h3_to_lat(h3_lonlat_to_cell(-122.42, 37.77, 9))
            AND cell_resolution(lonlat_to_cell(-122.42, 37.77, 9)) = 9
            AND cell_to_lat(0::UBIGINT, NULL) IS NULL;"
            .to_string(),
    );
    assert_eq!(
        duckdb.query(&checks.concat()).lines().collect::<Vec<_>>(),
        ["true"; 5]
    );
    for (sql, needle) in [
        (
            "SELECT cell_to_lat(1::UBIGINT, 'hex')",
            "unknown grid 'hex'",
        ),
        (
            "SELECT cell_to_lat(c, g) FROM (VALUES (1::UBIGINT, 'h3'), (2::UBIGINT, 's2')) t(c, g)",
            "one call takes one grid",
        ),
    ] {
        let err = try_query_cli(
            &duckdb.cli,
            &format!("LOAD {}; {sql}", quoted(&duckdb.extension)),
        )
        .unwrap_err();
        assert!(err.contains(needle), "{sql}: {err}");
    }
}

/// A one-subgrid NTv2 file from Clarke 1866 to GRS80 over 0..2 degrees north
/// and east, shifting every point by `shift_seconds` north and west.
fn constant_ntv2_grid(shift_seconds: f32) -> Vec<u8> {
    let mut data = Vec::new();
    let mut record = |key: &str, value: [u8; 8]| {
        let mut k = [b' '; 8];
        k[..key.len()].copy_from_slice(key.as_bytes());
        data.extend_from_slice(&k);
        data.extend_from_slice(&value);
    };
    let int = |v: u32| {
        let mut b = [0; 8];
        b[..4].copy_from_slice(&v.to_le_bytes());
        b
    };
    let text = |s: &str| {
        let mut b = [b' '; 8];
        b[..s.len()].copy_from_slice(s.as_bytes());
        b
    };
    record("NUM_OREC", int(11));
    record("NUM_SREC", int(11));
    record("NUM_FILE", int(1));
    record("GS_TYPE", text("SECONDS"));
    record("VERSION", text("TEST"));
    record("SYSTEM_F", text("NAD27"));
    record("SYSTEM_T", text("NAD83"));
    for (key, value) in [
        ("MAJOR_F", 6378206.4),
        ("MINOR_F", 6356583.8),
        ("MAJOR_T", 6378137.0),
        ("MINOR_T", 6356752.314140356),
    ] {
        record(key, f64::to_le_bytes(value));
    }
    record("SUB_NAME", text("ALL"));
    record("PARENT", text("NONE"));
    record("CREATED", text("20261204"));
    record("UPDATED", text("20261204"));
    // Longitudes are positive west, in seconds.
    for (key, value) in [
        ("S_LAT", 0.0),
        ("N_LAT", 7200.0),
        ("E_LONG", -7200.0),
        ("W_LONG", 0.0),
        ("LAT_INC", 3600.0),
        ("LONG_INC", 3600.0),
    ] {
        record(key, f64::to_le_bytes(value));
    }
    record("GS_COUNT", int(9));
    for _ in 0..9 {
        for v in [shift_seconds, shift_seconds, 0.0, 0.0] {
            data.extend_from_slice(&v.to_le_bytes());
        }
    }
    data.extend_from_slice(b"END     ");
    data.extend_from_slice(&[0; 8]);
    data
}

/// With `dggs_stream_use_duckdb_fs`, a `+nadgrids` grid file is read through
/// DuckDB's file system like the raster, so `allowed_directories` governs it.
#[test]
#[ignore = "requires DuckDB CLI 2.0 and the v1.5.6-API cdylib"]
fn real_sql_v156_grid_files_follow_duckdb_file_access() {
    if std::env::var("DUCKDB_VERSION").as_deref() != Ok("v1.5.6") {
        eprintln!("skipping: packaged library is not the v1.5.6-API build");
        return;
    }
    let duckdb = DuckDbHarness::new();
    let rasters = duckdb.path("rasters");
    std::fs::create_dir(&rasters).unwrap();
    let tif = rasters.join("dem.tif");
    helpers::TestGeoTiffBuilder::new(20, 20)
        .origin(0.5, 1.5)
        .pixel_size(0.01)
        .with_geokeys(false)
        .write_f32_fn(&tif, |x, y| (x + 20 * y) as f32)
        .unwrap();
    let grid = constant_ntv2_grid(36.0);
    let inside = rasters.join("shift.gsb");
    std::fs::write(&inside, &grid).unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    let outside = elsewhere.path().join("shift.gsb");
    std::fs::write(&outside, &grid).unwrap();

    let scan = |settings: &str, crs: &str| {
        format!(
            "{settings} SELECT string_agg(h3_index::VARCHAR || ':' || count::VARCHAR || ':' \
             || sum::VARCHAR, ',' ORDER BY h3_index) \
             FROM h3_raster_continuous_aggregate({tif}, resolution := 9, crs := '{crs}', \
             strict_transforms := true);",
            tif = quoted(&tif)
        )
    };
    let gridded = |grid: &Path| {
        format!(
            "+proj=longlat +ellps=clrk66 +nadgrids={} +no_defs",
            grid.display()
        )
    };
    let local = duckdb.query(&scan("", &gridded(&inside)));
    assert!(!local.trim().is_empty());
    // The shift (0.01 degrees) moves pixels between res-9 cells.
    assert_ne!(
        local,
        duckdb.query(&scan("", "+proj=longlat +ellps=clrk66 +no_defs"))
    );
    let through_duckdb = "SET dggs_stream_use_duckdb_fs = true;";
    assert_eq!(
        duckdb.query(&scan(through_duckdb, &gridded(&inside))),
        local
    );
    assert_eq!(
        duckdb.query(&scan(through_duckdb, &gridded(&outside))),
        local
    );

    // Confined to the raster directory, DuckDB serves the grid beside the
    // raster and refuses the one outside it.
    let confined = format!(
        "{through_duckdb} SET allowed_directories = [{dir}]; SET enable_external_access = false;",
        dir = quoted(&rasters)
    );
    assert_eq!(duckdb.query(&scan(&confined, &gridded(&inside))), local);
    let load = format!("LOAD {};", quoted(&duckdb.extension));
    let err = try_query_cli(
        &duckdb.cli,
        &format!("{load} {}", scan(&confined, &gridded(&outside))),
    )
    .unwrap_err();
    assert!(
        err.contains("NTv2 grid file") && err.contains("raster's file system"),
        "unexpected error: {err}"
    );
}

#[test]
#[ignore = "requires DuckDB CLI and a built cdylib (cargo build --lib)"]
fn real_sql_point_functions_match_points_to_cells() {
    use dggs_stream::core::columnar::ColumnArray;
    use dggs_stream::core::grid::GridKind;
    use dggs_stream::core::points::{PointAggregator, PointKind, Points, PointsConfig};
    use std::collections::BTreeMap;

    let duckdb = DuckDbHarness::new();
    // Points around San Francisco with values, classes, weights and accuracy radii (some
    // missing, so those points sit at their coordinate).
    let n = 300;
    let lons: Vec<f64> = (0..n).map(|i| -122.45 + (i % 17) as f64 * 0.0009).collect();
    let lats: Vec<f64> = (0..n).map(|i| 37.78 + (i % 23) as f64 * 0.0007).collect();
    let values: Vec<f64> = (0..n).map(|i| (i * 7 % 50) as f64 * 0.5).collect();
    let classes: Vec<i64> = (0..n).map(|i| (i % 4) as i64 + 1).collect();
    let weights: Vec<f64> = (0..n).map(|i| 1.0 + (i % 3) as f64).collect();
    let accuracy: Vec<f64> = (0..n)
        .map(|i| {
            if i % 5 == 0 {
                f64::NAN
            } else {
                20.0 + (i % 7) as f64 * 15.0
            }
        })
        .collect();
    let rows: Vec<String> = (0..n)
        .map(|i| {
            let a = if accuracy[i].is_nan() {
                "NULL".to_string()
            } else {
                accuracy[i].to_string()
            };
            format!(
                "({}, {}, {}, {}, {}, {a})",
                lons[i], lats[i], values[i], classes[i], weights[i]
            )
        })
        .collect();
    let pts = format!(
        "(SELECT * FROM (VALUES {}) t(lon, lat, v, cls, w, acc))",
        rows.join(", ")
    );

    let core = |kind: PointKind| {
        let mut config = PointsConfig::new(GridKind::H3, vec![9]);
        config.kind = kind;
        let mut agg = PointAggregator::new(config).unwrap();
        agg.push(Points {
            lons: &lons,
            lats: &lats,
            values: (kind == PointKind::Continuous).then_some(&values[..]),
            classes: (kind == PointKind::Categorical).then_some(&classes[..]),
            weights: Some(&weights),
            accuracy: Some(&accuracy),
        })
        .unwrap();
        agg.finish(None).unwrap()
    };
    let column = |batch: &dggs_stream::core::columnar::RecordBatch, name: &str| -> Vec<f64> {
        match batch.column_by_name(name).unwrap() {
            ColumnArray::Float64 { values, .. } => values.clone(),
            ColumnArray::Int64 { values, .. } => values.iter().map(|&v| v as f64).collect(),
            ColumnArray::UInt64 { values, .. } => values.iter().map(|&v| v as f64).collect(),
            other => panic!("unexpected column type {:?}", other.data_type()),
        }
    };
    let continuous = core(PointKind::Continuous);
    let categorical = core(PointKind::Categorical);
    let cells = |batch: &dggs_stream::core::columnar::RecordBatch| -> Vec<u64> {
        match batch.column_by_name("h3_index").unwrap() {
            ColumnArray::UInt64 { values, .. } => values.clone(),
            other => panic!("unexpected cell column type {:?}", other.data_type()),
        }
    };
    let mut expected: BTreeMap<u64, [f64; 4]> = BTreeMap::new();
    for (k, cell) in cells(&continuous).into_iter().enumerate() {
        let e = expected.entry(cell).or_default();
        e[0] = column(&continuous, "count")[k];
        e[1] = column(&continuous, "mean")[k];
    }
    for (k, cell) in cells(&categorical).into_iter().enumerate() {
        let e = expected.entry(cell).or_default();
        e[2] = column(&categorical, "majority_class")[k];
        e[3] = column(&categorical, "total_count")[k];
    }

    // The same aggregation in SQL: unnest the shares, weight by fraction, group by cell.
    let out = duckdb.query(&format!(
        "SELECT cell, (st).count, (st).mean, (cs).majority_class, (cs).total_count \
         FROM (SELECT s.cell AS cell, point_stats(v, w * s.fraction) st, \
                      point_class_stats(cls, w * s.fraction) cs \
               FROM {pts}, UNNEST(point_shares(lon, lat, 9, acc)) AS u(s) \
               GROUP BY s.cell) ORDER BY 1"
    ));
    let got: Vec<(u64, Vec<f64>)> = out
        .lines()
        .map(|l| {
            let mut fields = l.split(',').map(str::trim);
            let cell = fields.next().unwrap().parse().unwrap();
            (cell, fields.map(|v| v.parse().unwrap()).collect())
        })
        .collect();
    assert_eq!(got.len(), expected.len(), "cells differ:\n{out}");
    for ((got_cell, row), (cell, e)) in got.iter().zip(&expected) {
        assert_eq!(got_cell, cell);
        for k in 0..4 {
            assert!(
                (row[k] - e[k]).abs() <= 1e-9 * e[k].abs().max(1.0),
                "cell {cell}: column {k} is {} in SQL, {} in core",
                row[k],
                e[k]
            );
        }
    }

    // Partial states merge with h3_merge_partials into the single aggregation.
    let merged = duckdb.query(&format!(
        "WITH p AS (SELECT s.cell, cls % 2 AS part, point_partial(v, w * s.fraction) ps \
                    FROM {pts}, UNNEST(point_shares(lon, lat, 9, acc)) AS u(s) GROUP BY ALL), \
              m AS (SELECT cell, h3_merge_partials(ps) st FROM p GROUP BY cell), \
              d AS (SELECT s.cell, point_stats(v, w * s.fraction) st \
                    FROM {pts}, UNNEST(point_shares(lon, lat, 9, acc)) AS u(s) GROUP BY ALL) \
         SELECT count(*) = {} AND max(abs((m.st).mean - (d.st).mean)) < 1e-9 \
                AND max(abs((m.st).count - (d.st).count)) < 1e-9 \
         FROM m JOIN d USING (cell)",
        expected.len()
    ));
    assert_eq!(merged.trim(), "true");

    // Window frames reuse states across frames (DuckDB's segment tree): combining must
    // leave each source intact, for the point aggregates and the partial merges alike.
    let frames = duckdb.query(
        "SELECT count(*) FILTER (WHERE c <> e OR k <> e) FROM ( \
           SELECT (point_stats(1.0) OVER w).count c, \
                  (point_class_stats(i % 3) OVER w).total_count k, count(*) OVER w e \
           FROM range(500) t(i) \
           WINDOW w AS (ORDER BY i ROWS BETWEEN 63 PRECEDING AND CURRENT ROW)); \
         SELECT count(*) FILTER (WHERE c <> e) FROM ( \
           SELECT (h3_merge_partials(p) OVER w).count c, count(*) OVER w e \
           FROM (SELECT i, point_partial(1.0) OVER (ROWS CURRENT ROW) p \
                 FROM range(500) t(i)) \
           WINDOW w AS (ORDER BY i ROWS BETWEEN 63 PRECEDING AND CURRENT ROW))",
    );
    assert_eq!(frames.lines().collect::<Vec<_>>(), ["0", "0"]);

    // Shares: a point at its coordinate is one cell of fraction 1; a spread point's
    // fractions sum to 1; NULL inputs give NULL and invalid coordinates no shares.
    let shares = duckdb.query(
        "SELECT point_shares(-122.4, 37.8, 9)[1].fraction = 1 \
                AND len(point_shares(-122.4, 37.8, 9)) = 1 \
                AND abs(list_sum([s.fraction FOR s IN point_shares(-122.4, 37.8, 9, 400.0)]) - 1) < 1e-12 \
                AND len(point_shares(-122.4, 37.8, 9, 400.0)) > 1 \
                AND len(point_shares(-122.4, 37.8, 9, 400.0, 'h3', 'gaussian', 64)) > 1 \
                AND len(point_shares(-122.4, 37.8, 12, 10.0, 's2')) >= 1 \
                AND point_shares(-122.4, 37.8, 9, NULL)[1].fraction = 1 \
                AND point_shares(NULL::DOUBLE, 37.8, 9) IS NULL \
                AND len(point_shares(-122.4, 95.0, 9)) = 0 \
                AND point_stats(NULL::DOUBLE) IS NULL",
    );
    assert_eq!(shares.trim(), "true");

    let ext = quoted(&duckdb.extension);
    for (sql, expected) in [
        (
            "SELECT point_shares(0, 0, 16)",
            "resolution 16 is outside H3's range",
        ),
        (
            "SELECT point_shares(0, 0, 5, 10.0, 'hex')",
            "unknown grid 'hex'",
        ),
        (
            "SELECT point_shares(0, 0, 5, 10.0, 'h3', 'square', 8)",
            "unknown accuracy model 'square'",
        ),
        (
            "SELECT point_shares(0, 0, 5, 10.0, 'h3', 'disk', 0)",
            "samples must be",
        ),
    ] {
        let err = try_query_cli(&duckdb.cli, &format!("LOAD {ext}; {sql}")).unwrap_err();
        assert!(err.contains(expected), "expected {expected:?} in: {err}");
    }
}

/// Fixes of 40 tracks: `(track, lon, lat, epoch microseconds)`, in no order, with lingering
/// stretches and pairs at one time.
fn track_fixes() -> Vec<(i64, f64, f64, i64)> {
    let mut fixes: Vec<_> = (0..4000i64)
        .map(|i| {
            let (track, k) = (i % 40, i / 40);
            let slow = k % 25 < 10;
            let along = (k / 25 * 25 + if slow { 0 } else { k % 25 }) as f64;
            let jitter = ((i * 7919) % 101) as f64 * 1e-6;
            let lon = 179.9 + 0.001 * along * (1 + track % 3) as f64 + jitter;
            let lon = if lon > 180.0 { lon - 360.0 } else { lon };
            let lat = -30.0 + 1.5 * track as f64 + 0.0004 * along;
            (
                track,
                lon,
                lat,
                1_767_225_600_000_000 + (k - k % 2) * 30_000_001,
            )
        })
        .collect();
    fixes.sort_by_key(|f| (f.3 * 31 + f.0 * 17) % 1009);
    fixes
}

#[test]
#[ignore = "requires DuckDB CLI and a built cdylib (cargo build --lib)"]
fn real_sql_tracks_and_stays_match_the_core() {
    use dggs_stream::core::fixes::{Fixes, Times};
    use dggs_stream::core::stays::{find_stays, stay_centers, StayParams};
    use dggs_stream::core::tracks::{track_visits, TrackParams};
    use dggs_stream::core::GridKind;

    let duckdb = DuckDbHarness::new();
    let rows = track_fixes();
    let csv: String = std::iter::once("track,lon,lat,us\n".to_owned())
        .chain(
            rows.iter()
                .map(|(t, x, y, us)| format!("{t},{x:?},{y:?},{us}\n")),
        )
        .collect();
    let path = duckdb.path("fixes.csv");
    std::fs::write(&path, csv).unwrap();
    let source = format!(
        "(SELECT track, lon, lat, make_timestamp(us) ts, us / 1e6 AS s FROM read_csv({}, \
         header = true, columns = {{'track': 'BIGINT', 'lon': 'DOUBLE', 'lat': 'DOUBLE', \
         'us': 'BIGINT'}}))",
        quoted(&path)
    );

    // The core takes ties of time in input order; DuckDB by position, so give it that.
    let mut ordered = rows.clone();
    ordered.sort_by(|a, b| a.1.total_cmp(&b.1).then(a.2.total_cmp(&b.2)));
    let column = |f: fn(&(i64, f64, f64, i64)) -> f64| ordered.iter().map(f).collect::<Vec<_>>();
    let (lon, lat) = (column(|r| r.1), column(|r| r.2));
    let time: Vec<i64> = ordered.iter().map(|r| r.3).collect();
    let track = |i: usize| ordered[i].0;
    let fixes = Fixes::sorted(&lon, &lat, Times::Int(&time), track, |_| true).unwrap();
    let times = fixes.time.as_times();
    let of = |fix: usize| ordered[fixes.rows[fix]].0;

    for (grid, resolution) in [(GridKind::H3, 8), (GridKind::S2, 13)] {
        let params = TrackParams {
            grid,
            resolution,
            max_gap: Some(90e6),
            step: None,
        };
        let visits =
            track_visits(&fixes.lon, &fixes.lat, times, &fixes.track_start, &params).unwrap();
        let expected: Vec<String> = visits
            .iter()
            .map(|v| {
                format!(
                    "{},{},{},{},{},{}",
                    of(v.enter.fix),
                    v.cell,
                    v.enter.tick(times).unwrap(),
                    v.exit.tick(times).unwrap(),
                    v.entered,
                    v.exited,
                )
            })
            .collect();
        // By position in the list: several visits can begin and end within one microsecond.
        let query = |time: &str| {
            format!(
                "SELECT track, v.* FROM (SELECT track, UNNEST(l) v, generate_subscripts(l, 1) i \
                 FROM (SELECT track, track_cells(lon, lat, {time}, {resolution}, '{}', 90.0) l \
                 FROM {source} GROUP BY track)) ORDER BY track, i",
                grid.label().to_lowercase()
            )
        };
        let out = duckdb.query(&format!(
            "SELECT track, cell, epoch_us(enter), epoch_us(exit), entered, exited FROM ({})",
            query("ts")
        ));
        let got: Vec<&str> = out.lines().map(str::trim).collect();
        assert!(got.len() > 1000);
        assert_eq!(got, expected);
        let distance: f64 = visits.iter().map(|v| v.distance_m).sum();
        // Seconds as DOUBLE give the same visits.
        let sums = duckdb.query(&format!(
            "SELECT count(*), abs(sum(distance) - {distance:?}) < 1e-3, \
                    abs(sum(duration) - sum(epoch_us(exit) - epoch_us(enter)) / 1e6) < 1e-3 \
             FROM ({}); SELECT count(*), abs(sum(distance) - {distance:?}) < 1e-3 FROM ({})",
            query("ts"),
            query("s")
        ));
        let n = visits.len();
        assert_eq!(
            sums.lines().map(str::trim).collect::<Vec<_>>(),
            [format!("{n},true,true"), format!("{n},true")]
        );
    }

    let params = StayParams {
        radius_m: 60.0,
        min_duration: 180e6,
        max_gap: None,
    };
    let stays = find_stays(
        &fixes.lon,
        &fixes.lat,
        times,
        &fixes.track_start,
        params,
        false,
    )
    .unwrap()
    .ranges;
    let centers = stay_centers(&fixes.lon, &fixes.lat, &stays).unwrap();
    let out = duckdb.query(&format!(
        "SELECT track, epoch_us(v.arrive), epoch_us(v.depart), v.duration, v.fixes, v.lon, v.lat \
         FROM (SELECT track, UNNEST(stay_points(lon, lat, ts, 60, 180)) v FROM {source} \
         GROUP BY track) ORDER BY track, v.arrive"
    ));
    assert_eq!(out.lines().count(), stays.len());
    assert!(stays.len() > 100);
    for ((line, &(first, last)), center) in out.lines().zip(&stays).zip(&centers) {
        let got: Vec<f64> = line.split(',').map(|v| v.trim().parse().unwrap()).collect();
        let (from, to) = (
            ordered[fixes.rows[first]].3 as f64,
            ordered[fixes.rows[last]].3 as f64,
        );
        assert_eq!(got[..3], [of(first) as f64, from, to]);
        assert!((got[3] - (to - from) / 1e6).abs() < 1e-9);
        assert_eq!(got[4], (last - first + 1) as f64);
        assert!((got[5] - center.0).abs() < 1e-12 && (got[6] - center.1).abs() < 1e-12);
    }

    // Bounds that no binary fraction holds exactly are met by fixes exactly that far apart.
    let out = duckdb.query(
        "SELECT len(track_cells(i * 0.2, 0.0, make_timestamp(i * 8200000), 5, 'h3', 8.2)) > 2, \
                len(stay_points(0.0, 0.0, make_timestamp(i * 8050000), 10, 16.1)) \
         FROM range(3) t(i)",
    );
    assert_eq!(out.trim(), "true,1");

    // Skipped rows, empty results, and a running window over the aggregate.
    let out = duckdb.query(
        "SELECT track_cells(1.0, NULL::DOUBLE, 1.0, 5) IS NULL, len(track_cells(1.0, 95.0, 1.0, 5)), \
                len(track_cells(1.0, 1.0, TIMESTAMP 'infinity', 5)); \
         SELECT list(n) FROM (SELECT len(track_cells(i * 0.01, 0.0, i, 5) OVER (ORDER BY i)) > 0 n \
                              FROM range(4) t(i))",
    );
    assert_eq!(
        out.lines().collect::<Vec<_>>(),
        ["true,0,0", "\"[false, true, true, true]\""]
    );
    let ext = quoted(&duckdb.extension);
    for (sql, expected) in [
        (
            "track_cells(0.0, 0.0, 1.0, 16)",
            "resolution 16 is outside H3's range",
        ),
        ("track_cells(0.0, 0.0, 1.0, NULL)", "resolution is NULL"),
        ("track_cells(0.0, 0.0, 1.0, 5, 'hex')", "unknown grid 'hex'"),
        (
            "track_cells(0.0, 0.0, 1.0, 5, 'h3', -1.0)",
            "max_gap must be non-negative",
        ),
        (
            "track_cells(0.0, 0.0, 1.0, 5, 'h3', NULL, 0.0)",
            "step must be a positive",
        ),
        (
            "stay_points(0.0, 0.0, 1.0, -1.0, 1.0)",
            "radius must be non-negative",
        ),
        (
            "stay_points(0.0, 0.0, 1.0, i, 1.0)",
            "the same for every row of a group",
        ),
    ] {
        let sql = format!("LOAD {ext}; SELECT {sql} FROM range(2) t(i)");
        let err = try_query_cli(&duckdb.cli, &sql).unwrap_err();
        assert!(err.contains(expected), "expected {expected:?} in: {err}");
    }
}

/// The example `enrich_points` in Python and the command line's `enrich` are checked with.
#[test]
#[ignore = "requires DuckDB CLI and a built cdylib (cargo build --lib)"]
fn real_sql_enrichment_matches_python_on_the_shared_example() {
    use serde_json::Value;

    let duckdb = DuckDbHarness::new();
    let text = include_str!("../../crates/dggs-stream-core/tests/fixtures/enrich_parity.json");
    let example: Value = serde_json::from_str(text).unwrap();
    let table = |key: &str, columns: &str| {
        let path = duckdb.path(&format!("{key}.ndjson"));
        let rows = example[key].as_array().unwrap();
        let lines: String = rows.iter().map(|r| format!("{r}\n")).collect();
        std::fs::write(&path, lines).unwrap();
        format!(
            "read_json({}, format = 'newline_delimited', columns = {{{columns}}})",
            quoted(&path)
        )
    };
    let points = table(
        "points",
        "id: 'BIGINT', lon: 'DOUBLE', lat: 'DOUBLE', acc: 'DOUBLE'",
    );
    let cells = table(
        "cells",
        "h3_index: 'UBIGINT', mean: 'DOUBLE', people: 'BIGINT', zone: 'VARCHAR', \
         histogram: 'VARCHAR'",
    );
    for case in example["cases"].as_array().unwrap() {
        let python = &case["python"];
        let radius = match (python.get("accuracy"), python.get("max_accuracy")) {
            (None, _) => "NULL::DOUBLE".to_owned(),
            (_, None) => "acc".to_owned(),
            (_, Some(limit)) => format!("CASE WHEN acc > {limit} THEN NULL ELSE acc END"),
        };
        let keep = python
            .get("max_accuracy")
            .map_or("true".to_owned(), |limit| {
                format!("coalesce(acc, 0) <= {limit}")
            });
        let model = python["accuracy_model"].as_str().unwrap_or("disk");
        let samples = python["accuracy_samples"].as_i64().unwrap_or(32);
        let out = duckdb.query(&format!(
            "SELECT json_object('id', p.id, 'mean', cell_mean(c.mean, s.fraction), \
                    'people', cell_mode(c.people, s.fraction), \
                    'zone', cell_mode(c.zone, s.fraction), \
                    'histogram', cell_histogram(c.histogram, s.fraction)) j \
             FROM {points} p, UNNEST(point_shares(lon, lat, 8, {radius}, 'h3', '{model}', \
                  {samples})) AS t(s) JOIN {cells} c ON c.h3_index = s.cell \
             WHERE {keep} GROUP BY p.id ORDER BY p.id"
        ));
        // CSV doubles the quotes of the JSON.
        let got: Vec<Value> = out
            .lines()
            .map(|l| {
                let json = l.trim().trim_matches('"').replace("\"\"", "\"");
                serde_json::from_str(&json).unwrap()
            })
            .collect();
        // A join drops the points in none of the cells.
        let expected: Vec<&Value> = case["expected"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["coverage"].as_f64().is_some_and(|c| c > 0.0))
            .collect();
        assert_eq!(got.len(), expected.len());
        for (got, want) in got.iter().zip(expected) {
            for name in ["id", "people", "zone", "histogram"] {
                assert_eq!(got[name], want[name], "{name} of {want}");
            }
            match (got["mean"].as_f64(), want["mean"].as_f64()) {
                (Some(a), Some(b)) => assert!((a - b).abs() < 1e-9, "{a} is not {b}"),
                (a, b) => assert_eq!(a, b),
            }
        }
    }

    let out = duckdb.query(
        "SELECT cell_majority(h, f) FROM (VALUES ('{\"3\": 1}', 0.4), ('{\"5\": 9}', 0.6), \
         ('{}', 5.0), (NULL, 1.0), ('{\"7\": 1}', 0.0)) t(h, f)",
    );
    assert_eq!(
        out.trim(),
        "\"{'majority_class': 5, 'majority_fraction': 0.6}\""
    );
    // Groups 0 to 2 have no histogram: the struct and its fields are NULL.
    let out = duckdb.query(
        "SELECT g, p IS NULL, p.majority_class, p.majority_fraction FROM (SELECT g, \
         cell_majority(CASE g WHEN 0 THEN NULL WHEN 1 THEN '{}' ELSE '{\"' || g || '\": 1}' END, \
         CASE g WHEN 2 THEN NULL ELSE 1.0 END) p FROM (SELECT i % 7 g FROM range(10000) t(i)) \
         GROUP BY g) ORDER BY g",
    );
    let got: Vec<String> = out.lines().map(|l| l.trim().replace("NULL", "")).collect();
    let expected: Vec<String> = (0..7)
        .map(|g| match g {
            0..3 => format!("{g},true,,"),
            _ => format!("{g},false,{g},1.0"),
        })
        .collect();
    assert_eq!(got, expected);
    let ext = quoted(&duckdb.extension);
    for (sql, expected) in [
        ("cell_histogram('oops', 1.0)", "histogram is not valid JSON"),
        ("cell_majority('[[0, 1, 2]]', 1.0)", "no majority class"),
        (
            "cell_majority('{\"sea\": 1}', 1.0)",
            "'sea' is not an integer",
        ),
    ] {
        let err = try_query_cli(&duckdb.cli, &format!("LOAD {ext}; SELECT {sql}")).unwrap_err();
        assert!(err.contains(expected), "expected {expected:?} in: {err}");
    }
}

#[test]
#[ignore = "requires DuckDB CLI and a built cdylib (cargo build --lib)"]
fn real_sql_compact_accepts_true_false_and_identical() {
    let duckdb = DuckDbHarness::new();
    // Uniform 32-pixel blocks: some sibling groups hold one value, others straddle two.
    let (_file, tif) = helpers::TestGeoTiffBuilder::new(96, 96)
        .origin(-122.45, 37.80)
        .pixel_size(0.001)
        .create_f32_tempfile(|c, r| ((c / 32 + 3 * (r / 32)) % 4) as f32);
    let source = quoted(&tif);
    for transfer in ["assign_centers", "overlay"] {
        let scan = |compact: &str| {
            format!(
                "h3_raster_continuous_aggregate({source}, resolution := 9, \
                 transfer := '{transfer}', compact := {compact})"
            )
        };
        let sql = format!(
            r#"
            WITH plain AS (SELECT * FROM {plain}),
                merged AS (SELECT * FROM {merged}),
                ident AS (SELECT * FROM {ident})
            SELECT
                (SELECT count(*) FROM plain WHERE resolution = 8) = 0,
                (SELECT count(*) FROM ident WHERE resolution = 8) > 0,
                (SELECT count(*) FROM merged WHERE resolution = 8)
                    > (SELECT count(*) FROM ident WHERE resolution = 8),
                (SELECT bool_and(min = max) FROM ident WHERE resolution = 8),
                abs((SELECT sum(count) FROM plain) - (SELECT sum(count) FROM ident)) < 1e-6,
                (SELECT count(*) FROM merged) < (SELECT count(*) FROM ident)
                    AND (SELECT count(*) FROM ident) < (SELECT count(*) FROM plain);
            "#,
            plain = scan("false"),
            merged = scan("true"),
            ident = scan("'identical'"),
        );
        assert_eq!(
            duckdb.query(&sql).trim(),
            "true,true,true,true,true,true",
            "{transfer}"
        );
    }

    // The Parquet export's `compact` picks the column layout: true and false only.
    let parquet = quoted(&duckdb.path("layout.parquet"));
    let out = duckdb.query(&format!(
        "SELECT status FROM h3_raster_to_parquet({source}, {parquet}, resolution := 9, \
         compact := true);"
    ));
    assert_eq!(out.trim(), "SUCCESS");
    for (sql, expected) in [
        (
            format!("SELECT * FROM h3_raster_continuous_aggregate({source}, compact := 'nope')"),
            "Invalid compact 'nope'",
        ),
        (
            format!(
                "SELECT * FROM h3_raster_to_parquet({source}, {parquet}, compact := 'identical')"
            ),
            "column layout",
        ),
    ] {
        let error = try_query_cli(
            &duckdb.cli,
            &format!("LOAD {}; {sql}", quoted(&duckdb.extension)),
        )
        .expect_err(&format!("{sql} unexpectedly succeeded"));
        assert!(error.contains(expected), "{sql}: {error}");
    }
}

#[test]
#[ignore = "requires DuckDB CLI and a built cdylib (cargo build --lib)"]
fn real_sql_compaction_tolerance_widens_identical_compaction() {
    let duckdb = DuckDbHarness::new();
    // Uniform 32-pixel blocks with up to 0.04 of noise.
    let (_file, tif) = helpers::TestGeoTiffBuilder::new(96, 96)
        .origin(-122.45, 37.80)
        .pixel_size(0.001)
        .create_f32_tempfile(|c, r| {
            ((c / 32 + 3 * (r / 32)) % 4) as f32 + ((7 * c + 3 * r) % 5) as f32 * 0.01
        });
    let source = quoted(&tif);
    let scan = |extra: &str| {
        format!(
            "h3_raster_continuous_aggregate({source}, resolution := 9, \
             transfer := 'overlay', compact := 'identical'{extra})"
        )
    };
    let sql = format!(
        r#"
        WITH exact AS (SELECT * FROM {exact}), tolerant AS (SELECT * FROM {tolerant})
        SELECT
            (SELECT count(*) FROM tolerant WHERE resolution = 8)
                > (SELECT count(*) FROM exact WHERE resolution = 8),
            (SELECT bool_and(max - min <= 0.05) FROM tolerant WHERE resolution = 8),
            abs((SELECT sum(count) FROM exact) - (SELECT sum(count) FROM tolerant)) < 1e-6;
        "#,
        exact = scan(""),
        tolerant = scan(", compaction_tolerance := 0.05"),
    );
    assert_eq!(duckdb.query(&sql).trim(), "true,true,true");
    for (sql, expected) in [
        (
            format!(
                "SELECT * FROM h3_raster_continuous_aggregate({source}, compact := true, \
                 compaction_tolerance := 0.1)"
            ),
            "needs compact := 'identical'",
        ),
        (
            format!("SELECT * FROM {}", scan(", compaction_tolerance := -1")),
            "finite value >= 0",
        ),
    ] {
        let error = try_query_cli(
            &duckdb.cli,
            &format!("LOAD {}; {sql}", quoted(&duckdb.extension)),
        )
        .expect_err(&format!("{sql} unexpectedly succeeded"));
        assert!(error.contains(expected), "{sql}: {error}");
    }
}
