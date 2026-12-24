//! Zarr v2 and v3 stores, with and without consolidated metadata, from disk and over HTTP.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;

use dggs_stream_core::aggregator::multi_horizon::MultiResolutionConfig;
use dggs_stream_core::columnar::ColumnArray;
use dggs_stream_core::transfer::TransferMode;
use dggs_stream_core::zarr::{scan_zarr, ZarrOpenOptions, ZarrScanConfig};
use serde_json::{json, Value};

const NY: usize = 20;
const NX: usize = 24;
const CHUNK: usize = 8;
const MISSING: (usize, usize) = (3, 5);

/// Serves the files of a folder, with byte ranges.
struct FileServer {
    url: String,
    shutdown: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl FileServer {
    fn start(root: PathBuf) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let shutdown = Arc::new(AtomicBool::new(false));
        let stop = Arc::clone(&shutdown);
        let handle = thread::spawn(move || {
            for stream in listener.incoming() {
                if stop.load(Ordering::SeqCst) {
                    break;
                }
                let root = root.clone();
                // A client that hangs up early is not the server's problem.
                thread::spawn(move || stream.and_then(|s| respond(s, &root)));
            }
        });
        Self {
            url: format!("http://{address}"),
            shutdown,
            handle: Some(handle),
        }
    }
}

impl Drop for FileServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.url.trim_start_matches("http://"));
        let _ = self.handle.take().unwrap().join();
    }
}

fn respond(mut stream: TcpStream, root: &Path) -> std::io::Result<()> {
    let mut lines = BufReader::new(stream.try_clone()?).lines();
    let request = lines.next().unwrap_or(Ok(String::new()))?;
    let mut range = None;
    for line in lines {
        let line = line?.to_ascii_lowercase();
        if line.is_empty() {
            break;
        }
        if let Some(value) = line.strip_prefix("range: bytes=") {
            range = value
                .split_once('-')
                .map(|(a, b)| (a.parse::<usize>().unwrap(), b.parse::<usize>().ok()));
        }
    }
    let mut words = request.split(' ');
    let head = words.next() == Some("HEAD");
    let path = Path::new(words.next().unwrap_or("").trim_start_matches('/'));
    // Serve nothing outside `root`: a plain path has no `..` and no drive.
    let plain = path.components().all(|c| matches!(c, Component::Normal(_)));
    let file = plain.then(|| std::fs::read(root.join(path)).ok()).flatten();
    let (status, extra, body) = match file {
        None => ("404 Not Found", String::new(), Vec::new()),
        Some(bytes) => match range {
            None => ("200 OK", String::new(), bytes),
            Some((start, end)) => {
                let end = end.unwrap_or(usize::MAX).min(bytes.len() - 1);
                (
                    "206 Partial Content",
                    format!("Content-Range: bytes {start}-{end}/{}\r\n", bytes.len()),
                    bytes[start..=end].to_vec(),
                )
            }
        },
    };
    write!(
        stream,
        "HTTP/1.1 {status}\r\n{extra}Accept-Ranges: bytes\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n",
        body.len()
    )?;
    if !head {
        stream.write_all(&body)?;
    }
    stream.flush()
}

fn lat(row: usize) -> f64 {
    10.0 - 0.5 * row as f64
}

fn lon(col: usize) -> f64 {
    20.0 + 0.5 * col as f64
}

fn value(row: usize, col: usize) -> f32 {
    if (row, col) == MISSING {
        f32::NAN
    } else {
        (row * NX + col) as f32
    }
}

fn write(path: &Path, bytes: &[u8]) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, bytes).unwrap();
}

/// A latitude, longitude and `t2m` store of `version`. When `consolidated`, the metadata is
/// only in the root document, so that a scan can only have read it there.
fn write_store(root: &Path, version: u8, consolidated: bool) {
    let f64s = |v: Vec<f64>| v.iter().flat_map(|v| v.to_le_bytes()).collect::<Vec<u8>>();
    let axis = |name: &str, units: &str, values: Vec<f64>| {
        let chunk = vec![values.len()];
        (
            name.to_string(),
            chunk.clone(),
            chunk,
            units.to_string(),
            values,
        )
    };
    let mut nodes = Vec::new();
    for (name, shape, chunks, units, values) in [
        axis("lat", "degrees_north", (0..NY).map(lat).collect()),
        axis("lon", "degrees_east", (0..NX).map(lon).collect()),
        (
            "t2m".to_string(),
            vec![NY, NX],
            vec![CHUNK, CHUNK],
            "K".to_string(),
            Vec::new(),
        ),
    ] {
        let is_axis = shape.len() == 1;
        let dims = if is_axis {
            json!([name])
        } else {
            json!(["lat", "lon"])
        };
        let fill = if is_axis { json!(0.0) } else { json!("NaN") };
        if version == 2 {
            nodes.push((
                format!("{name}/.zarray"),
                json!({"zarr_format": 2, "shape": shape, "chunks": chunks, "order": "C",
                       "dtype": if is_axis { "<f8" } else { "<f4" }, "compressor": null,
                       "fill_value": fill, "filters": null}),
            ));
            nodes.push((
                format!("{name}/.zattrs"),
                json!({"_ARRAY_DIMENSIONS": dims, "units": units}),
            ));
        } else {
            nodes.push((
                name.clone(),
                json!({"zarr_format": 3, "node_type": "array", "shape": shape,
                       "data_type": if is_axis { "float64" } else { "float32" },
                       "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": chunks}},
                       "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
                       "fill_value": fill, "attributes": {"units": units}, "dimension_names": dims,
                       "codecs": [{"name": "bytes", "configuration": {"endian": "little"}}]}),
            ));
        }
        let key = |parts: &[usize]| {
            let parts: Vec<_> = parts.iter().map(usize::to_string).collect();
            if version == 2 {
                format!("{name}/{}", parts.join("."))
            } else {
                format!("{name}/c/{}", parts.join("/"))
            }
        };
        if is_axis {
            write(&root.join(key(&[0])), &f64s(values));
            continue;
        }
        for (cy, cx) in (0..NY.div_ceil(CHUNK)).flat_map(|y| (0..NX / CHUNK).map(move |x| (y, x))) {
            let bytes: Vec<u8> = (0..CHUNK * CHUNK)
                .map(|i| (cy * CHUNK + i / CHUNK, cx * CHUNK + i % CHUNK))
                .map(|(r, c)| if r < NY { value(r, c) } else { f32::NAN })
                .flat_map(f32::to_le_bytes)
                .collect();
            write(&root.join(key(&[cy, cx])), &bytes);
        }
    }

    let document = |path: &str, value: &Value| {
        write(&root.join(path), value.to_string().as_bytes());
    };
    if version == 2 {
        document(".zgroup", &json!({"zarr_format": 2}));
        if consolidated {
            let mut metadata: serde_json::Map<_, _> = nodes.into_iter().collect();
            metadata.insert(".zgroup".into(), json!({"zarr_format": 2}));
            document(
                ".zmetadata",
                &json!({"zarr_consolidated_format": 1, "metadata": metadata}),
            );
        } else {
            nodes.iter().for_each(|(path, value)| document(path, value));
        }
    } else {
        let mut group = json!({"zarr_format": 3, "node_type": "group", "attributes": {}});
        if consolidated {
            let metadata: serde_json::Map<_, _> = nodes.into_iter().collect();
            group["consolidated_metadata"] =
                json!({"kind": "inline", "must_understand": false, "metadata": metadata});
        } else {
            for (path, value) in &nodes {
                document(&format!("{path}/zarr.json"), value);
            }
        }
        document("zarr.json", &group);
    }
}

fn scan(store: &str) -> BTreeMap<u64, (f64, f64)> {
    let options = ZarrOpenOptions {
        variable: Some("t2m".into()),
        ..ZarrOpenOptions::new()
    };
    let config = ZarrScanConfig {
        raster: MultiResolutionConfig::single(3).with_transfer(TransferMode::AssignCenters),
        res_spec: None,
        ..Default::default()
    };
    let mut cells = BTreeMap::new();
    for batch in scan_zarr(store, &options, &config).unwrap() {
        let batch = batch.unwrap();
        let floats = |name: &str| match batch.column_by_name(name).unwrap() {
            ColumnArray::Float64 { values, .. } => values.clone(),
            other => panic!("{name} is {other:?}"),
        };
        let ColumnArray::UInt64 { values: ids, .. } = batch.column_by_name("h3_index").unwrap()
        else {
            panic!("h3_index is not UInt64");
        };
        for ((&id, count), sum) in ids.iter().zip(floats("count")).zip(floats("sum")) {
            assert!(cells.insert(id, (count, sum)).is_none());
        }
    }
    cells
}

#[test]
fn every_store_layout_reads_the_same_from_disk_and_over_http() {
    let mut expected = BTreeMap::<u64, (f64, f64)>::new();
    for (row, col) in (0..NY).flat_map(|r| (0..NX).map(move |c| (r, c))) {
        if (row, col) != MISSING {
            let cell = h3o::LatLng::new(lat(row), lon(col))
                .unwrap()
                .to_cell(h3o::Resolution::Three);
            let entry = expected.entry(cell.into()).or_default();
            entry.0 += 1.0;
            entry.1 += f64::from(value(row, col));
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let server = FileServer::start(dir.path().to_path_buf());
    for version in [2, 3] {
        for consolidated in [false, true] {
            let name = format!("v{version}-{consolidated}.zarr");
            let root = dir.path().join(&name);
            write_store(&root, version, consolidated);
            assert_eq!(scan(root.to_str().unwrap()), expected, "{name} from disk");
            assert_eq!(
                scan(&format!("{}/{name}", server.url)),
                expected,
                "{name} over HTTP"
            );
        }
    }
    let missing = scan_zarr(
        &format!("{}/absent.zarr", server.url),
        &ZarrOpenOptions::new(),
        &ZarrScanConfig::default(),
    );
    let error = missing.err().expect("no store there").to_string();
    assert!(error.contains("No Zarr"), "{error}");
}
