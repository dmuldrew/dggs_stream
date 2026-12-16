//! Zarr backing stores: local directories, HTTP/S3 object stores, and Kerchunk v1 JSON references.

use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};

use crate::error::{DggsStreamError, Result};
use crate::io::http_range::{is_remote_url, normalize_url, RemoteHttpSource};

/// Key-value store backing a Zarr hierarchy or Kerchunk virtual reference table.
pub trait ZarrStore: Send + Sync {
    /// Fetch the raw bytes at `key` (slash-separated relative path), or `None` if absent.
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>>;

    /// Whether reads hit a remote HTTP / S3 endpoint rather than local files.
    fn is_remote(&self) -> bool;

    /// List direct child node names under `prefix` (`""` for root) when the store supports
    /// listing, or an empty vector when unknown (e.g. unconsolidated HTTP stores).
    fn list_children(&self, prefix: &str) -> Result<Vec<String>> {
        let _ = prefix;
        Ok(Vec::new())
    }

    /// Human-readable label for diagnostics and errors.
    fn label(&self) -> &str;
}

/// Normalize and validate a Zarr key (rejecting `..`, backslashes, and absolute paths).
pub(crate) fn normalize_key(key: &str) -> Result<String> {
    let trimmed = key.trim_matches('/');
    if trimmed.is_empty() {
        return Err(DggsStreamError::InvalidMetadata(
            "empty Zarr store key".into(),
        ));
    }
    if trimmed.contains('\\') {
        return Err(DggsStreamError::InvalidMetadata(format!(
            "invalid Zarr key '{key}'"
        )));
    }
    for part in trimmed.split('/') {
        if part.is_empty() || part == "." || part == ".." {
            return Err(DggsStreamError::InvalidMetadata(format!(
                "invalid Zarr key segment in '{key}'"
            )));
        }
    }
    Ok(trimmed.to_string())
}

/// Zarr store reading keys from a local filesystem directory.
#[derive(Debug, Clone)]
pub struct FilesystemStore {
    root: PathBuf,
    label: String,
}

impl FilesystemStore {
    /// Open a Zarr directory store at `root`.
    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        let root_path = root.as_ref();
        if !root_path.is_dir() {
            return Err(DggsStreamError::InvalidParameter(format!(
                "Zarr store '{}' is not an existing directory",
                root_path.display()
            )));
        }
        Ok(Self {
            root: root_path.to_path_buf(),
            label: root_path.display().to_string(),
        })
    }

    fn key_path(&self, key: &str) -> Result<PathBuf> {
        let norm = normalize_key(key)?;
        let mut p = self.root.clone();
        for seg in norm.split('/') {
            let mut comps = Path::new(seg).components();
            match (comps.next(), comps.next()) {
                (Some(Component::Normal(_)), None) => p.push(seg),
                _ => {
                    return Err(DggsStreamError::InvalidMetadata(format!(
                        "unsafe Zarr key '{key}'"
                    )))
                }
            }
        }
        Ok(p)
    }
}

impl ZarrStore for FilesystemStore {
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let path = self.key_path(key)?;
        match std::fs::read(&path) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    fn is_remote(&self) -> bool {
        false
    }

    fn list_children(&self, prefix: &str) -> Result<Vec<String>> {
        let dir = if prefix.trim_matches('/').is_empty() {
            self.root.clone()
        } else {
            self.key_path(prefix)?
        };
        let Ok(rd) = std::fs::read_dir(&dir) else {
            return Ok(Vec::new());
        };
        let mut names = Vec::new();
        for entry in rd.flatten() {
            if let Some(name) = entry.file_name().to_str() {
                if !name.starts_with('.') && entry.path().is_dir() {
                    names.push(name.to_string());
                }
            }
        }
        names.sort();
        Ok(names)
    }

    fn label(&self) -> &str {
        &self.label
    }
}

/// Zarr store reading keys over HTTP / HTTPS / S3 via [`RemoteHttpSource`].
#[derive(Clone)]
pub struct HttpStore {
    base_url: String,
}

impl HttpStore {
    /// Open a remote Zarr store rooted at `base_url` (`http://`, `https://`, or `s3://`).
    pub fn open(base_url: &str) -> Result<Self> {
        let normalized = normalize_url(base_url)?;
        Ok(Self {
            base_url: normalized.trim_end_matches('/').to_string(),
        })
    }
}

fn read_remote_whole_optional(url: &str) -> Result<Option<Vec<u8>>> {
    match RemoteHttpSource::open(url) {
        Ok(src) => {
            let len = usize::try_from(src.total_size).map_err(|_| {
                DggsStreamError::InvalidMetadata(format!("remote object '{url}' too large"))
            })?;
            Ok(Some(src.read_exact_range(0, len)?))
        }
        Err(err) => {
            let msg = err.to_string();
            if msg.contains("404") || msg.contains("Not Found") {
                Ok(None)
            } else {
                Err(err)
            }
        }
    }
}

impl ZarrStore for HttpStore {
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let norm = normalize_key(key)?;
        let url = format!("{}/{}", self.base_url, norm);
        read_remote_whole_optional(&url)
    }

    fn is_remote(&self) -> bool {
        true
    }

    fn label(&self) -> &str {
        &self.base_url
    }
}

#[derive(Debug, Clone)]
enum KerchunkEntry {
    Inline(Vec<u8>),
    Range {
        uri: String,
        offset: u64,
        length: usize,
    },
}

/// Virtual Zarr store backed by a Kerchunk / VirtualiZarr v1 reference JSON file.
pub struct KerchunkStore {
    label: String,
    refs: HashMap<String, KerchunkEntry>,
    has_remote: bool,
    local_files: RwLock<HashMap<PathBuf, Arc<Mutex<File>>>>,
    remote_sources: RwLock<HashMap<String, Arc<RemoteHttpSource>>>,
}

impl KerchunkStore {
    /// Open a Kerchunk v1 JSON file from a local filesystem path.
    pub fn open_path(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path).map_err(|e| {
            DggsStreamError::InvalidParameter(format!(
                "Failed to read Kerchunk reference '{}': {e}",
                path.display()
            ))
        })?;
        Self::from_json_str(
            &path.display().to_string(),
            &text,
            path.parent().filter(|p| !p.as_os_str().is_empty()),
            None,
        )
    }

    /// Open a Kerchunk v1 JSON file from an HTTP / HTTPS / S3 URL.
    pub fn open_url(raw_url: &str) -> Result<Self> {
        let url = normalize_url(raw_url)?;
        let bytes = read_remote_whole_optional(&url)?.ok_or_else(|| {
            DggsStreamError::InvalidParameter(format!(
                "Kerchunk reference URL '{url}' returned 404 Not Found"
            ))
        })?;
        let text = String::from_utf8(bytes).map_err(|e| {
            DggsStreamError::InvalidMetadata(format!(
                "Kerchunk reference '{url}' is not valid UTF-8: {e}"
            ))
        })?;
        let base_url = url.rsplit_once('/').map(|(dir, _)| dir);
        Self::from_json_str(&url, &text, None, base_url)
    }

    /// Construct a [`KerchunkStore`] from a Kerchunk v1 JSON string.
    pub fn from_json_str(
        label: &str,
        json_str: &str,
        base_dir: Option<&Path>,
        base_url: Option<&str>,
    ) -> Result<Self> {
        let doc: serde_json::Value = serde_json::from_str(json_str).map_err(|e| {
            DggsStreamError::InvalidMetadata(format!("Invalid Kerchunk JSON '{label}': {e}"))
        })?;
        let obj = doc.as_object().ok_or_else(|| {
            DggsStreamError::InvalidMetadata(format!(
                "Kerchunk JSON '{label}' must be a JSON object"
            ))
        })?;
        if let Some(ver) = obj.get("version").and_then(|v| v.as_u64()) {
            if ver != 1 {
                return Err(DggsStreamError::InvalidMetadata(format!(
                    "Unsupported Kerchunk reference version {ver} in '{label}' (expected 1)"
                )));
            }
        }
        let mut templates: HashMap<String, String> = HashMap::new();
        if let Some(tpl_obj) = obj.get("templates").and_then(|v| v.as_object()) {
            for (k, v) in tpl_obj {
                if let Some(s) = v.as_str() {
                    templates.insert(k.clone(), s.to_string());
                }
            }
        }
        let refs_obj = obj.get("refs").and_then(|v| v.as_object()).ok_or_else(|| {
            DggsStreamError::InvalidMetadata(format!(
                "Kerchunk JSON '{label}' is missing a 'refs' object"
            ))
        })?;

        let mut refs = HashMap::with_capacity(refs_obj.len());
        let mut has_remote = base_url.is_some();

        for (raw_key, val) in refs_obj {
            let key = raw_key.trim_matches('/');
            if key.is_empty() {
                continue;
            }
            let entry = match val {
                serde_json::Value::String(s) => {
                    if let Some(b64) = s.strip_prefix("base64:") {
                        KerchunkEntry::Inline(decode_base64(b64)?)
                    } else {
                        KerchunkEntry::Inline(s.as_bytes().to_vec())
                    }
                }
                serde_json::Value::Array(arr) => {
                    if arr.len() == 1 {
                        let raw_uri = arr[0].as_str().ok_or_else(|| {
                            DggsStreamError::InvalidMetadata(format!(
                                "Kerchunk ref '{key}' URI must be a string"
                            ))
                        })?;
                        let uri = resolve_uri(
                            &expand_template(raw_uri, &templates)?,
                            base_dir,
                            base_url,
                        )?;
                        has_remote |= is_remote_url(&uri);
                        KerchunkEntry::Range {
                            uri,
                            offset: 0,
                            length: usize::MAX,
                        }
                    } else if arr.len() == 3 {
                        let raw_uri = arr[0].as_str().ok_or_else(|| {
                            DggsStreamError::InvalidMetadata(format!(
                                "Kerchunk ref '{key}' URI must be a string"
                            ))
                        })?;
                        let offset = arr[1].as_u64().ok_or_else(|| {
                            DggsStreamError::InvalidMetadata(format!(
                                "Kerchunk ref '{key}' offset must be an unsigned integer"
                            ))
                        })?;
                        let length_u64 = arr[2].as_u64().ok_or_else(|| {
                            DggsStreamError::InvalidMetadata(format!(
                                "Kerchunk ref '{key}' length must be an unsigned integer"
                            ))
                        })?;
                        let length = usize::try_from(length_u64).map_err(|_| {
                            DggsStreamError::InvalidMetadata(format!(
                                "Kerchunk ref '{key}' length {length_u64} overflows usize"
                            ))
                        })?;
                        let uri = resolve_uri(
                            &expand_template(raw_uri, &templates)?,
                            base_dir,
                            base_url,
                        )?;
                        has_remote |= is_remote_url(&uri);
                        KerchunkEntry::Range {
                            uri,
                            offset,
                            length,
                        }
                    } else {
                        return Err(DggsStreamError::InvalidMetadata(format!(
                            "Kerchunk ref '{key}' array must have 1 or 3 elements, got {}",
                            arr.len()
                        )));
                    }
                }
                serde_json::Value::Null => continue,
                other => {
                    return Err(DggsStreamError::InvalidMetadata(format!(
                        "Unsupported Kerchunk entry for '{key}': {other}"
                    )));
                }
            };
            refs.insert(key.to_string(), entry);
        }

        Ok(Self {
            label: label.to_string(),
            refs,
            has_remote,
            local_files: RwLock::new(HashMap::new()),
            remote_sources: RwLock::new(HashMap::new()),
        })
    }

    fn read_local_range(&self, path: &Path, offset: u64, length: usize) -> Result<Vec<u8>> {
        let file_arc = {
            let guard = self.local_files.read().map_err(|_| {
                DggsStreamError::StreamFailed("Kerchunk file cache lock poisoned".into())
            })?;
            guard.get(path).cloned()
        };
        let file_arc = match file_arc {
            Some(f) => f,
            None => {
                let opened = File::open(path).map_err(|e| {
                    DggsStreamError::InvalidParameter(format!(
                        "Failed to open Kerchunk target '{}': {e}",
                        path.display()
                    ))
                })?;
                let arc = Arc::new(Mutex::new(opened));
                let mut guard = self.local_files.write().map_err(|_| {
                    DggsStreamError::StreamFailed("Kerchunk file cache lock poisoned".into())
                })?;
                Arc::clone(guard.entry(path.to_path_buf()).or_insert(arc))
            }
        };
        let mut f = file_arc.lock().map_err(|_| {
            DggsStreamError::StreamFailed("Kerchunk file handle lock poisoned".into())
        })?;
        if length == usize::MAX {
            let total = f.metadata()?.len();
            if offset > total {
                return Err(DggsStreamError::InvalidMetadata(format!(
                    "Kerchunk offset {offset} exceeds file length {total} for '{}'",
                    path.display()
                )));
            }
            let len = usize::try_from(total - offset).map_err(|_| {
                DggsStreamError::InvalidMetadata("Kerchunk target too large".into())
            })?;
            f.seek(SeekFrom::Start(offset))?;
            let mut buf = vec![0u8; len];
            f.read_exact(&mut buf)?;
            return Ok(buf);
        }
        f.seek(SeekFrom::Start(offset))?;
        let mut buf = vec![0u8; length];
        f.read_exact(&mut buf)?;
        Ok(buf)
    }

    fn read_remote_range(&self, uri: &str, offset: u64, length: usize) -> Result<Vec<u8>> {
        let src_arc = {
            let guard = self.remote_sources.read().map_err(|_| {
                DggsStreamError::StreamFailed("Kerchunk remote cache lock poisoned".into())
            })?;
            guard.get(uri).cloned()
        };
        let src_arc = match src_arc {
            Some(s) => s,
            None => {
                let opened = Arc::new(RemoteHttpSource::open(uri)?);
                let mut guard = self.remote_sources.write().map_err(|_| {
                    DggsStreamError::StreamFailed("Kerchunk remote cache lock poisoned".into())
                })?;
                Arc::clone(guard.entry(uri.to_string()).or_insert(opened))
            }
        };
        let actual_len = if length == usize::MAX {
            usize::try_from(src_arc.total_size.saturating_sub(offset)).map_err(|_| {
                DggsStreamError::InvalidMetadata("Kerchunk remote target too large".into())
            })?
        } else {
            length
        };
        src_arc.read_exact_range(offset, actual_len)
    }
}

impl ZarrStore for KerchunkStore {
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let norm = normalize_key(key)?;
        let Some(entry) = self.refs.get(&norm) else {
            return Ok(None);
        };
        match entry {
            KerchunkEntry::Inline(bytes) => Ok(Some(bytes.clone())),
            KerchunkEntry::Range {
                uri,
                offset,
                length,
            } => {
                if is_remote_url(uri) {
                    self.read_remote_range(uri, *offset, *length).map(Some)
                } else {
                    self.read_local_range(Path::new(uri), *offset, *length)
                        .map(Some)
                }
            }
        }
    }

    fn is_remote(&self) -> bool {
        self.has_remote
    }

    fn list_children(&self, prefix: &str) -> Result<Vec<String>> {
        let trimmed = prefix.trim_matches('/');
        let mut set = std::collections::BTreeSet::new();
        for key in self.refs.keys() {
            let rest = if trimmed.is_empty() {
                key.as_str()
            } else if let Some(after) = key.strip_prefix(trimmed).and_then(|s| s.strip_prefix('/'))
            {
                after
            } else {
                continue;
            };
            if let Some((child, _)) = rest.split_once('/') {
                if !child.starts_with('.') {
                    set.insert(child.to_string());
                }
            }
        }
        Ok(set.into_iter().collect())
    }

    fn label(&self) -> &str {
        &self.label
    }
}

/// Open a local Zarr directory, remote Zarr URL, or local/remote Kerchunk v1 `.json` store.
pub fn open_zarr_store(path_or_url: &str) -> Result<Arc<dyn ZarrStore>> {
    let trimmed = path_or_url.trim();
    if is_remote_url(trimmed) {
        let lower = trimmed.to_ascii_lowercase();
        let path_part = lower.split('?').next().unwrap_or(&lower);
        if path_part.ends_with(".json") {
            return Ok(Arc::new(KerchunkStore::open_url(trimmed)?));
        }
        return Ok(Arc::new(HttpStore::open(trimmed)?));
    }
    let path = Path::new(trimmed);
    if path.is_dir() {
        return Ok(Arc::new(FilesystemStore::open(path)?));
    }
    if path.is_file() {
        return Ok(Arc::new(KerchunkStore::open_path(path)?));
    }
    Err(DggsStreamError::InvalidParameter(format!(
        "Zarr input '{trimmed}' does not exist or is neither a directory nor a Kerchunk JSON file"
    )))
}

fn expand_template(raw: &str, templates: &HashMap<String, String>) -> Result<String> {
    let mut out = raw.to_string();
    for _ in 0..8 {
        let Some(start) = out.find("{{") else {
            return Ok(out);
        };
        let rest = &out[start + 2..];
        let Some(end_rel) = rest.find("}}") else {
            return Err(DggsStreamError::InvalidMetadata(format!(
                "Unclosed Kerchunk template placeholder in '{raw}'"
            )));
        };
        let name = &rest[..end_rel];
        let val = templates.get(name).ok_or_else(|| {
            DggsStreamError::InvalidMetadata(format!(
                "Unknown Kerchunk template '{{{{{name}}}}}' in '{raw}'"
            ))
        })?;
        out.replace_range(start..start + 2 + end_rel + 2, val);
    }
    Err(DggsStreamError::InvalidMetadata(format!(
        "Nested Kerchunk template recursion exceeded limit in '{raw}'"
    )))
}

fn resolve_uri(raw: &str, base_dir: Option<&Path>, base_url: Option<&str>) -> Result<String> {
    let s = raw.trim();
    if is_remote_url(s) {
        return Ok(s.to_string());
    }
    if let Some(file_rest) = s.strip_prefix("file://") {
        return Ok(file_rest.to_string());
    }
    let p = Path::new(s);
    if p.is_absolute() {
        return Ok(s.to_string());
    }
    if let Some(dir) = base_dir {
        return Ok(dir.join(p).to_string_lossy().into_owned());
    }
    if let Some(url) = base_url {
        return Ok(format!(
            "{}/{}",
            url.trim_end_matches('/'),
            s.trim_start_matches('/')
        ));
    }
    Ok(s.to_string())
}

/// Strict RFC 4648 base64 decoder for Kerchunk `"base64:..."` payloads.
pub(crate) fn decode_base64(input: &str) -> Result<Vec<u8>> {
    let clean: Vec<u8> = input.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    if !clean.len().is_multiple_of(4) {
        return Err(DggsStreamError::InvalidMetadata(
            "Invalid base64 payload length in Kerchunk reference".into(),
        ));
    }
    let val = |b: u8| -> Result<u8> {
        match b {
            b'A'..=b'Z' => Ok(b - b'A'),
            b'a'..=b'z' => Ok(b - b'a' + 26),
            b'0'..=b'9' => Ok(b - b'0' + 52),
            b'+' | b'-' => Ok(62),
            b'/' | b'_' => Ok(63),
            _ => Err(DggsStreamError::InvalidMetadata(format!(
                "Invalid base64 character '{}'",
                b as char
            ))),
        }
    };
    let mut out = Vec::with_capacity((clean.len() / 4) * 3);
    for &chunk in clean.as_chunks::<4>().0 {
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        if chunk[2] == b'=' && chunk[3] == b'=' {
            out.push((a << 2) | (b >> 4));
        } else if chunk[3] == b'=' {
            let c = val(chunk[2])?;
            out.push((a << 2) | (b >> 4));
            out.push((b << 4) | (c >> 2));
        } else {
            let c = val(chunk[2])?;
            let d = val(chunk[3])?;
            out.push((a << 2) | (b >> 4));
            out.push((b << 4) | (c >> 2));
            out.push((c << 6) | d);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::TempDir;

    #[test]
    fn filesystem_and_kerchunk_stores_read_inline_and_byte_ranges() {
        let dir = TempDir::new().unwrap();
        let zgroup = dir.path().join(".zgroup");
        std::fs::write(&zgroup, br#"{"zarr_format":2}"#).unwrap();

        let fs_store = open_zarr_store(dir.path().to_str().unwrap()).unwrap();
        assert!(!fs_store.is_remote());
        assert_eq!(
            fs_store.get(".zgroup").unwrap().unwrap(),
            br#"{"zarr_format":2}"#
        );
        assert!(fs_store.get("missing/0.0").unwrap().is_none());
        assert!(fs_store.get("../escape").is_err());

        let mut data_file = File::create(dir.path().join("blob.bin")).unwrap();
        data_file.write_all(b"HEADER").unwrap();
        let payload = [1.0f32, 2.0, 3.0, 4.0];
        let payload_bytes: Vec<u8> = payload.iter().flat_map(|v| v.to_le_bytes()).collect();
        let offset = 6u64;
        data_file.write_all(&payload_bytes).unwrap();
        data_file.flush().unwrap();

        let kerchunk_path = dir.path().join("refs.json");
        let kc = serde_json::json!({
            "version": 1,
            "templates": {"src": "blob.bin"},
            "refs": {
                ".zgroup": "{\"zarr_format\":2}",
                "inline_b64": "base64:AQIDBA==",
                "t2m/0.0": ["{{src}}", offset, payload_bytes.len()]
            }
        });
        std::fs::write(&kerchunk_path, serde_json::to_vec(&kc).unwrap()).unwrap();

        let kstore = open_zarr_store(kerchunk_path.to_str().unwrap()).unwrap();
        assert!(!kstore.is_remote());
        assert_eq!(
            kstore.get(".zgroup").unwrap().unwrap(),
            br#"{"zarr_format":2}"#
        );
        assert_eq!(kstore.get("inline_b64").unwrap().unwrap(), vec![1, 2, 3, 4]);
        assert_eq!(kstore.get("t2m/0.0").unwrap().unwrap(), payload_bytes);
        assert!(kstore.get("t2m/0.1").unwrap().is_none());
    }
}
