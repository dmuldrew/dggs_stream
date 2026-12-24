//! Zarr backing stores: local directories, HTTP/S3 object stores, and Kerchunk v1 JSON references.

use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use zarrs::storage::byte_range::{ByteRange, ByteRangeIterator, InvalidByteRangeError};
use zarrs::storage::{
    Bytes as ZarrsBytes, MaybeBytes, MaybeBytesIterator, ReadableStorageTraits, StorageError,
    StoreKey,
};

use super::decode_guard::{
    check_decoded_size, DECODED_CHUNK_SLACK_BYTES, DEFAULT_MAX_DECODED_CHUNK_BYTES,
};
use crate::error::{DggsStreamError, Result};
use crate::io::http_range::{
    encode_key, is_not_found, is_remote_url, normalize_url, RemoteHttpSource,
};

/// Key-value store backing a Zarr hierarchy or Kerchunk virtual reference table.
pub trait ZarrStore: Send + Sync {
    /// Fetch the raw bytes at `key` (slash-separated relative path), or `None` if absent.
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>>;

    /// Return the byte size of `key` if it exists, or `None` if absent.
    fn size_key(&self, key: &str) -> Result<Option<u64>> {
        Ok(self.get(key)?.map(|v| v.len() as u64))
    }

    /// Fetch `[start, start + len)` (or to EOF if `len` is `None`) from `key`, or `None` if absent.
    fn get_partial(&self, key: &str, start: u64, len: Option<usize>) -> Result<Option<Vec<u8>>> {
        let Some(bytes) = self.get(key)? else {
            return Ok(None);
        };
        let total = bytes.len() as u64;
        if start > total {
            return Err(DggsStreamError::InvalidMetadata(format!(
                "byte offset {start} exceeds length {total} for key '{key}'"
            )));
        }
        let s = start as usize;
        let end = match len {
            Some(n) => {
                let end_u64 = start.checked_add(n as u64).ok_or_else(|| {
                    DggsStreamError::InvalidMetadata("byte range overflow".into())
                })?;
                if end_u64 > total {
                    return Err(DggsStreamError::InvalidMetadata(format!(
                        "byte range {start}..{end_u64} exceeds length {total} for key '{key}'"
                    )));
                }
                end_u64 as usize
            }
            None => bytes.len(),
        };
        Ok(Some(bytes[s..end].to_vec()))
    }

    /// Whether [`get_partial`](Self::get_partial) performs true byte-range reads without fetching
    /// the whole object.
    fn supports_get_partial(&self) -> bool {
        false
    }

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

    fn size_key(&self, key: &str) -> Result<Option<u64>> {
        let path = self.key_path(key)?;
        match std::fs::metadata(&path) {
            Ok(meta) => Ok(Some(meta.len())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    fn get_partial(&self, key: &str, start: u64, len: Option<usize>) -> Result<Option<Vec<u8>>> {
        let path = self.key_path(key)?;
        let mut f = match File::open(&path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let total = f.metadata()?.len();
        if start > total {
            return Err(DggsStreamError::InvalidMetadata(format!(
                "byte offset {start} exceeds length {total} for '{}'",
                path.display()
            )));
        }
        f.seek(SeekFrom::Start(start))?;
        match len {
            Some(n) => {
                let end = start.checked_add(n as u64).ok_or_else(|| {
                    DggsStreamError::InvalidMetadata("byte range overflow".into())
                })?;
                if end > total {
                    return Err(DggsStreamError::InvalidMetadata(format!(
                        "byte range {start}..{end} exceeds length {total} for '{}'",
                        path.display()
                    )));
                }
                let mut buf = vec![0u8; n];
                f.read_exact(&mut buf)?;
                Ok(Some(buf))
            }
            None => {
                let cap = usize::try_from(total - start).unwrap_or(0);
                let mut buf = Vec::with_capacity(cap);
                f.read_to_end(&mut buf)?;
                Ok(Some(buf))
            }
        }
    }

    fn supports_get_partial(&self) -> bool {
        true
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

// Each remote handle owns its own block cache. Bound retained handles across
// objects, including cached misses. Never hold the LRU lock during I/O.
const MAX_HANDLES: usize = 16;
type HandleSlot<T> = Arc<Mutex<Option<T>>>;
struct HandleCache<K, T>(Mutex<VecDeque<(K, HandleSlot<T>)>>);

impl<K: Eq, T: Clone> HandleCache<K, T> {
    fn new() -> Self {
        Self(Mutex::new(VecDeque::new()))
    }

    fn get_or_open(&self, key: K, open: impl FnOnce() -> Result<T>) -> Result<T> {
        let poisoned = |_| DggsStreamError::StreamFailed("Zarr handle cache lock poisoned".into());
        let slot = {
            let mut entries = self.0.lock().map_err(poisoned)?;
            let slot = if let Some(i) = entries.iter().position(|(k, _)| k == &key) {
                entries.remove(i).unwrap().1
            } else {
                if entries.len() == MAX_HANDLES {
                    entries.pop_front();
                }
                Arc::new(Mutex::new(None))
            };
            entries.push_back((key, Arc::clone(&slot)));
            slot
        };
        let mut value = slot
            .lock()
            .map_err(|_| DggsStreamError::StreamFailed("Zarr handle lock poisoned".into()))?;
        if let Some(v) = value.as_ref() {
            return Ok(v.clone());
        }
        let opened = open()?;
        *value = Some(opened.clone());
        Ok(opened)
    }
}

/// Zarr store reading keys over HTTP / HTTPS / S3 via [`RemoteHttpSource`].
#[derive(Clone)]
pub struct HttpStore {
    base_url: String,
    sources: Arc<HandleCache<String, Option<Arc<RemoteHttpSource>>>>,
}

impl HttpStore {
    /// Open a remote Zarr store rooted at `base_url` (`http://`, `https://`, or `s3://`).
    pub fn open(base_url: &str) -> Result<Self> {
        let normalized = normalize_url(base_url)?;
        Ok(Self {
            base_url: normalized.trim_end_matches('/').to_string(),
            sources: Arc::new(HandleCache::new()),
        })
    }

    fn source_for(&self, key: &str) -> Result<Option<Arc<RemoteHttpSource>>> {
        let norm = normalize_key(key)?;
        let url = format!("{}/{}", self.base_url, encode_key(&norm));
        self.sources.get_or_open(norm, || {
            Ok(match RemoteHttpSource::open(&url) {
                Ok(src) => Some(Arc::new(src)),
                Err(err) if is_not_found(&err) => None,
                Err(err) => return Err(err),
            })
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
        Err(err) if is_not_found(&err) => Ok(None),
        Err(err) => Err(err),
    }
}

impl ZarrStore for HttpStore {
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let Some(src) = self.source_for(key)? else {
            return Ok(None);
        };
        let len = usize::try_from(src.total_size).map_err(|_| {
            DggsStreamError::InvalidMetadata(format!("remote object '{}' too large", src.url))
        })?;
        Ok(Some(src.read_exact_range(0, len)?))
    }

    fn size_key(&self, key: &str) -> Result<Option<u64>> {
        Ok(self.source_for(key)?.map(|s| s.total_size))
    }

    fn get_partial(&self, key: &str, start: u64, len: Option<usize>) -> Result<Option<Vec<u8>>> {
        let Some(src) = self.source_for(key)? else {
            return Ok(None);
        };
        if start > src.total_size {
            return Err(DggsStreamError::InvalidMetadata(format!(
                "byte offset {start} exceeds length {} for '{}'",
                src.total_size, src.url
            )));
        }
        let actual_len = match len {
            Some(n) => {
                let end = start.checked_add(n as u64).ok_or_else(|| {
                    DggsStreamError::InvalidMetadata("byte range overflow".into())
                })?;
                if end > src.total_size {
                    return Err(DggsStreamError::InvalidMetadata(format!(
                        "byte range {start}..{end} exceeds length {} for '{}'",
                        src.total_size, src.url
                    )));
                }
                n
            }
            None => usize::try_from(src.total_size - start).map_err(|_| {
                DggsStreamError::InvalidMetadata(format!("remote object '{}' too large", src.url))
            })?,
        };
        Ok(Some(src.read_exact_range(start, actual_len)?))
    }

    fn supports_get_partial(&self) -> bool {
        true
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
    local_files: HandleCache<PathBuf, Arc<Mutex<File>>>,
    remote_sources: HandleCache<String, Arc<RemoteHttpSource>>,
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
            local_files: HandleCache::new(),
            remote_sources: HandleCache::new(),
        })
    }

    fn open_local_file(&self, path: &Path) -> Result<Arc<Mutex<File>>> {
        self.local_files.get_or_open(path.to_owned(), || {
            let opened = File::open(path).map_err(|e| {
                DggsStreamError::InvalidParameter(format!(
                    "Failed to open Kerchunk target '{}': {e}",
                    path.display()
                ))
            })?;
            Ok(Arc::new(Mutex::new(opened)))
        })
    }

    fn open_remote_source(&self, uri: &str) -> Result<Arc<RemoteHttpSource>> {
        self.remote_sources
            .get_or_open(uri.to_owned(), || RemoteHttpSource::open(uri).map(Arc::new))
    }

    fn read_local_range(&self, path: &Path, offset: u64, length: usize) -> Result<Vec<u8>> {
        let file_arc = self.open_local_file(path)?;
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
        let src_arc = self.open_remote_source(uri)?;
        let actual_len = if length == usize::MAX {
            usize::try_from(src_arc.total_size.saturating_sub(offset)).map_err(|_| {
                DggsStreamError::InvalidMetadata("Kerchunk remote target too large".into())
            })?
        } else {
            length
        };
        src_arc.read_exact_range(offset, actual_len)
    }

    fn entry_byte_len(&self, entry: &KerchunkEntry) -> Result<u64> {
        match entry {
            KerchunkEntry::Inline(bytes) => Ok(bytes.len() as u64),
            KerchunkEntry::Range {
                uri,
                offset,
                length,
            } => {
                if *length != usize::MAX {
                    return Ok(*length as u64);
                }
                if is_remote_url(uri) {
                    let src = self.open_remote_source(uri)?;
                    Ok(src.total_size.saturating_sub(*offset))
                } else {
                    let file_arc = self.open_local_file(Path::new(uri))?;
                    let f = file_arc.lock().map_err(|_| {
                        DggsStreamError::StreamFailed("Kerchunk file handle lock poisoned".into())
                    })?;
                    Ok(f.metadata()?.len().saturating_sub(*offset))
                }
            }
        }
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

    fn size_key(&self, key: &str) -> Result<Option<u64>> {
        let norm = normalize_key(key)?;
        let Some(entry) = self.refs.get(&norm) else {
            return Ok(None);
        };
        self.entry_byte_len(entry).map(Some)
    }

    fn get_partial(&self, key: &str, start: u64, len: Option<usize>) -> Result<Option<Vec<u8>>> {
        let norm = normalize_key(key)?;
        let Some(entry) = self.refs.get(&norm) else {
            return Ok(None);
        };
        let entry_len = self.entry_byte_len(entry)?;
        if start > entry_len {
            return Err(DggsStreamError::InvalidMetadata(format!(
                "byte offset {start} exceeds length {entry_len} for Kerchunk key '{norm}'"
            )));
        }
        let actual_len = match len {
            Some(n) => {
                let end = start.checked_add(n as u64).ok_or_else(|| {
                    DggsStreamError::InvalidMetadata("byte range overflow".into())
                })?;
                if end > entry_len {
                    return Err(DggsStreamError::InvalidMetadata(format!(
                        "byte range {start}..{end} exceeds length {entry_len} for Kerchunk key '{norm}'"
                    )));
                }
                n
            }
            None => usize::try_from(entry_len - start).map_err(|_| {
                DggsStreamError::InvalidMetadata("Kerchunk byte range too large".into())
            })?,
        };
        match entry {
            KerchunkEntry::Inline(bytes) => {
                let s = start as usize;
                Ok(Some(bytes[s..s + actual_len].to_vec()))
            }
            KerchunkEntry::Range { uri, offset, .. } => {
                let abs_offset = offset.checked_add(start).ok_or_else(|| {
                    DggsStreamError::InvalidMetadata("Kerchunk byte offset overflow".into())
                })?;
                if is_remote_url(uri) {
                    self.read_remote_range(uri, abs_offset, actual_len)
                        .map(Some)
                } else {
                    self.read_local_range(Path::new(uri), abs_offset, actual_len)
                        .map(Some)
                }
            }
        }
    }

    fn supports_get_partial(&self) -> bool {
        true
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

/// Adapter exposing any [`ZarrStore`] plus optional consolidated metadata to [`zarrs`] as a
/// synchronous [`ReadableStorageTraits`] backend with byte-range read support.
pub(crate) struct ZarrsStoreAdapter {
    inner: Arc<dyn ZarrStore>,
    consolidated: HashMap<String, ZarrsBytes>,
    /// Largest decoded chunk any opened array declares, plus slack; 0 until one
    /// registers. Bounds how far a chunk's compression stream may expand.
    max_decoded_chunk: Arc<AtomicU64>,
}

impl std::fmt::Debug for ZarrsStoreAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ZarrsStoreAdapter")
            .field("label", &self.inner.label())
            .field("consolidated_keys", &self.consolidated.len())
            .finish()
    }
}

impl ZarrsStoreAdapter {
    pub(crate) fn new(inner: Arc<dyn ZarrStore>, consolidated: HashMap<String, Vec<u8>>) -> Self {
        let consolidated = consolidated
            .into_iter()
            .map(|(k, v)| (k.trim_matches('/').to_string(), ZarrsBytes::from(v)))
            .collect();
        Self {
            inner,
            consolidated,
            max_decoded_chunk: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Raise the decoded-size limit to cover an array whose chunks decode to
    /// `chunk_bytes` bytes.
    pub(crate) fn register_chunk_bytes(&self, chunk_bytes: u64) {
        self.max_decoded_chunk.fetch_max(
            chunk_bytes.saturating_add(DECODED_CHUNK_SLACK_BYTES),
            Ordering::Relaxed,
        );
    }
}

/// Metadata documents are JSON, never codec streams.
fn is_metadata_key(key: &str) -> bool {
    let leaf = key.rsplit('/').next().unwrap_or(key);
    matches!(
        leaf,
        ".zarray" | ".zattrs" | ".zgroup" | ".zmetadata" | "zarr.json"
    )
}

fn guard_chunk(
    limit: &AtomicU64,
    key: &str,
    bytes: &[u8],
) -> std::result::Result<(), StorageError> {
    if is_metadata_key(key) {
        return Ok(());
    }
    let limit = match limit.load(Ordering::Relaxed) {
        0 => DEFAULT_MAX_DECODED_CHUNK_BYTES,
        n => n,
    };
    check_decoded_size(bytes, limit)
        .map_err(|msg| StorageError::Other(format!("key '{key}': {msg}")))
}

#[inline]
fn to_storage_err(err: DggsStreamError) -> StorageError {
    StorageError::Other(err.to_string())
}

impl ReadableStorageTraits for ZarrsStoreAdapter {
    fn get(&self, key: &StoreKey) -> std::result::Result<MaybeBytes, StorageError> {
        let k = key.as_str().trim_matches('/');
        if let Some(bytes) = self.consolidated.get(k) {
            return Ok(Some(bytes.clone()));
        }
        if k.is_empty() {
            return Ok(None);
        }
        let bytes = self.inner.get(k).map_err(to_storage_err)?;
        if let Some(b) = &bytes {
            guard_chunk(&self.max_decoded_chunk, k, b)?;
        }
        Ok(bytes.map(ZarrsBytes::from))
    }

    fn get_partial_many<'a>(
        &'a self,
        key: &StoreKey,
        byte_ranges: ByteRangeIterator<'a>,
    ) -> std::result::Result<MaybeBytesIterator<'a>, StorageError> {
        let k = key.as_str().trim_matches('/');
        if let Some(data) = self.consolidated.get(k).cloned() {
            let out = Box::new(byte_ranges.map(move |byte_range| {
                let total = data.len() as u64;
                let invalid = match byte_range {
                    ByteRange::FromStart(offset, len) => offset + len.unwrap_or(0) > total,
                    ByteRange::Suffix(len) => len > total,
                };
                if invalid {
                    return Err(InvalidByteRangeError::new(byte_range, total).into());
                }
                let range = byte_range.to_range_usize(total);
                Ok(data.slice(range))
            }));
            return Ok(Some(out));
        }
        if k.is_empty() {
            return Ok(None);
        }
        let Some(total) = self.inner.size_key(k).map_err(to_storage_err)? else {
            return Ok(None);
        };
        let key_owned = k.to_string();
        let inner = Arc::clone(&self.inner);
        let limit = Arc::clone(&self.max_decoded_chunk);
        let out = Box::new(byte_ranges.map(move |byte_range| {
            let valid = match byte_range {
                ByteRange::FromStart(offset, len) => offset
                    .checked_add(len.unwrap_or(0))
                    .is_some_and(|end| end <= total),
                ByteRange::Suffix(len) => len <= total,
            };
            if !valid {
                return Err(InvalidByteRangeError::new(byte_range, total).into());
            }
            let start = byte_range.start(total);
            let len_u64 = byte_range.length(total);
            if len_u64 == 0 {
                return Ok(ZarrsBytes::new());
            }
            let len = usize::try_from(len_u64)
                .map_err(|_| StorageError::Other("byte range exceeds usize".into()))?;
            let bytes = inner
                .get_partial(&key_owned, start, Some(len))
                .map_err(to_storage_err)?
                .ok_or_else(|| StorageError::Other(format!("key '{key_owned}' disappeared")))?;
            // Shard subchunks arrive as byte ranges: each is its own codec stream.
            guard_chunk(&limit, &key_owned, &bytes)?;
            Ok(ZarrsBytes::from(bytes))
        }));
        Ok(Some(out))
    }

    fn size_key(&self, key: &StoreKey) -> std::result::Result<Option<u64>, StorageError> {
        let k = key.as_str().trim_matches('/');
        if let Some(bytes) = self.consolidated.get(k) {
            return Ok(Some(bytes.len() as u64));
        }
        if k.is_empty() {
            return Ok(None);
        }
        self.inner.size_key(k).map_err(to_storage_err)
    }

    fn supports_get_partial(&self) -> bool {
        self.inner.supports_get_partial()
    }
}

/// Whether a remote URL names a Kerchunk JSON file. An HTTP URL may end in a query; an S3 key
/// is a plain name, which may hold a `?`.
fn is_kerchunk_url(url: &str) -> bool {
    let lower = url.to_ascii_lowercase();
    let path = match lower.split_once('?') {
        Some((path, _)) if !lower.starts_with("s3://") => path,
        _ => &lower,
    };
    path.ends_with(".json")
}

/// Open a local Zarr directory, remote Zarr URL, or local/remote Kerchunk v1 `.json` store.
pub fn open_zarr_store(path_or_url: &str) -> Result<Arc<dyn ZarrStore>> {
    let trimmed = path_or_url.trim();
    if is_remote_url(trimmed) {
        if is_kerchunk_url(trimmed) {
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
        // A manifest on a public host must not steer the scan at loopback, private or
        // link-local (cloud metadata) endpoints reachable from the operator's network.
        // A manifest served from such a host was chosen by the operator and may.
        if base_dir.is_none() {
            if let Some(base) = base_url {
                if url_targets_non_public_host(s) && !url_targets_non_public_host(base) {
                    return Err(DggsStreamError::InvalidMetadata(format!(
                        "remote Kerchunk manifest references non-public endpoint '{s}'"
                    )));
                }
            }
        }
        return Ok(s.to_string());
    }
    // A manifest fetched over the network must not direct the scan at the operator's
    // local files: only remote URLs and paths relative to the manifest URL are allowed.
    if base_dir.is_none()
        && base_url.is_some()
        && (s.starts_with("file://") || is_rooted_local_path(s))
    {
        return Err(DggsStreamError::InvalidMetadata(format!(
            "remote Kerchunk manifest references local path '{s}'"
        )));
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

/// Whether `s` is rooted on some platform: absolute here, or starting with `/` or `\`,
/// or with a drive letter (`C:`). `Path::is_absolute` alone differs by OS: on Windows
/// `/etc/passwd` is not absolute, and on Unix `C:\Windows` is not, so a check on it
/// would accept a manifest's local reference on one platform and reject it on another.
fn is_rooted_local_path(s: &str) -> bool {
    let b = s.as_bytes();
    Path::new(s).is_absolute()
        || s.starts_with('/')
        || s.starts_with('\\')
        || (b.len() >= 2 && b[0].is_ascii_alphabetic() && b[1] == b':')
}

/// Whether `raw` names a loopback, private, link-local, CGNAT, unspecified or
/// `localhost` destination. Hostnames are not resolved: DNS that points a public name at
/// an internal address is outside what a manifest check can see.
fn url_targets_non_public_host(raw: &str) -> bool {
    use std::net::{Ipv4Addr, Ipv6Addr};
    use url::Host;

    fn v4(ip: Ipv4Addr) -> bool {
        let o = ip.octets();
        ip.is_loopback()
            || ip.is_private()
            || ip.is_link_local()
            || ip.is_unspecified()
            || ip.is_broadcast()
            || o[0] == 0
            || (o[0] == 100 && (o[1] & 0xC0) == 64) // 100.64.0.0/10 shared address space
    }
    fn v6(ip: Ipv6Addr) -> bool {
        if let Some(mapped) = ip.to_ipv4_mapped() {
            return v4(mapped);
        }
        let seg0 = ip.segments()[0];
        ip.is_loopback()
            || ip.is_unspecified()
            || (seg0 & 0xFE00) == 0xFC00 // fc00::/7 unique local
            || (seg0 & 0xFFC0) == 0xFE80 // fe80::/10 link local
    }

    let Ok(url) = url::Url::parse(raw) else {
        return false;
    };
    match url.host() {
        Some(Host::Ipv4(ip)) => v4(ip),
        Some(Host::Ipv6(ip)) => v6(ip),
        Some(Host::Domain(d)) => {
            let d = d.trim_end_matches('.').to_ascii_lowercase();
            d == "localhost" || d.ends_with(".localhost")
        }
        None => false,
    }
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

    #[test]
    fn kerchunk_urls_are_told_by_their_name() {
        for url in [
            "s3://b/refs.json",
            "S3://b/refs?west.JSON",
            "https://h/refs.json",
            "https://h/refs.json?token=x",
        ] {
            assert!(is_kerchunk_url(url), "{url}");
        }
        for url in [
            "s3://b/refs.json?west",
            "s3://b/a.zarr",
            "https://h/a?b=c.json",
        ] {
            assert!(!is_kerchunk_url(url), "{url}");
        }
    }

    #[test]
    fn adapter_bounds_chunk_decompression_by_registered_chunk_size() {
        use std::io::Write as _;
        let mut enc = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::best());
        enc.write_all(&vec![0u8; 8 * 1024 * 1024]).unwrap();
        let bomb = enc.finish().unwrap();

        let limit = AtomicU64::new(0);
        // Default cap (256 MiB) admits an 8 MiB stream...
        assert!(guard_chunk(&limit, "temp/0.0.0", &bomb).is_ok());
        // ...but once the array declares 64 KiB chunks, it is a bomb.
        limit.store(64 * 1024 + DECODED_CHUNK_SLACK_BYTES, Ordering::Relaxed);
        assert!(guard_chunk(&limit, "temp/0.0.0", &bomb).is_err());
        assert!(guard_chunk(&limit, "temp/c/0/0/0", &bomb).is_err());
        // Metadata documents are never treated as codec streams.
        assert!(guard_chunk(&limit, "temp/.zarray", &bomb).is_ok());
        assert!(guard_chunk(&limit, "zarr.json", &bomb).is_ok());
    }

    /// Serve every request with the status its path ends in (`/run404/403` answers 403).
    fn serve_status_from_path() -> String {
        use std::io::{BufRead, BufReader, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let head: Vec<String> = BufReader::new(&stream)
                    .lines()
                    .map_while(|line| line.ok().filter(|l| !l.is_empty()))
                    .collect();
                let status = head
                    .first()
                    .and_then(|line| line.split(' ').nth(1)?.rsplit('/').next())
                    .unwrap_or("500");
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status} Status\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
            }
        });
        base
    }

    #[test]
    fn only_http_404_means_a_missing_remote_object() {
        let base = serve_status_from_path();
        // The URL of every request contains "404"; only the status may decide.
        let store = HttpStore::open(&format!("{base}/run404")).unwrap();
        assert!(store.get("t2m/404").unwrap().is_none());
        assert!(store.size_key("t2m/404").unwrap().is_none());
        for status in ["403", "503"] {
            let err = store.get(&format!("t2m/{status}")).unwrap_err().to_string();
            assert!(err.contains(&format!("HTTP {status}")), "{err}");
        }

        let manifest =
            |status: &str| match KerchunkStore::open_url(&format!("{base}/run404/{status}")) {
                Ok(_) => panic!("opened a manifest answered with {status}"),
                Err(err) => err.to_string(),
            };
        assert!(manifest("404").contains("returned 404 Not Found"));
        assert!(manifest("403").contains("HTTP 403"));
    }

    #[test]
    fn remote_manifest_rejects_local_references() {
        let base = Some("https://example.com/data");
        assert!(resolve_uri("/etc/passwd", None, base).is_err());
        assert!(resolve_uri("file:///etc/passwd", None, base).is_err());
        // Rooted on any platform, whatever the host OS treats as absolute.
        assert!(resolve_uri(r"\\server\share\x", None, base).is_err());
        assert!(resolve_uri(r"C:\Windows\win.ini", None, base).is_err());
        assert!(resolve_uri("C:/Windows/win.ini", None, base).is_err());
        assert_eq!(
            resolve_uri("chunks/0.0", None, base).unwrap(),
            "https://example.com/data/chunks/0.0"
        );
        assert_eq!(
            resolve_uri("s3://bucket/key", None, base).unwrap(),
            "s3://bucket/key"
        );
        for internal in [
            "http://127.0.0.1:8080/x",
            "http://169.254.169.254/latest/meta-data/",
            "http://10.0.0.5/x",
            "http://192.168.1.1/x",
            "http://100.64.0.1/x",
            "http://[::1]/x",
            "http://[fd00::1]/x",
            "http://[::ffff:127.0.0.1]/x",
            "http://localhost/x",
            "http://api.localhost./x",
        ] {
            assert!(resolve_uri(internal, None, base).is_err(), "{internal}");
        }
        assert!(resolve_uri("https://data.example.org/x.nc", None, base).is_ok());
        // An operator-chosen internal manifest may reference internal endpoints.
        assert!(resolve_uri("http://10.0.0.5/x", None, Some("http://10.0.0.4/m")).is_ok());
        // Local manifests keep resolving local paths.
        assert_eq!(
            resolve_uri("/data/x.nc", Some(Path::new("/m")), None).unwrap(),
            "/data/x.nc"
        );
    }
    use std::io::Write;
    use tempfile::TempDir;

    #[test]
    fn bounded_handles_reuse_recent_entries_and_retry_errors() {
        let cache = HandleCache::new();
        for i in 0..MAX_HANDLES {
            cache.get_or_open(i, || Ok(i)).unwrap();
        }
        cache.get_or_open(0, || panic!("cached")).unwrap();
        cache.get_or_open(MAX_HANDLES, || Ok(42)).unwrap();
        assert_eq!(cache.0.lock().unwrap().len(), MAX_HANDLES);
        cache.get_or_open(0, || panic!("recent")).unwrap();
        assert!(cache
            .get_or_open(1, || Err(DggsStreamError::StreamFailed("retry".into())))
            .is_err());
        assert_eq!(cache.get_or_open(1, || Ok(19)).unwrap(), 19);
    }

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

        // Partial reads via ZarrsStoreAdapter (FromStart, Suffix, consolidated, and missing keys).
        let mut cons = HashMap::new();
        cons.insert("cons.json".to_string(), br#"{"ok":true}"#.to_vec());
        let adapter = ZarrsStoreAdapter::new(Arc::clone(&kstore), cons);
        assert!(adapter.supports_get_partial());
        assert_eq!(
            adapter
                .size_key(&StoreKey::new("t2m/0.0").unwrap())
                .unwrap(),
            Some(16)
        );
        assert!(adapter
            .size_key(&StoreKey::new("t2m/0.1").unwrap())
            .unwrap()
            .is_none());
        let parts: Vec<Vec<u8>> = adapter
            .get_partial_many(
                &StoreKey::new("t2m/0.0").unwrap(),
                Box::new([ByteRange::FromStart(4, Some(4)), ByteRange::Suffix(4)].into_iter()),
            )
            .unwrap()
            .unwrap()
            .map(|r| r.unwrap().to_vec())
            .collect();
        assert_eq!(parts[0], payload_bytes[4..8]);
        assert_eq!(parts[1], payload_bytes[12..16]);
        let cons_slice = adapter
            .get_partial(&StoreKey::new("cons.json").unwrap(), ByteRange::Suffix(5))
            .unwrap()
            .unwrap();
        assert_eq!(cons_slice.as_ref(), b"true}");
    }
}
