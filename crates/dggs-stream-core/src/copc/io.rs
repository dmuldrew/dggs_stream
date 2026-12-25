//! Byte-range reader for local files, in-memory buffers, and remote HTTP/S3 URLs.

use std::fs::File;
#[cfg(not(unix))]
use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;

use crate::error::{DggsStreamError, Result};
use crate::io::http_range::{is_remote_url, RemoteHttpSource, RemoteSourceFactory};

enum Backend {
    Local(File),
    Remote(Arc<RemoteHttpSource>),
    Memory(Arc<[u8]>),
}

/// Random-access byte-range source over a local LAS/COPC file, remote URL (`http://`,
/// `https://`, `s3://`), or in-memory byte slice, tracking range-read telemetry.
pub struct CopcByteSource {
    backend: Backend,
    len: u64,
    bytes_read: u64,
    range_requests: u64,
}

impl CopcByteSource {
    /// Open `path` locally or as a remote HTTP/HTTPS/S3 URL.
    pub fn open(path: &str, remote_factory: Option<&RemoteSourceFactory>) -> Result<Self> {
        if is_remote_url(path) {
            let path = path.trim();
            let source = match remote_factory {
                Some(factory) => factory.open(path)?,
                None => Arc::new(RemoteHttpSource::open(path)?),
            };
            let len = source.total_size;
            Ok(Self {
                backend: Backend::Remote(source),
                len,
                bytes_read: 0,
                range_requests: 0,
            })
        } else {
            let local_path = path.strip_prefix("file://").unwrap_or(path);
            let file = File::open(local_path).map_err(|e| {
                DggsStreamError::InvalidParameter(format!("cannot open point cloud '{path}': {e}"))
            })?;
            let len = file.metadata()?.len();
            Ok(Self {
                backend: Backend::Local(file),
                len,
                bytes_read: 0,
                range_requests: 0,
            })
        }
    }

    /// Wrap an in-memory byte buffer (useful for testing without disk I/O).
    pub fn from_bytes(bytes: impl Into<Arc<[u8]>>) -> Self {
        let data: Arc<[u8]> = bytes.into();
        let len = data.len() as u64;
        Self {
            backend: Backend::Memory(data),
            len,
            bytes_read: 0,
            range_requests: 0,
        }
    }

    /// Total length of the underlying file or object in bytes.
    pub fn len(&self) -> u64 {
        self.len
    }

    /// Whether the underlying file or object has zero bytes.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Cumulative payload bytes returned by `read_range`.
    pub fn bytes_read(&self) -> u64 {
        self.bytes_read
    }

    /// Number of range requests issued.
    pub fn range_requests(&self) -> u64 {
        self.range_requests
    }

    /// Read exact byte range `[offset, offset + len)`.
    pub fn read_range(&mut self, offset: u64, len: usize) -> Result<Vec<u8>> {
        if len == 0 {
            return Ok(Vec::new());
        }
        let end = offset
            .checked_add(len as u64)
            .ok_or_else(|| DggsStreamError::InvalidMetadata("COPC byte range overflow".into()))?;
        if end > self.len {
            return Err(DggsStreamError::InvalidMetadata(format!(
                "COPC byte range [{offset}..{end}) exceeds file size {} bytes",
                self.len
            )));
        }
        let out = match &mut self.backend {
            Backend::Local(file) => read_local_exact(file, offset, len)?,
            Backend::Remote(remote) => remote.read_exact_range(offset, len)?,
            Backend::Memory(buf) => {
                let start = offset as usize;
                buf[start..start + len].to_vec()
            }
        };
        self.bytes_read += out.len() as u64;
        self.range_requests += 1;
        Ok(out)
    }
}

fn read_local_exact(file: &mut File, offset: u64, len: usize) -> Result<Vec<u8>> {
    let mut buf = vec![0u8; len];
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_exact_at(&mut buf, offset)?;
    }
    #[cfg(not(unix))]
    {
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(&mut buf)?;
    }
    Ok(buf)
}
