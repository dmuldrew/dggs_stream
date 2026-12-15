//! Remote source orchestration over transport and byte caching.

use std::sync::Arc;

use crate::error::{DggsStreamError, Result};

use super::cache::ByteCache;
use super::transport::{HttpTransport, ProbeResult, RemoteTransport};
use super::{normalize_url, DEFAULT_BLOCK_SIZE};

/// Shared, thread-safe connection and block-cache state for a remote GeoTIFF
pub struct RemoteHttpSource {
    pub url: String,
    pub total_size: u64,
    pub(super) transport: Box<dyn RemoteTransport>,
    pub(super) cache: ByteCache,
}

/// Factory opening a [`RemoteHttpSource`] for a path. Engine adapters (e.g.
/// the DuckDB file-system layer) supply one to route raster reads through
/// their own credentials and remote file handling; the built-in HTTP/S3
/// client is used when no factory is supplied.
type RemoteSourceOpener = dyn Fn(&str) -> Result<Arc<RemoteHttpSource>> + Send + Sync;

#[derive(Clone)]
pub struct RemoteSourceFactory(Arc<RemoteSourceOpener>, u64);

impl RemoteSourceFactory {
    /// Wrap a source-opening closure.
    pub fn new<F>(f: F) -> Self
    where
        F: Fn(&str) -> Result<Arc<RemoteHttpSource>> + Send + Sync + 'static,
    {
        static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self(Arc::new(f), id)
    }

    /// An identifier shared by this factory and its clones, and by no other
    /// factory created in this process.
    pub fn id(&self) -> u64 {
        self.1
    }

    /// Open a remote byte source for path.
    pub fn open(&self, path: &str) -> Result<Arc<RemoteHttpSource>> {
        (self.0)(path)
    }
}

impl std::fmt::Debug for RemoteSourceFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RemoteSourceFactory")
    }
}

impl RemoteHttpSource {
    /// Open a remote GeoTIFF, probing byte-range support and fetching the initial header block
    pub fn open(raw_url: &str) -> Result<Self> {
        let url = normalize_url(raw_url)?;
        let transport = HttpTransport::new(&url)?;
        Self::from_transport(url, Box::new(transport))
    }

    /// Open a source over a caller-provided transport, probing its size and
    /// fetching the initial header block.
    pub fn from_transport(url: String, transport: Box<dyn RemoteTransport>) -> Result<Self> {
        let probe = transport.probe(DEFAULT_BLOCK_SIZE)?;

        let (cache, total_size) = match probe {
            ProbeResult::Complete { data, total_size } => (
                ByteCache::new_with_complete(data, DEFAULT_BLOCK_SIZE),
                total_size,
            ),
            ProbeResult::Partial { data, total_size } => (
                ByteCache::new_with_initial_block(data, DEFAULT_BLOCK_SIZE),
                total_size,
            ),
        };

        Ok(Self {
            url,
            total_size,
            transport,
            cache,
        })
    }

    /// Configured block size in bytes
    pub fn block_size(&self) -> usize {
        self.cache.block_size()
    }

    /// Returns whether this source holds the complete file locally in memory
    pub fn is_complete_file(&self) -> bool {
        self.cache.is_complete()
    }

    /// Fetch an arbitrary byte range directly from the remote server with retry
    #[allow(clippy::result_large_err)]
    pub fn fetch_range(&self, start: u64, end: u64) -> Result<Vec<u8>> {
        // Servers that ignore Range headers hand us the complete file at probe
        // time; serve ranged requests from that cache — the server could not
        // answer them over HTTP anyway.
        if self.cache.is_complete() && start <= end && end < self.total_size {
            let mut buf = vec![0u8; (end - start + 1) as usize];
            if let Some(n) = self.cache.copy_from_complete(start, &mut buf)? {
                // A custom transport may report a total_size beyond the body it
                // delivered; never hand back a silently short range.
                if n != buf.len() {
                    return Err(DggsStreamError::InvalidParameter(format!(
                        "Cached remote file holds {n} of {} requested bytes at offset {start}",
                        buf.len()
                    )));
                }
                return Ok(buf);
            }
        }
        self.transport
            .fetch_range(start, end, Some(self.total_size))
    }

    /// Whether a direct chunk read can already be served by one cached block.
    pub(crate) fn has_cached_chunk(&self, offset: u64, length: u64) -> bool {
        let size = self.cache.block_size() as u64;
        let within = offset % size;
        self.cache
            .get_block(offset / size)
            .ok()
            .flatten()
            .is_some_and(|b| length <= (b.len() as u64).saturating_sub(within))
    }

    /// Read bytes starting at `offset` directly into `out`, using the block cache for small reads.
    /// Eliminates intermediate buffer allocations.
    ///
    /// # Short Read Contract
    /// If `offset + out.len() > total_size`, only available bytes up to `total_size` are copied,
    /// and the actual number of copied bytes is returned (`< out.len()`).
    /// If `offset >= total_size`, `Ok(0)` is returned.
    pub fn read_range_into(&self, offset: u64, out: &mut [u8]) -> Result<usize> {
        if offset >= self.total_size || out.is_empty() {
            return Ok(0);
        }

        let actual_len = out.len().min((self.total_size - offset) as usize);

        // 1. Fast path: check explicit complete-file cache
        if let Some(n) = self
            .cache
            .copy_from_complete(offset, &mut out[..actual_len])?
        {
            return Ok(n);
        }

        let block_size = self.cache.block_size();
        let block_idx = offset / block_size as u64;
        let block_start = block_idx * block_size as u64;
        let offset_in_block = (offset - block_start) as usize;

        // 2. Fast path: check block cache
        if actual_len <= block_size - offset_in_block {
            if let Some(block) = self.cache.get_block(block_idx)? {
                if offset_in_block < block.len() {
                    let available = (block.len() - offset_in_block).min(actual_len);
                    out[..available]
                        .copy_from_slice(&block[offset_in_block..offset_in_block + available]);
                    return Ok(available);
                }
            }
        }

        // 3. Multi-block cross-boundary read:
        // A request spanning blocks needs one exact range fetch. Returning the
        // tail of the first block would silently truncate a TIFF chunk payload.
        if actual_len > block_size - offset_in_block {
            let fetched = self.transport.fetch_range(
                offset,
                offset + actual_len as u64 - 1,
                Some(self.total_size),
            )?;
            out[..actual_len].copy_from_slice(&fetched);
            return Ok(actual_len);
        }

        // 4. Slow path: fetch block without holding cache write lock to allow parallel fetches
        let block_end = (block_start + block_size as u64).min(self.total_size);
        let fetched_bytes =
            self.transport
                .fetch_range(block_start, block_end - 1, Some(self.total_size))?;
        let block_arc = Arc::new(fetched_bytes);

        let final_block = self.cache.insert_block(block_idx, block_arc)?;

        let available = (final_block.len().saturating_sub(offset_in_block)).min(actual_len);
        out[..available]
            .copy_from_slice(&final_block[offset_in_block..offset_in_block + available]);
        Ok(available)
    }

    /// Read bytes starting at `offset` up to `len` bytes, using the block cache for small reads.
    /// Truncates the returned buffer if reading across EOF.
    pub fn read_range(&self, offset: u64, len: usize) -> Result<Vec<u8>> {
        let mut buf = vec![0u8; len];
        let n = self.read_range_into(offset, &mut buf)?;
        buf.truncate(n);
        Ok(buf)
    }

    /// Read exactly `len` bytes starting at `offset`.
    ///
    /// # Strict Read Contract
    /// Unlike [`read_range`](Self::read_range), this method guarantees returning exactly `len` bytes.
    /// If `offset + len > total_size` or if the underlying transport fails to read
    /// the full requested range, it returns an error rather than a partial buffer.
    pub fn read_exact_range(&self, offset: u64, len: usize) -> Result<Vec<u8>> {
        if offset > self.total_size {
            return Err(DggsStreamError::InvalidParameter(format!(
                "read_exact_range: offset {} extends beyond file of {} bytes",
                offset, self.total_size
            )));
        }
        if len == 0 {
            return Ok(Vec::new());
        }
        if len as u64 > self.total_size - offset {
            return Err(DggsStreamError::InvalidParameter(format!(
                "read_exact_range: requested {} bytes at offset {} extends beyond file of {} bytes",
                len, offset, self.total_size
            )));
        }
        let buf = self.read_range(offset, len)?;
        if buf.len() != len {
            return Err(DggsStreamError::InvalidParameter(format!(
                "read_exact_range: expected {} bytes at offset {}, got {}",
                len,
                offset,
                buf.len()
            )));
        }
        Ok(buf)
    }
}
