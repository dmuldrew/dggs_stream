//! `Read + Seek` adaptation over a remote HTTP source.

use std::io::{Read, Seek, SeekFrom};
use std::sync::{Arc, Mutex};

use super::source::RemoteHttpSource;

/// A streaming reader implementing `Read + Seek` over a remote HTTP GeoTIFF.
/// Used directly by `tiff::decoder::Decoder` to parse headers and fetch chunks on-demand.
#[derive(Clone)]
pub struct HttpRangeReader {
    pub source: Arc<RemoteHttpSource>,
    pub cursor: u64,
    overlay: Option<Arc<ReadOverlay>>,
}

/// Bytes of one range of a remote file that are already in memory. An [`HttpRangeReader`]
/// built with [`HttpRangeReader::with_overlay`] serves reads inside the staged range from
/// it instead of fetching them again.
#[derive(Debug, Default)]
pub struct ReadOverlay {
    staged: Mutex<Option<(u64, Vec<u8>)>>,
}

impl ReadOverlay {
    /// Serve `bytes` for the file range starting at `offset` until [`Self::clear`].
    pub fn stage(&self, offset: u64, bytes: &[u8]) {
        if let Ok(mut staged) = self.staged.lock() {
            let mut buf = staged.take().map(|(_, buf)| buf).unwrap_or_default();
            buf.clear();
            buf.extend_from_slice(bytes);
            *staged = Some((offset, buf));
        }
    }

    /// Stop serving the staged bytes (the allocation is kept for the next stage).
    pub fn clear(&self) {
        if let Ok(mut staged) = self.staged.lock() {
            if let Some((offset, buf)) = staged.as_mut() {
                *offset = 0;
                buf.clear();
            }
        }
    }

    /// Copy staged bytes at `cursor` into `out`. `Ok(n)` with `n > 0` when `cursor` is inside
    /// the staged range; otherwise `Ok(0)`, with `out_len` cut to stop at the range's start.
    fn read_at(&self, cursor: u64, out: &mut [u8], out_len: &mut usize) -> std::io::Result<usize> {
        let staged = self
            .staged
            .lock()
            .map_err(|_| std::io::Error::other("remote read overlay lock poisoned"))?;
        let Some((start, bytes)) = staged.as_ref() else {
            return Ok(0);
        };
        let end = start + bytes.len() as u64;
        if cursor >= *start && cursor < end {
            let from = (cursor - start) as usize;
            let n = (*out_len).min(bytes.len() - from);
            out[..n].copy_from_slice(&bytes[from..from + n]);
            return Ok(n);
        }
        if cursor < *start && cursor + *out_len as u64 > *start {
            // Read up to the staged range; the next read starts inside it.
            *out_len = (*start - cursor) as usize;
        }
        Ok(0)
    }
}

impl HttpRangeReader {
    /// Create a new reader with its cursor positioned at offset 0
    pub fn new(source: Arc<RemoteHttpSource>) -> Self {
        Self {
            source,
            cursor: 0,
            overlay: None,
        }
    }

    /// A reader that serves reads inside `overlay`'s staged range from memory.
    pub fn with_overlay(source: Arc<RemoteHttpSource>, overlay: Arc<ReadOverlay>) -> Self {
        Self {
            source,
            cursor: 0,
            overlay: Some(overlay),
        }
    }
}

impl Read for HttpRangeReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.cursor >= self.source.total_size || buf.is_empty() {
            return Ok(0);
        }

        let mut to_read = buf
            .len()
            .min((self.source.total_size - self.cursor) as usize);
        if let Some(overlay) = &self.overlay {
            let n = overlay.read_at(self.cursor, buf, &mut to_read)?;
            if n > 0 {
                self.cursor += n as u64;
                return Ok(n);
            }
        }
        let bytes_read = self
            .source
            .read_range_into(self.cursor, &mut buf[..to_read])
            .map_err(|e| std::io::Error::other(e.to_string()))?;

        self.cursor += bytes_read as u64;
        Ok(bytes_read)
    }
}

impl Seek for HttpRangeReader {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        let new_cursor = match pos {
            SeekFrom::Start(offset) => offset,
            SeekFrom::Current(delta) => {
                let curr = self.cursor as i64;
                let target = curr + delta;
                if target < 0 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "Cannot seek before start of file",
                    ));
                }
                target as u64
            }
            SeekFrom::End(delta) => {
                let end = self.source.total_size as i64;
                let target = end + delta;
                if target < 0 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "Cannot seek before start of file",
                    ));
                }
                target as u64
            }
        };

        self.cursor = new_cursor;
        Ok(self.cursor)
    }
}
