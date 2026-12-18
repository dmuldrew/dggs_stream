//! Decompression-bomb guard for Zarr chunk bytes.
//!
//! zarrs decodes gzip, zlib, bz2 and size-less zstd streams with an unbounded
//! `read_to_end`, and allocates whatever decoded size a zstd frame or Blosc header
//! declares. A small chunk from an untrusted store could therefore expand far beyond the
//! array's declared chunk size before any size check runs. [`check_decoded_size`] runs
//! on every chunk read by [`super::store::ZarrsStoreAdapter`]: it recognizes the outer
//! compression format from its header and rejects a stream that would decode to more
//! than the limit, without keeping the decoded bytes.
//!
//! zstd frames that declare their content size and Blosc chunks are checked from the
//! header alone. gzip, zlib, bz2 and size-less zstd carry no trustworthy size, so they
//! are stream-decoded into a counting sink that stops at the limit.

use std::io::{self, Read, Write};

/// Limit used until an array has registered its decoded chunk size.
pub(crate) const DEFAULT_MAX_DECODED_CHUNK_BYTES: u64 = 256 * 1024 * 1024;

/// Slack added to a declared chunk size, covering codec framing and the bytes-to-bytes
/// stages (shuffle, checksums) that may sit between the outer compressor and the data.
pub(crate) const DECODED_CHUNK_SLACK_BYTES: u64 = 1024 * 1024;

/// A writer that counts bytes and fails once more than `limit` arrive.
struct CountingSink {
    written: u64,
    limit: u64,
}

impl Write for CountingSink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.written = self.written.saturating_add(buf.len() as u64);
        if self.written > self.limit {
            return Err(io::Error::other("decoded size limit exceeded"));
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Outcome of a bounded streaming decode.
enum Bounded {
    /// The stream decoded (or failed to decode) within the limit.
    Within,
    /// The stream produced more than the limit.
    Exceeded,
}

fn bounded_decode<R: Read>(mut reader: R, limit: u64) -> Bounded {
    let mut sink = CountingSink { written: 0, limit };
    match io::copy(&mut reader, &mut sink) {
        Err(_) if sink.written > limit => Bounded::Exceeded,
        // Ok, or a decode error before the limit: not a bomb. Bytes that only looked
        // like this format, or a corrupt stream, are left for the codec to report.
        _ => Bounded::Within,
    }
}

fn is_zlib_header(b: &[u8]) -> bool {
    b.len() >= 2
        && (b[0] & 0x0F) == 8
        && (b[0] >> 4) <= 7
        && (u16::from(b[0]) << 8 | u16::from(b[1])) % 31 == 0
}

/// Blosc v1/v2 header: `version, versionlz, flags, typesize, nbytes, blocksize, cbytes`
/// with `cbytes` equal to the buffer length. Returns the declared decoded size.
fn blosc_nbytes(b: &[u8]) -> Option<u64> {
    if b.len() < 16 || !(1..=4).contains(&b[0]) {
        return None;
    }
    let le = |o: usize| u32::from_le_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]]) as u64;
    let (nbytes, cbytes) = (le(4), le(12));
    (cbytes == b.len() as u64).then_some(nbytes)
}

/// Reject `bytes` if its outer compression stream would decode to more than `limit`
/// bytes. Bytes in no recognized format, or that fail to decode, pass unchanged.
pub(crate) fn check_decoded_size(bytes: &[u8], limit: u64) -> Result<(), String> {
    let exceeded = |declared: Option<u64>| {
        Err(match declared {
            Some(n) => format!(
                "Zarr chunk declares {n} decoded bytes, over the {limit}-byte limit for this store"
            ),
            None => {
                format!("Zarr chunk decodes to more than the {limit}-byte limit for this store")
            }
        })
    };
    if bytes.starts_with(&[0x28, 0xB5, 0x2F, 0xFD]) {
        return match zstd::zstd_safe::get_frame_content_size(bytes) {
            Ok(Some(n)) if n > limit => exceeded(Some(n)),
            Ok(Some(_)) => Ok(()),
            // Unknown content size: zarrs falls back to an unbounded streaming decode.
            Ok(None) => match zstd::stream::read::Decoder::new(bytes) {
                Ok(dec) => match bounded_decode(dec, limit) {
                    Bounded::Exceeded => exceeded(None),
                    Bounded::Within => Ok(()),
                },
                Err(_) => Ok(()),
            },
            Err(_) => Ok(()),
        };
    }
    if let Some(n) = blosc_nbytes(bytes) {
        return if n > limit { exceeded(Some(n)) } else { Ok(()) };
    }
    let verdict = if bytes.starts_with(&[0x1F, 0x8B, 0x08]) {
        bounded_decode(flate2::read::MultiGzDecoder::new(bytes), limit)
    } else if bytes.len() >= 4 && bytes.starts_with(b"BZh") && (b'1'..=b'9').contains(&bytes[3]) {
        bounded_decode(bzip2::read::MultiBzDecoder::new(bytes), limit)
    } else if is_zlib_header(bytes) {
        bounded_decode(flate2::read::ZlibDecoder::new(bytes), limit)
    } else {
        Bounded::Within
    };
    match verdict {
        Bounded::Exceeded => exceeded(None),
        Bounded::Within => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMIT: u64 = 64 * 1024;

    fn zeros(n: usize) -> Vec<u8> {
        vec![0u8; n]
    }

    #[test]
    fn gzip_zlib_bz2_bombs_rejected_and_normal_chunks_pass() {
        use flate2::write::{GzEncoder, ZlibEncoder};
        use flate2::Compression;

        let gz = |n| {
            let mut e = GzEncoder::new(Vec::new(), Compression::best());
            e.write_all(&zeros(n)).unwrap();
            e.finish().unwrap()
        };
        let zl = |n| {
            let mut e = ZlibEncoder::new(Vec::new(), Compression::best());
            e.write_all(&zeros(n)).unwrap();
            e.finish().unwrap()
        };
        let bz = |n| {
            let mut e = bzip2::write::BzEncoder::new(Vec::new(), bzip2::Compression::best());
            e.write_all(&zeros(n)).unwrap();
            e.finish().unwrap()
        };
        for enc in [&gz as &dyn Fn(usize) -> Vec<u8>, &zl, &bz] {
            let bomb = enc(16 * 1024 * 1024);
            assert!(bomb.len() < 64 * 1024, "bomb is small: {}", bomb.len());
            assert!(check_decoded_size(&bomb, LIMIT).is_err());
            assert!(check_decoded_size(&enc(LIMIT as usize), LIMIT).is_ok());
        }
    }

    #[test]
    fn zstd_declared_and_streamed_sizes_are_bounded() {
        let framed = zstd::bulk::compress(&zeros(1024 * 1024), 3).unwrap();
        assert!(check_decoded_size(&framed, LIMIT).is_err());
        assert!(check_decoded_size(&framed, 2 * 1024 * 1024).is_ok());

        // A streaming frame with no content size.
        let mut enc = zstd::stream::write::Encoder::new(Vec::new(), 3).unwrap();
        enc.include_contentsize(false).unwrap();
        enc.write_all(&zeros(1024 * 1024)).unwrap();
        let unsized_frame = enc.finish().unwrap();
        assert_eq!(
            zstd::zstd_safe::get_frame_content_size(&unsized_frame).unwrap(),
            None
        );
        assert!(check_decoded_size(&unsized_frame, LIMIT).is_err());
        assert!(check_decoded_size(&unsized_frame, 2 * 1024 * 1024).is_ok());
    }

    #[test]
    fn blosc_header_nbytes_is_checked() {
        let mut hdr = vec![2u8, 1, 0x01, 4];
        hdr.extend_from_slice(&(u32::MAX).to_le_bytes()); // nbytes
        hdr.extend_from_slice(&4096u32.to_le_bytes()); // blocksize
        hdr.extend_from_slice(&32u32.to_le_bytes()); // cbytes == len
        hdr.resize(32, 0);
        assert!(check_decoded_size(&hdr, LIMIT).is_err());
        hdr[4..8].copy_from_slice(&1024u32.to_le_bytes());
        assert!(check_decoded_size(&hdr, LIMIT).is_ok());
    }

    #[test]
    fn raw_and_corrupt_bytes_pass() {
        assert!(check_decoded_size(&[], LIMIT).is_ok());
        assert!(check_decoded_size(&zeros(1 << 20), LIMIT).is_ok());
        // Looks like zlib (0x78 0x9C) but is not a valid stream.
        let mut fake = vec![0x78, 0x9C];
        fake.extend(std::iter::repeat_n(0xFF, 4096));
        assert!(check_decoded_size(&fake, LIMIT).is_ok());
    }
}
