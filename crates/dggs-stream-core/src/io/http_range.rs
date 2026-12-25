//! Cloud-Native Remote COG Streaming via HTTP / HTTPS / S3 Range Requests
//!
//! Enables zero-download streaming of remote Cloud-Optimized GeoTIFFs (COGs).
//! Uses HTTP Range requests (`bytes=start-end`) to read only the initial IFD header
//! and the specific tile chunks intersecting the scanline horizon or spatial bounding box.
//!
//! # Architecture & Responsibilities
//! - [`HttpTransport`]: Handles HTTP client creation, authentication headers, transient retries
//!   with exponential backoff and jitter, and HTTP status/header/range length validation.
//!   Transient statuses, transport errors and truncated bodies share one retry budget per
//!   read, so a probe or range fetch sends at most five requests (plus redirect hops).
//! - [`ByteCache`]: Manages in-memory caching of remote bytes, explicitly distinguishing
//!   between full file downloads (complete responses) and paged block caching.
//! - [`RemoteHttpSource`]: High-level orchestrator coordinating transport and caching.
//! - [`HttpRangeReader`]: Standard `Read + Seek` adapter over [`RemoteHttpSource`].
//!
//! # Read Contracts and Invariants
//! - **Short reads at EOF**: [`RemoteHttpSource::read_range_into`] and [`RemoteHttpSource::read_range`]
//!   permit short reads when reading against the file tail (i.e. `offset + requested_len > total_size`).
//!   Available bytes are copied and the number of actual bytes read is returned without error.
//!   If `offset >= total_size`, `Ok(0)` is returned.
//! - **Transport short reads are ERRORS**: If the remote server returns fewer bytes than requested
//!   for an in-bounds byte range, [`HttpTransport`] returns an `Err(DggsStreamError::InvalidParameter)`
//!   rather than returning a silent partial payload that would corrupt decoder state.
//! - **Object consistency**: The built-in HTTP transport pins the first successful
//!   response's strong ETag per URL and sends `If-Match` on subsequent requests. Changed or
//!   missing response ETags and HTTP 412 fail before bytes reach caches or decoders.
//!   Servers without a strong ETag retain size/range validation only; use immutable
//!   versioned URLs when reading such sources. Host transports own their consistency policy.
//! - **Exact range reads**: [`RemoteHttpSource::read_exact_range`] enforces that the entire requested
//!   byte count is satisfied. If the requested range extends past `total_size` or if fewer bytes are
//!   returned, an explicit error is returned.

use url::Url;

use crate::error::{DggsStreamError, Result};

/// Default block cache size for header and tag reading (128 KB)
pub const DEFAULT_BLOCK_SIZE: usize = 131072;

/// Most blocks a remote source keeps cached: 512 blocks of [`DEFAULT_BLOCK_SIZE`] are
/// 64 MiB. Past it the least recently used block is dropped.
pub const DEFAULT_MAX_CACHED_BLOCKS: usize = 512;

/// Largest body (1 GiB) accepted when a server ignores Range and returns the
/// whole file, since that body is held in memory; override with env
/// `DGGS_STREAM_MAX_FULL_BODY_BYTES`.
pub const DEFAULT_MAX_FULL_BODY_BYTES: u64 = 1 << 30;

fn parse_max_full_body_bytes(value: Option<&str>) -> u64 {
    value
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(DEFAULT_MAX_FULL_BODY_BYTES)
}

/// Parse a standards-compliant `Content-Range` value of the form
/// `bytes start-end/total`.
pub fn parse_content_range(value: &str) -> Option<(u64, u64, u64)> {
    let value = value.trim().strip_prefix("bytes ")?;
    let (range, total) = value.split_once('/')?;
    let (start, end) = range.split_once('-')?;
    let start = start.parse().ok()?;
    let end = end.parse().ok()?;
    let total = total.parse().ok()?;
    (start <= end && end < total).then_some((start, end, total))
}

pub fn validate_range_response(
    status: u16,
    content_range: Option<&str>,
    start: u64,
    end: u64,
    expected_total: Option<u64>,
    body_len: usize,
) -> Result<u64> {
    let total = validate_range_response_headers(status, content_range, start, end, expected_total)?;
    if body_len != (end - start + 1) as usize {
        return Err(DggsStreamError::InvalidParameter(format!(
            "Remote range response for bytes {}-{} has {} bytes, expected {}",
            start,
            end,
            body_len,
            end - start + 1
        )));
    }
    Ok(total)
}

pub fn validate_range_response_headers(
    status: u16,
    content_range: Option<&str>,
    start: u64,
    end: u64,
    expected_total: Option<u64>,
) -> Result<u64> {
    if status != 206 {
        return Err(DggsStreamError::InvalidParameter(format!(
            "Remote server ignored byte range {}-{} (HTTP {})",
            start, end, status
        )));
    }
    let (actual_start, actual_end, total) =
        content_range.and_then(parse_content_range).ok_or_else(|| {
            DggsStreamError::InvalidParameter(
                "Remote range response lacks a valid Content-Range header".to_string(),
            )
        })?;
    if actual_start != start
        || actual_end != end
        || expected_total.is_some_and(|size| size != total)
    {
        return Err(DggsStreamError::InvalidParameter(format!(
            "Remote range response does not match requested bytes {}-{}",
            start, end
        )));
    }
    Ok(total)
}

/// Check if a path or string is a remote URI: `http(s)://`, `s3://`, or any
/// other `scheme://` cloud URI (gs, gcs, azure, abfs, r2, oss, hf, ftp, ...).
/// Non-http(s) schemes need a remote source factory that understands them
/// (e.g. the DuckDB file system); the built-in HTTP transport only supports
/// http/https and s3 (which it normalizes to https).
pub fn is_remote_url(path: &str) -> bool {
    let p = path.trim().to_lowercase();
    let Some(pos) = p.find("://") else {
        return false;
    };
    let scheme = &p[..pos];
    // `file://` URIs name local paths and take the local (mmap) path.
    if scheme == "file" {
        return false;
    }
    // A URI scheme is [A-Za-z][A-Za-z0-9+._-]*; require length >= 2 so
    // single-letter Windows drive paths like "c://x" are not remote.
    scheme.len() >= 2
        && scheme
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic())
        && scheme
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'.' | b'_' | b'-'))
}

/// Percent-encode the characters of an object key that a URL path cannot hold, or that mean
/// something else there. A key is a plain name: its `%` is not an escape already, and S3
/// reads a bare `+` as a space.
pub(crate) fn encode_key(key: &str) -> String {
    use std::fmt::Write;
    let mut path = String::with_capacity(key.len());
    for byte in key.bytes() {
        if byte.is_ascii_alphanumeric() || b"/-_.~!$&'()*,;=:@".contains(&byte) {
            path.push(char::from(byte));
        } else {
            let _ = write!(path, "%{byte:02X}");
        }
    }
    path
}

/// Normalize input URL, resolving `s3://bucket/key` into an HTTPS URL with region and endpoint support
pub fn normalize_url(raw_url: &str) -> Result<String> {
    let trimmed = raw_url.trim_start();
    // Schemes are case-insensitive.
    let (scheme, after_scheme) = trimmed
        .split_once("://")
        .map_or((String::new(), trimmed), |(scheme, rest)| {
            (scheme.to_ascii_lowercase(), rest)
        });
    // An S3 key may end in a space.
    if scheme == "s3" {
        let mut parts = after_scheme.splitn(2, '/');
        let bucket = parts.next().unwrap_or("");
        let key = encode_key(parts.next().unwrap_or(""));
        if bucket.is_empty() {
            return Err(DggsStreamError::InvalidParameter(format!(
                "Invalid S3 URL (missing bucket): {}",
                raw_url
            )));
        }

        // 1. Check for custom endpoint (AWS_ENDPOINT_URL or AWS_S3_ENDPOINT)
        let custom_endpoint = std::env::var("AWS_ENDPOINT_URL")
            .or_else(|_| std::env::var("AWS_S3_ENDPOINT"))
            .ok();

        if let Some(endpoint) = custom_endpoint {
            let endpoint_trimmed = endpoint.trim_end_matches('/');
            let addressing_style = std::env::var("AWS_S3_ADDRESSING_STYLE")
                .unwrap_or_else(|_| "path".to_string())
                .to_lowercase();

            if addressing_style == "virtual" {
                if let Some(rest) = endpoint_trimmed.strip_prefix("https://") {
                    Ok(format!("https://{}.{}/{}", bucket, rest, key))
                } else if let Some(rest) = endpoint_trimmed.strip_prefix("http://") {
                    Ok(format!("http://{}.{}/{}", bucket, rest, key))
                } else {
                    Ok(format!("https://{}.{}/{}", bucket, endpoint_trimmed, key))
                }
            } else {
                Ok(format!("{}/{}/{}", endpoint_trimmed, bucket, key))
            }
        } else {
            // 2. Check for explicit region (AWS_REGION or AWS_DEFAULT_REGION)
            let region = std::env::var("AWS_REGION")
                .or_else(|_| std::env::var("AWS_DEFAULT_REGION"))
                .ok();

            if let Some(reg) = region {
                let reg_trimmed = reg.trim();
                if !reg_trimmed.is_empty() && reg_trimmed != "us-east-1" {
                    Ok(format!(
                        "https://{}.s3.{}.amazonaws.com/{}",
                        bucket, reg_trimmed, key
                    ))
                } else {
                    Ok(format!("https://{}.s3.amazonaws.com/{}", bucket, key))
                }
            } else {
                Ok(format!("https://{}.s3.amazonaws.com/{}", bucket, key))
            }
        }
    } else if scheme == "http" || scheme == "https" {
        let url = format!("{scheme}://{}", after_scheme.trim_end());
        Url::parse(&url).map_err(|e| {
            DggsStreamError::InvalidParameter(format!("Invalid remote URL '{}': {}", raw_url, e))
        })?;
        Ok(url)
    } else {
        Err(DggsStreamError::InvalidParameter(format!(
            "Unsupported remote protocol in '{}': expected http://, https://, or s3://",
            raw_url
        )))
    }
}

mod auth;
mod cache;
mod reader;
mod source;
mod transport;

pub use auth::AUTH_HOSTS_ENV;
pub use cache::ByteCache;
pub use reader::{HttpRangeReader, ReadOverlay};
pub use source::{RemoteHttpSource, RemoteSourceFactory};
pub(crate) use transport::is_not_found;
pub use transport::{HttpTransport, ProbeResult, RemoteTransport};

#[cfg(test)]
mod tests;
