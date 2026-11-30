//! Unit tests for remote HTTP range policy, transport, caching, source, and reader behavior.

use super::auth::{default_headers_for, RequestHeaders};
use super::transport::{
    redirect_target, retry_delay, HttpResponse, AGENT_INPUT_BUFFER_BYTES,
    AGENT_OUTPUT_BUFFER_BYTES, MAX_RETRY_AFTER_MS,
};
use super::*;
use crate::error::Result;
use std::io::{Read, Seek, SeekFrom};
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};

/// Headers for `url` under a fixed environment.
fn headers_with(url: &str, env: &[(&str, &str)]) -> RequestHeaders {
    default_headers_for(url, &|name| {
        env.iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value.to_string())
    })
}

fn header<'a>(headers: &'a RequestHeaders, name: &str) -> Option<&'a str> {
    headers
        .headers
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

#[test]
fn auth_token_requires_a_listed_host_and_a_confidential_channel() {
    let token = ("DGGS_STREAM_AUTH_TOKEN", " secret ");
    let hosts = (
        AUTH_HOSTS_ENV,
        "data.example.com, .example.org ,*.example.net,localhost",
    );
    for (url, expected) in [
        ("https://data.example.com/a.tif", true),
        ("https://DATA.EXAMPLE.COM:8443/a.tif", true),
        ("https://example.org/a.tif", true),
        ("https://tiles.cdn.example.org/a.tif", true),
        ("https://cdn.example.net/a.tif", true),
        ("http://localhost:9000/a.tif", true),
        // Listed, but plain http to a remote host.
        ("http://data.example.com/a.tif", false),
        // Not listed, including look-alike and parent domains.
        ("https://other.example.com/a.tif", false),
        ("https://example.com/a.tif", false),
        ("https://evilexample.org/a.tif", false),
        ("https://data.example.com.evil.test/a.tif", false),
        ("https://evil.test/data.example.com/a.tif", false),
        ("https://data.example.com@evil.test/a.tif", false),
        ("http://127.0.0.1:9000/a.tif", false),
        ("not a url", false),
    ] {
        let headers = headers_with(url, &[token, hosts]);
        assert_eq!(
            header(&headers, "Authorization"),
            expected.then_some("Bearer secret"),
            "{url}"
        );
        assert_eq!(headers.withheld_token.is_some(), !expected, "{url}");
    }

    // No list, or an empty one, sends the token nowhere.
    for env in [vec![token], vec![token, (AUTH_HOSTS_ENV, " , ")]] {
        let headers = headers_with("https://data.example.com/a.tif", &env);
        assert_eq!(header(&headers, "Authorization"), None);
        assert!(headers
            .withheld_token
            .is_some_and(|why| why.contains(AUTH_HOSTS_ENV)));
    }
    // Without a token nothing is withheld.
    assert_eq!(
        headers_with("https://data.example.com/a.tif", &[hosts]),
        RequestHeaders::default()
    );
}

#[test]
fn session_token_goes_only_to_s3_endpoints() {
    let session = ("AWS_SESSION_TOKEN", "session");
    let sent = |url: &str, env: &[(&str, &str)]| {
        header(&headers_with(url, env), "x-amz-security-token").is_some()
    };
    for (url, expected) in [
        ("https://bucket.s3.amazonaws.com/a.tif", true),
        ("https://bucket.s3.eu-west-1.amazonaws.com/a.tif", true),
        ("https://bucket.s3.cn-north-1.amazonaws.com.cn/a.tif", true),
        ("http://bucket.s3.amazonaws.com/a.tif", false),
        ("https://s3.dualstack.eu-west-1.amazonaws.com/a.tif", true),
        ("https://s3.amazonaws.com/a.tif", true),
        ("https://tiles-123456789012.s3-accesspoint.us-east-1.amazonaws.com/a.tif", true),
        ("https://tiles-123456789012.s3-object-lambda.us-east-1.amazonaws.com/a.tif", true),
        ("https://tiles-123456789012.op-0123456789abcdef0.s3-outposts.us-east-1.amazonaws.com/a.tif", true),
        ("https://tiles.lambda.us-east-1.amazonaws.com/a.tif", false),
        ("https://tiles.s3-control.us-east-1.amazonaws.com/a.tif", false),
        ("https://bucket.s3-us-west-2.amazonaws.com/a.tif", true),
        (
            "https://bucket.s3-fips.us-gov-west-1.amazonaws.com/a.tif",
            true,
        ),
        (
            "https://bucket.s3-accelerate.dualstack.amazonaws.com/a.tif",
            true,
        ),
        (
            "https://bucket.s3-website-us-east-1.amazonaws.com/a.tif",
            false,
        ),
        ("https://bucket.s3.amazonaws.com:8443/a.tif", false),
        (
            "https://api.execute-api.us-east-1.amazonaws.com/a.tif",
            false,
        ),
        (
            "https://s3.execute-api.us-east-1.amazonaws.com/a.tif",
            false,
        ),
        ("https://s3.compute.amazonaws.com/a.tif", false),
        ("https://amazonaws.com.evil.test/a.tif", false),
        ("https://evil.test/a.tif", false),
    ] {
        assert_eq!(sent(url, &[session]), expected, "{url}");
    }

    // A configured endpoint counts, with path or virtual-hosted buckets.
    let minio = [session, ("AWS_ENDPOINT_URL", "http://localhost:9000/")];
    assert!(sent("http://localhost:9000/bucket/a.tif", &minio));
    assert!(!sent("http://localhost:9001/bucket/a.tif", &minio));
    assert!(!sent("https://localhost:9000/bucket/a.tif", &minio));
    assert!(!sent("https://evil.test/bucket/a.tif", &minio));
    let hosted = [session, ("AWS_S3_ENDPOINT", "storage.example.com")];
    assert!(sent("https://storage.example.com/bucket/a.tif", &hosted));
    assert!(sent("https://bucket.storage.example.com/a.tif", &hosted));
    assert!(!sent("http://storage.example.com/bucket/a.tif", &hosted));

    // As before, a bearer token variable takes the session token's place.
    let both = [session, ("DGGS_STREAM_AUTH_TOKEN", "secret")];
    assert!(!sent("https://bucket.s3.amazonaws.com/a.tif", &both));
}

#[test]
fn requester_pays_is_not_scoped() {
    let env = [("AWS_REQUEST_PAYER", " Requester ")];
    let headers = headers_with("http://example.com/a.tif", &env);
    assert_eq!(header(&headers, "x-amz-request-payer"), Some("requester"));
}

/// The agent keeps ureq 2's behaviour: environment proxy variables are
/// ignored, redirects are returned to `send_range` to follow, a per-read (not whole-body) timeout, and
/// status codes returned as responses so `Retry-After` can be read. Its
/// per-connection buffers are sized down from ureq 3's 128 KiB defaults,
/// and a response head that does not fit is reported as too big.
#[test]
fn transport_agent_keeps_ureq2_defaults() {
    let transport = HttpTransport::new("https://example.com/a.tif").unwrap();
    let config = transport.agent.config();
    assert!(config.proxy().is_none(), "proxy env vars must be ignored");
    // Redirects are followed by `send_range` (up to MAX_REDIRECTS), not ureq.
    assert_eq!(config.max_redirects(), 0);
    assert!(!config.max_redirects_will_error());
    assert!(!config.http_status_as_error());
    assert_eq!(
        config.timeout_per_read(),
        Some(std::time::Duration::from_secs(60))
    );
    let timeouts = config.timeouts();
    assert_eq!(timeouts.connect, Some(std::time::Duration::from_secs(15)));
    assert_eq!(timeouts.recv_body, None);
    assert_eq!(timeouts.global, None);
    assert_eq!(config.max_idle_connections(), 128);
    assert_eq!(config.max_idle_connections_per_host(), 32);
    assert_eq!(config.input_buffer_size(), AGENT_INPUT_BUFFER_BYTES);
    assert_eq!(config.output_buffer_size(), AGENT_OUTPUT_BUFFER_BYTES);
    assert!(config.max_response_header_size() < AGENT_INPUT_BUFFER_BYTES);
}

fn response(status: u16, location: Option<&str>) -> HttpResponse {
    let mut builder = ureq::http::Response::builder().status(status);
    if let Some(location) = location {
        builder = builder.header("Location", location);
    }
    builder
        .body(ureq::Body::builder().data(Vec::new()))
        .unwrap()
}

/// Redirect targets resolve like ureq's: every 3xx but 304 redirects,
/// relative locations resolve against the current URL, and only http(s)
/// targets are followed.
#[test]
fn redirect_targets_resolve_against_the_current_url() {
    let base = "https://data.example.com/dir/a.tif?x=1";
    let target = |status, location| redirect_target(base, &response(status, location));
    assert_eq!(target(200, None).unwrap(), None);
    assert_eq!(target(206, Some("/elsewhere")).unwrap(), None);
    assert_eq!(target(304, Some("/elsewhere")).unwrap(), None);
    for status in [300, 301, 302, 303, 307, 308] {
        assert_eq!(
            target(status, Some("b.tif")).unwrap().as_deref(),
            Some("https://data.example.com/dir/b.tif"),
            "{status}"
        );
    }
    assert_eq!(
        target(302, Some("/c.tif")).unwrap().as_deref(),
        Some("https://data.example.com/c.tif")
    );
    assert_eq!(
        target(302, Some("http://other.example.org/d.tif"))
            .unwrap()
            .as_deref(),
        Some("http://other.example.org/d.tif")
    );
    let missing = target(302, None).unwrap_err().to_string();
    assert!(missing.contains("no usable Location"), "{missing}");
    let scheme = target(302, Some("file:///etc/passwd"))
        .unwrap_err()
        .to_string();
    assert!(scheme.contains("unsupported 'file' URL"), "{scheme}");
}

/// A request head that cannot fit the agent's output buffer is rejected
/// before sending, without the header value in the message.
#[test]
fn oversized_request_head_is_rejected_before_sending() {
    let etag = OnceLock::new();
    let with_token = |len: usize| {
        let mut request = HttpTransport::prepare_range_request(
            "https://data.example.com/a.tif",
            "bytes=0-9",
            &etag,
        );
        request.headers.push((
            "Authorization".into(),
            format!("Bearer {}", "t".repeat(len)),
        ));
        HttpTransport::check_request_head(&request)
    };
    assert!(with_token(6 * 1024).is_ok());
    let error = with_token(10 * 1024).unwrap_err().to_string();
    assert!(error.contains("8192-byte limit"), "{error}");
    assert!(!error.contains("tttttttt"), "{error}");
}

#[test]
fn parses_max_full_body_bytes_override() {
    for value in [None, Some(""), Some("abc"), Some("0")] {
        assert_eq!(
            parse_max_full_body_bytes(value),
            DEFAULT_MAX_FULL_BODY_BYTES
        );
    }
    assert_eq!(parse_max_full_body_bytes(Some(" 4096 ")), 4096);
}

#[test]
fn retry_delay_is_jittered_within_bounds() {
    for attempt in 0..8 {
        let ceiling = (100u64 << attempt).min(2000);
        for entropy in [0u64, 1, 12345, u64::MAX] {
            let ms = retry_delay(attempt, entropy, None).as_millis() as u64;
            assert!(
                (ceiling / 2..=ceiling).contains(&ms),
                "attempt {attempt} entropy {entropy}: {ms}ms outside [{}, {ceiling}]",
                ceiling / 2
            );
        }
    }
    assert_ne!(
        retry_delay(3, 0, None),
        retry_delay(3, 7, None),
        "different entropy must jitter differently"
    );
}

#[test]
fn retry_delay_honours_retry_after_seconds() {
    assert_eq!(
        retry_delay(0, 0, Some("3")),
        std::time::Duration::from_millis(3000)
    );
    assert_eq!(
        retry_delay(0, 0, Some(" 3 ")),
        std::time::Duration::from_millis(3000)
    );
    assert_eq!(
        retry_delay(0, 0, Some("9999")),
        std::time::Duration::from_millis(MAX_RETRY_AFTER_MS)
    );
    for invalid in ["abc", "Wed, 21 Oct 2015 07:28:00 GMT"] {
        assert_eq!(retry_delay(0, 0, Some(invalid)), retry_delay(0, 0, None));
    }
    // Retry-After never shortens the backoff
    assert_eq!(retry_delay(4, 0, Some("0")), retry_delay(4, 0, None));
}

#[test]
fn parses_and_validates_exact_partial_content() {
    assert_eq!(parse_content_range("bytes 10-19/100"), Some((10, 19, 100)));
    assert_eq!(parse_content_range("bytes 19-10/100"), None);
    assert_eq!(parse_content_range("items 10-19/100"), None);
    assert_eq!(
        validate_range_response(206, Some("bytes 10-19/100"), 10, 19, Some(100), 10).unwrap(),
        100
    );
}

#[test]
fn rejects_ignored_or_malformed_range_responses() {
    for (status, header, body_len) in [
        (200, Some("bytes 10-19/100"), 10),
        (206, None, 10),
        (206, Some("bytes 0-9/100"), 10),
        (206, Some("bytes 10-19/99"), 10),
        (206, Some("bytes 10-19/100"), 9),
    ] {
        assert!(validate_range_response(status, header, 10, 19, Some(100), body_len).is_err());
    }
}

#[test]
fn byte_cache_complete_file_direct_serving() {
    let data = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
    let cache = ByteCache::new_with_complete(data.clone(), 4);
    assert!(cache.is_complete());

    let mut out = [0u8; 4];
    let n = cache.copy_from_complete(2, &mut out).unwrap().unwrap();
    assert_eq!(n, 4);
    assert_eq!(&out, &[3, 4, 5, 6]);

    // Reading past end of file returns available bytes
    let mut out_end = [0u8; 4];
    let n_end = cache.copy_from_complete(8, &mut out_end).unwrap().unwrap();
    assert_eq!(n_end, 2);
    assert_eq!(&out_end[..2], &[9, 10]);

    // Offset at or beyond EOF returns 0
    assert_eq!(cache.copy_from_complete(10, &mut out).unwrap().unwrap(), 0);
}

#[test]
fn byte_cache_block_sparse_serving() {
    let block0 = vec![10, 20, 30, 40];
    let cache = ByteCache::new_with_initial_block(block0.clone(), 4);
    assert!(!cache.is_complete());
    assert_eq!(cache.copy_from_complete(0, &mut [0u8; 4]).unwrap(), None);

    let b0 = cache.get_block(0).unwrap().unwrap();
    assert_eq!(&*b0, &[10, 20, 30, 40]);
    assert!(cache.get_block(1).unwrap().is_none());

    let block1 = Arc::new(vec![50, 60, 70, 80]);
    let inserted = cache.insert_block(1, block1.clone()).unwrap();
    assert_eq!(&*inserted, &[50, 60, 70, 80]);
    assert_eq!(&*cache.get_block(1).unwrap().unwrap(), &[50, 60, 70, 80]);
}

/// Serves a fixed body and counts range requests (overlay tests).
struct OverlayTestTransport {
    data: Vec<u8>,
    fetches: Arc<std::sync::atomic::AtomicUsize>,
}

impl RemoteTransport for OverlayTestTransport {
    fn fetch_range(&self, start: u64, end: u64, _: Option<u64>) -> Result<Vec<u8>> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        Ok(self.data[start as usize..=end as usize].to_vec())
    }

    fn probe(&self, _: usize) -> Result<ProbeResult> {
        unreachable!("the test builds the source directly")
    }
}

#[test]
fn overlay_serves_the_staged_range_from_memory() {
    use std::sync::atomic::Ordering;
    let data: Vec<u8> = (0..=255).collect();
    let fetches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let source = Arc::new(RemoteHttpSource {
        url: "http://example.com/overlay.tif".to_string(),
        total_size: data.len() as u64,
        transport: Box::new(OverlayTestTransport {
            data: data.clone(),
            fetches: Arc::clone(&fetches),
        }),
        cache: ByteCache::new_with_initial_block(data[..16].to_vec(), 16),
    });
    let overlay = Arc::new(ReadOverlay::default());
    let mut reader = HttpRangeReader::with_overlay(Arc::clone(&source), Arc::clone(&overlay));
    // Staged bytes deliberately differ from the file, to show where reads come from.
    overlay.stage(100, &[9; 40]);

    // Inside the range: from memory, cut at its end, no fetch.
    let mut buf = [0u8; 64];
    reader.seek(SeekFrom::Start(120)).unwrap();
    assert_eq!(reader.read(&mut buf).unwrap(), 20);
    assert_eq!(buf[..20], [9; 20]);
    assert_eq!(fetches.load(Ordering::SeqCst), 0);

    // A read running into the range stops at its start; the next read is from memory.
    reader.seek(SeekFrom::Start(90)).unwrap();
    let mut buf = [0u8; 20];
    let n = reader.read(&mut buf).unwrap();
    assert_eq!(n, 10);
    assert_eq!(buf[..10], data[90..100]);
    assert_eq!(reader.read(&mut buf).unwrap(), 20);
    assert_eq!(buf, [9; 20]);

    // Cleared: the same offsets come from the source again.
    overlay.clear();
    reader.seek(SeekFrom::Start(120)).unwrap();
    let mut buf = [0u8; 8];
    reader.read_exact(&mut buf).unwrap();
    assert_eq!(buf, data[120..128]);

    // A reader without an overlay ignores staged bytes.
    overlay.stage(0, &[7; 8]);
    let mut plain = HttpRangeReader::new(source);
    plain.read_exact(&mut buf).unwrap();
    assert_eq!(buf, data[..8]);
}

#[test]
fn byte_cache_drops_the_least_recently_used_block() {
    let cache = ByteCache::new_with_initial_block(vec![0; 4], 4).with_max_blocks(3);
    cache.insert_block(1, Arc::new(vec![1; 4])).unwrap();
    cache.insert_block(2, Arc::new(vec![2; 4])).unwrap();
    // Touch block 0, so block 1 is now the least recently used.
    cache.get_block(0).unwrap().unwrap();
    let held = cache.get_block(1).unwrap().unwrap();
    cache.get_block(2).unwrap().unwrap();
    cache.get_block(0).unwrap().unwrap();

    cache.insert_block(3, Arc::new(vec![3; 4])).unwrap();
    assert_eq!(cache.cached_blocks(), 3);
    assert!(
        cache.get_block(1).unwrap().is_none(),
        "block 1 was least recently used"
    );
    for idx in [0, 2, 3] {
        assert!(
            cache.get_block(idx).unwrap().is_some(),
            "block {idx} must stay"
        );
    }
    // A reader still holding an evicted block keeps its bytes.
    assert_eq!(&*held, &[1; 4]);

    // Re-inserting a cached block neither duplicates nor evicts anything.
    cache.insert_block(3, Arc::new(vec![9; 4])).unwrap();
    assert_eq!(cache.cached_blocks(), 3);
    assert_eq!(&*cache.get_block(3).unwrap().unwrap(), &[3; 4]);

    // A limit of zero still keeps the block just inserted.
    let tiny = ByteCache::new_with_initial_block(vec![0; 4], 4).with_max_blocks(0);
    tiny.insert_block(1, Arc::new(vec![1; 4])).unwrap();
    assert_eq!(tiny.cached_blocks(), 1);
    assert!(tiny.get_block(1).unwrap().is_some());
}

/// Serves a fixed body and counts range requests.
struct CountingTransport {
    data: Vec<u8>,
    fetches: Arc<std::sync::atomic::AtomicUsize>,
}

impl RemoteTransport for CountingTransport {
    fn fetch_range(&self, start: u64, end: u64, _: Option<u64>) -> Result<Vec<u8>> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        Ok(self.data[start as usize..=end as usize].to_vec())
    }

    fn probe(&self, _: usize) -> Result<ProbeResult> {
        unreachable!("the test builds the source directly")
    }
}

#[test]
fn reading_a_large_file_keeps_the_block_cache_bounded() {
    let block = 64;
    let data: Vec<u8> = (0..block * 100).map(|i| (i % 251) as u8).collect();
    let fetches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let source = RemoteHttpSource {
        url: "http://example.com/large.tif".to_string(),
        total_size: data.len() as u64,
        transport: Box::new(CountingTransport {
            data: data.clone(),
            fetches: Arc::clone(&fetches),
        }),
        cache: ByteCache::new_with_initial_block(data[..block].to_vec(), block).with_max_blocks(8),
    };
    // One small read from each of the 100 blocks, as chunk reads would make.
    for b in 0..100u64 {
        let offset = b * block as u64 + 3;
        assert_eq!(
            source.read_exact_range(offset, 10).unwrap(),
            data[offset as usize..offset as usize + 10]
        );
        let cached = source.cache.cached_blocks();
        assert!(cached <= 8, "cache grew to {cached} blocks");
    }
    // Block 0 came from the probe; the other 99 were fetched once each.
    assert_eq!(fetches.load(Ordering::SeqCst), 99);
    // The most recent block is still served from memory; block 0 was evicted.
    source.read_exact_range(99 * block as u64, 10).unwrap();
    assert_eq!(fetches.load(Ordering::SeqCst), 99);
    source.read_exact_range(0, 10).unwrap();
    assert_eq!(fetches.load(Ordering::SeqCst), 100);
}

#[test]
fn read_exact_range_bounds_check() {
    let data = vec![1, 2, 3, 4, 5];
    let cache = ByteCache::new_with_complete(data, 128);
    let transport = HttpTransport::new("http://example.com/test.tif").unwrap();
    let source = RemoteHttpSource {
        url: "http://example.com/test.tif".to_string(),
        total_size: 5,
        transport: Box::new(transport),
        cache,
    };

    assert_eq!(source.read_exact_range(0, 3).unwrap(), vec![1, 2, 3]);
    assert_eq!(source.read_exact_range(2, 3).unwrap(), vec![3, 4, 5]);
    assert_eq!(source.read_exact_range(0, 5).unwrap(), vec![1, 2, 3, 4, 5]);
    assert_eq!(source.read_exact_range(0, 0).unwrap(), Vec::<u8>::new());

    // Past EOF
    assert!(source.read_exact_range(0, 6).is_err());
    assert!(source.read_exact_range(4, 2).is_err());
    assert!(source.read_exact_range(5, 1).is_err());
    assert!(source.read_exact_range(1, usize::MAX).is_err());
    assert!(source.read_exact_range(u64::MAX, 2).is_err());
    assert_eq!(source.read_exact_range(5, 0).unwrap(), Vec::<u8>::new());
}

#[test]
fn fetch_range_serves_complete_file_from_cache() {
    let data: Vec<u8> = (0..100).collect();
    let cache = ByteCache::new_with_complete(data.clone(), 16);
    let transport = HttpTransport::new("http://example.com/test.tif").unwrap();
    let source = RemoteHttpSource {
        url: "http://example.com/test.tif".to_string(),
        total_size: data.len() as u64,
        transport: Box::new(transport),
        cache,
    };

    // Servers that ignore Range headers hand us the complete file at probe
    // time; fetch_range must serve from that cache rather than issuing an
    // HTTP request the server cannot honor anyway.
    assert_eq!(source.fetch_range(0, 9).unwrap(), data[..10]);
    assert_eq!(source.fetch_range(90, 99).unwrap(), data[90..]);
    assert_eq!(source.fetch_range(0, 99).unwrap(), data);

    // Out-of-bounds and inverted ranges are still rejected by transport
    // validation before any request.
    assert!(source.fetch_range(99, 100).is_err());
    assert!(source.fetch_range(50, 40).is_err());
}

#[test]
fn fetch_range_rejects_short_complete_cache() {
    // total_size claims more bytes than the cached body holds.
    let cache = ByteCache::new_with_complete((0..50).collect(), 16);
    let source = RemoteHttpSource {
        url: "http://example.com/test.tif".to_string(),
        total_size: 100,
        transport: Box::new(HttpTransport::new("http://example.com/test.tif").unwrap()),
        cache,
    };
    assert_eq!(
        source.fetch_range(0, 9).unwrap(),
        (0..10).collect::<Vec<u8>>()
    );
    assert!(source.fetch_range(40, 59).is_err());
}
