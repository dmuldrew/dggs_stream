//! HTTP transport, redirects, retries, validation, and consistency handling.

use rustc_hash::FxHashMap;
use std::hash::{BuildHasher, Hasher};
use std::io::Read;
use std::sync::{Arc, OnceLock, RwLock};
use ureq::Agent;
use url::Url;

use crate::error::{DggsStreamError, Result};

use super::auth::{default_headers_for, RequestHeaders};
use super::{parse_content_range, parse_max_full_body_bytes, validate_range_response_headers};

/// Per-connection buffer sizes for the HTTP agent. ureq 3 defaults to 128 KiB
/// each, allocated per connection, which quadrupled the heap of eight
/// concurrent prefetch workers versus ureq 2's 8 KiB read buffer. The input
/// buffer must hold a whole response head (status line and headers) and the
/// output buffer a whole request head, including any auth header.
pub(super) const AGENT_INPUT_BUFFER_BYTES: usize = 16 * 1024;
pub(super) const AGENT_OUTPUT_BUFFER_BYTES: usize = 8 * 1024;
/// Output-buffer bytes kept for the request line's fixed parts and the headers
/// ureq adds itself (`Host`, `User-Agent`, `Accept`), so the size check in
/// `check_request_head` errs on the safe side.
const REQUEST_HEAD_RESERVE_BYTES: usize = 1024;
/// Redirects followed per request, as ureq 2 did by default.
const MAX_REDIRECTS: usize = 5;

/// Start of the error for an object the server says does not exist (HTTP 404).
const NOT_FOUND_PREFIX: &str = "Remote raster not found (HTTP 404): ";

/// Whether `err` reports HTTP 404. Tests the start of the message only: every
/// transport error also quotes the URL, which may itself contain "404".
pub(crate) fn is_not_found(err: &DggsStreamError) -> bool {
    matches!(err, DggsStreamError::InvalidParameter(msg) if msg.starts_with(NOT_FOUND_PREFIX))
}

/// An HTTP response as returned by the agent; status codes are not turned
/// into errors (`http_status_as_error(false)`), so `Retry-After` stays readable.
pub(super) type HttpResponse = ureq::http::Response<ureq::Body>;

/// A request that did not produce a usable response.
enum RequestFailure {
    /// The server answered with a status of 400 or above.
    Status(HttpResponse),
    /// No response: connection, TLS, timeout, protocol or request errors.
    Transport(ureq::Error),
}

impl RequestFailure {
    /// Check if a failure is transient and eligible for retry. Every
    /// transport error is retried, as with ureq 2's `Error::Transport`.
    fn is_transient(&self) -> bool {
        match self {
            // 429: Too Many Requests / S3 SlowDown
            // 500: Internal Server Error
            // 502: Bad Gateway
            // 503: Service Unavailable (S3 503 SlowDown)
            // 504: Gateway Timeout
            RequestFailure::Status(resp) => {
                matches!(resp.status().as_u16(), 429 | 500 | 502 | 503 | 504)
            }
            RequestFailure::Transport(_) => true,
        }
    }
}

/// A request ready to send: its URL, the headers this crate sets, and why a
/// configured `DGGS_STREAM_AUTH_TOKEN` was held back from it, if it was.
pub(super) struct PreparedRequest {
    pub(super) url: String,
    pub(super) headers: Vec<(String, String)>,
    pub(super) withheld_token: Option<&'static str>,
}

/// The URL a response redirects to, resolved against `current`; `None` when
/// the response is not a redirect. Like ureq, every 3xx except 304 redirects.
pub(super) fn redirect_target(current: &str, resp: &HttpResponse) -> Result<Option<String>> {
    let status = resp.status().as_u16();
    if !(300..400).contains(&status) || status == 304 {
        return Ok(None);
    }
    let location = header_str(resp, "Location").ok_or_else(|| {
        DggsStreamError::InvalidParameter(format!(
            "HTTP {status} redirect from '{current}' has no usable Location header"
        ))
    })?;
    let next = Url::parse(current)
        .and_then(|base| base.join(location))
        .map_err(|e| {
            DggsStreamError::InvalidParameter(format!(
                "HTTP {status} redirect from '{current}' has an invalid Location: {e}"
            ))
        })?;
    if !matches!(next.scheme(), "http" | "https") {
        return Err(DggsStreamError::InvalidParameter(format!(
            "HTTP {status} redirect from '{current}' leads to an unsupported '{}' URL",
            next.scheme()
        )));
    }
    Ok(Some(next.into()))
}

/// A response header as text; `None` when absent or not visible ASCII
/// (matching ureq 2's `Response::header`).
fn header_str<'a>(resp: &'a HttpResponse, name: &str) -> Option<&'a str> {
    resp.headers().get(name).and_then(|v| v.to_str().ok())
}

/// Result of an initial probe request against a remote raster
#[derive(Debug)]
pub enum ProbeResult {
    /// Server returned the complete file payload (HTTP 200).
    Complete { data: Vec<u8>, total_size: u64 },
    /// Server accepted the range request and returned the requested initial block (HTTP 206).
    Partial { data: Vec<u8>, total_size: u64 },
}

/// Byte-range backend for a RemoteHttpSource: the built-in HTTP range
/// client or a host-provided file-system adapter (e.g. DuckDB's
/// duckdb_file_system). Implementations must be safe to call concurrently
/// from prefetch and decode worker threads.
pub trait RemoteTransport: Send + Sync {
    /// Fetch the inclusive byte range [start, end] and return exactly the
    /// requested bytes. Returning fewer bytes is treated as an error by the
    /// caller.
    fn fetch_range(&self, start: u64, end: u64, expected_total: Option<u64>) -> Result<Vec<u8>>;

    /// Discover the source's total size and prefetch its first bytes.
    /// Transports that already know the file size after opening should
    /// override this and may report Complete for small files.
    fn probe(&self, initial_fetch_len: usize) -> Result<ProbeResult>;
}

type PinnedEtag = Arc<OnceLock<Option<String>>>;

/// Retries left for one logical read (a probe or a range fetch), shared by
/// the request-level and body-level retry loops so their limits do not
/// multiply.
struct RetryBudget {
    max: usize,
    used: std::cell::Cell<usize>,
}

impl RetryBudget {
    fn new(max: usize) -> Self {
        Self {
            max,
            used: std::cell::Cell::new(0),
        }
    }

    /// Consume one retry, returning its zero-based index (for backoff), or
    /// `None` when the budget is spent.
    fn take(&self) -> Option<usize> {
        let used = self.used.get();
        if used >= self.max {
            return None;
        }
        self.used.set(used + 1);
        Some(used)
    }
}

/// Outcome of a single response attempt: `Done` carries the validated result;
/// `Retry` carries the error to return if retries are exhausted.
enum BodyAttempt<T> {
    Done(T),
    Retry(DggsStreamError),
}

/// Body expectation for `HttpTransport::read_body`: a 206 partial range
/// (`Range`, `read_cap` is the `.take` limit, always `expected + 1`) or a 200
/// whole-file response (`Full`, `content_length` 0 = none announced).
enum ExpectedBody {
    Range { start: u64, end: u64, read_cap: u64 },
    Full { content_length: u64 },
}

pub(super) const MAX_RETRY_AFTER_MS: u64 = 30_000;

/// Jittered exponential backoff: uniform in [ceiling/2, ceiling] so concurrent
/// workers do not retry in lockstep. A numeric `Retry-After` (seconds) can
/// only lengthen the wait, capped at 30 s; the HTTP-date form is ignored.
pub(super) fn retry_delay(
    attempt: usize,
    entropy: u64,
    retry_after: Option<&str>,
) -> std::time::Duration {
    let ceiling = (100u64 << attempt.min(16)).min(2000);
    let jittered = ceiling / 2 + entropy % (ceiling / 2 + 1);
    let delay = match retry_after.and_then(|v| v.trim().parse::<u64>().ok()) {
        Some(secs) => jittered.max(secs.saturating_mul(1000).min(MAX_RETRY_AFTER_MS)),
        None => jittered,
    };
    std::time::Duration::from_millis(delay)
}

fn retry_entropy() -> u64 {
    std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish()
}

/// Remote HTTP transport handling connections, retries, headers, and range requests.
#[derive(Clone)]
pub struct HttpTransport {
    /// Request URL. Clones share a pinned validator only for the same URL.
    pub url: String,
    pub(super) agent: Agent,
    max_retries: usize,
    max_full_body_bytes: u64,
    // Clones share validators per URL, including URLs with no usable strong ETag.
    etags: Arc<RwLock<FxHashMap<String, PinnedEtag>>>,
}

#[allow(clippy::result_large_err)]
impl RemoteTransport for HttpTransport {
    fn fetch_range(&self, start: u64, end: u64, expected_total: Option<u64>) -> Result<Vec<u8>> {
        HttpTransport::fetch_range(self, start, end, expected_total)
    }

    fn probe(&self, initial_fetch_len: usize) -> Result<ProbeResult> {
        HttpTransport::probe(self, initial_fetch_len)
    }
}

impl HttpTransport {
    /// Create a new transport client with configured connection pooling and timeouts
    pub fn new(url: &str) -> Result<Self> {
        let agent: Agent = Agent::config_builder()
            .timeout_connect(Some(std::time::Duration::from_secs(15)))
            // Per transport read, like ureq 2's `timeout_read`; there is no
            // total body timeout, so large full-body fallbacks are not cut off.
            .timeout_per_read(Some(std::time::Duration::from_secs(60)))
            .max_idle_connections(128)
            .max_idle_connections_per_host(32)
            .input_buffer_size(AGENT_INPUT_BUFFER_BYTES)
            .output_buffer_size(AGENT_OUTPUT_BUFFER_BYTES)
            // A response head that does not fit the input buffer then fails as
            // "response header is too big" instead of a misleading disconnect.
            .max_response_header_size(AGENT_INPUT_BUFFER_BYTES - 1)
            // Statuses are classified in `execute_request`, which needs the
            // response (for `Retry-After`) rather than a bare status error.
            .http_status_as_error(false)
            // Redirects are followed by `send_range`, which recomputes the
            // credential headers for every hop; ureq would carry custom headers
            // such as `x-amz-security-token` to any host. 3xx responses are
            // returned instead of failing as "too many redirects".
            .max_redirects(0)
            .max_redirects_will_error(false)
            // Never read proxy settings from the environment (ureq 2 behavior).
            .proxy(None)
            .build()
            .into();

        Ok(Self {
            url: url.to_string(),
            agent,
            max_retries: 4,
            max_full_body_bytes: parse_max_full_body_bytes(
                crate::env::var("DGGS_STREAM_MAX_FULL_BODY_BYTES").as_deref(),
            ),
            etags: Arc::new(RwLock::new(FxHashMap::default())),
        })
    }

    /// Cap the body size accepted when a server ignores Range and returns the
    /// whole file; see [`crate::io::http_range::DEFAULT_MAX_FULL_BODY_BYTES`].
    pub fn with_max_full_body_bytes(mut self, max: u64) -> Self {
        self.max_full_body_bytes = max;
        self
    }

    fn full_body_limit_error(&self) -> DggsStreamError {
        DggsStreamError::InvalidParameter(format!(
            "Remote server at '{}' ignored the Range request and the file exceeds the {}-byte full-download limit; raise DGGS_STREAM_MAX_FULL_BODY_BYTES to allow larger full downloads",
            self.url, self.max_full_body_bytes
        ))
    }

    /// Retry a response attempt whose body read failed transiently: an io
    /// error mid-body or a body shorter than announced. `once` returns
    /// `Err` for fatal failures and `Ok(Retry(e))` for retryable ones.
    ///
    /// `once` receives the read's [`RetryBudget`], which it passes on to
    /// [`Self::execute_request`]: request-level retries (transient statuses,
    /// transport errors) and body retries draw from the same `max_retries`,
    /// so one read sends at most `1 + max_retries` requests, not counting
    /// redirect hops.
    fn retry_body<T>(
        &self,
        mut once: impl FnMut(&RetryBudget) -> Result<BodyAttempt<T>>,
    ) -> Result<T> {
        let budget = RetryBudget::new(self.max_retries);
        loop {
            match once(&budget)? {
                BodyAttempt::Done(v) => return Ok(v),
                BodyAttempt::Retry(e) => match budget.take() {
                    Some(attempt) => {
                        std::thread::sleep(retry_delay(attempt, retry_entropy(), None))
                    }
                    None => return Err(e),
                },
            }
        }
    }

    fn pinned_etag(&self) -> Result<PinnedEtag> {
        let mut etags = self.etags.write().map_err(|_| {
            DggsStreamError::InvalidParameter("Remote HTTP validator lock poisoned".into())
        })?;
        Ok(Arc::clone(
            etags
                .entry(self.url.clone())
                .or_insert_with(|| Arc::new(OnceLock::new())),
        ))
    }

    /// Default headers for `url` (the current `url`, or a redirect target).
    /// Resolved per request, not at construction: `url` is public, and a
    /// credential scoped to one host must not follow the transport, or a
    /// redirect, to another.
    fn request_headers_for(url: &str) -> RequestHeaders {
        default_headers_for(url, &|name| {
            crate::env::var_with(name, |n| std::env::var(n).ok())
        })
    }

    /// One range request to `url`: the headers this crate sets, in send order
    /// (ureq adds `Host`, `User-Agent` and `Accept` itself), with the
    /// credential headers resolved for `url`.
    pub(super) fn prepare_range_request(
        url: &str,
        range: &str,
        etag: &OnceLock<Option<String>>,
    ) -> PreparedRequest {
        let RequestHeaders {
            headers: auth,
            withheld_token,
        } = Self::request_headers_for(url);
        let mut headers = vec![
            ("Range".to_string(), range.to_string()),
            ("Accept-Encoding".to_string(), "identity".to_string()),
        ];
        headers.extend(auth);
        if let Some(Some(etag)) = etag.get() {
            headers.push(("If-Match".to_string(), etag.clone()));
        }
        PreparedRequest {
            url: url.to_string(),
            headers,
            withheld_token,
        }
    }

    /// Fail before sending when a request head cannot fit the agent's output
    /// buffer, which would otherwise surface as an opaque protocol error.
    /// Neither the message nor the check exposes header values.
    pub(super) fn check_request_head(request: &PreparedRequest) -> Result<()> {
        let needed = request.url.len()
            + REQUEST_HEAD_RESERVE_BYTES
            + request
                .headers
                .iter()
                .map(|(k, v)| k.len() + v.len() + 4)
                .sum::<usize>();
        if needed > AGENT_OUTPUT_BUFFER_BYTES {
            return Err(DggsStreamError::InvalidParameter(format!(
                "HTTP request headers for '{}' need about {} bytes, more than the {}-byte limit; check that DGGS_STREAM_AUTH_TOKEN or AWS_SESSION_TOKEN is not unusually long",
                request.url, needed, AGENT_OUTPUT_BUFFER_BYTES
            )));
        }
        Ok(())
    }

    fn range_request(
        &self,
        request: &PreparedRequest,
    ) -> ureq::RequestBuilder<ureq::typestate::WithoutBody> {
        let mut req = self.agent.get(&request.url);
        for (k, v) in &request.headers {
            req = req.header(k, v);
        }
        req
    }

    /// Send a range request, following up to [`MAX_REDIRECTS`] redirects.
    /// Each hop gets the credential headers its own URL is entitled to, so a
    /// token never follows a redirect to a host (or a plain-http URL) it is
    /// not scoped to; `Range`, `Accept-Encoding` and `If-Match` carry over.
    fn send_range(
        &self,
        range: &str,
        etag: &OnceLock<Option<String>>,
        budget: &RetryBudget,
    ) -> Result<HttpResponse> {
        let mut url = self.url.clone();
        for _ in 0..=MAX_REDIRECTS {
            let request = Self::prepare_range_request(&url, range, etag);
            Self::check_request_head(&request)?;
            let resp =
                self.execute_request(&request, budget, || self.range_request(&request).call())?;
            match redirect_target(&url, &resp)? {
                Some(next) => url = next,
                None => return Ok(resp),
            }
        }
        Err(DggsStreamError::InvalidParameter(format!(
            "Remote server at '{}' redirected more than {} times",
            self.url, MAX_REDIRECTS
        )))
    }

    /// Pin only a strong ETag: weak tags do not guarantee byte-for-byte identity.
    /// Even if a server ignores If-Match, never return bytes with a different validator.
    /// Initialization is atomic so concurrent first reads cannot pin different versions.
    fn validate_etag(etag: &OnceLock<Option<String>>, response_etag: Option<&str>) -> Result<()> {
        let pinned = etag.get_or_init(|| {
            response_etag
                .filter(|tag| {
                    let bytes = tag.as_bytes();
                    bytes.len() >= 2
                        && bytes[0] == b'"'
                        && bytes[bytes.len() - 1] == b'"'
                        && bytes[1..bytes.len() - 1]
                            .iter()
                            .all(|&b| b == 0x21 || (0x23..=0x7e).contains(&b) || b >= 0x80)
                })
                .map(str::to_owned)
        });
        if let Some(expected) = pinned {
            if response_etag != Some(expected.as_str()) {
                return Err(DggsStreamError::InvalidParameter(
                    "Remote raster changed during scan: ETag changed or disappeared".into(),
                ));
            }
        }
        Ok(())
    }

    /// Read and validate a response body: `Retry` when the read fails or the
    /// body is shorter than announced, `Err` when longer; the ETag check runs
    /// only on a complete body. `what` completes each site's read-error
    /// message: "Failed reading {what} from '{url}': {e}".
    #[allow(clippy::result_large_err)]
    fn read_body(
        &self,
        resp: HttpResponse,
        expected: ExpectedBody,
        etag: &OnceLock<Option<String>>,
        what: &str,
    ) -> Result<BodyAttempt<Vec<u8>>> {
        let response_etag = header_str(&resp, "ETag").map(str::to_owned);
        let (take_limit, capacity) = match &expected {
            ExpectedBody::Range {
                start,
                end,
                read_cap,
            } => (*read_cap, (end - start + 1) as usize),
            ExpectedBody::Full { content_length } => {
                if *content_length > self.max_full_body_bytes {
                    return Err(self.full_body_limit_error());
                }
                (self.max_full_body_bytes.saturating_add(1), 0)
            }
        };
        // `into_reader` applies no size limit of its own; `take_limit` caps it.
        let reader = resp.into_body().into_reader();
        let mut buf = Vec::with_capacity(capacity);
        if let Err(e) = reader.take(take_limit).read_to_end(&mut buf) {
            return Ok(BodyAttempt::Retry(DggsStreamError::InvalidParameter(
                format!("Failed reading {} from '{}': {}", what, self.url, e),
            )));
        }
        match expected {
            ExpectedBody::Range { start, end, .. } => {
                let expected_len = (end - start + 1) as usize;
                if buf.len() != expected_len {
                    let err = DggsStreamError::InvalidParameter(format!(
                        "Remote range response for bytes {}-{} has {} bytes, expected {}",
                        start,
                        end,
                        buf.len(),
                        end - start + 1
                    ));
                    if buf.len() < expected_len {
                        return Ok(BodyAttempt::Retry(err));
                    }
                    return Err(err);
                }
            }
            ExpectedBody::Full { content_length } => {
                if buf.len() as u64 > self.max_full_body_bytes {
                    return Err(self.full_body_limit_error());
                }
                if content_length > 0 && content_length != buf.len() as u64 {
                    let err = DggsStreamError::InvalidParameter(format!(
                        "Remote response has {} bytes but Content-Length says {}",
                        buf.len(),
                        content_length
                    ));
                    if (buf.len() as u64) < content_length {
                        return Ok(BodyAttempt::Retry(err));
                    }
                    return Err(err);
                }
            }
        }
        Self::validate_etag(etag, response_etag.as_deref())?;
        Ok(BodyAttempt::Done(buf))
    }

    /// Execute a request with automatic exponential backoff retry on transient
    /// errors, drawing retries from the read's shared `budget`.
    fn execute_request<F>(
        &self,
        request: &PreparedRequest,
        budget: &RetryBudget,
        mut make_request: F,
    ) -> Result<HttpResponse>
    where
        F: FnMut() -> std::result::Result<HttpResponse, ureq::Error>,
    {
        loop {
            let failure = match make_request() {
                Ok(resp) if resp.status().as_u16() < 400 => return Ok(resp),
                Ok(resp) => RequestFailure::Status(resp),
                Err(e) => RequestFailure::Transport(e),
            };
            let retry_after = match &failure {
                RequestFailure::Status(resp) => header_str(resp, "Retry-After").map(str::to_owned),
                RequestFailure::Transport(_) => None,
            };
            let attempt = if failure.is_transient() {
                budget.take()
            } else {
                None
            };
            let Some(attempt) = attempt else {
                return Err(match failure {
                    RequestFailure::Status(resp) => match resp.status().as_u16() {
                        412 => DggsStreamError::InvalidParameter(
                            "Remote raster changed during scan (HTTP 412 Precondition Failed)"
                                .into(),
                        ),
                        404 => DggsStreamError::InvalidParameter(format!(
                            "{NOT_FOUND_PREFIX}{}",
                            self.url
                        )),
                        status => {
                            // A refusal is the only sign the caller gets
                            // that a configured token stayed home.
                            let hint = match request.withheld_token {
                                Some(why) if matches!(status, 401 | 403) => {
                                    format!(" (DGGS_STREAM_AUTH_TOKEN was not sent: {why})")
                                }
                                _ => String::new(),
                            };
                            DggsStreamError::InvalidParameter(format!(
                                "HTTP request failed for '{}': HTTP {} - {}{}",
                                self.url,
                                status,
                                resp.status().canonical_reason().unwrap_or("Unknown Status"),
                                hint
                            ))
                        }
                    },
                    RequestFailure::Transport(t) => DggsStreamError::InvalidParameter(format!(
                        "Network transport error connecting to '{}': {}",
                        self.url, t
                    )),
                });
            };

            // Jittered exponential backoff, honoring Retry-After
            std::thread::sleep(retry_delay(
                attempt,
                retry_entropy(),
                retry_after.as_deref(),
            ));
        }
    }

    /// Probe remote server to determine byte-range capability and initial header data.
    #[allow(clippy::result_large_err)]
    pub fn probe(&self, initial_fetch_len: usize) -> Result<ProbeResult> {
        let etag = self.pinned_etag()?;
        self.retry_body(|budget| self.probe_once(initial_fetch_len, &etag, budget))
    }

    #[allow(clippy::result_large_err)]
    fn probe_once(
        &self,
        initial_fetch_len: usize,
        etag: &OnceLock<Option<String>>,
        budget: &RetryBudget,
    ) -> Result<BodyAttempt<ProbeResult>> {
        let range_header = format!("bytes=0-{}", initial_fetch_len.saturating_sub(1));
        let resp = self.send_range(&range_header, etag, budget)?;

        let status = resp.status().as_u16();
        if status == 206 {
            let content_range = header_str(&resp, "Content-Range").map(str::to_owned);
            let (_, _, parsed_total) = content_range
                .as_deref()
                .and_then(parse_content_range)
                .ok_or_else(|| {
                    DggsStreamError::InvalidParameter(
                        "Remote range response lacks a valid Content-Range header".to_string(),
                    )
                })?;
            let expected_end = (initial_fetch_len as u64 - 1).min(parsed_total - 1);
            validate_range_response_headers(
                status,
                content_range.as_deref(),
                0,
                expected_end,
                None,
            )?;
            let buf = match self.read_body(
                resp,
                ExpectedBody::Range {
                    start: 0,
                    end: expected_end,
                    read_cap: initial_fetch_len as u64 + 1,
                },
                etag,
                "initial header bytes",
            )? {
                BodyAttempt::Done(buf) => buf,
                BodyAttempt::Retry(e) => return Ok(BodyAttempt::Retry(e)),
            };
            Ok(BodyAttempt::Done(ProbeResult::Partial {
                data: buf,
                total_size: parsed_total,
            }))
        } else if status == 200 {
            // Server returned entire body (or file is small / server ignores ranges)
            let cl = header_str(&resp, "Content-Length")
                .and_then(|h| h.parse::<u64>().ok())
                .unwrap_or(0);
            let buf = match self.read_body(
                resp,
                ExpectedBody::Full { content_length: cl },
                etag,
                "response",
            )? {
                BodyAttempt::Done(buf) => buf,
                BodyAttempt::Retry(e) => return Ok(BodyAttempt::Retry(e)),
            };
            let total_size = buf.len() as u64;
            Ok(BodyAttempt::Done(ProbeResult::Complete {
                data: buf,
                total_size,
            }))
        } else {
            Err(DggsStreamError::InvalidParameter(format!(
                "Unexpected HTTP status {} from '{}'",
                status, self.url
            )))
        }
    }

    /// Fetch an arbitrary byte range directly from the remote server with retry and verification
    #[allow(clippy::result_large_err)]
    pub fn fetch_range(
        &self,
        start: u64,
        end: u64,
        expected_total: Option<u64>,
    ) -> Result<Vec<u8>> {
        if start > end || expected_total.is_some_and(|total| end >= total) {
            let total_msg = expected_total
                .map(|t| format!(" of {} bytes", t))
                .unwrap_or_default();
            return Err(DggsStreamError::InvalidParameter(format!(
                "Requested remote byte range {}-{} lies outside file{}",
                start, end, total_msg
            )));
        }
        let etag = self.pinned_etag()?;
        self.retry_body(|budget| self.fetch_range_once(start, end, expected_total, &etag, budget))
    }

    #[allow(clippy::result_large_err)]
    fn fetch_range_once(
        &self,
        start: u64,
        end: u64,
        expected_total: Option<u64>,
        etag: &OnceLock<Option<String>>,
        budget: &RetryBudget,
    ) -> Result<BodyAttempt<Vec<u8>>> {
        let range_header = format!("bytes={}-{}", start, end);
        let resp = self.send_range(&range_header, etag, budget)?;

        let status = resp.status().as_u16();
        let content_range = header_str(&resp, "Content-Range").map(str::to_owned);

        validate_range_response_headers(
            status,
            content_range.as_deref(),
            start,
            end,
            expected_total,
        )?;

        self.read_body(
            resp,
            ExpectedBody::Range {
                start,
                end,
                read_cap: end - start + 2,
            },
            etag,
            &format!("range {}", range_header),
        )
    }
}
