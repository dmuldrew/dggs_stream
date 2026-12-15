//! Authentication and host-policy handling for remote HTTP requests.

use url::Url;

/// Comma-separated hosts that may receive `DGGS_STREAM_AUTH_TOKEN`. An entry is
/// an exact host (`data.example.com`) or, with a leading `.` or `*.`, a
/// domain and all of its subdomains (`.example.com`).
pub const AUTH_HOSTS_ENV: &str = "DGGS_STREAM_AUTH_HOSTS";

/// Headers sent with every request to one URL, and what was held back.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct RequestHeaders {
    pub(super) headers: Vec<(String, String)>,
    /// Why `DGGS_STREAM_AUTH_TOKEN` is set but not sent to this URL.
    pub(super) withheld_token: Option<&'static str>,
}

fn is_loopback_host(host: &str) -> bool {
    let host = host.trim_start_matches('[').trim_end_matches(']');
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// Whether `host` is `domain` or one of its subdomains.
fn host_in_domain(host: &str, domain: &str) -> bool {
    let (host, domain) = (host.to_ascii_lowercase(), domain.to_ascii_lowercase());
    !domain.is_empty()
        && (host == domain
            || host
                .strip_suffix(&domain)
                .is_some_and(|rest| rest.ends_with('.')))
}

/// Whether `host` matches an entry of an [`AUTH_HOSTS_ENV`] list.
fn auth_host_allowed(host: &str, allowed: &str) -> bool {
    allowed.split(',').map(str::trim).any(|entry| {
        match entry.strip_prefix("*.").or_else(|| entry.strip_prefix('.')) {
            Some(domain) => host_in_domain(host, domain),
            None => !entry.is_empty() && host.eq_ignore_ascii_case(entry),
        }
    })
}

/// Match the service labels at the end of an AWS S3 data endpoint. Any
/// preceding labels are the virtual-hosted bucket name.
fn is_aws_s3_host(host: &str) -> bool {
    let Some(prefix) = host
        .strip_suffix(".amazonaws.com")
        .or_else(|| host.strip_suffix(".amazonaws.com.cn"))
    else {
        return false;
    };
    let mut labels = prefix.rsplit('.');
    let last = labels.next().unwrap_or_default();
    if matches!(last, "s3" | "s3-accelerate") {
        return true;
    }
    if last == "dualstack" {
        return labels.next() == Some("s3-accelerate");
    }
    // A regional service ends in a region such as us-east-1 or us-gov-west-1.
    let region = last.strip_prefix("s3-").unwrap_or(last);
    let Some((country, rest)) = region.split_once('-') else {
        return false;
    };
    let Some((area, number)) = rest.rsplit_once('-') else {
        return false;
    };
    if country.len() != 2
        || !country.bytes().all(|b| b.is_ascii_lowercase())
        || !area
            .split('-')
            .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_lowercase()))
        || number.is_empty()
        || !number.bytes().all(|b| b.is_ascii_digit())
    {
        return false;
    }
    if region != last {
        return true; // Legacy s3-REGION endpoint.
    }
    let service = match labels.next() {
        Some("dualstack") => labels.next(),
        service => service,
    };
    matches!(
        service,
        Some("s3" | "s3-fips" | "s3-accesspoint" | "s3-object-lambda" | "s3-outposts")
    )
}

/// Whether a parsed URL host is an AWS S3 endpoint or belongs to the
/// explicitly configured S3-compatible service.
fn is_s3_endpoint(url: &Url, custom_endpoint: Option<&str>) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    if is_aws_s3_host(host) && url.scheme() == "https" && url.port().is_none() {
        return true;
    }
    let Some(endpoint) = custom_endpoint.map(str::trim) else {
        return false;
    };
    let endpoint = if endpoint.contains("://") {
        Url::parse(endpoint)
    } else {
        Url::parse(&format!("https://{endpoint}"))
    };
    endpoint.is_ok_and(|endpoint| {
        endpoint.scheme() == url.scheme()
            && endpoint.port_or_known_default() == url.port_or_known_default()
            && endpoint
                .host_str()
                .is_some_and(|domain| host_in_domain(host, domain))
    })
}

/// Default headers for requests to `url` (requester pays, auth tokens), with
/// `env` standing in for the process environment.
///
/// Credentials are bound to where they may go, because the URL is often
/// caller-supplied (a SQL argument) while the environment belongs to the
/// process:
///
/// - Nothing secret is sent over plain `http://`, except to a loopback host.
/// - `DGGS_STREAM_AUTH_TOKEN` is sent as a bearer token only to hosts listed in
///   [`AUTH_HOSTS_ENV`].
/// - `AWS_SESSION_TOKEN` is sent only to S3 endpoints.
pub(super) fn default_headers_for(
    url: &str,
    env: &dyn Fn(&str) -> Option<String>,
) -> RequestHeaders {
    let mut out = RequestHeaders::default();
    let var = |name: &str| {
        env(name)
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty())
    };

    // Requester pays (AWS Open Data Program). Not a credential.
    if var("AWS_REQUEST_PAYER").is_some_and(|payer| payer.eq_ignore_ascii_case("requester")) {
        out.headers
            .push(("x-amz-request-payer".to_string(), "requester".to_string()));
    }

    let parsed = Url::parse(url.trim()).ok();
    let host = parsed.as_ref().and_then(Url::host_str).unwrap_or("");
    let confidential = !host.is_empty()
        && (parsed.as_ref().is_some_and(|u| u.scheme() == "https") || is_loopback_host(host));

    // Bearer token or AWS session token
    if env("DGGS_STREAM_AUTH_TOKEN").is_some() {
        if let Some(token) = var("DGGS_STREAM_AUTH_TOKEN") {
            if !confidential {
                out.withheld_token = Some("the URL is not https");
            } else if !var(AUTH_HOSTS_ENV).is_some_and(|allowed| auth_host_allowed(host, &allowed))
            {
                out.withheld_token = Some("its host is not listed in DGGS_STREAM_AUTH_HOSTS");
            } else {
                out.headers
                    .push(("Authorization".to_string(), format!("Bearer {token}")));
            }
        }
    } else if let Some(session_token) = var("AWS_SESSION_TOKEN") {
        let endpoint = var("AWS_ENDPOINT_URL").or_else(|| var("AWS_S3_ENDPOINT"));
        if confidential
            && parsed
                .as_ref()
                .is_some_and(|url| is_s3_endpoint(url, endpoint.as_deref()))
        {
            out.headers
                .push(("x-amz-security-token".to_string(), session_token));
        }
    }

    out
}
