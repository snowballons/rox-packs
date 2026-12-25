//! HTTP client shared by feeds, covers, chapters and audio ranges.
//!
//! Uses ureq with rustls, the system certificate store, environment proxies,
//! and one redirect policy: http(s) only, at most 10 redirects. Errors never
//! include a query string or user info, because signed URLs end up in logs.

use std::fmt;
use std::time::Duration;

use ureq::tls::{Certificate, RootCerts, TlsConfig};
use ureq::{Agent, Proxy};

pub const USER_AGENT: &str = concat!(
    "RoxPodcastPlugin/",
    env!("CARGO_PKG_VERSION"),
    " (+https://github.com/zealsprince/rox)"
);
pub const MAX_REDIRECTS: u32 = 10;
pub const MAX_BODY: usize = 32 << 20;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpError(pub String);

impl fmt::Display for HttpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for HttpError {}

impl HttpError {
    fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

pub type Result<T> = std::result::Result<T, HttpError>;

/// Only http and https URLs may be fetched.
pub fn check_http_url(url: &str) -> Result<()> {
    let trimmed = url.trim();
    if trimmed.is_empty() {
        return Err(HttpError::new("empty URL"));
    }
    let lower = trimmed.to_ascii_lowercase();
    let rest = if let Some(rest) = lower.strip_prefix("https://") {
        rest
    } else if let Some(rest) = lower.strip_prefix("http://") {
        rest
    } else {
        return Err(HttpError::new("only http and https URLs are allowed"));
    };
    if trimmed.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err(HttpError::new("URL contains spaces or control characters"));
    }
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let host = authority.rsplit('@').next().unwrap_or(authority);
    let host = host.split(':').next().unwrap_or(host);
    if host.is_empty() {
        return Err(HttpError::new("URL has no host"));
    }
    Ok(())
}

/// `scheme://host/path` with user info, query string and fragment removed.
pub fn redact_url(url: &str) -> String {
    let trimmed = url.trim();
    let Some(sep) = trimmed.find("://") else {
        return "<invalid url>".to_string();
    };
    let scheme = &trimmed[..sep];
    let rest = &trimmed[sep + 3..];
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let host = authority.rsplit('@').next().unwrap_or(authority);
    let after_authority = &rest[authority_end..];
    let path = match after_authority.find(['?', '#']) {
        Some(end) => &after_authority[..end],
        None => after_authority,
    };
    format!("{scheme}://{host}{path}")
}

/// Charset label from a Content-Type header.
pub fn charset_from_content_type(content_type: &str) -> Option<String> {
    for part in content_type.split(';').skip(1) {
        let part = part.trim();
        if let Some((name, value)) = part.split_once('=')
            && name.trim().eq_ignore_ascii_case("charset")
        {
            let value = value.trim().trim_matches('"').trim();
            if !value.is_empty() {
                return Some(value.to_string());
            }
        }
    }
    None
}

/// Per-request options. Timeouts stay below the host call budget.
#[derive(Debug, Clone)]
pub struct RequestOptions {
    pub timeout: Duration,
    pub max_body: usize,
    pub if_none_match: Option<String>,
    pub if_modified_since: Option<String>,
    pub range: Option<(u64, u64)>,
}

impl Default for RequestOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(8),
            max_body: MAX_BODY,
            if_none_match: None,
            if_modified_since: None,
            range: None,
        }
    }
}

/// Why a streaming download stopped. `Io` is a local write problem
/// (disk full, permission), separate from a network failure.
#[derive(Debug)]
pub enum DownloadError {
    Http(HttpError),
    Io(std::io::Error),
    Cancelled,
}

/// A bounded range read for audio streams: at most `want` bytes.
#[derive(Debug, Clone)]
pub struct RangeResponse {
    pub status: u16,
    pub content_range: Option<String>,
    pub content_length: Option<u64>,
    pub body: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct HttpResponse {
    pub status: u16,
    pub final_url: String,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub content_type: Option<String>,
    pub content_length: Option<u64>,
    pub content_range: Option<String>,
    pub body: Vec<u8>,
}

impl HttpResponse {
    pub fn charset(&self) -> Option<String> {
        self.content_type
            .as_deref()
            .and_then(charset_from_content_type)
    }
}

#[derive(Clone)]
pub struct HttpClient {
    agent: Agent,
}

impl fmt::Debug for HttpClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HttpClient")
    }
}

fn native_root_certs() -> Vec<Certificate<'static>> {
    let loaded = rustls_native_certs::load_native_certs();
    loaded
        .certs
        .iter()
        .map(|cert| Certificate::from_der(cert.as_ref()).to_owned())
        .collect()
}

impl HttpClient {
    /// Build one agent: system roots, environment proxy, bounded redirects.
    pub fn new() -> Self {
        let mut tls = TlsConfig::builder();
        let certs = native_root_certs();
        if !certs.is_empty() {
            tls = tls.root_certs(RootCerts::new_with_certs(&certs));
        }
        let proxy = Proxy::try_from_env();
        let config = Agent::config_builder()
            .http_status_as_error(false)
            .max_redirects(MAX_REDIRECTS)
            .max_redirects_will_error(true)
            .save_redirect_history(true)
            .user_agent(USER_AGENT)
            .tls_config(tls.build())
            .proxy(proxy)
            .build();
        Self {
            agent: Agent::new_with_config(config),
        }
    }

    pub fn get(&self, url: &str, options: &RequestOptions) -> Result<HttpResponse> {
        check_http_url(url)?;
        let mut request = self
            .agent
            .get(url.trim())
            .config()
            .timeout_global(Some(options.timeout))
            .build();
        if let Some(etag) = &options.if_none_match {
            request = request.header("If-None-Match", etag.as_str());
        }
        if let Some(since) = &options.if_modified_since {
            request = request.header("If-Modified-Since", since.as_str());
        }
        if let Some((start, end)) = options.range {
            request = request.header("Range", format!("bytes={start}-{end}").as_str());
        }
        let response = request.call().map_err(describe_error)?;
        read_response(response, options.max_body)
    }

    /// GET with `Range: bytes=start-end`, reading at most `want` bytes.
    /// A 200 at `start > 0` answers with an empty body so the caller can
    /// error without downloading the rest of the file.
    pub fn get_range(
        &self,
        url: &str,
        start: u64,
        end: u64,
        want: usize,
        timeout: Duration,
    ) -> Result<RangeResponse> {
        use std::io::Read as _;

        check_http_url(url)?;
        let mut request = self
            .agent
            .get(url.trim())
            .config()
            .timeout_global(Some(timeout))
            .build();
        let range = format!("bytes={start}-{end}");
        request = request.header("Range", range.as_str());
        let response = request.call().map_err(describe_error)?;
        let status = response.status().as_u16();
        let content_range = header_text(&response, "content-range");
        let content_length = header_text(&response, "content-length").and_then(|v| v.parse().ok());

        let skip_body =
            want == 0 || !(status == 200 || status == 206) || (status == 200 && start > 0);
        let body = if skip_body {
            Vec::new()
        } else {
            let reader = response.into_body().into_reader();
            let mut body = Vec::new();
            reader
                .take(want as u64)
                .read_to_end(&mut body)
                .map_err(|_| HttpError::new("network error"))?;
            body
        };

        Ok(RangeResponse {
            status,
            content_range,
            content_length,
            body,
        })
    }

    /// Stream a GET body to `writer` in 64 KiB chunks, without holding the
    /// whole file in memory. `progress` gets the running byte count. The
    /// cancel check runs between chunks. `timeout` limits connecting and
    /// each read, not the whole transfer.
    pub fn get_to_writer(
        &self,
        url: &str,
        timeout: Duration,
        writer: &mut dyn std::io::Write,
        progress: &mut dyn FnMut(u64),
        cancelled: &dyn Fn() -> bool,
    ) -> std::result::Result<u64, DownloadError> {
        use std::io::Read as _;

        check_http_url(url).map_err(DownloadError::Http)?;
        let request = self
            .agent
            .get(url.trim())
            .config()
            .timeout_global(None)
            .timeout_per_call(Some(timeout))
            .timeout_per_read(Some(timeout))
            .build();
        let response = request
            .call()
            .map_err(|error| DownloadError::Http(describe_error(error)))?;
        let status = response.status().as_u16();
        if status != 200 {
            return Err(DownloadError::Http(HttpError::new(format!(
                "http status: {status}"
            ))));
        }
        let mut reader = response.into_body().into_reader();
        let mut buffer = [0u8; 64 * 1024];
        let mut total = 0u64;
        loop {
            if cancelled() {
                return Err(DownloadError::Cancelled);
            }
            let count = reader
                .read(&mut buffer)
                .map_err(|_| DownloadError::Http(HttpError::new("network error")))?;
            if count == 0 {
                break;
            }
            writer
                .write_all(&buffer[..count])
                .map_err(DownloadError::Io)?;
            total += count as u64;
            progress(total);
        }
        if cancelled() {
            return Err(DownloadError::Cancelled);
        }
        Ok(total)
    }

    pub fn head(&self, url: &str, timeout: Duration) -> Result<HttpResponse> {
        check_http_url(url)?;
        let request = self
            .agent
            .head(url.trim())
            .config()
            .timeout_global(Some(timeout))
            .build();
        let response = request.call().map_err(describe_error)?;
        read_response(response, 0)
    }
}

impl Default for HttpClient {
    fn default() -> Self {
        Self::new()
    }
}

fn header_text(response: &ureq::http::Response<ureq::Body>, name: &str) -> Option<String> {
    response
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn read_response(
    response: ureq::http::Response<ureq::Body>,
    max_body: usize,
) -> Result<HttpResponse> {
    let status = response.status().as_u16();
    let final_url = ureq::ResponseExt::get_uri(&response).to_string();
    let etag = header_text(&response, "etag");
    let last_modified = header_text(&response, "last-modified");
    let content_type = header_text(&response, "content-type");
    let content_range = header_text(&response, "content-range");
    let content_length = header_text(&response, "content-length").and_then(|v| v.parse().ok());

    // A HEAD answer and statuses without a body keep an empty body.
    let body = if max_body == 0 || status == 304 || (100..200).contains(&status) {
        Vec::new()
    } else {
        response
            .into_body()
            .into_with_config()
            .limit(max_body as u64)
            .read_to_vec()
            .map_err(describe_error)?
    };

    Ok(HttpResponse {
        status,
        final_url,
        etag,
        last_modified,
        content_type,
        content_length,
        content_range,
        body,
    })
}

/// Short error text that never contains the URL.
fn describe_error(error: ureq::Error) -> HttpError {
    let text = match error {
        ureq::Error::StatusCode(code) => format!("http status: {code}"),
        ureq::Error::BadUri(_) => "bad url".to_string(),
        ureq::Error::Timeout(_) => "request timed out".to_string(),
        ureq::Error::HostNotFound => "host not found".to_string(),
        ureq::Error::ConnectionFailed => "connection failed".to_string(),
        ureq::Error::TooManyRedirects => "too many redirects".to_string(),
        ureq::Error::RedirectFailed => "redirect failed".to_string(),
        ureq::Error::BodyExceedsLimit(_) => "response too large".to_string(),
        ureq::Error::Tls(_) | ureq::Error::Rustls(_) => "TLS error".to_string(),
        ureq::Error::InvalidProxyUrl => "invalid proxy URL".to_string(),
        ureq::Error::Io(_) => "network error".to_string(),
        _ => "request failed".to_string(),
    };
    HttpError::new(text)
}

#[cfg(test)]
pub(crate) mod test_server {
    use std::collections::HashMap;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::thread::{self, JoinHandle};
    use std::time::Duration;

    pub struct RequestInfo {
        pub method: String,
        pub target: String,
        pub headers: HashMap<String, String>,
    }

    pub struct TestServer {
        addr: String,
        stop: Arc<AtomicBool>,
        requests: Arc<AtomicUsize>,
        handle: Option<JoinHandle<()>>,
    }

    impl TestServer {
        pub fn start<F>(handler: F) -> Self
        where
            F: Fn(&RequestInfo) -> Vec<u8> + Send + Sync + 'static,
        {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            listener.set_nonblocking(true).unwrap();
            let stop = Arc::new(AtomicBool::new(false));
            let requests = Arc::new(AtomicUsize::new(0));
            let stop_thread = Arc::clone(&stop);
            let requests_thread = Arc::clone(&requests);
            let handler = Arc::new(handler);
            let handle = thread::spawn(move || {
                while !stop_thread.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            requests_thread.fetch_add(1, Ordering::Relaxed);
                            let mut stream = stream;
                            let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                            let _ = stream.set_nonblocking(false);
                            let _ = handle_connection(&mut stream, &handler);
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(2));
                        }
                        Err(_) => break,
                    }
                }
            });
            Self {
                addr,
                stop,
                requests,
                handle: Some(handle),
            }
        }

        pub fn url(&self, path: &str) -> String {
            format!("http://{}{}", self.addr, path)
        }

        pub fn requests(&self) -> usize {
            self.requests.load(Ordering::Relaxed)
        }
    }

    impl Drop for TestServer {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            let _ = TcpStream::connect(&self.addr);
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
    }

    fn handle_connection<F>(stream: &mut TcpStream, handler: &Arc<F>) -> std::io::Result<()>
    where
        F: Fn(&RequestInfo) -> Vec<u8>,
    {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 1024];
        loop {
            let n = stream.read(&mut chunk)?;
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
            if buf.len() > 64 * 1024 {
                break;
            }
        }
        let text = String::from_utf8_lossy(&buf);
        let mut lines = text.split("\r\n");
        let first = lines.next().unwrap_or("");
        let mut parts = first.split_whitespace();
        let method = parts.next().unwrap_or("").to_string();
        let target = parts.next().unwrap_or("").to_string();
        let mut headers = HashMap::new();
        for line in lines {
            if line.is_empty() {
                break;
            }
            if let Some((name, value)) = line.split_once(':') {
                headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
            }
        }
        let info = RequestInfo {
            method,
            target,
            headers,
        };
        let response = handler(&info);
        stream.write_all(&response)?;
        stream.flush()
    }

    pub fn response(status: &str, headers: &[(&str, &str)], body: &str) -> Vec<u8> {
        response_bytes(status, headers, body.as_bytes())
    }

    pub fn response_bytes(status: &str, headers: &[(&str, &str)], body: &[u8]) -> Vec<u8> {
        let mut out = format!("HTTP/1.1 {status}\r\n").into_bytes();
        for (name, value) in headers {
            out.extend_from_slice(format!("{name}: {value}\r\n").as_bytes());
        }
        out.extend_from_slice(
            format!(
                "Content-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )
            .as_bytes(),
        );
        out.extend_from_slice(body);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::test_server::{TestServer, response};
    use super::*;

    #[test]
    fn scheme_check_and_redaction() {
        assert!(check_http_url("https://example.com/feed.xml").is_ok());
        assert!(check_http_url("  http://example.com:8080/a?b=1 ").is_ok());
        assert!(check_http_url("file:///etc/passwd").is_err());
        assert!(check_http_url("ftp://example.com/a").is_err());
        assert!(check_http_url("https:///nohost").is_err());
        assert!(check_http_url("not a url").is_err());
        assert!(check_http_url("").is_err());

        assert_eq!(
            redact_url("https://user:secret@example.com:8443/feed.xml?token=abc#frag"),
            "https://example.com:8443/feed.xml"
        );
        assert_eq!(redact_url("http://example.com"), "http://example.com");
        assert_eq!(redact_url("garbage"), "<invalid url>");
    }

    #[test]
    fn charset_is_read_from_content_type() {
        assert_eq!(
            charset_from_content_type("text/xml; charset=ISO-8859-1"),
            Some("ISO-8859-1".to_string())
        );
        assert_eq!(
            charset_from_content_type("text/xml; charset=\"utf-8\""),
            Some("utf-8".to_string())
        );
        assert_eq!(charset_from_content_type("text/xml"), None);
    }

    #[test]
    fn get_returns_status_headers_and_body() {
        let server = TestServer::start(|_| {
            response(
                "200 OK",
                &[
                    ("Content-Type", "text/xml; charset=utf-8"),
                    ("ETag", "\"abc\""),
                    ("Last-Modified", "Mon, 01 Jan 2026 00:00:00 GMT"),
                ],
                "hello",
            )
        });
        let client = HttpClient::new();
        let answer = client
            .get(&server.url("/feed.xml"), &RequestOptions::default())
            .unwrap();
        assert_eq!(answer.status, 200);
        assert_eq!(answer.body, b"hello");
        assert_eq!(answer.etag.as_deref(), Some("\"abc\""));
        assert_eq!(
            answer.last_modified.as_deref(),
            Some("Mon, 01 Jan 2026 00:00:00 GMT")
        );
        assert_eq!(answer.charset().as_deref(), Some("utf-8"));
        assert_eq!(answer.final_url, server.url("/feed.xml"));
        assert_eq!(server.requests(), 1);
    }

    #[test]
    fn redirects_are_followed_and_capped() {
        let server = TestServer::start(|req| match req.target.as_str() {
            "/a" => response("302 Found", &[("Location", "/b")], ""),
            "/b" => response("200 OK", &[], "done"),
            _ => response("302 Found", &[("Location", "/loop")], ""),
        });
        let client = HttpClient::new();
        let answer = client
            .get(&server.url("/a"), &RequestOptions::default())
            .unwrap();
        assert_eq!(answer.status, 200);
        assert_eq!(answer.body, b"done");
        assert_eq!(answer.final_url, server.url("/b"));

        let before = server.requests();
        let err = client
            .get(&server.url("/loop"), &RequestOptions::default())
            .unwrap_err();
        assert_eq!(err.0, "too many redirects");
        // 1 original + 10 redirects.
        assert_eq!(server.requests() - before, 11);
    }

    #[test]
    fn non_http_schemes_never_reach_the_network() {
        let client = HttpClient::new();
        assert!(
            client
                .get("file:///etc/passwd", &RequestOptions::default())
                .is_err()
        );
        assert!(
            client
                .get("ftp://example.com/a", &RequestOptions::default())
                .is_err()
        );
    }

    #[test]
    fn invalid_statuses_are_answers_not_errors() {
        let server = TestServer::start(|req| match req.target.as_str() {
            "/gone" => response("304 Not Modified", &[("ETag", "\"v1\"")], ""),
            _ => response("404 Not Found", &[], "nope"),
        });
        let client = HttpClient::new();
        let not_modified = client
            .get(&server.url("/gone"), &RequestOptions::default())
            .unwrap();
        assert_eq!(not_modified.status, 304);
        assert!(not_modified.body.is_empty());

        let missing = client
            .get(&server.url("/missing"), &RequestOptions::default())
            .unwrap();
        assert_eq!(missing.status, 404);
        assert_eq!(missing.body, b"nope");
    }

    #[test]
    fn request_headers_are_sent() {
        let server = TestServer::start(|req| {
            let etag = req
                .headers
                .get("if-none-match")
                .cloned()
                .unwrap_or_default();
            let since = req
                .headers
                .get("if-modified-since")
                .cloned()
                .unwrap_or_default();
            response(
                "200 OK",
                &[],
                &format!(
                    "etag={etag};since={since};ua={}",
                    req.headers.get("user-agent").cloned().unwrap_or_default()
                ),
            )
        });
        let client = HttpClient::new();
        let options = RequestOptions {
            if_none_match: Some("\"e1\"".to_string()),
            if_modified_since: Some("Mon".to_string()),
            ..RequestOptions::default()
        };
        let answer = client.get(&server.url("/f"), &options).unwrap();
        let text = String::from_utf8(answer.body).unwrap();
        assert!(text.contains("etag=\"e1\""));
        assert!(text.contains("since=Mon"));
        assert!(text.contains(concat!("RoxPodcastPlugin/", env!("CARGO_PKG_VERSION"))));
    }

    #[test]
    fn body_over_limit_is_an_error() {
        let server = TestServer::start(|_| response("200 OK", &[], "0123456789"));
        let client = HttpClient::new();
        let options = RequestOptions {
            max_body: 4,
            ..RequestOptions::default()
        };
        let err = client.get(&server.url("/big"), &options).unwrap_err();
        assert_eq!(err.0, "response too large");
    }

    #[test]
    fn head_reads_content_length_without_a_body() {
        let server = TestServer::start(|req| {
            assert_eq!(req.method, "HEAD");
            b"HTTP/1.1 200 OK\r\nContent-Length: 12345\r\nConnection: close\r\n\r\n".to_vec()
        });
        let client = HttpClient::new();
        let answer = client
            .head(&server.url("/ep.mp3"), Duration::from_secs(2))
            .unwrap();
        assert_eq!(answer.status, 200);
        assert_eq!(answer.content_length, Some(12345));
        assert!(answer.body.is_empty());
    }

    fn raw_response(status: &str, headers: &[(&str, &str)], body: &[u8]) -> Vec<u8> {
        let mut out = format!("HTTP/1.1 {status}\r\n").into_bytes();
        for (name, value) in headers {
            out.extend_from_slice(format!("{name}: {value}\r\n").as_bytes());
        }
        out.extend_from_slice(format!("Content-Length: {}\r\n", body.len()).as_bytes());
        out.extend_from_slice(b"Connection: close\r\n\r\n");
        out.extend_from_slice(body);
        out
    }

    #[test]
    fn range_read_returns_only_asked_bytes() {
        let data: Vec<u8> = (0..64).collect();
        let server = TestServer::start(move |req| {
            let range = req.headers.get("range").cloned().unwrap_or_default();
            let (start, end) = range
                .strip_prefix("bytes=")
                .and_then(|r| r.split_once('-'))
                .map(|(a, b)| (a.parse::<usize>().unwrap(), b.parse::<usize>().unwrap()))
                .unwrap();
            let body = &data[start..=end.min(data.len() - 1)];
            let content_range = format!("bytes {start}-{end}/{}", data.len());
            raw_response(
                "206 Partial Content",
                &[("Content-Range", content_range.as_str())],
                body,
            )
        });
        let client = HttpClient::new();
        let answer = client
            .get_range(&server.url("/ep.mp3"), 10, 13, 4, Duration::from_secs(2))
            .unwrap();
        assert_eq!(answer.status, 206);
        assert_eq!(answer.body, vec![10, 11, 12, 13]);
        assert!(answer.content_range.as_deref().unwrap().ends_with("/64"));
    }

    #[test]
    fn range_probe_reads_no_body() {
        let server = TestServer::start(|_| {
            raw_response(
                "206 Partial Content",
                &[("Content-Range", "bytes 0-0/12345")],
                &[0u8],
            )
        });
        let client = HttpClient::new();
        let answer = client
            .get_range(&server.url("/ep.mp3"), 0, 0, 0, Duration::from_secs(2))
            .unwrap();
        assert_eq!(answer.status, 206);
        assert!(answer.body.is_empty());
        assert_eq!(answer.content_range.as_deref(), Some("bytes 0-0/12345"));
    }

    #[test]
    fn range_200_at_zero_is_bounded_and_at_later_offset_is_empty() {
        let server =
            TestServer::start(|_| raw_response("200 OK", &[], &[1u8, 2, 3, 4, 5, 6, 7, 8]));
        let client = HttpClient::new();
        let answer = client
            .get_range(&server.url("/ep.mp3"), 0, 7, 4, Duration::from_secs(2))
            .unwrap();
        assert_eq!(answer.status, 200);
        assert_eq!(answer.body, vec![1, 2, 3, 4]);

        let later = client
            .get_range(&server.url("/ep.mp3"), 4, 7, 4, Duration::from_secs(2))
            .unwrap();
        assert_eq!(later.status, 200);
        assert!(later.body.is_empty());
    }

    #[test]
    fn range_416_answers_empty() {
        let server = TestServer::start(|_| raw_response("416 Range Not Satisfiable", &[], &[]));
        let client = HttpClient::new();
        let answer = client
            .get_range(&server.url("/ep.mp3"), 100, 103, 4, Duration::from_secs(2))
            .unwrap();
        assert_eq!(answer.status, 416);
        assert!(answer.body.is_empty());
    }

    #[test]
    fn slow_server_hits_the_timeout() {
        let server = TestServer::start(|_| {
            std::thread::sleep(Duration::from_millis(300));
            response("200 OK", &[], "late")
        });
        let client = HttpClient::new();
        let options = RequestOptions {
            timeout: Duration::from_millis(80),
            ..RequestOptions::default()
        };
        let err = client.get(&server.url("/slow"), &options).unwrap_err();
        assert_eq!(err.0, "request timed out");
    }
}
