//! HTTP client shared by playlist fetches, probes, and audio ranges.
//!
//! Uses ureq with rustls, the system certificate store, environment proxies,
//! and one redirect policy: http(s) only, at most 10 redirects. Errors never
//! include a query string or user info, because signed URLs end up in logs.

use std::fmt;
use std::time::Duration;

use ureq::tls::{Certificate, RootCerts, TlsConfig};
use ureq::{Agent, Proxy};

pub const MAX_REDIRECTS: u32 = 10;
pub const MAX_PLAYLIST_BODY: usize = 4 << 20;
/// Most leading bytes a 200 answer may discard to honor an offset.
pub const MAX_SKIP: u64 = 8 << 20;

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

#[derive(Debug, Clone)]
pub struct HttpResponse {
    pub status: u16,
    pub final_url: String,
    pub content_type: Option<String>,
    pub content_length: Option<u64>,
    pub content_range: Option<String>,
    pub body: Vec<u8>,
}

/// A bounded range read: at most `want` bytes, after at most `max_skip`
/// discarded leading bytes when a server ignores the range at offset > 0.
#[derive(Debug, Clone)]
pub struct RangeResponse {
    pub status: u16,
    pub content_range: Option<String>,
    pub content_length: Option<u64>,
    pub content_type: Option<String>,
    pub body: Vec<u8>,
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
    pub fn new(user_agent: &str) -> Self {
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
            .user_agent(user_agent)
            .tls_config(tls.build())
            .proxy(proxy)
            .build();
        Self {
            agent: Agent::new_with_config(config),
        }
    }

    /// Plain GET for playlist text, with a bounded body.
    pub fn get(&self, url: &str, timeout: Duration, max_body: usize) -> Result<HttpResponse> {
        check_http_url(url)?;
        let request = self
            .agent
            .get(url.trim())
            .config()
            .timeout_global(Some(timeout))
            .build();
        let response = request.call().map_err(describe_error)?;
        let status = response.status().as_u16();
        let final_url = ureq::ResponseExt::get_uri(&response).to_string();
        let content_type = header_text(&response, "content-type");
        let content_range = header_text(&response, "content-range");
        let content_length = header_text(&response, "content-length").and_then(|v| v.parse().ok());
        let body = if max_body == 0 || (100..200).contains(&status) || status == 304 {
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
            content_type,
            content_length,
            content_range,
            body,
        })
    }

    /// GET with `Range: bytes=start-end`, reading at most `want` bytes.
    ///
    /// - `want == 0` reads no body (probe).
    /// - A 206 or a 200 at offset 0 returns at most `want` bytes.
    /// - A 200 at offset > 0 discards `start` leading bytes while streaming;
    ///   when `start > max_skip`, it returns an `Upstream ignored the byte
    ///   range` error at once without reading the body.
    /// - Other statuses return no body.
    pub fn get_range(
        &self,
        url: &str,
        start: u64,
        end: u64,
        want: usize,
        timeout: Duration,
        max_skip: u64,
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
        let content_type = header_text(&response, "content-type");

        let body = if want == 0 || !(status == 200 || status == 206) {
            Vec::new()
        } else if status == 200 && start > 0 {
            if start > max_skip {
                return Err(HttpError::new("Upstream ignored the byte range"));
            }
            let mut reader = response.into_body().into_reader();
            let skipped = std::io::copy(&mut reader.by_ref().take(start), &mut std::io::sink())
                .map_err(|_| HttpError::new("network error"))?;
            if skipped < start {
                return Ok(RangeResponse {
                    status,
                    content_range,
                    content_length,
                    content_type,
                    body: Vec::new(),
                });
            }
            let mut body = Vec::new();
            reader
                .take(want as u64)
                .read_to_end(&mut body)
                .map_err(|_| HttpError::new("network error"))?;
            body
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
            content_type,
            body,
        })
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
    use super::test_server::{TestServer, response, response_bytes};
    use super::*;

    fn client() -> HttpClient {
        HttpClient::new("TestAgent/1.0")
    }

    fn raw_response(status: &str, headers: &[(&str, &str)], body: &[u8]) -> Vec<u8> {
        response_bytes(status, headers, body)
    }

    #[test]
    fn scheme_check_and_redaction() {
        assert!(check_http_url("https://example.com/a.mp3").is_ok());
        assert!(check_http_url("  http://example.com:8080/a?b=1 ").is_ok());
        assert!(check_http_url("file:///etc/passwd").is_err());
        assert!(check_http_url("ftp://example.com/a").is_err());
        assert!(check_http_url("https:///nohost").is_err());
        assert!(check_http_url("not a url").is_err());
        assert!(check_http_url("").is_err());

        assert_eq!(
            redact_url("https://user:secret@example.com:8443/a.mp3?token=abc#frag"),
            "https://example.com:8443/a.mp3"
        );
        assert_eq!(redact_url("http://example.com"), "http://example.com");
        assert_eq!(redact_url("garbage"), "<invalid url>");
    }

    #[test]
    fn get_returns_status_headers_and_body() {
        let server = TestServer::start(|_| {
            response(
                "200 OK",
                &[("Content-Type", "audio/x-mpegurl; charset=utf-8")],
                "#EXTM3U\n",
            )
        });
        let answer = client()
            .get(
                &server.url("/list.m3u"),
                Duration::from_secs(2),
                MAX_PLAYLIST_BODY,
            )
            .unwrap();
        assert_eq!(answer.status, 200);
        assert_eq!(answer.body, b"#EXTM3U\n");
        assert_eq!(
            answer.content_type.as_deref(),
            Some("audio/x-mpegurl; charset=utf-8")
        );
        assert_eq!(answer.final_url, server.url("/list.m3u"));
        assert_eq!(server.requests(), 1);
    }

    #[test]
    fn body_over_limit_is_an_error() {
        let server = TestServer::start(|_| response("200 OK", &[], "0123456789"));
        let err = client()
            .get(&server.url("/big.m3u"), Duration::from_secs(2), 4)
            .unwrap_err();
        assert_eq!(err.0, "response too large");
    }

    #[test]
    fn redirects_are_followed_and_capped() {
        let server = TestServer::start(|req| match req.target.as_str() {
            "/a" => response("302 Found", &[("Location", "/b")], ""),
            "/b" => response("200 OK", &[], "done"),
            _ => response("302 Found", &[("Location", "/loop")], ""),
        });
        let http = client();
        let answer = http
            .get(&server.url("/a"), Duration::from_secs(2), MAX_PLAYLIST_BODY)
            .unwrap();
        assert_eq!(answer.status, 200);
        assert_eq!(answer.body, b"done");
        assert_eq!(answer.final_url, server.url("/b"));

        let before = server.requests();
        let err = http
            .get(
                &server.url("/loop"),
                Duration::from_secs(2),
                MAX_PLAYLIST_BODY,
            )
            .unwrap_err();
        assert_eq!(err.0, "too many redirects");
        assert_eq!(server.requests() - before, 11);
    }

    #[test]
    fn non_http_schemes_never_reach_the_network() {
        let http = client();
        assert!(
            http.get("file:///etc/passwd", Duration::from_secs(2), 1024)
                .is_err()
        );
        assert!(
            http.get("ftp://example.com/a", Duration::from_secs(2), 1024)
                .is_err()
        );
    }

    #[test]
    fn user_agent_is_sent() {
        let server = TestServer::start(|req| {
            assert_eq!(req.method, "GET");
            response(
                "200 OK",
                &[],
                &req.headers.get("user-agent").cloned().unwrap_or_default(),
            )
        });
        let answer = client()
            .get(&server.url("/a.m3u"), Duration::from_secs(2), 1024)
            .unwrap();
        assert_eq!(answer.body, b"TestAgent/1.0");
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
        let http = client();
        let answer = http
            .get_range(
                &server.url("/a.mp3"),
                10,
                13,
                4,
                Duration::from_secs(2),
                MAX_SKIP,
            )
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
                &[
                    ("Content-Range", "bytes 0-0/12345"),
                    ("Content-Type", "audio/mpeg"),
                ],
                &[0u8],
            )
        });
        let http = client();
        let answer = http
            .get_range(
                &server.url("/a.mp3"),
                0,
                0,
                0,
                Duration::from_secs(2),
                MAX_SKIP,
            )
            .unwrap();
        assert_eq!(answer.status, 206);
        assert!(answer.body.is_empty());
        assert_eq!(answer.content_range.as_deref(), Some("bytes 0-0/12345"));
        assert_eq!(answer.content_type.as_deref(), Some("audio/mpeg"));
    }

    #[test]
    fn range_200_at_zero_is_bounded() {
        let server =
            TestServer::start(|_| raw_response("200 OK", &[], &[1u8, 2, 3, 4, 5, 6, 7, 8]));
        let http = client();
        let answer = http
            .get_range(
                &server.url("/a.mp3"),
                0,
                7,
                4,
                Duration::from_secs(2),
                MAX_SKIP,
            )
            .unwrap();
        assert_eq!(answer.status, 200);
        assert_eq!(answer.body, vec![1, 2, 3, 4]);
    }

    #[test]
    fn range_200_at_later_offset_skips_the_prefix() {
        let data: Vec<u8> = (0..16).collect();
        let server = TestServer::start(move |_| raw_response("200 OK", &[], &data));
        let http = client();
        let answer = http
            .get_range(
                &server.url("/a.mp3"),
                4,
                7,
                4,
                Duration::from_secs(2),
                MAX_SKIP,
            )
            .unwrap();
        assert_eq!(answer.status, 200);
        assert_eq!(answer.body, vec![4, 5, 6, 7]);

        let err = http
            .get_range(&server.url("/a.mp3"), 8, 11, 4, Duration::from_secs(2), 4)
            .unwrap_err();
        assert_eq!(err.0, "Upstream ignored the byte range");

        // Offset beyond the end returns an empty body.
        let answer = http
            .get_range(
                &server.url("/a.mp3"),
                40,
                43,
                4,
                Duration::from_secs(2),
                MAX_SKIP,
            )
            .unwrap();
        assert!(answer.body.is_empty());
    }

    #[test]
    fn range_416_and_other_statuses_read_no_body() {
        let server = TestServer::start(|req| match req.target.as_str() {
            "/gone" => raw_response("404 Not Found", &[], b"nope"),
            _ => raw_response("416 Range Not Satisfiable", &[], &[]),
        });
        let http = client();
        let answer = http
            .get_range(
                &server.url("/a.mp3"),
                100,
                103,
                4,
                Duration::from_secs(2),
                MAX_SKIP,
            )
            .unwrap();
        assert_eq!(answer.status, 416);
        assert!(answer.body.is_empty());

        let missing = http
            .get_range(
                &server.url("/gone"),
                0,
                3,
                4,
                Duration::from_secs(2),
                MAX_SKIP,
            )
            .unwrap();
        assert_eq!(missing.status, 404);
        assert!(missing.body.is_empty());
    }

    #[test]
    fn slow_server_hits_the_timeout() {
        let server = TestServer::start(|_| {
            std::thread::sleep(Duration::from_millis(300));
            response("200 OK", &[], "late")
        });
        let err = client()
            .get(&server.url("/slow"), Duration::from_millis(80), 1024)
            .unwrap_err();
        assert_eq!(err.0, "request timed out");
    }
}
