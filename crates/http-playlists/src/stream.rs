//! Audio stream state: open-time probe, bounded range reads, close.
//!
//! One `StreamInstance` per `source.open`. Reads on one stream are
//! serialized; reads on different streams run together. Network errors get
//! one retry inside the call; HTTP answers that cannot continue return an
//! error so the host can close and reopen.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::http::{HttpClient, MAX_SKIP, RangeResponse};

/// Most bytes one `source.read` answers; the host may ask for 512 KiB.
pub const CHUNK_CAP: usize = 256 * 1024;
/// Probe and read timeouts stay under the host's 10 s read cap.
pub const PROBE_TIMEOUT: Duration = Duration::from_secs(8);
pub const READ_TIMEOUT: Duration = Duration::from_secs(8);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamError(pub String);

impl fmt::Display for StreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for StreamError {}

impl StreamError {
    fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

pub type Result<T> = std::result::Result<T, StreamError>;

/// Result of the open-time `Range: bytes=0-0` probe.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Probe {
    pub seekable: bool,
    pub length: Option<u64>,
    pub content_type: Option<String>,
}

/// Total size from a `Content-Range: bytes 0-0/12345` header.
pub fn content_range_total(header: Option<&str>) -> Option<u64> {
    let header = header?;
    let (_, total) = header.rsplit_once('/')?;
    let total = total.trim();
    if total == "*" {
        return None;
    }
    total.parse::<u64>().ok()
}

/// Probe an audio URL with a one-byte range request and no body read.
pub fn probe(http: &HttpClient, url: &str) -> Result<Probe> {
    let response = http
        .get_range(url, 0, 0, 0, PROBE_TIMEOUT, 0)
        .map_err(|error| StreamError::new(error.0))?;
    match response.status {
        206 => Ok(Probe {
            seekable: true,
            length: content_range_total(response.content_range.as_deref()),
            content_type: response.content_type,
        }),
        200 => Ok(Probe {
            seekable: false,
            length: response.content_length,
            content_type: response.content_type,
        }),
        416 => Err(StreamError::new("Upstream HTTP error: 416")),
        status => Err(StreamError::new(format!("Upstream HTTP error: {status}"))),
    }
}

fn extension_of(url: &str) -> String {
    let path = url.split('?').next().unwrap_or(url);
    let path = path.split('#').next().unwrap_or(path);
    path.rsplit('/').next().unwrap_or(path).to_ascii_lowercase()
}

fn extension(url: &str) -> String {
    let name = extension_of(url);
    match name.rsplit_once('.') {
        Some((_, ext)) => ext.to_string(),
        None => String::new(),
    }
}

/// Container hint for a URL and optional Content-Type.
///
/// `Ok(Some(hint))` is a supported container, `Ok(None)` is unknown (rox can
/// sniff it), and `Err` names a known unsupported container. An extension
/// wins when it is known; MIME is the fallback.
pub fn container_hint(
    url: &str,
    mime: Option<&str>,
) -> std::result::Result<Option<&'static str>, String> {
    let ext = extension(url);
    match ext.as_str() {
        "mp3" => return Ok(Some("mp3")),
        "aac" | "adts" => return Ok(Some("aac")),
        "ogg" | "oga" | "opus" => return Ok(Some("ogg")),
        "wav" => return Ok(Some("wav")),
        "mp4" | "m4a" | "m4b" | "m4v" | "mov" => return Ok(Some("mp4")),
        "mkv" | "webm" => return Ok(Some("mkv")),
        "caf" => return Ok(Some("caf")),
        "aiff" | "aif" => return Ok(Some("aiff")),
        "flac" | "wma" | "ape" | "wv" | "alac" | "mpc" | "tta" | "dsf" | "dff" => {
            return Err(format!("unsupported container: {ext}"));
        }
        _ => {}
    }
    let Some(mime) = mime else {
        return Ok(None);
    };
    let mime = mime
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    match mime.as_str() {
        "audio/mpeg" | "audio/mp3" => Ok(Some("mp3")),
        "audio/aac" | "audio/aacp" => Ok(Some("aac")),
        "audio/ogg" | "application/ogg" => Ok(Some("ogg")),
        "audio/wav" | "audio/x-wav" | "audio/wave" => Ok(Some("wav")),
        "audio/mp4" | "audio/x-m4a" | "video/mp4" | "video/x-m4v" | "video/quicktime" => {
            Ok(Some("mp4"))
        }
        "audio/x-matroska" | "video/x-matroska" | "video/webm" => Ok(Some("mkv")),
        "audio/x-caf" => Ok(Some("caf")),
        "audio/aiff" | "audio/x-aiff" => Ok(Some("aiff")),
        "audio/flac" | "audio/x-flac" | "audio/x-ms-wma" | "audio/ape" | "audio/x-ape"
        | "audio/x-wavpack" | "audio/x-alac" | "audio/x-musepack" => Err(format!(
            "unsupported container: {}",
            mime.strip_prefix("audio/").unwrap_or(&mime)
        )),
        _ => Ok(None),
    }
}

/// One open audio stream.
pub struct StreamInstance {
    url: String,
    length: Option<u64>,
    seekable: bool,
    read_lock: Mutex<()>,
}

impl fmt::Debug for StreamInstance {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamInstance")
            .field("length", &self.length)
            .field("seekable", &self.seekable)
            .finish()
    }
}

impl StreamInstance {
    pub fn new(url: String, length: Option<u64>, seekable: bool) -> Self {
        Self {
            url,
            length,
            seekable,
            read_lock: Mutex::new(()),
        }
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    pub fn length(&self) -> Option<u64> {
        self.length
    }

    pub fn seekable(&self) -> bool {
        self.seekable
    }

    /// Bytes from `offset`, at most `want`. Empty means end of stream.
    pub fn read(&self, http: &HttpClient, offset: u64, want: usize) -> Result<Vec<u8>> {
        if want == 0 {
            return Ok(Vec::new());
        }
        if let Some(length) = self.length
            && offset >= length
        {
            return Ok(Vec::new());
        }

        let _guard = self.read_lock.lock().unwrap_or_else(|e| e.into_inner());

        let mut want = want.min(CHUNK_CAP);
        if let Some(length) = self.length {
            let available = length.saturating_sub(offset);
            want = want.min(available.min(usize::MAX as u64) as usize);
            if want == 0 {
                return Ok(Vec::new());
            }
        }
        let end = offset.saturating_add(want as u64 - 1);

        // One retry on a network error; an HTTP answer that cannot continue
        // returns an error at once so the host can reopen.
        let mut last_error = String::new();
        for _ in 0..2 {
            match http.get_range(&self.url, offset, end, want, READ_TIMEOUT, MAX_SKIP) {
                Ok(response) => {
                    return interpret(response, offset, want).map_err(StreamError::new);
                }
                Err(error) => {
                    if error.0 == "Upstream ignored the byte range" {
                        return Err(StreamError::new(error.0));
                    }
                    last_error = error.0;
                }
            }
        }
        Err(StreamError::new(format!("Stream read error: {last_error}")))
    }
}

fn interpret(
    response: RangeResponse,
    offset: u64,
    want: usize,
) -> std::result::Result<Vec<u8>, String> {
    match response.status {
        206 => {
            let mut body = response.body;
            body.truncate(want);
            Ok(body)
        }
        200 => {
            if offset == 0 {
                let mut body = response.body;
                body.truncate(want);
                Ok(body)
            } else {
                // `get_range` already skipped the prefix and capped it.
                let mut body = response.body;
                body.truncate(want);
                Ok(body)
            }
        }
        416 => Ok(Vec::new()),
        status => Err(format!("Upstream HTTP error: {status}")),
    }
}

/// Open streams by id. Ids are `s1`, `s2`, ...
#[derive(Default)]
pub struct StreamRegistry {
    next_id: u64,
    streams: HashMap<String, Arc<StreamInstance>>,
}

impl StreamRegistry {
    pub fn insert(&mut self, instance: StreamInstance) -> String {
        self.next_id += 1;
        let id = format!("s{}", self.next_id);
        self.streams.insert(id.clone(), Arc::new(instance));
        id
    }

    pub fn get(&self, id: &str) -> Option<Arc<StreamInstance>> {
        self.streams.get(id).cloned()
    }

    pub fn remove(&mut self, id: &str) -> Option<Arc<StreamInstance>> {
        self.streams.remove(id)
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.streams.len()
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.streams.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::test_server::{TestServer, response_bytes};
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn client() -> HttpClient {
        HttpClient::new("TestAgent/1.0")
    }

    fn raw_response(status: &str, headers: &[(&str, &str)], body: &[u8]) -> Vec<u8> {
        response_bytes(status, headers, body)
    }

    fn range_of(req: &crate::http::test_server::RequestInfo) -> (usize, usize) {
        let range = req.headers.get("range").cloned().unwrap_or_default();
        range
            .strip_prefix("bytes=")
            .and_then(|r| r.split_once('-'))
            .map(|(a, b)| (a.parse::<usize>().unwrap(), b.parse::<usize>().unwrap()))
            .unwrap()
    }

    #[test]
    fn content_range_total_parses_total_or_star() {
        assert_eq!(content_range_total(Some("bytes 0-0/12345")), Some(12345));
        assert_eq!(content_range_total(Some("bytes 0-0/*")), None);
        assert_eq!(content_range_total(Some("garbage")), None);
        assert_eq!(content_range_total(None), None);
    }

    #[test]
    fn container_hint_prefers_extension_then_mime() {
        assert_eq!(container_hint("https://x/a.mp3?t=1", None), Ok(Some("mp3")));
        assert_eq!(container_hint("https://x/a.M4A#x", None), Ok(Some("mp4")));
        assert_eq!(container_hint("https://x/a.opus", None), Ok(Some("ogg")));
        assert_eq!(container_hint("https://x/a.wav", None), Ok(Some("wav")));
        assert_eq!(container_hint("https://x/a.mkv", None), Ok(Some("mkv")));
        assert_eq!(container_hint("https://x/a.caf", None), Ok(Some("caf")));
        assert_eq!(container_hint("https://x/a.aiff", None), Ok(Some("aiff")));
        assert_eq!(container_hint("https://x/a.aac", None), Ok(Some("aac")));
        assert_eq!(container_hint("https://x/a.m4v", None), Ok(Some("mp4")));
        assert_eq!(container_hint("https://x/a.MOV#t", None), Ok(Some("mp4")));
        assert_eq!(container_hint("https://x/a.webm", None), Ok(Some("mkv")));
        assert_eq!(
            container_hint("https://x/stream", Some("audio/mpeg; charset=x")),
            Ok(Some("mp3"))
        );
        assert_eq!(
            container_hint("https://x/stream", Some("audio/ogg")),
            Ok(Some("ogg"))
        );
        assert_eq!(
            container_hint("https://x/stream", Some("video/x-m4v")),
            Ok(Some("mp4"))
        );
        assert_eq!(
            container_hint("https://x/stream", Some("video/quicktime")),
            Ok(Some("mp4"))
        );
        assert_eq!(
            container_hint("https://x/stream", Some("video/webm")),
            Ok(Some("mkv"))
        );
        assert_eq!(
            container_hint("https://x/stream", Some("video/unknown")),
            Ok(None)
        );
        assert_eq!(
            container_hint("https://x/stream", Some("application/octet-stream")),
            Ok(None)
        );
        assert_eq!(container_hint("https://x/stream", None), Ok(None));
    }

    #[test]
    fn known_unsupported_containers_are_rejected() {
        assert_eq!(
            container_hint("https://x/a.flac", None),
            Err("unsupported container: flac".to_string())
        );
        assert_eq!(
            container_hint("https://x/a.wma", Some("audio/mpeg")),
            Err("unsupported container: wma".to_string())
        );
        assert_eq!(
            container_hint("https://x/stream", Some("audio/flac")),
            Err("unsupported container: flac".to_string())
        );
        // Unknown extension + supported MIME still uses MIME.
        assert_eq!(
            container_hint("https://x/a.bin", Some("audio/mpeg")),
            Ok(Some("mp3"))
        );
    }

    #[test]
    fn video_extensions_and_types_map_to_supported_containers() {
        assert_eq!(container_hint("https://x/clip.m4v", None), Ok(Some("mp4")));
        assert_eq!(container_hint("https://x/clip.mov", None), Ok(Some("mp4")));
        assert_eq!(container_hint("https://x/clip.webm", None), Ok(Some("mkv")));
        assert_eq!(
            container_hint("https://x/noext", Some("video/mp4; codecs=avc1")),
            Ok(Some("mp4"))
        );
        assert_eq!(
            container_hint("https://x/noext", Some("video/quicktime")),
            Ok(Some("mp4"))
        );
        assert_eq!(
            container_hint("https://x/noext", Some("video/webm")),
            Ok(Some("mkv"))
        );
        // Unknown video types go to rox to detect.
        assert_eq!(
            container_hint("https://x/noext", Some("video/x-msvideo")),
            Ok(None)
        );
    }

    #[test]
    fn probe_detects_seekable_and_plain_servers() {
        let data = vec![0u8; 100];
        let payload = data.clone();
        let server = TestServer::start(move |req| {
            if req.target == "/seekable.mp3" {
                let (start, end) = range_of(req);
                let body = &payload[start..=end.min(payload.len() - 1)];
                let content_range = format!("bytes {start}-{end}/{}", payload.len());
                raw_response(
                    "206 Partial Content",
                    &[
                        ("Content-Range", content_range.as_str()),
                        ("Content-Type", "audio/mpeg"),
                    ],
                    body,
                )
            } else {
                raw_response("200 OK", &[("Content-Type", "audio/mpeg")], &payload)
            }
        });
        let http = client();

        let seekable = probe(&http, &server.url("/seekable.mp3")).unwrap();
        assert!(seekable.seekable);
        assert_eq!(seekable.length, Some(100));
        assert_eq!(seekable.content_type.as_deref(), Some("audio/mpeg"));

        let plain = probe(&http, &server.url("/plain.mp3")).unwrap();
        assert!(!plain.seekable);
        assert_eq!(plain.length, Some(100));
    }

    #[test]
    fn probe_reports_http_failures() {
        let server = TestServer::start(|req| match req.target.as_str() {
            "/gone" => raw_response("404 Not Found", &[], b""),
            "/range" => raw_response("416 Range Not Satisfiable", &[], b""),
            _ => raw_response("500 Internal Server Error", &[], b""),
        });
        let http = client();
        assert_eq!(
            probe(&http, &server.url("/gone")).unwrap_err().0,
            "Upstream HTTP error: 404"
        );
        assert_eq!(
            probe(&http, &server.url("/range")).unwrap_err().0,
            "Upstream HTTP error: 416"
        );
        assert_eq!(
            probe(&http, &server.url("/err")).unwrap_err().0,
            "Upstream HTTP error: 500"
        );
    }

    #[test]
    fn stream_read_serves_windows_from_a_range_server() {
        let data: Vec<u8> = (0..=255).collect();
        let payload = data.clone();
        let server = TestServer::start(move |req| {
            let (start, end) = range_of(req);
            let last = end.min(payload.len() - 1);
            let body = &payload[start..=last];
            let content_range = format!("bytes {start}-{last}/{}", payload.len());
            raw_response(
                "206 Partial Content",
                &[("Content-Range", content_range.as_str())],
                body,
            )
        });
        let http = client();
        let stream = StreamInstance::new(server.url("/a.mp3"), Some(50), true);
        assert_eq!(stream.read(&http, 10, 4).unwrap(), vec![10, 11, 12, 13]);
        assert_eq!(stream.read(&http, 48, 10).unwrap(), vec![48, 49]);
        assert!(stream.read(&http, 50, 10).unwrap().is_empty());
        assert!(stream.read(&http, 0, 0).unwrap().is_empty());
        // A request larger than the cap is capped; unknown length serves the
        // whole server slice up to the asked size.
        let unknown = StreamInstance::new(server.url("/a.mp3"), None, true);
        assert_eq!(
            unknown.read(&http, 250, 100).unwrap(),
            vec![250, 251, 252, 253, 254, 255]
        );
    }

    #[test]
    fn stream_read_handles_servers_without_ranges() {
        let data: Vec<u8> = (0..32).collect();
        let payload = data.clone();
        let server = TestServer::start(move |_| raw_response("200 OK", &[], &payload));
        let http = client();
        let stream = StreamInstance::new(server.url("/a.mp3"), Some(32), false);
        assert_eq!(stream.read(&http, 0, 4).unwrap(), vec![0, 1, 2, 3]);
        assert_eq!(stream.read(&http, 10, 4).unwrap(), vec![10, 11, 12, 13]);
        assert!(stream.read(&http, 32, 4).unwrap().is_empty());
    }

    #[test]
    fn stream_read_errors_and_empty_range() {
        let server = TestServer::start(|req| match req.target.as_str() {
            "/empty.mp3" => raw_response("416 Range Not Satisfiable", &[], b""),
            _ => raw_response("404 Not Found", &[], b""),
        });
        let http = client();
        let empty = StreamInstance::new(server.url("/empty.mp3"), None, false);
        assert!(empty.read(&http, 10, 4).unwrap().is_empty());
        let missing = StreamInstance::new(server.url("/missing.mp3"), None, false);
        assert_eq!(
            missing.read(&http, 0, 4).unwrap_err().0,
            "Upstream HTTP error: 404"
        );
    }

    #[test]
    fn stream_read_retries_a_transport_error_once() {
        let calls = Arc::new(AtomicUsize::new(0));
        let data: Vec<u8> = (0..16).collect();
        let payload = data.clone();
        let calls_for_server = Arc::clone(&calls);
        let server = TestServer::start(move |req| {
            let call = calls_for_server.fetch_add(1, Ordering::Relaxed);
            if call == 0 {
                // Close without a valid HTTP answer.
                return Vec::new();
            }
            let (start, end) = range_of(req);
            let last = end.min(payload.len() - 1);
            let body = &payload[start..=last];
            let content_range = format!("bytes {start}-{last}/{}", payload.len());
            raw_response(
                "206 Partial Content",
                &[("Content-Range", content_range.as_str())],
                body,
            )
        });
        let http = client();
        let stream = StreamInstance::new(server.url("/a.mp3"), Some(16), true);
        assert_eq!(stream.read(&http, 4, 4).unwrap(), vec![4, 5, 6, 7]);
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn registry_assigns_ids_and_removes() {
        let mut registry = StreamRegistry::default();
        assert!(registry.is_empty());
        let first = registry.insert(StreamInstance::new(
            "https://x/a.mp3".to_string(),
            Some(1),
            true,
        ));
        let second = registry.insert(StreamInstance::new(
            "https://x/b.mp3".to_string(),
            Some(1),
            true,
        ));
        assert_eq!(first, "s1");
        assert_eq!(second, "s2");
        assert_eq!(registry.len(), 2);
        assert!(registry.get("s1").is_some());
        assert!(registry.remove("s1").is_some());
        assert!(registry.get("s1").is_none());
        assert!(registry.remove("s1").is_none());
    }
}
