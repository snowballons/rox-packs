//! Audio stream state: open-time probe, bounded range reads, close.
//!
//! One `StreamInstance` per `source.open`. Reads on one stream are
//! serialized; reads on different streams run together. Network errors get
//! one retry inside the call; HTTP answers that cannot continue return an
//! error so the host can close and reopen.

use std::collections::HashMap;
use std::fmt;
use std::fs::File;
use std::io::{Read as _, Seek as _, SeekFrom};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::feed::Chapter;
use crate::http::{HttpClient, RangeResponse};

/// Most bytes one `source.read` answers; the host may ask for 512 KiB.
pub const CHUNK_CAP: usize = 256 * 1024;
/// Probe and read timeouts stay under the host's 10 s read / cover cap.
pub const PROBE_TIMEOUT: Duration = Duration::from_secs(8);
pub const READ_TIMEOUT: Duration = Duration::from_secs(8);
pub const MAX_CHAPTERS: usize = 500;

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
}

/// Why the probe failed. `Retry` means a dead URL or 401/403/404, where a
/// feed refresh may give a new enclosure URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProbeOutcome {
    Ready(Probe),
    Retry(String),
    Fatal(String),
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
pub fn probe(http: &HttpClient, url: &str) -> ProbeOutcome {
    match http.get_range(url, 0, 0, 0, PROBE_TIMEOUT) {
        Err(error) => ProbeOutcome::Retry(error.0),
        Ok(response) => match response.status {
            206 => ProbeOutcome::Ready(Probe {
                seekable: true,
                length: content_range_total(response.content_range.as_deref()),
            }),
            200 => ProbeOutcome::Ready(Probe {
                seekable: false,
                length: response.content_length,
            }),
            401 | 403 | 404 => {
                ProbeOutcome::Retry(format!("Upstream HTTP error: {}", response.status))
            }
            416 => ProbeOutcome::Fatal("Upstream HTTP error: 416".to_string()),
            status => ProbeOutcome::Fatal(format!("Upstream HTTP error: {status}")),
        },
    }
}

/// File extension hint from the URL path, ignoring query and fragment.
pub fn hint_for_url(url: &str) -> &'static str {
    let without_query = url.split('?').next().unwrap_or(url);
    let path = without_query
        .split('#')
        .next()
        .unwrap_or(without_query)
        .to_ascii_lowercase();
    if path.ends_with(".mp3") {
        "mp3"
    } else if path.ends_with(".m4a")
        || path.ends_with(".mp4")
        || path.ends_with(".m4b")
        || path.ends_with(".aac")
    {
        "m4a"
    } else if path.ends_with(".ogg") || path.ends_with(".oga") || path.ends_with(".opus") {
        "ogg"
    } else if path.ends_with(".wav") {
        "wav"
    } else {
        ""
    }
}

/// Chapters stored as JSON in the episode row. Empty titles are dropped,
/// entries are sorted by start time, and the list is capped.
pub fn chapters_from_json(raw: Option<&str>) -> Vec<Chapter> {
    let Some(raw) = raw else {
        return Vec::new();
    };
    let items: Vec<serde_json::Value> = serde_json::from_str(raw).unwrap_or_default();
    let mut chapters = Vec::new();
    for item in items {
        let title = item
            .get("title")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .unwrap_or("");
        if title.is_empty() {
            continue;
        }
        let start_ms = item
            .get("start_ms")
            .and_then(|v| v.as_i64())
            .unwrap_or(0)
            .max(0);
        chapters.push(Chapter {
            start_ms,
            title: title.to_string(),
        });
    }
    chapters.sort_by_key(|chapter| chapter.start_ms);
    chapters.truncate(MAX_CHAPTERS);
    chapters
}

/// Parse a Podcasting 2.0 chapter JSON document: `{"chapters": [{"startTime":
/// seconds, "title": "..."}]}`. Empty titles are dropped, entries are sorted
/// by start time, and the list is capped.
pub fn chapters_from_podcast_json(body: &str) -> Vec<Chapter> {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(body) else {
        return Vec::new();
    };
    let Some(items) = value
        .get("chapters")
        .and_then(|chapters| chapters.as_array())
    else {
        return Vec::new();
    };
    let mut chapters = Vec::new();
    for item in items {
        let title = item
            .get("title")
            .and_then(|value| value.as_str())
            .map(str::trim)
            .unwrap_or("");
        if title.is_empty() {
            continue;
        }
        let seconds = match item.get("startTime") {
            Some(value) if value.is_number() => value.as_f64().unwrap_or(0.0),
            Some(value) => value
                .as_str()
                .and_then(|text| text.trim().parse::<f64>().ok())
                .unwrap_or(0.0),
            None => 0.0,
        };
        let start_ms = if seconds.is_finite() {
            (seconds * 1000.0).round().max(0.0) as i64
        } else {
            0
        };
        chapters.push(Chapter {
            start_ms,
            title: title.to_string(),
        });
    }
    chapters.sort_by_key(|chapter| chapter.start_ms);
    chapters.truncate(MAX_CHAPTERS);
    chapters
}

/// Chapter list as the JSON stored in the episode row.
pub fn chapters_to_json(chapters: &[Chapter]) -> String {
    let items: Vec<serde_json::Value> = chapters
        .iter()
        .map(|chapter| serde_json::json!({"start_ms": chapter.start_ms, "title": chapter.title}))
        .collect();
    serde_json::to_string(&items).unwrap_or_else(|_| "[]".to_string())
}

/// Where a stream's bytes come from: an enclosure URL or a downloaded file.
enum StreamSource {
    Http(String),
    File(PathBuf),
}

/// One open audio stream.
pub struct StreamInstance {
    source: StreamSource,
    length: Option<u64>,
    seekable: bool,
    chapters: Vec<Chapter>,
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
    pub fn new(url: String, length: Option<u64>, seekable: bool, chapters: Vec<Chapter>) -> Self {
        Self {
            source: StreamSource::Http(url),
            length,
            seekable,
            chapters,
            read_lock: Mutex::new(()),
        }
    }

    /// A downloaded local file, always seekable.
    pub fn file(path: PathBuf, length: Option<u64>, chapters: Vec<Chapter>) -> Self {
        Self {
            source: StreamSource::File(path),
            length,
            seekable: true,
            chapters,
            read_lock: Mutex::new(()),
        }
    }

    pub fn url(&self) -> &str {
        match &self.source {
            StreamSource::Http(url) => url,
            StreamSource::File(_) => "",
        }
    }

    pub fn length(&self) -> Option<u64> {
        self.length
    }

    pub fn seekable(&self) -> bool {
        self.seekable
    }

    pub fn chapters(&self) -> &[Chapter] {
        &self.chapters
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

        if let StreamSource::File(path) = &self.source {
            let mut file = File::open(path)
                .map_err(|error| StreamError::new(format!("File read error: {error}")))?;
            file.seek(SeekFrom::Start(offset))
                .map_err(|error| StreamError::new(format!("File read error: {error}")))?;
            let mut body = vec![0u8; want];
            let mut filled = 0usize;
            while filled < want {
                match file.read(&mut body[filled..]) {
                    Ok(0) => break,
                    Ok(n) => filled += n,
                    Err(error) => {
                        return Err(StreamError::new(format!("File read error: {error}")));
                    }
                }
            }
            body.truncate(filled);
            return Ok(body);
        }
        let StreamSource::Http(url) = &self.source else {
            return Ok(Vec::new());
        };
        let end = offset.saturating_add(want as u64 - 1);

        // One retry on a network error; an HTTP answer that cannot continue
        // returns an error at once so the host can reopen.
        let mut last_error = String::new();
        for _ in 0..2 {
            match http.get_range(url, offset, end, want, READ_TIMEOUT) {
                Ok(response) => return interpret(response, offset, want).map_err(StreamError::new),
                Err(error) => last_error = error.0,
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
                // A server that ignored Range: keep only the asked window.
                let mut body = response.body;
                body.truncate(want);
                Ok(body)
            } else {
                Err("Upstream ignored the byte range".to_string())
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
    use crate::http::test_server::{TestServer, response};

    #[test]
    fn content_range_total_parses_total_or_star() {
        assert_eq!(content_range_total(Some("bytes 0-0/12345")), Some(12345));
        assert_eq!(content_range_total(Some("bytes 0-0/*")), None);
        assert_eq!(content_range_total(Some("garbage")), None);
        assert_eq!(content_range_total(None), None);
    }

    #[test]
    fn hint_ignores_query_and_fragment() {
        assert_eq!(hint_for_url("https://cdn.example/a.mp3?t=1"), "mp3");
        assert_eq!(hint_for_url("https://cdn.example/a.M4A#x"), "m4a");
        assert_eq!(hint_for_url("https://cdn.example/a.opus"), "ogg");
        assert_eq!(hint_for_url("https://cdn.example/a.wav"), "wav");
        assert_eq!(hint_for_url("https://cdn.example/stream"), "");
        assert_eq!(hint_for_url("https://cdn.example/a.mp3x"), "");
    }

    #[test]
    fn podcast_json_chapters_parse_sort_and_drop_blanks() {
        let body = r#"{"version":"1.2.0","chapters":[
            {"startTime":30.5,"title":" Body "},
            {"startTime":"0.25","title":"Intro"},
            {"startTime":5,"title":""},
            {"startTime":10,"title":"   "}
        ]}"#;
        assert_eq!(
            chapters_from_podcast_json(body),
            vec![
                Chapter {
                    start_ms: 250,
                    title: "Intro".into()
                },
                Chapter {
                    start_ms: 30_500,
                    title: "Body".into()
                }
            ]
        );
        assert!(chapters_from_podcast_json("not json").is_empty());
        assert!(chapters_from_podcast_json("{\"chapters\": 4}").is_empty());
    }

    #[test]
    fn chapters_drop_blanks_sort_and_cap() {
        let raw = r#"[{"start_ms":2000,"title":"Two"},{"start_ms":0,"title":"  "},{"start_ms":1000,"title":"One"}]"#;
        assert_eq!(
            chapters_from_json(Some(raw)),
            vec![
                Chapter {
                    start_ms: 1000,
                    title: "One".into()
                },
                Chapter {
                    start_ms: 2000,
                    title: "Two".into()
                },
            ]
        );
        assert!(chapters_from_json(None).is_empty());
        assert!(chapters_from_json(Some("garbage")).is_empty());
    }

    #[test]
    fn probe_reads_206_as_seekable_with_total_length() {
        let server = TestServer::start(|_| {
            let mut out = b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-0/99\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx".to_vec();
            out.truncate(out.len());
            out
        });
        let http = HttpClient::new();
        let outcome = probe(&http, &server.url("/a.mp3"));
        assert_eq!(
            outcome,
            ProbeOutcome::Ready(Probe {
                seekable: true,
                length: Some(99)
            })
        );
    }

    #[test]
    fn probe_reads_200_as_not_seekable() {
        let server = TestServer::start(|_| response("200 OK", &[], "audio"));
        let http = HttpClient::new();
        let outcome = probe(&http, &server.url("/a.mp3"));
        assert_eq!(
            outcome,
            ProbeOutcome::Ready(Probe {
                seekable: false,
                length: Some(5)
            })
        );
    }

    #[test]
    fn probe_retries_on_404_and_stops_on_500() {
        let server = TestServer::start(|req| match req.target.as_str() {
            "/gone" => response("404 Not Found", &[], ""),
            _ => response("500 Internal Server Error", &[], ""),
        });
        let http = HttpClient::new();
        assert!(matches!(
            probe(&http, &server.url("/gone")),
            ProbeOutcome::Retry(_)
        ));
        assert!(matches!(
            probe(&http, &server.url("/boom")),
            ProbeOutcome::Fatal(_)
        ));
    }

    #[test]
    fn registry_hands_out_unique_ids_and_removes() {
        let mut registry = StreamRegistry::default();
        let a = registry.insert(StreamInstance::new(
            "https://x/a.mp3".into(),
            Some(10),
            true,
            vec![],
        ));
        let b = registry.insert(StreamInstance::new(
            "https://x/b.mp3".into(),
            None,
            false,
            vec![],
        ));
        assert_eq!(a, "s1");
        assert_eq!(b, "s2");
        assert_eq!(registry.len(), 2);
        assert!(registry.get("s1").is_some());
        assert!(registry.remove("s1").is_some());
        assert!(registry.get("s1").is_none());
        assert!(registry.remove("s1").is_none());
        assert_eq!(registry.len(), 1);
    }

    #[test]
    fn stream_read_serves_ranges_and_stops_at_end() {
        let data: Vec<u8> = (0..32).collect();
        let body = data.clone();
        let server = TestServer::start(move |req| {
            let range = req.headers.get("range").cloned().unwrap_or_default();
            let (start, end) = range
                .strip_prefix("bytes=")
                .and_then(|r| r.split_once('-'))
                .map(|(a, b)| (a.parse::<usize>().unwrap(), b.parse::<usize>().unwrap()))
                .unwrap();
            if start >= body.len() {
                return response("416 Range Not Satisfiable", &[], "");
            }
            let end = end.min(body.len() - 1);
            let slice = &body[start..=end];
            let mut out = format!(
                "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len(),
                slice.len()
            )
            .into_bytes();
            out.extend_from_slice(slice);
            out
        });
        let http = HttpClient::new();
        let instance = StreamInstance::new(server.url("/a.mp3"), Some(32), true, vec![]);
        assert_eq!(instance.read(&http, 0, 4).unwrap(), vec![0, 1, 2, 3]);
        assert_eq!(instance.read(&http, 10, 4).unwrap(), vec![10, 11, 12, 13]);
        assert_eq!(instance.read(&http, 30, 10).unwrap(), vec![30, 31]);
        assert!(instance.read(&http, 32, 4).unwrap().is_empty());
        assert!(instance.read(&http, 0, 0).unwrap().is_empty());
    }

    #[test]
    fn stream_read_handles_200_at_zero_and_errors_at_later_offset() {
        let server = TestServer::start(|_| response("200 OK", &[], "0123456789"));
        let http = HttpClient::new();
        let instance = StreamInstance::new(server.url("/a.mp3"), None, false, vec![]);
        assert_eq!(instance.read(&http, 0, 4).unwrap(), b"0123");

        let err = instance.read(&http, 4, 4).unwrap_err();
        assert!(err.0.contains("ignored the byte range"), "{}", err.0);
    }

    #[test]
    fn stream_read_retries_once_after_a_dropped_connection() {
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let server = TestServer::start(move |req| {
            let n = calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if n == 0 {
                return Vec::new();
            }
            let _ = req;
            b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-3/4\r\nContent-Length: 4\r\nConnection: close\r\n\r\nabcd".to_vec()
        });
        let http = HttpClient::new();
        let instance = StreamInstance::new(server.url("/a.mp3"), Some(4), true, vec![]);
        assert_eq!(instance.read(&http, 0, 4).unwrap(), b"abcd");
        assert_eq!(server.requests(), 2);
    }
}
