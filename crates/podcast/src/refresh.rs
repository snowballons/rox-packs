//! Feed refresh path: conditional GET, one fetch per feed URL, cache fallback.
//!
//! A cached feed is used without a network call while it is younger than
//! 15 minutes, unless the caller forces a refresh. On a network or HTTP
//! failure, the cached body is parsed when one exists.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use crate::feed::{self, ParseOptions, ParsedFeed};
use crate::http::{self, HttpClient, RequestOptions};
use crate::store::{Store, now_unix};

/// Refresh a cached feed when it is older than this.
pub const CACHE_TTL_SECS: i64 = 15 * 60;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefreshError(pub String);

impl fmt::Display for RefreshError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RefreshError {}

impl RefreshError {
    fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

pub type Result<T> = std::result::Result<T, RefreshError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefreshSource {
    /// New bytes came from the network.
    Fresh,
    /// The server answered 304 and the cached body was parsed.
    NotModified,
    /// The cache was young enough; no network call.
    Cached,
    /// The network failed and the cached body was parsed.
    CacheFallback,
}

#[derive(Debug, Clone)]
pub struct RefreshResult {
    pub feed: ParsedFeed,
    pub source: RefreshSource,
    pub fetched_at: i64,
}

struct InFlight {
    result: Mutex<Option<Result<RefreshResult>>>,
    ready: Condvar,
}

impl InFlight {
    fn new() -> Self {
        Self {
            result: Mutex::new(None),
            ready: Condvar::new(),
        }
    }
}

pub struct FeedRefresher {
    http: HttpClient,
    in_flight: Mutex<HashMap<String, Arc<InFlight>>>,
}

impl fmt::Debug for FeedRefresher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FeedRefresher")
    }
}

impl FeedRefresher {
    pub fn new() -> Self {
        Self {
            http: HttpClient::new(),
            in_flight: Mutex::new(HashMap::new()),
        }
    }

    pub fn with_client(http: HttpClient) -> Self {
        Self {
            http,
            in_flight: Mutex::new(HashMap::new()),
        }
    }

    /// Refresh one feed. Concurrent calls for the same URL share one fetch.
    pub fn refresh(
        &self,
        store: &Store,
        feed_url: &str,
        force: bool,
        timeout: Duration,
        options: &ParseOptions,
    ) -> Result<RefreshResult> {
        let url = feed_url.trim();
        if url.is_empty() {
            return Err(RefreshError::new("Feed URL is empty"));
        }

        // A young cache answers without the network.
        if !force {
            let cached = store
                .feed_cache(url)
                .map_err(|e| RefreshError::new(format!("Database error: {e}")))?;
            if let Some(cached) = cached {
                let young = cached
                    .fetched_at
                    .is_some_and(|at| now_unix().saturating_sub(at) < CACHE_TTL_SECS);
                if young
                    && let Some(body) = cached.body.as_deref()
                    && let Ok(feed) = feed::parse_feed_bytes(body, None, url, options)
                {
                    return Ok(RefreshResult {
                        feed,
                        source: RefreshSource::Cached,
                        fetched_at: cached.fetched_at.unwrap_or(0),
                    });
                }
            }
        }

        // One fetch per feed URL at a time.
        let entry = {
            let mut map = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = map.get(url) {
                Some(Arc::clone(existing))
            } else {
                map.insert(url.to_string(), Arc::new(InFlight::new()));
                None
            }
        };
        if let Some(entry) = entry {
            let mut guard = entry.result.lock().unwrap_or_else(|e| e.into_inner());
            while guard.is_none() {
                guard = entry.ready.wait(guard).unwrap_or_else(|e| e.into_inner());
            }
            return guard
                .clone()
                .unwrap_or_else(|| Err(RefreshError::new("fetch was cancelled")));
        }
        let leader = {
            let map = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
            map.get(url).map(Arc::clone)
        };
        let result = self.refresh_once(store, url, timeout, options);
        if let Some(leader) = leader {
            {
                let mut map = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
                map.remove(url);
            }
            let mut guard = leader.result.lock().unwrap_or_else(|e| e.into_inner());
            *guard = Some(result.clone());
            leader.ready.notify_all();
        }
        result
    }

    fn refresh_once(
        &self,
        store: &Store,
        url: &str,
        timeout: Duration,
        options: &ParseOptions,
    ) -> Result<RefreshResult> {
        let cached = store
            .feed_cache(url)
            .map_err(|e| RefreshError::new(format!("Database error: {e}")))?;

        // A moved feed keeps its original key but is fetched from current_url.
        let fetch_url = store
            .current_url_for_key(&crate::store::show_key(url))
            .map_err(|e| RefreshError::new(format!("Database error: {e}")))?
            .unwrap_or_else(|| url.to_string());

        let request = RequestOptions {
            timeout,
            max_body: feed::MAX_FEED_BODY,
            if_none_match: cached.as_ref().and_then(|c| c.etag.clone()),
            if_modified_since: cached.as_ref().and_then(|c| c.last_modified.clone()),
            range: None,
        };

        let response = match self.http.get(&fetch_url, &request) {
            Ok(response) => response,
            Err(error) => {
                return self.fallback(
                    cached.as_ref(),
                    url,
                    options,
                    format!("Failed to fetch RSS: {error}"),
                );
            }
        };

        match response.status {
            304 => {
                let Some(cached) = cached else {
                    return Err(RefreshError::new(
                        "Feed answered 304 but no cached feed exists",
                    ));
                };
                let Some(body) = cached.body.as_deref() else {
                    return Err(RefreshError::new(
                        "Feed answered 304 but no cached feed exists",
                    ));
                };
                let feed = feed::parse_feed_bytes(body, None, url, options)
                    .map_err(|e| RefreshError::new(format!("Malformed XML feed: {e}")))?;
                let now = now_unix();
                let etag = response.etag.as_deref().or(cached.etag.as_deref());
                let last_modified = response
                    .last_modified
                    .as_deref()
                    .or(cached.last_modified.as_deref());
                store
                    .put_feed_cache(url, etag, last_modified, body, now)
                    .map_err(|e| RefreshError::new(format!("Database error: {e}")))?;
                store
                    .save_feed(url, &feed, None)
                    .map_err(|e| RefreshError::new(format!("Database error: {e}")))?;
                Ok(RefreshResult {
                    feed,
                    source: RefreshSource::NotModified,
                    fetched_at: now,
                })
            }
            200..=299 => {
                let charset = response.charset();
                match feed::parse_feed_bytes(&response.body, charset.as_deref(), url, options) {
                    Ok(feed) => {
                        let now = now_unix();
                        let current_url = feed
                            .new_feed_url
                            .as_deref()
                            .filter(|candidate| http::check_http_url(candidate).is_ok())
                            .map(str::to_string)
                            .or_else(|| {
                                (response.final_url != url
                                    && http::check_http_url(&response.final_url).is_ok())
                                .then(|| response.final_url.clone())
                            });
                        store
                            .put_feed_cache(
                                url,
                                response.etag.as_deref(),
                                response.last_modified.as_deref(),
                                &response.body,
                                now,
                            )
                            .map_err(|e| RefreshError::new(format!("Database error: {e}")))?;
                        store
                            .save_feed(url, &feed, current_url.as_deref())
                            .map_err(|e| RefreshError::new(format!("Database error: {e}")))?;
                        Ok(RefreshResult {
                            feed,
                            source: RefreshSource::Fresh,
                            fetched_at: now,
                        })
                    }
                    Err(parse_error) => self.fallback(
                        cached.as_ref(),
                        url,
                        options,
                        format!("Malformed XML feed: {parse_error}"),
                    ),
                }
            }
            status => self.fallback(
                cached.as_ref(),
                url,
                options,
                format!("Failed to fetch RSS: HTTP {status}"),
            ),
        }
    }

    /// Parse the cached body if one exists; otherwise return `error`.
    fn fallback(
        &self,
        cached: Option<&crate::store::FeedCache>,
        url: &str,
        options: &ParseOptions,
        error: String,
    ) -> Result<RefreshResult> {
        let Some(cached) = cached else {
            return Err(RefreshError::new(error));
        };
        let Some(body) = cached.body.as_deref() else {
            return Err(RefreshError::new(error));
        };
        match feed::parse_feed_bytes(body, None, url, options) {
            Ok(feed) => {
                eprintln!(
                    "podcast: {}; using cached feed for {}",
                    error,
                    http::redact_url(url)
                );
                Ok(RefreshResult {
                    feed,
                    source: RefreshSource::CacheFallback,
                    fetched_at: cached.fetched_at.unwrap_or(0),
                })
            }
            Err(parse_error) => Err(RefreshError::new(format!(
                "{error}; cached feed is unreadable: {parse_error}"
            ))),
        }
    }
}

impl Default for FeedRefresher {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::test_server::{TestServer, response};
    use crate::store::{self, Store};
    use std::sync::atomic::{AtomicU64, Ordering};

    const FEED_URL_PATH: &str = "/feed.xml";

    const FEED_XML: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd">
  <channel>
    <title>Refresh Show</title>
    <itunes:author>Ann</itunes:author>
    <item>
      <title>Ep 2</title><guid>ep-2</guid>
      <pubDate>2026-02-02T00:00:00Z</pubDate>
      <enclosure url="https://cdn.example/2.mp3" type="audio/mpeg" length="1000"/>
    </item>
    <item>
      <title>Ep 1</title><guid>ep-1</guid>
      <pubDate>2026-02-01T00:00:00Z</pubDate>
      <enclosure url="https://cdn.example/1.mp3" type="audio/mpeg" length="1000"/>
    </item>
  </channel>
</rss>"#;

    const BAD_XML: &str = "<rss><channel><title>Broken";

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

    struct TempDir(std::path::PathBuf);

    impl TempDir {
        fn new() -> Self {
            let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "rox-podcast-refresh-test-{}-{}",
                std::process::id(),
                id
            ));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn fetch(
        refresher: &FeedRefresher,
        store: &Store,
        url: &str,
        force: bool,
    ) -> Result<RefreshResult> {
        refresher.refresh(
            store,
            url,
            force,
            Duration::from_secs(2),
            &ParseOptions::default(),
        )
    }

    #[test]
    fn fresh_fetch_writes_cache_and_episode_rows() {
        let dir = TempDir::new();
        let store = Store::open(&dir.0).unwrap();
        let server = TestServer::start(|_| {
            response(
                "200 OK",
                &[("Content-Type", "application/rss+xml"), ("ETag", "\"v1\"")],
                FEED_XML,
            )
        });
        let url = server.url(FEED_URL_PATH);
        let refresher = FeedRefresher::new();
        let result = fetch(&refresher, &store, &url, false).unwrap();

        assert_eq!(result.source, RefreshSource::Fresh);
        assert_eq!(result.feed.title, "Refresh Show");
        assert_eq!(result.feed.episodes.len(), 2);
        assert_eq!(server.requests(), 1);

        let cache = store.feed_cache(&url).unwrap().unwrap();
        assert_eq!(cache.etag.as_deref(), Some("\"v1\""));
        assert_eq!(cache.body.as_deref(), Some(FEED_XML.as_bytes()));
        assert!(cache.fetched_at.unwrap() > 0);

        let keys = store.episode_keys(&store::show_key(&url)).unwrap();
        assert_eq!(
            keys,
            vec![
                crate::keys::episode_key(&url, "ep-2"),
                crate::keys::episode_key(&url, "ep-1"),
            ]
        );
        assert_eq!(
            store
                .feed_url_for_key(&store::show_key(&url))
                .unwrap()
                .as_deref(),
            Some(url.as_str())
        );
    }

    #[test]
    fn young_cache_answers_without_network() {
        let dir = TempDir::new();
        let store = Store::open(&dir.0).unwrap();
        let server = TestServer::start(|_| response("200 OK", &[], FEED_XML));
        let url = server.url(FEED_URL_PATH);
        let refresher = FeedRefresher::new();

        assert_eq!(
            fetch(&refresher, &store, &url, false).unwrap().source,
            RefreshSource::Fresh
        );
        let again = fetch(&refresher, &store, &url, false).unwrap();
        assert_eq!(again.source, RefreshSource::Cached);
        assert_eq!(again.feed.title, "Refresh Show");
        assert_eq!(server.requests(), 1);

        // Forced refresh asks the server again.
        assert_eq!(
            fetch(&refresher, &store, &url, true).unwrap().source,
            RefreshSource::Fresh
        );
        assert_eq!(server.requests(), 2);
    }

    #[test]
    fn not_modified_reuses_cached_body_and_sends_validators() {
        let dir = TempDir::new();
        let store = Store::open(&dir.0).unwrap();
        let server = TestServer::start(|req| {
            if req.headers.get("if-none-match").map(String::as_str) == Some("\"v1\"") {
                response("304 Not Modified", &[("ETag", "\"v1\"")], "")
            } else {
                response("200 OK", &[], FEED_XML)
            }
        });
        let url = server.url(FEED_URL_PATH);
        let old = now_unix() - CACHE_TTL_SECS - 60;
        store
            .put_feed_cache(&url, Some("\"v1\""), Some("Mon"), FEED_XML.as_bytes(), old)
            .unwrap();

        let refresher = FeedRefresher::new();
        let result = fetch(&refresher, &store, &url, false).unwrap();
        assert_eq!(result.source, RefreshSource::NotModified);
        assert_eq!(result.feed.episodes.len(), 2);
        assert_eq!(server.requests(), 1);
        assert!(store.feed_cache(&url).unwrap().unwrap().fetched_at.unwrap() > old);
    }

    #[test]
    fn server_failure_falls_back_to_cached_body() {
        let dir = TempDir::new();
        let store = Store::open(&dir.0).unwrap();
        let server = TestServer::start(|_| response("503 Service Unavailable", &[], "down"));
        let url = server.url(FEED_URL_PATH);
        let old = now_unix() - CACHE_TTL_SECS - 60;
        store
            .put_feed_cache(&url, None, None, FEED_XML.as_bytes(), old)
            .unwrap();

        let refresher = FeedRefresher::new();
        let result = fetch(&refresher, &store, &url, false).unwrap();
        assert_eq!(result.source, RefreshSource::CacheFallback);
        assert_eq!(result.feed.title, "Refresh Show");
        assert_eq!(server.requests(), 1);
    }

    #[test]
    fn malformed_fresh_body_falls_back_to_cache() {
        let dir = TempDir::new();
        let store = Store::open(&dir.0).unwrap();
        let server = TestServer::start(|_| response("200 OK", &[], BAD_XML));
        let url = server.url(FEED_URL_PATH);
        let old = now_unix() - CACHE_TTL_SECS - 60;
        store
            .put_feed_cache(&url, None, None, FEED_XML.as_bytes(), old)
            .unwrap();

        let refresher = FeedRefresher::new();
        let result = fetch(&refresher, &store, &url, false).unwrap();
        assert_eq!(result.source, RefreshSource::CacheFallback);
        // The broken body must not replace the good cache.
        assert_eq!(
            store.feed_cache(&url).unwrap().unwrap().body.as_deref(),
            Some(FEED_XML.as_bytes())
        );
    }

    #[test]
    fn failure_without_cache_is_an_error() {
        let dir = TempDir::new();
        let store = Store::open(&dir.0).unwrap();
        let server = TestServer::start(|_| response("500 Internal Server Error", &[], "down"));
        let url = server.url(FEED_URL_PATH);
        let refresher = FeedRefresher::new();
        let err = fetch(&refresher, &store, &url, false).unwrap_err();
        assert!(err.0.contains("HTTP 500"), "{}", err.0);
    }

    #[test]
    fn invalid_url_is_an_error() {
        let dir = TempDir::new();
        let store = Store::open(&dir.0).unwrap();
        let refresher = FeedRefresher::new();
        let err = fetch(&refresher, &store, "file:///etc/passwd", false).unwrap_err();
        assert!(err.0.contains("only http and https"));
    }

    #[test]
    fn concurrent_calls_share_one_fetch() {
        let dir = TempDir::new();
        let store = Arc::new(Store::open(&dir.0).unwrap());
        let server = TestServer::start(|_| {
            std::thread::sleep(Duration::from_millis(150));
            response("200 OK", &[], FEED_XML)
        });
        let url = server.url(FEED_URL_PATH);
        let refresher = Arc::new(FeedRefresher::new());

        let mut handles = Vec::new();
        for _ in 0..4 {
            let refresher = Arc::clone(&refresher);
            let store = Arc::clone(&store);
            let url = url.clone();
            handles.push(std::thread::spawn(move || {
                fetch(&refresher, &store, &url, true).unwrap().feed.title
            }));
        }
        for handle in handles {
            assert_eq!(handle.join().unwrap(), "Refresh Show");
        }
        assert_eq!(server.requests(), 1);
    }

    #[test]
    fn moved_feed_is_fetched_from_current_url_with_the_original_key() {
        let dir = TempDir::new();
        let store = Store::open(&dir.0).unwrap();
        let server = TestServer::start(|_| response("200 OK", &[], FEED_XML));
        let old_url = "http://127.0.0.1:9/old.xml";
        let new_url = server.url(FEED_URL_PATH);
        store
            .cache_show(old_url, "Refresh Show", "Ann", "", "", None, None)
            .unwrap();
        {
            let conn = rusqlite::Connection::open(dir.0.join(store::DB_FILE)).unwrap();
            conn.execute(
                "UPDATE shows SET current_url = ?1 WHERE show_key = ?2",
                rusqlite::params![new_url, store::show_key(old_url)],
            )
            .unwrap();
        }

        let refresher = FeedRefresher::new();
        let result = fetch(&refresher, &store, old_url, false).unwrap();
        assert_eq!(result.source, RefreshSource::Fresh);
        assert_eq!(result.feed.title, "Refresh Show");
        assert_eq!(server.requests(), 1);
        // Rows stay under the original feed URL key.
        let keys = store.episode_keys(&store::show_key(old_url)).unwrap();
        assert_eq!(
            keys,
            vec![
                crate::keys::episode_key(old_url, "ep-2"),
                crate::keys::episode_key(old_url, "ep-1"),
            ]
        );
    }
}
