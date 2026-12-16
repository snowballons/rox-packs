//! Method handlers and process state.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};

use crate::feed::ParseOptions;
use crate::http::HttpClient;
use crate::keys;
use crate::refresh::{FeedRefresher, RefreshSource};
use crate::store::{EpisodeRow, ShowSummary, Store, StoreError};
use crate::stream::{self, StreamRegistry};
use crate::wire::{self, Features, RpcFailure, TrackInput};

pub const DEFAULT_COUNTRY: &str = "us";
pub const DEFAULT_MAX_EPISODES: u32 = 300;
pub const MIN_MAX_EPISODES: u32 = 20;
pub const MAX_MAX_EPISODES: u32 = 500;

/// Browse may fetch one feed; stay under the 15 s listing timeout.
pub const BROWSE_FEED_TIMEOUT: Duration = Duration::from_secs(10);
/// The first sync page has 60 s; the feed fetch keeps its own bound.
pub const SYNC_FEED_TIMEOUT: Duration = Duration::from_secs(15);
/// A dead enclosure URL may refresh its feed inside open; probe + refresh
/// stays under the host's 20 s open timeout.
pub const OPEN_REFRESH_TIMEOUT: Duration = Duration::from_secs(10);

const SHOW_PAGE_SIZE: usize = wire::PAGE_SIZE;
const HOME_SHELF: usize = 12;

const EMPTY_SUBSCRIPTIONS_NOTICE: &str = "No subscriptions yet. Subscribe from a show, or use Add Podcast by RSS URL. Turn on Keep in the Library to copy episodes into the library.";
const CACHED_EPISODES_NOTICE: &str = "Could not refresh this feed. Showing cached episodes.";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub country: String,
    pub max_episodes: u32,
    pub include_trailers: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            country: DEFAULT_COUNTRY.to_string(),
            max_episodes: DEFAULT_MAX_EPISODES,
            include_trailers: false,
        }
    }
}

impl Config {
    pub fn parse_options(&self) -> ParseOptions {
        ParseOptions {
            max_episodes: self.max_episodes as usize,
            include_trailers: self.include_trailers,
        }
    }
}

/// Process state set up by `hello`.
pub struct Runtime {
    pub features: Features,
    pub config: Config,
    pub locale: String,
    pub platform: String,
    pub data_dir: Option<PathBuf>,
    pub store: Option<Arc<Store>>,
    pub refresher: Arc<FeedRefresher>,
    pub http: HttpClient,
    pub streams: Arc<Mutex<StreamRegistry>>,
    pub ready: bool,
}

impl Default for Runtime {
    fn default() -> Self {
        Self {
            features: Features::default(),
            config: Config::default(),
            locale: String::new(),
            platform: String::new(),
            data_dir: None,
            store: None,
            refresher: Arc::new(FeedRefresher::new()),
            http: HttpClient::new(),
            streams: Arc::new(Mutex::new(StreamRegistry::default())),
            ready: false,
        }
    }
}

impl std::fmt::Debug for Runtime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Runtime")
            .field("features", &self.features)
            .field("config", &self.config)
            .field("locale", &self.locale)
            .field("platform", &self.platform)
            .field("data_dir", &self.data_dir)
            .field("ready", &self.ready)
            .finish()
    }
}

/// Cloned state for one call, taken under the runtime lock and released
/// before any network or database work.
#[derive(Clone)]
struct State {
    features: Features,
    config: Config,
    store: Arc<Store>,
    refresher: Arc<FeedRefresher>,
    http: HttpClient,
    streams: Arc<Mutex<StreamRegistry>>,
}

fn snapshot(runtime: &Mutex<Runtime>) -> Result<State, RpcFailure> {
    let guard = runtime.lock().unwrap_or_else(|e| e.into_inner());
    if !guard.ready {
        return Err(RpcFailure::failure("Plugin is not ready; hello was not called"));
    }
    let store = guard
        .store
        .clone()
        .ok_or_else(|| RpcFailure::failure("Plugin store is not open"))?;
    Ok(State {
        features: guard.features.clone(),
        config: guard.config.clone(),
        store,
        refresher: Arc::clone(&guard.refresher),
        http: guard.http.clone(),
        streams: Arc::clone(&guard.streams),
    })
}

/// A two-letter region from a BCP 47 tag, lowercased.
fn locale_region(locale: &str) -> Option<String> {
    let mut parts = locale.split('-');
    parts.next()?;
    parts.find_map(|part| {
        let region = part.split('.').next().unwrap_or(part);
        (region.len() == 2 && region.bytes().all(|b| b.is_ascii_alphabetic()))
            .then(|| region.to_ascii_lowercase())
    })
}

/// Lowercase ISO alpha-2, or `us` for anything else.
pub fn normalize_country(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.len() == 2 && trimmed.bytes().all(|b| b.is_ascii_alphabetic()) {
        trimmed.to_ascii_lowercase()
    } else {
        DEFAULT_COUNTRY.to_string()
    }
}

fn resolve_country(config: &Value, locale: &str) -> String {
    match config.get("country").and_then(Value::as_str).map(str::trim) {
        Some(raw) if !raw.is_empty() => normalize_country(raw),
        _ => locale_region(locale).unwrap_or_else(|| DEFAULT_COUNTRY.to_string()),
    }
}

fn resolve_max_episodes(config: &Value) -> u32 {
    let Some(value) = config.get("max_episodes").and_then(Value::as_i64) else {
        return DEFAULT_MAX_EPISODES;
    };
    value.clamp(MIN_MAX_EPISODES as i64, MAX_MAX_EPISODES as i64) as u32
}

fn resolve_include_trailers(config: &Value) -> bool {
    config
        .get("include_trailers")
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

pub fn parse_config(config: &Value, locale: &str) -> Config {
    Config {
        country: resolve_country(config, locale),
        max_episodes: resolve_max_episodes(config),
        include_trailers: resolve_include_trailers(config),
    }
}

fn storage(error: StoreError) -> RpcFailure {
    RpcFailure::failure(format!("Database error: {error}"))
}

fn hello(runtime: &mut Runtime, params: &Value) -> Result<Value, RpcFailure> {
    let object = params
        .as_object()
        .ok_or_else(|| RpcFailure::invalid_params("hello params must be an object"))?;

    let data_dir = object
        .get("data_dir")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| RpcFailure::invalid_params("hello needs a data_dir"))?;

    let config = object.get("config").cloned().unwrap_or(Value::Null);
    let locale = object
        .get("locale")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let platform = object
        .get("platform")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();

    let data_dir = PathBuf::from(data_dir);
    let store = Store::open(&data_dir)
        .map_err(|e| RpcFailure::failure(format!("Cannot open database: {e}")))?;

    runtime.features = Features::from_value(object.get("features"));
    runtime.config = parse_config(&config, &locale);
    runtime.locale = locale;
    runtime.platform = platform;
    runtime.data_dir = Some(data_dir);
    runtime.store = Some(Arc::new(store));
    runtime.refresher = Arc::new(FeedRefresher::new());
    runtime.http = HttpClient::new();
    runtime.streams = Arc::new(Mutex::new(StreamRegistry::default()));
    runtime.ready = true;

    Ok(json!({
        "name": wire::NAME,
        "version": wire::VERSION,
        "api": wire::API,
    }))
}

// ---------------------------------------------------------------------------
// Browse

fn display_title(show: &ShowSummary) -> &str {
    if show.title.is_empty() {
        &show.feed_url
    } else {
        &show.title
    }
}

fn show_node(state: &State, show: &ShowSummary, subscribed: bool) -> Value {
    let id = keys::show_id(&show.feed_url);
    let flags: Vec<&str> = if subscribed {
        vec!["subscribed"]
    } else {
        Vec::new()
    };
    wire::node_entry(
        &state.features,
        &id,
        display_title(show),
        &show.author,
        true,
        Some("album"),
        Some(&id),
        Some(&flags),
        false,
    )
}

fn show_album_body(state: &State, show: &ShowSummary) -> Value {
    let id = keys::show_id(&show.feed_url);
    wire::node_body(
        &state.features,
        &id,
        display_title(show),
        &show.author,
        true,
        Some("album"),
        Some(&id),
        None,
        false,
    )
}

fn track_value(
    state: &State,
    row: &EpisodeRow,
    show: &ShowSummary,
    include_flags: bool,
    include_published: bool,
) -> Value {
    let show_title = display_title(show);
    let author = if show.author.is_empty() {
        show_title
    } else {
        show.author.as_str()
    };
    let artist = if row.artist.is_empty() {
        author
    } else {
        row.artist.as_str()
    };
    let album = if row.album.is_empty() {
        show_title
    } else {
        row.album.as_str()
    };
    let flags = include_flags.then(Vec::new);
    wire::track_body(
        &state.features,
        &TrackInput {
            key: &row.key,
            title: &row.title,
            artist,
            album_artist: artist,
            album,
            genre: &row.genre,
            year: row.year,
            disc_no: row.season,
            track_no: row.episode_no,
            duration_ms: row.duration_ms,
            codec: &row.codec,
            bitrate_kbps: row.bitrate_kbps,
            published: include_published.then_some(row.published.as_deref()).flatten(),
            go_to_album: Some(show_album_body(state, show)),
            flags,
        },
    )
}

fn parse_cursor(value: Option<&Value>) -> Result<usize, RpcFailure> {
    match value {
        None | Some(Value::Null) => Ok(0),
        Some(Value::String(text)) => text
            .parse::<usize>()
            .map_err(|_| RpcFailure::invalid_params("Invalid cursor")),
        Some(_) => Err(RpcFailure::invalid_params("Invalid cursor")),
    }
}

fn is_first_page(value: Option<&Value>) -> bool {
    matches!(value, None | Some(Value::Null))
}

fn browse_roots(state: &State) -> Value {
    let entries = vec![
        wire::node_entry(
            &state.features,
            "home",
            "Home",
            "Your subscriptions",
            false,
            Some("folder"),
            None,
            None,
            true,
        ),
        wire::node_entry(
            &state.features,
            "subs",
            "Subscriptions",
            "Your saved shows",
            false,
            Some("folder"),
            None,
            None,
            false,
        ),
    ];
    wire::page(&state.features, entries, None, None, &[], None, &[])
}

fn browse_home(state: &State) -> Result<Value, RpcFailure> {
    let subs = state.store.subscriptions().map_err(storage)?;
    let nodes: Vec<Value> = subs
        .iter()
        .take(HOME_SHELF)
        .map(|show| show_node(state, show, true))
        .collect();
    let entries = wire::section(&state.features, "Subscribed Podcasts", nodes, true);
    Ok(wire::page(
        &state.features,
        entries,
        None,
        None,
        &[],
        None,
        &[],
    ))
}

fn browse_subscriptions(state: &State) -> Result<Value, RpcFailure> {
    let subs = state.store.subscriptions().map_err(storage)?;
    if subs.is_empty() {
        return Ok(wire::page(
            &state.features,
            Vec::new(),
            None,
            Some(("info", EMPTY_SUBSCRIPTIONS_NOTICE)),
            &[],
            None,
            &[],
        ));
    }
    let entries: Vec<Value> = subs.iter().map(|show| show_node(state, show, true)).collect();
    Ok(wire::page(
        &state.features,
        entries,
        None,
        None,
        &[],
        None,
        &[],
    ))
}

fn browse_show(state: &State, show_key: &str, params: &Value) -> Result<Value, RpcFailure> {
    let feed_url = state
        .store
        .feed_url_for_key(show_key)
        .map_err(storage)?
        .ok_or_else(|| {
            RpcFailure::invalid_params(format!(
                "Feed URL for show:{show_key} is not stored; the plugin database may have been reset"
            ))
        })?;

    let options = state.config.parse_options();
    let refresh = state
        .refresher
        .refresh(&state.store, &feed_url, false, BROWSE_FEED_TIMEOUT, &options);

    let mut notice: Option<(&str, &str)> = None;
    match &refresh {
        Ok(result) if result.source == RefreshSource::CacheFallback => {
            notice = Some(("info", CACHED_EPISODES_NOTICE));
        }
        Ok(_) => {}
        Err(error) => {
            let rows = state.store.episode_rows(show_key).map_err(storage)?;
            if rows.is_empty() {
                return Err(RpcFailure::failure(error.0.clone()));
            }
            notice = Some(("info", CACHED_EPISODES_NOTICE));
        }
    }

    let rows = state.store.episode_rows(show_key).map_err(storage)?;
    let show = state
        .store
        .show_by_key(show_key)
        .map_err(storage)?
        .unwrap_or_else(|| ShowSummary {
            feed_url: feed_url.clone(),
            title: String::new(),
            author: String::new(),
            artwork: String::new(),
            genre: String::new(),
        });

    let view = match params.get("view").and_then(Value::as_str) {
        None | Some("newest") => "newest",
        Some("oldest") => "oldest",
        Some(other) => {
            return Err(RpcFailure::invalid_params(format!(
                "Unknown view: {other}"
            )));
        }
    };

    let mut ordered: Vec<&EpisodeRow> = rows.iter().collect();
    if view == "oldest" {
        ordered.reverse();
    }

    let offset = parse_cursor(params.get("cursor"))?;
    let total = ordered.len();
    let cursor = if offset + SHOW_PAGE_SIZE < total {
        Some((offset + SHOW_PAGE_SIZE).to_string())
    } else {
        None
    };
    let page_rows: &[&EpisodeRow] = if offset >= total {
        &[]
    } else {
        &ordered[offset..total.min(offset + SHOW_PAGE_SIZE)]
    };
    let entries: Vec<Value> = page_rows
        .iter()
        .map(|row| json!({ "track": track_value(state, row, &show, true, true) }))
        .collect();

    let views: &[(&str, &str)] = &[("newest", "Newest"), ("oldest", "Oldest")];
    let fields: &[(&str, &str, &str)] = &[("published", "Published", "date")];
    Ok(wire::page(
        &state.features,
        entries,
        cursor,
        notice,
        views,
        Some(view),
        fields,
    ))
}

fn browse(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let node = match params.get("node") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => Some(text.as_str()),
        Some(_) => {
            return Err(RpcFailure::invalid_params(
                "browse node must be a string or null",
            ));
        }
    };

    match node {
        None => Ok(browse_roots(state)),
        Some("home") => browse_home(state),
        Some("subs") => browse_subscriptions(state),
        Some(id) => {
            if let Some(show_key) = keys::show_key_of_id(id) {
                browse_show(state, show_key, params)
            } else {
                Err(RpcFailure::invalid_params(format!(
                    "Unknown node: {id}"
                )))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Sync

fn sync(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let collection = params
        .get("collection")
        .and_then(Value::as_str)
        .ok_or_else(|| RpcFailure::invalid_params("sync needs a collection id"))?;
    let show_key = keys::show_key_of_id(collection).ok_or_else(|| {
        RpcFailure::invalid_params(format!("Invalid collection id: {collection}"))
    })?;
    let feed_url = state
        .store
        .feed_url_for_key(show_key)
        .map_err(storage)?
        .ok_or_else(|| {
            RpcFailure::failure(format!(
                "Feed URL for {collection} is not stored; the plugin database may have been reset"
            ))
        })?;

    let cursor = params.get("cursor");
    let first = is_first_page(cursor);
    if first {
        let options = state.config.parse_options();
        state
            .refresher
            .refresh(&state.store, &feed_url, true, SYNC_FEED_TIMEOUT, &options)
            .map_err(|error| RpcFailure::failure(error.0))?;
    }

    let rows = state.store.episode_rows(show_key).map_err(storage)?;
    let rows: Vec<&EpisodeRow> = rows
        .iter()
        .take(state.config.max_episodes as usize)
        .collect();
    let new_token = keys::sync_token(rows.iter().map(|row| row.key.as_str()));
    let stored_token = params.get("token").and_then(Value::as_str);

    if first && stored_token == Some(new_token.as_str()) {
        return Ok(wire::sync_page(true, Vec::new(), None, None));
    }

    let show = state
        .store
        .show_by_key(show_key)
        .map_err(storage)?
        .unwrap_or_else(|| ShowSummary {
            feed_url: feed_url.clone(),
            title: String::new(),
            author: String::new(),
            artwork: String::new(),
            genre: String::new(),
        });

    let offset = parse_cursor(cursor)?;
    let total = rows.len();
    let cursor = if offset + SHOW_PAGE_SIZE < total {
        Some((offset + SHOW_PAGE_SIZE).to_string())
    } else {
        None
    };
    let page_rows: &[&EpisodeRow] = if offset >= total {
        &[]
    } else {
        &rows[offset..total.min(offset + SHOW_PAGE_SIZE)]
    };
    let tracks: Vec<Value> = page_rows
        .iter()
        .map(|row| track_value(state, row, &show, false, false))
        .collect();

    let token = if cursor.is_none() {
        Some(new_token)
    } else {
        None
    };
    Ok(wire::sync_page(false, tracks, cursor, token))
}

// ---------------------------------------------------------------------------
// Open, read, close

fn invalid_track_key(key: &str) -> RpcFailure {
    RpcFailure::invalid_params(format!("Invalid track key: {key}"))
}

fn open(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let key = params
        .get("key")
        .and_then(Value::as_str)
        .filter(|key| !key.is_empty())
        .ok_or_else(|| RpcFailure::invalid_params("open needs a key"))?;
    if !key.starts_with(keys::EPISODE_PREFIX) {
        return Err(invalid_track_key(key));
    }

    let mut row = state
        .store
        .episode_by_key(key)
        .map_err(storage)?
        .ok_or_else(|| RpcFailure::failure(format!("Unknown track key: {key}")))?;
    let mut url = match row.enclosure_url.as_deref().map(str::trim) {
        Some(url) if !url.is_empty() => url.to_string(),
        _ => {
            return Err(RpcFailure::failure(format!(
                "Episode has no audio URL: {key}"
            )));
        }
    };

    // Probe the enclosure. A dead URL or 401/403/404 refreshes the feed once,
    // then the probe runs again on the stored URL.
    let probe = match stream::probe(&state.http, &url) {
        stream::ProbeOutcome::Ready(probe) => probe,
        stream::ProbeOutcome::Fatal(message) => return Err(RpcFailure::failure(message)),
        stream::ProbeOutcome::Retry(first_error) => {
            let feed_url = state
                .store
                .feed_url_for_key(&row.show_key)
                .map_err(storage)?
                .ok_or_else(|| {
                    RpcFailure::failure(format!(
                        "Feed URL for show:{} is not stored; the plugin database may have been reset",
                        row.show_key
                    ))
                })?;
            let options = state.config.parse_options();
            state
                .refresher
                .refresh(
                    &state.store,
                    &feed_url,
                    true,
                    OPEN_REFRESH_TIMEOUT,
                    &options,
                )
                .map_err(|error| {
                    RpcFailure::failure(format!(
                        "{first_error}; feed refresh failed: {}",
                        error.0
                    ))
                })?;
            row = state
                .store
                .episode_by_key(key)
                .map_err(storage)?
                .ok_or_else(|| {
                    RpcFailure::failure(format!("Episode {key} is no longer in the feed"))
                })?;
            url = match row.enclosure_url.as_deref().map(str::trim) {
                Some(url) if !url.is_empty() => url.to_string(),
                _ => {
                    return Err(RpcFailure::failure(format!(
                        "Episode has no audio URL: {key}"
                    )));
                }
            };
            match stream::probe(&state.http, &url) {
                stream::ProbeOutcome::Ready(probe) => probe,
                stream::ProbeOutcome::Retry(message) | stream::ProbeOutcome::Fatal(message) => {
                    return Err(RpcFailure::failure(format!(
                        "Audio URL failed after feed refresh: {message}"
                    )));
                }
            }
        }
    };

    let stored_length = row.length.filter(|len| *len > 0).map(|len| len as u64);
    let length = stored_length.or(probe.length);
    if stored_length.is_none()
        && let Some(probe_length) = probe.length
        && probe_length > 0
    {
        // Keep the learned size for the next open.
        let _ = state.store.set_episode_length(key, probe_length as i64);
    }
    let chapters = stream::chapters_from_json(row.chapters.as_deref());
    let instance = stream::StreamInstance::new(
        url.clone(),
        length,
        probe.seekable,
        chapters.clone(),
    );
    let stream_id = state
        .streams
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(instance);

    let mut result = json!({
        "stream": stream_id,
        "hint": stream::hint_for_url(&url),
        "length": length,
        "seekable": probe.seekable,
        "live": false,
        "buffer": "ahead",
    });
    if state.features.has("open-duration") {
        result["duration_ms"] = json!(row.duration_ms.max(0) as u64);
    }
    if state.features.has("chapters") && !chapters.is_empty() {
        let list: Vec<Value> = chapters
            .iter()
            .map(|chapter| {
                json!({
                    "start_ms": chapter.start_ms.max(0) as u64,
                    "title": wire::clip(&chapter.title),
                })
            })
            .collect();
        result["chapters"] = Value::Array(list);
    }
    Ok(result)
}

fn read(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let stream_id = params
        .get("stream")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(|| RpcFailure::invalid_params("read needs a stream id"))?;
    let instance = state
        .streams
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(stream_id)
        .ok_or_else(|| RpcFailure::failure(format!("Stream {stream_id} not open")))?;

    let offset = match params.get("offset") {
        None | Some(Value::Null) => 0u64,
        Some(value) => value
            .as_u64()
            .ok_or_else(|| RpcFailure::invalid_params("offset must be a non-negative integer"))?,
    };
    let len = match params.get("len") {
        None | Some(Value::Null) => 0usize,
        Some(value) => value
            .as_u64()
            .ok_or_else(|| RpcFailure::invalid_params("len must be a non-negative integer"))?
            .min(usize::MAX as u64) as usize,
    };
    let want = len.min(stream::CHUNK_CAP);
    if want == 0 {
        return Ok(json!({ "data": "" }));
    }

    let bytes = instance
        .read(&state.http, offset, want)
        .map_err(|error| RpcFailure::failure(error.0))?;
    Ok(json!({ "data": wire::base64_encode(&bytes) }))
}

fn close(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let stream_id = params.get("stream").and_then(Value::as_str).unwrap_or("");
    if !stream_id.is_empty() {
        let removed = state
            .streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(stream_id);
        drop(removed);
    }
    Ok(Value::Null)
}

/// Dispatch one request. `shutdown` is handled by the transport loop.
pub fn dispatch(runtime: &Mutex<Runtime>, method: &str, params: &Value) -> Result<Value, RpcFailure> {
    match method {
        "hello" => {
            let mut state = runtime.lock().unwrap_or_else(|e| e.into_inner());
            hello(&mut state, params)
        }
        "source.browse" => browse(&snapshot(runtime)?, params),
        "source.sync" => sync(&snapshot(runtime)?, params),
        "source.open" => open(&snapshot(runtime)?, params),
        "source.read" => read(&snapshot(runtime)?, params),
        "source.close" => close(&snapshot(runtime)?, params),
        _ => Err(RpcFailure::method_not_found(method)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::test_server::{TestServer, response};
    use crate::store::{self, now_unix};
    use std::path::Path;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

    struct TempDir(std::path::PathBuf);

    impl TempDir {
        fn new() -> Self {
            let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "rox-podcast-handlers-test-{}-{}",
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

    const FEED_XML: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd">
  <channel>
    <title>Test Show</title>
    <itunes:author>Ann Host</itunes:author>
    <itunes:category text="Technology"/>
    <item>
      <title>Ep 2</title><guid>ep-2</guid>
      <pubDate>2026-02-02T00:00:00Z</pubDate>
      <itunes:duration>120</itunes:duration>
      <itunes:episode>2</itunes:episode>
      <itunes:season>3</itunes:season>
      <enclosure url="https://cdn.example/2.mp3" type="audio/mpeg" length="1000"/>
    </item>
    <item>
      <title>Ep 1</title><guid>ep-1</guid>
      <pubDate>2026-02-01T00:00:00Z</pubDate>
      <itunes:duration>60</itunes:duration>
      <itunes:episode>1</itunes:episode>
      <enclosure url="https://cdn.example/1.m4a" type="audio/mp4" length="500"/>
    </item>
  </channel>
</rss>"#;

    fn numbered_feed(count: usize) -> String {
        let mut xml = String::from(
            "<?xml version=\"1.0\"?><rss version=\"2.0\" xmlns:itunes=\"http://www.itunes.com/dtds/podcast-1.0.dtd\"><channel><title>Test Show</title><itunes:author>Ann Host</itunes:author>",
        );
        for i in 0..count {
            xml.push_str(&format!(
                "<item><title>Ep {i}</title><guid>guid-{i}</guid><enclosure url=\"https://cdn.example/{i}.mp3\" type=\"audio/mpeg\" length=\"1000\"/></item>"
            ));
        }
        xml.push_str("</channel></rss>");
        xml
    }

    fn all_features() -> Vec<&'static str> {
        vec![
            "notice",
            "node-kind",
            "node-art",
            "sections",
            "views",
            "fields",
            "tiles",
            "home",
            "go-to",
            "flags",
        ]
    }

    fn ready(dir: &Path, features: Value, config: Value) -> Mutex<Runtime> {
        let runtime = Mutex::new(Runtime::default());
        dispatch(
            &runtime,
            "hello",
            &json!({
                "api": 1,
                "config": config,
                "data_dir": dir,
                "platform": "linux-x86_64",
                "locale": "en-CA",
                "features": features,
            }),
        )
        .unwrap();
        runtime
    }

    fn subscribe_raw(dir: &Path, feed_url: &str, title: &str) {
        // Make sure the schema exists even when the test seeds before hello.
        let _ = Store::open(dir).unwrap();
        let conn = rusqlite::Connection::open(dir.join(store::DB_FILE)).unwrap();
        conn.execute(
            "INSERT INTO subscriptions (feed_url, title, author, artwork, genre, subscribed_at, show_key)
             VALUES (?1, ?2, 'Ann Host', '', '', 1, ?3)",
            rusqlite::params![feed_url, title, keys::show_key(feed_url)],
        )
        .unwrap();
    }

    // -----------------------------------------------------------------
    // Existing hello tests

    #[test]
    fn country_is_normalized() {
        assert_eq!(normalize_country("CA"), "ca");
        assert_eq!(normalize_country(" gb "), "gb");
        assert_eq!(normalize_country("USA"), "us");
        assert_eq!(normalize_country(""), "us");
        assert_eq!(normalize_country("1a"), "us");
    }

    #[test]
    fn locale_region_is_used_only_when_country_is_missing() {
        let locale = "en-CA";
        assert_eq!(parse_config(&json!({}), locale).country, "ca");
        assert_eq!(parse_config(&json!({"country": "gb"}), locale).country, "gb");
        assert_eq!(parse_config(&json!({"country": "bad"}), locale).country, "us");
        assert_eq!(parse_config(&json!({}), "zh-Hans").country, "us");
    }

    #[test]
    fn max_episodes_defaults_and_clamps() {
        assert_eq!(
            parse_config(&json!({}), "en").max_episodes,
            DEFAULT_MAX_EPISODES
        );
        assert_eq!(
            parse_config(&json!({"max_episodes": 5}), "en").max_episodes,
            MIN_MAX_EPISODES
        );
        assert_eq!(
            parse_config(&json!({"max_episodes": 999}), "en").max_episodes,
            MAX_MAX_EPISODES
        );
        assert_eq!(
            parse_config(&json!({"max_episodes": 123}), "en").max_episodes,
            123
        );
        assert_eq!(
            parse_config(&json!({"max_episodes": "300"}), "en").max_episodes,
            DEFAULT_MAX_EPISODES
        );
    }

    #[test]
    fn include_trailers_defaults_to_false() {
        assert!(!parse_config(&json!({}), "en").include_trailers);
        assert!(!parse_config(&json!({"include_trailers": "yes"}), "en").include_trailers);
        assert!(parse_config(&json!({"include_trailers": true}), "en").include_trailers);
    }

    #[test]
    fn hello_returns_the_exact_result() {
        let runtime = Mutex::new(Runtime::default());
        let result = dispatch(
            &runtime,
            "hello",
            &json!({
                "api": 1,
                "config": {},
                "data_dir": "/tmp/podcast-data",
                "platform": "linux-x86_64",
                "locale": "en-CA",
                "features": ["notice", "node-kind"]
            }),
        )
        .unwrap();

        assert_eq!(
            result,
            json!({"name": "Podcasts", "version": "2.0.0", "api": 1})
        );

        let state = runtime.lock().unwrap();
        assert_eq!(state.config.country, "ca");
        assert_eq!(state.config.max_episodes, 300);
        assert_eq!(state.locale, "en-CA");
        assert!(state.ready);
        assert!(state.features.has("notice"));
        assert!(state.features.has("node-kind"));
        assert!(!state.features.has("flags"));
    }

    #[test]
    fn hello_requires_data_dir() {
        let runtime = Mutex::new(Runtime::default());
        let failed = dispatch(&runtime, "hello", &json!({})).unwrap_err();
        assert_eq!(failed.code, wire::INVALID_PARAMS);

        let failed = dispatch(&runtime, "hello", &json!({"data_dir": "  "})).unwrap_err();
        assert_eq!(failed.code, wire::INVALID_PARAMS);
    }

    #[test]
    fn unknown_methods_return_method_not_found() {
        let runtime = Mutex::new(Runtime::default());
        let failed = dispatch(&runtime, "source.radio", &json!({})).unwrap_err();
        assert_eq!(failed.code, wire::METHOD_NOT_FOUND);
    }

    #[test]
    fn calls_before_hello_fail() {
        let runtime = Mutex::new(Runtime::default());
        let failed = dispatch(&runtime, "source.browse", &json!({"node": null})).unwrap_err();
        assert!(failed.message.contains("not ready"), "{}", failed.message);
    }

    // -----------------------------------------------------------------
    // Browse

    #[test]
    fn roots_hide_optional_fields_when_features_are_absent() {
        let dir = TempDir::new();
        let runtime = ready(&dir.0, json!([]), json!({}));
        let page = dispatch(&runtime, "source.browse", &json!({"node": null, "cursor": null}))
            .unwrap();

        assert_eq!(page.as_object().unwrap().keys().collect::<Vec<_>>(), vec!["cursor", "entries"]);
        assert_eq!(page["cursor"], Value::Null);
        let entries = page["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(
            entries[0],
            json!({"node": {"id": "home", "title": "Home", "subtitle": "Your subscriptions", "collection": false}})
        );
        assert_eq!(
            entries[1],
            json!({"node": {"id": "subs", "title": "Subscriptions", "subtitle": "Your saved shows", "collection": false}})
        );
    }

    #[test]
    fn roots_use_features_when_listed() {
        let dir = TempDir::new();
        let features: Vec<&str> = all_features();
        let runtime = ready(&dir.0, json!(features), json!({}));
        let page = dispatch(&runtime, "source.browse", &json!({"node": null})).unwrap();

        let home = &page["entries"][0]["node"];
        assert_eq!(home["home"], true);
        assert_eq!(home["kind"], "folder");
        assert!(home.get("art").is_none());
        assert!(home.get("flags").is_none());
        let subs = &page["entries"][1]["node"];
        assert!(subs.get("home").is_none());
        assert_eq!(subs["kind"], "folder");
    }

    #[test]
    fn empty_subscriptions_page_has_the_info_notice() {
        let dir = TempDir::new();
        let runtime = ready(&dir.0, json!(["notice"]), json!({}));
        let page = dispatch(&runtime, "source.browse", &json!({"node": "subs"})).unwrap();
        assert_eq!(page["entries"], json!([]));
        assert_eq!(page["notice"]["kind"], "info");
        assert!(page["notice"]["text"].as_str().unwrap().contains("Keep in the Library"));

        // Without the notice feature the field is omitted.
        let dir = TempDir::new();
        let runtime = ready(&dir.0, json!([]), json!({}));
        let page = dispatch(&runtime, "source.browse", &json!({"node": "subs"})).unwrap();
        assert!(page.get("notice").is_none());
    }

    #[test]
    fn subscriptions_page_lists_subscribed_shows_newest_first() {
        let dir = TempDir::new();
        let runtime = ready(&dir.0, json!(["flags", "node-kind", "node-art"]), json!({}));
        let url_a = "https://example.com/a.xml";
        let url_b = "https://example.com/b.xml";
        subscribe_raw(&dir.0, url_a, "Show A");
        {
            let conn = rusqlite::Connection::open(dir.0.join(store::DB_FILE)).unwrap();
            conn.execute(
                "INSERT INTO subscriptions (feed_url, title, author, artwork, genre, subscribed_at, show_key)
                 VALUES (?1, 'Show B', 'Bob', '', '', 2, ?2)",
                rusqlite::params![url_b, keys::show_key(url_b)],
            )
            .unwrap();
        }

        let page = dispatch(&runtime, "source.browse", &json!({"node": "subs"})).unwrap();
        let entries = page["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0]["node"]["title"], "Show B");
        assert_eq!(entries[0]["node"]["id"], keys::show_id(url_b));
        assert_eq!(entries[0]["node"]["art"], keys::show_id(url_b));
        assert_eq!(entries[0]["node"]["flags"], json!(["subscribed"]));
        assert_eq!(entries[1]["node"]["title"], "Show A");
        assert_eq!(entries[1]["node"]["subtitle"], "Ann Host");
    }

    #[test]
    fn home_page_has_a_tiles_section_of_up_to_twelve_subscriptions() {
        let dir = TempDir::new();
        let runtime = ready(&dir.0, json!(all_features()), json!({}));
        for i in 0..14 {
            let url = format!("https://example.com/{i}.xml");
            let conn = rusqlite::Connection::open(dir.0.join(store::DB_FILE)).unwrap();
            conn.execute(
                "INSERT INTO subscriptions (feed_url, title, author, artwork, genre, subscribed_at, show_key)
                 VALUES (?1, ?2, 'Ann', '', '', ?3, ?4)",
                rusqlite::params![url, format!("Show {i}"), i, keys::show_key(&url)],
            )
            .unwrap();
        }
        let page = dispatch(&runtime, "source.browse", &json!({"node": "home"})).unwrap();
        let entries = page["entries"].as_array().unwrap();
        assert_eq!(entries[0]["section"]["title"], "Subscribed Podcasts");
        assert_eq!(entries[0]["section"]["layout"], "tiles");
        // 1 heading + 12 show nodes.
        assert_eq!(entries.len(), 13);

        // Without sections the nodes stay flat, still capped at 12.
        let dir = TempDir::new();
        let runtime = ready(&dir.0, json!(["tiles"]), json!({}));
        let url = "https://example.com/only.xml";
        subscribe_raw(&dir.0, url, "Only Show");
        let page = dispatch(&runtime, "source.browse", &json!({"node": "home"})).unwrap();
        let entries = page["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0]["node"]["id"], keys::show_id(url));
    }

    #[test]
    fn show_page_lists_tracks_with_views_fields_and_go_to() {
        let dir = TempDir::new();
        let server = TestServer::start(|_| response("200 OK", &[], FEED_XML));
        let feed_url = server.url("/feed.xml");
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(
            &dir.0,
            json!(all_features()),
            json!({"max_episodes": 300}),
        );

        let show_id = keys::show_id(&feed_url);
        let page = dispatch(&runtime, "source.browse", &json!({"node": show_id})).unwrap();

        assert_eq!(
            page["views"],
            json!([{"id": "newest", "label": "Newest"}, {"id": "oldest", "label": "Oldest"}])
        );
        assert_eq!(page["view"], "newest");
        assert_eq!(
            page["fields"],
            json!([{"id": "published", "label": "Published", "kind": "date"}])
        );
        assert_eq!(page["cursor"], Value::Null);

        let entries = page["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 2);
        let first = &entries[0]["track"];
        assert_eq!(first["key"], keys::episode_key(&feed_url, "ep-2"));
        assert_eq!(first["title"], "Ep 2");
        assert_eq!(first["artist"], "Ann Host");
        assert_eq!(first["album_artist"], "Ann Host");
        assert_eq!(first["album"], "Test Show");
        assert_eq!(first["genre"], "Technology");
        assert_eq!(first["year"], 2026);
        assert_eq!(first["disc_no"], 3);
        assert_eq!(first["track_no"], 2);
        assert_eq!(first["duration_ms"], 120_000);
        assert_eq!(first["codec"], "MP3");
        assert_eq!(first["live"], false);
        assert_eq!(first["values"], json!({"published": "2026-02-02"}));
        assert_eq!(first["flags"], json!([]));
        assert_eq!(first["go_to"]["album"]["id"], keys::show_id(&feed_url));
        assert_eq!(first["go_to"]["album"]["kind"], "album");
        assert_eq!(first["go_to"]["album"]["collection"], true);
        assert_eq!(first["go_to"]["album"]["art"], keys::show_id(&feed_url));
        assert!(first["go_to"].get("artists").is_none());

        // Oldest reverses the kept list.
        let page = dispatch(
            &runtime,
            "source.browse",
            &json!({"node": keys::show_id(&feed_url), "view": "oldest"}),
        )
        .unwrap();
        assert_eq!(page["view"], "oldest");
        let entries = page["entries"].as_array().unwrap();
        assert_eq!(entries[0]["track"]["title"], "Ep 1");
        assert_eq!(entries[1]["track"]["title"], "Ep 2");
    }

    #[test]
    fn show_page_omits_optional_parts_when_features_are_absent() {
        let dir = TempDir::new();
        let server = TestServer::start(|_| response("200 OK", &[], FEED_XML));
        let feed_url = server.url("/feed.xml");
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(&dir.0, json!([]), json!({}));

        let page = dispatch(
            &runtime,
            "source.browse",
            &json!({"node": keys::show_id(&feed_url)}),
        )
        .unwrap();
        assert_eq!(
            page.as_object().unwrap().keys().collect::<Vec<_>>(),
            vec!["cursor", "entries"]
        );
        let track = &page["entries"][0]["track"];
        assert!(track.get("values").is_none());
        assert!(track.get("go_to").is_none());
        assert!(track.get("flags").is_none());
    }

    #[test]
    fn show_page_pages_one_hundred_tracks() {
        let dir = TempDir::new();
        let feed = numbered_feed(205);
        let server = TestServer::start(move |_| response("200 OK", &[], &feed));
        let feed_url = server.url("/feed.xml");
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(&dir.0, json!([]), json!({"max_episodes": 500}));
        let show_id = keys::show_id(&feed_url);

        let first = dispatch(&runtime, "source.browse", &json!({"node": show_id})).unwrap();
        assert_eq!(first["entries"].as_array().unwrap().len(), 100);
        assert_eq!(first["cursor"], "100");
        assert_eq!(first["entries"][0]["track"]["title"], "Ep 0");

        let second = dispatch(
            &runtime,
            "source.browse",
            &json!({"node": show_id, "cursor": "100"}),
        )
        .unwrap();
        assert_eq!(second["entries"].as_array().unwrap().len(), 100);
        assert_eq!(second["cursor"], "200");
        assert_eq!(second["entries"][0]["track"]["title"], "Ep 100");

        let last = dispatch(
            &runtime,
            "source.browse",
            &json!({"node": show_id, "cursor": "200"}),
        )
        .unwrap();
        assert_eq!(last["entries"].as_array().unwrap().len(), 5);
        assert_eq!(last["cursor"], Value::Null);
        assert_eq!(last["entries"][4]["track"]["title"], "Ep 204");
    }

    #[test]
    fn show_page_uses_cached_rows_when_refresh_fails() {
        let dir = TempDir::new();
        let feed = FEED_XML.to_string();
        let server = TestServer::start(move |_| response("200 OK", &[], &feed));
        let feed_url = server.url("/feed.xml");
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(&dir.0, json!(["notice"]), json!({}));

        // First browse fills the cache and rows.
        dispatch(
            &runtime,
            "source.browse",
            &json!({"node": keys::show_id(&feed_url)}),
        )
        .unwrap();

        // Age the cache so the next browse tries the network.
        {
            let store = snapshot(&runtime).unwrap().store;
            let old = now_unix() - 3600;
            store
                .put_feed_cache(&feed_url, None, None, FEED_XML.as_bytes(), old)
                .unwrap();
        }
        drop(server);

        let page = dispatch(
            &runtime,
            "source.browse",
            &json!({"node": keys::show_id(&feed_url)}),
        )
        .unwrap();
        assert_eq!(page["entries"].as_array().unwrap().len(), 2);
        assert_eq!(page["notice"]["kind"], "info");
        assert!(page["notice"]["text"].as_str().unwrap().contains("cached episodes"));
    }

    #[test]
    fn show_page_errors_when_no_rows_and_fetch_fails() {
        let dir = TempDir::new();
        let feed_url = "http://127.0.0.1:9/none.xml";
        subscribe_raw(&dir.0, feed_url, "Dead Show");
        let runtime = ready(&dir.0, json!([]), json!({}));
        let failed = dispatch(
            &runtime,
            "source.browse",
            &json!({"node": keys::show_id(feed_url)}),
        )
        .unwrap_err();
        assert_eq!(failed.code, wire::FAILURE);
        assert!(failed.message.contains("Failed to fetch RSS"), "{}", failed.message);
    }

    #[test]
    fn unknown_node_and_view_are_errors() {
        let dir = TempDir::new();
        let server = TestServer::start(|_| response("200 OK", &[], FEED_XML));
        let feed_url = server.url("/feed.xml");
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(&dir.0, json!(["views"]), json!({}));

        let failed = dispatch(&runtime, "source.browse", &json!({"node": "nope"})).unwrap_err();
        assert_eq!(failed.code, wire::INVALID_PARAMS);

        let failed = dispatch(
            &runtime,
            "source.browse",
            &json!({"node": keys::show_id(&feed_url), "view": "random"}),
        )
        .unwrap_err();
        assert_eq!(failed.code, wire::INVALID_PARAMS);
    }

    // -----------------------------------------------------------------
    // Sync

    #[test]
    fn sync_pages_tracks_and_returns_the_v2_token_on_the_last_page() {
        let dir = TempDir::new();
        let feed = numbered_feed(105);
        let server = TestServer::start(move |_| response("200 OK", &[], &feed));
        let feed_url = server.url("/feed.xml");
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(
            &dir.0,
            json!(all_features()),
            json!({"max_episodes": 500}),
        );
        let collection = keys::show_id(&feed_url);
        let show_key = keys::show_key(&feed_url);
        let expected_keys: Vec<String> = (0..105)
            .map(|i| keys::episode_key_from_show_key(&show_key, &format!("guid-{i}")))
            .collect();
        let expected_token = keys::sync_token(expected_keys.iter().map(String::as_str));

        let first = dispatch(
            &runtime,
            "source.sync",
            &json!({"collection": collection, "token": null, "cursor": null}),
        )
        .unwrap();
        assert_eq!(first["unchanged"], false);
        assert_eq!(first["tracks"].as_array().unwrap().len(), 100);
        assert_eq!(first["cursor"], "100");
        assert_eq!(first["token"], Value::Null);
        // Sync rows carry go_to but not flags or field values.
        let track = &first["tracks"][0];
        assert_eq!(track["key"], expected_keys[0]);
        assert_eq!(track["go_to"]["album"]["id"], collection);
        assert!(track.get("flags").is_none());
        assert!(track.get("values").is_none());

        let last = dispatch(
            &runtime,
            "source.sync",
            &json!({"collection": collection, "token": null, "cursor": "100"}),
        )
        .unwrap();
        assert_eq!(last["unchanged"], false);
        assert_eq!(last["tracks"].as_array().unwrap().len(), 5);
        assert_eq!(last["cursor"], Value::Null);
        assert_eq!(last["token"], expected_token);
        assert_eq!(last["tracks"][0]["key"], expected_keys[100]);
    }

    #[test]
    fn sync_answers_unchanged_only_on_the_first_page_with_the_matching_token() {
        let dir = TempDir::new();
        let server = TestServer::start(|_| response("200 OK", &[], FEED_XML));
        let feed_url = server.url("/feed.xml");
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(&dir.0, json!(["go-to"]), json!({}));
        let collection = keys::show_id(&feed_url);
        let show_key = keys::show_key(&feed_url);
        let token = keys::sync_token([
            keys::episode_key_from_show_key(&show_key, "ep-2").as_str(),
            keys::episode_key_from_show_key(&show_key, "ep-1").as_str(),
        ]);

        let fresh = dispatch(
            &runtime,
            "source.sync",
            &json!({"collection": collection, "token": null, "cursor": null}),
        )
        .unwrap();
        assert_eq!(fresh["token"], token);
        assert_eq!(fresh["tracks"].as_array().unwrap().len(), 2);

        let same = dispatch(
            &runtime,
            "source.sync",
            &json!({"collection": collection, "token": token, "cursor": null}),
        )
        .unwrap();
        assert_eq!(
            same,
            json!({"unchanged": true, "tracks": [], "cursor": null, "token": null})
        );

        // The old Python token shape does not match, so a resync writes rows.
        let old_token = "6978352e6289ba09";
        let resync = dispatch(
            &runtime,
            "source.sync",
            &json!({"collection": collection, "token": old_token, "cursor": null}),
        )
        .unwrap();
        assert_eq!(resync["unchanged"], false);
        assert_eq!(resync["token"], token);
    }

    #[test]
    fn sync_token_changes_when_the_feed_gains_an_episode() {
        let dir = TempDir::new();
        let one = numbered_feed(1);
        let two = numbered_feed(2);
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let server = TestServer::start(move |_| {
            let n = calls.fetch_add(1, Ordering::Relaxed);
            let body = if n == 0 { &one } else { &two };
            response("200 OK", &[], body)
        });
        let feed_url = server.url("/feed.xml");
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(&dir.0, json!([]), json!({}));
        let collection = keys::show_id(&feed_url);

        let first = dispatch(
            &runtime,
            "source.sync",
            &json!({"collection": collection, "token": null, "cursor": null}),
        )
        .unwrap();
        assert_eq!(first["tracks"].as_array().unwrap().len(), 1);
        let token_one = first["token"].as_str().unwrap().to_string();

        let second = dispatch(
            &runtime,
            "source.sync",
            &json!({"collection": collection, "token": token_one, "cursor": null}),
        )
        .unwrap();
        assert_eq!(second["unchanged"], false);
        assert_eq!(second["tracks"].as_array().unwrap().len(), 2);
        assert_ne!(second["token"], token_one);
    }

    #[test]
    fn sync_reports_a_missing_feed_url_and_bad_collection() {
        let dir = TempDir::new();
        let runtime = ready(&dir.0, json!([]), json!({}));

        let failed = dispatch(
            &runtime,
            "source.sync",
            &json!({"collection": "not-a-show", "token": null, "cursor": null}),
        )
        .unwrap_err();
        assert_eq!(failed.code, wire::INVALID_PARAMS);

        let failed = dispatch(
            &runtime,
            "source.sync",
            &json!({"collection": "show:aaaaaaaaaaaaaaaaaaaaaaaa", "token": null, "cursor": null}),
        )
        .unwrap_err();
        assert_eq!(failed.code, wire::FAILURE);
        assert!(failed.message.contains("Feed URL"), "{}", failed.message);
        assert!(!failed.message.contains("not in subscriptions"));
    }

    #[test]
    fn sync_pages_are_under_one_mebibyte() {
        let dir = TempDir::new();
        let feed = numbered_feed(100);
        let server = TestServer::start(move |_| response("200 OK", &[], &feed));
        let feed_url = server.url("/feed.xml");
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(&dir.0, json!(all_features()), json!({"max_episodes": 500}));

        let result = dispatch(
            &runtime,
            "source.sync",
            &json!({"collection": keys::show_id(&feed_url), "token": null, "cursor": null}),
        )
        .unwrap();
        let line = wire::Response::ok(1, result).line();
        assert!(line.len() < 1 << 20, "line is {} bytes", line.len());
    }

    #[test]
    fn browse_and_sync_match_the_host_wire_checks() {
        let dir = TempDir::new();
        let server = TestServer::start(|_| response("200 OK", &[], FEED_XML));
        let feed_url = server.url("/feed.xml");
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(&dir.0, json!(all_features()), json!({}));

        let show_id = keys::show_id(&feed_url);
        for (method, params) in [
            ("source.browse", json!({"node": null, "cursor": null})),
            ("source.browse", json!({"node": "home"})),
            ("source.browse", json!({"node": "subs"})),
            ("source.browse", json!({"node": show_id, "view": "newest"})),
            ("source.sync", json!({"collection": show_id, "token": null, "cursor": null})),
        ] {
            let result = dispatch(&runtime, method, &params).unwrap();
            let encoded: Value = serde_json::from_slice(&wire::Response::ok(1, result).line()).unwrap();
            let body = &encoded["result"];
            if method == "source.browse" {
                let page = &body.as_object().unwrap();
                assert!(page.contains_key("entries"));
                assert!(page.contains_key("cursor"));
                for entry in body["entries"].as_array().unwrap() {
                    if entry.get("node").is_some() {
                        assert!(entry["node"].get("id").and_then(Value::as_str).is_some());
                        assert!(entry["node"].get("title").and_then(Value::as_str).is_some());
                    }
                    if entry.get("track").is_some() {
                        let track = entry["track"].as_object().unwrap();
                        for field in [
                            "key", "title", "artist", "album_artist", "album", "genre", "year",
                            "disc_no", "track_no", "duration_ms", "codec", "bitrate_kbps", "live",
                        ] {
                            assert!(track.contains_key(field), "missing {field}");
                            assert!(!track[field].is_null(), "null {field}");
                        }
                    }
                }
            } else {
                assert!(body.get("unchanged").is_some());
                assert!(body.get("tracks").is_some());
                assert!(body.get("cursor").is_some());
                assert!(body.get("token").is_some());
            }
        }
    }

    // -----------------------------------------------------------------
    // Open, read, close

    const AUDIO: &[u8] = b"abcdefghijklmnop";

    fn range_audio_server(data: Vec<u8>) -> TestServer {
        TestServer::start(move |req| {
            let range = req.headers.get("range").cloned().unwrap_or_default();
            let parsed = range
                .strip_prefix("bytes=")
                .and_then(|rest| rest.split_once('-'))
                .and_then(|(a, b)| Some((a.parse::<usize>().ok()?, b.parse::<usize>().ok()?)));
            let Some((start, end)) = parsed else {
                return response("400 Bad Request", &[], "");
            };
            if start >= data.len() {
                return response("416 Range Not Satisfiable", &[], "");
            }
            let end = end.min(data.len() - 1);
            let slice = &data[start..=end];
            let mut out = format!(
                "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                data.len(),
                slice.len()
            )
            .into_bytes();
            out.extend_from_slice(slice);
            out
        })
    }

    fn feed_with_media(media_url: &str, media_len: u64, extra: &str) -> String {
        format!(
            r#"<?xml version="1.0"?><rss version="2.0" xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd" xmlns:podcast="https://podcastindex.org/namespace/1.0" xmlns:psc="http://podlove.org/simple-chapters"><channel><title>Test Show</title><itunes:author>Ann Host</itunes:author><item><title>Ep 1</title><guid>ep-1</guid><itunes:duration>120</itunes:duration><enclosure url="{media_url}" type="audio/mpeg" length="{media_len}"/>{extra}</item></channel></rss>"#
        )
    }

    fn open_track(runtime: &Mutex<Runtime>, feed_url: &str) -> Value {
        let collection = keys::show_id(feed_url);
        let page = dispatch(
            runtime,
            "source.sync",
            &json!({"collection": collection, "token": null, "cursor": null}),
        )
        .unwrap();
        let key = page["tracks"][0]["key"].as_str().unwrap().to_string();
        dispatch(runtime, "source.open", &json!({"key": key})).unwrap()
    }

    #[test]
    fn open_probes_and_read_serves_exact_ranges() {
        let audio = range_audio_server(AUDIO.to_vec());
        let media_url = audio.url("/ep.mp3");
        let xml = feed_with_media(&media_url, AUDIO.len() as u64, "");
        let feed_server = TestServer::start(move |_| response("200 OK", &[], &xml));
        let feed_url = feed_server.url("/feed.xml");
        let dir = TempDir::new();
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(&dir.0, json!([]), json!({}));

        let opened = open_track(&runtime, &feed_url);
        assert_eq!(opened["stream"], "s1");
        assert_eq!(opened["hint"], "mp3");
        assert_eq!(opened["length"], 16);
        assert_eq!(opened["seekable"], true);
        assert_eq!(opened["live"], false);
        assert_eq!(opened["buffer"], "ahead");
        assert!(opened.get("duration_ms").is_none());
        assert!(opened.get("chapters").is_none());

        let read = |offset: u64, len: usize| {
            dispatch(
                &runtime,
                "source.read",
                &json!({"stream": "s1", "offset": offset, "len": len}),
            )
            .unwrap()["data"]
                .as_str()
                .unwrap()
                .to_string()
        };
        assert_eq!(read(4, 4), wire::base64_encode(b"efgh"));
        assert_eq!(read(12, 10), wire::base64_encode(b"mnop"));
        assert_eq!(read(16, 4), "");
        assert_eq!(read(0, 0), "");

        let closed = dispatch(&runtime, "source.close", &json!({"stream": "s1"})).unwrap();
        assert_eq!(closed, Value::Null);
        let failed = dispatch(
            &runtime,
            "source.read",
            &json!({"stream": "s1", "offset": 0, "len": 4}),
        )
        .unwrap_err();
        assert!(failed.message.contains("not open"), "{}", failed.message);
        assert_eq!(
            dispatch(&runtime, "source.close", &json!({"stream": "s1"})).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn open_adds_duration_and_chapters_only_when_features_are_listed() {
        let audio = range_audio_server(AUDIO.to_vec());
        let media_url = audio.url("/ep.mp3");
        let extra = r#"<psc:chapters><psc:chapter start="00:00:01" title="Intro"/><psc:chapter start="00:00:30" title="Body"/><psc:chapter start="00:00:10" title=""/></psc:chapters>"#;
        let xml = feed_with_media(&media_url, AUDIO.len() as u64, extra);
        let feed_server = TestServer::start(move |_| response("200 OK", &[], &xml));
        let feed_url = feed_server.url("/feed.xml");
        let dir = TempDir::new();
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(
            &dir.0,
            json!(["open-duration", "chapters"]),
            json!({}),
        );

        let opened = open_track(&runtime, &feed_url);
        assert_eq!(opened["duration_ms"], 120_000);
        assert_eq!(
            opened["chapters"],
            json!([
                {"start_ms": 1000, "title": "Intro"},
                {"start_ms": 30000, "title": "Body"}
            ])
        );
        // A blank chapter title is dropped, not sent as an empty title.
        assert_eq!(opened["chapters"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn open_refreshes_the_feed_once_when_the_enclosure_is_gone() {
        let audio = TestServer::start(|req| match req.target.as_str() {
            "/old.mp3" => response("404 Not Found", &[], ""),
            "/new.mp3" => {
                let data = AUDIO.to_vec();
                let range = req.headers.get("range").cloned().unwrap_or_default();
                let start = range
                    .strip_prefix("bytes=")
                    .and_then(|r| r.split_once('-'))
                    .and_then(|(a, b)| Some((a.parse::<usize>().ok()?, b.parse::<usize>().ok()?)))
                    .unwrap_or((0, 15));
                let end = start.1.min(data.len() - 1);
                let slice = &data[start.0..=end];
                let mut out = format!(
                    "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {}-{end}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    start.0,
                    data.len(),
                    slice.len()
                )
                .into_bytes();
                out.extend_from_slice(slice);
                out
            }
            _ => response("404 Not Found", &[], ""),
        });
        let old_url = audio.url("/old.mp3");
        let new_url = audio.url("/new.mp3");
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let first_xml = feed_with_media(&old_url, AUDIO.len() as u64, "");
        let second_xml = feed_with_media(&new_url, AUDIO.len() as u64, "");
        let feed_calls = std::sync::Arc::clone(&calls);
        let feed_server = TestServer::start(move |_| {
            let n = feed_calls.fetch_add(1, Ordering::Relaxed);
            let body = if n == 0 { &first_xml } else { &second_xml };
            response("200 OK", &[], body)
        });
        let feed_url = feed_server.url("/feed.xml");
        let dir = TempDir::new();
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(&dir.0, json!([]), json!({}));

        let opened = open_track(&runtime, &feed_url);
        assert_eq!(opened["seekable"], true);
        assert_eq!(opened["length"], 16);
        assert_eq!(calls.load(Ordering::Relaxed), 2);

        let data = dispatch(
            &runtime,
            "source.read",
            &json!({"stream": opened["stream"], "offset": 0, "len": 4}),
        )
        .unwrap();
        assert_eq!(data["data"], wire::base64_encode(b"abcd"));

        let state = runtime.lock().unwrap();
        let row = state
            .store
            .as_ref()
            .unwrap()
            .episode_by_key(&keys::episode_key(&feed_url, "ep-1"))
            .unwrap()
            .unwrap();
        assert_eq!(row.enclosure_url.as_deref(), Some(new_url.as_str()));
    }

    #[test]
    fn open_without_range_support_is_not_seekable_and_learns_the_length() {
        let audio = TestServer::start(|_| response("200 OK", &[], "abcd"));
        let media_url = audio.url("/ep.mp3");
        let xml = feed_with_media(&media_url, 0, "");
        let feed_server = TestServer::start(move |_| response("200 OK", &[], &xml));
        let feed_url = feed_server.url("/feed.xml");
        let dir = TempDir::new();
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(&dir.0, json!([]), json!({}));

        let opened = open_track(&runtime, &feed_url);
        assert_eq!(opened["seekable"], false);
        assert_eq!(opened["length"], 4);

        let first = dispatch(
            &runtime,
            "source.read",
            &json!({"stream": "s1", "offset": 0, "len": 4}),
        )
        .unwrap();
        assert_eq!(first["data"], wire::base64_encode(b"abcd"));

        let later = dispatch(
            &runtime,
            "source.read",
            &json!({"stream": "s1", "offset": 2, "len": 2}),
        )
        .unwrap_err();
        assert!(later.message.contains("ignored the byte range"), "{}", later.message);

        let state = runtime.lock().unwrap();
        let row = state
            .store
            .as_ref()
            .unwrap()
            .episode_by_key(&keys::episode_key(&feed_url, "ep-1"))
            .unwrap()
            .unwrap();
        assert_eq!(row.length, Some(4));
    }

    #[test]
    fn open_and_read_reject_bad_input() {
        let dir = TempDir::new();
        let runtime = ready(&dir.0, json!([]), json!({}));

        let bad_key = dispatch(&runtime, "source.open", &json!({"key": "nope"})).unwrap_err();
        assert_eq!(bad_key.code, wire::INVALID_PARAMS);
        let unknown = dispatch(
            &runtime,
            "source.open",
            &json!({"key": "ep:aaaaaaaaaaaaaaaaaaaaaaaa:bbbbbbbbbbbbbbbbbbbbbbbb"}),
        )
        .unwrap_err();
        assert_eq!(unknown.code, wire::FAILURE);
        assert!(unknown.message.contains("Unknown track key"), "{}", unknown.message);

        let missing = dispatch(&runtime, "source.read", &json!({"stream": "s9"})).unwrap_err();
        assert_eq!(missing.code, wire::FAILURE);
        assert!(missing.message.contains("not open"), "{}", missing.message);

        let no_stream = dispatch(&runtime, "source.read", &json!({})).unwrap_err();
        assert_eq!(no_stream.code, wire::INVALID_PARAMS);

        assert_eq!(
            dispatch(&runtime, "source.close", &json!({})).unwrap(),
            Value::Null
        );
    }
}
