//! Method handlers and process state.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};

use crate::directory::{self, DirectoryShow};
use crate::feed::{self, ParseOptions};
use crate::http::{self, HttpClient, RequestOptions};
use crate::jobs::{self, Jobs};
use crate::keys;
use crate::refresh::{FeedRefresher, RefreshSource};
use crate::store::{self, EpisodeRow, ShowSummary, Store, StoreError, now_unix};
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
const CHARTS_TTL_SECS: i64 = 3600;
const DIRECTORY_TIMEOUT: Duration = Duration::from_secs(6);
const SEARCH_TIMEOUT: Duration = Duration::from_secs(9);
const COVER_TIMEOUT: Duration = Duration::from_secs(8);
const COVER_MAX_BYTES: usize = 700 * 1024;
const LOCAL_SEARCH_LIMIT: usize = 2000;

/// Directory endpoints. Tests point these at a local server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectoryEndpoints {
    pub itunes: String,
    pub charts: String,
}

impl Default for DirectoryEndpoints {
    fn default() -> Self {
        Self {
            itunes: "https://itunes.apple.com".to_string(),
            charts: "https://rss.marketingtools.apple.com".to_string(),
        }
    }
}

const EMPTY_SUBSCRIPTIONS_NOTICE: &str = "No subscriptions yet. Subscribe from a show, or use Add Podcast by RSS URL. Turn on Keep in the Library to copy episodes into the library.";
const CACHED_EPISODES_NOTICE: &str = "Could not refresh this feed. Showing cached episodes.";
const DIRECTORY_FAILED_NOTICE: &str = "Could not reach the podcast directory. Try again later.";
const NO_AUDIO_NOTICE: &str = "This show lists episodes, but none have audio this player can play.";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub country: String,
    pub max_episodes: u32,
    pub include_trailers: bool,
    pub download_dir: Option<PathBuf>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            country: DEFAULT_COUNTRY.to_string(),
            max_episodes: DEFAULT_MAX_EPISODES,
            include_trailers: false,
            download_dir: None,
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
    pub directory: DirectoryEndpoints,
    pub jobs: Arc<Jobs>,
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
            directory: DirectoryEndpoints::default(),
            jobs: Arc::new(Jobs::new()),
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
    data_dir: PathBuf,
    store: Arc<Store>,
    refresher: Arc<FeedRefresher>,
    http: HttpClient,
    streams: Arc<Mutex<StreamRegistry>>,
    directory: DirectoryEndpoints,
    jobs: Arc<Jobs>,
}

impl State {
    /// `download_dir` resolved against `data_dir`; `None` means the default.
    fn download_dir(&self) -> Option<PathBuf> {
        resolve_download_dir(self.config.download_dir.as_deref(), &self.data_dir)
    }
}

fn resolve_download_dir(raw: Option<&Path>, data_dir: &Path) -> Option<PathBuf> {
    raw.map(|dir| {
        if dir.is_absolute() {
            dir.to_path_buf()
        } else {
            data_dir.join(dir)
        }
    })
}

fn snapshot(runtime: &Mutex<Runtime>) -> Result<State, RpcFailure> {
    let guard = runtime.lock().unwrap_or_else(|e| e.into_inner());
    if !guard.ready {
        return Err(RpcFailure::failure(
            "Plugin is not ready; hello was not called",
        ));
    }
    let store = guard
        .store
        .clone()
        .ok_or_else(|| RpcFailure::failure("Plugin store is not open"))?;
    let data_dir = guard
        .data_dir
        .clone()
        .ok_or_else(|| RpcFailure::failure("Plugin data directory is not set"))?;
    Ok(State {
        features: guard.features.clone(),
        config: guard.config.clone(),
        data_dir,
        store,
        refresher: Arc::clone(&guard.refresher),
        http: guard.http.clone(),
        streams: Arc::clone(&guard.streams),
        directory: guard.directory.clone(),
        jobs: Arc::clone(&guard.jobs),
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

fn resolve_download_config(config: &Value) -> Option<PathBuf> {
    config
        .get("download_dir")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from)
}

pub fn parse_config(config: &Value, locale: &str) -> Config {
    Config {
        country: resolve_country(config, locale),
        max_episodes: resolve_max_episodes(config),
        include_trailers: resolve_include_trailers(config),
        download_dir: resolve_download_config(config),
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
    let _ = store.prune_stale_episodes();
    let parsed_config = parse_config(&config, &locale);
    let download_dir = resolve_download_dir(parsed_config.download_dir.as_deref(), &data_dir);
    jobs::clean_stale_temps(&jobs::download_root(&data_dir, download_dir.as_deref()));

    runtime.features = Features::from_value(object.get("features"));
    runtime.config = parsed_config;
    runtime.locale = locale;
    runtime.platform = platform;
    runtime.data_dir = Some(data_dir);
    runtime.store = Some(Arc::new(store));
    runtime.refresher = Arc::new(FeedRefresher::new());
    runtime.http = HttpClient::new();
    runtime.streams = Arc::new(Mutex::new(StreamRegistry::default()));
    runtime.directory = DirectoryEndpoints::default();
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
    let flags = include_flags.then(|| episode_flags(row));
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
            published: include_published
                .then_some(row.published.as_deref())
                .flatten(),
            go_to_album: Some(show_album_body(state, show)),
            flags,
        },
    )
}

/// Flags for one episode row: `downloaded` only when the file is on disk.
fn episode_flags(row: &EpisodeRow) -> Vec<String> {
    let downloaded = row
        .downloaded_path
        .as_deref()
        .filter(|path| !path.is_empty())
        .is_some_and(|path| Path::new(path).is_file());
    if downloaded {
        vec!["downloaded".to_string()]
    } else {
        Vec::new()
    }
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

fn directory_show_node(state: &State, show: &DirectoryShow, subscribed: bool) -> Value {
    let id = keys::show_id(&show.feed_url);
    let flags: Vec<&str> = if subscribed {
        vec!["subscribed"]
    } else {
        Vec::new()
    };
    wire::node_entry(
        &state.features,
        &id,
        &show.title,
        &show.author,
        true,
        Some("album"),
        Some(&id),
        Some(&flags),
        false,
    )
}

fn cache_directory_show(state: &State, show: &DirectoryShow) -> Result<(), RpcFailure> {
    state
        .store
        .cache_show(
            &show.feed_url,
            &show.title,
            &show.author,
            &show.artwork,
            &show.genre,
            show.link.as_deref(),
            show.episode_count,
        )
        .map_err(storage)
}

/// Charts for the configured country, using the SQLite cache while fresh.
/// A failed fetch falls back to a stale cache when one exists.
fn load_charts(state: &State) -> Result<Vec<DirectoryShow>, RpcFailure> {
    let country = state.config.country.as_str();
    let cached = state.store.charts(country).map_err(storage)?;
    if let Some((fetched_at, json)) = &cached
        && now_unix().saturating_sub(*fetched_at) < CHARTS_TTL_SECS
        && let Some(shows) = directory::charts_from_json(json)
    {
        return Ok(shows);
    }
    match directory::apple_top_charts(
        &state.http,
        &state.directory.itunes,
        &state.directory.charts,
        country,
        DIRECTORY_TIMEOUT,
    ) {
        Ok(shows) => {
            for show in &shows {
                let _ = cache_directory_show(state, show);
            }
            let json = directory::charts_to_json(&shows);
            let _ = state.store.put_charts(country, now_unix(), &json);
            Ok(shows)
        }
        Err(error) => {
            if let Some((_, json)) = cached
                && let Some(shows) = directory::charts_from_json(&json)
            {
                return Ok(shows);
            }
            Err(RpcFailure::failure(error))
        }
    }
}

fn browse_roots(state: &State) -> Value {
    let entries = vec![
        wire::node_entry(
            &state.features,
            "home",
            "Home",
            "Top charts & subscriptions",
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
        wire::node_entry(
            &state.features,
            "downloads",
            "Downloads",
            "Downloaded episodes",
            false,
            Some("folder"),
            None,
            None,
            false,
        ),
        wire::node_entry(
            &state.features,
            "charts",
            "Top Charts",
            &format!("Top shows in {}", state.config.country.to_ascii_uppercase()),
            false,
            Some("folder"),
            None,
            None,
            false,
        ),
        wire::node_entry(
            &state.features,
            "categories",
            "Categories",
            "Browse by genre",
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
    let sub_nodes: Vec<Value> = subs
        .iter()
        .take(HOME_SHELF)
        .map(|show| show_node(state, show, true))
        .collect();
    let mut entries = wire::section(&state.features, "Subscribed Podcasts", sub_nodes, true);

    // A slow or failed charts call drops the shelf; subscriptions stay.
    if let Ok(shows) = load_charts(state) {
        let top_nodes: Vec<Value> = shows
            .iter()
            .take(HOME_SHELF)
            .map(|show| {
                let subscribed = state.store.is_subscribed(&show.feed_url).unwrap_or(false);
                directory_show_node(state, show, subscribed)
            })
            .collect();
        let heading = format!("Top Charts ({})", state.config.country.to_ascii_uppercase());
        entries.extend(wire::section(&state.features, &heading, top_nodes, true));
    }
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

fn browse_charts(state: &State) -> Result<Value, RpcFailure> {
    let shows = match load_charts(state) {
        Ok(shows) => shows,
        Err(_) => {
            return Ok(wire::page(
                &state.features,
                Vec::new(),
                None,
                Some(("info", DIRECTORY_FAILED_NOTICE)),
                &[],
                None,
                &[],
            ));
        }
    };
    let entries: Vec<Value> = shows
        .iter()
        .map(|show| {
            let subscribed = state.store.is_subscribed(&show.feed_url).unwrap_or(false);
            directory_show_node(state, show, subscribed)
        })
        .collect();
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

fn browse_categories(state: &State) -> Value {
    let entries: Vec<Value> = directory::GENRES
        .iter()
        .map(|(id, name)| {
            let node_id = format!("genre:{id}:{name}");
            wire::node_entry(
                &state.features,
                &node_id,
                name,
                "Category",
                false,
                Some("folder"),
                None,
                None,
                false,
            )
        })
        .collect();
    wire::page(&state.features, entries, None, None, &[], None, &[])
}

fn browse_genre(state: &State, rest: &str) -> Result<Value, RpcFailure> {
    let (genre_id, genre_name) = rest
        .split_once(':')
        .ok_or_else(|| RpcFailure::invalid_params(format!("Unknown node: genre:{rest}")))?;
    let shows = match directory::apple_search(
        &state.http,
        &state.directory.itunes,
        genre_name,
        Some(genre_id),
        DIRECTORY_TIMEOUT,
    ) {
        Ok(shows) => shows,
        Err(_) => {
            return Ok(wire::page(
                &state.features,
                Vec::new(),
                None,
                Some(("info", DIRECTORY_FAILED_NOTICE)),
                &[],
                None,
                &[],
            ));
        }
    };
    let entries: Vec<Value> = shows
        .iter()
        .map(|show| {
            let _ = cache_directory_show(state, show);
            let subscribed = state.store.is_subscribed(&show.feed_url).unwrap_or(false);
            directory_show_node(state, show, subscribed)
        })
        .collect();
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
    let entries: Vec<Value> = subs
        .iter()
        .map(|show| show_node(state, show, true))
        .collect();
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

fn browse_downloads(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let rows: Vec<EpisodeRow> = state
        .store
        .downloaded_episodes()
        .map_err(storage)?
        .into_iter()
        .filter(|row| {
            row.downloaded_path
                .as_deref()
                .is_some_and(|path| !path.is_empty() && Path::new(path).is_file())
        })
        .collect();

    let offset = parse_cursor(params.get("cursor"))?;
    let total = rows.len();
    let cursor = if offset + SHOW_PAGE_SIZE < total {
        Some((offset + SHOW_PAGE_SIZE).to_string())
    } else {
        None
    };
    let page_rows: &[EpisodeRow] = if offset >= total {
        &[]
    } else {
        &rows[offset..total.min(offset + SHOW_PAGE_SIZE)]
    };
    let mut entries = Vec::with_capacity(page_rows.len());
    for row in page_rows {
        let show = state
            .store
            .show_by_key(&row.show_key)
            .map_err(storage)?
            .unwrap_or_else(|| ShowSummary {
                feed_url: String::new(),
                title: row.album.clone(),
                author: row.artist.clone(),
                artwork: String::new(),
                genre: row.genre.clone(),
            });
        entries.push(json!({
            "track": track_value(state, row, &show, true, true)
        }));
    }
    let fields: &[(&str, &str, &str)] = &[("published", "Published", "date")];
    Ok(wire::page(
        &state.features,
        entries,
        cursor,
        None,
        &[],
        None,
        fields,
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
    let refresh = state.refresher.refresh(
        &state.store,
        &feed_url,
        false,
        BROWSE_FEED_TIMEOUT,
        &options,
    );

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
    if let Ok(result) = &refresh
        && result.feed.item_count > 0
        && result.feed.episodes.is_empty()
    {
        notice = Some(("info", NO_AUDIO_NOTICE));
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
            return Err(RpcFailure::invalid_params(format!("Unknown view: {other}")));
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
        Some("downloads") => browse_downloads(state, params),
        Some("charts") => browse_charts(state),
        Some("categories") => Ok(browse_categories(state)),
        Some(id) if id.starts_with("genre:") => browse_genre(state, &id[6..]),
        Some(id) => {
            if let Some(show_key) = keys::show_key_of_id(id) {
                browse_show(state, show_key, params)
            } else {
                Err(RpcFailure::invalid_params(format!("Unknown node: {id}")))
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

    // A downloaded file plays without the network when its size matches.
    if let Some(downloaded) = row
        .downloaded_path
        .as_deref()
        .filter(|path| !path.is_empty())
    {
        let path = PathBuf::from(downloaded);
        if let Ok(meta) = std::fs::metadata(&path)
            && meta.is_file()
        {
            let size = meta.len();
            let stored_length = row.length.filter(|len| *len > 0).map(|len| len as u64);
            let length_ok = match stored_length {
                Some(length) => size == length,
                None => size > 0,
            };
            if length_ok {
                let chapters = stream::chapters_from_json(row.chapters.as_deref());
                let instance =
                    stream::StreamInstance::file(path.clone(), Some(size), chapters.clone());
                let stream_id = state
                    .streams
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(instance);
                return Ok(open_answer(
                    state,
                    stream_id,
                    stream::hint_for_url(&path.to_string_lossy()),
                    Some(size),
                    true,
                    &chapters,
                    row.duration_ms,
                ));
            }
        }
        // Missing, empty or wrong-sized file: fall back to the network.
        let _ = state.store.set_episode_downloaded(key, None);
    }

    let mut url = match row.enclosure_url.as_deref().map(str::trim) {
        Some(url) if !url.is_empty() => url.to_string(),
        _ => {
            return Err(RpcFailure::failure(format!(
                "Episode has no audio URL: {key}"
            )));
        }
    };

    // Fetch Podcast 2.0 chapter JSON beside the range probe, inside its 4 s
    // budget. A failed fetch still opens the audio.
    let chapter_url = row
        .chapters_url
        .clone()
        .filter(|url| http::check_http_url(url).is_ok())
        .filter(|_| stream::chapters_from_json(row.chapters.as_deref()).is_empty());
    let (probe_result, fetched_chapters) = std::thread::scope(|scope| {
        let chapter_handle = if state.features.has("chapters") {
            chapter_url
                .map(|target| scope.spawn(move || fetch_podcast_chapters(&state.http, &target)))
        } else {
            None
        };

        // Probe the enclosure. A dead URL or 401/403/404 refreshes the feed
        // once, then the probe runs again on the stored URL.
        let probe_result = (|| -> Result<stream::Probe, RpcFailure> {
            match stream::probe(&state.http, &url) {
                stream::ProbeOutcome::Ready(probe) => Ok(probe),
                stream::ProbeOutcome::Fatal(message) => Err(RpcFailure::failure(message)),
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
                    let old_length = row.length.filter(|len| *len > 0).map(|len| len as u64);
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
                        stream::ProbeOutcome::Ready(probe) => {
                            let stored = row.length.filter(|len| *len > 0).map(|len| len as u64);
                            let new_length = stored.or(probe.length);
                            if let (Some(old), Some(new)) = (old_length, new_length)
                                && old != new
                            {
                                if stored.is_none() {
                                    let _ = state.store.set_episode_length(key, new as i64);
                                }
                                return Err(RpcFailure::failure(format!(
                                    "Episode audio changed length ({old} -> {new} bytes); open again to play the new file"
                                )));
                            }
                            Ok(probe)
                        }
                        stream::ProbeOutcome::Retry(message)
                        | stream::ProbeOutcome::Fatal(message) => Err(RpcFailure::failure(
                            format!("Audio URL failed after feed refresh: {message}"),
                        )),
                    }
                }
            }
        })();
        let fetched = chapter_handle
            .and_then(|handle| handle.join().ok())
            .flatten();
        (probe_result, fetched)
    });
    let probe = probe_result?;

    let stored_length = row.length.filter(|len| *len > 0).map(|len| len as u64);
    let length = stored_length.or(probe.length);
    if stored_length.is_none()
        && let Some(probe_length) = probe.length
        && probe_length > 0
    {
        // Keep the learned size for the next open.
        let _ = state.store.set_episode_length(key, probe_length as i64);
    }
    let mut chapters = stream::chapters_from_json(row.chapters.as_deref());
    if chapters.is_empty()
        && let Some(fetched) = fetched_chapters
        && !fetched.is_empty()
    {
        let _ = state
            .store
            .set_episode_chapters(key, &stream::chapters_to_json(&fetched));
        chapters = fetched;
    }
    let instance =
        stream::StreamInstance::new(url.clone(), length, probe.seekable, chapters.clone());
    let stream_id = state
        .streams
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(instance);

    Ok(open_answer(
        state,
        stream_id,
        stream::hint_for_url(&url),
        length,
        probe.seekable,
        &chapters,
        row.duration_ms,
    ))
}

/// Build the `source.open` answer, with optional parts only when listed.
fn open_answer(
    state: &State,
    stream_id: String,
    hint: &str,
    length: Option<u64>,
    seekable: bool,
    chapters: &[feed::Chapter],
    duration_ms: i64,
) -> Value {
    let mut result = json!({
        "stream": stream_id,
        "hint": hint,
        "length": length,
        "seekable": seekable,
        "live": false,
        "buffer": "ahead",
    });
    if state.features.has("open-duration") {
        result["duration_ms"] = json!(duration_ms.max(0) as u64);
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
    result
}

const CHAPTERS_TIMEOUT: Duration = Duration::from_secs(4);
const CHAPTERS_MAX_BYTES: usize = 2 * 1024 * 1024;
const MAX_LYRICS: usize = 256 * 1024;

/// Fetch and parse a Podcasting 2.0 chapter JSON URL. `None` on any failure.
fn fetch_podcast_chapters(http: &HttpClient, url: &str) -> Option<Vec<feed::Chapter>> {
    let options = RequestOptions {
        timeout: CHAPTERS_TIMEOUT,
        max_body: CHAPTERS_MAX_BYTES,
        ..RequestOptions::default()
    };
    let response = http.get(url, &options).ok()?;
    if response.status != 200 {
        return None;
    }
    let body = String::from_utf8_lossy(&response.body);
    Some(stream::chapters_from_podcast_json(&body))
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

// ---------------------------------------------------------------------------
// Search

fn summary_from_feed(feed_url: &str, feed: &feed::ParsedFeed) -> ShowSummary {
    ShowSummary {
        feed_url: feed_url.to_string(),
        title: feed.title.clone(),
        author: feed.author.clone(),
        artwork: feed.artwork.clone(),
        genre: feed.genre.clone(),
    }
}

/// Resolve an http(s) URL into a cached show: direct feed, HTML alternate
/// link, or an Apple Podcasts show page.
fn resolve_url_show(state: &State, raw_url: &str, depth: usize) -> Result<ShowSummary, RpcFailure> {
    let url = raw_url.trim();
    http::check_http_url(url)
        .map_err(|error| RpcFailure::failure(format!("Cannot parse feed URL: {error}")))?;

    if let Some(collection_id) = directory::apple_show_id(url) {
        let show = directory::apple_lookup(
            &state.http,
            &state.directory.itunes,
            &collection_id,
            SEARCH_TIMEOUT,
        )
        .map_err(|error| {
            RpcFailure::failure(format!("Cannot resolve Apple Podcasts URL: {error}"))
        })?
        .ok_or_else(|| RpcFailure::failure("Apple Podcasts show not found"))?;
        cache_directory_show(state, &show)?;
        return Ok(ShowSummary {
            feed_url: show.feed_url,
            title: show.title,
            author: show.author,
            artwork: show.artwork,
            genre: show.genre,
        });
    }

    if let Some((feed_url, _key)) = state.store.find_show_by_url(url).map_err(storage)? {
        let known = state
            .store
            .show_by_key(&keys::show_key(&feed_url))
            .map_err(storage)?;
        return Ok(known.unwrap_or_else(|| ShowSummary {
            feed_url,
            title: String::new(),
            author: String::new(),
            artwork: String::new(),
            genre: String::new(),
        }));
    }

    let request = RequestOptions {
        timeout: SEARCH_TIMEOUT,
        max_body: feed::MAX_FEED_BODY,
        ..RequestOptions::default()
    };
    let response = state
        .http
        .get(url, &request)
        .map_err(|error| RpcFailure::failure(format!("Cannot parse feed URL: {error}")))?;
    if response.status != 200 {
        return Err(RpcFailure::failure(format!(
            "Cannot parse feed URL: HTTP {}",
            response.status
        )));
    }

    // A redirect may land on a show already stored under its original URL.
    if response.final_url != url
        && let Some((feed_url, _key)) = state
            .store
            .find_show_by_url(&response.final_url)
            .map_err(storage)?
    {
        let known = state
            .store
            .show_by_key(&keys::show_key(&feed_url))
            .map_err(storage)?;
        if let Some(known) = known {
            return Ok(known);
        }
    }

    if directory::looks_like_html(response.content_type.as_deref(), &response.body) {
        if depth > 0 {
            return Err(RpcFailure::failure(
                "Cannot parse feed URL: HTML page did not point to a feed",
            ));
        }
        let html = String::from_utf8_lossy(&response.body);
        let alternate =
            directory::html_alternate_feed(&html, &response.final_url).ok_or_else(|| {
                RpcFailure::failure("Cannot parse feed URL: page has no RSS alternate link")
            })?;
        return resolve_url_show(state, &alternate, depth + 1);
    }

    let options = state.config.parse_options();
    let parsed =
        feed::parse_feed_bytes(&response.body, response.charset().as_deref(), url, &options)
            .map_err(|error| RpcFailure::failure(format!("Cannot parse feed URL: {error}")))?;

    // A feed with the same podcast:guid as a known show is that show.
    if let Some(guid) = parsed.podcast_guid.as_deref()
        && let Some((existing_url, _key)) = state
            .store
            .find_show_by_podcast_guid(guid)
            .map_err(storage)?
        && let Some(known) = state
            .store
            .show_by_key(&keys::show_key(&existing_url))
            .map_err(storage)?
    {
        return Ok(known);
    }

    let feed_url = url.to_string();
    let current_url = parsed
        .new_feed_url
        .as_deref()
        .filter(|candidate| http::check_http_url(candidate).is_ok())
        .map(str::to_string)
        .or_else(|| {
            (response.final_url != feed_url && http::check_http_url(&response.final_url).is_ok())
                .then(|| response.final_url.clone())
        });
    state
        .store
        .put_feed_cache(
            &feed_url,
            response.etag.as_deref(),
            response.last_modified.as_deref(),
            &response.body,
            now_unix(),
        )
        .map_err(storage)?;
    state
        .store
        .save_feed(&feed_url, &parsed, current_url.as_deref())
        .map_err(storage)?;
    Ok(summary_from_feed(&feed_url, &parsed))
}

/// Search criteria from the host: each term must hold. Missing keys mean no
/// constraint. Terms are folded for case-insensitive compare.
#[derive(Debug, Default)]
struct SearchCriteria {
    artist: Vec<String>,
    title: Vec<String>,
    album: Vec<String>,
    phrases: Vec<String>,
}

impl SearchCriteria {
    fn parse(params: &Value) -> Self {
        let Some(value) = params.get("criteria").filter(|value| value.is_object()) else {
            return Self::default();
        };
        let terms = |key: &str| -> Vec<String> {
            value
                .get(key)
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::trim)
                        .filter(|term| !term.is_empty())
                        .map(store::fold_text)
                        .collect()
                })
                .unwrap_or_default()
        };
        Self {
            artist: terms("artist"),
            title: terms("title"),
            album: terms("album"),
            phrases: terms("phrases"),
        }
    }

    fn episode_matches(&self, row: &EpisodeRow) -> bool {
        let title = store::fold_text(&row.title);
        let artist = store::fold_text(&row.artist);
        let album = store::fold_text(&row.album);
        self.title.iter().all(|term| title.contains(term))
            && self.artist.iter().all(|term| artist.contains(term))
            && self.album.iter().all(|term| album.contains(term))
            && self
                .phrases
                .iter()
                .all(|term| title.contains(term) || artist.contains(term) || album.contains(term))
    }

    fn show_matches(&self, title: &str, author: &str) -> bool {
        if !self.title.is_empty() {
            return false;
        }
        let title = store::fold_text(title);
        let author = store::fold_text(author);
        self.album.iter().all(|term| title.contains(term))
            && self.artist.iter().all(|term| author.contains(term))
            && self
                .phrases
                .iter()
                .all(|term| title.contains(term) || author.contains(term))
    }
}

fn search(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let query = params
        .get("query")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    if query.is_empty() {
        return Ok(wire::page(
            &state.features,
            Vec::new(),
            None,
            None,
            &[],
            None,
            &[],
        ));
    }

    if query.starts_with("http://") || query.starts_with("https://") {
        let show = resolve_url_show(state, query, 0)?;
        let subscribed = state.store.is_subscribed(&show.feed_url).unwrap_or(false);
        let node = show_node(state, &show, subscribed);
        return Ok(wire::page(
            &state.features,
            vec![node],
            None,
            None,
            &[],
            None,
            &[],
        ));
    }

    let view = match params.get("view").and_then(Value::as_str) {
        None | Some("all") => "all",
        Some("shows") => "shows",
        Some("episodes") => "episodes",
        Some(other) => {
            return Err(RpcFailure::invalid_params(format!("Unknown view: {other}")));
        }
    };
    let criteria = SearchCriteria::parse(params);
    let terms: Vec<String> = query.split_whitespace().map(str::to_string).collect();

    // Run the local index query and the Apple directory call together.
    let want_local = view != "shows";
    let want_directory = view != "episodes" && criteria.title.is_empty();
    let (local_result, directory_result) = std::thread::scope(|scope| {
        let directory_handle = want_directory.then(|| {
            let http = state.http.clone();
            let itunes = state.directory.itunes.clone();
            let query = query.to_string();
            scope.spawn(move || {
                directory::apple_search(&http, &itunes, &query, None, SEARCH_TIMEOUT)
            })
        });
        let local_result = if want_local {
            state
                .store
                .search_episodes(&terms, LOCAL_SEARCH_LIMIT)
                .map_err(storage)
        } else {
            Ok(Vec::new())
        };
        let directory_result = directory_handle.map(|handle| {
            handle
                .join()
                .unwrap_or_else(|_| Err("request failed".to_string()))
        });
        (local_result, directory_result)
    });
    let rows = local_result?;

    let mut entries: Vec<Value> = Vec::new();
    let mut shows: HashMap<String, ShowSummary> = HashMap::new();
    for row in rows {
        if !criteria.episode_matches(&row) {
            continue;
        }
        let show = match shows.get(&row.show_key) {
            Some(show) => show.clone(),
            None => {
                let found = state
                    .store
                    .show_by_key(&row.show_key)
                    .map_err(storage)?
                    .unwrap_or_else(|| ShowSummary {
                        feed_url: String::new(),
                        title: row.album.clone(),
                        author: row.artist.clone(),
                        artwork: String::new(),
                        genre: row.genre.clone(),
                    });
                shows.insert(row.show_key.clone(), found.clone());
                found
            }
        };
        entries.push(json!({
            "track": track_value(state, &row, &show, true, true)
        }));
    }

    let mut notice: Option<(&str, &str)> = None;
    if let Some(result) = directory_result {
        match result {
            Ok(shows) => {
                for show in &shows {
                    if !criteria.show_matches(&show.title, &show.author) {
                        continue;
                    }
                    let _ = cache_directory_show(state, show);
                    let subscribed = state.store.is_subscribed(&show.feed_url).unwrap_or(false);
                    entries.push(directory_show_node(state, show, subscribed));
                }
            }
            Err(_) => notice = Some(("info", DIRECTORY_FAILED_NOTICE)),
        }
    }

    let offset = parse_cursor(params.get("cursor"))?;
    let total = entries.len();
    let cursor = if offset + wire::PAGE_SIZE < total {
        Some((offset + wire::PAGE_SIZE).to_string())
    } else {
        None
    };
    let page_entries: Vec<Value> = if offset >= total {
        Vec::new()
    } else {
        entries[offset..total.min(offset + wire::PAGE_SIZE)].to_vec()
    };
    let views: &[(&str, &str)] = &[("all", "All"), ("shows", "Shows"), ("episodes", "Episodes")];
    let fields: &[(&str, &str, &str)] = &[("published", "Published", "date")];
    Ok(wire::page(
        &state.features,
        page_entries,
        cursor,
        notice,
        views,
        Some(view),
        fields,
    ))
}

// ---------------------------------------------------------------------------
// Cover and link

fn image_mime(data: &[u8]) -> Option<&'static str> {
    if data.starts_with(&[0xFF, 0xD8]) {
        return Some("image/jpeg");
    }
    if data.starts_with(&[0x89, b'P', b'N', b'G']) {
        return Some("image/png");
    }
    if data.starts_with(b"GIF") {
        return Some("image/gif");
    }
    if data.len() >= 12 && data.starts_with(b"RIFF") && &data[8..12] == b"WEBP" {
        return Some("image/webp");
    }
    None
}

fn cover_url(state: &State, key: &str) -> Result<Option<String>, RpcFailure> {
    if let Some(show_key) = keys::show_key_of_id(key) {
        let artwork = state
            .store
            .show_by_key(show_key)
            .map_err(storage)?
            .map(|show| show.artwork)
            .unwrap_or_default();
        return Ok((!artwork.is_empty()).then_some(artwork));
    }
    if key.starts_with(keys::EPISODE_PREFIX) {
        if let Some(row) = state.store.episode_by_key(key).map_err(storage)? {
            if let Some(art) = row.art_url.filter(|url| !url.is_empty()) {
                return Ok(Some(art));
            }
            let artwork = state
                .store
                .show_by_key(&row.show_key)
                .map_err(storage)?
                .map(|show| show.artwork)
                .unwrap_or_default();
            return Ok((!artwork.is_empty()).then_some(artwork));
        }
        return Ok(None);
    }
    if key.starts_with("http://") || key.starts_with("https://") {
        return Ok(Some(key.to_string()));
    }
    Ok(None)
}

fn cover(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let Some(key) = params.get("key").and_then(Value::as_str) else {
        return Ok(Value::Null);
    };
    let Some(url) = cover_url(state, key)? else {
        return Ok(Value::Null);
    };
    let options = RequestOptions {
        timeout: COVER_TIMEOUT,
        max_body: COVER_MAX_BYTES + 1,
        ..RequestOptions::default()
    };
    let Ok(response) = state.http.get(&url, &options) else {
        return Ok(Value::Null);
    };
    if response.status != 200 || response.body.len() > COVER_MAX_BYTES {
        return Ok(Value::Null);
    }
    let Some(mime) = image_mime(&response.body) else {
        return Ok(Value::Null);
    };
    Ok(json!({
        "mime": mime,
        "data": wire::base64_encode(&response.body),
    }))
}

fn valid_web_link(url: &str) -> Option<String> {
    let trimmed = url.trim();
    http::check_http_url(trimmed)
        .ok()
        .map(|_| trimmed.to_string())
}

fn link(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let Some(item) = params.get("item").and_then(Value::as_str) else {
        return Ok(Value::Null);
    };
    if item.starts_with(keys::EPISODE_PREFIX) {
        let Some(row) = state.store.episode_by_key(item).map_err(storage)? else {
            return Ok(Value::Null);
        };
        let page = row.page_url.as_deref().and_then(valid_web_link);
        let guid = row.guid.as_deref().and_then(valid_web_link);
        return Ok(page
            .or(guid)
            .map(|url| json!({ "url": url }))
            .unwrap_or(Value::Null));
    }
    if let Some(show_key) = keys::show_key_of_id(item) {
        let found = state
            .store
            .show_link(show_key)
            .map_err(storage)?
            .and_then(|url| valid_web_link(&url));
        return Ok(found
            .map(|url| json!({ "url": url }))
            .unwrap_or(Value::Null));
    }
    Ok(Value::Null)
}

// ---------------------------------------------------------------------------
// Lyrics

fn decode_entity(entity: &str) -> Option<String> {
    match entity {
        "amp" => Some("&".to_string()),
        "lt" => Some("<".to_string()),
        "gt" => Some(">".to_string()),
        "quot" => Some("\"".to_string()),
        "apos" => Some("'".to_string()),
        "nbsp" => Some(" ".to_string()),
        other => {
            let number = other
                .strip_prefix("#x")
                .or_else(|| other.strip_prefix("#X"))?;
            let code = u32::from_str_radix(number, 16).ok()?;
            char::from_u32(code).map(|c| c.to_string())
        }
    }
}

fn decode_numeric_entity(entity: &str) -> Option<String> {
    let number = entity.strip_prefix('#')?;
    let code = if let Some(hex) = number
        .strip_prefix('x')
        .or_else(|| number.strip_prefix('X'))
    {
        u32::from_str_radix(hex, 16).ok()?
    } else {
        number.parse::<u32>().ok()?
    };
    char::from_u32(code).map(|c| c.to_string())
}

/// Turn show-note HTML into plain text: block ends become blank lines,
/// `<br>` becomes a line break, tags are dropped, and common entities are
/// decoded.
fn html_to_plain(html: &str) -> String {
    let mut out = String::new();
    let mut rest = html;
    while let Some(pos) = rest.find(['<', '&']) {
        out.push_str(&rest[..pos]);
        if rest[pos..].starts_with('<') {
            let Some(end) = rest[pos..].find('>') else {
                rest = "";
                break;
            };
            let tag = rest[pos + 1..pos + end]
                .trim()
                .trim_start_matches('/')
                .trim();
            let name: String = tag
                .chars()
                .take_while(|c| !c.is_whitespace() && *c != '/')
                .collect::<String>()
                .to_ascii_lowercase();
            if name == "br" {
                out.push('\n');
            } else if matches!(
                name.as_str(),
                "p" | "div"
                    | "li"
                    | "h1"
                    | "h2"
                    | "h3"
                    | "h4"
                    | "h5"
                    | "h6"
                    | "blockquote"
                    | "section"
                    | "article"
                    | "tr"
            ) {
                out.push_str("\n\n");
            }
            rest = &rest[pos + end + 1..];
        } else {
            let Some(end) = rest[pos..].find(';').filter(|end| *end <= 12) else {
                out.push('&');
                rest = &rest[pos + 1..];
                continue;
            };
            let entity = &rest[pos + 1..pos + end];
            if let Some(text) = decode_entity(entity).or_else(|| decode_numeric_entity(entity)) {
                out.push_str(&text);
                rest = &rest[pos + end + 1..];
            } else {
                out.push('&');
                rest = &rest[pos + 1..];
            }
        }
    }
    out.push_str(rest);

    let normalized = out.replace("\r\n", "\n").replace('\r', "\n");
    let mut lines: Vec<String> = normalized
        .split('\n')
        .map(|line| line.trim_end_matches([' ', '\t']).to_string())
        .collect();
    while lines.first().is_some_and(|line| line.trim().is_empty()) {
        lines.remove(0);
    }
    while lines.last().is_some_and(|line| line.trim().is_empty()) {
        lines.pop();
    }
    let mut text = String::new();
    let mut blank_run = 0usize;
    let mut first = true;
    for line in lines {
        if line.trim().is_empty() {
            blank_run += 1;
            continue;
        }
        if !first {
            text.push_str(if blank_run > 0 { "\n\n" } else { "\n" });
        }
        blank_run = 0;
        first = false;
        text.push_str(line.trim_start_matches([' ', '\t']));
    }
    text
}

/// Cap plain text at the 256 KiB lyrics limit. `None` when blank.
fn clip_plain(plain: String) -> Option<String> {
    if plain.trim().is_empty() {
        return None;
    }
    if plain.len() <= MAX_LYRICS {
        return Some(plain);
    }
    let mut end = MAX_LYRICS;
    while !plain.is_char_boundary(end) {
        end -= 1;
    }
    Some(plain[..end].to_string())
}

/// Plain show notes, truncated to the 256 KiB lyrics cap. `None` when blank.
fn lyrics_text(summary: &str) -> Option<String> {
    clip_plain(html_to_plain(summary))
}

/// Turn a fetched transcript (plain text, HTML, WebVTT or SRT) into plain
/// text. Timing lines and cue numbers are dropped; no LRC timing is made.
fn transcript_to_plain(body: &str) -> Option<String> {
    let normalized = body.replace("\r\n", "\n").replace('\r', "\n");
    let raw = if normalized.contains("-->") {
        let mut kept = String::new();
        let mut in_note = false;
        for line in normalized.lines() {
            let trimmed = line.trim();
            if trimmed.starts_with("WEBVTT") {
                continue;
            }
            if trimmed.starts_with("NOTE") {
                in_note = true;
                continue;
            }
            if in_note {
                if trimmed.is_empty() {
                    in_note = false;
                }
                continue;
            }
            if trimmed.contains("-->") {
                continue;
            }
            if !trimmed.is_empty() && trimmed.chars().all(|c| c.is_ascii_digit()) {
                continue;
            }
            kept.push_str(line);
            kept.push('\n');
        }
        kept
    } else {
        normalized
    };
    clip_plain(html_to_plain(&raw))
}

const TRANSCRIPT_TIMEOUT: Duration = Duration::from_secs(8);
const TRANSCRIPT_MAX_BYTES: usize = 2 * 1024 * 1024;

/// Fetch a `podcast:transcript` URL and return plain text. `None` on failure.
fn fetch_podcast_transcript(http: &HttpClient, url: &str) -> Option<String> {
    if http::check_http_url(url).is_err() {
        return None;
    }
    let options = RequestOptions {
        timeout: TRANSCRIPT_TIMEOUT,
        max_body: TRANSCRIPT_MAX_BYTES,
        ..RequestOptions::default()
    };
    let response = http.get(url, &options).ok()?;
    if response.status != 200 {
        return None;
    }
    let body = String::from_utf8_lossy(&response.body);
    transcript_to_plain(&body)
}

fn lyrics(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let key = params
        .get("key")
        .and_then(Value::as_str)
        .filter(|key| !key.is_empty())
        .ok_or_else(|| RpcFailure::invalid_params("lyrics needs a key"))?;
    if !key.starts_with(keys::EPISODE_PREFIX) {
        return Ok(Value::Null);
    }
    let Some(row) = state.store.episode_by_key(key).map_err(storage)? else {
        return Ok(Value::Null);
    };

    // Prefer a cached plain transcript, then fetch one lazily.
    if let Some(cached) = row
        .transcript
        .as_deref()
        .map(str::trim)
        .filter(|text| !text.is_empty())
    {
        return Ok(json!({ "text": cached, "synced": false }));
    }
    if let Some(url) = row.transcript_url.as_deref()
        && let Some(text) = fetch_podcast_transcript(&state.http, url)
    {
        let _ = state.store.set_episode_transcript(&row.key, &text);
        return Ok(json!({ "text": text, "synced": false }));
    }

    let Some(text) = row.summary.as_deref().and_then(lyrics_text) else {
        return Ok(Value::Null);
    };
    Ok(json!({ "text": text, "synced": false }))
}

// ---------------------------------------------------------------------------
// Actions and flags

fn action_items(params: &Value) -> Vec<String> {
    params
        .get("items")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

fn subscribe_action(state: &State, items: &[String]) -> Result<Value, RpcFailure> {
    let options = state.config.parse_options();
    let mut flags = serde_json::Map::new();
    for item in items {
        let Some(show_key) = keys::show_key_of_id(item) else {
            continue;
        };
        let Some(feed_url) = state.store.feed_url_for_key(show_key).map_err(storage)? else {
            continue;
        };
        let mut show = state.store.show_by_key(show_key).map_err(storage)?;
        if show.as_ref().is_none_or(|show| show.title.is_empty()) {
            // A feed URL with no cached title: fetch it once.
            let _ =
                state
                    .refresher
                    .refresh(&state.store, &feed_url, true, SEARCH_TIMEOUT, &options);
            show = state.store.show_by_key(show_key).map_err(storage)?;
        }
        let show = show.unwrap_or_else(|| ShowSummary {
            feed_url: feed_url.clone(),
            title: String::new(),
            author: String::new(),
            artwork: String::new(),
            genre: String::new(),
        });
        let link = state.store.show_link(show_key).map_err(storage)?;
        state
            .store
            .add_subscription(
                &show.feed_url,
                &show.title,
                &show.author,
                &show.artwork,
                &show.genre,
                link.as_deref(),
            )
            .map_err(storage)?;
        flags.insert(item.clone(), json!(["subscribed"]));
    }
    Ok(json!({ "message": "Subscribed to podcast", "flags": flags }))
}

fn unsubscribe_action(state: &State, items: &[String]) -> Result<Value, RpcFailure> {
    let mut flags = serde_json::Map::new();
    for item in items {
        let Some(show_key) = keys::show_key_of_id(item) else {
            continue;
        };
        if state
            .store
            .remove_subscription_by_key(show_key)
            .map_err(storage)?
            .is_some()
        {
            flags.insert(item.clone(), json!([]));
        }
    }
    Ok(json!({ "message": "Unsubscribed", "flags": flags }))
}

fn add_feed_action(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let url = params
        .get("params")
        .and_then(|value| value.get("url"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|url| !url.is_empty())
        .ok_or_else(|| RpcFailure::invalid_params("Feed URL required"))?;
    let show = resolve_url_show(state, url, 0)?;
    let link = state
        .store
        .show_link(&keys::show_key(&show.feed_url))
        .map_err(storage)?;
    state
        .store
        .add_subscription(
            &show.feed_url,
            &show.title,
            &show.author,
            &show.artwork,
            &show.genre,
            link.as_deref(),
        )
        .map_err(storage)?;
    Ok(json!({ "message": format!("Added {}", show.title) }))
}

fn download_action(state: &State, items: &[String]) -> Result<Value, RpcFailure> {
    let max_episodes = state.config.max_episodes as usize;
    let mut seen: HashSet<String> = HashSet::new();
    let mut work: Vec<jobs::DownloadItem> = Vec::new();
    let push_row =
        |row: EpisodeRow, seen: &mut HashSet<String>, work: &mut Vec<jobs::DownloadItem>| {
            if !episode_flags(&row).iter().any(|flag| flag == "downloaded")
                && let Some(url) = row
                    .enclosure_url
                    .as_deref()
                    .map(str::trim)
                    .filter(|url| !url.is_empty())
                && seen.insert(row.key.clone())
            {
                work.push(jobs::DownloadItem {
                    key: row.key.clone(),
                    title: row.title.clone(),
                    url: url.to_string(),
                    show_key: row.show_key.clone(),
                });
            }
        };

    for item in items {
        if item.starts_with(keys::EPISODE_PREFIX) {
            if let Some(row) = state.store.episode_by_key(item).map_err(storage)? {
                push_row(row, &mut seen, &mut work);
            }
        } else if let Some(show_key) = keys::show_key_of_id(item) {
            let rows = state.store.episode_rows(show_key).map_err(storage)?;
            for row in rows.into_iter().take(max_episodes) {
                push_row(row, &mut seen, &mut work);
            }
        }
    }

    if work.is_empty() {
        return Ok(json!({ "message": "Nothing to download" }));
    }
    let setup = jobs::DownloadSetup {
        data_dir: state.data_dir.clone(),
        download_dir: state.download_dir(),
        store: Arc::clone(&state.store),
        http: state.http.clone(),
        items: work,
    };
    let id = state.jobs.start(move |ctx| jobs::run_download(ctx, setup));
    if id.is_empty() {
        return Err(RpcFailure::failure("Could not start download job"));
    }
    Ok(json!({ "job": id }))
}

fn remove_download_action(state: &State, items: &[String]) -> Result<Value, RpcFailure> {
    let root = jobs::download_root(&state.data_dir, state.download_dir().as_deref());
    let mut flags = serde_json::Map::new();
    let mut removed = 0usize;
    for item in items {
        if !item.starts_with(keys::EPISODE_PREFIX) {
            continue;
        }
        let Some(row) = state.store.episode_by_key(item).map_err(storage)? else {
            flags.insert(item.clone(), json!([]));
            continue;
        };
        let Some(stored_path) = row
            .downloaded_path
            .as_deref()
            .map(str::trim)
            .filter(|path| !path.is_empty())
        else {
            flags.insert(item.clone(), json!([]));
            continue;
        };
        let path = PathBuf::from(stored_path);
        if !jobs::is_inside_root(&root, &path) {
            return Err(RpcFailure::failure(
                "Refusing to remove a file outside the download folder",
            ));
        }
        if path.is_file() {
            std::fs::remove_file(&path)
                .map_err(|error| RpcFailure::failure(format!("Cannot remove download: {error}")))?;
        }
        state
            .store
            .set_episode_downloaded(&row.key, None)
            .map_err(storage)?;
        removed += 1;
        flags.insert(item.clone(), json!([]));
    }
    let message = if removed == 0 {
        "No download to remove"
    } else {
        "Removed download"
    };
    Ok(json!({ "message": message, "flags": flags }))
}

fn refresh_all_action(state: &State) -> Result<Value, RpcFailure> {
    let setup = jobs::RefreshSetup {
        store: Arc::clone(&state.store),
        refresher: Arc::clone(&state.refresher),
        options: state.config.parse_options(),
    };
    let id = state.jobs.start(move |ctx| jobs::run_refresh(ctx, setup));
    if id.is_empty() {
        return Err(RpcFailure::failure("Could not start refresh job"));
    }
    Ok(json!({ "job": id }))
}

fn read_opml_source(state: &State, raw: &str) -> Result<String, RpcFailure> {
    let trimmed = raw.trim();
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        let options = RequestOptions {
            timeout: Duration::from_secs(10),
            max_body: 4 * 1024 * 1024,
            ..RequestOptions::default()
        };
        let response = state
            .http
            .get(trimmed, &options)
            .map_err(|error| RpcFailure::failure(format!("Could not fetch OPML: {error}")))?;
        if response.status != 200 {
            return Err(RpcFailure::failure(format!(
                "Could not fetch OPML: http status {}",
                response.status
            )));
        }
        Ok(String::from_utf8_lossy(&response.body).into_owned())
    } else {
        std::fs::read_to_string(trimmed)
            .map_err(|error| RpcFailure::failure(format!("Cannot read OPML file: {error}")))
    }
}

fn import_opml_action(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let raw = params
        .get("params")
        .and_then(|value| value.get("url"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|url| !url.is_empty())
        .ok_or_else(|| RpcFailure::invalid_params("OPML URL or path required"))?;
    let text = read_opml_source(state, raw)?;
    let feeds = jobs::parse_opml(&text);
    if feeds.is_empty() {
        return Err(RpcFailure::failure("No feeds found in OPML"));
    }
    let options = state.config.parse_options();
    if feeds.len() <= 2 {
        // A couple of feeds finish inside the call; a larger set is a job.
        let mut ok = 0usize;
        let mut failed = 0usize;
        let mut flags = serde_json::Map::new();
        for feed in &feeds {
            match jobs::subscribe_one(
                &state.store,
                &state.refresher,
                &options,
                Duration::from_secs(6),
                &feed.url,
                &feed.title,
            ) {
                Ok(show_id) => {
                    ok += 1;
                    flags.insert(show_id, json!(["subscribed"]));
                }
                Err(_) => failed += 1,
            }
        }
        let message = if failed == 0 {
            format!("Imported {ok} podcast(s)")
        } else {
            format!("Imported {ok}, failed {failed}")
        };
        return Ok(json!({ "message": message, "flags": flags }));
    }
    let setup = jobs::ImportSetup {
        store: Arc::clone(&state.store),
        refresher: Arc::clone(&state.refresher),
        options,
        feeds,
    };
    let id = state.jobs.start(move |ctx| jobs::run_import(ctx, setup));
    if id.is_empty() {
        return Err(RpcFailure::failure("Could not start import job"));
    }
    Ok(json!({ "job": id }))
}

fn export_opml_action(state: &State) -> Result<Value, RpcFailure> {
    let subs = state.store.subscriptions().map_err(storage)?;
    let shows: Vec<(String, String)> = subs
        .iter()
        .map(|show| (show.title.clone(), show.feed_url.clone()))
        .collect();
    let doc = jobs::build_opml(&shows);
    let dir = state.data_dir.join("exports");
    std::fs::create_dir_all(&dir)
        .map_err(|error| RpcFailure::failure(format!("Cannot create export folder: {error}")))?;
    let path = dir.join("podcasts.opml");
    std::fs::write(&path, doc)
        .map_err(|error| RpcFailure::failure(format!("Cannot write OPML: {error}")))?;
    let reveal = std::fs::canonicalize(&dir).unwrap_or(dir);
    Ok(json!({ "reveal": reveal.to_string_lossy() }))
}

fn action(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let action = params
        .get("action")
        .and_then(Value::as_str)
        .ok_or_else(|| RpcFailure::invalid_params("action needs an action id"))?;
    let items = action_items(params);
    match action {
        "subscribe" => subscribe_action(state, &items),
        "unsubscribe" => unsubscribe_action(state, &items),
        "add_feed" => add_feed_action(state, params),
        "download" => download_action(state, &items),
        "remove_download" => remove_download_action(state, &items),
        "refresh_all" => refresh_all_action(state),
        "import_opml" => import_opml_action(state, params),
        "export_opml" => export_opml_action(state),
        other => Err(RpcFailure::invalid_params(format!(
            "Unknown action {other}"
        ))),
    }
}

fn flags(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let mut flags = serde_json::Map::new();
    for item in action_items(params) {
        if let Some(show_key) = keys::show_key_of_id(&item) {
            let subscribed = state.store.is_subscribed_key(show_key).map_err(storage)?;
            flags.insert(
                item,
                if subscribed {
                    json!(["subscribed"])
                } else {
                    json!([])
                },
            );
        } else if item.starts_with(keys::EPISODE_PREFIX) {
            let downloaded = state
                .store
                .episode_by_key(&item)
                .map_err(storage)?
                .map(|row| episode_flags(&row))
                .unwrap_or_default();
            flags.insert(item, json!(downloaded));
        }
    }
    Ok(json!({ "flags": flags }))
}

fn job_id(params: &Value) -> Result<&str, RpcFailure> {
    params
        .get("job")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(|| RpcFailure::invalid_params("job needs an id"))
}

fn job_poll(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    state
        .jobs
        .poll(job_id(params)?)
        .map_err(RpcFailure::failure)
}

fn job_cancel(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    state
        .jobs
        .cancel(job_id(params)?)
        .map_err(RpcFailure::failure)?;
    Ok(Value::Null)
}

/// Dispatch one request. `shutdown` is handled by the transport loop.
pub fn dispatch(
    runtime: &Mutex<Runtime>,
    method: &str,
    params: &Value,
) -> Result<Value, RpcFailure> {
    match method {
        "hello" => {
            let mut state = runtime.lock().unwrap_or_else(|e| e.into_inner());
            hello(&mut state, params)
        }
        "source.browse" => browse(&snapshot(runtime)?, params),
        "source.search" => search(&snapshot(runtime)?, params),
        "source.sync" => sync(&snapshot(runtime)?, params),
        "source.open" => open(&snapshot(runtime)?, params),
        "source.read" => read(&snapshot(runtime)?, params),
        "source.close" => close(&snapshot(runtime)?, params),
        "source.cover" => cover(&snapshot(runtime)?, params),
        "source.link" => link(&snapshot(runtime)?, params),
        "source.lyrics" => lyrics(&snapshot(runtime)?, params),
        "source.action" => action(&snapshot(runtime)?, params),
        "source.flags" => flags(&snapshot(runtime)?, params),
        "source.job" => job_poll(&snapshot(runtime)?, params),
        "source.cancel" => job_cancel(&snapshot(runtime)?, params),
        _ => Err(RpcFailure::method_not_found(method)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::test_server::{TestServer, response, response_bytes};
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
        // Keep directory calls inside tests off the public internet.
        runtime.lock().unwrap().directory = DirectoryEndpoints {
            itunes: "http://127.0.0.1:9".to_string(),
            charts: "http://127.0.0.1:9".to_string(),
        };
        runtime
    }

    fn ready_with_directory(
        dir: &Path,
        features: Value,
        config: Value,
        endpoints: DirectoryEndpoints,
    ) -> Mutex<Runtime> {
        let runtime = ready(dir, features, config);
        runtime.lock().unwrap().directory = endpoints;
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
        assert_eq!(
            parse_config(&json!({"country": "gb"}), locale).country,
            "gb"
        );
        assert_eq!(
            parse_config(&json!({"country": "bad"}), locale).country,
            "us"
        );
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
            json!({"name": "Podcasts", "version": env!("CARGO_PKG_VERSION"), "api": 1})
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
        let page = dispatch(
            &runtime,
            "source.browse",
            &json!({"node": null, "cursor": null}),
        )
        .unwrap();

        assert_eq!(
            page.as_object().unwrap().keys().collect::<Vec<_>>(),
            vec!["cursor", "entries"]
        );
        assert_eq!(page["cursor"], Value::Null);
        let entries = page["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 5);
        assert_eq!(
            entries[0],
            json!({"node": {"id": "home", "title": "Home", "subtitle": "Top charts & subscriptions", "collection": false}})
        );
        assert_eq!(
            entries[1],
            json!({"node": {"id": "subs", "title": "Subscriptions", "subtitle": "Your saved shows", "collection": false}})
        );
        assert_eq!(
            entries[2],
            json!({"node": {"id": "downloads", "title": "Downloads", "subtitle": "Downloaded episodes", "collection": false}})
        );
        assert_eq!(entries[3]["node"]["id"], "charts");
        assert_eq!(entries[4]["node"]["id"], "categories");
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
        assert!(
            page["notice"]["text"]
                .as_str()
                .unwrap()
                .contains("Keep in the Library")
        );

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
        assert!(entries[0]["section"].get("subtitle").is_none());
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
        let runtime = ready(&dir.0, json!(all_features()), json!({"max_episodes": 300}));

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
        assert!(
            page["notice"]["text"]
                .as_str()
                .unwrap()
                .contains("cached episodes")
        );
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
        assert!(
            failed.message.contains("Failed to fetch RSS"),
            "{}",
            failed.message
        );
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
        let runtime = ready(&dir.0, json!(all_features()), json!({"max_episodes": 500}));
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
            (
                "source.sync",
                json!({"collection": show_id, "token": null, "cursor": null}),
            ),
        ] {
            let result = dispatch(&runtime, method, &params).unwrap();
            let encoded: Value =
                serde_json::from_slice(&wire::Response::ok(1, result).line()).unwrap();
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
                            "key",
                            "title",
                            "artist",
                            "album_artist",
                            "album",
                            "genre",
                            "year",
                            "disc_no",
                            "track_no",
                            "duration_ms",
                            "codec",
                            "bitrate_kbps",
                            "live",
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
        let runtime = ready(&dir.0, json!(["open-duration", "chapters"]), json!({}));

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
    fn open_fetches_podcast_chapter_json_once_and_caches_it() {
        let chapters = r#"{"version":"1.2.0","chapters":[
            {"startTime":0,"title":"Start"},
            {"startTime":12.5,"title":"Middle"},
            {"startTime":20,"title":""}
        ]}"#;
        let chapter_server = TestServer::start(move |_| response("200 OK", &[], chapters));
        let chapter_url = chapter_server.url("/ep.chapters.json");
        let audio = range_audio_server(AUDIO.to_vec());
        let media_url = audio.url("/ep.mp3");
        let extra =
            format!("<podcast:chapters url=\"{chapter_url}\" type=\"application/json+chapters\"/>");
        let xml = feed_with_media(&media_url, AUDIO.len() as u64, &extra);
        let feed_server = TestServer::start(move |_| response("200 OK", &[], &xml));
        let feed_url = feed_server.url("/feed.xml");
        let dir = TempDir::new();
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(&dir.0, json!(["chapters"]), json!({}));

        let opened = open_track(&runtime, &feed_url);
        assert_eq!(
            opened["chapters"],
            json!([
                {"start_ms": 0, "title": "Start"},
                {"start_ms": 12500, "title": "Middle"}
            ])
        );
        assert_eq!(chapter_server.requests(), 1);

        // The parsed list is cached on the row: the next open does not refetch.
        dispatch(&runtime, "source.close", &json!({"stream": "s1"})).unwrap();
        let again = open_track(&runtime, &feed_url);
        assert_eq!(again["chapters"], opened["chapters"]);
        assert_eq!(chapter_server.requests(), 1);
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
        assert!(
            later.message.contains("ignored the byte range"),
            "{}",
            later.message
        );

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
        assert!(
            unknown.message.contains("Unknown track key"),
            "{}",
            unknown.message
        );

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

    // -----------------------------------------------------------------
    // Search, cover, link, actions, flags

    #[test]
    fn search_by_feed_url_caches_show_and_episodes() {
        let dir = TempDir::new();
        let server = TestServer::start(|_| response("200 OK", &[], FEED_XML));
        let feed_url = server.url("/feed.xml");
        let runtime = ready(&dir.0, json!(["flags"]), json!({}));

        let page = dispatch(&runtime, "source.search", &json!({"query": feed_url})).unwrap();
        let entries = page["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0]["node"]["id"], keys::show_id(&feed_url));
        assert_eq!(entries[0]["node"]["title"], "Test Show");
        assert_eq!(entries[0]["node"]["flags"], json!([]));

        // Empty query returns an empty page without network work.
        let empty = dispatch(&runtime, "source.search", &json!({"query": "  "})).unwrap();
        assert_eq!(empty["entries"], json!([]));
        assert_eq!(empty["cursor"], Value::Null);
    }

    #[test]
    fn search_by_html_page_follows_the_alternate_feed() {
        let dir = TempDir::new();
        let html = r#"<html><head><link rel="alternate" type="application/rss+xml" href="/feed.xml"></head></html>"#;
        let server = TestServer::start(move |request| {
            if request.target.starts_with("/page") {
                response("200 OK", &[("Content-Type", "text/html")], html)
            } else {
                response("200 OK", &[], FEED_XML)
            }
        });
        let runtime = ready(&dir.0, json!([]), json!({}));

        let page = dispatch(
            &runtime,
            "source.search",
            &json!({"query": server.url("/page")}),
        )
        .unwrap();
        let entries = page["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries[0]["node"]["id"],
            keys::show_id(&server.url("/feed.xml"))
        );
    }

    #[test]
    fn search_text_uses_the_directory_and_caches_show_metadata() {
        let dir = TempDir::new();
        let body = json!({"results": [{
            "feedUrl": "https://example.com/dir.xml",
            "collectionName": "Dir Show",
            "artistName": "Dir Author",
            "artworkUrl600": "https://example.com/art.jpg",
            "primaryGenreName": "News",
            "collectionViewUrl": "https://podcasts.apple.com/us/podcast/id99",
            "trackCount": 5
        }]})
        .to_string();
        let server = TestServer::start(move |_| response("200 OK", &[], &body));
        let endpoints = DirectoryEndpoints {
            itunes: server.url(""),
            charts: server.url(""),
        };
        let runtime = ready_with_directory(&dir.0, json!(["flags"]), json!({}), endpoints);

        let page = dispatch(&runtime, "source.search", &json!({"query": "news"})).unwrap();
        let entries = page["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries[0]["node"]["id"],
            keys::show_id("https://example.com/dir.xml")
        );
        assert_eq!(entries[0]["node"]["title"], "Dir Show");

        let show = snapshot(&runtime)
            .unwrap()
            .store
            .show_by_key(&keys::show_key("https://example.com/dir.xml"))
            .unwrap()
            .unwrap();
        assert_eq!(show.artwork, "https://example.com/art.jpg");
    }

    #[test]
    fn charts_and_categories_browse_use_the_directory() {
        let dir = TempDir::new();
        let charts = json!({"feed": {"results": [{"id": "7"}]}}).to_string();
        let lookup = json!({"results": [{
            "collectionId": 7,
            "feedUrl": "https://example.com/top.xml",
            "collectionName": "Top Show",
            "artistName": "Top Author"
        }]})
        .to_string();
        let server = TestServer::start(move |request| {
            if request.target.starts_with("/api/v2/") {
                response("200 OK", &[], &charts)
            } else {
                response("200 OK", &[], &lookup)
            }
        });
        let endpoints = DirectoryEndpoints {
            itunes: server.url(""),
            charts: server.url(""),
        };
        let runtime = ready_with_directory(&dir.0, json!(["flags"]), json!({}), endpoints);

        let page = dispatch(&runtime, "source.browse", &json!({"node": "charts"})).unwrap();
        let entries = page["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries[0]["node"]["id"],
            keys::show_id("https://example.com/top.xml")
        );
        assert_eq!(entries[0]["node"]["title"], "Top Show");

        let cats = dispatch(&runtime, "source.browse", &json!({"node": "categories"})).unwrap();
        assert_eq!(cats["entries"].as_array().unwrap().len(), 19);
        assert_eq!(cats["entries"][0]["node"]["id"], "genre:1489:News");
    }

    #[test]
    fn cover_returns_image_bytes_and_null_when_missing() {
        let dir = TempDir::new();
        let png = b"\x89PNG\r\n\x1a\nrest";
        let server = TestServer::start(move |_| {
            response_bytes("200 OK", &[("Content-Type", "image/png")], png)
        });
        let runtime = ready(&dir.0, json!([]), json!({}));
        let state = snapshot(&runtime).unwrap();
        state
            .store
            .cache_show(
                "https://example.com/a.xml",
                "Show",
                "Author",
                &server.url("/art.png"),
                "",
                None,
                None,
            )
            .unwrap();

        let answer = dispatch(
            &runtime,
            "source.cover",
            &json!({"key": keys::show_id("https://example.com/a.xml")}),
        )
        .unwrap();
        assert_eq!(answer["mime"], "image/png");
        assert_eq!(answer["data"], wire::base64_encode(png));

        let missing = dispatch(
            &runtime,
            "source.cover",
            &json!({"key": keys::show_id("https://example.com/none.xml")}),
        )
        .unwrap();
        assert_eq!(missing, Value::Null);
    }

    #[test]
    fn link_prefers_the_page_url_and_never_the_media_url() {
        let dir = TempDir::new();
        let xml = FEED_XML.replace(
            "<title>Ep 2</title><guid>ep-2</guid>",
            "<title>Ep 2</title><guid>ep-2</guid><link>https://example.com/ep2</link>",
        );
        let server = TestServer::start(move |_| response("200 OK", &[], &xml));
        let feed_url = server.url("/feed.xml");
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(&dir.0, json!([]), json!({}));
        dispatch(
            &runtime,
            "source.browse",
            &json!({"node": keys::show_id(&feed_url)}),
        )
        .unwrap();

        let ep_key = keys::episode_key(&feed_url, "ep-2");
        let answer = dispatch(&runtime, "source.link", &json!({"item": ep_key})).unwrap();
        assert_eq!(answer, json!({"url": "https://example.com/ep2"}));

        // No explicit page link: the guid is used when it is an http(s) URL.
        let ep1_key = keys::episode_key(&feed_url, "ep-1");
        assert_eq!(
            dispatch(&runtime, "source.link", &json!({"item": ep1_key})).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn add_feed_subscribe_unsubscribe_and_flags_round_trip() {
        let dir = TempDir::new();
        let server = TestServer::start(|_| response("200 OK", &[], FEED_XML));
        let feed_url = server.url("/feed.xml");
        let show_id = keys::show_id(&feed_url);
        let runtime = ready(&dir.0, json!(["flags"]), json!({}));

        let added = dispatch(
            &runtime,
            "source.action",
            &json!({"action": "add_feed", "items": [], "params": {"url": feed_url}}),
        )
        .unwrap();
        assert_eq!(added["message"], "Added Test Show");

        let flags = dispatch(
            &runtime,
            "source.flags",
            &json!({"items": [show_id.clone(), "other"]}),
        )
        .unwrap();
        assert_eq!(flags["flags"][&show_id], json!(["subscribed"]));
        assert!(flags["flags"].get("other").is_none());

        let removed = dispatch(
            &runtime,
            "source.action",
            &json!({"action": "unsubscribe", "items": [show_id.clone()], "params": {}}),
        )
        .unwrap();
        assert_eq!(removed["flags"][&show_id], json!([]));
        assert!(
            !snapshot(&runtime)
                .unwrap()
                .store
                .is_subscribed_key(&keys::show_key(&feed_url))
                .unwrap()
        );

        let added_again = dispatch(
            &runtime,
            "source.action",
            &json!({"action": "subscribe", "items": [show_id.clone()], "params": {}}),
        )
        .unwrap();
        assert_eq!(added_again["flags"][&show_id], json!(["subscribed"]));
        assert!(
            snapshot(&runtime)
                .unwrap()
                .store
                .is_subscribed(&feed_url)
                .unwrap()
        );
    }

    #[test]
    fn search_by_another_feed_url_reuses_a_show_by_podcast_guid() {
        let dir = TempDir::new();
        let xml = r#"<?xml version="1.0"?><rss version="2.0"
            xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd"
            xmlns:podcast="https://podcastindex.org/namespace/1.0">
            <channel><title>Guid Show</title><itunes:author>Ann</itunes:author>
            <podcast:guid>shared-guid-1</podcast:guid>
            <item><title>Ep</title><guid>ep-1</guid>
            <enclosure url="https://cdn.example/e.mp3" type="audio/mpeg"/>
            </item></channel></rss>"#;
        let server = TestServer::start(move |_| response("200 OK", &[], xml));
        let original = server.url("/original.xml");
        let other = server.url("/other.xml");
        let runtime = ready(&dir.0, json!([]), json!({}));

        let first = dispatch(&runtime, "source.search", &json!({"query": original})).unwrap();
        assert_eq!(first["entries"][0]["node"]["id"], keys::show_id(&original));

        let second = dispatch(&runtime, "source.search", &json!({"query": other})).unwrap();
        assert_eq!(second["entries"][0]["node"]["id"], keys::show_id(&original));
        let state = snapshot(&runtime).unwrap();
        assert!(
            state
                .store
                .show_by_key(&keys::show_key(&other))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn show_with_no_playable_audio_gets_an_info_notice() {
        let dir = TempDir::new();
        let xml = r#"<?xml version="1.0"?><rss version="2.0">
            <channel><title>Video Show</title>
            <item><title>Video Ep</title><guid>v1</guid>
            <enclosure url="https://cdn.example/v.mp4" type="video/mp4"/>
            </item></channel></rss>"#;
        let server = TestServer::start(move |_| response("200 OK", &[], xml));
        let feed_url = server.url("/feed.xml");
        subscribe_raw(&dir.0, &feed_url, "Video Show");
        let runtime = ready(&dir.0, json!(["notice"]), json!({}));

        let page = dispatch(
            &runtime,
            "source.browse",
            &json!({"node": keys::show_id(&feed_url)}),
        )
        .unwrap();
        assert_eq!(page["entries"], json!([]));
        assert_eq!(page["notice"]["kind"], "info");
        assert!(
            page["notice"]["text"]
                .as_str()
                .unwrap()
                .contains("none have audio")
        );
    }

    #[test]
    fn directory_failures_show_a_notice_instead_of_an_error() {
        let dir = TempDir::new();
        let runtime = ready(&dir.0, json!(["notice"]), json!({}));

        let charts = dispatch(&runtime, "source.browse", &json!({"node": "charts"})).unwrap();
        assert_eq!(charts["entries"], json!([]));
        assert_eq!(charts["notice"]["kind"], "info");
        assert!(
            charts["notice"]["text"]
                .as_str()
                .unwrap()
                .contains("directory")
        );

        let genre = dispatch(
            &runtime,
            "source.browse",
            &json!({"node": "genre:1318:Technology"}),
        )
        .unwrap();
        assert_eq!(genre["entries"], json!([]));
        assert_eq!(genre["notice"]["kind"], "info");

        let search = dispatch(&runtime, "source.search", &json!({"query": "news"})).unwrap();
        assert_eq!(search["entries"], json!([]));
        assert_eq!(search["notice"]["kind"], "info");
    }

    #[test]
    fn search_returns_local_episodes_first_with_views_and_criteria() {
        let dir = TempDir::new();
        let server = TestServer::start(|_| response("200 OK", &[], FEED_XML));
        let feed_url = server.url("/feed.xml");
        let runtime = ready(
            &dir.0,
            json!(["notice", "views", "fields", "go-to", "flags"]),
            json!({}),
        );
        // Cache the show and its episodes. Directory is unreachable.
        dispatch(&runtime, "source.search", &json!({"query": feed_url})).unwrap();

        let page = dispatch(&runtime, "source.search", &json!({"query": "ep"})).unwrap();
        assert_eq!(page["view"], "all");
        assert_eq!(
            page["views"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v["id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            vec!["all", "shows", "episodes"]
        );
        let entries = page["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(
            entries[0]["track"]["key"],
            keys::episode_key(&feed_url, "ep-2")
        );
        assert_eq!(entries[0]["track"]["title"], "Ep 2");
        assert_eq!(entries[0]["track"]["artist"], "Ann Host");
        assert_eq!(entries[0]["track"]["album"], "Test Show");
        assert_eq!(
            entries[1]["track"]["key"],
            keys::episode_key(&feed_url, "ep-1")
        );
        assert_eq!(page["notice"]["kind"], "info");
        assert_eq!(page["fields"][0]["id"], "published");

        // A title criterion narrows to episodes and skips the directory.
        let filtered = dispatch(
            &runtime,
            "source.search",
            &json!({
                "query": "ep 2",
                "view": "all",
                "criteria": {"title": ["2"], "phrases": ["Ep"]}
            }),
        )
        .unwrap();
        let entries = filtered["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0]["track"]["title"], "Ep 2");

        // Episodes view skips the directory even when it would answer.
        let episodes = dispatch(
            &runtime,
            "source.search",
            &json!({"query": "ep", "view": "episodes"}),
        )
        .unwrap();
        assert_eq!(episodes["view"], "episodes");
        assert_eq!(episodes["entries"].as_array().unwrap().len(), 2);
        assert!(episodes.get("notice").is_none());

        // Shows view has only nodes; with the dead directory it is empty.
        let shows = dispatch(
            &runtime,
            "source.search",
            &json!({"query": "ep", "view": "shows"}),
        )
        .unwrap();
        assert_eq!(shows["entries"], json!([]));
        assert_eq!(shows["notice"]["kind"], "info");
    }

    #[test]
    fn search_pages_local_episodes_and_applies_show_criteria() {
        let dir = TempDir::new();
        let xml = numbered_feed(120);
        let server = TestServer::start(move |_| response("200 OK", &[], &xml));
        let feed_url = server.url("/feed.xml");
        let runtime = ready(&dir.0, json!(["views", "go-to"]), json!({}));
        dispatch(&runtime, "source.search", &json!({"query": feed_url})).unwrap();

        let first = dispatch(
            &runtime,
            "source.search",
            &json!({"query": "Ep", "view": "episodes", "cursor": null}),
        )
        .unwrap();
        assert_eq!(first["entries"].as_array().unwrap().len(), 100);
        assert_eq!(first["cursor"], "100");

        let second = dispatch(
            &runtime,
            "source.search",
            &json!({"query": "Ep", "view": "episodes", "cursor": "100"}),
        )
        .unwrap();
        assert_eq!(second["entries"].as_array().unwrap().len(), 20);
        assert_eq!(second["cursor"], Value::Null);

        let bad_view = dispatch(
            &runtime,
            "source.search",
            &json!({"query": "Ep", "view": "albums"}),
        )
        .unwrap_err();
        assert_eq!(bad_view.code, wire::INVALID_PARAMS);

        // Directory shows obey album and artist criteria.
        let body = json!({"results": [{
            "feedUrl": "https://example.com/dir.xml",
            "collectionName": "Dir Show",
            "artistName": "Dir Author"
        }]})
        .to_string();
        let directory_server = TestServer::start(move |_| response("200 OK", &[], &body));
        let endpoints = DirectoryEndpoints {
            itunes: directory_server.url(""),
            charts: directory_server.url(""),
        };
        let runtime = ready_with_directory(&dir.0, json!(["views"]), json!({}), endpoints);
        let kept = dispatch(
            &runtime,
            "source.search",
            &json!({
                "query": "night",
                "view": "shows",
                "criteria": {"album": ["dir"], "artist": ["author"]}
            }),
        )
        .unwrap();
        assert_eq!(kept["entries"].as_array().unwrap().len(), 1);
        assert_eq!(kept["entries"][0]["node"]["title"], "Dir Show");

        let dropped = dispatch(
            &runtime,
            "source.search",
            &json!({
                "query": "night",
                "view": "shows",
                "criteria": {"album": ["other"]}
            }),
        )
        .unwrap();
        assert_eq!(dropped["entries"], json!([]));
    }

    #[test]
    fn html_to_plain_keeps_paragraphs_and_decodes_entities() {
        assert_eq!(
            html_to_plain("<p>Hello <b>world</b></p><p>Second &amp; last</p>"),
            "Hello world\n\nSecond & last"
        );
        assert_eq!(
            html_to_plain("Line one<br>Line two&#39;s &#x41; &lt;3"),
            "Line one\nLine two's A <3"
        );
        assert_eq!(html_to_plain("  \n<p> </p>\n "), "");
        let long = "a".repeat(MAX_LYRICS + 100);
        assert_eq!(lyrics_text(&long).unwrap().len(), MAX_LYRICS);
    }

    #[test]
    fn lyrics_returns_plain_show_notes_and_null_when_missing() {
        let dir = TempDir::new();
        let xml = r#"<?xml version="1.0"?><rss version="2.0"
            xmlns:content="http://purl.org/rss/1.0/modules/content/">
            <channel><title>Notes Show</title>
            <item><title>Ep 1</title><guid>ep-1</guid>
            <content:encoded><![CDATA[<p>Hello <b>world</b></p><p>Second &amp; last</p>]]></content:encoded>
            <enclosure url="https://cdn.example/1.mp3" type="audio/mpeg"/>
            </item>
            <item><title>Ep 2</title><guid>ep-2</guid>
            <enclosure url="https://cdn.example/2.mp3" type="audio/mpeg"/>
            </item></channel></rss>"#;
        let server = TestServer::start(move |_| response("200 OK", &[], xml));
        let feed_url = server.url("/feed.xml");
        let runtime = ready(&dir.0, json!([]), json!({}));
        dispatch(&runtime, "source.search", &json!({"query": feed_url})).unwrap();

        let key = keys::episode_key(&feed_url, "ep-1");
        let result = dispatch(&runtime, "source.lyrics", &json!({"key": key})).unwrap();
        assert_eq!(
            result,
            json!({"text": "Hello world\n\nSecond & last", "synced": false})
        );

        // No show notes: null, not a blank string.
        let empty = dispatch(
            &runtime,
            "source.lyrics",
            &json!({"key": keys::episode_key(&feed_url, "ep-2")}),
        )
        .unwrap();
        assert_eq!(empty, Value::Null);

        // A show key has no lyrics.
        let show = dispatch(
            &runtime,
            "source.lyrics",
            &json!({"key": keys::show_id(&feed_url)}),
        )
        .unwrap();
        assert_eq!(show, Value::Null);

        let failed = dispatch(&runtime, "source.lyrics", &json!({})).unwrap_err();
        assert_eq!(failed.code, wire::INVALID_PARAMS);
    }

    // -----------------------------------------------------------------
    // Downloads and OPML

    fn wait_job(runtime: &Mutex<Runtime>, id: &str) -> Value {
        for _ in 0..400 {
            let state = dispatch(runtime, "source.job", &json!({"job": id})).unwrap();
            if state.get("finished").and_then(Value::as_bool) == Some(true)
                || state.get("error").is_some()
            {
                return state;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("job {id} did not end");
    }

    fn sync_key(runtime: &Mutex<Runtime>, feed_url: &str) -> String {
        let page = dispatch(
            runtime,
            "source.sync",
            &json!({"collection": keys::show_id(feed_url), "token": null, "cursor": null}),
        )
        .unwrap();
        page["tracks"][0]["key"].as_str().unwrap().to_string()
    }

    #[test]
    fn download_job_writes_a_file_sets_flags_and_open_reads_it_offline() {
        let audio = TestServer::start(move |_| response_bytes("200 OK", &[], AUDIO));
        let media_url = audio.url("/ep.mp3");
        let xml = feed_with_media(&media_url, AUDIO.len() as u64, "");
        let feed_server = TestServer::start(move |_| response("200 OK", &[], &xml));
        let feed_url = feed_server.url("/feed.xml");
        let dir = TempDir::new();
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(&dir.0, json!(["flags"]), json!({}));
        let key = sync_key(&runtime, &feed_url);
        let show_id = keys::show_id(&feed_url);

        // Before download: every episode key is answered, with no flags.
        let before = dispatch(&runtime, "source.flags", &json!({"items": [key, show_id]})).unwrap();
        assert_eq!(before["flags"][&key], json!([]));
        assert_eq!(before["flags"][&show_id], json!(["subscribed"]));

        let started = dispatch(
            &runtime,
            "source.action",
            &json!({"action": "download", "items": [key]}),
        )
        .unwrap();
        let job = started["job"].as_str().unwrap().to_string();
        let done = wait_job(&runtime, &job);
        assert_eq!(done["finished"], true, "{done}");
        assert_eq!(done["done"], 1);
        assert_eq!(done["total"], 1);
        assert!(done["message"].as_str().unwrap().contains("Downloaded 1"));

        let expected = dir
            .0
            .join("downloads")
            .join(keys::show_key(&feed_url))
            .join(jobs::download_file_name(&key, &media_url));
        assert!(expected.is_file(), "missing {expected:?}");

        let after = dispatch(&runtime, "source.flags", &json!({"items": [key]})).unwrap();
        assert_eq!(after["flags"][&key], json!(["downloaded"]));

        // Downloads root lists the episode with the downloaded flag.
        let roots = dispatch(&runtime, "source.browse", &json!({"node": null})).unwrap();
        assert!(
            roots["entries"]
                .as_array()
                .unwrap()
                .iter()
                .any(|entry| entry["node"]["id"] == "downloads")
        );
        let downloads = dispatch(&runtime, "source.browse", &json!({"node": "downloads"})).unwrap();
        assert_eq!(downloads["entries"].as_array().unwrap().len(), 1);
        assert_eq!(downloads["entries"][0]["track"]["key"], key.as_str());
        assert_eq!(
            downloads["entries"][0]["track"]["flags"],
            json!(["downloaded"])
        );

        // The network is gone: open still plays the local file.
        drop(feed_server);
        drop(audio);
        let opened = dispatch(&runtime, "source.open", &json!({"key": key})).unwrap();
        assert_eq!(opened["hint"], "mp3");
        assert_eq!(opened["length"], AUDIO.len() as u64);
        assert_eq!(opened["seekable"], true);
        let stream = opened["stream"].as_str().unwrap();
        let data = dispatch(
            &runtime,
            "source.read",
            &json!({"stream": stream, "offset": 4, "len": 4}),
        )
        .unwrap();
        assert_eq!(data["data"], wire::base64_encode(b"efgh"));
        dispatch(&runtime, "source.close", &json!({"stream": stream})).unwrap();

        // Remove Download deletes the file and clears the flag.
        let removed = dispatch(
            &runtime,
            "source.action",
            &json!({"action": "remove_download", "items": [key]}),
        )
        .unwrap();
        assert_eq!(removed["flags"][&key], json!([]));
        assert!(!expected.exists());
        let after_remove = dispatch(&runtime, "source.flags", &json!({"items": [key]})).unwrap();
        assert_eq!(after_remove["flags"][&key], json!([]));
        let empty = dispatch(&runtime, "source.browse", &json!({"node": "downloads"})).unwrap();
        assert_eq!(empty["entries"], json!([]));
    }

    #[test]
    fn download_uses_the_download_dir_setting_without_a_show_subfolder() {
        let media = TestServer::start(move |_| response_bytes("200 OK", &[], AUDIO));
        let media_url = media.url("/ep.mp3");
        let xml = feed_with_media(&media_url, AUDIO.len() as u64, "");
        let feed_server = TestServer::start(move |_| response("200 OK", &[], &xml));
        let feed_url = feed_server.url("/feed.xml");
        let dir = TempDir::new();
        let custom = dir.0.join("my-downloads");
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(
            &dir.0,
            json!(["flags"]),
            json!({"download_dir": custom.to_string_lossy()}),
        );
        let key = sync_key(&runtime, &feed_url);
        let started = dispatch(
            &runtime,
            "source.action",
            &json!({"action": "download", "items": [key]}),
        )
        .unwrap();
        let job = started["job"].as_str().unwrap().to_string();
        let done = wait_job(&runtime, &job);
        assert_eq!(done["finished"], true, "{done}");
        let expected = custom.join(jobs::download_file_name(&key, &media_url));
        assert!(expected.is_file(), "missing {expected:?}");
        // No show subfolder when download_dir is set.
        assert!(!custom.join(keys::show_key(&feed_url)).exists());
    }

    #[test]
    fn cancel_download_job_answers_error_and_removes_the_temp_file() {
        let media = TestServer::start(|_| {
            std::thread::sleep(Duration::from_millis(600));
            response_bytes("200 OK", &[], b"abc")
        });
        let media_url = media.url("/ep.mp3");
        let xml = feed_with_media(&media_url, 3, "");
        let feed_server = TestServer::start(move |_| response("200 OK", &[], &xml));
        let feed_url = feed_server.url("/feed.xml");
        let dir = TempDir::new();
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(&dir.0, json!(["flags"]), json!({}));
        let key = sync_key(&runtime, &feed_url);

        let started = dispatch(
            &runtime,
            "source.action",
            &json!({"action": "download", "items": [key]}),
        )
        .unwrap();
        let job = started["job"].as_str().unwrap().to_string();
        std::thread::sleep(Duration::from_millis(80));
        let cancelled = dispatch(&runtime, "source.cancel", &json!({"job": job})).unwrap();
        assert_eq!(cancelled, Value::Null);
        let state = dispatch(&runtime, "source.job", &json!({"job": job})).unwrap();
        assert!(state["error"].as_str().unwrap().contains("Cancelled"));

        // Let the worker wake up and clean its temp file.
        std::thread::sleep(Duration::from_millis(900));
        let folder = dir.0.join("downloads").join(keys::show_key(&feed_url));
        let leftover: Vec<String> = std::fs::read_dir(&folder)
            .map(|entries| {
                entries
                    .flatten()
                    .map(|entry| entry.file_name().to_string_lossy().into_owned())
                    .filter(|name| name.starts_with(".tmp-"))
                    .collect()
            })
            .unwrap_or_default();
        assert!(leftover.is_empty(), "leftover temps: {leftover:?}");
    }

    #[test]
    fn remove_download_refuses_paths_outside_the_download_root() {
        let xml = feed_with_media("https://cdn.example/1.mp3", 16, "");
        let feed_server = TestServer::start(move |_| response("200 OK", &[], &xml));
        let feed_url = feed_server.url("/feed.xml");
        let dir = TempDir::new();
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(&dir.0, json!(["flags"]), json!({}));
        let key = sync_key(&runtime, &feed_url);

        let outside = dir.0.join("outside.mp3");
        std::fs::write(&outside, b"data").unwrap();
        let store = Store::open(&dir.0).unwrap();
        store
            .set_episode_downloaded(&key, Some(&outside.to_string_lossy()))
            .unwrap();
        let failed = dispatch(
            &runtime,
            "source.action",
            &json!({"action": "remove_download", "items": [key]}),
        )
        .unwrap_err();
        assert!(
            failed.message.contains("outside the download folder"),
            "{}",
            failed.message
        );
        assert!(outside.is_file(), "the outside file must stay");
    }

    #[test]
    fn export_and_import_opml_round_trip() {
        let xml = FEED_XML.to_string();
        let feed_server = TestServer::start(move |_| response("200 OK", &[], &xml));
        let feed_url = feed_server.url("/feed.xml");
        let dir = TempDir::new();
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(&dir.0, json!([]), json!({}));

        let exported = dispatch(
            &runtime,
            "source.action",
            &json!({"action": "export_opml", "items": []}),
        )
        .unwrap();
        // Reveal-only answer, with no toast message.
        assert!(exported.get("message").is_none());
        let reveal = exported["reveal"].as_str().unwrap();
        let path = std::path::Path::new(reveal).join("podcasts.opml");
        assert!(path.is_file(), "missing {path:?}");
        let text = std::fs::read_to_string(&path).unwrap();
        let parsed = jobs::parse_opml(&text);
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].url, feed_url);

        // Fresh profile: import the exported file by path.
        let fresh = TempDir::new();
        let runtime = ready(&fresh.0, json!([]), json!({}));
        let imported = dispatch(
            &runtime,
            "source.action",
            &json!({
                "action": "import_opml",
                "items": [],
                "params": {"url": path.to_string_lossy()}
            }),
        )
        .unwrap();
        assert_eq!(imported["message"], "Imported 1 podcast(s)");
        let subs = dispatch(&runtime, "source.browse", &json!({"node": "subs"})).unwrap();
        assert_eq!(subs["entries"].as_array().unwrap().len(), 1);
        assert_eq!(subs["entries"][0]["node"]["title"], "Test Show");
    }

    #[test]
    fn import_opml_with_more_than_two_feeds_runs_as_a_job() {
        let xml = FEED_XML.to_string();
        let feed_server = TestServer::start(move |_| response("200 OK", &[], &xml));
        let opml = format!(
            r#"<opml version="2.0"><body>
                <outline text="One" xmlUrl="{}"/>
                <outline text="Two" xmlUrl="{}"/>
                <outline text="Three" xmlUrl="{}"/>
            </body></opml>"#,
            feed_server.url("/1.xml"),
            feed_server.url("/2.xml"),
            feed_server.url("/3.xml")
        );
        let dir = TempDir::new();
        let opml_path = dir.0.join("feeds.opml");
        std::fs::write(&opml_path, opml).unwrap();
        let runtime = ready(&dir.0, json!(["flags"]), json!({}));
        let started = dispatch(
            &runtime,
            "source.action",
            &json!({
                "action": "import_opml",
                "items": [],
                "params": {"url": opml_path.to_string_lossy()}
            }),
        )
        .unwrap();
        let job = started["job"].as_str().unwrap().to_string();
        let done = wait_job(&runtime, &job);
        assert_eq!(done["finished"], true, "{done}");
        assert_eq!(done["total"], 3);
        assert_eq!(done["done"], 3);
        assert!(done["message"].as_str().unwrap().contains("Imported 3"));
        let subs = dispatch(&runtime, "source.browse", &json!({"node": "subs"})).unwrap();
        assert_eq!(subs["entries"].as_array().unwrap().len(), 3);
    }

    #[test]
    fn refresh_all_job_refreshes_every_subscription() {
        let xml = FEED_XML.to_string();
        let feed_server = TestServer::start(move |_| response("200 OK", &[], &xml));
        let feed_url = feed_server.url("/feed.xml");
        let dir = TempDir::new();
        subscribe_raw(&dir.0, &feed_url, "Test Show");
        let runtime = ready(&dir.0, json!([]), json!({}));
        let started = dispatch(
            &runtime,
            "source.action",
            &json!({"action": "refresh_all", "items": []}),
        )
        .unwrap();
        let job = started["job"].as_str().unwrap().to_string();
        let done = wait_job(&runtime, &job);
        assert_eq!(done["finished"], true, "{done}");
        assert_eq!(done["total"], 1);
        assert_eq!(done["message"], "Refreshed 1 podcasts: 1 changed, 0 failed");
    }

    #[test]
    fn unknown_job_and_cancel_ids_are_errors() {
        let dir = TempDir::new();
        let runtime = ready(&dir.0, json!([]), json!({}));
        let poll = dispatch(&runtime, "source.job", &json!({"job": "nope"})).unwrap_err();
        assert!(poll.message.contains("Unknown job"));
        let cancel = dispatch(&runtime, "source.cancel", &json!({"job": "nope"})).unwrap_err();
        assert!(cancel.message.contains("Unknown job"));
        let missing = dispatch(&runtime, "source.job", &json!({})).unwrap_err();
        assert_eq!(missing.code, wire::INVALID_PARAMS);
    }

    #[test]
    fn lyrics_fetches_podcast_transcript_once_and_falls_back_to_show_notes() {
        let transcript = TestServer::start(|req| match req.target.as_str() {
            "/ep-1.vtt" => response(
                "200 OK",
                &[("Content-Type", "text/vtt")],
                "WEBVTT\n\n00:00:00.000 --> 00:00:02.000\nHello <b>world</b>\n\n00:00:02.000 --> 00:00:04.000\nSecond &amp; line\n",
            ),
            _ => response("404 Not Found", &[], ""),
        });
        let vtt = transcript.url("/ep-1.vtt");
        let missing = transcript.url("/missing.vtt");
        let xml = format!(
            r#"<?xml version="1.0"?><rss version="2.0" xmlns:podcast="https://podcastindex.org/namespace/1.0" xmlns:content="http://purl.org/rss/1.0/modules/content/"><channel><title>Notes Show</title>
            <item><title>Ep 1</title><guid>ep-1</guid>
            <content:encoded><![CDATA[<p>Show notes only</p>]]></content:encoded>
            <podcast:transcript url="{vtt}" type="text/vtt"/>
            <enclosure url="https://cdn.example/1.mp3" type="audio/mpeg"/></item>
            <item><title>Ep 2</title><guid>ep-2</guid>
            <description>Fallback notes</description>
            <podcast:transcript url="{missing}" type="text/vtt"/>
            <enclosure url="https://cdn.example/2.mp3" type="audio/mpeg"/></item>
            </channel></rss>"#
        );
        let feed_server = TestServer::start(move |_| response("200 OK", &[], &xml));
        let feed_url = feed_server.url("/feed.xml");
        let dir = TempDir::new();
        subscribe_raw(&dir.0, &feed_url, "Notes Show");
        let runtime = ready(&dir.0, json!([]), json!({}));
        let _ = sync_key(&runtime, &feed_url);
        assert_eq!(
            transcript.requests(),
            0,
            "listing must not fetch transcripts"
        );

        let ep1 = keys::episode_key(&feed_url, "ep-1");
        let result = dispatch(&runtime, "source.lyrics", &json!({"key": ep1})).unwrap();
        assert_eq!(result["synced"], false);
        assert_eq!(result["text"], "Hello world\n\nSecond & line");
        assert_eq!(transcript.requests(), 1);

        // The second call uses the cached plain transcript.
        let again = dispatch(&runtime, "source.lyrics", &json!({"key": ep1})).unwrap();
        assert_eq!(again["text"], result["text"]);
        assert_eq!(transcript.requests(), 1);

        // A dead transcript URL falls back to show notes.
        let ep2 = keys::episode_key(&feed_url, "ep-2");
        let fallback = dispatch(&runtime, "source.lyrics", &json!({"key": ep2})).unwrap();
        assert_eq!(fallback["text"], "Fallback notes");
    }

    #[test]
    fn open_fails_when_a_refreshed_enclosure_changes_length_then_reopens() {
        const NEW_AUDIO: &[u8] = b"abcdefghijklmnopqrst";
        let audio = TestServer::start(|req| match req.target.as_str() {
            "/new.mp3" => {
                let range = req.headers.get("range").cloned().unwrap_or_default();
                let (start, end) = range
                    .strip_prefix("bytes=")
                    .and_then(|r| r.split_once('-'))
                    .and_then(|(a, b)| Some((a.parse::<usize>().ok()?, b.parse::<usize>().ok()?)))
                    .unwrap_or((0, NEW_AUDIO.len() - 1));
                let end = end.min(NEW_AUDIO.len() - 1);
                let slice = &NEW_AUDIO[start..=end];
                let mut out = format!(
                    "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    NEW_AUDIO.len(),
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
        let second_xml = feed_with_media(&new_url, NEW_AUDIO.len() as u64, "");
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
        let key = sync_key(&runtime, &feed_url);

        let failed = dispatch(&runtime, "source.open", &json!({"key": key})).unwrap_err();
        assert!(
            failed.message.contains("changed length"),
            "{}",
            failed.message
        );
        assert_eq!(calls.load(Ordering::Relaxed), 2);

        // The next open uses the new enclosure and its length.
        let opened = dispatch(&runtime, "source.open", &json!({"key": key})).unwrap();
        assert_eq!(opened["length"], NEW_AUDIO.len() as u64);
        assert_eq!(opened["seekable"], true);
    }
}
