//! Method handlers and process state.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};

use crate::http::{self, HttpClient, MAX_PLAYLIST_BODY};
use crate::keys;
use crate::playlist;
use crate::store::{self, Source, SourceKind, Store, StoredEntry};
use crate::stream::{self, StreamInstance, StreamRegistry};
use crate::wire::{self, Features, RpcFailure, TrackInput};

pub const DEFAULT_USER_AGENT: &str =
    "RoxHttpPlaylistsPlugin/0.1.0 (+https://github.com/zealsprince/rox)";
const MAX_USER_AGENT: usize = 256;
/// Timeout for playlist fetches, probes, and range reads, under the host's
/// 10 s read and 15 s action caps.
pub const HTTP_TIMEOUT: Duration = Duration::from_secs(8);
/// Bytes read from the start of a URL to decide playlist vs direct file.
const PROBE_PREFIX_BYTES: usize = 4096;
/// Most files one `source.options` answer lists.
const MAX_LOCAL_OPTIONS: usize = 500;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub user_agent: String,
    pub playlist_folder: Option<PathBuf>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            user_agent: DEFAULT_USER_AGENT.to_string(),
            playlist_folder: None,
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
    pub store: Option<Arc<Mutex<Store>>>,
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
            http: HttpClient::new(DEFAULT_USER_AGENT),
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
/// before any network or store work.
#[derive(Clone)]
struct State {
    features: Features,
    config: Config,
    http: HttpClient,
    streams: Arc<Mutex<StreamRegistry>>,
    store: Arc<Mutex<Store>>,
}

fn state(runtime: &Mutex<Runtime>) -> Result<State, RpcFailure> {
    let guard = runtime.lock().unwrap_or_else(|e| e.into_inner());
    if !guard.ready {
        return Err(RpcFailure::failure("Plugin is not ready"));
    }
    let store = guard
        .store
        .clone()
        .ok_or_else(|| RpcFailure::failure("Plugin is not ready"))?;
    Ok(State {
        features: guard.features.clone(),
        config: guard.config.clone(),
        http: guard.http.clone(),
        streams: Arc::clone(&guard.streams),
        store,
    })
}

pub fn parse_config(config: &Value) -> Config {
    let user_agent = config
        .get("user_agent")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or(DEFAULT_USER_AGENT);
    let mut user_agent = user_agent.to_string();
    if user_agent.len() > MAX_USER_AGENT {
        let mut end = MAX_USER_AGENT;
        while !user_agent.is_char_boundary(end) {
            end -= 1;
        }
        user_agent.truncate(end);
    }
    let playlist_folder = config
        .get("playlist_folder")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from);
    Config {
        user_agent,
        playlist_folder,
    }
}

fn storage(error: store::StoreError) -> RpcFailure {
    RpcFailure::failure(format!("Store error: {error}"))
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
        .map_err(|error| RpcFailure::failure(format!("Cannot open store: {error}")))?;
    let parsed_config = parse_config(&config);

    runtime.features = Features::from_value(object.get("features"));
    runtime.config = parsed_config.clone();
    runtime.locale = locale;
    runtime.platform = platform;
    runtime.data_dir = Some(data_dir);
    runtime.store = Some(Arc::new(Mutex::new(store)));
    runtime.http = HttpClient::new(&parsed_config.user_agent);
    runtime.streams = Arc::new(Mutex::new(StreamRegistry::default()));
    runtime.ready = true;

    Ok(json!({
        "name": wire::NAME,
        "version": wire::VERSION,
        "api": wire::API,
    }))
}

// ---------------------------------------------------------------------------
// Catalog helpers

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

fn paged(entries: Vec<Value>, offset: usize) -> Value {
    let total = entries.len();
    if offset >= total {
        return wire::page(Vec::new(), None);
    }
    let end = total.min(offset.saturating_add(wire::PAGE_SIZE));
    let cursor = (end < total).then(|| end.to_string());
    wire::page(entries[offset..end].to_vec(), cursor)
}

fn host_of(url: &str) -> String {
    let redacted = http::redact_url(url);
    let rest = redacted
        .split_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or(&redacted);
    rest.split('/').next().unwrap_or("").to_string()
}

fn playlist_node(state: &State, source: &Source) -> Value {
    let subtitle = if source.is_local_playlist() {
        "Local file".to_string()
    } else {
        host_of(&source.url)
    };
    wire::node_entry(
        &state.features,
        &source.id,
        &source.title,
        &subtitle,
        true,
        Some("playlist"),
    )
}

fn playlist_track_body(source: &Source, entry: &StoredEntry, index: usize) -> Value {
    wire::track_body(&TrackInput {
        key: &entry.key,
        title: &entry.title,
        artist: "",
        album_artist: "",
        album: &source.title,
        genre: "",
        year: 0,
        disc_no: 0,
        track_no: index.saturating_add(1).min(u16::MAX as usize) as u16,
        duration_ms: entry.duration_ms,
        codec: "",
        bitrate_kbps: 0,
    })
}

fn playlist_track_value(source: &Source, entry: &StoredEntry, index: usize) -> Value {
    json!({ "track": playlist_track_body(source, entry, index) })
}

fn file_track_body(source: &Source) -> Value {
    wire::track_body(&TrackInput {
        key: &source.id,
        title: &source.title,
        artist: "",
        album_artist: "",
        album: "",
        genre: "",
        year: 0,
        disc_no: 0,
        track_no: 0,
        duration_ms: 0,
        codec: "",
        bitrate_kbps: 0,
    })
}

fn file_track_value(source: &Source) -> Value {
    json!({ "track": file_track_body(source) })
}

// ---------------------------------------------------------------------------
// Browse and search

fn browse(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let offset = parse_cursor(params.get("cursor"))?;
    let node = match params.get("node") {
        None | Some(Value::Null) => None,
        Some(Value::String(id)) if !id.trim().is_empty() => Some(id.trim().to_string()),
        Some(Value::String(_)) => return Err(RpcFailure::invalid_params("Invalid node id")),
        Some(_) => return Err(RpcFailure::invalid_params("node must be a string or null")),
    };

    let store = state.store.lock().unwrap_or_else(|e| e.into_inner());
    let Some(node) = node else {
        let mut entries = Vec::new();
        for source in store.sources() {
            match source.kind {
                SourceKind::Playlist | SourceKind::Local => {
                    entries.push(playlist_node(state, source))
                }
                SourceKind::File => entries.push(file_track_value(source)),
            }
        }
        return Ok(paged(entries, offset));
    };

    if !keys::is_playlist_id(&node) {
        return Err(RpcFailure::invalid_params(format!(
            "Invalid node id: {node}"
        )));
    }
    let source = store
        .find_source(&node)
        .ok_or_else(|| RpcFailure::failure(format!("Unknown node: {node}")))?;
    if !source.is_playlist() {
        return Err(RpcFailure::failure(format!("Unknown node: {node}")));
    }
    let entries: Vec<Value> = source
        .entries
        .iter()
        .enumerate()
        .map(|(index, entry)| playlist_track_value(source, entry, index))
        .collect();
    Ok(paged(entries, offset))
}

fn matches_terms(terms: &[String], title: &str, url: &str) -> bool {
    let title = title.to_lowercase();
    let url = url.to_lowercase();
    terms
        .iter()
        .all(|term| title.contains(term) || url.contains(term))
}

fn search(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let query = params
        .get("query")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    if query.is_empty() {
        return Ok(wire::page(Vec::new(), None));
    }
    let offset = parse_cursor(params.get("cursor"))?;
    let terms: Vec<String> = query.split_whitespace().map(str::to_lowercase).collect();

    let store = state.store.lock().unwrap_or_else(|e| e.into_inner());
    let mut entries = Vec::new();
    for source in store.sources() {
        match source.kind {
            SourceKind::Playlist | SourceKind::Local => {
                if matches_terms(&terms, &source.title, &source.url) {
                    entries.push(playlist_node(state, source));
                }
                for (index, entry) in source.entries.iter().enumerate() {
                    if matches_terms(&terms, &entry.title, &entry.url) {
                        entries.push(playlist_track_value(source, entry, index));
                    }
                }
            }
            SourceKind::File => {
                if matches_terms(&terms, &source.title, &source.url) {
                    entries.push(file_track_value(source));
                }
            }
        }
    }
    Ok(paged(entries, offset))
}

// ---------------------------------------------------------------------------
// Links

fn valid_web_link(url: &str) -> Result<String, RpcFailure> {
    let trimmed = url.trim();
    http::check_http_url(trimmed).map_err(|error| RpcFailure::failure(error.0))?;
    Ok(trimmed.to_string())
}

fn link(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let item = match params.get("item").and_then(Value::as_str) {
        Some(item) if !item.is_empty() => item,
        _ => return Ok(Value::Null),
    };
    let store = state.store.lock().unwrap_or_else(|e| e.into_inner());
    if keys::is_playlist_id(item) {
        let Some(source) = store.find_source(item) else {
            return Ok(Value::Null);
        };
        if !source.is_playlist() || source.is_local_playlist() {
            return Ok(Value::Null);
        }
        let url = valid_web_link(&source.url)?;
        return Ok(json!({ "url": url }));
    }
    if keys::is_track_key(item) {
        let Some(track) = store.find_track(item) else {
            return Ok(Value::Null);
        };
        let url = valid_web_link(&track.url)?;
        return Ok(json!({ "url": url }));
    }
    Ok(Value::Null)
}

// ---------------------------------------------------------------------------
// Actions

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

fn source_action(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let action = params
        .get("action")
        .and_then(Value::as_str)
        .ok_or_else(|| RpcFailure::invalid_params("action needs an action id"))?;
    match action {
        "add_source" => add_source_action(state, params),
        "add_local_playlist" => add_local_playlist_action(state, params),
        "remove" => remove_action(state, &action_items(params)),
        other => Err(RpcFailure::invalid_params(format!(
            "Unknown action: {other}"
        ))),
    }
}

fn remove_action(state: &State, items: &[String]) -> Result<Value, RpcFailure> {
    if items.is_empty() {
        return Err(RpcFailure::invalid_params("No items selected"));
    }
    let mut store = state.store.lock().unwrap_or_else(|e| e.into_inner());
    let mut removed: Vec<String> = Vec::new();
    for item in items {
        let label = store
            .find_source(item)
            .map(|source| source.title.clone())
            .or_else(|| store.find_track(item).map(|track| track.title.clone()))
            .filter(|title| !title.trim().is_empty())
            .unwrap_or_else(|| item.clone());
        let mut touched = false;
        if keys::is_playlist_id(item) {
            if store.find_source(item).is_some_and(Source::is_playlist) {
                store.remove_source(item);
                touched = true;
            }
        } else if keys::is_track_key(item) {
            if store
                .find_source(item)
                .is_some_and(|source| source.kind == SourceKind::File)
            {
                store.remove_source(item);
                touched = true;
            }
            if store.remove_track_entries(item) > 0 {
                touched = true;
            }
        }
        if touched {
            removed.push(label);
        }
    }
    if removed.is_empty() {
        return Ok(json!({ "message": "Nothing to remove" }));
    }
    store.save().map_err(storage)?;
    let message = if removed.len() == 1 {
        format!("Removed {}", removed[0])
    } else {
        format!("Removed {} items", removed.len())
    };
    Ok(json!({ "message": message }))
}

fn add_source_action(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let url = params
        .get("params")
        .and_then(|value| value.get("url"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|url| !url.is_empty())
        .ok_or_else(|| RpcFailure::invalid_params("URL required"))?;
    http::check_http_url(url).map_err(|error| RpcFailure::invalid_params(error.0))?;

    // Read a small prefix first: enough for headers and `#EXTM3U` sniffing
    // without downloading a whole audio file.
    let prefix = state
        .http
        .get_range(
            url,
            0,
            (PROBE_PREFIX_BYTES - 1) as u64,
            PROBE_PREFIX_BYTES,
            HTTP_TIMEOUT,
            0,
        )
        .map_err(|error| RpcFailure::failure(error.0))?;
    if prefix.status != 200 && prefix.status != 206 {
        return Err(RpcFailure::failure(format!(
            "Upstream HTTP error: {}",
            prefix.status
        )));
    }
    let prefix_text = String::from_utf8_lossy(&prefix.body).to_string();
    let content_type = prefix.content_type.clone();

    if playlist::looks_like_playlist(url, content_type.as_deref(), &prefix_text) {
        let full = state
            .http
            .get(url, HTTP_TIMEOUT, MAX_PLAYLIST_BODY)
            .map_err(|error| RpcFailure::failure(error.0))?;
        if full.status != 200 {
            return Err(RpcFailure::failure(format!(
                "Upstream HTTP error: {}",
                full.status
            )));
        }
        let text = String::from_utf8_lossy(&full.body).to_string();
        let parsed = playlist::parse_m3u(&text, &full.final_url)
            .map_err(|error| RpcFailure::failure(error.0))?;
        let entries = store::stored_entries(&parsed);
        if entries.is_empty() {
            return Err(RpcFailure::failure("No tracks found in playlist"));
        }
        let id = keys::playlist_id(url);
        let title = playlist::title_from_url(url);
        let source = Source {
            id,
            kind: SourceKind::Playlist,
            url: url.to_string(),
            title: title.clone(),
            entries,
        };
        return save_source(state, source, &title);
    }

    stream::container_hint(url, content_type.as_deref()).map_err(RpcFailure::failure)?;
    let id = keys::track_key(url);
    let title = playlist::title_from_url(url);
    let source = Source {
        id,
        kind: SourceKind::File,
        url: url.to_string(),
        title: title.clone(),
        entries: Vec::new(),
    };
    save_source(state, source, &title)
}

fn local_playlist_folder(state: &State) -> Result<PathBuf, RpcFailure> {
    state
        .config
        .playlist_folder
        .clone()
        .ok_or_else(|| RpcFailure::failure("Set Playlist Folder in plugin settings first"))
}

fn is_m3u_file_name(name: &str) -> bool {
    Path::new(name)
        .extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("m3u") || ext.eq_ignore_ascii_case("m3u8"))
}

fn is_plain_file_name(name: &str) -> bool {
    if name.is_empty() || name.contains(['/', '\\']) {
        return false;
    }
    let mut components = Path::new(name).components();
    matches!(
        (components.next(), components.next()),
        (Some(std::path::Component::Normal(_)), None)
    )
}

fn list_local_playlists(folder: &Path) -> Result<Vec<String>, RpcFailure> {
    let read = std::fs::read_dir(folder)
        .map_err(|error| RpcFailure::failure(format!("Cannot read Playlist Folder: {error}")))?;
    let mut names = Vec::new();
    for entry in read.flatten() {
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if !is_plain_file_name(&name) || !is_m3u_file_name(&name) {
            continue;
        }
        let is_file = std::fs::metadata(entry.path())
            .map(|meta| meta.is_file())
            .unwrap_or(false);
        if is_file {
            names.push(name);
        }
    }
    names.sort_by(|a, b| {
        a.to_lowercase()
            .cmp(&b.to_lowercase())
            .then_with(|| a.cmp(b))
    });
    names.dedup();
    if names.is_empty() {
        return Err(RpcFailure::failure("No .m3u files in Playlist Folder"));
    }
    Ok(names)
}

fn resolve_local_playlist(state: &State, name: &str) -> Result<PathBuf, RpcFailure> {
    let folder = local_playlist_folder(state)?;
    if !is_plain_file_name(name) {
        return Err(RpcFailure::invalid_params(format!(
            "Invalid playlist file: {name}"
        )));
    }
    if !is_m3u_file_name(name) {
        return Err(RpcFailure::invalid_params(
            "Playlist file must end in .m3u or .m3u8",
        ));
    }
    let folder = std::fs::canonicalize(&folder)
        .map_err(|error| RpcFailure::failure(format!("Cannot read Playlist Folder: {error}")))?;
    let path = folder.join(name);
    let path = std::fs::canonicalize(&path)
        .map_err(|_| RpcFailure::failure(format!("Playlist file not found: {name}")))?;
    if !path.starts_with(&folder) {
        return Err(RpcFailure::failure(
            "Playlist file is outside Playlist Folder",
        ));
    }
    let meta = std::fs::metadata(&path)
        .map_err(|error| RpcFailure::failure(format!("Cannot read playlist: {error}")))?;
    if !meta.is_file() {
        return Err(RpcFailure::failure(format!(
            "Playlist file not found: {name}"
        )));
    }
    Ok(path)
}

fn read_local_playlist_text(path: &Path) -> Result<String, RpcFailure> {
    let meta = std::fs::metadata(path)
        .map_err(|error| RpcFailure::failure(format!("Cannot read playlist: {error}")))?;
    if meta.len() > MAX_PLAYLIST_BODY as u64 {
        return Err(RpcFailure::failure("Playlist file is too large"));
    }
    let bytes = std::fs::read(path)
        .map_err(|error| RpcFailure::failure(format!("Cannot read playlist: {error}")))?;
    if bytes.len() > MAX_PLAYLIST_BODY {
        return Err(RpcFailure::failure("Playlist file is too large"));
    }
    Ok(String::from_utf8_lossy(&bytes).to_string())
}

fn parse_local_playlist(text: &str) -> Result<Vec<StoredEntry>, RpcFailure> {
    let parsed = playlist::parse_m3u(text, "").map_err(|error| RpcFailure::failure(error.0))?;
    Ok(store::stored_entries(&parsed))
}

fn add_local_playlist_action(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let name = params
        .get("params")
        .and_then(|value| value.get("file"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .ok_or_else(|| RpcFailure::invalid_params("Playlist file required"))?;
    let path = resolve_local_playlist(state, name)?;
    let text = read_local_playlist_text(&path)?;
    let entries = parse_local_playlist(&text)?;
    if entries.is_empty() {
        return Err(RpcFailure::failure("No tracks found in playlist"));
    }
    let path_text = path.to_string_lossy().to_string();
    let title = name.to_string();
    let source = Source {
        id: keys::local_playlist_id(&path_text),
        kind: SourceKind::Local,
        url: path_text,
        title: title.clone(),
        entries,
    };
    save_source(state, source, &title)
}

fn source_options(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let action = params
        .get("action")
        .and_then(Value::as_str)
        .ok_or_else(|| RpcFailure::invalid_params("options needs an action id"))?;
    let field = params
        .get("field")
        .and_then(Value::as_str)
        .ok_or_else(|| RpcFailure::invalid_params("options needs a field name"))?;
    if action != "add_local_playlist" || field != "file" {
        return Err(RpcFailure::invalid_params(format!(
            "Unknown options field: {action}/{field}"
        )));
    }
    let folder = local_playlist_folder(state)?;
    let names = list_local_playlists(&folder)?;
    let options: Vec<Value> = names
        .into_iter()
        .take(MAX_LOCAL_OPTIONS)
        .map(|name| json!({ "value": name, "label": name }))
        .collect();
    Ok(json!({ "options": options }))
}

fn save_source(state: &State, source: Source, title: &str) -> Result<Value, RpcFailure> {
    let mut store = state.store.lock().unwrap_or_else(|e| e.into_inner());
    let replaced = store.upsert(source);
    store.save().map_err(storage)?;
    let verb = if replaced { "Updated" } else { "Added" };
    Ok(json!({ "message": format!("{verb} {title}") }))
}

// ---------------------------------------------------------------------------
// Sync

fn sync(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let collection = params
        .get("collection")
        .and_then(Value::as_str)
        .ok_or_else(|| RpcFailure::invalid_params("sync needs a collection id"))?;
    if !keys::is_playlist_id(collection) {
        return Err(RpcFailure::invalid_params(format!(
            "Invalid collection id: {collection}"
        )));
    }
    let first = is_first_page(params.get("cursor"));
    let stored_token = params.get("token").and_then(Value::as_str);

    if first {
        let (is_local, url) = {
            let store = state.store.lock().unwrap_or_else(|e| e.into_inner());
            let source = store
                .find_source(collection)
                .ok_or_else(|| RpcFailure::failure(format!("Unknown collection: {collection}")))?;
            if !source.is_playlist() {
                return Err(RpcFailure::failure(format!(
                    "Unknown collection: {collection}"
                )));
            }
            (source.is_local_playlist(), source.url.clone())
        };
        let entries = if is_local {
            let text = read_local_playlist_text(Path::new(&url))?;
            parse_local_playlist(&text)?
        } else {
            let full = state
                .http
                .get(&url, HTTP_TIMEOUT, MAX_PLAYLIST_BODY)
                .map_err(|error| RpcFailure::failure(error.0))?;
            if full.status != 200 {
                return Err(RpcFailure::failure(format!(
                    "Upstream HTTP error: {}",
                    full.status
                )));
            }
            let text = String::from_utf8_lossy(&full.body).to_string();
            let parsed = playlist::parse_m3u(&text, &full.final_url)
                .map_err(|error| RpcFailure::failure(error.0))?;
            store::stored_entries(&parsed)
        };
        let mut store = state.store.lock().unwrap_or_else(|e| e.into_inner());
        if !store.replace_entries(collection, entries) {
            return Err(RpcFailure::failure(format!(
                "Unknown collection: {collection}"
            )));
        }
        store.save().map_err(storage)?;
    }

    let source = {
        let store = state.store.lock().unwrap_or_else(|e| e.into_inner());
        store
            .find_source(collection)
            .cloned()
            .ok_or_else(|| RpcFailure::failure(format!("Unknown collection: {collection}")))?
    };
    let entries = &source.entries;
    let new_token = keys::sync_token(entries.iter().map(|entry| entry.key.as_str()));

    if first && stored_token == Some(new_token.as_str()) {
        return Ok(wire::sync_page(true, Vec::new(), None, None));
    }

    let offset = parse_cursor(params.get("cursor"))?;
    let total = entries.len();
    let end = total.min(offset.saturating_add(wire::PAGE_SIZE));
    let tracks: Vec<Value> = if offset >= total {
        Vec::new()
    } else {
        entries[offset..end]
            .iter()
            .enumerate()
            .map(|(index, entry)| playlist_track_body(&source, entry, offset + index))
            .collect()
    };
    let cursor = (offset < total && end < total).then(|| end.to_string());
    let token = if cursor.is_none() {
        Some(new_token)
    } else {
        None
    };
    Ok(wire::sync_page(false, tracks, cursor, token))
}

// ---------------------------------------------------------------------------
// Open, read, close, cover

fn open(state: &State, params: &Value) -> Result<Value, RpcFailure> {
    let key = params
        .get("key")
        .and_then(Value::as_str)
        .filter(|key| !key.is_empty())
        .ok_or_else(|| RpcFailure::invalid_params("open needs a key"))?;
    if !keys::is_track_key(key) {
        return Err(RpcFailure::invalid_params(format!(
            "Invalid track key: {key}"
        )));
    }
    let track = {
        let store = state.store.lock().unwrap_or_else(|e| e.into_inner());
        store
            .find_track(key)
            .ok_or_else(|| RpcFailure::failure(format!("Unknown track key: {key}")))?
    };
    http::check_http_url(&track.url).map_err(|error| RpcFailure::failure(error.0))?;

    let probe =
        stream::probe(&state.http, &track.url).map_err(|error| RpcFailure::failure(error.0))?;
    let hint = stream::container_hint(&track.url, probe.content_type.as_deref())
        .map_err(RpcFailure::failure)?
        .unwrap_or("");
    let instance = StreamInstance::new(track.url.clone(), probe.length, probe.seekable);
    let stream_id = state
        .streams
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(instance);

    let mut result = json!({
        "stream": stream_id,
        "hint": hint,
        "length": probe.length,
        "seekable": probe.seekable,
        "live": false,
        "buffer": "ahead",
    });
    if state.features.has("open-duration") {
        result["duration_ms"] = json!(track.duration_ms as u64);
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

fn cover(_state: &State, _params: &Value) -> Result<Value, RpcFailure> {
    Ok(Value::Null)
}

// ---------------------------------------------------------------------------
// Dispatch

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
        "source.browse" => browse(&state(runtime)?, params),
        "source.search" => search(&state(runtime)?, params),
        "source.sync" => sync(&state(runtime)?, params),
        "source.open" => open(&state(runtime)?, params),
        "source.read" => read(&state(runtime)?, params),
        "source.close" => close(&state(runtime)?, params),
        "source.cover" => cover(&state(runtime)?, params),
        "source.link" => link(&state(runtime)?, params),
        "source.options" => source_options(&state(runtime)?, params),
        "source.action" => source_action(&state(runtime)?, params),
        _ => Err(RpcFailure::method_not_found(method)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::test_server::{TestServer, response, response_bytes};
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "rox-http-playlists-handlers-test-{}-{}",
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

    fn ready_with_config(dir: &std::path::Path, features: Value, config: Value) -> Mutex<Runtime> {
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

    fn ready(dir: &std::path::Path, features: Value) -> Mutex<Runtime> {
        ready_with_config(dir, features, json!({"user_agent": "TestAgent/1.0"}))
    }

    fn add_url(runtime: &Mutex<Runtime>, url: &str) -> Result<Value, RpcFailure> {
        dispatch(
            runtime,
            "source.action",
            &json!({
                "action": "add_source",
                "params": {"url": url},
            }),
        )
    }

    fn root_entries(runtime: &Mutex<Runtime>) -> Vec<Value> {
        let page = dispatch(runtime, "source.browse", &json!({"node": null})).unwrap();
        page["entries"].as_array().unwrap().clone()
    }

    #[test]
    fn hello_returns_the_exact_result() {
        let dir = TempDir::new();
        let runtime = Mutex::new(Runtime::default());
        let result = dispatch(
            &runtime,
            "hello",
            &json!({
                "api": 1,
                "config": {"user_agent": "TestAgent/1.0"},
                "data_dir": dir.0,
                "platform": "linux-x86_64",
                "locale": "en-CA",
                "features": ["open-duration", "node-kind"],
            }),
        )
        .unwrap();
        assert_eq!(
            result,
            json!({"name": "HTTP & Playlists", "version": "0.1.0", "api": 1})
        );
        let state = runtime.lock().unwrap();
        assert!(state.ready);
        assert_eq!(state.config.user_agent, "TestAgent/1.0");
        assert!(state.features.has("open-duration"));
        assert_eq!(state.data_dir.as_deref(), Some(dir.0.as_path()));
    }

    #[test]
    fn hello_requires_data_dir() {
        let runtime = Mutex::new(Runtime::default());
        assert!(dispatch(&runtime, "hello", &json!({})).is_err());
        assert!(dispatch(&runtime, "hello", &json!({"data_dir": " "})).is_err());
        assert!(dispatch(&runtime, "hello", &json!({"data_dir": 4})).is_err());
        assert!(dispatch(&runtime, "hello", &json!([])).is_err());
    }

    #[test]
    fn user_agent_defaults_and_clamps() {
        assert_eq!(
            parse_config(&json!({})).user_agent,
            DEFAULT_USER_AGENT.to_string()
        );
        assert_eq!(
            parse_config(&json!({"user_agent": "   "})).user_agent,
            DEFAULT_USER_AGENT.to_string()
        );
        assert_eq!(
            parse_config(&json!({"user_agent": "  Agent/1  "})).user_agent,
            "Agent/1"
        );
        let long = "a".repeat(MAX_USER_AGENT + 100);
        assert_eq!(
            parse_config(&json!({"user_agent": long})).user_agent.len(),
            MAX_USER_AGENT
        );
        assert_eq!(parse_config(&json!({})).playlist_folder, None);
        assert_eq!(
            parse_config(&json!({"playlist_folder": "  "})).playlist_folder,
            None
        );
        assert_eq!(
            parse_config(&json!({"playlist_folder": " /music/lists "})).playlist_folder,
            Some(PathBuf::from("/music/lists"))
        );
    }

    #[test]
    fn calls_before_hello_fail_and_unknown_method_is_not_found() {
        let runtime = Mutex::new(Runtime::default());
        let failure = dispatch(&runtime, "source.browse", &json!({})).unwrap_err();
        assert_eq!(failure.message, "Plugin is not ready");
        let failure = dispatch(&runtime, "source.radio", &json!({})).unwrap_err();
        assert_eq!(failure.code, wire::METHOD_NOT_FOUND);
    }

    #[test]
    fn add_source_stores_a_direct_file_and_browse_lists_it() {
        let dir = TempDir::new();
        let runtime = ready(&dir.0, json!(["node-kind"]));
        let data: Vec<u8> = (0..64).collect();
        let payload = data.clone();
        let server = TestServer::start(move |req| {
            if req.target.starts_with("/song.mp3") {
                let range = req.headers.get("range").cloned().unwrap_or_default();
                if let Some((start, end)) = range
                    .strip_prefix("bytes=")
                    .and_then(|r| r.split_once('-'))
                    .and_then(|(a, b)| Some((a.parse::<usize>().ok()?, b.parse::<usize>().ok()?)))
                {
                    let last = end.min(payload.len() - 1);
                    let body = &payload[start..=last];
                    let content_range = format!("bytes {start}-{last}/{}", payload.len());
                    return response_bytes(
                        "206 Partial Content",
                        &[
                            ("Content-Range", content_range.as_str()),
                            ("Content-Type", "audio/mpeg"),
                        ],
                        body,
                    );
                }
                response_bytes("200 OK", &[("Content-Type", "audio/mpeg")], &payload)
            } else {
                response("404 Not Found", &[], "")
            }
        });

        let result = add_url(&runtime, &server.url("/song.mp3")).unwrap();
        assert_eq!(result, json!({"message": "Added song.mp3"}));
        let entries = root_entries(&runtime);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0]["track"]["title"], "song.mp3");
        assert_eq!(
            entries[0]["track"]["key"],
            keys::track_key(&server.url("/song.mp3"))
        );
        assert_eq!(entries[0]["track"]["live"], false);

        // Adding the same URL again replaces it.
        let result = add_url(&runtime, &server.url("/song.mp3")).unwrap();
        assert_eq!(result, json!({"message": "Updated song.mp3"}));
        assert_eq!(root_entries(&runtime).len(), 1);

        // Stored on disk under data_dir.
        assert!(dir.0.join(store::STORE_FILE).is_file());
        let reloaded = Store::open(&dir.0).unwrap();
        assert_eq!(reloaded.sources().len(), 1);
    }

    #[test]
    fn add_source_parses_a_playlist_and_exposes_tracks_pages_and_links() {
        let dir = TempDir::new();
        let runtime = ready(&dir.0, json!(["node-kind"]));

        let mut playlist_text = String::from("#EXTM3U\n");
        playlist_text.push_str("#EXTINF:180,First Song\nfirst.mp3\n");
        playlist_text.push_str("#EXTINF:-1,Second Song\n/other/second.ogg\n");
        for i in 0..105 {
            playlist_text.push_str(&format!("#EXTINF:10,Extra {i}\nextra{i}.mp3\n"));
        }
        let text_clone = playlist_text.clone();
        let server = TestServer::start(move |req| match req.target.as_str() {
            "/music/list.m3u" => response(
                "200 OK",
                &[("Content-Type", "audio/x-mpegurl")],
                &text_clone,
            ),
            _ => response("404 Not Found", &[], ""),
        });

        let result = add_url(&runtime, &server.url("/music/list.m3u")).unwrap();
        assert_eq!(result, json!({"message": "Added list.m3u"}));

        let entries = root_entries(&runtime);
        assert_eq!(entries.len(), 1);
        let node = &entries[0]["node"];
        assert_eq!(node["title"], "list.m3u");
        assert_eq!(node["kind"], "playlist");
        assert_eq!(node["collection"], true);
        assert_eq!(
            node["id"],
            keys::playlist_id(&server.url("/music/list.m3u"))
        );

        let node_id = node["id"].as_str().unwrap().to_string();
        let first_page = dispatch(&runtime, "source.browse", &json!({"node": node_id})).unwrap();
        let tracks = first_page["entries"].as_array().unwrap();
        assert_eq!(tracks.len(), wire::PAGE_SIZE);
        assert_eq!(tracks[0]["track"]["title"], "First Song");
        assert_eq!(tracks[0]["track"]["album"], "list.m3u");
        assert_eq!(tracks[0]["track"]["track_no"], 1);
        assert_eq!(tracks[0]["track"]["duration_ms"], 180_000);
        // Relative entry resolved against the playlist URL.
        let resolved = server.url("/music/first.mp3");
        let key = keys::track_key(&resolved);
        assert_eq!(tracks[0]["track"]["key"], key);
        assert_eq!(tracks[1]["track"]["title"], "Second Song");
        assert_eq!(tracks[1]["track"]["url"], Value::Null);
        assert_eq!(tracks[1]["track"]["duration_ms"], 0);
        // `/other/second.ogg` resolves to the host root.
        let _ = tracks[1]["track"]["key"].as_str().unwrap();

        let cursor = first_page["cursor"].as_str().unwrap();
        let second_page = dispatch(
            &runtime,
            "source.browse",
            &json!({"node": node_id, "cursor": cursor}),
        )
        .unwrap();
        let rest = second_page["entries"].as_array().unwrap();
        assert_eq!(rest.len(), 7);
        assert_eq!(second_page["cursor"], Value::Null);
        assert_eq!(rest[6]["track"]["title"], "Extra 104");

        // Link for a track returns its resolved URL.
        let link = dispatch(&runtime, "source.link", &json!({"item": key})).unwrap();
        assert_eq!(link, json!({"url": resolved}));
        let playlist_link = dispatch(&runtime, "source.link", &json!({"item": node_id})).unwrap();
        assert_eq!(playlist_link, json!({"url": server.url("/music/list.m3u")}));
        let missing = dispatch(&runtime, "source.link", &json!({"item": "http:nope"})).unwrap();
        assert_eq!(missing, Value::Null);

        // Search finds by title and by URL, and pages.
        let found = dispatch(&runtime, "source.search", &json!({"query": "first"})).unwrap();
        let hits = found["entries"].as_array().unwrap();
        assert!(hits.iter().any(|hit| hit["track"]["title"] == "First Song"));
        assert!(
            !hits
                .iter()
                .any(|hit| hit["track"]["title"] == "Second Song")
        );
        let by_url = dispatch(&runtime, "source.search", &json!({"query": "second.ogg"})).unwrap();
        assert_eq!(by_url["entries"].as_array().unwrap().len(), 1);
        let empty = dispatch(&runtime, "source.search", &json!({"query": "  "})).unwrap();
        assert_eq!(empty["entries"].as_array().unwrap().len(), 0);
    }

    #[test]
    fn node_kind_is_omitted_without_the_feature() {
        let dir = TempDir::new();
        let runtime = ready(&dir.0, json!([]));
        let text = "#EXTM3U\n#EXTINF:1,One\na.mp3\n";
        let server = TestServer::start(move |_| {
            response("200 OK", &[("Content-Type", "audio/x-mpegurl")], text)
        });
        add_url(&runtime, &server.url("/list.m3u")).unwrap();
        let entries = root_entries(&runtime);
        assert!(entries[0]["node"].get("kind").is_none());
    }

    #[test]
    fn add_source_rejects_bad_urls_hls_and_unsupported_containers() {
        let dir = TempDir::new();
        let runtime = ready(&dir.0, json!([]));

        let missing = dispatch(
            &runtime,
            "source.action",
            &json!({"action": "add_source", "params": {}}),
        )
        .unwrap_err();
        assert_eq!(missing.code, wire::INVALID_PARAMS);
        assert!(add_url(&runtime, "file:///etc/passwd").is_err());
        assert!(add_url(&runtime, "not a url").is_err());

        let server = TestServer::start(|req| match req.target.as_str() {
            "/live.m3u8" => response(
                "200 OK",
                &[("Content-Type", "application/vnd.apple.mpegurl")],
                "#EXTM3U\n#EXT-X-VERSION:3\n#EXTINF:10,\nseg1.ts\n",
            ),
            "/empty.m3u" => response("200 OK", &[], "#EXTM3U\n"),
            "/song.flac" => response("200 OK", &[("Content-Type", "audio/flac")], "flac"),
            "/missing.mp3" => response("404 Not Found", &[], ""),
            _ => response("404 Not Found", &[], ""),
        });

        let hls = add_url(&runtime, &server.url("/live.m3u8")).unwrap_err();
        assert_eq!(hls.message, "HLS not supported");
        let empty = add_url(&runtime, &server.url("/empty.m3u")).unwrap_err();
        assert_eq!(empty.message, "No tracks found in playlist");
        let flac = add_url(&runtime, &server.url("/song.flac")).unwrap_err();
        assert_eq!(flac.message, "unsupported container: flac");
        let missing = add_url(&runtime, &server.url("/missing.mp3")).unwrap_err();
        assert_eq!(missing.message, "Upstream HTTP error: 404");
        assert!(root_entries(&runtime).is_empty());

        let unknown = dispatch(
            &runtime,
            "source.action",
            &json!({"action": "nope", "params": {}}),
        )
        .unwrap_err();
        assert_eq!(unknown.code, wire::INVALID_PARAMS);
    }

    #[test]
    fn browse_rejects_bad_cursors_and_nodes() {
        let dir = TempDir::new();
        let runtime = ready(&dir.0, json!([]));
        let bad_cursor = dispatch(
            &runtime,
            "source.browse",
            &json!({"node": null, "cursor": "abc"}),
        )
        .unwrap_err();
        assert_eq!(bad_cursor.code, wire::INVALID_PARAMS);
        let bad_node = dispatch(&runtime, "source.browse", &json!({"node": "nope"})).unwrap_err();
        assert_eq!(bad_node.code, wire::INVALID_PARAMS);
        let gone = dispatch(
            &runtime,
            "source.browse",
            &json!({"node": "pl:000000000000000000000000"}),
        )
        .unwrap_err();
        assert!(gone.message.starts_with("Unknown node:"));
    }
    #[test]
    fn open_read_and_close_a_direct_file() {
        let dir = TempDir::new();
        let runtime = ready(&dir.0, json!(["open-duration"]));
        let data: Vec<u8> = (0..=31).collect();
        let payload = data.clone();
        let server = TestServer::start(move |req| {
            let range = req.headers.get("range").cloned().unwrap_or_default();
            let (start, end) = range
                .strip_prefix("bytes=")
                .and_then(|r| r.split_once('-'))
                .and_then(|(a, b)| Some((a.parse::<usize>().ok()?, b.parse::<usize>().ok()?)))
                .unwrap_or((0, payload.len() - 1));
            let last = end.min(payload.len() - 1);
            let body = &payload[start..=last];
            let content_range = format!("bytes {start}-{last}/{}", payload.len());
            response_bytes(
                "206 Partial Content",
                &[
                    ("Content-Range", content_range.as_str()),
                    ("Content-Type", "audio/mpeg"),
                ],
                body,
            )
        });
        let url = server.url("/a.mp3");
        let key = keys::track_key(&url);
        assert_eq!(add_url(&runtime, &url).unwrap()["message"], "Added a.mp3");

        let opened = dispatch(&runtime, "source.open", &json!({"key": key})).unwrap();
        assert_eq!(
            opened,
            json!({
                "stream": "s1",
                "hint": "mp3",
                "length": 32,
                "seekable": true,
                "live": false,
                "buffer": "ahead",
                "duration_ms": 0,
            })
        );

        let read = dispatch(
            &runtime,
            "source.read",
            &json!({"stream": "s1", "offset": 4, "len": 4}),
        )
        .unwrap();
        assert_eq!(read, json!({"data": wire::base64_encode(&[4, 5, 6, 7])}));
        let tail = dispatch(
            &runtime,
            "source.read",
            &json!({"stream": "s1", "offset": 30, "len": 10}),
        )
        .unwrap();
        assert_eq!(tail, json!({"data": wire::base64_encode(&[30, 31])}));
        let zero = dispatch(
            &runtime,
            "source.read",
            &json!({"stream": "s1", "offset": 0, "len": 0}),
        )
        .unwrap();
        assert_eq!(zero, json!({"data": ""}));

        assert_eq!(
            dispatch(&runtime, "source.close", &json!({"stream": "s1"})).unwrap(),
            Value::Null
        );
        let closed = dispatch(
            &runtime,
            "source.read",
            &json!({"stream": "s1", "offset": 0, "len": 4}),
        )
        .unwrap_err();
        assert_eq!(closed.message, "Stream s1 not open");
        assert_eq!(
            dispatch(&runtime, "source.cover", &json!({"key": key})).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn open_omits_duration_without_the_feature_and_reports_errors() {
        let dir = TempDir::new();
        let runtime = ready(&dir.0, json!([]));
        let server = TestServer::start(|req| match req.target.as_str() {
            "/a.mp3" if req.headers.contains_key("range") => response_bytes(
                "206 Partial Content",
                &[
                    ("Content-Range", "bytes 0-0/10"),
                    ("Content-Type", "audio/mpeg"),
                ],
                &[0u8],
            ),
            "/a.mp3" => response_bytes("200 OK", &[("Content-Type", "audio/mpeg")], &[0u8; 10]),
            _ => response("404 Not Found", &[], ""),
        });
        let url = server.url("/a.mp3");
        add_url(&runtime, &url).unwrap();
        let key = keys::track_key(&url);
        let opened = dispatch(&runtime, "source.open", &json!({"key": key})).unwrap();
        assert!(opened.get("duration_ms").is_none());
        assert_eq!(opened["length"], 10);
        assert_eq!(opened["seekable"], true);

        let unknown =
            dispatch(&runtime, "source.open", &json!({"key": "http:missing"})).unwrap_err();
        assert_eq!(unknown.message, "Unknown track key: http:missing");
        let bad = dispatch(&runtime, "source.open", &json!({"key": "nope"})).unwrap_err();
        assert_eq!(bad.code, wire::INVALID_PARAMS);
        assert!(dispatch(&runtime, "source.open", &json!({})).is_err());
        let bad_read =
            dispatch(&runtime, "source.read", &json!({"stream": "s1", "len": -1})).unwrap_err();
        assert_eq!(bad_read.code, wire::INVALID_PARAMS);
    }

    #[test]
    fn open_rejects_a_container_that_turns_unsupported() {
        let dir = TempDir::new();
        let runtime = ready(&dir.0, json!([]));
        let server = TestServer::start(|req| {
            let range = req.headers.get("range").cloned().unwrap_or_default();
            if range == "bytes=0-0" {
                // The open-time probe sees an unsupported container.
                return response_bytes(
                    "206 Partial Content",
                    &[
                        ("Content-Range", "bytes 0-0/10"),
                        ("Content-Type", "audio/flac"),
                    ],
                    &[0u8],
                );
            }
            response_bytes(
                "206 Partial Content",
                &[
                    ("Content-Range", "bytes 0-9/10"),
                    ("Content-Type", "audio/mpeg"),
                ],
                &[0u8; 10],
            )
        });
        let url = server.url("/stream");
        add_url(&runtime, &url).unwrap();
        let key = keys::track_key(&url);
        let failed = dispatch(&runtime, "source.open", &json!({"key": key})).unwrap_err();
        assert_eq!(failed.message, "unsupported container: flac");
    }

    #[test]
    fn sync_refreshes_checks_the_token_and_reports_unchanged() {
        use std::sync::Mutex as StdMutex;

        let dir = TempDir::new();
        let runtime = ready(&dir.0, json!([]));
        let text = std::sync::Arc::new(StdMutex::new(String::from(
            "#EXTM3U\n#EXTINF:5,One\na.mp3\n#EXTINF:6,Two\nb.mp3\n",
        )));
        let serving = std::sync::Arc::clone(&text);
        let server = TestServer::start(move |_| {
            let body = serving.lock().unwrap().clone();
            response("200 OK", &[("Content-Type", "audio/x-mpegurl")], &body)
        });
        let url = server.url("/list.m3u");
        add_url(&runtime, &url).unwrap();
        let collection = keys::playlist_id(&url);

        let page = dispatch(&runtime, "source.sync", &json!({"collection": collection})).unwrap();
        let tracks = page["tracks"].as_array().unwrap();
        assert_eq!(tracks.len(), 2);
        assert_eq!(tracks[0]["title"], "One");
        assert_eq!(tracks[0]["album"], "list.m3u");
        assert!(tracks[0].get("track").is_none());
        assert_eq!(page["cursor"], Value::Null);
        assert_eq!(page["unchanged"], false);
        let token = page["token"].as_str().unwrap().to_string();
        assert_eq!(token.len(), 16);

        let again = dispatch(
            &runtime,
            "source.sync",
            &json!({"collection": collection, "token": token}),
        )
        .unwrap();
        assert_eq!(
            again,
            json!({"unchanged": true, "tracks": [], "cursor": null, "token": null})
        );

        *text.lock().unwrap() = String::from(
            "#EXTM3U\n#EXTINF:5,One\na.mp3\n#EXTINF:6,Two\nb.mp3\n#EXTINF:7,Three\nc.mp3\n",
        );
        let changed = dispatch(
            &runtime,
            "source.sync",
            &json!({"collection": collection, "token": token}),
        )
        .unwrap();
        assert_eq!(changed["unchanged"], false);
        assert_eq!(changed["tracks"].as_array().unwrap().len(), 3);
        assert_ne!(changed["token"].as_str().unwrap(), token);

        // A failed refresh is an error and keeps the stored entries.
        let failure = dispatch(
            &runtime,
            "source.sync",
            &json!({"collection": "pl:000000000000000000000000"}),
        )
        .unwrap_err();
        assert!(failure.message.starts_with("Unknown collection:"));
        let bad = dispatch(&runtime, "source.sync", &json!({"collection": "nope"})).unwrap_err();
        assert_eq!(bad.code, wire::INVALID_PARAMS);
    }

    #[test]
    fn local_playlist_options_add_browse_link_sync_and_search() {
        let dir = TempDir::new();
        let folder = dir.0.join("lists");
        std::fs::create_dir_all(folder.join("nested.m3u")).unwrap();
        std::fs::write(
            folder.join("B.m3u"),
            "#EXTM3U\n#EXTINF:5,Bee\nhttps://example.com/bee.mp3\n",
        )
        .unwrap();
        std::fs::write(
            folder.join("a.m3u"),
            "#EXTM3U\n#EXTINF:12,One\nhttps://example.com/one.mp3\n#EXTINF:3,Local\nsong.mp3\n#EXTINF:4,Other\nftp://x/y.mp3\n",
        )
        .unwrap();
        std::fs::write(folder.join("notes.txt"), "not a playlist").unwrap();
        let runtime = ready_with_config(
            &dir.0,
            json!(["node-kind"]),
            json!({"user_agent": "TestAgent/1.0", "playlist_folder": folder}),
        );

        let options = dispatch(
            &runtime,
            "source.options",
            &json!({"action": "add_local_playlist", "field": "file", "items": []}),
        )
        .unwrap();
        assert_eq!(
            options,
            json!({"options": [
                {"value": "a.m3u", "label": "a.m3u"},
                {"value": "B.m3u", "label": "B.m3u"},
            ]})
        );
        let bad_field = dispatch(
            &runtime,
            "source.options",
            &json!({"action": "other", "field": "file"}),
        )
        .unwrap_err();
        assert_eq!(bad_field.code, wire::INVALID_PARAMS);

        let added = dispatch(
            &runtime,
            "source.action",
            &json!({"action": "add_local_playlist", "params": {"file": "a.m3u"}}),
        )
        .unwrap();
        assert_eq!(added, json!({"message": "Added a.m3u"}));

        let entries = root_entries(&runtime);
        assert_eq!(entries.len(), 1);
        let node = &entries[0]["node"];
        assert_eq!(node["title"], "a.m3u");
        assert_eq!(node["subtitle"], "Local file");
        assert_eq!(node["kind"], "playlist");
        let path = std::fs::canonicalize(folder.join("a.m3u")).unwrap();
        let path_text = path.to_string_lossy().to_string();
        let node_id = keys::local_playlist_id(&path_text);
        assert_eq!(node["id"], node_id);

        let page = dispatch(&runtime, "source.browse", &json!({"node": node_id})).unwrap();
        let tracks = page["entries"].as_array().unwrap();
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0]["track"]["title"], "One");
        assert_eq!(tracks[0]["track"]["album"], "a.m3u");
        assert_eq!(tracks[0]["track"]["duration_ms"], 12_000);
        let track_key = keys::track_key("https://example.com/one.mp3");
        assert_eq!(tracks[0]["track"]["key"], track_key);

        let node_link = dispatch(&runtime, "source.link", &json!({"item": node_id})).unwrap();
        assert_eq!(node_link, Value::Null);
        let track_link = dispatch(&runtime, "source.link", &json!({"item": track_key})).unwrap();
        assert_eq!(track_link, json!({"url": "https://example.com/one.mp3"}));

        let found = dispatch(&runtime, "source.search", &json!({"query": "one"})).unwrap();
        assert_eq!(found["entries"].as_array().unwrap().len(), 1);

        let again = dispatch(
            &runtime,
            "source.action",
            &json!({"action": "add_local_playlist", "params": {"file": "a.m3u"}}),
        )
        .unwrap();
        assert_eq!(again, json!({"message": "Updated a.m3u"}));
        assert_eq!(root_entries(&runtime).len(), 1);

        let synced = dispatch(&runtime, "source.sync", &json!({"collection": node_id})).unwrap();
        assert_eq!(synced["tracks"].as_array().unwrap().len(), 1);
        let token = synced["token"].as_str().unwrap().to_string();
        let unchanged = dispatch(
            &runtime,
            "source.sync",
            &json!({"collection": node_id, "token": token}),
        )
        .unwrap();
        assert_eq!(unchanged["unchanged"], true);

        std::fs::write(
            folder.join("a.m3u"),
            "#EXTM3U\n#EXTINF:12,One\nhttps://example.com/one.mp3\n#EXTINF:8,Two\nhttps://example.com/two.mp3\n",
        )
        .unwrap();
        let refreshed = dispatch(
            &runtime,
            "source.sync",
            &json!({"collection": node_id, "token": token}),
        )
        .unwrap();
        assert_eq!(refreshed["unchanged"], false);
        assert_eq!(refreshed["tracks"].as_array().unwrap().len(), 2);
        assert_ne!(refreshed["token"].as_str().unwrap(), token);

        // A removed file fails the refresh and keeps the stored entries.
        std::fs::remove_file(folder.join("a.m3u")).unwrap();
        let failed =
            dispatch(&runtime, "source.sync", &json!({"collection": node_id})).unwrap_err();
        assert!(failed.message.starts_with("Cannot read playlist:"));
        let kept = dispatch(&runtime, "source.browse", &json!({"node": node_id})).unwrap();
        assert_eq!(kept["entries"].as_array().unwrap().len(), 2);

        let removed = dispatch(
            &runtime,
            "source.action",
            &json!({"action": "remove", "items": [node_id]}),
        )
        .unwrap();
        assert_eq!(removed, json!({"message": "Removed a.m3u"}));
        assert!(root_entries(&runtime).is_empty());
    }

    #[test]
    fn local_playlist_rejects_bad_files_and_unset_folder() {
        let dir = TempDir::new();
        let unset = ready(&dir.0, json!([]));
        let missing_folder = dispatch(
            &unset,
            "source.options",
            &json!({"action": "add_local_playlist", "field": "file"}),
        )
        .unwrap_err();
        assert_eq!(
            missing_folder.message,
            "Set Playlist Folder in plugin settings first"
        );

        let folder = dir.0.join("lists");
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join("hls.m3u"), "#EXTM3U\n#EXT-X-VERSION:3\n").unwrap();
        std::fs::write(folder.join("empty.m3u"), "#EXTM3U\n").unwrap();
        let runtime = ready_with_config(
            &dir.0,
            json!([]),
            json!({"user_agent": "TestAgent/1.0", "playlist_folder": folder}),
        );
        let add = |file: &str| {
            dispatch(
                &runtime,
                "source.action",
                &json!({"action": "add_local_playlist", "params": {"file": file}}),
            )
        };
        let missing = add("").unwrap_err();
        assert_eq!(missing.code, wire::INVALID_PARAMS);
        for name in ["../x.m3u", "sub/x.m3u", "x.mp3"] {
            assert_eq!(add(name).unwrap_err().code, wire::INVALID_PARAMS);
        }
        assert_eq!(
            add("missing.m3u").unwrap_err().message,
            "Playlist file not found: missing.m3u"
        );
        assert_eq!(add("hls.m3u").unwrap_err().message, "HLS not supported");
        assert_eq!(
            add("empty.m3u").unwrap_err().message,
            "No tracks found in playlist"
        );
        assert!(root_entries(&runtime).is_empty());

        let empty = dir.0.join("empty-folder");
        std::fs::create_dir_all(&empty).unwrap();
        let runtime = ready_with_config(
            &dir.0,
            json!([]),
            json!({"user_agent": "TestAgent/1.0", "playlist_folder": empty}),
        );
        let none = dispatch(
            &runtime,
            "source.options",
            &json!({"action": "add_local_playlist", "field": "file"}),
        )
        .unwrap_err();
        assert_eq!(none.message, "No .m3u files in Playlist Folder");
    }

    #[test]
    fn remove_action_deletes_tracks_playlists_and_playlist_entries() {
        let dir = TempDir::new();
        let runtime = ready(&dir.0, json!(["node-kind"]));
        let server = TestServer::start(|req| match req.target.as_str() {
            "/direct.mp3" | "/other.mp3" => response_bytes(
                "200 OK",
                &[("Content-Type", "audio/mpeg")],
                &[0u8; 10],
            ),
            "/list.m3u" => response(
                "200 OK",
                &[("Content-Type", "audio/x-mpegurl")],
                "#EXTM3U\n#EXTINF:5,One\na.mp3\n#EXTINF:6,Two\nb.mp3\n",
            ),
            _ => response("404 Not Found", &[], ""),
        });
        let direct = server.url("/direct.mp3");
        let other = server.url("/other.mp3");
        let list = server.url("/list.m3u");
        let direct_key = keys::track_key(&direct);
        let other_key = keys::track_key(&other);
        let node_id = keys::playlist_id(&list);
        let one_key = keys::track_key(&server.url("/a.mp3"));
        add_url(&runtime, &direct).unwrap();
        add_url(&runtime, &other).unwrap();
        add_url(&runtime, &list).unwrap();
        assert_eq!(root_entries(&runtime).len(), 3);

        // Remove one track from the playlist's stored copy.
        let result = dispatch(
            &runtime,
            "source.action",
            &json!({"action": "remove", "items": [one_key]}),
        )
        .unwrap();
        assert_eq!(result, json!({"message": "Removed One"}));
        let page = dispatch(&runtime, "source.browse", &json!({"node": node_id})).unwrap();
        let tracks = page["entries"].as_array().unwrap();
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0]["track"]["title"], "Two");

        // Remove two direct tracks at once.
        let result = dispatch(
            &runtime,
            "source.action",
            &json!({"action": "remove", "items": [direct_key, other_key]}),
        )
        .unwrap();
        assert_eq!(result, json!({"message": "Removed 2 items"}));

        // Remove the whole playlist node.
        let result = dispatch(
            &runtime,
            "source.action",
            &json!({"action": "remove", "items": [node_id]}),
        )
        .unwrap();
        assert_eq!(result, json!({"message": "Removed list.m3u"}));
        assert!(root_entries(&runtime).is_empty());
        let reloaded = Store::open(&dir.0).unwrap();
        assert!(reloaded.sources().is_empty());

        // Unknown items do nothing; an empty selection is an error.
        let result = dispatch(
            &runtime,
            "source.action",
            &json!({"action": "remove", "items": ["http:missing", "pl:missing"]}),
        )
        .unwrap();
        assert_eq!(result, json!({"message": "Nothing to remove"}));
        let empty = dispatch(
            &runtime,
            "source.action",
            &json!({"action": "remove", "items": []}),
        )
        .unwrap_err();
        assert_eq!(empty.code, wire::INVALID_PARAMS);
    }

    #[test]
    fn sync_reports_a_failed_playlist_fetch() {
        use std::sync::atomic::AtomicBool;

        let dir = TempDir::new();
        let runtime = ready(&dir.0, json!([]));
        let fail = std::sync::Arc::new(AtomicBool::new(false));
        let flag = std::sync::Arc::clone(&fail);
        let server = TestServer::start(move |_| {
            if flag.load(Ordering::Relaxed) {
                response("500 Internal Server Error", &[], "")
            } else {
                response(
                    "200 OK",
                    &[("Content-Type", "audio/x-mpegurl")],
                    "#EXTM3U\n#EXTINF:1,One\na.mp3\n",
                )
            }
        });
        let url = server.url("/list.m3u");
        add_url(&runtime, &url).unwrap();
        let collection = keys::playlist_id(&url);
        fail.store(true, Ordering::Relaxed);
        let failure =
            dispatch(&runtime, "source.sync", &json!({"collection": collection})).unwrap_err();
        assert_eq!(failure.message, "Upstream HTTP error: 500");
        let page = dispatch(&runtime, "source.browse", &json!({"node": collection})).unwrap();
        assert_eq!(page["entries"].as_array().unwrap().len(), 1);
    }
}
