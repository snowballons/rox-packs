//! Long-running work: download, refresh-all and OPML import jobs.
//!
//! A job runs on its own thread and keeps its progress under a mutex. The
//! host polls `source.job` about once a second. The final poll answers the
//! outcome, and the job is dropped then.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{BufWriter, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use serde_json::{Map, Value, json};

use crate::feed::ParseOptions;
use crate::http::{DownloadError, HttpClient};
use crate::keys;
use crate::refresh::{FeedRefresher, RefreshSource};
use crate::store::{Store, now_unix};
use crate::stream;

/// Read timeout for a download: long enough for a slow CDN, short enough to
/// notice a dead socket.
const DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(60);
/// A feed refresh inside a job uses the usual feed budget.
const JOB_FEED_TIMEOUT: Duration = Duration::from_secs(15);

static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

/// Why a download item failed.
enum ItemFailure {
    Retry(String),
    Fatal(String),
    Cancelled,
}

#[derive(Clone)]
struct JobState {
    done: u64,
    total: u64,
    text: String,
    finished: bool,
    error: Option<String>,
    message: Option<String>,
    reveal: Option<String>,
    flags: Option<Value>,
}

impl Default for JobState {
    fn default() -> Self {
        Self {
            done: 0,
            total: 0,
            text: String::new(),
            finished: false,
            error: None,
            message: None,
            reveal: None,
            flags: None,
        }
    }
}

impl JobState {
    fn terminal(&self) -> bool {
        self.finished || self.error.is_some()
    }

    fn to_json(&self) -> Value {
        let mut map = Map::new();
        map.insert("done".to_string(), json!(self.done));
        map.insert("total".to_string(), json!(self.total));
        map.insert("text".to_string(), json!(crate::wire::clip(&self.text)));
        if let Some(error) = &self.error {
            map.insert("error".to_string(), json!(crate::wire::clip(error)));
        } else if self.finished {
            map.insert("finished".to_string(), json!(true));
            if let Some(message) = &self.message {
                map.insert("message".to_string(), json!(crate::wire::clip(message)));
            }
            if let Some(reveal) = &self.reveal {
                map.insert("reveal".to_string(), json!(reveal));
            }
            if let Some(flags) = &self.flags {
                map.insert("flags".to_string(), flags.clone());
            }
        } else {
            map.insert("finished".to_string(), json!(false));
        }
        Value::Object(map)
    }
}

struct JobEntry {
    state: Mutex<JobState>,
    cancel: Arc<AtomicBool>,
}

#[derive(Default)]
struct JobsInner {
    next: u64,
    entries: HashMap<String, Arc<JobEntry>>,
}

/// Job table shared by every handler call. Jobs die with the process.
#[derive(Clone, Default)]
pub struct Jobs {
    inner: Arc<Mutex<JobsInner>>,
}

impl std::fmt::Debug for Jobs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Jobs")
    }
}

/// Handle handed to the worker thread.
pub struct JobContext {
    entry: Arc<JobEntry>,
}

impl JobContext {
    pub fn cancelled(&self) -> bool {
        self.entry.cancel.load(Ordering::Relaxed)
    }

    pub fn set_total(&self, total: u64) {
        let mut state = self.entry.state.lock().unwrap_or_else(|e| e.into_inner());
        state.total = total;
    }

    pub fn progress(&self, done: u64, text: impl Into<String>) {
        let mut state = self.entry.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.terminal() {
            return;
        }
        state.done = done;
        state.text = text.into();
    }

    pub fn finish(&self, message: impl Into<String>, reveal: Option<String>, flags: Option<Value>) {
        let mut state = self.entry.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.terminal() {
            return;
        }
        state.finished = true;
        state.message = Some(message.into());
        state.reveal = reveal;
        state.flags = flags;
        state.text.clear();
    }

    pub fn fail(&self, error: impl Into<String>) {
        let mut state = self.entry.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.terminal() {
            return;
        }
        state.error = Some(error.into());
        state.text.clear();
    }
}

impl Jobs {
    pub fn new() -> Self {
        Self::default()
    }

    /// Start a job on its own thread and return its id.
    pub fn start<F>(&self, work: F) -> String
    where
        F: FnOnce(JobContext) + Send + 'static,
    {
        let entry = Arc::new(JobEntry {
            state: Mutex::new(JobState::default()),
            cancel: Arc::new(AtomicBool::new(false)),
        });
        let id = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.next += 1;
            let id = format!("j{}", inner.next);
            inner.entries.insert(id.clone(), Arc::clone(&entry));
            id
        };
        let thread_entry = Arc::clone(&entry);
        let spawned = thread::Builder::new()
            .name("podcast-job".to_string())
            .spawn(move || {
                let ctx = JobContext {
                    entry: thread_entry,
                };
                work(ctx);
            });
        if spawned.is_err() {
            self.inner
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entries
                .remove(&id);
            return String::new();
        }
        id
    }

    /// Current state of a job. An ended job is dropped after this poll.
    pub fn poll(&self, id: &str) -> Result<Value, String> {
        let entry = {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.entries.get(id).cloned()
        }
        .ok_or_else(|| format!("Unknown job: {id}"))?;
        let state = entry.state.lock().unwrap_or_else(|e| e.into_inner());
        let answer = state.to_json();
        let terminal = state.terminal();
        drop(state);
        if terminal {
            self.inner
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entries
                .remove(id);
        }
        Ok(answer)
    }

    /// Ask a job to stop. The next poll answers an error.
    pub fn cancel(&self, id: &str) -> Result<(), String> {
        let entry = {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.entries.get(id).cloned()
        }
        .ok_or_else(|| format!("Unknown job: {id}"))?;
        entry.cancel.store(true, Ordering::Relaxed);
        let mut state = entry.state.lock().unwrap_or_else(|e| e.into_inner());
        if !state.terminal() {
            state.error = Some("Cancelled".to_string());
            state.text.clear();
        }
        Ok(())
    }
}

/// Download folder for a show: the configured `download_dir` when set, else
/// `data_dir/downloads/<show_key>`.
pub fn item_directory(
    data_dir: &Path,
    download_dir: Option<&Path>,
    show_key: &str,
) -> PathBuf {
    match download_dir {
        Some(dir) => dir.to_path_buf(),
        None => data_dir.join("downloads").join(show_key),
    }
}

/// Root that may hold downloads, for remove-download containment checks.
pub fn download_root(data_dir: &Path, download_dir: Option<&Path>) -> PathBuf {
    match download_dir {
        Some(dir) => dir.to_path_buf(),
        None => data_dir.join("downloads"),
    }
}

/// One file per episode key, safe on Windows too, with the URL's extension.
pub fn download_file_name(key: &str, url: &str) -> String {
    let safe: String = key
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let hint = stream::hint_for_url(url);
    if hint.is_empty() {
        safe
    } else {
        format!("{safe}.{hint}")
    }
}

/// True when `path` is inside `root` after resolving symlinks.
pub fn is_inside_root(root: &Path, path: &Path) -> bool {
    let root_real = fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
    let path_real = match fs::canonicalize(path) {
        Ok(real) => real,
        Err(_) => {
            // A missing file: resolve the parent so a symlinked folder still
            // cannot escape the root.
            match (path.parent(), path.file_name()) {
                (Some(parent), Some(name)) => match fs::canonicalize(parent) {
                    Ok(parent_real) => parent_real.join(name),
                    Err(_) => return false,
                },
                _ => return false,
            }
        }
    };
    path_real.starts_with(&root_real)
}

/// Delete stale `.tmp-*` files under the download root on startup.
pub fn clean_stale_temps(root: &Path) {
    let Ok(entries) = fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        if kind.is_dir() {
            clean_stale_temps(&path);
        } else if kind.is_file()
            && path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with(".tmp-"))
        {
            let _ = fs::remove_file(&path);
        }
    }
}

// ---------------------------------------------------------------------------
// Download job

pub struct DownloadItem {
    pub key: String,
    pub title: String,
    pub url: String,
    pub show_key: String,
}

pub struct DownloadSetup {
    pub data_dir: PathBuf,
    pub download_dir: Option<PathBuf>,
    pub store: Arc<Store>,
    pub http: HttpClient,
    pub items: Vec<DownloadItem>,
}

fn write_file_item(
    setup: &DownloadSetup,
    item: &DownloadItem,
    cancelled: &dyn Fn() -> bool,
) -> Result<PathBuf, ItemFailure> {
    let dir = item_directory(&setup.data_dir, setup.download_dir.as_deref(), &item.show_key);
    fs::create_dir_all(&dir).map_err(|error| {
        ItemFailure::Fatal(format!("Cannot create download folder: {error}"))
    })?;
    let target = dir.join(download_file_name(&item.key, &item.url));
    let nonce = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
    let temp_name = format!(
        ".tmp-{}-{}-{}",
        item.key.replace(':', "_"),
        std::process::id(),
        nonce
    );
    let temp = dir.join(temp_name);
    let result = (|| -> Result<(), ItemFailure> {
        let file = fs::File::create(&temp).map_err(|error| {
            ItemFailure::Fatal(format!("Cannot create download file: {error}"))
        })?;
        let mut writer = BufWriter::new(file);
        let mut progress = |_bytes: u64| {};
        setup
            .http
            .get_to_writer(&item.url, DOWNLOAD_TIMEOUT, &mut writer, &mut progress, cancelled)
            .map_err(|error| match error {
                DownloadError::Cancelled => ItemFailure::Cancelled,
                DownloadError::Io(error) => {
                    ItemFailure::Fatal(format!("Cannot write download: {error}"))
                }
                DownloadError::Http(error) => ItemFailure::Retry(error.0),
            })?;
        writer
            .flush()
            .map_err(|error| ItemFailure::Fatal(format!("Cannot write download: {error}")))?;
        drop(writer);
        if target.exists() {
            fs::remove_file(&target).map_err(|error| {
                ItemFailure::Fatal(format!("Cannot replace download: {error}"))
            })?;
        }
        fs::rename(&temp, &target)
            .map_err(|error| ItemFailure::Fatal(format!("Cannot save download: {error}")))?;
        Ok(())
    })();
    match result {
        Ok(()) => Ok(target),
        Err(failure) => {
            let _ = fs::remove_file(&temp);
            Err(failure)
        }
    }
}

/// Download every item one at a time. A failed episode does not stop the
/// rest; a local disk error does.
pub fn run_download(ctx: JobContext, setup: DownloadSetup) {
    let total = setup.items.len() as u64;
    ctx.set_total(total);
    let mut done = 0u64;
    let mut ok = 0u64;
    let mut failed = 0u64;
    let mut flags = Map::new();
    let cancelled = {
        let entry_cancel = ctx.entry.cancel.clone();
        move || entry_cancel.load(Ordering::Relaxed)
    };

    for item in &setup.items {
        if ctx.cancelled() {
            ctx.fail("Cancelled");
            return;
        }
        ctx.progress(done, format!("Downloading {}", item.title));
        match write_file_item(&setup, item, &cancelled) {
            Ok(path) => {
                let stored = path.to_string_lossy().into_owned();
                if let Err(error) = setup.store.set_episode_downloaded(&item.key, Some(&stored)) {
                    ctx.fail(format!("Database error: {error}"));
                    return;
                }
                ok += 1;
                flags.insert(item.key.clone(), json!(["downloaded"]));
            }
            Err(ItemFailure::Retry(_)) => {
                failed += 1;
                flags.insert(item.key.clone(), json!([]));
            }
            Err(ItemFailure::Fatal(message)) => {
                ctx.fail(message);
                return;
            }
            Err(ItemFailure::Cancelled) => {
                ctx.fail("Cancelled");
                return;
            }
        }
        done += 1;
        ctx.progress(done, format!("Downloaded {}", item.title));
    }

    let message = if failed == 0 {
        format!("Downloaded {ok} episode(s)")
    } else {
        format!("Downloaded {ok}, failed {failed}")
    };
    ctx.finish(message, None, Some(Value::Object(flags)));
}

// ---------------------------------------------------------------------------
// Refresh-all job

pub struct RefreshSetup {
    pub store: Arc<Store>,
    pub refresher: Arc<FeedRefresher>,
    pub options: ParseOptions,
}

/// Refresh every subscribed feed. Individual failures are counted, not fatal.
pub fn run_refresh(ctx: JobContext, setup: RefreshSetup) {
    let urls = match setup.store.subscription_feed_urls() {
        Ok(urls) => urls,
        Err(error) => {
            ctx.fail(format!("Database error: {error}"));
            return;
        }
    };
    ctx.set_total(urls.len() as u64);
    let mut changed = 0u64;
    let mut failed = 0u64;
    for (index, url) in urls.iter().enumerate() {
        if ctx.cancelled() {
            ctx.fail("Cancelled");
            return;
        }
        ctx.progress(index as u64, format!("Refreshing feed {}", index + 1));
        match setup
            .refresher
            .refresh(&setup.store, url, true, JOB_FEED_TIMEOUT, &setup.options)
        {
            Ok(result) => {
                if result.source == RefreshSource::Fresh {
                    changed += 1;
                }
            }
            Err(_) => failed += 1,
        }
        ctx.progress((index + 1) as u64, format!("Refreshed {} of {}", index + 1, urls.len()));
    }
    let total = urls.len();
    let message = format!(
        "Refreshed {total} podcasts: {changed} changed, {failed} failed"
    );
    ctx.finish(message, None, None);
}

// ---------------------------------------------------------------------------
// OPML import job

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportFeed {
    pub url: String,
    pub title: String,
}

pub struct ImportSetup {
    pub store: Arc<Store>,
    pub refresher: Arc<FeedRefresher>,
    pub options: ParseOptions,
    pub feeds: Vec<ImportFeed>,
}

/// Fetch one feed, cache its show row, and subscribe it. Returns the show id.
pub fn subscribe_one(
    store: &Store,
    refresher: &FeedRefresher,
    options: &ParseOptions,
    timeout: Duration,
    feed_url: &str,
    hint_title: &str,
) -> Result<String, String> {
    refresher
        .refresh(store, feed_url, true, timeout, options)
        .map_err(|error| error.0)?;
    let show_id = keys::show_id(feed_url);
    let show_key = keys::show_key(feed_url);
    let show = store.show_by_key(&show_key).map_err(|e| e.to_string())?;
    let title = show
        .as_ref()
        .map(|show| show.title.clone())
        .filter(|title| !title.is_empty())
        .unwrap_or_else(|| hint_title.to_string());
    let author = show
        .as_ref()
        .map(|show| show.author.clone())
        .unwrap_or_default();
    let artwork = show
        .as_ref()
        .map(|show| show.artwork.clone())
        .unwrap_or_default();
    let genre = show
        .as_ref()
        .map(|show| show.genre.clone())
        .unwrap_or_default();
    let link = store.show_link(&show_key).map_err(|e| e.to_string())?;
    store
        .add_subscription(
            feed_url,
            &title,
            &author,
            &artwork,
            &genre,
            link.as_deref(),
        )
        .map_err(|e| e.to_string())?;
    Ok(show_id)
}

/// Subscribe every outlined feed. Failures are counted, not fatal.
pub fn run_import(ctx: JobContext, setup: ImportSetup) {
    let total = setup.feeds.len() as u64;
    ctx.set_total(total);
    let mut ok = 0u64;
    let mut failed = 0u64;
    let mut flags = Map::new();
    for (index, feed) in setup.feeds.iter().enumerate() {
        if ctx.cancelled() {
            ctx.fail("Cancelled");
            return;
        }
        ctx.progress(
            index as u64,
            if feed.title.is_empty() {
                format!("Subscribing {}", feed.url)
            } else {
                format!("Subscribing {}", feed.title)
            },
        );
        match subscribe_one(
            &setup.store,
            &setup.refresher,
            &setup.options,
            JOB_FEED_TIMEOUT,
            &feed.url,
            &feed.title,
        ) {
            Ok(show_id) => {
                ok += 1;
                flags.insert(show_id, json!(["subscribed"]));
            }
            Err(_) => failed += 1,
        }
        ctx.progress((index + 1) as u64, format!("Imported {} of {}", index + 1, setup.feeds.len()));
    }
    let message = if failed == 0 {
        format!("Imported {ok} podcast(s)")
    } else {
        format!("Imported {ok}, failed {failed}")
    };
    ctx.finish(message, None, Some(Value::Object(flags)));
}

/// Read the `xmlUrl` values (and titles) from an OPML document.
pub fn parse_opml(text: &str) -> Vec<ImportFeed> {
    use quick_xml::Reader;
    use quick_xml::events::Event;

    let mut reader = Reader::from_str(text);
    let mut feeds: Vec<ImportFeed> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    loop {
        match reader.read_event() {
            Ok(Event::Start(event)) | Ok(Event::Empty(event)) => {
                let name = String::from_utf8_lossy(event.name().as_ref()).to_ascii_lowercase();
                if name != "outline" && !name.ends_with(":outline") {
                    continue;
                }
                let mut xml_url: Option<String> = None;
                let mut title = String::new();
                for attr in event.attributes().flatten() {
                    let key = String::from_utf8_lossy(attr.key.as_ref()).to_ascii_lowercase();
                    let value = attr
                        .unescape_value()
                        .map(|value| value.trim().to_string())
                        .unwrap_or_default();
                    match key.as_str() {
                        "xmlurl" => xml_url = Some(value),
                        "title" | "text" => {
                            if title.is_empty() {
                                title = value;
                            }
                        }
                        _ => {}
                    }
                }
                if let Some(url) = xml_url.filter(|url| !url.is_empty()) {
                    if seen.insert(url.clone()) {
                        feeds.push(ImportFeed { url, title });
                    }
                }
            }
            Ok(Event::Eof) | Err(_) => break,
            _ => {}
        }
    }
    feeds
}

/// Build an OPML document for the current subscriptions.
pub fn build_opml(shows: &[(String, String)]) -> String {
    let mut out = String::new();
    out.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    out.push_str("<opml version=\"2.0\">\n");
    out.push_str("  <head>\n    <title>Podcasts</title>\n");
    out.push_str(&format!(
        "    <dateCreated>{}</dateCreated>\n",
        now_unix()
    ));
    out.push_str("  </head>\n  <body>\n");
    for (title, feed_url) in shows {
        let title = xml_escape(title);
        let feed_url = xml_escape(feed_url);
        out.push_str(&format!(
            "    <outline type=\"rss\" text=\"{title}\" title=\"{title}\" xmlUrl=\"{feed_url}\"/>\n"
        ));
    }
    out.push_str("  </body>\n</opml>\n");
    out
}

fn xml_escape(text: &str) -> String {
    text.chars()
        .map(|c| match c {
            '&' => "&amp;".to_string(),
            '<' => "&lt;".to_string(),
            '>' => "&gt;".to_string(),
            '"' => "&quot;".to_string(),
            '\'' => "&apos;".to_string(),
            other => other.to_string(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn download_names_are_safe_and_use_the_url_extension() {
        let name = download_file_name("ep:abc:def", "https://cdn.example/a.mp3?token=1");
        assert_eq!(name, "ep_abc_def.mp3");
        assert_eq!(download_file_name("ep:a:b", "https://cdn.example/stream"), "ep_a_b");
    }

    #[test]
    fn containment_refuses_paths_outside_the_root() {
        let root = std::env::temp_dir().join(format!(
            "rox-podcast-root-test-{}",
            std::process::id()
        ));
        let inside = root.join("show").join("a.mp3");
        let outside = std::env::temp_dir().join("rox-podcast-outside-test.mp3");
        let _ = fs::create_dir_all(inside.parent().unwrap());
        fs::write(&inside, b"x").unwrap();
        fs::write(&outside, b"y").unwrap();
        assert!(is_inside_root(&root, &inside));
        assert!(!is_inside_root(&root, &outside));
        assert!(!is_inside_root(&root, &root.join("../escape.mp3")));
        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_file(&outside);
    }

    #[test]
    fn stale_temps_are_removed_but_real_files_stay() {
        let dir = std::env::temp_dir().join(format!(
            "rox-podcast-temps-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join(".tmp-ep_a-1"), b"x").unwrap();
        fs::write(dir.join("ep_a.mp3"), b"ok").unwrap();
        clean_stale_temps(&dir);
        assert!(!dir.join(".tmp-ep_a-1").exists());
        assert!(dir.join("ep_a.mp3").exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn opml_parses_outlines_and_round_trips() {
        let feeds = vec![
            ("Show & One".to_string(), "https://example.com/a.xml?x=1&y=2".to_string()),
            ("Show Two".to_string(), "https://example.com/b.xml".to_string()),
        ];
        let doc = build_opml(&feeds);
        let parsed = parse_opml(&doc);
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].url, "https://example.com/a.xml?x=1&y=2");
        assert_eq!(parsed[0].title, "Show & One");
        assert_eq!(parsed[1].url, "https://example.com/b.xml");
    }

    #[test]
    fn opml_skips_outlines_without_a_feed_url_and_dedups() {
        let text = r#"<opml><body>
            <outline text="folder">
              <outline text="A" xmlUrl="https://e.com/f.xml"/>
              <outline text="A2" xmlUrl="https://e.com/f.xml"/>
              <outline text="web" htmlUrl="https://e.com"/>
            </outline>
        </body></opml>"#;
        let feeds = parse_opml(text);
        assert_eq!(feeds.len(), 1);
        assert_eq!(feeds[0].url, "https://e.com/f.xml");
        assert_eq!(feeds[0].title, "A");
    }
}
