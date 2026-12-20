//! JSON persistence under `data_dir/sources.json`.
//!
//! One file holds every added playlist and direct file source. Writes are
//! atomic: write `sources.json.tmp`, flush, then rename over `sources.json`.

use std::fmt;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::playlist::Entry as PlaylistEntry;

pub const STORE_FILE: &str = "sources.json";
pub const STORE_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SourceKind {
    Playlist,
    Local,
    File,
}

/// One stored playlist entry (a track).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredEntry {
    pub key: String,
    pub url: String,
    pub title: String,
    #[serde(default)]
    pub duration_ms: u32,
}

/// One added source: a playlist node or a direct file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Source {
    pub id: String,
    pub kind: SourceKind,
    pub url: String,
    pub title: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub entries: Vec<StoredEntry>,
}

impl Source {
    pub fn is_playlist(&self) -> bool {
        matches!(self.kind, SourceKind::Playlist | SourceKind::Local)
    }

    pub fn is_local_playlist(&self) -> bool {
        self.kind == SourceKind::Local
    }
}

/// A resolved track for `source.open` and `source.link`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackRef {
    pub key: String,
    pub url: String,
    pub title: String,
    pub album: String,
    pub track_no: u16,
    pub duration_ms: u32,
}

#[derive(Debug, Serialize, Deserialize)]
struct StoreFile {
    version: u32,
    sources: Vec<Source>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreError(pub String);

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for StoreError {}

impl From<std::io::Error> for StoreError {
    fn from(error: std::io::Error) -> Self {
        Self(error.to_string())
    }
}

pub type Result<T> = std::result::Result<T, StoreError>;

pub struct Store {
    path: PathBuf,
    sources: Vec<Source>,
}

impl fmt::Debug for Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Store")
            .field("path", &self.path)
            .field("sources", &self.sources.len())
            .finish()
    }
}

impl Store {
    /// Open `{data_dir}/sources.json`. A missing file is an empty store.
    pub fn open(data_dir: &Path) -> Result<Self> {
        let path = data_dir.join(STORE_FILE);
        let sources = match std::fs::read(&path) {
            Ok(bytes) => parse_store(&bytes)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(StoreError::from(error)),
        };
        Ok(Self { path, sources })
    }

    pub fn sources(&self) -> &[Source] {
        &self.sources
    }

    pub fn find_source(&self, id: &str) -> Option<&Source> {
        self.sources.iter().find(|source| source.id == id)
    }

    /// Resolve a track key to its URL and track fields.
    pub fn find_track(&self, key: &str) -> Option<TrackRef> {
        for source in &self.sources {
            match source.kind {
                SourceKind::File => {
                    if source.id == key {
                        return Some(TrackRef {
                            key: source.id.clone(),
                            url: source.url.clone(),
                            title: source.title.clone(),
                            album: String::new(),
                            track_no: 0,
                            duration_ms: 0,
                        });
                    }
                }
                SourceKind::Playlist | SourceKind::Local => {
                    for (index, entry) in source.entries.iter().enumerate() {
                        if entry.key == key {
                            return Some(TrackRef {
                                key: entry.key.clone(),
                                url: entry.url.clone(),
                                title: entry.title.clone(),
                                album: source.title.clone(),
                                track_no: index.saturating_add(1).min(u16::MAX as usize) as u16,
                                duration_ms: entry.duration_ms,
                            });
                        }
                    }
                }
            }
        }
        None
    }

    /// Add a source, or replace an existing source with the same id.
    /// Returns true when an existing source was replaced.
    pub fn upsert(&mut self, source: Source) -> bool {
        if let Some(existing) = self
            .sources
            .iter_mut()
            .find(|existing| existing.id == source.id)
        {
            *existing = source;
            return true;
        }
        self.sources.push(source);
        false
    }

    /// Remove a source by id and return it when it was present.
    pub fn remove_source(&mut self, id: &str) -> Option<Source> {
        let index = self.sources.iter().position(|source| source.id == id)?;
        Some(self.sources.remove(index))
    }

    /// Remove every playlist entry with the given track key.
    /// Returns the number of entries removed.
    pub fn remove_track_entries(&mut self, key: &str) -> usize {
        let mut removed = 0;
        for source in &mut self.sources {
            if !source.is_playlist() {
                continue;
            }
            let before = source.entries.len();
            source.entries.retain(|entry| entry.key != key);
            removed += before - source.entries.len();
        }
        removed
    }

    /// Replace the entries of a playlist source. False when it is gone.
    pub fn replace_entries(&mut self, id: &str, entries: Vec<StoredEntry>) -> bool {
        let Some(source) = self.sources.iter_mut().find(|source| source.id == id) else {
            return false;
        };
        if !source.is_playlist() {
            return false;
        }
        source.entries = entries;
        true
    }

    /// Write the store atomically.
    pub fn save(&self) -> Result<()> {
        let file = StoreFile {
            version: STORE_VERSION,
            sources: self.sources.clone(),
        };
        let json = serde_json::to_vec_pretty(&file)
            .map_err(|error| StoreError(format!("Cannot encode store: {error}")))?;
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp = self.path.with_extension("json.tmp");
        {
            use std::io::Write as _;
            let mut out = std::fs::File::create(&tmp)?;
            out.write_all(&json)?;
            out.flush()?;
        }
        std::fs::rename(&tmp, &self.path)?;
        Ok(())
    }
}

fn parse_store(bytes: &[u8]) -> Result<Vec<Source>> {
    let file: StoreFile = serde_json::from_slice(bytes)
        .map_err(|error| StoreError(format!("Cannot read store: {error}")))?;
    if file.version > STORE_VERSION {
        return Err(StoreError(format!(
            "Unsupported store version: {}",
            file.version
        )));
    }
    Ok(file.sources)
}

/// Entry list for a playlist source from parsed M3U entries.
pub fn stored_entries(entries: &[PlaylistEntry]) -> Vec<StoredEntry> {
    let mut out = Vec::with_capacity(entries.len());
    for entry in entries {
        let key = crate::keys::track_key(&entry.url);
        if out.iter().any(|stored: &StoredEntry| stored.key == key) {
            continue;
        }
        out.push(StoredEntry {
            key,
            url: entry.url.trim().to_string(),
            title: entry.title.clone(),
            duration_ms: entry.duration_ms(),
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "rox-http-playlists-store-test-{}-{}",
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

    fn playlist_source(id: &str, url: &str) -> Source {
        Source {
            id: id.to_string(),
            kind: SourceKind::Playlist,
            url: url.to_string(),
            title: "List".to_string(),
            entries: vec![StoredEntry {
                key: crate::keys::track_key("https://example.com/a.mp3"),
                url: "https://example.com/a.mp3".to_string(),
                title: "A".to_string(),
                duration_ms: 1000,
            }],
        }
    }

    #[test]
    fn missing_file_is_an_empty_store() {
        let dir = TempDir::new();
        let store = Store::open(&dir.0).unwrap();
        assert!(store.sources().is_empty());
    }

    #[test]
    fn save_and_reload_round_trip() {
        let dir = TempDir::new();
        let mut store = Store::open(&dir.0).unwrap();
        assert!(!store.upsert(playlist_source("pl:1", "https://example.com/list.m3u")));
        store.save().unwrap();

        let text = std::fs::read_to_string(dir.0.join(STORE_FILE)).unwrap();
        let value: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(value["version"], 1);
        assert_eq!(value["sources"][0]["kind"], "playlist");
        assert!(value["sources"][0].get("entries").is_some());

        let reloaded = Store::open(&dir.0).unwrap();
        assert_eq!(reloaded.sources(), store.sources());
        assert!(!dir.0.join("sources.json.tmp").exists());
    }

    #[test]
    fn file_source_omits_entries_and_upsert_replaces() {
        let dir = TempDir::new();
        let mut store = Store::open(&dir.0).unwrap();
        let file = Source {
            id: crate::keys::track_key("https://example.com/a.mp3"),
            kind: SourceKind::File,
            url: "https://example.com/a.mp3".to_string(),
            title: "a.mp3".to_string(),
            entries: Vec::new(),
        };
        assert!(!store.upsert(file.clone()));
        assert!(store.upsert(file.clone()));
        assert_eq!(store.sources().len(), 1);
        store.save().unwrap();
        let text = std::fs::read_to_string(dir.0.join(STORE_FILE)).unwrap();
        assert!(!text.contains("entries"));
        assert!(store.find_source(&file.id).is_some());
        let track = store.find_track(&file.id).unwrap();
        assert_eq!(track.url, "https://example.com/a.mp3");
        assert_eq!(track.album, "");
    }

    #[test]
    fn find_track_reads_playlist_fields() {
        let dir = TempDir::new();
        let mut store = Store::open(&dir.0).unwrap();
        store.upsert(playlist_source("pl:1", "https://example.com/list.m3u"));
        let key = crate::keys::track_key("https://example.com/a.mp3");
        let track = store.find_track(&key).unwrap();
        assert_eq!(track.album, "List");
        assert_eq!(track.track_no, 1);
        assert_eq!(track.duration_ms, 1000);
        assert!(store.find_track("http:missing").is_none());
    }

    #[test]
    fn remove_source_and_track_entries() {
        let dir = TempDir::new();
        let mut store = Store::open(&dir.0).unwrap();
        let mut playlist = playlist_source("pl:1", "https://example.com/list.m3u");
        playlist.entries.push(StoredEntry {
            key: crate::keys::track_key("https://example.com/b.mp3"),
            url: "https://example.com/b.mp3".to_string(),
            title: "B".to_string(),
            duration_ms: 0,
        });
        store.upsert(playlist);
        let key = crate::keys::track_key("https://example.com/a.mp3");
        assert_eq!(store.remove_track_entries(&key), 1);
        assert_eq!(store.sources()[0].entries.len(), 1);
        assert_eq!(store.remove_track_entries(&key), 0);
        assert_eq!(store.remove_source("pl:1").unwrap().title, "List");
        assert!(store.find_source("pl:1").is_none());
        assert!(store.remove_source("pl:1").is_none());
    }

    #[test]
    fn replace_entries_keeps_the_source() {
        let dir = TempDir::new();
        let mut store = Store::open(&dir.0).unwrap();
        store.upsert(playlist_source("pl:1", "https://example.com/list.m3u"));
        assert!(store.replace_entries("pl:1", Vec::new()));
        assert!(store.sources()[0].entries.is_empty());
        assert!(!store.replace_entries("pl:missing", Vec::new()));
    }

    #[test]
    fn local_playlist_round_trips_and_resolves_tracks() {
        let dir = TempDir::new();
        let mut store = Store::open(&dir.0).unwrap();
        let local = Source {
            id: crate::keys::local_playlist_id("/music/list.m3u"),
            kind: SourceKind::Local,
            url: "/music/list.m3u".to_string(),
            title: "list.m3u".to_string(),
            entries: playlist_source("pl:1", "https://example.com/x").entries,
        };
        let id = local.id.clone();
        store.upsert(local);
        store.save().unwrap();
        let mut reloaded = Store::open(&dir.0).unwrap();
        let source = reloaded.find_source(&id).unwrap();
        assert_eq!(source.kind, SourceKind::Local);
        assert!(source.is_playlist());
        assert!(source.is_local_playlist());
        let key = crate::keys::track_key("https://example.com/a.mp3");
        let track = reloaded.find_track(&key).unwrap();
        assert_eq!(track.album, "list.m3u");
        assert!(reloaded.replace_entries(&id, Vec::new()));
        assert!(reloaded.find_source(&id).unwrap().entries.is_empty());
    }

    #[test]
    fn stored_entries_deduplicate_and_convert_durations() {
        let entries = vec![
            PlaylistEntry {
                url: "https://example.com/a.mp3".to_string(),
                title: "A".to_string(),
                duration_secs: Some(12.5),
            },
            PlaylistEntry {
                url: " https://example.com/a.mp3 ".to_string(),
                title: "Dup".to_string(),
                duration_secs: None,
            },
            PlaylistEntry {
                url: "https://example.com/b.mp3".to_string(),
                title: "B".to_string(),
                duration_secs: None,
            },
        ];
        let stored = stored_entries(&entries);
        assert_eq!(stored.len(), 2);
        assert_eq!(stored[0].duration_ms, 12_500);
        assert_eq!(stored[0].title, "A");
        assert_eq!(stored[1].duration_ms, 0);
    }

    #[test]
    fn bad_json_and_future_version_are_errors() {
        let dir = TempDir::new();
        std::fs::write(dir.0.join(STORE_FILE), b"not json").unwrap();
        assert!(Store::open(&dir.0).is_err());
        std::fs::write(dir.0.join(STORE_FILE), br#"{"version": 99, "sources": []}"#).unwrap();
        assert!(Store::open(&dir.0).is_err());
    }
}
