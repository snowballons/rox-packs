//! SQLite persistence under `data_dir`.
//!
//! The Python plugin already creates `subscriptions`, `shows` and `feed_cache`.
//! This module keeps those tables, adds the rewrite's columns and tables, and
//! runs versioned migrations through `PRAGMA user_version`.

use std::fmt;
use std::path::Path;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OptionalExtension};
use sha2::{Digest, Sha256};

use crate::feed::ParsedFeed;

pub const DB_FILE: &str = "podcasts.db";
pub const SCHEMA_VERSION: i64 = 5;
/// Episode rows of shows that are neither subscribed nor synced this long
/// are pruned from the local index.
pub const PRUNE_AFTER_SECS: i64 = 90 * 24 * 60 * 60;

/// Folded text for case-insensitive search.
pub fn fold_text(text: &str) -> String {
    text.to_lowercase()
}

/// First 24 hex characters of SHA-256 of the UTF-8 text.
pub fn short_hash(text: &str) -> String {
    let digest = Sha256::digest(text.as_bytes());
    let mut out = String::with_capacity(24);
    for byte in &digest[..12] {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

/// Show key for a feed URL: trimmed of outer spaces only.
pub fn show_key(feed_url: &str) -> String {
    short_hash(feed_url.trim())
}

pub fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[derive(Debug)]
pub struct StoreError(String);

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for StoreError {}

impl From<rusqlite::Error> for StoreError {
    fn from(error: rusqlite::Error) -> Self {
        Self(error.to_string())
    }
}

impl From<std::io::Error> for StoreError {
    fn from(error: std::io::Error) -> Self {
        Self(error.to_string())
    }
}

pub type Result<T> = std::result::Result<T, StoreError>;

/// Old Python `feed_cache.xml_data`: a text column holding raw bytes decoded
/// as latin-1. Recover the original bytes when every character fits in one
/// byte; otherwise keep the UTF-8 bytes as they are.
fn text_to_body(text: &str) -> Vec<u8> {
    if text.chars().all(|c| (c as u32) <= 0xFF) {
        text.chars().map(|c| c as u8).collect()
    } else {
        text.as_bytes().to_vec()
    }
}

/// Raw bytes as the latin-1 text the Python plugin stored.
#[cfg(test)]
fn body_to_text(body: &[u8]) -> String {
    body.iter().map(|&b| b as char).collect()
}

pub struct Store {
    conn: Mutex<Connection>,
}

impl fmt::Debug for Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Store")
    }
}

impl Store {
    /// Open `{data_dir}/podcasts.db` and run migrations. No network here.
    pub fn open(data_dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(data_dir)?;
        let path = data_dir.join(DB_FILE);
        let mut conn = Connection::open(path)?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        migrate(&mut conn)?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    /// Version recorded in `PRAGMA user_version`.
    pub fn user_version(&self) -> Result<i64> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        Ok(conn.query_row("PRAGMA user_version", [], |row| row.get(0))?)
    }

    /// Feed URLs of all subscriptions, newest subscribed first.
    pub fn subscription_feed_urls(&self) -> Result<Vec<String>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn.prepare(
            "SELECT feed_url FROM subscriptions ORDER BY subscribed_at DESC, feed_url ASC",
        )?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        let mut urls = Vec::new();
        for row in rows {
            urls.push(row?);
        }
        Ok(urls)
    }

    /// Show key of a feed URL in `shows`, `subscriptions`, or by current URL.
    pub fn feed_url_for_key(&self, key: &str) -> Result<Option<String>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let found: Option<String> = conn
            .query_row(
                "SELECT feed_url FROM subscriptions WHERE show_key = ?1 \
                 UNION SELECT feed_url FROM shows WHERE show_key = ?1 \
                 LIMIT 1",
                [key],
                |row| row.get(0),
            )
            .optional()?;
        Ok(found)
    }

    /// Write the feed body bytes and validators.
    pub fn put_feed_cache(
        &self,
        feed_url: &str,
        etag: Option<&str>,
        last_modified: Option<&str>,
        body: &[u8],
        fetched_at: i64,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "INSERT INTO feed_cache (feed_url, etag, last_modified, xml_data, body, fetched_at)
             VALUES (?1, ?2, ?3, NULL, ?4, ?5)
             ON CONFLICT(feed_url) DO UPDATE SET
                 etag = excluded.etag,
                 last_modified = excluded.last_modified,
                 xml_data = NULL,
                 body = excluded.body,
                 fetched_at = excluded.fetched_at",
            rusqlite::params![feed_url, etag, last_modified, body, fetched_at],
        )?;
        Ok(())
    }

    /// Store the show row and replace its episode rows after a feed parse.
    /// Downloaded rows keep their path and are never deleted here.
    pub fn save_feed(
        &self,
        feed_url: &str,
        feed: &ParsedFeed,
        current_url: Option<&str>,
    ) -> Result<()> {
        let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction()?;
        let key = show_key(feed_url);
        let now = now_unix();

        tx.execute(
            "INSERT INTO shows (feed_url, title, author, artwork, genre, episode_count,
                                cached_at, show_key, current_url, podcast_guid, link)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
             ON CONFLICT(feed_url) DO UPDATE SET
                 title = excluded.title,
                 author = excluded.author,
                 artwork = CASE WHEN excluded.artwork <> '' THEN excluded.artwork ELSE shows.artwork END,
                 genre = excluded.genre,
                 episode_count = excluded.episode_count,
                 cached_at = excluded.cached_at,
                 show_key = excluded.show_key,
                 current_url = COALESCE(excluded.current_url, shows.current_url),
                 podcast_guid = COALESCE(excluded.podcast_guid, shows.podcast_guid),
                 link = COALESCE(NULLIF(excluded.link, ''), shows.link)",
            rusqlite::params![
                feed_url,
                feed.title,
                feed.author,
                feed.artwork,
                feed.genre,
                feed.episodes.len() as i64,
                now,
                key,
                current_url,
                feed.podcast_guid,
                feed.link
            ],
        )?;
        tx.execute(
            "UPDATE subscriptions SET
                 title = ?1,
                 author = ?2,
                 artwork = CASE WHEN ?3 <> '' THEN ?3 ELSE artwork END,
                 genre = ?4,
                 current_url = COALESCE(?5, current_url),
                 podcast_guid = COALESCE(?6, podcast_guid),
                 show_key = ?7,
                 link = COALESCE(NULLIF(?8, ''), link)
             WHERE feed_url = ?9",
            rusqlite::params![
                feed.title,
                feed.author,
                feed.artwork,
                feed.genre,
                current_url,
                feed.podcast_guid,
                key,
                feed.link,
                feed_url
            ],
        )?;

        let artist = if feed.author.is_empty() {
            feed.title.as_str()
        } else {
            feed.author.as_str()
        };
        {
            let mut upsert = tx.prepare(
                "INSERT INTO episodes (
                     key, show_key, guid, title, artist, album, genre, published,
                     published_at, year, season, episode_no, duration_ms, codec,
                     bitrate_kbps, enclosure_url, length, page_url, art_url, chapters,
                     summary, sort_order, updated_at, title_folded, artist_folded,
                     album_folded, chapters_url, transcript_url)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14,
                         ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27,
                         ?28)
                 ON CONFLICT(key) DO UPDATE SET
                     show_key = excluded.show_key,
                     guid = excluded.guid,
                     title = excluded.title,
                     artist = excluded.artist,
                     album = excluded.album,
                     genre = excluded.genre,
                     published = excluded.published,
                     published_at = excluded.published_at,
                     year = excluded.year,
                     season = excluded.season,
                     episode_no = excluded.episode_no,
                     duration_ms = excluded.duration_ms,
                     codec = excluded.codec,
                     bitrate_kbps = excluded.bitrate_kbps,
                     enclosure_url = excluded.enclosure_url,
                     length = excluded.length,
                     page_url = excluded.page_url,
                     art_url = excluded.art_url,
                     chapters = CASE
                         WHEN excluded.chapters <> '[]' THEN excluded.chapters
                         WHEN episodes.chapters_url IS NOT NULL
                              AND episodes.chapters_url = excluded.chapters_url
                             THEN episodes.chapters
                         ELSE '[]'
                     END,
                     chapters_url = excluded.chapters_url,
                     transcript = CASE
                         WHEN episodes.transcript_url IS NOT NULL
                              AND episodes.transcript_url = excluded.transcript_url
                             THEN episodes.transcript
                         ELSE NULL
                     END,
                     transcript_url = excluded.transcript_url,
                     summary = excluded.summary,
                     sort_order = excluded.sort_order,
                     updated_at = excluded.updated_at,
                     title_folded = excluded.title_folded,
                     artist_folded = excluded.artist_folded,
                     album_folded = excluded.album_folded",
            )?;
            for (order, ep) in feed.episodes.iter().enumerate() {
                let chapters: Vec<serde_json::Value> = ep
                    .chapters
                    .iter()
                    .map(|c| serde_json::json!({"start_ms": c.start_ms, "title": c.title}))
                    .collect();
                let chapters_json =
                    serde_json::to_string(&chapters).unwrap_or_else(|_| "[]".to_string());
                upsert.execute(rusqlite::params![
                    ep.key,
                    key,
                    ep.guid,
                    ep.title,
                    artist,
                    feed.title,
                    feed.genre,
                    ep.published,
                    ep.published_at,
                    ep.year,
                    ep.season,
                    ep.episode_no,
                    ep.duration_ms,
                    ep.codec,
                    ep.bitrate_kbps,
                    ep.audio_url,
                    ep.length,
                    ep.page_url,
                    ep.art_url,
                    chapters_json,
                    ep.summary,
                    order as i64,
                    now,
                    fold_text(&ep.title),
                    fold_text(artist),
                    fold_text(&feed.title),
                    ep.chapters_url,
                    ep.transcript_url
                ])?;
            }
        }

        // Delete episodes this show no longer lists, except downloaded files.
        let keep: std::collections::HashSet<&str> =
            feed.episodes.iter().map(|ep| ep.key.as_str()).collect();
        let stale: Vec<String> = {
            let mut stmt = tx.prepare(
                "SELECT key FROM episodes
                 WHERE show_key = ?1 AND downloaded_path IS NULL",
            )?;
            stmt.query_map([&key], |row| row.get::<_, String>(0))?
                .collect::<std::result::Result<Vec<_>, _>>()?
        };
        for stale_key in stale {
            if !keep.contains(stale_key.as_str()) {
                tx.execute("DELETE FROM episodes WHERE key = ?1", [stale_key])?;
            }
        }

        // Prune old rows of shows that are neither subscribed nor touched.
        let cutoff = now - PRUNE_AFTER_SECS;
        tx.execute(
            "DELETE FROM episodes
             WHERE COALESCE(downloaded_path, '') = ''
               AND show_key NOT IN (
                   SELECT show_key FROM subscriptions WHERE show_key IS NOT NULL
               )
               AND COALESCE(
                   (SELECT cached_at FROM shows WHERE shows.show_key = episodes.show_key),
                   0
               ) < ?1",
            [cutoff],
        )?;

        tx.commit()?;
        Ok(())
    }

    /// Drop episode rows of shows that are neither subscribed nor synced for
    /// `PRUNE_AFTER_SECS`. Downloaded rows always stay. Returns rows removed.
    pub fn prune_stale_episodes(&self) -> Result<usize> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let cutoff = now_unix() - PRUNE_AFTER_SECS;
        let removed = conn.execute(
            "DELETE FROM episodes
             WHERE COALESCE(downloaded_path, '') = ''
               AND show_key NOT IN (
                   SELECT show_key FROM subscriptions WHERE show_key IS NOT NULL
               )
               AND COALESCE(
                   (SELECT cached_at FROM shows WHERE shows.show_key = episodes.show_key),
                   0
               ) < ?1",
            [cutoff],
        )?;
        Ok(removed)
    }

    /// Store show metadata from the directory without touching episodes.
    #[allow(clippy::too_many_arguments)]
    pub fn cache_show(
        &self,
        feed_url: &str,
        title: &str,
        author: &str,
        artwork: &str,
        genre: &str,
        link: Option<&str>,
        episode_count: Option<i64>,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key = show_key(feed_url);
        let now = now_unix();
        conn.execute(
            "INSERT INTO shows (feed_url, title, author, artwork, genre, episode_count,
                                cached_at, show_key, link)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(feed_url) DO UPDATE SET
                 title = CASE WHEN excluded.title <> '' THEN excluded.title ELSE shows.title END,
                 author = CASE WHEN excluded.author <> '' THEN excluded.author ELSE shows.author END,
                 artwork = CASE WHEN excluded.artwork <> '' THEN excluded.artwork ELSE shows.artwork END,
                 genre = CASE WHEN excluded.genre <> '' THEN excluded.genre ELSE shows.genre END,
                 episode_count = COALESCE(excluded.episode_count, shows.episode_count),
                 cached_at = excluded.cached_at,
                 show_key = excluded.show_key,
                 link = COALESCE(NULLIF(excluded.link, ''), shows.link)",
            rusqlite::params![
                feed_url.trim(),
                title,
                author,
                artwork,
                genre,
                episode_count,
                now,
                key,
                link
            ],
        )?;
        Ok(())
    }

    /// Subscribe a feed URL. Keeps an existing subscription date.
    pub fn add_subscription(
        &self,
        feed_url: &str,
        title: &str,
        author: &str,
        artwork: &str,
        genre: &str,
        link: Option<&str>,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key = show_key(feed_url);
        let now = now_unix();
        conn.execute(
            "INSERT INTO subscriptions (feed_url, title, author, artwork, genre, subscribed_at, show_key, link)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(feed_url) DO UPDATE SET
                 title = CASE WHEN excluded.title <> '' THEN excluded.title ELSE subscriptions.title END,
                 author = CASE WHEN excluded.author <> '' THEN excluded.author ELSE subscriptions.author END,
                 artwork = CASE WHEN excluded.artwork <> '' THEN excluded.artwork ELSE subscriptions.artwork END,
                 genre = CASE WHEN excluded.genre <> '' THEN excluded.genre ELSE subscriptions.genre END,
                 show_key = excluded.show_key,
                 link = COALESCE(NULLIF(excluded.link, ''), subscriptions.link)",
            rusqlite::params![
                feed_url.trim(),
                title,
                author,
                artwork,
                genre,
                now,
                key,
                link
            ],
        )?;
        conn.execute(
            "INSERT INTO shows (feed_url, title, author, artwork, genre, cached_at, show_key, link)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(feed_url) DO UPDATE SET
                 title = CASE WHEN excluded.title <> '' THEN excluded.title ELSE shows.title END,
                 author = CASE WHEN excluded.author <> '' THEN excluded.author ELSE shows.author END,
                 artwork = CASE WHEN excluded.artwork <> '' THEN excluded.artwork ELSE shows.artwork END,
                 genre = CASE WHEN excluded.genre <> '' THEN excluded.genre ELSE shows.genre END,
                 cached_at = excluded.cached_at,
                 show_key = excluded.show_key,
                 link = COALESCE(NULLIF(excluded.link, ''), shows.link)",
            rusqlite::params![feed_url.trim(), title, author, artwork, genre, now, key, link],
        )?;
        Ok(())
    }

    /// Remove the subscription for this show key. The `shows` row stays.
    pub fn remove_subscription_by_key(&self, key: &str) -> Result<Option<String>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let feed_url: Option<String> = conn
            .query_row(
                "SELECT feed_url FROM subscriptions WHERE show_key = ?1 LIMIT 1",
                [key],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(url) = &feed_url {
            conn.execute("DELETE FROM subscriptions WHERE feed_url = ?1", [url])?;
        }
        Ok(feed_url)
    }

    /// Find an existing show by original feed URL, current URL, or podcast guid.
    pub fn find_show_by_url(&self, url: &str) -> Result<Option<(String, String)>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let trimmed = url.trim();
        let found = conn
            .query_row(
                "SELECT feed_url, show_key FROM shows
                 WHERE feed_url = ?1 OR current_url = ?1 OR podcast_guid = ?1
                 UNION ALL
                 SELECT feed_url, show_key FROM subscriptions
                 WHERE feed_url = ?1 OR current_url = ?1 OR podcast_guid = ?1
                 LIMIT 1",
                [trimmed],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()?;
        Ok(found)
    }

    /// Find an existing show by its `podcast:guid` value.
    pub fn find_show_by_podcast_guid(&self, guid: &str) -> Result<Option<(String, String)>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let trimmed = guid.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        let found = conn
            .query_row(
                "SELECT feed_url, show_key FROM shows
                 WHERE podcast_guid = ?1
                 UNION ALL
                 SELECT feed_url, show_key FROM subscriptions
                 WHERE podcast_guid = ?1
                 LIMIT 1",
                [trimmed],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()?;
        Ok(found)
    }

    /// Current URL (after a redirect or `itunes:new-feed-url`) for a show key.
    pub fn current_url_for_key(&self, key: &str) -> Result<Option<String>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let found: Option<String> = conn
            .query_row(
                "SELECT current_url FROM shows
                 WHERE show_key = ?1 AND current_url IS NOT NULL AND current_url <> ''
                 UNION ALL
                 SELECT current_url FROM subscriptions
                 WHERE show_key = ?1 AND current_url IS NOT NULL AND current_url <> ''
                 LIMIT 1",
                [key],
                |row| row.get(0),
            )
            .optional()?;
        Ok(found)
    }

    /// Stored page link for a show, from `shows` or `subscriptions`.
    pub fn show_link(&self, key: &str) -> Result<Option<String>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let link: Option<String> = conn
            .query_row(
                "SELECT link FROM shows WHERE show_key = ?1 AND link IS NOT NULL AND link <> ''
                 UNION ALL
                 SELECT link FROM subscriptions WHERE show_key = ?1 AND link IS NOT NULL AND link <> ''
                 LIMIT 1",
                [key],
                |row| row.get(0),
            )
            .optional()?;
        Ok(link)
    }

    /// Cached charts JSON and fetch time for a country.
    pub fn charts(&self, country: &str) -> Result<Option<(i64, String)>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let found = conn
            .query_row(
                "SELECT fetched_at, shows FROM charts WHERE country = ?1",
                [country],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()?;
        Ok(found)
    }

    pub fn put_charts(&self, country: &str, fetched_at: i64, shows_json: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "INSERT INTO charts (country, fetched_at, shows) VALUES (?1, ?2, ?3)
             ON CONFLICT(country) DO UPDATE SET
                 fetched_at = excluded.fetched_at,
                 shows = excluded.shows",
            rusqlite::params![country, fetched_at, shows_json],
        )?;
        Ok(())
    }

    /// Episode keys stored for a show, newest first.
    pub fn episode_keys(&self, show_key: &str) -> Result<Vec<String>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn.prepare(
            "SELECT key FROM episodes WHERE show_key = ?1
             ORDER BY COALESCE(sort_order, 0) ASC, key ASC",
        )?;
        let rows = stmt.query_map([show_key], |row| row.get::<_, String>(0))?;
        let mut keys = Vec::new();
        for row in rows {
            keys.push(row?);
        }
        Ok(keys)
    }

    /// All subscriptions, newest subscribed first.
    pub fn subscriptions(&self) -> Result<Vec<ShowSummary>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn.prepare(
            "SELECT feed_url, COALESCE(title, ''), COALESCE(author, ''),
                    COALESCE(artwork, ''), COALESCE(genre, '')
             FROM subscriptions ORDER BY subscribed_at DESC, feed_url ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(ShowSummary {
                feed_url: row.get(0)?,
                title: row.get(1)?,
                author: row.get(2)?,
                artwork: row.get(3)?,
                genre: row.get(4)?,
            })
        })?;
        let mut shows = Vec::new();
        for row in rows {
            shows.push(row?);
        }
        Ok(shows)
    }

    /// Show metadata by show key, from `shows` or `subscriptions`.
    pub fn show_by_key(&self, show_key: &str) -> Result<Option<ShowSummary>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let found = conn
            .query_row(
                "SELECT feed_url, COALESCE(title, ''), COALESCE(author, ''),
                        COALESCE(artwork, ''), COALESCE(genre, '')
                 FROM shows WHERE show_key = ?1
                 UNION ALL
                 SELECT feed_url, COALESCE(title, ''), COALESCE(author, ''),
                        COALESCE(artwork, ''), COALESCE(genre, '')
                 FROM subscriptions WHERE show_key = ?1
                 LIMIT 1",
                [show_key],
                |row| {
                    Ok(ShowSummary {
                        feed_url: row.get(0)?,
                        title: row.get(1)?,
                        author: row.get(2)?,
                        artwork: row.get(3)?,
                        genre: row.get(4)?,
                    })
                },
            )
            .optional()?;
        Ok(found)
    }

    /// Whether the feed URL is subscribed.
    pub fn is_subscribed(&self, feed_url: &str) -> Result<bool> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let found: Option<i64> = conn
            .query_row(
                "SELECT 1 FROM subscriptions WHERE feed_url = ?1 LIMIT 1",
                [feed_url],
                |row| row.get(0),
            )
            .optional()?;
        Ok(found.is_some())
    }

    /// Whether the show key is a current subscription.
    pub fn is_subscribed_key(&self, key: &str) -> Result<bool> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let found: Option<i64> = conn
            .query_row(
                "SELECT 1 FROM subscriptions WHERE show_key = ?1 LIMIT 1",
                [key],
                |row| row.get(0),
            )
            .optional()?;
        Ok(found.is_some())
    }

    /// Episode rows for a show in feed order: newest first.
    pub fn episode_rows(&self, show_key: &str) -> Result<Vec<EpisodeRow>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn.prepare(
            "SELECT key, title, artist, album, genre, published, year, season,
                    episode_no, duration_ms, codec, bitrate_kbps, enclosure_url,
                    length, page_url, art_url, chapters, summary, downloaded_path,
                    show_key, guid, chapters_url, transcript_url, transcript
             FROM episodes WHERE show_key = ?1
             ORDER BY COALESCE(sort_order, 0) ASC, key ASC",
        )?;
        let rows = stmt.query_map([show_key], map_episode_row)?;
        let mut episodes = Vec::new();
        for row in rows {
            episodes.push(row?);
        }
        Ok(episodes)
    }

    /// Local episode search: every folded term must occur in the title,
    /// artist, or album. Newer episodes first.
    pub fn search_episodes(&self, terms: &[String], limit: usize) -> Result<Vec<EpisodeRow>> {
        let terms: Vec<String> = terms
            .iter()
            .map(|term| fold_text(term.trim()))
            .filter(|term| !term.is_empty())
            .collect();
        if terms.is_empty() {
            return Ok(Vec::new());
        }
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut sql = String::from(
            "SELECT key, title, artist, album, genre, published, year, season,
                    episode_no, duration_ms, codec, bitrate_kbps, enclosure_url,
                    length, page_url, art_url, chapters, summary, downloaded_path,
                    show_key, guid, chapters_url, transcript_url, transcript
             FROM episodes WHERE ",
        );
        for index in 0..terms.len() {
            if index > 0 {
                sql.push_str(" AND ");
            }
            let n = index + 1;
            sql.push_str(&format!(
                "(instr(COALESCE(title_folded, ''), ?{n}) > 0
                  OR instr(COALESCE(artist_folded, ''), ?{n}) > 0
                  OR instr(COALESCE(album_folded, ''), ?{n}) > 0)"
            ));
        }
        let limit_index = terms.len() + 1;
        sql.push_str(&format!(
            " ORDER BY published_at IS NULL, published_at DESC,
                     COALESCE(sort_order, 0) ASC, key ASC LIMIT ?{limit_index}"
        ));
        let mut params: Vec<rusqlite::types::Value> = terms
            .into_iter()
            .map(rusqlite::types::Value::Text)
            .collect();
        params.push(rusqlite::types::Value::Integer(limit as i64));
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(params), map_episode_row)?;
        let mut episodes = Vec::new();
        for row in rows {
            episodes.push(row?);
        }
        Ok(episodes)
    }

    /// Episode rows that have a downloaded file path, newest first.
    pub fn downloaded_episodes(&self) -> Result<Vec<EpisodeRow>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn.prepare(
            "SELECT key, title, artist, album, genre, published, year, season,
                    episode_no, duration_ms, codec, bitrate_kbps, enclosure_url,
                    length, page_url, art_url, chapters, summary, downloaded_path,
                    show_key, guid, chapters_url, transcript_url, transcript
             FROM episodes
             WHERE downloaded_path IS NOT NULL AND downloaded_path <> ''
             ORDER BY published_at IS NULL, published_at DESC,
                      COALESCE(sort_order, 0) ASC, key ASC",
        )?;
        let rows = stmt.query_map([], map_episode_row)?;
        let mut episodes = Vec::new();
        for row in rows {
            episodes.push(row?);
        }
        Ok(episodes)
    }

    /// One episode row by its key.
    pub fn episode_by_key(&self, key: &str) -> Result<Option<EpisodeRow>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let row = conn
            .query_row(
                "SELECT key, title, artist, album, genre, published, year, season,
                    episode_no, duration_ms, codec, bitrate_kbps, enclosure_url,
                    length, page_url, art_url, chapters, summary, downloaded_path,
                    show_key, guid, chapters_url, transcript_url, transcript
                 FROM episodes WHERE key = ?1",
                [key],
                map_episode_row,
            )
            .optional()?;
        Ok(row)
    }

    /// Change the stored byte length of an episode after a probe.
    pub fn set_episode_length(&self, key: &str, length: i64) -> Result<()> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "UPDATE episodes SET length = ?1 WHERE key = ?2",
            rusqlite::params![length, key],
        )?;
        Ok(())
    }

    /// Store the plain transcript fetched from `podcast:transcript`.
    pub fn set_episode_transcript(&self, key: &str, transcript: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "UPDATE episodes SET transcript = ?1 WHERE key = ?2",
            rusqlite::params![transcript, key],
        )?;
        Ok(())
    }

    /// Set or clear the downloaded file path of an episode.
    pub fn set_episode_downloaded(&self, key: &str, path: Option<&str>) -> Result<()> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "UPDATE episodes SET downloaded_path = ?1 WHERE key = ?2",
            rusqlite::params![path, key],
        )?;
        Ok(())
    }

    /// Store the parsed Podcast 2.0 chapters JSON for an episode.
    pub fn set_episode_chapters(&self, key: &str, chapters_json: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute(
            "UPDATE episodes SET chapters = ?1 WHERE key = ?2",
            rusqlite::params![chapters_json, key],
        )?;
        Ok(())
    }

    /// Stored feed body bytes and validators, if cached.
    pub fn feed_cache(&self, feed_url: &str) -> Result<Option<FeedCache>> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let row = conn
            .query_row(
                "SELECT etag, last_modified, body, fetched_at FROM feed_cache \
                 WHERE feed_url = ?1",
                [feed_url],
                |row| {
                    Ok(FeedCache {
                        etag: row.get(0)?,
                        last_modified: row.get(1)?,
                        body: row.get(2)?,
                        fetched_at: row.get(3)?,
                    })
                },
            )
            .optional()?;
        Ok(row)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedCache {
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub body: Option<Vec<u8>>,
    pub fetched_at: Option<i64>,
}

fn map_episode_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<EpisodeRow> {
    Ok(EpisodeRow {
        key: row.get(0)?,
        title: row.get::<_, Option<String>>(1)?.unwrap_or_default(),
        artist: row.get::<_, Option<String>>(2)?.unwrap_or_default(),
        album: row.get::<_, Option<String>>(3)?.unwrap_or_default(),
        genre: row.get::<_, Option<String>>(4)?.unwrap_or_default(),
        published: row.get(5)?,
        year: row.get::<_, Option<i64>>(6)?.unwrap_or(0),
        season: row.get::<_, Option<i64>>(7)?.unwrap_or(0),
        episode_no: row.get::<_, Option<i64>>(8)?.unwrap_or(0),
        duration_ms: row.get::<_, Option<i64>>(9)?.unwrap_or(0),
        codec: row.get::<_, Option<String>>(10)?.unwrap_or_default(),
        bitrate_kbps: row.get::<_, Option<i64>>(11)?.unwrap_or(0),
        enclosure_url: row.get(12)?,
        length: row.get(13)?,
        page_url: row.get(14)?,
        art_url: row.get(15)?,
        chapters: row.get(16)?,
        summary: row.get(17)?,
        downloaded_path: row.get(18)?,
        show_key: row.get(19)?,
        guid: row.get(20)?,
        chapters_url: row.get(21)?,
        transcript_url: row.get(22)?,
        transcript: row.get(23)?,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShowSummary {
    pub feed_url: String,
    pub title: String,
    pub author: String,
    pub artwork: String,
    pub genre: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EpisodeRow {
    pub key: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub genre: String,
    pub published: Option<String>,
    pub year: i64,
    pub season: i64,
    pub episode_no: i64,
    pub duration_ms: i64,
    pub codec: String,
    pub bitrate_kbps: i64,
    pub enclosure_url: Option<String>,
    pub length: Option<i64>,
    pub page_url: Option<String>,
    pub art_url: Option<String>,
    pub chapters: Option<String>,
    pub summary: Option<String>,
    pub downloaded_path: Option<String>,
    pub show_key: String,
    pub guid: Option<String>,
    pub chapters_url: Option<String>,
    pub transcript_url: Option<String>,
    pub transcript: Option<String>,
}

fn column_names(conn: &Connection, table: &str) -> Result<Vec<String>> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let rows = stmt.query_map([], |row| row.get::<_, String>(1))?;
    let mut names = Vec::new();
    for row in rows {
        names.push(row?);
    }
    Ok(names)
}

fn add_column_if_missing(conn: &Connection, table: &str, column: &str, decl: &str) -> Result<()> {
    let names = column_names(conn, table)?;
    if !names.iter().any(|name| name == column) {
        conn.execute_batch(&format!("ALTER TABLE {table} ADD COLUMN {column} {decl}"))?;
    }
    Ok(())
}

fn migrate(conn: &mut Connection) -> Result<()> {
    let version: i64 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    if version > SCHEMA_VERSION {
        return Ok(());
    }

    let tx = conn.transaction()?;

    // Tables the Python plugin already creates. Fresh databases get the old
    // columns first, then the additive steps below, so both paths match.
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS subscriptions (
            feed_url TEXT PRIMARY KEY,
            title TEXT,
            author TEXT,
            artwork TEXT,
            genre TEXT,
            subscribed_at INTEGER
        );
        CREATE TABLE IF NOT EXISTS shows (
            feed_url TEXT PRIMARY KEY,
            title TEXT,
            author TEXT,
            artwork TEXT,
            genre TEXT,
            episode_count INTEGER,
            cached_at INTEGER
        );
        CREATE TABLE IF NOT EXISTS feed_cache (
            feed_url TEXT PRIMARY KEY,
            etag TEXT,
            last_modified TEXT,
            xml_data TEXT,
            fetched_at INTEGER
        );",
    )?;

    for table in ["subscriptions", "shows"] {
        add_column_if_missing(&tx, table, "show_key", "TEXT")?;
        add_column_if_missing(&tx, table, "current_url", "TEXT")?;
        add_column_if_missing(&tx, table, "podcast_guid", "TEXT")?;
        add_column_if_missing(&tx, table, "link", "TEXT")?;
    }
    add_column_if_missing(&tx, "feed_cache", "body", "BLOB")?;

    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS episodes (
            key TEXT PRIMARY KEY,
            show_key TEXT NOT NULL,
            guid TEXT,
            title TEXT,
            artist TEXT,
            album TEXT,
            genre TEXT,
            published TEXT,
            published_at INTEGER,
            year INTEGER,
            season INTEGER,
            episode_no INTEGER,
            duration_ms INTEGER,
            codec TEXT,
            bitrate_kbps INTEGER,
            enclosure_url TEXT,
            length INTEGER,
            page_url TEXT,
            art_url TEXT,
            chapters TEXT,
            summary TEXT,
            downloaded_path TEXT,
            sort_order INTEGER,
            updated_at INTEGER,
            title_folded TEXT,
            artist_folded TEXT,
            album_folded TEXT,
            chapters_url TEXT,
            transcript_url TEXT,
            transcript TEXT
        );
        CREATE TABLE IF NOT EXISTS charts (
            country TEXT PRIMARY KEY,
            fetched_at INTEGER NOT NULL,
            shows TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_subscriptions_show_key
            ON subscriptions(show_key);
        CREATE INDEX IF NOT EXISTS idx_shows_show_key ON shows(show_key);
        CREATE INDEX IF NOT EXISTS idx_episodes_show_key
            ON episodes(show_key, published_at DESC);
        CREATE INDEX IF NOT EXISTS idx_episodes_title ON episodes(title);",
    )?;

    for column in [
        "title_folded",
        "artist_folded",
        "album_folded",
        "chapters_url",
        "transcript_url",
        "transcript",
    ] {
        add_column_if_missing(&tx, "episodes", column, "TEXT")?;
    }

    // Fold episode search columns for rows written before the column existed.
    let pending_episodes: Vec<(String, String, String, String)> = {
        let mut stmt = tx.prepare(
            "SELECT key, COALESCE(title, ''), COALESCE(artist, ''), COALESCE(album, '')
             FROM episodes
             WHERE title_folded IS NULL OR artist_folded IS NULL OR album_folded IS NULL",
        )?;
        stmt.query_map([], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })?
        .collect::<std::result::Result<_, _>>()?
    };
    for (key, title, artist, album) in pending_episodes {
        tx.execute(
            "UPDATE episodes SET title_folded = ?1, artist_folded = ?2,
                 album_folded = ?3 WHERE key = ?4",
            rusqlite::params![
                fold_text(&title),
                fold_text(&artist),
                fold_text(&album),
                key
            ],
        )?;
    }

    // Backfill show keys from the original feed URL.
    for table in ["subscriptions", "shows"] {
        let mut stmt = tx.prepare(&format!(
            "SELECT feed_url FROM {table} WHERE show_key IS NULL"
        ))?;
        let pending: Vec<String> = stmt
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<std::result::Result<_, _>>()?;
        drop(stmt);
        for feed_url in pending {
            tx.execute(
                &format!("UPDATE {table} SET show_key = ?1 WHERE feed_url = ?2"),
                rusqlite::params![show_key(&feed_url), feed_url],
            )?;
        }
    }

    // Convert the Python latin-1 text cache to a blob once.
    let pending: Vec<(String, String)> = {
        let mut stmt = tx.prepare(
            "SELECT feed_url, xml_data FROM feed_cache
             WHERE xml_data IS NOT NULL AND body IS NULL",
        )?;
        stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<std::result::Result<_, _>>()?
    };
    for (feed_url, text) in pending {
        let body = text_to_body(&text);
        tx.execute(
            "UPDATE feed_cache SET body = ?1, xml_data = NULL WHERE feed_url = ?2",
            rusqlite::params![body, feed_url],
        )?;
    }

    tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
    tx.commit()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

    struct TempDir(std::path::PathBuf);

    impl TempDir {
        fn new() -> Self {
            let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "rox-podcast-store-test-{}-{}",
                std::process::id(),
                id
            ));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn short_hash_is_24_hex_chars() {
        let key = show_key("  https://example.com/feed.xml  ");
        assert_eq!(key.len(), 24);
        assert_eq!(key, show_key("https://example.com/feed.xml"));
        assert!(key.bytes().all(|b| b.is_ascii_hexdigit()));
        assert_ne!(key, show_key("https://example.com/Feed.xml"));
    }

    #[test]
    fn fresh_db_has_schema_and_version() {
        let dir = TempDir::new();
        let store = Store::open(dir.path()).unwrap();
        assert_eq!(store.user_version().unwrap(), SCHEMA_VERSION);
        assert!(store.subscription_feed_urls().unwrap().is_empty());
        assert!(
            store
                .feed_cache("https://example.com/f.xml")
                .unwrap()
                .is_none()
        );

        // Reopen is a no-op migration.
        drop(store);
        let store = Store::open(dir.path()).unwrap();
        assert_eq!(store.user_version().unwrap(), SCHEMA_VERSION);
    }

    #[test]
    fn migrates_python_database_and_keeps_rows() {
        let dir = TempDir::new();
        let db_path = dir.path().join(DB_FILE);
        let raw_feed = b"<?xml version=\"1.0\" encoding=\"ISO-8859-1\"?>\
<rss><channel><title>Caf\xe9</title></channel></rss>";
        let feed_url = "https://example.com/feed.xml";

        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE subscriptions (
                    feed_url TEXT PRIMARY KEY, title TEXT, author TEXT,
                    artwork TEXT, genre TEXT, subscribed_at INTEGER
                );
                CREATE TABLE shows (
                    feed_url TEXT PRIMARY KEY, title TEXT, author TEXT,
                    artwork TEXT, genre TEXT, episode_count INTEGER,
                    cached_at INTEGER
                );
                CREATE TABLE feed_cache (
                    feed_url TEXT PRIMARY KEY, etag TEXT, last_modified TEXT,
                    xml_data TEXT, fetched_at INTEGER
                );",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO subscriptions VALUES (?1, 'Café Show', 'Ann', 'art', 'News', 10)",
                [feed_url],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO shows VALUES (?1, 'Café Show', 'Ann', 'art', 'News', 2, 20)",
                [feed_url],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO feed_cache VALUES (?1, '\"etag1\"', 'Mon', ?2, 30)",
                rusqlite::params![feed_url, body_to_text(raw_feed)],
            )
            .unwrap();
            // A second row with a non-latin-1 character must stay UTF-8 bytes.
            conn.execute(
                "INSERT INTO feed_cache VALUES ('https://example.com/utf.xml', NULL, NULL, '漢', 31)",
                [],
            )
            .unwrap();
        }

        let store = Store::open(dir.path()).unwrap();
        assert_eq!(store.user_version().unwrap(), SCHEMA_VERSION);

        let key = show_key(feed_url);
        assert_eq!(
            store.feed_url_for_key(&key).unwrap().as_deref(),
            Some(feed_url)
        );
        assert_eq!(store.subscription_feed_urls().unwrap(), vec![feed_url]);

        let cache = store.feed_cache(feed_url).unwrap().unwrap();
        assert_eq!(cache.body.as_deref(), Some(raw_feed.as_slice()));
        assert_eq!(cache.etag.as_deref(), Some("\"etag1\""));
        assert_eq!(cache.last_modified.as_deref(), Some("Mon"));
        assert_eq!(cache.fetched_at, Some(30));

        let utf = store
            .feed_cache("https://example.com/utf.xml")
            .unwrap()
            .unwrap();
        assert_eq!(utf.body.as_deref(), Some("漢".as_bytes()));

        // The legacy text column is cleared after conversion.
        let conn = Connection::open(&db_path).unwrap();
        let remaining: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM feed_cache WHERE xml_data IS NOT NULL",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(remaining, 0);

        // Old metadata rows are kept as they were.
        let title: String = conn
            .query_row(
                "SELECT title FROM subscriptions WHERE feed_url = ?1",
                [feed_url],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(title, "Café Show");
        let key_col: String = conn
            .query_row(
                "SELECT show_key FROM shows WHERE feed_url = ?1",
                [feed_url],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(key_col, key);
        drop(conn);

        // Second open must not change anything.
        drop(store);
        let store = Store::open(dir.path()).unwrap();
        assert_eq!(
            store.feed_cache(feed_url).unwrap().unwrap().body.as_deref(),
            Some(raw_feed.as_slice())
        );
    }

    #[test]
    fn text_to_body_falls_back_to_utf8() {
        assert_eq!(
            text_to_body("Café"),
            "Café".chars().map(|c| c as u8).collect::<Vec<_>>()
        );
        assert_eq!(text_to_body("漢"), "漢".as_bytes());
    }

    #[test]
    fn save_feed_keeps_directory_artwork_when_the_feed_has_none() {
        let dir = TempDir::new();
        let store = Store::open(dir.path()).unwrap();
        let feed_url = "https://example.com/no-art.xml";
        store
            .cache_show(
                feed_url,
                "Test Show",
                "Ann Host",
                "https://art.example/cover.jpg",
                "News",
                Some("https://example.com/show"),
                None,
            )
            .unwrap();
        let xml = r#"<?xml version="1.0"?><rss version="2.0"><channel><title>Test Show</title><item><title>Ep</title><guid>g1</guid><enclosure url="https://cdn.example/1.mp3" type="audio/mpeg"/></item></channel></rss>"#;
        let options = crate::feed::ParseOptions {
            max_episodes: 300,
            include_trailers: false,
        };
        let parsed =
            crate::feed::parse_feed_bytes(xml.as_bytes(), None, feed_url, &options).unwrap();
        assert!(parsed.artwork.is_empty());
        store.save_feed(feed_url, &parsed, None).unwrap();
        let show = store.show_by_key(&show_key(feed_url)).unwrap().unwrap();
        assert_eq!(show.artwork, "https://art.example/cover.jpg");
    }

    #[test]
    fn prune_drops_old_episodes_of_unsubscribed_shows_but_keeps_downloads() {
        let dir = TempDir::new();
        let store = Store::open(dir.path()).unwrap();
        let now = now_unix();
        let old = now - PRUNE_AFTER_SECS - 100;
        let sub_url = "https://example.com/sub.xml";
        let recent_url = "https://example.com/recent.xml";
        let stale_url = "https://example.com/stale.xml";
        let downloaded_url = "https://example.com/downloaded.xml";

        store
            .add_subscription(sub_url, "Sub", "Ann", "", "", None)
            .unwrap();
        for url in [recent_url, stale_url, downloaded_url] {
            store
                .cache_show(url, "Show", "Ann", "", "", None, None)
                .unwrap();
        }
        let conn = store.conn.lock().unwrap();
        conn.execute(
            "UPDATE shows SET cached_at = ?1 WHERE feed_url IN (?2, ?3, ?4)",
            rusqlite::params![old, sub_url, stale_url, downloaded_url],
        )
        .unwrap();
        for (key, url, path) in [
            ("ep:sub", sub_url, None),
            ("ep:recent", recent_url, None),
            ("ep:stale", stale_url, None),
            ("ep:downloaded", downloaded_url, Some("/tmp/file.mp3")),
        ] {
            conn.execute(
                "INSERT INTO episodes (key, show_key, title, downloaded_path) VALUES (?1, ?2, 'Ep', ?3)",
                rusqlite::params![key, show_key(url), path],
            )
            .unwrap();
        }
        drop(conn);

        let removed = store.prune_stale_episodes().unwrap();
        assert_eq!(removed, 1);
        assert!(store.episode_by_key("ep:sub").unwrap().is_some());
        assert!(store.episode_by_key("ep:recent").unwrap().is_some());
        assert!(store.episode_by_key("ep:stale").unwrap().is_none());
        assert!(store.episode_by_key("ep:downloaded").unwrap().is_some());
    }
}
