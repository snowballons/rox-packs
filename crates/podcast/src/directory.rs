//! Apple Podcasts directory: search, charts, lookup, and URL sniffing.
//!
//! Both endpoints are undocumented public JSON APIs. This module only parses
//! and returns show metadata; caching lives in `handlers` and `store`.

use std::time::Duration;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::http::{HttpClient, RequestOptions};

pub const SEARCH_LIMIT: usize = 100;

/// Curated Apple genre ids, in the order the old plugin listed them.
pub const GENRES: &[(&str, &str)] = &[
    ("1489", "News"),
    ("1318", "Technology"),
    ("1488", "True Crime"),
    ("1303", "Comedy"),
    ("1324", "Society & Culture"),
    ("1487", "History"),
    ("1533", "Science"),
    ("1512", "Health & Fitness"),
    ("1321", "Business"),
    ("1310", "Music"),
    ("1545", "Sports"),
    ("1301", "Arts"),
    ("1304", "Education"),
    ("1483", "Fiction"),
    ("1309", "TV & Film"),
    ("1314", "Religion & Spirituality"),
    ("1305", "Kids & Family"),
    ("1502", "Leisure"),
    ("1511", "Government"),
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectoryShow {
    pub feed_url: String,
    pub title: String,
    pub author: String,
    pub artwork: String,
    pub genre: String,
    pub link: Option<String>,
    pub episode_count: Option<i64>,
}

impl DirectoryShow {
    fn from_item(item: &Value) -> Option<Self> {
        let feed_url = item
            .get("feedUrl")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())?
            .to_string();
        let artwork = item
            .get("artworkUrl600")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .or_else(|| item.get("artworkUrl100").and_then(Value::as_str))
            .unwrap_or("")
            .to_string();
        let link = item
            .get("collectionViewUrl")
            .and_then(Value::as_str)
            .or_else(|| item.get("trackViewUrl").and_then(Value::as_str))
            .map(str::trim)
            .filter(|value| starts_http(value))
            .map(str::to_string);
        let episode_count = item
            .get("trackCount")
            .and_then(Value::as_i64)
            .filter(|value| *value >= 0);
        Some(Self {
            feed_url,
            title: item
                .get("collectionName")
                .and_then(Value::as_str)
                .unwrap_or("Untitled Show")
                .to_string(),
            author: item
                .get("artistName")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            artwork,
            genre: item
                .get("primaryGenreName")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            link,
            episode_count,
        })
    }
}

fn starts_http(url: &str) -> bool {
    let lower = url.to_ascii_lowercase();
    lower.starts_with("http://") || lower.starts_with("https://")
}

/// Percent-encode one query component.
pub fn url_encode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn fetch_json(http: &HttpClient, url: &str, timeout: Duration) -> Result<Value, String> {
    let options = RequestOptions {
        timeout,
        max_body: 8 << 20,
        ..RequestOptions::default()
    };
    let response = http
        .get(url, &options)
        .map_err(|error| format!("Directory request failed: {error}"))?;
    if response.status != 200 {
        return Err(format!("Directory answered HTTP {}", response.status));
    }
    serde_json::from_slice(&response.body)
        .map_err(|_| "Directory answered invalid JSON".to_string())
}

pub fn apple_search(
    http: &HttpClient,
    itunes_base: &str,
    term: &str,
    genre_id: Option<&str>,
    timeout: Duration,
) -> Result<Vec<DirectoryShow>, String> {
    let mut url = format!(
        "{}/search?term={}&media=podcast&entity=podcast&limit={SEARCH_LIMIT}",
        itunes_base.trim_end_matches('/'),
        url_encode(term.trim())
    );
    if let Some(id) = genre_id {
        url.push_str("&genreId=");
        url.push_str(&url_encode(id));
    }
    let data = fetch_json(http, &url, timeout)?;
    Ok(parse_results(&data))
}

fn parse_results(data: &Value) -> Vec<DirectoryShow> {
    data.get("results")
        .and_then(Value::as_array)
        .map(|items| items.iter().filter_map(DirectoryShow::from_item).collect())
        .unwrap_or_default()
}

/// Ranked top shows for a two-letter country code.
pub fn apple_top_charts(
    http: &HttpClient,
    itunes_base: &str,
    charts_base: &str,
    country: &str,
    timeout: Duration,
) -> Result<Vec<DirectoryShow>, String> {
    let url = format!(
        "{}/api/v2/{country}/podcasts/top/100/podcasts.json",
        charts_base.trim_end_matches('/')
    );
    let data = fetch_json(http, &url, timeout)?;
    let entries = data
        .get("feed")
        .and_then(|feed| feed.get("results"))
        .and_then(Value::as_array)
        .ok_or_else(|| "Top charts answer has no feed.results".to_string())?;
    let mut ids: Vec<String> = Vec::new();
    for entry in entries {
        if let Some(id) = entry.get("id").and_then(Value::as_str) {
            let id = id.trim();
            if !id.is_empty() {
                ids.push(id.to_string());
            }
        }
    }
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    ids.truncate(100);

    let lookup_url = format!(
        "{}/lookup?id={}&entity=podcast",
        itunes_base.trim_end_matches('/'),
        ids.join(",")
    );
    let lookup = fetch_json(http, &lookup_url, timeout)?;
    let mut by_id: std::collections::HashMap<String, DirectoryShow> =
        std::collections::HashMap::new();
    if let Some(items) = lookup.get("results").and_then(Value::as_array) {
        for item in items {
            let Some(show) = DirectoryShow::from_item(item) else {
                continue;
            };
            let id = item
                .get("collectionId")
                .map(|value| match value {
                    Value::String(text) => text.clone(),
                    other => other.to_string(),
                })
                .unwrap_or_default();
            if !id.is_empty() {
                by_id.insert(id, show);
            }
        }
    }

    let mut ranked = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for id in ids {
        if let Some(show) = by_id.remove(&id)
            && seen.insert(show.feed_url.clone())
        {
            ranked.push(show);
        }
    }
    Ok(ranked)
}

/// Look up one show by its Apple collection id.
pub fn apple_lookup(
    http: &HttpClient,
    itunes_base: &str,
    collection_id: &str,
    timeout: Duration,
) -> Result<Option<DirectoryShow>, String> {
    let url = format!(
        "{}/lookup?id={}&entity=podcast",
        itunes_base.trim_end_matches('/'),
        url_encode(collection_id)
    );
    let data = fetch_json(http, &url, timeout)?;
    Ok(data
        .get("results")
        .and_then(Value::as_array)
        .and_then(|items| items.iter().find_map(DirectoryShow::from_item)))
}

/// Collection id from an Apple Podcasts show URL (`.../id123456789`).
pub fn apple_show_id(url: &str) -> Option<String> {
    let lower = url.to_ascii_lowercase();
    if !(lower.contains("podcasts.apple.com") || lower.contains("itunes.apple.com")) {
        return None;
    }
    let path = url.split(['?', '#']).next().unwrap_or(url);
    for segment in path.split('/') {
        if let Some(rest) = segment.strip_prefix("id")
            && !rest.is_empty()
            && rest.bytes().all(|b| b.is_ascii_digit())
        {
            return Some(rest.to_string());
        }
    }
    None
}

/// Resolve a relative URL against an absolute http(s) base.
pub fn resolve_url(base: &str, href: &str) -> Option<String> {
    let href = href.trim();
    if href.is_empty() {
        return None;
    }
    if starts_http(href) {
        return Some(href.to_string());
    }
    if let Some(rest) = href.strip_prefix("//") {
        let scheme = base.split("://").next().unwrap_or("https");
        return Some(format!("{scheme}://{rest}"));
    }
    let scheme_end = base.find("://")?;
    let after_scheme = &base[scheme_end + 3..];
    let host_end = after_scheme.find('/').unwrap_or(after_scheme.len());
    let origin = &base[..scheme_end + 3 + host_end];
    if href.starts_with('/') {
        return Some(format!("{origin}{href}"));
    }
    let path = &base[scheme_end + 3 + host_end..];
    let path = path.split(['?', '#']).next().unwrap_or(path);
    let dir = match path.rfind('/') {
        Some(index) => &path[..=index],
        None => "/",
    };
    Some(format!("{origin}{dir}{href}"))
}

/// Find `<link rel="alternate" type="application/rss+xml" href="...">`.
pub fn html_alternate_feed(html: &str, base_url: &str) -> Option<String> {
    let lower = html.to_ascii_lowercase();
    let mut cursor = 0usize;
    while let Some(rel) = lower[cursor..].find("<link") {
        let start = cursor + rel;
        let Some(end_rel) = lower[start..].find('>') else {
            break;
        };
        let end = start + end_rel;
        let tag = &html[start + 5..end];
        cursor = end + 1;
        let attrs = parse_attrs(tag);
        let rel_value = attrs
            .iter()
            .find(|(name, _)| name == "rel")
            .map(|(_, value)| value.as_str())
            .unwrap_or("");
        if !rel_value
            .split_ascii_whitespace()
            .any(|part| part.eq_ignore_ascii_case("alternate"))
        {
            continue;
        }
        let kind = attrs
            .iter()
            .find(|(name, _)| name == "type")
            .map(|(_, value)| value.as_str())
            .unwrap_or("");
        if !kind.eq_ignore_ascii_case("application/rss+xml")
            && !kind.eq_ignore_ascii_case("application/atom+xml")
        {
            continue;
        }
        if let Some((_, href)) = attrs.iter().find(|(name, _)| name == "href")
            && let Some(resolved) = resolve_url(base_url, href)
        {
            return Some(resolved);
        }
    }
    None
}

fn parse_attrs(tag: &str) -> Vec<(String, String)> {
    let mut attrs = Vec::new();
    let bytes = tag.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        while i < bytes.len() && (bytes[i].is_ascii_whitespace() || bytes[i] == b'/') {
            i += 1;
        }
        let name_start = i;
        while i < bytes.len()
            && !bytes[i].is_ascii_whitespace()
            && bytes[i] != b'='
            && bytes[i] != b'/'
            && bytes[i] != b'>'
        {
            i += 1;
        }
        if i == name_start {
            i += 1;
            continue;
        }
        let name = tag[name_start..i].to_ascii_lowercase();
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b'=' {
            attrs.push((name, String::new()));
            continue;
        }
        i += 1;
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let value = if bytes[i] == b'"' || bytes[i] == b'\'' {
            let quote = bytes[i];
            i += 1;
            let start = i;
            while i < bytes.len() && bytes[i] != quote {
                i += 1;
            }
            let value = tag[start..i].to_string();
            if i < bytes.len() {
                i += 1;
            }
            value
        } else {
            let start = i;
            while i < bytes.len() && !bytes[i].is_ascii_whitespace() && bytes[i] != b'>' {
                i += 1;
            }
            tag[start..i].to_string()
        };
        attrs.push((name, value));
    }
    attrs
}

pub fn looks_like_html(content_type: Option<&str>, body: &[u8]) -> bool {
    if let Some(kind) = content_type
        && kind.to_ascii_lowercase().contains("html")
    {
        return true;
    }
    let head = &body[..body.len().min(512)];
    let text = String::from_utf8_lossy(head).to_ascii_lowercase();
    text.contains("<html") || text.contains("<!doctype html")
}

/// Stable id for a show record cached in SQLite.
pub fn show_id_hash(feed_url: &str) -> String {
    let digest = Sha256::digest(feed_url.trim().as_bytes());
    let mut out = String::with_capacity(24);
    for byte in &digest[..12] {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

/// Serialize directory shows for the charts cache.
pub fn charts_to_json(shows: &[DirectoryShow]) -> String {
    let list: Vec<Value> = shows
        .iter()
        .map(|show| {
            json!({
                "feed_url": show.feed_url,
                "title": show.title,
                "author": show.author,
                "artwork": show.artwork,
                "genre": show.genre,
                "link": show.link,
                "episode_count": show.episode_count,
            })
        })
        .collect();
    Value::Array(list).to_string()
}

pub fn charts_from_json(text: &str) -> Option<Vec<DirectoryShow>> {
    let data: Value = serde_json::from_str(text).ok()?;
    let items = data.as_array()?;
    let mut out = Vec::new();
    for item in items {
        let feed_url = item
            .get("feed_url")
            .and_then(Value::as_str)
            .filter(|v| !v.is_empty())?
            .to_string();
        out.push(DirectoryShow {
            feed_url,
            title: item
                .get("title")
                .and_then(Value::as_str)
                .unwrap_or("Untitled Show")
                .to_string(),
            author: item
                .get("author")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            artwork: item
                .get("artwork")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            genre: item
                .get("genre")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            link: item
                .get("link")
                .and_then(Value::as_str)
                .filter(|v| starts_http(v))
                .map(str::to_string),
            episode_count: item.get("episode_count").and_then(Value::as_i64),
        });
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn url_encode_escapes_query_text() {
        assert_eq!(url_encode("a b&c=d"), "a%20b%26c%3Dd");
        assert_eq!(url_encode("hi-there_1.0~"), "hi-there_1.0~");
    }

    #[test]
    fn apple_show_url_extracts_id() {
        assert_eq!(
            apple_show_id("https://podcasts.apple.com/us/podcast/name/id123456789?i=100"),
            Some("123456789".to_string())
        );
        assert_eq!(apple_show_id("https://example.com/id123"), None);
        assert_eq!(
            apple_show_id("https://podcasts.apple.com/us/podcast/name"),
            None
        );
    }

    #[test]
    fn resolves_relative_hrefs() {
        assert_eq!(
            resolve_url("https://example.com/a/b", "feed.xml"),
            Some("https://example.com/a/feed.xml".to_string())
        );
        assert_eq!(
            resolve_url("https://example.com/a/b", "/x.xml"),
            Some("https://example.com/x.xml".to_string())
        );
        assert_eq!(
            resolve_url("https://example.com/a/b", "//cdn.example/c.xml"),
            Some("https://cdn.example/c.xml".to_string())
        );
    }

    #[test]
    fn sniffs_alternate_feed_link_in_any_attr_order() {
        let html = r#"<html><head><link href="/rss.xml" type="application/rss+xml" rel="alternate" title="x"></head></html>"#;
        assert_eq!(
            html_alternate_feed(html, "https://example.com/page"),
            Some("https://example.com/rss.xml".to_string())
        );
        let none = r#"<html><head><link rel="stylesheet" href="/a.css"></head></html>"#;
        assert_eq!(html_alternate_feed(none, "https://example.com/"), None);
    }

    #[test]
    fn charts_round_trip() {
        let shows = vec![DirectoryShow {
            feed_url: "https://example.com/feed.xml".to_string(),
            title: "Show".to_string(),
            author: "Author".to_string(),
            artwork: "https://example.com/a.jpg".to_string(),
            genre: "News".to_string(),
            link: Some("https://podcasts.apple.com/x/id1".to_string()),
            episode_count: Some(12),
        }];
        let json = charts_to_json(&shows);
        assert_eq!(charts_from_json(&json), Some(shows));
    }

    #[test]
    fn parses_lookup_result_item() {
        let item = json!({
            "feedUrl": "https://example.com/feed.xml",
            "collectionName": "Show",
            "artistName": "Author",
            "artworkUrl600": "https://example.com/art.jpg",
            "primaryGenreName": "News",
            "collectionViewUrl": "https://podcasts.apple.com/us/podcast/id1",
            "trackCount": 12
        });
        let show = DirectoryShow::from_item(&item).unwrap();
        assert_eq!(show.feed_url, "https://example.com/feed.xml");
        assert_eq!(
            show.link.as_deref(),
            Some("https://podcasts.apple.com/us/podcast/id1")
        );
        assert_eq!(show.episode_count, Some(12));
        assert!(DirectoryShow::from_item(&json!({"collectionName": "No feed"})).is_none());
    }
}
