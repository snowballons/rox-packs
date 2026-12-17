//! Publisher RSS feed parser: XML bytes in, show metadata and episodes out.
//!
//! Decodes the body with the same charset precedence as the Python plugin,
//! parses RSS with namespaces, and returns episodes sorted newest first.
//! Pure: no network and no database.

use std::collections::HashMap;
use std::fmt;

use quick_xml::Reader;
use quick_xml::events::Event;

use crate::keys;

pub const ITUNES_NS: &str = "http://www.itunes.com/dtds/podcast-1.0.dtd";
pub const PODLOVE_NS: &str = "http://podlove.org/simple-chapters";
pub const PODCAST_NS: &str = "https://podcastindex.org/namespace/1.0";
pub const CONTENT_NS: &str = "http://purl.org/rss/1.0/modules/content/";
pub const ATOM_NS: &str = "http://www.w3.org/2005/Atom";

/// Same bound as the Python feed reader.
pub const MAX_FEED_BODY: usize = 32 << 20;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedError(pub String);

impl fmt::Display for FeedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for FeedError {}

impl FeedError {
    fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

pub type Result<T> = std::result::Result<T, FeedError>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chapter {
    pub start_ms: i64,
    pub title: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedEpisode {
    pub key: String,
    /// Effective guid: the item guid, or the enclosure URL when none.
    pub guid: String,
    pub title: String,
    pub audio_url: String,
    pub length: Option<i64>,
    pub duration_ms: i64,
    pub published: Option<String>,
    pub published_at: Option<i64>,
    pub year: u32,
    pub season: u32,
    pub episode_no: u32,
    pub codec: String,
    pub bitrate_kbps: u16,
    pub chapters: Vec<Chapter>,
    pub chapters_url: Option<String>,
    pub transcript_url: Option<String>,
    pub page_url: Option<String>,
    pub art_url: Option<String>,
    pub summary: Option<String>,
    pub episode_type: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedFeed {
    pub title: String,
    pub author: String,
    pub artwork: String,
    pub genre: String,
    pub link: String,
    pub podcast_guid: Option<String>,
    pub new_feed_url: Option<String>,
    /// Number of `<item>` elements in the channel before filtering.
    pub item_count: usize,
    pub episodes: Vec<ParsedEpisode>,
}

#[derive(Debug, Clone, Copy)]
pub struct ParseOptions {
    pub max_episodes: usize,
    pub include_trailers: bool,
}

impl Default for ParseOptions {
    fn default() -> Self {
        Self {
            max_episodes: 300,
            include_trailers: false,
        }
    }
}

// ---------------------------------------------------------------------------
// Charset decoding

fn parse_xml_decl_encoding(bytes: &[u8]) -> Option<String> {
    let head = &bytes[..bytes.len().min(300)];
    let start = find_bytes(head, b"<?")?;
    let end_rel = find_bytes(&head[start..], b"?>")?;
    let decl = &head[start..start + end_rel];
    let lower: Vec<u8> = decl.iter().map(|b| b.to_ascii_lowercase()).collect();
    let pos = find_bytes(&lower, b"encoding")?;
    let rest = &decl[pos + 8..];
    let eq = rest.iter().position(|&b| b == b'=')?;
    let after = &rest[eq + 1..];
    let quote_pos = after.iter().position(|&b| b == b'"' || b == b'\'')?;
    let quote = after[quote_pos];
    let value = &after[quote_pos + 1..];
    let end = value.iter().position(|&b| b == quote)?;
    let label = std::str::from_utf8(&value[..end]).ok()?.trim();
    (!label.is_empty()).then(|| label.to_string())
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn decode_latin1(bytes: &[u8]) -> String {
    bytes.iter().map(|&b| b as char).collect()
}

fn decode_windows1252(bytes: &[u8]) -> String {
    const HIGH: [char; 32] = [
        '\u{20AC}', '\u{81}', '\u{201A}', '\u{0192}', '\u{201E}', '\u{2026}', '\u{2020}',
        '\u{2021}', '\u{02C6}', '\u{2030}', '\u{0160}', '\u{2039}', '\u{0152}', '\u{8D}',
        '\u{017D}', '\u{8F}', '\u{90}', '\u{2018}', '\u{2019}', '\u{201C}', '\u{201D}', '\u{2022}',
        '\u{2013}', '\u{2014}', '\u{02DC}', '\u{2122}', '\u{0161}', '\u{203A}', '\u{0153}',
        '\u{9D}', '\u{017E}', '\u{0178}',
    ];
    bytes
        .iter()
        .map(|&b| {
            if (0x80..0xA0).contains(&b) {
                HIGH[(b - 0x80) as usize]
            } else {
                b as char
            }
        })
        .collect()
}

fn decode_with(label: &str, bytes: &[u8]) -> Option<String> {
    let label = label.trim().to_ascii_lowercase();
    match label.as_str() {
        "utf-8" | "utf8" | "us-ascii" | "ascii" => {
            std::str::from_utf8(bytes).ok().map(str::to_string)
        }
        "iso-8859-1" | "iso8859-1" | "latin1" | "latin-1" | "l1" => Some(decode_latin1(bytes)),
        "windows-1252" | "cp1252" | "win1252" => Some(decode_windows1252(bytes)),
        _ => None,
    }
}

fn strip_xml_decl_encoding(text: &str) -> String {
    let Some(start) = text.find("<?") else {
        return text.to_string();
    };
    let Some(end_rel) = text[start..].find("?>") else {
        return text.to_string();
    };
    let decl = &text[start..start + end_rel];
    let lower = decl.to_ascii_lowercase();
    let Some(pos) = lower.find("encoding") else {
        return text.to_string();
    };
    let after_name = &decl[pos + 8..];
    let Some(eq_rel) = after_name.find('=') else {
        return text.to_string();
    };
    let after_eq = &after_name[eq_rel + 1..];
    let Some(quote_rel) = after_eq.find(['"', '\'']) else {
        return text.to_string();
    };
    let quote = after_eq.as_bytes()[quote_rel] as char;
    let after_quote = &after_eq[quote_rel + 1..];
    let Some(close_rel) = after_quote.find(quote) else {
        return text.to_string();
    };
    let remove_start = start + pos;
    let remove_end = start + pos + 8 + eq_rel + 1 + quote_rel + 1 + close_rel + 1;
    let mut out = String::with_capacity(text.len());
    out.push_str(&text[..remove_start]);
    out.push_str(&text[remove_end..]);
    out
}

/// Decode raw feed bytes: XML declaration, then UTF-8, then HTTP charset,
/// then Windows-1252. The encoding declaration is removed afterwards.
pub fn decode_feed_body(bytes: &[u8], http_charset: Option<&str>) -> Result<String> {
    let mut candidates: Vec<String> = Vec::new();
    if let Some(decl) = parse_xml_decl_encoding(bytes) {
        candidates.push(decl);
    }
    candidates.push("utf-8".to_string());
    if let Some(charset) = http_charset {
        candidates.push(charset.to_string());
    }
    candidates.push("windows-1252".to_string());

    for label in candidates {
        if let Some(text) = decode_with(&label, bytes) {
            return Ok(strip_xml_decl_encoding(&text));
        }
    }
    Err(FeedError::new("Feed body is not decodable text"))
}

// ---------------------------------------------------------------------------
// XML tree

#[derive(Debug, Clone)]
struct Attr {
    ns: Option<String>,
    local: String,
    value: String,
}

#[derive(Debug, Clone)]
struct Node {
    ns: Option<String>,
    local: String,
    attrs: Vec<Attr>,
    text: String,
    children: Vec<Node>,
}

impl Node {
    fn find(&self, ns: Option<&str>, local: &str) -> Option<&Node> {
        self.children
            .iter()
            .find(|c| c.local == local && c.ns.as_deref() == ns)
    }

    fn children_named<'a>(
        &'a self,
        ns: Option<&'a str>,
        local: &'a str,
    ) -> impl Iterator<Item = &'a Node> {
        self.children
            .iter()
            .filter(move |c| c.local == local && c.ns.as_deref() == ns)
    }

    fn text_of(&self, ns: Option<&str>, local: &str) -> Option<String> {
        self.find(ns, local)
            .map(|node| node.text.trim().to_string())
            .filter(|text| !text.is_empty())
    }

    fn attr(&self, ns: Option<&str>, local: &str) -> Option<&str> {
        self.attrs
            .iter()
            .find(|a| a.local == local && a.ns.as_deref() == ns)
            .map(|a| a.value.as_str())
    }
}

fn split_qname(name: &[u8]) -> (Option<String>, String) {
    let text = String::from_utf8_lossy(name);
    match text.split_once(':') {
        Some((prefix, local)) => (Some(prefix.to_string()), local.to_string()),
        None => (None, text.to_string()),
    }
}

fn resolve_element(scope: &HashMap<String, String>, raw: &[u8]) -> (Option<String>, String) {
    let (prefix, local) = split_qname(raw);
    let ns = match prefix {
        Some(prefix) => scope.get(&prefix).cloned(),
        None => scope
            .get("")
            .cloned()
            .or_else(|| scope.get("__default__").cloned()),
    };
    (ns.filter(|s| !s.is_empty()), local)
}

fn resolve_attr(scope: &HashMap<String, String>, raw: &[u8]) -> (Option<String>, String, bool) {
    let (prefix, local) = split_qname(raw);
    match prefix {
        Some(prefix) => (scope.get(&prefix).cloned(), local, false),
        None => (None, local, true),
    }
}

fn read_attrs(
    e: &quick_xml::events::BytesStart<'_>,
    parent_scope: &HashMap<String, String>,
) -> Result<(HashMap<String, String>, Vec<Attr>)> {
    let mut scope = parent_scope.clone();
    let mut raw_attrs: Vec<(Vec<u8>, String)> = Vec::new();
    for attr in e.attributes() {
        let attr = attr.map_err(|err| FeedError::new(format!("Malformed XML feed: {err}")))?;
        let key = attr.key.as_ref().to_vec();
        let value = attr
            .unescape_value()
            .map_err(|err| FeedError::new(format!("Malformed XML feed: {err}")))?
            .into_owned();
        if key == b"xmlns" {
            scope.insert(String::new(), value.clone());
            scope.insert("__default__".to_string(), value.clone());
        } else if let Some(rest) = key.strip_prefix(b"xmlns:") {
            let prefix = String::from_utf8_lossy(rest).to_string();
            scope.insert(prefix, value.clone());
        }
        raw_attrs.push((key, value));
    }
    let mut attrs = Vec::new();
    for (key, value) in raw_attrs {
        let (ns, local, _) = resolve_attr(&scope, &key);
        attrs.push(Attr { ns, local, value });
    }
    Ok((scope, attrs))
}

fn parse_tree(xml: &str) -> Result<Node> {
    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(false);

    let mut base_scope: HashMap<String, String> = HashMap::new();
    base_scope.insert(
        "xml".to_string(),
        "http://www.w3.org/XML/1998/namespace".to_string(),
    );
    let mut scope_stack: Vec<HashMap<String, String>> = vec![base_scope];
    let mut node_stack: Vec<Node> = Vec::new();
    let mut root: Option<Node> = None;

    loop {
        let event = reader
            .read_event()
            .map_err(|err| FeedError::new(format!("Malformed XML feed: {err}")))?;
        match event {
            Event::Start(e) => {
                let parent_scope = scope_stack.last().cloned().unwrap_or_default();
                let (scope, attrs) = read_attrs(&e, &parent_scope)?;
                let (ns, local) = resolve_element(&scope, e.name().as_ref());
                scope_stack.push(scope);
                node_stack.push(Node {
                    ns,
                    local,
                    attrs,
                    text: String::new(),
                    children: Vec::new(),
                });
            }
            Event::Empty(e) => {
                let parent_scope = scope_stack.last().cloned().unwrap_or_default();
                let (scope, attrs) = read_attrs(&e, &parent_scope)?;
                let (ns, local) = resolve_element(&scope, e.name().as_ref());
                let node = Node {
                    ns,
                    local,
                    attrs,
                    text: String::new(),
                    children: Vec::new(),
                };
                if let Some(parent) = node_stack.last_mut() {
                    parent.children.push(node);
                } else if root.is_none() {
                    root = Some(node);
                }
            }
            Event::End(_) => {
                if let Some(node) = node_stack.pop() {
                    if let Some(parent) = node_stack.last_mut() {
                        parent.children.push(node);
                    } else if root.is_none() {
                        root = Some(node);
                    }
                }
                if scope_stack.len() > 1 {
                    scope_stack.pop();
                }
            }
            Event::Text(text) => {
                let text = text
                    .unescape()
                    .map_err(|err| FeedError::new(format!("Malformed XML feed: {err}")))?;
                if let Some(node) = node_stack.last_mut() {
                    node.text.push_str(&text);
                }
            }
            Event::CData(data) => {
                let text = std::str::from_utf8(data.as_ref())
                    .map_err(|err| FeedError::new(format!("Malformed XML feed: {err}")))?;
                if let Some(node) = node_stack.last_mut() {
                    node.text.push_str(text);
                }
            }
            Event::Eof => break,
            _ => {}
        }
    }

    root.ok_or_else(|| FeedError::new("Malformed XML feed: no root element"))
}

// ---------------------------------------------------------------------------
// Dates and durations

pub fn parse_duration_ms(raw: &str) -> i64 {
    let s = raw.trim();
    if s.is_empty() {
        return 0;
    }
    if !s.contains(':') {
        return match s.parse::<f64>() {
            Ok(v) => ((v * 1000.0) as i64).max(0),
            Err(_) => 0,
        };
    }
    let parts: Vec<&str> = s.split(':').collect();
    let secs = |p: &str| p.trim().parse::<f64>().ok();
    match parts.len() {
        3 => {
            let h = parts[0].trim().parse::<i64>();
            let m = parts[1].trim().parse::<i64>();
            match (h, m, secs(parts[2])) {
                (Ok(h), Ok(m), Some(sec)) => (h * 3600 + m * 60 + sec.round() as i64) * 1000,
                _ => 0,
            }
        }
        2 => {
            let m = parts[0].trim().parse::<i64>();
            match (m, secs(parts[1])) {
                (Ok(m), Some(sec)) => (m * 60 + sec.round() as i64) * 1000,
                _ => 0,
            }
        }
        _ => 0,
    }
}

/// Days since 1970-01-01 from a proleptic Gregorian date.
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m = month as i64;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + day as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

/// Civil date (year, month, day) from unix seconds, UTC.
fn civil_from_seconds(seconds: i64) -> (i64, u32, u32) {
    let z = seconds.div_euclid(86400) + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    (year, m as u32, d as u32)
}

fn month_number(name: &str) -> Option<u32> {
    const MONTHS: [&str; 12] = [
        "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
    ];
    let lower = name.to_ascii_lowercase();
    if lower.len() < 3 {
        return None;
    }
    MONTHS
        .iter()
        .position(|m| *m == &lower[..3])
        .map(|i| i as u32 + 1)
}

fn valid_parts(year: i64, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> bool {
    (1..=12).contains(&month)
        && (1..=31).contains(&day)
        && hour < 24
        && minute < 60
        && second <= 60
        && (1..=9999).contains(&year)
}

fn parse_timezone(tz: &str) -> Option<i64> {
    let tz = tz.trim();
    if tz.is_empty() {
        return Some(0);
    }
    let upper = tz.to_ascii_uppercase();
    let named = match upper.as_str() {
        "UT" | "GMT" | "UTC" | "Z" => Some(0),
        "EST" => Some(-5 * 3600),
        "EDT" => Some(-4 * 3600),
        "CST" => Some(-6 * 3600),
        "CDT" => Some(-5 * 3600),
        "MST" => Some(-7 * 3600),
        "MDT" => Some(-6 * 3600),
        "PST" => Some(-8 * 3600),
        "PDT" => Some(-7 * 3600),
        _ => None,
    };
    if let Some(offset) = named {
        return Some(offset);
    }
    let bytes = tz.as_bytes();
    let sign = match bytes.first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let digits: String = tz[1..].chars().filter(|c| *c != ':').collect();
    if !digits.chars().all(|c| c.is_ascii_digit()) || (digits.len() != 4 && digits.len() != 2) {
        return None;
    }
    let (h, m) = if digits.len() == 4 {
        (
            digits[..2].parse::<i64>().ok()?,
            digits[2..].parse::<i64>().ok()?,
        )
    } else {
        (digits.parse::<i64>().ok()?, 0)
    };
    if h > 23 || m > 59 {
        return None;
    }
    Some(sign * (h * 3600 + m * 60))
}

/// RFC 822 / 2822 date such as `Tue, 15 Jan 2026 10:00:00 +0000`.
pub fn parse_rfc822(raw: &str) -> Option<i64> {
    let text = raw.trim();
    if text.is_empty() {
        return None;
    }
    // Drop an optional weekday prefix, with or without a comma.
    let mut tokens: Vec<&str> = match text.split_once(',') {
        Some((_weekday, rest)) => rest.split_whitespace().collect(),
        None => text.split_whitespace().collect(),
    };
    if tokens.len() >= 5
        && tokens[0]
            .trim_end_matches('.')
            .chars()
            .all(|c| c.is_ascii_alphabetic())
        && month_number(tokens[1]).is_some()
    {
        tokens.remove(0);
    }
    if tokens.len() < 4 {
        return None;
    }
    let day = tokens[0].parse::<u32>().ok()?;
    let month = month_number(tokens[1])?;
    let mut year = tokens[2].parse::<i64>().ok()?;
    if year < 100 {
        year += if year >= 70 { 1900 } else { 2000 };
    }
    let time_parts: Vec<&str> = tokens[3].split(':').collect();
    if time_parts.len() < 2 || time_parts.len() > 3 {
        return None;
    }
    let hour = time_parts[0].parse::<u32>().ok()?;
    let minute = time_parts[1].parse::<u32>().ok()?;
    let second = if time_parts.len() == 3 {
        time_parts[2].parse::<u32>().ok()?
    } else {
        0
    };
    let tz = tokens.get(4).copied().unwrap_or("GMT");
    if !valid_parts(year, month, day, hour, minute, second) {
        return None;
    }
    let offset = parse_timezone(tz)?;
    let days = days_from_civil(year, month, day);
    Some(days * 86400 + hour as i64 * 3600 + minute as i64 * 60 + second as i64 - offset)
}

/// ISO 8601 date or date-time such as `2026-01-15T10:00:00Z`.
pub fn parse_iso8601(raw: &str) -> Option<i64> {
    let text = raw.trim();
    if text.len() < 10 {
        return None;
    }
    let bytes = text.as_bytes();
    if bytes[4] != b'-' || bytes[7] != b'-' {
        return None;
    }
    let year = text[0..4].parse::<i64>().ok()?;
    let month = text[5..7].parse::<u32>().ok()?;
    let day = text[8..10].parse::<u32>().ok()?;
    let mut hour = 0u32;
    let mut minute = 0u32;
    let mut second = 0u32;
    let mut offset = 0i64;

    let rest = &text[10..];
    if !rest.is_empty() {
        let rest = rest.strip_prefix(['T', 't', ' '])?;
        // Split time and optional zone.
        let (time_part, zone_part) = match rest.find(['Z', 'z', '+', '-']) {
            Some(idx) => (&rest[..idx], &rest[idx..]),
            None => (rest, ""),
        };
        let mut time_bits = time_part.split(':');
        hour = time_bits.next()?.parse::<u32>().ok()?;
        minute = time_bits.next()?.parse::<u32>().ok()?;
        if let Some(sec_text) = time_bits.next() {
            let sec_text = sec_text.split('.').next().unwrap_or(sec_text);
            second = sec_text.parse::<u32>().ok()?;
        }
        if zone_part.eq_ignore_ascii_case("z") {
            offset = 0;
        } else if !zone_part.is_empty() {
            offset = parse_timezone(zone_part)?;
        }
    }
    if !valid_parts(year, month, day, hour, minute, second) {
        return None;
    }
    let days = days_from_civil(year, month, day);
    Some(days * 86400 + hour as i64 * 3600 + minute as i64 * 60 + second as i64 - offset)
}

/// Parse an RFC 822 or ISO 8601 date into unix seconds.
pub fn parse_date(raw: &str) -> Option<i64> {
    parse_rfc822(raw).or_else(|| parse_iso8601(raw))
}

pub fn format_date(seconds: i64) -> (String, u32) {
    let (year, month, day) = civil_from_seconds(seconds);
    (format!("{year:04}-{month:02}-{day:02}"), year.max(0) as u32)
}

// ---------------------------------------------------------------------------
// Enclosure helpers

fn url_path_lower(url: &str) -> String {
    let without_query = url.split('?').next().unwrap_or(url);
    let without_fragment = without_query.split('#').next().unwrap_or(without_query);
    without_fragment.to_ascii_lowercase()
}

fn has_audio_extension(path_lower: &str) -> bool {
    [
        ".mp3", ".m4a", ".m4b", ".mp4", ".aac", ".ogg", ".oga", ".opus", ".wav",
    ]
    .iter()
    .any(|ext| path_lower.ends_with(ext))
}

/// Whether this enclosure is audio this plugin can hand to Rox.
pub fn is_playable_enclosure(enc_type: &str, url: &str) -> bool {
    let url = url.trim();
    if url.is_empty() {
        return false;
    }
    let enc_type = enc_type.trim().to_ascii_lowercase();
    let path = url_path_lower(url);
    if enc_type.starts_with("video/") || enc_type.contains("mpegurl") || path.ends_with(".m3u8") {
        return false;
    }
    if enc_type.starts_with("audio/") {
        return true;
    }
    if enc_type.is_empty() {
        return true;
    }
    if enc_type == "application/octet-stream" {
        return has_audio_extension(&path);
    }
    false
}

/// Display codec from enclosure mime or extension; `""` when unknown.
pub fn codec_for(enc_type: &str, audio_url: &str) -> String {
    let enc_type = enc_type.to_ascii_lowercase();
    let path = url_path_lower(audio_url);
    if enc_type.contains("mpeg") || path.ends_with(".mp3") {
        return "MP3".to_string();
    }
    if enc_type.contains("mp4")
        || path.ends_with(".m4a")
        || path.ends_with(".mp4")
        || path.ends_with(".m4b")
    {
        return "AAC".to_string();
    }
    if enc_type.contains("aac") {
        return "AAC".to_string();
    }
    if enc_type.contains("opus") || path.ends_with(".opus") {
        return "Opus".to_string();
    }
    if enc_type.contains("ogg")
        || enc_type.contains("vorbis")
        || path.ends_with(".ogg")
        || path.ends_with(".oga")
    {
        return "Vorbis".to_string();
    }
    if enc_type.contains("wav") || path.ends_with(".wav") {
        return "PCM".to_string();
    }
    String::new()
}

fn is_http_url(value: &str) -> bool {
    let lower = value.trim().to_ascii_lowercase();
    lower.starts_with("http://") || lower.starts_with("https://")
}

fn bitrate_kbps(length: Option<i64>, duration_ms: i64) -> u16 {
    let Some(length) = length else {
        return 0;
    };
    if length <= 0 || duration_ms <= 0 {
        return 0;
    }
    let kbps = (length as i128 * 8) / duration_ms as i128;
    kbps.clamp(0, u16::MAX as i128) as u16
}

// ---------------------------------------------------------------------------
// Feed parsing

struct RawEpisode {
    episode: ParsedEpisode,
    sort_time: i64,
    feed_index: usize,
}

fn parse_episode(item: &Node, show_key: &str, feed_index: usize) -> Option<RawEpisode> {
    let enclosure = item.find(None, "enclosure")?;
    let audio_url = enclosure.attr(None, "url")?.trim().to_string();
    let enc_type = enclosure.attr(None, "type").unwrap_or("");
    if !is_playable_enclosure(enc_type, &audio_url) {
        return None;
    }

    let length = enclosure
        .attr(None, "length")
        .map(str::trim)
        .and_then(|raw| raw.parse::<i64>().ok())
        .filter(|len| *len > 0);

    let guid = match item.text_of(None, "guid") {
        Some(guid) => guid,
        None => audio_url.clone(),
    };
    let key = keys::episode_key_from_show_key(show_key, &guid);

    let title = item
        .text_of(None, "title")
        .unwrap_or_else(|| "Untitled Episode".to_string());
    let duration_ms = item
        .find(Some(ITUNES_NS), "duration")
        .map(|n| parse_duration_ms(&n.text))
        .unwrap_or(0);

    let pub_raw = item.text_of(None, "pubDate");
    let published_at = pub_raw.as_deref().and_then(parse_date);
    let (published, year) = match published_at {
        Some(ts) => {
            let (date, year) = format_date(ts);
            (Some(date), year)
        }
        None => (None, 0),
    };

    let episode_no = item
        .text_of(Some(ITUNES_NS), "episode")
        .and_then(|v| v.parse::<u32>().ok())
        .filter(|n| *n > 0)
        .map(|n| n.min(65535))
        .unwrap_or(0);
    let season = item
        .text_of(Some(ITUNES_NS), "season")
        .and_then(|v| v.parse::<u32>().ok())
        .filter(|n| *n > 0 && *n <= u16::MAX as u32)
        .unwrap_or(0);

    let mut chapters = Vec::new();
    for chapters_node in item.children_named(Some(PODLOVE_NS), "chapters") {
        for chapter in chapters_node.children_named(Some(PODLOVE_NS), "chapter") {
            let start_ms = parse_duration_ms(chapter.attr(None, "start").unwrap_or(""));
            let c_title = chapter.attr(None, "title").unwrap_or("").trim();
            if !c_title.is_empty() {
                chapters.push(Chapter {
                    start_ms,
                    title: c_title.to_string(),
                });
            }
        }
    }

    let chapters_url = item
        .find(Some(PODCAST_NS), "chapters")
        .and_then(|n| n.attr(None, "url"))
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .or_else(|| {
            item.find(Some(PODCAST_NS), "chapters")
                .map(|n| n.text.trim().to_string())
                .filter(|v| !v.is_empty())
        });
    let transcript_url = item
        .find(Some(PODCAST_NS), "transcript")
        .and_then(|n| n.attr(None, "url"))
        .map(|v| v.trim().to_string())
        .filter(|v| is_http_url(v));

    let link = item.text_of(None, "link");
    let page_url = link
        .filter(|l| is_http_url(l))
        .or_else(|| is_http_url(&guid).then(|| guid.clone()));

    let art_url = item
        .find(Some(ITUNES_NS), "image")
        .and_then(|n| n.attr(None, "href"))
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty());

    // Prefer content:encoded, then description, then itunes:summary.
    let raw_summary = item
        .find(Some(CONTENT_NS), "encoded")
        .map(|n| n.text.clone())
        .filter(|t| !t.trim().is_empty())
        .or_else(|| item.find(None, "description").map(|n| n.text.clone()))
        .or_else(|| {
            item.find(Some(ITUNES_NS), "summary")
                .map(|n| n.text.clone())
        })
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty());

    let episode_type = item
        .text_of(Some(ITUNES_NS), "episodeType")
        .map(|v| v.to_ascii_lowercase());

    let codec = codec_for(enc_type, &audio_url);

    Some(RawEpisode {
        episode: ParsedEpisode {
            key,
            guid,
            title,
            audio_url,
            length,
            duration_ms,
            published,
            published_at,
            year,
            season,
            episode_no,
            codec,
            bitrate_kbps: 0,
            chapters,
            chapters_url,
            transcript_url,
            page_url,
            art_url,
            summary: raw_summary,
            episode_type,
        },
        sort_time: published_at.unwrap_or(0),
        feed_index,
    })
}

/// Parse decoded feed XML for `feed_url`.
pub fn parse_feed_xml(xml: &str, feed_url: &str, options: &ParseOptions) -> Result<ParsedFeed> {
    let root = parse_tree(xml)?;
    let channel = if root.local == "channel" {
        &root
    } else {
        root.find(None, "channel")
            .ok_or_else(|| FeedError::new("Missing RSS channel"))?
    };

    let title = channel
        .text_of(None, "title")
        .unwrap_or_else(|| "Untitled Show".to_string());
    let author = channel
        .text_of(Some(ITUNES_NS), "author")
        .or_else(|| channel.text_of(None, "author"))
        .unwrap_or_default();

    let mut artwork = channel
        .find(Some(ITUNES_NS), "image")
        .and_then(|n| n.attr(None, "href"))
        .map(|v| v.trim().to_string())
        .unwrap_or_default();
    if artwork.is_empty() {
        artwork = channel
            .find(None, "image")
            .and_then(|img| img.text_of(None, "url"))
            .unwrap_or_default();
    }

    let genre = channel
        .find(Some(ITUNES_NS), "category")
        .and_then(|n| n.attr(None, "text"))
        .map(|v| v.trim().to_string())
        .unwrap_or_default();

    let link = channel.text_of(None, "link").unwrap_or_default();
    let podcast_guid = channel
        .text_of(Some(PODCAST_NS), "guid")
        .filter(|v| !v.is_empty());
    let new_feed_url = channel
        .text_of(Some(ITUNES_NS), "new-feed-url")
        .filter(|v| !v.is_empty());

    let show_key = keys::show_key(feed_url);

    let mut raw: Vec<RawEpisode> = Vec::new();
    let mut item_count = 0usize;
    for (index, item) in channel.children_named(None, "item").enumerate() {
        item_count += 1;
        if let Some(episode) = parse_episode(item, &show_key, index) {
            raw.push(episode);
        }
    }

    // Drop trailers before dedup and limit when the user asked for no trailers.
    if !options.include_trailers {
        raw.retain(|r| r.episode.episode_type.as_deref() != Some("trailer"));
    }

    // Sort newest first, feed order as the tiebreak.
    raw.sort_by(|a, b| {
        b.sort_time
            .cmp(&a.sort_time)
            .then_with(|| a.feed_index.cmp(&b.feed_index))
    });

    // Duplicate guids: keep the newest (first after sorting); log the dropped hash.
    let mut seen: HashMap<String, usize> = HashMap::new();
    let mut kept: Vec<RawEpisode> = Vec::new();
    for episode in raw {
        if let Some(_first) = seen.get(&episode.episode.key) {
            eprintln!(
                "podcast: dropped duplicate guid, key {}",
                episode.episode.key
            );
            continue;
        }
        seen.insert(episode.episode.key.clone(), kept.len());
        kept.push(episode);
    }

    let mut episodes: Vec<ParsedEpisode> = kept
        .into_iter()
        .take(options.max_episodes)
        .map(|mut r| {
            r.episode.bitrate_kbps = bitrate_kbps(r.episode.length, r.episode.duration_ms);
            r.episode
        })
        .collect();
    // Keep chapter lists ordered and capped.
    for episode in &mut episodes {
        episode.chapters.sort_by_key(|c| c.start_ms);
        episode.chapters.truncate(500);
    }

    Ok(ParsedFeed {
        title,
        author,
        artwork,
        genre,
        link,
        podcast_guid,
        new_feed_url,
        item_count,
        episodes,
    })
}

/// Parse raw feed bytes: decode, then parse.
pub fn parse_feed_bytes(
    bytes: &[u8],
    http_charset: Option<&str>,
    feed_url: &str,
    options: &ParseOptions,
) -> Result<ParsedFeed> {
    if bytes.len() > MAX_FEED_BODY {
        return Err(FeedError::new(format!(
            "Feed exceeds {MAX_FEED_BODY} bytes"
        )));
    }
    let xml = decode_feed_body(bytes, http_charset)?;
    parse_feed_xml(&xml, feed_url, options)
}

#[cfg(test)]
mod tests {
    use super::*;

    const FEED_URL: &str = "https://example.com/feed.xml";

    const SAMPLE: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"
     xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd"
     xmlns:psc="http://podlove.org/simple-chapters"
     xmlns:podcast="https://podcastindex.org/namespace/1.0"
     xmlns:content="http://purl.org/rss/1.0/modules/content/">
  <channel>
    <title>Test Show</title>
    <link>https://example.com/show</link>
    <itunes:author>Ann Host</itunes:author>
    <itunes:image href="https://example.com/art.jpg"/>
    <itunes:category text="Technology"/>
    <itunes:new-feed-url>https://example.com/new-feed.xml</itunes:new-feed-url>
    <podcast:guid>podcast-guid-123</podcast:guid>
    <item>
      <title>Newer Episode</title>
      <guid isPermaLink="false">ep-2</guid>
      <link>https://example.com/ep/2</link>
      <pubDate>2026-02-01T12:00:00Z</pubDate>
      <itunes:duration>01:02:03</itunes:duration>
      <itunes:episode>7</itunes:episode>
      <itunes:season>2</itunes:season>
      <itunes:episodeType>full</itunes:episodeType>
      <enclosure url="https://cdn.example/ep2.mp3?token=abc" type="application/octet-stream" length="6000000"/>
      <itunes:image href="https://example.com/ep2.jpg"/>
      <content:encoded><![CDATA[<p>Show notes</p>]]></content:encoded>
      <podcast:chapters url="https://example.com/ep2.chapters.json" type="application/json+chapters"/>
      <podcast:transcript url="https://example.com/ep2.vtt" type="text/vtt"/>
      <psc:chapters>
        <psc:chapter start="00:00:30" title="Intro"/>
        <psc:chapter start="00:01:00" title=""/>
        <psc:chapter start="00:02:00" title="Second"/>
      </psc:chapters>
    </item>
    <item>
      <title>Older Episode</title>
      <guid>ep-1</guid>
      <pubDate>Tue, 15 Jan 2026 10:00:00 +0000</pubDate>
      <itunes:duration>600</itunes:duration>
      <enclosure url="https://cdn.example/ep1.m4a" type="audio/mp4" length="1200000"/>
    </item>
    <item>
      <title>Trailer</title>
      <guid>ep-trailer</guid>
      <pubDate>2026-03-01T00:00:00Z</pubDate>
      <itunes:episodeType>trailer</itunes:episodeType>
      <enclosure url="https://cdn.example/trailer.mp3" type="audio/mpeg"/>
    </item>
    <item>
      <title>Video Item</title>
      <guid>ep-video</guid>
      <pubDate>2026-03-02T00:00:00Z</pubDate>
      <enclosure url="https://cdn.example/video.mp4" type="video/mp4"/>
    </item>
    <item>
      <title>HLS Item</title>
      <guid>ep-hls</guid>
      <pubDate>2026-03-03T00:00:00Z</pubDate>
      <enclosure url="https://cdn.example/live.m3u8" type="application/vnd.apple.mpegurl"/>
    </item>
    <item>
      <title>Duplicate Guid Newer</title>
      <guid>ep-1</guid>
      <pubDate>2026-01-20T00:00:00Z</pubDate>
      <enclosure url="https://cdn.example/ep1-new.mp3" type="audio/mpeg" length="900000"/>
    </item>
  </channel>
</rss>"#;

    fn parse(xml: &str) -> ParsedFeed {
        parse_feed_xml(xml, FEED_URL, &ParseOptions::default()).unwrap()
    }

    #[test]
    fn parses_show_metadata() {
        let feed = parse(SAMPLE);
        assert_eq!(feed.title, "Test Show");
        assert_eq!(feed.author, "Ann Host");
        assert_eq!(feed.artwork, "https://example.com/art.jpg");
        assert_eq!(feed.genre, "Technology");
        assert_eq!(feed.link, "https://example.com/show");
        assert_eq!(feed.podcast_guid.as_deref(), Some("podcast-guid-123"));
        assert_eq!(
            feed.new_feed_url.as_deref(),
            Some("https://example.com/new-feed.xml")
        );
    }

    #[test]
    fn keeps_playable_episodes_newest_first_and_drops_duplicates() {
        let feed = parse(SAMPLE);
        // Trailer off by default, video and HLS skipped, duplicate guid keeps newest.
        let titles: Vec<&str> = feed.episodes.iter().map(|e| e.title.as_str()).collect();
        assert_eq!(titles, vec!["Newer Episode", "Duplicate Guid Newer"]);

        for ep in &feed.episodes {
            assert_ne!(ep.title, "Trailer");
            assert_ne!(ep.title, "Video Item");
            assert_ne!(ep.title, "HLS Item");
            assert_ne!(ep.title, "Older Episode");
        }
        let dup = &feed.episodes[1];
        assert_eq!(dup.guid, "ep-1");
        assert_eq!(dup.audio_url, "https://cdn.example/ep1-new.mp3");
        assert_eq!(dup.published.as_deref(), Some("2026-01-20"));
    }

    #[test]
    fn includes_trailers_when_requested() {
        let options = ParseOptions {
            max_episodes: 300,
            include_trailers: true,
        };
        let feed = parse_feed_xml(SAMPLE, FEED_URL, &options).unwrap();
        assert_eq!(feed.episodes[0].title, "Trailer");
    }

    #[test]
    fn parses_episode_fields() {
        let feed = parse(SAMPLE);
        let ep = feed
            .episodes
            .iter()
            .find(|e| e.title == "Newer Episode")
            .unwrap();
        assert_eq!(ep.guid, "ep-2");
        assert_eq!(ep.key, keys::episode_key(FEED_URL, "ep-2"));
        assert_eq!(ep.audio_url, "https://cdn.example/ep2.mp3?token=abc");
        assert_eq!(ep.length, Some(6_000_000));
        assert_eq!(ep.duration_ms, 3_723_000);
        assert_eq!(ep.published.as_deref(), Some("2026-02-01"));
        assert_eq!(ep.published_at, Some(1_769_947_200));
        assert_eq!(ep.year, 2026);
        assert_eq!(ep.episode_no, 7);
        assert_eq!(ep.season, 2);
        assert_eq!(ep.codec, "MP3");
        // 6_000_000 bytes * 8 / 3_723_000 ms = 12 kbps
        assert_eq!(ep.bitrate_kbps, 12);
        assert_eq!(ep.page_url.as_deref(), Some("https://example.com/ep/2"));
        assert_eq!(ep.art_url.as_deref(), Some("https://example.com/ep2.jpg"));
        assert_eq!(
            ep.chapters_url.as_deref(),
            Some("https://example.com/ep2.chapters.json")
        );
        assert_eq!(
            ep.transcript_url.as_deref(),
            Some("https://example.com/ep2.vtt")
        );
        assert_eq!(
            ep.chapters,
            vec![
                Chapter {
                    start_ms: 30_000,
                    title: "Intro".to_string()
                },
                Chapter {
                    start_ms: 120_000,
                    title: "Second".to_string()
                },
            ]
        );
        assert!(ep.summary.as_deref().unwrap().contains("Show notes"));
    }

    #[test]
    fn missing_numbers_are_zero() {
        let xml = r#"<rss><channel><title>S</title>
            <item><title>E</title><guid>g</guid>
            <enclosure url="https://cdn.example/e.mp3" type="audio/mpeg"/>
            </item></channel></rss>"#;
        let feed = parse(xml);
        let ep = &feed.episodes[0];
        assert_eq!(ep.episode_no, 0);
        assert_eq!(ep.season, 0);
        assert_eq!(ep.published, None);
        assert_eq!(ep.published_at, None);
        assert_eq!(ep.year, 0);
        assert_eq!(ep.bitrate_kbps, 0);
        assert_eq!(ep.guid, "g");

        // No guid fallback: guid is the enclosure URL.
        let no_guid = r#"<rss><channel><title>S</title>
            <item><title>E</title>
            <enclosure url="https://cdn.example/e.mp3" type="audio/mpeg"/>
            </item></channel></rss>"#;
        let feed = parse(no_guid);
        assert_eq!(feed.episodes[0].guid, "https://cdn.example/e.mp3");
        assert_eq!(
            feed.episodes[0].key,
            keys::episode_key(FEED_URL, "https://cdn.example/e.mp3")
        );
    }

    #[test]
    fn oldest_first_feed_lists_newest_first_and_missing_dates_keep_feed_order() {
        let xml = r#"<rss><channel><title>S</title>
            <item><title>First</title><guid>a</guid>
              <pubDate>Mon, 01 Jan 2024 00:00:00 GMT</pubDate>
              <enclosure url="https://cdn.example/a.mp3" type="audio/mpeg"/>
            </item>
            <item><title>Second</title><guid>b</guid>
              <pubDate>Mon, 01 Jan 2025 00:00:00 GMT</pubDate>
              <enclosure url="https://cdn.example/b.mp3" type="audio/mpeg"/>
            </item>
            <item><title>No Date 1</title><guid>c</guid>
              <enclosure url="https://cdn.example/c.mp3" type="audio/mpeg"/>
            </item>
            <item><title>No Date 2</title><guid>d</guid>
              <enclosure url="https://cdn.example/d.mp3" type="audio/mpeg"/>
            </item>
          </channel></rss>"#;
        let feed = parse(xml);
        let titles: Vec<&str> = feed.episodes.iter().map(|e| e.title.as_str()).collect();
        assert_eq!(titles, vec!["Second", "First", "No Date 1", "No Date 2"]);
    }

    #[test]
    fn max_episodes_keeps_newest() {
        let options = ParseOptions {
            max_episodes: 2,
            include_trailers: true,
        };
        let feed = parse_feed_xml(SAMPLE, FEED_URL, &options).unwrap();
        assert_eq!(feed.episodes.len(), 2);
        assert_eq!(feed.episodes[0].title, "Trailer");
        assert_eq!(feed.episodes[1].title, "Newer Episode");
    }

    #[test]
    fn dates_parse_both_formats() {
        assert_eq!(
            parse_rfc822("Tue, 15 Jan 2026 10:00:00 +0000"),
            Some(1_768_471_200)
        );
        assert_eq!(parse_rfc822("15 Jan 2026 05:00 EST"), Some(1_768_471_200));
        assert_eq!(
            parse_iso8601("2026-01-15T12:00:00+02:00"),
            Some(1_768_471_200)
        );
        assert_eq!(parse_iso8601("2026-01-15"), Some(1_768_435_200));
        assert_eq!(parse_date("not a date"), None);
        assert_eq!(parse_date(""), None);
        // Both formats give the same civil date.
        assert_eq!(
            format_date(parse_date("2026-01-15T12:00:00+02:00").unwrap()).0,
            "2026-01-15"
        );
    }

    #[test]
    fn durations_parse_like_python() {
        assert_eq!(parse_duration_ms("3600"), 3_600_000);
        assert_eq!(parse_duration_ms("01:02:03"), 3_723_000);
        assert_eq!(parse_duration_ms("02:03"), 123_000);
        assert_eq!(parse_duration_ms("30.5"), 30_500);
        assert_eq!(parse_duration_ms("bad"), 0);
        assert_eq!(parse_duration_ms(""), 0);
    }

    #[test]
    fn enclosure_rules() {
        assert!(is_playable_enclosure("audio/mpeg", "https://x/e"));
        assert!(is_playable_enclosure(
            "application/octet-stream",
            "https://x/e.mp3?t=1"
        ));
        assert!(!is_playable_enclosure(
            "application/octet-stream",
            "https://x/e.bin"
        ));
        assert!(is_playable_enclosure("", "https://x/stream"));
        assert!(!is_playable_enclosure("video/mp4", "https://x/e.mp3"));
        assert!(!is_playable_enclosure("audio/mpeg", "https://x/e.m3u8"));
        assert!(!is_playable_enclosure("audio/mpeg", ""));
        assert_eq!(codec_for("", "https://x/e.mp3?t=1"), "MP3");
        assert_eq!(codec_for("audio/mp4", "https://x/e"), "AAC");
        assert_eq!(codec_for("audio/opus", "https://x/e"), "Opus");
        assert_eq!(codec_for("audio/ogg", "https://x/e"), "Vorbis");
        assert_eq!(codec_for("audio/wav", "https://x/e"), "PCM");
        assert_eq!(codec_for("audio/x-unknown", "https://x/e"), "");
    }

    #[test]
    fn decode_honours_declaration_utf8_and_windows1252() {
        // Latin-1 declared in the XML declaration.
        let latin = b"<?xml version=\"1.0\" encoding=\"ISO-8859-1\"?><rss><channel><title>Caf\xe9</title></channel></rss>";
        let decoded = decode_feed_body(latin, None).unwrap();
        assert!(decoded.contains("Café"));
        assert!(!decoded.contains("encoding"));

        // UTF-8 bytes win over a wrong HTTP charset.
        let utf8 =
            "<?xml version=\"1.0\"?><rss><channel><title>漢字</title></channel></rss>".as_bytes();
        let decoded = decode_feed_body(utf8, Some("windows-1252")).unwrap();
        assert!(decoded.contains("漢字"));

        // No declaration, invalid UTF-8: Windows-1252 last.
        let cp = b"<rss><channel><title>\x93Quote\x94</title></channel></rss>";
        let decoded = decode_feed_body(cp, None).unwrap();
        assert!(decoded.contains("\u{201C}Quote\u{201D}"));
    }

    #[test]
    fn bad_inputs_are_errors_not_panics() {
        assert!(parse_feed_xml("not xml", FEED_URL, &ParseOptions::default()).is_err());
        assert!(parse_feed_xml("<rss></rss>", FEED_URL, &ParseOptions::default()).is_err());
        assert!(parse_feed_xml("", FEED_URL, &ParseOptions::default()).is_err());
        // Deterministic pseudo-random bytes must never panic.
        let mut state = 0x1234_5678u64;
        for _ in 0..200 {
            let mut bytes = Vec::with_capacity(64);
            for _ in 0..64 {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                bytes.push((state >> 33) as u8);
            }
            let _ = parse_feed_bytes(
                &bytes,
                Some("windows-1252"),
                FEED_URL,
                &ParseOptions::default(),
            );
        }
    }
}
