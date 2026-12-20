//! M3U parsing, HLS detection, and relative URL resolution.

use std::fmt;

#[derive(Debug, Clone, PartialEq)]
pub struct Entry {
    pub url: String,
    pub title: String,
    pub duration_secs: Option<f64>,
}

impl Entry {
    /// Duration in whole milliseconds, or 0 when unknown.
    pub fn duration_ms(&self) -> u32 {
        match self.duration_secs {
            Some(secs) if secs.is_finite() && secs > 0.0 => {
                (secs * 1000.0).round().min(u32::MAX as f64) as u32
            }
            _ => 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlaylistError(pub String);

impl fmt::Display for PlaylistError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for PlaylistError {}

/// True when any line starts with an HLS tag such as `#EXT-X-STREAM-INF`.
pub fn is_hls(text: &str) -> bool {
    text.lines()
        .any(|line| line.trim_start().starts_with("#EXT-X-"))
}

/// Decide if a fetched URL is an M3U playlist.
///
/// True when the URL path ends in `.m3u` or `.m3u8`, the Content-Type is an
/// M3U type, or the text starts with `#EXTM3U`.
pub fn looks_like_playlist(url: &str, content_type: Option<&str>, text: &str) -> bool {
    let path = url
        .split(['?', '#'])
        .next()
        .unwrap_or(url)
        .to_ascii_lowercase();
    if path.ends_with(".m3u") || path.ends_with(".m3u8") {
        return true;
    }
    if let Some(mime) = content_type
        && is_m3u_mime(mime)
    {
        return true;
    }
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    text.lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .is_some_and(|line| line.eq_ignore_ascii_case("#EXTM3U"))
}

/// M3U MIME types, ignoring parameters such as charset.
pub fn is_m3u_mime(content_type: &str) -> bool {
    let mime = content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    matches!(
        mime.as_str(),
        "audio/x-mpegurl"
            | "audio/mpegurl"
            | "application/vnd.apple.mpegurl"
            | "application/x-mpegurl"
    )
}

/// Parse M3U text. Each entry takes its URL from the line after `#EXTINF`
/// and its title and duration from `#EXTINF`.
pub fn parse_m3u(text: &str, base_url: &str) -> Result<Vec<Entry>, PlaylistError> {
    if is_hls(text) {
        return Err(PlaylistError("HLS not supported".to_string()));
    }
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let mut entries = Vec::new();
    let mut pending: Option<(Option<f64>, String)> = None;

    for raw in text.lines() {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix("#EXTINF:") {
            pending = Some(parse_extinf(rest));
            continue;
        }
        if line.starts_with('#') {
            continue;
        }

        let Some(url) = resolve_url(base_url, line) else {
            continue;
        };
        let (duration_secs, title) = pending.take().unwrap_or((None, String::new()));
        let title = if title.is_empty() {
            title_from_url(&url)
        } else {
            title
        };
        entries.push(Entry {
            url,
            title,
            duration_secs,
        });
    }
    Ok(entries)
}

fn parse_extinf(rest: &str) -> (Option<f64>, String) {
    let (seconds_part, title) = match rest.split_once(',') {
        Some((seconds, title)) => (seconds, title.trim().to_string()),
        None => (rest, String::new()),
    };
    let seconds_part = seconds_part.split_whitespace().next().unwrap_or("");
    let secs = seconds_part.parse::<f64>().ok();
    let duration_secs = secs.filter(|secs| secs.is_finite() && *secs >= 0.0);
    (duration_secs, title)
}

/// Title for a URL: the last path segment, percent-decoded, else the host.
pub fn title_from_url(url: &str) -> String {
    let without_query = url.split(['?', '#']).next().unwrap_or(url);
    let after_scheme = without_query.split_once("://").map(|(_, rest)| rest);
    let rest = match after_scheme {
        Some(rest) => rest,
        None => without_query,
    };
    let (authority, path) = match rest.find('/') {
        Some(index) => (&rest[..index], &rest[index..]),
        None => (rest, ""),
    };
    let last = path
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or("")
        .trim();
    if !last.is_empty() {
        let decoded = percent_decode(last);
        if !decoded.trim().is_empty() {
            return decoded;
        }
    }
    let host = authority.rsplit('@').next().unwrap_or(authority);
    if !host.is_empty() {
        return host.to_string();
    }
    url.to_string()
}

fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            let hex = &text[index + 1..index + 3];
            if let Ok(value) = u8::from_str_radix(hex, 16) {
                out.push(value);
                index += 3;
                continue;
            }
        }
        out.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

/// Resolve an absolute or relative entry URL against the playlist URL.
/// Returns `None` for another scheme, an empty reference, or a bad base.
pub fn resolve_url(base: &str, reference: &str) -> Option<String> {
    let reference = reference.trim();
    if reference.is_empty() {
        return None;
    }
    let lower = reference.to_ascii_lowercase();
    if lower.starts_with("http://") || lower.starts_with("https://") {
        return Some(reference.to_string());
    }
    if let Some(colon) = reference.find(':') {
        let before = &reference[..colon];
        if !before.is_empty()
            && before
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
        {
            return None;
        }
    }

    let (scheme, rest) = base.trim().split_once("://")?;
    let scheme = scheme.to_ascii_lowercase();
    if scheme != "http" && scheme != "https" {
        return None;
    }
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    if authority.is_empty() {
        return None;
    }
    let after = &rest[authority_end..];
    let base_path = after.split(['?', '#']).next().unwrap_or("");

    if let Some(rest) = reference.strip_prefix("//") {
        return Some(format!("{scheme}://{rest}"));
    }
    if let Some(rest) = reference.strip_prefix('/') {
        return Some(format!("{scheme}://{authority}/{rest}"));
    }
    if let Some(rest) = reference.strip_prefix('?') {
        return Some(format!("{scheme}://{authority}{base_path}?{rest}"));
    }
    if reference.starts_with('#') {
        return Some(format!("{scheme}://{authority}{base_path}"));
    }

    let (path_part, suffix) = split_suffix(reference);
    let directory = match base_path.rfind('/') {
        Some(index) => &base_path[..=index],
        None => "/",
    };
    let joined = format!("{directory}{path_part}");
    let normalized = normalize_path(&joined);
    Some(format!("{scheme}://{authority}{normalized}{suffix}"))
}

/// Split a relative reference into its path and its query/fragment suffix.
fn split_suffix(reference: &str) -> (&str, &str) {
    match reference.find(['?', '#']) {
        Some(index) => (&reference[..index], &reference[index..]),
        None => (reference, ""),
    }
}

fn normalize_path(path: &str) -> String {
    let leading = path.starts_with('/');
    let mut segments: Vec<&str> = Vec::new();
    for segment in path.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                segments.pop();
            }
            other => segments.push(other),
        }
    }
    let mut out = String::new();
    if leading {
        out.push('/');
    }
    out.push_str(&segments.join("/"));
    if out.is_empty() {
        out.push('/');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_m3u_uses_extinf_title_and_duration() {
        let text = "#EXTM3U\n#EXTINF:180,Jazz One\nhttps://cdn.example/one.mp3\n#EXTINF:-1,Unknown\nhttps://cdn.example/two.ogg\nhttps://cdn.example/three.mp3\n";
        let entries = parse_m3u(text, "https://example.com/list.m3u").unwrap();
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].url, "https://cdn.example/one.mp3");
        assert_eq!(entries[0].title, "Jazz One");
        assert_eq!(entries[0].duration_ms(), 180_000);
        assert_eq!(entries[1].title, "Unknown");
        assert_eq!(entries[1].duration_ms(), 0);
        assert_eq!(entries[2].title, "three.mp3");
        assert_eq!(entries[2].duration_secs, None);
    }

    #[test]
    fn hls_manifest_is_rejected() {
        let text = "#EXTM3U\n#EXT-X-VERSION:3\n#EXTINF:10,\nhttps://cdn.example/seg1.ts\n";
        let error = parse_m3u(text, "https://example.com/live.m3u8").unwrap_err();
        assert_eq!(error.0, "HLS not supported");
        assert!(is_hls(text));
        assert!(!is_hls("#EXTM3U\n#EXTINF:1,A\nhttps://x/a.mp3\n"));
    }

    #[test]
    fn relative_urls_resolve_against_the_playlist() {
        let base = "https://example.com/music/list.m3u";
        assert_eq!(
            resolve_url(base, "track.mp3").as_deref(),
            Some("https://example.com/music/track.mp3")
        );
        assert_eq!(
            resolve_url(base, "../other/track.mp3").as_deref(),
            Some("https://example.com/other/track.mp3")
        );
        assert_eq!(
            resolve_url(base, "/root/track.mp3?x=1").as_deref(),
            Some("https://example.com/root/track.mp3?x=1")
        );
        assert_eq!(
            resolve_url(base, "//cdn.example/a.mp3").as_deref(),
            Some("https://cdn.example/a.mp3")
        );
        assert_eq!(
            resolve_url(base, "?dir=2").as_deref(),
            Some("https://example.com/music/list.m3u?dir=2")
        );
        assert_eq!(
            resolve_url(base, "https://other.example/a.mp3").as_deref(),
            Some("https://other.example/a.mp3")
        );
        assert_eq!(resolve_url(base, "ftp://other.example/a.mp3"), None);
        assert_eq!(resolve_url(base, "file:///etc/passwd"), None);
        assert_eq!(resolve_url(base, "   "), None);
        assert_eq!(resolve_url("not a url", "a.mp3"), None);
    }

    #[test]
    fn relative_entries_are_kept_and_other_schemes_are_skipped() {
        let text = "#EXTM3U\n#EXTINF:5,Local\nsong.mp3\n#EXTINF:6,Skip\nftp://x/y.mp3\n";
        let entries = parse_m3u(text, "https://example.com/a/list.m3u").unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].url, "https://example.com/a/song.mp3");
        assert_eq!(entries[0].title, "Local");
    }

    #[test]
    fn playlist_detection_uses_extension_mime_or_header() {
        assert!(looks_like_playlist("https://x/a.m3u?t=1", None, ""));
        assert!(looks_like_playlist("https://x/a.M3U8", None, ""));
        assert!(looks_like_playlist(
            "https://x/stream",
            Some("audio/x-mpegurl; charset=utf-8"),
            ""
        ));
        assert!(looks_like_playlist(
            "https://x/list",
            None,
            "\u{feff}\n#EXTM3U\n"
        ));
        assert!(!looks_like_playlist(
            "https://x/a.mp3",
            Some("audio/mpeg"),
            "not a playlist"
        ));
        assert!(!looks_like_playlist("https://x/list", None, ""));
        assert!(is_m3u_mime("application/vnd.apple.mpegurl"));
        assert!(!is_m3u_mime("audio/mpeg"));
    }

    #[test]
    fn titles_come_from_the_url_path() {
        assert_eq!(
            title_from_url("https://cdn.example/a/My%20Song.mp3?x=1"),
            "My Song.mp3"
        );
        assert_eq!(title_from_url("https://cdn.example"), "cdn.example");
        assert_eq!(title_from_url("https://cdn.example/"), "cdn.example");
    }
}
