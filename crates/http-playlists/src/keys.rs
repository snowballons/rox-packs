//! Stable node and track keys.
//!
//! Playlist node id: `pl:` + first 24 hex chars of SHA-256 of the trimmed
//! playlist URL. Track key: `http:` + first 24 hex chars of SHA-256 of the
//! trimmed track URL.

use sha2::{Digest, Sha256};

pub const PLAYLIST_PREFIX: &str = "pl:";
pub const LOCAL_PLAYLIST_PREFIX: &str = "lp:";
pub const TRACK_PREFIX: &str = "http:";

/// First 24 hex characters of SHA-256 of the UTF-8 text.
pub fn short_hash(text: &str) -> String {
    let digest = Sha256::digest(text.as_bytes());
    let mut out = String::with_capacity(24);
    for byte in &digest[..12] {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

/// Playlist node id for a playlist URL, trimmed of outer spaces only.
pub fn playlist_id(url: &str) -> String {
    format!("{PLAYLIST_PREFIX}{}", short_hash(url.trim()))
}

/// Local playlist node id for a file path, trimmed of outer spaces only.
pub fn local_playlist_id(path: &str) -> String {
    format!("{LOCAL_PLAYLIST_PREFIX}{}", short_hash(path.trim()))
}

/// Track key for a URL, trimmed of outer spaces only.
pub fn track_key(url: &str) -> String {
    format!("{TRACK_PREFIX}{}", short_hash(url.trim()))
}

/// True when `id` has a playlist node shape, remote or local.
pub fn is_playlist_id(id: &str) -> bool {
    id.strip_prefix(PLAYLIST_PREFIX)
        .or_else(|| id.strip_prefix(LOCAL_PLAYLIST_PREFIX))
        .is_some_and(|rest| !rest.is_empty())
}

/// True when `id` has the local playlist node shape.
pub fn is_local_playlist_id(id: &str) -> bool {
    id.strip_prefix(LOCAL_PLAYLIST_PREFIX)
        .is_some_and(|rest| !rest.is_empty())
}

/// True when `key` has the track key shape.
pub fn is_track_key(key: &str) -> bool {
    key.strip_prefix(TRACK_PREFIX)
        .is_some_and(|rest| !rest.is_empty())
}

/// First 16 hex chars of SHA-256 over `b"v1\n"` then the keys in order,
/// joined by `\n`, with no trailing newline.
pub fn sync_token<'a>(keys: impl IntoIterator<Item = &'a str>) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"v1\n");
    let mut first = true;
    for key in keys {
        if !first {
            hasher.update(b"\n");
        }
        hasher.update(key.as_bytes());
        first = false;
    }
    let digest = hasher.finalize();
    let mut out = String::with_capacity(16);
    for byte in &digest[..8] {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    // Golden values for fixed URLs. A refactor must not rekey.
    const PLAYLIST_URL: &str = "https://example.com/list.m3u";
    const TRACK_URL: &str = "https://example.com/track1.mp3";

    #[test]
    fn golden_playlist_id() {
        // sha256("https://example.com/list.m3u")[:24]
        assert_eq!(short_hash(PLAYLIST_URL), "bc7c89e3f2ea51499459b122");
        assert_eq!(playlist_id(PLAYLIST_URL), "pl:bc7c89e3f2ea51499459b122");
    }

    #[test]
    fn golden_track_key() {
        // sha256("https://example.com/track1.mp3")[:24]
        assert_eq!(short_hash(TRACK_URL), "2921e19e203ccbe4984132c1");
        assert_eq!(track_key(TRACK_URL), "http:2921e19e203ccbe4984132c1");
    }

    #[test]
    fn keys_trim_outer_spaces_only() {
        assert_eq!(
            track_key("  https://example.com/a  "),
            track_key("https://example.com/a")
        );
        assert_ne!(
            track_key("https://example.com/a"),
            track_key("https://example.com/A")
        );
        assert_ne!(
            track_key("https://example.com/a?x=1&y=2"),
            track_key("https://example.com/a?y=2&x=1")
        );
    }

    #[test]
    fn golden_sync_token() {
        // sha256(b"v1\n" + "http:a\nhttp:b")[:16]
        assert_eq!(sync_token(["http:a", "http:b"]), "ca2a597ff3313532");
        // sha256(b"v1\n")[:16]
        assert_eq!(sync_token([]), "2d27fbdf4e8ca207");
        assert_eq!(sync_token(["k1"]), "c77b388527ba7d35");
    }

    #[test]
    fn id_shape_checks() {
        assert!(is_playlist_id("pl:abc"));
        assert!(is_playlist_id("lp:abc"));
        assert!(!is_playlist_id("http:abc"));
        assert!(!is_playlist_id("pl:"));
        assert!(!is_playlist_id("lp:"));
        assert!(is_local_playlist_id("lp:abc"));
        assert!(!is_local_playlist_id("pl:abc"));
        assert_eq!(
            local_playlist_id("  /music/list.m3u  "),
            local_playlist_id("/music/list.m3u")
        );
        assert!(is_track_key("http:abc"));
        assert!(!is_track_key("pl:abc"));
        assert!(!is_track_key("lp:abc"));
        assert!(!is_track_key("http:"));
    }
}
