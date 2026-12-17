//! Stable node and track keys shared with the Python plugin.
//!
//! Show id: `show:` + first 24 hex chars of SHA-256 of the UTF-8 feed URL
//! (trimmed of outer spaces only). Episode key: `ep:<show hash>:<guid hash>`,
//! where the guid falls back to the enclosure URL when the item has none.

use sha2::{Digest, Sha256};

use crate::store::short_hash;

pub const SHOW_PREFIX: &str = "show:";
pub const EPISODE_PREFIX: &str = "ep:";

/// First 16 hex chars of SHA-256 over `b"v2\n"` then the episode keys in
/// order, joined by `\n`, with no trailing newline.
pub fn sync_token<'a>(keys: impl IntoIterator<Item = &'a str>) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"v2\n");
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

/// Hash of a feed URL, trimmed of leading and trailing spaces.
pub fn clean_key(raw: &str) -> String {
    short_hash(raw.trim())
}

/// The hash part of a show id.
pub fn show_key(feed_url: &str) -> String {
    clean_key(feed_url)
}

/// Full show node id: `show:<hash>`.
pub fn show_id(feed_url: &str) -> String {
    format!("{SHOW_PREFIX}{}", show_key(feed_url))
}

/// Full episode key: `ep:<show hash>:<guid hash>`.
pub fn episode_key(feed_url: &str, guid: &str) -> String {
    episode_key_from_show_key(&show_key(feed_url), guid)
}

/// Episode key when the show hash is already known.
pub fn episode_key_from_show_key(show_key: &str, guid: &str) -> String {
    format!("{EPISODE_PREFIX}{show_key}:{}", short_hash(guid))
}

/// Hash part of a `show:<hash>` id, or `None` for another id shape.
pub fn show_key_of_id(id: &str) -> Option<&str> {
    id.strip_prefix(SHOW_PREFIX).filter(|rest| !rest.is_empty())
}

/// Show hash inside `ep:<show hash>:<guid hash>`, or `None`.
pub fn show_key_of_episode_key(key: &str) -> Option<&str> {
    let rest = key.strip_prefix(EPISODE_PREFIX)?;
    let (show_key, _guid_hash) = rest.split_once(':')?;
    (!show_key.is_empty()).then_some(show_key)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Golden values for a fixed URL and guid. A refactor must not rekey.
    const FEED_URL: &str = "https://example.com/podcast/feed.xml";
    const GUID: &str = "episode-0001";

    #[test]
    fn golden_show_key_and_id() {
        // sha256("https://example.com/podcast/feed.xml")[:24]
        assert_eq!(show_key(FEED_URL), "6a62e3b54d357135ee26bf20");
        assert_eq!(show_id(FEED_URL), "show:6a62e3b54d357135ee26bf20");
    }

    #[test]
    fn golden_episode_key() {
        // sha256("episode-0001")[:24]
        assert_eq!(short_hash(GUID), "40837c765c0a19b8bdd73c35");
        assert_eq!(
            episode_key(FEED_URL, GUID),
            "ep:6a62e3b54d357135ee26bf20:40837c765c0a19b8bdd73c35"
        );
    }

    #[test]
    fn keys_trim_outer_spaces_only() {
        assert_eq!(
            clean_key("  https://example.com/a  "),
            clean_key("https://example.com/a")
        );
        assert_ne!(
            clean_key("https://example.com/a"),
            clean_key("https://example.com/A")
        );
        assert_ne!(
            clean_key("https://example.com/a?x=1&y=2"),
            clean_key("https://example.com/a?y=2&x=1")
        );
    }

    #[test]
    fn golden_sync_token() {
        // sha256(b"v2\n" + "ep:a:1\nep:a:2")[:16]
        assert_eq!(sync_token(["ep:a:1", "ep:a:2"]), "7649c249300a2fc3");
        // sha256(b"v2\n")[:16]
        assert_eq!(sync_token([]), "81db67b6a5702b9b");
        assert_eq!(sync_token(["ek1"]), "202370adf31210ed");
        // The old Python token shape (no version prefix) must not match.
        assert_ne!(sync_token(["ep:a:1", "ep:a:2"]), "6978352e6289ba09");
    }

    #[test]
    fn ids_parse_back_to_keys() {
        let id = show_id(FEED_URL);
        assert_eq!(show_key_of_id(&id), Some(show_key(FEED_URL).as_str()));
        assert_eq!(show_key_of_id("ep:x:y"), None);
        assert_eq!(show_key_of_id("show:"), None);

        let key = episode_key(FEED_URL, GUID);
        assert_eq!(
            show_key_of_episode_key(&key),
            Some(show_key(FEED_URL).as_str())
        );
        assert_eq!(show_key_of_episode_key("show:abc"), None);
        assert_eq!(show_key_of_episode_key("ep:abc"), None);
    }
}
