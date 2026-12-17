//! Newline-delimited JSON-RPC 2.0 wire types and helpers.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub const API: u32 = 1;
pub const VERSION: &str = "2.0.0";
pub const NAME: &str = "Podcasts";

pub const MAX_STRING: usize = 4096;

/// Entries per browse page and tracks per sync page.
pub const PAGE_SIZE: usize = 100;

pub const METHOD_NOT_FOUND: i64 = -32601;
pub const INVALID_PARAMS: i64 = -32602;
pub const FAILURE: i64 = -32000;

/// One inbound request from the host.
#[derive(Debug, Deserialize)]
pub struct Request {
    #[serde(default)]
    pub jsonrpc: Option<String>,
    pub id: u64,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

/// Standard base64 with padding, for `source.read` answers.
pub fn base64_encode(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] =
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = *chunk.get(1).unwrap_or(&0) as u32;
        let b2 = *chunk.get(2).unwrap_or(&0) as u32;
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(ALPHABET[((n >> 18) & 63) as usize] as char);
        out.push(ALPHABET[((n >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(ALPHABET[((n >> 6) & 63) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(ALPHABET[(n & 63) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

/// Cut text to the string cap on a character boundary.
pub fn clip(text: &str) -> String {
    if text.len() <= MAX_STRING {
        return text.to_string();
    }
    let mut end = MAX_STRING;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_string()
}

/// A failed handler call. The host reads only `message`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RpcFailure {
    pub code: i64,
    pub message: String,
}

impl RpcFailure {
    pub fn invalid_params(message: impl Into<String>) -> Self {
        Self {
            code: INVALID_PARAMS,
            message: clip(&message.into()),
        }
    }

    pub fn failure(message: impl Into<String>) -> Self {
        Self {
            code: FAILURE,
            message: clip(&message.into()),
        }
    }

    pub fn method_not_found(method: &str) -> Self {
        Self {
            code: METHOD_NOT_FOUND,
            message: clip(&format!("unknown method: {method}")),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct ErrorBody {
    code: i64,
    message: String,
}

/// An answer line. A present `result` is always serialized, including null.
#[derive(Debug, Serialize)]
pub struct Response {
    pub jsonrpc: &'static str,
    pub id: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ErrorBody>,
}

impl Response {
    pub fn ok(id: u64, result: Value) -> Self {
        Self {
            jsonrpc: "2.0",
            id,
            result: Some(result),
            error: None,
        }
    }

    pub fn err(id: u64, failure: RpcFailure) -> Self {
        Self {
            jsonrpc: "2.0",
            id,
            result: None,
            error: Some(ErrorBody {
                code: failure.code,
                message: clip(&failure.message),
            }),
        }
    }

    /// One UTF-8 JSON line with a trailing newline.
    pub fn line(&self) -> Vec<u8> {
        let mut bytes = serde_json::to_vec(self).unwrap_or_else(|_| {
            br#"{"jsonrpc":"2.0","id":0,"error":{"code":-32000,"message":"serialization failed"}}"#
                .to_vec()
        });
        bytes.push(b'\n');
        bytes
    }
}

/// The optional API 1 parts the host listed in `hello`.
#[derive(Clone, Debug, Default)]
pub struct Features {
    names: std::collections::HashSet<String>,
}

impl Features {
    pub fn from_value(value: Option<&Value>) -> Self {
        let mut names = std::collections::HashSet::new();
        if let Some(items) = value.and_then(Value::as_array) {
            for item in items {
                if let Some(name) = item.as_str() {
                    names.insert(name.to_string());
                }
            }
        }
        Self { names }
    }

    pub fn has(&self, name: &str) -> bool {
        self.names.contains(name)
    }
}

// ---------------------------------------------------------------------------
// Page builders. Optional fields are omitted when the host did not list the
// feature that reads them.

/// The node body without the `{"node": ...}` entry wrapper.
pub fn node_body(
    features: &Features,
    id: &str,
    title: &str,
    subtitle: &str,
    collection: bool,
    kind: Option<&str>,
    art_key: Option<&str>,
    flags: Option<&[&str]>,
    home: bool,
) -> Value {
    let mut body = serde_json::Map::new();
    body.insert("id".to_string(), Value::String(clip(id)));
    body.insert("title".to_string(), Value::String(clip(title)));
    body.insert("subtitle".to_string(), Value::String(clip(subtitle)));
    body.insert("collection".to_string(), Value::Bool(collection));
    if features.has("node-kind")
        && let Some(kind) = kind.filter(|kind| !kind.is_empty())
    {
        body.insert("kind".to_string(), Value::String(kind.to_string()));
    }
    if features.has("node-art")
        && let Some(art) = art_key.filter(|art| !art.is_empty())
    {
        body.insert("art".to_string(), Value::String(clip(art)));
    }
    if features.has("flags")
        && let Some(flags) = flags
    {
        let list: Vec<Value> = flags.iter().map(|f| Value::String((*f).to_string())).collect();
        body.insert("flags".to_string(), Value::Array(list));
    }
    if home && features.has("home") {
        body.insert("home".to_string(), Value::Bool(true));
    }
    Value::Object(body)
}

/// A `{"node": {...}}` entry.
pub fn node_entry(
    features: &Features,
    id: &str,
    title: &str,
    subtitle: &str,
    collection: bool,
    kind: Option<&str>,
    art_key: Option<&str>,
    flags: Option<&[&str]>,
    home: bool,
) -> Value {
    json!({
        "node": node_body(features, id, title, subtitle, collection, kind, art_key, flags, home)
    })
}

/// Entries under a section heading. Without `sections` the entries stay flat.
/// Without `tiles` the heading has no layout.
pub fn section(
    features: &Features,
    title: &str,
    subtitle: Option<&str>,
    entries: Vec<Value>,
    tiles: bool,
) -> Vec<Value> {
    if entries.is_empty() || !features.has("sections") {
        return entries;
    }
    let mut heading = serde_json::Map::new();
    heading.insert("title".to_string(), Value::String(clip(title)));
    if let Some(subtitle) = subtitle.filter(|text| !text.is_empty()) {
        heading.insert("subtitle".to_string(), Value::String(clip(subtitle)));
    }
    if tiles && features.has("tiles") {
        heading.insert("layout".to_string(), Value::String("tiles".to_string()));
    }
    let mut out = Vec::with_capacity(entries.len() + 1);
    out.push(json!({ "section": Value::Object(heading) }));
    out.extend(entries);
    out
}

/// All parts of a track row the wire needs.
pub struct TrackInput<'a> {
    pub key: &'a str,
    pub title: &'a str,
    pub artist: &'a str,
    pub album_artist: &'a str,
    pub album: &'a str,
    pub genre: &'a str,
    pub year: i64,
    pub disc_no: i64,
    pub track_no: i64,
    pub duration_ms: i64,
    pub codec: &'a str,
    pub bitrate_kbps: i64,
    /// Full date for the `published` field, `YYYY-MM-DD`.
    pub published: Option<&'a str>,
    /// The show node body for `go_to.album`.
    pub go_to_album: Option<Value>,
    /// Row flags when the plugin knows them; `None` omits the field.
    pub flags: Option<Vec<String>>,
}

/// A track's own object, for sync pages and inside a browse entry.
pub fn track_body(features: &Features, input: &TrackInput<'_>) -> Value {
    let mut body = serde_json::Map::new();
    body.insert("key".to_string(), Value::String(clip(input.key)));
    body.insert("title".to_string(), Value::String(clip(input.title)));
    body.insert("artist".to_string(), Value::String(clip(input.artist)));
    body.insert(
        "album_artist".to_string(),
        Value::String(clip(input.album_artist)),
    );
    body.insert("album".to_string(), Value::String(clip(input.album)));
    body.insert("genre".to_string(), Value::String(clip(input.genre)));
    body.insert(
        "year".to_string(),
        Value::from(input.year.clamp(0, u16::MAX as i64) as u16),
    );
    body.insert(
        "disc_no".to_string(),
        Value::from(input.disc_no.clamp(0, u16::MAX as i64) as u16),
    );
    body.insert(
        "track_no".to_string(),
        Value::from(input.track_no.clamp(0, u16::MAX as i64) as u16),
    );
    body.insert(
        "duration_ms".to_string(),
        Value::from(input.duration_ms.clamp(0, u32::MAX as i64) as u32),
    );
    body.insert("codec".to_string(), Value::String(clip(input.codec)));
    body.insert(
        "bitrate_kbps".to_string(),
        Value::from(input.bitrate_kbps.clamp(0, u16::MAX as i64) as u16),
    );
    body.insert("live".to_string(), Value::Bool(false));
    if features.has("fields")
        && let Some(date) = input.published
    {
        body.insert("values".to_string(), json!({ "published": date }));
    }
    if features.has("go-to")
        && let Some(album) = &input.go_to_album
    {
        body.insert("go_to".to_string(), json!({ "album": album }));
    }
    if features.has("flags")
        && let Some(flags) = &input.flags
    {
        body.insert("flags".to_string(), json!(flags));
    }
    Value::Object(body)
}

/// A `{"track": {...}}` browse entry.
pub fn track_entry(features: &Features, input: &TrackInput<'_>) -> Value {
    json!({ "track": track_body(features, input) })
}

/// A browse page. `notice` is `(kind, text)` where kind is `info` or `setup`.
pub fn page(
    features: &Features,
    entries: Vec<Value>,
    cursor: Option<String>,
    notice: Option<(&str, &str)>,
    views: &[(&str, &str)],
    view: Option<&str>,
    fields: &[(&str, &str, &str)],
) -> Value {
    let mut body = serde_json::Map::new();
    body.insert("entries".to_string(), Value::Array(entries));
    body.insert(
        "cursor".to_string(),
        cursor.map(Value::String).unwrap_or(Value::Null),
    );
    if features.has("notice")
        && let Some((kind, text)) = notice
    {
        body.insert(
            "notice".to_string(),
            json!({ "kind": kind, "text": clip(text) }),
        );
    }
    if features.has("views") && !views.is_empty() {
        let list: Vec<Value> = views
            .iter()
            .map(|(id, label)| json!({ "id": id, "label": label }))
            .collect();
        body.insert("views".to_string(), Value::Array(list));
        if let Some(view) = view {
            body.insert("view".to_string(), Value::String(view.to_string()));
        }
    }
    if features.has("fields") && !fields.is_empty() {
        let list: Vec<Value> = fields
            .iter()
            .map(|(id, label, kind)| json!({ "id": id, "label": label, "kind": kind }))
            .collect();
        body.insert("fields".to_string(), Value::Array(list));
    }
    Value::Object(body)
}

/// A sync page. `cursor` and `token` are explicit nulls when absent.
pub fn sync_page(
    unchanged: bool,
    tracks: Vec<Value>,
    cursor: Option<String>,
    token: Option<String>,
) -> Value {
    json!({
        "unchanged": unchanged,
        "tracks": tracks,
        "cursor": cursor,
        "token": token,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ok_with_null_result_keeps_the_result_field() {
        let line = Response::ok(3, Value::Null).line();
        assert_eq!(line.last(), Some(&b'\n'));
        let back: Value = serde_json::from_slice(&line).unwrap();
        assert_eq!(back, json!({"jsonrpc": "2.0", "id": 3, "result": null}));
        assert!(back.get("error").is_none());
    }

    #[test]
    fn err_omits_the_result_field() {
        let line = Response::err(4, RpcFailure::failure("no feed")).line();
        let back: Value = serde_json::from_slice(&line).unwrap();
        assert_eq!(
            back,
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "error": {"code": -32000, "message": "no feed"}
            })
        );
        assert!(back.get("result").is_none());
    }

    #[test]
    fn parse_request_tolerates_missing_params() {
        let request: Request =
            serde_json::from_value(json!({"id": 1, "method": "hello"})).unwrap();
        assert_eq!(request.id, 1);
        assert_eq!(request.method, "hello");
        assert!(request.params.is_null());
    }

    #[test]
    fn base64_matches_standard_vectors() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode(b"foob"), "Zm9vYg==");
        assert_eq!(base64_encode(b"fooba"), "Zm9vYmE=");
        assert_eq!(base64_encode(b"foobar"), "Zm9vYmFy");
        assert_eq!(base64_encode(&[0xff, 0x00, 0x80]), "/wCA");
    }

    #[test]
    fn features_keep_only_strings() {
        let features = Features::from_value(Some(&json!(["notice", 4, "chapters"])));
        assert!(features.has("notice"));
        assert!(features.has("chapters"));
        assert!(!features.has("flags"));
    }
}
