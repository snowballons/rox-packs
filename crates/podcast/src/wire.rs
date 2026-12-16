//! Newline-delimited JSON-RPC 2.0 wire types and helpers.

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const API: u32 = 1;
pub const VERSION: &str = "2.0.0";
pub const NAME: &str = "Podcasts";

pub const MAX_STRING: usize = 4096;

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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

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
    fn features_keep_only_strings() {
        let features = Features::from_value(Some(&json!(["notice", 4, "chapters"])));
        assert!(features.has("notice"));
        assert!(features.has("chapters"));
        assert!(!features.has("flags"));
    }
}
