//! Method handlers and process state.

use std::path::PathBuf;
use std::sync::Mutex;

use serde_json::{Value, json};

use crate::store::Store;
use crate::wire::{self, Features, RpcFailure};

pub const DEFAULT_COUNTRY: &str = "us";
pub const DEFAULT_MAX_EPISODES: u32 = 300;
pub const MIN_MAX_EPISODES: u32 = 20;
pub const MAX_MAX_EPISODES: u32 = 500;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub country: String,
    pub max_episodes: u32,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            country: DEFAULT_COUNTRY.to_string(),
            max_episodes: DEFAULT_MAX_EPISODES,
        }
    }
}

/// Process state set up by `hello`.
#[derive(Default)]
pub struct Runtime {
    pub features: Features,
    pub config: Config,
    pub locale: String,
    pub platform: String,
    pub data_dir: Option<PathBuf>,
    pub store: Option<Store>,
    pub ready: bool,
}

impl std::fmt::Debug for Runtime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Runtime")
            .field("features", &self.features)
            .field("config", &self.config)
            .field("locale", &self.locale)
            .field("platform", &self.platform)
            .field("data_dir", &self.data_dir)
            .field("ready", &self.ready)
            .finish()
    }
}

/// A two-letter region from a BCP 47 tag, lowercased.
fn locale_region(locale: &str) -> Option<String> {
    let mut parts = locale.split('-');
    parts.next()?;
    parts.find_map(|part| {
        let region = part.split('.').next().unwrap_or(part);
        (region.len() == 2 && region.bytes().all(|b| b.is_ascii_alphabetic()))
            .then(|| region.to_ascii_lowercase())
    })
}

/// Lowercase ISO alpha-2, or `us` for anything else.
pub fn normalize_country(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.len() == 2 && trimmed.bytes().all(|b| b.is_ascii_alphabetic()) {
        trimmed.to_ascii_lowercase()
    } else {
        DEFAULT_COUNTRY.to_string()
    }
}

fn resolve_country(config: &Value, locale: &str) -> String {
    match config.get("country").and_then(Value::as_str).map(str::trim) {
        Some(raw) if !raw.is_empty() => normalize_country(raw),
        _ => locale_region(locale).unwrap_or_else(|| DEFAULT_COUNTRY.to_string()),
    }
}

fn resolve_max_episodes(config: &Value) -> u32 {
    let Some(value) = config.get("max_episodes").and_then(Value::as_i64) else {
        return DEFAULT_MAX_EPISODES;
    };
    value.clamp(MIN_MAX_EPISODES as i64, MAX_MAX_EPISODES as i64) as u32
}

pub fn parse_config(config: &Value, locale: &str) -> Config {
    Config {
        country: resolve_country(config, locale),
        max_episodes: resolve_max_episodes(config),
    }
}

fn hello(runtime: &mut Runtime, params: &Value) -> Result<Value, RpcFailure> {
    let object = params
        .as_object()
        .ok_or_else(|| RpcFailure::invalid_params("hello params must be an object"))?;

    let data_dir = object
        .get("data_dir")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| RpcFailure::invalid_params("hello needs a data_dir"))?;

    let config = object.get("config").cloned().unwrap_or(Value::Null);
    let locale = object
        .get("locale")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let platform = object
        .get("platform")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();

    let data_dir = PathBuf::from(data_dir);
    let store = Store::open(&data_dir)
        .map_err(|e| RpcFailure::failure(format!("Cannot open database: {e}")))?;

    runtime.features = Features::from_value(object.get("features"));
    runtime.config = parse_config(&config, &locale);
    runtime.locale = locale;
    runtime.platform = platform;
    runtime.data_dir = Some(data_dir);
    runtime.store = Some(store);
    runtime.ready = true;

    Ok(json!({
        "name": wire::NAME,
        "version": wire::VERSION,
        "api": wire::API,
    }))
}

/// Dispatch one request. `shutdown` is handled by the transport loop.
pub fn dispatch(runtime: &Mutex<Runtime>, method: &str, params: &Value) -> Result<Value, RpcFailure> {
    match method {
        "hello" => {
            let mut state = runtime.lock().unwrap_or_else(|e| e.into_inner());
            hello(&mut state, params)
        }
        _ => Err(RpcFailure::method_not_found(method)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn country_is_normalized() {
        assert_eq!(normalize_country("CA"), "ca");
        assert_eq!(normalize_country(" gb "), "gb");
        assert_eq!(normalize_country("USA"), "us");
        assert_eq!(normalize_country(""), "us");
        assert_eq!(normalize_country("1a"), "us");
    }

    #[test]
    fn locale_region_is_used_only_when_country_is_missing() {
        let locale = "en-CA";
        assert_eq!(parse_config(&json!({}), locale).country, "ca");
        assert_eq!(parse_config(&json!({"country": "gb"}), locale).country, "gb");
        assert_eq!(parse_config(&json!({"country": "bad"}), locale).country, "us");
        assert_eq!(parse_config(&json!({}), "zh-Hans").country, "us");
    }

    #[test]
    fn max_episodes_defaults_and_clamps() {
        assert_eq!(
            parse_config(&json!({}), "en").max_episodes,
            DEFAULT_MAX_EPISODES
        );
        assert_eq!(
            parse_config(&json!({"max_episodes": 5}), "en").max_episodes,
            MIN_MAX_EPISODES
        );
        assert_eq!(
            parse_config(&json!({"max_episodes": 999}), "en").max_episodes,
            MAX_MAX_EPISODES
        );
        assert_eq!(
            parse_config(&json!({"max_episodes": 123}), "en").max_episodes,
            123
        );
        assert_eq!(
            parse_config(&json!({"max_episodes": "300"}), "en").max_episodes,
            DEFAULT_MAX_EPISODES
        );
    }

    #[test]
    fn hello_returns_the_exact_result() {
        let runtime = Mutex::new(Runtime::default());
        let result = dispatch(
            &runtime,
            "hello",
            &json!({
                "api": 1,
                "config": {},
                "data_dir": "/tmp/podcast-data",
                "platform": "linux-x86_64",
                "locale": "en-CA",
                "features": ["notice", "node-kind"]
            }),
        )
        .unwrap();

        assert_eq!(
            result,
            json!({"name": "Podcasts", "version": "2.0.0", "api": 1})
        );

        let state = runtime.lock().unwrap();
        assert_eq!(state.config.country, "ca");
        assert_eq!(state.config.max_episodes, 300);
        assert_eq!(state.locale, "en-CA");
        assert!(state.ready);
        assert!(state.features.has("notice"));
        assert!(state.features.has("node-kind"));
        assert!(!state.features.has("flags"));
    }

    #[test]
    fn hello_requires_data_dir() {
        let runtime = Mutex::new(Runtime::default());
        let failed = dispatch(&runtime, "hello", &json!({})).unwrap_err();
        assert_eq!(failed.code, wire::INVALID_PARAMS);

        let failed = dispatch(&runtime, "hello", &json!({"data_dir": "  "})).unwrap_err();
        assert_eq!(failed.code, wire::INVALID_PARAMS);
    }

    #[test]
    fn unknown_methods_return_method_not_found() {
        let runtime = Mutex::new(Runtime::default());
        let failed = dispatch(&runtime, "source.radio", &json!({})).unwrap_err();
        assert_eq!(failed.code, wire::METHOD_NOT_FOUND);
    }
}
