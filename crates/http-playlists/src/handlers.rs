//! Method handlers and process state.

use std::path::PathBuf;
use std::sync::Mutex;

use serde_json::{Value, json};

use crate::wire::{self, Features, RpcFailure};

pub const DEFAULT_USER_AGENT: &str =
    "RoxHttpPlaylistsPlugin/0.1.0 (+https://github.com/zealsprince/rox)";
const MAX_USER_AGENT: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub user_agent: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            user_agent: DEFAULT_USER_AGENT.to_string(),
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

pub fn parse_config(config: &Value) -> Config {
    let user_agent = config
        .get("user_agent")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or(DEFAULT_USER_AGENT);
    let mut user_agent = user_agent.to_string();
    if user_agent.len() > MAX_USER_AGENT {
        let mut end = MAX_USER_AGENT;
        while !user_agent.is_char_boundary(end) {
            end -= 1;
        }
        user_agent.truncate(end);
    }
    Config { user_agent }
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

    runtime.features = Features::from_value(object.get("features"));
    runtime.config = parse_config(&config);
    runtime.locale = locale;
    runtime.platform = platform;
    runtime.data_dir = Some(PathBuf::from(data_dir));
    runtime.ready = true;

    Ok(json!({
        "name": wire::NAME,
        "version": wire::VERSION,
        "api": wire::API,
    }))
}

/// Dispatch one request. `shutdown` is handled by the transport loop.
pub fn dispatch(
    runtime: &Mutex<Runtime>,
    method: &str,
    params: &Value,
) -> Result<Value, RpcFailure> {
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

    fn temp_dir(name: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "rox-http-playlists-handlers-test-{}-{}",
            std::process::id(),
            name
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        path
    }

    #[test]
    fn hello_returns_the_exact_result() {
        let dir = temp_dir("hello");
        let runtime = Mutex::new(Runtime::default());
        let result = dispatch(
            &runtime,
            "hello",
            &json!({
                "api": 1,
                "config": {"user_agent": "TestAgent/1.0"},
                "data_dir": dir,
                "platform": "linux-x86_64",
                "locale": "en-CA",
                "features": ["open-duration", "node-kind"],
            }),
        )
        .unwrap();
        assert_eq!(
            result,
            json!({"name": "HTTP & Playlists", "version": "0.1.0", "api": 1})
        );
        let state = runtime.lock().unwrap();
        assert!(state.ready);
        assert_eq!(state.config.user_agent, "TestAgent/1.0");
        assert!(state.features.has("open-duration"));
        assert_eq!(state.data_dir.as_deref(), Some(dir.as_path()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn hello_requires_data_dir() {
        let runtime = Mutex::new(Runtime::default());
        assert!(dispatch(&runtime, "hello", &json!({})).is_err());
        assert!(dispatch(&runtime, "hello", &json!({"data_dir": " "})).is_err());
        assert!(dispatch(&runtime, "hello", &json!({"data_dir": 4})).is_err());
        assert!(dispatch(&runtime, "hello", &json!([])).is_err());
    }

    #[test]
    fn user_agent_defaults_and_clamps() {
        assert_eq!(
            parse_config(&json!({})).user_agent,
            DEFAULT_USER_AGENT.to_string()
        );
        assert_eq!(
            parse_config(&json!({"user_agent": "   "})).user_agent,
            DEFAULT_USER_AGENT.to_string()
        );
        assert_eq!(
            parse_config(&json!({"user_agent": "  Agent/1  "})).user_agent,
            "Agent/1"
        );
        let long = "a".repeat(MAX_USER_AGENT + 100);
        assert_eq!(
            parse_config(&json!({"user_agent": long})).user_agent.len(),
            MAX_USER_AGENT
        );
    }

    #[test]
    fn unknown_method_is_method_not_found() {
        let runtime = Mutex::new(Runtime::default());
        let failure = dispatch(&runtime, "source.radio", &json!({})).unwrap_err();
        assert_eq!(failure.code, wire::METHOD_NOT_FOUND);
    }
}
