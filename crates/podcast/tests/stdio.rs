use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};

use serde_json::{Value, json};

fn binary() -> Command {
    Command::new(env!("CARGO_BIN_EXE_podcast"))
}

fn line(value: &Value) -> String {
    format!("{value}\n")
}

#[test]
fn hello_then_shutdown_over_stdio() {
    let mut child = binary()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    stdin
        .write_all(
            line(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "hello",
                "params": {
                    "api": 1,
                    "config": {"country": "gb", "max_episodes": 999},
                    "data_dir": "/tmp/podcast-test-data",
                    "platform": "linux-x86_64",
                    "locale": "en-CA",
                    "features": ["notice", "open-duration"]
                }
            }))
            .as_bytes(),
        )
        .unwrap();
    stdin.flush().unwrap();

    let mut answer = String::new();
    stdout.read_line(&mut answer).unwrap();
    let value: Value = serde_json::from_str(&answer).unwrap();
    assert_eq!(value["jsonrpc"], "2.0");
    assert_eq!(value["id"], 1);
    assert_eq!(
        value["result"],
        json!({"name": "Podcasts", "version": env!("CARGO_PKG_VERSION"), "api": 1})
    );
    assert!(value.get("error").is_none());

    stdin
        .write_all(line(&json!({"jsonrpc": "2.0", "id": 2, "method": "shutdown"})).as_bytes())
        .unwrap();
    stdin.flush().unwrap();

    answer.clear();
    stdout.read_line(&mut answer).unwrap();
    let value: Value = serde_json::from_str(&answer).unwrap();
    assert_eq!(value["id"], 2);
    assert_eq!(value, json!({"jsonrpc": "2.0", "id": 2, "result": null}));

    drop(stdin);
    let status = child.wait().unwrap();
    assert!(status.success());
}

#[test]
fn exits_when_stdin_closes_without_shutdown() {
    let mut child = binary()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    drop(child.stdin.take());
    let status = child.wait().unwrap();
    assert!(status.success());
}

#[test]
fn bad_frames_do_not_stop_the_process() {
    let mut child = binary()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    stdin.write_all(b"not json\n").unwrap();
    stdin
        .write_all(
            line(&json!({"jsonrpc": "2.0", "id": 3, "method": "source.radio", "params": {}}))
                .as_bytes(),
        )
        .unwrap();
    stdin.flush().unwrap();

    let mut answer = String::new();
    stdout.read_line(&mut answer).unwrap();
    let value: Value = serde_json::from_str(&answer).unwrap();
    assert_eq!(value["id"], 3);
    assert_eq!(value["error"]["code"], -32601);

    stdin
        .write_all(line(&json!({"jsonrpc": "2.0", "id": 4, "method": "shutdown"})).as_bytes())
        .unwrap();
    stdin.flush().unwrap();

    answer.clear();
    stdout.read_line(&mut answer).unwrap();
    let value: Value = serde_json::from_str(&answer).unwrap();
    assert_eq!(value["id"], 4);
    assert_eq!(value["result"], Value::Null);

    drop(stdin);
    assert!(child.wait().unwrap().success());
}
