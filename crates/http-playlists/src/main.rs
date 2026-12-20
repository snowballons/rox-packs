//! Rox HTTP & Playlists plugin process.
//!
//! Reads newline-delimited JSON-RPC 2.0 from stdin, answers on stdout, and
//! exits when stdin closes. `shutdown` answers on the stdin thread.

use std::io::{BufRead, BufReader, Write};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::thread;

use http_playlists::handlers::{self, Runtime};
use http_playlists::wire::{self, Request, Response};

const WORKERS: usize = 8;

struct Job {
    id: u64,
    method: String,
    params: serde_json::Value,
}

fn send(response: &Response) {
    let line = response.line();
    let mut out = std::io::stdout().lock();
    let _ = out.write_all(&line);
    let _ = out.flush();
}

fn log(text: &str) {
    eprintln!("{}", wire::clip(text));
}

fn handle_job(job: Job, runtime: &Mutex<Runtime>) {
    let response = match handlers::dispatch(runtime, &job.method, &job.params) {
        Ok(result) => Response::ok(job.id, result),
        Err(failure) => Response::err(job.id, failure),
    };
    send(&response);
}

fn main() {
    let runtime = Arc::new(Mutex::new(Runtime::default()));
    let (tx, rx) = mpsc::channel::<Job>();
    let rx = Arc::new(Mutex::new(rx));

    for _ in 0..WORKERS {
        let rx = Arc::clone(&rx);
        let runtime = Arc::clone(&runtime);
        thread::spawn(move || {
            loop {
                let job = {
                    let guard = rx.lock().unwrap_or_else(|e| e.into_inner());
                    guard.recv()
                };
                match job {
                    Ok(job) => handle_job(job, &runtime),
                    Err(_) => break,
                }
            }
        });
    }

    let sender: Sender<Job> = tx;
    let stdin = std::io::stdin();
    let mut reader = BufReader::new(stdin.lock());
    let mut line = Vec::new();

    loop {
        line.clear();
        match reader.read_until(b'\n', &mut line) {
            Ok(0) => break,
            Ok(_) => {}
            Err(error) => {
                log(&format!("stdin read failed: {error}"));
                break;
            }
        }

        let trimmed = line.trim_ascii();
        if trimmed.is_empty() {
            continue;
        }

        let request: Request = match serde_json::from_slice(trimmed) {
            Ok(request) => request,
            Err(error) => {
                log(&format!("invalid request: {error}"));
                continue;
            }
        };

        if let Some(version) = request.jsonrpc.as_deref()
            && version != "2.0"
        {
            log("invalid request: jsonrpc is not \"2.0\"");
            continue;
        }

        if request.method == "shutdown" {
            send(&Response::ok(request.id, serde_json::Value::Null));
            break;
        }

        let job = Job {
            id: request.id,
            method: request.method,
            params: request.params,
        };
        if sender.send(job).is_err() {
            break;
        }
    }

    // Drop remaining work and exit. In-flight calls may finish into a closed pipe.
}
