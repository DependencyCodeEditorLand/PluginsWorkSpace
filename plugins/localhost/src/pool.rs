// Copyright 2019-2023 Tauri Programme within The Commons Conservancy
// SPDX-License-Identifier: Apache-2.0
// SPDX-License-Identifier: MIT

//! Land patch boundary: bounded worker pool for the localhost asset server.
//!
//! Upstream `tauri-plugin-localhost` serves requests sequentially on one background
//! thread and `expect()`s on bind and response-write failures. The workbench loads
//! thousands of modules, so this fork:
//!
//! - binds `host:port` on the background thread and logs a bind failure to stderr
//!   (best-effort, never panics the host) before stopping the accept loop;
//! - dispatches accepted requests through a bounded pool of `worker_count()` threads so
//!   asset responses run concurrently;
//! - leaves the per-request asset lookup and response body in `lib.rs`, which is the
//!   part upstream can adopt unchanged.
//!
//! Removing the fork patch is deleting this file, restoring the sequential
//! `for req in server.incoming_requests()` loop in `lib.rs` and dropping the `mod pool;`
//! line. Upstream candidate: `tauri-apps/plugins-workspace`.

use std::sync::{mpsc, Arc, Mutex};
use std::thread;

use tiny_http::{Request, Server};

/// Minimum and maximum number of request-handling workers.
const MIN_WORKERS: usize = 4;
const MAX_WORKERS: usize = 16;

/// Number of request-handling workers for this host.
///
/// Available parallelism clamped to `MIN_WORKERS..=MAX_WORKERS`; falls back to
/// `MIN_WORKERS` when the platform cannot report it.
pub(crate) fn worker_count() -> usize {
    thread::available_parallelism()
        .map(|count| count.get())
        .unwrap_or(MIN_WORKERS)
        .clamp(MIN_WORKERS, MAX_WORKERS)
}

/// Binds `host:port` and serves every incoming request on the worker pool.
///
/// `handle` runs once per accepted request on a pool worker and owns responding to it.
/// A bind failure is logged to stderr (best-effort) and returns without panicking.
pub(crate) fn serve<H>(host: &str, port: u16, handle: H)
where
    H: Fn(Request) + Send + Sync + 'static,
{
    let server = match Server::http(format!("{host}:{port}")) {
        Ok(server) => server,
        Err(error) => {
            best_effort_stderr(format_args!(
                "[localhost] Unable to spawn server on {host}:{port}: {error}\n"
            ));
            return;
        }
    };

    let (sender, receiver) = mpsc::channel::<Request>();
    let receiver = Arc::new(Mutex::new(receiver));
    let handle = Arc::new(handle);

    for _ in 0..worker_count() {
        let receiver = Arc::clone(&receiver);
        let handle = Arc::clone(&handle);
        thread::spawn(move || loop {
            let request = {
                // Recover from a poisoned lock: one panicking handler must not take the
                // remaining workers down with it.
                let guard = match receiver.lock() {
                    Ok(guard) => guard,
                    Err(poisoned) => poisoned.into_inner(),
                };
                match guard.recv() {
                    Ok(request) => request,
                    // Every sender is gone: the accept loop stopped.
                    Err(_) => break,
                }
            };
            handle(request);
        });
    }

    // Accept loop: hand each request to the pool. `send` fails once every worker has
    // exited, which means nobody is left to answer requests.
    for request in server.incoming_requests() {
        if sender.send(request).is_err() {
            break;
        }
    }
}

/// Writes `args` to stderr, ignoring a closed or broken pipe.
fn best_effort_stderr(args: std::fmt::Arguments<'_>) {
    let _ = std::io::Write::write_fmt(&mut std::io::stderr(), args);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_count_is_bounded() {
        let workers = worker_count();
        assert!((MIN_WORKERS..=MAX_WORKERS).contains(&workers));
    }
}
