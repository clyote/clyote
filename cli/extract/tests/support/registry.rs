//! The registry of API manifests as a loopback server: `index.json` and `<id>/<version>/<file>`,
//! answered from a table. A test whose command downloads a manifest, or lists what is published,
//! points `CLYOTE_SOURCES_URL` here, so no test leaves the machine.
//!
//! [`published`] serves the two APIs of the shared test data
//! (`core/core/tests/fixtures/<id>/manifests/<id>/manifest.yaml`): `pokeapi`, which is stable, and
//! `github`, which is experimental.
#![allow(dead_code)]

use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

/// The environment variable that names the registry a command reads.
pub(crate) const VARIABLE: &str = "CLYOTE_SOURCES_URL";

/// The path the newest release is answered at.
pub(crate) const RELEASE_PATH: &str = "/releases/latest";

/// The date of every version of the index [`published`] serves.
pub(crate) const DATE: &str = "2026-12-26";

/// What the index of [`published`] says of `github`.
pub(crate) const GITHUB_REASON: &str =
    "it was run against the live service without a token only, never signed in.";

pub(crate) const POKEAPI: &str =
    include_str!("../../../../core/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml");
pub(crate) const GITHUB: &str =
    include_str!("../../../../core/core/tests/fixtures/github/manifests/github/manifest.yaml");

pub(crate) fn digest(bytes: &[u8]) -> String {
    clyote_core::digest::sha256_hex(bytes)
}

/// The answers of the server by path: status and body.
type Answers = Arc<Mutex<BTreeMap<String, (u16, Vec<u8>)>>>;

/// A loopback server that answers from a table of paths and keeps the requests it saw.
pub(crate) struct Registry {
    port: u16,
    answers: Answers,
    seen: Arc<Mutex<Vec<String>>>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Registry {
    /// A server that answers 404 to every path.
    pub(crate) fn empty() -> Self {
        let server = tiny_http::Server::http("127.0.0.1:0").expect("bind a loopback port");
        let port = server.server_addr().to_ip().expect("an address").port();
        let answers: Answers = Arc::default();
        let seen: Arc<Mutex<Vec<String>>> = Arc::default();
        let stop = Arc::new(AtomicBool::new(false));
        let thread = {
            let (answers, seen, stop) = (answers.clone(), seen.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    let Ok(Some(request)) = server.recv_timeout(Duration::from_millis(25)) else {
                        continue;
                    };
                    let path = request.url().to_owned();
                    seen.lock().unwrap().push(path.clone());
                    let (status, body) = answers
                        .lock()
                        .unwrap()
                        .get(&path)
                        .cloned()
                        .unwrap_or((404, b"not found".to_vec()));
                    let _ = request
                        .respond(tiny_http::Response::from_data(body).with_status_code(status));
                }
            })
        };
        Self {
            port,
            answers,
            seen,
            stop,
            thread: Some(thread),
        }
    }

    pub(crate) fn put(&self, path: &str, status: u16, body: &str) {
        self.answers
            .lock()
            .unwrap()
            .insert(path.to_owned(), (status, body.as_bytes().to_vec()));
    }

    pub(crate) fn url(&self) -> String {
        format!("http://127.0.0.1:{}/sources", self.port)
    }

    /// The address this server answers about the newest release at, for
    /// `CLYOTE_TEST_RELEASE_URL`.
    pub(crate) fn release_url(&self) -> String {
        format!("http://127.0.0.1:{}{RELEASE_PATH}", self.port)
    }

    /// Answer that `version` is the newest release.
    pub(crate) fn release(&self, version: &str) {
        let answer = json!({"tag_name": format!("v{version}"), "draft": false});
        self.put(RELEASE_PATH, 200, &answer.to_string());
    }

    pub(crate) fn requests(&self) -> Vec<String> {
        self.seen.lock().unwrap().clone()
    }
}

impl Drop for Registry {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// The index entry of the one version `0.1.0` of `id`.
fn entry(id: &str, manifest: &str, reason: Option<&str>) -> Value {
    let mut source = json!({"versions": [{
        "version": "0.1.0",
        "min_clyote": "0.1.0",
        "date": DATE,
        "files": [{
            "path": format!("{id}/0.1.0/manifest.yaml"),
            "sha256": digest(manifest.as_bytes()),
        }],
    }]});
    if let Some(reason) = reason {
        source["stability"] = json!("experimental");
        source["experimental_reason"] = json!(reason);
    }
    source
}

/// A registry that publishes `pokeapi` and `github`.
pub(crate) fn published() -> Registry {
    let registry = Registry::empty();
    let index = json!({"schema_version": 1, "sources": {
        "github": entry("github", GITHUB, Some(GITHUB_REASON)),
        "pokeapi": entry("pokeapi", POKEAPI, None),
    }});
    registry.put("/sources/index.json", 200, &index.to_string());
    registry.put("/sources/pokeapi/0.1.0/manifest.yaml", 200, POKEAPI);
    registry.put("/sources/github/0.1.0/manifest.yaml", 200, GITHUB);
    registry.release(env!("CARGO_PKG_VERSION"));
    registry
}

/// The address of one [`published`] registry that lasts as long as the test process.
pub(crate) fn url() -> &'static str {
    static URL: OnceLock<(Registry, String)> = OnceLock::new();
    &URL.get_or_init(|| {
        let registry = published();
        let url = registry.url();
        (registry, url)
    })
    .1
}

/// [`Registry::release_url`] of the registry of [`url`], which says that this version is the
/// newest.
pub(crate) fn release_url() -> String {
    url().replace("/sources", RELEASE_PATH)
}

/// An address on this machine where nothing listens: the registry cannot be reached.
pub(crate) fn unreachable() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a loopback port");
    let port = listener.local_addr().expect("an address").port();
    drop(listener);
    format!("http://127.0.0.1:{port}/sources")
}
