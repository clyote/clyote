//! A recording of a run that logs in: the session token reaches the recorder from the
//! authenticator, through every layer of the run, and is in no file it writes.
mod common;

use clyote_core::execution::{ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits};
use clyote_core::load_source_execution;
use clyote_core::recording::{Recorder, RecordingSecrets};
use common::scripted::{Documents, Rows, Secrets, Time, reply};
use serde_json::json;
use std::{collections::BTreeMap, time::Duration};

/// Printable, and written differently in a query, in JSON and as it is.
const TOKEN: &str = "session/token+0001=";
/// A token of the login answer that the run never sends.
const REFRESH: &str = "refresh-token-0002";

struct Api;

impl HttpPort for Api {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        if request.url.ends_with("/login") {
            let mut answer = reply(200, json!({}));
            // The slash as a JSON escape, and the token echoed under another name.
            answer.body = format!(
                r#"{{"token":"{}","refresh_token":"{REFRESH}","echo":"sid is {TOKEN}"}}"#,
                TOKEN.replace('/', "\\/")
            )
            .into_bytes();
            return Ok(answer);
        }
        Ok(reply(200, json!({"data": [{"id": 1}]})))
    }
}

#[test]
fn a_session_token_sent_as_a_parameter_is_in_no_recorded_file() {
    let manifest = json!({
        "api_version": "clyote/v1", "kind": "manifest", "id": "logs-in", "version": "0.1.0",
        "base_url": "https://api.example.com/v1/",
        "config_schema": {
            "type": "object", "additionalProperties": false,
            "properties": {
                "user": {"type": "string"},
                "password": {"type": "string", "secret": true}
            }
        },
        "auth": {
            "type": "session_token",
            "login": {
                "base_url": "https://api.example.com/v1/", "path": "login", "method": "POST",
                "body": {"user": "{{ config['user'] }}", "password": "{{ config['password'] }}"}
            },
            "session_token_path": ["token"],
            "expiration_duration": "PT1H",
            "inject": {"param": "sid", "token": "{{ session_token }}"}
        },
        "streams": [{
            "name": "items", "path": "items", "records_path": ["data"],
            "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
        }]
    });
    let pipeline = json!({
        "id": "logs-in-example",
        "streams": [{"name": "items", "sync_mode": "full_refresh"}],
        "config": {"user": "reader"},
        "secrets": {"password": "projects/12345/secrets/password/versions/latest"}
    });
    let documents = Documents::new();
    let source = documents.write("source", &manifest);
    let loaded = load_source_execution(&source, pipeline).unwrap();
    let mut http = Recorder::new(Api);
    let mut secrets = RecordingSecrets::new(Secrets);
    loaded
        .plan
        .execute_from_state(
            &mut http,
            &mut secrets,
            &mut Time::default(),
            &mut Rows::default(),
            &Limits::default(),
            BTreeMap::new(),
        )
        .unwrap();
    let files = http.finish(secrets.seen(), "sample", 1, &[]).unwrap();
    let written: String = files
        .iter()
        .map(|(name, bytes)| format!("{name}\n{}\n", String::from_utf8_lossy(bytes)))
        .collect();
    // Every exchange is there, and neither token is, in any spelling.
    assert!(written.contains("/items?sid=redacted"), "{written}");
    for part in ["0001=", "0001%3D", "0001\\u003d", "refresh-token-0002"] {
        assert!(!written.contains(part), "{part}: {written}");
    }
}
