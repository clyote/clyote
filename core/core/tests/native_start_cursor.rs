//! `pagination.start_cursor` of a native manifest: the cursor the first request sends, for an
//! API that expects one from the start (such as `*`). Everything runs against a scripted
//! transport.
mod common;

use clyote_core::execution::{ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits};
use clyote_core::load_source_execution;
use common::scripted::{Documents, Rows, Secrets, Time, reply};
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};

fn manifest(pagination: Value) -> Value {
    json!({
        "api_version": "clyote/v1", "kind": "manifest", "id": "starred", "version": "0.1.0",
        "base_url": "https://api.example.com/v1/",
        "streams": [{
            "name": "items", "path": "items", "records_path": ["data"],
            "pagination": pagination,
            "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
        }]
    })
}

fn pipeline() -> Value {
    json!({"id": "starred", "streams": [{"name": "items", "sync_mode": "full_refresh"}]})
}

/// Answers with the given next cursors in turn, then none, and keeps what each request sent.
#[derive(Default)]
struct Api {
    next: Vec<&'static str>,
    sent: Vec<Option<String>>,
}

impl HttpPort for Api {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let from_query = url::Url::parse(&request.url)
            .unwrap()
            .query_pairs()
            .find(|(name, _)| name == "cursor")
            .map(|(_, value)| value.into_owned());
        let from_body = request.body.as_ref().and_then(|body| {
            serde_json::from_slice::<Value>(body).ok()?["cursor"]
                .as_str()
                .map(str::to_owned)
        });
        self.sent.push(from_query.or(from_body));
        let page = self.sent.len();
        let mut body = json!({"data": [{"id": page}]});
        if let Some(next) = self.next.get(page - 1) {
            body["next"] = json!(next);
        }
        Ok(reply(200, body))
    }
}

fn run(manifest: &Value, api: &mut Api) -> Result<usize, ExecutionError> {
    let documents = Documents::new();
    let source = documents.write("source", manifest);
    let loaded = load_source_execution(&source, pipeline()).unwrap();
    let mut rows = Rows::default();
    loaded.plan.execute_from_state(
        api,
        &mut Secrets,
        &mut Time::default(),
        &mut rows,
        &Limits::default(),
        BTreeMap::new(),
    )?;
    Ok(rows.0.values().map(Vec::len).sum())
}

#[test]
fn the_first_request_sends_the_start_cursor_and_the_next_ones_the_cursor_read() {
    let cursor = json!({"type": "cursor", "cursor_path": ["next"], "param": "cursor",
        "start_cursor": "*"});
    let mut api = Api {
        next: vec!["p2"],
        ..Api::default()
    };
    assert_eq!(run(&manifest(cursor), &mut api).unwrap(), 2);
    assert_eq!(api.sent, [Some("*".to_owned()), Some("p2".to_owned())]);
}

#[test]
fn a_start_cursor_goes_into_the_body_where_the_cursor_goes() {
    let mut document = manifest(json!({"type": "cursor", "cursor_path": ["next"],
        "param": "cursor", "inject_into": "body_json", "start_cursor": "*"}));
    document["streams"][0]["method"] = json!("POST");
    let mut api = Api::default();
    assert_eq!(run(&document, &mut api).unwrap(), 1);
    assert_eq!(api.sent, [Some("*".to_owned())]);
}

#[test]
fn an_api_that_hands_the_start_cursor_back_stops_the_run() {
    let cursor = json!({"type": "cursor", "cursor_path": ["next"], "param": "cursor",
        "start_cursor": "*"});
    let mut api = Api {
        next: vec!["*", "*"],
        ..Api::default()
    };
    assert_eq!(
        run(&manifest(cursor), &mut api),
        Err(ExecutionError::PageTokenRepeated)
    );
    assert_eq!(api.sent.len(), 1);
}

#[test]
fn a_next_url_pagination_takes_no_start_cursor() {
    let documents = Documents::new();
    let source = documents.write(
        "source",
        &manifest(json!({"type": "next_url", "next_url_path": ["next"], "start_cursor": "*"})),
    );
    assert!(load_source_execution(&source, pipeline()).is_err());
}
