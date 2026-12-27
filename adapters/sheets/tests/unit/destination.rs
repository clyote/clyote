//! Streams that are unlike, each written to a tab under the header of its own schema.

use super::*;
use clyote_core::execution::{HttpResponse, Limits};
use std::collections::VecDeque;

const USERS: &str = "[null,\"users\"]";
const EVENTS: &str = "[null,\"events\"]";

fn users() -> Value {
    json!({"type":"object","properties":{"email":{"type":"string"},"id":{"type":"integer"}}})
}

fn events() -> Value {
    json!({"type":"object","properties":{"event_id":{"type":"integer"},"kind":{"type":"string"}}})
}

/// The merged destination of a Pipeline of two unlike streams: the first stream's schema, and
/// one entry per stream.
fn document(mode: &str) -> Value {
    json!({
        "type":"sheets", "spreadsheet_id":"sheet_1", "write_mode":mode,
        "schema":users(), "stream_schemas":{"users":users(), "events":events()}
    })
}

fn config(mode: &str) -> SheetsDestinationConfig {
    SheetsDestinationConfig::parse(&document(mode)).unwrap()
}

/// The service: it takes what is sent and answers in order.
struct Service {
    answers: VecDeque<Value>,
    sent: Vec<(String, Value)>,
}

impl Service {
    fn answering(answers: Vec<Value>) -> Self {
        Self {
            answers: answers.into(),
            sent: Vec::new(),
        }
    }
}

impl HttpPort for Service {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let body = request
            .body
            .as_deref()
            .and_then(|body| serde_json::from_slice(body).ok())
            .unwrap_or(Value::Null);
        self.sent.push((request.url.clone(), body));
        let answer = self.answers.pop_front().ok_or(ExecutionError::Http)?;
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: answer.to_string().into_bytes(),
        })
    }
}

/// The text of each cell of each row of an `updateCells` request.
fn texts(request: &Value) -> Vec<Vec<String>> {
    request["updateCells"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            row["values"]
                .as_array()
                .unwrap()
                .iter()
                .map(|cell| {
                    let value = &cell["userEnteredValue"];
                    value["stringValue"]
                        .as_str()
                        .map_or_else(|| value["numberValue"].to_string(), str::to_owned)
                })
                .collect()
        })
        .collect()
}

/// The rows of one page per stream, encoded as a run encodes them.
fn buffered(config: &SheetsDestinationConfig) -> BTreeMap<usize, Vec<Vec<Value>>> {
    let now = chrono::DateTime::parse_from_rfc3339("2026-11-18T00:00:00Z")
        .unwrap()
        .to_utc();
    let keys = [USERS, EVENTS];
    let mut sink = BufferSink {
        load: RunLoad::new("support", "run-1", "attempt-1", now, now),
        stream_keys: keys
            .iter()
            .enumerate()
            .map(|(index, key)| (index, (*key).to_owned()))
            .collect(),
        data_columns: keys
            .iter()
            .enumerate()
            .map(|(index, key)| (index, config.data_columns_of(key)))
            .collect(),
        rows_by_stream: BTreeMap::new(),
        held: BufferedRows::for_run(&Limits::default(), 64 * 1024 * 1024),
    };
    sink.page(0, &[json!({"id":1,"email":"a@b.c"})]).unwrap();
    sink.page(1, &[json!({"event_id":2,"kind":"login"})])
        .unwrap();
    sink.rows_by_stream
}

#[test]
fn each_stream_has_a_tab_with_the_header_and_cells_of_its_own_columns() {
    let config = config("overwrite");
    let rows = buffered(&config);
    let headers = [config.headers_of(USERS), config.headers_of(EVENTS)];
    let tabs = [
        TabWrite {
            tab_name: "users".into(),
            rows: &rows[&0],
        },
        TabWrite {
            tab_name: "events".into(),
            rows: &rows[&1],
        },
    ];
    let mut service = Service::answering(vec![json!({"sheets": []}), json!({})]);
    publish_headed_tabs(&mut service, &config, "token", &headers, &tabs, 65_536).unwrap();
    let requests = service.sent[1].1["requests"].as_array().unwrap().clone();
    // A new tab is added and then filled: the second and the fourth request.
    let users_rows = texts(&requests[1]);
    let events_rows = texts(&requests[3]);
    assert_eq!(users_rows[0][..2], ["email", "id"]);
    assert_eq!(users_rows[1][..2], ["a@b.c", "1"]);
    assert_eq!(events_rows[0][..2], ["event_id", "kind"]);
    assert_eq!(events_rows[1][..2], ["2", "login"]);
    assert_eq!(events_rows[0][2], PAYLOAD_COLUMN);
    assert_eq!(events_rows[1].len(), events_rows[0].len());
}

/// Before, the tabs of streams with unlike schemas held the payload and control columns alone,
/// under the identity of no schema. Both stay as they were.
#[test]
fn a_tab_of_unlike_streams_written_before_goes_on_taking_appends() {
    let config = config("append");
    let mut without = document("append");
    for key in ["schema", "stream_schemas"] {
        without.as_object_mut().unwrap().remove(key);
    }
    assert_eq!(
        LoadedSheets(config.clone()).output_identity(),
        LoadedSheets(SheetsDestinationConfig::parse(&without).unwrap()).output_identity()
    );

    let rows = buffered(&config);
    let headers = [config.headers_of(EVENTS)];
    let tabs = [TabWrite {
        tab_name: "events".into(),
        rows: &rows[&1],
    }];
    let bare = sheet_headers(None);
    let mut service = Service::answering(vec![
        json!({"sheets": [{"properties": {"sheetId": 1, "title": "events"}}]}),
        json!({"values": [bare]}),
        json!({}),
    ]);
    publish_headed_tabs(&mut service, &config, "token", &headers, &tabs, 65_536).unwrap();
    let appended = service.sent[2].1["values"][0].as_array().unwrap().clone();
    assert_eq!(appended.len(), bare.len());
    assert!(
        appended[0].as_str().unwrap().contains("login"),
        "{appended:?}"
    );

    // Any other header is still refused.
    let mut service = Service::answering(vec![
        json!({"sheets": [{"properties": {"sheetId": 1, "title": "events"}}]}),
        json!({"values": [["something"]]}),
    ]);
    assert_eq!(
        publish_headed_tabs(&mut service, &config, "token", &headers, &tabs, 65_536),
        Err(SheetsWriteError::LayoutMismatch)
    );
}
