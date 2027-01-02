#[path = "../../../dev/test-fixtures/src/buffered_run.rs"]
mod buffered_run;
#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;

use buffered_run::{NotCancelled, SOURCE_HOST, SteppingClock, limits};
use clyote_clickhouse::client::ClickHouseClient;
use clyote_clickhouse::config::validate_clickhouse_url;
use clyote_clickhouse::control::deduplication_token;
use clyote_clickhouse::run::ClickHouseRuntime;
use clyote_clickhouse::sink::{create_target_table_sql, visibility_statement_sql};
use clyote_clickhouse::types::{
    ClickHouseColumn, ClickHouseType, map_json_schema_type, quote_identifier,
};
use clyote_core::InsecureHttpHosts;
use clyote_core::commit::WriteMode;
use clyote_core::destinations::{DestinationRuntime, RunInvocation};
use clyote_core::execution::{
    ExecutionError, HttpPort, HttpRequest, HttpResponse, SecretPort, SecretValue,
};
use clyote_http::{ClientSettings, EgressPolicy, HttpsClient};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

#[test]
fn quote_identifier_escapes_backticks_and_backslashes() {
    assert_eq!(quote_identifier("users"), "`users`");
    assert_eq!(quote_identifier("weird`name"), "`weird``name`");
    assert_eq!(quote_identifier(r"a\b"), r"`a\\b`");
    assert_eq!(quote_identifier(r"a\`b"), r"`a\\``b`");
}

#[test]
fn type_mapping_covers_required_types_and_never_low_cardinality() {
    assert_eq!(
        map_json_schema_type(&json!({"type": "object"}), true).unwrap(),
        ClickHouseType::Json
    );
    assert_eq!(
        map_json_schema_type(&json!({"type": "object"}), false).unwrap(),
        ClickHouseType::String
    );
    assert_eq!(
        map_json_schema_type(
            &json!({"type": "number", "precision": 18, "scale": 4}),
            false
        )
        .unwrap(),
        ClickHouseType::Decimal(18, 4)
    );
    assert_eq!(
        map_json_schema_type(&json!({"type": "string", "format": "date-time"}), false).unwrap(),
        ClickHouseType::DateTime64Utc
    );
    assert_eq!(
        map_json_schema_type(&json!({"type": ["string", "null"]}), false).unwrap(),
        ClickHouseType::Nullable(Box::new(ClickHouseType::String))
    );
    assert!(!ClickHouseType::String.to_sql().contains("LowCardinality"));
}

#[test]
fn statement_generation() {
    let cols = vec![
        ClickHouseColumn {
            name: "id".to_owned(),
            ty: ClickHouseType::Int64,
        },
        ClickHouseColumn {
            name: "amount".to_owned(),
            ty: ClickHouseType::Decimal(10, 2),
        },
    ];
    let tgt_sql = create_target_table_sql(
        "analytics",
        "orders",
        &cols,
        WriteMode::AppendDeduped,
        &["id".to_owned()],
    );
    assert!(tgt_sql.contains("ENGINE = ReplacingMergeTree(`_clyote_version`) ORDER BY (`id`)"));

    let exch = visibility_statement_sql(
        "analytics",
        "stg_orders",
        "orders",
        &cols,
        WriteMode::Overwrite,
        1,
    );
    assert_eq!(
        exch,
        "EXCHANGE TABLES `analytics`.`orders` AND `analytics`.`stg_orders`"
    );
}

#[test]
fn dedup_token_is_stable_per_pipeline_run_and_stream() {
    let t1 = deduplication_token("conn1", "run1", "users");
    let t2 = deduplication_token("conn1", "run1", "users");
    let t3 = deduplication_token("conn1", "run2", "users");
    assert_eq!(t1, t2);
    assert_ne!(t1, t3);
    // The token of a run that was recorded before this release must not change.
    assert_eq!(
        t1,
        "2053ee8201865891a8e54f36def9cc85248ab5fcae0050493513c25614b44709"
    );
}

#[test]
fn a_document_opens_loopback_http_with_allow_insecure_loopback() {
    let mut document = json!({
        "type": "clickhouse", "url": "http://127.0.0.1:8123", "database": "db",
        "user_secret": "env:USER", "password_secret": "env:PASSWORD",
        "schema": {"type": "object"},
    });
    let parse =
        |document: &Value| clyote_clickhouse::DestinationConfig::parse(document).map(|_| ());
    assert_eq!(parse(&document), Err("/url".to_owned()));
    document["allow_insecure_loopback"] = json!(true);
    assert_eq!(parse(&document), Ok(()));
}

#[test]
fn tls_required_by_default_and_loopback_http_only_when_explicit() {
    assert!(validate_clickhouse_url("https://ch.example.com:8443", false).is_ok());
    assert!(validate_clickhouse_url("http://ch.example.com:8123", false).is_err());
    assert!(validate_clickhouse_url("http://ch.example.com:8123", true).is_err());
    assert!(validate_clickhouse_url("http://127.0.0.1:8123", false).is_err());
    for host in ["127.0.0.1", "[::1]", "localhost"] {
        let url = format!("http://{host}:8123");
        assert!(validate_clickhouse_url(&url, true).is_ok(), "{url}");
        assert!(validate_clickhouse_url(&url, false).is_err(), "{url}");
    }
    // A name that only looks like this machine, and its other addresses, are not it.
    for host in [
        "localhost.example.com",
        "127.0.0.1.example.com",
        "localhost.",
        "127.0.0.2",
        "0.0.0.0",
        "[::ffff:127.0.0.1]",
    ] {
        let url = format!("http://{host}:8123");
        assert!(validate_clickhouse_url(&url, true).is_err(), "{url}");
    }
}

/// The client of a run in a release build: strict, and no host of the source may use plain HTTP.
fn release_client() -> HttpsClient {
    HttpsClient::with_settings(ClientSettings::new(EgressPolicy::strict(
        Vec::<String>::new(),
    )))
    .unwrap()
}

/// A server on this machine that answers each request with `status` and, when given, `location`.
/// It counts the requests it got.
fn local_server(
    status: u16,
    location: Option<String>,
) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
    let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
    let url = format!("http://{}", server.server_addr().to_ip().unwrap());
    let seen = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = seen.clone();
    std::thread::spawn(move || {
        for request in server.incoming_requests() {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mut response = tiny_http::Response::from_string("1\n").with_status_code(status);
            if let Some(location) = &location {
                response.add_header(
                    tiny_http::Header::from_bytes(b"Location", location.as_bytes()).unwrap(),
                );
            }
            let _ = request.respond(response);
        }
    });
    (url, seen)
}

#[test]
fn allow_insecure_loopback_reaches_the_server_of_the_document_and_nothing_else() {
    let mut http = release_client();
    let (url, seen) = local_server(200, None);
    let client = |url: &str, allow: bool| {
        ClickHouseClient::with_credentials(url, "default", "default", "")
            .unwrap()
            .allow_insecure_loopback(allow)
    };
    let select = |http: &mut HttpsClient, client: &ClickHouseClient| {
        client.execute_sql(http, "SELECT 1", &BTreeMap::new(), None)
    };
    let insert = |http: &mut HttpsClient, client: &ClickHouseClient| {
        client.insert_json_each_row(http, "`t`", b"{}\n".to_vec(), None)
    };

    // Without the setting nothing is sent; with it both kinds of request arrive.
    assert!(select(&mut http, &client(&url, false)).is_err());
    assert!(insert(&mut http, &client(&url, false)).is_err());
    assert_eq!(seen.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(
        select(&mut http, &client(&url, true)).unwrap().body.trim(),
        "1"
    );
    assert!(insert(&mut http, &client(&url, true)).is_ok());
    assert_eq!(seen.load(std::sync::atomic::Ordering::SeqCst), 2);

    // The same client keeps its rules for a request that is not the destination's, such as one of
    // the source, to the same place.
    let of_the_source = HttpRequest {
        url: url.clone(),
        method: clyote_core::execution::HttpMethod::Get,
        headers: BTreeMap::new(),
        body: None,
        json_rpc_id: None,
        transport: Default::default(),
    };
    assert!(
        http.send(&of_the_source, 1024, Duration::from_secs(5))
            .is_err()
    );
    assert_eq!(seen.load(std::sync::atomic::Ordering::SeqCst), 2);

    // The setting opens no other address, whoever makes the client.
    let port = url.rsplit(':').next().unwrap();
    for host in ["localhost.example.com", "127.0.0.2", "10.0.0.5"] {
        let other = client(&format!("http://{host}:{port}"), true);
        assert_eq!(
            select(&mut http, &other),
            Err("http_transport_failed"),
            "{host}"
        );
    }
}

#[test]
fn an_answer_that_is_not_a_success_is_an_error_and_a_redirect_is_not_followed() {
    let mut http = release_client();
    let (elsewhere, reached) = local_server(200, None);
    for status in [302, 307, 308, 500] {
        let (url, seen) = local_server(status, Some(elsewhere.clone()));
        let client = ClickHouseClient::with_credentials(&url, "default", "default", "")
            .unwrap()
            .allow_insecure_loopback(true);
        assert_eq!(
            client.execute_sql(&mut http, "SELECT 1", &BTreeMap::new(), None),
            Err("clickhouse_http_error"),
            "{status}"
        );
        assert_eq!(
            client.insert_json_each_row(&mut http, "`t`", b"{}\n".to_vec(), None),
            Err("clickhouse_http_error"),
            "{status}"
        );
        assert_eq!(
            seen.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "{status}"
        );
    }
    assert_eq!(reached.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[test]
fn client_executes_sql_against_loopback_http_server() {
    let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
    let addr = server.server_addr().to_ip().unwrap();
    let handle = std::thread::spawn(move || {
        if let Ok(req) = server.recv() {
            let resp = tiny_http::Response::from_string("1\n");
            let _ = req.respond(resp);
        }
    });

    // Plain HTTP goes only to a host the settings name, and here that is the test server.
    let settings = ClientSettings::new(EgressPolicy::permissive())
        .insecure_http_hosts(InsecureHttpHosts::parse([addr.to_string().as_str()]).unwrap());
    let mut http = HttpsClient::with_settings(settings).unwrap();
    let client =
        ClickHouseClient::with_credentials(&format!("http://{addr}"), "default", "default", "")
            .unwrap();
    let res = client
        .execute_sql(&mut http, "SELECT 1", &BTreeMap::new(), None)
        .unwrap();
    assert_eq!(res.body.trim(), "1");
    let _ = handle.join();
}

/// Runs the publication path of the runtime against a real server and reads the tables back.
/// `CLYOTE_TEST_CLICKHOUSE_URL` names a disposable server whose `default` user has no password;
/// the test creates and drops its own tables in the `default` database.
#[test]
#[ignore = "needs a disposable ClickHouse server in CLYOTE_TEST_CLICKHOUSE_URL"]
fn integration_write_modes_and_recovery_against_clickhouse() {
    use clyote_clickhouse::control::{
        ClickHouseControlStore, EarlierRuns, Lease, PublicationMarker, STATUS_PUBLISHED,
        STATUS_PUBLISHING, STATUS_SUCCEEDED, StreamEnd, TerminalRecord,
    };
    use clyote_clickhouse::publish::{Publisher, StreamRows};
    use clyote_clickhouse::sink::{create_staging_table_sql, staging_table_name};

    let (_, mut http, client) = live_server();
    let prefix = format!("clyote_it_{}", std::process::id());
    let control = ClickHouseControlStore::new("default", prefix.as_str());
    control.ensure_tables(&client, &mut http).unwrap();
    let columns = vec![
        ClickHouseColumn {
            name: "id".to_owned(),
            ty: ClickHouseType::Int64,
        },
        ClickHouseColumn {
            name: "_clyote_metadata_json".to_owned(),
            ty: ClickHouseType::String,
        },
    ];
    let key = ["id".to_owned()];
    let rows = |run: &str, ids: &[i64]| -> Vec<serde_json::Value> {
        ids.iter()
            .map(
                |id| json!({"id": id, "_clyote_metadata_json": json!({"run_id": run}).to_string()}),
            )
            .collect()
    };
    let sql = |http: &mut HttpsClient, statement: &str| {
        client
            .execute_sql(http, statement, &BTreeMap::new(), None)
            .unwrap()
            .body
    };
    let run = |http: &mut HttpsClient,
               mode: WriteMode,
               stream: &str,
               run_id: &str,
               attempt: &str,
               rows: &[serde_json::Value]| {
        Publisher {
            client: &client,
            control: &control,
            write_mode: mode,
            pipeline_id: "conn",
            run_id,
            attempt_id: attempt,
            version: 1,
            lease: None,
        }
        .publish(
            http,
            &[StreamRows {
                columns: &columns,
                stream_key: stream,
                primary_key: &key,
                rows,
                cursor: None,
                end: None,
            }],
        )
    };
    // Only a table of a deduplicating mode takes `FINAL`: the server refuses it on another one.
    let read = |table: &str, modifier: &str| {
        format!(
            "SELECT groupArray(id) FROM (SELECT id FROM default.`{table}`{modifier} ORDER BY id) FORMAT TabSeparated"
        )
    };
    let ids = |table: &str| read(table, "");

    // Overwrite replaces the table, and an empty answer leaves the previous rows in place.
    let over = format!("{prefix}_over");
    run(
        &mut http,
        WriteMode::Overwrite,
        "over",
        "r1",
        "a1",
        &rows("r1", &[1, 2]),
    )
    .unwrap();
    run(
        &mut http,
        WriteMode::Overwrite,
        "over",
        "r2",
        "a1",
        &rows("r2", &[3]),
    )
    .unwrap();
    assert_eq!(sql(&mut http, &ids(&over)).trim(), "[3]");
    assert_eq!(
        run(&mut http, WriteMode::Overwrite, "over", "r3", "a1", &[]),
        Err("empty_overwrite_rejected")
    );
    assert_eq!(sql(&mut http, &ids(&over)).trim(), "[3]");

    // A publish interrupted after its exchange: the staging name of attempt a1 holds the old
    // target. The retry must end with exactly the rows of the retry.
    let dead = staging_table_name(&prefix, "conn", "r4", "a1", "over");
    sql(
        &mut http,
        &create_staging_table_sql("default", &dead, &columns, WriteMode::Overwrite, &key),
    );
    sql(
        &mut http,
        &format!("INSERT INTO default.`{dead}` (id) VALUES (9)"),
    );
    sql(
        &mut http,
        &format!("EXCHANGE TABLES default.`{over}` AND default.`{dead}`"),
    );
    control
        .record_marker(
            &client,
            &mut http,
            "conn",
            "r4",
            STATUS_PUBLISHING,
            &PublicationMarker {
                stream_key: "over".to_owned(),
                attempt_id: "a1".to_owned(),
                staging_table: dead.clone(),
                target_table: over.clone(),
                rows: 1,
                cursor: None,
                end: None,
            },
        )
        .unwrap();
    run(
        &mut http,
        WriteMode::Overwrite,
        "over",
        "r4",
        "a2",
        &rows("r4", &[7, 8]),
    )
    .unwrap();
    assert_eq!(sql(&mut http, &ids(&over)).trim(), "[7,8]");
    let leftovers = format!(
        "SELECT count() FROM system.tables WHERE database = 'default' AND startsWith(name, '{prefix}_stg_') FORMAT TabSeparated"
    );
    assert_eq!(sql(&mut http, &leftovers).trim(), "0");

    // overwrite_deduped drops a key that left the origin.
    let dedup = format!("{prefix}_dedup");
    run(
        &mut http,
        WriteMode::OverwriteDeduped,
        "dedup",
        "r5",
        "a1",
        &rows("r5", &[1, 2]),
    )
    .unwrap();
    run(
        &mut http,
        WriteMode::OverwriteDeduped,
        "dedup",
        "r6",
        "a1",
        &rows("r6", &[2]),
    )
    .unwrap();
    assert_eq!(sql(&mut http, &read(&dedup, " FINAL")).trim(), "[2]");

    // Append adds rows, a repeated run adds nothing, and another layout is refused.
    let app = format!("{prefix}_app");
    run(
        &mut http,
        WriteMode::Append,
        "app",
        "r7",
        "a1",
        &rows("r7", &[1]),
    )
    .unwrap();
    run(
        &mut http,
        WriteMode::Append,
        "app",
        "r7",
        "a2",
        &rows("r7", &[1]),
    )
    .unwrap();
    run(
        &mut http,
        WriteMode::Append,
        "app",
        "r8",
        "a1",
        &rows("r8", &[2]),
    )
    .unwrap();
    assert_eq!(sql(&mut http, &ids(&app)).trim(), "[1,2]");
    sql(
        &mut http,
        &format!("ALTER TABLE default.`{app}` ADD COLUMN note String"),
    );
    assert_eq!(
        run(
            &mut http,
            WriteMode::Append,
            "app",
            "r9",
            "a1",
            &rows("r9", &[3])
        ),
        Err("append_layout_mismatch")
    );
    assert_eq!(sql(&mut http, &ids(&app)).trim(), "[1,2]");

    // What the runs before left comes with the record of the run, in one statement. `waits` was
    // not reached in two runs, `ended` reached its end, and then two attempts failed, of which one
    // released its claim, and one was refused.
    let claim = |run_id: &str| Lease {
        pipeline_id: "turns".to_owned(),
        run_id: run_id.to_owned(),
        attempt_id: format!("{run_id}-attempt"),
        owner: "owner".to_owned(),
        ttl_ms: 60_000,
    };
    for run_id in ["t1", "t2"] {
        control
            .claim_lease(&client, &mut http, &claim(run_id))
            .unwrap();
        for (stream_key, end) in [("waits", StreamEnd::Left), ("ended", StreamEnd::Ended)] {
            let marker = PublicationMarker {
                stream_key: stream_key.to_owned(),
                attempt_id: format!("{run_id}-attempt"),
                staging_table: String::new(),
                target_table: String::new(),
                rows: 0,
                cursor: None,
                end: Some(end),
            };
            control
                .record_marker(
                    &client,
                    &mut http,
                    "turns",
                    run_id,
                    STATUS_PUBLISHED,
                    &marker,
                )
                .unwrap();
        }
        let left = TerminalRecord {
            windows_remaining: true,
            ended_streams: vec!["ended".to_owned()],
        };
        control
            .record_terminal(
                &client,
                &mut http,
                "turns",
                run_id,
                STATUS_SUCCEEDED,
                &serde_json::to_string(&left).unwrap(),
            )
            .unwrap();
    }
    for run_id in ["t3", "t4", "t5"] {
        control
            .claim_lease(&client, &mut http, &claim(run_id))
            .unwrap();
    }
    control
        .release_lease(&client, &mut http, &claim("t3"))
        .unwrap();
    assert_eq!(
        control.acquire_lease(&client, &mut http, &claim("t6")),
        Err("lease_held")
    );
    // The key of a run that succeeded came again twice: one attempt was refused, and one gave the
    // stored result.
    let again = |attempt_id: &str| Lease {
        attempt_id: attempt_id.to_owned(),
        ..claim("t2")
    };
    assert_eq!(
        control.acquire_lease(&client, &mut http, &again("refused")),
        Err("lease_held")
    );
    control
        .claim_lease(&client, &mut http, &again("stored"))
        .unwrap();
    control
        .withdraw_lease(&client, &mut http, &again("stored"))
        .unwrap();
    let (recorded, earlier) = control
        .recorded_runs(&client, &mut http, &claim("t5"))
        .unwrap();
    assert_eq!(recorded, None);
    let turns = earlier.turns(&["ended", "waits"]);
    assert_eq!((turns.waited, turns.failed), (vec![0, 2], 2));
    let (recorded, _) = control
        .recorded_runs(&client, &mut http, &claim("t2"))
        .unwrap();
    assert!(recorded.is_some_and(|recorded| recorded.windows_remaining));
    // A run that left no work ends the count.
    let done = serde_json::to_string(&TerminalRecord::default()).unwrap();
    control
        .record_terminal(&client, &mut http, "turns", "t5", STATUS_SUCCEEDED, &done)
        .unwrap();
    let (_, earlier) = control
        .recorded_runs(&client, &mut http, &claim("t7"))
        .unwrap();
    assert_eq!(earlier, EarlierRuns::default());

    for table in [
        over,
        dedup,
        app,
        format!("{prefix}_control"),
        format!("{prefix}_lease_log"),
    ] {
        sql(
            &mut http,
            &format!("DROP TABLE IF EXISTS default.`{table}`"),
        );
    }
}

/// The server of `CLYOTE_TEST_CLICKHOUSE_URL`, a disposable one whose `default` user has no
/// password: its URL, a transport that reaches it and a client of its `default` database.
fn live_server() -> (String, HttpsClient, ClickHouseClient) {
    let url = std::env::var("CLYOTE_TEST_CLICKHOUSE_URL")
        .expect("CLYOTE_TEST_CLICKHOUSE_URL names the server");
    let host = url::Url::parse(&url).unwrap();
    let settings = ClientSettings::new(EgressPolicy::permissive()).insecure_http_hosts(
        InsecureHttpHosts::parse([format!(
            "{}:{}",
            host.host_str().unwrap(),
            host.port_or_known_default().unwrap()
        )
        .as_str()])
        .unwrap(),
    );
    let http = HttpsClient::with_settings(settings).unwrap();
    let client = ClickHouseClient::with_credentials(&url, "default", "default", "").unwrap();
    (url, http, client)
}

/// A source answered from memory, once, and a destination answered by the live server.
struct LiveHttp {
    records: Vec<Value>,
    server: HttpsClient,
}

impl HttpPort for LiveHttp {
    fn send(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        if request.url.starts_with(SOURCE_HOST) {
            let records = std::mem::take(&mut self.records);
            return Ok(HttpResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: serde_json::to_vec(&json!({ "results": records })).unwrap(),
            });
        }
        let answer = self.server.send(request, max_bytes, timeout)?;
        // A run keeps a closed code; the log of a failed test keeps what the server said.
        if answer.status >= 400 {
            println!("{}", String::from_utf8_lossy(&answer.body));
        }
        Ok(answer)
    }
}

/// The `default` user of the disposable server has no password.
struct NoPassword;

impl SecretPort for NoPassword {
    fn access(&mut self, resource: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        let value = if resource.ends_with("USER") {
            "default"
        } else {
            ""
        };
        Ok(SecretValue {
            version: format!("{resource}@1"),
            value: value.into(),
        })
    }
}

/// Dates and times through the write path of a whole run. An instant comes back as the one that
/// was sent, on every server. From 26.8 so does every value outside the years 1900 to 2299; before,
/// a person gets a null with its entry in the metadata of the row, or the nearest end of the range
/// with a warning of the run, never another day without a word.
#[test]
#[ignore = "needs a disposable ClickHouse server in CLYOTE_TEST_CLICKHOUSE_URL"]
fn dates_far_from_today_are_kept_or_named() {
    let (url, server, client) = live_server();
    let sent = [("1850-03-01", "0001-01-01"), ("9999-12-31", "9999-12-31")];
    let records = sent
        .iter()
        .enumerate()
        .map(|(id, (day, instant))| {
            let instant = format!("{instant}T00:00:00Z");
            let at = "2024-01-02T03:04:05.000006+05:00";
            json!({"id": id, "d": day, "dr": day, "t": instant, "tr": instant, "at": at})
        })
        .collect();
    let mut live = LiveHttp { records, server };
    let version = client
        .execute_sql(
            &mut live.server,
            "SELECT version() FORMAT TabSeparated",
            &BTreeMap::new(),
            None,
        )
        .unwrap()
        .body;
    let mut parts = version.trim().split('.').map(|part| part.parse::<u32>());
    let major = parts.next().unwrap().unwrap();
    let minor = parts.next().unwrap().unwrap();
    let keeps = (major, minor) >= (26, 8);

    clyote_core::secrets::register_syntax(Arc::new(clyote_core::secrets::EnvSyntax));
    let _ = clyote_clickhouse::register();
    let prefix = format!("clyote_it_dates_{}", std::process::id());
    let schema = json!({"type": "object", "properties": {
        "id": {"type": "integer"},
        "d": {"type": ["string", "null"], "format": "date"},
        "dr": {"type": "string", "format": "date"},
        "t": {"type": ["string", "null"], "format": "date-time"},
        "tr": {"type": "string", "format": "date-time"},
        "at": {"type": "string", "format": "date-time"},
    }});
    let documents = buffered_run::Documents::new("clickhouse-dates");
    let loaded = documents.load(&format!(
        "type: clickhouse\nurl: {url}\ndatabase: default\ntable_prefix: {prefix}\nallow_insecure_loopback: true\nuser_secret: env:CLYOTE_TEST_CLICKHOUSE_USER\npassword_secret: env:CLYOTE_TEST_CLICKHOUSE_PASSWORD\nwrite_mode: append\nschema: {schema}\n"
    ));
    let (manifest, _) = ClickHouseRuntime
        .run(
            RunInvocation {
                loaded: &loaded,
                run_id: "run-1",
                attempt_id: "attempt-1",
                owner: "owner",
                limits: &limits(),
                deadline_seconds: 60,
                instance: None,
                control_bucket: "",
                control_database: None,
                http: &mut live,
                secrets: &mut NoPassword,
                clock: &mut SteppingClock::from_seconds(1_780_000_000),
                cancellation: &NotCancelled,
            },
            None,
        )
        .unwrap_or_else(|failure| panic!("the run failed: {failure:?}"));

    let table = format!(
        "default.{}",
        quote_identifier(&manifest.external_outputs[0].target.table)
    );
    let read = client
        .query_json_rows(
            &mut live.server,
            &format!(
                "SELECT toString(d) AS d, toString(dr) AS dr, toString(t) AS t, toString(tr) AS tr, toString(at) AS at, toString(_clyote_extracted_at) AS extracted, _clyote_metadata_json AS meta FROM {table} ORDER BY id FORMAT JSONEachRow"
            ),
            &BTreeMap::new(),
        )
        .unwrap();
    for table in [
        table,
        format!("default.`{prefix}_control`"),
        format!("default.`{prefix}_lease_log`"),
    ] {
        client
            .execute_sql(
                &mut live.server,
                &format!("DROP TABLE IF EXISTS {table}"),
                &BTreeMap::new(),
                None,
            )
            .unwrap();
    }
    assert_eq!(read.len(), sent.len(), "{read:?}");
    let started = manifest
        .created_at
        .format("%Y-%m-%d %H:%M:%S%.6f")
        .to_string();
    for (row, (day, instant)) in read.iter().zip(sent) {
        assert_eq!(row["at"], "2024-01-01 22:04:05.000006", "{row}");
        assert_eq!(row["extracted"], started.as_str(), "{row}");
        let meta: Value = serde_json::from_str(row["meta"].as_str().unwrap()).unwrap();
        let changes = meta["field_changes"].as_array().unwrap();
        for (column, expected, nullable) in [
            ("d", day, true),
            ("dr", day, false),
            ("t", instant, true),
            ("tr", instant, false),
        ] {
            let change = changes.iter().find(|change| change["field_name"] == column);
            let named = format!("column {column}: ");
            let warned = manifest
                .publication_warnings
                .iter()
                .any(|warning| warning.contains(&named));
            assert_eq!(warned, !keeps, "{column}: {manifest:?}");
            let kept = row[column].as_str();
            if keeps {
                assert!(
                    kept.is_some_and(|kept| kept.starts_with(expected)),
                    "{column}: {expected} is {row}"
                );
                assert!(change.is_none(), "{column}: {meta}");
            } else if nullable {
                assert!(kept.is_none(), "{column}: {row}");
                assert_eq!(
                    change.map(|change| &change["change_type"]),
                    Some(&json!("nulled")),
                    "{column}: {meta}"
                );
            } else {
                let end = if expected < "1900" {
                    "1900-01-01"
                } else {
                    "2299-12-31"
                };
                assert!(
                    kept.is_some_and(|kept| kept.starts_with(end)),
                    "{column}: {expected} is {row}"
                );
                assert!(change.is_none(), "{column}: {meta}");
            }
        }
    }
}

/// `record_as: json` and `flat` through a whole run each: the columns they write, and one record
/// text under both. This destination has no `append_deduped`.
#[test]
#[ignore = "needs a disposable ClickHouse server in CLYOTE_TEST_CLICKHOUSE_URL"]
fn record_as_json_and_flat_are_written_into_clickhouse() {
    let (url, server, client) = live_server();
    clyote_core::secrets::register_syntax(Arc::new(clyote_core::secrets::EnvSyntax));
    let _ = clyote_clickhouse::register();
    let records = vec![
        json!({"id": 1, "customer": {"name": "Ana", "address": {"city": "Recife"}}}),
        json!({"id": 2, "customer": null}),
    ];
    let project = std::env::temp_dir().join(format!(
        "clyote-clickhouse-record-as-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(project.join("manifests/orders-api")).unwrap();
    std::fs::create_dir_all(project.join("pipelines")).unwrap();
    std::fs::write(
        project.join("manifests/orders-api/manifest.yaml"),
        format!(
            "api_version: clyote/v1
kind: manifest
id: orders-api
version: 0.1.0
base_url: {SOURCE_HOST}api/
check: {{stream_names: [orders]}}
streams:
  - name: orders
    path: orders
    primary_key: [id]
    records_path: [results]
    schema:
      type: object
      properties:
        id: {{type: integer}}
        customer:
          type: [object, \"null\"]
          properties:
            name: {{type: string}}
            address: {{type: object, properties: {{city: {{type: string}}}}}}
"
        ),
    )
    .unwrap();

    let mut live = LiveHttp {
        records: Vec::new(),
        server,
    };
    let [json_table, flat_table] = ["json", "flat"].map(|word| {
        let prefix = format!("clyote_it_{word}_{}", std::process::id());
        let pipeline = project.join(format!("pipelines/{word}.yaml"));
        std::fs::write(
            &pipeline,
            format!(
                "api_version: clyote/v1
kind: pipeline
id: orders-{word}
extract:
  source:
    manifest: orders-api
  destination:
    manifest: clickhouse
    record_as: {word}
    config:
      url: {url}
      database: default
      allow_insecure_loopback: true
    secrets:
      user_secret: env:CLYOTE_TEST_CLICKHOUSE_USER
      password_secret: env:CLYOTE_TEST_CLICKHOUSE_PASSWORD
  streams:
    - name: orders
      sync_mode: full_refresh
  output:
    write_mode: overwrite_deduped
    table_prefix: {prefix}
"
            ),
        )
        .unwrap();
        let loaded = clyote_core::load_pipeline(&pipeline, clyote_core::LoadScope::All, None)
            .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"));
        live.records = records.clone();
        let (manifest, _) = ClickHouseRuntime
            .run(
                RunInvocation {
                    loaded: &loaded,
                    run_id: "run-1",
                    attempt_id: "attempt-1",
                    owner: "owner",
                    limits: &limits(),
                    deadline_seconds: 60,
                    instance: None,
                    control_bucket: "",
                    control_database: None,
                    http: &mut live,
                    secrets: &mut NoPassword,
                    clock: &mut SteppingClock::from_seconds(1_780_000_000),
                    cancellation: &NotCancelled,
                },
                None,
            )
            .unwrap_or_else(|failure| panic!("{word}: the run failed: {failure:?}"));
        (prefix, manifest.external_outputs[0].target.table.clone())
    });
    std::fs::remove_dir_all(&project).unwrap();

    let [(json_columns, json_rows), (flat_columns, flat_rows)] =
        [json_table, flat_table].map(|(prefix, table)| {
            let columns: Vec<String> = client
                .query_json_rows(
                    &mut live.server,
                    &format!(
                        "SELECT name FROM system.columns WHERE database = 'default' AND table = '{table}' FORMAT JSONEachRow"
                    ),
                    &BTreeMap::new(),
                )
                .unwrap()
                .iter()
                .filter_map(|row| row["name"].as_str().map(str::to_owned))
                .collect();
            let rows = client
                .query_json_rows(
                    &mut live.server,
                    &format!(
                        "SELECT * FROM default.{} ORDER BY id FORMAT JSONEachRow",
                        quote_identifier(&table)
                    ),
                    &BTreeMap::new(),
                )
                .unwrap();
            for table in [
                format!("default.{}", quote_identifier(&table)),
                format!("default.`{prefix}_control`"),
                format!("default.`{prefix}_lease_log`"),
            ] {
                client
                    .execute_sql(
                        &mut live.server,
                        &format!("DROP TABLE IF EXISTS {table}"),
                        &BTreeMap::new(),
                        None,
                    )
                    .unwrap();
            }
            (columns, rows)
        });

    assert!(
        !json_columns.iter().any(|name| name.starts_with("customer")),
        "{json_columns:?}"
    );
    assert!(
        !flat_columns.iter().any(|name| name == "customer"),
        "{flat_columns:?}"
    );
    let column = |rows: &[Value], name: &str| -> Vec<Value> {
        rows.iter().map(|row| row[name].clone()).collect()
    };
    assert_eq!(
        column(&flat_rows, "customer_name"),
        [json!("Ana"), Value::Null]
    );
    assert_eq!(
        column(&flat_rows, "customer_address_city"),
        [json!("Recife"), Value::Null]
    );
    let text = column(&json_rows, "_clyote_record_json");
    assert_eq!(text.len(), 2, "{json_rows:?}");
    assert!(text.iter().all(Value::is_string), "{json_rows:?}");
    assert_eq!(column(&flat_rows, "_clyote_record_json"), text);
}

#[test]
fn the_encoded_row_and_its_batch_carry_the_contract_values() {
    use chrono::DateTime;
    use clyote_clickhouse::sink::{ClickHouseRecordSink, contract_columns, encode_clickhouse_row};
    use clyote_core::output_contract::{
        CONTROL_COLUMNS, EXTRACTED_AT_COLUMN, GENERATION_ID_COLUMN, LOADED_AT_COLUMN,
        PAYLOAD_COLUMN, RAW_ID_COLUMN, RunLoad,
    };

    let cols = contract_columns(false);
    assert_eq!(cols.len(), 1 + CONTROL_COLUMNS.len());
    assert_eq!(cols[0].name, PAYLOAD_COLUMN);
    for (idx, col) in CONTROL_COLUMNS.iter().enumerate() {
        assert_eq!(cols[1 + idx].name, col.name);
    }

    let extracted_at = DateTime::parse_from_rfc3339("2026-06-01T00:00:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let load = RunLoad::new(
        "conn-ch",
        "run-1",
        "attempt-4",
        extracted_at,
        extracted_at + chrono::Duration::seconds(5),
    );
    let context = load.context("[null,\"events\"]", 3);
    let data_cols = vec!["id".to_owned(), "name".to_owned()];
    let (row, ctrl) = encode_clickhouse_row(
        &json!({"id": 42, "name": "Clyote"}),
        &data_cols,
        &context,
        0,
        0,
    )
    .expect("encode row");
    assert_eq!(row[GENERATION_ID_COLUMN], json!(3));
    assert_eq!(row[LOADED_AT_COLUMN], json!("2026-06-01 00:00:05.000000"));
    assert_eq!(
        row[EXTRACTED_AT_COLUMN],
        json!("2026-06-01 00:00:00.000000")
    );
    // The offset of the record in the extraction moves its id.
    let (next, _) = encode_clickhouse_row(
        &json!({"id": 42, "name": "Clyote"}),
        &data_cols,
        &context,
        0,
        1,
    )
    .expect("encode row");
    assert_ne!(next[RAW_ID_COLUMN], row[RAW_ID_COLUMN]);
    assert_eq!(row["id"], json!(42));
    assert_eq!(row["name"], json!("Clyote"));
    assert_eq!(row[PAYLOAD_COLUMN], json!(ctrl.payload));
    assert_eq!(row[RAW_ID_COLUMN], json!(ctrl.raw_id.to_string()));

    // Verify JSONEachRow HTTP batch write against a loopback server.
    let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
    let addr = server.server_addr().to_ip().unwrap();
    let handle = std::thread::spawn(move || {
        let mut req = server.recv().unwrap();
        let mut body = String::new();
        req.as_reader().read_to_string(&mut body).unwrap();
        let _ = req.respond(tiny_http::Response::from_string(""));
        body
    });
    let settings = ClientSettings::new(EgressPolicy::permissive())
        .insecure_http_hosts(InsecureHttpHosts::parse([addr.to_string().as_str()]).unwrap());
    let mut http = HttpsClient::with_settings(settings).unwrap();
    let client =
        ClickHouseClient::with_credentials(&format!("http://{addr}"), "analytics", "default", "")
            .unwrap();
    let sink = ClickHouseRecordSink {
        database: "analytics".to_owned(),
        table_prefix: "clyote".to_owned(),
        write_mode: WriteMode::Append,
    };
    let written = sink
        .write_batch(&client, &mut http, "stg_events", &[row], 1)
        .expect("write batch");
    assert_eq!(written, 1);
    let sent = handle.join().unwrap();
    let parsed: Value = serde_json::from_str(sent.trim()).unwrap();
    assert_eq!(parsed[PAYLOAD_COLUMN], json!(ctrl.payload));
    assert_eq!(parsed[RAW_ID_COLUMN], json!(ctrl.raw_id.to_string()));
}
