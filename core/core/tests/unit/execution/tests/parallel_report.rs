//! One Pipeline, one result: a run that reads its streams, partitions or windows on four workers
//! says what a run on one says, and refuses what it refuses.
use super::*;
use crate::schema_drift::{DriftDiagnostic, DriftPolicies, DriftPolicy, UndeclaredPolicy};

#[derive(Clone, Copy, Debug)]
enum Fan {
    Streams,
    Partitions,
    Windows,
}

/// Records named by the request alone: each carries a field the schema does not declare, and one
/// read of each shape also carries a record dated far in the future.
#[derive(Clone, Default)]
struct Answers {
    active: Arc<AtomicUsize>,
    maximum: Arc<AtomicUsize>,
}

impl HttpPort for Answers {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        let active = self.active.fetch_add(1, Ordering::AcqRel) + 1;
        self.maximum.fetch_max(active, Ordering::AcqRel);
        std::thread::sleep(Duration::from_millis(50));
        self.active.fetch_sub(1, Ordering::AcqRel);
        let url = url::Url::parse(&request.url).unwrap();
        let query = url.query_pairs().collect::<BTreeMap<_, _>>();
        let day = query
            .get("start")
            .and_then(|start| start.rsplit('-').next())
            .and_then(|day| day.parse::<u32>().ok());
        let id = match (query.get("item"), url.path().ends_with("other"), day) {
            (Some(item), ..) => u32::from(item.as_bytes()[0] - b'a') + 1,
            (None, true, _) => 2,
            (None, false, Some(day)) => day,
            (None, false, None) => 1,
        };
        let date = format!("2026-09-{:02}", day.unwrap_or(id));
        let mut items = vec![json!({"id":id,"date":date,"region":"r"})];
        // The second stream, partition or window.
        if id == 2 || day == Some(24) {
            items.push(json!({"id":99,"date":"2099-01-01","region":"r"}));
        }
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!({"items":items})).unwrap(),
        })
    }

    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        Some(Box::new(self.clone()))
    }
}

fn pipeline_of(fan: Fan, workers: u64, policy: UndeclaredPolicy) -> ExecutionPlan {
    let (mut source, mut pipeline) = documents();
    source["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("schema_source");
    source["streams"][0]["reader"]["request"]["path"] = json!("items");
    source["streams"][0]["cursor_sync"] = json!({
        "type":"DatetimeCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-23",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    match fan {
        Fan::Streams => {
            let mut other = source["streams"][0].clone();
            other["name"] = json!("other");
            other["reader"]["request"]["path"] = json!("other");
            source["streams"].as_array_mut().unwrap().push(other);
            pipeline["streams"] = json!([
                {"name":"items","sync_mode":"incremental"},
                {"name":"other","sync_mode":"incremental"}
            ]);
            source["concurrency_level"] =
                json!({"type":"ConcurrencyLevel","default_concurrency":workers});
        }
        Fan::Partitions => {
            source["streams"][0]["reader"]["partition_by"] =
                list_router("item", json!(["a", "b", "c", "d"]));
            source["streams"][0]["reader"]["partition_concurrency"] = json!(workers);
        }
        Fan::Windows => {
            source["streams"][0]["cursor_sync"]["step"] = json!("P1D");
            source["streams"][0]["cursor_sync"]["cursor_granularity"] = json!("P1D");
            source["concurrency_level"] =
                json!({"type":"ConcurrencyLevel","default_concurrency":workers});
        }
    }
    let mapper = crate::mapping::Mapper::compile(
        &json!({"type":"object","properties":{"id":{"type":"integer"},"date":{"type":"string"}}}),
        "avro",
    )
    .unwrap();
    let mut plan = compile_with_mapper(&source, &pipeline, Some(mapper), None).unwrap();
    plan.set_schema_drift(DriftPolicies {
        pipeline: DriftPolicy {
            undeclared: policy,
            ..DriftPolicy::default()
        },
        ..DriftPolicies::default()
    });
    plan
}

/// Everything a run says about what it read.
#[derive(Debug, PartialEq)]
struct Said {
    error: Option<&'static str>,
    rows: Vec<(usize, Vec<Value>)>,
    report: Value,
    states: Value,
    beyond: Vec<(usize, crate::execution::CursorBeyondCeiling)>,
    undeclared: Vec<DriftDiagnostic>,
}

fn said(fan: Fan, workers: u64, policy: UndeclaredPolicy) -> (Said, usize) {
    let plan = pipeline_of(fan, workers, policy);
    let mut http = Answers::default();
    let maximum = Arc::clone(&http.maximum);
    let mut sink = Sink::default();
    let _ = crate::schema_drift::take_undeclared();
    let _ = crate::schema_drift::take_refused();
    let result = plan.execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut SharedTime(Arc::default()),
        &mut sink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        None,
        None,
    );
    let (error, report, states) = match result {
        Ok(outcome) => {
            let mut report = serde_json::to_value(&outcome.report).unwrap();
            // Workers hold more at once: an estimate of memory, not a count of what was read.
            report.as_object_mut().unwrap().remove("memory_estimate");
            (
                None,
                report,
                serde_json::to_value(&outcome.next_cursor_states).unwrap(),
            )
        }
        Err(error) => (Some(error.code()), Value::Null, Value::Null),
    };
    // A refused run publishes nothing, so what its sink took is not compared.
    let rows = if error.is_some() {
        Vec::new()
    } else {
        sink.pages
    };
    let said = Said {
        error,
        rows,
        report,
        states,
        beyond: sink.beyond,
        undeclared: crate::schema_drift::take_undeclared(),
    };
    (said, maximum.load(Ordering::Acquire))
}

#[test]
fn four_workers_say_what_one_says() {
    for fan in [Fan::Streams, Fan::Partitions, Fan::Windows] {
        let (one, serial) = said(fan, 1, UndeclaredPolicy::Warn);
        let (four, parallel) = said(fan, 4, UndeclaredPolicy::Warn);
        assert_eq!(serial, 1, "{fan:?}");
        assert!(parallel > 1, "{fan:?} did not read at once");
        assert_eq!(one.error, None, "{fan:?}");
        assert!(!one.beyond.is_empty(), "{fan:?}");
        assert!(!one.undeclared.is_empty(), "{fan:?}");
        assert_eq!(one, four, "{fan:?}");
    }
}

#[test]
fn four_workers_refuse_what_one_refuses() {
    for fan in [Fan::Streams, Fan::Partitions, Fan::Windows] {
        for workers in [1, 4] {
            let (run, _) = said(fan, workers, UndeclaredPolicy::Refuse);
            assert_eq!(
                run.error,
                Some("CLY-SCHEMA-DRIFT-UNDECLARED"),
                "{fan:?} with {workers}"
            );
        }
    }
}
