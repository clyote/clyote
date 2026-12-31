//! One test for each line of what a sample changes in a Pipeline, and the walk of the schema that
//! finds a key nobody classified.
use super::*;
use crate::commands::assets;
use std::collections::BTreeSet;

const STORE: &str = "/samples/orders/one/store";

fn derived(document: &Value, with_enrich: bool) -> Derived {
    derive(document, Path::new(STORE), with_enrich).expect("the Pipeline has a derived one")
}

fn pipeline(more: Value) -> Value {
    let mut document = json!({
        "api_version": "clyote/v1",
        "kind": "pipeline",
        "id": "orders",
        "source": {"manifest": "shop"},
        "streams": [{"name": "orders", "sync_mode": "full_refresh"}],
    });
    for (key, value) in more.as_object().expect("a mapping") {
        document[key] = value.clone();
    }
    document
}

fn local() -> Value {
    json!({
        "manifest": "local",
        "config": {"path": STORE, "format": "parquet", "reject_empty_overwrite": false},
    })
}

#[test]
fn the_destination_is_local_in_the_sample_folder_with_the_same_record_as_and_no_secrets() {
    let document = pipeline(json!({"destination": {
        "manifest": "postgres",
        "config": {"host": "db.example.com", "control": {"type": "gcs", "bucket": "b"}},
        "secrets": {"password": "env:PG_PASSWORD"},
        "record_as": "flat",
    }}));
    let mut expected = local();
    expected["record_as"] = json!("flat");
    assert_eq!(derived(&document, false).document["destination"], expected);
}

#[test]
fn a_pipeline_without_a_destination_gets_the_one_of_the_sample() {
    assert_eq!(
        derived(&pipeline(json!({})), false).document["destination"],
        local()
    );
}

#[test]
fn a_pipeline_without_a_destination_gets_the_write_mode_its_sync_modes_allow() {
    let full = derived(&pipeline(json!({})), false).document;
    assert_eq!(full["output"], json!({"write_mode": "overwrite"}));
    let incremental = json!({"streams": [{"name": "orders", "sync_mode": "incremental"}]});
    let document = derived(&pipeline(incremental), false).document;
    assert_eq!(document["output"], json!({"write_mode": "append"}));
    let said = json!({"output": {"write_mode": "append"}});
    let document = derived(&pipeline(said), false).document;
    assert_eq!(document["output"], json!({"write_mode": "append"}));
    let with = json!({"destination": {"manifest": "local"}});
    assert!(!has_no_destination(&pipeline(with.clone())));
    assert_eq!(derived(&pipeline(with), false).document.get("output"), None);
}

#[test]
fn an_open_schema_is_added_only_where_none_is_said() {
    let mut document = derived(&pipeline(json!({})), false).document;
    open_schema(&mut document);
    assert_eq!(document["output"]["schema"], json!({"type": "object"}));
    let said = json!({"type": "object", "properties": {"id": {"type": "integer"}}});
    let mut document = json!({"extract": {"output": {"schema": said}}});
    open_schema(&mut document);
    assert_eq!(document["extract"]["output"]["schema"], said);
}

#[test]
fn output_loses_what_names_a_place_and_keeps_how_the_rows_are_written() {
    let document = pipeline(json!({"output": {
        "events": {"topic": "projects/p/topics/t", "source": "//orders", "key": "id"},
        "prefix": "raw", "table_prefix": "t_", "raw_path": "orders", "iceberg": {},
        "write_mode": "append_deduped", "schema": {"type": "object"},
        "date_partitioning": {"source_path": ["at"], "source_type": "date"},
        "schema_drift": {"additive": "apply"}, "protect_key": "env:KEY",
    }}));
    assert_eq!(
        derived(&document, false).document["output"],
        json!({
            "write_mode": "append_deduped", "schema": {"type": "object"},
            "date_partitioning": {"source_path": ["at"], "source_type": "date"},
            "schema_drift": {"additive": "apply"}, "protect_key": "env:KEY",
        })
    );
}

#[test]
fn what_says_how_the_source_is_read_is_kept_as_written() {
    let document = pipeline(json!({
        "source": {"manifest": "shop", "config": {"page": 2}, "secrets": {"key": "env:K"},
                   "network": {"allow_hosts": ["a.example.com"]}, "budget_group": "shop"},
        "streams": [{"name": "orders", "sync_mode": "incremental", "write_mode": "append",
                     "protect": {"email": "hash"}, "quality": {"min_records": {"count": 5}}}],
        "limits": {"max_pages": 3},
        "resources": {"batch_records": 10},
        "parallel": 4,
        "source_identity": "shop",
    }));
    let got = derived(&document, false).document;
    for key in [
        "source",
        "streams",
        "limits",
        "resources",
        "parallel",
        "source_identity",
    ] {
        assert_eq!(got[key], document[key], "{key}");
    }
}

#[test]
fn what_tells_somebody_or_repeats_a_run_is_removed() {
    let document = pipeline(json!({
        "notify": [{"url": "env:HOOK"}], "schedule": "0 * * * *", "schedule_time_zone": "UTC",
        "interval_seconds": 60, "maintenance": {"interval_seconds": 3600},
        "commit_granularity": "stream", "control": {"type": "gcs"},
    }));
    let got = derived(&document, false).document;
    for key in [
        "notify",
        "schedule",
        "schedule_time_zone",
        "interval_seconds",
        "maintenance",
        "commit_granularity",
        "control",
    ] {
        assert!(got.get(key).is_none(), "{key}");
    }
}

#[test]
fn the_extract_block_is_derived_where_it_is() {
    let document = json!({
        "api_version": "clyote/v1", "kind": "pipeline", "id": "orders",
        "extract": {
            "source": {"manifest": "shop"},
            "streams": [{"name": "orders"}],
            "destination": {"manifest": "gcs", "config": {"bucket": "b", "format": "avro"}},
            "output": {"prefix": "p"},
        },
        "schedule": "0 * * * *",
    });
    let got = derived(&document, false).document;
    assert_eq!(got["extract"]["destination"], local());
    assert!(got["extract"].get("output").is_none());
    assert!(got.get("destination").is_none());
    assert!(got.get("schedule").is_none());
}

#[test]
fn a_stage_writes_where_the_extraction_does_and_nowhere_else() {
    let document = pipeline(json!({
        "transform": {"clean": {
            "inputs": [{"stream": "orders"}],
            "outputs": {"orders": {"sql": "clean.sql", "primary_key": ["id"]}},
            "destination": {"manifest": "gcs", "config": {"bucket": "real", "format": "avro"}},
            "output": {"events": {}, "prefix": "p", "table_prefix": "t_", "raw_path": "r",
                       "iceberg": {}, "schema_drift": {"additive": "apply"}},
        }},
    }));
    let stage = derived(&document, false).document["transform"]["clean"].clone();
    assert!(stage.get("destination").is_none());
    assert_eq!(
        stage["output"],
        json!({"schema_drift": {"additive": "apply"}})
    );
    assert_eq!(stage["outputs"], document["transform"]["clean"]["outputs"]);
}

fn reading(inputs: Value) -> Value {
    json!({"inputs": inputs, "outputs": {"t": {"sql": "t.sql", "primary_key": ["id"]}}})
}

#[test]
fn a_stage_that_reads_another_pipeline_is_left_out_with_those_that_read_it() {
    let document = pipeline(json!({"transform": {
        "joined": reading(json!([{"stream": "orders"}, {"pipeline": "customers", "stream": "customers"}])),
        "later": reading(json!([{"stage": "joined", "table": "t"}])),
        "last": reading(json!([{"pipeline": "later--t", "stream": "t"}])),
        "kept": reading(json!([{"stream": "orders"}])),
        "own": reading(json!([{"pipeline": "orders", "stream": "orders"}])),
    }}));
    let got = derived(&document, false);
    let stages: Vec<&String> = got.document["transform"]
        .as_object()
        .unwrap()
        .keys()
        .collect();
    assert_eq!(stages, ["kept", "own"]);
    assert_eq!(
        got.left_out
            .iter()
            .map(|left| left.stage.as_str())
            .collect::<Vec<_>>(),
        ["joined", "later", "last"]
    );
    assert_eq!(
        got.left_out[0].why,
        Why::OtherPipeline("customers".to_owned())
    );
    assert_eq!(
        got.left_out[1].why,
        Why::Reads {
            stage: "joined".to_owned(),
            needs_enrich: false
        }
    );
}

fn enriching(mode: Option<&str>) -> Value {
    let mut stage = json!({
        "input": {"stream": "orders"},
        "model": {"provider": "openai", "name": "m"},
        "outputs": {"e": {"primary_key": ["id"], "operations": {}}},
    });
    if let Some(mode) = mode {
        stage["mode"] = json!(mode);
    }
    stage
}

#[test]
fn an_enrich_stage_without_the_option_and_what_reads_it_are_left_out() {
    let document = pipeline(json!({
        "enrich": {"tag": enriching(None)},
        "transform": {"report": reading(json!([{"stage": "tag", "table": "e"}]))},
    }));
    let got = derived(&document, false);
    assert!(got.document.get("enrich").is_none());
    assert!(got.document.get("transform").is_none());
    assert_eq!(got.left_out.len(), 2);
    assert!(got.left_out[0].sentence().contains("--with-enrich"));
    assert!(got.left_out[1].sentence().contains("--with-enrich"));

    let with = derived(&document, true);
    assert!(with.left_out.is_empty());
    assert!(with.document["enrich"].get("tag").is_some());
    assert!(with.document["transform"].get("report").is_some());
}

#[test]
fn an_enrich_stage_that_sends_batch_jobs_is_left_out_also_with_the_option() {
    let document = pipeline(json!({"enrich": {"tag": enriching(Some("batch"))}}));
    let got = derived(&document, true);
    assert_eq!(got.left_out[0].why, Why::BatchJobs);
    assert!(got.document.get("enrich").is_none());
}

#[test]
fn a_key_nobody_classified_is_refused_at_every_level() {
    for document in [
        pipeline(json!({"archive": {}})),
        pipeline(json!({"source": {"manifest": "shop", "archive": 1}})),
        pipeline(json!({"streams": [{"name": "orders", "archive": 1}]})),
        pipeline(json!({"output": {"archive": 1}})),
        pipeline(json!({"transform": {"a": {"inputs": [], "archive": 1}}})),
        pipeline(json!({"transform": {"a": {"inputs": [], "output": {"archive": 1}}}})),
        pipeline(json!({"enrich": {"a": {"input": {}, "archive": 1}}})),
    ] {
        let refused = derive(&document, Path::new(STORE), true).expect_err("an unknown key");
        assert!(
            matches!(&refused, Refused::UnknownKey(message) if message.contains("archive")),
            "{refused:?}"
        );
    }
}

/// The keys below a kept key, as the schema words them: `[]` for the items of a list and `*` for
/// the keys of a map of names. A new one is looked at before it is added here: a key that leads out
/// of the sample folder, or sends a message, is taken out of the derived Pipeline instead.
const NESTED: &[&str] = &[
    "enrich/*/audio/allow_inline_audio",
    "enrich/*/audio/content_type",
    "enrich/*/audio/list",
    "enrich/*/audio/max_bytes",
    "enrich/*/audio/max_seconds",
    "enrich/*/audio/min_bytes",
    "enrich/*/audio/path",
    "enrich/*/audio/pick",
    "enrich/*/audio/pick/content_type_prefix",
    "enrich/*/audio/sha256",
    "enrich/*/audio/size",
    "enrich/*/audio/status",
    "enrich/*/audio/status_in",
    "enrich/*/batch/max_open_jobs",
    "enrich/*/batch/max_wait_seconds",
    "enrich/*/batch/min_items",
    "enrich/*/batch/poll_interval_seconds",
    "enrich/*/batch/submit_interval_seconds",
    "enrich/*/budget/max_input_tokens_per_item",
    "enrich/*/budget/max_output_tokens_per_item",
    "enrich/*/budget/max_tokens",
    "enrich/*/budget/period",
    "enrich/*/input/pipeline",
    "enrich/*/input/stage",
    "enrich/*/input/stream",
    "enrich/*/input/table",
    "enrich/*/limits/deadline_seconds",
    "enrich/*/limits/max_calls_per_run",
    "enrich/*/limits/max_items_per_run",
    "enrich/*/model/allow_custom_endpoint",
    "enrich/*/model/allow_private_http",
    "enrich/*/model/api_key_secret",
    "enrich/*/model/endpoint",
    "enrich/*/model/location",
    "enrich/*/model/name",
    "enrich/*/model/pricing",
    "enrich/*/model/pricing/input_audio",
    "enrich/*/model/pricing/input_text",
    "enrich/*/model/pricing/output",
    "enrich/*/model/project",
    "enrich/*/model/provider",
    "enrich/*/model/thinking_budget",
    "enrich/*/only/input_key",
    "enrich/*/only/list_key",
    "enrich/*/only/path",
    "enrich/*/only/stream",
    "enrich/*/outputs/*/operations",
    "enrich/*/outputs/*/operations/*/automatic",
    "enrich/*/outputs/*/operations/*/diarization",
    "enrich/*/outputs/*/operations/*/drift",
    "enrich/*/outputs/*/operations/*/drift/min_items",
    "enrich/*/outputs/*/operations/*/drift/other_threshold",
    "enrich/*/outputs/*/operations/*/drift/window_days",
    "enrich/*/outputs/*/operations/*/fields",
    "enrich/*/outputs/*/operations/*/from",
    "enrich/*/outputs/*/operations/*/groups",
    "enrich/*/outputs/*/operations/*/instructions",
    "enrich/*/outputs/*/operations/*/kind",
    "enrich/*/outputs/*/operations/*/labels",
    "enrich/*/outputs/*/operations/*/labels/[]/description",
    "enrich/*/outputs/*/operations/*/labels/[]/examples",
    "enrich/*/outputs/*/operations/*/labels/[]/id",
    "enrich/*/outputs/*/operations/*/language_hint",
    "enrich/*/outputs/*/operations/*/metadata",
    "enrich/*/outputs/*/operations/*/model",
    "enrich/*/outputs/*/operations/*/multi_label",
    "enrich/*/outputs/*/operations/*/on_version_change",
    "enrich/*/outputs/*/operations/*/on_version_change/reclassify",
    "enrich/*/outputs/*/operations/*/on_version_change/since",
    "enrich/*/outputs/*/operations/*/prompt",
    "enrich/*/outputs/*/operations/*/propose",
    "enrich/*/outputs/*/operations/*/propose/max_labels",
    "enrich/*/outputs/*/operations/*/propose/sample_size",
    "enrich/*/outputs/*/operations/*/propose/seed",
    "enrich/*/outputs/*/operations/*/response_schema",
    "enrich/*/outputs/*/operations/*/response_schema/properties",
    "enrich/*/outputs/*/operations/*/response_schema/required",
    "enrich/*/outputs/*/operations/*/response_schema/type",
    "enrich/*/outputs/*/operations/*/taxonomy",
    "enrich/*/outputs/*/operations/*/taxonomy/file",
    "enrich/*/outputs/*/operations/*/taxonomy/name",
    "enrich/*/outputs/*/operations/*/taxonomy/version",
    "enrich/*/outputs/*/operations/*/version_field",
    "enrich/*/outputs/*/order_by",
    "enrich/*/outputs/*/primary_key",
    "enrich/*/outputs/*/schema",
    "enrich/*/rate/max_attempts",
    "enrich/*/rate/max_concurrency",
    "enrich/*/rate/request_timeout_seconds",
    "enrich/*/rate/requests_per_minute",
    "enrich/*/rate/tokens_per_minute",
    "enrich/*/recency/column",
    "enrich/*/recency/max_age_days",
    "enrich/*/skip/input_key",
    "enrich/*/skip/list_key",
    "enrich/*/skip/path",
    "enrich/*/skip/stream",
    "limits/deadline_seconds",
    "limits/max_pages",
    "limits/max_partitions",
    "limits/max_records",
    "limits/max_requests",
    "limits/max_response_bytes",
    "limits/max_retries",
    "limits/max_retry_delay_seconds",
    "limits/max_total_bytes",
    "limits/soft_stop",
    "output/schema_drift/additive",
    "output/schema_drift/removal",
    "output/schema_drift/undeclared",
    "output/schema_drift/widening",
    "resources/batch_bytes",
    "resources/batch_records",
    "resources/parent_cache_bytes",
    "resources/record_bytes",
    "source/network/allow_hosts",
    "source/network/client_certificate",
    "source/network/extra_ca_file",
    "source/network/insecure_http_hosts",
    "source/secrets/*/expires_on",
    "source/secrets/*/from",
    "streams/[]/files/allowed_origins",
    "streams/[]/files/concurrency",
    "streams/[]/files/content_types",
    "streams/[]/files/max_file_bytes",
    "streams/[]/files/max_files_per_run",
    "streams/[]/files/max_run_bytes",
    "streams/[]/files/reuse_existing",
    "streams/[]/files/timeouts",
    "streams/[]/files/timeouts/file_seconds",
    "streams/[]/files/timeouts/first_byte_seconds",
    "streams/[]/files/timeouts/idle_seconds",
    "streams/[]/files/upload_chunk_bytes",
    "streams/[]/partition_retry/accepted_reprobe",
    "streams/[]/partition_retry/fast_attempts",
    "streams/[]/partition_retry/initial_backoff",
    "streams/[]/partition_retry/max_attempts",
    "streams/[]/partition_retry/max_backoff",
    "streams/[]/partition_retry/max_entries",
    "streams/[]/partition_retry/max_retries_per_run",
    "streams/[]/partition_retry/retention",
    "streams/[]/quality/freshness",
    "streams/[]/quality/freshness/field",
    "streams/[]/quality/freshness/max_age",
    "streams/[]/quality/freshness/on_fail",
    "streams/[]/quality/min_records",
    "streams/[]/quality/min_records/count",
    "streams/[]/quality/min_records/on_fail",
    "streams/[]/quality/not_null",
    "streams/[]/quality/not_null/fields",
    "streams/[]/quality/not_null/on_fail",
    "streams/[]/quality/valid_records",
    "streams/[]/quality/valid_records/max_invalid_ratio",
    "streams/[]/quality/valid_records/on_fail",
    "streams/[]/schema_drift/additive",
    "streams/[]/schema_drift/removal",
    "streams/[]/schema_drift/undeclared",
    "streams/[]/schema_drift/widening",
    "transform/*/inputs/[]/as",
    "transform/*/inputs/[]/pipeline",
    "transform/*/inputs/[]/stage",
    "transform/*/inputs/[]/stream",
    "transform/*/inputs/[]/table",
    "transform/*/outputs/*/order_by",
    "transform/*/outputs/*/primary_key",
    "transform/*/outputs/*/schema",
    "transform/*/outputs/*/sql",
];

/// Whether the tables of `derive`, or [`NESTED`], say what becomes of the schema's `path`.
fn classified(path: &str) -> bool {
    let path = path.strip_prefix("extract/").unwrap_or(path);
    if NESTED.contains(&path) {
        return true;
    }
    let mut keys = PIPELINE;
    let mut in_stage = false;
    let mut segments = path.split('/').peekable();
    while let Some(segment) = segments.next() {
        if segment == "[]" || segment == "*" {
            continue;
        }
        let Some((_, fate)) = keys.iter().find(|(name, _)| *name == segment) else {
            return false;
        };
        match fate {
            Fate::Removed | Fate::Replaced => return true,
            Fate::Kept => return segments.peek().is_none(),
            Fate::Entered => {
                keys = match segment {
                    "extract" => PIPELINE,
                    "source" => SOURCE,
                    "streams" => STREAM,
                    "output" if in_stage => STAGE_OUTPUT,
                    "output" => OUTPUT,
                    "transform" => TRANSFORM,
                    "enrich" => ENRICH,
                    _ => return false,
                };
                in_stage |= matches!(segment, "transform" | "enrich");
            }
        }
    }
    true
}

fn schema(name: &str) -> Value {
    let (_, bytes) = assets::SCHEMAS
        .iter()
        .find(|(file, _)| *file == name)
        .unwrap_or_else(|| panic!("no schema {name}"));
    serde_json::from_slice(bytes).expect("a schema is JSON")
}

/// Every key `node` of the schema `root` names, below `path`.
fn walk(
    root: &Value,
    node: &Value,
    path: &[String],
    seen: &mut Vec<String>,
    found: &mut BTreeSet<String>,
) {
    let under = |name: &str| {
        let mut below = path.to_vec();
        below.push(name.to_owned());
        below
    };
    if let Some(reference) = node.get("$ref").and_then(Value::as_str) {
        if let Some(pointer) = reference.strip_prefix('#') {
            let key = format!("{}{reference}", root["title"]);
            if !seen.contains(&key) {
                let target = root.pointer(pointer).expect("a reference of the schema");
                seen.push(key);
                walk(root, target, path, seen, found);
                seen.pop();
            }
        } else {
            let other = schema(reference);
            walk(&other, &other, path, seen, found);
        }
    }
    for key in ["allOf", "anyOf", "oneOf"] {
        for part in node[key].as_array().into_iter().flatten() {
            walk(root, part, path, seen, found);
        }
    }
    for key in ["if", "then", "else"] {
        if let Some(part) = node.get(key) {
            walk(root, part, path, seen, found);
        }
    }
    for (name, part) in node["properties"].as_object().into_iter().flatten() {
        let below = under(name);
        found.insert(below.join("/"));
        walk(root, part, &below, seen, found);
    }
    for (key, segment) in [("items", "[]"), ("additionalProperties", "*")] {
        if let Some(part) = node.get(key).filter(|part| part.is_object()) {
            walk(root, part, &under(segment), seen, found);
        }
    }
    for part in node["patternProperties"]
        .as_object()
        .into_iter()
        .flat_map(Map::values)
    {
        walk(root, part, &under("*"), seen, found);
    }
}

#[test]
fn every_key_of_the_pipeline_schema_is_classified() {
    let root = schema("clyote-pipeline.schema.json");
    let mut found = BTreeSet::new();
    walk(&root, &root, &[], &mut Vec::new(), &mut found);
    // The walk reaches the stages, which two other schemas describe.
    for reached in ["transform/*/destination", "enrich/*/model/endpoint"] {
        assert!(found.contains(reached), "{reached}");
    }
    let unknown: Vec<&String> = found.iter().filter(|path| !classified(path)).collect();
    assert!(
        unknown.is_empty(),
        "say what a sample does with these keys, in samples/derive.rs: {unknown:?}"
    );
}

#[test]
fn a_key_of_a_later_release_fails_the_walk() {
    for path in [
        "archive",
        "output/archive",
        "streams/[]/archive",
        "extract/source/archive",
        "transform/*/archive",
        "enrich/*/output/archive",
        "limits/archive",
    ] {
        assert!(!classified(path), "{path}");
    }
}
