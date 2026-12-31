use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, Field, Schema};
use clyote_core::commit::hidden_area::hidden_root;
use clyote_core::execution::{DeduplicationProgress, ExecutionError};
use clyote_enrich::{
    CacheError, CacheKey, CachedResult, EnrichBlock, Model, ModelError, ModelErrorKind,
    ModelRequest, ModelResponse, ResultCache, TokenCount,
};
use clyote_runtime::derived::output::OutputSpec;
use clyote_runtime::derived::run::{OutputProducer, Relations};
use serde_json::json;

use super::*;
use crate::batch::blobs::LocalBlobs;
use crate::batch::port::{BatchPort, JobHandle, JobSpec, JobStatus};
use crate::batch::{BatchStage, BatchStore};
use crate::store::{ProcessStores, ResultStore};
use crate::validate::{ValidateArgs, check};

struct SlowCache {
    delay: Duration,
    hit: Option<CachedResult>,
    checkpoints: Arc<AtomicUsize>,
    seen_during_get: Mutex<Vec<usize>>,
}

impl ResultCache for SlowCache {
    fn get(&self, _: &CacheKey) -> Result<Option<CachedResult>, CacheError> {
        std::thread::sleep(self.delay);
        self.seen_during_get
            .lock()
            .unwrap()
            .push(self.checkpoints.load(AtomicOrdering::SeqCst));
        Ok(self.hit.clone())
    }

    fn put(&self, _: &CacheKey, _: &CachedResult) -> Result<(), CacheError> {
        Ok(())
    }
}

struct CountingProgress {
    checkpoints: Arc<AtomicUsize>,
}

impl DeduplicationProgress for CountingProgress {
    fn checkpoint(&mut self) -> Result<(), ExecutionError> {
        self.checkpoints.fetch_add(1, AtomicOrdering::SeqCst);
        Ok(())
    }

    fn bound_write_timeout(&mut self, requested: Duration) -> Result<Duration, ExecutionError> {
        Ok(requested)
    }
}

struct StubBatchPort {
    delay: Duration,
    checkpoints: Arc<AtomicUsize>,
    seen_during_create: Arc<AtomicUsize>,
}

impl BatchPort for StubBatchPort {
    fn create(&mut self, _: &JobSpec<'_>) -> Result<JobHandle, ModelError> {
        std::thread::sleep(self.delay);
        self.seen_during_create.store(
            self.checkpoints.load(AtomicOrdering::SeqCst),
            AtomicOrdering::SeqCst,
        );
        Ok(JobHandle {
            name: "projects/example-project/locations/us-central1/batchPredictionJobs/1".to_owned(),
        })
    }

    fn find(&mut self, _: &str) -> Result<Option<JobHandle>, ModelError> {
        Ok(None)
    }

    fn status(&mut self, _: &JobHandle) -> Result<JobStatus, ModelError> {
        Err(ModelError::new(ModelErrorKind::InvalidRequest))
    }

    fn input_line(&self, _: &ModelRequest, _: &str) -> Result<String, ModelError> {
        Ok("{\"request\":{}}".to_owned())
    }

    fn line_key(&self, _: &Value) -> Option<String> {
        None
    }

    fn answer(&self, _: &Value, _: &Value) -> Result<ModelResponse, ModelError> {
        Err(ModelError::new(ModelErrorKind::InvalidRequest))
    }
}

struct UnusedModel;

impl Model for UnusedModel {
    fn generate(&mut self, _: &ModelRequest) -> Result<ModelResponse, ModelError> {
        Err(ModelError::new(ModelErrorKind::InvalidRequest))
    }

    fn count_tokens(&mut self, _: &ModelRequest) -> Result<TokenCount, ModelError> {
        Err(ModelError::new(ModelErrorKind::InvalidRequest))
    }
}

fn fixture_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("enrich-enrich-{name}-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn analysis_documents(dir: &std::path::Path, mode: &str) -> std::path::PathBuf {
    let dest = dir.join("dest");
    std::fs::create_dir_all(&dest).unwrap();
    // A bundle: the view manifest under `manifests/`, the Pipeline under `pipelines/`.
    std::fs::create_dir_all(dir.join("manifests/view")).unwrap();
    std::fs::create_dir_all(dir.join("pipelines")).unwrap();
    std::fs::write(
        dir.join("manifests/view/manifest.yaml"),
        format!(
            "api_version: clyote/v1\nkind: clyote-view\norigin:\n  pipeline_id: origin\n  path: {}\n  format: parquet\nstreams:\n  - name: survey_memos\n",
            dest.display()
        ),
    )
    .unwrap();
    let destination = dest.display().to_string();
    let batch = if mode == "batch" {
        "    mode: batch\n    batch:\n      submit_interval_seconds: 60\n      poll_interval_seconds: 10\n      min_items: 1\n      max_wait_seconds: 60\n"
    } else {
        ""
    };
    let pipeline = dir.join("pipelines/pipeline.yaml");
    std::fs::write(
        &pipeline,
        format!(
            r#"api_version: clyote/v1
kind: pipeline
id: surveys-test
source:
  manifest: view
destination:
  manifest: local
  config:
    path: {destination}
    format: parquet
streams:
  - name: survey_memos
    sync_mode: incremental
enrich:
  surveys-test:
    input: {{stream: survey_memos}}
{batch}    model:
      provider: vertex
      project: example-project
      location: global
      name: gemini-3.5-flash-lite
      thinking_budget: 0
    budget:
      max_tokens: 1000000000
    outputs:
      memo_analysis:
        primary_key: [memo_id]
        operations:
          analysis:
            kind: analysis
            from: audio
            automatic: [summary]
        schema:
          type: object
          required: [memo_id, _clyote_enrich_status]
          properties:
            memo_id: {{type: string}}
            analysis_summary: {{type: [string, "null"]}}
            _clyote_enrich_status: {{type: string}}
            _clyote_enrich_errors_json: {{type: string}}
            _clyote_enrich_enriched_at: {{type: string, format: date-time}}
"#
        ),
    )
    .unwrap();
    pipeline
}

fn input_relations(count: usize) -> Relations {
    let schema = Arc::new(Schema::new(vec![
        Field::new("memo_id", DataType::Utf8, false),
        Field::new("_clyote_file_path", DataType::Utf8, false),
        Field::new("_clyote_file_sha256", DataType::Utf8, false),
        Field::new("_clyote_file_content_type", DataType::Utf8, false),
        Field::new("_clyote_file_bytes", DataType::Int64, false),
        Field::new("_clyote_file_status", DataType::Utf8, false),
    ]));
    let ids: Vec<String> = (0..count).map(|i| format!("r{i:02}")).collect();
    let paths: Vec<String> = (0..count)
        .map(|i| format!("gs://example-bucket/r{i:02}.webm"))
        .collect();
    let shas: Vec<String> = (0..count).map(|i| format!("{i:064x}")).collect();
    let types = vec!["audio/webm"; count];
    let bytes = vec![1024i64; count];
    let statuses = vec!["stored"; count];
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(arrow::array::StringArray::from(ids)),
            Arc::new(arrow::array::StringArray::from(paths)),
            Arc::new(arrow::array::StringArray::from(shas)),
            Arc::new(arrow::array::StringArray::from(types)),
            Arc::new(arrow::array::Int64Array::from(bytes)),
            Arc::new(arrow::array::StringArray::from(statuses)),
        ],
    )
    .unwrap();
    Relations::from([("survey_memos".to_owned(), vec![batch])])
}

fn output_spec(block: &EnrichBlock, table: &str, schema: Value) -> OutputSpec {
    OutputSpec {
        table: table.to_owned(),
        sql: String::new(),
        primary_key: block.outputs[0].primary_key.clone(),
        order_by: None,
        schema,
    }
}

#[test]
fn batch_stage_renews_lease_during_slow_cache_lookup_and_submit() {
    let dir = fixture_dir("batch-lease");
    let pipeline = analysis_documents(&dir, "batch");
    let valid = check(&ValidateArgs {
        pipeline: Some(pipeline),
        ..ValidateArgs::default()
    })
    .unwrap();
    let checkpoints = Arc::new(AtomicUsize::new(0));
    let seen_during_create = Arc::new(AtomicUsize::new(0));
    let cache = Arc::new(SlowCache {
        delay: Duration::from_millis(80),
        hit: None,
        checkpoints: Arc::clone(&checkpoints),
        seen_during_get: Mutex::new(Vec::new()),
    });
    let dest = dir.join("dest");
    let results = Arc::new(ResultStore::new(
        ProcessStores::open_document("local", b"{}", dest.to_str().unwrap(), "").unwrap(),
        "",
    ));
    let store = Arc::new(BatchStore::new(
        Arc::clone(&results),
        Arc::new(LocalBlobs::new(&dest)),
        "surveys-test",
        &hidden_root(""),
    ));
    let stage = Arc::new(BatchStage::new(
        valid.block.batch.unwrap(),
        store,
        Box::new(StubBatchPort {
            delay: Duration::from_millis(180),
            checkpoints: Arc::clone(&checkpoints),
            seen_during_create: Arc::clone(&seen_during_create),
        }),
        cache.clone(),
    ));
    let models: Arc<ModelFactory> = Arc::new(|| Box::new(UnusedModel));
    let waiting = SharedWaiting::default();
    let mut producer = EnrichProducer::new(
        valid.block.clone(),
        "surveys-test".to_owned(),
        crate::run::tables(&valid),
        cache.clone(),
        models,
        SharedTotals::default(),
    )
    .with_batch(stage, waiting.clone());
    let spec = output_spec(
        &valid.block,
        "memo_analysis",
        json!({
            "type": "object",
            "required": ["memo_id", "_clyote_enrich_status"],
            "properties": {
                "memo_id": {"type": "string"},
                "analysis_summary": {"type": ["string", "null"]},
                "_clyote_enrich_status": {"type": "string"},
                "_clyote_enrich_errors_json": {"type": "string"},
                "_clyote_enrich_enriched_at": {"type": "string", "format": "date-time"}
            }
        }),
    );
    producer.prepare(std::slice::from_ref(&spec)).unwrap();
    let mut progress = CountingProgress {
        checkpoints: Arc::clone(&checkpoints),
    };
    let result = producer.produce_supervised(
        &input_relations(4),
        &spec,
        Duration::from_secs(10),
        &mut progress,
    );
    assert!(matches!(result, Err(ExecutionError::Configuration)));
    assert!(waiting.get().is_some());
    let seen = cache.seen_during_get.lock().unwrap();
    // 4 calls * 80 ms = 320 ms (> 6 * 50 ms ticks); later calls must see checkpoints advancing.
    assert!(
        seen.last().copied().unwrap_or(0) >= 3,
        "lease checkpoints must fire during batch pending_calls lookup, saw {seen:?}"
    );
    assert!(
        seen_during_create.load(AtomicOrdering::SeqCst) > seen.last().copied().unwrap_or(0),
        "lease checkpoints must fire during batch job create"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn backfill_renews_lease_during_slow_cache_lookup() {
    let dir = fixture_dir("backfill-lease");
    let pipeline = analysis_documents(&dir, "online");
    let valid = check(&ValidateArgs {
        pipeline: Some(pipeline),
        ..ValidateArgs::default()
    })
    .unwrap();
    let unit_digest = crate::run::tables(&valid)["memo_analysis"].operations[0]
        .digest
        .clone();
    // Every result is a cached hit: each row is visited and written again, and no model is called.
    let units =
        clyote_enrich::analysis_units(&valid.block.model, &valid.block.outputs[0].operations[0])
            .unwrap();
    let _ = unit_digest;
    let checkpoints = Arc::new(AtomicUsize::new(0));
    let cache = Arc::new(SlowCache {
        delay: Duration::from_millis(80),
        hit: Some(CachedResult {
            output: json!({
                "digest": units[0].digest,
                "stored_at": "2026-11-22T00:00:00Z",
                "values": {"summary": "done"},
            }),
            model_version: "gemini-3.5-flash-lite".to_owned(),
            usage: clyote_enrich::Usage::default(),
            cost_usd: 0.0,
        }),
        checkpoints: Arc::clone(&checkpoints),
        seen_during_get: Mutex::new(Vec::new()),
    });
    let models: Arc<ModelFactory> = Arc::new(|| Box::new(UnusedModel));
    let mut producer = EnrichProducer::new(
        valid.block.clone(),
        "surveys-test".to_owned(),
        crate::run::tables(&valid),
        cache.clone(),
        models,
        SharedTotals::default(),
    );
    producer.backfill = Some(vec!["summary".to_owned()]);
    let spec = output_spec(
        &valid.block,
        "memo_analysis",
        json!({
            "type": "object",
            "required": ["memo_id", "_clyote_enrich_status"],
            "properties": {
                "memo_id": {"type": "string"},
                "analysis_summary": {"type": ["string", "null"]},
                "_clyote_enrich_status": {"type": "string"},
                "_clyote_enrich_errors_json": {"type": "string"},
                "_clyote_enrich_enriched_at": {"type": "string", "format": "date-time"}
            }
        }),
    );
    producer.prepare(std::slice::from_ref(&spec)).unwrap();
    let mut progress = CountingProgress {
        checkpoints: Arc::clone(&checkpoints),
    };
    let batches = producer
        .produce_supervised(
            &input_relations(4),
            &spec,
            Duration::from_secs(10),
            &mut progress,
        )
        .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
    let seen = cache.seen_during_get.lock().unwrap();
    assert!(
        seen.last().copied().unwrap_or(0) >= 3,
        "lease checkpoints must fire during backfill cache lookup, saw {seen:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

/// Every row is answered in a cache whose reads take `delay`; the calls are over the time limit of
/// `deadline_seconds` at the stage's rate, had each row to be asked.
fn over_a_slow_cache(
    name: &str,
    rows: usize,
    delay: Duration,
    deadline_seconds: u64,
    progress: &mut dyn DeduplicationProgress,
) -> (Result<Vec<RecordBatch>, ExecutionError>, usize) {
    let dir = fixture_dir(name);
    let pipeline = analysis_documents(&dir, "online");
    let valid = check(&ValidateArgs {
        pipeline: Some(pipeline),
        ..ValidateArgs::default()
    })
    .unwrap();
    let units =
        clyote_enrich::analysis_units(&valid.block.model, &valid.block.outputs[0].operations[0])
            .unwrap();
    let cache = Arc::new(SlowCache {
        delay,
        hit: Some(CachedResult {
            output: json!({
                "digest": units[0].digest,
                "stored_at": "2026-11-22T00:00:00Z",
                "values": {"summary": "done"},
            }),
            model_version: "gemini-3.5-flash-lite".to_owned(),
            usage: clyote_enrich::Usage::default(),
            cost_usd: 0.0,
        }),
        checkpoints: Arc::new(AtomicUsize::new(0)),
        seen_during_get: Mutex::new(Vec::new()),
    });
    let models: Arc<ModelFactory> = Arc::new(|| Box::new(UnusedModel));
    let mut producer = EnrichProducer::new(
        valid.block.clone(),
        "surveys-test".to_owned(),
        crate::run::tables(&valid),
        cache.clone(),
        models,
        SharedTotals::default(),
    );
    producer.deadline_seconds = Some(deadline_seconds);
    let spec = output_spec(
        &valid.block,
        "memo_analysis",
        json!({
            "type": "object",
            "required": ["memo_id", "_clyote_enrich_status"],
            "properties": {
                "memo_id": {"type": "string"},
                "analysis_summary": {"type": ["string", "null"]},
                "_clyote_enrich_status": {"type": "string"},
                "_clyote_enrich_errors_json": {"type": "string"},
                "_clyote_enrich_enriched_at": {"type": "string", "format": "date-time"}
            }
        }),
    );
    producer.prepare(std::slice::from_ref(&spec)).unwrap();
    let result = producer.produce_supervised(
        &input_relations(rows),
        &spec,
        Duration::from_secs(10),
        progress,
    );
    let reads = cache.seen_during_get.lock().unwrap().len();
    std::fs::remove_dir_all(dir).unwrap();
    (result, reads)
}

/// The count of the calls before a run is for a notice: it takes a small share of the time limit,
/// and the run then has the rest to read its answers.
#[test]
fn the_count_of_calls_leaves_the_time_limit_to_the_run() {
    let mut progress = CountingProgress {
        checkpoints: Arc::new(AtomicUsize::new(0)),
    };
    // A twentieth of 6 s is 300 ms, which is 30 reads of the 100.
    let (result, reads) = over_a_slow_cache(
        "count-share",
        100,
        Duration::from_millis(10),
        6,
        &mut progress,
    );
    assert_eq!(
        result
            .unwrap()
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        100
    );
    assert!((100..=135).contains(&reads), "{reads} reads for 100 rows");
}

/// The producer of the stage of [`analysis_documents`] as `edit` leaves its Pipeline, with a table
/// that is prepared for each of `tables`.
fn counting_producer(
    name: &str,
    edit: impl FnOnce(String) -> String,
    tables: &[&str],
    cache: Arc<dyn ResultCache>,
) -> EnrichProducer {
    let dir = fixture_dir(name);
    let pipeline = analysis_documents(&dir, "online");
    let text = std::fs::read_to_string(&pipeline).unwrap();
    std::fs::write(&pipeline, edit(text)).unwrap();
    let valid = check(&ValidateArgs {
        pipeline: Some(pipeline),
        ..ValidateArgs::default()
    })
    .unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    let specs: Vec<OutputSpec> = tables
        .iter()
        .map(|table| {
            let key = json!({
                "type": "object",
                "required": ["memo_id"],
                "properties": {"memo_id": {"type": "string"}},
            });
            output_spec(&valid.block, table, key)
        })
        .collect();
    let mut producer = EnrichProducer::new(
        valid.block.clone(),
        "surveys-test".to_owned(),
        crate::run::tables(&valid),
        cache,
        Arc::new(|| Box::new(UnusedModel)),
        SharedTotals::default(),
    );
    producer.prepare(&specs).unwrap();
    producer
}

/// Holds the transcript of some of the audio, and no analysis.
struct SomeTranscripts;

impl ResultCache for SomeTranscripts {
    fn get(&self, key: &CacheKey) -> Result<Option<CachedResult>, CacheError> {
        let held = key.operation == "transcript" && key.result_id.as_str() < "8";
        Ok(held.then(|| CachedResult {
            output: json!({"transcript": key.result_id}),
            model_version: "gemini-3.5-flash-lite".to_owned(),
            usage: clyote_enrich::Usage::default(),
            cost_usd: 0.0,
        }))
    }

    fn put(&self, _: &CacheKey, _: &CachedResult) -> Result<(), CacheError> {
        Ok(())
    }
}

/// A backfill leaves out a row with no transcript yet, so its calls are none of the run's.
#[test]
fn the_count_of_calls_of_a_backfill_is_of_the_rows_it_visits() {
    let mut producer = counting_producer(
        "count-backfill",
        |text| {
            text.replace(
                "          analysis:\n",
                "          transcript:\n            kind: transcription\n          analysis:\n",
            )
            .replace("from: audio", "from: transcript")
            .replace(
                "            memo_id: {type: string}\n",
                "            memo_id: {type: string}\n            transcript: {type: [string, \"null\"]}\n",
            )
        },
        &["memo_analysis"],
        Arc::new(SomeTranscripts),
    );
    producer.backfill = Some(vec!["summary".to_owned()]);
    let items: Vec<ExecItem> = (0..100)
        .map(|index| ExecItem {
            key: format!("m{index}"),
            columns: serde_json::Map::new(),
            audio: Some(clyote_enrich::AudioInput {
                uri: format!("gs://example-bucket/{index}.wav"),
                mime_type: "audio/wav".to_owned(),
                sha256: clyote_core::digest::sha256_hex(index.to_string()),
                bytes: 1000,
                duration_seconds: Some(10.0),
            }),
        })
        .collect();
    let pace = Pace::of(&producer.block, 60);
    let mut count = producer.calls_to_count(100, pace);
    let (executor, _) = &count.tables[0];
    let visited = executor
        .backfill_visits(&items, &SomeTranscripts)
        .unwrap()
        .into_iter()
        .filter(|visited| *visited)
        .count() as u64;
    assert!((1..100).contains(&visited), "{visited}");
    producer
        .count_calls(&mut count, &items, &AtomicBool::new(false))
        .unwrap();
    // The summary of each row that has its transcript.
    assert_eq!(count.tables[0].1, visited);
}

/// The most calls a run can make are estimated before the cache is read, to leave the count out
/// where they fit the time limit. Under a cap of the calls of a run, a first table that is all in
/// the cache leaves more of them to the second, which then waits longer.
#[test]
fn a_cap_on_the_calls_does_not_leave_the_count_out() {
    let second = "      memo_more:
        primary_key: [memo_id]
        operations:
          heard: {kind: transcription}
          noted: {kind: transcription}
        schema:
          type: object
          required: [memo_id, _clyote_enrich_status]
          properties:
            memo_id: {type: string}
            heard: {type: [string, \"null\"]}
            noted: {type: [string, \"null\"]}
            _clyote_enrich_status: {type: string}
            _clyote_enrich_errors_json: {type: string}
            _clyote_enrich_enriched_at: {type: string, format: date-time}
";
    let producer = counting_producer(
        "count-cap",
        |text| text + second,
        &["memo_analysis", "memo_more"],
        Arc::new(SomeTranscripts),
    );
    let pace = Pace {
        requests_per_minute: 6,
        max_calls_per_run: Some(13),
        deadline_seconds: 80,
        ..Pace::of(&producer.block, 80)
    };
    assert_eq!((pace.tables, pace.requests_per_call), (2, 1));
    // With nothing in the cache, six rows are 6 and 7 calls; with the first table in it, 0 and 12.
    assert!(Overrun::of(pace, &[6, 7]).is_none());
    assert!(Overrun::of(pace, &[0, 12]).is_some());
    assert_eq!(producer.tables_to_count(6, pace).len(), 2);
}

#[test]
fn a_call_whose_tokens_are_counted_first_is_two_requests_of_the_rate() {
    let limited = |limit: &str| {
        counting_producer(
            "pace-tokens",
            |text| {
                let budget = format!("      max_tokens: 1000000000\n{limit}");
                text.replace("      max_tokens: 1000000000\n", &budget)
            },
            &["memo_analysis"],
            Arc::new(SomeTranscripts),
        )
    };
    let pace = |limit| Pace::of(&limited(limit).block, 600);
    assert_eq!(pace("").requests_per_call, 1);
    assert_eq!(
        pace("      max_input_tokens_per_item: 1000\n").requests_per_call,
        2
    );
}

/// Stops a run at its second checkpoint, as a lost lease or a time limit does.
struct StopsSoon(usize);

impl DeduplicationProgress for StopsSoon {
    fn checkpoint(&mut self) -> Result<(), ExecutionError> {
        self.0 += 1;
        if self.0 > 1 {
            return Err(ExecutionError::Cancelled);
        }
        Ok(())
    }

    fn bound_write_timeout(&mut self, requested: Duration) -> Result<Duration, ExecutionError> {
        Ok(requested)
    }
}

#[test]
fn the_count_of_calls_stops_at_a_cancel_and_not_after_its_rows() {
    let (result, reads) = over_a_slow_cache(
        "count-cancel",
        100,
        Duration::from_millis(20),
        60,
        &mut StopsSoon(0),
    );
    assert!(matches!(result, Err(ExecutionError::Cancelled)));
    assert!(reads < 50, "{reads} reads after the cancel");
}

#[test]
fn an_unfit_column_is_named_with_the_type_found_and_never_the_value() {
    let target = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("total", DataType::Int64, true),
    ]));
    for (rows, column, found) in [
        (
            json!([{"id": "a", "total": 1}, {"id": "b", "total": "canary"}]),
            "total",
            "string",
        ),
        (json!([{"id": "a", "total": [1]}]), "total", "array"),
        (json!([{"total": 1}]), "id", "null"),
    ] {
        let rows = rows.as_array().unwrap();
        let (field, type_found) = unfit_column(&target, rows).unwrap();
        assert_eq!((field.name().as_str(), type_found), (column, found));
        assert_eq!(
            to_batches("surveys-test", &target, "memo_analysis", rows),
            Err(ExecutionError::OutputRowsInvalid)
        );
    }
    assert_eq!(declared_type(target.field(1).data_type()), "integer");
}

#[test]
fn an_output_row_takes_the_input_columns_of_its_own_item() {
    let item = |account: &str, ticket: &str, seen: i64| ExecItem {
        key: format!("{account}/{ticket}"),
        columns: json!({"account": account, "ticket": ticket, "seen": seen})
            .as_object()
            .cloned()
            .unwrap(),
        audio: None,
    };
    // Two keys that join to the same text, and two versions of one key with the older one last.
    let items = [
        item("a/b", "c", 1),
        item("a", "b/c", 2),
        item("d", "e", 4),
        item("d", "e", 3),
    ];
    let rows: Vec<EnrichedRow> = items
        .iter()
        .map(|item| EnrichedRow {
            key: item.key.clone(),
            columns: std::collections::BTreeMap::new(),
        })
        .collect();
    let target = Arc::new(Schema::new(vec![
        Field::new("account", DataType::Utf8, false),
        Field::new("ticket", DataType::Utf8, false),
        Field::new("seen", DataType::Int64, false),
    ]));

    let found = output_rows(&target, &items, &rows).unwrap();

    let expected: Vec<_> = items
        .iter()
        .map(|item| serde_json::Value::Object(item.columns.clone()))
        .collect();
    assert_eq!(found, expected);
    assert!(output_rows(&target, &items, &rows[1..]).is_none());
}
