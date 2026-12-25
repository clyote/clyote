//! The batch step with an injected clock: the cadence (submit interval, poll interval, `min_items`,
//! `max_wait_seconds`, `max_open_jobs`), the resubmission of a failed job, the recovery of a job
//! whose record was written before it was created, and the matching of answers by key. The provider
//! is the fake Vertex on loopback, reached by the real adapter.

#[path = "support/fake_vertex.rs"]
mod fake_vertex;
#[path = "support/fixture.rs"]
mod fixture;
#[path = "support/responder.rs"]
mod responder;

use clyote_core::destinations::DestinationStore;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Duration as Seconds, Utc};
use clyote_core::commit::hidden_area::hidden_root;
use clyote_core::execution::{DeduplicationProgress, ExecutionError};
use clyote_enrich::{
    CacheKey, CachedResult, EnrichedRow, ExecItem, Executor, Model, PendingCall, ResultCache,
    RunContext, RunOptions, SystemClock,
};
use clyote_enrich_cli::batch::blobs::LocalBlobs;
use clyote_enrich_cli::batch::records::{JobPhase, JobRecord};
use clyote_enrich_cli::batch::replay::ReplayModel;
use clyote_enrich_cli::batch::{BatchStage, BatchStore, Step, Waiting};
use clyote_enrich_cli::store::{ProcessStores, ResultStore};
use clyote_enrich_cli::validate::{ValidateArgs, check};
use fixture::{CONTENT_TYPE, Ops, PATH, SHA256, SIZE, STATUS, Settings, World};
use responder::{BatchOutcome, BatchScript, Script};
use serde_json::json;

const PIPELINE: &str = "surveys-stage";
const TABLE: &str = "memo_enrichment";
/// What one transcription call costs at the fake's usage and the fixture's prices.
const CALL_USD: f64 = (200.0 * 0.30 + 800.0 * 1.0 + 100.0 * 2.5) / 1_000_000.0;

struct Quiet;

impl DeduplicationProgress for Quiet {
    fn checkpoint(&mut self) -> Result<(), ExecutionError> {
        Ok(())
    }

    fn bound_write_timeout(
        &mut self,
        requested: std::time::Duration,
    ) -> Result<std::time::Duration, ExecutionError> {
        Ok(requested)
    }
}

struct Rig {
    world: World,
    fake: fake_vertex::FakeVertex,
    batch: Arc<Mutex<BatchScript>>,
    valid: clyote_enrich_cli::validate::Valid,
    results: Arc<ResultStore<DestinationStore>>,
    store: Arc<BatchStore>,
    stage: BatchStage,
    executor: Executor,
}

fn base() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-11-21T10:00:00Z")
        .unwrap()
        .with_timezone(&Utc)
}

fn at(seconds: i64) -> DateTime<Utc> {
    base() + Seconds::seconds(seconds)
}

fn mode(cadence: &str) -> &'static str {
    Box::leak(format!("  mode: batch\n  batch:\n{cadence}").into_boxed_str())
}

fn rig(name: &str, ops: Ops, cadence: &str, total: Option<u64>) -> Rig {
    rig_of(name, ops, cadence, total, |text| text)
}

/// A rig over the fixture's pipeline as `edit` rewrites it.
fn rig_of(
    name: &str,
    ops: Ops,
    cadence: &str,
    total: Option<u64>,
    edit: impl FnOnce(String) -> String,
) -> Rig {
    let world = World::new(name);
    let script = Script::default();
    let batch = script.batch.clone();
    let (fake, _) = responder::start(script);
    let mut settings = Settings::new(PIPELINE, &fake.endpoint);
    settings.ops = ops;
    settings.mode = mode(cadence);
    settings.max_tokens = total.or(settings.max_tokens);
    let pipeline = world.write_pipeline(&settings);
    let text = std::fs::read_to_string(&pipeline).expect("the pipeline");
    std::fs::write(&pipeline, edit(text)).expect("write the pipeline");
    let valid = check(&ValidateArgs {
        pipeline: Some(pipeline),
        ..ValidateArgs::default()
    })
    .unwrap_or_else(|failure| panic!("a valid pipeline: {failure:?}"));
    let destination = world.destination();
    let results = Arc::new(ResultStore::new(
        ProcessStores::open_document("local", b"{}", destination.to_str().unwrap(), "").unwrap(),
        "",
    ));
    let store = Arc::new(BatchStore::new(
        Arc::clone(&results),
        Arc::new(LocalBlobs::new(&destination)),
        PIPELINE,
        &hidden_root(""),
    ));
    let executor = executor_of(&valid);
    let stage = stage_of(&valid, &results, &store);
    Rig {
        world,
        fake,
        batch,
        valid,
        results,
        store,
        stage,
        executor,
    }
}

fn executor_of(valid: &clyote_enrich_cli::validate::Valid) -> Executor {
    Executor::new(
        &valid.block,
        TABLE,
        clyote_enrich_cli::run::tables(valid)[TABLE]
            .operations
            .clone(),
        RunOptions::new(PIPELINE, "2026-11-21T10:00:00Z"),
    )
    .expect("an executor")
}

fn stage_of(
    valid: &clyote_enrich_cli::validate::Valid,
    results: &Arc<ResultStore<DestinationStore>>,
    store: &Arc<BatchStore>,
) -> BatchStage {
    BatchStage::new(
        valid.block.batch.expect("batch mode"),
        Arc::clone(store),
        clyote_enrich_cli::models::batch_port(&valid.block).expect("a port"),
        Arc::clone(results) as Arc<dyn ResultCache>,
    )
}

impl Rig {
    /// The items of the survey_memos `from..to`.
    fn items(&self, from: usize, to: usize) -> Vec<ExecItem> {
        self.items_of((from..to).map(|index| (index, index)))
    }

    /// The survey_memos `rows`, over `files` audio objects in turn: rows of the same object make
    /// the same request.
    fn repeated(&self, rows: std::ops::Range<usize>, files: usize) -> Vec<ExecItem> {
        self.items_of(rows.map(|row| (row, row % files)))
    }

    /// The items of the rows named by `(row, audio object)`.
    fn items_of(&self, rows: impl Iterator<Item = (usize, usize)>) -> Vec<ExecItem> {
        let rows: Vec<serde_json::Value> = rows
            .map(|(row, object)| {
                let id = format!("r{row:02}");
                let file = self.world.audio_file(&format!("r{object:02}"));
                json!({
                    "survey_id": format!("conv-{id}"),
                    "memo_id": id,
                    PATH: format!("file://{}", file.display()),
                    SHA256: format!("{object:064x}"),
                    CONTENT_TYPE: "audio/wav",
                    SIZE: 1000,
                    STATUS: "stored",
                })
            })
            .collect();
        clyote_enrich_cli::plans::window(
            &self.valid.block,
            &self.valid.block.outputs[0],
            &rows,
            true,
            &Default::default(),
            std::path::Path::new("."),
            chrono::Utc::now(),
        )
        .unwrap_or_else(|_| panic!("a window"))
        .items
    }

    fn advance(
        &self,
        items: &[clyote_enrich::ExecItem],
        seconds: i64,
    ) -> Result<Step, ExecutionError> {
        self.stage
            .advance(TABLE, &self.executor, items, at(seconds), &mut Quiet)
    }

    fn waiting(&self, items: &[clyote_enrich::ExecItem], seconds: i64) -> Waiting {
        match self.advance(items, seconds).expect("a step") {
            Step::Waiting(waiting) => waiting,
            Step::Ready(_) => panic!("the window is ready, it should wait"),
        }
    }

    /// The rows the executor builds from what the batch kept, as a run does for a ready window.
    fn rows(&self, items: &[ExecItem]) -> Vec<EnrichedRow> {
        let store = Arc::clone(&self.store);
        let make = move || Box::new(ReplayModel::new(Arc::clone(&store))) as Box<dyn Model>;
        let clock = SystemClock::new();
        let cancel = AtomicBool::new(false);
        let context = RunContext {
            make_model: &make,
            cache: self.results.as_ref(),
            clock: &clock,
            spend: None,
            cancel: &cancel,
        };
        self.executor.run(items, &context, &mut |_| Ok(())).rows
    }

    fn jobs(&self) -> Vec<JobRecord> {
        self.store
            .jobs()
            .unwrap()
            .into_iter()
            .map(|(job, _)| job)
            .collect()
    }

    fn calls(&self, method: &str) -> usize {
        self.fake
            .seen()
            .iter()
            .filter(|seen| {
                seen.method == method
                    && seen.path.contains("/batchPredictionJobs")
                    && (method == "POST" || !seen.path.contains('?'))
            })
            .count()
    }
}

const FAST: &str = "    min_items: 1\n    max_open_jobs: 2\n";

#[test]
fn a_collected_job_counts_against_the_daily_total_before_any_output_commit() {
    let mut rig = rig("stage-spend", Ops::TranscriptOnly, FAST, None);
    rig.valid.block.budget = Some(clyote_enrich::BudgetConfig {
        max_tokens: Some(9_000),
        period: Some(clyote_enrich::Period::Day),
        ..Default::default()
    });
    rig.executor = executor_of(&rig.valid);
    rig.batch.lock().unwrap().running_polls = 0;
    assert!(rig.waiting(&rig.items(0, 1), 0).submitted.is_some());

    assert!(rig.advance(&rig.items(0, 2), 300).is_err());
    assert_eq!(rig.calls("POST"), 1, "the second job would pass the total");
    assert_eq!(rig.jobs()[0].phase, JobPhase::Succeeded);
    let (_, tokens) =
        clyote_enrich_cli::spend::spent_on(&rig.results, PIPELINE, base().date_naive()).unwrap();
    assert_eq!(tokens, responder::INPUT_TOKENS + responder::OUTPUT_TOKENS);
}

#[test]
fn nothing_is_submitted_below_min_items_until_the_oldest_has_waited_max_wait() {
    let rig = rig(
        "stage-min",
        Ops::TranscriptOnly,
        "    min_items: 5\n    max_wait_seconds: 600\n",
        None,
    );
    let items = rig.items(0, 3);
    let first = rig.waiting(&items, 0);
    assert_eq!((first.queued_calls, first.submitted), (3, None));
    assert_eq!(rig.waiting(&items, 599).submitted, None);
    assert_eq!(rig.calls("POST"), 0);
    let late = rig.waiting(&items, 600);
    assert!(late.submitted.is_some(), "{late:?}");
    assert_eq!(rig.calls("POST"), 1);
    assert_eq!(rig.jobs()[0].calls, 3);
}

#[test]
fn a_job_is_submitted_at_min_items_even_before_max_wait() {
    let rig = rig(
        "stage-enough",
        Ops::TranscriptOnly,
        "    min_items: 3\n    max_wait_seconds: 3600\n",
        None,
    );
    assert_eq!(rig.waiting(&rig.items(0, 2), 0).submitted, None);
    assert!(rig.waiting(&rig.items(0, 3), 1).submitted.is_some());
}

#[test]
fn the_submit_interval_and_the_open_job_limit_pace_the_jobs() {
    let rig = rig(
        "stage-pace",
        Ops::TranscriptOnly,
        "    min_items: 1\n    max_open_jobs: 1\n    submit_interval_seconds: 60\n    poll_interval_seconds: 10\n",
        None,
    );
    rig.batch.lock().unwrap().running_polls = 1000;
    assert!(rig.waiting(&rig.items(0, 2), 0).submitted.is_some());
    // New items wait: the interval has not passed, and then the one slot is taken.
    let more = rig.items(0, 4);
    let early = rig.waiting(&more, 30);
    assert_eq!((early.submitted, early.queued_calls), (None, 2));
    let full = rig.waiting(&more, 61);
    assert_eq!(
        (full.submitted, full.queued_calls, full.open_jobs),
        (None, 2, 1)
    );
    assert_eq!(rig.calls("POST"), 1, "max_open_jobs is respected");
    // The job answers: the slot is free, and the waiting calls go.
    rig.batch.lock().unwrap().running_polls = 0;
    let freed = rig.waiting(&more, 130);
    assert!(freed.submitted.is_some(), "{freed:?}");
    assert_eq!(rig.calls("POST"), 2);
    assert_eq!(rig.jobs().len(), 2);
}

#[test]
fn the_open_jobs_are_polled_only_when_the_poll_interval_has_passed() {
    let rig = rig(
        "stage-poll",
        Ops::TranscriptOnly,
        "    poll_interval_seconds: 10\n    submit_interval_seconds: 60\n",
        None,
    );
    rig.batch.lock().unwrap().running_polls = 1000;
    let items = rig.items(0, 2);
    rig.waiting(&items, 0);
    assert_eq!(rig.calls("GET"), 0);
    rig.waiting(&items, 5);
    assert_eq!(rig.calls("GET"), 1, "the first poll is due at once");
    rig.waiting(&items, 12);
    assert_eq!(rig.calls("GET"), 1, "7 seconds since the poll");
    rig.waiting(&items, 16);
    assert_eq!(rig.calls("GET"), 2);
}

#[test]
fn the_cadence_survives_a_restart() {
    let mut rig = rig(
        "stage-restart",
        Ops::TranscriptOnly,
        "    poll_interval_seconds: 10\n    submit_interval_seconds: 60\n",
        None,
    );
    rig.batch.lock().unwrap().running_polls = 1000;
    let items = rig.items(0, 2);
    rig.waiting(&items, 0);
    rig.waiting(&items, 5);
    // A new process: a new stage over the same store.
    rig.stage = stage_of(&rig.valid, &rig.results, &rig.store);
    let again = rig.waiting(&items, 8);
    assert_eq!((again.open_jobs, again.submitted), (1, None));
    assert_eq!(rig.calls("GET"), 1, "no poll before the interval");
    assert_eq!(rig.calls("POST"), 1, "the held calls are not sent again");
}

#[test]
fn the_record_with_every_call_key_is_written_before_the_job_is_created() {
    let rig = rig("stage-order", Ops::TranscriptOnly, FAST, None);
    rig.batch.lock().unwrap().fail_creates = true;
    let items = rig.items(0, 3);
    rig.waiting(&items, 0);
    assert_eq!(rig.calls("POST"), 1, "the one create the provider refused");
    let jobs = rig.jobs();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].phase, JobPhase::Created);
    assert_eq!(jobs[0].job_name, None);
    assert!(jobs[0].display_name.starts_with("enrich-surveys-stage-"));
    assert_eq!(rig.store.keys(&jobs[0].id).unwrap().len(), 3);
    // The provider is back: the record is completed by the next step, and nothing is sent twice.
    rig.batch.lock().unwrap().fail_creates = false;
    let after = rig.waiting(&items, 5);
    assert_eq!((after.open_jobs, after.submitted), (1, None));
    assert_eq!(rig.jobs()[0].phase, JobPhase::Open);
    assert!(rig.jobs()[0].job_name.is_some());
}

#[test]
fn a_job_created_before_its_answer_was_lost_is_found_by_its_fixed_name() {
    let rig = rig("stage-lost", Ops::TranscriptOnly, FAST, None);
    rig.batch.lock().unwrap().lose_next_create_answer = true;
    let items = rig.items(0, 2);
    rig.waiting(&items, 0);
    assert_eq!(rig.calls("POST"), 1, "the job exists at the provider");
    assert_eq!(rig.jobs()[0].phase, JobPhase::Created);
    rig.waiting(&items, 5);
    assert_eq!(rig.calls("POST"), 1, "the job was found, not created again");
    assert_eq!(rig.jobs()[0].phase, JobPhase::Open);
}

#[test]
fn a_failed_job_is_submitted_once_more_and_a_second_failure_fails_the_window() {
    let rig = rig(
        "stage-failed",
        Ops::TranscriptOnly,
        "    poll_interval_seconds: 10\n    submit_interval_seconds: 60\n",
        None,
    );
    {
        let mut script = rig.batch.lock().unwrap();
        script.running_polls = 0;
        script.outcomes = vec![
            BatchOutcome::Fail,
            BatchOutcome::Expire,
            BatchOutcome::Succeed,
        ];
    }
    let items = rig.items(0, 3);
    rig.waiting(&items, 0);
    // The first job failed; its calls are submitted again, as attempt 2.
    let second = rig.waiting(&items, 60);
    assert!(second.submitted.is_some(), "{second:?}");
    let jobs = rig.jobs();
    assert_eq!(jobs.len(), 2);
    let failed: Vec<_> = jobs
        .iter()
        .filter(|j| j.phase == JobPhase::Failed)
        .collect();
    assert_eq!(failed.len(), 1);
    assert_eq!(
        (failed[0].attempt, failed[0].error.as_deref()),
        (1, Some("failed"))
    );
    assert_eq!(jobs.iter().map(|j| j.attempt).max(), Some(2));
    // The second job expired: the window fails, and both records are reported.
    assert!(rig.advance(&items, 130).is_err(), "the window must fail");
    let jobs = rig.jobs();
    assert!(
        jobs.iter()
            .all(|j| j.phase == JobPhase::Failed && j.acknowledged)
    );
    assert!(
        jobs.iter().any(|j| j.error.as_deref() == Some("expired")),
        "{jobs:?}"
    );
    // The failure was reported: a later run starts over with attempt 1, and collects.
    let again = rig.waiting(&items, 200);
    assert!(again.submitted.is_some(), "{again:?}");
    let third: Vec<_> = rig.jobs().into_iter().filter(|j| !j.acknowledged).collect();
    assert_eq!(third.len(), 1);
    assert_eq!(third[0].attempt, 1);
    assert!(matches!(rig.advance(&items, 270).unwrap(), Step::Ready(_)));
}

#[test]
fn a_succeeded_job_is_collected_by_key_priced_and_leaves_the_window_ready() {
    let rig = rig(
        "stage-collect",
        Ops::TranscriptOnly,
        "    poll_interval_seconds: 10\n    submit_interval_seconds: 60\n",
        None,
    );
    {
        let mut script = rig.batch.lock().unwrap();
        script.running_polls = 0;
        script.reverse_output = true;
    }
    let items = rig.items(0, 3);
    let planned = rig
        .executor
        .pending_calls(&items, rig.results.as_ref())
        .unwrap();
    assert_eq!(planned.len(), 3);
    rig.waiting(&items, 0);
    let Step::Ready(spend) = rig.advance(&items, 10).unwrap() else {
        panic!("the job answered, the window is ready");
    };
    assert_eq!(spend.operations["transcript"].calls, 3);
    assert!((spend.operations["transcript"].cost_usd - 3.0 * CALL_USD).abs() < 1e-12);
    assert_eq!(spend.operations["transcript"].input_tokens, 3000);
    assert_eq!(spend.operations["transcript"].output_tokens, 300);
    // Each answer is under the key of its own call, though the output came last request first.
    for call in &planned {
        let cached = rig
            .results
            .get(&CacheKey {
                operation: call.cache_key.operation.clone(),
                result_id: call.cache_key.result_id.clone(),
            })
            .unwrap()
            .expect("the answer is cached");
        let clyote_enrich::ModelPart::Audio { uri, .. } = &call.request.parts[0] else {
            panic!("an audio part");
        };
        // The fake names what it answers by the start of the inline audio of the request.
        let bytes = std::fs::read(uri.strip_prefix("file://").unwrap()).unwrap();
        let tag: String = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, bytes)
            .chars()
            .take(24)
            .collect();
        assert_eq!(
            cached.output["transcript"],
            format!("transcript of {tag}"),
            "{uri}"
        );
    }
    // Counted once: after a run marks it, nothing is left to count.
    rig.stage.mark_accounted(&spend.jobs).unwrap();
    let Step::Ready(again) = rig.advance(&items, 20).unwrap() else {
        panic!("still ready");
    };
    assert!(again.operations.is_empty() && again.jobs.is_empty());
}

#[test]
fn calls_that_read_an_answer_are_submitted_after_it_arrives_using_their_own_model() {
    let mut rig = rig(
        "stage-dependent",
        Ops::Summaries,
        "    poll_interval_seconds: 10\n    submit_interval_seconds: 60\n",
        None,
    );
    let summary = rig.valid.block.outputs[0]
        .operations
        .iter_mut()
        .find(|operation| operation.name == "summary")
        .unwrap();
    summary.model = Some("summary-model".to_owned());
    rig.executor = executor_of(&rig.valid);
    rig.batch.lock().unwrap().running_polls = 0;
    let items = rig.items(0, 2);
    rig.waiting(&items, 0);
    let first = rig.store.keys(&rig.jobs()[0].id).unwrap();
    assert!(
        first.iter().all(|call| call.operation == "transcript"),
        "{first:?}"
    );
    // The transcripts are collected, and the summaries that read them go in a second job.
    let second = rig.waiting(&items, 60);
    assert!(second.submitted.is_some(), "{second:?}");
    let jobs = rig.jobs();
    let models: Vec<_> = rig
        .fake
        .seen()
        .into_iter()
        .filter(|request| request.method == "POST")
        .map(|request| request.body["model"].clone())
        .collect();
    assert_eq!(
        models,
        [
            "publishers/google/models/example-model",
            "publishers/google/models/summary-model",
        ]
    );
    assert_eq!(jobs.len(), 2);
    let later = jobs.iter().find(|job| job.phase == JobPhase::Open).unwrap();
    assert!(
        rig.store
            .keys(&later.id)
            .unwrap()
            .iter()
            .all(|call| call.operation == "summary")
    );
    assert!(matches!(rig.advance(&items, 130).unwrap(), Step::Ready(_)));
}

#[test]
fn a_call_the_job_could_not_answer_is_recorded_and_not_asked_again() {
    let rig = rig(
        "stage-itemfail",
        Ops::TranscriptOnly,
        "    poll_interval_seconds: 10\n    submit_interval_seconds: 60\n",
        None,
    );
    {
        let mut script = rig.batch.lock().unwrap();
        script.running_polls = 0;
        script.error_operations = vec!["transcript".to_owned()];
    }
    let items = rig.items(0, 2);
    rig.waiting(&items, 0);
    assert!(matches!(rig.advance(&items, 10).unwrap(), Step::Ready(_)));
    assert_eq!(rig.store.failed_keys().unwrap().len(), 2);
    assert_eq!(rig.calls("POST"), 1);
}

#[test]
fn a_total_the_calls_would_pass_stops_the_step_before_it_submits() {
    let rig = rig("stage-cap", Ops::TranscriptOnly, FAST, Some(100));
    assert!(rig.advance(&rig.items(0, 2), 0).is_err());
    assert_eq!(rig.calls("POST"), 0);
    assert!(rig.jobs().is_empty());
}

#[test]
fn a_job_takes_no_more_request_bytes_than_its_limit() {
    let mut rig = rig("stage-bytes", Ops::TranscriptOnly, FAST, None);
    // Every request is larger than a byte, so each goes in a job of its own.
    rig.stage = stage_of(&rig.valid, &rig.results, &rig.store).with_byte_limits(1, usize::MAX);
    let items = rig.items(0, 3);
    let first = rig.waiting(&items, 0);
    assert!(first.submitted.is_some(), "{first:?}");
    assert_eq!(first.queued_calls, 2);
    assert_eq!(rig.jobs().len(), 1);
    assert_eq!(rig.jobs()[0].calls, 1);
    assert_eq!(rig.waiting(&items, 10_000).queued_calls, 1);
    assert!(rig.jobs().iter().all(|job| job.calls == 1));
    assert_eq!(rig.jobs().len(), 2);
}

#[test]
fn an_output_file_over_the_limit_is_left_for_a_run_that_can_read_it() {
    let mut rig = rig(
        "stage-unread",
        Ops::TranscriptOnly,
        "    poll_interval_seconds: 10\n    submit_interval_seconds: 60\n",
        None,
    );
    rig.batch.lock().unwrap().running_polls = 0;
    rig.stage = stage_of(&rig.valid, &rig.results, &rig.store).with_byte_limits(usize::MAX, 16);
    let items = rig.items(0, 2);
    rig.waiting(&items, 0);
    assert!(rig.advance(&items, 10).is_err());
    let message = rig.stage.take_unread().expect("a message");
    assert!(message.contains(".jsonl"), "{message}");
    assert!(message.contains("at most 16"), "{message}");
    assert_eq!(rig.jobs()[0].phase, JobPhase::Open);

    // A run that may read the file collects the same job.
    rig.stage = stage_of(&rig.valid, &rig.results, &rig.store);
    assert!(matches!(rig.advance(&items, 20).unwrap(), Step::Ready(_)));
    assert_eq!(rig.calls("POST"), 1);
}

#[test]
fn the_same_request_of_many_rows_is_asked_once_and_answers_every_row() {
    let rig = rig(
        "stage-repeats",
        Ops::TranscriptOnly,
        "    min_items: 11\n    max_wait_seconds: 600\n    poll_interval_seconds: 10\n",
        None,
    );
    rig.batch.lock().unwrap().running_polls = 0;
    let items = rig.repeated(0..500, 10);
    // Ten different calls are below `min_items`, however many rows make them.
    let first = rig.waiting(&items, 0);
    assert_eq!((first.queued_calls, first.submitted), (10, None));
    let late = rig.waiting(&items, 600);
    assert!(late.submitted.is_some(), "{late:?}");
    assert_eq!(late.queued_calls, 0);
    assert_eq!(rig.jobs()[0].calls, 10);
    assert_eq!(rig.store.keys(&rig.jobs()[0].id).unwrap().len(), 10);
    let Step::Ready(spend) = rig.advance(&items, 610).unwrap() else {
        panic!("the job answered, the window is ready");
    };
    assert_eq!(spend.operations["transcript"].calls, 10);
    assert!((spend.operations["transcript"].cost_usd - 10.0 * CALL_USD).abs() < 1e-12);
    let (_, tokens) =
        clyote_enrich_cli::spend::spent_on(&rig.results, PIPELINE, base().date_naive()).unwrap();
    assert_eq!(
        tokens,
        10 * (responder::INPUT_TOKENS + responder::OUTPUT_TOKENS)
    );
    let rows = rig.rows(&items);
    assert_eq!(rows.len(), 500);
    assert!(rows.iter().all(|row| row.columns["transcript"].is_string()));
    // A later run finds the same answers for new rows that ask the same.
    let later = rig.repeated(500..520, 10);
    assert!(matches!(rig.advance(&later, 700).unwrap(), Step::Ready(_)));
    assert_eq!(rig.calls("POST"), 1);
}

#[test]
fn a_failed_job_and_a_failed_line_count_alike_for_every_row_of_a_call() {
    let rig = rig(
        "stage-repeats-failed",
        Ops::TranscriptOnly,
        "    poll_interval_seconds: 10\n    submit_interval_seconds: 60\n",
        None,
    );
    {
        let mut script = rig.batch.lock().unwrap();
        script.running_polls = 0;
        script.outcomes = vec![BatchOutcome::Fail, BatchOutcome::Succeed];
        script.error_operations = vec!["transcript".to_owned()];
    }
    let items = rig.repeated(0..6, 2);
    rig.waiting(&items, 0);
    // The first job failed: its two calls go once more, for all six rows.
    assert!(rig.waiting(&items, 60).submitted.is_some());
    assert!(rig.jobs().iter().all(|job| job.calls == 2));
    assert!(matches!(rig.advance(&items, 70).unwrap(), Step::Ready(_)));
    assert_eq!(rig.store.failed_keys().unwrap().len(), 2);
    let rows = rig.rows(&items);
    assert_eq!(rows.len(), 6);
    assert!(rows.iter().all(|row| row.status() == "failed"));
    assert_eq!(rig.calls("POST"), 2);
}

/// The transcription of the fixture's pipeline as an analysis of two fields, one of which has so
/// many labels that a few hundred schemas pass what a job record holds.
fn as_analysis(text: String) -> String {
    let labels: String = (0..200)
        .map(|index| format!("                  - a_rather_long_label_{index:03}\n"))
        .collect();
    let operation = format!(
        "analysis:
            kind: analysis
            from: audio
            fields:
              tone:
                type: string
                enum:
{labels}              had_survey:
                type: boolean
"
    );
    let columns = "analysis_tone:
              type:
                - string
                - \"null\"
            analysis_had_survey:
              type:
                - boolean
                - \"null\"
";
    let edited = text
        .replace("transcript:\n            kind: transcription\n", &operation)
        .replace("transcript: {type: string}\n", columns);
    assert!(!edited.contains("transcript"), "{edited}");
    edited
}

/// The schema each call of `planned` is sent with, by call key.
fn schemas_of(planned: &[PendingCall]) -> BTreeMap<String, serde_json::Value> {
    planned
        .iter()
        .map(|call| (call.call_key(), call.request.response_schema.clone()))
        .collect()
}

fn record_bytes(job: &JobRecord) -> usize {
    serde_json::to_vec(job).unwrap().len()
}

#[test]
fn a_job_of_thousands_of_calls_keeps_their_one_schema_once() {
    let rig = rig("stage-record", Ops::TranscriptOnly, FAST, None);
    rig.batch.lock().unwrap().running_polls = 0;
    let items = rig.items(0, 5_000);
    let planned = rig
        .executor
        .pending_calls(&items, rig.results.as_ref())
        .unwrap();
    let schema = planned[0].request.response_schema.clone();
    assert!(
        serde_json::to_vec(&schema).unwrap().len() * planned.len() > 1 << 20,
        "one schema for each call would not fit in a record"
    );
    assert!(rig.waiting(&items, 0).submitted.is_some());
    let job = rig.jobs().remove(0);
    assert_eq!(job.calls, 5_000);
    assert!(record_bytes(&job) < 1 << 20);
    assert_eq!(
        job.schemas,
        BTreeMap::from([("transcript".to_owned(), schema)])
    );
    assert!(matches!(rig.advance(&items, 10).unwrap(), Step::Ready(_)));
    assert!(rig.store.failed_keys().unwrap().is_empty());
}

#[test]
fn calls_with_schemas_of_their_own_are_cut_into_jobs_whose_records_fit() {
    let rig = rig_of(
        "stage-schemas",
        Ops::TranscriptOnly,
        "    poll_interval_seconds: 10\n    submit_interval_seconds: 60\n",
        None,
        as_analysis,
    );
    rig.batch.lock().unwrap().running_polls = 1000;
    let items = rig.items(0, 600);
    let planned = rig
        .executor
        .pending_calls(&items, rig.results.as_ref())
        .unwrap();
    // Every other row has one field already, so its call asks for the other, under its own schema.
    for call in planned.iter().skip(1).step_by(2) {
        let unit = call
            .units
            .iter()
            .find(|unit| unit.name == "had_survey")
            .unwrap();
        let values: serde_json::Map<String, serde_json::Value> = unit
            .properties
            .keys()
            .map(|name| (name.clone(), json!(true)))
            .collect();
        let entry = CachedResult {
            output: json!({"digest": unit.digest, "stored_at": unit.stored_at, "values": values}),
            model_version: responder::MODEL_VERSION.to_owned(),
            usage: Default::default(),
            cost_usd: 0.0,
        };
        rig.results.put(&unit.key, &entry).unwrap();
    }
    let sent = schemas_of(
        &rig.executor
            .pending_calls(&items, rig.results.as_ref())
            .unwrap(),
    );
    assert_eq!(sent.len(), 600);
    let first = rig.waiting(&items, 0);
    assert!(first.queued_calls > 0, "{first:?}");
    let second = rig.waiting(&items, 60);
    assert_eq!((second.open_jobs, second.queued_calls), (2, 0));

    let mut keys = BTreeSet::new();
    let jobs = rig.jobs();
    assert_eq!(jobs.len(), 2);
    for job in &jobs {
        assert!(record_bytes(job) < 1 << 20, "{}", record_bytes(job));
        for call in rig.store.keys(&job.id).unwrap() {
            // The lookup the collection makes gives each call the schema it was sent with.
            let kept = job
                .schemas
                .get(&call.key)
                .or_else(|| job.schemas.get(&call.operation));
            assert_eq!(kept, sent.get(&call.key));
            assert!(keys.insert(call.key), "a call was sent twice");
        }
    }
    assert_eq!(keys, sent.into_keys().collect::<BTreeSet<_>>());

    rig.batch.lock().unwrap().running_polls = 0;
    assert!(matches!(rig.advance(&items, 130).unwrap(), Step::Ready(_)));
    assert!(rig.store.failed_keys().unwrap().is_empty());
    assert_eq!(rig.calls("POST"), 2);
}

#[test]
fn a_call_whose_schema_no_job_record_holds_stops_the_step_before_it_submits() {
    let mut rig = rig("stage-schema-large", Ops::TranscriptOnly, FAST, None);
    rig.stage = stage_of(&rig.valid, &rig.results, &rig.store).with_schema_limit(16);
    assert!(rig.advance(&rig.items(0, 2), 0).is_err());
    assert_eq!(rig.calls("POST"), 0);
    assert!(rig.jobs().is_empty());
}

#[test]
fn an_open_job_that_keeps_a_schema_for_each_call_is_collected() {
    let rig = rig("stage-former", Ops::TranscriptOnly, FAST, None);
    rig.batch.lock().unwrap().running_polls = 0;
    let items = rig.items(0, 3);
    let sent = schemas_of(
        &rig.executor
            .pending_calls(&items, rig.results.as_ref())
            .unwrap(),
    );
    rig.waiting(&items, 0);
    // The record as 0.4.2 wrote it: the schema under each call's key, none under the operation.
    let (mut record, generation) = rig.store.jobs().unwrap().remove(0);
    record.schemas = sent;
    rig.store.update_job(&record, generation).unwrap();
    let Step::Ready(spend) = rig.advance(&items, 10).unwrap() else {
        panic!("the job answered, the window is ready");
    };
    assert_eq!(spend.operations["transcript"].calls, 3);
    assert!(rig.store.failed_keys().unwrap().is_empty());
}
