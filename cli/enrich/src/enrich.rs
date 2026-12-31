//! The stage of an enrich pipeline: from the captured input rows of the window to the rows of each
//! output table.
//!
//! [`EnrichProducer`] is the closure the shared derived-output runner calls for each output. It reads
//! the input stream's rows as items, runs the table's operations over them with the executor
//! (model calls, result cache, rate limits, budget, breaker), builds one output row per item and
//! checks the rows against the table's declared schema. The runner then commits the tables. A stop
//! of the executor (budget, breaker, credentials, cache, cancellation) fails the stage, so nothing
//! commits and the cursor stays where it was; every paid result is already in the cache, so the next
//! run repeats the window for the price of the calls that are missing.
//!
//! The model calls take minutes, so the stage runs the executor on a thread of its own and renews the
//! lease from this one: a tick every [`TICK`] and when item completions signal progress. The stage converts
//! each batch into Arrow before releasing its input rows and model results.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, FieldRef, SchemaRef};
use arrow::json::ReaderBuilder;
use clyote_core::execution::{CODE_OUTPUT_ROWS_INVALID, DeduplicationProgress, ExecutionError};
use clyote_enrich::stats::{OperationRows, OperationRunStats};
use clyote_enrich::{
    Asked, CacheError, CacheKey, CachedResult, Checkpoint, EnrichBlock, EnrichedRow, ExecItem,
    Executor, GlobalTokens, Level, LimitReached, Model, OperationStats, OutputSpec as EnrichOutput,
    Period, ResultCache, RetryReasons, RunContext, RunOptions, RunStats, StopReason, SystemClock,
};
use clyote_runtime::derived::convert::batches_to_rows;
use clyote_runtime::derived::output::OutputSpec;
use clyote_runtime::derived::run::{OutputProducer, Relations};
use serde_json::{Map, Value};

use crate::batch::replay::ReplayModel;
use crate::batch::{BatchStage, Step, Unaccounted, Waiting};
use crate::models::ModelFactory;
use crate::notice::{self, Concern, Stop};
use crate::plans::{BATCH_ROWS, Skips, TablePlan, Window, WindowFilter, input_count, item_limit};
use crate::progress::{Overrun, Pace, Progress};
use crate::refused::{self, Failure, SharedFailure};
use crate::spend::Journal;
use clyote_core::destinations::DestinationStore;

/// How often the stage renews the lease while the model calls run.
const TICK: Duration = Duration::from_millis(50);

/// The part of the stage's time limit that the count of the calls before a run takes at most, as
/// one in this many. The count is for a notice alone, and reads the cache one entry after another
/// where the run reads it with every worker.
const COUNT_SHARE: u32 = 20;

/// What a run did, summed over its tables. The command prints it with the run's result.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Totals {
    pub provider_calls: u64,
    pub cache_hits: u64,
    pub cost_usd: f64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    /// The input rows left out by the guards, by the first guard that left each one out.
    pub skips: Skips,
    /// Rows enriched.
    pub items: u64,
    pub items_skipped_too_large: u64,
    /// Rows in which an operation failed: status `failed` or `partial`.
    pub items_failed: u64,
    /// The items with an answer refused because the server cut the text to fit its context.
    pub items_cut: u64,
    /// The retries of the model calls, by the reason of each.
    pub retries: RetryReasons,
    /// The stage sets no `model.pricing`, so `cost_usd` says nothing about what was paid.
    pub unpriced: bool,
}

impl Totals {
    fn add(&mut self, stats: &RunStats) {
        self.provider_calls += stats.provider_calls;
        self.cache_hits += stats.cache_hits;
        self.cost_usd += stats.cost_usd;
        self.input_tokens += stats.input_tokens;
        self.output_tokens += stats.output_tokens;
        self.items += stats.items_done;
        self.items_skipped_too_large += stats.items_skipped_too_large;
        self.retries.add(&stats.retry_reasons);
    }
}

/// The totals of a run, shared with the producer that fills them.
#[derive(Clone, Default)]
pub struct SharedTotals(Arc<Mutex<Totals>>);

impl SharedTotals {
    fn lock(&self) -> MutexGuard<'_, Totals> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn get(&self) -> Totals {
        *self.lock()
    }

    /// Notes that the run has no price list.
    pub fn set_unpriced(&self, unpriced: bool) {
        self.lock().unpriced = unpriced;
    }
}

/// The stats of each operation of a run, shared with the producer that fills them. The run writes
/// them to the store only after its output commit, so a run that fails leaves none.
#[derive(Clone, Default)]
pub struct SharedStats(Arc<Mutex<BTreeMap<(String, String), OperationRunStats>>>);

impl SharedStats {
    fn put(&self, stats: OperationRunStats) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert((stats.table.clone(), stats.operation.clone()), stats);
    }

    /// The stats collected so far, in table and operation order.
    pub fn all(&self) -> Vec<OperationRunStats> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }
}

/// What a batch run waits for, shared with the producer that finds it out. A run that ends with
/// this set ends `waiting_for_batch`, not failed.
#[derive(Clone, Default)]
pub struct SharedWaiting(Arc<Mutex<Option<Waiting>>>);

impl SharedWaiting {
    fn set(&self, waiting: Waiting) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(waiting);
    }

    pub fn get(&self) -> Option<Waiting> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// Why a run stopped at a token total, with how far the window had got. A run that ends with this
/// set ends `limit_reached`, not failed: it published nothing, and the next run finds what was
/// paid in the result cache.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LimitStop {
    pub reached: LimitReached,
    /// Items of the window that are done, with their results in the cache.
    pub done: u64,
    /// Items of the window that still wait for a call.
    pub remaining: u64,
}

/// The limit stop of a run, shared with the producer that finds it.
#[derive(Clone, Default)]
pub struct SharedLimit(Arc<Mutex<Option<LimitStop>>>);

impl SharedLimit {
    fn set(&self, stop: LimitStop) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(stop);
    }

    pub fn get(&self) -> Option<LimitStop> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// Reports one refusal of the stage `stage` by its registered code, and fails the stage. `path` is
/// the JSON pointer of the value the refusal is about, in the rebuilt block (`/enrich/model`) or in
/// the stage already; the log line carries it as `pointer` in the stage (`/enrich/<stage>/model`).
/// `message` says it for a reader of the source and can hold a count, so the line leaves it out, and
/// the code names the remedy in the diagnostics reference.
pub fn refuse(stage: &str, code: &'static str, path: &str, _message: &str) -> ExecutionError {
    stop_about(
        Stop::REFUSED,
        code,
        &Concern::default().pointer(&crate::validate::at_stage(stage, path)),
    )
}

/// [`refuse`] for the refusal of a row: its pointer and the column it names.
pub fn refuse_row(stage: &str, error: &crate::plans::RowError) -> ExecutionError {
    let mut concern = Concern::default().pointer(&crate::validate::at_stage(stage, &error.path));
    if let Some(column) = &error.column {
        concern = concern.column(column);
    }
    stop_about(Stop::REFUSED, error.code, &concern)
}

/// Reports rows that do not fit their table. No repeat of the run can succeed until the Pipeline
/// or its input changes, so the failure is not [`ExecutionError::Configuration`], which a
/// scheduler may retry.
fn output_invalid(concern: &Concern) -> ExecutionError {
    notice::stopped_about(Stop::REFUSED, Some(CODE_OUTPUT_ROWS_INVALID), None, concern);
    ExecutionError::OutputRowsInvalid
}

/// Reports the stop of the stage with the registered code that names it, and fails the stage.
fn stop_with_code(stop: Stop, code: &'static str) -> ExecutionError {
    stop_about(stop, code, &Concern::default())
}

/// [`stop_with_code`] with what the stop concerns.
fn stop_about(stop: Stop, code: &'static str, concern: &Concern) -> ExecutionError {
    notice::stopped_about(stop, Some(code), None, concern);
    ExecutionError::Configuration
}

/// The calls a run would make, counted before the first of them.
struct CallCount {
    /// Each table with its calls so far.
    tables: Vec<(Executor, u64)>,
    /// What those calls ask: the tables share their answers.
    asked: Asked,
    /// What is left of the time the count may take.
    left: Duration,
}

/// The result cache as the count of the calls reads it: it stops answering at `until` and at a
/// cancel, so the count ends between two reads.
struct CountingCache<'a> {
    cache: &'a dyn ResultCache,
    until: Instant,
    cancel: &'a AtomicBool,
}

impl ResultCache for CountingCache<'_> {
    fn get(&self, key: &CacheKey) -> Result<Option<CachedResult>, CacheError> {
        if self.cancel.load(Ordering::SeqCst) || Instant::now() >= self.until {
            return Err(CacheError("the count of the calls ended early".to_owned()));
        }
        self.cache.get(key)
    }

    fn put(&self, _: &CacheKey, _: &CachedResult) -> Result<(), CacheError> {
        Err(CacheError(
            "the count of the calls keeps nothing".to_owned(),
        ))
    }
}

/// The producer of the rows of each output table.
pub struct EnrichProducer {
    pub block: EnrichBlock,
    pub skip_base: std::path::PathBuf,
    pub pipeline: String,
    /// The planned operations of each table.
    pub tables: BTreeMap<String, TablePlan>,
    pub cache: Arc<dyn ResultCache>,
    pub models: Arc<ModelFactory>,
    pub totals: SharedTotals,
    /// The online invocation's spend record. Batch jobs account for their own spend.
    journal: Option<Journal<DestinationStore>>,
    /// The run these rows belong to, and where the stats of its operations are collected.
    run_id: String,
    stats: SharedStats,
    targets: BTreeMap<String, SchemaRef>,
    /// Batch mode: the step that submits and collects the jobs, and where a wait is reported.
    batch: Option<(Arc<BatchStage>, SharedWaiting)>,
    /// `--backfill`: the analysis fields to fill in. Only the rows that lack one of them are asked.
    pub backfill: Option<Vec<String>>,
    /// A person reads the run: say on standard error how far it is.
    pub progress: bool,
    /// The stage's time limit, to say before the first call that the calls cannot all be made
    /// within it. Said once, then `None`.
    pub deadline_seconds: Option<u64>,
    /// Why the run cannot commit within the stage's time limit: it is refused before the first
    /// call, where it would have one to make.
    pub too_short: Option<String>,
    /// The output tables the run has to write: fewer than the stage has where a run before it
    /// committed the first ones.
    pending: usize,
    /// The installation's total (`CLYOTE_TOKEN_LIMIT`), when one is set.
    global: Option<Arc<dyn GlobalTokens>>,
    /// Where a stop at a token total is reported.
    limit: SharedLimit,
    /// Where a stage that the model's answers stopped says why.
    failed: SharedFailure,
}

impl EnrichProducer {
    pub fn new(
        block: EnrichBlock,
        pipeline: String,
        tables: BTreeMap<String, TablePlan>,
        cache: Arc<dyn ResultCache>,
        models: Arc<ModelFactory>,
        totals: SharedTotals,
    ) -> Self {
        Self {
            pending: block.outputs.len(),
            block,
            skip_base: std::path::PathBuf::from("."),
            pipeline,
            tables,
            cache,
            models,
            totals,
            journal: None,
            run_id: String::new(),
            stats: SharedStats::default(),
            targets: BTreeMap::new(),
            batch: None,
            backfill: None,
            progress: false,
            deadline_seconds: None,
            too_short: None,
            global: None,
            limit: SharedLimit::default(),
            failed: SharedFailure::default(),
        }
    }

    /// Reports why the model's answers stopped the stage in `failed`.
    #[must_use]
    pub(crate) fn with_failure(mut self, failed: SharedFailure) -> Self {
        self.failed = failed;
        self
    }

    /// Counts every call against the installation's total, and reports a stop at any total in
    /// `limit`.
    #[must_use]
    pub fn with_limits(
        mut self,
        global: Option<Arc<dyn GlobalTokens>>,
        limit: SharedLimit,
    ) -> Self {
        self.global = global;
        self.limit = limit;
        self
    }

    /// Runs in batch mode: the window waits for its jobs, and commits when they have answered.
    #[must_use]
    pub fn with_batch(mut self, stage: Arc<BatchStage>, waiting: SharedWaiting) -> Self {
        self.batch = Some((stage, waiting));
        self
    }

    /// Collects the stats of each operation into `stats`, as the stats of the run `run_id`.
    #[must_use]
    pub fn with_stats(mut self, run_id: impl Into<String>, stats: SharedStats) -> Self {
        self.run_id = run_id.into();
        self.stats = stats;
        self
    }

    #[must_use]
    pub(crate) fn with_spend(mut self, journal: Journal<DestinationStore>) -> Self {
        self.journal = Some(journal);
        self
    }

    /// Refuses the run where it cannot commit within the stage's time limit: a call made then is
    /// paid for nothing.
    fn check_time_limit(&self) -> Result<(), ExecutionError> {
        let Some(why) = &self.too_short else {
            return Ok(());
        };
        self.failed
            .set(Failure::time_limit_too_short(&self.pipeline, why));
        Err(refuse(
            &self.pipeline,
            "ENR-FIELD-INVALID",
            "/enrich/limits/deadline_seconds",
            "The time limit of the stage is too short for a run to commit.",
        ))
    }

    fn table<'a>(
        &'a self,
        table: &str,
    ) -> Result<(&'a EnrichOutput, &'a TablePlan, &'a SchemaRef), ExecutionError> {
        let output = self.block.outputs.iter().find(|o| o.table == table);
        match (output, self.tables.get(table), self.targets.get(table)) {
            (Some(output), Some(plan), Some(target)) => Ok((output, plan, target)),
            _ => Err(output_invalid(&Concern::default().pointer(
                &crate::validate::at_stage(&self.pipeline, &format!("/enrich/outputs/{table}")),
            ))),
        }
    }

    /// Produces one table as Arrow batches, releasing the working items and rows after each batch.
    fn run_table(
        &mut self,
        relations: &Relations,
        spec: &OutputSpec,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<Vec<RecordBatch>, ExecutionError> {
        let table = spec.table.clone();
        let deadline_seconds = self.deadline_seconds.take();
        let (output, plan, target) = self.table(&table)?;
        let batches = relations
            .get(&self.block.stream)
            .map_or(&[][..], Vec::as_slice);
        let has_status = batches.first().is_some_and(|batch| {
            batch
                .schema()
                .column_with_name(&self.block.audio.status)
                .is_some()
        });
        let count = input_count(batches);
        let limit = item_limit(&self.block);
        if count > limit {
            return Err(stop_about(
                Stop::REFUSED,
                "ENR-ITEM-LIMIT",
                &Concern::default()
                    .pointer(&format!(
                        "{}/limits/max_items_per_run",
                        crate::limits::stage_pointer(&self.pipeline)
                    ))
                    .counts(count, limit),
            ));
        }
        if count == 0 {
            return Ok(Vec::new());
        }
        let filter = WindowFilter::new(
            &self.block,
            output,
            has_status,
            relations,
            &self.skip_base,
            chrono::Utc::now(),
        )
        .map_err(|error| refuse_row(&self.pipeline, &error))?;
        let chunks = || {
            batches
                .iter()
                .flat_map(|batch| {
                    (0..batch.num_rows())
                        .step_by(BATCH_ROWS)
                        .map(|start| batch.slice(start, BATCH_ROWS.min(batch.num_rows() - start)))
                })
                .map(|batch| {
                    filter
                        .read(batches_to_rows(&[batch])?)
                        .map_err(|error| refuse_row(&self.pipeline, &error))
                })
        };
        let at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let mut options = RunOptions::new(self.pipeline.clone(), at.clone());
        options.limit_pointer = crate::limits::stage_pointer(&self.pipeline);
        options.prior_run_calls = self.totals.get().provider_calls;
        if let Some(journal) = &self.journal
            && let Some(budget) = self.block.budget.as_ref()
            && budget.max_tokens.is_some()
        {
            let period = budget.period;
            options.period_tokens = supervise(progress, |_, _| {
                journal
                    .spent_in(period)
                    .map(|(_, tokens)| tokens)
                    .map_err(|error| stopped(&StopReason::Spend(error)))
            })?;
        }
        options.global.clone_from(&self.global);
        options.backfill = self.backfill.clone();
        let executor = Executor::new(&self.block, &table, plan.operations.clone(), options)
            .map_err(|_| {
                notice::stopped(Stop::INPUT_FAILED, None, Some("plan"));
                ExecutionError::Configuration
            })?;
        let mut batch_items = Vec::new();
        let mut unaccounted = Unaccounted::default();
        let models: Arc<ModelFactory> = match &self.batch {
            None => Arc::clone(&self.models),
            Some((stage, waiting)) => {
                // Batch submission identifies outstanding jobs across the whole window.
                let step = supervise(progress, |cancel, _| {
                    for window in chunks() {
                        let window = window?;
                        self.totals.lock().skips.add(&window.skipped);
                        batch_items.extend(self.backfill_items(&executor, window.items)?);
                    }
                    if batch_items.is_empty() {
                        return Ok(Step::Ready(Unaccounted::default()));
                    }
                    self.check_time_limit()?;
                    let mut inner = SupervisedProgress(cancel);
                    stage
                        .advance(
                            &table,
                            &executor,
                            &batch_items,
                            chrono::Utc::now(),
                            &mut inner,
                        )
                        .map_err(|error| match stage.take_limit() {
                            Some(reached) => {
                                let done = self.items_answered(&executor, &batch_items);
                                let total = batch_items.len() as u64;
                                self.limit_reached(&reached, done, total.saturating_sub(done))
                            }
                            None => {
                                if let Some(message) = stage.take_unread() {
                                    self.failed.set(Failure {
                                        code: "ENR-RESULT-CACHE-FAILED",
                                        message,
                                    });
                                }
                                error
                            }
                        })
                })?;
                match step {
                    Step::Waiting(found) => {
                        waiting.set(found);
                        return Err(ExecutionError::Configuration);
                    }
                    Step::Ready(spend) => unaccounted = spend,
                }
                let store = Arc::clone(stage.store());
                Arc::new(move || Box::new(ReplayModel::new(Arc::clone(&store))) as Box<dyn Model>)
            }
        };
        let mut batch_items = batch_items.into_iter();
        let output_batches = supervise(progress, |cancel, sender| {
            let mut window_items = 0u64;
            if self.batch.is_none() {
                // Validate the entire input before the first charge, without retaining it, and
                // count the items the window will ask about.
                let pace = deadline_seconds.map(|seconds| Pace {
                    tables: self.pending,
                    ..Pace::of(&self.block, seconds)
                });
                let mut counted = pace.map(|pace| self.calls_to_count(count, pace));
                for window in chunks() {
                    if cancel.load(Ordering::SeqCst) {
                        return Err(ExecutionError::Cancelled);
                    }
                    let items = window?.items;
                    if let Some(count) = &mut counted
                        && self.count_calls(count, &items, cancel).is_err()
                    {
                        counted = None;
                    }
                    window_items += self.backfill_items(&executor, items)?.len() as u64;
                }
                if window_items > 0 {
                    self.check_time_limit()?;
                }
                let calls: Vec<u64> = counted
                    .iter()
                    .flat_map(|count| &count.tables)
                    .map(|(_, calls)| *calls)
                    .collect();
                if let Some(overrun) = pace.and_then(|pace| Overrun::of(pace, &calls)) {
                    eprintln!(
                        "Notice: {} {}",
                        overrun.least_time(),
                        overrun.said(&self.pipeline)
                    );
                }
            }
            let clock = SystemClock::new();
            let make = || (*models)();
            let context = RunContext {
                make_model: &make,
                cache: self.cache.as_ref(),
                clock: &clock,
                spend: self
                    .journal
                    .as_ref()
                    .map(|journal| journal as &dyn clyote_enrich::SpendRecorder),
                cancel,
            };
            let mut executor_session = executor.session(&context);
            let replay_chunks = std::iter::from_fn(|| {
                let items: Vec<_> = batch_items.by_ref().take(BATCH_ROWS).collect();
                (!items.is_empty()).then_some(Ok(Window {
                    items,
                    skipped: Skips::default(),
                }))
            });
            let online_chunks = self.batch.is_none().then(chunks).into_iter().flatten();
            let mut batches = Vec::new();
            let mut stats = BTreeMap::<String, OperationStats>::new();
            let mut counts: Vec<_> = output
                .operations
                .iter()
                .map(|_| OperationRows::default())
                .collect();
            let mut visited = false;
            let mut all_retryable = true;
            let mut answered = false;
            let mut failed_rows = 0u64;
            let mut codes = BTreeSet::new();
            let mut messages = BTreeSet::new();
            let mut done_items = 0u64;
            let mut progress = self.progress.then(|| {
                Progress::new(
                    &table,
                    window_items,
                    self.block.rate.requests_per_minute,
                    self.block.rate.tokens_per_minute,
                    Instant::now(),
                )
            });
            for window in replay_chunks.chain(online_chunks) {
                let Window { items, skipped } = window?;
                self.totals.lock().skips.add(&skipped);
                let items = if self.batch.is_none() {
                    self.backfill_items(&executor, items)?
                } else {
                    items
                };
                if items.is_empty() {
                    continue;
                }
                visited = true;
                let calls_before = self.totals.get().provider_calls;
                let outcome = executor_session.run(&items, &mut |at: &Checkpoint| {
                    let _ = sender.try_send(());
                    if let Some(line) = progress.as_mut().and_then(|progress| {
                        progress.line(
                            done_items + at.items_done,
                            calls_before + at.provider_calls,
                            at,
                            Instant::now(),
                        )
                    }) {
                        eprintln!("{line}");
                    }
                    Ok(())
                });
                self.totals.lock().add(&outcome.stats);
                done_items += outcome.rows.len() as u64;
                if let Some(stop) = outcome.stop {
                    if let StopReason::TokenLimit(reached) = &stop {
                        return Err(self.limit_reached(
                            reached,
                            done_items,
                            window_items.saturating_sub(done_items),
                        ));
                    }
                    if let Some(found) = Failure::of_stop(&stop, &self.block.model) {
                        self.failed.set(found);
                    }
                    return Err(stopped(&stop));
                }
                let mut broken = 0u64;
                let mut cut = 0u64;
                for row in &outcome.rows {
                    answered |= matches!(row.status(), "succeeded" | "partial");
                    failed_rows += u64::from(row.status() == "failed");
                    broken += u64::from(matches!(row.status(), "failed" | "partial"));
                    let found = error_codes(row);
                    cut += u64::from(found.iter().any(|code| code == refused::CONTEXT_EXCEEDED));
                    if row.status() == "failed" {
                        codes.extend(found);
                        messages.extend(error_messages(row));
                    }
                }
                self.totals.lock().items_failed += broken;
                self.totals.lock().items_cut += cut;
                all_retryable &= outcome
                    .rows
                    .iter()
                    .all(|row| row.status() == "failed" && retryable_errors(row) == Some(true));
                for (name, batch) in outcome.operations {
                    let paid = stats.entry(name).or_default();
                    paid.provider_calls += batch.provider_calls;
                    paid.cache_hits += batch.cache_hits;
                    paid.cost_usd += batch.cost_usd;
                    paid.input_tokens += batch.input_tokens;
                    paid.output_tokens += batch.output_tokens;
                }
                for (counts, operation) in counts.iter_mut().zip(&output.operations) {
                    counts.add(operation, &outcome.rows);
                }
                let rows = output_rows(target, &items, &outcome.rows).ok_or_else(|| {
                    notice::stopped(Stop::INPUT_FAILED, None, Some("output_rows"));
                    ExecutionError::Configuration
                })?;
                batches.extend(to_batches(&self.pipeline, target, &table, &rows)?);
            }
            if visited && all_retryable {
                if codes.iter().eq(["unreachable"]) {
                    self.failed.set(Failure::unreachable(&self.block.model));
                    return Err(refuse(
                        &self.pipeline,
                        "ENR-MODEL-UNREACHABLE",
                        &format!("/enrich/outputs/{table}"),
                        "Nothing answers at the model's address, so the run committed nothing. The paid results are cached.",
                    ));
                }
                return Err(refuse(
                    &self.pipeline,
                    "ENR-CIRCUIT-OPEN",
                    &format!("/enrich/outputs/{table}"),
                    "Every row of the window failed on a retryable error, so the run committed nothing. The paid results are cached.",
                ));
            }
            // Rows that are all empty would take the place of what the table holds.
            if failed_rows > 0 && !answered {
                // A batch failure is recorded, and no window would ask for it again.
                if let Some((stage, _)) = &self.batch {
                    stage.forget_failures()?;
                }
                self.failed
                    .set(Failure::of_rows(&table, failed_rows, &codes, &messages));
                return Err(refuse(
                    &self.pipeline,
                    "ENR-ROWS-ALL-FAILED",
                    &format!("/enrich/outputs/{table}"),
                    "Every row that was asked failed, so the run committed nothing. The paid results are cached.",
                ));
            }
            adopt_batch_spend(&mut self.totals.lock(), &mut stats, &unaccounted);
            if visited {
                for (operation, counts) in output.operations.iter().zip(counts) {
                    let paid = stats.get(&operation.name).copied().unwrap_or_default();
                    let model = operation.model_name(&self.block.model).to_owned();
                    self.stats.put(OperationRunStats {
                        model: Some(model),
                        ..OperationRunStats::of_batches(
                            &table,
                            operation,
                            &self.run_id,
                            &at,
                            &paid,
                            counts,
                        )
                    });
                }
            }
            Ok(batches)
        })?;
        if let Some((stage, _)) = &self.batch {
            stage.mark_accounted(&unaccounted.jobs)?;
        }
        Ok(output_batches)
    }

    /// The count of the calls over the `rows` of the input, still to be made; over no table where
    /// the calls cannot be too many for the time limit.
    fn calls_to_count(&self, rows: u64, pace: Pace) -> CallCount {
        CallCount {
            tables: self.tables_to_count(rows, pace),
            asked: Asked::default(),
            left: Duration::from_secs(pace.deadline_seconds) / COUNT_SHARE,
        }
    }

    /// An executor for each table the run writes, to count its calls over the rows of the input
    /// before the first of them; none where they cannot be too many for the time limit.
    fn tables_to_count(&self, rows: u64, pace: Pace) -> Vec<(Executor, u64)> {
        let tables: Vec<(&str, &TablePlan)> = self
            .block
            .outputs
            .iter()
            .filter(|output| self.targets.contains_key(&output.table))
            .filter_map(|output| Some((output.table.as_str(), self.tables.get(&output.table)?)))
            .collect();
        // At most one call a row and operation, with nothing in the cache. And with no cap: fewer
        // calls of one table leave more of the cap to the next, which can only make the time longer.
        let most: Vec<u64> = tables
            .iter()
            .map(|(_, plan)| rows.saturating_mul(plan.operations.len() as u64))
            .collect();
        let uncapped = Pace {
            max_calls_per_run: None,
            ..pace
        };
        if Overrun::of(uncapped, &most).is_none() {
            return Vec::new();
        }
        tables
            .into_iter()
            .filter_map(|(table, plan)| {
                let mut options = RunOptions::new(self.pipeline.clone(), "1970-01-01T00:00:00Z");
                options.backfill.clone_from(&self.backfill);
                let executor =
                    Executor::new(&self.block, table, plan.operations.clone(), options).ok()?;
                Some((executor, 0))
            })
            .collect()
    }

    /// Adds to each table of `count` the calls it would make over `items`, less what the cache
    /// holds and what an earlier call of the run asks. This is for a notice alone, so it fails, and
    /// the run goes on without it, when its share of the time limit is used, when the run is
    /// cancelled and when the cache does not answer: the run meets the cause itself.
    fn count_calls(
        &self,
        count: &mut CallCount,
        items: &[ExecItem],
        cancel: &AtomicBool,
    ) -> Result<(), CacheError> {
        let started = Instant::now();
        let cache = CountingCache {
            cache: self.cache.as_ref(),
            until: started + count.left,
            cancel,
        };
        for (executor, calls) in &mut count.tables {
            let visited = match &self.backfill {
                None => None,
                Some(_) => {
                    let needed = executor.backfill_visits(items, &cache)?;
                    let needed = items.iter().zip(needed).filter(|(_, needed)| *needed);
                    Some(needed.map(|(item, _)| item.clone()).collect::<Vec<_>>())
                }
            };
            let items = visited.as_deref().unwrap_or(items);
            let estimate = executor.estimate_among(items, &cache, None, &mut count.asked)?;
            *calls = calls.saturating_add(estimate.distinct_calls());
        }
        count.left = count.left.saturating_sub(started.elapsed());
        Ok(())
    }

    /// Records the stop at a token total and prints it. Nothing of the window is published: the
    /// run fails before any output run starts, and what was paid is in the result cache.
    fn limit_reached(&self, reached: &LimitReached, done: u64, remaining: u64) -> ExecutionError {
        self.limit.set(LimitStop {
            reached: reached.clone(),
            done,
            remaining,
        });
        stop_about(
            Stop::TOKEN_LIMIT,
            "ENR-TOKEN-LIMIT-REACHED",
            &Concern::default()
                .pointer(&reached.pointer)
                .counts(reached.used, reached.limit)
                .needed(reached.needed),
        )
    }

    /// How many of `items` need no call: every answer they need is in the cache.
    fn items_answered(&self, executor: &Executor, items: &[ExecItem]) -> u64 {
        items
            .iter()
            .filter(|item| {
                executor
                    .pending_calls(std::slice::from_ref(*item), self.cache.as_ref())
                    .is_ok_and(|calls| calls.is_empty())
            })
            .count() as u64
    }

    /// The rows a backfill visits (see [`Executor::backfill_visits`]).
    fn backfill_items(
        &self,
        executor: &Executor,
        mut items: Vec<ExecItem>,
    ) -> Result<Vec<ExecItem>, ExecutionError> {
        if self.backfill.is_some() {
            let needed = executor
                .backfill_visits(&items, self.cache.as_ref())
                .map_err(|_| {
                    notice::stopped(Stop::INPUT_FAILED, None, Some("backfill"));
                    ExecutionError::Sink
                })?;
            let mut needed = needed.into_iter();
            items.retain(|_| needed.next() == Some(true));
        }
        Ok(items)
    }
}

/// Runs `work` on a worker thread while renewing the run lease every [`TICK`] on this thread.
/// When `progress.checkpoint()` fails, `cancel` is set so the worker stops at its next check.
fn supervise<T: Send>(
    progress: &mut dyn DeduplicationProgress,
    work: impl FnOnce(&AtomicBool, mpsc::SyncSender<()>) -> Result<T, ExecutionError> + Send,
) -> Result<T, ExecutionError> {
    let cancel = AtomicBool::new(false);
    let (sender, receiver) = mpsc::sync_channel::<()>(1);
    let mut interrupted = None;
    let outcome = std::thread::scope(|scope| {
        let cancel = &cancel;
        // The sender moves into the worker: when the worker ends, or panics, the channel closes
        // and the loop below ends with it.
        let worker = scope.spawn(move || work(cancel, sender));
        loop {
            match receiver.recv_timeout(TICK) {
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Ok(()) | Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
            if interrupted.is_none()
                && let Err(error) = progress.checkpoint()
            {
                if matches!(error, ExecutionError::Deadline) {
                    notice::out_of_time();
                }
                interrupted = Some(error);
                cancel.store(true, Ordering::SeqCst);
            }
        }
        worker.join()
    });
    let outcome = outcome.map_err(|_| {
        notice::stopped(Stop::WORKER_PANIC, None, Some("model_workers"));
        ExecutionError::Configuration
    })?;
    match interrupted {
        Some(error) => Err(error),
        None => outcome,
    }
}

/// Progress adapter passed to [`BatchStage::advance`] inside [`supervise`]: the supervisor thread
/// renews the real lease, while this adapter surfaces cancellation/lease loss to the batch loop.
struct SupervisedProgress<'a>(&'a AtomicBool);

impl DeduplicationProgress for SupervisedProgress<'_> {
    fn checkpoint(&mut self) -> Result<(), ExecutionError> {
        if self.0.load(Ordering::SeqCst) {
            Err(ExecutionError::Cancelled)
        } else {
            Ok(())
        }
    }

    fn bound_write_timeout(&mut self, requested: Duration) -> Result<Duration, ExecutionError> {
        Ok(requested)
    }
}

impl OutputProducer for EnrichProducer {
    fn prepare(&mut self, outputs: &[OutputSpec]) -> Result<(), ExecutionError> {
        self.targets.clear();
        for output in outputs {
            let target =
                clyote_formats::declared_table_schema(&output.schema, false).inspect_err(|_| {
                    notice::stopped(Stop::REFUSED, None, Some("output_schema"));
                })?;
            self.targets.insert(output.table.clone(), target);
        }
        Ok(())
    }

    /// A run after one that ended between two output commits writes the other tables only, so it
    /// holds back the time of those. One table alone is asked about only where the limit is short.
    fn count_pending(
        &mut self,
        pending: &mut dyn FnMut() -> Result<usize, ExecutionError>,
    ) -> Result<(), ExecutionError> {
        let Some(deadline_seconds) = self.deadline_seconds else {
            return Ok(());
        };
        if self.too_short.is_some() || self.targets.len() > 1 {
            self.pending = pending()?;
            self.too_short =
                clyote_runtime::limits::time_limit_too_short(deadline_seconds, self.pending);
        }
        Ok(())
    }

    fn produce(
        &mut self,
        relations: &Relations,
        output: &OutputSpec,
        _budget: Duration,
    ) -> Result<Vec<RecordBatch>, ExecutionError> {
        self.run_table(relations, output, &mut Unsupervised)
    }

    fn produce_supervised(
        &mut self,
        relations: &Relations,
        output: &OutputSpec,
        _budget: Duration,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<Vec<RecordBatch>, ExecutionError> {
        self.run_table(relations, output, progress)
            .inspect_err(|error| {
                if matches!(error, ExecutionError::Deadline) {
                    // The limit can end while the last request is at the model: no work is left
                    // for the executor to cancel, so no stop was reported.
                    if notice::first_stop().is_none() {
                        notice::stopped(Stop::DEADLINE, Some("CLY-EXECUTION-DEADLINE"), None);
                    }
                    self.failed.set(Failure::out_of_time(&self.pipeline));
                }
            })
    }
}

/// Counts what the collected jobs of a window paid as the spend of this run: the answers are
/// cache hits of the executor, and were paid when their jobs were collected.
fn adopt_batch_spend(
    run: &mut Totals,
    operations: &mut BTreeMap<String, OperationStats>,
    spend: &Unaccounted,
) {
    for (operation, paid) in &spend.operations {
        let stats = operations.entry(operation.clone()).or_default();
        stats.provider_calls += paid.calls;
        stats.cost_usd += paid.cost_usd;
        stats.input_tokens += paid.input_tokens;
        stats.output_tokens += paid.output_tokens;
        stats.cache_hits = stats.cache_hits.saturating_sub(paid.calls);
        run.provider_calls += paid.calls;
        run.cost_usd += paid.cost_usd;
        run.input_tokens += paid.input_tokens;
        run.output_tokens += paid.output_tokens;
        run.cache_hits = run.cache_hits.saturating_sub(paid.calls);
    }
}

/// A stage run with no lease to renew.
struct Unsupervised;

impl DeduplicationProgress for Unsupervised {
    fn checkpoint(&mut self) -> Result<(), ExecutionError> {
        Ok(())
    }

    fn bound_write_timeout(&mut self, requested: Duration) -> Result<Duration, ExecutionError> {
        Ok(requested)
    }
}

/// The failure of a stage the executor stopped, with its registered code reported.
pub(crate) fn stopped(stop: &StopReason) -> ExecutionError {
    let reason = Stop::of(stop);
    match stop {
        StopReason::Cancelled => {
            notice::stopped(reason, None, None);
            ExecutionError::Cancelled
        }
        // The run stopped before the next call would pass the calls one run may make, and committed
        // nothing. The paid results are cached: the next run makes only the calls that are missing.
        StopReason::CallsExhausted(cap) => stop_about(
            reason,
            "ENR-BUDGET-EXHAUSTED",
            &Concern::default().limit(*cap),
        ),
        StopReason::TokenLimit(reached) => stop_about(
            reason,
            "ENR-TOKEN-LIMIT-REACHED",
            &Concern::default()
                .pointer(&reached.pointer)
                .counts(reached.used, reached.limit)
                .needed(reached.needed),
        ),
        // No model call was made, and nothing of the window is published.
        StopReason::Ledger(_) => stop_with_code(reason, "ENR-TOKEN-LEDGER-UNREACHABLE"),
        // The model failed too many calls in a row. The paid results are cached.
        StopReason::CircuitOpen => stop_with_code(reason, "ENR-CIRCUIT-OPEN"),
        StopReason::Unreachable => stop_with_code(reason, "ENR-MODEL-UNREACHABLE"),
        StopReason::Auth => stop_with_code(reason, "ENR-MODEL-AUTH-FAILED"),
        StopReason::KeyUnreadable => stop_with_code(reason, "CLY-SECRET-BACKEND-UNAVAILABLE"),
        StopReason::ModelNotFound(_) => stop_with_code(reason, "ENR-MODEL-NOT-FOUND"),
        StopReason::RequestRejected(_) => stop_with_code(reason, "ENR-MODEL-REQUEST-REFUSED"),
        // The run never pays for a result it cannot keep.
        StopReason::Cache(_) => stop_with_code(reason, "ENR-RESULT-CACHE-FAILED"),
        StopReason::Spend(_) => stop_with_code(reason, "ENR-SPEND-STORE-FAILED"),
        StopReason::Checkpoint(_) => {
            notice::stopped(reason, None, Some("checkpoint"));
            ExecutionError::Sink
        }
    }
}

/// The sentence a stop at a total prints and the result carries. `progress` is the items done and
/// the items that remain, when the run knows them.
pub fn limit_message(
    reached: &LimitReached,
    progress: Option<(u64, u64)>,
    today: chrono::NaiveDate,
) -> String {
    let (period_name, until) = match reached.period {
        Some(Period::Day) => (
            " today",
            today.succ_opt().map(|date| format!(" or wait for {date}")),
        ),
        Some(Period::Month) => (
            " this month",
            first_of_next_month(today).map(|date| format!(" or wait for {date}")),
        ),
        None => ("", None),
    };
    let raise = match reached.level {
        Level::Pipeline => format!("Raise {}", reached.key),
        Level::Global => format!("Raise CLYOTE_TOKEN_LIMIT (ledger {})", reached.ledger),
    };
    let mut text = format!(
        "{} of {} tokens used{period_name}; the next call needs about {}. {raise}{}.",
        grouped(reached.used),
        grouped(reached.limit),
        grouped(reached.needed),
        until.unwrap_or_default(),
    );
    if let Some((done, remaining)) = progress {
        text.push_str(&format!(
            " Nothing of this window is published yet: {done} item(s) are done and cached, {remaining} remain. The next run reuses them at no cost."
        ));
    }
    text
}

fn first_of_next_month(today: chrono::NaiveDate) -> Option<chrono::NaiveDate> {
    use chrono::Datelike;
    let (year, month) = if today.month() == 12 {
        (today.year() + 1, 1)
    } else {
        (today.year(), today.month() + 1)
    };
    chrono::NaiveDate::from_ymd_opt(year, month, 1)
}

/// `4980000` as `4,980,000`.
fn grouped(value: u64) -> String {
    let digits = value.to_string();
    let mut out = String::new();
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

/// The errors recorded on `row`; `None` when the list does not read.
fn recorded_errors(row: &EnrichedRow) -> Option<Vec<Value>> {
    let text = row.columns.get("_clyote_enrich_errors_json")?.as_str()?;
    serde_json::from_str(text).ok()
}

/// Whether every error recorded on `row` is retryable. `None` when the list does not read.
fn retryable_errors(row: &EnrichedRow) -> Option<bool> {
    let errors = recorded_errors(row)?;
    Some(
        !errors.is_empty()
            && errors
                .iter()
                .all(|error| error["retryable"].as_bool() == Some(true)),
    )
}

/// The codes of the errors recorded on `row`; none when the list does not read.
fn error_codes(row: &EnrichedRow) -> Vec<String> {
    recorded_errors(row)
        .unwrap_or_default()
        .iter()
        .filter_map(|error| error["code"].as_str().map(str::to_owned))
        .collect()
}

/// What the errors recorded on `row` say, for those that say something.
fn error_messages(row: &EnrichedRow) -> Vec<String> {
    recorded_errors(row)
        .unwrap_or_default()
        .iter()
        .filter_map(|error| error["message"].as_str().map(str::to_owned))
        .collect()
}

/// One output row per enriched row: each declared column from the enrichment when it holds it,
/// otherwise from the input row, otherwise absent (a null cell). `rows` are in the order of
/// `items`, one each, and are joined by that order: two items can have the same key, as two versions
/// of one row do. `None` when `rows` are not that.
fn output_rows(
    target: &SchemaRef,
    items: &[clyote_enrich::ExecItem],
    rows: &[EnrichedRow],
) -> Option<Vec<Value>> {
    if items.len() != rows.len()
        || items
            .iter()
            .zip(rows)
            .any(|(item, row)| item.key != row.key)
    {
        return None;
    }
    let rows = items.iter().zip(rows).map(|(item, row)| {
        let mut out = Map::new();
        for field in target.fields() {
            let name = field.name();
            let value = row
                .columns
                .get(name)
                .or_else(|| item.columns.get(name))
                .cloned();
            if let Some(value) = value.filter(|value| !value.is_null()) {
                out.insert(name.clone(), value);
            }
        }
        Value::Object(out)
    });
    Some(rows.collect())
}

/// The first column of `target` that `rows` do not fit, and the type of the value that does not.
/// Looked for only after the rows were refused as a whole. A required column that holds nothing
/// is found as `null`. The value itself is never returned.
fn unfit_column(target: &SchemaRef, rows: &[Value]) -> Option<(FieldRef, &'static str)> {
    target.fields().iter().find_map(|field| {
        let alone = std::sync::Arc::new(arrow::datatypes::Schema::new(vec![field.clone()]));
        let fits = |row: &Value| {
            let Ok(mut text) = serde_json::to_vec(row) else {
                return false;
            };
            text.push(b'\n');
            ReaderBuilder::new(alone.clone())
                .build(std::io::Cursor::new(text))
                .is_ok_and(|mut reader| reader.all(|batch| batch.is_ok()))
        };
        let row = rows.iter().find(|row| !fits(row))?;
        Some((field.clone(), json_type(&row[field.name().as_str()])))
    })
}

/// The JSON Schema type of `value`.
fn json_type(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(number) if number.is_i64() || number.is_u64() => "integer",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// The type a table schema declares for a column of this Arrow type, in the words of the schema.
fn declared_type(data_type: &DataType) -> &'static str {
    match data_type {
        DataType::Boolean => "boolean",
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => "integer",
        DataType::Float16 | DataType::Float32 | DataType::Float64 => "number",
        DataType::Decimal128(..) | DataType::Decimal256(..) => "number",
        DataType::Date32 | DataType::Date64 => "date",
        DataType::Timestamp(..) => "date-time",
        DataType::List(_) | DataType::LargeList(_) => "array",
        DataType::Struct(_) | DataType::Map(..) => "object",
        _ => "string",
    }
}

/// The rows as Arrow batches typed by the table's declared schema. A row that does not fit it (a
/// value of another type, or a required column that holds nothing) refuses the stage, naming the
/// column, the type it declares and the type found.
fn to_batches(
    stage: &str,
    target: &SchemaRef,
    table: &str,
    rows: &[Value],
) -> Result<Vec<RecordBatch>, ExecutionError> {
    let invalid = |unfit: Option<(FieldRef, &'static str)>| {
        let mut path = format!("/output/stream_schemas/{table}");
        if let Some((field, _)) = &unfit {
            path.push_str("/properties/");
            path.push_str(&field.name().replace('~', "~0").replace('/', "~1"));
        }
        let mut concern = Concern::default().pointer(&crate::validate::at_stage(stage, &path));
        if let Some((field, found)) = &unfit {
            concern = concern
                .column(field.name())
                .types(declared_type(field.data_type()), found);
        }
        output_invalid(&concern)
    };
    // The rows go through their JSON text, not through serde: a number of the workspace's JSON values
    // is not a primitive to a serializer.
    let mut text = Vec::new();
    for row in rows {
        serde_json::to_writer(&mut text, row).map_err(|_| invalid(None))?;
        text.push(b'\n');
    }
    let reader = ReaderBuilder::new(target.clone())
        .with_batch_size(BATCH_ROWS)
        .build(std::io::Cursor::new(&text))
        .map_err(|_| invalid(None))?;
    let mut batches = Vec::new();
    for batch in reader {
        batches.push(batch.map_err(|_| invalid(unfit_column(target, rows)))?);
    }
    Ok(batches)
}

#[cfg(test)]
#[path = "../tests/unit/enrich/tests.rs"]
mod tests;
