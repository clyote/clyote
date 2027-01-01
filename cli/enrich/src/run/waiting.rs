//! Operations that wait for a taxonomy, and the rows a stage wrote without them.
//!
//! A stage none of whose operations can run reads nothing and keeps its cursor. A stage with some
//! operations ready and some waiting writes its rows with the waiting columns empty and moves its
//! cursor. Before that commit it records, in its destination's control store, which operations wait
//! and where its input stood. The first run that finds one of them ready reads the input from there
//! again, under the run's usual limits, and takes the operation out of the record once it has
//! committed. A crash on either side costs at most one more read, whose cached results are not paid
//! for again.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use arrow::array::RecordBatch;
use clyote_core::ValidatedConfiguration;
use clyote_core::commit::{CommitControlPort, TerminalStatus};
use clyote_core::destinations::DestinationStore;
use clyote_core::execution::{ExecutionError, Limits, NeverCancelled, SystemClock};
use clyote_core::product::binary::CLI;
use clyote_enrich::Source;
use clyote_runtime::composition;
use clyote_runtime::derived::Block;
use clyote_runtime::derived::output::{OUTPUT_ID_JOINER, OutputSpec, output_configurations};
use clyote_runtime::derived::publication::{ProductionPublication, output_runner_shared};
use clyote_runtime::derived::run::{NoHttp, OutputProducer, Relations, Stage, run_derived};
use clyote_runtime::result::Console;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::plan::Overlay;
use crate::plans::{TablePlan, input_count};
use crate::store::{ProcessStores, ResultStore};
use crate::validate::Valid;

/// The memory the count of the input may buffer: the run's own budget for a stage.
const COUNT_MEMORY_BYTES: u64 = 1 << 30;
const TIMEOUT: Duration = Duration::from_secs(10);
/// How often a write of the record is tried while another writer gets there first.
const WRITE_ATTEMPTS: u32 = 5;

/// The record's object, as the engine names it.
pub(crate) fn path(stage: &str) -> String {
    format!("enrich/{stage}/waiting.json")
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Record {
    /// `<table>.<operation>` of each operation that left rows empty.
    pub operations: BTreeSet<String>,
    /// The input's cursor states before the first of those rows, by stream key. Empty: the start.
    pub from: BTreeMap<String, Value>,
}

impl Record {
    fn to_text(&self) -> String {
        json!({"operations": self.operations, "from": self.from}).to_string()
    }

    /// A record that cannot be read says to read the whole input again: that is never wrong.
    fn from_text(text: &str) -> Self {
        let value: Value = serde_json::from_str(text).unwrap_or(Value::Null);
        let operations = value["operations"]
            .as_array()
            .map(|names| {
                names
                    .iter()
                    .filter_map(|name| name.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_else(|| BTreeSet::from([String::new()]));
        let from = value["from"]
            .as_object()
            .map(|states| states.clone().into_iter().collect())
            .unwrap_or_default();
        Self { operations, from }
    }
}

/// The record of `stage` and the generation it was read at. A stage with no record has an empty one.
pub(crate) fn read<C: CommitControlPort>(
    store: &ResultStore<C>,
    stage: &str,
) -> Result<(Record, Option<u64>), String> {
    Ok(match store.read_versioned(&path(stage))? {
        Some((text, generation)) => (Record::from_text(&text), Some(generation)),
        None => (Record::default(), None),
    })
}

/// Adds `operations` to the record, before the run that writes their rows empty. A record that
/// holds operations keeps where it began; `from` starts a new one. Every call writes, so that a run
/// that is catching up sees that another one has begun. Returns what is stored and its generation.
pub(crate) fn mark<C: CommitControlPort>(
    store: &ResultStore<C>,
    stage: &str,
    operations: &BTreeSet<String>,
    from: &BTreeMap<String, Value>,
) -> Result<(Record, u64), String> {
    for _ in 0..WRITE_ATTEMPTS {
        let (mut record, generation) = read(store, stage)?;
        if record.operations.is_empty() {
            record.from.clone_from(from);
        }
        record.operations.extend(operations.iter().cloned());
        if let Some(written) = store.swap_object(&path(stage), generation, &record.to_text())? {
            return Ok((record, written));
        }
    }
    Err("the record of the waiting rows changed under every write".to_owned())
}

/// After a committed catch-up: the record keeps only the operations that still wait. One written
/// since `generation` stays as it is, and the next run catches up again.
pub(crate) fn settle<C: CommitControlPort>(
    store: &ResultStore<C>,
    stage: &str,
    generation: u64,
    record: &Record,
    waiting: &BTreeSet<String>,
) -> Result<(), String> {
    let mut left = record.clone();
    left.operations.retain(|name| waiting.contains(name));
    if left.operations.is_empty() {
        left.from.clear();
    }
    store.swap_object(&path(stage), Some(generation), &left.to_text())?;
    Ok(())
}

/// Whether an operation the record names no longer waits, so its rows can be filled.
pub(crate) fn ready_again(record: &Record, waiting: &BTreeSet<String>) -> bool {
    record.operations.iter().any(|name| !waiting.contains(name))
}

/// `<table>.<operation>` of each classification that waits for its taxonomy.
pub(crate) fn held(plans: &BTreeMap<String, TablePlan>) -> BTreeSet<String> {
    plans
        .iter()
        .flat_map(|(table, plan)| {
            plan.waiting
                .iter()
                .map(move |name| format!("{table}.{name}"))
        })
        .collect()
}

/// The classifications that wait, by name.
pub(crate) fn classifications(plans: &BTreeMap<String, TablePlan>) -> Vec<String> {
    plans
        .values()
        .flat_map(|plan| plan.waiting.iter().cloned())
        .collect()
}

/// Whether no operation of the stage can run: each one waits for a taxonomy, or reads the result of
/// one that does.
pub(crate) fn nothing_can_run(plans: &BTreeMap<String, TablePlan>) -> bool {
    let mut waits = false;
    for plan in plans.values() {
        let mut blocked: BTreeSet<&str> = plan.waiting.iter().map(String::as_str).collect();
        waits |= !blocked.is_empty();
        loop {
            let before = blocked.len();
            for planned in &plan.operations {
                if let Source::Operation(from) = &planned.operation.from
                    && blocked.contains(from.as_str())
                {
                    blocked.insert(planned.operation.name.as_str());
                }
            }
            if blocked.len() == before {
                break;
            }
        }
        if plan
            .operations
            .iter()
            .any(|planned| !blocked.contains(planned.operation.name.as_str()))
        {
            return false;
        }
    }
    waits
}

/// The input's committed cursor states, by stream key.
pub(crate) fn cursors(
    control: &mut impl CommitControlPort,
    stage: &str,
) -> Result<BTreeMap<String, Value>, &'static str> {
    let pointer = clyote_core::commit::read_pointer_snapshot(control, stage, TIMEOUT)
        .map_err(|_| "commit_failed")?;
    Ok(pointer
        .map(|pointer| {
            pointer
                .cursor_states
                .into_iter()
                .map(|(key, checkpoint)| (key, checkpoint.value))
                .collect()
        })
        .unwrap_or_default())
}

/// Whether a run has committed one of `tables` of the stage.
pub(crate) fn written<'a>(
    control: &mut impl CommitControlPort,
    stage: &str,
    mut tables: impl Iterator<Item = &'a String>,
) -> bool {
    tables.any(|table| {
        let output = format!("{stage}{OUTPUT_ID_JOINER}{table}");
        // A pointer that cannot be read is taken as written: the reader then reports its own error.
        clyote_core::commit::read_pointer_snapshot(control, &output, TIMEOUT)
            .map_or(true, |pointer| pointer.is_some())
    })
}

/// `from` as the plan takes it: by the source index of each selected stream.
pub(crate) fn by_index(
    loaded: &ValidatedConfiguration,
    from: &BTreeMap<String, Value>,
) -> BTreeMap<usize, Value> {
    loaded
        .plan
        .selected_stream_descriptors()
        .into_iter()
        .filter_map(|stream| {
            from.get(&stream.stream_key)
                .map(|state| (stream.source_index, state.clone()))
        })
        .collect()
}

struct Counter {
    stream: String,
    found: Arc<Mutex<Option<u64>>>,
}

impl OutputProducer for Counter {
    fn produce(
        &mut self,
        relations: &Relations,
        _: &OutputSpec,
        _: Duration,
    ) -> Result<Vec<RecordBatch>, ExecutionError> {
        let rows = relations
            .get(&self.stream)
            .map_or(0, |batches| input_count(batches));
        *self.found.lock().unwrap_or_else(PoisonError::into_inner) = Some(rows);
        // The rows are counted: stop before anything commits.
        Err(ExecutionError::Cancelled)
    }
}

/// How many input rows the next run would read, as `loaded` says where from. Nothing is written.
/// `None` when the input cannot be read.
pub(crate) fn count_input(
    loaded: &ValidatedConfiguration,
    valid: &Valid,
    specs: Vec<OutputSpec>,
    limits: &Limits,
    real: Option<DestinationStore>,
) -> Option<u64> {
    let content_identity = crate::run::content_identity(loaded);
    let outputs = output_configurations(Block::ENRICH, loaded, &specs, content_identity).ok()?;
    let mut secrets = composition::secrets().ok()?;
    let found = Arc::new(Mutex::new(None));
    let stage = Stage {
        block: Block::ENRICH,
        specs,
        outputs,
        producer: Box::new(Counter {
            stream: valid.block.stream.clone(),
            found: Arc::clone(&found),
        }),
        runner: output_runner_shared(
            || Err::<DestinationStore, _>("count_writes_nothing"),
            Arc::new(Mutex::new(Default::default())),
            ProductionPublication,
        ),
        retry_pending: None,
        now: Box::new(chrono::Utc::now),
        memory_bytes: COUNT_MEMORY_BYTES,
    };
    let lease = clyote_core::commit::object_run_lease_policy(limits.elapsed.as_secs()).ok()?;
    let key = format!("count-{}", Uuid::new_v4());
    let run_id = clyote_runtime::invocation::chained_run_id(&loaded.pipeline_id, &key, 1);
    let ran = run_derived(
        loaded,
        stage,
        &run_id,
        &Uuid::new_v4().to_string(),
        "count",
        limits,
        Overlay::over(real),
        &mut NoHttp,
        &mut secrets,
        &mut SystemClock::default(),
        &NeverCancelled,
        lease,
    );
    let counted = *found.lock().unwrap_or_else(PoisonError::into_inner);
    match ran {
        // A run with no row to read never asks the producer.
        Ok((manifest, _)) if manifest.status == TerminalStatus::Succeeded => {
            Some(counted.unwrap_or(0))
        }
        _ => counted,
    }
}

/// What `run --plan` finds about the operations that wait.
#[derive(Default)]
pub(crate) struct Standing {
    /// The classifications that wait.
    pub operations: Vec<String>,
    /// No operation of the stage can run.
    pub nothing_can_run: bool,
    /// The rows that wait, when no operation can run and they could be counted.
    pub rows_waiting: Option<u64>,
    /// The next run reads again from where the waiting began: the rows that waited, and the new ones.
    pub catching_up: Option<(u64, u64)>,
}

/// Reads the record and moves the plan of `valid` to where the next run would read from. Nothing
/// is written.
pub(crate) fn standing(valid: &mut Valid, limits: &Limits, bucket: &str, prefix: &str) -> Standing {
    let plans = crate::run::tables(valid);
    let held = held(&plans);
    let mut standing = Standing {
        operations: classifications(&plans),
        nothing_can_run: nothing_can_run(&plans),
        ..Standing::default()
    };
    let open = |loaded: &ValidatedConfiguration| {
        ProcessStores::open_existing(loaded, bucket, prefix)
            .ok()
            .flatten()
    };
    let record = open(&valid.loaded)
        .map(|store| ResultStore::of_stage(store, &valid.loaded, prefix))
        .and_then(|results| read(&results, &valid.loaded.pipeline_id).ok())
        .map_or_else(Record::default, |(record, _)| record);
    let count = |valid: &mut Valid, from: Option<&Record>| {
        let from = from.map(|record| by_index(&valid.loaded, &record.from));
        valid.loaded.plan.read_from(from);
        let rows = crate::run::output_specs(&valid.loaded, valid)
            .ok()
            .and_then(|specs| {
                count_input(&valid.loaded, valid, specs, limits, open(&valid.loaded))
            });
        valid.loaded.plan.read_from(None);
        rows
    };
    let began = (!record.operations.is_empty()).then_some(&record);
    if standing.nothing_can_run {
        standing.rows_waiting = count(&mut *valid, began);
    } else if ready_again(&record, &held) {
        let all = count(&mut *valid, Some(&record));
        let new = count(&mut *valid, None);
        standing.catching_up = all
            .zip(new)
            .map(|(all, new)| (all.saturating_sub(new), new));
        let from = by_index(&valid.loaded, &record.from);
        valid.loaded.plan.read_from(Some(from));
    }
    standing
}

/// What the result of a run says about the operations that wait.
pub(crate) struct Wait<'a> {
    /// The classifications that wait.
    pub operations: &'a [String],
    /// The rows that wait, when they could be counted.
    pub rows: Option<u64>,
    /// The stage, as its settings name it.
    pub stage_id: &'a str,
    pub max_items_per_run: u64,
    pub pipeline: Option<&'a std::path::Path>,
    pub stage: Option<&'a str>,
}

impl Wait<'_> {
    /// The lines a person reads. With `nothing_ran`, no operation of the stage could run.
    pub(crate) fn lines(&self, nothing_ran: bool) -> Vec<String> {
        let names = self.operations.join(", ");
        let counted = self
            .rows
            .map_or_else(|| "Rows".to_owned(), |rows| format!("{rows} row(s)"));
        let mut lines = vec![if nothing_ran {
            format!(
                "Waiting for a taxonomy: {names}. Nothing was read or written: no operation of the stage can run without it. {counted} wait; the first run after the approval reads them."
            )
        } else {
            format!(
                "Waiting for a taxonomy: {names}. {counted} wait with its columns empty; the first run after the approval fills them."
            )
        }];
        if let Some(rows) = self.rows.filter(|rows| *rows > self.max_items_per_run) {
            let (stage, limit) = (self.stage_id, self.max_items_per_run);
            lines.push(format!(
                "That run reads {rows} row(s), over enrich.{stage}.limits.max_items_per_run ({limit}): set it to at least {rows} before it."
            ));
        }
        lines.extend(next_steps(self.pipeline, self.stage, self.operations));
        lines
    }
}

/// Prints the result of a run in which no operation could run: there is no run record, so the
/// JSON has no run ID and no output.
pub(crate) fn print_blocked(
    console: &mut dyn Console,
    json: bool,
    idempotency_key: Option<&str>,
    wait: &Wait<'_>,
    outputs_written: bool,
) {
    crate::telemetry::usage(&crate::telemetry::Usage {
        mode: "run",
        pipeline_id: wait.stage_id,
        outcome: crate::telemetry::Outcome::Completed,
        calls: 0,
        input_tokens: 0,
        output_tokens: 0,
        cost: 0.0,
        retries: Default::default(),
        stop_reason: None,
    });
    if !json {
        for line in wait.lines(true) {
            console.out(&line);
        }
        return;
    }
    let mut value = json!({
        "pipeline_id": wait.stage_id,
        "status": clyote_enrich::WAITING_FOR_TAXONOMY,
        "reused": false,
        "outputs": [],
        // `false`: no run of the stage has written its tables, so nothing can read them yet.
        "outputs_written": outputs_written,
        "waiting_operations": wait.operations,
        "rows_waiting": wait.rows,
        "max_items_per_run": wait.max_items_per_run,
    });
    if let Some(key) = idempotency_key {
        value["idempotency_key"] = json!(key);
    }
    crate::run::add_totals(&mut value, &crate::enrich::Totals::default(), &[]);
    console.out(&value.to_string());
}

/// The record as one run found it.
pub(crate) struct Pass {
    pub record: Record,
    generation: Option<u64>,
    /// An operation of the record can run again, so this run reads from where the record began.
    catching_up: bool,
}

impl Pass {
    /// Before a run: records what will be written empty, and moves the plan back when an operation
    /// that left rows empty can run again.
    pub(crate) fn begin(
        results: &ResultStore<DestinationStore>,
        loaded: &mut ValidatedConfiguration,
        control: &mut DestinationStore,
        held: &BTreeSet<String>,
    ) -> Result<Self, &'static str> {
        let stage = loaded.pipeline_id.clone();
        let (mut record, mut generation) = read(results, &stage).map_err(|_| "commit_failed")?;
        let catching_up = ready_again(&record, held);
        if !held.is_empty() {
            let from = cursors(control, &stage)?;
            let (written, at) = mark(results, &stage, held, &from).map_err(|_| "commit_failed")?;
            record = written;
            generation = Some(at);
        }
        let from = catching_up.then(|| by_index(loaded, &record.from));
        loaded.plan.read_from(from);
        Ok(Self {
            record,
            generation,
            catching_up,
        })
    }

    /// After a committed run.
    pub(crate) fn settle(
        &self,
        results: &ResultStore<DestinationStore>,
        stage: &str,
        held: &BTreeSet<String>,
    ) -> Result<(), String> {
        match self.generation {
            Some(generation) if self.catching_up => {
                settle(results, stage, generation, &self.record, held)
            }
            _ => Ok(()),
        }
    }
}

/// A value of a command line, quoted when a shell would read it as something else.
fn quoted(value: &str) -> String {
    if !value.is_empty()
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_./=:".contains(c))
    {
        value.to_owned()
    } else {
        format!("'{}'", value.replace('\'', "'\\''"))
    }
}

/// The Pipeline, or its stage as PIPELINE.STAGE, as a command names them.
fn documents_named(pipeline: Option<&std::path::Path>, stage: Option<&str>) -> String {
    let named = pipeline.map_or_else(|| "PIPELINE".to_owned(), |path| path.display().to_string());
    match stage {
        Some(stage) => format!("{named}.{stage}"),
        None => named,
    }
}

/// How `stage` of the Pipeline at `pipeline` is written after its name.
pub(crate) fn stage_word(pipeline: Option<&std::path::Path>, stage: &str) -> String {
    pipeline.map_or_else(
        || stage.to_owned(),
        |path| clyote_runtime::pipeline_arg::stage_word_at(path, stage),
    )
}

/// What a hint calls the Pipeline: its name when that is enough, else its file.
pub(crate) fn shown(pipeline: Option<&std::path::Path>) -> Option<std::path::PathBuf> {
    pipeline.map(|path| clyote_runtime::pipeline_arg::shown(path).into())
}

/// The command that approves the draft file `draft` of `operation`, but for the person's name.
/// `stage` is the [`stage_word`].
pub(crate) fn approve_command(
    pipeline: Option<&std::path::Path>,
    stage: Option<&str>,
    operation: &str,
    draft: &std::path::Path,
) -> String {
    format!(
        "{CLI} enrich approve taxonomy pipeline {} --operation {} --draft {} --by NAME",
        quoted(&documents_named(pipeline, stage)),
        quoted(operation),
        quoted(&draft.display().to_string())
    )
}

/// The command that classifies the rows of a stage again with a taxonomy approved since, for a
/// stage that no backfill Pipeline is written for.
pub(crate) fn backfill_command(
    pipeline: Option<&std::path::Path>,
    stage: &str,
    operation: &str,
) -> String {
    format!(
        "{CLI} run pipeline {} --with-enrich --backfill {}",
        clyote_runtime::suggest::named(&documents_named(
            shown(pipeline).as_deref(),
            Some(&stage_word(pipeline, stage))
        )),
        quoted(operation)
    )
}

/// The commands that give each waiting classification its labels.
pub(crate) fn next_steps(
    pipeline: Option<&std::path::Path>,
    stage: Option<&str>,
    operations: &[String],
) -> Vec<String> {
    let stage = stage.map(|stage| stage_word(pipeline, stage));
    let named = pipeline.map_or_else(
        || documents_named(None, stage.as_deref()),
        |path| clyote_runtime::pipeline_arg::in_project(path, stage.as_deref()),
    );
    // The draft is a file of the project, and a published version is a copy of one.
    let there = pipeline
        .and_then(clyote_runtime::config_location::stamp_of)
        .map_or("", |_| " in the project it was published from");
    operations
        .iter()
        .flat_map(|operation| {
            let operation = quoted(operation);
            [
                format!(
                    "Next{there}: {CLI} enrich propose taxonomy pipeline {named} --operation {operation}"
                ),
                format!(
                    "Then edit the draft file it writes and approve it: {CLI} enrich approve taxonomy pipeline {named} --operation {operation} --draft DRAFT --by NAME"
                ),
            ]
        })
        .collect()
}

#[cfg(test)]
#[path = "../../tests/unit/run/waiting.rs"]
mod tests;
