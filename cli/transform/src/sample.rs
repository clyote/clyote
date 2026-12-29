//! `sample` of a transform stage, which `clyote run pipeline PIPELINE.STAGE --sample` runs: what the stage's SQL gives
//! over the rows committed now, or over one local Parquet file. The SQL and the destination
//! schema checks are a run's; nothing is written, no lease is taken on the real state and no
//! cursor moves.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::util::pretty::pretty_format_batches;
use clyote_core::ValidatedConfiguration;
use clyote_core::commit::{RunFailure, TerminalStatus};
use clyote_core::destinations::DestinationStore;
use clyote_core::execution::{ExecutionError, NeverCancelled, SystemClock};
use clyote_runtime::composition;
use clyote_runtime::derived::Block;
use clyote_runtime::derived::convert::batches_to_rows;
use clyote_runtime::derived::output::OutputSpec;
use clyote_runtime::derived::overlay::Overlay;
use clyote_runtime::derived::publication::{ProductionPublication, output_runner_shared};
use clyote_runtime::derived::run::{NoHttp, OutputProducer, Relations, Stage, run_derived};
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_RUN_FAILED, EXIT_SUCCESS};
use clyote_runtime::result::{Console, Process, start_failed};
use clyote_runtime::{limits, load, resources, table};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::command::{check_pipeline, register};
use crate::develop::read_parquet;
use crate::transform::run::{SqlProducer, TransformPlan, output_configurations, plan_of};

/// The rows shown of each output when `--limit` does not say.
const SHOWN_ROWS: usize = 10;

#[derive(clap::Args, Clone, Default)]
pub struct SampleArgs {
    /// Pipeline document that holds the `transform` block.
    #[arg(long)]
    pub pipeline: Option<PathBuf>,
    /// The stage of the Pipeline to sample: its key under `transform`. Needed only when the
    /// Pipeline holds more than one.
    #[arg(long)]
    pub stage: Option<String>,
    /// Run the stage's SQL over this local Parquet file instead of the committed rows.
    #[arg(long, value_name = "FILE")]
    pub input: Option<PathBuf>,
    /// The most rows to print of each output [default 10].
    #[arg(long = "limit", alias = "show", value_name = "N")]
    pub show: Option<usize>,
    /// Print the rows as JSON.
    #[arg(long)]
    pub json: bool,
}

/// The rows each output of the stage gave, by table.
type Found = Vec<(String, Vec<RecordBatch>)>;

/// The stage of a sample: every output over the first call's relations, then a stop before
/// anything commits.
struct SampleProducer {
    sql: SqlProducer,
    outputs: Vec<OutputSpec>,
    found: Arc<Mutex<Option<Result<Found, ()>>>>,
    /// The rows of each relation the stage read.
    read: Arc<Mutex<Vec<(String, usize)>>>,
}

impl OutputProducer for SampleProducer {
    fn prepare(&mut self, outputs: &[OutputSpec]) -> Result<(), ExecutionError> {
        self.outputs = outputs.to_vec();
        let prepared = self.sql.prepare(outputs);
        if prepared.is_err() {
            *self.found.lock().unwrap_or_else(PoisonError::into_inner) = Some(Err(()));
        }
        prepared
    }

    fn produce(
        &mut self,
        relations: &Relations,
        _: &OutputSpec,
        budget: Duration,
    ) -> Result<Vec<RecordBatch>, ExecutionError> {
        *self.read.lock().unwrap_or_else(PoisonError::into_inner) = relations
            .iter()
            .map(|(name, batches)| {
                (
                    name.clone(),
                    batches.iter().map(RecordBatch::num_rows).sum(),
                )
            })
            .collect();
        let found = self
            .outputs
            .clone()
            .iter()
            .map(|output| {
                let batches = self.sql.produce(relations, output, budget)?;
                Ok((output.table.clone(), batches))
            })
            .collect::<Result<Found, ExecutionError>>();
        let outcome = match &found {
            Ok(rows) => Ok(rows.clone()),
            Err(_) => Err(()),
        };
        *self.found.lock().unwrap_or_else(PoisonError::into_inner) = Some(outcome);
        found?;
        // The rows are made: stop before anything commits.
        Err(ExecutionError::Cancelled)
    }
}

/// The process entry of `clyote-transform sample`.
pub fn sample(args: &SampleArgs) -> ExitCode {
    ExitCode::from(execute(args, &mut Process))
}

/// Runs the command on `console` and returns its exit code: `0` with the rows, `2` when the
/// Pipeline or the input could not be read, `3` when the SQL was refused.
pub fn execute(args: &SampleArgs, console: &mut dyn Console) -> u8 {
    let refuse = |console: &mut dyn Console, code: &str, failure| {
        start_failed(console, args.json, None, None, code, failure)
    };
    let loaded = match load::load_executable_stage(
        args.pipeline.as_deref(),
        clyote_core::transform::Tool::Transform,
        args.stage.as_deref(),
        register,
    ) {
        Ok(loaded) => loaded,
        Err(failure) => return refuse(console, "configuration_invalid", Some(failure)),
    };
    if let Err(failure) = check_pipeline(&loaded) {
        return refuse(console, "configuration_invalid", Some(failure));
    }
    let plan = match plan_of(&loaded) {
        Ok(Some(plan)) => plan,
        Ok(None) => return refuse(console, "configuration_invalid", None),
        Err(failure) => return refuse(console, "configuration_invalid", Some(failure)),
    };
    let found = match &args.input {
        Some(path) => over_file(&loaded, &plan, path, console),
        None => over_committed(args, &loaded, plan, console),
    };
    match found {
        Ok(found) => print(args, &found, console),
        Err(code) => code,
    }
}

/// The streams the stage reads, by the name its SQL gives each relation.
fn relations_of(loaded: &ValidatedConfiguration) -> Vec<String> {
    clyote_core::transform::pipeline_document(&loaded.pipeline_bytes)
        .and_then(|pipeline| pipeline.get("streams").cloned())
        .and_then(|streams| streams.as_array().cloned())
        .into_iter()
        .flatten()
        .filter_map(|stream| stream["name"].as_str().map(str::to_owned))
        .collect()
}

/// The stage's SQL over the rows of one local Parquet file, read as its one input.
fn over_file(
    loaded: &ValidatedConfiguration,
    plan: &TransformPlan,
    path: &std::path::Path,
    console: &mut dyn Console,
) -> Result<Found, u8> {
    let names = relations_of(loaded);
    let [name] = names.as_slice() else {
        console.err(&format!(
            "--input is one file for one relation, and this stage reads {}. Leave --input out to sample the committed rows.",
            names.join(" and ")
        ));
        return Err(EXIT_NOT_STARTED);
    };
    let batches = read_parquet(path).map_err(|error| {
        console.err(&format!("--input {}: {error}", path.display()));
        EXIT_NOT_STARTED
    })?;
    let relations = Relations::from([(name.clone(), batches)]);
    let mut sql = SqlProducer::new(plan.kind, resources::transform_memory_bytes());
    sql.prepare(&plan.outputs).map_err(|_| EXIT_RUN_FAILED)?;
    plan.outputs
        .iter()
        .map(|output| {
            let budget = Duration::from_secs(600);
            let batches = sql
                .produce(&relations, output, budget)
                .map_err(|_| EXIT_RUN_FAILED)?;
            Ok((output.table.clone(), batches))
        })
        .collect()
}

/// The stage's SQL over all the rows committed now, through the input run of a run, whose control
/// state is memory: the real cursor is neither read nor moved.
fn over_committed(
    args: &SampleArgs,
    loaded: &ValidatedConfiguration,
    plan: TransformPlan,
    console: &mut dyn Console,
) -> Result<Found, u8> {
    let mut refuse =
        |code: &str, failure| start_failed(&mut *console, args.json, None, None, code, failure);
    let limits = limits::run_limits(&clyote_core::read_stage_limits(
        args.pipeline.as_deref(),
        clyote_core::transform::Tool::Transform,
        args.stage.as_deref(),
    ));
    let outputs = output_configurations(loaded, &plan)
        .map_err(|failure| refuse("configuration_invalid", Some(failure)))?;
    let mut secrets =
        composition::secrets().map_err(|_| refuse("CLY-SECRET-BACKEND-UNAVAILABLE", None))?;
    let lease = clyote_core::commit::object_run_lease_policy(limits.elapsed.as_secs())
        .map_err(|_| refuse("deadline_invalid", None))?;
    let found = Arc::new(Mutex::new(None));
    let read = Arc::new(Mutex::new(Vec::new()));
    let memory_bytes = resources::transform_memory_bytes();
    let stage = Stage {
        block: Block::TRANSFORM,
        producer: Box::new(SampleProducer {
            sql: SqlProducer::new(plan.kind, memory_bytes),
            outputs: Vec::new(),
            found: Arc::clone(&found),
            read: Arc::clone(&read),
        }),
        specs: plan.outputs,
        outputs,
        runner: output_runner_shared(
            || Err::<DestinationStore, _>("sample_writes_nothing"),
            Arc::new(Mutex::new(Default::default())),
            ProductionPublication,
        ),
        retry_pending: None,
        now: Box::new(chrono::Utc::now),
        memory_bytes,
    };
    let key = format!("sample-{}", Uuid::new_v4());
    let run_id = clyote_runtime::invocation::chained_run_id(&loaded.pipeline_id, &key, 1);
    let _ = clyote_core::sources::warnings::take();
    // The run ends cancelled by design once the stage has its rows.
    let ran = run_derived(
        loaded,
        stage,
        &run_id,
        &Uuid::new_v4().to_string(),
        "sample",
        &limits,
        Overlay::fresh(),
        &mut NoHttp,
        &mut secrets,
        &mut SystemClock::default(),
        &NeverCancelled,
        lease,
    );
    for warning in clyote_core::sources::warnings::take() {
        console.err(&format!("Warning: {warning}"));
    }
    let made = found.lock().unwrap_or_else(PoisonError::into_inner).take();
    match (made, ran) {
        (Some(Ok(found)), _) => {
            let read = read.lock().unwrap_or_else(PoisonError::into_inner);
            if !args.json
                && let Some(line) = over_line(&read)
            {
                console.out(&line);
            }
            Ok(found)
        }
        // The refusal is already on standard error.
        (Some(Err(())), _) => Err(EXIT_RUN_FAILED),
        // No new row from the start of the input: nothing is committed there.
        (None, Ok((manifest, _))) if manifest.status != TerminalStatus::Failed => Ok(Vec::new()),
        (None, ran) => {
            let code = match ran {
                Ok(_) => "the run of the input failed".to_owned(),
                Err(RunFailure::Execution(code)) => code.to_owned(),
                Err(failure) => format!("{failure:?}"),
            };
            console.err(&format!(
                "The committed rows of the input could not be read: {code}. Run the pipeline it comes from first, or give a local file with --input."
            ));
            Err(EXIT_RUN_FAILED)
        }
    }
}

/// `Over the 1351 committed rows of pokemon.`: a stage reads all that is committed, where a
/// sample of a source reads a few pages.
fn over_line(read: &[(String, usize)]) -> Option<String> {
    let mut read = read.iter();
    let (name, rows) = read.next()?;
    let noun = if *rows == 1 { "row" } else { "rows" };
    let mut line = format!("Over the {rows} committed {noun} of {name}");
    for (name, rows) in read {
        line.push_str(&format!(", {rows} of {name}"));
    }
    line.push('.');
    Some(line)
}

fn print(args: &SampleArgs, found: &Found, console: &mut dyn Console) -> u8 {
    let shown = args.show.unwrap_or(SHOWN_ROWS);
    let mut outputs: Vec<Value> = Vec::new();
    for (table, batches) in found {
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        let mut left = shown;
        let first: Vec<RecordBatch> = batches
            .iter()
            .map_while(|batch| {
                (left > 0).then(|| {
                    let take = left.min(batch.num_rows());
                    left -= take;
                    batch.slice(0, take)
                })
            })
            .collect();
        if args.json {
            let records = match batches_to_rows(&first) {
                Ok(records) => records,
                Err(_) => {
                    console.err(&format!(
                        "The rows of {table} could not be written as JSON."
                    ));
                    return EXIT_RUN_FAILED;
                }
            };
            outputs.push(json!({"table": table, "rows": rows, "records": records}));
            continue;
        }
        console.out(&format!(
            "Output {table}: {rows} row(s), the first {}.",
            shown.min(rows)
        ));
        // At a terminal the table is the one `sample` of a source prints, cut to fit.
        if table::at_terminal()
            && let Some(batch) = first.first()
            && let Ok(records) = batches_to_rows(&first)
        {
            let mut columns: Vec<String> = batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect();
            table::leave_out_control_columns(&mut columns);
            let cells: Vec<Vec<String>> = records
                .iter()
                .map(|record| {
                    columns
                        .iter()
                        .map(|column| table::cell(&record[column.as_str()]))
                        .collect()
                })
                .collect();
            for line in table::boxed(&columns, &cells, table::width()) {
                console.out(&line);
            }
            continue;
        }
        match pretty_format_batches(&first) {
            Ok(text) if !first.is_empty() => console.out(&text.to_string()),
            _ => {}
        }
    }
    if args.json {
        console.out(&json!({"outputs": outputs}).to_string());
    } else {
        if found.is_empty() {
            console.out("No committed row to read.");
        }
        console.out("Nothing was written.");
    }
    EXIT_SUCCESS
}
