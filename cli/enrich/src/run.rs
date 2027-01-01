//! `clyote enrich run`: enrich what Clyote committed, and write each output table to the destination of the
//! stage, or of the pipeline.
//!
//! The command does what `clyote-transform run` does for a transform pipeline, step for step: read the limits
//! and the transport pin, load the documents offline and check the `enrich` stage ([`crate::validate`]),
//! load them again with the run's ports, then run the logical run the idempotency key names. The run is
//! the input run of the shared derived-output runner (`clyote_runtime::derived`). It reads its source
//! (the committed view of another pipeline through a `clyote-view` source, or Parquet under a
//! prefix through a `files` source) and writes nothing. When the source has read everything, the
//! runner's finish calls [`EnrichProducer`] for each output table and writes each result through a
//! nested run of the output pipeline `<pipeline>--<table>`, then commits the source cursor.
//! Commit protocol, lease, run record and idempotency-key reuse are the core's.
//!
//! The JSON result and the exit codes are `clyote-transform run`'s: `2` for a run that could not start, `3` for
//! a failed run (a calls stop, the breaker, an answer every row would get, a window with no row
//! answered), `4` for a
//! cancelled one. A run that would pass a token total (`budget.max_tokens`, or the installation's
//! `CLYOTE_TOKEN_LIMIT`) makes no further call, publishes nothing of its window and exits `0` with
//! status `limit_reached` and a `limit` object. The result adds `provider_calls`, `cache_hits`, `cost_usd`, `skipped` and the token
//! totals of the run.

use clyote_core::destinations::DestinationStore;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use clyote_core::commit::hidden_area::hidden_root;
use clyote_core::commit::{CommitControlPort, RunFailure, RunManifest, TerminalStatus};
use clyote_core::destinations::RunResult;
use clyote_core::execution::SystemClock;
use clyote_core::execution::{CancellationPort, Clock, HttpPort, Limits, ObjectPort, SecretPort};
use clyote_core::{ValidatedConfiguration, ValidationFailure};
use clyote_enrich::LockError;
use clyote_runtime::cancellation::{self, SignalCancellation};
use clyote_runtime::cloud_execution::{attach_cloud_run_execution, cloud_run_execution_reference};
use clyote_runtime::composition;
use clyote_runtime::derived::output::{
    OutputConfig, OutputSpec, destination_value, output_configurations,
};
use clyote_runtime::derived::publication::{
    Catalogs, ProductionPublication, PublicationDriver, output_needs_publication,
    output_retry_shared, output_runner_reporting, retry_idle_outputs,
};
use clyote_runtime::derived::run::{NoHttp, OutputProducer, Stage, run_derived};
use clyote_runtime::derived::{Block, Refusal, take_refusal};
use clyote_runtime::exit::{EXIT_SUCCESS, failed_exit_code, run_failure_exit_code};
use clyote_runtime::invocation::{
    chained_run_id, configured_pipeline_digest, pipeline_digest_matches, runs_again,
    valid_idempotency_key,
};
use clyote_runtime::limits;
use clyote_runtime::resources::{self, ResourceArgs};
use clyote_runtime::result::{
    self, Console, Process, RunLogEvent, committed_attempt, emit_run_log_events, idle_published,
    mark_merged_by_file, resources_invalid, run_resources_event, start_failed, take_merged_by_file,
};
use clyote_runtime::samples;
use clyote_runtime::{load, log, panic_hook};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::batch::blobs::{Blobs, GcsBlobs, LocalBlobs};
use crate::batch::{BatchStage, BatchStore, WAITING_FOR_BATCH, Waiting};
use crate::documents::{self, GCS, LOCAL};
use crate::enrich::{
    EnrichProducer, SharedLimit, SharedStats, SharedTotals, SharedWaiting, Totals,
};
use crate::ledger;
pub use crate::limit_result::{LIMIT_REACHED, limit_value};
use crate::limit_result::{emit_limit_event, print_limit};
use crate::models;
use crate::notice::{self, Stop, Warning};
use crate::plans::{TablePlan, item_limit, plan_output};
use crate::refused::{Failure, SharedFailure};
use crate::stats;
use crate::store::{ProcessStores, ResultStore};
use crate::telemetry::Outcome;
use crate::validate::{self, Valid, ValidateArgs};

/// The most runs one invocation chains with `--max-runs`.
const MAX_RUNS: u32 = 1000;

#[derive(clap::Args, Clone, Default)]
pub struct RunArgs {
    /// Pipeline document that holds the `enrich` stage. It names its source and
    /// destination documents itself.
    #[arg(long)]
    pub pipeline: Option<PathBuf>,
    /// The stage of the Pipeline to run: its key under `enrich`. Needed only when the Pipeline
    /// holds more than one.
    #[arg(long)]
    pub stage: Option<String>,
    /// Names this run: a run started again with the same key returns the outcome of the first
    /// instead of running twice.
    #[arg(long)]
    pub idempotency_key: Option<String>,
    /// Print the result, or the failure, as JSON.
    #[arg(long)]
    pub json: bool,
    #[command(flatten)]
    pub resources: ResourceArgs,
    /// Run again, up to this many runs in all (1 to 1000), while each succeeds leaving windows for
    /// the next (`windows_remaining`). Each run has its own deadline and limits.
    #[arg(long, default_value_t = 1)]
    pub max_runs: u32,
    /// Backfill these analysis fields or classifications (comma-separated): the input is read from
    /// its start, its rows are written again, and only a result that is not cached is asked of the
    /// model. The cursor of the pipeline is not moved.
    #[arg(long, value_delimiter = ',')]
    pub backfill: Vec<String>,
    /// Say on standard error, in lines for a person, how far the run is. `clyote run` passes it to
    /// the stage when a person reads it.
    #[arg(long, hide = true)]
    pub progress: bool,
    /// The folder of the sample the command works in, made by its parent: see
    /// `clyote_runtime::samples`.
    #[arg(long, hide = true, value_name = "PATH")]
    pub sample_folder: Option<PathBuf>,
}

impl RunArgs {
    /// The same documents, as the arguments of `clyote enrich validate`.
    pub fn validate_args(&self) -> ValidateArgs {
        ValidateArgs {
            pipeline: self.pipeline.clone(),
            stage: self.stage.clone(),
            json: false,
        }
    }
}

/// The process entry of `clyote enrich run`.
pub fn run(args: &RunArgs) -> ExitCode {
    // First, so a SIGTERM that arrives while the run is still loading cancels it instead of
    // killing it.
    cancellation::reset();
    if cancellation::install_signal_handler().is_err() {
        return ExitCode::from(start_failed(
            &mut Process,
            args.json,
            None,
            None,
            "signal_handler_unavailable",
            None,
        ));
    }
    ExitCode::from(execute(args, &SignalCancellation, &mut Process))
}

/// The refusals of the checks as the failure a run that cannot start prints.
pub fn failure_of(found: validate::Failure) -> ValidationFailure {
    ValidationFailure(
        found
            .0
            .into_iter()
            .map(validate::in_stage)
            .map(|d| clyote_core::Diagnostic {
                code: d.code,
                document: d.document,
                path: d.path,
                message: d.message,
                http_error: None,
            })
            .collect(),
    )
}

/// The output tables of the block, as the shared runner reads them: the definition digest takes the
/// output's enrichment digest, so a change of model, prompt or taxonomy is another output.
pub fn output_specs(
    loaded: &ValidatedConfiguration,
    valid: &Valid,
) -> Result<Vec<OutputSpec>, ValidationFailure> {
    let destination = destination_value(loaded);
    let mut specs = Vec::with_capacity(valid.block.outputs.len());
    for output in &valid.block.outputs {
        let schema = destination
            .pointer(&format!("/stream_schemas/{}", output.table))
            .filter(|schema| schema.is_object())
            .cloned()
            .ok_or_else(|| {
                failure_of(validate::Failure(vec![clyote_enrich::Diagnostic::new(
                    "ENR-STREAM-SCHEMA-MISSING",
                    "pipeline",
                    format!(
                        "{}/outputs/{}/schema",
                        crate::limits::stage_pointer(&loaded.pipeline_id),
                        output.table
                    ),
                    "An output table has no `schema` under `outputs.<table>` of its enrich stage.",
                )]))
            })?;
        let digest = valid
            .outputs
            .iter()
            .find(|report| report.table == output.table)
            .map(|report| report.digest.clone())
            .unwrap_or_default();
        // The greatest `_clyote_enrich_enriched_at` wins a key unless the block names another column.
        let order_by = output.order_by.clone().or_else(|| {
            let declared = schema.pointer("/properties/_clyote_enrich_enriched_at/format");
            declared
                .is_some_and(|format| format == "date-time")
                .then(|| "_clyote_enrich_enriched_at".to_owned())
        });
        specs.push(OutputSpec {
            table: output.table.clone(),
            sql: digest,
            primary_key: output.primary_key.clone(),
            order_by,
            schema,
        });
    }
    Ok(specs)
}

/// Whether the outputs are identified by content: the input of a `files` source.
pub(crate) fn content_identity(loaded: &ValidatedConfiguration) -> bool {
    loaded.source_type == clyote_files::SOURCE_TYPE
}

/// The planned operations of each output table of the block.
pub fn tables(valid: &Valid) -> BTreeMap<String, TablePlan> {
    valid
        .block
        .outputs
        .iter()
        .map(|output| {
            (
                output.table.clone(),
                plan_output(&valid.block, output, &valid.files),
            )
        })
        .collect()
}

/// Everything the run of one enrich pipeline takes, besides its ports.
pub struct Invocation<'a> {
    pub loaded: &'a ValidatedConfiguration,
    pub valid: &'a Valid,
    pub run_id: &'a str,
    pub attempt_id: &'a str,
    pub owner: &'a str,
    pub limits: &'a Limits,
    pub deadline_seconds: u64,
    /// The memory budget of the stage, in bytes (`clyote_runtime::resources::transform_memory_bytes`).
    pub memory_bytes: u64,
    /// The stage: from the captured input rows to the rows of each output table.
    pub producer: Box<dyn OutputProducer>,
}

/// Runs the pipeline: opens each output's catalog, executes the input run (whose finish enriches,
/// writes and publishes each output), and retries pending output publications if the outer run
/// ends idle.
#[allow(clippy::too_many_arguments)]
pub fn run_enrich_pipeline<C, O, F, D>(
    invocation: Invocation<'_>,
    control: C,
    objects: F,
    http: &mut impl HttpPort,
    secrets: &mut impl SecretPort,
    clock: &mut impl Clock,
    cancellation: &impl CancellationPort,
    mut driver: D,
) -> RunResult
where
    C: CommitControlPort + 'static,
    O: ObjectPort,
    F: Fn() -> Result<O, &'static str> + 'static,
    D: PublicationDriver + Clone + 'static,
{
    let Invocation {
        loaded,
        valid,
        run_id,
        attempt_id,
        owner,
        limits,
        deadline_seconds,
        memory_bytes,
        producer,
    } = invocation;
    let specs = output_specs(loaded, valid).map_err(refused_start)?;
    let content_identity = content_identity(loaded);
    let outputs = output_configurations(Block::ENRICH, loaded, &specs, content_identity)
        .map_err(refused_start)?;
    let mut prepared_catalogs = Catalogs::new();
    for output in &outputs {
        prepared_catalogs.insert(
            output.table.clone(),
            driver.prepare_catalog(&output.loaded, secrets)?,
        );
    }
    let catalogs = Arc::new(Mutex::new(prepared_catalogs));
    let retry = outputs
        .iter()
        .any(|output| output_needs_publication(&output.loaded));
    let lease_policy = clyote_core::commit::object_run_lease_policy(deadline_seconds)?;
    let deadline = Duration::from_secs(deadline_seconds);
    let warnings = Arc::new(Mutex::new(Vec::<String>::new()));
    let folders = Arc::new(Mutex::new(BTreeMap::new()));
    let mut shared_control = clyote_runtime::derived::shared::SharedControl::new(control);
    let local = outputs.iter().all(|output| {
        output.loaded.destination_type == LOCAL
            && !clyote_runtime::flat_parts::declares(&output.loaded)
            && !output.loaded.plan.lands_files()
            && !clyote_iceberg::declares_iceberg_table(&output.loaded.destination_bytes)
    });
    let committed = clyote_runtime::derived::table::CommittedTables::default();
    let runner = if crate::output::all_tables(&outputs) {
        crate::output::table_runner(&committed)
    } else if local {
        crate::output::local_runner(objects, driver.clone())
    } else {
        output_runner_reporting(
            objects,
            Arc::clone(&catalogs),
            driver.clone(),
            Arc::clone(&warnings),
            Arc::clone(&folders),
        )
    };
    let stage = Stage {
        block: Block::ENRICH,
        specs,
        outputs,
        producer,
        runner,
        retry_pending: Some(output_retry_shared(
            Arc::clone(&catalogs),
            Arc::clone(&warnings),
            driver.clone(),
        )),
        now: Box::new(chrono::Utc::now),
        memory_bytes,
    };
    let (mut manifest, reused) = run_derived(
        loaded,
        stage,
        run_id,
        attempt_id,
        owner,
        limits,
        shared_control.clone(),
        http,
        secrets,
        clock,
        cancellation,
        lease_policy,
    )?;
    if let Ok(mut key_done_warnings) = warnings.lock() {
        manifest.publication_warnings.append(&mut key_done_warnings);
    }
    if let Ok(mut written) = folders.lock() {
        manifest.table_folders.append(&mut written);
    }
    if let Ok(mut tables) = committed.lock() {
        manifest.external_outputs.append(&mut tables);
    }
    if manifest.status == TerminalStatus::Succeeded && (reused || manifest.idle.is_some()) && retry
    {
        let specs = output_specs(loaded, valid).map_err(refused_start)?;
        let retry_outputs: Vec<OutputConfig> =
            output_configurations(Block::ENRICH, loaded, &specs, content_identity)
                .map_err(refused_start)?;
        retry_idle_outputs(
            run_id,
            attempt_id,
            clock,
            deadline,
            cancellation,
            &retry_outputs,
            &mut shared_control,
            &catalogs,
            &mut driver,
            &mut manifest,
        );
    }
    Ok((manifest, reused))
}

fn refused_start(failure: ValidationFailure) -> RunFailure {
    for diagnostic in &failure.0 {
        notice::stopped(Stop::REFUSED, Some(diagnostic.code), Some("validate"));
    }
    RunFailure::Execution("enrich_invalid")
}

/// Checks the taxonomy locks of the block's classifications against the store, writing the lock of a
/// version that has none. A version whose labels changed is refused before the run starts.
fn lock_taxonomies(
    valid: &Valid,
    pipeline_id: &str,
    store: &ResultStore<DestinationStore>,
) -> Result<(), ValidationFailure> {
    let at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    for output in &valid.block.outputs {
        for identity in plan_output(&valid.block, output, &valid.files).taxonomies {
            match clyote_enrich::ensure_lock(store, pipeline_id, &identity, &at) {
                Ok(_) => {}
                Err(LockError::Edited(diagnostic)) => {
                    return Err(failure_of(validate::Failure(vec![diagnostic])));
                }
                Err(_) => {
                    notice::stopped(Stop::CACHE_FAILED, None, Some("taxonomy_lock"));
                    return Err(failure_of(validate::Failure(vec![
                        clyote_enrich::Diagnostic::new(
                            "ENR-RESULT-CACHE-FAILED",
                            "pipeline",
                            "/enrich",
                            "The result store failed, so the run stopped: it never pays for a result it cannot keep.",
                        ),
                    ])));
                }
            }
        }
    }
    Ok(())
}

/// Records what a committed run did, and runs the drift check of each classification that sets it.
/// The run has committed, so a failure here is reported on stderr and changes nothing: the stats of
/// that run are missing from the drift window, and the drift check is made by the
/// next run or by `clyote enrich detect drift`.
fn record_run(
    valid: &Valid,
    pipeline_id: &str,
    store: &ResultStore<DestinationStore>,
    run: &SharedStats,
) {
    let collected = run.all();
    if collected.is_empty() {
        return;
    }
    if stats::write_run(store, pipeline_id, &collected).is_err() {
        notice::warning(Warning::StatsNotRecorded, Some("stats"));
        return;
    }
    crate::taxonomy::drift::after_run(
        valid,
        store,
        chrono::Utc::now(),
        &mut crate::taxonomy::drift::production_announcer(),
    );
}

/// Loads the stage the run executes. Its source is the Pipeline's own committed view or a
/// `clyote-view` or `files` source, which sends no request, so no port is needed to load it.
/// The documents as the run executes them, loaded again after the offline check `valid`. What the
/// check gave the documents, the schema of a table that declares none, is given to them here.
fn load_for_run(
    args: &RunArgs,
    valid: &Valid,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    let mut loaded = load::load_executable_stage(
        args.pipeline.as_deref(),
        clyote_core::transform::Tool::Enrich,
        args.stage.as_deref(),
        documents::register,
    )?;
    validate::derive_schemas(&mut loaded, &valid.block, valid.typed_from.as_ref());
    Ok(loaded)
}

/// Runs the command and returns the process exit code. See the module documentation for the steps.
pub fn execute<K: CancellationPort>(
    args: &RunArgs,
    cancellation: &K,
    console: &mut dyn Console,
) -> u8 {
    let json = args.json;
    if args.sample_folder.is_some() {
        clyote_runtime::log::mark_sample();
    }
    // Held until the run ends: every read of the Pipeline below takes the sample's.
    let _sample = match args
        .sample_folder
        .as_deref()
        .map(|folder| samples::open(folder, args.pipeline.as_deref()))
        .transpose()
    {
        Ok(sample) => sample,
        Err(refused) => {
            let code = refused.code;
            let failure = samples::not_started(refused);
            return start_failed(console, json, None, None, code, Some(failure));
        }
    };
    // The pipeline's limits are read first: loading may already read the origin, within them.
    let limits = limits::run_limits(&clyote_core::read_stage_limits(
        args.pipeline.as_deref(),
        clyote_core::transform::Tool::Enrich,
        args.stage.as_deref(),
    ));
    // When a pin is set, the bytes the transport settings came from are checked against it, so a
    // file that is not the pinned one never configures the run.
    let transport = clyote_core::read_pipeline_transport(args.pipeline.as_deref());
    if let Some(digest) = &transport.pipeline_sha256
        && !pipeline_digest_matches(digest, configured_pipeline_digest().as_deref())
    {
        return start_failed(
            console,
            json,
            None,
            None,
            "CLY-RUN-PIPELINE-CONFIG-MISMATCH",
            None,
        );
    }
    let Ok(mut secrets) = composition::secrets() else {
        return start_failed(
            console,
            json,
            None,
            None,
            "CLY-SECRET-BACKEND-UNAVAILABLE",
            None,
        );
    };
    let valid = match validate::check(&args.validate_args()) {
        Ok(valid) => valid,
        Err(failure) => {
            return start_failed(
                console,
                json,
                None,
                None,
                "configuration_invalid",
                Some(failure_of(failure)),
            );
        }
    };
    validate::warn_if_unpriced(&valid, console);
    validate::warn_if_time_is_short(&valid.block, None, console);
    if let Err(diagnostic) = backfill::check_names(&tables(&valid), &args.backfill) {
        return start_failed(
            console,
            json,
            None,
            None,
            "configuration_invalid",
            Some(failure_of(validate::Failure(vec![diagnostic]))),
        );
    }
    // From here every event of the process names the pipeline, including a start failure.
    panic_hook::set_pipeline(&valid.loaded.pipeline_id);
    notice::begin(&valid.loaded.pipeline_id, None);
    if !pipeline_digest_matches(
        valid.loaded.pipeline_file_sha256(),
        configured_pipeline_digest().as_deref(),
    ) {
        return start_failed(
            console,
            json,
            None,
            None,
            "CLY-RUN-PIPELINE-CONFIG-MISMATCH",
            None,
        );
    }
    // A host that may not get the login of this machine, and a model key that cannot be read, stop
    // the run before it opens or calls anything.
    if let Some(found) =
        models::refused_host(&valid.block).or_else(|| models::unreadable_key(&valid.block))
    {
        let found = validate::in_stage(found);
        console.err(&format!(
            "{}: {}: {}. No model was called.",
            found.code,
            found.path,
            found.detail.as_deref().unwrap_or_default()
        ));
        return start_failed(
            console,
            json,
            None,
            None,
            "configuration_invalid",
            Some(failure_of(validate::Failure(vec![found]))),
        );
    }
    // Local secrets are checked before the run opens anything. Cloud secrets keep their lazy
    // access, so their preflight waits for the full load.
    if secrets.is_local()
        && let Err(code) = secrets.preflight(&valid.loaded.plan)
    {
        return start_failed(console, json, None, None, code, None);
    }
    let mut clock = SystemClock::default();
    let mut loaded = match load_for_run(args, &valid) {
        Ok(loaded) => loaded,
        Err(failure) => {
            return start_failed(
                console,
                json,
                None,
                None,
                "configuration_invalid",
                Some(failure),
            );
        }
    };
    // This is a second read of the file, and it is the one the run goes on with.
    if !pipeline_digest_matches(
        loaded.pipeline_file_sha256(),
        configured_pipeline_digest().as_deref(),
    ) {
        return start_failed(
            console,
            json,
            None,
            None,
            "CLY-RUN-PIPELINE-CONFIG-MISMATCH",
            None,
        );
    }
    if let Err(code) = secrets.preflight(&loaded.plan) {
        return start_failed(console, json, None, None, code, None);
    }
    let pipeline =
        clyote_core::transform::pipeline_document(&valid.loaded.pipeline_bytes).unwrap_or_default();
    let resources = args.resources.clone().with_pipeline_defaults(&pipeline);
    if resources.apply(&mut loaded.plan, 1).is_err() {
        return resources_invalid(console, json, &resources);
    }
    let deadline_seconds = limits.elapsed.as_secs();
    // A destination of files keeps its run state in its own bucket or directory.
    let (bucket, prefix) = loaded
        .plan
        .destination()
        .map(|destination| (destination.bucket.clone(), destination.prefix.clone()))
        .unwrap_or_default();
    crate::store::remember_prefix(&loaded, &prefix);
    let generated_idempotency_key = args
        .idempotency_key
        .is_none()
        .then(|| Uuid::new_v4().to_string());
    let idempotency_key = args
        .idempotency_key
        .clone()
        .or_else(|| generated_idempotency_key.clone())
        .expect("one idempotency key was selected");
    let display_idempotency_key = generated_idempotency_key.as_deref();
    if !valid_idempotency_key(&idempotency_key) {
        return start_failed(
            console,
            json,
            None,
            None,
            "CLY-RUN-IDEMPOTENCY-KEY-INVALID",
            None,
        );
    }
    if !clyote_core::commit::valid_run_deadline(deadline_seconds) {
        return start_failed(
            console,
            json,
            None,
            display_idempotency_key,
            "deadline_invalid",
            None,
        );
    }
    if !(1..=MAX_RUNS).contains(&args.max_runs) {
        return start_failed(
            console,
            json,
            None,
            display_idempotency_key,
            "CLY-RUN-MAX-RUNS-INVALID",
            None,
        );
    }
    // The model is built once to check its settings: a refusal here is a run that cannot start.
    let models = match models::factory(&valid.block) {
        Ok(models) => models,
        Err(_) => {
            return start_failed(
                console,
                json,
                None,
                display_idempotency_key,
                "configuration_invalid",
                Some(failure_of(validate::Failure(vec![
                    clyote_enrich::Diagnostic::new(
                        "ENR-FIELD-INVALID",
                        "pipeline",
                        "/enrich/model",
                        "The model settings do not give a Vertex endpoint: check the project, the location, the name and the endpoint.",
                    ),
                ]))),
            );
        }
    };
    // The result cache and the taxonomy locks share one store of the destination.
    let results = match ProcessStores::open(&loaded, &bucket, &prefix) {
        Ok(store) => Arc::new(ResultStore::of_stage(store, &loaded, &prefix).carrying_over()),
        Err(code) => return start_failed(console, json, None, display_idempotency_key, code, None),
    };
    notice::begin(&loaded.pipeline_id, None);
    // A place this Pipeline must not use is refused before anything is read, written or paid for.
    if results.hold().is_err() {
        return start_failed(
            console,
            json,
            None,
            display_idempotency_key,
            "commit_failed",
            None,
        );
    }
    if let Err(failure) = lock_taxonomies(&valid, &loaded.pipeline_id, &results) {
        return start_failed(
            console,
            json,
            None,
            display_idempotency_key,
            "configuration_invalid",
            Some(failure),
        );
    }
    let plans = tables(&valid);
    let held = waiting::held(&plans);
    let labels = waiting::classifications(&plans);
    let stage_id = loaded.pipeline_id.clone();
    let note = |rows: Option<u64>| Wait {
        operations: &labels,
        rows,
        stage_id: &stage_id,
        max_items_per_run: item_limit(&valid.block),
        pipeline: args.pipeline.as_deref(),
        stage: args.stage.as_deref(),
    };
    // The rows a run would read from `from`, the committed cursors when `None`.
    let count = |loaded: &mut ValidatedConfiguration, from: Option<&waiting::Record>| {
        let from = from.map(|record| waiting::by_index(loaded, &record.from));
        loaded.plan.read_from(from);
        let rows = output_specs(loaded, &valid).ok().and_then(|specs| {
            let real = ProcessStores::open(loaded, &bucket, &prefix).ok()?;
            waiting::count_input(loaded, &valid, specs, &limits, Some(real))
        });
        loaded.plan.read_from(None);
        rows
    };
    if waiting::nothing_can_run(&plans) {
        let record = match waiting::read(&results, &loaded.pipeline_id) {
            Ok((record, _)) => record,
            Err(_) => {
                return start_failed(
                    console,
                    json,
                    None,
                    display_idempotency_key,
                    "commit_failed",
                    None,
                );
            }
        };
        let began = (!record.operations.is_empty()).then_some(&record);
        let rows = count(&mut loaded, began);
        let outputs_written = match ProcessStores::open(&loaded, &bucket, &prefix) {
            Ok(mut control) => waiting::written(&mut control, &loaded.pipeline_id, plans.keys()),
            Err(code) => {
                return start_failed(console, json, None, display_idempotency_key, code, None);
            }
        };
        waiting::print_blocked(
            console,
            json,
            display_idempotency_key,
            &note(rows),
            outputs_written,
        );
        return EXIT_SUCCESS;
    }
    // The installation's total (`CLYOTE_TOKEN_LIMIT`), when one is set.
    let global = match ledger::open_from_env() {
        Ok(global) => global,
        Err(refusal) => {
            return start_failed(
                console,
                json,
                None,
                display_idempotency_key,
                "configuration_invalid",
                Some(failure_of(validate::Failure(vec![
                    clyote_enrich::Diagnostic::new(
                        refusal.code,
                        "pipeline",
                        "",
                        "The installation's token limit cannot be applied.",
                    )
                    .with_detail(&refusal.message),
                ]))),
            );
        }
    };
    let batch = if valid.block.mode == clyote_enrich::Mode::Batch {
        match batch_stage(
            &valid,
            &loaded.pipeline_id,
            &loaded.destination_type,
            &bucket,
            &prefix,
            &results,
        ) {
            Ok(stage) => Some(Arc::new(stage.with_global(global.clone()))),
            Err(code) => {
                return start_failed(console, json, None, display_idempotency_key, code, None);
            }
        }
    } else {
        None
    };
    let execution_reference = cloud_run_execution_reference();
    attach_cloud_run_execution(&mut loaded, execution_reference.clone());
    panic_hook::set_pipeline(&loaded.pipeline_id);
    clyote_core::destinations::note_declared_place(
        &loaded.pipeline_id,
        &loaded.destination_type,
        &loaded.destination_bytes,
    );
    let mut runs = 0;
    loop {
        runs += 1;
        let run_id = chained_run_id(&loaded.pipeline_id, &idempotency_key, runs);
        panic_hook::set_run(&run_id);
        notice::begin(&loaded.pipeline_id, Some(&run_id));
        let attempt_id = Uuid::new_v4().to_string();
        let day = chrono::Utc::now().date_naive();
        // The instance is read only when the event is printed.
        if log::enabled("DEBUG") {
            let mut event = run_resources_event(
                &run_id,
                resources::instance_limits(),
                loaded.plan.resources(),
            );
            event["pipeline_id"] = serde_json::json!(loaded.pipeline_id);
            log::emit(&event);
        }
        emit_run_log_events(
            &loaded,
            RunLogEvent {
                run_id: &run_id,
                invocation_id: &attempt_id,
                committed_attempt_id: None,
                phase: "invocation",
                state: "started",
                error_code: None,
                http_error: None,
                execution_failure: None,
                history_error: None,
                execution_reference: execution_reference.as_deref(),
                published: None,
                step_failure: None,
            },
        );
        let totals = SharedTotals::default();
        totals.set_unpriced(valid.block.model.pricing.is_none());
        let batch_waiting = SharedWaiting::default();
        let limit_stop = SharedLimit::default();
        let failed = SharedFailure::default();
        // A run that fills analysis fields reads from the start by itself and keeps no record.
        let pass = if args.backfill.is_empty() {
            let begun = ProcessStores::open(&loaded, &bucket, &prefix)
                .and_then(|mut control| Pass::begin(&results, &mut loaded, &mut control, &held));
            match begun {
                Ok(pass) => Some(pass),
                Err(code) => {
                    return start_failed(console, json, None, display_idempotency_key, code, None);
                }
            }
        } else {
            None
        };
        let run_stats = SharedStats::default();
        // A refusal left by an earlier run of this process is not this run's.
        let _ = take_refusal();
        // Nor is a warning of the count of an earlier run.
        let _ = clyote_core::sources::warnings::take();
        let _ = clyote_core::dedup::take_by_object();
        let result = (|| {
            let owner = format!("local-{attempt_id}");
            let objects = ProcessStores::objects(&loaded, &bucket);
            let backfill: Vec<String> = args.backfill.clone();
            let producer = || -> Box<dyn OutputProducer> {
                let mut producer = EnrichProducer::new(
                    valid.block.clone(),
                    loaded.pipeline_id.clone(),
                    tables(&valid),
                    results.clone(),
                    Arc::clone(&models),
                    totals.clone(),
                )
                .with_stats(run_id.clone(), run_stats.clone())
                .with_limits(global.clone(), limit_stop.clone())
                .with_failure(failed.clone());
                if let Some(stage) = &batch {
                    producer = producer.with_batch(Arc::clone(stage), batch_waiting.clone());
                } else {
                    producer = producer.with_spend(crate::spend::Journal::new(
                        results.clone(),
                        &loaded.pipeline_id,
                        day,
                        &attempt_id,
                        valid.block.rate.max_concurrency > 1,
                    ));
                }
                producer.skip_base = loaded
                    .pipeline_dir
                    .as_deref()
                    .or_else(|| args.pipeline.as_deref().and_then(std::path::Path::parent))
                    .unwrap_or(std::path::Path::new("."))
                    .to_path_buf();
                producer.backfill = (!backfill.is_empty()).then(|| backfill.clone());
                producer.progress = args.progress;
                producer.deadline_seconds = Some(deadline_seconds);
                producer.too_short = clyote_runtime::limits::time_limit_too_short(
                    deadline_seconds,
                    valid.block.outputs.len(),
                );
                Box::new(producer)
            };
            let invocation = |producer: Box<dyn OutputProducer>| Invocation {
                loaded: &loaded,
                valid: &valid,
                run_id: &run_id,
                attempt_id: &attempt_id,
                owner: &owner,
                limits: &limits,
                deadline_seconds,
                memory_bytes: resources::transform_memory_bytes(),
                producer,
            };
            // A backfill reads the input from its start over an isolated input control so the
            // pipeline's cursor is neither read nor moved, while routing output-table commits,
            // verification and view reads to the real destination store.
            let real =
                ProcessStores::open(&loaded, &bucket, &prefix).map_err(RunFailure::Execution)?;
            if args.backfill.is_empty() {
                run_enrich_pipeline(
                    invocation(producer()),
                    real,
                    objects,
                    &mut NoHttp,
                    &mut secrets,
                    &mut clock,
                    cancellation,
                    ProductionPublication,
                )
            } else {
                let control = BackfillControl {
                    input_pipeline: loaded.pipeline_id.clone(),
                    memory: crate::plan::Overlay::fresh(),
                    real,
                };
                run_enrich_pipeline(
                    invocation(producer()),
                    control,
                    objects,
                    &mut NoHttp,
                    &mut secrets,
                    &mut clock,
                    cancellation,
                    ProductionPublication,
                )
            }
        })();
        let failed = failed.get();
        if let Some(found) = &failed {
            clyote_runtime::derived::note_refusal(found.code, None);
            console.err(&found.message);
        }
        let refusal = take_refusal();
        // What the source warns about, such as short CSV rows read as null: standard error, so a
        // reader of the JSON result gets it too.
        for warning in clyote_core::sources::warnings::take() {
            console.err(&format!("Warning: {warning}"));
        }
        let usage = totals.get();
        crate::telemetry::usage(&crate::telemetry::Usage {
            mode: "run",
            pipeline_id: &loaded.pipeline_id,
            outcome: if batch_waiting.get().is_some() {
                Outcome::WaitingForBatch
            } else if limit_stop.get().is_some() {
                Outcome::LimitReached
            } else if result.is_ok() {
                Outcome::Completed
            } else {
                Outcome::Failed
            },
            calls: usage.provider_calls,
            input_tokens: usage.input_tokens,
            output_tokens: usage.output_tokens,
            cost: usage.cost_usd,
            retries: usage.retries,
            stop_reason: notice::first_stop().map(Stop::name),
        });
        // A window that waits for its batch jobs committed nothing, and that is no failure.
        if let Some(found) = batch_waiting.get() {
            emit_run_log_events(
                &loaded,
                RunLogEvent {
                    run_id: &run_id,
                    invocation_id: &attempt_id,
                    committed_attempt_id: None,
                    phase: "run",
                    state: WAITING_FOR_BATCH,
                    error_code: None,
                    http_error: None,
                    execution_failure: None,
                    history_error: None,
                    execution_reference: execution_reference.as_deref(),
                    published: None,
                    step_failure: None,
                },
            );
            print_waiting(
                console,
                json,
                &run_id,
                display_idempotency_key,
                &found,
                &totals.get(),
            );
            return EXIT_SUCCESS;
        }
        // A window that stopped at a token total published nothing, and that is no failure: the
        // paid results are in the cache, and a scheduler must not retry in a loop.
        if let Some(found) = limit_stop.get() {
            emit_limit_event(&loaded.pipeline_id, &run_id, &found);
            print_limit(
                console,
                json,
                &run_id,
                display_idempotency_key,
                &found,
                &totals.get(),
            );
            return EXIT_SUCCESS;
        }
        let (terminal_state, error_code) = clyote_core::commit::run_outcome_state(&result);
        let committed_attempt_id = committed_attempt(&result);
        emit_run_log_events(
            &loaded,
            RunLogEvent {
                run_id: &run_id,
                invocation_id: &attempt_id,
                committed_attempt_id,
                phase: "run",
                state: terminal_state,
                error_code,
                http_error: result
                    .as_ref()
                    .ok()
                    .and_then(|(manifest, _)| manifest.http_error.as_ref()),
                execution_failure: result
                    .as_ref()
                    .ok()
                    .and_then(|(manifest, _)| manifest.execution_failure.as_ref()),
                history_error: result
                    .as_ref()
                    .err()
                    .and_then(RunFailure::history_diagnostic),
                execution_reference: execution_reference.as_deref(),
                published: result
                    .as_ref()
                    .ok()
                    .and_then(|(manifest, _)| idle_published(manifest)),
                step_failure: None,
            },
        );
        // The output tables merged one committed file at a time, of a run that committed.
        let merged = take_merged_by_file(&run_id, &loaded.pipeline_id, &result);
        // The code of a failed run borrows from the result, which the match below takes apart.
        let failure_exit = run_failure_exit_code(terminal_state, error_code);
        match result {
            Ok((manifest, reused)) => {
                // After the output commit only: a run that failed, or that found its outcome already
                // stored, leaves no stats, so nothing is counted twice.
                if manifest.status == TerminalStatus::Succeeded
                    && !reused
                    && manifest.idle.is_none()
                {
                    record_run(&valid, &loaded.pipeline_id, &results, &run_stats);
                }
                let totals = totals.get();
                if manifest.status == TerminalStatus::Succeeded
                    && !reused
                    && let Some(pass) = &pass
                    && let Err(detail) = pass.settle(&results, &loaded.pipeline_id, &held)
                {
                    console.err(&format!(
                        "The record of the waiting rows was not cleared, so the next run reads them again: {detail}"
                    ));
                }
                if runs_again(&manifest, runs, args.max_runs, cancellation.is_cancelled()) {
                    if !json {
                        print_result(
                            console,
                            &manifest,
                            false,
                            reused,
                            display_idempotency_key,
                            &totals,
                            &note(None),
                            None,
                            None,
                            &merged,
                        );
                    }
                    continue;
                }
                // What still waits, counted after the commit.
                let rows = pass
                    .as_ref()
                    .filter(|_| !held.is_empty() && manifest.status == TerminalStatus::Succeeded)
                    .and_then(|pass| count(&mut loaded, Some(&pass.record)));
                if json && runs > 1 {
                    let mut value = result::run_result_value_with(
                        &manifest,
                        reused,
                        display_idempotency_key,
                        object_manifest_uri,
                    );
                    value["runs"] = json!(runs);
                    add_totals(&mut value, &totals, &labels);
                    add_rows_waiting(&mut value, rows);
                    mark_merged_by_file(&mut value, &merged);
                    mark_refusal(&mut value, &manifest, reused, refusal.as_ref());
                    add_message(&mut value, &manifest, reused, failed.as_ref());
                    console.out(&value.to_string());
                } else {
                    print_result(
                        console,
                        &manifest,
                        json,
                        reused,
                        display_idempotency_key,
                        &totals,
                        &note(rows),
                        refusal.as_ref(),
                        failed.as_ref(),
                        &merged,
                    );
                }
                // A stored outcome returned for the same key keeps its own status.
                let outcome = match manifest.status {
                    TerminalStatus::Succeeded => "succeeded",
                    TerminalStatus::Failed => "failed",
                    TerminalStatus::Cancelled => "cancelled",
                };
                if let Some(code) = failed_exit_code(outcome) {
                    return code;
                }
            }
            Err(failure) => {
                // The refusal of the stage says more than the closed word of the failure.
                let code = refusal
                    .as_ref()
                    .filter(|_| failure.safe_code() == "execution_failed")
                    .map_or(failure.safe_code(), |refusal| refusal.code.as_str());
                // A run past its time limit can have no run record to print: its JSON still
                // carries the sentence of the stage, as a recorded failure does.
                let said = failed.as_ref().filter(|failed| json && failed.code == code);
                result::print_run_error_with_history(
                    console,
                    json && said.is_none(),
                    Some(&run_id),
                    display_idempotency_key,
                    code,
                    None,
                    failure.history_diagnostic(),
                );
                if let Some(failed) = said {
                    let mut value = result::run_error_value(
                        Some(&run_id),
                        display_idempotency_key,
                        code,
                        None,
                        failure.history_diagnostic(),
                    );
                    value["message"] = json!(failed.message);
                    console.out(&value.to_string());
                }
                return failure_exit;
            }
        }
        break;
    }
    EXIT_SUCCESS
}

/// The batch step of the pipeline: the provider's job API, the large objects beside the control
/// records, and the records. A refusal is the safe code of a run that cannot start.
fn batch_stage(
    valid: &Valid,
    pipeline: &str,
    destination_type: &str,
    bucket: &str,
    prefix: &str,
    results: &Arc<ResultStore<DestinationStore>>,
) -> Result<BatchStage, &'static str> {
    let config = valid.block.batch.ok_or("configuration_invalid")?;
    let port = models::batch_port(&valid.block).map_err(|_| "configuration_invalid")?;
    let blobs: Arc<dyn Blobs> = match destination_type {
        GCS => Arc::new(GcsBlobs::new(bucket, composition::gcs_client()?)),
        LOCAL => Arc::new(LocalBlobs::new(std::path::Path::new(bucket))),
        // The job files of a batch are objects the provider reads: a Cloud Storage bucket, or a
        // local directory for a local provider. Every other destination refuses batch mode.
        _ => return Err(clyote_core::destinations::OPERATION_UNSUPPORTED),
    };
    let store = Arc::new(BatchStore::new(
        Arc::clone(results),
        blobs,
        pipeline,
        &hidden_root(prefix),
    ));
    Ok(BatchStage::new(config, store, port, results.clone()))
}

/// The result of a run that ended waiting for its batch jobs: nothing committed, exit code 0.
fn print_waiting(
    console: &mut dyn Console,
    json: bool,
    run_id: &str,
    idempotency_key: Option<&str>,
    waiting: &Waiting,
    totals: &Totals,
) {
    if json {
        let mut value = json!({
            "run_id": run_id,
            "status": WAITING_FOR_BATCH,
            "reused": false,
            "outputs": [],
            "batch": {
                "open_jobs": waiting.open_jobs,
                "queued_calls": waiting.queued_calls,
                "submitted_job": waiting.submitted,
            },
        });
        if let Some(key) = idempotency_key {
            value["idempotency_key"] = json!(key);
        }
        add_totals(&mut value, totals, &[]);
        console.out(&value.to_string());
    } else {
        console.out(&format!(
            "Waiting for batch: {} job(s) open, {} call(s) not yet submitted. Nothing was committed.",
            waiting.open_jobs, waiting.queued_calls
        ));
    }
}

/// The URI of the run's manifest object, in the form its destination type gives its objects:
/// `gs://` for GCS, `file://` for a local directory.
fn object_manifest_uri(manifest: &RunManifest) -> Option<String> {
    // A declared control location holds the run records: there is none beside the data.
    if clyote_core::destinations::declared_record_location(&manifest.pipeline_id).is_some() {
        return None;
    }
    let configuration = &manifest.configuration;
    // The destination's own runtime names its manifest object; one without a runtime of its own
    // gives its objects the URI its contract names.
    clyote_core::destinations::runtime(&configuration.destination_type)
        .and_then(|runtime| {
            runtime.manifest_uri(
                &configuration.destination_bucket,
                &manifest.pipeline_id,
                &manifest.run_id,
            )
        })
        .or_else(|| {
            clyote_core::destinations::object_uri(
                &configuration.destination_type,
                &configuration.destination_bucket,
                &clyote_core::commit::run_manifest_path(&manifest.pipeline_id, &manifest.run_id),
            )
        })
}

fn object_output_lines(manifest: &RunManifest) -> Vec<String> {
    let mut lines = Vec::with_capacity(manifest.outputs.len() + 1);
    if let Some(location) =
        clyote_core::destinations::declared_record_location(&manifest.pipeline_id)
    {
        lines.push(format!("Run record: in the control location {location}"));
    } else if let Some(uri) = object_manifest_uri(manifest) {
        lines.push(format!("Run record: {uri}"));
    }
    for output in &manifest.outputs {
        lines.push(format!("Committed output: {}", output.uri));
    }
    lines
}

/// The totals of the run as fields of the JSON result.
///
/// A run that committed rows while a smart classification had no approved taxonomy reports
/// `waiting_for_taxonomy` instead of `succeeded`, with the operations that wait: the rows are
/// committed, their classification columns are null, and the exit code stays 0.
pub(crate) fn add_totals(value: &mut Value, totals: &Totals, waiting: &[String]) {
    if !waiting.is_empty() && value["status"] == "succeeded" && value["idle"] != true {
        value["status"] = json!(clyote_enrich::WAITING_FOR_TAXONOMY);
        value["waiting_operations"] = json!(waiting);
    }
    value["provider_calls"] = json!(totals.provider_calls);
    value["cache_hits"] = json!(totals.cache_hits);
    value["cost_usd"] = json!(totals.cost_usd);
    if totals.unpriced {
        value["cost_unknown"] = json!(true);
    }
    value["skipped"] = json!(totals.skips.total());
    value["skipped_reasons"] = totals.skips.to_json();
    value["items"] = json!(totals.items);
    if totals.items_failed > 0 {
        value["rows_failed"] = json!(totals.items_failed);
    }
    value["input_tokens"] = json!(totals.input_tokens);
    value["output_tokens"] = json!(totals.output_tokens);
}

fn add_rows_waiting(value: &mut Value, rows: Option<u64>) {
    if let Some(rows) = rows {
        value["rows_waiting"] = json!(rows);
    }
}

#[allow(clippy::too_many_arguments)]
fn print_result(
    console: &mut dyn Console,
    manifest: &RunManifest,
    json: bool,
    reused: bool,
    idempotency_key: Option<&str>,
    totals: &Totals,
    wait: &Wait<'_>,
    refusal: Option<&Refusal>,
    failed: Option<&Failure>,
    merged: &[clyote_core::dedup::ByObjectReport],
) {
    result::print_run_result_with(
        console,
        manifest,
        json,
        reused,
        idempotency_key,
        false,
        &Default::default(),
        &Default::default(),
        object_manifest_uri,
        object_output_lines,
        |value| {
            add_totals(value, totals, wait.operations);
            add_rows_waiting(value, wait.rows);
            mark_merged_by_file(value, merged);
            mark_refusal(value, manifest, reused, refusal);
            add_message(value, manifest, reused, failed);
        },
    );
    if !json {
        for table in merged {
            console.out(&table.sentence());
        }
        // Rows that do not fit their table: say under the code what to change, and that a repeat
        // does not pay again.
        if manifest.safe_error_code.as_deref()
            == Some(clyote_core::execution::CODE_OUTPUT_ROWS_INVALID)
        {
            for line in
                clyote_core::diagnostic_hint_lines(clyote_core::execution::CODE_OUTPUT_ROWS_INVALID)
            {
                console.err(&line);
            }
        }
        if !wait.operations.is_empty() {
            for line in wait.lines(false) {
                console.out(&line);
            }
        }
        let rows = if totals.items_failed > 0 {
            let enriched = totals
                .items
                .saturating_sub(totals.items_failed + totals.items_skipped_too_large);
            format!(
                "{enriched} of {} row(s), {} failed",
                totals.items, totals.items_failed
            )
        } else {
            format!("{} row(s)", totals.items)
        };
        console.out(&format!(
            "Enriched {rows}, skipped {}: {} model call(s), {} cache hit(s), {}.",
            totals.skips.total(),
            totals.provider_calls,
            totals.cache_hits,
            crate::cost::amount(totals.cost_usd, totals.unpriced)
        ));
        if totals.items_cut > 0 {
            console.err(&format!(
                "{} row(s): {}",
                totals.items_cut,
                crate::refused::RAISE_CONTEXT
            ));
        }
    }
}

/// The sentence that says why the model's answers failed the run, in its result.
fn add_message(value: &mut Value, manifest: &RunManifest, reused: bool, failed: Option<&Failure>) {
    if let Some(failed) = failed
        && !reused
        && manifest.status == TerminalStatus::Failed
    {
        value["message"] = json!(failed.message);
    }
}

/// The result of a run that this process saw fail at a refusal of its stage names that refusal.
fn mark_refusal(
    value: &mut Value,
    manifest: &RunManifest,
    reused: bool,
    refusal: Option<&Refusal>,
) {
    if let Some(refusal) = refusal
        && !reused
        && manifest.status == TerminalStatus::Failed
    {
        refusal.mark(value);
    }
}

pub(crate) mod backfill;
use backfill::BackfillControl;
pub(crate) mod waiting;
use waiting::{Pass, Wait};
