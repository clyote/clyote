//! `clyote ops migrate`: move the data of a pipeline's destination to the current output contract
//! version, in place, one version at a time.
//!
//! Object destinations (local, GCS, S3, Azure Blob) have each committed part rewritten under a new
//! commit with the renamed column; table destinations rename the column with their own
//! `ALTER TABLE`. The version is recorded last, so a run that stopped halfway is finished by
//! running the command again. With `--plan` nothing is written, renamed or deleted; otherwise the
//! person is asked, or `--yes` given.
//!
//! The Pipeline file may also declare stages (`transform` for `clyote-transform`, `enrich` for
//! `clyote enrich`). A stage keeps its state in a pipeline of its own, `<stage>`, and writes each
//! output table through the pipeline `<stage>--<table>`, so the command migrates those too (see
//! [`super::migrate_stages`]): each is moved exactly as the Pipeline's own destination is, and a
//! stage that never ran, or an output it never wrote, is reported as holding nothing.
use super::migrate_stages::{self, Found, Target};
use clyote_core::commit::{
    self, CommitControlPort, CommitError, DataVersion, MIGRATION_IDENTITY_UNAVAILABLE,
    MIGRATION_UNSUPPORTED, Step, VERSION_NEWER,
};
use clyote_core::destinations::{
    ContractMigration, ContractRenameRequest, ControlAccess, ControlOpenError, ControlRequest,
    StoreAccess, StoreRefusal, StoreRequest,
};
use clyote_core::diagnostic_registry::with_hint;
use clyote_core::output_contract::CONTRACT_VERSION;
use clyote_runtime::exit::{EXIT_FAILURE, EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::pipeline_arg::{self, PipelineName};
use clyote_runtime::{consent, log, telemetry};
use serde_json::{Value, json};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

#[derive(clap::Args)]
pub(crate) struct MigrateArgs {
    #[command(flatten)]
    name: PipelineName,
    /// The Pipeline whose destination is migrated.
    #[arg(long, hide = true)]
    pipeline: Option<PathBuf>,
    /// Report what would be rewritten or renamed, and write, rename and delete nothing.
    #[arg(long, conflicts_with = "yes")]
    plan: bool,
    /// Migrate without asking. Needed without a terminal.
    #[arg(long)]
    yes: bool,
    /// Total deadline of the command (1 to 604800 seconds).
    #[arg(long, default_value_t = 3600)]
    timeout_seconds: u64,
    /// Print the result as JSON.
    #[arg(long)]
    json: bool,
}

/// A command that stopped: the exit code, and the document that names why.
struct Failure {
    exit: u8,
    value: Value,
}

impl Failure {
    /// Nothing was changed: the command refused before its first write.
    fn refused(value: Value) -> Self {
        Self {
            exit: EXIT_NOT_STARTED,
            value,
        }
    }
}

/// What one step did.
struct StepReport {
    from: u32,
    to: u32,
    streams: Vec<Value>,
    lines: Vec<String>,
    /// Superseded parts of an earlier attempt that this one deleted.
    parts_settled: u64,
}

/// What the command did, for both output modes.
struct Report {
    mode: &'static str,
    /// The version the data had; `None` for a destination with no data.
    from: Option<u32>,
    steps: Vec<StepReport>,
    /// Steps a plan did not report because they start from data it did not change.
    steps_remaining: usize,
}

impl Report {
    /// A pipeline that has nothing stored: no control state, so no version and no step.
    fn nothing_stored() -> Self {
        Self {
            mode: "none",
            from: None,
            steps: Vec::new(),
            steps_remaining: 0,
        }
    }

    /// `new`: the destination holds no data. `current`: it already had the current version.
    /// `planned`: a dry run. `migrated`: the steps were applied and each version recorded.
    fn status(&self, dry_run: bool) -> &'static str {
        match self.from {
            None => "new",
            Some(version) if version >= CONTRACT_VERSION => "current",
            Some(_) if dry_run => "planned",
            Some(_) => "migrated",
        }
    }
}

/// What became of one pipeline of a stage: its own, or one of its output tables.
struct StageReport {
    target: Target,
    report: Report,
}

impl StageReport {
    fn label(&self) -> String {
        match &self.target.table {
            None => format!("Stage {} ({})", self.target.stage, self.target.tool.key()),
            Some(table) => format!(
                "Stage {} ({}), output {table}, pipeline {}",
                self.target.stage,
                self.target.tool.key(),
                self.target.loaded.pipeline_id
            ),
        }
    }
}

/// What the command did: the Pipeline's own report, then one report for each pipeline of its
/// stages.
struct Outcome {
    pipeline: Report,
    stages: Vec<StageReport>,
    /// The stages that write to a destination no stage writes to: nothing of theirs can exist.
    skipped: Vec<migrate_stages::Skipped>,
}

/// The stage names of the failure event and counter. A closed set.
mod stage {
    pub(super) const OPEN: &str = "open";
    pub(super) const RECOVER: &str = "recover";
    pub(super) const VERSION: &str = "version";
    pub(super) const IDENTITY: &str = "identity";
    pub(super) const REWRITE: &str = "rewrite";
    pub(super) const OBJECTS: &str = "objects";
    pub(super) const TABLES: &str = "tables";
    pub(super) const EXTERNAL: &str = "external";
    pub(super) const RECORD: &str = "record";
}

fn count(
    name: &'static str,
    unit: &'static str,
    value: u64,
    attribute: (&'static str, &'static str),
) {
    #[cfg(feature = "otel-otlp")]
    if let Some(meter) = telemetry::meter() {
        meter
            .u64_counter(name)
            .with_unit(unit)
            .build()
            .add(value, &[telemetry::KeyValue::new(attribute.0, attribute.1)]);
    }
    #[cfg(not(feature = "otel-otlp"))]
    let _ = (name, unit, value, attribute);
}

/// One failure path: a structured event and a count, both with closed values only.
fn note_failure(stage: &'static str, code: &str) {
    count("clyote.migrate.failures", "{failure}", 1, ("stage", stage));
    log::emit(&json!({
        "event": "clyote_migrate_failed",
        "severity": "ERROR",
        "stage": stage,
        "code": code,
    }));
}

fn failed(stage: &'static str, error: &CommitError) -> Failure {
    let cause = clyote_runtime::exit::operator_commit_error(error);
    note_failure(stage, cause);
    match error {
        // A run holds the pipeline: nothing was changed, and the command runs again when it ends.
        CommitError::LeaseAlreadyHeld => Failure::refused(json!({"code": "pipeline_active"})),
        // The destination holds a store a 0.1.x release wrote: nothing is moved, as for a newer one.
        CommitError::FormerNameStore => {
            Failure::refused(json!({"code": commit::FORMER_NAME_STORE}))
        }
        _ => Failure {
            exit: EXIT_FAILURE,
            value: json!({"code": "migrate_failed", "stage": stage, "cause": cause}),
        },
    }
}

fn unavailable(stage: &'static str) -> Failure {
    note_failure(stage, "migrate_unavailable");
    Failure::refused(json!({"code": "migrate_unavailable", "stage": stage}))
}

pub(crate) fn migrate(args: MigrateArgs) -> ExitCode {
    const COMMAND: &str = "ops migrate";
    let mut pipeline = args.pipeline.clone();
    let pipeline = match args
        .name
        .apply(&mut pipeline, COMMAND, args.json)
        .and_then(|()| pipeline_arg::require(pipeline, COMMAND))
    {
        Ok(path) => path,
        Err(code) => return code,
    };
    let loaded = match super::load_pipeline(Some(&pipeline)) {
        Ok(loaded) => loaded,
        Err(failure) => {
            return finish(
                args.json,
                args.plan,
                Err(Failure::refused(
                    clyote_runtime::load::operator_configuration_refusal(&failure),
                )),
            );
        }
    };
    // Every pipeline of every stage is found, and every document loads, before the first write.
    let found = match migrate_stages::find(&pipeline, &loaded) {
        Ok(found) => found,
        Err(failure) => {
            return finish(
                args.json,
                args.plan,
                Err(Failure::refused(
                    clyote_runtime::load::operator_configuration_refusal(&failure),
                )),
            );
        }
    };
    if !args.plan {
        let question = format!(
            "This rewrites committed data of pipeline {} and of its stages to output contract \
             version {CONTRACT_VERSION}; --plan says what would change. Continue?",
            loaded.pipeline_id
        );
        if let Err(exit) = consent::require(args.yes, &question, COMMAND, args.json) {
            return exit.0;
        }
    }
    // The child span of the `clyote-ops.migrate` span that `main` opens and counts: one for the whole
    // command, whatever the number of pipelines it moves (the Pipeline's own, each stage, each
    // output). It carries the outcome and the mode of the Pipeline's own destination, and is not
    // counted a second time.
    let operation = telemetry::Operation::start("clyote.migrate", &[]);
    let result = run_all(&args, &loaded, found);
    let outcome = if result.is_ok() {
        "succeeded"
    } else {
        "failed"
    };
    let mode = result.as_ref().map_or("none", |done| done.pipeline.mode);
    operation.finish_span(outcome, &[("mode", mode)]);
    finish(args.json, args.plan, result)
}

/// The Pipeline's own destination, then each pipeline of each stage in the order the file declares
/// them. The first failure stops the command: what was migrated before it stays migrated, and
/// running the command again finds those current and goes on.
fn run_all(
    args: &MigrateArgs,
    loaded: &clyote_core::ValidatedConfiguration,
    found: Found,
) -> Result<Outcome, Failure> {
    let pipeline = run(args, loaded)?;
    let mut stages = Vec::with_capacity(found.targets.len());
    for target in found.targets {
        let report = match run(args, &target.loaded) {
            Ok(report) => report,
            // A stage that never ran, or an output it never wrote, has no control state yet.
            Err(failure) if failure.value["code"] == "pipeline_not_found" => {
                Report::nothing_stored()
            }
            Err(mut failure) => {
                failure.value["pipeline_id"] = json!(target.loaded.pipeline_id);
                return Err(failure);
            }
        };
        stages.push(StageReport { target, report });
    }
    Ok(Outcome {
        pipeline,
        stages,
        skipped: found.skipped,
    })
}

fn run(
    args: &MigrateArgs,
    loaded: &clyote_core::ValidatedConfiguration,
) -> Result<Report, Failure> {
    if !commit::valid_segment(&loaded.pipeline_id) || !(1..=604_800).contains(&args.timeout_seconds)
    {
        note_failure(stage::OPEN, "migrate_scope_invalid");
        return Err(Failure::refused(json!({"code": "migrate_scope_invalid"})));
    }
    let timeout = Duration::from_secs(args.timeout_seconds);
    let runtime =
        clyote_core::destinations::runtime(&loaded.destination_type).ok_or_else(|| {
            note_failure(
                stage::OPEN,
                clyote_core::destinations::OPERATION_UNSUPPORTED,
            );
            Failure::refused(json!({
                "code": clyote_core::destinations::OPERATION_UNSUPPORTED,
                "destination_type": loaded.destination_type,
            }))
        })?;
    match runtime.contract_migration() {
        ContractMigration::Unsupported => {
            note_failure(stage::OPEN, MIGRATION_UNSUPPORTED);
            Err(Failure::refused(json!({
                "code": MIGRATION_UNSUPPORTED,
                "destination_type": loaded.destination_type,
            })))
        }
        ContractMigration::Objects => objects(args, loaded, timeout),
        ContractMigration::Tables => {
            let control = match open_control(loaded, args.plan) {
                Ok(control) => control,
                // A destination with no control store (ClickHouse) records no version: the
                // renames are idempotent by the column names the tables hold.
                Err(ControlOpenError::Unsupported) => {
                    return versionless_tables(args, loaded, &*runtime);
                }
                Err(error) => return Err(control_failure(loaded, error)),
            };
            let mut control = control.ok_or_else(|| nothing_stored(loaded))?;
            let mut secrets = clyote_runtime::composition::LazySecrets::default();
            let database = runtime.control_database_path(loaded);
            walk(
                &mut control,
                loaded,
                args,
                timeout,
                "tables",
                |control, step| {
                    // A run that holds the pipeline is refused before any table is touched: the
                    // identities below are moved only when no run holds it, and columns renamed
                    // first would be left under a run that is still writing them.
                    commit::require_no_active_run(control, &loaded.pipeline_id, timeout)
                        .map_err(|error| failed(stage::EXTERNAL, &error))?;
                    let tables = external_tables(control, &loaded.pipeline_id, timeout)?;
                    let renamed = runtime
                        .rename_contract_columns(ContractRenameRequest {
                            loaded,
                            secrets: &mut secrets,
                            control_database: database.as_deref(),
                            tables: &tables,
                            renames: step.renames,
                            dry_run: args.plan,
                        })
                        .map_err(rename_failure)?;
                    let mut report = table_step(step, &renamed, args.plan);
                    adopt_identities(control, loaded, step, args, timeout, &mut report)?;
                    Ok(report)
                },
            )
        }
        ContractMigration::VersionOnly => {
            // A destination with no control store keeps no version to record.
            let control = match open_control(loaded, args.plan) {
                Ok(control) => control,
                Err(ControlOpenError::Unsupported) => None,
                Err(error) => return Err(control_failure(loaded, error)),
            };
            let Some(mut control) = control else {
                return Ok(Report {
                    mode: "version_only",
                    from: None,
                    steps: Vec::new(),
                    steps_remaining: 0,
                });
            };
            walk(
                &mut control,
                loaded,
                args,
                timeout,
                "version_only",
                |control, step| {
                    let mut report = StepReport {
                        from: step.from,
                        to: step.to,
                        streams: Vec::new(),
                        lines: Vec::new(),
                        parts_settled: 0,
                    };
                    adopt_identities(control, loaded, step, args, timeout, &mut report)?;
                    Ok(report)
                },
            )
        }
    }
}

fn nothing_stored(loaded: &clyote_core::ValidatedConfiguration) -> Failure {
    Failure::refused(json!({
        "code": "pipeline_not_found",
        "message": format!(
            "no control state for pipeline {} in the destination: it has not run yet",
            loaded.pipeline_id
        ),
    }))
}

/// The failure of a destination that could not rename the columns of one step.
fn rename_failure(code: &'static str) -> Failure {
    note_failure(stage::TABLES, code);
    let mut value = json!({
        "code": "migrate_failed",
        "stage": stage::TABLES,
        "cause": code,
    });
    // Three causes have a precise instruction that no registry hint can hold.
    let message = match code {
        "databricks_column_mapping_required" => Some(
            "A table has no column mapping, so Delta cannot rename its column, and Clyote does not change the table protocol itself. After you check that every reader of the table supports reader version 2, run ALTER TABLE <catalog>.<schema>.<table> SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5') on each table of the pipeline, then run this command again.",
        ),
        "migrate_columns_conflict" => Some(
            "A table holds both the old and the new column, so renaming would lose one of them. Merge the two columns or drop the one you do not need, then run this command again.",
        ),
        "migrate_column_dependency" => Some(
            "Something that Clyote does not make again depends on a column the migration renames: in SQL Server a view, function or procedure that reads it, a computed column or filtered index over it, or a check other than its own JSON check; in DuckDB an index that names it. Nothing was changed. Drop that object, run this command again, then create it again over the new column name.",
        ),
        _ => None,
    };
    if let Some(message) = message {
        value["message"] = json!(message);
    }
    Failure {
        exit: EXIT_FAILURE,
        value,
    }
}

/// The report of one step over the tables the destination answered for, with the count of the
/// tables it renamed.
fn table_step(
    step: &Step,
    renamed: &[clyote_core::destinations::TableRename],
    dry_run: bool,
) -> StepReport {
    let mut report = StepReport {
        from: step.from,
        to: step.to,
        streams: Vec::new(),
        lines: Vec::new(),
        parts_settled: 0,
    };
    for table in renamed {
        report.streams.push(json!({
            "stream": table.stream,
            "table": table.table,
            "missing": table.missing,
            "renamed": table.renamed.iter()
                .map(|(from, to)| json!({"from": from, "to": to}))
                .collect::<Vec<_>>(),
        }));
        report.lines.push(table_line(table, dry_run));
        if !dry_run && !table.renamed.is_empty() {
            count(
                "clyote.migrate.tables_renamed",
                "{table}",
                1,
                ("mode", "tables"),
            );
        }
    }
    report
}

/// A table destination that keeps no control store: the destination names its tables from the
/// pipeline and renames the columns it still finds under their old names, step by step. No
/// version is recorded, so the report's `from` is the current version when nothing was renamed.
fn versionless_tables(
    args: &MigrateArgs,
    loaded: &clyote_core::ValidatedConfiguration,
    runtime: &dyn clyote_core::destinations::DestinationRuntime,
) -> Result<Report, Failure> {
    let mut secrets = clyote_runtime::composition::LazySecrets::default();
    let mut report = Report {
        mode: "tables",
        from: Some(CONTRACT_VERSION),
        steps: Vec::new(),
        steps_remaining: 0,
    };
    for step in commit::STEPS.iter() {
        let renamed = runtime
            .rename_contract_columns(ContractRenameRequest {
                loaded,
                secrets: &mut secrets,
                control_database: None,
                tables: &[],
                renames: step.renames,
                dry_run: args.plan,
            })
            .map_err(rename_failure)?;
        if renamed.iter().any(|table| !table.renamed.is_empty()) {
            report.from = Some(report.from.map_or(step.from, |from| from.min(step.from)));
            report.steps.push(table_step(step, &renamed, args.plan));
        }
    }
    Ok(report)
}

fn table_line(table: &clyote_core::destinations::TableRename, dry_run: bool) -> String {
    let stream = clyote_runtime::table::clean(&table.stream);
    if table.missing {
        return format!(
            "Stream {}: table {} does not exist yet.",
            stream, table.table
        );
    }
    if table.renamed.is_empty() {
        return format!(
            "Stream {}: table {} already has the current column names.",
            stream, table.table
        );
    }
    let names = table
        .renamed
        .iter()
        .map(|(from, to)| format!("{from} to {to}"))
        .collect::<Vec<_>>()
        .join(", ");
    let names = clyote_runtime::table::clean(&names);
    let verb = if dry_run { "would rename" } else { "renamed" };
    format!(
        "Stream {}: {verb} {names} in table {}.",
        stream, table.table
    )
}

/// The control store of the destination: opened for reading only by a dry run. `None` when it
/// holds nothing yet.
fn open_control(
    loaded: &clyote_core::ValidatedConfiguration,
    dry_run: bool,
) -> Result<Option<clyote_core::destinations::ControlHandle>, ControlOpenError> {
    let mut secrets = clyote_runtime::composition::LazySecrets::default();
    match clyote_core::destinations::open_control(ControlRequest {
        loaded,
        secrets: &mut secrets,
        configured_bucket: std::env::var(clyote_core::product::env::CONTROL_BUCKET).ok(),
        access: if dry_run {
            ControlAccess::ReadOnly
        } else {
            ControlAccess::ReadWrite
        },
    }) {
        Err(ControlOpenError::Unsupported) => open_declared_control(loaded, &mut secrets),
        other => other,
    }
}

/// The control store a destination document declares in its `control` block (a message or sheet
/// destination keeps its commit pointer there), for a type that has no control store of its own.
/// `Unsupported` when the document declares none; `None` when the declared location holds nothing.
fn open_declared_control(
    loaded: &clyote_core::ValidatedConfiguration,
    secrets: &mut clyote_runtime::composition::LazySecrets,
) -> Result<Option<clyote_core::destinations::ControlHandle>, ControlOpenError> {
    let document: Value = serde_json::from_slice(&loaded.destination_bytes)
        .map_err(|_| ControlOpenError::Invalid("destination_invalid"))?;
    let location = clyote_core::destinations::ControlLocation::parse(&document)
        .map_err(|_| ControlOpenError::Invalid("destination_invalid"))?
        .ok_or(ControlOpenError::Unsupported)?;
    match location.open(secrets, StoreAccess::ExistingOnly) {
        Ok(store) => Ok(Some(clyote_core::destinations::ControlHandle::new(
            store, "control",
        ))),
        Err("destination_control_unavailable") => Ok(None),
        Err(code) => Err(ControlOpenError::Invalid(code)),
    }
}

fn control_failure(
    loaded: &clyote_core::ValidatedConfiguration,
    error: ControlOpenError,
) -> Failure {
    match error {
        ControlOpenError::Unsupported => {
            note_failure(stage::OPEN, MIGRATION_UNSUPPORTED);
            Failure::refused(json!({
                "code": MIGRATION_UNSUPPORTED,
                "destination_type": loaded.destination_type,
            }))
        }
        ControlOpenError::Invalid(_) => {
            note_failure(stage::OPEN, "CLY-CONFIGURATION-INVALID");
            Failure::refused(json!({"code": "CLY-CONFIGURATION-INVALID"}))
        }
        ControlOpenError::Unavailable => unavailable(stage::OPEN),
    }
}

/// The tables the commit pointer holds, by stream key.
fn external_tables(
    control: &mut impl CommitControlPort,
    pipeline_id: &str,
    timeout: Duration,
) -> Result<Vec<(String, commit::ExternalTableRef)>, Failure> {
    let pointer = commit::read_pointer_snapshot(control, pipeline_id, timeout)
        .map_err(|error| failed(stage::VERSION, &error))?;
    Ok(pointer
        .map(|pointer| {
            pointer
                .external_streams
                .into_iter()
                .map(|(stream, view)| (stream, view.target))
                .collect()
        })
        .unwrap_or_default())
}

/// Moves the identity of every table stream to the current version's: the columns keep their
/// types, so the format changes, and the schema identity too where the destination hashes the
/// columns of the contract (the document that identity names, with the step's renames applied,
/// must hash to the current one).
fn adopt_identities(
    control: &mut impl CommitControlPort,
    loaded: &clyote_core::ValidatedConfiguration,
    step: &Step,
    args: &MigrateArgs,
    timeout: Duration,
    report: &mut StepReport,
) -> Result<(), Failure> {
    let adopted = commit::adopt_external_identities(
        control,
        &loaded.pipeline_id,
        &loaded.output_identity,
        step.renames,
        args.plan,
        timeout,
    )
    .map_err(|error| failed(stage::EXTERNAL, &error))?;
    for stream in &adopted.streams {
        report
            .streams
            .push(json!({"stream": stream, "identity": "moved"}));
    }
    Ok(())
}

/// Walks the data from the version it has to the current one, one step at a time, recording each
/// version after its step. A dry run reports the first step only: later steps start from data the
/// first would have changed.
fn walk<C: CommitControlPort>(
    control: &mut C,
    loaded: &clyote_core::ValidatedConfiguration,
    args: &MigrateArgs,
    timeout: Duration,
    mode: &'static str,
    mut apply: impl FnMut(&mut C, &Step) -> Result<StepReport, Failure>,
) -> Result<Report, Failure> {
    // The version first, and before anything is written: a destination a newer build wrote is not
    // touched by this one, not even to recover a run that stopped there.
    let found = commit::read_data_version(control, &loaded.pipeline_id, timeout)
        .map_err(|error| failed(stage::VERSION, &error))?;
    let from = match found {
        DataVersion::New => {
            return Ok(Report {
                mode,
                from: None,
                steps: Vec::new(),
                steps_remaining: 0,
            });
        }
        DataVersion::Version(version) => version,
    };
    if from > CONTRACT_VERSION {
        note_failure(stage::VERSION, VERSION_NEWER);
        return Err(Failure::refused(json!({
            "code": VERSION_NEWER,
            "version": from,
            "supported_version": CONTRACT_VERSION,
        })));
    }
    // A run that stopped with its lease unexpired is a run the next version check would refuse:
    // recover it, so the data is not held by a run no process owns. A run still alive is refused
    // by the step itself. Recovery changes no version, so the one read above stands. Only a
    // pipeline that a run holds is recovered: recovery of one that no run holds would still write
    // the manifest of its newest outcome when that was never written (a repartition leaves none),
    // and a migration that finds nothing to move writes nothing.
    if !args.plan {
        match commit::require_no_active_run(control, &loaded.pipeline_id, timeout) {
            Ok(()) => {}
            Err(CommitError::LeaseAlreadyHeld) => {
                match commit::recover_expired_run(
                    control,
                    &loaded.pipeline_id,
                    chrono::Utc::now(),
                    timeout,
                ) {
                    Ok(_) | Err(CommitError::LeaseAlreadyHeld) => {}
                    Err(error) => return Err(failed(stage::RECOVER, &error)),
                }
            }
            Err(error) => return Err(failed(stage::RECOVER, &error)),
        }
    }
    let mut report = Report {
        mode,
        from: Some(from),
        steps: Vec::new(),
        steps_remaining: 0,
    };
    let mut version = from;
    while version < CONTRACT_VERSION {
        let Some(step) = commit::step_from(version) else {
            note_failure(stage::VERSION, MIGRATION_UNSUPPORTED);
            return Err(Failure::refused(json!({
                "code": MIGRATION_UNSUPPORTED,
                "version": version,
            })));
        };
        if args.plan && !report.steps.is_empty() {
            report.steps_remaining = commit::STEPS.iter().filter(|s| s.from >= version).count();
            break;
        }
        report.steps.push(apply(control, step)?);
        if !args.plan {
            commit::record_version(control, &loaded.pipeline_id, step.to, timeout)
                .map_err(|error| failed(stage::RECORD, &error))?;
        }
        version = step.to;
    }
    Ok(report)
}

fn secret_backend() -> Result<Box<dyn clyote_core::execution::SecretBackend>, &'static str> {
    clyote_runtime::composition::secrets()
        .map(|secrets| Box::new(secrets) as Box<dyn clyote_core::execution::SecretBackend>)
        .map_err(|_| "secret_unavailable")
}

fn open_store(
    loaded: &clyote_core::ValidatedConfiguration,
    prefix: &str,
    bucket: &str,
    access: StoreAccess,
) -> Result<Option<clyote_core::destinations::DestinationStore>, Failure> {
    let runtime =
        clyote_core::destinations::runtime(&loaded.destination_type).ok_or_else(|| {
            Failure::refused(json!({
                "code": MIGRATION_UNSUPPORTED,
                "destination_type": loaded.destination_type,
            }))
        })?;
    let secrets = secret_backend;
    runtime
        .open_store(StoreRequest {
            destination_bytes: &loaded.destination_bytes,
            bucket,
            prefix,
            access,
            secrets: &secrets,
        })
        .map_err(|refusal| match refusal {
            StoreRefusal::Unsupported => {
                note_failure(stage::OPEN, MIGRATION_UNSUPPORTED);
                Failure::refused(json!({
                    "code": MIGRATION_UNSUPPORTED,
                    "destination_type": loaded.destination_type,
                }))
            }
            StoreRefusal::Failed(code) => {
                note_failure(stage::OPEN, code);
                Failure::refused(
                    json!({"code": "migrate_unavailable", "stage": stage::OPEN, "cause": code}),
                )
            }
        })
}

/// The rewrite of one committed part: its columns renamed, its rows and codec kept.
#[cfg(any(feature = "gcs", feature = "local"))]
fn rewrite_part(
    path: &str,
    bytes: &[u8],
    step: &Step,
    compression: clyote_core::execution::Compression,
) -> Result<(Vec<u8>, u64), CommitError> {
    clyote_formats::rename_columns(path, bytes, step.renames, step.to, compression).map_err(|_| {
        note_failure(stage::REWRITE, "CLY-CONTRACT-MIGRATION-UNSUPPORTED");
        CommitError::InvalidPreparedOutput
    })
}

#[cfg(not(any(feature = "gcs", feature = "local")))]
fn rewrite_part(
    _path: &str,
    _bytes: &[u8],
    _step: &Step,
    _compression: clyote_core::execution::Compression,
) -> Result<(Vec<u8>, u64), CommitError> {
    note_failure(stage::REWRITE, "adapter_not_compiled");
    Err(CommitError::InvalidPreparedOutput)
}

fn objects(
    args: &MigrateArgs,
    loaded: &clyote_core::ValidatedConfiguration,
    timeout: Duration,
) -> Result<Report, Failure> {
    // An Iceberg table's metadata names its data files; rewriting them would break the table.
    let published_as_table = serde_json::from_slice::<serde_json::Value>(&loaded.destination_bytes)
        .ok()
        .and_then(|destination| {
            destination
                .get("table")
                .and_then(|v| v.as_str())
                .map(str::to_owned)
        })
        .is_some_and(|table| table == "iceberg");
    if published_as_table {
        note_failure(stage::OBJECTS, MIGRATION_UNSUPPORTED);
        return Err(Failure::refused(json!({
            "code": MIGRATION_UNSUPPORTED,
            "destination_type": loaded.destination_type,
            "table": "iceberg",
            "message": "The manifests of an Iceberg table name the data files of the stream, and Clyote reads those files by their column names, so neither a rewrite of the files nor a rename in the table keeps both readable. Publish the stream to a new table (a new pipeline id or a new table name) and drop the old table once its readers have moved to the column _clyote_record_json.",
        })));
    }
    let (bucket, prefix, compression) = loaded
        .plan
        .destination()
        .map(|destination| {
            (
                destination.bucket.clone(),
                destination.prefix.clone(),
                destination.compression,
            )
        })
        .unwrap_or_default();
    if let Some(runtime) = clyote_core::destinations::runtime(&loaded.destination_type) {
        runtime.remember_prefix(&loaded.pipeline_id, &prefix);
    }
    // The control records live under the prefix's hidden root; the data objects are written and
    // read by their full names, as a run does.
    // Nothing is created for a destination that holds nothing: the first opening only looks. A
    // store opened that way is read-only where the type tells the two apart (a local directory),
    // so a migration that writes opens the existing store again for writing.
    if open_store(loaded, &prefix, &bucket, StoreAccess::ExistingOnly)?.is_none() {
        return Err(nothing_stored(loaded));
    }
    let access = if args.plan {
        StoreAccess::ExistingOnly
    } else {
        StoreAccess::Create
    };
    let Some(mut control) = open_store(loaded, &prefix, &bucket, access)? else {
        return Err(nothing_stored(loaded));
    };
    let Some(mut objects) = open_store(loaded, "", &bucket, access)? else {
        return Err(nothing_stored(loaded));
    };
    walk(
        &mut control,
        loaded,
        args,
        timeout,
        "objects",
        |control, step| {
            let missing =
                commit::identity_unavailable_streams(control, &loaded.pipeline_id, timeout)
                    .map_err(|error| failed(stage::IDENTITY, &error))?;
            if !missing.is_empty() {
                note_failure(stage::IDENTITY, MIGRATION_IDENTITY_UNAVAILABLE);
                return Err(Failure::refused(json!({
                    "code": MIGRATION_IDENTITY_UNAVAILABLE,
                    "streams": missing,
                })));
            }
            let mut rewrite = |path: &str, bytes: &[u8], step: &Step| {
                rewrite_part(path, bytes, step, compression)
            };
            let migrated = commit::migrate_object_streams(
                control,
                &mut objects,
                &loaded.pipeline_id,
                step,
                &mut rewrite,
                args.plan,
                timeout,
            )
            .map_err(|error| failed(stage::OBJECTS, &error))?;
            let mut report = StepReport {
                from: step.from,
                to: step.to,
                streams: Vec::new(),
                lines: Vec::new(),
                parts_settled: migrated.parts_settled,
            };
            for stream in &migrated.streams {
                count(
                    "clyote.migrate.parts_rewritten",
                    "{part}",
                    stream.parts_rewritten,
                    ("mode", "objects"),
                );
                report.streams.push(json!({
                    "stream": stream.stream,
                    "already_current": stream.already_current,
                    "parts": stream.parts,
                    "records": stream.records,
                    "bytes": stream.bytes,
                    "parts_rewritten": stream.parts_rewritten,
                    "parts_deleted": stream.parts_deleted,
                    "parts_kept": stream.parts_kept,
                }));
                report.lines.push(object_line(stream, args.plan));
            }
            if migrated.parts_settled > 0 {
                report.lines.push(format!(
                    "Deleted {} superseded parts that an earlier attempt left.",
                    migrated.parts_settled
                ));
            }
            Ok(report)
        },
    )
}

fn object_line(stream: &commit::StreamMigration, dry_run: bool) -> String {
    let name = clyote_runtime::table::clean(&stream.stream);
    if stream.already_current {
        return format!(
            "Stream {}: already at the current version ({} parts, {} records).",
            name, stream.parts, stream.records
        );
    }
    if dry_run {
        return format!(
            "Stream {}: would rewrite {} parts ({} records, {} bytes).",
            name, stream.parts, stream.records, stream.bytes
        );
    }
    let mut line = format!(
        "Stream {}: rewrote {} parts ({} records), deleted {} superseded parts.",
        name, stream.parts_rewritten, stream.records, stream.parts_deleted
    );
    if stream.parts_kept > 0 {
        line.push_str(&format!(
            " {} superseded parts stay: more than the deletion record holds, or the store cannot delete objects. Each is recorded, with the part that took its place.",
            stream.parts_kept
        ));
    }
    line
}

/// One step as a JSON object; `parts_settled` appears only when an earlier attempt left parts.
fn step_value(step: &StepReport) -> Value {
    let mut value = json!({
        "from": step.from,
        "to": step.to,
        "streams": step.streams,
    });
    if step.parts_settled > 0 {
        value["parts_settled"] = json!(step.parts_settled);
    }
    value
}

/// The report of one pipeline as a JSON object.
fn report_value(report: &Report, dry_run: bool) -> Value {
    json!({
        "status": report.status(dry_run),
        "from_version": report.from,
        "to_version": CONTRACT_VERSION,
        "mode": report.mode,
        "steps": report.steps.iter().map(step_value).collect::<Vec<_>>(),
        "steps_remaining": report.steps_remaining,
    })
}

/// The document of `--json`: the Pipeline's own report, and under `stages` one object for each
/// pipeline of a stage (the same fields, with `tool`, `stage`, `table` and `pipeline_id`).
fn outcome_value(outcome: &Outcome, dry_run: bool) -> Value {
    let mut value = report_value(&outcome.pipeline, dry_run);
    let mut stages: Vec<Value> = outcome
        .stages
        .iter()
        .map(|stage| {
            let mut entry = report_value(&stage.report, dry_run);
            entry["tool"] = json!(stage.target.tool.key());
            entry["stage"] = json!(stage.target.stage);
            entry["table"] = json!(stage.target.table);
            entry["pipeline_id"] = json!(stage.target.loaded.pipeline_id);
            entry
        })
        .collect();
    stages.extend(outcome.skipped.iter().map(|skipped| {
        json!({
            "tool": skipped.tool.key(),
            "stage": skipped.stage,
            "status": "skipped",
            "code": skipped.code,
        })
    }));
    value["stages"] = Value::Array(stages);
    value
}

fn finish(json: bool, dry_run: bool, result: Result<Outcome, Failure>) -> ExitCode {
    match result {
        Ok(outcome) => {
            if json {
                clyote_runtime::outln!("{}", outcome_value(&outcome, dry_run));
            } else {
                print_outcome(&outcome);
            }
            ExitCode::from(EXIT_SUCCESS)
        }
        Err(failure) => {
            let code = failure.value["code"].as_str().unwrap_or("migrate_failed");
            let mut plain = format!("Migration failed: {code}");
            if let Some(pipeline_id) = failure.value["pipeline_id"].as_str() {
                plain.push_str(&format!("\nThe pipeline that stopped it is {pipeline_id}."));
            }
            if let Some(message) = failure.value["message"].as_str() {
                plain.push_str(&format!("\n{message}"));
            }
            let value = with_hint(failure.value.clone());
            // A person reads the hint as what to do; a program gets it as a line of its own.
            let people = clyote_runtime::view::errors_for_people();
            if let Some(hint) = value["hint"].as_str().filter(|_| people) {
                plain.push_str(&format!("\nAction: {hint}"));
            }
            eprintln!("{}", clyote_runtime::view::failure_lines(code, plain));
            if let Some(hint) = value["hint"].as_str().filter(|_| !people) {
                eprintln!("{hint}");
            }
            if json {
                clyote_runtime::outln!("{value}");
            }
            ExitCode::from(failure.exit)
        }
    }
}

fn print_outcome(outcome: &Outcome) {
    print_report(&outcome.pipeline);
    for stage in &outcome.stages {
        clyote_runtime::outln!("{}:", stage.label());
        print_report(&stage.report);
    }
    for skipped in &outcome.skipped {
        clyote_runtime::outln!(
            "Stage {} ({}): skipped, its destination type is none a stage writes to ({}).",
            skipped.stage,
            skipped.tool.key(),
            skipped.code
        );
    }
}

fn print_report(report: &Report) {
    match report.from {
        None => clyote_runtime::outln!("Nothing to migrate: the destination holds no data."),
        Some(from) if from >= CONTRACT_VERSION => {
            clyote_runtime::outln!("Already at output contract version {CONTRACT_VERSION}.");
        }
        Some(_) => {
            for step in &report.steps {
                clyote_runtime::outln!("Version {} to {}:", step.from, step.to);
                for line in &step.lines {
                    clyote_runtime::outln!("  {line}");
                }
            }
            if report.steps_remaining > 0 {
                clyote_runtime::outln!(
                    "{} more step(s) follow; --plan reports the first only.",
                    report.steps_remaining
                );
            }
        }
    }
}
