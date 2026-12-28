//! `clyote status`: inspect one logical run through its pipeline-scoped
//! commit pointer, or, with no run id, list the newest runs of the pipeline.
use clyote_runtime::exit::{EXIT_FAILURE, EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::load::{DATABASE_ELSEWHERE, operator_configuration_refusal};
use clyote_runtime::outln;
use clyote_runtime::table;
use std::{path::PathBuf, process::ExitCode, time::Duration};

use chrono::{DateTime, Utc};
use uuid::Uuid;

#[derive(clap::Args)]
pub(crate) struct StatusArgs {
    /// Pipeline document whose destination stores the commit pointer.
    #[arg(long, hide = true)]
    pub(crate) pipeline: Option<PathBuf>,
    /// The run `show run` names; `None` lists the newest ones.
    #[arg(skip)]
    run_id: Option<String>,
    /// The most runs to list: one for `status`, `--limit` of `list runs`.
    #[arg(skip = 1_u64)]
    limit: u64,
    /// Print the status as JSON.
    #[arg(long)]
    pub(crate) json: bool,
    /// Narrow to one stage of the Pipeline: its last run, and what an enrich stage holds (batch
    /// jobs, token use).
    #[arg(long, value_name = "NAME", hide = true)]
    pub(crate) stage: Option<String>,
}

impl StatusArgs {
    /// What `show run` asks: one run of a pipeline, by its id.
    pub(crate) fn one(pipeline: Option<PathBuf>, run_id: String, json: bool) -> Self {
        Self {
            pipeline,
            run_id: Some(run_id),
            limit: 1,
            json,
            stage: None,
        }
    }

    /// What `list runs` asks: the newest `limit` runs.
    pub(crate) fn newest(pipeline: Option<PathBuf>, limit: u64, json: bool) -> Self {
        Self {
            pipeline,
            run_id: None,
            limit,
            json,
            stage: None,
        }
    }
}

pub(crate) fn status(args: StatusArgs) -> ExitCode {
    let run_id = match args.run_id.as_deref() {
        None => None,
        Some(text) => match Uuid::parse_str(text) {
            Ok(id) => Some(id.to_string()),
            Err(_) => {
                if args.json {
                    print_status_error(true, "CLY-STATUS-RUN-ID-INVALID");
                } else {
                    say_unavailable(
                        NOT_A_RUN_ID,
                        not_a_run_id(text, args.pipeline.as_deref().map(shown_path).as_deref()),
                    );
                }
                return ExitCode::from(EXIT_NOT_STARTED);
            }
        },
    };
    if run_id.is_none() && !listable(args.limit) {
        print_status_error(args.json, "CLY-STATUS-LIMIT-INVALID");
        return ExitCode::from(EXIT_NOT_STARTED);
    }
    if super::cancellation::HistoryCancellation::install().is_err() {
        print_status_error(args.json, "CLY-STATUS-UNAVAILABLE");
        return ExitCode::from(EXIT_NOT_STARTED);
    }
    let cancellation = super::cancellation::HistoryCancellation;
    let (exit_code, value) = match open_read_only(args.pipeline.as_deref()) {
        // The argument of `show run` is the run, so its pipeline is named with the option.
        Err((code, value))
            if run_id.is_some() && !args.json && value["code"] == "CLY-CLI-PIPELINE-REQUIRED" =>
        {
            let places = clyote_runtime::pipeline_arg::Places::of_process();
            say_unavailable(
                PIPELINE_REQUIRED,
                format!(
                    "Status unavailable: {PIPELINE_REQUIRED}: {}",
                    clyote_runtime::pipeline_arg::option_needed(&places, "show run")
                ),
            );
            return ExitCode::from(code);
        }
        Err(refusal) => refusal,
        Ok((loaded, mut control)) => {
            let location = control.location().to_owned();
            match &run_id {
                Some(run_id) => {
                    let (code, mut value) = status_of_existing(
                        &mut control,
                        &location,
                        &loaded.pipeline_id,
                        run_id,
                        args.pipeline.as_deref(),
                        &cancellation,
                    );
                    if code == EXIT_SUCCESS {
                        super::quality::add_to_status(&mut control, &loaded, &mut value);
                        super::nulls::add_to_status(
                            &mut control,
                            &loaded,
                            &shown_pipeline(args.pipeline.as_deref()),
                            &mut value,
                        );
                    }
                    (code, value)
                }
                None => {
                    let (code, mut value) = runs_of_existing(
                        &mut control,
                        &location,
                        &loaded.pipeline_id,
                        args.limit as usize,
                        args.pipeline.as_deref(),
                        &cancellation,
                    );
                    // `status` shows the newest run: with what it wrote as null. A longer list
                    // stays one read for each run.
                    if code == EXIT_SUCCESS
                        && args.limit == 1
                        && let Some(run) = value["runs"].get_mut(0)
                    {
                        super::nulls::add_to_status(
                            &mut control,
                            &loaded,
                            &shown_pipeline(args.pipeline.as_deref()),
                            run,
                        );
                    }
                    (code, value)
                }
            }
        }
    };
    let (mut exit_code, mut value) = (exit_code, value);
    if run_id.is_none() {
        let mut stages = stage_runs(args.pipeline.as_deref(), &cancellation);
        if let Some(stage) = &args.stage {
            stages.retain(|entry| entry["stage"] == stage.as_str());
        }
        // A `view` or `files` source commits nothing of its own: its runs are its stages'. A
        // stage that is asked about answers even before it has run.
        if value["code"] == PIPELINE_NOT_FOUND
            && (args.stage.is_some() || stages.iter().any(|stage| stage["last_run"].is_object()))
        {
            (exit_code, value) = (EXIT_SUCCESS, only_stages(args.pipeline.as_deref()));
        }
        if exit_code == EXIT_SUCCESS && !stages.is_empty() {
            value["stages"] = serde_json::Value::Array(stages);
        }
    }
    if exit_code != 0 {
        return print_failure(args.json, exit_code, &value);
    }
    if let Some(stage) = &args.stage {
        return one_stage(&args, stage, &value);
    }
    if args.json {
        outln!(
            "{}",
            serde_json::to_string(&value).expect("status serializes")
        );
    } else if let Some(run_id) = &run_id {
        print_run(run_id, &value);
    } else if table::at_terminal() {
        for line in person_run_lines(&value) {
            outln!("{line}");
        }
    } else {
        for line in run_list_lines(&value) {
            outln!("{line}");
        }
    }
    ExitCode::from(EXIT_SUCCESS)
}

/// What a command that follows calls the Pipeline at `path`.
fn shown_pipeline(path: Option<&std::path::Path>) -> String {
    super::selected_pipeline(path)
        .map(|path| super::run::status_argument(&path))
        .unwrap_or_default()
}

/// The listing of a Pipeline that has no run of its own.
fn only_stages(path: Option<&std::path::Path>) -> serde_json::Value {
    let id = super::selected_pipeline(path)
        .ok()
        .and_then(|path| clyote_core::read_document_value(&path, "pipeline").ok())
        .and_then(|document| document["id"].as_str().map(str::to_owned));
    serde_json::json!({"pipeline_id": id, "runs": [], "more": false})
}

/// `status --stage`: the line of the stage, then what its kind holds beside it.
fn one_stage(args: &StatusArgs, stage: &str, value: &serde_json::Value) -> ExitCode {
    let Ok(pipeline) = super::selected_pipeline(args.pipeline.as_deref()) else {
        return ExitCode::from(EXIT_NOT_STARTED);
    };
    let entry = value["stages"].get(0).cloned();
    if let Some(entry) = &entry
        && !args.json
    {
        if table::at_terminal() {
            outln!("{}", person_stage_line(entry));
        } else {
            outln!("{}", stage_line(entry));
        }
    }
    match super::stages::status(&pipeline, stage, args.json) {
        Ok(held) => {
            if args.json {
                let mut entry = entry.unwrap_or_else(|| serde_json::json!({"stage": stage}));
                if let Some(held) = held {
                    entry["held"] = held;
                }
                outln!("{}", serde_json::json!({"stages": [entry]}));
            }
            ExitCode::from(EXIT_SUCCESS)
        }
        Err(code) => ExitCode::from(code),
    }
}

/// The last run of each stage of the Pipeline at `path`, in the order the stages run. A stage
/// commits under its own id, where its own destination placement puts it.
fn stage_runs(
    path: Option<&std::path::Path>,
    cancellation: &impl clyote_core::execution::CancellationPort,
) -> Vec<serde_json::Value> {
    let Ok(path) = super::selected_pipeline(path) else {
        return Vec::new();
    };
    let Ok(document) = clyote_core::read_document_value(&path, "pipeline") else {
        return Vec::new();
    };
    let Ok(steps) = clyote_core::transform::run_order(&document) else {
        return Vec::new();
    };
    steps
        .iter()
        .map(|step| {
            let mut entry = serde_json::json!({"stage": step.id, "tool": step.tool.key()});
            match last_run(&path, step, cancellation) {
                Ok(mut run) => {
                    // A stage's own run commits no row: its tables do, each by a run of its own
                    // that starts and ends within it.
                    let at = |key: &str| run[key].as_str()?.parse::<DateTime<Utc>>().ok();
                    if let (Some(from), Some(to)) = (at("started_at"), at("finished_at")) {
                        let outputs = stage_outputs(&path, step, from, to, cancellation);
                        if !outputs.is_empty() {
                            run["rows"] = serde_json::json!(records_of(&outputs));
                            entry["outputs"] = serde_json::Value::Array(outputs);
                        }
                    }
                    entry["last_run"] = run;
                }
                Err(code) => entry["code"] = serde_json::json!(code),
            }
            entry
        })
        .collect()
}

/// The newest run record of the stage `step`, `Null` when it has none, or the code of why it
/// could not be read.
fn last_run(
    path: &std::path::Path,
    step: &clyote_core::transform::Step,
    cancellation: &dyn clyote_core::execution::CancellationPort,
) -> Result<serde_json::Value, &'static str> {
    let runs = stage_history(path, step, &[None], 1, cancellation)?;
    Ok(runs
        .into_iter()
        .flatten()
        .next()
        .map_or(serde_json::Value::Null, |list| {
            runs_value(&list)["runs"]
                .get(0)
                .cloned()
                .unwrap_or(serde_json::Value::Null)
        }))
}

/// The rows each table of the stage `step` got from the runs that started between `from` and
/// `to`, as `outputs` of a result. Empty when no run wrote one, or the history cannot be read.
pub(super) fn stage_outputs(
    path: &std::path::Path,
    step: &clyote_core::transform::Step,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    cancellation: &dyn clyote_core::execution::CancellationPort,
) -> Vec<serde_json::Value> {
    let Ok(document) = clyote_core::read_document_value(path, "pipeline") else {
        return Vec::new();
    };
    let tables: Vec<&str> = document[step.tool.key()][step.id.as_str()]["outputs"]
        .as_object()
        .map(|outputs| outputs.keys().map(String::as_str).collect())
        .unwrap_or_default();
    let ids: Vec<Option<&str>> = tables.iter().copied().map(Some).collect();
    let Ok(lists) = stage_history(
        path,
        step,
        &ids,
        clyote_core::commit::MAX_RECENT_RUNS,
        cancellation,
    ) else {
        return Vec::new();
    };
    tables
        .iter()
        .zip(lists)
        .filter_map(|(table, list)| {
            let records = rows_between(&list?.runs, from, to)?;
            Some(serde_json::json!({"stream": table, "records": records}))
        })
        .collect()
}

/// Whether no run of the stage `step` has committed any of its tables, so what reads them has
/// nothing to read. `false` when that cannot be known.
pub(super) fn stage_never_committed(
    path: &std::path::Path,
    step: &clyote_core::transform::Step,
    cancellation: &dyn clyote_core::execution::CancellationPort,
) -> bool {
    let Ok(document) = clyote_core::read_document_value(path, "pipeline") else {
        return false;
    };
    let ids: Vec<Option<&str>> = document[step.tool.key()][step.id.as_str()]["outputs"]
        .as_object()
        .map(|outputs| outputs.keys().map(String::as_str).map(Some).collect())
        .unwrap_or_default();
    let Ok(lists) = stage_history(
        path,
        step,
        &ids,
        clyote_core::commit::MAX_RECENT_RUNS,
        cancellation,
    ) else {
        return false;
    };
    !lists.is_empty()
        && lists.iter().all(|list| {
            list.as_ref().is_none_or(|list| {
                // Older runs than the list holds may have committed.
                !list.more && list.runs.iter().all(|run| run.state != "succeeded")
            })
        })
}

/// The rows the runs of `runs` that started between `from` and `to` committed; `None` without one.
fn rows_between(
    runs: &[clyote_core::commit::RunSummary],
    from: DateTime<Utc>,
    to: DateTime<Utc>,
) -> Option<u64> {
    runs.iter()
        .filter(|run| run.state == "succeeded" && run.started_at >= from && run.started_at <= to)
        .map(|run| run.rows)
        .reduce(u64::saturating_add)
}

/// The rows of the `outputs` of a result, added up.
pub(super) fn records_of(outputs: &[serde_json::Value]) -> u64 {
    outputs
        .iter()
        .filter_map(|output| output["records"].as_u64())
        .sum()
}

/// Whether the last run of the stage `step` that was not cancelled failed: what `notify` reads
/// before the stage runs again.
pub(super) fn stage_last_failed(
    path: &std::path::Path,
    step: &clyote_core::transform::Step,
    cancellation: &dyn clyote_core::execution::CancellationPort,
) -> Result<bool, &'static str> {
    let lists = stage_history(
        path,
        step,
        &[None],
        super::notify::HISTORY_RUNS,
        cancellation,
    )?;
    Ok(lists
        .into_iter()
        .flatten()
        .next()
        .is_some_and(|list| super::notify::last_failed(&list.runs)))
}

/// The newest runs of the stage (`None`) or of its tables (`Some`), in the order asked.
fn stage_history(
    path: &std::path::Path,
    step: &clyote_core::transform::Step,
    tables: &[Option<&str>],
    limit: usize,
    cancellation: &dyn clyote_core::execution::CancellationPort,
) -> Result<Vec<Option<clyote_core::commit::RunList>>, &'static str> {
    const UNAVAILABLE: &str = "CLY-STATUS-UNAVAILABLE";
    crate::register_destinations().map_err(|_| crate::ADAPTER_REGISTRATION_FAILED)?;
    let loaded = clyote_runtime::load::load_stage(Some(path), step.tool, Some(&step.id), || {})
        .map_err(|_| "CLY-CONFIGURATION-INVALID")?;
    let mut secrets = clyote_runtime::composition::LazySecrets::default();
    let request = clyote_core::destinations::ControlRequest {
        loaded: &loaded,
        secrets: &mut secrets,
        configured_bucket: std::env::var(clyote_core::product::env::CONTROL_BUCKET).ok(),
        access: clyote_core::destinations::ControlAccess::ReadOnly,
    };
    let Some(mut control) =
        clyote_core::destinations::open_control(request).map_err(|_| UNAVAILABLE)?
    else {
        // No list at all: the destination keeps no run records, so nothing is known of a table.
        return Ok(Vec::new());
    };
    let mut history =
        clyote_core::commit::HistoryReadContext::new(Duration::from_secs(30), Some(cancellation));
    tables
        .iter()
        .map(|table| {
            let id = match table {
                Some(table) => format!("{}--{table}", loaded.pipeline_id),
                None => loaded.pipeline_id.clone(),
            };
            clyote_core::commit::list_recent_runs(
                &mut control,
                &id,
                limit,
                Duration::from_secs(10),
                &mut history,
            )
            .map_err(|_| UNAVAILABLE)
        })
        .collect()
}

/// The line of one stage in a run listing.
fn stage_line(stage: &serde_json::Value) -> String {
    let name = format!(
        "Stage {} ({})",
        stage["stage"].as_str().unwrap_or_default(),
        stage["tool"].as_str().unwrap_or_default()
    );
    let run = &stage["last_run"];
    if run.is_object() {
        format!(
            "{name}: last run {}  {}  {}  rows {}  exit {}",
            run["run_id"].as_str().unwrap_or_default(),
            rfc3339(&run["finished_at"]),
            run["state"].as_str().unwrap_or("unknown"),
            run["rows"],
            run["exit_code"],
        )
    } else if let Some(code) = stage["code"].as_str() {
        format!("{name}: status unavailable ({code})")
    } else {
        format!("{name}: no run yet")
    }
}

/// How a hint names the Pipeline at `path`.
fn shown_path(path: &std::path::Path) -> String {
    clyote_runtime::pipeline_arg::shell_word(&clyote_runtime::pipeline_arg::shown(path))
}

const PIPELINE_REQUIRED: &str = "CLY-CLI-PIPELINE-REQUIRED";
const NOT_A_RUN_ID: &str = "CLY-STATUS-RUN-ID-INVALID";

/// The line of `show run` with something that is no run ID, and where the IDs are.
fn not_a_run_id(text: &str, pipeline: Option<&str>) -> String {
    let pipeline = pipeline.map_or_else(String::new, |name| format!(" {name}"));
    format!(
        "Status unavailable: {NOT_A_RUN_ID}: `{text}` is not a run ID. `{} list \
         runs pipeline{pipeline}` lists them.",
        clyote_core::product::command::CLI
    )
}

/// The most runs one listing returns: the limit of the core read.
const MAX_LISTED_RUNS: u64 = clyote_core::commit::MAX_RECENT_RUNS as u64;

/// Whether `list runs --limit` takes `limit`.
pub(crate) fn listable(limit: u64) -> bool {
    (1..=MAX_LISTED_RUNS).contains(&limit)
}

/// Open the control store of the pipeline document at `path` read-only, with the loaded
/// pipeline, or the refusal as an exit code and the value that names it. Shared by every
/// read-only inspection of the commit pointer: `status` and `state show`.
pub(super) fn open_read_only(
    path: Option<&std::path::Path>,
) -> Result<
    (
        clyote_core::ValidatedConfiguration,
        clyote_core::destinations::ControlHandle,
    ),
    (u8, serde_json::Value),
> {
    let loaded = super::load_pipeline(path).map_err(|failure| {
        // With no Pipeline named there is nothing to validate: say that one is missing.
        let refusal = match path {
            None => serde_json::json!({"code": "CLY-CLI-PIPELINE-REQUIRED"}),
            Some(_) => operator_configuration_refusal(&failure),
        };
        (EXIT_NOT_STARTED, refusal)
    })?;
    let mut secrets = clyote_runtime::composition::LazySecrets::default();
    let request = clyote_core::destinations::ControlRequest {
        loaded: &loaded,
        secrets: &mut secrets,
        configured_bucket: std::env::var(clyote_core::product::env::CONTROL_BUCKET).ok(),
        access: clyote_core::destinations::ControlAccess::ReadOnly,
    };
    match clyote_core::destinations::open_control(request) {
        Ok(Some(control)) => Ok((loaded, control)),
        Ok(None) => Err((
            EXIT_NOT_STARTED,
            serde_json::json!({
                "code": PIPELINE_NOT_FOUND,
                "message": clyote_runtime::pipeline_arg::never_ran(&loaded.pipeline_id, None, path),
            }),
        )),
        Err(clyote_core::destinations::ControlOpenError::Unsupported) => Err((
            EXIT_NOT_STARTED,
            super::destination_type_refusal(&loaded.destination_type),
        )),
        Err(clyote_core::destinations::ControlOpenError::Invalid(
            code @ (clyote_core::destinations::CONTROL_PLACE_REQUIRED | "control_bucket_invalid"),
        )) => Err((EXIT_NOT_STARTED, serde_json::json!({"code": code}))),
        Err(clyote_core::destinations::ControlOpenError::Invalid(_)) => Err((
            EXIT_NOT_STARTED,
            serde_json::json!({"code": "CLY-CONFIGURATION-INVALID"}),
        )),
        Err(clyote_core::destinations::ControlOpenError::Unavailable) => Err((
            EXIT_NOT_STARTED,
            serde_json::json!({"code": "CLY-STATUS-UNAVAILABLE"}),
        )),
    }
}

/// Print a refusal of a read-only inspection (`value` carries its code) and return its exit code.
pub(super) fn print_failure(json: bool, exit_code: u8, value: &serde_json::Value) -> ExitCode {
    let value = value.clone();
    if value.get("history_error").is_some() {
        if json {
            // The document is the result on stdout; the diagnostic and its code are on stderr.
            eprintln!(
                "Status unavailable: {}",
                value["code"].as_str().unwrap_or("CLY-STATUS-UNAVAILABLE")
            );
            outln!("{}", clyote_core::diagnostic_registry::with_hint(value));
        } else {
            let code = value["code"].as_str().unwrap_or("CLY-STATUS-UNAVAILABLE");
            say_unavailable(
                code,
                format!(
                    "Status unavailable: {code}\nHistory progress: {}",
                    value["history_error"]
                ),
            );
        }
        return ExitCode::from(exit_code);
    }
    if value["code"] == clyote_core::destinations::OPERATION_UNSUPPORTED {
        if json {
            // The document is the result on stdout; the diagnostic and its code are on stderr.
            eprintln!(
                "Status unavailable: {}",
                value["code"].as_str().unwrap_or("CLY-STATUS-UNAVAILABLE")
            );
            outln!("{}", clyote_core::diagnostic_registry::with_hint(value));
        } else {
            let code = clyote_core::destinations::OPERATION_UNSUPPORTED;
            say_unavailable(
                code,
                format!(
                    "Status unavailable: {code} ({})",
                    value["destination_type"].as_str().unwrap_or_default()
                ),
            );
        }
        return ExitCode::from(exit_code);
    }
    if let Some(code) = ["CLY-TYPE-NOT-COMPILED", DATABASE_ELSEWHERE]
        .into_iter()
        .find(|code| value["code"] == *code)
    {
        if json {
            // The document is the result on stdout; the diagnostic and its code are on stderr.
            eprintln!(
                "Status unavailable: {}",
                value["code"].as_str().unwrap_or("CLY-STATUS-UNAVAILABLE")
            );
            outln!("{}", clyote_core::diagnostic_registry::with_hint(value));
        } else {
            say_unavailable(
                code,
                format!(
                    "Status unavailable: {code}\n{}",
                    value["message"].as_str().unwrap_or_default()
                ),
            );
        }
        return ExitCode::from(exit_code);
    }
    if value["code"] == PIPELINE_NOT_FOUND {
        if json {
            // The document is the result on stdout; the diagnostic and its code are on stderr.
            eprintln!(
                "Status unavailable: {}",
                value["code"].as_str().unwrap_or("CLY-STATUS-UNAVAILABLE")
            );
            outln!("{}", clyote_core::diagnostic_registry::with_hint(value));
        } else {
            say_unavailable(
                PIPELINE_NOT_FOUND,
                format!(
                    "Status unavailable: {}",
                    value["message"].as_str().unwrap_or_default()
                ),
            );
        }
        return ExitCode::from(exit_code);
    }
    // The diagnostic says which pipelines there are; the bare code would not.
    if !json
        && value["code"] == "CLY-CLI-PIPELINE-REQUIRED"
        && let Err(failure) = clyote_runtime::load::required_pipeline(None)
    {
        eprint!("{}", failure.stderr_text());
        return ExitCode::from(exit_code);
    }
    // A `settings.yaml` that cannot be used: the refusal says which file and why.
    if value["code"] == "CLY-CONFIGURATION-INVALID"
        && let Some(message) = value["message"].as_str()
    {
        let code = "CLY-CONFIGURATION-INVALID";
        say_unavailable(code, format!("Status unavailable: {code}\n{message}"));
        if json {
            outln!("{}", clyote_core::diagnostic_registry::with_hint(value));
        }
        return ExitCode::from(exit_code);
    }
    let code = match value["code"].as_str() {
        Some("CLY-STATUS-RUN-NOT-FOUND") => "CLY-STATUS-RUN-NOT-FOUND",
        Some("CLY-STATUS-RUN-ID-INVALID") => "CLY-STATUS-RUN-ID-INVALID",
        Some("CLY-CONFIGURATION-INVALID") => "CLY-CONFIGURATION-INVALID",
        Some("CLY-CLI-PIPELINE-REQUIRED") => "CLY-CLI-PIPELINE-REQUIRED",
        Some("CLY-PIPELINE-DESTINATION-REQUIRED") => "CLY-PIPELINE-DESTINATION-REQUIRED",
        Some("CLY-CONTROL-PLACE-REQUIRED") => "CLY-CONTROL-PLACE-REQUIRED",
        Some("control_bucket_invalid") => "control_bucket_invalid",
        _ => "CLY-STATUS-UNAVAILABLE",
    };
    print_status_error(json, code);
    ExitCode::from(exit_code)
}

/// The text of one run's status.
fn print_run(run_id: &str, value: &serde_json::Value) {
    outln!(
        "Run {}: {}",
        run_id,
        value["state"].as_str().unwrap_or("unknown")
    );
    if let Some(deadline) = value["lease_deadline"].as_str() {
        outln!("Lease deadline: {deadline}");
    }
    if let Some(uri) = value["run_record"].as_str() {
        outln!("Run record: {uri}");
    }
    if let Some(reference) = value["execution_reference"].as_str() {
        outln!("Cloud Run execution: {reference}");
    }
    if let Some(code) = value["error_code"].as_str() {
        outln!("Outcome code: {code}");
    }
    for line in super::quality::status_lines(value) {
        outln!("{line}");
    }
    for line in super::nulls::status_lines(value) {
        outln!("{line}");
    }
    if let Some(diagnostic) = value.get("http_error").and_then(|value| {
        serde_json::from_value::<clyote_core::execution::SourceHttpDiagnostic>(value.clone()).ok()
    }) {
        outln!(
            "{}",
            clyote_core::execution::ExecutionError::SourceHttp(diagnostic)
        );
    }
}

/// The code of a pipeline with no commit pointer under the given prefix.
pub(super) const PIPELINE_NOT_FOUND: &str = "pipeline_not_found";

/// [`status_with`] for a pipeline that must already exist under `location`: no commit pointer
/// there is a refusal naming the location, never "run not found" for a pipeline that may live
/// elsewhere or has never run.
fn status_of_existing(
    control: &mut impl clyote_core::commit::CommitControlPort,
    location: &str,
    pipeline_id: &str,
    run_id: &str,
    pipeline: Option<&std::path::Path>,
    cancellation: &impl clyote_core::execution::CancellationPort,
) -> (u8, serde_json::Value) {
    let pointer = clyote_core::commit::pointer_path(pipeline_id);
    match control.read(&pointer, Duration::from_secs(10)) {
        Ok(Some(_)) => status_with(control, pipeline_id, run_id, cancellation),
        Ok(None) => missing_pointer(pipeline_id, location, pipeline),
        Err(_) => (
            EXIT_NOT_STARTED,
            serde_json::json!({"code":"CLY-STATUS-UNAVAILABLE"}),
        ),
    }
}

/// Inspect one run through the pointer with this binary's destinations
/// registered, and project it to the status JSON and exit code.
fn status_with(
    control: &mut impl clyote_core::commit::CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    cancellation: &impl clyote_core::execution::CancellationPort,
) -> (u8, serde_json::Value) {
    if let Err(message) = crate::register_destinations() {
        return (
            clyote_runtime::exit::EXIT_NOT_STARTED,
            serde_json::json!({"code": crate::ADAPTER_REGISTRATION_FAILED, "message": message}),
        );
    }
    let mut history =
        clyote_core::commit::HistoryReadContext::new(Duration::from_secs(10), Some(cancellation));
    let inspection = clyote_core::commit::inspect_run_status_with_history(
        control,
        pipeline_id,
        run_id,
        Duration::from_secs(10),
        &mut history,
    );
    project_status_result(pipeline_id, run_id, inspection)
}

fn project_status_result(
    pipeline_id: &str,
    run_id: &str,
    result: Result<Option<clyote_core::commit::RunInspection>, clyote_core::commit::CommitError>,
) -> (u8, serde_json::Value) {
    match result {
        Ok(Some(inspection)) => (EXIT_SUCCESS, status_value(pipeline_id, run_id, inspection)),
        Ok(None) => (
            EXIT_FAILURE,
            serde_json::json!({"code":"CLY-STATUS-RUN-NOT-FOUND"}),
        ),
        Err(error) => status_error(error),
    }
}

/// The refusal a failed pointer read projects to: the code of the failure, and for a destination
/// this build left out the feature to rebuild with, for a history read the progress it made.
pub(super) fn status_error(error: clyote_core::commit::CommitError) -> (u8, serde_json::Value) {
    match error {
        // The run belongs to a destination this build left out: name the
        // feature instead of an opaque failure.
        clyote_core::commit::CommitError::AdapterNotCompiled(message) => (
            EXIT_NOT_STARTED,
            serde_json::json!({"code":"CLY-TYPE-NOT-COMPILED","message":message}),
        ),
        clyote_core::commit::CommitError::HistoryRead(diagnostic) => {
            let error = clyote_core::commit::CommitError::HistoryRead(diagnostic);
            (
                EXIT_NOT_STARTED,
                serde_json::json!({"code":clyote_core::commit::safe_commit_error(&error),"history_error":diagnostic}),
            )
        }
        _ => (
            EXIT_NOT_STARTED,
            serde_json::json!({"code":"CLY-STATUS-UNAVAILABLE"}),
        ),
    }
}

/// The newest runs of a pipeline that must already exist under `location`, as the listing JSON
/// and exit code. Like [`status_of_existing`], no commit pointer is a refusal naming the location.
fn runs_of_existing(
    control: &mut impl clyote_core::commit::CommitControlPort,
    location: &str,
    pipeline_id: &str,
    limit: usize,
    pipeline: Option<&std::path::Path>,
    cancellation: &impl clyote_core::execution::CancellationPort,
) -> (u8, serde_json::Value) {
    if let Err(message) = crate::register_destinations() {
        return (
            EXIT_NOT_STARTED,
            serde_json::json!({"code": crate::ADAPTER_REGISTRATION_FAILED, "message": message}),
        );
    }
    // Each listed run costs one control read, each read at most ten seconds; the total is bounded.
    let mut history =
        clyote_core::commit::HistoryReadContext::new(Duration::from_secs(60), Some(cancellation));
    match clyote_core::commit::list_recent_runs(
        control,
        pipeline_id,
        limit,
        Duration::from_secs(10),
        &mut history,
    ) {
        Ok(Some(list)) => {
            let mut value = runs_value(&list);
            // When each stream last made progress. Best effort: a pointer or a record that cannot
            // be read leaves the listing as it was.
            if let Ok(Some(streams)) = clyote_core::commit::last_progress_by_stream(
                control,
                pipeline_id,
                Duration::from_secs(10),
                &mut history,
                &list.runs,
            ) {
                value["streams"] = serde_json::json!(streams);
            }
            (EXIT_SUCCESS, value)
        }
        Ok(None) => missing_pointer(pipeline_id, location, pipeline),
        Err(error) => status_error(error),
    }
}

/// The refusal for a pipeline with no commit pointer under `location`.
pub(super) fn missing_pointer(
    pipeline_id: &str,
    location: &str,
    pipeline: Option<&std::path::Path>,
) -> (u8, serde_json::Value) {
    let message = clyote_runtime::pipeline_arg::never_ran(pipeline_id, Some(location), pipeline);
    (
        EXIT_NOT_STARTED,
        serde_json::json!({"code": PIPELINE_NOT_FOUND, "message": message}),
    )
}

/// The listing JSON: the core listing, with each run's exit code, the one `clyote run` returned
/// for that outcome (0 succeeded, 3 failed, 4 cancelled).
fn runs_value(list: &clyote_core::commit::RunList) -> serde_json::Value {
    let mut value = serde_json::to_value(list).expect("run list serializes");
    if let Some(runs) = value["runs"].as_array_mut() {
        for run in runs {
            let exit_code = run["state"]
                .as_str()
                .and_then(clyote_runtime::exit::failed_exit_code)
                .unwrap_or(EXIT_SUCCESS);
            run["exit_code"] = serde_json::json!(exit_code);
        }
    }
    value
}

fn rfc3339(value: &serde_json::Value) -> &str {
    value.as_str().unwrap_or("-")
}

/// What the header of a listing adds when it left runs out, and how to see them.
fn older_runs(value: &serde_json::Value, shown: usize) -> String {
    if value["more"] != true {
        String::new()
    } else if shown as u64 >= MAX_LISTED_RUNS {
        "; older runs exist".to_owned()
    } else {
        let name = value["pipeline_id"].as_str().unwrap_or_default();
        let limit = (shown as u64).saturating_mul(2).min(MAX_LISTED_RUNS);
        let command = clyote_core::product::command::CLI;
        format!(
            "; older runs exist: `{command} list runs pipeline {name} --limit {limit}` lists more"
        )
    }
}

/// The text of a run listing: one header line, the run that holds the lease, then one line per run.
fn run_list_lines(value: &serde_json::Value) -> Vec<String> {
    let runs = value["runs"].as_array().map_or(&[][..], Vec::as_slice);
    let mut lines = vec![format!(
        "Runs of {}: {} shown{}",
        value["pipeline_id"].as_str().unwrap_or_default(),
        runs.len(),
        older_runs(value, runs.len())
    )];
    if let Some(active) = value["active_run"].as_object() {
        lines.push(format!(
            "Running now: {} since {}, lease until {}",
            active
                .get("run_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default(),
            rfc3339(&active["started_at"]),
            rfc3339(&active["lease_deadline"]),
        ));
    }
    for run in runs {
        lines.push(format!(
            "{}  {}  {}  {}  rows {}  exit {}{}",
            run["run_id"].as_str().unwrap_or_default(),
            rfc3339(&run["started_at"]),
            rfc3339(&run["finished_at"]),
            run["state"].as_str().unwrap_or("unknown"),
            run["rows"],
            run["exit_code"],
            run["error_code"]
                .as_str()
                .map(|code| format!("  {code}"))
                .unwrap_or_default(),
        ));
    }
    lines.extend(
        value["stages"]
            .as_array()
            .into_iter()
            .flatten()
            .map(stage_line),
    );
    for stream in value["streams"].as_array().map_or(&[][..], Vec::as_slice) {
        lines.push(format!(
            "Last progress: {}  {}{}",
            stream["stream"].as_str().unwrap_or_default(),
            stream["last_progress_at"].as_str().unwrap_or("not known"),
            stream["last_progress_run_id"]
                .as_str()
                .map(|run_id| format!("  run {run_id}"))
                .unwrap_or_default(),
        ));
    }
    lines
}

/// A run listing as a person reads it at a terminal: times to the second, how long each run took,
/// no exit code, and one line for each stage and stream.
fn person_run_lines(value: &serde_json::Value) -> Vec<String> {
    let runs = value["runs"].as_array().map_or(&[][..], Vec::as_slice);
    let mut lines = vec![format!(
        "Runs of {}: {} shown{}",
        value["pipeline_id"].as_str().unwrap_or_default(),
        runs.len(),
        older_runs(value, runs.len())
    )];
    if let Some(active) = value["active_run"].as_object() {
        lines.push(format!(
            "Running now: {} since {}, lease until {}",
            active
                .get("run_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default(),
            to_the_second(&active["started_at"]),
            to_the_second(&active["lease_deadline"]),
        ));
    }
    if !runs.is_empty() {
        let mut rows = vec![
            ["STARTED", "TOOK", "STATE", "ROWS", "RUN ID", ""]
                .map(str::to_owned)
                .to_vec(),
        ];
        rows.extend(runs.iter().map(|run| {
            vec![
                to_the_second(&run["started_at"]),
                took(&run["started_at"], &run["finished_at"]),
                run["state"].as_str().unwrap_or("unknown").to_owned(),
                table::cell(&run["rows"]),
                run["run_id"].as_str().unwrap_or_default().to_owned(),
                run["error_code"].as_str().unwrap_or_default().to_owned(),
            ]
        }));
        lines.extend(table::aligned(&rows));
    }
    lines.extend(
        value["stages"]
            .as_array()
            .into_iter()
            .flatten()
            .map(person_stage_line),
    );
    for stream in value["streams"].as_array().map_or(&[][..], Vec::as_slice) {
        lines.push(format!(
            "Stream {}: last progress {}",
            table::clean(stream["stream"].as_str().unwrap_or_default()),
            stream["last_progress_at"].as_str().map_or_else(
                || "not known".to_owned(),
                |_| to_the_second(&stream["last_progress_at"])
            ),
        ));
    }
    lines
}

/// [`stage_line`] as a person reads it at a terminal.
fn person_stage_line(stage: &serde_json::Value) -> String {
    let run = &stage["last_run"];
    if !run.is_object() {
        return stage_line(stage);
    }
    format!(
        "Stage {} ({}): {} at {}, took {}, rows {}{}",
        stage["stage"].as_str().unwrap_or_default(),
        stage["tool"].as_str().unwrap_or_default(),
        run["state"].as_str().unwrap_or("unknown"),
        to_the_second(&run["finished_at"]),
        took(&run["started_at"], &run["finished_at"]),
        run["rows"],
        run["error_code"]
            .as_str()
            .map(|code| format!("  {code}"))
            .unwrap_or_default(),
    )
}

fn instant(value: &serde_json::Value) -> Option<chrono::DateTime<chrono::Utc>> {
    chrono::DateTime::parse_from_rfc3339(value.as_str()?)
        .ok()
        .map(|at| at.to_utc())
}

/// `2026-12-22 04:37:08Z`, or `-` where there is no time.
fn to_the_second(value: &serde_json::Value) -> String {
    instant(value).map_or_else(
        || "-".to_owned(),
        |at| at.format("%Y-%m-%d %H:%M:%SZ").to_string(),
    )
}

/// How long a run took: `0.3 s`, `2 min 5 s`, `1 h 3 min`.
fn took(started: &serde_json::Value, finished: &serde_json::Value) -> String {
    let Some(millis) = instant(started)
        .zip(instant(finished))
        .map(|(started, finished)| (finished - started).num_milliseconds().max(0))
    else {
        return "-".to_owned();
    };
    let seconds = millis / 1000;
    if seconds < 60 {
        format!("{seconds}.{} s", millis % 1000 / 100)
    } else if seconds < 3600 {
        format!("{} min {} s", seconds / 60, seconds % 60)
    } else {
        format!("{} h {} min", seconds / 3600, seconds % 3600 / 60)
    }
}

fn status_value(
    pipeline_id: &str,
    run_id: &str,
    inspection: clyote_core::commit::RunInspection,
) -> serde_json::Value {
    match inspection {
        clyote_core::commit::RunInspection::Pending {
            attempt_id,
            lease_deadline,
            runtime_execution_id,
        } => serde_json::json!({
            "pipeline_id": pipeline_id,
            "run_id": run_id,
            "state": "pending",
            "attempt_id": attempt_id,
            "lease_deadline": lease_deadline,
            "run_record": null,
            "execution_reference": runtime_execution_id,
        }),
        clyote_core::commit::RunInspection::Terminal(status) => {
            let mut value = serde_json::json!({
            "pipeline_id": pipeline_id,
            "run_id": run_id,
            "state": format!("{:?}", status.status).to_lowercase(),
            "attempt_id": status.attempt_id,
            "created_at": status.created_at,
            "finished_at": status.finished_at,
            "run_record": clyote_core::destinations::runtime(&status.destination_type)
                .and_then(|runtime| runtime.manifest_uri(&status.destination_bucket, pipeline_id, run_id))
                .map_or(serde_json::Value::Null, serde_json::Value::String),
            "execution_reference": status.runtime_execution_id,
            "error_code": status.safe_error_code,
            });
            if let Some(diagnostic) = status.http_error {
                value["http_error"] = serde_json::json!(diagnostic);
            }
            if let Some(memory) = status.memory_estimate {
                value["memory_estimate"] = serde_json::json!(memory);
            }
            // What the run's record says it moved; a record without it says nothing.
            if let Some(progress) = &status.run_progress {
                progress.mark_result(&mut value);
            }
            value
        }
    }
}

/// Why a status cannot be shown, on standard error: `plain` for a program.
fn say_unavailable(code: &str, plain: String) {
    eprintln!("{}", clyote_runtime::view::failure_lines(code, plain));
}

fn print_status_error(json: bool, code: &'static str) {
    // The diagnostic and its code are always on stderr; with `--json` stdout also holds the document.
    say_unavailable(code, format!("Status unavailable: {code}"));
    if json {
        outln!(
            "{}",
            clyote_core::diagnostic_registry::with_hint(serde_json::json!({ "code": code }))
        );
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commands/status/tests.rs"]
mod tests;
