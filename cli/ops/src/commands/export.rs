//! `clyote export`: read-only export of the committed parts or decoded rows a pipeline's
//! commit pointer references. Takes no lease, lists no staging prefixes, and changes no state
//! in the destination store.
use clyote_runtime::exit::operator_commit_error;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::process::ExitCode;

#[cfg(any(feature = "local", feature = "gcs"))]
use std::fs::{self, OpenOptions};
#[cfg(any(feature = "local", feature = "gcs"))]
use std::io::{self, BufWriter, Write as _};
#[cfg(any(feature = "local", feature = "gcs"))]
use std::path::Path;
#[cfg(any(feature = "local", feature = "gcs"))]
use std::time::Duration;

#[cfg(any(feature = "local", feature = "gcs"))]
use clyote_core::commit::{
    CommitControlPort, CommitError, MAX_OBJECT_BYTES, MAX_OBJECT_RECORDS, ObjectRef, StreamView,
    find_stream_key, parse_pointer_object, pointer_path, read_schema_document, stream_label,
    valid_digest, valid_identity, view_objects,
};
#[cfg(any(feature = "local", feature = "gcs"))]
use clyote_core::destinations::CommittedTables;
use clyote_core::diagnostic_registry::with_hint;
#[cfg(any(feature = "local", feature = "gcs"))]
use clyote_core::execution::{DestinationConfig, DestinationFormat, ExecutionError};
#[cfg(any(feature = "local", feature = "gcs"))]
use clyote_core::transform::{Tool, stages};
#[cfg(any(feature = "local", feature = "gcs"))]
use clyote_runtime::exit::{EXIT_FAILURE, EXIT_SUCCESS, EXIT_USAGE};
use clyote_runtime::exit::{EXIT_NOT_STARTED, Exit};
#[cfg(any(feature = "local", feature = "gcs"))]
use clyote_runtime::table;

/// Default maximum number of records printed in `--jsonl` mode.
pub(crate) const DEFAULT_MAX_RECORDS: usize = 100;

#[cfg(any(feature = "local", feature = "gcs"))]
const READ_TIMEOUT: Duration = Duration::from_secs(60);
#[cfg(any(feature = "local", feature = "gcs"))]
const EXPORT_MEMORY_BUDGET_BYTES: usize = 128 * 1024 * 1024;
#[cfg(any(feature = "local", feature = "gcs"))]
const PIPELINE_NOT_FOUND: &str = "pipeline_not_found";
#[cfg(any(feature = "local", feature = "gcs"))]
const JSONL_BATCH_SIZE: usize = 256;
/// The rows of each stream a table shows when there are several and no `--max-records`, as
/// `sample` does.
#[cfg(any(feature = "local", feature = "gcs"))]
const TABLE_STREAM_RECORDS: usize = 10;

#[derive(clap::Args)]
pub(crate) struct ExportArgs {
    /// The Pipeline document, as `run` takes it.
    #[arg(long, value_name = "PATH")]
    pipeline: PathBuf,
    /// Limit the export to one committed stream: its name, `namespace/name`, or raw stream key.
    /// With `--stage`, to one table the stage writes.
    #[arg(long, value_name = "STREAM")]
    stream: Option<String>,
    /// Export the tables a transform or enrich stage wrote, instead of the Pipeline's own streams.
    #[arg(long, value_name = "ID")]
    stage: Option<String>,
    /// Write each committed part as a plain file, in its own format, under this directory,
    /// grouped in one folder per stream. Refuses to overwrite an existing file.
    #[arg(
        long,
        value_name = "DIR",
        conflicts_with = "jsonl",
        required_unless_present_any = ["jsonl", "table"]
    )]
    out: Option<PathBuf>,
    /// Decode committed records and print them as JSON Lines on standard output.
    #[arg(long, conflicts_with = "out", required_unless_present_any = ["out", "table"])]
    jsonl: bool,
    /// The most records `--jsonl` prints (default: 100). In a terminal's table, the most of each
    /// stream (default: 10 when there are several).
    #[arg(long, value_name = "N", conflicts_with = "out")]
    max_records: Option<NonZeroUsize>,
    /// Print the records as a table. `export` asks for it at a terminal.
    #[arg(long, hide = true, conflicts_with_all = ["jsonl", "out"])]
    table: bool,
}

impl ExportArgs {
    /// Whether standard output gets the records, so a diagnostic goes to standard error alone.
    fn prints_rows(&self) -> bool {
        self.jsonl || self.table
    }
}

pub(crate) fn export(args: ExportArgs, json: bool) -> ExitCode {
    run_export(&args, json).unwrap_or_else(|exit| exit.0)
}

fn emit_error(
    args: &ExportArgs,
    json: bool,
    exit_code: u8,
    code: &str,
    message: Option<&str>,
) -> Exit {
    let mut payload = serde_json::json!({ "code": code });
    if let Some(message) = message {
        payload["message"] = serde_json::Value::String(message.to_owned());
    }
    if json && !args.prints_rows() {
        // The document is the result on stdout; the diagnostic and its code are on stderr.
        eprintln!(
            "{}",
            clyote_runtime::view::failure_lines(code, format!("Export failed: {code}"))
        );
        clyote_runtime::outln!("{}", with_hint(payload));
    } else if json && args.prints_rows() {
        eprintln!("{}", with_hint(payload));
    } else {
        let first = match message {
            Some(message) => format!("Export failed: {code}\n{message}"),
            None => format!("Export failed: {code}"),
        };
        super::eprint_failure(first, code, &[]);
    }
    Exit::code(exit_code)
}

/// The refusal of a stage that has committed nothing. The Pipeline was found, so the registry's
/// hint about its ID and control location does not apply: the stage has to run.
#[cfg(any(feature = "local", feature = "gcs"))]
fn stage_not_run(args: &ExportArgs, json: bool, pipeline: &str, stage: &str) -> Exit {
    let message = format!("Stage {stage} has not run: there is nothing to export yet.");
    let hint = format!(
        "Run `{} run {pipeline}.{stage}` (over MCP, `run` with `stage`); an enrich stage also needs --with-enrich.",
        clyote_core::product::command::CLI
    );
    if json {
        let payload =
            serde_json::json!({ "code": PIPELINE_NOT_FOUND, "message": message, "hint": hint });
        if args.prints_rows() {
            eprintln!("{payload}");
        } else {
            eprintln!("Export failed: {PIPELINE_NOT_FOUND}");
            clyote_runtime::outln!("{payload}");
        }
    } else {
        eprintln!(
            "{}",
            clyote_runtime::view::failure_lines(
                PIPELINE_NOT_FOUND,
                format!("Export failed: {PIPELINE_NOT_FOUND}\n{message}\nAction: {hint}"),
            )
        );
    }
    Exit::code(EXIT_FAILURE)
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn fail_with_diagnostics(
    args: &ExportArgs,
    json: bool,
    code: &str,
    diagnostics: &[clyote_core::Diagnostic],
) -> Exit {
    if json {
        let listed = diagnostics
            .iter()
            .map(|diagnostic| {
                with_hint(serde_json::json!({
                    "code": diagnostic.code,
                    "document": diagnostic.document,
                    "path": diagnostic.path,
                    "message": diagnostic.message,
                }))
            })
            .collect::<Vec<_>>();
        let payload = with_hint(serde_json::json!({ "code": code, "diagnostics": listed }));
        if args.prints_rows() {
            eprintln!("{payload}");
        } else {
            eprintln!("Export failed: {code}");
            clyote_runtime::outln!("{payload}");
        }
    } else {
        super::eprint_failure(format!("Export failed: {code}"), code, diagnostics);
    }
    Exit::code(EXIT_NOT_STARTED)
}

#[cfg(not(any(feature = "local", feature = "gcs")))]
fn run_export(args: &ExportArgs, json: bool) -> Result<ExitCode, Exit> {
    Err(emit_error(
        args,
        json,
        EXIT_NOT_STARTED,
        "CLY-COMMAND-NOT-COMPILED",
        Some("Export requires the local or gcs build feature."),
    ))
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn supported_destination_types() -> &'static [&'static str] {
    &[
        #[cfg(feature = "local")]
        clyote_local::LOCAL_DESTINATION_TYPE,
        #[cfg(feature = "gcs")]
        clyote_gcs::GCS_DESTINATION_TYPE,
    ]
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn run_export(args: &ExportArgs, json: bool) -> Result<ExitCode, Exit> {
    let refused = |failure: clyote_core::ValidationFailure| {
        let code = clyote_runtime::load::operator_configuration_code(&failure);
        fail_with_diagnostics(args, json, code, &failure.0)
    };
    let loaded = super::load_pipeline(Some(&args.pipeline)).map_err(refused)?;
    // The ID the person named: a stage's own tables are committed under other ones.
    let pipeline_id = loaded.pipeline_id.clone();
    // The commit pointers to read: the Pipeline's own, or one for each table of a stage.
    let (loaded, pipelines) = match &args.stage {
        None => {
            let pipelines = vec![loaded.pipeline_id.clone()];
            (loaded, pipelines)
        }
        Some(stage) => {
            let document =
                clyote_core::read_document_value(&args.pipeline, "pipeline").map_err(refused)?;
            let tool = Tool::ALL
                .into_iter()
                .find(|tool| {
                    stages(&document, *tool)
                        .into_iter()
                        .any(|entry| entry.id == stage)
                })
                .unwrap_or(Tool::Transform);
            // A stage the file does not hold is refused here.
            let loaded =
                clyote_core::load_stage(&args.pipeline, tool, Some(stage)).map_err(refused)?;
            let pipelines = stage_pipelines(&document[tool.key()][stage], stage, args, json)?;
            (loaded, pipelines)
        }
    };

    if clyote_core::destinations::runtime(&loaded.destination_type)
        .is_some_and(|runtime| runtime.reads_tables())
    {
        let ids = (pipeline_id.as_str(), pipelines.as_slice());
        return export_from_tables(&loaded, ids, args, json);
    }

    #[cfg(feature = "local")]
    if loaded.destination_type == clyote_local::LOCAL_DESTINATION_TYPE {
        let destination = loaded.plan.destination().ok_or_else(|| {
            emit_error(
                args,
                json,
                EXIT_NOT_STARTED,
                "CLY-CONFIGURATION-INVALID",
                Some("The local destination block is incomplete."),
            )
        })?;
        let root = PathBuf::from(&destination.bucket);
        if !root.exists() {
            if let Some(stage) = &args.stage {
                return Err(stage_not_run(args, json, &pipeline_id, stage));
            }
            let message = clyote_runtime::pipeline_arg::never_ran(
                &loaded.pipeline_id,
                Some(&root.display().to_string()),
                Some(&args.pipeline),
            );
            return Err(emit_error(
                args,
                json,
                EXIT_FAILURE,
                PIPELINE_NOT_FOUND,
                Some(&message),
            ));
        }
        if !root.is_dir() {
            let message = format!(
                "Local destination path {} is not a directory.",
                root.display()
            );
            return Err(emit_error(
                args,
                json,
                EXIT_NOT_STARTED,
                "storage_failed",
                Some(&message),
            ));
        }
        let mut store = clyote_local::LocalObjectStore::open_existing(root).map_err(|error| {
            emit_error(
                args,
                json,
                EXIT_NOT_STARTED,
                operator_commit_error(&error),
                None,
            )
        })?;
        let ids = (pipeline_id.as_str(), pipelines.as_slice());
        return export_from_store(&mut store, &loaded, ids, destination, args, json);
    }

    #[cfg(feature = "gcs")]
    if loaded.destination_type == clyote_gcs::GCS_DESTINATION_TYPE {
        let destination = loaded.plan.destination().ok_or_else(|| {
            emit_error(
                args,
                json,
                EXIT_NOT_STARTED,
                "CLY-CONFIGURATION-INVALID",
                Some("The GCS destination block is incomplete."),
            )
        })?;
        let declared = super::declared_control(&loaded)
            .map_err(|code| emit_error(args, json, EXIT_NOT_STARTED, code, None))?;
        // The client a run uses, so that the export reaches the same endpoint and identity.
        let client = clyote_runtime::composition::gcs_client()
            .map_err(|code| emit_error(args, json, EXIT_NOT_STARTED, code, None))?;
        let mut store = clyote_gcs::GcsObjectStore::new(destination.bucket.clone(), client)
            .in_prefix(&destination.prefix)
            .with_declared_control(declared);
        let ids = (pipeline_id.as_str(), pipelines.as_slice());
        return export_from_store(&mut store, &loaded, ids, destination, args, json);
    }

    Err(unsupported_destination(
        args,
        json,
        &loaded.destination_type,
    ))
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn unsupported_destination(args: &ExportArgs, json: bool, kind: &str) -> Exit {
    let mut supported = supported_destination_types().to_vec();
    if clyote_core::destinations::runtime("duckdb").is_some_and(|runtime| runtime.reads_tables()) {
        supported.push("duckdb");
    }
    let supported = supported.join(", ");
    let message = format!(
        "Destination type '{kind}' does not support export (supported types: {supported})."
    );
    emit_error(
        args,
        json,
        EXIT_NOT_STARTED,
        clyote_core::destinations::OPERATION_UNSUPPORTED,
        Some(&message),
    )
}

/// The pipeline `<stage>--<table>` of each table the stage writes, or of the one `--stream` names.
#[cfg(any(feature = "local", feature = "gcs"))]
fn stage_pipelines(
    block: &serde_json::Value,
    stage: &str,
    args: &ExportArgs,
    json: bool,
) -> Result<Vec<String>, Exit> {
    let tables: Vec<&str> = block["outputs"]
        .as_object()
        .map(|outputs| outputs.keys().map(String::as_str).collect())
        .unwrap_or_default();
    let wanted: Vec<String> = tables
        .iter()
        .filter(|table| args.stream.as_deref().is_none_or(|name| name == **table))
        .map(|table| format!("{stage}--{table}"))
        .collect();
    if let Some(requested) = args.stream.as_deref()
        && wanted.is_empty()
    {
        let message = format!(
            "Unknown stream '{requested}'. Stage {stage} writes: {}.",
            tables.join(", ")
        );
        return Err(emit_error(
            args,
            json,
            EXIT_USAGE,
            "export_stream_unknown",
            Some(&message),
        ));
    }
    Ok(wanted)
}

#[cfg(any(feature = "local", feature = "gcs"))]
struct SelectedStream {
    /// The pipeline whose pointer holds the stream.
    pipeline: String,
    key: String,
    label: String,
    view: StreamView,
    objects: Vec<ObjectRef>,
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn export_from_store<S: CommitControlPort>(
    store: &mut S,
    loaded: &clyote_core::ValidatedConfiguration,
    (pipeline_id, pipelines): (&str, &[String]),
    destination: &DestinationConfig,
    args: &ExportArgs,
    json: bool,
) -> Result<ExitCode, Exit> {
    let mut committed: Vec<(String, String, StreamView)> = Vec::new();
    for pipeline in pipelines {
        let Some(pointer_object) =
            store
                .read(&pointer_path(pipeline), READ_TIMEOUT)
                .map_err(|error| {
                    emit_error(
                        args,
                        json,
                        EXIT_NOT_STARTED,
                        operator_commit_error(&error),
                        None,
                    )
                })?
        else {
            continue;
        };
        super::check_contract(store, pipeline)
            .map_err(|code| emit_error(args, json, EXIT_NOT_STARTED, code, None))?;
        let pointer = parse_pointer_object(&pointer_object).map_err(|error| {
            emit_error(
                args,
                json,
                EXIT_FAILURE,
                operator_commit_error(&error),
                None,
            )
        })?;
        committed.extend(
            pointer
                .streams
                .into_iter()
                .map(|(key, view)| (pipeline.clone(), key, view)),
        );
    }
    if committed.is_empty() {
        if let Some(stage) = &args.stage {
            return Err(stage_not_run(args, json, pipeline_id, stage));
        }
        let message = clyote_runtime::pipeline_arg::never_ran(
            &loaded.pipeline_id,
            None,
            Some(&args.pipeline),
        );
        return Err(emit_error(
            args,
            json,
            EXIT_FAILURE,
            PIPELINE_NOT_FOUND,
            Some(&message),
        ));
    }
    committed.sort_by_cached_key(|(_, key, _)| (stream_label(key), key.clone()));

    // With `--stage`, `--stream` has already chosen the pipelines.
    if let Some(requested) = args.stream.as_deref().filter(|_| args.stage.is_none()) {
        let keys: Vec<&str> = committed.iter().map(|(_, key, _)| key.as_str()).collect();
        let wanted = requested_stream(args, json, requested, &keys, &[])?;
        committed.retain(|(_, key, _)| *key == wanted);
    }

    let mut selected = Vec::with_capacity(committed.len());
    for (pipeline, key, view) in committed {
        let label = stream_label(&key);
        if !valid_identity(&view.identity) {
            return Err(emit_error(
                args,
                json,
                EXIT_FAILURE,
                "control_state_invalid",
                Some("Committed stream view carries an invalid output identity."),
            ));
        }
        let objects =
            view_objects(store, &pipeline, &key, &view, READ_TIMEOUT).map_err(|error| {
                emit_error(
                    args,
                    json,
                    EXIT_FAILURE,
                    operator_commit_error(&error),
                    None,
                )
            })?;
        for object in &objects {
            if object.generation == 0
                || !valid_digest(&object.sha256)
                || object.path.is_empty()
                || object.path.contains('\0')
            {
                return Err(emit_error(
                    args,
                    json,
                    EXIT_FAILURE,
                    "control_state_invalid",
                    Some("Committed stream view contains an invalid object reference."),
                ));
            }
        }
        selected.push(SelectedStream {
            pipeline,
            key,
            label,
            view,
            objects,
        });
    }

    if let Some(out) = args.out.as_deref() {
        let local_root =
            (loaded.destination_type == "local").then(|| Path::new(&destination.bucket));
        export_to_directory(store, destination, &selected, out, local_root, args, json)
    } else {
        let max_records = args
            .max_records
            .map_or(DEFAULT_MAX_RECORDS, NonZeroUsize::get);
        export_to_jsonl(
            store,
            loaded,
            destination,
            &selected,
            max_records,
            args,
            json,
        )
    }
}

/// The key among `keys` that `--stream` names, by its name, `namespace/name`, raw key or, where
/// the destination has tables, the name of its table (`aliases`: table and key).
#[cfg(any(feature = "local", feature = "gcs"))]
fn requested_stream(
    args: &ExportArgs,
    json: bool,
    requested: &str,
    keys: &[&str],
    aliases: &[(&str, &str)],
) -> Result<String, Exit> {
    // The raw key of a commit record is accepted as it is.
    let found = match keys.iter().find(|key| **key == requested) {
        Some(key) => Ok(Some((*key).to_owned())),
        None => find_stream_key(requested, keys.iter().copied()),
    };
    let message = match found {
        Ok(Some(key)) => return Ok(key),
        Err(several) => format!(
            "Several streams are named '{requested}'. Name one of: {}.",
            several.join(", ")
        ),
        Ok(None) => {
            if let Some((_, key)) = aliases.iter().find(|(table, _)| *table == requested) {
                return Ok((*key).to_owned());
            }
            format!(
                "Unknown stream '{requested}'. Committed streams: {}.",
                keys.iter()
                    .map(|key| stream_label(key))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        }
    };
    Err(emit_error(
        args,
        json,
        EXIT_USAGE,
        "export_stream_unknown",
        Some(&message),
    ))
}

/// What an export to standard output read of one stream.
#[cfg(any(feature = "local", feature = "gcs"))]
struct StreamRows {
    label: String,
    /// The rows a table draws; empty for JSON Lines, which are written as they are read.
    records: Vec<serde_json::Value>,
    printed: u64,
    total: u64,
}

/// The line about rows: how many of how many were printed and how to get the rest, `enough`
/// being the `--max-records` that prints them all. A table leaves columns out and cuts cells, so
/// it also says how to read the full records. `None` when there is nothing to add.
#[cfg(any(feature = "local", feature = "gcs"))]
fn left_note(printed: u64, total: u64, enough: u64, table: bool) -> Option<String> {
    let all = format!("add --max-records {enough}, or write the files with --out DIR.");
    let counted = format!("Printed {printed} of {total} rows.");
    match (table, printed < total) {
        (false, true) => Some(format!("{counted} For all of them, {all}")),
        (true, true) => Some(format!(
            "{counted} For the full records, use --jsonl; for all of them, {all}"
        )),
        (true, false) if total > 0 => Some(format!("{counted} For the full records, use --jsonl.")),
        _ => None,
    }
}

/// The rows of each stream as the table `sample` prints, without the columns the writer adds.
/// With several streams each has its name, and under its table how many of its rows that is.
#[cfg(any(feature = "local", feature = "gcs"))]
fn table_lines(streams: &[StreamRows], width: usize) -> Vec<String> {
    if streams.iter().all(|stream| stream.records.is_empty()) {
        return vec!["No committed row to read.".to_owned()];
    }
    let several = streams.len() > 1;
    let mut lines = Vec::new();
    for stream in streams {
        if several {
            lines.push(format!("Stream {}:", table::clean(&stream.label)));
        }
        if stream.records.is_empty() {
            lines.push("No committed row.".to_owned());
            continue;
        }
        let records: Vec<&serde_json::Value> = stream.records.iter().collect();
        let (columns, rows) = table::of_records(&records);
        lines.extend(table::boxed(&columns, &rows, width));
        if several {
            lines.push(format!("{} of {} rows.", stream.printed, stream.total));
        }
    }
    lines
}

/// The note about what an export left: the counts, its text, and the streams the shared limit of
/// JSON Lines did not reach.
#[cfg(any(feature = "local", feature = "gcs"))]
fn what_was_left(streams: &[StreamRows], table: bool) -> Option<serde_json::Value> {
    let printed: u64 = streams.iter().map(|stream| stream.printed).sum();
    let total: u64 = streams.iter().map(|stream| stream.total).sum();
    // A table's limit is of each stream, so the largest stream says what prints every row.
    let enough = if table {
        streams.iter().map(|stream| stream.total).max().unwrap_or(0)
    } else {
        total
    };
    let mut message = left_note(printed, total, enough, table)?;
    let not_reached: Vec<String> = streams
        .iter()
        .filter(|stream| stream.printed == 0 && stream.total > 0)
        .map(|stream| table::clean(&stream.label))
        .collect();
    let mut note = serde_json::json!({
        "severity": "WARNING",
        "printed": printed,
        "total": total,
    });
    if !not_reached.is_empty() {
        message = format!("{message} Not reached: {}.", not_reached.join(", "));
        note["not_reached"] = serde_json::json!(not_reached);
    }
    note["message"] = serde_json::json!(message);
    Some(note)
}

/// Says [`what_was_left`] on standard error: standard output holds the rows alone, so a program
/// that reads it gets nothing but rows.
#[cfg(any(feature = "local", feature = "gcs"))]
fn say_what_was_left(streams: &[StreamRows], table: bool, json: bool) {
    let Some(note) = what_was_left(streams, table) else {
        return;
    };
    if json {
        eprintln!("{note}");
    } else {
        eprintln!("{}", note["message"].as_str().unwrap_or_default());
    }
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn part_format(object_path: &str, default_format: DestinationFormat) -> DestinationFormat {
    if object_path.ends_with(".parquet") {
        DestinationFormat::Parquet
    } else if object_path.ends_with(".avro") {
        DestinationFormat::Avro
    } else if object_path.ends_with(".csv") {
        DestinationFormat::Csv
    } else if object_path.ends_with(".orc") {
        DestinationFormat::Orc
    } else if object_path.ends_with(".jsonl") {
        DestinationFormat::Jsonl
    } else {
        default_format
    }
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn format_extension(format: DestinationFormat) -> &'static str {
    match format {
        DestinationFormat::Parquet => "parquet",
        DestinationFormat::Avro => "avro",
        DestinationFormat::Csv => "csv",
        DestinationFormat::Orc => "orc",
        DestinationFormat::Jsonl => "jsonl",
    }
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn safe_path_segment(segment: &str) -> bool {
    !segment.is_empty()
        && segment != "."
        && segment != ".."
        && !segment.contains(['/', '\\', ':', '\0'])
        && !segment.chars().any(char::is_control)
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn stream_output_dir(out: &Path, stream_key: &str) -> Option<PathBuf> {
    let (namespace, name) = serde_json::from_str::<(Option<String>, String)>(stream_key).ok()?;
    if !safe_path_segment(&name) {
        return None;
    }
    match namespace {
        Some(namespace) => {
            if !safe_path_segment(&namespace) {
                return None;
            }
            Some(out.join(namespace).join(name))
        }
        None => Some(out.join(name)),
    }
}

/// Refuses an `--out` that exists and is not a directory.
#[cfg(any(feature = "local", feature = "gcs"))]
fn check_output_root(out: &Path, args: &ExportArgs, json: bool) -> Result<(), Exit> {
    if let Ok(meta) = fs::symlink_metadata(out)
        && !meta.is_dir()
    {
        let message = format!(
            "Output path {} already exists and is not a directory.",
            out.display()
        );
        return Err(emit_error(
            args,
            json,
            EXIT_NOT_STARTED,
            "export_output_failed",
            Some(&message),
        ));
    }
    Ok(())
}

/// The folder of a stream under `--out`.
#[cfg(any(feature = "local", feature = "gcs"))]
fn stream_directory(
    out: &Path,
    key: &str,
    label: &str,
    local_root: Option<&Path>,
    args: &ExportArgs,
    json: bool,
) -> Result<PathBuf, Exit> {
    let invalid = |message: String| {
        emit_error(
            args,
            json,
            EXIT_NOT_STARTED,
            "export_output_path_invalid",
            Some(&message),
        )
    };
    let directory = stream_output_dir(out, key).ok_or_else(|| {
        invalid(format!(
            "Stream '{label}' cannot be mapped to a safe folder."
        ))
    })?;
    check_output_directory(out, &directory, local_root)
        .map_err(|error| invalid(error.to_string()))?;
    Ok(directory)
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn output_exists(args: &ExportArgs, json: bool, target: &Path) -> Exit {
    let message = format!("Refusing to overwrite existing file {}.", target.display());
    emit_error(
        args,
        json,
        EXIT_NOT_STARTED,
        "export_output_exists",
        Some(&message),
    )
}

/// The report of `--out`: the streams, then the totals (parts, bytes, records).
#[cfg(any(feature = "local", feature = "gcs"))]
fn say_exported(
    out: &Path,
    reports: &[serde_json::Value],
    (parts, bytes, records): (u64, u64, u64),
    json: bool,
) {
    let say = clyote_runtime::result::print_line;
    if json {
        say(&serde_json::json!({
            "out": out.display().to_string(),
            "streams": reports,
            "totals": {
                "streams": reports.len(),
                "parts": parts,
                "bytes": bytes,
                "records": records,
            },
        })
        .to_string());
        return;
    }
    for report in reports {
        say(&format!(
            "Stream {}: {} part(s), {} bytes, {} record(s) -> {}",
            clyote_runtime::table::clean(report["stream"].as_str().unwrap_or_default()),
            report["parts"],
            report["bytes"],
            report["records"],
            report["directory"].as_str().unwrap_or_default(),
        ));
    }
    say(&format!(
        "Exported {} stream(s), {parts} part(s), {bytes} bytes, {records} record(s) to {}.",
        reports.len(),
        out.display(),
    ));
}

/// Check existing ancestors even when the requested directory does not exist yet.
#[cfg(any(feature = "local", feature = "gcs"))]
fn check_output_directory(
    out: &Path,
    directory: &Path,
    local_root: Option<&Path>,
) -> io::Result<()> {
    for ancestor in directory.ancestors() {
        let path = if ancestor.as_os_str().is_empty() {
            Path::new(".")
        } else {
            ancestor
        };
        match fs::symlink_metadata(path) {
            Ok(metadata) => {
                if ancestor.starts_with(out) && !metadata.is_dir() {
                    return Err(io::Error::other(format!(
                        "{} is not a plain directory.",
                        path.display()
                    )));
                }
                if let Some(root) = local_root
                    && path.canonicalize()?.starts_with(root)
                {
                    return Err(io::Error::other(format!(
                        "Output directory {} is inside the local store.",
                        directory.display()
                    )));
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn read_verified_part<S: CommitControlPort>(
    store: &mut S,
    object: &ObjectRef,
    args: &ExportArgs,
    json: bool,
) -> Result<Vec<u8>, Exit> {
    store
        .read_output(object, MAX_OBJECT_BYTES, READ_TIMEOUT)
        .map_err(|error| match error {
            CommitError::InvalidPreparedOutput => emit_error(
                args,
                json,
                EXIT_FAILURE,
                "export_object_corrupt",
                Some("A committed part failed size, generation, or SHA-256 verification."),
            ),
            other => emit_error(
                args,
                json,
                EXIT_FAILURE,
                operator_commit_error(&other),
                None,
            ),
        })
}

#[cfg(any(feature = "local", feature = "gcs"))]
struct PlannedPart<'a> {
    object: &'a ObjectRef,
    target: PathBuf,
    format: DestinationFormat,
}

#[cfg(any(feature = "local", feature = "gcs"))]
struct PlannedStream<'a> {
    stream: &'a SelectedStream,
    directory: PathBuf,
    parts: Vec<PlannedPart<'a>>,
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn export_to_directory<S: CommitControlPort>(
    store: &mut S,
    destination: &DestinationConfig,
    selected: &[SelectedStream],
    out: &Path,
    local_root: Option<&Path>,
    args: &ExportArgs,
    json: bool,
) -> Result<ExitCode, Exit> {
    check_output_root(out, args, json)?;

    let local_root = local_root
        .map(fs::canonicalize)
        .transpose()
        .map_err(|error| {
            emit_error(
                args,
                json,
                EXIT_NOT_STARTED,
                "export_output_path_invalid",
                Some(&error.to_string()),
            )
        })?;

    let mut plan = Vec::with_capacity(selected.len());
    for stream in selected {
        let directory = stream_directory(
            out,
            &stream.key,
            &stream.label,
            local_root.as_deref(),
            args,
            json,
        )?;
        let mut parts = Vec::with_capacity(stream.objects.len());
        for (index, object) in stream.objects.iter().enumerate() {
            let format = part_format(&object.path, destination.format);
            let ext = format_extension(format);
            let target = directory.join(format!("part-{index:08}.{ext}"));
            if fs::symlink_metadata(&target).is_ok() {
                return Err(output_exists(args, json, &target));
            }
            parts.push(PlannedPart {
                object,
                target,
                format,
            });
        }
        plan.push(PlannedStream {
            stream,
            directory,
            parts,
        });
    }

    let mut created_files: Vec<PathBuf> = Vec::new();
    let cleanup = |files: &[PathBuf]| {
        for path in files {
            let _ = fs::remove_file(path);
        }
    };

    let mut stream_reports = Vec::with_capacity(plan.len());
    let mut total_parts: u64 = 0;
    let mut total_bytes: u64 = 0;
    let mut total_records: u64 = 0;

    for planned in &plan {
        let mut stream_parts: u64 = 0;
        let mut stream_bytes: u64 = 0;
        let mut stream_records: u64 = 0;
        let mut written_paths: Vec<String> = Vec::with_capacity(planned.parts.len());

        for part in &planned.parts {
            let bytes = match read_verified_part(store, part.object, args, json) {
                Ok(bytes) => bytes,
                Err(exit) => {
                    cleanup(&created_files);
                    return Err(exit);
                }
            };
            if let Err(error) = fs::create_dir_all(&planned.directory) {
                cleanup(&created_files);
                let message = format!(
                    "Could not create directory {}: {error}.",
                    planned.directory.display()
                );
                return Err(emit_error(
                    args,
                    json,
                    EXIT_FAILURE,
                    "export_output_failed",
                    Some(&message),
                ));
            }
            let mut file = match OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&part.target)
            {
                Ok(file) => file,
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    cleanup(&created_files);
                    return Err(output_exists(args, json, &part.target));
                }
                Err(error) => {
                    cleanup(&created_files);
                    let message =
                        format!("Could not create file {}: {error}.", part.target.display());
                    return Err(emit_error(
                        args,
                        json,
                        EXIT_FAILURE,
                        "export_output_failed",
                        Some(&message),
                    ));
                }
            };
            created_files.push(part.target.clone());
            if let Err(error) = file.write_all(&bytes).and_then(|()| file.flush()) {
                cleanup(&created_files);
                let message = format!("Could not write file {}: {error}.", part.target.display());
                return Err(emit_error(
                    args,
                    json,
                    EXIT_FAILURE,
                    "export_output_failed",
                    Some(&message),
                ));
            }
            stream_parts += 1;
            stream_bytes = stream_bytes.saturating_add(bytes.len() as u64);
            stream_records = stream_records.saturating_add(part.object.records);
            written_paths.push(part.target.display().to_string());
        }

        total_parts += stream_parts;
        total_bytes = total_bytes.saturating_add(stream_bytes);
        total_records = total_records.saturating_add(stream_records);
        let stream_format = planned
            .parts
            .first()
            .map_or(destination.format, |part| part.format);
        stream_reports.push(serde_json::json!({
            "stream": planned.stream.label,
            "stream_key": planned.stream.key,
            "directory": planned.directory.display().to_string(),
            "format": format_extension(stream_format),
            "parts": stream_parts,
            "bytes": stream_bytes,
            "records": stream_records,
            "files": written_paths,
        }));
    }

    let totals = (total_parts, total_bytes, total_records);
    say_exported(out, &stream_reports, totals, json);

    Ok(ExitCode::from(EXIT_SUCCESS))
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn resolve_schema_document<S: CommitControlPort>(
    store: &mut S,
    loaded: &clyote_core::ValidatedConfiguration,
    stream: &SelectedStream,
    args: &ExportArgs,
    json: bool,
) -> Result<serde_json::Value, Exit> {
    if let Some(document) = read_schema_document(
        store,
        &stream.pipeline,
        &stream.view.identity.schema,
        READ_TIMEOUT,
    )
    .map_err(|error| {
        emit_error(
            args,
            json,
            EXIT_FAILURE,
            operator_commit_error(&error),
            None,
        )
    })? {
        return Ok(document);
    }
    for descriptor in loaded.plan.selected_stream_descriptors() {
        if descriptor.stream_key == stream.key
            && let Some(mapper) = loaded.plan.mapper_of(descriptor.source_index)
            && mapper.identity() == stream.view.identity
        {
            return Ok(mapper.identity_document().clone());
        }
    }
    let message = format!(
        "Committed schema document for stream '{}' was not found in the store.",
        stream.label
    );
    Err(emit_error(
        args,
        json,
        EXIT_FAILURE,
        "export_schema_unavailable",
        Some(&message),
    ))
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn export_to_jsonl<S: CommitControlPort>(
    store: &mut S,
    loaded: &clyote_core::ValidatedConfiguration,
    destination: &DestinationConfig,
    selected: &[SelectedStream],
    max_records: usize,
    args: &ExportArgs,
    json: bool,
) -> Result<ExitCode, Exit> {
    let mut stdout = BufWriter::new(io::stdout().lock());
    let mut emitted: usize = 0;
    // JSON Lines share one limit. A table gives each stream its own, so none goes unseen.
    let several = selected.len() > 1;
    let per_stream = args.max_records.map_or(
        if several {
            TABLE_STREAM_RECORDS
        } else {
            DEFAULT_MAX_RECORDS
        },
        NonZeroUsize::get,
    );
    // A table is drawn once every row is read: the rows of each stream, under its name.
    let mut streams: Vec<StreamRows> = selected
        .iter()
        .map(|stream| StreamRows {
            label: stream.label.clone(),
            records: Vec::new(),
            printed: 0,
            total: stream.objects.iter().map(|object| object.records).sum(),
        })
        .collect();

    for (stream, shown) in selected.iter().zip(&mut streams) {
        let limit = if args.table {
            emitted.saturating_add(per_stream)
        } else {
            max_records
        };
        if emitted >= limit {
            break;
        }
        if stream.objects.is_empty() {
            continue;
        }
        let schema_document = resolve_schema_document(store, loaded, stream, args, json)?;
        for object in &stream.objects {
            if emitted >= limit {
                break;
            }
            let bytes = read_verified_part(store, object, args, json)?;
            if object.records > MAX_OBJECT_RECORDS as u64 {
                return Err(emit_error(
                    args,
                    json,
                    EXIT_FAILURE,
                    "export_decode_failed",
                    Some("A committed part exceeds the single-object record limit."),
                ));
            }
            let format = part_format(&object.path, destination.format);
            let object_max_records = usize::try_from(object.records)
                .unwrap_or(MAX_OBJECT_RECORDS)
                .clamp(1, MAX_OBJECT_RECORDS);
            let remaining = limit - emitted;
            let batch_size = remaining.min(JSONL_BATCH_SIZE);
            let mut decoded_in_object: u64 = 0;
            let mut reached_limit = false;
            let mut write_failed = false;
            let mut reader_gone = false;

            let decode = clyote_formats::decode_committed_records_batched(
                format,
                &bytes,
                &schema_document,
                &stream.view.identity,
                MAX_OBJECT_BYTES,
                object_max_records,
                EXPORT_MEMORY_BUDGET_BYTES,
                batch_size,
                |batch| {
                    for record in batch {
                        decoded_in_object += 1;
                        if emitted < limit {
                            if args.table {
                                shown.records.push(record.clone());
                            } else if let Err(error) = serde_json::to_writer(&mut stdout, record)
                                .map_err(io::Error::from)
                                .and_then(|()| writeln!(&mut stdout))
                            {
                                reader_gone = clyote_runtime::result::reader_closed(&error);
                                write_failed = true;
                                return Err(ExecutionError::Sink);
                            }
                            emitted += 1;
                            shown.printed += 1;
                            if emitted == limit {
                                reached_limit = true;
                                return Err(ExecutionError::Cancelled);
                            }
                        }
                    }
                    Ok(())
                },
            );

            match decode {
                Ok(()) => {
                    if decoded_in_object != object.records {
                        return Err(emit_error(
                            args,
                            json,
                            EXIT_FAILURE,
                            "export_object_corrupt",
                            Some(
                                "Decoded row count disagreed with the committed part's declared count.",
                            ),
                        ));
                    }
                }
                Err(ExecutionError::Cancelled) if reached_limit => {
                    break;
                }
                // A reader that closed the pipe asked for no more rows: the export ends.
                Err(_) if reader_gone => return Ok(ExitCode::from(EXIT_SUCCESS)),
                Err(_) if write_failed => {
                    return Err(emit_error(
                        args,
                        json,
                        EXIT_FAILURE,
                        "export_output_failed",
                        Some("Could not write JSON Lines to standard output."),
                    ));
                }
                Err(_) => {
                    return Err(emit_error(
                        args,
                        json,
                        EXIT_FAILURE,
                        "export_decode_failed",
                        Some("A committed part could not be decoded against its committed schema."),
                    ));
                }
            }
        }
    }

    finish_rows(stdout, &streams, args, json)
}

/// Draws the table when one was asked for, ends the output and says what was left.
#[cfg(any(feature = "local", feature = "gcs"))]
fn finish_rows(
    mut stdout: impl io::Write,
    streams: &[StreamRows],
    args: &ExportArgs,
    json: bool,
) -> Result<ExitCode, Exit> {
    let drawn = if args.table {
        table_lines(streams, table::width())
            .iter()
            .try_for_each(|line| writeln!(&mut stdout, "{line}"))
    } else {
        Ok(())
    };
    match drawn.and_then(|()| stdout.flush()) {
        Ok(()) => {}
        Err(error) if clyote_runtime::result::reader_closed(&error) => {
            return Ok(ExitCode::from(EXIT_SUCCESS));
        }
        Err(_) => {
            return Err(emit_error(
                args,
                json,
                EXIT_FAILURE,
                "export_output_failed",
                Some("Could not flush standard output."),
            ));
        }
    }
    say_what_was_left(streams, args.table, json);
    Ok(ExitCode::from(EXIT_SUCCESS))
}

/// A committed stream of a destination that keeps its rows in tables.
#[cfg(any(feature = "local", feature = "gcs"))]
struct TableStream {
    key: String,
    label: String,
    table: String,
    /// The columns of the table, as a JSON Schema.
    columns: serde_json::Value,
}

/// The export of a destination that keeps its rows in database tables: the same records, limits
/// and messages as for committed parts. `--out` writes one Parquet file for each stream.
#[cfg(any(feature = "local", feature = "gcs"))]
fn export_from_tables(
    loaded: &clyote_core::ValidatedConfiguration,
    (pipeline_id, pipelines): (&str, &[String]),
    args: &ExportArgs,
    json: bool,
) -> Result<ExitCode, Exit> {
    let runtime = clyote_core::destinations::runtime(&loaded.destination_type)
        .ok_or_else(|| unsupported_destination(args, json, &loaded.destination_type))?;
    let path = runtime
        .control_database_path(loaded)
        .map(|path| path.display().to_string());
    let never = || match &args.stage {
        Some(stage) => stage_not_run(args, json, pipeline_id, stage),
        None => {
            let message = clyote_runtime::pipeline_arg::never_ran(
                &loaded.pipeline_id,
                path.as_deref(),
                Some(&args.pipeline),
            );
            emit_error(args, json, EXIT_FAILURE, PIPELINE_NOT_FOUND, Some(&message))
        }
    };
    let failed = |message: String| {
        emit_error(
            args,
            json,
            EXIT_NOT_STARTED,
            "storage_failed",
            Some(&message),
        )
    };
    let mut tables = runtime
        .open_tables(loaded)
        .map_err(failed)?
        .ok_or_else(never)?;

    let mut committed: Vec<(String, String)> = Vec::new();
    for pipeline in pipelines {
        let store = tables.control();
        let Some(pointer_object) =
            store
                .read(&pointer_path(pipeline), READ_TIMEOUT)
                .map_err(|error| {
                    emit_error(
                        args,
                        json,
                        EXIT_NOT_STARTED,
                        operator_commit_error(&error),
                        None,
                    )
                })?
        else {
            continue;
        };
        super::check_contract(store, pipeline)
            .map_err(|code| emit_error(args, json, EXIT_NOT_STARTED, code, None))?;
        let pointer = parse_pointer_object(&pointer_object).map_err(|error| {
            emit_error(
                args,
                json,
                EXIT_FAILURE,
                operator_commit_error(&error),
                None,
            )
        })?;
        committed.extend(
            pointer
                .external_streams
                .into_iter()
                .map(|(key, view)| (key, view.target.table)),
        );
    }
    if committed.is_empty() {
        return Err(never());
    }
    committed.sort_by_cached_key(|(key, _)| (stream_label(key), key.clone()));
    if let Some(requested) = args.stream.as_deref().filter(|_| args.stage.is_none()) {
        let keys: Vec<&str> = committed.iter().map(|(key, _)| key.as_str()).collect();
        let aliases: Vec<(&str, &str)> = committed
            .iter()
            .map(|(key, table)| (table.as_str(), key.as_str()))
            .collect();
        let wanted = requested_stream(args, json, requested, &keys, &aliases)?;
        committed.retain(|(key, _)| *key == wanted);
    }

    let mut selected = Vec::with_capacity(committed.len());
    for (key, table) in committed {
        let columns = tables.schema(&table).map_err(failed)?.ok_or_else(|| {
            failed(format!(
                "The table {table} is not in {} any more. Run the pipeline again to write it.",
                path.as_deref().unwrap_or("the database")
            ))
        })?;
        selected.push(TableStream {
            label: stream_label(&key),
            key,
            table,
            columns,
        });
    }

    match args.out.as_deref() {
        Some(out) => tables_to_directory(tables.as_mut(), &selected, out, args, json),
        None => tables_to_jsonl(tables.as_mut(), &selected, args, json),
    }
}

/// Every record of `stream`, page by page, to `each` until it returns `false`.
#[cfg(any(feature = "local", feature = "gcs"))]
fn table_records(
    tables: &mut dyn CommittedTables,
    stream: &TableStream,
    args: &ExportArgs,
    json: bool,
    mut each: impl FnMut(&[serde_json::Value]) -> Result<bool, Exit>,
) -> Result<(), Exit> {
    let failed = |message: String| {
        emit_error(
            args,
            json,
            EXIT_FAILURE,
            "export_decode_failed",
            Some(&message),
        )
    };
    let unreadable = || {
        failed(format!(
            "A row of the table {} does not fit its columns.",
            stream.table
        ))
    };
    let mut from = None;
    loop {
        let (rows, next) = tables.page(&stream.table, from).map_err(failed)?;
        if !rows.is_empty() {
            let batch = clyote_formats::physical_records_batch(&stream.columns, &rows)
                .map_err(|_| unreadable())?;
            let records = clyote_formats::batch_records(&batch).map_err(|_| unreadable())?;
            if !each(&records)? {
                return Ok(());
            }
        }
        match next {
            Some(next) => from = Some(next),
            None => return Ok(()),
        }
    }
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn tables_to_jsonl(
    tables: &mut dyn CommittedTables,
    selected: &[TableStream],
    args: &ExportArgs,
    json: bool,
) -> Result<ExitCode, Exit> {
    let mut stdout = BufWriter::new(io::stdout().lock());
    let mut emitted: usize = 0;
    let max_records = args
        .max_records
        .map_or(DEFAULT_MAX_RECORDS, NonZeroUsize::get);
    let per_stream = args.max_records.map_or(
        if selected.len() > 1 {
            TABLE_STREAM_RECORDS
        } else {
            DEFAULT_MAX_RECORDS
        },
        NonZeroUsize::get,
    );
    let mut streams = Vec::with_capacity(selected.len());
    for stream in selected {
        let total = tables.rows(&stream.table).map_err(|message| {
            emit_error(
                args,
                json,
                EXIT_FAILURE,
                "export_decode_failed",
                Some(&message),
            )
        })?;
        streams.push(StreamRows {
            label: stream.label.clone(),
            records: Vec::new(),
            printed: 0,
            total,
        });
    }

    let mut reader_gone = false;
    for (stream, shown) in selected.iter().zip(&mut streams) {
        let limit = if args.table {
            emitted.saturating_add(per_stream)
        } else {
            max_records
        };
        if emitted >= limit {
            break;
        }
        table_records(tables, stream, args, json, |records| {
            for record in records {
                if emitted >= limit {
                    break;
                }
                if args.table {
                    shown.records.push(record.clone());
                } else if let Err(error) = serde_json::to_writer(&mut stdout, record)
                    .map_err(io::Error::from)
                    .and_then(|()| writeln!(&mut stdout))
                {
                    if clyote_runtime::result::reader_closed(&error) {
                        reader_gone = true;
                        return Ok(false);
                    }
                    return Err(emit_error(
                        args,
                        json,
                        EXIT_FAILURE,
                        "export_output_failed",
                        Some("Could not write JSON Lines to standard output."),
                    ));
                }
                emitted += 1;
                shown.printed += 1;
            }
            Ok(emitted < limit)
        })?;
        // A reader that closed the pipe asked for no more rows: the export ends.
        if reader_gone {
            return Ok(ExitCode::from(EXIT_SUCCESS));
        }
    }
    finish_rows(stdout, &streams, args, json)
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn tables_to_directory(
    tables: &mut dyn CommittedTables,
    selected: &[TableStream],
    out: &Path,
    args: &ExportArgs,
    json: bool,
) -> Result<ExitCode, Exit> {
    check_output_root(out, args, json)?;
    let mut plan = Vec::with_capacity(selected.len());
    for stream in selected {
        let directory = stream_directory(out, &stream.key, &stream.label, None, args, json)?;
        let target = directory.join("part-00000000.parquet");
        if fs::symlink_metadata(&target).is_ok() {
            return Err(output_exists(args, json, &target));
        }
        plan.push((stream, directory, target));
    }

    let mut created: Vec<PathBuf> = Vec::new();
    let mut reports = Vec::with_capacity(plan.len());
    let (mut total_bytes, mut total_records) = (0_u64, 0_u64);
    for (stream, directory, target) in &plan {
        let written = write_table(tables, stream, directory, target, &mut created, args, json);
        let (bytes, records) = match written {
            Ok(written) => written,
            Err(exit) => {
                for path in &created {
                    let _ = fs::remove_file(path);
                }
                return Err(exit);
            }
        };
        total_bytes = total_bytes.saturating_add(bytes);
        total_records = total_records.saturating_add(records);
        reports.push(serde_json::json!({
            "stream": stream.label,
            "stream_key": stream.key,
            "directory": directory.display().to_string(),
            "format": "parquet",
            "parts": 1,
            "bytes": bytes,
            "records": records,
            "files": [target.display().to_string()],
        }));
    }
    let totals = (plan.len() as u64, total_bytes, total_records);
    say_exported(out, &reports, totals, json);
    Ok(ExitCode::from(EXIT_SUCCESS))
}

/// Writes the rows of `stream` as the Parquet file `target`; returns its bytes and rows.
#[cfg(any(feature = "local", feature = "gcs"))]
fn write_table(
    tables: &mut dyn CommittedTables,
    stream: &TableStream,
    directory: &Path,
    target: &Path,
    created: &mut Vec<PathBuf>,
    args: &ExportArgs,
    json: bool,
) -> Result<(u64, u64), Exit> {
    let failed = |message: String| {
        emit_error(
            args,
            json,
            EXIT_FAILURE,
            "export_output_failed",
            Some(&message),
        )
    };
    let unwritten = || failed(format!("Could not write file {}.", target.display()));
    fs::create_dir_all(directory).map_err(|error| {
        failed(format!(
            "Could not create directory {}: {error}.",
            directory.display()
        ))
    })?;
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(target)
        .map_err(|error| {
            if error.kind() == io::ErrorKind::AlreadyExists {
                output_exists(args, json, target)
            } else {
                failed(format!(
                    "Could not create file {}: {error}.",
                    target.display()
                ))
            }
        })?;
    created.push(target.to_owned());
    let mut writer = clyote_formats::TableParquet::new(BufWriter::new(file), &stream.columns)
        .map_err(|_| unwritten())?;
    let mut records = 0_u64;
    table_records(tables, stream, args, json, |page| {
        records += page.len() as u64;
        let batch = clyote_formats::physical_records_batch(&stream.columns, page)
            .map_err(|_| unwritten())?;
        writer.write(&batch).map_err(|_| unwritten())?;
        Ok(true)
    })?;
    writer.finish().map_err(|_| unwritten())?;
    let bytes = fs::metadata(target).map_err(|_| unwritten())?.len();
    Ok((bytes, records))
}

#[cfg(all(test, any(feature = "local", feature = "gcs")))]
#[path = "../../tests/unit/commands/export/tests.rs"]
mod tests;
