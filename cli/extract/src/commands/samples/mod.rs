//! The samples of the command line: `run --sample`, and the sample `query` and `export` are asked
//! over.
//!
//! The rows of a sample go to a store in the sample area ([`clyote_runtime::samples`]). The
//! Pipeline the run reads is the derived one, held at the path of the real file, so that its
//! manifests, SQL files, `.env` and `settings.yaml` are those of the project.

mod derive;
pub(crate) mod source;

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

use chrono::{TimeDelta, Utc};
use clyote_core::candidate;
use clyote_core::commit::{SourceSyncMode, stream_label};
use clyote_core::execution::ExecutionPlan;
use clyote_core::product::command::CLI;
use clyote_core::transform::Tool;
use clyote_runtime::cancellation::SignalCancellation;
use clyote_runtime::companion::{self, CLYOTE_OPS};
use clyote_runtime::config_location;
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_RUN_CANCELLED, EXIT_RUN_FAILED, EXIT_SUCCESS};
use clyote_runtime::result::{self, Console, Process};
use clyote_runtime::samples::{
    self as area, Key, PipelineFile, Place, Record, Refusal, Remembered, StreamCount,
};
use clyote_runtime::{suggest, table, table_names, view};
use serde_json::Value;

use super::run::{RunArgs, RunHost};
use super::telemetry::Telemetry;

/// The first rows of each stream that a sample shows when it was not told how many.
pub(crate) const SHOWN_ROWS: usize = 10;

/// `list samples`: what `sample` kept, of the project at `dir` and of the user's own folder.
pub(crate) fn list(dir: &Path, json: bool) -> ExitCode {
    // The settings of a project are those of each Pipeline below its `pipelines/`, there or not.
    let any_pipeline = std::path::absolute(dir)
        .unwrap_or_else(|_| dir.to_path_buf())
        .join("pipelines/any/pipeline.yaml");
    let mut found = Vec::new();
    let mut seen: Vec<PathBuf> = Vec::new();
    for pipeline in [None, Some(any_pipeline.as_path())] {
        let listed = area::place_of(pipeline).and_then(|place| {
            if seen.contains(&place.root) {
                return Ok(());
            }
            seen.push(place.root.clone());
            for one in area::in_use(&place)? {
                found.push((one, place.keep_days));
            }
            Ok(())
        });
        if let Err(refusal) = listed {
            return refusal.exit(json);
        }
    }
    found.sort_by_key(|(one, _)| std::cmp::Reverse(one.record.read_at));
    let pipelines = clyote_runtime::pipeline_arg::Places::local().pipelines();
    let samples: Vec<Kept> = found
        .iter()
        .map(|(one, keep_days)| {
            let record = &one.record;
            let (kind, name) = match (&record.source, &record.pipeline) {
                (Some(source), _) => ("source", source.asked.clone()),
                // The name that finds the file, else the file itself.
                (None, Some(file)) => (
                    "pipeline",
                    pipelines
                        .iter()
                        .find(|(_, path)| candidate::resolved(path) == file.path)
                        .map_or_else(|| file.path.display().to_string(), |(name, _)| name.clone()),
                ),
                (None, None) => ("pipeline", one.name.clone()),
            };
            Kept {
                kind,
                name,
                rows: record.streams.iter().map(|stream| stream.rows).sum(),
                read_at: record.read_at.format("%Y-%m-%d %H:%M").to_string(),
                until: (record.read_at + TimeDelta::days(i64::from(*keep_days)))
                    .format("%Y-%m-%d")
                    .to_string(),
                expired: one.expired,
            }
        })
        .collect();
    if json {
        let listed: Vec<Value> = samples
            .iter()
            .map(|one| {
                serde_json::json!({
                    "kind": one.kind,
                    "name": one.name,
                    "rows": one.rows,
                    "read_at": one.read_at,
                    "kept_until": one.until,
                    "expired": one.expired,
                })
            })
            .collect();
        clyote_runtime::outln!(
            "{}",
            serde_json::json!({"schema_version": 1, "samples": listed})
        );
        return ExitCode::from(EXIT_SUCCESS);
    }
    if samples.is_empty() {
        clyote_runtime::outln!(
            "No sample is kept on this machine. Make one: `{CLI} run source pokeapi --sample`."
        );
        return ExitCode::from(EXIT_SUCCESS);
    }
    let rows = samples
        .iter()
        .map(|one| {
            vec![
                one.kind.to_owned(),
                clyote_runtime::table::clean(&one.name),
                one.rows.to_string(),
                one.read_at.clone(),
                if one.expired {
                    "too old".to_owned()
                } else {
                    one.until.clone()
                },
            ]
        })
        .collect();
    for line in
        clyote_runtime::table::listing(&["KIND", "NAME", "ROWS", "READ", "KEPT UNTIL"], rows, true)
    {
        clyote_runtime::outln!("{line}");
    }
    let first = &samples[0];
    clyote_runtime::outln!(
        "Delete one: {CLI} remove sample {} {}",
        first.kind,
        clyote_runtime::pipeline_arg::shell_word(&first.name)
    );
    ExitCode::from(EXIT_SUCCESS)
}

/// One sample, as `list samples` says it.
struct Kept {
    kind: &'static str,
    name: String,
    rows: u64,
    read_at: String,
    until: String,
    expired: bool,
}

/// The place and the key of the sample of the Pipeline at `path`: a file, or the bucket address
/// the Pipeline is read from.
pub(super) fn of_pipeline(path: &Path) -> Result<(Place, Key), Refusal> {
    if let Some(address) = bucket_address(path) {
        let id = Path::new(address)
            .file_stem()
            .map(|stem| stem.to_string_lossy().into_owned())
            .unwrap_or_default();
        let key = Key::Config {
            location: address.to_owned(),
            id,
        };
        return Ok((area::place_of(None)?, key));
    }
    // A version of a config location is a temporary folder, new in each process.
    if let Some(stamp) = config_location::stamp_of(path) {
        return Ok((area::place_of(None)?, Key::of_version(stamp.location, path)));
    }
    Ok((
        area::place_of(Some(path))?,
        Key::Pipeline(candidate::resolved(path)),
    ))
}

/// Where the sample of the Pipeline at the bucket address `address` holds it: below its own
/// folder, laid out as the bundle of the address is.
fn held_in(folder: &Path, address: &str) -> PathBuf {
    let mut parts: Vec<&str> = Vec::new();
    for part in address.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            part => parts.push(part),
        }
    }
    let file = parts.len().saturating_sub(1);
    let from = parts[..file]
        .iter()
        .rposition(|part| *part == "pipelines")
        .unwrap_or(file);
    parts[from..]
        .iter()
        .fold(folder.join("project"), |path, part| path.join(part))
}

/// The documents held beside the Pipeline of a sample, each at its path.
type Beside = Vec<(PathBuf, Vec<u8>)>;

/// Where the Pipeline of a bucket is held in the sample folder `folder`, and every other file of
/// the folder `pipeline` was brought to, to be held beside it.
fn kept_bundle(
    pipeline: &Path,
    address: &str,
    folder: &Path,
) -> std::io::Result<(PathBuf, Beside)> {
    let bundle = pipeline
        .ancestors()
        .find(|above| above.file_name().is_some_and(|name| name == "pipelines"))
        .and_then(Path::parent)
        .ok_or_else(|| std::io::Error::other("it is in no pipelines folder"))?;
    let kept = folder.join("project");
    let mut beside = Vec::new();
    let mut folders = vec![bundle.to_path_buf()];
    while let Some(next) = folders.pop() {
        for entry in std::fs::read_dir(next)? {
            let path = entry?.path();
            if path.is_dir() {
                folders.push(path);
            } else if path != pipeline
                && let Ok(below) = path.strip_prefix(bundle)
            {
                beside.push((kept.join(below), std::fs::read(&path)?));
            }
        }
    }
    beside.sort();
    Ok((held_in(folder, address), beside))
}

/// The sweep an ordinary run does in a project that has samples: silent, and never a failure.
pub(super) fn sweep_project(pipeline: &Path) {
    if let Ok(place) = area::place_of(Some(pipeline))
        && place.root.is_dir()
    {
        area::sweep(&place);
    }
}

/// The folder of the sample of the Pipeline at `path`, for a command that reads it, and the path
/// that command reads the Pipeline at when `path` itself holds no files. `Err` is the exit code of
/// the refusal, already said: there is no sample, or it is too old.
pub(super) fn folder_of(path: &Path, json: bool) -> Result<(PathBuf, Option<PathBuf>), ExitCode> {
    let path = super::config_dir::resolve_pipeline(path);
    let (place, key) = of_pipeline(&path).map_err(|refusal| refusal.exit(json))?;
    let found = area::current(&place, &key).map_err(|refusal| refusal.exit(json))?;
    let old = match found {
        Some(found) if !found.expired => {
            let held = bucket_address(&path).map(|address| held_in(&found.folder, address));
            return Ok((found.folder, held));
        }
        found => found.map(|found| found.record.read_at),
    };
    let named = super::stages::quoted_text(&clyote_runtime::pipeline_arg::shown(&path));
    let asked = suggest::named(&clyote_runtime::pipeline_arg::shown(&path));
    let message = match old {
        Some(read_at) => format!(
            "{named} has no sample to read: the last one, of {}, is too old. Make one: `{CLI} run pipeline {asked} --sample`.",
            read_at.format("%Y-%m-%d")
        ),
        None => format!("{named} has no sample. Make one: `{CLI} run pipeline {asked} --sample`."),
    };
    Err(Refusal::new(area::NOT_FOUND, message).exit(json))
}

fn bucket_address(path: &Path) -> Option<&str> {
    path.to_str().filter(|text| {
        ["gs://", "s3://", "az://"]
            .iter()
            .any(|scheme| text.starts_with(scheme))
    })
}

/// What a sample read of one stream.
struct Read {
    key: String,
    rows: u64,
    incremental: bool,
}

thread_local! {
    static READ: RefCell<Vec<Read>> = const { RefCell::new(Vec::new()) };
}

/// Keeps what the extraction of a sample read of each selected stream, from the counts of its
/// run, which are by the name of a stream. Only a native source counts what it read apart from
/// what it wrote.
pub(super) fn note_read(plan: &ExecutionPlan, counts: &BTreeMap<String, result::StreamCount>) {
    let streams = plan
        .selected_stream_descriptors()
        .into_iter()
        .map(|stream| Read {
            rows: counts
                .get(&stream_label(&stream.stream_key))
                .map_or(0, |count| count.read.unwrap_or(count.records)),
            incremental: stream.source_mode == SourceSyncMode::Incremental,
            key: stream.stream_key,
        })
        .collect();
    READ.with(|last| *last.borrow_mut() = streams);
}

fn take_noted() -> Vec<Read> {
    READ.with(|last| std::mem::take(&mut *last.borrow_mut()))
}

/// `run --sample`: the Pipeline of `args` into a new sample, which takes the place of the former
/// one only when the whole run succeeds.
pub(super) fn run(mut args: RunArgs, telemetry: &Telemetry) -> u8 {
    let json = args.json;
    let path = match super::selected_pipeline(args.pipeline.as_deref()) {
        Ok(path) => path,
        Err(failure) => return invalid(json, Some(failure)),
    };
    args.pipeline = Some(path.clone());
    let read = candidate::read(&path).ok().and_then(|bytes| {
        let document = clyote_core::parse_config_yaml(&bytes).ok()?;
        Some((bytes, document))
    });
    let Some((original, document)) = read else {
        return invalid(json, super::load_selected_pipeline(Some(&path)).err());
    };
    // The pin names the file as it is written; the run is held to the derived one.
    let pin = super::configured_pipeline_digest();
    if !super::pipeline_digest_matches(&clyote_core::digest::sha256_hex(&original), pin.as_deref())
    {
        return result::start_failed(
            &mut Process,
            json,
            None,
            None,
            "CLY-RUN-PIPELINE-CONFIG-MISMATCH",
            None,
        );
    }
    let shown = args.shown_pipeline.clone().unwrap_or_else(|| path.clone());
    let (place, key) = match of_pipeline(&shown) {
        Ok(named) => named,
        Err(refusal) => return refused(&refusal, json),
    };
    area::sweep(&place);
    let writing = match area::begin(&place, &key) {
        Ok(writing) => writing,
        Err(refusal) => return refused(&refusal, json),
    };
    let store = writing.store();
    let mut derived = match derive::derive(&document, &store, args.with_enrich) {
        Ok(derived) => derived,
        Err(refused) => return not_derived(refused, json),
    };
    if derive::has_no_destination(&document)
        && super::load_pipeline_for_source(Some(&path))
            .is_ok_and(|loaded| crate::commands::source::source_type(&loaded.source_type).is_some())
    {
        derive::open_schema(&mut derived.document);
    }
    // A check of its own, which does not trust the derivation. The destination it reads is the
    // sample's, so what it finds is in the Pipeline.
    if let Err(refusal) = area::only_writes_in(&derived.document, &store) {
        refusal.say_with(Some(derive::CORRECT_PIPELINE), json);
        return EXIT_NOT_STARTED;
    }
    let Ok(bytes) = serde_json::to_vec_pretty(&derived.document) else {
        let message = "The Pipeline of the sample cannot be written.";
        return refused(&Refusal::new(area::UNSAFE, message), json);
    };
    let _held = candidate::hold([(path.clone(), bytes.clone())]);
    if let Some(refusal) = in_place(&document, &path, &shown) {
        return refused(&refusal, json);
    }
    // The folder a bucket's Pipeline was brought to is gone with this command: the sample keeps
    // what its readers load.
    let (held_at, beside) = match bucket_address(&shown) {
        Some(address) => match kept_bundle(&path, address, writing.folder()) {
            Ok(kept) => kept,
            Err(error) => {
                let message = format!("The files of the Pipeline cannot be kept: {error}.");
                return refused(&Refusal::new(area::UNSAFE, message), json);
            }
        },
        None => (path.clone(), Vec::new()),
    };
    if let Err(refusal) = writing.write_documents(&held_at, &bytes, &beside) {
        return refused(&refusal, json);
    }
    if args.with_enrich && derived.document.get("enrich").is_some() {
        eprintln!(
            "A sample keeps its own answers of the model: the rows paid for here are paid for again by the run."
        );
    }
    let a_file_that_stays =
        args.shown_pipeline.is_none() && config_location::stamp_of(&path).is_none();
    let making = Making {
        writing,
        place,
        left_out: derived.left_out,
        pipeline: a_file_that_stays.then(|| PipelineFile::of(&path, &original)),
        source: None,
        pin: pin.map(|_| clyote_core::digest::sha256_hex(&bytes)),
        named: format!(
            "pipeline {}",
            suggest::named(&clyote_runtime::pipeline_arg::shown(&shown))
        ),
        untouched: "The destination of the Pipeline was not written to.",
        held_at,
    };
    take(args, telemetry, making)
}

/// A sample whose documents are saved, ready for the run that fills it.
struct Making {
    writing: area::Writing,
    place: Place,
    left_out: Vec<derive::LeftOut>,
    /// The Pipeline file sampled, when it is one that stays.
    pipeline: Option<PipelineFile>,
    /// What was given with `--source`.
    source: Option<Remembered>,
    pin: Option<String>,
    /// What `query` is given to ask this sample.
    named: String,
    /// What the run left alone.
    untouched: &'static str,
    /// Where the Pipeline of the sample is read.
    held_at: PathBuf,
}

/// Runs the Pipeline of `args` into the sample and, only when all of it succeeds, finishes it.
fn take(mut args: RunArgs, telemetry: &Telemetry, making: Making) -> u8 {
    let Making {
        writing,
        place,
        left_out,
        pipeline,
        source,
        pin,
        named,
        untouched,
        held_at,
    } = making;
    let json = args.json;
    let store = writing.store();
    let folder = writing.folder().to_path_buf();
    args.sample_folder = Some(folder.clone());
    // `--limit` as it was written: a program is given that many rows in `shown_records`.
    let asked = args.trial.show;
    // `sample` says how many rows to show; `run --sample` shows them too, but for the form
    // written before the kind was part of the command, which prints what it printed.
    let look = args
        .look
        .take()
        .or(args.trial.show)
        .or_else(|| (!clyote_runtime::grammar::was_old()).then_some(SHOWN_ROWS));
    let host = RunHost {
        cancellation: &SignalCancellation,
        telemetry,
        pipeline_pin: pin,
        runs_sharing: 1,
        request_observer: None,
        process_context: true,
        service: None,
    };
    let _ = take_noted();
    let _ = clyote_core::run_progress::take_cut();
    let mut answer = Answer {
        held: json || look.is_some(),
        errors_held: !json && look.is_some(),
        lines: Vec::new(),
        errors: String::new(),
    };
    // One run for a person and for a program: the extraction and every stage, in their order.
    let code = super::run::execute(&args, &mut answer, &host);
    let cut = clyote_core::run_progress::take_cut();
    let noted = take_noted();
    // Who looks sees what was read also where a stage then failed on it.
    if let Some(rows) = look
        && !json
        && !noted.is_empty()
        && code != EXIT_RUN_CANCELLED
        && let Err(message) = show_rows(&held_at, &folder, rows)
    {
        eprintln!("{message}");
    }
    if !json {
        answer.print(Vec::new());
    }
    // Only a whole sample is kept.
    if code != EXIT_SUCCESS {
        answer.print(Vec::new());
        if !json {
            eprintln!("The sample was not kept. A sample made before stays as it was.");
        }
        return code;
    }
    let pages = args.pages.unwrap_or(1);
    let record = Record {
        read_at: Utc::now(),
        pages,
        streams: noted
            .iter()
            .map(|stream| StreamCount {
                name: stream_label(&stream.key),
                rows: stream.rows,
                complete: !cut.contains(&stream.key),
            })
            .collect(),
        left_out: left_out.iter().map(derive::LeftOut::sentence).collect(),
        pipeline,
        source,
        ..Record::default()
    };
    let records = asked.filter(|_| json).and_then(|most| {
        match shown_records(&held_at, &folder, &noted, most) {
            Ok(records) => Some(records),
            Err(message) => {
                eprintln!("{message}");
                None
            }
        }
    });
    let line = record.line();
    let said = record.to_json();
    let left_out = record.left_out.clone();
    let first_table = noted.first().and_then(|first| {
        let keys = noted.iter().map(|stream| stream.key.as_str());
        table_names::raw(&first.key, keys, None)
    });
    let until = record.read_at + TimeDelta::days(i64::from(place.keep_days));
    let incremental = noted.iter().any(|stream| stream.incremental);
    if let Err(refusal) = writing.finish(record) {
        answer.print(Vec::new());
        refusal.say(json);
        return EXIT_RUN_FAILED;
    }
    area::sweep(&place);
    if json {
        let mut added = vec![("sample", said)];
        added.extend(records.map(|records| ("shown_records", Value::Array(records))));
        answer.print(added);
        return EXIT_SUCCESS;
    }
    Process.out(&line);
    for sentence in &left_out {
        Process.out(sentence);
    }
    if incremental {
        Process.out("Incremental streams were read from their start, not from the saved position.");
    }
    match look {
        Some(_) => {
            Process.out(&format!(
                "These rows are kept on this machine until {}: `{CLI} remove sample {named}` \
                 deletes them.",
                until.format("%Y-%m-%d")
            ));
            Process.out(untouched);
        }
        None => Process.out(&format!(
            "The rows are in {}, until {}. {untouched}",
            clyote_core::home::shown(&store.join("data")),
            until.format("%Y-%m-%d")
        )),
    }
    if let Some(table) = first_table {
        let next = suggest::rows_of(&format!("{named} --sample"), &table);
        if view::steps_on_stdout() {
            Process.out(&view::next_block(&next));
        } else {
            Process.out(&format!("Next: {next}"));
        }
    }
    EXIT_SUCCESS
}

/// `export` over the sample being made in `folder`: what reads its rows back.
fn rows_of(pipeline: &Path, folder: &Path) -> Result<Command, String> {
    let located = companion::installed(&CLYOTE_OPS)
        .and_then(|located| companion::verify(&CLYOTE_OPS, &located).map(|_| located))
        .map_err(|message| unseen(message.trim_end()))?;
    let mut command = located.command();
    command
        .arg("export")
        .arg("--pipeline")
        .arg(pipeline)
        .arg(area::OPTION)
        .arg(folder)
        // A sample sends no telemetry.
        .env("OTEL_SDK_DISABLED", "true");
    Ok(command)
}

fn unseen(why: &str) -> String {
    format!("The rows are not shown: {why}")
}

/// The first `most` rows of each stream of the sample being made in `folder`, as `export` prints
/// them at a terminal.
fn show_rows(pipeline: &Path, folder: &Path, most: usize) -> Result<(), String> {
    let mut command = rows_of(pipeline, folder)?;
    command.arg("--table").arg(format!("--max-records={most}"));
    match command.status() {
        Ok(status) if status.success() => Ok(()),
        Ok(_) => Err(unseen("they could not be read back.")),
        Err(error) => Err(unseen(&format!("{error}."))),
    }
}

/// The first `most` rows of the sample being made in `folder`, of all its streams together, each
/// as `shown_records` of rows that are only shown gives it: the stream and the source's record.
fn shown_records(
    pipeline: &Path,
    folder: &Path,
    streams: &[Read],
    most: usize,
) -> Result<Vec<Value>, String> {
    let mut shown = Vec::new();
    for stream in streams.iter().filter(|stream| stream.rows > 0) {
        let left = most.saturating_sub(shown.len());
        if left == 0 {
            break;
        }
        let mut command = rows_of(pipeline, folder)?;
        command
            .arg(format!("--stream={}", stream.key))
            .arg("--jsonl")
            .arg(format!("--max-records={left}"));
        let output = command
            .output()
            .map_err(|error| unseen(&format!("{error}.")))?;
        if !output.status.success() {
            return Err(unseen("they could not be read back."));
        }
        for line in String::from_utf8_lossy(&output.stdout).lines() {
            let row: Value =
                serde_json::from_str(line).map_err(|_| unseen("a row could not be read back."))?;
            shown.push(serde_json::json!({
                "stream": stream.key,
                "record": source_record(&row),
            }));
        }
    }
    Ok(shown)
}

/// A committed row without the columns the writer adds, as a table shows it.
fn source_record(row: &Value) -> Value {
    let row = table::unpacked(row);
    let Some(object) = row.as_object() else {
        return row.into_owned();
    };
    let mut columns: Vec<String> = object.keys().cloned().collect();
    table::leave_out_control_columns(&mut columns);
    Value::Object(
        columns
            .into_iter()
            .filter_map(|column| object.get(&column).map(|value| (column, value.clone())))
            .collect(),
    )
}

/// The refusal of a Pipeline whose stages read a `view` or `files` source whole.
fn in_place(document: &Value, path: &Path, shown: &Path) -> Option<Refusal> {
    let stage = Tool::ALL
        .into_iter()
        .flat_map(|tool| clyote_core::transform::stages(document, tool))
        .map(|entry| clyote_runtime::pipeline_arg::stage_word(document, entry.id))
        .next()?;
    let source = super::load_selected_pipeline(Some(path)).ok()?.source_type;
    if !matches!(source.as_str(), "view" | "files") {
        return None;
    }
    let pipeline = clyote_runtime::pipeline_arg::shown(shown);
    let asked = suggest::named(&format!("{pipeline}.{stage}"));
    Some(Refusal::new(
        area::IN_PLACE,
        format!(
            "This Pipeline reads a {source} source, which its stages read whole: a sample cannot cut it into pages. `{CLI} run pipeline {asked} --sample` shows what a stage gives."
        ),
    ))
}

fn invalid(json: bool, failure: Option<clyote_core::ValidationFailure>) -> u8 {
    result::start_failed(
        &mut Process,
        json,
        None,
        None,
        "configuration_invalid",
        failure,
    )
}

fn refused(refusal: &Refusal, json: bool) -> u8 {
    refusal.say(json);
    EXIT_NOT_STARTED
}

/// The refusal of a Pipeline that no sample can be derived from.
fn not_derived(refused: derive::Refused, json: bool) -> u8 {
    let action = refused.action();
    Refusal::new(area::UNSAFE, refused.into_message()).say_with(action, json);
    EXIT_NOT_STARTED
}

/// The output of the run. With `--json` standard output is held, so that the key `sample` joins
/// the object of the run once the sample is finished. A person who is shown rows reads them
/// first: all that the run says waits for them.
struct Answer {
    held: bool,
    errors_held: bool,
    lines: Vec<String>,
    /// What the run said on standard error, with its line breaks.
    errors: String,
}

impl Console for Answer {
    fn out(&mut self, line: &str) {
        // Where the run says its rows are, and how to export them: the sample says its own.
        if line.starts_with("Stored in: ") {
            return;
        }
        if self.held {
            self.lines.push(line.to_owned());
        } else {
            Process.out(line);
        }
    }

    fn err(&mut self, line: &str) {
        if self.errors_held {
            self.errors.push_str(line);
            self.errors.push('\n');
        } else {
            Process.err(line);
        }
    }

    fn err_raw(&mut self, text: &str) {
        if self.errors_held {
            self.errors.push_str(text);
        } else {
            Process.err_raw(text);
        }
    }
}

impl Answer {
    /// Prints what was held, with the keys of `added` in the last line, the object of the run.
    fn print(&mut self, added: Vec<(&str, Value)>) {
        let mut lines = std::mem::take(&mut self.lines);
        if !added.is_empty()
            && let Some(last) = lines.last_mut()
            && let Ok(Value::Object(mut object)) = serde_json::from_str(last)
        {
            object.extend(
                added
                    .into_iter()
                    .map(|(key, value)| (key.to_owned(), value)),
            );
            *last = Value::Object(object).to_string();
        }
        for line in lines {
            Process.out(&line);
        }
        Process.err_raw(&std::mem::take(&mut self.errors));
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/samples/tests.rs"]
mod tests;
