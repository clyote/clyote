//! `clyote validate`: check a Pipeline document, with the source and destination it names, or a
//! manifest or serve project alone, without network or cloud access. [`words`] reads which of
//! them was asked for.
use chrono::{DateTime, Utc};
use clyote_core::calendar::Calendar;
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::view;
use std::{path::Path, process::ExitCode};

use super::{load_pipeline, load_pipeline_for_source, source_record};

mod sources;
mod words;
pub(crate) use words::{ValidateArgs, run};

/// The report `--json` prints for a load with notices: its fields, then the notices.
#[derive(serde::Serialize)]
struct ReportWithNotices<'a> {
    #[serde(flatten)]
    report: &'a clyote_core::ValidationReport,
    /// Present only when the pipeline lists `insecure_http_hosts`.
    #[serde(skip_serializing_if = "Option::is_none")]
    insecure_transport: Option<serde_json::Value>,
    /// Present only when `interval_seconds` is shorter than the run deadline.
    #[serde(skip_serializing_if = "Option::is_none")]
    interval_warning: Option<serde_json::Value>,
    /// Present only when the Pipeline has a `schedule`: it, its time zone and its next runs.
    #[serde(skip_serializing_if = "Option::is_none")]
    schedule: Option<serde_json::Value>,
    /// Present only when the destination type is declared `experimental`: a notice, not a failure.
    #[serde(skip_serializing_if = "Option::is_none")]
    experimental_destination: Option<serde_json::Value>,
    /// Present only when the source is a published or later version of an experimental manifest.
    #[serde(skip_serializing_if = "Option::is_none")]
    experimental_source: Option<serde_json::Value>,
    /// Present only when the source is a published version, `official:<id>@<version>`.
    #[serde(skip_serializing_if = "Option::is_none")]
    source_manifest: Option<serde_json::Value>,
    /// Present only when `extract.parallel` asks for more than the run reads or writes at once.
    #[serde(skip_serializing_if = "Option::is_none")]
    parallel_notice: Option<String>,
    /// Present only when a stage's tables keep rows the source no longer has.
    #[serde(skip_serializing_if = "Option::is_none")]
    kept_rows_notice: Option<String>,
    /// Present only with `record_as: json` or `flat`: the columns of each stream.
    #[serde(skip_serializing_if = "Option::is_none")]
    record_as: Option<serde_json::Value>,
    /// The streams with `protect`, and what is done to each field.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    protected: Vec<clyote_core::protect::ProtectedStream>,
    /// Present only when the destination keeps no record a changed `protect` is compared with.
    #[serde(skip_serializing_if = "Option::is_none")]
    protect_notice: Option<String>,
    /// Present only when the declared formats of a cursor show records lost or written again, or
    /// when no place for the control records is given.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    warnings: Vec<String>,
    /// The targets of `notify`: the secret reference and the events of each.
    #[serde(skip_serializing_if = "Option::is_none")]
    notify: Option<serde_json::Value>,
    /// Present only when the destination keeps no history a `recovery` is read from.
    #[serde(skip_serializing_if = "Option::is_none")]
    notify_notice: Option<String>,
    /// Present only beside a `settings.yaml`: which file gave each value.
    #[serde(skip_serializing_if = "Option::is_none")]
    settings: Option<serde_json::Value>,
}

/// What the cursor formats of `loaded` already show, in the words of a run's warnings.
fn cursor_warnings(loaded: &clyote_core::ValidatedConfiguration) -> Vec<String> {
    loaded
        .plan
        .cursor_format_warnings()
        .iter()
        .map(clyote_core::cursor_notes::CursorNote::message)
        .collect()
}

/// The warning of each `enrich` stage of the Pipeline at `pipeline` that `wanted` keeps and whose
/// time limit is too short for a run to commit within.
fn time_limit_warnings(
    pipeline: Option<&Path>,
    document: &serde_json::Value,
    wanted: impl Fn(&str) -> bool,
) -> Vec<String> {
    use clyote_core::transform::{Tool, stages};
    stages(document, Tool::Enrich)
        .into_iter()
        .filter(|entry| wanted(entry.id))
        .filter_map(|entry| {
            let limits = clyote_core::read_stage_limits(pipeline, Tool::Enrich, Some(entry.id));
            let seconds = clyote_runtime::limits::run_limits(&limits)
                .elapsed
                .as_secs();
            let tables = entry.value.get("outputs")?.as_object()?.len();
            let why = clyote_runtime::limits::time_limit_too_short(seconds, tables)?;
            Some(format!(
                "enrich.{}.limits.deadline_seconds is {why} A run with rows to ask about is refused before its first call.",
                entry.id
            ))
        })
        .collect()
}

/// The one line about the stages of `document` that `wanted` keeps and whose tables never lose a
/// row: every enrich stage, and a transform stage without `output.write_mode: overwrite`.
pub(crate) fn kept_rows_notice(
    document: &serde_json::Value,
    wanted: impl Fn(&str) -> bool,
) -> Option<String> {
    use clyote_core::transform::{Tool, replaces_tables, stages};
    let mut ids = Vec::new();
    let mut transform = false;
    for tool in Tool::ALL {
        for entry in stages(document, tool) {
            if wanted(entry.id) && !(tool == Tool::Transform && replaces_tables(entry.value)) {
                transform |= tool == Tool::Transform;
                ids.push(entry.id);
            }
        }
    }
    if ids.is_empty() {
        return None;
    }
    let mut text = format!(
        "Rows removed at the source stay in the tables of these stages: {}.",
        ids.join(", ")
    );
    if transform {
        text.push_str(
            " With output.write_mode: overwrite, a transform stage replaces its tables each run.",
        );
    }
    Some(text)
}

/// Whether the manifest of `destination_type` declares it `experimental`.
fn is_experimental(destination_type: &str) -> bool {
    clyote_core::destinations::stability_declared(destination_type) == Some("experimental")
}

/// The one sentence the text notice and the JSON block carry for an experimental destination.
fn experimental_notice(destination_type: &str) -> String {
    format!(
        "Destination {destination_type} is experimental: its behaviour and settings may change before it is declared stable. Its page states what has been proven: docs/reference/destinations/{destination_type}.md."
    )
}

/// The `experimental_destination` block of the JSON report, when the destination is experimental.
fn experimental_report(destination_type: &str) -> Option<serde_json::Value> {
    is_experimental(destination_type).then(|| {
        serde_json::json!({
            "destination_type": destination_type,
            "stability": "experimental",
            "notice": experimental_notice(destination_type),
        })
    })
}

/// The source id of `document`, the Pipeline at `path`, and the notice of it, when the source is
/// experimental.
fn experimental_source(
    path: Option<&Path>,
    document: &serde_json::Value,
    loaded: &clyote_core::ValidatedConfiguration,
) -> Option<(String, String)> {
    let id = clyote_core::official::id_of(document["source"]["manifest"].as_str()?);
    let manifest = path
        .and_then(|path| clyote_core::resolve_pipeline_blocks(path, document))
        .and_then(|blocks| blocks.source_manifest_path);
    let record = source_record::of(manifest.as_deref().and_then(Path::parent), id);
    let notice = source_record::experimental_notice(&record, id, &loaded.source_bytes)?;
    Some((id.to_owned(), notice))
}

/// The `source_manifest` block of the JSON report, for a published version.
fn official_source(document: &serde_json::Value) -> Option<serde_json::Value> {
    let text = document["source"]["manifest"].as_str()?;
    match clyote_core::official::source_name(text) {
        clyote_core::official::SourceName::Official(official) => Some(serde_json::json!({
            "manifest": text,
            "version": official.version,
            "origin": "official",
        })),
        _ => None,
    }
}

/// The `experimental_source` block of the JSON report, when the source is experimental.
fn experimental_source_report(source: Option<&(String, String)>) -> Option<serde_json::Value> {
    source.map(|(source_id, notice)| {
        serde_json::json!({
            "source_id": source_id,
            "stability": "experimental",
            "notice": notice,
        })
    })
}

/// The `insecure_transport` block of the JSON report, when the pipeline lists any host.
fn insecure_report(loaded: &clyote_core::ValidatedConfiguration) -> Option<serde_json::Value> {
    let hosts = loaded.plan.insecure_http_hosts().entries();
    (!hosts.is_empty()).then(|| super::insecure_transport::report(&hosts))
}

/// One line for each stream that `record_as: json` or `flat` writes, with what `flat` opened.
fn record_as_lines(loaded: &clyote_core::ValidatedConfiguration) -> Vec<String> {
    let word = loaded.plan.record_as();
    loaded
        .plan
        .record_as_streams()
        .into_iter()
        .map(|(stream, columns, objects)| {
            let columns = counted(columns, "column");
            let line = format!("{stream}: record as {word}, {columns}");
            match objects {
                _ if word != "flat" => line,
                0 => format!("{line}, no object opened"),
                _ => format!("{line}, {} opened", counted(objects, "object")),
            }
        })
        .collect()
}

/// The `record_as` block of the JSON report, when it is not `fields`.
fn record_as_report(loaded: &clyote_core::ValidatedConfiguration) -> Option<serde_json::Value> {
    let word = loaded.plan.record_as();
    (word != "fields").then(|| {
        let streams: Vec<serde_json::Value> = loaded
            .plan
            .record_as_streams()
            .into_iter()
            .map(|(stream, columns, objects_opened)| {
                serde_json::json!({
                    "stream": stream,
                    "columns": columns,
                    "objects_opened": objects_opened,
                })
            })
            .collect();
        serde_json::json!({"value": word, "streams": streams})
    })
}

/// The warnings of `loaded`: those of its cursor formats, then the missing place of its control
/// records. `CLYOTE_CONTROL_BUCKET` may be set only where the run happens, so this is no refusal.
fn load_warnings(loaded: &clyote_core::ValidatedConfiguration) -> Vec<String> {
    let mut warnings = cursor_warnings(loaded);
    for (stream, keys) in loaded.plan.record_as_keys_without_column() {
        warnings.push(format!(
            "Stream {stream}: with record_as: json, no column for {}, as no schema declares it. Repair needs it: declare it in the schema.",
            keys.join(", ")
        ));
    }
    if clyote_core::destinations::control_place_missing(
        &loaded.destination_type,
        &loaded.destination_bytes,
        std::env::var(clyote_core::product::env::CONTROL_BUCKET)
            .ok()
            .as_deref(),
    ) {
        warnings.push(format!(
            "No place for the control records is given: write a `control` block, or set {} where it runs ({}).",
            clyote_core::product::env::CONTROL_BUCKET,
            clyote_core::destinations::CONTROL_PLACE_REQUIRED
        ));
    }
    warnings
}

/// The `interval_warning` block of the JSON report, when `interval_seconds < deadline_seconds`.
fn interval_report(loaded: &clyote_core::ValidatedConfiguration) -> Option<serde_json::Value> {
    loaded.plan.interval_shorter_than_deadline().map(|(interval, deadline)| {
        serde_json::json!({
            "interval_seconds": interval,
            "deadline_seconds": deadline,
            "warning": format!(
                "interval_seconds ({interval}s) is shorter than the run deadline ({deadline}s); starts while a previous run is still active will be skipped."
            ),
        })
    })
}

/// When the `schedule` of a Pipeline fires next.
struct ScheduleRuns {
    calendar: Calendar,
    /// The next three occurrences; none for a schedule that never fires.
    next: Vec<DateTime<Utc>>,
}

/// The next runs of the `schedule` of `document` after `now`; `None` without one.
fn schedule_runs(document: &serde_json::Value, now: DateTime<Utc>) -> Option<ScheduleRuns> {
    document.get("schedule")?;
    let calendar = Calendar::of_document(document).ok()?;
    let next = calendar.upcoming(now, 3);
    Some(ScheduleRuns { calendar, next })
}

impl ScheduleRuns {
    /// The line `validate` prints, in the schedule's time zone; `None` with no run to come.
    fn line(&self) -> Option<String> {
        let zone = self.calendar.time_zone();
        let runs: Vec<String> = self
            .next
            .iter()
            .map(|at| format!("{} ({zone})", self.calendar.local_text(*at)))
            .collect();
        (!runs.is_empty()).then(|| {
            format!(
                "Next runs: {}\nThese start only while `{} serve project serve.yaml` runs.",
                runs.join(", "),
                clyote_core::product::command::CLI
            )
        })
    }

    fn warning(&self) -> Option<String> {
        self.next.is_empty().then(|| {
            format!(
                "schedule `{}` never fires: no day of the next eight years matches it.",
                self.calendar.expression()
            )
        })
    }

    /// The `schedule` block of the JSON report, its instants in UTC.
    fn json(&self) -> serde_json::Value {
        let next: Vec<String> = self
            .next
            .iter()
            .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
            .collect();
        serde_json::json!({
            "expression": self.calendar.expression(),
            "time_zone": self.calendar.time_zone(),
            "next_runs": next,
        })
    }
}

/// What `validate` leaves unchecked in a manifest that no Pipeline gives values to.
const MANIFEST_NOT_CHECKED: &str = "what needs a pipeline's values, such as templates that read config, and requests to the source";

/// What it leaves unchecked in the manifest of a source type.
const SOURCE_TYPE_NOT_CHECKED: &str =
    "what needs a pipeline's values, such as where the source is, and requests to the source";

/// Whether a document of `kind` is a manifest: of an HTTP API, or of a source type.
pub(super) fn is_manifest_kind(kind: &str) -> bool {
    // A view is a source type no table lists.
    kind == "manifest"
        || kind == clyote_core::product::document::VIEW_KIND
        || super::source::source_type(kind).is_some()
}

/// The checks a load makes of a manifest document before any Pipeline gives it values. `show
/// manifest` makes them too, so it describes no manifest that `validate` refuses.
pub(super) fn check_manifest(
    manifest: &serde_json::Value,
) -> Result<(), clyote_core::ValidationFailure> {
    use clyote_core::ValidationFailure;
    // A manifest of a source type is checked by its type, as the load of a Pipeline checks it.
    if let Some(checked) = clyote_core::sources::check_document(manifest) {
        return checked
            .map(|_| ())
            .map_err(|diagnostic| ValidationFailure(vec![diagnostic]));
    }
    if let Some(message) = manifest["kind"].as_str().and_then(super::source::not_built) {
        return Err(ValidationFailure(vec![
            clyote_core::adapters::not_compiled_diagnostic(
                "source",
                "/kind",
                Box::leak(message.into_boxed_str()),
            ),
        ]));
    }
    clyote_core::adapters::require_clyote_manifest(manifest)
        .map_err(|diagnostic| ValidationFailure(vec![diagnostic]))?;
    let lowered = clyote_core::native_manifest::lower(manifest)?;
    let mut found = manifest
        .get("config_schema")
        .map(clyote_core::check_config_schema_closed)
        .unwrap_or_default();
    found.extend(clyote_core::check_config_keys_declared(manifest));
    found.extend(clyote_core::check_record_templates(&lowered));
    if found.is_empty() {
        Ok(())
    } else {
        Err(ValidationFailure(found))
    }
}

/// [`check_manifest`] of the document in the file `path`.
pub(super) fn checked_manifest(
    path: &Path,
) -> Result<serde_json::Value, clyote_core::ValidationFailure> {
    // A wrong `settings.yaml` stops the folder, also one with no Pipeline to say so.
    clyote_core::settings::of_manifest(path)?;
    let manifest = clyote_core::read_document_value(path, "source")?;
    check_manifest(&manifest)?;
    Ok(manifest)
}

/// A manifest alone, without a Pipeline.
fn validate_manifest(path: &Path, json: bool) -> u8 {
    let manifest = match checked_manifest(path) {
        Ok(manifest) => manifest,
        Err(failure) => {
            refuse(&failure, json);
            return EXIT_NOT_STARTED;
        }
    };
    if json {
        clyote_runtime::outln!("{}", manifest_report(&manifest, path));
    } else {
        clyote_runtime::outln!("{}", said("Manifest", &manifest_line(&manifest, path)));
        clyote_runtime::outln!("Not checked: {}.", not_checked(&manifest));
    }
    EXIT_SUCCESS
}

/// The streams and the groups of dynamic streams `manifest` declares. A spreadsheet declares its
/// tabs, each a stream.
fn manifest_counts(manifest: &serde_json::Value) -> (usize, usize) {
    let count = |key: &str| manifest[key].as_array().map_or(0, Vec::len);
    (count("streams") + count("sheets"), count("dynamic_streams"))
}

/// The id of `manifest`, read from `path`: its own, or, for one of a source type, which declares
/// none, the folder that holds it under `manifests/`, the name a Pipeline gives it.
fn manifest_id<'a>(manifest: &'a serde_json::Value, path: &'a Path) -> &'a str {
    let folder = || {
        let file = path.file_name()?.to_str()?;
        (file == "manifest.yaml")
            .then(|| path.parent()?.file_name()?.to_str())
            .flatten()
    };
    manifest["id"]
        .as_str()
        .or_else(folder)
        .or_else(|| manifest["kind"].as_str())
        .unwrap_or_default()
}

fn not_checked(manifest: &serde_json::Value) -> &'static str {
    if manifest["kind"] == "manifest" {
        MANIFEST_NOT_CHECKED
    } else {
        SOURCE_TYPE_NOT_CHECKED
    }
}

/// `line`, which begins with `kind`, as a person at a terminal reads a finished step.
pub(super) fn said(kind: &str, line: &str) -> String {
    if !view::steps_on_stdout() {
        return line.to_owned();
    }
    let rest = line.strip_prefix(kind).map_or(line, str::trim_start);
    let label = kind.strip_prefix("Serve ").map_or(kind, |_| "Project");
    view::step_line_out(label, rest.trim_end_matches('.'), "")
}

/// The line of a valid manifest.
fn manifest_line(manifest: &serde_json::Value, path: &Path) -> String {
    let id = manifest_id(manifest, path);
    let (streams, groups) = manifest_counts(manifest);
    // A database's manifest may name no table: the Pipeline does.
    let mut holds = if streams == 0 && manifest["kind"] != "manifest" {
        "its tables are named by the pipeline".to_owned()
    } else {
        counted(streams, "stream")
    };
    if groups > 0 {
        holds = format!("{holds}, {}", counted(groups, "group of dynamic streams"));
    }
    format!("Manifest {id} is valid ({holds}).")
}

/// What `--json` says of a valid manifest.
fn manifest_report(manifest: &serde_json::Value, path: &Path) -> serde_json::Value {
    let id = manifest_id(manifest, path);
    let (streams, groups) = manifest_counts(manifest);
    serde_json::json!({
        "kind": "manifest",
        "id": id,
        "valid": true,
        "streams": streams,
        "dynamic_stream_groups": groups,
        "not_checked": not_checked(manifest),
    })
}

fn counted(count: usize, noun: &str) -> String {
    match (count, noun.split_once(' ')) {
        (1, _) => format!("1 {noun}"),
        (_, Some((first, rest))) => format!("{count} {first}s {rest}"),
        (_, None) => format!("{count} {noun}s"),
    }
}

pub(super) fn refuse(failure: &clyote_core::ValidationFailure, json: bool) -> ExitCode {
    if json {
        eprintln!(
            "{}",
            serde_json::to_string(&failure.0).expect("diagnostics serialize")
        );
    } else {
        eprint!("{}", refusal_text(failure));
    }
    ExitCode::from(EXIT_NOT_STARTED)
}

/// The diagnostics of a document that is not valid, as whoever reads the process wants them.
fn refusal_text(failure: &clyote_core::ValidationFailure) -> String {
    if view::for_people() {
        view::diagnostics_text(&failure.0)
    } else {
        failure.stderr_text()
    }
}

/// The first line of a valid Pipeline: what was checked. The load merges the `source` and
/// `destination` blocks away, so the names they give are read from the document as written. A
/// destination is named only when the load checked one.
fn checked_line(pipeline: Option<&Path>, loaded: &clyote_core::ValidatedConfiguration) -> String {
    let written = written_document(pipeline);
    let manifest_of = |block: &str| written.as_ref()?.get(block)?.get("manifest")?.as_str();
    let id = written_id(written.as_ref(), loaded);
    let Some(source) = manifest_of("source") else {
        return format!("Pipeline {id} is valid.");
    };
    if loaded.destination_type.is_empty() {
        return format!(
            "Pipeline {id} is valid. Source {source} is valid too. It has no destination block, \
             which `{} run` needs.",
            clyote_core::product::command::CLI
        );
    }
    let destination = manifest_of("destination").unwrap_or(&loaded.destination_type);
    format!("Pipeline {id} is valid. Source {source} and destination {destination} are valid too.")
}

/// The Pipeline document as written.
fn written_document(pipeline: Option<&Path>) -> Option<serde_json::Value> {
    super::selected_pipeline(pipeline)
        .ok()
        .and_then(|path| clyote_core::read_document_value(&path, "pipeline").ok())
}

/// The id of the Pipeline as its file writes it. The load of a stage over a `files` or `view`
/// source gives the Pipeline the stage's id, which no person calls it by.
fn written_id<'a>(
    written: Option<&'a serde_json::Value>,
    loaded: &'a clyote_core::ValidatedConfiguration,
) -> &'a str {
    written
        .and_then(|document| document["id"].as_str())
        .unwrap_or(&loaded.pipeline_id)
}

/// The digests of what was checked: what a deployment pins, and what a person at a terminal asks
/// for with `--verbose`.
fn print_digests(report: &clyote_core::ValidationReport) {
    if let Some(overlay) = &report.applied_overlay {
        clyote_runtime::outln!("Adaptation SHA-256: {}", overlay.overlay_sha256);
    }
    clyote_runtime::outln!("Source SHA-256: {}", report.source_sha256);
    clyote_runtime::outln!("Source semantic SHA-256: {}", report.source_semantic_sha256);
    clyote_runtime::outln!("Pipeline SHA-256: {}", report.pipeline_sha256);
    clyote_runtime::outln!(
        "Pipeline semantic SHA-256: {}",
        report.pipeline_semantic_sha256
    );
    if !report.destination_sha256.is_empty() {
        clyote_runtime::outln!("Destination SHA-256: {}", report.destination_sha256);
        clyote_runtime::outln!(
            "Destination semantic SHA-256: {}",
            report.destination_semantic_sha256
        );
    }
    clyote_runtime::outln!(
        "Cursor definition SHA-256: {}",
        report.cursor_definition_sha256
    );
}

/// A Pipeline that loaded, with what its report says beside the load.
struct Checked {
    loaded: clyote_core::ValidatedConfiguration,
    held: Option<String>,
    kept: Option<String>,
    /// The stages whose time limit is too short.
    short: Vec<String>,
    notify: Option<serde_json::Value>,
    document: serde_json::Value,
    settings: Option<sources::Sources>,
    runs: Option<ScheduleRuns>,
    /// The id of an experimental source, and the notice of it.
    experimental: Option<(String, String)>,
}

fn load(
    pipeline: Option<&Path>,
    stage: Option<&str>,
) -> Result<Checked, clyote_core::ValidationFailure> {
    let checked = load_pipeline_for_source(pipeline).map(|mut loaded| {
        let held = parallel_notice(pipeline, &mut loaded);
        (loaded, held)
    });
    let path = super::selected_pipeline(pipeline).ok();
    let document = path
        .as_deref()
        .and_then(|path| {
            clyote_core::read_document_value(path, "pipeline")
                .ok()
                .map(|document| clyote_core::settings::written_beside(path, document))
        })
        .unwrap_or_default();
    if checked.is_ok()
        && let Some(line) = path.as_deref().and_then(|path| pinned(path, &document))
    {
        eprintln!("{line}");
    }
    let settings = path.as_deref().and_then(sources::of);
    let kept = kept_rows_notice(&document, |id| stage.is_none_or(|only| only == id));
    let short = time_limit_warnings(path.as_deref(), &document, |id| {
        stage.is_none_or(|only| only == id)
    });
    let notify = clyote_core::notify::described(&document);
    let runs = schedule_runs(&document, Utc::now());
    checked.map(|(loaded, held)| Checked {
        experimental: experimental_source(path.as_deref(), &document, &loaded),
        loaded,
        held,
        kept,
        short,
        notify,
        document,
        settings,
        runs,
    })
}

/// [`super::official::pin_held`] of the published source of the Pipeline at `pipeline`.
fn pinned(pipeline: &Path, document: &serde_json::Value) -> Option<String> {
    let text = document["source"]["manifest"].as_str()?;
    let clyote_core::official::SourceName::Official(official) =
        clyote_core::official::source_name(text)
    else {
        return None;
    };
    let manifest = clyote_core::resolve_pipeline_blocks(pipeline, document)?.source_manifest_path?;
    super::official::pin_held(manifest.ancestors().nth(5)?, &official)
}

impl Checked {
    /// Whether there is nothing to say of the load beside its fields. The next runs of a
    /// schedule are not a note; a schedule that never fires is one.
    fn is_plain(&self) -> bool {
        let loaded = &self.loaded;
        self.held.is_none()
            && self.kept.is_none()
            && self.notify.is_none()
            && self.settings.is_none()
            && loaded.plan.insecure_http_hosts().is_empty()
            && loaded.plan.interval_shorter_than_deadline().is_none()
            && !is_experimental(&loaded.destination_type)
            && self.experimental.is_none()
            && loaded.plan.protection().is_empty()
            && loaded.plan.record_as() == "fields"
            && load_warnings(loaded).is_empty()
            && self.short.is_empty()
            && self.runs.as_ref().is_none_or(|runs| !runs.next.is_empty())
    }

    /// Whether `validate pipeline` says more of it than that it is valid.
    fn has_notes(&self) -> bool {
        let ignored = !self.loaded.report.ignored_streams.streams.is_empty();
        !self.is_plain() || ignored
    }

    /// The fields of the load, then the notices.
    fn with_notices(&self) -> ReportWithNotices<'_> {
        let loaded = &self.loaded;
        let mut warnings = load_warnings(loaded);
        warnings.extend(self.runs.as_ref().and_then(ScheduleRuns::warning));
        warnings.extend(self.short.iter().cloned());
        ReportWithNotices {
            report: &loaded.report,
            insecure_transport: insecure_report(loaded),
            interval_warning: interval_report(loaded),
            schedule: self.runs.as_ref().map(ScheduleRuns::json),
            experimental_destination: experimental_report(&loaded.destination_type),
            experimental_source: experimental_source_report(self.experimental.as_ref()),
            source_manifest: official_source(&self.document),
            parallel_notice: self.held.clone(),
            kept_rows_notice: self.kept.clone(),
            record_as: record_as_report(loaded),
            protected: super::protected::streams(loaded),
            protect_notice: super::protected::unrecorded(loaded),
            warnings,
            notify_notice: super::notify::unrecorded(&self.document, loaded),
            notify: self.notify.clone(),
            settings: self.settings.as_ref().map(sources::Sources::json),
        }
    }

    /// The document `--json` prints for this Pipeline.
    fn json(&self) -> String {
        if self.is_plain() && self.runs.is_none() && official_source(&self.document).is_none() {
            serde_json::to_string_pretty(&self.loaded.report)
        } else {
            serde_json::to_string_pretty(&self.with_notices())
        }
        .expect("report serializes")
    }
}

/// `clyote validate pipeline`: the Pipeline's documents, then its stages, or the one stage `stage`
/// names.
fn validate(pipeline: Option<&Path>, json: bool, stage: Option<&str>) -> u8 {
    super::expiry::warn(pipeline);
    let resolved = pipeline.map(super::config_dir::resolve_pipeline);
    // A stage the Pipeline does not hold is refused before anything is said of the Pipeline.
    if let Some(unknown) = stage.and_then(|only| unknown_stage(resolved.as_deref()?, only)) {
        refuse(&clyote_core::ValidationFailure(vec![unknown]), json);
        return EXIT_NOT_STARTED;
    }
    // The stages are checked before the first line, which must not call a refused Pipeline valid.
    let stages = || {
        resolved
            .as_deref()
            .map(|path| check_stages(path, &[], stage))
            .unwrap_or_default()
    };
    let loaded = load(pipeline, stage).and_then(|checked| {
        match resolved.as_deref().and_then(tables_written_twice) {
            Some(failure) => Err(failure),
            None => Ok(checked),
        }
    });
    match loaded {
        Ok(checked) if json => {
            let stages = stages();
            let mut report = checked.json();
            if let Some((id, _)) = &stages.refused {
                let mut document: serde_json::Value =
                    serde_json::from_str(&report).expect("a report is JSON");
                document["failed_stage"] = serde_json::json!(id);
                report = serde_json::to_string_pretty(&document).expect("report serializes");
            }
            clyote_runtime::outln!("{report}");
            // Standard output stays the one JSON document of the report.
            stages.say(resolved.as_deref(), Passed::Stderr)
        }
        Ok(Checked {
            loaded,
            held,
            kept,
            short,
            document,
            settings,
            runs,
            experimental,
            ..
        }) => {
            let stages = stages();
            if stages.refused.is_some() {
                let written = written_document(pipeline);
                clyote_runtime::outln!(
                    "Pipeline {} is not valid.",
                    written_id(written.as_ref(), &loaded)
                );
                return stages.say(resolved.as_deref(), Passed::Stdout);
            }
            clyote_runtime::outln!("{}", said("Pipeline", &checked_line(pipeline, &loaded)));
            let protected = [
                record_as_lines(&loaded),
                super::protected::lines(&loaded),
                super::protected::warnings(&loaded),
                super::notify::lines(&document, Some(&loaded)),
                settings
                    .as_ref()
                    .map(sources::Sources::lines)
                    .unwrap_or_default(),
            ]
            .concat();
            let mut warnings = load_warnings(&loaded);
            warnings.extend(runs.as_ref().and_then(ScheduleRuns::warning));
            warnings.extend(short);
            let report = loaded.report;
            clyote_runtime::outln!("{} selected.", counted(report.selected_streams, "stream"));
            clyote_runtime::outln!("Source type: {}", report.source_type);
            for line in protected {
                clyote_runtime::outln!("{line}");
            }
            if let Some(line) = runs.as_ref().and_then(ScheduleRuns::line) {
                clyote_runtime::outln!("{line}");
            }
            if let Some(overlay) = &report.applied_overlay {
                clyote_runtime::outln!(
                    "Applied adaptation: {} ({})",
                    overlay.connector,
                    overlay.label
                );
                clyote_runtime::outln!("Adaptation note: {}", overlay.note);
            }
            if view::details() {
                print_digests(&report);
            }
            let listed = |validation: bool| {
                report
                    .ignored_streams
                    .streams
                    .iter()
                    .filter(|ignored| {
                        (ignored.kind == clyote_core::IgnoredKind::Validation) == validation
                    })
                    .map(|ignored| {
                        if ignored.custom_component.is_empty() {
                            format!(
                                "{} ({}: {} at {})",
                                ignored.name,
                                ignored.cause.as_str(),
                                ignored.code,
                                ignored.path
                            )
                        } else {
                            format!(
                                "{} ({}: {})",
                                ignored.name,
                                ignored.cause.as_str(),
                                ignored.custom_component
                            )
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            if report.ignored_streams.count > 0 {
                clyote_runtime::outln!(
                    "Ignored {} stream(s): {}",
                    report.ignored_streams.count,
                    listed(false)
                );
            }
            if report.ignored_streams.streams.len() > report.ignored_streams.count {
                clyote_runtime::outln!(
                    "Ignored config validation(s) with a Custom strategy: {}",
                    listed(true)
                );
            }
            let hosts = loaded.plan.insecure_http_hosts().entries();
            if !hosts.is_empty() {
                for line in super::insecure_transport::warning_lines(&hosts) {
                    clyote_runtime::outln!("{line}");
                }
            }
            if let Some((interval, deadline)) = loaded.plan.interval_shorter_than_deadline() {
                clyote_runtime::outln!(
                    "Warning: interval_seconds ({interval}s) is shorter than the run deadline ({deadline}s); starts while a previous run is still active will be skipped."
                );
            }
            for warning in warnings {
                clyote_runtime::outln!("Warning: {warning}");
            }
            if is_experimental(&loaded.destination_type) {
                clyote_runtime::outln!("Notice: {}", experimental_notice(&loaded.destination_type));
            }
            if let Some((_, notice)) = experimental {
                clyote_runtime::outln!("Notice: {notice}");
            }
            if let Some(held) = held {
                clyote_runtime::outln!("Notice: {held}");
            }
            if let Some(kept) = kept {
                clyote_runtime::outln!("Notice: {kept}");
            }
            stages.say(resolved.as_deref(), Passed::Stdout)
        }
        Err(failure) => {
            refuse(&failure, json);
            EXIT_NOT_STARTED
        }
    }
}

/// The one notice of `extract.parallel`: what a run of the Pipeline still reads or writes one at
/// a time.
fn parallel_notice(
    pipeline: Option<&Path>,
    loaded: &mut clyote_core::ValidatedConfiguration,
) -> Option<String> {
    let pipeline = super::selected_pipeline(pipeline).ok()?;
    let asked = super::parallel::asked(Some(&pipeline), None)?;
    super::parallel::apply(loaded, asked).map(|held| held.text)
}

/// Where the line of a valid stage goes.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Passed {
    Stdout,
    Stderr,
}

/// What the tools said of the stages of a Pipeline.
#[derive(Default)]
struct Stages {
    /// The valid ones, each by its id and the kind of its tool.
    valid: Vec<(String, &'static str)>,
    /// The first that was not checked or not accepted, with what to say of it.
    refused: Option<(String, String)>,
}

impl Stages {
    /// Prints the line of each valid stage and the refusal; the exit code they make.
    fn say(&self, path: Option<&Path>, passed: Passed) -> u8 {
        for (id, kind) in &self.valid {
            let line = format!("Stage {id} ({kind}): valid.");
            if passed == Passed::Stderr {
                eprintln!("{line}");
                continue;
            }
            clyote_runtime::outln!("{}", said("Stage", &line));
            for line in path
                .into_iter()
                .flat_map(|path| super::stages::label_steps_of(path, id))
            {
                clyote_runtime::outln!("{line}");
            }
        }
        self.say_refused();
        if self.refused.is_none() {
            EXIT_SUCCESS
        } else {
            EXIT_NOT_STARTED
        }
    }

    fn say_refused(&self) {
        if let Some((_, why)) = &self.refused {
            eprintln!("{why}");
        }
    }
}

/// The stages of the Pipeline at `path`, each with its tool.
fn listed_stages(path: &Path) -> Vec<(clyote_core::transform::Tool, String)> {
    use clyote_core::transform::{Tool, stages};
    let Ok(document) = clyote_core::read_document_value(path, "pipeline") else {
        return Vec::new();
    };
    Tool::ALL
        .into_iter()
        .flat_map(|tool| {
            stages(&document, tool)
                .into_iter()
                .map(move |entry| (tool, entry.id.to_owned()))
        })
        .collect()
}

/// The refusal of `only` when the Pipeline at `path` holds no stage of that id; `None` when it
/// does, or when the file does not read, which the load says.
fn unknown_stage(path: &Path, only: &str) -> Option<clyote_core::Diagnostic> {
    clyote_core::read_document_value(path, "pipeline").ok()?;
    let ids: Vec<String> = listed_stages(path).into_iter().map(|(_, id)| id).collect();
    (!ids.iter().any(|id| id == only)).then(|| {
        clyote_core::diagnostic(
            "CLY-STAGE-NOT-FOUND",
            "pipeline",
            "",
            Box::leak(super::stages::missing(only, &ids).into_boxed_str()),
        )
    })
}

/// The refusal of a table that two stages of one kind write; `None` when there is none, or when
/// the file does not read, which the load says.
fn tables_written_twice(path: &Path) -> Option<clyote_core::ValidationFailure> {
    let document = clyote_core::read_document_value(path, "pipeline").ok()?;
    let mut errors = Vec::new();
    clyote_core::transform::check_tables_written_once(&document, &mut errors);
    (!errors.is_empty()).then_some(clyote_core::ValidationFailure(errors))
}

/// Checks each stage of the Pipeline at `path` with its tool, as a child (`clyote-transform
/// validate --stage`, `clyote enrich validate --stage`), but those in `except`, or the one `only`
/// names. It stops at the first that is refused; a tool that is not there is a refusal, as `clyote
/// run` refuses it. Nothing is printed here.
fn check_stages(path: &Path, except: &[String], only: Option<&str>) -> Stages {
    use super::companion::{ToolValidation, validate_quietly};
    let mut checked = Stages::default();
    for (tool, id) in listed_stages(path) {
        if except.contains(&id) || only.is_some_and(|only| only != id) {
            continue;
        }
        let program = super::stages::surface_of(tool);
        let arguments = [
            "--pipeline".into(),
            path.as_os_str().to_owned(),
            "--stage".into(),
            id.as_str().into(),
        ];
        let why = match validate_quietly(program, &arguments) {
            ToolValidation::Passed => {
                checked.valid.push((id, tool.key()));
                continue;
            }
            ToolValidation::Failed(output) => {
                format!("Stage {id} ({}) is not valid:\n{output}", tool.key())
            }
            ToolValidation::Skipped(why) => format!(
                "{}: stage {id} ({}) cannot be checked, so the Pipeline cannot run: {why}",
                clyote_runtime::companion::NOT_FOUND,
                tool.key()
            ),
        };
        checked.refused = Some((id, why));
        break;
    }
    checked
}

/// `clyote validate project`: the serve project and every Pipeline document it lists,
/// offline, with the resource options at their defaults. An entry with a transform stage is
/// checked by `clyote-transform validate` as a child, or skipped with a warning when `clyote-transform` is not installed.
/// The `settings.yaml` of a project with manifests and no Pipeline, beside the serve project file
/// `file`: no entry loads a Pipeline of that folder, which would check it.
fn check_settings_beside(file: &Path) -> Result<(), clyote_core::ValidationFailure> {
    let Some(folder) = std::path::absolute(file)
        .ok()
        .and_then(|file| file.parent().map(Path::to_path_buf))
    else {
        return Ok(());
    };
    if folder.join("manifests").is_dir() && !folder.join("pipelines").is_dir() {
        clyote_core::settings::of_folder(&folder)?;
    }
    Ok(())
}

fn validate_serve_project(path: &Path, json: bool) -> u8 {
    if let Err(failure) = check_settings_beside(path) {
        refuse(&failure, json);
        return EXIT_NOT_STARTED;
    }
    // As `serve` does: the file beside the serve project sizes the process.
    let beside = super::serve::project::settings_beside(path);
    clyote_core::settings::pin_process(beside.as_ref().ok().cloned().flatten());
    let resources = super::resources::ResourceArgs::default();
    let load = |pipeline: &Path| load_pipeline(Some(pipeline));
    let project = match super::serve::project::read(path, &load, &resources) {
        Ok(project) => project,
        Err(failure) => {
            if json {
                eprintln!(
                    "{}",
                    serde_json::to_string(&failure.0).expect("diagnostics serialize")
                );
            } else {
                eprint!("{}", refusal_text(&failure));
            }
            return EXIT_NOT_STARTED;
        }
    };
    // A file that is in the folder of no listed Pipeline: no load has said what is wrong with it.
    if let Err(failure) = beside {
        refuse(&failure, json);
        return EXIT_NOT_STARTED;
    }
    for entry in &project.entries {
        if !entry.is_transform() {
            super::expiry::warn(Some(&entry.pipeline));
        }
    }
    let checks = super::serve::transform::check_transforms(&project);
    if !checks.failures.is_empty() {
        if json {
            eprintln!("{}", serde_json::Value::Array(checks.failures));
        } else {
            for failure in &checks.failures {
                eprintln!("{}", tool_diagnostic_line(failure));
            }
        }
        return EXIT_NOT_STARTED;
    }
    // The stages an extraction entry runs itself: those the project does not list as entries.
    for entry in &project.entries {
        if entry.is_transform() {
            continue;
        }
        let passed = if json { Passed::Stderr } else { Passed::Stdout };
        let listed = project.listed_stages(&entry.pipeline);
        let code = check_stages(&entry.pipeline, &listed, None).say(Some(&entry.pipeline), passed);
        if code != EXIT_SUCCESS {
            return code;
        }
    }
    if json {
        let mut report = super::serve::project::report(&project, chrono::Utc::now());
        report["warnings"] = serde_json::Value::Array(checks.skipped.into_iter().collect());
        clyote_runtime::outln!(
            "{}",
            serde_json::to_string_pretty(&report).expect("report serializes")
        );
        return EXIT_SUCCESS;
    }
    let line = if view::steps_on_stdout() {
        format!(
            "Serve project is valid ({}, at most {} at once).",
            counted(project.entries.len(), "pipeline"),
            counted(project.limits.max_concurrent_runs as usize, "run")
        )
    } else {
        format!(
            "Serve project is valid ({} pipeline(s), at most {} run(s) at once).",
            project.entries.len(),
            project.limits.max_concurrent_runs
        )
    };
    clyote_runtime::outln!("{}", said("Serve project", &line));
    for entry in &project.entries {
        let group = entry
            .budget_group()
            .map(|group| format!(", budget_group {group}"))
            .unwrap_or_default();
        let runner = if entry.is_transform() {
            ", runs a transform stage"
        } else {
            ""
        };
        let when = match &entry.trigger {
            super::serve::project::Trigger::Every { cadence, phase } => {
                every_words(cadence.as_secs(), phase.as_secs())
            }
            super::serve::project::Trigger::Calendar(calendar) => {
                calendar_words(calendar, chrono::Utc::now())
            }
            super::serve::project::Trigger::After(after) => {
                format!("after each committed run of {after}")
            }
        };
        let catch_up = entry
            .catch_up
            .map(|window| format!(", catch up {}s", window.as_secs()))
            .unwrap_or_default();
        clyote_runtime::outln!(
            "Pipeline {}: {when}{catch_up}, class {}{group}{runner}",
            entry.pipeline_id(),
            entry.class
        );
    }
    if let Some(warning) = &checks.skipped {
        clyote_runtime::outln!("Warning: {}", tool_diagnostic_line(warning));
    }
    EXIT_SUCCESS
}

/// What `validate project` says of a timer that fires every `cadence` seconds.
fn every_words(cadence: u64, phase: u64) -> String {
    let phase = match phase {
        0 => String::new(),
        seconds => format!(" (offset {seconds}s)"),
    };
    format!("every {cadence}s{phase}")
}

/// What `validate project` says of a timer that follows a schedule: a uniform one in UTC reads as
/// an interval does, every other names its next run after `now`.
fn calendar_words(calendar: &Calendar, now: DateTime<Utc>) -> String {
    if let Some((period, offset)) = calendar.uniform() {
        return every_words(period, offset % period);
    }
    let next = calendar
        .next_after(now)
        .map(|at| format!(", next {}", calendar.local_text(at)))
        .unwrap_or_default();
    format!(
        "on `{}` ({}){next}",
        calendar.expression(),
        calendar.time_zone()
    )
}

/// One diagnostic object as `clyote validate` prints a diagnostic without `--json`:
/// `<code> [<document>] <message> at <path>`, then its detail when it has one.
fn tool_diagnostic_line(diagnostic: &serde_json::Value) -> String {
    let text = |key: &str| diagnostic[key].as_str().unwrap_or_default().to_owned();
    let mut line = clyote_core::diagnostic_text_line(
        &text("code"),
        &text("document"),
        &text("message"),
        &text("path"),
    );
    if let Some(detail) = diagnostic["detail"].as_str() {
        line.push_str("\n  ");
        line.push_str(detail);
    }
    line
}

#[cfg(test)]
#[path = "../../tests/unit/commands/validate/tests.rs"]
mod tests;
