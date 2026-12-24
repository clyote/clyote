//! `clyote validate`: check a Pipeline document, with the source and destination it names, or a
//! manifest or serve project alone, without network or cloud access. [`words`] reads which of
//! them was asked for.
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::view;
use std::{path::Path, process::ExitCode};

use super::{load_pipeline, load_pipeline_for_source};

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
    /// Present only when the destination type is declared `experimental`: a notice, not a failure.
    #[serde(skip_serializing_if = "Option::is_none")]
    experimental_destination: Option<serde_json::Value>,
    /// Present only when `extract.parallel` asks for more than the run reads or writes at once.
    #[serde(skip_serializing_if = "Option::is_none")]
    parallel_notice: Option<String>,
    /// Present only when a stage's tables keep rows the source no longer has.
    #[serde(skip_serializing_if = "Option::is_none")]
    kept_rows_notice: Option<String>,
    /// The streams with `protect`, and what is done to each field.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    protected: Vec<clyote_core::protect::ProtectedStream>,
    /// Present only when the destination keeps no record a changed `protect` is compared with.
    #[serde(skip_serializing_if = "Option::is_none")]
    protect_notice: Option<String>,
    /// Present only when the declared formats of a cursor show records lost or written again.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    warnings: Vec<String>,
    /// The targets of `notify`: the secret reference and the events of each.
    #[serde(skip_serializing_if = "Option::is_none")]
    notify: Option<serde_json::Value>,
    /// Present only when the destination keeps no history a `recovery` is read from.
    #[serde(skip_serializing_if = "Option::is_none")]
    notify_notice: Option<String>,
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

/// The `insecure_transport` block of the JSON report, when the pipeline lists any host.
fn insecure_report(loaded: &clyote_core::ValidatedConfiguration) -> Option<serde_json::Value> {
    let hosts = loaded.plan.insecure_http_hosts().entries();
    (!hosts.is_empty()).then(|| super::insecure_transport::report(&hosts))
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

/// The one line about a Pipeline written before the `extract` block, which is still read.
const EXTRACT_NOTICE: &str = "source, destination, streams and the other keys of the extraction now go under extract; this file is still read as it is.";

/// What `validate` leaves unchecked in a manifest that no Pipeline gives values to.
const MANIFEST_NOT_CHECKED: &str = "what needs a pipeline's values, such as templates that read config, and requests to the source";

/// `clyote validate <file>`, without the word: the kind the document declares decides what is
/// checked.
fn validate_named(path: &Path, json: bool, stage: Option<&str>) -> u8 {
    match clyote_runtime::pipeline_arg::declared_kind(path).as_deref() {
        Some("manifest") => validate_manifest(path, json),
        Some("serve") => validate_serve_project(path, json),
        kind => {
            // A retired kind has a diagnostic that says so; any other one gets this sentence
            // before the diagnostic that refuses it.
            if !json
                && let Some(kind) = kind
                && !["pipeline", "source", "destination"].contains(&kind)
            {
                eprintln!(
                    "{} declares `kind: {kind}`; `{} validate` reads a pipeline, a manifest or a \
                     serve project.",
                    path.display(),
                    clyote_core::product::command::CLI
                );
            }
            validate(Some(path), json, stage)
        }
    }
}

/// The checks a load makes of a manifest document before any Pipeline gives it values. `show
/// manifest` makes them too, so it describes no manifest that `validate` refuses.
pub(super) fn check_manifest(
    manifest: &serde_json::Value,
) -> Result<(), clyote_core::ValidationFailure> {
    use clyote_core::ValidationFailure;
    clyote_core::adapters::require_clyote_manifest(manifest)
        .map_err(|diagnostic| ValidationFailure(vec![diagnostic]))?;
    clyote_core::native_manifest::lower(manifest)?;
    let mut found = manifest
        .get("config_schema")
        .map(clyote_core::check_config_schema_closed)
        .unwrap_or_default();
    found.extend(clyote_core::check_config_keys_declared(manifest));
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
        clyote_runtime::outln!("{}", manifest_report(&manifest));
    } else {
        clyote_runtime::outln!("{}", said("Manifest", &manifest_line(&manifest)));
        clyote_runtime::outln!("Not checked: {MANIFEST_NOT_CHECKED}.");
    }
    EXIT_SUCCESS
}

/// The streams and the groups of dynamic streams `manifest` declares.
fn manifest_counts(manifest: &serde_json::Value) -> (usize, usize) {
    let count = |key: &str| manifest[key].as_array().map_or(0, Vec::len);
    (count("streams"), count("dynamic_streams"))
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
fn manifest_line(manifest: &serde_json::Value) -> String {
    let id = manifest["id"].as_str().unwrap_or_default();
    let (streams, groups) = manifest_counts(manifest);
    let mut holds = counted(streams, "stream");
    if groups > 0 {
        holds = format!("{holds}, {}", counted(groups, "group of dynamic streams"));
    }
    format!("Manifest {id} is valid ({holds}).")
}

/// What `--json` says of a valid manifest.
fn manifest_report(manifest: &serde_json::Value) -> serde_json::Value {
    let id = manifest["id"].as_str().unwrap_or_default();
    let (streams, groups) = manifest_counts(manifest);
    serde_json::json!({
        "kind": "manifest",
        "id": id,
        "valid": true,
        "streams": streams,
        "dynamic_stream_groups": groups,
        "not_checked": MANIFEST_NOT_CHECKED,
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
    let written = super::selected_pipeline(pipeline)
        .ok()
        .and_then(|path| clyote_core::read_document_value(&path, "pipeline").ok());
    let manifest_of = |block: &str| written.as_ref()?.get(block)?.get("manifest")?.as_str();
    let id = &loaded.pipeline_id;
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
    notify: Option<serde_json::Value>,
    document: serde_json::Value,
}

fn load(
    pipeline: Option<&Path>,
    stage: Option<&str>,
) -> Result<Checked, clyote_core::ValidationFailure> {
    let checked = load_pipeline_for_source(pipeline).map(|mut loaded| {
        let held = parallel_notice(pipeline, &mut loaded);
        (loaded, held)
    });
    let document = super::selected_pipeline(pipeline)
        .ok()
        .and_then(|path| clyote_core::read_document_value(&path, "pipeline").ok())
        .unwrap_or_default();
    let kept = kept_rows_notice(&document, |id| stage.is_none_or(|only| only == id));
    let notify = clyote_core::notify::described(&document);
    checked.map(|(loaded, held)| Checked {
        loaded,
        held,
        kept,
        notify,
        document,
    })
}

impl Checked {
    /// Whether the JSON report is the fields of the load alone.
    fn is_plain(&self) -> bool {
        let loaded = &self.loaded;
        self.held.is_none()
            && self.kept.is_none()
            && self.notify.is_none()
            && loaded.plan.insecure_http_hosts().is_empty()
            && loaded.plan.interval_shorter_than_deadline().is_none()
            && !is_experimental(&loaded.destination_type)
            && loaded.plan.protection().is_empty()
            && cursor_warnings(loaded).is_empty()
    }

    /// Whether `validate pipeline` says more of it than that it is valid.
    fn has_notes(&self, pipeline: &Path) -> bool {
        let ignored = !self.loaded.report.ignored_streams.streams.is_empty();
        !self.is_plain()
            || ignored
            || clyote_core::documents::writes_extraction_at_top(
                &super::config_dir::resolve_pipeline(pipeline),
            )
    }

    /// The fields of the load, then the notices.
    fn with_notices(&self) -> ReportWithNotices<'_> {
        let loaded = &self.loaded;
        ReportWithNotices {
            report: &loaded.report,
            insecure_transport: insecure_report(loaded),
            interval_warning: interval_report(loaded),
            experimental_destination: experimental_report(&loaded.destination_type),
            parallel_notice: self.held.clone(),
            kept_rows_notice: self.kept.clone(),
            protected: super::protected::streams(loaded),
            protect_notice: super::protected::unrecorded(loaded),
            warnings: cursor_warnings(loaded),
            notify_notice: super::notify::unrecorded(&self.document, loaded),
            notify: self.notify.clone(),
        }
    }

    /// The document `--json` prints for this Pipeline.
    fn json(&self) -> String {
        if self.is_plain() {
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
    match load(pipeline, stage) {
        Ok(checked) if json => {
            clyote_runtime::outln!("{}", checked.json());
            stages_exit(pipeline, json, stage)
        }
        Ok(Checked {
            loaded,
            held,
            kept,
            document,
            ..
        }) => {
            clyote_runtime::outln!("{}", said("Pipeline", &checked_line(pipeline, &loaded)));
            let protected = [
                super::protected::lines(&loaded),
                super::protected::warnings(&loaded),
                super::notify::lines(&document, Some(&loaded)),
            ]
            .concat();
            let warnings = cursor_warnings(&loaded);
            let report = loaded.report;
            clyote_runtime::outln!("{} selected.", counted(report.selected_streams, "stream"));
            clyote_runtime::outln!("Source type: {}", report.source_type);
            for line in protected {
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
            if let Some(held) = held {
                clyote_runtime::outln!("Notice: {held}");
            }
            if let Some(kept) = kept {
                clyote_runtime::outln!("Notice: {kept}");
            }
            if pipeline.is_some_and(|path| {
                clyote_core::documents::writes_extraction_at_top(
                    &super::config_dir::resolve_pipeline(path),
                )
            }) {
                clyote_runtime::outln!("Notice: {EXTRACT_NOTICE}");
            }
            stages_exit(pipeline, json, stage)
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

/// The exit of a valid Pipeline: when it holds stages, the companion tool of each checks its
/// stage as a child (`clyote-transform validate --stage`, `clyote enrich validate --stage`). A tool
/// that is not there is a refusal, as `clyote run` refuses it. With `--json` the line of a valid
/// stage goes to standard error, so that standard output stays the one JSON document of the report.
fn stages_exit(pipeline: Option<&Path>, json: bool, stage: Option<&str>) -> u8 {
    let passed = if json { Passed::Stderr } else { Passed::Stdout };
    let failed = pipeline.and_then(|path| {
        check_stages(
            &super::config_dir::resolve_pipeline(path),
            passed,
            &[],
            stage,
        )
    });
    if failed.is_none() {
        EXIT_SUCCESS
    } else {
        EXIT_NOT_STARTED
    }
}

/// Where the line of a valid stage goes.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Passed {
    Stdout,
    Stderr,
    Nowhere,
}

/// Checks each stage of the Pipeline at `path` with its tool, but those in `except`, or the one
/// `only` names: the stage that was not checked or not accepted, `None` when all were. What a tool
/// said is printed.
fn check_stages(
    path: &Path,
    passed: Passed,
    except: &[String],
    only: Option<&str>,
) -> Option<String> {
    use super::companion::{ToolValidation, validate_quietly};
    use clyote_core::transform::{Tool, stages};
    let Ok(document) = clyote_core::read_document_value(path, "pipeline") else {
        return None;
    };
    let listed: Vec<(Tool, String)> = Tool::ALL
        .into_iter()
        .flat_map(|tool| {
            stages(&document, tool)
                .into_iter()
                .map(move |entry| (tool, entry.id.to_owned()))
        })
        .collect();
    if let Some(only) = only
        && !listed.iter().any(|(_, id)| id == only)
    {
        let ids: Vec<String> = listed.into_iter().map(|(_, id)| id).collect();
        eprintln!("{}", super::stages::missing(only, &ids));
        return Some(only.to_owned());
    }
    for (tool, id) in &listed {
        if except.contains(id) || only.is_some_and(|only| only != id) {
            continue;
        }
        let program = super::stages::surface_of(*tool);
        let arguments = [
            "--pipeline".into(),
            path.as_os_str().to_owned(),
            "--stage".into(),
            id.into(),
        ];
        match validate_quietly(program, &arguments) {
            ToolValidation::Passed => match passed {
                Passed::Stderr => eprintln!("Stage {id} ({}): valid.", tool.key()),
                Passed::Stdout => {
                    let line = format!("Stage {id} ({}): valid.", tool.key());
                    clyote_runtime::outln!("{}", said("Stage", &line));
                    for line in super::stages::label_steps_of(path, id) {
                        clyote_runtime::outln!("{line}");
                    }
                }
                Passed::Nowhere => {}
            },
            ToolValidation::Failed(output) => {
                eprintln!("Stage {id} ({}) is not valid:\n{output}", tool.key());
                return Some(id.clone());
            }
            ToolValidation::Skipped(why) => {
                eprintln!(
                    "{}: stage {id} ({}) cannot be checked, so the Pipeline cannot run: {why}",
                    clyote_runtime::companion::NOT_FOUND,
                    tool.key()
                );
                return Some(id.clone());
            }
        }
    }
    None
}

/// `clyote validate project`: the serve project and every Pipeline document it lists,
/// offline, with the resource options at their defaults. An entry with a transform stage is
/// checked by `clyote-transform validate` as a child, or skipped with a warning when `clyote-transform` is not installed.
fn validate_serve_project(path: &Path, json: bool) -> u8 {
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
        let passed = if json { Passed::Stderr } else { Passed::Stdout };
        if !entry.is_transform()
            && check_stages(
                &entry.pipeline,
                passed,
                &project.listed_stages(&entry.pipeline),
                None,
            )
            .is_some()
        {
            return EXIT_NOT_STARTED;
        }
    }
    if json {
        let mut report = super::serve::project::report(&project);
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
                let phase = match phase.as_secs() {
                    0 => String::new(),
                    seconds => format!(" (offset {seconds}s)"),
                };
                format!("every {}s{phase}", cadence.as_secs())
            }
            super::serve::project::Trigger::After(after) => {
                format!("after each committed run of {after}")
            }
        };
        clyote_runtime::outln!(
            "Pipeline {}: {when}, class {}{group}{runner}",
            entry.pipeline_id(),
            entry.class
        );
    }
    if let Some(warning) = &checks.skipped {
        clyote_runtime::outln!("Warning: {}", tool_diagnostic_line(warning));
    }
    EXIT_SUCCESS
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
