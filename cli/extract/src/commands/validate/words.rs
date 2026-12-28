//! `clyote validate` and the word that says what is checked: `pipeline`, `manifest` or `project`.
//! Without a word, everything in the bundle is checked.
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clyote_core::official::{self, SourceName};
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS, EXIT_USAGE};
use clyote_runtime::pipeline_arg::{
    PipelineName, Places, Selection, Selector, Takes, declared_kind, is_file_spelling, looked_in,
    required_message, run_elsewhere, select, split, take_former,
};

use super::{
    check_stages, checked_line, checked_manifest, is_manifest_kind, load, manifest_line,
    manifest_report, refuse, validate, validate_manifest, validate_serve_project,
};
use crate::commands::source;

const CLI: &str = clyote_core::product::command::CLI;

/// What a folder with nothing in it is refused with.
const NOTHING: &str = "There is no pipeline and no manifest to validate here.";

#[derive(clap::Args)]
pub(crate) struct ValidateArgs {
    #[command(subcommand)]
    kind: Option<ValidateKind>,
    /// What `validate NAME` was before it was `validate pipeline NAME`.
    #[arg(value_name = "PIPELINE", hide = true)]
    name: Option<String>,
    /// The pipeline, or a part of it as PIPELINE.PART: extract, transform, enrich, a stage or a stream.
    #[arg(
        short = 's',
        long = "select",
        value_name = "PIPELINE[.PART]",
        num_args = 1..,
        action = clap::ArgAction::Append,
        hide = true
    )]
    select: Vec<String>,
    /// Pipeline document; it names its source and destination.
    #[arg(long, hide = true)]
    pipeline: Option<PathBuf>,
    /// Emit the report/diagnostics as JSON.
    #[arg(long)]
    json: bool,
    /// Check the tool of one stage only, beside the Pipeline's documents.
    #[arg(long, value_name = "NAME", hide = true)]
    stage: Option<String>,
}

#[derive(clap::Subcommand)]
enum ValidateKind {
    /// Check a pipeline, with the source, the destination and the stages it names.
    Pipeline {
        /// Its name or its file; not needed when there is only one pipeline.
        #[arg(id = "name", value_name = "PIPELINE")]
        name: Option<String>,
        #[command(flatten)]
        selector: Selector,
        /// Emit the report/diagnostics as JSON.
        #[arg(long)]
        json: bool,
        /// Check the tool of one stage only, beside the Pipeline's documents.
        #[arg(long, value_name = "NAME", hide = true)]
        stage: Option<String>,
    },
    /// Check a source's manifest alone.
    #[command(alias = "manifest")]
    Source {
        /// Its id under manifests/ or its file; not needed when there is only one.
        #[arg(id = "name", value_name = "SOURCE")]
        name: Option<String>,
        /// Emit the report/diagnostics as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Check a serve project and every pipeline it lists.
    Project {
        /// The serve project file.
        #[arg(value_name = "FILE")]
        file: PathBuf,
        /// Emit the report/diagnostics as JSON.
        #[arg(long)]
        json: bool,
    },
}

impl ValidateArgs {
    /// Whether `--json` was given, before or after the word.
    pub(crate) fn json(&self) -> bool {
        self.json
            || matches!(
                self.kind,
                Some(
                    ValidateKind::Pipeline { json: true, .. }
                        | ValidateKind::Source { json: true, .. }
                        | ValidateKind::Project { json: true, .. }
                )
            )
    }
}

/// `clyote validate`; `global_json` is `--json` before the command.
pub(crate) fn run(args: ValidateArgs, global_json: bool) -> ExitCode {
    let json = args.json() || global_json;
    let done = match args.kind {
        Some(_) if args.pipeline.is_some() || args.name.is_some() || !args.select.is_empty() => {
            Err(usage(
                &format!(
                    "name what to check after the word, as in `{CLI} validate pipeline PIPELINE`."
                ),
                json,
            ))
        }
        Some(ValidateKind::Pipeline {
            name,
            selector,
            stage,
            ..
        }) => pipeline_word(PipelineName { name, selector }, json, stage.or(args.stage)),
        Some(_) if args.stage.is_some() => Err(usage(
            &format!(
                "`--stage` names a stage of a pipeline: `{CLI} validate pipeline \
                 PIPELINE.STAGE`."
            ),
            json,
        )),
        Some(ValidateKind::Source { name, .. }) => manifest_word(name, json),
        Some(ValidateKind::Project { file, .. }) => project_word(&file, json),
        None => match args.pipeline {
            // As `check` and `run` answer it: neither is left out in silence.
            Some(_) if !args.select.is_empty() => Err(usage(
                "`--pipeline` and `-s` both name the pipeline: give one.",
                json,
            )),
            Some(_) if args.name.is_some() => Err(usage(
                "`--pipeline` and the name both name the pipeline: give one.",
                json,
            )),
            Some(mut path) => {
                let written = [path.display().to_string()];
                places(&written, json).and_then(|places| {
                    if !take_former(&places, &mut path, json) {
                        return Err(EXIT_USAGE);
                    }
                    Ok(validate(Some(&path), json, args.stage.as_deref()))
                })
            }
            // A stage belongs to one pipeline, so the only one there is is checked.
            None if args.name.is_some() || args.stage.is_some() || !args.select.is_empty() => {
                let name = PipelineName {
                    name: args.name,
                    selector: Selector {
                        select: args.select,
                    },
                };
                pipeline_word(name, json, args.stage)
            }
            None => places(&[], json).map(|_| bundle(json)),
        },
    };
    ExitCode::from(done.unwrap_or_else(|code| code))
}

/// Prints a usage error and returns its exit code.
fn usage(message: &str, json: bool) -> u8 {
    if json {
        eprintln!(
            "{}",
            serde_json::json!({"error": "usage", "message": message})
        );
    } else {
        eprintln!(
            "{}",
            clyote_runtime::view::refusal(&format!("error: {message}"))
        );
    }
    EXIT_USAGE
}

/// The places `values` are looked up in, or the exit code after a config location that cannot be
/// read.
fn places(values: &[String], json: bool) -> Result<Places, u8> {
    Places::of_values(values, json).map_err(|_| EXIT_NOT_STARTED)
}

/// `clyote validate pipeline`.
fn pipeline_word(name: PipelineName, json: bool, mut stage: Option<String>) -> Result<u8, u8> {
    let places = places(&name.values(), json)?;
    // A name no pipeline has is answered with what has the name.
    let known = places.pipelines();
    for value in name.values() {
        let (written, _) = split(&places, &known, &value);
        if let Selection::Unknown { name, names } = select(&places, Some(written)) {
            return Err(no_pipeline(&places, &name, &names, json));
        }
    }
    // With several and none named, the answer is the one of `validate source`: a usage error.
    if name.values().is_empty() && matches!(select(&places, None), Selection::Several(_)) {
        return Err(usage(required_message(&places), json));
    }
    let mut pipeline = None;
    let taken = Takes::Stage(&mut stage);
    name.choose_into(&mut pipeline, taken, "validate pipeline", json)
        .map_err(|_| EXIT_USAGE)?;
    if !json && let Some(path) = pipeline.as_deref() {
        say_the_kind(path);
    }
    Ok(validate(pipeline.as_deref(), json, stage.as_deref()))
}

/// The line before the diagnostics of a file that is no pipeline: what it is, and the command that
/// checks it.
fn say_the_kind(path: &Path) {
    let shown = path.display();
    match declared_kind(path).as_deref() {
        Some(kind) if is_manifest_kind(kind) => eprintln!(
            "{shown} is a manifest (`kind: {kind}`): check it with \
             `{CLI} validate source {shown}`."
        ),
        Some("serve") => eprintln!(
            "{shown} is a serve project (`kind: serve`): check it with \
             `{CLI} validate project {shown}`."
        ),
        Some(kind) if kind != "pipeline" => eprintln!(
            "{shown} declares `kind: {kind}`; `{CLI} validate pipeline` reads a pipeline."
        ),
        _ => {}
    }
}

/// The names of `found`, as a sentence of their own after `what`; nothing when there is none.
fn found(what: &str, names: &[&str]) -> String {
    if names.is_empty() {
        String::new()
    } else {
        format!(" {what} found: {}.", names.join(", "))
    }
}

/// The refusal of a pipeline name no pipeline has.
fn no_pipeline(places: &Places, name: &str, names: &[String], json: bool) -> u8 {
    let manifests = places.manifests();
    let listed: Vec<&str> = manifests.keys().map(String::as_str).collect();
    let pipelines: Vec<&str> = names.iter().map(String::as_str).collect();
    let mut message = if names.is_empty() {
        format!(
            "no pipeline named `{name}`: there is none {}. {}",
            looked_in(),
            run_elsewhere()
        )
    } else {
        format!(
            "no pipeline named `{name}`.{}",
            found("Pipelines", &pipelines)
        )
    };
    message.push_str(&found("Manifests", &listed));
    if manifests.contains_key(name) {
        message.push_str(&format!(
            " There is a manifest of that name: `{CLI} validate source {name}`."
        ));
    }
    usage(&message, json)
}

/// `clyote validate source`.
fn manifest_word(name: Option<String>, json: bool) -> Result<u8, u8> {
    let places = places(&name.iter().cloned().collect::<Vec<_>>(), json)?;
    let mut manifests = places.manifests();
    // With none of its own, a project is answered with the published ones it holds.
    if name.is_none() && manifests.is_empty() {
        manifests = source::published_held(&places.project)
            .into_iter()
            .map(|held| (held.key(), places.project.join(held.manifest())))
            .collect();
    }
    let file_spelled = name
        .as_deref()
        .is_some_and(|argument| is_file_spelling(&places.project, argument));
    let path = match name {
        Some(argument) if file_spelled => PathBuf::from(argument),
        // The manifest of the project wins over a published one of the same id.
        Some(id) => match manifests
            .remove(&id)
            .or_else(|| published_file(&places.project, &id))
        {
            Some(path) => path,
            None => return Err(no_manifest(&places, &id, json)),
        },
        None if manifests.len() == 1 => {
            let (id, path) = manifests.pop_first().expect("one manifest");
            if !json {
                eprintln!(
                    "Using manifest `{id}` ({}).",
                    clyote_core::home::shown(&path)
                );
            }
            path
        }
        None => {
            let listed: Vec<&str> = manifests.keys().map(String::as_str).collect();
            let several = if listed.is_empty() {
                String::new()
            } else {
                format!(" There are several: {}.", listed.join(", "))
            };
            return Err(usage(
                &format!(
                    "`{CLI} validate source` needs a source: name one, or give its file.\
                     {several}"
                ),
                json,
            ));
        }
    };
    // A published manifest is the published one, byte for byte, however it is named.
    let absolute = std::path::absolute(&path).unwrap_or_else(|_| path.clone());
    if let Some(held) = official::of_file(&absolute)
        && let Some(project) = absolute.ancestors().nth(5)
        && let Err(changed) = official::verify(project, &held)
    {
        refuse(&clyote_core::ValidationFailure(vec![changed]), json);
        return Ok(EXIT_NOT_STARTED);
    }
    if !json {
        let shown = path.display();
        match declared_kind(&path).as_deref() {
            Some("pipeline") => eprintln!(
                "{shown} is a pipeline (`kind: pipeline`): check it with \
                 `{CLI} validate pipeline {shown}`."
            ),
            Some("serve") => eprintln!(
                "{shown} is a serve project (`kind: serve`): check it with \
                 `{CLI} validate project {shown}`."
            ),
            _ => {}
        }
    }
    Ok(validate_manifest(&path, json))
}

/// The file of the published version `name` stands for: `official:<id>@<version>`, or a plain
/// id, the newest the project holds.
fn published_file(dir: &Path, name: &str) -> Option<PathBuf> {
    let held = match official::source_name(name) {
        SourceName::Official(named) => official::held(dir, &named).then_some(named),
        SourceName::Project(id) | SourceName::Unversioned(id) => source::newest_held(dir, &id),
        SourceName::Invalid => None,
    }?;
    Some(dir.join(held.manifest()))
}

/// The refusal of a manifest id no file under `manifests/` has.
fn no_manifest(places: &Places, id: &str, json: bool) -> u8 {
    if let SourceName::Official(named) = official::source_name(id) {
        let key = named.key();
        let message = format!(
            "the project holds no {key}: `{CLI} create pipeline <name> --source {key}` downloads \
             it, and `{CLI} show source {key}` describes it without writing."
        );
        return usage(&message, json);
    }
    let pipelines = places.pipelines();
    let mut message = if crate::commands::source::ships(id) {
        format!(
            "the manifest {id} ships with this binary: there is no file to check. \
             `{CLI} show source {id}` describes it."
        )
    } else {
        let manifests = places.manifests();
        let listed: Vec<&str> = manifests.keys().map(String::as_str).collect();
        if listed.is_empty() {
            format!(
                "no manifest named `{id}`: there is none under manifests/. Create one with \
                 `{CLI} create source`, or pass the path of its file."
            )
        } else {
            format!("no manifest named `{id}`.{}", found("Manifests", &listed))
        }
    };
    // A shipped manifest is described by `show`: the pipelines here say nothing of it.
    if !crate::commands::source::ships(id) {
        let listed: Vec<&str> = pipelines.keys().map(String::as_str).collect();
        message.push_str(&found("Pipelines", &listed));
    }
    if pipelines.contains_key(id) {
        message.push_str(&format!(
            " There is a pipeline of that name: `{CLI} validate pipeline {id}`."
        ));
    }
    usage(&message, json)
}

/// `clyote validate project`.
fn project_word(file: &Path, json: bool) -> Result<u8, u8> {
    // A serve project is a file: a config location holds none.
    let places = Places::local();
    if !file.is_file()
        && !places.project.join(file).is_file()
        && let Some(name) = file.to_str()
    {
        let word = if places.pipelines().contains_key(name) {
            Some("pipeline")
        } else if places.manifests().contains_key(name) {
            Some("source")
        } else {
            None
        };
        if let Some(word) = word {
            return Err(usage(
                &format!(
                    "`{name}` is a {word}, and `{CLI} validate project` reads the file of a \
                     serve project: `{CLI} validate {word} {name}`."
                ),
                json,
            ));
        }
    }
    Ok(validate_serve_project(file, json))
}

/// `clyote validate`: every pipeline with what it names and every manifest under `manifests/`.
fn bundle(json: bool) -> u8 {
    let places = Places::of_process().one();
    let mut pipelines = places.pipelines();
    let mut manifests = places.manifests();
    if pipelines.is_empty() && manifests.is_empty() {
        refuse(
            &clyote_core::ValidationFailure(vec![clyote_core::diagnostic(
                "CLY-VALIDATE-BUNDLE-EMPTY",
                "pipeline",
                "",
                NOTHING,
            )]),
            json,
        );
        return EXIT_NOT_STARTED;
    }
    // One document is printed as the command with its word prints it, so that what reads it keeps
    // reading it.
    if pipelines.is_empty()
        && manifests.len() == 1
        && let Some((id, path)) = manifests.pop_first()
    {
        if !json {
            eprintln!(
                "Using manifest `{id}` ({}).",
                clyote_core::home::shown(&path)
            );
        }
        return validate_manifest(&path, json);
    }
    if pipelines.len() == 1
        && pipelines
            .values()
            .all(|pipeline| holds_every_manifest(pipeline, &manifests))
        && let Some((name, path)) = pipelines.pop_first()
    {
        if !json {
            eprintln!(
                "Using pipeline `{name}` ({}).",
                clyote_core::home::shown(&path)
            );
        }
        return validate(Some(&path), json, None);
    }
    list(&pipelines, &manifests, json)
}

/// Whether the report of the Pipeline at `pipeline` says all there is to say of `manifests`: each
/// is the one it names, and none is refused alone while the Pipeline passes.
fn holds_every_manifest(pipeline: &Path, manifests: &BTreeMap<String, PathBuf>) -> bool {
    if manifests.is_empty() {
        return true;
    }
    let named = clyote_core::read_document_value(pipeline, "pipeline")
        .ok()
        .and_then(|document| clyote_core::resolve_pipeline_blocks(pipeline, &document))
        .and_then(|blocks| blocks.source_manifest_path)
        .and_then(|path| std::fs::canonicalize(path).ok());
    let Some(named) = named else {
        return false;
    };
    let all_named = manifests
        .values()
        .all(|path| std::fs::canonicalize(path).is_ok_and(|path| path == named));
    all_named
        && (manifests
            .values()
            .all(|path| checked_manifest(path).is_ok())
            || load(Some(pipeline), None).is_err())
}

/// One line for each pipeline and each manifest; with `--json`, one list of reports. The
/// diagnostics of what is refused go to standard error.
fn list(
    pipelines: &BTreeMap<String, PathBuf>,
    manifests: &BTreeMap<String, PathBuf>,
    json: bool,
) -> u8 {
    let mut reports = Vec::new();
    let mut every = true;
    for (name, path) in pipelines {
        crate::commands::expiry::warn(Some(path));
        let mut report = serde_json::json!({
            "kind": "pipeline",
            "name": name,
            "path": path.display().to_string(),
        });
        let valid = match load(Some(path), None) {
            Ok(checked) => {
                let stages = check_stages(
                    &crate::commands::config_dir::resolve_pipeline(path),
                    &[],
                    None,
                );
                stages.say_refused();
                let failed = stages.refused.map(|(id, _)| id);
                if json {
                    report["report"] =
                        serde_json::from_str(&checked.json()).expect("a report is JSON");
                    if let Some(stage) = &failed {
                        report["failed_stage"] = serde_json::json!(stage);
                    }
                } else if failed.is_none() {
                    let notes = if checked.has_notes() {
                        format!(" Its notes: `{CLI} validate pipeline {name}`.")
                    } else {
                        String::new()
                    };
                    let line = checked_line(Some(path), &checked.loaded);
                    clyote_runtime::outln!(
                        "{}",
                        super::said("Pipeline", &format!("{line}{notes}"))
                    );
                } else {
                    clyote_runtime::outln!("Pipeline {name} is not valid.");
                }
                failed.is_none()
            }
            Err(failure) => {
                if json {
                    report["diagnostics"] =
                        serde_json::to_value(&failure.0).expect("diagnostics serialize");
                } else {
                    clyote_runtime::outln!("Pipeline {name} is not valid.");
                }
                refuse(&failure, json);
                false
            }
        };
        report["valid"] = serde_json::json!(valid);
        every &= valid;
        reports.push(report);
    }
    for (name, path) in manifests {
        let mut report = serde_json::json!({
            "kind": "manifest",
            "name": name,
            "path": path.display().to_string(),
        });
        let valid = match checked_manifest(path) {
            Ok(manifest) => {
                if json {
                    report["report"] = manifest_report(&manifest, path);
                } else {
                    clyote_runtime::outln!(
                        "{}",
                        super::said("Manifest", &manifest_line(&manifest, path))
                    );
                }
                true
            }
            Err(failure) => {
                if json {
                    report["diagnostics"] =
                        serde_json::to_value(&failure.0).expect("diagnostics serialize");
                } else {
                    clyote_runtime::outln!("Manifest {name} is not valid.");
                }
                refuse(&failure, json);
                false
            }
        };
        report["valid"] = serde_json::json!(valid);
        every &= valid;
        reports.push(report);
    }
    if json {
        clyote_runtime::outln!(
            "{}",
            serde_json::to_string_pretty(&reports).expect("reports serialize")
        );
    }
    if every {
        EXIT_SUCCESS
    } else {
        EXIT_NOT_STARTED
    }
}
