//! `clyote validate` and the word that says what is checked: `pipeline`, `manifest` or `project`.
//! Without a word, everything in the bundle is checked. The form without the word and with a name
//! or a file, of 0.3.x, still runs and says the new one.
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS, EXIT_USAGE};
use clyote_runtime::pipeline_arg::{
    PipelineName, Places, Selection, Selector, Takes, declared_kind, is_file_spelling, looked_in,
    required_message, say_old, select, shell_word, split, take_former,
};

use super::{
    check_stages, checked_line, checked_manifest, is_manifest_kind, load, manifest_line,
    manifest_report, refuse, validate, validate_manifest, validate_named, validate_serve_project,
};

const CLI: &str = clyote_core::product::command::CLI;

/// What a folder with nothing in it is refused with.
const NOTHING: &str = "There is no pipeline and no manifest to validate here.";

#[derive(clap::Args)]
pub(crate) struct ValidateArgs {
    #[command(subcommand)]
    kind: Option<ValidateKind>,
    /// The form without the word, of 0.3.x: a pipeline, a manifest or a serve project.
    #[arg(
        id = "name",
        value_name = "PIPELINE",
        hide = true,
        conflicts_with = "pipeline"
    )]
    name: Option<String>,
    #[command(flatten)]
    selector: Selector,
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
    /// Check a manifest alone.
    Manifest {
        /// Its id under manifests/ or its file; not needed when there is only one manifest.
        #[arg(id = "name", value_name = "MANIFEST")]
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
                        | ValidateKind::Manifest { json: true, .. }
                        | ValidateKind::Project { json: true, .. }
                )
            )
    }
}

/// `clyote validate`; `global_json` is `--json` before the command.
pub(crate) fn run(args: ValidateArgs, global_json: bool) -> ExitCode {
    let json = args.json() || global_json;
    let done = match args.kind {
        Some(_)
            if args.name.is_some()
                || args.pipeline.is_some()
                || !args.selector.select.is_empty() =>
        {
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
        Some(ValidateKind::Manifest { name, .. }) => manifest_word(name, json),
        Some(ValidateKind::Project { file, .. }) => project_word(&file, json),
        None => match (args.name, args.pipeline) {
            (Some(name), _) => former(&name, json, args.stage.as_deref()),
            // As `check` and `run` answer it: neither is left out in silence.
            (None, Some(_)) if !args.selector.select.is_empty() => Err(usage(
                "`--pipeline` and `-s` both name the pipeline: give one.",
                json,
            )),
            (None, Some(mut path)) => {
                say_old(
                    &format!("--pipeline {}", path.display()),
                    &format!("-s {}", path.display()),
                    json,
                );
                let written = [path.display().to_string()];
                places(&written, json).and_then(|places| {
                    if !take_former(&places, &mut path, json) {
                        return Err(EXIT_USAGE);
                    }
                    Ok(validate(Some(&path), json, args.stage.as_deref()))
                })
            }
            // A stage belongs to one pipeline, so the only one there is is checked.
            (None, None) if args.stage.is_some() || !args.selector.select.is_empty() => {
                let name = PipelineName {
                    name: None,
                    selector: args.selector,
                };
                pipeline_word(name, json, args.stage)
            }
            (None, None) => places(&[], json).map(|_| bundle(json)),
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
    // With several and none named, the answer is the one of `validate manifest`: a usage error.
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
/// checks it. The retired kinds have a diagnostic that says so.
fn say_the_kind(path: &Path) {
    let shown = path.display();
    match declared_kind(path).as_deref() {
        Some(kind) if is_manifest_kind(kind) => eprintln!(
            "{shown} is a manifest (`kind: {kind}`): check it with \
             `{CLI} validate manifest {shown}`."
        ),
        Some("serve") => eprintln!(
            "{shown} is a serve project (`kind: serve`): check it with \
             `{CLI} validate project {shown}`."
        ),
        Some(kind) if !["pipeline", "source", "destination"].contains(&kind) => eprintln!(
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
            "no pipeline named `{name}`: there is none {}. Create one with \
             `{CLI} create pipeline`, or pass the path of its file.",
            looked_in()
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
            " There is a manifest of that name: `{CLI} validate manifest {name}`."
        ));
    }
    usage(&message, json)
}

/// `clyote validate manifest`.
fn manifest_word(name: Option<String>, json: bool) -> Result<u8, u8> {
    let places = places(&name.iter().cloned().collect::<Vec<_>>(), json)?;
    let mut manifests = places.manifests();
    let path = match name {
        Some(argument) if is_file_spelling(&places.project, &argument) => PathBuf::from(argument),
        Some(id) => match manifests.remove(&id) {
            Some(path) => path,
            None => return Err(no_manifest(&places, &id, json)),
        },
        None if manifests.len() == 1 => {
            let (id, path) = manifests.pop_first().expect("one manifest");
            if !json {
                eprintln!("Using manifest `{id}` ({}).", path.display());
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
                    "`{CLI} validate manifest` needs a manifest: name one, or give its file.\
                     {several}"
                ),
                json,
            ));
        }
    };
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

/// The refusal of a manifest id no file under `manifests/` has.
fn no_manifest(places: &Places, id: &str, json: bool) -> u8 {
    let pipelines = places.pipelines();
    let mut message = if crate::commands::source::shipped(id).is_some() {
        format!(
            "the manifest {id} ships with this binary: there is no file to check. \
             `{CLI} show manifest {id}` describes it."
        )
    } else {
        let manifests = places.manifests();
        let listed: Vec<&str> = manifests.keys().map(String::as_str).collect();
        if listed.is_empty() {
            format!(
                "no manifest named `{id}`: there is none under manifests/. Create one with \
                 `{CLI} create manifest`, or pass the path of its file."
            )
        } else {
            format!("no manifest named `{id}`.{}", found("Manifests", &listed))
        }
    };
    // A shipped manifest is described by `show`: the pipelines here say nothing of it.
    if crate::commands::source::shipped(id).is_none() {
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
    if !places.project.join(file).is_file()
        && let Some(name) = file.to_str()
    {
        let word = if places.pipelines().contains_key(name) {
            Some("pipeline")
        } else if places.manifests().contains_key(name) {
            Some("manifest")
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

/// `clyote validate <name or file>`, the form of 0.3.x: what it names decides what is checked. One
/// line on standard error gives the new form; with `--json` only after a success, so that the
/// diagnostics of a refusal stay the one JSON document there.
fn former(argument: &str, json: bool, stage: Option<&str>) -> Result<u8, u8> {
    let places = places(&[argument.to_owned()], json)?;
    let (word, path) = match select(&places, Some(argument)) {
        Selection::Named(path) if is_file_spelling(&places.project, argument) => {
            let word = match declared_kind(&path).as_deref() {
                Some(kind) if is_manifest_kind(kind) => "manifest",
                Some("serve") => "project",
                _ => "pipeline",
            };
            (word, path)
        }
        Selection::Named(path) => ("pipeline", path),
        Selection::Unknown { name, names } => {
            return Err(no_pipeline(&places, &name, &names, json));
        }
        _ => unreachable!("an argument selects a file or a name"),
    };
    if let Some(stage) = stage {
        let named = shell_word(argument);
        say_old(
            &format!("--stage {stage}"),
            &format!("-s {named}.{stage}"),
            json,
        );
    }
    let moved = format!(
        "`{CLI} validate {argument}` is now `{CLI} validate {word} {argument}`; the form \
         without the word goes away in a later release."
    );
    if !json {
        eprintln!("{moved}");
    }
    let code = validate_named(&path, json, stage);
    if json && code == EXIT_SUCCESS {
        eprintln!("{moved}");
    }
    Ok(code)
}

/// `clyote validate`: every pipeline with what it names and every manifest under `manifests/`.
fn bundle(json: bool) -> u8 {
    let places = Places::of_process();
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
            eprintln!("Using manifest `{id}` ({}).", path.display());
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
            eprintln!("Using pipeline `{name}` ({}).", path.display());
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
                    let notes = if checked.has_notes(path) {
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
