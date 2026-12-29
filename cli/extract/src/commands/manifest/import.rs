//! `clyote create source MANIFEST --from DOCUMENT`: derive a draft Clyote manifest from an OpenAPI 3 document.
use clyote_core::product::command::CLI;
use std::path::{Path, PathBuf};

use super::create::CreateArgs;
use super::look::{self, Api};
use super::openapi::Refusal;
use crate::commands::pipeline::quote;
use crate::commands::project_dir;

/// What `create source --from DOCUMENT` asks of the import.
pub(crate) struct ImportArgs {
    /// Where the document was read from, when `input` is a copy of an address.
    pub(crate) address: Option<String>,
    /// Path to the file to convert.
    pub(crate) input: PathBuf,
    /// The project whose `manifests` folder takes the manifest.
    pub(crate) dir: PathBuf,
    pub(crate) plan: bool,
    /// Whether and how the API of the draft is read.
    pub(crate) api: Api,
    /// The flags of the command. Without a NAME the id of the manifest comes from the file name.
    pub(crate) flags: CreateArgs,
}

/// Accepts a manifest `id` as the manifest schema defines it.
fn manifest_id(value: &str) -> Result<String, String> {
    let mut characters = value.chars();
    let valid = value.len() <= 64
        && characters.next().is_some_and(|c| c.is_ascii_lowercase())
        && characters
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '_'));
    if valid {
        Ok(value.to_owned())
    } else {
        Err("a manifest id is a lowercase letter, then lowercase letters, digits, hyphens or underscores, at most 64 characters".to_owned())
    }
}

pub(crate) fn run(args: ImportArgs) -> Result<(), String> {
    if let Some(id) = &args.flags.id {
        manifest_id(id).map_err(|message| report_error(&args, message))?;
    }
    import_openapi(&args).map_err(|refusal| match refusal {
        Refusal::Document(message) => report_error(&args, message),
        Refusal::Flags(problems) => super::create::render(&problems, args.flags.report_json),
    })
}

fn report_error(args: &ImportArgs, message: String) -> String {
    if args.flags.report_json {
        serde_json::json!({"status": "error", "message": message}).to_string()
    } else {
        message
    }
}

/// Derive a draft manifest from an OpenAPI 3 document. What the draft could not carry over goes to
/// stderr, one `openapi gap:` line each, so stdout stays clear for `--plan`. The API is then read
/// for what the document leaves out, unless `--offline`.
fn import_openapi(args: &ImportArgs) -> Result<(), Refusal> {
    let flags = &args.flags;
    let super::openapi::Draft {
        id,
        bytes,
        mut gaps,
        documented,
    } = super::openapi::bootstrap_manifest(
        &args.input,
        flags.id.as_deref(),
        args.address.as_deref(),
        flags,
    )?;
    let yaml = String::from_utf8(bytes).map_err(|_| "the draft manifest is not text".to_owned())?;
    let target = super::create::target(&args.dir, flags.out.as_deref(), &id);
    let api = Api {
        documented,
        ..args.api.clone()
    };
    let looked = look::before_writing(
        &api,
        &id,
        &yaml,
        &target,
        flags.force,
        args.plan,
        flags.report_json,
    )
    .map(|looked| {
        looked.map(|mut found| {
            found.settle_pagination(&mut gaps);
            found
        })
    });
    // Said after the reading, which fills some of them.
    for gap in &gaps {
        if clyote_runtime::view::for_steps() {
            eprintln!("{}", clyote_runtime::view::skipped_line("Gap", gap, ""));
        } else {
            eprintln!("openapi gap: {gap}");
        }
    }
    let looked = looked.map_err(Refusal::Flags)?;
    let yaml = looked.as_ref().map_or(&yaml, |found| &found.yaml);
    // A plan of `--json` prints no YAML of its own: the document holds it.
    if !(args.plan && flags.report_json) {
        super::create::deliver(&target, yaml, flags.force, args.plan).map_err(|undelivered| {
            match undelivered.problem(&target) {
                Ok(problem) => problem.text(),
                Err(message) => message,
            }
        })?;
    }
    if flags.report_json {
        let mut report = serde_json::json!({"status": "ok", "id": id, "gaps": gaps.len()});
        if let Some(found) = &looked {
            report["looked_at"] = found.report();
        }
        let manifest = clyote_core::parse_config_yaml(yaml.as_bytes())
            .map_err(|_| "the draft manifest is not YAML".to_owned())?;
        super::create::describe(&mut report, &manifest);
        super::create::print_document(report, yaml, args.plan);
    } else if let Some(found) = &looked {
        eprintln!("{}", found.closing(&target, &id, flags.force, args.plan));
    } else if args.plan {
        eprintln!("{}", super::create::planned(&target, flags.force));
    } else {
        eprintln!("{}", closing(&target, &id));
    }
    Ok(())
}

/// Where `target` is the manifest `id` of a bundle: the `--dir` words its commands take, none for
/// the folder they work in without one. `None` for a file that is elsewhere.
pub(crate) fn bundle_words(target: &Path, id: &str) -> Option<String> {
    let home = Path::new("manifests").join(id).join("manifest.yaml");
    target.ends_with(&home).then(|| {
        target
            .ancestors()
            .nth(3)
            .filter(|dir| {
                !dir.as_os_str().is_empty()
                    && *dir != Path::new(".")
                    && !project_dir::is_unsaid(dir)
            })
            .map_or_else(String::new, |dir| {
                format!(" --dir {}", quote(&dir.display().to_string()))
            })
    })
}

/// The last line of `create source --offline`: where the manifest is and the command that makes a
/// Pipeline of it. A run reads one page of it, so the line also says how to find the rest.
pub(crate) fn closing(target: &Path, id: &str) -> String {
    if !clyote_runtime::view::for_steps() {
        return next_step(target, id);
    }
    let shown = project_dir::shown(target);
    let next = match bundle_words(target, id) {
        Some(dir) => format!("{CLI} create pipeline {id} --source {id}{dir}"),
        None => format!(
            "copy it to manifests/{id}/manifest.yaml of a project, then run {CLI} create pipeline {id} --source {id}"
        ),
    };
    format!(
        "{}\n{}",
        clyote_runtime::view::step_line("Wrote", &shown, ""),
        clyote_runtime::view::next_block(&next)
    )
}

/// The one line that says what was written and what to run next.
pub(crate) fn next_step(target: &Path, id: &str) -> String {
    let (copy, dir) = bundle_words(target, id).map_or_else(
        || {
            (
                format!("copy it to manifests/{id}/manifest.yaml of a project, then "),
                String::new(),
            )
        },
        |dir| (String::new(), dir),
    );
    format!(
        "Wrote {}. Next: {copy}run `{CLI} create pipeline {id} --source {id}{dir}`. If the API answers in pages, then `{CLI} detect pagination source {id}{dir}`.",
        project_dir::shown(target)
    )
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/manifest/import/tests.rs"]
mod tests;
