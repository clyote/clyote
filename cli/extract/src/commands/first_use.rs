//! What the first commands a person types are answered with: whether a word names a source, a
//! manifest of the project, a source type this binary ships or one the published index lists.
//! Asked only where a command is about to say that no Pipeline has the word, or that the word is
//! no command, so a registry that does not answer makes that at most [`WAIT`] slower.

use std::ffi::OsString;
use std::path::Path;
use std::process::ExitCode;

use clap::CommandFactory;
use clap::error::{ContextKind, ContextValue};
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_USAGE, format_cli_error};
use clyote_runtime::pipeline_arg::Places;
use clyote_runtime::source_names::{self, Known};
use clyote_runtime::{config_location, suggest, view};

use super::kinds::past_options;
use super::{official, project_dir, source, source_index};

/// How long a refusal waits for the published index.
#[cfg(feature = "http")]
const WAIT: std::time::Duration = std::time::Duration::from_secs(3);

/// Gives the runtime and the MCP server the way to tell that a name is a source.
pub(crate) fn install() {
    source_names::install(find);
}

/// Whether `name` is a source, for the project at `project`. A manifest at hand comes before the
/// published index, which is read as `create pipeline --source` reads it.
pub(crate) fn find(name: &str, project: &Path) -> Known {
    if !source_index::is_id(name) {
        return Known::Not;
    }
    let cache = clyote_core::home::own_folder().map(|own| own.join("cache"));
    let holds = |folder: &Path| {
        folder
            .join("manifests")
            .join(name)
            .join("manifest.yaml")
            .is_file()
    };
    if source::ships(name)
        || holds(project)
        || project_dir::own().is_some_and(|own| holds(&own))
        || source::newest_held(project, name).is_some()
        || cache.is_some_and(|cache| source::newest_held(&cache, name).is_some())
        || source::is_published(name, true)
    {
        return Known::Source;
    }
    if official::switched_off() {
        return Known::Unsure;
    }
    listed(name)
}

/// The answer to `sample` with no Pipeline to name, in a place that has none: how to sample a
/// source instead. `None` where there is a Pipeline to name.
pub(crate) fn nothing_to_sample() -> Option<ExitCode> {
    if config_location::is_set() || !Places::of_process().one().pipelines().is_empty() {
        return None;
    }
    let message = clyote_core::diagnostic_text_line(
        "CLY-CLI-PIPELINE-REQUIRED",
        "pipeline",
        &format!(
            "There is no pipeline to sample.\nSample a source with no pipeline, for example:\n  {}\n`{}` shows the sources.",
            suggest::sample_source("pokeapi"),
            suggest::list_sources()
        ),
        "",
    );
    eprintln!("{}", view::refusal(&message));
    Some(ExitCode::from(EXIT_NOT_STARTED))
}

/// The answer to `clyote WORD`, where the word is no command but a Pipeline or a source: the
/// command to write. `None` for any other command line, which is parsed and refused as usual.
pub(crate) fn not_a_command(args: &[OsString]) -> Option<ExitCode> {
    let command = crate::Cli::command();
    let error = command.clone().try_get_matches_from(args).err()?;
    let ContextValue::String(typed) = error.get(ContextKind::InvalidSubcommand)? else {
        return None;
    };
    let words: Vec<String> = args
        .iter()
        .skip(1)
        .map(|word| word.to_string_lossy().into_owned())
        .collect();
    // A word after a command is that command's to refuse.
    let elsewhere = words
        .iter()
        .any(|word| word.starts_with("--config-location"));
    if past_options(&words).first() != Some(typed) || elsewhere || config_location::is_set() {
        return None;
    }
    let sample = words.iter().any(|word| word == "--sample");
    let what = if Places::of_process().pipelines().contains_key(typed) {
        let run = suggest::run_pipeline(typed, sample);
        format!("`{typed}` is a pipeline:\n  {run}")
    } else {
        // A word close to a command is a mistyped command: no list of sources is read for it.
        if format_cli_error(&command, args, &error).2.contains("tip: ") {
            return None;
        }
        let claim = match find(typed, &crate::commands::project_dir::here()) {
            Known::Source => format!("`{typed}` is a source."),
            Known::Unsure => format!("If `{typed}` is a source:"),
            Known::Not => return None,
        };
        format!("{claim}\n{}", suggest::source_steps(typed, typed))
    };
    let message = format!("unrecognized subcommand '{typed}'\n{what}");
    if words.iter().any(|word| word == "--json") {
        eprintln!(
            "{}",
            serde_json::json!({
                "error": "usage",
                "message": message,
                "help": [],
                "help_command": suggest::help(),
            })
        );
    } else {
        eprintln!("{}", view::refusal(&format!("error: {message}")));
    }
    Some(ExitCode::from(EXIT_USAGE))
}

#[cfg(feature = "http")]
fn listed(name: &str) -> Known {
    let (send, answer) = std::sync::mpsc::channel();
    // A thread of its own: a name that does not resolve is waited for no longer than the rest.
    std::thread::spawn(move || {
        let _ = send.send(index_within(WAIT));
    });
    match answer.recv_timeout(WAIT) {
        Ok(Some(index)) if index.knows(name) => Known::Source,
        Ok(Some(_)) => Known::Not,
        Ok(None) | Err(_) => Known::Unsure,
    }
}

/// The published index, or `None` when it is not read within `time`.
#[cfg(feature = "http")]
fn index_within(time: std::time::Duration) -> Option<source_index::Index> {
    use super::source_pull;
    let environment = std::env::var(source_pull::SOURCES_URL).ok();
    let base = source_pull::base_url(environment.as_deref());
    let custom = environment
        .as_deref()
        .is_some_and(|value| !value.trim().is_empty());
    source_pull::index(&base, &|url, limit| {
        source_pull::download_within(url, limit, custom, time)
    })
    .ok()
    .map(|(index, _)| index)
}

/// Without the client that downloads, the sources at hand are all there are.
#[cfg(not(feature = "http"))]
fn listed(_name: &str) -> Known {
    Known::Not
}
