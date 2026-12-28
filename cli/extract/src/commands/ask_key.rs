//! A key that is missing is asked for where a person is at the terminal: typed without being
//! shown, used by this command, and written to a `.env` only when the person says so. No key is
//! printed, logged or given in an argument.
use std::io::IsTerminal;
use std::path::Path;

use clyote_core::product::env;
use clyote_core::secrets::dotenv;
use clyote_runtime::needed_secrets::{self, NamedSecret};
use clyote_runtime::view;
use serde_json::Value;

use super::pipeline::create::credentials;
use super::pipeline::interactive::{Prompter, Terminal};
use super::project_dir;

/// Words of a command line after which nothing is asked.
const NO_QUESTION: [&str; 4] = ["--yes", "--json", "--quiet", "-q"];

/// Whether a question may be asked: a person at the terminal of standard input and standard error
/// who asked for no other kind of answer, and no job.
pub(crate) fn may_question() -> bool {
    std::io::stdin().is_terminal()
        && std::io::stderr().is_terminal()
        && view::person_attends()
        && !std::env::args_os()
            .take_while(|word| word != "--")
            .any(|word| {
                word.to_str()
                    .is_some_and(|word| NO_QUESTION.contains(&word))
            })
        && std::env::var_os("CI").is_none_or(|value| value.is_empty())
}

/// Whether a key may be asked for: [`may_question`], with no server around the command.
pub(crate) fn allowed() -> bool {
    let set = |name: &str| std::env::var_os(name).is_some_and(|value| !value.is_empty());
    // A key that is typed must not be shown, which only a Unix terminal is asked to do here.
    cfg!(unix)
        && may_question()
        && std::env::var_os(env::QUIET).is_none_or(|value| value.to_str() != Some("1"))
        && !set(env::DOTENV_NAMES)
}

/// Who a key is for, by the field that names it.
pub(crate) struct Owners {
    source: String,
    destination: String,
}

impl Owners {
    /// The names a Pipeline document gives its two sides.
    pub(crate) fn of(document: &Value) -> Self {
        let block = |side: &str| {
            document.get(side).or_else(|| {
                document
                    .get("extract")
                    .and_then(|extract| extract.get(side))
            })
        };
        Self {
            source: name_in(block("source"), "The source"),
            destination: name_in(block("destination"), "The destination"),
        }
    }

    /// The source alone, as a source block names it.
    pub(crate) fn of_source(block: &Value) -> Self {
        Self {
            source: name_in(Some(block), "The source"),
            destination: "The destination".to_owned(),
        }
    }

    fn of_place(&self, place: &str) -> &str {
        if place.ends_with("of the source") {
            &self.source
        } else if place.contains("of the destination") {
            &self.destination
        } else {
            "The pipeline"
        }
    }
}

/// The name of the manifest of `block`, without where it comes from and its version.
fn name_in(block: Option<&Value>, otherwise: &str) -> String {
    block
        .and_then(|block| block.get("manifest"))
        .and_then(Value::as_str)
        .map(|manifest| {
            let id = manifest.rsplit_once(':').map_or(manifest, |(_, id)| id);
            id.split_once('@').map_or(id, |(id, _)| id).to_owned()
        })
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| otherwise.to_owned())
}

/// Ask for each of `needed` that has no value, where a question may be asked. What is not given is
/// refused by the command as without a person.
pub(crate) fn for_needed(needed: &[NamedSecret], owners: &Owners) {
    if !allowed() {
        return;
    }
    let mut wanted: Vec<(&str, &str)> = Vec::new();
    for secret in needed_secrets::absent(needed) {
        let Some(name) = secret.reference.strip_prefix("env:") else {
            continue;
        };
        let name = name.split_once('@').map_or(name, |(name, _)| name);
        // One that is set and empty wins over what is typed: the refusal says so.
        if std::env::var_os(name).is_none() && !wanted.iter().any(|(held, _)| *held == name) {
            wanted.push((name, owners.of_place(&secret.place)));
        }
    }
    // What was found in `.env` is said before the questions.
    clyote_runtime::dotenv_note::say();
    for (variable, owner) in wanted {
        one(owner, variable, &mut Terminal);
    }
}

/// Ask for the value of `variable`, a key of `owner`, and offer to keep it in the `.env` the
/// command reads. `true` when it was saved there; without a yes this command alone has it.
pub(in crate::commands) fn one(owner: &str, variable: &str, prompter: &mut dyn Prompter) -> bool {
    one_into(dotenv::writes_to().as_deref(), owner, variable, prompter)
}

/// [`one`] with the folder whose `.env` takes the key; `None` where no file is read.
fn one_into(
    folder: Option<&Path>,
    owner: &str,
    variable: &str,
    prompter: &mut dyn Prompter,
) -> bool {
    prompter.tell(&format!("{owner} needs a key: {variable}"));
    prompter.explain(
        "The key is used by this command. It is written to a `.env` only on a yes to the next question, and to no other file. Enter goes on without it.",
    );
    let typed = prompter.ask_hidden("Paste it here (it is not shown):");
    let Some(key) = typed
        .as_deref()
        .map(str::trim)
        .filter(|key| !key.is_empty())
    else {
        return false;
    };
    dotenv::given(variable, key);
    let Some(folder) = folder else {
        return false;
    };
    let file = folder.join(dotenv::FILE);
    if let Some(why) = credentials::unfit(&file) {
        prompter.tell(&format!("It is not saved, as {why}."));
        return false;
    }
    let shown = project_dir::shown(&file);
    let answer = prompter.ask(&format!("Save it in {shown} for next time? [y/N]"));
    // Stepped back: the key is asked again, and this question after it.
    if prompter.abandoned() {
        dotenv::forget(variable);
        return false;
    }
    if !answer
        .is_some_and(|answer| matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes"))
    {
        return false;
    }
    match credentials::keep(folder, variable, key) {
        Ok(rights) => {
            prompter.tell(&format!("Saved in {shown}."));
            if let Some(line) = rights {
                prompter.tell(&line);
            }
            true
        }
        Err(message) => {
            prompter.tell(&message);
            false
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commands/ask_key.rs"]
mod tests;
