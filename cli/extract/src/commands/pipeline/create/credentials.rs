//! The keys a person gives while a manifest is drafted, so that the API is read in the same run:
//! typed without being shown and written to the `.env` of the project, or put there by the person.
use super::super::{
    install,
    interactive::{Prompter, ask_with_attempts},
};
use clyote_core::secrets::{EnvSecrets, dotenv};
use std::io::Write;
use std::path::Path;

/// Ask for the value of each of `variables`; those still without one are returned.
pub(super) fn ask<'a>(
    root: &Path,
    variables: &[&'a str],
    prompter: &mut dyn Prompter,
) -> Vec<&'a str> {
    let file = dotenv::file_of(root);
    let shown = file.display();
    let is_set = |variable: &str| {
        dotenv::reread();
        EnvSecrets::is_set(&format!("env:{variable}"))
    };
    for variable in variables {
        prompter.explain(&format!(
            "The API is read once with the key, to find its records and columns. The key is written to {shown}, which Git ignores, and to no other file."
        ));
        let typed = prompter.ask_hidden(&format!(
            "Key for {variable}, not shown as you type (Enter to put it in {shown} yourself):"
        ));
        if let Some(key) = typed.as_deref().map(str::trim)
            && !key.is_empty()
        {
            match keep(root, variable, key) {
                Ok(()) => prompter.tell(&format!(
                    "{variable} is written to {shown}, which Git ignores."
                )),
                Err(message) => prompter.tell(&message),
            }
            continue;
        }
        // Without it the manifest is written and the API is not read.
        let _ = ask_with_attempts(
            prompter,
            &format!("Put {variable}=... in {shown}, then press Enter (or type skip):"),
            "Add the line to the file with any editor and save it; `skip` goes on without reading the API.",
            "input ended before the question was answered",
            |answer| {
                if answer == "skip" || is_set(variable) {
                    Ok(())
                } else {
                    Err(format!("{variable} is not in {shown} yet"))
                }
            },
        );
    }
    variables
        .iter()
        .copied()
        .filter(|variable| !is_set(variable))
        .collect()
}

/// Add `variable=key` to the `.env` of the project at `root`, which only its owner reads and Git
/// ignores from before the key is in it.
fn keep(root: &Path, variable: &str, key: &str) -> Result<(), String> {
    let file = dotenv::file_of(root);
    let failed = |_| format!("{} could not be written.", file.display());
    // A quote at the start and a `#` after a space would be read as `.env` syntax.
    let plain = !key.starts_with(['"', '\'']) && !key.contains(" #") && !key.contains("\t#");
    let value = if plain && !key.contains([' ', '\t', '#']) {
        key.to_owned()
    } else if !key.contains('"') {
        format!("\"{key}\"")
    } else if !key.contains('\'') {
        format!("'{key}'")
    } else if plain {
        key.to_owned()
    } else {
        return Err(format!(
            "{variable} was not written, as {} cannot hold this value, which has both kinds of quote: set {variable} in the environment before the run.",
            file.display()
        ));
    };
    std::fs::create_dir_all(root).map_err(failed)?;
    if let Some(folder) = file
        .parent()
        .filter(|folder| !folder.as_os_str().is_empty())
    {
        std::fs::create_dir_all(folder).map_err(failed)?;
    }
    let ignore = file.with_file_name(".gitignore");
    let held = std::fs::read(&ignore).unwrap_or_default();
    let lines = install::with_lines(&held, &[dotenv::FILE.to_owned()]);
    if lines != held {
        std::fs::write(&ignore, lines).map_err(failed)?;
    }
    let mut options = std::fs::OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut open = options.open(&file).map_err(failed)?;
    let before = std::fs::read(&file).map_err(failed)?;
    let start = if before.is_empty() || before.ends_with(b"\n") {
        ""
    } else {
        "\n"
    };
    writeln!(open, "{start}{variable}={value}").map_err(failed)
}

#[cfg(test)]
#[path = "../../../../tests/unit/commands/pipeline/create/credentials/tests.rs"]
mod tests;
