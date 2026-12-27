//! The keys a person gives while a manifest is drafted, so that the API is read in the same run:
//! typed without being shown and written to the `.env` of the project, or put there by the person.
use super::super::{
    Files, install,
    interactive::{Prompter, ask_with_attempts},
};
use crate::commands::project_dir;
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
        if let Some(why) = unfit(&file) {
            prompter.tell(&format!(
                "{variable} is not asked for, as {why}: set {variable} in the environment before the run."
            ));
            continue;
        }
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
                Ok(rights) => {
                    prompter.tell(&format!(
                        "{variable} is written to {shown}, which Git ignores."
                    ));
                    if let Some(line) = rights {
                        prompter.tell(&line);
                    }
                }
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

/// Ask for the value of each of `variables` and keep it in the memory of this process alone: a
/// source read with no Pipeline has no project whose `.env` would take it.
pub(super) fn ask_in_memory<'a>(
    variables: &[&'a str],
    prompter: &mut dyn Prompter,
) -> Vec<&'a str> {
    for variable in variables {
        prompter.explain(
            "The key is used by this command alone and written to no file. Without questions: set the variable in the environment or in `.env`.",
        );
        let typed = prompter.ask_hidden(&format!(
            "Key for {variable}, not shown as you type (Enter to skip):"
        ));
        if let Some(key) = typed.as_deref().map(str::trim)
            && !key.is_empty()
        {
            dotenv::given(variable, key);
        }
    }
    variables
        .iter()
        .copied()
        .filter(|variable| !EnvSecrets::is_set(&format!("env:{variable}")))
        .collect()
}

/// Why no key can be written to `file`: it, or the `.gitignore` beside it, is a link or no plain
/// file, or the latter cannot be read. Asked before the key is, so that none is typed in vain.
pub(in crate::commands) fn unfit(file: &Path) -> Option<String> {
    let ignore = file.with_file_name(".gitignore");
    for path in [file, ignore.as_path()] {
        match std::fs::symlink_metadata(path) {
            Ok(found) if !found.is_file() => {
                return Some(format!("{} is a link or no plain file", path.display()));
            }
            _ => {}
        }
    }
    match std::fs::read(&ignore) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            Some(format!("{} cannot be read", ignore.display()))
        }
        _ => None,
    }
}

/// Take the reading of `file` away from everyone but its owner, and say so when others had it.
#[cfg(unix)]
fn close_to_others(file: &Path, open: &std::fs::File) -> Option<String> {
    use std::os::unix::fs::PermissionsExt;
    if open.metadata().ok()?.permissions().mode() & 0o077 == 0 {
        return None;
    }
    let file = file.display();
    Some(
        match open.set_permissions(std::fs::Permissions::from_mode(0o600)) {
            Ok(()) => {
                format!("{file} could be read by others on this machine: its rights are now 600.")
            }
            // Only its owner changes the rights of a file.
            Err(_) => format!(
                "{file} can be read by others on this machine: ask its owner to set its rights to 600."
            ),
        },
    )
}

#[cfg(not(unix))]
fn close_to_others(_: &Path, _: &std::fs::File) -> Option<String> {
    None
}

/// Add `variable=key` to the `.env` of the project at `root`, which only its owner reads and Git
/// ignores from before the key is in it. The answer is what was done to the rights of a file that
/// others could read.
pub(in crate::commands) fn keep(
    root: &Path,
    variable: &str,
    key: &str,
) -> Result<Option<String>, String> {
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
    // The folder of one's own, named by its `config` folder or by the one that holds its `.env`.
    let own = project_dir::is_own(root)
        || project_dir::own().is_some_and(|own| dotenv::file_of(&own) == file);
    if own {
        project_dir::make_own().map_err(failed)?;
    }
    std::fs::create_dir_all(root).map_err(failed)?;
    if let Some(folder) = file
        .parent()
        .filter(|folder| !folder.as_os_str().is_empty())
    {
        std::fs::create_dir_all(folder).map_err(failed)?;
    }
    // Written whole, and never over a file that could not be read.
    let ignore = file.with_file_name(".gitignore");
    let held = match std::fs::read(&ignore) {
        Ok(held) => held,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(_) => return Err(format!("{} cannot be read.", ignore.display())),
    };
    let lines = install::with_lines(&held, &[dotenv::FILE.to_owned()]);
    // The folder of one's own is no repository: nothing there is ignored by Git.
    if lines != held && !own {
        install::publish(
            ignore.parent().unwrap_or(root),
            &Files::from([(".gitignore".into(), lines)]),
        )
        .map_err(|_| format!("{} could not be written.", ignore.display()))?;
    }
    let mut options = std::fs::OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut open = options.open(&file).map_err(failed)?;
    let rights = close_to_others(&file, &open);
    let before = std::fs::read(&file).map_err(failed)?;
    let start = if before.is_empty() || before.ends_with(b"\n") {
        ""
    } else {
        "\n"
    };
    writeln!(open, "{start}{variable}={value}").map_err(failed)?;
    Ok(rights)
}

#[cfg(test)]
#[path = "../../../../tests/unit/commands/pipeline/create/credentials/tests.rs"]
mod tests;
