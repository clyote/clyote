//! The `.env` a key is written to, when the person says so (`ask_key`): kept out of Git, closed
//! to others, and never a link.
use super::super::{Files, install};
use crate::commands::project_dir;
use clyote_core::secrets::dotenv;
use std::io::Write;
use std::path::Path;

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

/// Open `file` to add to it, only when it is a file and no link, and only its owner reads it from
/// before anything is written: the answer says when its rights had to be changed.
fn open_private(file: &Path) -> Result<(std::fs::File, Option<String>), String> {
    let shown = file.display();
    let refused = |why: &str| format!("Nothing was written: {shown} {why}.");
    let mut options = std::fs::OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let open = options
        .open(file)
        .map_err(|_| format!("{shown} could not be written."))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let held = open
            .metadata()
            .map_err(|_| refused("cannot be looked at"))?;
        // What was opened is the file of this name itself, and not what a link points at.
        let named = std::fs::symlink_metadata(file).map_err(|_| refused("cannot be looked at"))?;
        if !named.is_file() || (named.dev(), named.ino()) != (held.dev(), held.ino()) {
            return Err(refused("is a link or no file"));
        }
        if held.permissions().mode() & 0o077 != 0 {
            open.set_permissions(std::fs::Permissions::from_mode(0o600))
                .map_err(|_| {
                    refused(
                        "can be read by others on this machine, and only its owner can change that",
                    )
                })?;
            let changed =
                format!("{shown} could be read by others on this machine: its rights are now 600.");
            return Ok((open, Some(changed)));
        }
    }
    Ok((open, None))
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
    let (mut open, rights) = open_private(&file)?;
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
