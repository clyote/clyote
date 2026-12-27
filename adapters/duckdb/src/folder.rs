//! A relative database `path` is read from the Pipeline's folder, as the directory of a `local`
//! destination is. A database that is found in the current folder instead is named before anything
//! is read or written. A `path` from the home directory is written out in full.
use std::borrow::Cow;
use std::path::{Component, Path, PathBuf};

use crate::valid_local_database_path;

/// The code of a relative path whose database is in the current folder and not in the Pipeline's.
pub(crate) const ELSEWHERE: &str = "CLY-DUCKDB-PATH-ELSEWHERE";

/// The registry's summary of [`ELSEWHERE`], for when no more messages with paths are kept.
const ELSEWHERE_SUMMARY: &str = "A relative DuckDB path is read from the Pipeline's folder. No file is there, and one is at that path of the current folder.";

/// Whether `path` starts at the home directory: `~` alone, or before a separator. `~data` is a
/// name in the folder, as any other.
fn starts_at_home(path: &str) -> bool {
    path.strip_prefix('~').is_some_and(|rest| {
        rest.is_empty() || rest.starts_with('/') || (cfg!(windows) && rest.starts_with('\\'))
    })
}

/// `path` with a leading `~` or `~/` written as the home directory, as DuckDB reads it. Everything
/// that looks at the file, not only DuckDB, then sees the one DuckDB writes.
pub(crate) fn from_home(path: &str) -> Cow<'_, str> {
    let variable = if cfg!(windows) { "USERPROFILE" } else { "HOME" };
    in_home(std::env::var(variable).ok().as_deref(), path)
}

/// [`from_home`] with the home directory named.
fn in_home<'a>(home: Option<&str>, path: &'a str) -> Cow<'a, str> {
    match (path.strip_prefix('~'), home) {
        (Some(rest), Some(home)) if !home.is_empty() && starts_at_home(path) => {
            Cow::Owned(format!("{home}{rest}"))
        }
        _ => Cow::Borrowed(path),
    }
}

/// What `path` names when it is relative, read from `folder`, or starts at the home directory.
/// `None` when there is nothing to bind: an absolute path, or one that is refused anyway.
///
/// # Errors
/// The message of [`ELSEWHERE`] when `folder` holds no file at `path` and the current folder does.
pub(crate) fn from_folder(folder: &Path, path: &str) -> Result<Option<String>, &'static str> {
    from_folders(folder, Path::new("."), path)
}

/// [`from_folder`] with the current folder named.
fn from_folders(folder: &Path, current: &Path, path: &str) -> Result<Option<String>, &'static str> {
    if !valid_local_database_path(path) {
        return Ok(None);
    }
    if starts_at_home(path) {
        return Ok(match from_home(path) {
            Cow::Owned(path) => Some(path),
            Cow::Borrowed(_) => None,
        });
    }
    let written = Path::new(path);
    if matches!(
        written.components().next(),
        None | Some(Component::RootDir | Component::Prefix(_))
    ) {
        return Ok(None);
    }
    let written = written.strip_prefix(".").unwrap_or(written);
    let folder = if folder.as_os_str().is_empty() {
        Path::new(".")
    } else {
        folder
    };
    let absolute = |path: PathBuf| std::path::absolute(path).ok();
    let Some(bound) = absolute(folder.to_path_buf()).map(|folder| folder.join(written)) else {
        return Ok(None);
    };
    if !bound.exists()
        && let Some(left) = absolute(current.join(written))
        && left.is_file()
    {
        return Err(clyote_core::dynamic_message(
            format!(
                "A relative DuckDB path is read from the Pipeline's folder. No file is at {}, and {} exists: move it there, or write its absolute path.",
                bound.display(),
                left.display()
            ),
            ELSEWHERE_SUMMARY,
        ));
    }
    Ok(bound.to_str().map(str::to_owned))
}

#[cfg(test)]
#[path = "../tests/unit/folder/tests.rs"]
mod tests;
