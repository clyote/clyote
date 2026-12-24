//! A relative database `path` is read from the Pipeline's folder, as the directory of a `local`
//! destination is. Releases before 0.3.2 read it from the current folder, so a database made that
//! way is named before anything is read or written.
use std::path::{Component, Path, PathBuf};

use crate::valid_local_database_path;

/// The code of a relative path whose database is in the current folder and not in the Pipeline's.
pub(crate) const ELSEWHERE: &str = "CLY-DUCKDB-PATH-ELSEWHERE";

/// The registry's summary of [`ELSEWHERE`], for when no more messages with paths are kept.
const ELSEWHERE_SUMMARY: &str = "A relative DuckDB path is read from the Pipeline's folder. No file is there, and one is at that path of the current folder.";

/// What the relative `path` names, read from `folder`. `None` when there is nothing to bind: an
/// absolute path, one DuckDB reads from the home directory, or one that is refused anyway.
///
/// # Errors
/// The message of [`ELSEWHERE`] when `folder` holds no file at `path` and the current folder does.
pub(crate) fn from_folder(folder: &Path, path: &str) -> Result<Option<String>, &'static str> {
    from_folders(folder, Path::new("."), path)
}

/// [`from_folder`] with the current folder named.
fn from_folders(folder: &Path, current: &Path, path: &str) -> Result<Option<String>, &'static str> {
    if !valid_local_database_path(path) || path.starts_with('~') {
        return Ok(None);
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
