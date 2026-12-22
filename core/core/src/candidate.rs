//! Documents that are checked before they are written. A command with `--plan` writes nothing, and a
//! command that refuses leaves nothing behind: what it would write is held in memory at the paths it
//! would have, and the loader reads it from there. A tool the command starts takes the held
//! documents on its standard input, so nothing is staged on disk.

use std::collections::BTreeMap;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};

static HELD: Mutex<BTreeMap<PathBuf, Vec<u8>>> = Mutex::new(BTreeMap::new());

fn held_documents() -> MutexGuard<'static, BTreeMap<PathBuf, Vec<u8>>> {
    HELD.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Keeps documents held until it is dropped.
#[must_use = "the documents are held until this value is dropped"]
pub struct Held(Vec<PathBuf>);

impl Drop for Held {
    fn drop(&mut self) {
        let mut documents = held_documents();
        for path in &self.0 {
            documents.remove(path);
        }
    }
}

/// Holds each document at its path, over a file that may be there.
pub fn hold(files: impl IntoIterator<Item = (PathBuf, Vec<u8>)>) -> Held {
    let files: Vec<(PathBuf, Vec<u8>)> = files
        .into_iter()
        .map(|(path, bytes)| (resolved(&path), bytes))
        .collect();
    let paths = files.iter().map(|(path, _)| path.clone()).collect();
    held_documents().extend(files);
    Held(paths)
}

/// The path a document is held under: absolute, with the links of the folders that exist resolved.
/// The folders that do not exist yet keep their names.
#[must_use]
pub fn resolved(path: &Path) -> PathBuf {
    let absolute = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    for ancestor in absolute.ancestors() {
        if let Ok(real) = std::fs::canonicalize(ancestor) {
            return match absolute.strip_prefix(ancestor) {
                Ok(rest) if !rest.as_os_str().is_empty() => real.join(rest),
                _ => real,
            };
        }
    }
    absolute
}

/// The document held at `path`.
#[must_use]
pub fn held(path: &Path) -> Option<Vec<u8>> {
    if held_documents().is_empty() {
        return None;
    }
    let path = resolved(path);
    held_documents().get(&path).cloned()
}

/// Whether a document is held in `folder` or below it.
#[must_use]
pub fn holds_below(folder: &Path) -> bool {
    if held_documents().is_empty() {
        return false;
    }
    let folder = resolved(folder);
    held_documents()
        .keys()
        .any(|path| path.starts_with(&folder))
}

/// The document held at `path`, or the file.
pub fn read(path: &Path) -> io::Result<Vec<u8>> {
    match held(path) {
        Some(bytes) => Ok(bytes),
        None => std::fs::read(path),
    }
}

/// The held documents as a child takes them, or `None` when nothing is held.
pub fn to_input() -> io::Result<Option<Vec<u8>>> {
    let documents = held_documents();
    if documents.is_empty() {
        return Ok(None);
    }
    let files: Vec<(&PathBuf, &Vec<u8>)> = documents.iter().collect();
    serde_json::to_vec(&files)
        .map(Some)
        .map_err(io::Error::other)
}

/// Holds the documents [`to_input`] wrote into `input`.
pub fn receive(input: impl Read) -> io::Result<Held> {
    let files: Vec<(PathBuf, Vec<u8>)> =
        serde_json::from_reader(input).map_err(io::Error::other)?;
    Ok(hold(files))
}

#[cfg(test)]
#[path = "../tests/unit/candidate/tests.rs"]
mod tests;
