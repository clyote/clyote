//! The published versions of the configuration: the files of one version, their digest and what a
//! store that keeps versions does. Where the versions are is named by
//! `clyote_runtime::config_location`.
use std::collections::BTreeMap;

use crate::{official, settings};

/// The files of one version, by their path below the project: `pipelines/…`, `manifests/…`,
/// [`settings::FILE`], published with them when the project has one, and [`official::LOCK_FILE`],
/// published with the published manifests it pins.
pub type Files = BTreeMap<String, Vec<u8>>;

/// The largest file of a version.
pub const MAX_FILE_BYTES: usize = 4 * 1024 * 1024;
/// The largest version, all its files together.
pub const MAX_TOTAL_BYTES: usize = 16 * 1024 * 1024;
/// The most files a version holds.
pub const MAX_FILES: usize = 1000;
/// The longest path of a file of a version, in bytes.
const MAX_PATH_BYTES: usize = 512;

/// Whether a version may hold a file at `path`: [`settings::FILE`], [`official::LOCK_FILE`], or a
/// file below `pipelines/` or `manifests/` with no hidden part. A reader writes no other path, whatever a store holds.
#[must_use]
pub fn is_version_path(path: &str) -> bool {
    if path == settings::FILE || path == official::LOCK_FILE {
        return true;
    }
    if path.len() > MAX_PATH_BYTES || path.contains(['\\', ':']) {
        return false;
    }
    let mut parts = path.split('/');
    let top = parts.next().unwrap_or_default();
    let mut below = 0_usize;
    for part in parts {
        if part.is_empty() || part.starts_with('.') || part.chars().any(char::is_control) {
            return false;
        }
        below += 1;
    }
    (top == "pipelines" || top == "manifests") && below > 0
}

/// The digest of a version: the SHA-256 over every path and the SHA-256 of its content, in the
/// order of the paths.
#[must_use]
pub fn digest(files: &Files) -> String {
    let mut text = String::new();
    for (path, content) in files {
        text.push_str(path);
        text.push('\0');
        text.push_str(&crate::digest::sha256_hex(content));
        text.push('\n');
    }
    crate::digest::sha256_hex(text)
}

/// Whether the files are within the bounds of a version and have paths one may hold.
#[must_use]
pub fn within_bounds(files: &Files) -> bool {
    files.len() <= MAX_FILES
        && files
            .iter()
            .all(|(path, content)| is_version_path(path) && content.len() <= MAX_FILE_BYTES)
        && files.values().map(Vec::len).sum::<usize>() <= MAX_TOTAL_BYTES
}

/// One published version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Version {
    pub number: u64,
    /// The time it was published, as `2026-12-24T10:00:00Z`.
    pub published_at: String,
    /// [`digest`] of its files.
    pub digest: String,
    /// Whether it is the one a run reads.
    pub current: bool,
}

/// A version with its files.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Publication {
    pub version: Version,
    pub files: Files,
}

/// What a publication did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The version is now the current one.
    Current(Version),
    /// It already was: nothing was written.
    Unchanged(Version),
}

/// Why a store of versions did not do what was asked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreError {
    /// Nothing was ever published there.
    NotPublished,
    NoSuchVersion(u64),
    /// Another publication got in between; the current version is now this one.
    Moved {
        current: u64,
    },
    /// The store was not reached, or refused. Nothing was changed.
    Unavailable(String),
    /// A publication was sent and no answer says whether it was made.
    Unknown(String),
    /// What the store holds is not what was published.
    Damaged(&'static str),
}

/// A store that keeps versions of the configuration. A version is whole or absent and never
/// changes.
pub trait ConfigStore {
    /// Every version, in the order of their numbers; empty when nothing was published.
    ///
    /// # Errors
    /// The store was not read.
    fn versions(&mut self) -> Result<Vec<Version>, StoreError>;

    /// The files of version `number`, or of the current one, all of one version.
    ///
    /// # Errors
    /// Nothing is published, there is no such version, or the store was not read.
    fn read(&mut self, number: Option<u64>) -> Result<Publication, StoreError>;

    /// Makes `files` a new version and the current one. `expected` is the current version the
    /// publisher saw, `None` when there was none: another one since refuses the publication.
    /// Files that are already the current version are not written again.
    ///
    /// # Errors
    /// Another publication got in between, or the store was not written.
    fn publish(&mut self, expected: Option<u64>, files: &Files) -> Result<Outcome, StoreError>;

    /// Makes an older version the current one again, with the rule of
    /// [`publish`](Self::publish).
    ///
    /// # Errors
    /// There is no such version, another publication got in between, or the store was not
    /// written.
    fn make_current(&mut self, expected: Option<u64>, number: u64) -> Result<Outcome, StoreError>;

    /// The objects outside the published versions that hold a Pipeline of `files` and that a run
    /// still reads when it names one by its full address.
    fn also_named(&mut self, _files: &Files) -> Vec<String> {
        Vec::new()
    }
}

#[cfg(test)]
#[path = "../tests/unit/config_versions/tests.rs"]
mod tests;
