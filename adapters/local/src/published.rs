//! The readable folders of a local destination, `layout: flat_parts`: the committed objects are
//! copied to plain files any tool reads,
//!
//! ```text
//! <base>/[<prefix>/]data/<folder>/<table>/[dt=YYYY-MM-DD/]part-<number>.<extension>
//! ```
//!
//! `<base>` is the `path` of the destination, or, for a destination without one, the root that
//! also holds its `control/` folder. The names, the publication record and what is removed are
//! those of a bucket ([`clyote_object_store::flat_parts`]); this module is the port over files.
//!
//! A file is written to an fsynced temporary file in its own folder and hard-linked into place,
//! so a reader sees a whole file or none of it, and a name that exists is never replaced. A
//! temporary file a crash left behind (`.clyote-file-*`) is removed by a later listing.
//!
//! Each stream folder holds `.owner.json`, which names the pipeline and stream that write there
//! ([`claim_data_folders`]): two pipelines that keep their control state apart meet only here.
use crate::LocalObjectStore;
use crate::durable::{
    self, create_dir_all_durable, remove_quietly, require_inside_home, step, sync_dir,
};
use crate::file_sink::{TEMPORARY_PREFIX, link, open_temporary, stage};
use chrono::{DateTime, Utc};
use clyote_core::commit::{CommitError, MAX_OBJECT_BYTES, ObjectRef, StagedListing};
use clyote_core::file_download::FileSinkError;
use clyote_core::raw_names::RawFolderClaim;
use clyote_object_store::flat_parts::{Area, PublishedObjectPort, published_prefix};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// The file of a stream folder that names its pipeline and stream.
const OWNER_FILE: &str = ".owner.json";
/// The prefix of a day's folder, removed once its last file is gone.
const DAY_FOLDER: &str = "dt=";
/// A temporary file this old is a crash's leftover: no write lasts as long.
const LEFTOVER_AGE: Duration = Duration::from_secs(3600);
/// A local file has no incarnations: every published file has this one.
const GENERATION: u64 = 1;

/// The committed objects of a local store and the folder they are copied to.
pub struct LocalPublished {
    store: LocalObjectStore,
    base: PathBuf,
}

impl LocalPublished {
    /// The publication of the store at `path`, into `base`.
    ///
    /// # Errors
    /// As [`LocalObjectStore::new`].
    pub fn open(path: &Path, base: &Path) -> Result<Self, CommitError> {
        Ok(Self {
            store: LocalObjectStore::new(path.to_path_buf())?,
            base: base.to_path_buf(),
        })
    }

    /// The file of the published name `name`, which never leaves the base.
    fn file(&self, name: &str) -> Result<PathBuf, CommitError> {
        let plain = name
            .split('/')
            .all(|segment| !matches!(segment, "" | "." | ".."));
        if !plain {
            return Err(CommitError::StoreFailure);
        }
        Ok(self.base.join(name))
    }

    /// Write `bytes` at `name` unless something is there. `false` when something is.
    fn create(&self, name: &str, bytes: &[u8]) -> Result<bool, CommitError> {
        write_create_only(&self.file(name)?, bytes)
    }
}

fn failure(_: io::Error) -> CommitError {
    CommitError::StoreFailure
}

/// Create `target` with `bytes`, whole or not at all, never replacing what is there.
pub(crate) fn write_create_only(target: &Path, bytes: &[u8]) -> Result<bool, CommitError> {
    let directory = target.parent().ok_or(CommitError::StoreFailure)?;
    require_inside_home(directory).map_err(failure)?;
    create_dir_all_durable(directory).map_err(failure)?;
    let (temporary, file) = open_temporary(directory).map_err(|_| CommitError::StoreFailure)?;
    let linked = stage(file, &mut &bytes[..]).and_then(|()| link(&temporary, target, directory));
    remove_quietly(&temporary, step::FILE_TEMP_REMOVE);
    match linked {
        Ok(()) => Ok(true),
        Err(FileSinkError::Exists) => Ok(false),
        Err(_) => Err(CommitError::StoreFailure),
    }
}

/// The metadata of the regular file at `path`; `None` when nothing is there. A link, a folder or
/// anything else is not a published file.
fn published_file(path: &Path) -> Result<Option<fs::Metadata>, CommitError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(Some(metadata)),
        Ok(_) => Err(CommitError::StoreFailure),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(CommitError::StoreFailure),
    }
}

/// Add the files below `folder`, whose published name is `name` (empty or ending in `/`), that
/// start with `prefix`.
fn walk(
    folder: &Path,
    name: &str,
    prefix: &str,
    max_objects: usize,
    found: &mut Vec<StagedListing>,
) -> Result<(), CommitError> {
    let entries = match fs::read_dir(folder) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err(CommitError::StoreFailure),
    };
    for entry in entries {
        let entry = entry.map_err(failure)?;
        // A name that is not UTF-8 is not one Clyote wrote.
        let Ok(file_name) = entry.file_name().into_string() else {
            continue;
        };
        let kind = entry.file_type().map_err(failure)?;
        let published = format!("{name}{file_name}");
        if kind.is_dir() {
            walk(
                &entry.path(),
                &format!("{published}/"),
                prefix,
                max_objects,
                found,
            )?;
        } else if kind.is_file() {
            // Gone since the folder was read: a temporary name, or a file being replaced.
            let Ok(metadata) = entry.metadata() else {
                continue;
            };
            let modified = metadata.modified().map_err(failure)?;
            if file_name.starts_with(TEMPORARY_PREFIX) {
                let old = SystemTime::now()
                    .duration_since(modified)
                    .is_ok_and(|age| age > LEFTOVER_AGE);
                if old {
                    remove_quietly(&entry.path(), step::LEFTOVER_REMOVE);
                }
                continue;
            }
            if !published.starts_with(prefix) {
                continue;
            }
            if found.len() >= max_objects {
                return Err(CommitError::StagingLimitExceeded);
            }
            found.push(StagedListing {
                path: published,
                generation: GENERATION,
                updated_at: DateTime::<Utc>::from(modified),
                bytes: metadata.len(),
            });
        }
    }
    Ok(())
}

impl PublishedObjectPort for LocalPublished {
    fn copy_create_only(
        &mut self,
        source: &ObjectRef,
        name: &str,
        _timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        // The exact committed incarnation, checked against its digest.
        let bytes = self
            .store
            .read_exact_output(source, MAX_OBJECT_BYTES, true)?;
        Ok(self.create(name, &bytes)?.then_some(GENERATION))
    }

    fn holds_exactly(
        &mut self,
        name: &str,
        bytes: u64,
        sha256: &str,
        _timeout: Duration,
    ) -> Result<bool, CommitError> {
        let path = self.file(name)?;
        match published_file(&path)? {
            Some(metadata) if metadata.len() == bytes => {}
            _ => return Ok(false),
        }
        let mut file = File::open(&path).map_err(failure)?;
        let mut digest = clyote_core::digest::BodyDigest::new();
        let mut block = vec![0_u8; 64 * 1024];
        loop {
            let read = file.read(&mut block).map_err(failure)?;
            if read == 0 {
                break;
            }
            digest.update(&block[..read]);
        }
        Ok(digest.finalize_hex() == sha256)
    }

    fn list_published(
        &mut self,
        prefix: &str,
        max_objects: usize,
        _timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        // The folder the prefix names, or the one its last, partial segment lies in.
        let folder = prefix.rfind('/').map_or("", |at| &prefix[..=at]);
        let directory = match folder.trim_end_matches('/') {
            "" => self.base.clone(),
            named => self.file(named)?,
        };
        let mut found = Vec::new();
        walk(&directory, folder, prefix, max_objects, &mut found)?;
        found.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(found)
    }

    fn delete_published(
        &mut self,
        name: &str,
        _generation: u64,
        _timeout: Duration,
    ) -> Result<bool, CommitError> {
        let path = self.file(name)?;
        if !durable::remove_if_present(&path).map_err(failure)? {
            return Ok(false);
        }
        let Some(folder) = path.parent() else {
            return Ok(true);
        };
        sync_dir(folder).map_err(failure)?;
        let day = folder
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with(DAY_FOLDER));
        // Only an empty folder goes; one that still holds a file stays as it is.
        if day && fs::remove_dir(folder).is_ok() {
            folder.parent().map_or(Ok(()), sync_dir).map_err(failure)?;
        }
        Ok(true)
    }

    fn read_published(
        &mut self,
        name: &str,
        _generation: u64,
        max_bytes: usize,
        _timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        let path = self.file(name)?;
        let Some(metadata) = published_file(&path)? else {
            return Ok(None);
        };
        if metadata.len() > max_bytes as u64 {
            return Err(CommitError::StoreFailure);
        }
        fs::read(&path).map(Some).map_err(failure)
    }

    fn put_create_only(
        &mut self,
        name: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        if self.create(name, &bytes)? {
            return Ok(GENERATION);
        }
        let sha256 = clyote_core::digest::sha256_hex(&bytes);
        if self.holds_exactly(name, bytes.len() as u64, &sha256, timeout)? {
            Ok(GENERATION)
        } else {
            Err(CommitError::ConcurrentModification)
        }
    }
}

/// Claim, before the run writes, the folder below `base` of each `(stream key, raw name)` that
/// `pipeline_id` writes under `raw_path`.
///
/// # Errors
/// [`RawFolderClaim::Owned`] for a folder another pipeline or stream writes in,
/// [`RawFolderClaim::LetterCase`] for one that differs from a folder already there only in letter
/// case, which macOS and Windows would make one, and [`RawFolderClaim::Unavailable`] when the
/// folder cannot be read or written.
pub fn claim_data_folders(
    base: &Path,
    prefix: &str,
    pipeline_id: &str,
    raw_path: &str,
    names: &BTreeMap<String, String>,
) -> Result<(), RawFolderClaim> {
    let unavailable = |_| RawFolderClaim::Unavailable;
    // `data/<step>/<name>/` may itself be a table published before steps had folders.
    if clyote_core::raw_names::split_step(raw_path).is_some() {
        let folder = published_prefix(prefix, Area::Data, raw_path, "_");
        let folder = base.join(folder);
        let marker = folder.parent().map(|parent| parent.join(OWNER_FILE));
        if let Some(Ok(bytes)) = marker.map(fs::read) {
            let owner: Value =
                serde_json::from_slice(&bytes).map_err(|_| RawFolderClaim::Unavailable)?;
            let text = |key: &str| {
                owner
                    .get(key)
                    .and_then(Value::as_str)
                    .unwrap_or("?")
                    .to_owned()
            };
            return Err(RawFolderClaim::Owned {
                folder: raw_path.to_owned(),
                owner_pipeline: text("pipeline_id"),
                owner_stream: text("stream"),
            });
        }
    }
    for (stream, raw_name) in names {
        let claimed = published_prefix(prefix, Area::Data, raw_path, raw_name);
        let claimed = claimed.trim_end_matches('/');
        let folder = base.join(claimed);
        // The two folders that carry names of a person or an API: the raw path's and the stream's.
        for named in [folder.parent(), Some(folder.as_path())]
            .into_iter()
            .flatten()
        {
            if let Some(existing) = other_case_of(named).map_err(unavailable)? {
                return Err(RawFolderClaim::LetterCase {
                    folder: format!("{raw_path}/{raw_name}"),
                    existing,
                });
            }
        }
        let mine = json!({"pipeline_id": pipeline_id, "stream": stream});
        let bytes = serde_json::to_vec(&mine).map_err(|_| RawFolderClaim::Unavailable)?;
        let marker = folder.join(OWNER_FILE);
        if write_create_only(&marker, &bytes).map_err(|_| RawFolderClaim::Unavailable)? {
            continue;
        }
        let owner: Value = serde_json::from_slice(&fs::read(&marker).map_err(unavailable)?)
            .map_err(|_| RawFolderClaim::Unavailable)?;
        if owner != mine {
            let text = |key: &str| {
                owner
                    .get(key)
                    .and_then(Value::as_str)
                    .unwrap_or("?")
                    .to_owned()
            };
            return Err(RawFolderClaim::Owned {
                folder: format!("{raw_path}/{raw_name}"),
                owner_pipeline: text("pipeline_id"),
                owner_stream: text("stream"),
            });
        }
    }
    Ok(())
}

/// The name of a folder beside `folder` that differs from it only in letter case.
fn other_case_of(folder: &Path) -> io::Result<Option<String>> {
    let (Some(parent), Some(wanted)) = (
        folder.parent(),
        folder.file_name().and_then(|name| name.to_str()),
    ) else {
        return Ok(None);
    };
    let entries = match fs::read_dir(parent) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    for entry in entries {
        if let Ok(name) = entry?.file_name().into_string()
            && name != wanted
            && name.eq_ignore_ascii_case(wanted)
        {
            return Ok(Some(name));
        }
    }
    Ok(None)
}

#[cfg(test)]
#[path = "../tests/unit/published/tests.rs"]
mod tests;
