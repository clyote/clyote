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
use clyote_core::commit::{
    CommitControlPort, CommitError, MAX_OBJECT_BYTES, ObjectRef, StagedListing, pointer_path,
};
use clyote_core::file_download::FileSinkError;
use clyote_core::raw_names::{RawFolderClaim, STAGE_TABLES};
use clyote_object_store::flat_parts::claim::{marked_at, owns_nothing};
use clyote_object_store::flat_parts::{Area, PublishedObjectPort, published_prefix};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// The folder of the tables below the folder a `local` destination writes in.
const DATA_DIRECTORY: &str = "data";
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
/// `pipeline_id` writes under `raw_path`. Nothing is written unless all of them are free, and
/// the markers this call wrote are given back, so that a caller refused elsewhere removes them.
///
/// `control` is the directory of the Pipeline's control records, when they are on this machine.
/// A marker whose Pipeline keeps its records in a directory that holds no commit is taken over.
///
/// # Errors
/// [`RawFolderClaim::Owned`] for a folder another pipeline or stream writes in,
/// [`RawFolderClaim::Nested`] for one above or below a table of another pipeline,
/// [`RawFolderClaim::LetterCase`] for one that differs from a folder already there only in letter
/// case, which macOS and Windows would make one, and [`RawFolderClaim::Unavailable`] when the
/// folder cannot be read or written.
pub fn claim_data_folders(
    base: &Path,
    prefix: &str,
    pipeline_id: &str,
    raw_path: &str,
    names: &BTreeMap<String, String>,
    control: Option<&Path>,
) -> Result<Vec<PathBuf>, RawFolderClaim> {
    let unavailable = |_| RawFolderClaim::Unavailable;
    let control = control
        .map(|root| crate::store_dir(root).display().to_string())
        .unwrap_or_default();
    let seen = generation_of(&control, pipeline_id);
    let mut new = Vec::new();
    for (stream, raw_name) in names {
        let claimed = published_prefix(prefix, Area::Data, raw_path, raw_name);
        let claimed = claimed.trim_end_matches('/');
        let folder = base.join(claimed);
        let name = format!("{raw_path}/{raw_name}");
        // The two folders that carry names of a person or an API: the raw path's and the stream's.
        for named in [folder.parent(), Some(folder.as_path())]
            .into_iter()
            .flatten()
        {
            if let Some(existing) = other_case_of(named).map_err(unavailable)? {
                return Err(RawFolderClaim::LetterCase {
                    folder: name,
                    existing,
                });
            }
        }
        for above in folder
            .ancestors()
            .skip(1)
            .take_while(|above| *above != base)
        {
            if let Some(owner) = owner_in(above)?
                && !owner.is_beside(pipeline_id)
            {
                return Err(owner.nested(&folder, above));
            }
        }
        let marker = folder.join(OWNER_FILE);
        match owner_in(&folder)? {
            Some(owner) if owner.pipeline == pipeline_id && owner.stream == *stream => {
                // A table that cannot be written stops the run before the source is read.
                if clyote_core::destinations::folder_reason(&folder).is_some() {
                    return Err(RawFolderClaim::Unavailable);
                }
                continue;
            }
            Some(owner) if owner.pipeline == pipeline_id || !owner.left() => {
                return Err(RawFolderClaim::Owned {
                    folder: name,
                    owner_pipeline: owner.pipeline,
                    owner_stream: owner.stream,
                });
            }
            // Its Pipeline committed nothing: the marker is written again below.
            Some(_) => {}
            // A table that is new here may not hold the tables of another. The folder of a
            // stage holds the tables of the stage.
            None if stream != STAGE_TABLES => {
                if let Some((below, owner)) = owner_below(&folder, pipeline_id)? {
                    return Err(owner.nested(&folder, &below));
                }
            }
            None => {}
        }
        new.push((marker, stream));
    }
    if !new.is_empty() && !raw_path.starts_with('/') {
        ignore_new_data(&base.join(prefix.trim_matches('/')).join(DATA_DIRECTORY))
            .map_err(unavailable)?;
    }
    let mut written = Vec::with_capacity(new.len());
    for (marker, stream) in new {
        let mine = json!({
            "pipeline_id": pipeline_id,
            "stream": stream,
            "control": control,
            "at": marked_at(),
            "seen": seen,
        });
        let bytes = serde_json::to_vec(&mine).map_err(|_| RawFolderClaim::Unavailable)?;
        // A marker that was left is replaced.
        match fs::remove_file(&marker) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => {
                return Err(RawFolderClaim::Unavailable);
            }
            _ => {}
        }
        if !write_create_only(&marker, &bytes).map_err(|_| RawFolderClaim::Unavailable)? {
            // Another run wrote it first: it is ours only when it says so.
            let folder = marker.parent().unwrap_or(base);
            let owner = owner_in(folder)?.ok_or(RawFolderClaim::Unavailable)?;
            if owner.pipeline != pipeline_id || owner.stream != *stream {
                give_back(&written);
                return Err(RawFolderClaim::Owned {
                    folder: folder.display().to_string(),
                    owner_pipeline: owner.pipeline,
                    owner_stream: owner.stream,
                });
            }
            continue;
        }
        written.push(marker);
    }
    Ok(written)
}

/// The generation of the commit pointer of `pipeline_id` in the records of `control`; zero
/// with none.
fn generation_of(control: &str, pipeline_id: &str) -> u64 {
    if control.is_empty() {
        return 0;
    }
    LocalObjectStore::open_existing(PathBuf::from(control))
        .ok()
        .and_then(|mut store| {
            store
                .read(&pointer_path(pipeline_id), Duration::from_secs(30))
                .ok()
                .flatten()
        })
        .map_or(0, |stored| stored.generation)
}

/// Remove the markers [`claim_data_folders`] has just written.
pub fn give_back(markers: &[PathBuf]) {
    for marker in markers {
        let _ = fs::remove_file(marker);
    }
}

/// What the owner marker of a folder says.
struct Owner {
    pipeline: String,
    stream: String,
    /// The directory of its Pipeline's control records; empty when the marker does not say.
    control: String,
    /// The marker as it was read.
    marker: Value,
}

impl Owner {
    /// Whether this marker is no reason to refuse `pipeline_id` a folder above or below it: the
    /// folder of a stage, its own, or one whose Pipeline committed nothing.
    fn is_beside(&self, pipeline_id: &str) -> bool {
        self.stream == STAGE_TABLES || self.pipeline == pipeline_id || self.left()
    }

    /// Whether the Pipeline has its records in a directory of this machine that holds no commit
    /// of it and no run of it.
    fn left(&self) -> bool {
        let directory = Path::new(&self.control);
        !self.control.is_empty()
            && directory.is_dir()
            && LocalObjectStore::open_existing(directory.to_path_buf()).is_ok_and(|mut store| {
                owns_nothing(&mut store, &self.marker, Duration::from_secs(30))
            })
    }

    fn nested(self, folder: &Path, other: &Path) -> RawFolderClaim {
        RawFolderClaim::Nested {
            folder: folder.display().to_string(),
            other: other.display().to_string(),
            owner_pipeline: self.pipeline,
            owner_stream: self.stream,
        }
    }
}

fn owner_in(folder: &Path) -> Result<Option<Owner>, RawFolderClaim> {
    let bytes = match fs::read(folder.join(OWNER_FILE)) {
        Ok(bytes) => bytes,
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            return Ok(None);
        }
        Err(_) => return Err(RawFolderClaim::Unavailable),
    };
    let owner: Value = serde_json::from_slice(&bytes).map_err(|_| RawFolderClaim::Unavailable)?;
    let text = |key: &str, absent: &str| {
        owner
            .get(key)
            .and_then(Value::as_str)
            .unwrap_or(absent)
            .to_owned()
    };
    Ok(Some(Owner {
        pipeline: text("pipeline_id", "?"),
        stream: text("stream", "?"),
        control: text("control", ""),
        marker: owner.clone(),
    }))
}

/// The first folder below `folder` whose marker names a table of another Pipeline.
fn owner_below(
    folder: &Path,
    pipeline_id: &str,
) -> Result<Option<(PathBuf, Owner)>, RawFolderClaim> {
    let entries = match fs::read_dir(folder) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(RawFolderClaim::Unavailable),
    };
    for entry in entries {
        let entry = entry.map_err(|_| RawFolderClaim::Unavailable)?;
        if !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            continue;
        }
        let below = entry.path();
        if let Some(owner) = owner_in(&below)?
            && !owner.is_beside(pipeline_id)
        {
            return Ok(Some((below, owner)));
        }
        if let Some(found) = owner_below(&below, pipeline_id)? {
            return Ok(Some(found));
        }
    }
    Ok(None)
}

/// Keep the tables out of version control when `data` is made here; a folder that is there is
/// left as it is.
fn ignore_new_data(data: &Path) -> io::Result<()> {
    if data.is_dir() {
        return Ok(());
    }
    require_inside_home(data)?;
    create_dir_all_durable(data)?;
    write_create_only(&data.join(".gitignore"), b"*\n")
        .map(|_| ())
        .map_err(|_| io::Error::other("the .gitignore of data/ could not be written"))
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
