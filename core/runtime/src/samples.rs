//! The sample area: where the rows of `run --sample` are kept, on this machine alone, and how the
//! other commands read them.
//!
//! ```text
//! samples/.gitignore
//! samples/.clyote-sample-area        the mark of the area: nothing is deleted without it
//! samples/orders-3f9c1b2a4d5e6f70/   one folder for each key
//!   current                          the name of the sample in use
//!   20261227T140311-8f2c/            one sample, never changed once finished
//!     lock  documents.json  sample.json
//!     _clyote/                     the records of the run
//!     data/raw/<source>/<table>/   the rows, and data/transformed/ and data/enriched/
//! ```
//!
//! The folders are the user's alone, nothing is opened through a link, and a sample that would
//! write anywhere but into itself is refused: an agent can write the files of a project.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, Instant};

use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use clyote_core::candidate;
use clyote_core::digest::sha256_hex;
use clyote_core::home::{Folders, own_folder};
use clyote_core::product::{HOME_DIRECTORY, SAMPLE_AREA_MARK as MARK, env};
use clyote_core::settings::Settings;
use clyote_core::transform::{Tool, stages};
use clyote_core::{Diagnostic, ValidationFailure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Why a sample could not be made or read.
pub use crate::config_location::Refusal;

pub const NOT_FOUND: &str = "CLY-SAMPLE-NOT-FOUND";
pub const REPLACED: &str = "CLY-SAMPLE-REPLACED";
pub const IN_PLACE: &str = "CLY-SAMPLE-IN-PLACE";
pub const UNSAFE: &str = "CLY-SAMPLE-UNSAFE";
pub const SOURCE_NEEDS_PIPELINE: &str = "CLY-SOURCE-NEEDS-PIPELINE";

/// The hidden option of the commands that write or read a sample for their parent.
pub const OPTION: &str = "--sample-folder";

const DEFAULT_KEEP_DAYS: u16 = 7;
/// The area below a project's own folder, or the user's.
const AREA: &str = "samples";
const IGNORE: &str = ".gitignore";
const CURRENT: &str = "current";
const LOCK: &str = "lock";
const DOCUMENTS: &str = "documents.json";
const RECORD: &str = "sample.json";
/// Where an earlier release kept the rows and the records of a sample.
const STORE: &str = "store";
/// A folder being made, before it has the name of a sample.
const NEW: &str = ".new-";
/// The longest name before the digest of a key's folder.
const NAME_CHARS: usize = 40;
const MAX_DOCUMENTS_BYTES: u64 = 16 << 20;
const MAX_RECORD_BYTES: u64 = 1 << 20;

/// What one sample is of. There is one sample for each key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Key {
    /// A Pipeline that is a file of this machine.
    Pipeline(PathBuf),
    /// A Pipeline of a config location.
    Config { location: String, id: String },
    /// A published source.
    Official(String),
    /// The folder of a manifest.
    Manifest(PathBuf),
    /// The address of a source.
    Url(String),
}

/// The folder that holds the samples, and how long one is kept.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Place {
    pub root: PathBuf,
    pub keep_days: u16,
}

/// The Pipeline file a sample was made from, and the digest then of its bytes and of the files
/// it names: those of its stages and its source manifest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PipelineFile {
    pub path: PathBuf,
    pub sha256: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamCount {
    pub name: String,
    /// Rows read from the source.
    pub rows: u64,
    /// The source had no more to give.
    pub complete: bool,
}

/// What was given with `--source`, for `create pipeline` to offer. References, never a secret.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Remembered {
    /// The source as it was typed.
    pub asked: String,
    pub id: String,
    pub version: Option<String>,
    pub values: BTreeMap<String, Value>,
    /// The reference of each secret, such as `env:STRIPE_KEY`.
    pub secrets: BTreeMap<String, String>,
    pub streams: Vec<String>,
}

/// `sample.json`: what a sample holds. Whoever makes one leaves `documents` empty.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Record {
    pub read_at: DateTime<Utc>,
    pub pages: usize,
    pub streams: Vec<StreamCount>,
    #[serde(default)]
    pub left_out: Vec<String>,
    /// `None` when the Pipeline is not a file that stays.
    #[serde(default)]
    pub pipeline: Option<PipelineFile>,
    #[serde(default)]
    pub source: Option<Remembered>,
    /// The paths the documents of the sample are held at; [`Writing::finish`] fills it.
    #[serde(default)]
    pub documents: Vec<PathBuf>,
    /// The file differs from the one sampled; said by whoever reads the record.
    #[serde(skip)]
    pub pipeline_changed: bool,
}

/// `documents.json`: the derived Pipeline, and what is held beside it.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Documents {
    pipeline: (PathBuf, Vec<u8>),
    #[serde(default)]
    beside: Vec<(PathBuf, Vec<u8>)>,
}

impl Documents {
    fn paths(&self) -> Vec<PathBuf> {
        std::iter::once(&self.pipeline)
            .chain(&self.beside)
            .map(|(path, _)| path.clone())
            .collect()
    }
}

/// A sample being made. Dropped before [`Writing::finish`], its folder is deleted.
#[derive(Debug)]
pub struct Writing {
    place: Place,
    key_folder: PathBuf,
    folder: PathBuf,
    /// Held while the sample is written; the system drops it with the process.
    lock: Option<File>,
    finished: bool,
}

/// The sample in use for a key.
#[derive(Debug)]
pub struct Found {
    pub folder: PathBuf,
    pub record: Record,
    /// Older than the days kept: not to be read.
    pub expired: bool,
}

/// A sample opened by a command that works in it: its documents are held while this lives.
pub struct Opened {
    /// `None` only while the sample is being made.
    pub record: Option<Record>,
    /// Where the derived Pipeline is held.
    pub pipeline: PathBuf,
    pub held: candidate::Held,
    /// Shared with other readers, so that no sweep deletes the sample meanwhile.
    _lock: Option<File>,
}

/// `refusal` as what a run that did not start reports.
#[must_use]
pub fn not_started(refusal: Refusal) -> ValidationFailure {
    let summary = clyote_core::diagnostic_registry::lookup(refusal.code)
        .map_or("The sample cannot be used.", |entry| entry.summary.as_str());
    ValidationFailure(vec![Diagnostic {
        code: refusal.code,
        document: "pipeline",
        path: String::new(),
        message: clyote_core::dynamic_message(refusal.message, summary),
        http_error: None,
    }])
}

impl Key {
    /// The key of the Pipeline at `path`, a file of the temporary copy of a version published at
    /// `location`: the copy is new in each process, the location and the id are not.
    #[must_use]
    pub fn of_version(location: String, path: &Path) -> Self {
        let document = clyote_core::read_document_value(path, "pipeline").unwrap_or_default();
        Self::Config {
            location,
            id: document["id"].as_str().unwrap_or_default().to_owned(),
        }
    }

    /// What the digest of the folder's name is of. An id or an address is never a path.
    fn text(&self) -> String {
        match self {
            Self::Pipeline(path) => format!("pipeline:{}", candidate::resolved(path).display()),
            Self::Config { location, id } => format!("config:{location}:{id}"),
            Self::Official(id) => format!("official:{id}"),
            Self::Manifest(folder) => {
                format!("manifest:{}", candidate::resolved(folder).display())
            }
            // Whole: another query is another list. Only its digest names the folder.
            Self::Url(address) => format!("url:{address}"),
        }
    }

    /// The readable start of the folder's name.
    fn name(&self) -> String {
        let last = |path: &Path| {
            path.file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default()
        };
        let named = match self {
            // `pipelines/<name>/pipeline.yaml` is called by its folder.
            Self::Pipeline(path) if path.file_stem().is_some_and(|stem| stem == "pipeline") => {
                last(path.parent().unwrap_or(path))
            }
            Self::Pipeline(path) => path
                .file_stem()
                .map(|stem| stem.to_string_lossy().into_owned())
                .unwrap_or_default(),
            Self::Config { id, .. } | Self::Official(id) => id.clone(),
            Self::Manifest(folder) => last(folder),
            Self::Url(_) => "source".to_owned(),
        };
        cleaned(&named)
    }

    fn folder_name(&self) -> String {
        format!("{}-{}", self.name(), &sha256_hex(self.text())[..16])
    }
}

impl PipelineFile {
    #[must_use]
    pub fn of(path: &Path, bytes: &[u8]) -> Self {
        let path = candidate::resolved(path);
        Self {
            sha256: digest_with_files(&path, bytes),
            path,
        }
    }
}

impl Writing {
    #[must_use]
    pub fn folder(&self) -> &Path {
        &self.folder
    }

    /// The directory the sample's destination names: its records lie in `_clyote/` there, and
    /// its rows in `data/`.
    #[must_use]
    pub fn store(&self) -> PathBuf {
        self.folder.clone()
    }

    /// Writes `documents.json`: the derived Pipeline at the path it is held at, and the documents
    /// held beside it, which are all below [`Self::folder`].
    ///
    /// # Errors
    /// A document beside the Pipeline is not below the folder, or the file cannot be written.
    pub fn write_documents(
        &self,
        pipeline: &Path,
        document: &[u8],
        beside: &[(PathBuf, Vec<u8>)],
    ) -> Result<(), Refusal> {
        let documents = Documents {
            pipeline: (candidate::resolved(pipeline), document.to_vec()),
            beside: beside
                .iter()
                .map(|(path, bytes)| (candidate::resolved(path), bytes.clone()))
                .collect(),
        };
        if let Some((path, _)) = documents
            .beside
            .iter()
            .find(|(path, _)| !is_below(path, &self.folder))
        {
            return Err(unsafe_at(path, "is not inside the sample"));
        }
        let path = self.folder.join(DOCUMENTS);
        write_new(&path, &serde_json::to_vec(&documents).unwrap_or_default())
    }

    /// Writes `sample.json` and makes this sample the one in use.
    ///
    /// # Errors
    /// The files cannot be written. The sample is deleted and the former one stays.
    pub fn finish(mut self, mut record: Record) -> Result<(), Refusal> {
        record.documents = read_documents(&self.folder)?.map_or_else(Vec::new, |held| held.paths());
        let store = self.store();
        tighten(&store).map_err(|error| cannot(&store, "be closed to other users", &error))?;
        let bytes = serde_json::to_vec_pretty(&record).unwrap_or_default();
        write_new(&self.folder.join(RECORD), &bytes)?;
        let name = self
            .folder
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        // Written beside and renamed, so that nobody reads half a name.
        let beside = self.key_folder.join(format!(".{CURRENT}-{}", random()));
        write_new(&beside, name.as_bytes())?;
        let current = self.key_folder.join(CURRENT);
        // So that no sweep that saw no sample before this one deletes the name.
        let switching = key_lock(&self.key_folder);
        if let Some(folder) = &switching {
            let _ = folder.lock();
        }
        fs::rename(&beside, &current).map_err(|error| {
            let _ = fs::remove_file(&beside);
            cannot(&current, "be written", &error)
        })?;
        drop(switching);
        self.finished = true;
        self.lock = None;
        sweep(&self.place);
        Ok(())
    }
}

impl Drop for Writing {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let _ = fs::remove_dir_all(&self.folder);
        // Only when it holds nothing else.
        let _ = fs::remove_dir(&self.key_folder);
    }
}

/// Where the sample of the Pipeline at `pipeline` is kept. `None` for a Pipeline that is not a
/// file of a folder of this machine, and for `--source`: the user's own folder.
///
/// # Errors
/// The settings are wrong, or there is no folder to keep samples in.
pub fn place_of(pipeline: Option<&Path>) -> Result<Place, Refusal> {
    // A Pipeline of a config location is a temporary copy: what is beside it is not this
    // machine's to choose.
    let pipeline = pipeline
        .filter(|path| crate::config_location::stamp_of(path).is_none())
        .map(|path| std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf()));
    let settings = match &pipeline {
        Some(path) => clyote_core::settings::of_pipeline(path).map_err(|failure| {
            failure.0.first().map_or_else(
                || Refusal::new(UNSAFE, "settings.yaml cannot be used."),
                |found| Refusal::new(found.code, format!("settings.yaml: {}", found.message)),
            )
        })?,
        None => own_folder().and_then(|own| own_settings(&own)),
    };
    place_in(
        pipeline.as_deref(),
        settings.as_ref(),
        &Folders::of_process(),
        own_folder().as_deref(),
        crate::cli::started_by_mcp(),
    )
}

/// The `settings.yaml` of the user's own folder `own`: in `config/`, as for a Pipeline there.
fn own_settings(own: &Path) -> Option<Settings> {
    clyote_core::settings::of_folder(&own.join("config"))
        .ok()
        .flatten()
}

fn place_in(
    pipeline: Option<&Path>,
    settings: Option<&Settings>,
    folders: &Folders,
    own: Option<&Path>,
    of_a_server: bool,
) -> Result<Place, Refusal> {
    let keep_days = settings
        .and_then(Settings::sample_keep_days)
        .unwrap_or(DEFAULT_KEEP_DAYS);
    let own_area = || {
        own.map(|own| own.join(AREA)).ok_or_else(|| {
            let named = env::CONFIG_DIR;
            Refusal::new(
                UNSAFE,
                format!("there is no folder to keep samples in: set HOME or {named}."),
            )
        })
    };
    let Some(pipeline) = pipeline else {
        let root = own_area()?;
        no_link_down(own.unwrap_or(&root), &root)?;
        return Ok(Place { root, keep_days });
    };
    let written = settings.and_then(|settings| Some((settings.sample_path()?, settings.path())));
    // `from` is the folder the area is named in: the project's, that of the settings or the user's.
    // An absolute `sample.path` is judged as it is.
    let (from, root) = match written {
        // An agent can write the file, so a server's command takes no folder outside of it.
        Some((path, _)) if path.is_absolute() && of_a_server => {
            return Err(Refusal::new(
                UNSAFE,
                "sample.path of settings.yaml is absolute, which a command of the MCP server does not take: write it relative to the folder of that file.",
            ));
        }
        Some((path, file)) => {
            let folder = file.parent().unwrap_or(Path::new(""));
            let root = std::path::absolute(folder.join(path)).unwrap_or_else(|_| folder.join(path));
            let from = if path.is_absolute() {
                root.clone()
            } else {
                std::path::absolute(folder).unwrap_or_else(|_| folder.to_path_buf())
            };
            (from, root)
        }
        None => match folders.local_root(pipeline) {
            // The folder every document shares (`CLYOTE_CONFIG_DIR` or `~/.clyote`) is no project.
            Some(project)
                if !folders.shares_local_root(&project)
                    && own.is_none_or(|own| {
                        candidate::resolved(own) != candidate::resolved(&project)
                    }) =>
            {
                let root = project.join(HOME_DIRECTORY).join(AREA);
                (project, root)
            }
            _ => {
                let root = own_area()?;
                (own.map_or_else(|| root.clone(), Path::to_path_buf), root)
            }
        },
    };
    no_link_down(&from, &root)?;
    Ok(Place { root, keep_days })
}

/// Refuses a link on the way from `from` down to `root`: the rows would go where it leads.
fn no_link_down(from: &Path, root: &Path) -> Result<(), Refusal> {
    let Ok(below) = root.strip_prefix(from) else {
        return Ok(());
    };
    let mut folder = from.to_path_buf();
    for part in below.components() {
        folder.push(part);
        if fs::symlink_metadata(&folder).is_ok_and(|metadata| metadata.is_symlink()) {
            return Err(unsafe_at(&folder, "is a link"));
        }
    }
    Ok(())
}

/// A new folder for a sample of `key`, locked while it is written.
///
/// # Errors
/// The area cannot be used safely.
pub fn begin(place: &Place, key: &Key) -> Result<Writing, Refusal> {
    if let Some(parent) = place.root.parent() {
        let mut builder = fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder
            .create(parent)
            .map_err(|error| cannot(parent, "be made", &error))?;
    }
    make_folder(&place.root)?;
    mark(&place.root)?;
    let ignore = place.root.join(IGNORE);
    match new_file(&ignore) {
        Ok(mut file) => file
            .write_all(b"*\n")
            .map_err(|error| cannot(&ignore, "be written", &error))?,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(cannot(&ignore, "be written", &error)),
    }
    let key_folder = place.root.join(key.folder_name());
    // A sweep may delete the key's folder while it is still empty.
    let mut tries = 0;
    loop {
        match new_sample(&key_folder) {
            Ok((folder, lock)) => {
                let writing = Writing {
                    place: place.clone(),
                    key_folder,
                    folder: candidate::resolved(&folder),
                    lock: Some(lock),
                    finished: false,
                };
                return Ok(writing);
            }
            Err(refusal) if tries == 3 => return Err(refusal),
            Err(_) => tries += 1,
        }
    }
}

/// Marks `root` as a sample area when it is empty. `sample.path` can name any folder, and an area
/// is written to and deleted from: one that holds other things is refused.
fn mark(root: &Path) -> Result<(), Refusal> {
    let taken = fs::read_dir(root)
        .map_err(|error| cannot(root, "be read", &error))?
        .next()
        .is_some();
    // Asked after the listing: the mark is made before anything else of the area.
    if is_area(root) {
        return Ok(());
    }
    if taken {
        return Err(unsafe_at(
            root,
            "holds other files and is no sample area: name an empty folder in `sample.path`",
        ));
    }
    let mark = root.join(MARK);
    match new_file(&mark) {
        Ok(_) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        Err(error) => Err(cannot(&mark, "be written", &error)),
    }
}

/// Whether `root` has the mark of a sample area.
#[must_use]
pub fn is_area(root: &Path) -> bool {
    fs::symlink_metadata(root.join(MARK)).is_ok_and(|mark| mark.is_file())
}

/// Whether `path` lies in a sample area: what a run writes there are the files of a sample.
#[must_use]
pub fn in_area(path: &Path) -> bool {
    path.ancestors().any(is_area)
}

/// A locked sample folder below `key_folder`. It gets the name of a sample only once it is
/// locked, so that a sweep never takes it for one that was left.
fn new_sample(key_folder: &Path) -> Result<(PathBuf, File), Refusal> {
    make_folder(key_folder)?;
    let random = random();
    let new = key_folder.join(format!("{NEW}{random}"));
    make_folder(&new)?;
    let lock_path = new.join(LOCK);
    let lock = new_file(&lock_path).map_err(|error| cannot(&lock_path, "be made", &error))?;
    lock.lock()
        .map_err(|error| cannot(&lock_path, "be locked", &error))?;
    let folder = key_folder.join(format!(
        "{}-{}",
        Utc::now().format("%Y%m%dT%H%M%S"),
        &random[..4]
    ));
    fs::rename(&new, &folder).map_err(|error| {
        let _ = fs::remove_dir_all(&new);
        cannot(&folder, "be made", &error)
    })?;
    Ok((folder, lock))
}

/// The sample in use for `key`, if there is one.
///
/// # Errors
/// The area cannot be used safely.
pub fn current(place: &Place, key: &Key) -> Result<Option<Found>, Refusal> {
    current_at(place, key, Utc::now())
}

fn current_at(place: &Place, key: &Key, now: DateTime<Utc>) -> Result<Option<Found>, Refusal> {
    if !check_folder(&place.root)? {
        return Ok(None);
    }
    let key_folder = place.root.join(key.folder_name());
    if !check_folder(&key_folder)? {
        return Ok(None);
    }
    let Some(name) = read_current(&key_folder)? else {
        return Ok(None);
    };
    let folder = key_folder.join(name);
    if !check_folder(&folder)? {
        return Ok(None);
    }
    let Some(mut record) = read_record(&folder)? else {
        return Ok(None);
    };
    let named = match key {
        Key::Pipeline(path) => Some(path.as_path()),
        _ => None,
    };
    mark_changed(&mut record, named);
    let expired = is_expired(&record, place.keep_days, now);
    Ok(Some(Found {
        folder: candidate::resolved(&folder),
        record,
        expired,
    }))
}

/// One sample of an area, as [`in_use`] lists it.
pub struct Listed {
    /// The readable start of the name of its key's folder.
    pub name: String,
    pub record: Record,
    /// Older than the days kept: not to be read.
    pub expired: bool,
}

/// Every sample in use of the area at `place`, the newest first. One that cannot be read is left
/// out: a command that works on it says why.
///
/// # Errors
/// The area cannot be used safely.
pub fn in_use(place: &Place) -> Result<Vec<Listed>, Refusal> {
    if !check_folder(&place.root)? || !is_area(&place.root) {
        return Ok(Vec::new());
    }
    let now = Utc::now();
    let mut listed = Vec::new();
    for key_folder in folders_in(&place.root) {
        if !is_named(&key_folder, is_key_name) || !matches!(check_folder(&key_folder), Ok(true)) {
            continue;
        }
        let Ok(Some(name)) = read_current(&key_folder) else {
            continue;
        };
        let folder = key_folder.join(name);
        if !matches!(check_folder(&folder), Ok(true)) {
            continue;
        }
        let Ok(Some(record)) = read_record(&folder) else {
            continue;
        };
        let name = key_folder
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.rsplit_once('-'))
            .map_or_else(String::new, |(name, _)| name.to_owned());
        let expired = is_expired(&record, place.keep_days, now);
        listed.push(Listed {
            name,
            record,
            expired,
        });
    }
    listed.sort_by_key(|listed| std::cmp::Reverse(listed.record.read_at));
    Ok(listed)
}

/// Checks the sample in `folder` and holds its documents. `pipeline` is the path the command was
/// given, where the derived Pipeline is held in place of the recorded one. A sample with no
/// `sample.json` opens only while it is being made, for its stages.
///
/// # Errors
/// The folder is gone, is not safe, or would read or write outside itself.
pub fn open(folder: &Path, pipeline: Option<&Path>) -> Result<Opened, Refusal> {
    let written = std::path::absolute(folder).unwrap_or_else(|_| folder.to_path_buf());
    if !is_named(&written, is_sample_name) {
        return Err(unsafe_at(&written, "is not the folder of a sample"));
    }
    // The sample, its key's folder and the area: none of them through a link.
    for level in written.ancestors().take(3) {
        if !check_folder(level)? {
            return Err(replaced());
        }
    }
    let folder = candidate::resolved(&written);
    // Nor the rows: `only_writes_in` follows a link on both sides, so one would pass it.
    only_files_in(&folder)?;
    let record = read_record(&folder)?;
    let lock_path = folder.join(LOCK);
    let lock = open_file(&lock_path).map_err(|error| match error.kind() {
        io::ErrorKind::NotFound => replaced(),
        _ => cannot(&lock_path, "be opened", &error),
    })?;
    let taken = if record.is_some() {
        lock_of_finished(&lock)
    } else {
        lock.try_lock_shared()
    };
    let lock = match taken {
        // Nobody is making it and it was never finished, or lost what says that it is a sample.
        Ok(()) if record.is_none() => {
            return Err(Refusal::new(
                NOT_FOUND,
                format!(
                    "the sample in {} was not finished: run the sample again.",
                    folder.display()
                ),
            ));
        }
        Ok(()) => Some(lock),
        // Its maker holds it: the stages of `run --sample` read what is being made.
        Err(TryLockError::WouldBlock) if record.is_none() => None,
        Err(TryLockError::WouldBlock) => return Err(replaced()),
        Err(TryLockError::Error(error)) => return Err(cannot(&lock_path, "be locked", &error)),
    };
    let documents = read_documents(&folder)?.ok_or_else(replaced)?;
    if let Some(record) = &record
        && record.documents != documents.paths()
    {
        return Err(unsafe_at(
            &folder,
            "holds documents that its sample.json does not name",
        ));
    }
    if let Some((path, _)) = documents
        .beside
        .iter()
        .find(|(path, _)| !is_below(path, &folder))
    {
        return Err(unsafe_at(path, "is not inside the sample"));
    }
    let at = pipeline.map_or_else(|| documents.pipeline.0.clone(), candidate::resolved);
    let held = candidate::hold(
        std::iter::once((at.clone(), documents.pipeline.1)).chain(documents.beside),
    );
    let document = clyote_core::read_document_value(&at, "pipeline")
        .map_err(|_| unsafe_at(&folder, "holds a Pipeline that cannot be read"))?;
    // A sample of an earlier release writes in `store/`.
    only_writes_in(&document, &folder)
        .or_else(|refusal| only_writes_in(&document, &folder.join(STORE)).map_err(|_| refusal))?;
    let record = record.map(|mut record| {
        mark_changed(&mut record, pipeline);
        record
    });
    Ok(Opened {
        record,
        pipeline: at,
        held,
        _lock: lock,
    })
}

/// Takes the lock of a finished sample to read it. A child that another thread of its maker forks
/// holds the lock for a moment after the sample was finished, so a held lock is asked for again for
/// about 1 s.
fn lock_of_finished(lock: &File) -> Result<(), TryLockError> {
    let until = Instant::now() + Duration::from_secs(1);
    loop {
        match lock.try_lock_shared() {
            Err(TryLockError::WouldBlock) if Instant::now() < until => {
                std::thread::sleep(Duration::from_millis(5));
            }
            taken => return taken,
        }
    }
}

/// Refuses anything below `folder` that is no file or folder of its own. A folder that is not
/// there holds nothing.
fn only_files_in(folder: &Path) -> Result<(), Refusal> {
    let entries = match fs::read_dir(folder) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(cannot(folder, "be read", &error)),
    };
    for entry in entries {
        let entry = entry.map_err(|error| cannot(folder, "be read", &error))?;
        let path = entry.path();
        let kind = entry
            .file_type()
            .map_err(|error| cannot(&path, "be read", &error))?;
        if kind.is_dir() {
            only_files_in(&path)?;
        } else if !kind.is_file() {
            return Err(unsafe_at(&path, "is a link or not a file"));
        }
    }
    Ok(())
}

/// Refuses a Pipeline document that writes anywhere but `store`.
///
/// # Errors
/// Its destination, or a part of a stage, leads elsewhere.
pub fn only_writes_in(document: &Value, store: &Path) -> Result<(), Refusal> {
    let refused = |what: &str| {
        Refusal::new(
            UNSAFE,
            format!("the Pipeline of the sample would write outside it: {what}."),
        )
    };
    let mut document = document.clone();
    clyote_core::documents::lift_extract(&mut document)
        .map_err(|_| refused("its extract block cannot be read"))?;
    let only = |value: &Value, keys: &[&str]| {
        value
            .as_object()
            .is_some_and(|map| map.keys().all(|key| keys.contains(&key.as_str())))
    };
    let destination = &document["destination"];
    if destination["manifest"] != "local"
        || !only(destination, &["manifest", "config", "record_as"])
    {
        return Err(refused("destination is not a plain local one"));
    }
    let config = &destination["config"];
    if !only(config, &["path", "format", "reject_empty_overwrite"]) {
        return Err(refused("destination.config holds more than a folder"));
    }
    let writes_there = config["path"].as_str().map(Path::new).is_some_and(|path| {
        path.is_absolute() && candidate::resolved(path) == candidate::resolved(store)
    });
    if !writes_there {
        return Err(refused(
            "destination.config.path is not the sample's folder",
        ));
    }
    for key in ["control", "notify"] {
        if document.get(key).is_some() {
            return Err(refused(key));
        }
    }
    // What an `output` block may name outside the destination.
    let leads_out = |block: &Value| {
        ["events", "prefix", "table_prefix", "raw_path", "iceberg"]
            .into_iter()
            .find(|key| block["output"].get(key).is_some())
    };
    if let Some(key) = leads_out(&document) {
        return Err(refused(&format!("output.{key}")));
    }
    for tool in Tool::ALL {
        let Some(block) = document.get(tool.key()) else {
            continue;
        };
        let stages = block
            .as_object()
            .ok_or_else(|| refused("a block of stages cannot be read"))?;
        for (id, stage) in stages {
            if !stage.is_object() {
                return Err(refused(&format!("stage {id} cannot be read")));
            }
            if let Some(key) = ["destination", "events", "control"]
                .into_iter()
                .find(|key| stage.get(key).is_some())
            {
                return Err(refused(&format!("stage {id} has `{key}`")));
            }
            if let Some(key) = leads_out(stage) {
                return Err(refused(&format!("stage {id} has `output.{key}`")));
            }
        }
    }
    Ok(())
}

/// Deletes the samples of the area that are older than the days kept, and those no longer in use.
/// Silent: nothing here fails a command.
pub fn sweep(place: &Place) {
    sweep_at(place, Utc::now());
}

fn sweep_at(place: &Place, now: DateTime<Utc>) {
    if !matches!(check_folder(&place.root), Ok(true)) || !is_area(&place.root) {
        return;
    }
    for key_folder in folders_in(&place.root) {
        if !is_named(&key_folder, is_key_name) || !matches!(check_folder(&key_folder), Ok(true)) {
            continue;
        }
        // Held over the listing and the removal; a key that is being switched waits for the
        // next sweep.
        let switching = key_lock(&key_folder);
        if switching
            .as_ref()
            .is_some_and(|folder| folder.try_lock().is_err())
        {
            continue;
        }
        let mut left = false;
        for folder in folders_in(&key_folder) {
            if is_named(&folder, is_sample_name) {
                left |= !sweep_sample(&key_folder, &folder, place.keep_days, now);
            } else if is_named(&folder, |name| name.starts_with(NEW)) {
                left |= !sweep_unnamed(&folder, now);
            }
        }
        if !left {
            let _ = fs::remove_file(key_folder.join(CURRENT));
            let _ = fs::remove_dir(&key_folder);
        }
    }
}

/// The folder of a key, opened to be locked while `current` is switched or dropped. `None` where
/// the system opens no folder.
fn key_lock(key_folder: &Path) -> Option<File> {
    File::open(key_folder).ok()
}

/// Whether the sample in `folder` was deleted.
fn sweep_sample(key_folder: &Path, folder: &Path, keep_days: u16, now: DateTime<Utc>) -> bool {
    let expired = matches!(
        read_record(folder),
        Ok(Some(record)) if is_expired(&record, keep_days, now)
    );
    let in_use = || match read_current(key_folder) {
        Ok(name) => name.is_some_and(|name| is_named(folder, |own| own == name)),
        // A `current` that cannot be read says nothing about which one to delete.
        Err(_) => true,
    };
    if !expired && in_use() {
        return false;
    }
    let lock = match open_lock(&folder.join(LOCK)) {
        Ok(lock) if lock.try_lock().is_err() => return false,
        Ok(lock) => Some(lock),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(_) => return false,
    };
    // Its maker switches `current` before it lets the lock go: ask again now that it is ours.
    if !expired && in_use() {
        return false;
    }
    let removed = fs::remove_dir_all(folder).is_ok();
    drop(lock);
    removed
}

/// Whether a folder left half made, older than a day, was deleted.
fn sweep_unnamed(folder: &Path, now: DateTime<Utc>) -> bool {
    let old = fs::symlink_metadata(folder)
        .and_then(|metadata| metadata.modified())
        .is_ok_and(|modified| now - DateTime::<Utc>::from(modified) > TimeDelta::days(1));
    let free = match open_lock(&folder.join(LOCK)) {
        Ok(lock) => lock.try_lock().is_ok(),
        Err(error) => error.kind() == io::ErrorKind::NotFound,
    };
    old && free && fs::remove_dir_all(folder).is_ok()
}

/// The folder of `key`, when a sample is in it, in use or not: a first run that was killed
/// leaves rows and no `current`, and [`remove`] deletes the folder whole.
///
/// # Errors
/// The area cannot be used safely.
pub fn held(place: &Place, key: &Key) -> Result<Option<PathBuf>, Refusal> {
    if !check_folder(&place.root)? || !is_area(&place.root) {
        return Ok(None);
    }
    let key_folder = place.root.join(key.folder_name());
    if !check_folder(&key_folder)? {
        return Ok(None);
    }
    let any = folders_in(&key_folder)
        .iter()
        .any(|folder| is_named(folder, |name| is_sample_name(name) || name.starts_with(NEW)));
    Ok(any.then_some(key_folder))
}

/// The lock of every sample below `key_folder`, taken so that none is deleted under whoever reads
/// or makes it.
fn taken(key_folder: &Path) -> io::Result<Vec<File>> {
    let mut locks = Vec::new();
    for folder in folders_in(key_folder) {
        if !is_named(&folder, |name| {
            is_sample_name(name) || name.starts_with(NEW)
        }) {
            continue;
        }
        let lock = match open_lock(&folder.join(LOCK)) {
            Ok(lock) => lock,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        match lock.try_lock() {
            Ok(()) => locks.push(lock),
            Err(TryLockError::WouldBlock) => {
                return Err(io::Error::new(
                    io::ErrorKind::ResourceBusy,
                    "a sample is in use: a command is making or reading it. Try again when it \
                     has ended",
                ));
            }
            Err(TryLockError::Error(error)) => return Err(error),
        }
    }
    Ok(locks)
}

/// Deletes the sample of `key`; whether there was one.
///
/// # Errors
/// It is in use, or cannot be deleted.
pub fn remove(place: &Place, key: &Key) -> io::Result<bool> {
    let checked =
        |folder: &Path| check_folder(folder).map_err(|refusal| io::Error::other(refusal.message));
    if !checked(&place.root)? || !is_area(&place.root) {
        return Ok(false);
    }
    let key_folder = place.root.join(key.folder_name());
    if !checked(&key_folder)? {
        return Ok(false);
    }
    let had = folders_in(&key_folder)
        .iter()
        .any(|folder| is_named(folder, is_sample_name));
    let _locks = taken(&key_folder)?;
    fs::remove_dir_all(&key_folder)?;
    Ok(had)
}

/// Deletes every sample of the area; how many keys had one.
///
/// # Errors
/// One is in use, and then none is deleted, or one cannot be deleted.
pub fn remove_all(place: &Place) -> io::Result<usize> {
    if !check_folder(&place.root).map_err(|refusal| io::Error::other(refusal.message))?
        || !is_area(&place.root)
    {
        return Ok(0);
    }
    let mut keys = Vec::new();
    for key_folder in folders_in(&place.root) {
        if is_named(&key_folder, is_key_name) {
            let locks = taken(&key_folder)?;
            keys.push((key_folder, locks));
        }
    }
    for (key_folder, _locks) in &keys {
        fs::remove_dir_all(key_folder)?;
    }
    Ok(keys.len())
}

impl Record {
    /// The line a person reads before the rows.
    #[must_use]
    pub fn line(&self) -> String {
        let counts: Vec<String> = self
            .streams
            .iter()
            .enumerate()
            .map(|(position, stream)| {
                let name = crate::table::clean(&stream.name);
                match (position, stream.rows) {
                    (0, 1) => format!("1 row of {name}"),
                    (0, rows) => format!("{rows} rows of {name}"),
                    (_, rows) => format!("{rows} of {name}"),
                }
            })
            .collect();
        let counts = if counts.is_empty() {
            "no rows".to_owned()
        } else {
            counts.join(", ")
        };
        let pages = match self.pages {
            1 => "1 page".to_owned(),
            pages => format!("{pages} pages"),
        };
        let changed = if self.pipeline_changed {
            " The Pipeline changed since: run the sample again."
        } else {
            ""
        };
        format!(
            "Sample, not all the data: {counts}, read {} ({pages} of each).{changed}",
            self.read_at.format("%Y-%m-%d %H:%M")
        )
    }

    /// The key `sample` a program reads.
    #[must_use]
    pub fn to_json(&self) -> Value {
        let streams: Vec<Value> = self
            .streams
            .iter()
            .map(|stream| {
                json!({"name": stream.name, "rows": stream.rows, "complete": stream.complete})
            })
            .collect();
        json!({
            "rows": self.streams.iter().map(|stream| stream.rows).sum::<u64>(),
            "read_at": self.read_at.to_rfc3339_opts(SecondsFormat::Secs, true),
            "pages": self.pages,
            "complete": self.streams.iter().all(|stream| stream.complete),
            "streams": streams,
            "left_out": self.left_out,
            "pipeline_changed": self.pipeline_changed,
        })
    }
}

/// 32 random hex digits.
fn random() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

/// At most [`NAME_CHARS`] of `a-z 0-9 -`, never empty.
fn cleaned(text: &str) -> String {
    let mut name = String::new();
    for character in text.chars().map(|character| character.to_ascii_lowercase()) {
        if name.len() == NAME_CHARS {
            break;
        }
        if character.is_ascii_alphanumeric() {
            name.push(character);
        } else if !name.is_empty() && !name.ends_with('-') {
            name.push('-');
        }
    }
    let name = name.trim_end_matches('-');
    if name.is_empty() { "sample" } else { name }.to_owned()
}

fn is_hex(text: &str) -> bool {
    text.bytes()
        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn is_key_name(name: &str) -> bool {
    name.rsplit_once('-').is_some_and(|(name, digest)| {
        !name.is_empty()
            && name.len() <= NAME_CHARS
            && name
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
            && digest.len() == 16
            && is_hex(digest)
    })
}

/// `20261227T140311-8f2c`.
fn is_sample_name(name: &str) -> bool {
    name.len() == 20
        && name.bytes().enumerate().all(|(at, byte)| match at {
            8 => byte == b'T',
            15 => byte == b'-',
            16.. => byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte),
            _ => byte.is_ascii_digit(),
        })
}

fn is_named(path: &Path, matches: impl Fn(&str) -> bool) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(matches)
}

/// Whether `path`, resolved, is inside `folder` with no `..` on the way.
fn is_below(path: &Path, folder: &Path) -> bool {
    path.is_absolute()
        && path.starts_with(folder)
        && path
            .components()
            .all(|part| !matches!(part, Component::ParentDir))
}

fn unsafe_at(path: &Path, why: &str) -> Refusal {
    Refusal::new(UNSAFE, format!("{} {why}.", path.display()))
}

fn cannot(path: &Path, what: &str, error: &io::Error) -> Refusal {
    unsafe_at(path, &format!("cannot {what} ({error})"))
}

fn replaced() -> Refusal {
    Refusal::new(
        REPLACED,
        "another sample took the place of this one while it was being read: run the command again.",
    )
}

/// Whether `folder` is there; refused when it is a link, or not this user's alone.
fn check_folder(folder: &Path) -> Result<bool, Refusal> {
    let metadata = match fs::symlink_metadata(folder) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(cannot(folder, "be read", &error)),
    };
    if !metadata.is_dir() {
        return Err(unsafe_at(folder, "is a link or not a folder"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if metadata.uid() != rustix::process::getuid().as_raw() {
            return Err(unsafe_at(folder, "belongs to another user"));
        }
        if metadata.mode() & 0o077 != 0 {
            return Err(unsafe_at(folder, "is open to other users"));
        }
    }
    Ok(true)
}

/// Makes `folder` for this user alone. One that is there is checked, never repaired.
fn make_folder(folder: &Path) -> Result<(), Refusal> {
    make_folder_closed(folder, set_mode)
}

/// [`make_folder`], with what closes the new folder to other users.
fn make_folder_closed(
    folder: &Path,
    close: impl Fn(&Path, u32) -> io::Result<()>,
) -> Result<(), Refusal> {
    if check_folder(folder)? {
        return Ok(());
    }
    // Closed from the start: another command may look at it at once.
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    match builder.create(folder) {
        Ok(()) => {
            close(folder, 0o700).map_err(|error| cannot(folder, "be closed", &error))?;
            // Some file systems show every folder as open to all, whatever is asked: said now,
            // before rows are read into one that nothing could read or remove afterwards.
            check_folder(folder).map(drop).map_err(|_| {
                let _ = fs::remove_dir(folder);
                unsafe_at(
                    folder,
                    "cannot be closed to other users on this file system: name a folder of \
                     another one in `sample.path` of settings.yaml",
                )
            })
        }
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            check_folder(folder).map(|_| ())
        }
        Err(error) => Err(cannot(folder, "be made", &error)),
    }
}

#[cfg(unix)]
fn set_mode(path: &Path, mode: u32) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(mode))
}

#[cfg(not(unix))]
fn set_mode(_path: &Path, _mode: u32) -> io::Result<()> {
    Ok(())
}

/// Closes to other users what the destination wrote below `folder`. Links are left alone.
fn tighten(folder: &Path) -> io::Result<()> {
    set_mode(folder, 0o700)?;
    for entry in fs::read_dir(folder)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_dir() {
            tighten(&entry.path())?;
        } else if kind.is_file() {
            set_mode(&entry.path(), 0o600)?;
        }
    }
    Ok(())
}

/// The folders in `folder`; a link is none.
fn folders_in(folder: &Path) -> Vec<PathBuf> {
    fs::read_dir(folder)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
        .map(|entry| entry.path())
        .collect()
}

/// A file that was not there, for this user alone.
fn new_file(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)
}

fn write_new(path: &Path, bytes: &[u8]) -> Result<(), Refusal> {
    new_file(path)
        .and_then(|mut file| file.write_all(bytes))
        .map_err(|error| cannot(path, "be written", &error))
}

/// Opens `path` to read it, never through a link.
#[cfg(unix)]
fn open_file(path: &Path) -> io::Result<File> {
    use rustix::fs::{Mode, OFlags};
    // A pipe opens at once, to be refused, instead of waiting for a writer.
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
    Ok(File::from(rustix::fs::open(path, flags, Mode::empty())?))
}

/// Opens the lock file at `path`, never through a link, for writing too: over NFS an exclusive
/// lock is refused on a file that is open only to be read.
#[cfg(unix)]
fn open_lock(path: &Path) -> io::Result<File> {
    use rustix::fs::{Mode, OFlags};
    let flags = OFlags::RDWR | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
    Ok(File::from(rustix::fs::open(path, flags, Mode::empty())?))
}

#[cfg(not(unix))]
fn open_lock(path: &Path) -> io::Result<File> {
    if fs::symlink_metadata(path)?.file_type().is_symlink() {
        return Err(io::Error::other("it is a link"));
    }
    File::options().read(true).write(true).open(path)
}

#[cfg(not(unix))]
fn open_file(path: &Path) -> io::Result<File> {
    if fs::symlink_metadata(path)?.file_type().is_symlink() {
        return Err(io::Error::other("it is a link"));
    }
    File::open(path)
}

/// The file at `path`, `None` when there is none.
fn read_file(path: &Path, max: u64) -> Result<Option<Vec<u8>>, Refusal> {
    let file = match open_file(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(cannot(path, "be opened", &error)),
    };
    if !file.metadata().is_ok_and(|metadata| metadata.is_file()) {
        return Err(unsafe_at(path, "is not a file"));
    }
    let mut bytes = Vec::new();
    file.take(max + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| cannot(path, "be read", &error))?;
    if bytes.len() as u64 > max {
        return Err(unsafe_at(path, "is too large"));
    }
    Ok(Some(bytes))
}

fn read_json<T: serde::de::DeserializeOwned>(path: &Path, max: u64) -> Result<Option<T>, Refusal> {
    read_file(path, max)?
        .map(|bytes| {
            serde_json::from_slice(&bytes).map_err(|_| unsafe_at(path, "cannot be understood"))
        })
        .transpose()
}

fn read_record(folder: &Path) -> Result<Option<Record>, Refusal> {
    read_json(&folder.join(RECORD), MAX_RECORD_BYTES)
}

fn read_documents(folder: &Path) -> Result<Option<Documents>, Refusal> {
    read_json(&folder.join(DOCUMENTS), MAX_DOCUMENTS_BYTES)
}

/// The name of the sample in use, which is a plain name of a sample.
fn read_current(key_folder: &Path) -> Result<Option<String>, Refusal> {
    let path = key_folder.join(CURRENT);
    let Some(bytes) = read_file(&path, 64)? else {
        return Ok(None);
    };
    String::from_utf8(bytes)
        .ok()
        .filter(|name| is_sample_name(name))
        .map(Some)
        .ok_or_else(|| unsafe_at(&path, "does not name a sample"))
}

/// Says whether the Pipeline the command was given, `named`, differs from the one sampled. Only
/// that one is read: an agent can write `sample.json`, so a path in it names nothing to open.
fn mark_changed(record: &mut Record, named: Option<&Path>) {
    if let (Some(sampled), Some(named)) = (&record.pipeline, named) {
        let named = candidate::resolved(named);
        // The file itself: the derived document may be held at its path.
        record.pipeline_changed = named == sampled.path
            && matches!(
                read_file(&named, MAX_DOCUMENTS_BYTES),
                Ok(Some(bytes)) if digest_with_files(&named, &bytes) != sampled.sha256
            );
    }
}

/// The keys of a stage whose text names a file, and the key whose list does.
const STAGE_FILES: [&str; 3] = ["sql", "file", "prompt"];
const STAGE_FILE_LIST: &str = "instructions";

/// The digest of the Pipeline at `path`, of `bytes`, with the files it names.
fn digest_with_files(path: &Path, bytes: &[u8]) -> String {
    let mut text = sha256_hex(bytes);
    let mut room = MAX_DOCUMENTS_BYTES;
    for file in named_files(path, bytes) {
        // One that is not there, or is no file to read, has no digest of its own.
        let digest = match read_file(&file, room) {
            Ok(Some(bytes)) => {
                room -= bytes.len() as u64;
                sha256_hex(&bytes)
            }
            _ => String::new(),
        };
        text.push_str(&format!("\n{}:{digest}", file.display()));
    }
    sha256_hex(text)
}

/// The files the Pipeline at `path` names: those of its stages and its source manifest. Only
/// those below its bundle, or its own folder, so that no Pipeline leads the reader elsewhere.
fn named_files(path: &Path, bytes: &[u8]) -> BTreeSet<PathBuf> {
    let (Ok(document), Some(folder)) = (
        clyote_core::documents::document_value(bytes, "pipeline", path),
        path.parent(),
    ) else {
        return BTreeSet::new();
    };
    let bundle = folder
        .ancestors()
        .find(|folder| folder.file_name().is_some_and(|name| name == "pipelines"))
        .and_then(Path::parent)
        .unwrap_or(folder);
    let mut names = Vec::new();
    for tool in Tool::ALL {
        for stage in stages(&document, tool) {
            stage_files(stage.value, &mut names);
        }
    }
    let manifest = clyote_core::resolve_pipeline_blocks(path, &document)
        .and_then(|blocks| blocks.source_manifest_path);
    let bound = candidate::resolved(bundle);
    names
        .into_iter()
        .map(|name| folder.join(name))
        .chain(manifest)
        .map(|file| candidate::resolved(&file))
        .filter(|file| is_below(file, &bound))
        .collect()
}

/// Every name of a file anywhere in the stage `value`.
fn stage_files<'a>(value: &'a Value, names: &mut Vec<&'a str>) {
    match value {
        Value::Object(fields) => {
            for (key, value) in fields {
                if STAGE_FILES.contains(&key.as_str()) {
                    names.extend(value.as_str());
                }
                if key == STAGE_FILE_LIST {
                    names.extend(
                        value
                            .as_array()
                            .into_iter()
                            .flatten()
                            .filter_map(Value::as_str),
                    );
                }
                stage_files(value, names);
            }
        }
        Value::Array(items) => {
            for item in items {
                stage_files(item, names);
            }
        }
        _ => {}
    }
}

fn is_expired(record: &Record, keep_days: u16, now: DateTime<Utc>) -> bool {
    now.signed_duration_since(record.read_at) > TimeDelta::days(i64::from(keep_days))
}

#[cfg(test)]
#[path = "../tests/unit/samples/tests.rs"]
mod tests;
