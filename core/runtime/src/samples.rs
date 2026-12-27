//! The sample area: where the rows of `run --sample` are kept, on this machine alone, and how the
//! other commands read them.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use clyote_core::candidate;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Why a sample could not be made or read.
pub use crate::config_location::Refusal;

pub const NOT_FOUND: &str = "CLY-SAMPLE-NOT-FOUND";
pub const REPLACED: &str = "CLY-SAMPLE-REPLACED";
pub const IN_PLACE: &str = "CLY-SAMPLE-IN-PLACE";
pub const UNSAFE: &str = "CLY-SAMPLE-UNSAFE";
pub const SOURCE_NEEDS_PIPELINE: &str = "CLY-SOURCE-NEEDS-PIPELINE";

/// The hidden option of the commands that write or read a sample for their parent.
pub const OPTION: &str = "--sample-folder";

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

/// The Pipeline file a sample was made from, and the digest of its bytes then.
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

/// A sample being made. Dropped before [`Writing::finish`], its folder is deleted.
#[derive(Debug)]
pub struct Writing {
    folder: PathBuf,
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
    /// `None` while the sample is being made.
    pub record: Option<Record>,
    pub held: candidate::Held,
}

fn not_built() -> Refusal {
    Refusal::new(NOT_FOUND, "Samples are not built yet.")
}

impl PipelineFile {
    #[must_use]
    pub fn of(path: &Path, bytes: &[u8]) -> Self {
        use sha2::{Digest, Sha256};
        Self {
            path: candidate::resolved(path),
            sha256: hex::encode(Sha256::digest(bytes)),
        }
    }
}

impl Writing {
    #[must_use]
    pub fn folder(&self) -> &Path {
        &self.folder
    }

    /// Where the sample's rows are written.
    #[must_use]
    pub fn store(&self) -> PathBuf {
        self.folder.join("store")
    }

    /// Writes `documents.json`: the derived Pipeline at the path it is held at, and the documents
    /// held beside it, which are all below [`Self::folder`].
    ///
    /// # Errors
    /// The file cannot be written.
    pub fn save_documents(
        &self,
        _pipeline: &Path,
        _document: &[u8],
        _beside: &[(PathBuf, Vec<u8>)],
    ) -> Result<(), Refusal> {
        Err(not_built())
    }

    /// Writes `sample.json` and makes this sample the one in use.
    ///
    /// # Errors
    /// The files cannot be written.
    pub fn finish(self, _record: Record) -> Result<(), Refusal> {
        Err(not_built())
    }
}

/// Where the sample of the Pipeline at `pipeline` is kept. `None` for a Pipeline that is not a
/// file of a folder of this machine, and for `--source`: the user's own folder.
///
/// # Errors
/// The settings are wrong, or there is no folder to keep samples in.
pub fn place_of(_pipeline: Option<&Path>) -> Result<Place, Refusal> {
    Err(not_built())
}

/// A new folder for a sample of `key`, locked while it is written.
///
/// # Errors
/// The area cannot be used safely.
pub fn begin(_place: &Place, _key: &Key) -> Result<Writing, Refusal> {
    Err(not_built())
}

/// The sample in use for `key`, if there is one.
///
/// # Errors
/// The area cannot be used safely.
pub fn current(_place: &Place, _key: &Key) -> Result<Option<Found>, Refusal> {
    Err(not_built())
}

/// Checks the sample in `folder` and holds its documents. `pipeline` is the path the command was
/// given, where the derived Pipeline is held in place of the recorded one.
///
/// # Errors
/// The folder is gone, is not safe, or would read or write outside itself.
pub fn open(_folder: &Path, _pipeline: Option<&Path>) -> Result<Opened, Refusal> {
    Err(not_built())
}

/// Refuses a Pipeline document that writes anywhere but `store`.
///
/// # Errors
/// Its destination, or a part of a stage, leads elsewhere.
pub fn only_writes_in(_document: &Value, _store: &Path) -> Result<(), Refusal> {
    Err(not_built())
}

/// Deletes the samples of the area that are old or no longer in use. Silent.
pub fn sweep(_place: &Place) {}

/// Deletes the sample of `key`; whether there was one.
///
/// # Errors
/// It cannot be deleted.
pub fn remove(_place: &Place, _key: &Key) -> std::io::Result<bool> {
    Err(std::io::Error::other(not_built().message))
}

impl Record {
    /// The line a person reads before the rows.
    #[must_use]
    pub fn line(&self) -> String {
        String::new()
    }

    /// The key `sample` a program reads.
    #[must_use]
    pub fn to_json(&self) -> Value {
        Value::Null
    }
}
