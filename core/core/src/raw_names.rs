//! Where a pipeline publishes in the raw area of its destination:
//!
//! ```text
//! [<prefix>/]raw/<raw_path>/<raw_name>/...          a stream's committed data (layout: flat_parts)
//! [<prefix>/]raw/<raw_path>/_files/<raw_name>/...   a stream's landed files
//! ```
//!
//! `raw_path` is the destination's optional field (default: the pipeline ID) and `raw_name` the
//! pipeline stream entry's (default: the stream's name, percent-encoded outside
//! `[A-Za-z0-9_-]`, as its staged directory spells it). The manifest's own stream names are never
//! changed. A name is one path segment of letters, digits, `.`, `_` and `-` that starts with a
//! letter or a digit, so it can never be `_clyote`, `_files` or a dot segment.
//!
//! In the readable folders (`data/<raw_path>/<raw_name>/`) each name is one folder, spelled by
//! [`folder_name`].
//!
//! The table of a stage lies beside the tables of its Pipeline, see [`StageHome`].
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// The stream the owner marker of a stage's own folder names: the folder holds the folders of the
/// stage's tables, so no table takes it.
pub const STAGE_TABLES: &str = "(the tables of the stage)";

/// Where the tables of one stage are published: beside the tables of its Pipeline, in
/// `data/<raw_path>/<table>/`, and in `data/<raw_path>/<stage>/<table>/` for a table whose name is
/// taken. The first publication of a table decides which.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StageHome {
    raw_path: String,
    stage_id: String,
    /// The folder names, in lower case, of the Pipeline's streams and of the tables of its other
    /// stages.
    taken: BTreeSet<String>,
    /// The folder names, in lower case, of the stage's own tables.
    own: BTreeSet<String>,
}

impl StageHome {
    /// The home of the stage `stage_id` of a Pipeline whose raw path is `raw_path`, whose streams
    /// and other stages' tables take the folder names `taken`, and whose own tables take `own`.
    pub fn new(
        raw_path: impl Into<String>,
        stage_id: impl Into<String>,
        taken: impl IntoIterator<Item = String>,
        own: impl IntoIterator<Item = String>,
    ) -> Self {
        let lower = |name: String| name.to_ascii_lowercase();
        Self {
            raw_path: raw_path.into(),
            stage_id: stage_id.into(),
            taken: taken.into_iter().map(lower).collect(),
            own: own.into_iter().map(lower).collect(),
        }
    }

    /// The stage id.
    pub fn stage_id(&self) -> &str {
        &self.stage_id
    }

    /// The raw path of the Pipeline, where a table lies beside the Pipeline's own.
    pub fn beside(&self) -> &str {
        &self.raw_path
    }

    /// The raw path of the stage's own folder, where a table whose name is taken lies.
    pub fn within(&self) -> String {
        format!("{}/{}", self.raw_path, self.stage_id)
    }

    /// Whether no stream of the Pipeline and no table of another stage takes the folder `name`.
    pub fn name_is_free(&self, name: &str) -> bool {
        !self.taken.contains(&name.to_ascii_lowercase())
    }

    /// Whether the stage's own folder can be made: a stream or a table named as the stage would
    /// hold the tables of the stage inside its own folder.
    pub fn stage_folder_is_free(&self) -> bool {
        let stage = self.stage_id.to_ascii_lowercase();
        !self.taken.contains(&stage) && !self.own.contains(&stage)
    }
}

/// The destination field naming the folder below `raw/` (default: the pipeline ID).
pub const RAW_PATH_FIELD: &str = "raw_path";
/// The pipeline stream entry field naming the stream's folder (default: the stream's name).
pub const RAW_NAME_FIELD: &str = "raw_name";
/// The longest raw path or raw name, in bytes.
pub const MAX_RAW_SEGMENT_BYTES: usize = 128;

/// Whether `name` may be a `raw_path` or a `raw_name`: 1 to 128 bytes of letters, digits, `.`, `_`
/// and `-`, starting with a letter or a digit.
pub fn valid_raw_segment(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= MAX_RAW_SEGMENT_BYTES
        && bytes[0].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

/// The longest folder name [`folder_name`] writes, in bytes.
pub const MAX_FOLDER_NAME_BYTES: usize = 128;
/// Hex digits of the name's SHA-256 that end a folder name cut at the longest length.
const FOLDER_DIGEST_DIGITS: usize = 16;

/// The folder that holds what `name` (a raw path, a raw name or a pipeline ID) names, on any file
/// system: one segment, never `.`, `..`, `_files` or a name Windows reserves, at most
/// [`MAX_FOLDER_NAME_BYTES`] long, and different for every different name.
///
/// A usual name is kept as it is. A byte outside `[A-Za-z0-9._%-]`, a leading or trailing dot and
/// the first byte of a reserved name are written `~XX`; a lone `~` is the empty name. A name too
/// long ends `~~<digest of the name>`, which no shorter name can spell, since `~` is otherwise
/// followed by two hex digits.
///
/// Two names that differ only in letter case stay two names here. Where the file system would make
/// them one folder, the folder is refused when it is claimed.
#[must_use]
pub fn folder_name(name: &str) -> String {
    if name.is_empty() {
        return "~".to_owned();
    }
    let reserved = reserved_folder_name(name);
    let last = name.len() - 1;
    let mut units = Vec::with_capacity(name.len());
    for (at, byte) in name.bytes().enumerate() {
        let kept = (byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'%' | b'-' | b'.'))
            && !(byte == b'.' && (at == 0 || at == last))
            && !(reserved && at == 0);
        units.push(if kept {
            char::from(byte).to_string()
        } else {
            format!("~{byte:02X}")
        });
    }
    let folder = units.concat();
    if folder.len() <= MAX_FOLDER_NAME_BYTES {
        return folder;
    }
    let digest = crate::digest::sha256_hex(name.as_bytes());
    let room = MAX_FOLDER_NAME_BYTES - FOLDER_DIGEST_DIGITS - 2;
    let mut cut = String::new();
    for unit in units {
        if cut.len() + unit.len() > room {
            break;
        }
        cut.push_str(&unit);
    }
    format!("{cut}~~{}", &digest[..FOLDER_DIGEST_DIGITS])
}

/// `_files` holds a pipeline's landed files, and Windows reserves the device names, with or
/// without an extension, in any letter case.
fn reserved_folder_name(name: &str) -> bool {
    let stem = name.split('.').next().unwrap_or(name).to_ascii_uppercase();
    let numbered = |device: &str| {
        stem.strip_prefix(device)
            .is_some_and(|rest| rest.len() == 1 && rest.bytes().all(|byte| byte.is_ascii_digit()))
    };
    name.eq_ignore_ascii_case("_files")
        || matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL")
        || numbered("COM")
        || numbered("LPT")
}

/// The folder a stream publishes under when its entry names none: its name (or
/// `<namespace>.<name>`), percent-encoded outside `[A-Za-z0-9_-]`.
pub fn default_raw_name(namespace: Option<&str>, name: &str) -> String {
    let staged = crate::execution::named_stream_dir(namespace, name);
    staged
        .strip_prefix("stream=")
        .map_or(staged.clone(), str::to_owned)
}

/// The raw path of a destination document, or the pipeline ID when it names none.
pub fn raw_path_of(destination: &Value, pipeline_id: &str) -> String {
    destination
        .get(RAW_PATH_FIELD)
        .and_then(Value::as_str)
        .unwrap_or(pipeline_id)
        .to_owned()
}

/// The destination field of a bucket that says where the tables lie: `<path>/<table>/`, as
/// written.
pub const TABLES_PATH_FIELD: &str = "path";

/// The longest `path`.
const MAX_TABLES_PATH: usize = 1024;

/// Whether `path` can be taken exactly as written: relative, with no empty, `.` or `..` segment,
/// every segment a folder name as it is, and none of them the hidden area.
#[must_use]
pub fn valid_tables_path(path: &str) -> bool {
    !path.is_empty()
        && path.len() <= MAX_TABLES_PATH
        && path.split('/').all(|segment| {
            !matches!(segment, "" | "." | "..")
                && !segment.eq_ignore_ascii_case(crate::commit::hidden_area::HIDDEN_AREA)
                && folder_name(segment) == segment
        })
}

/// The folder below `data/` of each step: `data/<step>/<source>/<table>/`.
pub const STREAMS_STEP: &str = "raw";
pub const TRANSFORMED_STEP: &str = "transformed";
pub const ENRICHED_STEP: &str = "enriched";

/// The folder below `data/` of the tables of one step, named `name`.
#[must_use]
pub fn step_folder(step: &str, name: &str) -> String {
    format!("{step}/{name}")
}

/// The step and the name of a folder [`step_folder`] made; `None` for any other folder.
#[must_use]
pub fn split_step(folder: &str) -> Option<(&str, &str)> {
    let (step, name) = folder.split_once('/')?;
    [STREAMS_STEP, TRANSFORMED_STEP, ENRICHED_STEP]
        .contains(&step)
        .then_some((step, name))
}

/// The Pipeline's `source` field that names the folder of its tables.
pub const SOURCE_ALIAS_FIELD: &str = "alias";

/// The folder below `data/` that holds the tables of a Pipeline document: its `source.alias`, or
/// the name of its source, without `official:` and the version, so a new version of the source
/// stays in the folder. `None` when the document names neither.
#[must_use]
pub fn data_folder_of(pipeline: &Value) -> Option<String> {
    let source = pipeline
        .pointer("/extract/source")
        .or_else(|| pipeline.get("source"))?;
    let name = |key: &str| source.get(key).and_then(Value::as_str);
    let found = name(SOURCE_ALIAS_FIELD).or_else(|| {
        let manifest = name("manifest")?;
        let manifest = manifest.strip_prefix("official:").unwrap_or(manifest);
        manifest.split('@').next()
    })?;
    valid_raw_segment(found).then(|| found.to_owned())
}

/// The raw name a pipeline stream entry names, or the default for its stream.
pub fn raw_name_of(entry: Option<&Value>, namespace: Option<&str>, name: &str) -> String {
    entry
        .and_then(|entry| entry.get(RAW_NAME_FIELD))
        .and_then(Value::as_str)
        .map_or_else(|| default_raw_name(namespace, name), str::to_owned)
}

/// The pipeline's stream entry for a stream, matched by name and namespace.
pub fn stream_entry<'a>(
    pipeline: &'a Value,
    namespace: Option<&str>,
    name: &str,
) -> Option<&'a Value> {
    pipeline
        .get("streams")
        .and_then(Value::as_array)?
        .iter()
        .find(|entry| {
            entry.get("name").and_then(Value::as_str) == Some(name)
                && entry.get("namespace").and_then(Value::as_str) == namespace
        })
}

/// The control path of the owner marker of one folder, `<raw_path>/<raw_name>/` under `data/` or
/// `raw/`: the first pipeline and stream that publish there.
pub fn owner_marker_path(raw_path: &str, raw_name: &str) -> String {
    // A folder of the bucket itself (`path`, with a leading `/`) is not the folder of the same
    // name below `data/`.
    match raw_path.strip_prefix('/') {
        Some(path) => format!("owners/_path/{path}/{raw_name}.json"),
        None => format!("owners/{raw_path}/{raw_name}.json"),
    }
}

/// Why a run may not publish to a raw folder: another pipeline or stream owns it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RawFolderClaim {
    /// `<raw_path>/<raw_name>/` belongs to `owner` (pipeline ID and stream key).
    Owned {
        folder: String,
        owner_pipeline: String,
        owner_stream: String,
    },
    /// `<raw_path>/<raw_name>/` differs only in letter case from a folder that is there, and the
    /// two are one folder on macOS and Windows.
    LetterCase { folder: String, existing: String },
    /// `folder` and `other`, the table of another Pipeline, lie one inside the other.
    Nested {
        folder: String,
        other: String,
        owner_pipeline: String,
        owner_stream: String,
    },
    /// The control store could not be read or written, or holds an unreadable marker.
    Unavailable,
}

/// The run's error code when another pipeline or stream owns a raw folder it would publish to.
pub const RAW_FOLDER_OWNED: &str = "raw_folder_owned";

impl std::fmt::Display for RawFolderClaim {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Owned {
                folder,
                owner_pipeline,
                owner_stream,
            } => write!(
                f,
                "{RAW_FOLDER_OWNED}: the folder {folder}/ belongs to pipeline {owner_pipeline}, stream {owner_stream}; give one of the two Pipelines a source.alias, or the stream its own raw_name"
            ),
            Self::LetterCase { folder, existing } => write!(
                f,
                "{RAW_FOLDER_OWNED}: the folder {folder}/ differs only in letter case from {existing}/, which is one folder on macOS and Windows; give one of the two Pipelines a source.alias, or the stream its own raw_name"
            ),
            Self::Nested {
                folder,
                other,
                owner_pipeline,
                owner_stream,
            } => write!(
                f,
                "{RAW_FOLDER_OWNED}: the folder {folder}/ and the folder {other}/ of pipeline {owner_pipeline}, stream {owner_stream}, lie one inside the other; give one of the two Pipelines another path or source.alias"
            ),
            Self::Unavailable => f.write_str("raw_folder_claim_unavailable"),
        }
    }
}

/// What the owner marker of `<raw_path>/<raw_name>/` says: `None` when there is none, and whether
/// it names this pipeline and stream when there is one.
pub fn owns_raw_folder(
    store: &mut (impl crate::commit::CommitControlPort + ?Sized),
    pipeline_id: &str,
    stream: &str,
    raw_path: &str,
    raw_name: &str,
    timeout: std::time::Duration,
) -> Result<Option<bool>, RawFolderClaim> {
    let Some(stored) = store
        .read(&owner_marker_path(raw_path, raw_name), timeout)
        .map_err(|_| RawFolderClaim::Unavailable)?
    else {
        return Ok(None);
    };
    let owner: Value =
        serde_json::from_slice(&stored.bytes).map_err(|_| RawFolderClaim::Unavailable)?;
    Ok(Some(
        owner == serde_json::json!({"pipeline_id": pipeline_id, "stream": stream}),
    ))
}

/// What to do with the owner marker that lies beside the tables.
#[derive(Clone, Copy, Debug)]
pub enum MarkerOp<'a> {
    Read,
    /// Write these bytes only when nothing is there.
    Create(&'a [u8]),
    /// Write `bytes` over `was`, only while that is still what is there.
    Replace {
        was: &'a [u8],
        bytes: &'a [u8],
    },
    /// The markers below the name, which ends in `/`, as one JSON array; `None` when there are
    /// none, and when they cannot be listed.
    Below,
}

/// Claim each `(stream key, raw name)` of `pipeline_id` under `raw_path`, before the run writes:
/// a create-only owner marker in the control store per folder. A folder whose marker names this
/// pipeline and stream is already its own; one that names another is refused, and nothing is
/// written for the folders after it.
pub fn claim_raw_folders(
    store: &mut (impl crate::commit::CommitControlPort + ?Sized),
    pipeline_id: &str,
    raw_path: &str,
    names: &BTreeMap<String, String>,
    timeout: std::time::Duration,
) -> Result<(), RawFolderClaim> {
    for (stream, raw_name) in names {
        let path = owner_marker_path(raw_path, raw_name);
        let mine = serde_json::json!({"pipeline_id": pipeline_id, "stream": stream});
        let bytes = serde_json::to_vec(&mine).map_err(|_| RawFolderClaim::Unavailable)?;
        let owner = match store.read(&path, timeout) {
            Ok(Some(stored)) => stored.bytes,
            Ok(None) => match store.create_immutable(&path, bytes.clone(), timeout) {
                Ok(_) => continue,
                // Another run created it first: read what it says.
                Err(_) => {
                    store
                        .read(&path, timeout)
                        .ok()
                        .flatten()
                        .ok_or(RawFolderClaim::Unavailable)?
                        .bytes
                }
            },
            Err(_) => return Err(RawFolderClaim::Unavailable),
        };
        let owner: Value =
            serde_json::from_slice(&owner).map_err(|_| RawFolderClaim::Unavailable)?;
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

#[cfg(test)]
#[path = "../tests/unit/raw_names/tests.rs"]
mod tests;
