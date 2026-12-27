//! `layout: flat_parts`: after a commit, the committed objects of each stream are copied inside
//! their store to a flat, stable prefix that a plain external table can read,
//!
//! ```text
//! [<prefix>/]data/<raw_path>/<raw_name>/[dt=YYYY-MM-DD/]part-<number>.<avro|parquet|csv|orc|jsonl>
//! ```
//!
//! (`raw_path` and `raw_name` default to the pipeline ID and the stream's name; see
//! `clyote_core::raw_names`), and only committed objects ever appear there. The commit pointer stays the one source of truth:
//! the published prefix mirrors each stream's committed view.
//!
//! A stream may be published under `raw/` instead of `data/`, with the two names as they are. It
//! stays there ([`Area`]): its record says where it is, and a stream with no record yet joins the
//! rest of its pipeline, so nothing moves and no table is ever half in each.
//!
//! Names are deterministic. The `<number>` counts within its folder: the stream's root, or one `dt=`
//! day. A stream's view is a list of objects, oldest first; an append adds to its end and every other
//! change (an overwrite, a deduplicating merge, a repartition) replaces it with new objects. Each new
//! object takes the next number of its own folder, so a new day starts at zero and a second part in a
//! day takes one. A folder's counter never goes back: a number is never reused, so a name a reader saw
//! never later holds other bytes, and a copy left behind by an earlier list cannot take a current name.
//! A small control record per stream (`pipelines/<pipeline>/flat-parts/<stream>.json`, written with
//! compare-and-swap) keeps each folder's counter, the numbers the current list holds, how many positions
//! are named and copied, and the identity of the last one, which is how a replaced list is told from a
//! longer one. See [`FlatPartsState`] for the fields.
//!
//! Every copy is server side, pinned to the committed generation and create-only. A copy that finds
//! its name taken checks that the object there holds exactly the committed bytes, so a retry, a
//! second publisher or a run that finishes what a crashed one began writes nothing twice and never
//! overwrites. Names of a replaced list are deleted only after the new list is complete, so a
//! reader can briefly see both, never neither.
//!
//! A stream with no record numbers from zero, so its folder must hold no file this layout names (a
//! part, or the compacted file of a day): new rows would lie beside those without a word wherever
//! no name collided. Such a folder is not published into and nothing in it is deleted: the stream
//! reports [`NAME_TAKEN`] until a person moves the folder away. The record is written before the
//! first copy, so a publisher that stopped half way never leads here.
use clyote_core::Diagnostic;
use clyote_core::commit::{
    CasResult, CommitControlPort, CommitError, CommitPointer, ObjectRef, StagedListing, StreamView,
    parse_pointer_object, pointer_path, view_len, view_objects_range,
};
use clyote_core::raw_names::{MarkerOp, RawFolderClaim};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// The destination field that chooses where committed data is readable.
pub const LAYOUT_FIELD: &str = "layout";
/// The layout of an earlier release, which kept the committed objects where they were staged. It
/// is read, and a destination that publishes data folders writes them all the same.
pub const STAGING_LAYOUT: &str = "staging";
/// The layout this module publishes.
pub const FLAT_PARTS_LAYOUT: &str = "flat_parts";
/// The destination field that publishes a zero-row Parquet part when a stream commits an empty view.
pub const EMPTY_PART_FIELD: &str = "empty_part";
/// The directory published data lies under, beside the hidden area.
pub const DATA_AREA: &str = "data";
/// The other directory published data lies under, which a stream published there keeps.
pub const RAW_AREA: &str = "raw";
/// The hive partition key of a date-partitioned stream's published objects.
pub const DAY_KEY: &str = "dt";
/// The deterministic hive partition day for a date-partitioned stream's zero-row empty part.
pub const EMPTY_PARTITION_DAY: &str = "1970-01-01";
/// Digits of a published part number. A larger number is written in full, so it stays unique.
/// The least digits of the number in a file name, and of the `part-` names of an earlier release.
const SEQUENCE_DIGITS: usize = 4;
const EARLIER_SEQUENCE_DIGITS: usize = 8;
/// The schema version of the publication record of a stream under `raw/`: per-folder numbers and
/// their counters.
const STATE_SCHEMA_VERSION: u32 = 2;
/// The schema version of the record of a stream under `data/`. A release that only knows `raw/`
/// refuses it instead of publishing the stream a second time there.
const DATA_STATE_SCHEMA_VERSION: u32 = 3;
/// The versions of a record whose list may hold names that carry their run. A release that only
/// knows `part-` names refuses them instead of mixing its files with these.
const NAMED_STATE_SCHEMA_VERSION: u32 = 4;
const NAMED_DATA_STATE_SCHEMA_VERSION: u32 = 5;
/// The longest a publication copies without saving how far it got.
const SAVE_EVERY: Duration = Duration::from_secs(30);
/// View positions read and copied per batch, so a large view never sits in memory at once.
const COPY_WINDOW: u64 = 1_000;
/// The most objects one stream's published prefix may list when old names are retired.
pub(crate) const MAX_LISTED_OBJECTS: usize = 1_000_000;
/// The staged directory that carries a date-partitioned object's day.
const STAGED_DAY_PREFIX: &str = "partition_date=";
const LAYOUT_POINTER: &str = "/layout";
const EMPTY_PART_POINTER: &str = "/empty_part";
const LAYOUT_INVALID: &str = "CLY-DESTINATION-LAYOUT-INVALID";
const LAYOUT_WITH_ICEBERG: &str = "CLY-DESTINATION-LAYOUT-WITH-ICEBERG";
const EMPTY_PART_INVALID: &str = "CLY-DESTINATION-EMPTY-PART-INVALID";
const PREFIX_RESERVED: &str = "CLY-DESTINATION-PREFIX-RESERVED";

fn refusal(code: &'static str, path: &str, message: &'static str) -> Diagnostic {
    Diagnostic {
        http_error: None,
        code,
        document: "destination",
        path: path.to_owned(),
        message,
    }
}

/// Whether the committed tables of the destination are published as plain files
/// ([`clyote_core::destinations::declares_data_folders`]).
pub fn declares_flat_parts(destination: &Value) -> bool {
    clyote_core::destinations::declares_data_folders(destination)
}

/// Whether the destination asks for a zero-row Parquet part when a stream commits an empty view.
pub fn declares_empty_part(destination: &Value) -> bool {
    destination.get(EMPTY_PART_FIELD).and_then(Value::as_bool) == Some(true)
}

/// The rules of `layout`, `empty_part` and of a prefix that would collide with the hidden area.
pub fn validate_layout(destination: &Value) -> Vec<Diagnostic> {
    let mut errors = Vec::new();
    match destination.get(LAYOUT_FIELD) {
        None => {}
        Some(value) if value.as_str() == Some(STAGING_LAYOUT) => {}
        Some(value) if value.as_str() == Some(FLAT_PARTS_LAYOUT) => {
            if destination.get("table").and_then(Value::as_str) == Some("iceberg") {
                errors.push(refusal(
                    LAYOUT_WITH_ICEBERG,
                    LAYOUT_POINTER,
                    "layout flat_parts publishes plain files; an Iceberg table already makes the committed data readable, so the two are not combined.",
                ));
            }
        }
        Some(_) => errors.push(refusal(
            LAYOUT_INVALID,
            LAYOUT_POINTER,
            "layout must be staging or flat_parts.",
        )),
    }
    match destination.get(EMPTY_PART_FIELD) {
        None | Some(Value::Bool(false)) => {}
        Some(Value::Bool(true)) => {
            if !declares_flat_parts(destination)
                || destination.get("format").and_then(Value::as_str) != Some("parquet")
            {
                errors.push(refusal(
                    EMPTY_PART_INVALID,
                    EMPTY_PART_POINTER,
                    "empty_part requires format parquet and a table that is not iceberg.",
                ));
            }
        }
        Some(_) => errors.push(refusal(
            EMPTY_PART_INVALID,
            EMPTY_PART_POINTER,
            "empty_part must be a boolean and requires format parquet and a table that is not \
             iceberg.",
        )),
    }
    if destination
        .get("prefix")
        .and_then(Value::as_str)
        .is_some_and(clyote_core::commit::hidden_area::reserved_prefix)
    {
        errors.push(refusal(
            PREFIX_RESERVED,
            "/prefix",
            "A prefix may not start with _clyote, the hidden area.",
        ));
    }
    errors
}

/// Zero-row Parquet payload to publish when `empty_part: true` and a stream's committed view is
/// empty.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EmptyPart {
    /// Whether the stream is date-partitioned (`dt=1970-01-01/part-<seq>.parquet`).
    pub partitioned: bool,
    pub bytes: Vec<u8>,
}

/// One selected stream to publish: its key in the commit pointer and its raw name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlatStream {
    pub key: String,
    /// The stream's folder below `raw/<raw_path>/`: its `raw_name`, or by default its
    /// percent-encoded name (`clyote_core::raw_names::default_raw_name`).
    pub dir: String,
    /// When `empty_part` is enabled, the zero-row Parquet part to publish for a committed empty view.
    pub empty_part: Option<EmptyPart>,
    /// The raw path the stream's folder lies under when it is not the target's: a stage's table
    /// beside the tables of its Pipeline (see [`stage_table`]). A stream with no record yet is
    /// published there, and its record keeps it.
    pub home: Option<String>,
}

/// The directory a stream is published under.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Area {
    /// `raw/<raw_path>/<raw_name>/`.
    #[default]
    Raw,
    /// `data/<raw_path>/<raw_name>/`, the readable folders.
    Data,
}

impl Area {
    fn is_raw(&self) -> bool {
        *self == Self::Raw
    }

    fn schema_version(self) -> u32 {
        match self {
            Self::Raw => NAMED_STATE_SCHEMA_VERSION,
            Self::Data => NAMED_DATA_STATE_SCHEMA_VERSION,
        }
    }

    /// Whether a record of `version` is one this build reads for this area.
    fn reads(self, version: u32) -> bool {
        version == self.schema_version()
            || version
                == match self {
                    Self::Raw => STATE_SCHEMA_VERSION,
                    Self::Data => DATA_STATE_SCHEMA_VERSION,
                }
    }
}

/// The default folder of a stream: its name, or `<namespace>.<name>`, percent-encoded outside
/// `[A-Za-z0-9_-]`, the same spelling the staged directory uses after its `stream=`.
pub fn raw_stream_dir(namespace: Option<&str>, name: &str) -> String {
    clyote_core::raw_names::default_raw_name(namespace, name)
}

/// `[<prefix>/]raw/<raw_path>/<raw_name>/`: everything a stream publishes lies under it.
pub fn raw_stream_prefix(prefix: &str, raw_path: &str, dir: &str) -> String {
    [prefix.trim_matches('/'), RAW_AREA, raw_path, dir]
        .into_iter()
        .filter(|segment| !segment.is_empty())
        .collect::<Vec<_>>()
        .join("/")
        + "/"
}

/// `[<prefix>/]data/<raw_path>/<raw_name>/`, or its `raw/` folder: the
/// folder of one stream in `area`. Under `data/` each name is spelled by
/// [`clyote_core::raw_names::folder_name`]; a `raw_path` with a `/` is one folder inside another,
/// which only a stage's table has ([`stage_table`]).
pub fn published_prefix(prefix: &str, area: Area, raw_path: &str, dir: &str) -> String {
    match area {
        Area::Raw => raw_stream_prefix(prefix, raw_path, dir),
        Area::Data => {
            // A folder written with a leading `/` is one of the bucket itself (`path`).
            let data = if raw_path.starts_with('/') {
                ""
            } else {
                DATA_AREA
            };
            let raw_path = raw_path
                .split('/')
                .filter(|segment| !segment.is_empty())
                .map(clyote_core::raw_names::folder_name)
                .collect::<Vec<_>>()
                .join("/");
            let dir = clyote_core::raw_names::folder_name(dir);
            [prefix.trim_matches('/'), data, &raw_path, &dir]
                .into_iter()
                .filter(|segment| !segment.is_empty())
                .collect::<Vec<_>>()
                .join("/")
                + "/"
        }
    }
}

/// The published name of a zero-row Parquet part at `number`: under the stream prefix, and
/// under `dt=1970-01-01/` when the stream is date-partitioned so Hive-partitioned readers match it.
pub fn empty_part_name(stream_prefix: &str, partitioned: bool, run: &str, number: u64) -> String {
    let day = if partitioned {
        format!("{DAY_KEY}={EMPTY_PARTITION_DAY}/")
    } else {
        String::new()
    };
    format!("{stream_prefix}{day}{run}-{number:0SEQUENCE_DIGITS$}.parquet")
}

/// The published name of a committed object at `number` within its folder: under the stream prefix,
/// its day directory when it was staged under one, and its own extension.
pub fn part_name(
    stream_prefix: &str,
    staged: &str,
    run: &str,
    number: u64,
) -> Result<String, CommitError> {
    let folder = staged_folder(staged)?;
    let extension = staged_extension(staged)?;
    let day = if folder.is_empty() {
        String::new()
    } else {
        format!("{DAY_KEY}={folder}/")
    };
    Ok(format!(
        "{stream_prefix}{day}{run}-{number:0SEQUENCE_DIGITS$}.{extension}"
    ))
}

/// The folder a staged object publishes into, below the stream prefix: its day (`YYYY-MM-DD`), or
/// the empty string for an object staged without a day, which lies in the stream's root.
pub(crate) fn staged_folder(staged: &str) -> Result<String, CommitError> {
    let mut segments = staged.rsplit('/');
    segments.next().ok_or(CommitError::InvalidPointer)?;
    match segments
        .next()
        .and_then(|dir| dir.strip_prefix(STAGED_DAY_PREFIX))
    {
        Some(day) if valid_day(day) => Ok(day.to_owned()),
        Some(_) => Err(CommitError::InvalidPointer),
        None => Ok(String::new()),
    }
}

/// The extension of a staged object, which must be one this layout publishes.
fn staged_extension(staged: &str) -> Result<&str, CommitError> {
    let file = staged
        .rsplit('/')
        .next()
        .ok_or(CommitError::InvalidPointer)?;
    file.rsplit_once('.')
        .map(|(_, extension)| extension)
        .filter(|extension| matches!(*extension, "avro" | "parquet" | "csv" | "orc" | "jsonl"))
        .ok_or(CommitError::InvalidPointer)
}

/// The number a folder takes next: its entry in `counters`, or zero for a folder with none.
fn counter(counters: &BTreeMap<String, u64>, folder: &str) -> u64 {
    counters.get(folder).copied().unwrap_or(0)
}

/// Takes the next number of `folder` and advances its counter.
fn take_number(counters: &mut BTreeMap<String, u64>, folder: &str) -> Result<u64, CommitError> {
    let number = counter(counters, folder);
    let next = number.checked_add(1).ok_or(CommitError::InvalidManifest)?;
    counters.insert(folder.to_owned(), next);
    Ok(number)
}

/// Numbers one window of a list in view order: each object takes the next number of its folder,
/// and a folder new to the list records the number its first object takes in `first`.
fn number_objects(
    counters: &mut BTreeMap<String, u64>,
    first: &mut BTreeMap<String, u64>,
    objects: &[ObjectRef],
) -> Result<(), CommitError> {
    for object in objects {
        let folder = staged_folder(&object.path)?;
        let number = take_number(counters, &folder)?;
        first.entry(folder).or_insert(number);
    }
    Ok(())
}

pub(crate) fn valid_day(day: &str) -> bool {
    let bytes = day.as_bytes();
    bytes.len() == 10
        && bytes.iter().enumerate().all(|(index, byte)| match index {
            4 | 7 => *byte == b'-',
            _ => byte.is_ascii_digit(),
        })
}

/// A published name under a stream prefix: its day directory, its number and its extension.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedName {
    pub day: Option<String>,
    pub number: u64,
    pub extension: String,
}

impl PublishedName {
    /// The folder the name lies in: its day, or the empty string for the stream's root.
    pub(crate) fn folder(&self) -> String {
        self.day.clone().unwrap_or_default()
    }
}

/// The parts of a published name under `stream_prefix`, when it is one this layout writes:
/// `[dt=D/]part-<number>.<ext>`. Prune and the retirement of a replaced list use it; a compacted
/// file is named by the compaction record instead, and any other name is left alone.
pub fn published_name(stream_prefix: &str, name: &str) -> Option<PublishedName> {
    let rest = name.strip_prefix(stream_prefix)?;
    let (day, file) = match rest.split_once('/') {
        Some((day, file)) => (
            Some(
                day.strip_prefix(DAY_KEY)
                    .and_then(|day| day.strip_prefix('='))
                    .filter(|day| valid_day(day))?
                    .to_owned(),
            ),
            file,
        ),
        None => (None, rest),
    };
    let (stem, extension) = file.rsplit_once('.')?;
    if !matches!(extension, "avro" | "parquet" | "csv" | "orc" | "jsonl") {
        return None;
    }
    let sequence = |digits: &str, least: usize| {
        (digits.len() >= least && digits.bytes().all(|byte| byte.is_ascii_digit()))
            .then(|| digits.parse::<u64>().ok())
            .flatten()
    };
    let number = match stem.strip_prefix("part-") {
        Some(digits) => sequence(digits, EARLIER_SEQUENCE_DIGITS)?,
        None => {
            let (run, digits) = stem.rsplit_once('-')?;
            names_a_run(run).then_some(())?;
            sequence(digits, SEQUENCE_DIGITS)?
        }
    };
    Some(PublishedName {
        day,
        number,
        extension: extension.to_owned(),
    })
}

/// The hexadecimal or other characters of a run id that a file name carries.
const RUN_ID_CHARS: usize = 8;

/// The length of the start of a run as a file name spells it, `20261227T130050Z`.
const STAMP_CHARS: usize = 16;

/// Whether `text` is the `<UTC start>-<run>` part of a file name.
fn names_a_run(text: &str) -> bool {
    let Some((stamp, run)) = text.split_at_checked(STAMP_CHARS) else {
        return false;
    };
    stamp
        .bytes()
        .enumerate()
        .all(|(position, byte)| match position {
            8 => byte == b'T',
            15 => byte == b'Z',
            _ => byte.is_ascii_digit(),
        })
        && run
            .strip_prefix('-')
            .is_some_and(|run| !run.is_empty() && run.chars().count() <= RUN_ID_CHARS)
}

/// `20261227T130050Z` from a time (`2026-12-27T13:00:50.1Z`).
fn stamp(started: &str) -> Option<String> {
    let stamp = started
        .get(..19)?
        .chars()
        .filter(|character| !matches!(character, '-' | ':'))
        .chain(['Z'])
        .collect::<String>();
    names_a_run(&format!("{stamp}-r")).then_some(stamp)
}

/// The run and attempt that staged the object at `path`.
fn staged_by(pipeline_id: &str, path: &str) -> Option<(String, String)> {
    let segments = path.split('/').collect::<Vec<_>>();
    segments
        .windows(5)
        .find(|window| {
            window[0] == clyote_core::commit::hidden_area::HIDDEN_AREA
                && window[1] == "staging"
                && window[2] == pipeline_id
        })
        .map(|window| (window[3].to_owned(), window[4].to_owned()))
}

/// When the run `run` started, as the pointer holds it while the run is active and as its records
/// hold it after. Never the clock.
fn started<C: CommitControlPort + ?Sized>(
    control: &mut C,
    pipeline_id: &str,
    pointer: &CommitPointer,
    (run, attempt): &(String, String),
    timeout: Duration,
) -> Result<Option<String>, CommitError> {
    let active = pointer
        .active_run
        .as_ref()
        .filter(|active| active.run_id == *run && active.attempt_id == *attempt)
        .and_then(|active| active.created_at)
        .and_then(|created| stamp(&created.format("%Y-%m-%dT%H:%M:%S").to_string()));
    if active.is_some() {
        return Ok(active);
    }
    for area in ["commits", "outcomes", "maintenance"] {
        let path = format!("{area}/{pipeline_id}/{run}/{attempt}.json");
        let recorded = control.read(&path, timeout)?.and_then(|record| {
            let record: Value = serde_json::from_slice(&record.bytes).ok()?;
            stamp(record.get("created_at")?.as_str()?)
        });
        if recorded.is_some() {
            return Ok(recorded);
        }
    }
    Ok(None)
}

/// The key and the `<UTC start>-<run>` label of the files of the run that staged `staged`; for a
/// path that names no run, and for no object (the zero-row part), of the newest commit that holds
/// it. A label the record holds already is the one, so an object keeps its name.
fn label_of<C: CommitControlPort + ?Sized>(
    control: &mut C,
    pipeline_id: &str,
    pointer: &CommitPointer,
    labels: &BTreeMap<String, String>,
    staged: Option<&str>,
    timeout: Duration,
) -> Result<(String, String), CommitError> {
    let committed = || {
        pointer
            .history
            .iter()
            .rev()
            .find(|entry| {
                staged.is_none_or(|path| entry.objects.iter().any(|object| object.path == path))
            })
            .map(|entry| (entry.run_id.clone(), entry.attempt_id.clone()))
    };
    let run = staged
        .and_then(|path| staged_by(pipeline_id, path))
        .or_else(committed)
        .ok_or(CommitError::InvalidPointer)?;
    let key = format!("{}/{}", run.0, run.1);
    if let Some(label) = labels.get(&key) {
        return Ok((key, label.clone()));
    }
    let mut stamp = started(control, pipeline_id, pointer, &run, timeout)?;
    if stamp.is_none()
        && let Some(committed) = committed().filter(|committed| *committed != run)
    {
        stamp = started(control, pipeline_id, pointer, &committed, timeout)?;
    }
    // With no record there is no start to name the file after: it stays pending.
    let stamp = stamp.ok_or(CommitError::InvalidManifest)?;
    let short = run.0.chars().take(RUN_ID_CHARS).collect::<String>();
    Ok((key, format!("{stamp}-{short}")))
}

/// The files under `stream_prefix` that already hold a number this list has not finished copying,
/// by folder and number, in either form of name.
fn copied_already<D: PublishedObjectPort + ?Sized>(
    data: &mut D,
    stream_prefix: &str,
    list: &FlatPartsState,
    timeout: Duration,
) -> Result<BTreeMap<(String, u64), String>, CommitError> {
    Ok(data
        .list_published(stream_prefix, MAX_LISTED_OBJECTS, timeout)?
        .into_iter()
        .filter_map(|object| {
            let name = published_name(stream_prefix, &object.path)?;
            let folder = name.folder();
            (counter(&list.cursor, &folder) <= name.number
                && name.number < counter(&list.next, &folder))
            .then_some(((folder, name.number), object.path))
        })
        .collect())
}

/// The control path of a stream's publication record.
pub fn state_path(pipeline_id: &str, dir: &str) -> String {
    format!("pipelines/{pipeline_id}/flat-parts/{dir}.json")
}

/// Exact identity of one view object.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishedIdentity {
    pub path: String,
    pub generation: u64,
}

impl From<&ObjectRef> for PublishedIdentity {
    fn from(object: &ObjectRef) -> Self {
        Self {
            path: object.path.clone(),
            generation: object.generation,
        }
    }
}

/// What a stream has published, in the control store.
///
/// The current list's positions `0..count` are published under per-folder numbers. Each folder has a counter in
/// `next`: the number its next object takes, one above the highest number the folder ever held, so
/// no number is reused. `first` records where the current list starts in each folder it holds, so a
/// name of the list lies in `first..next` and any name below `first` belongs to an earlier list.
/// `cursor` is the counter at the copy's resume point, so a copy cut short numbers the rest the same
/// way when it resumes. The record is written before any copy that depends on it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlatPartsState {
    pub schema_version: u32,
    pub pipeline_id: String,
    pub stream: String,
    /// The pointer generation the record was written from. A publisher holding an older pointer
    /// stops: a newer one already published.
    pub pointer_generation: u64,
    /// The run that committed that pointer's newest entry.
    pub run_id: Option<String>,
    /// The identity of the current list, which moves past the previous list's positions each time
    /// the list is replaced.
    pub base: u64,
    /// View positions named: the current list's objects at `0..count`.
    pub count: u64,
    /// The first `verified` of them are copied and checked.
    pub verified: u64,
    /// The view object at position `count - 1`, which tells a longer view from a replaced one.
    pub last: Option<PublishedIdentity>,
    /// Names of an earlier list may still exist and must be deleted.
    pub retire: bool,
    /// Whether `count == 1` names a zero-row Parquet empty part at `first` (with `last == None`)
    /// rather than a committed object in the stream's view.
    #[serde(default)]
    pub empty_part: bool,
    /// Per folder (`""` for the stream's root, `YYYY-MM-DD` for a day): the number the folder's next
    /// object takes, after the positions `0..count`. Never lowered, so a number is never reused.
    #[serde(default)]
    pub next: BTreeMap<String, u64>,
    /// Per folder: the number the folder's next object takes at the copy's resume point.
    #[serde(default)]
    pub cursor: BTreeMap<String, u64>,
    /// Per folder of the current list: the number its first object takes.
    #[serde(default)]
    pub first: BTreeMap<String, u64>,
    /// Per folder, the numbers `[from, to)` that a publication of an earlier list reserved and did
    /// not finish copying when the list was replaced. A copy that publication's client gave up on may
    /// still reach the store, under one of these names, below the current list's first number. The
    /// ranges are probed by name, by a later publication, and dropped once probed. Empty in the
    /// normal case, and then absent from the record.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub at_risk: BTreeMap<String, (u64, u64)>,
    /// Where the stream is published. It never changes. Absent for `raw/`.
    #[serde(default, skip_serializing_if = "Area::is_raw")]
    pub area: Area,
    /// The raw path the stream's folder lies under when it is not the target's: a stage's table
    /// beside the tables of its Pipeline. It never changes. Only under `data/`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub home: Option<String>,
    /// The `<UTC start>-<run>` label of each run (`<run>/<attempt>`) whose files are being
    /// copied, written before the first copy, so that a later attempt names them the same. Empty
    /// once the list is verified, and then absent from the record.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
}

impl FlatPartsState {
    /// The record of a stream that has published nothing.
    pub fn empty(pipeline_id: &str, stream: &str) -> Self {
        Self {
            schema_version: STATE_SCHEMA_VERSION,
            pipeline_id: pipeline_id.to_owned(),
            stream: stream.to_owned(),
            pointer_generation: 0,
            run_id: None,
            base: 0,
            count: 0,
            verified: 0,
            last: None,
            retire: false,
            empty_part: false,
            next: BTreeMap::new(),
            cursor: BTreeMap::new(),
            first: BTreeMap::new(),
            at_risk: BTreeMap::new(),
            area: Area::Raw,
            home: None,
            labels: BTreeMap::new(),
        }
    }

    /// Places a stream that has published nothing.
    fn place(&mut self, area: Area) {
        self.area = area;
        self.schema_version = area.schema_version();
    }

    /// The folder the stream of this record is published in.
    fn folder(&self, prefix: &str, raw_path: &str, dir: &str) -> String {
        let raw_path = self.home.as_deref().unwrap_or(raw_path);
        published_prefix(prefix, self.area, raw_path, dir)
    }

    /// Whether every named object is copied, no old name is left and no range of a replaced
    /// list's unfinished copies is left to probe.
    pub fn complete(&self) -> bool {
        self.verified == self.count && !self.retire && self.at_risk.is_empty()
    }

    /// The numbers the publication of this record had reserved and not yet copied, per folder: what
    /// a copy cut short may still deliver once the list is replaced.
    fn unfinished_ranges(&self) -> BTreeMap<String, (u64, u64)> {
        if self.verified >= self.count {
            return BTreeMap::new();
        }
        self.next
            .iter()
            .filter_map(|(folder, to)| {
                let from = counter(&self.cursor, folder);
                (from < *to).then(|| (folder.clone(), (from, *to)))
            })
            .collect()
    }

    /// Whether a published name belongs to the current list.
    pub(crate) fn holds_current(&self, name: &PublishedName) -> bool {
        let folder = name.folder();
        self.first
            .get(&folder)
            .is_some_and(|start| *start <= name.number && name.number < self.counter_of(&folder))
    }

    /// Whether a name outside the current list may be pruned: any published name under `raw/`,
    /// and under `data/` only a number this record handed out.
    pub(crate) fn may_delete(&self, name: &PublishedName) -> bool {
        self.area == Area::Raw || name.number < self.counter_of(&name.folder())
    }

    /// The number a folder's list ends before: the names of a folder below this number that are not
    /// the current list's belong to an earlier list and may be deleted. A folder the list does not
    /// hold has no current names, so everything below its counter is earlier.
    pub(crate) fn superseded_below(&self, folder: &str) -> u64 {
        self.first
            .get(folder)
            .copied()
            .unwrap_or_else(|| self.counter_of(folder))
    }

    /// The counter of a folder: the number its next object takes.
    fn counter_of(&self, folder: &str) -> u64 {
        counter(&self.next, folder)
    }

    /// Whether every folder key is the stream's root or a valid day.
    fn folders_valid(&self) -> bool {
        [&self.first, &self.next, &self.cursor]
            .into_iter()
            .flat_map(|map| map.keys())
            .chain(self.at_risk.keys())
            .all(|folder| folder.is_empty() || valid_day(folder))
    }
}

/// Copies and deletions in the bucket that holds the committed objects.
pub trait PublishedObjectPort {
    /// Copy exactly the committed `source` to `name` inside the store, only when nothing is at
    /// `name`. `Some(generation)` when it was created; `None` when `name` already existed.
    fn copy_create_only(
        &mut self,
        source: &ObjectRef,
        name: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError>;

    /// Whether the object at `name` holds exactly `bytes` bytes with this SHA-256.
    fn holds_exactly(
        &mut self,
        name: &str,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<bool, CommitError>;

    /// Every object under `prefix`, failing past `max_objects`.
    fn list_published(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError>;

    /// Delete exactly this generation; `false` when it is already gone.
    fn delete_published(
        &mut self,
        name: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError>;

    /// The bytes of exactly this generation of `name`, `None` when it is gone. Compaction reads
    /// the files it merges with it.
    fn read_published(
        &mut self,
        _name: &str,
        _generation: u64,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        Err(CommitError::StoreFailure)
    }

    /// Create `name` with `bytes`, only when nothing is there, and return its generation. An
    /// object already holding exactly these bytes is the result of an earlier attempt and is
    /// returned as it is; any other object at `name` is an error.
    fn put_create_only(
        &mut self,
        _name: &str,
        _bytes: Vec<u8>,
        _timeout: Duration,
    ) -> Result<u64, CommitError> {
        Err(CommitError::StoreFailure)
    }

    /// The owner marker of a data folder beside the tables ([`claim::delivery_marker`]): do
    /// `op` on `name` and give what is there afterwards. `None` when nothing is there, and, the
    /// default, for a destination that keeps no such marker.
    fn marker(
        &mut self,
        _name: &str,
        _op: clyote_core::raw_names::MarkerOp<'_>,
        _timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        Ok(None)
    }
}

/// A publication port chosen at run time, as a destination's type chooses it.
impl<P: PublishedObjectPort + ?Sized> PublishedObjectPort for Box<P> {
    fn copy_create_only(
        &mut self,
        source: &ObjectRef,
        name: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        (**self).copy_create_only(source, name, timeout)
    }

    fn holds_exactly(
        &mut self,
        name: &str,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        (**self).holds_exactly(name, bytes, sha256, timeout)
    }

    fn list_published(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        (**self).list_published(prefix, max_objects, timeout)
    }

    fn delete_published(
        &mut self,
        name: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        (**self).delete_published(name, generation, timeout)
    }

    fn read_published(
        &mut self,
        name: &str,
        generation: u64,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        (**self).read_published(name, generation, max_bytes, timeout)
    }

    fn put_create_only(
        &mut self,
        name: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        (**self).put_create_only(name, bytes, timeout)
    }
    fn marker(
        &mut self,
        name: &str,
        op: MarkerOp<'_>,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        (**self).marker(name, op, timeout)
    }
}

impl<C: crate::StorageClient> PublishedObjectPort for crate::ObjectStore<C> {
    fn copy_create_only(
        &mut self,
        source: &ObjectRef,
        name: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        let bucket = self.bucket().to_owned();
        self.client_mut().copy_object_create_only(
            &bucket,
            &source.path,
            source.generation,
            name,
            timeout,
        )
    }

    fn holds_exactly(
        &mut self,
        name: &str,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        let bucket = self.bucket().to_owned();
        self.client_mut()
            .existing_object(&bucket, name, bytes, sha256, timeout)
            .map(|generation| generation.is_some())
    }

    fn list_published(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        let bucket = self.bucket().to_owned();
        self.client_mut()
            .list_objects_limited(&bucket, prefix, max_objects, timeout)
    }

    fn delete_published(
        &mut self,
        name: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        let bucket = self.bucket().to_owned();
        self.client_mut()
            .delete_generation(&bucket, name, generation, timeout)
    }

    fn read_published(
        &mut self,
        name: &str,
        generation: u64,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        let bucket = self.bucket().to_owned();
        self.client_mut()
            .read_generation(&bucket, name, generation, max_bytes, timeout)
    }

    fn put_create_only(
        &mut self,
        name: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        // The object port's put is create-only and already accepts an identical object.
        clyote_core::execution::ObjectPort::put(self, name, bytes, timeout)
            .map_err(|_| CommitError::StoreFailure)
    }
    fn marker(
        &mut self,
        name: &str,
        op: MarkerOp<'_>,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        claim::create_or_read(self, name, op, timeout)
    }
}

/// Where a pipeline publishes.
#[derive(Clone, Copy, Debug)]
pub struct FlatPartsTarget<'a> {
    pub pipeline_id: &'a str,
    pub prefix: &'a str,
    /// The folder below `raw/` the pipeline publishes under.
    pub raw_path: &'a str,
    pub streams: &'a [FlatStream],
}

/// What one stream's publication did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FlatPartsOutcome {
    /// The published prefix now mirrors the committed view.
    Published {
        copied: u64,
        /// Names a copy found already holding the committed bytes.
        reused: u64,
        /// Names of a replaced view that were deleted.
        retired: u64,
    },
    /// Nothing was left to do.
    AlreadyPublished,
    /// Another publisher already published a newer pointer; this one wrote nothing.
    Stale,
}

/// One stream's outcome. An error names the reason class only.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamPublication {
    pub stream: String,
    pub outcome: Result<FlatPartsOutcome, &'static str>,
    /// The prefix of the store the stream's table is written under, when it got that far.
    pub folder: Option<String>,
}

/// Publish every stream of `target` from the pipeline's current commit pointer. The pointer is
/// read once; a failure before any stream is touched is the error, and one stream's failure is
/// that stream's outcome while the others still publish.
pub fn publish_flat_parts<C, D>(
    control: &mut C,
    data: &mut D,
    target: FlatPartsTarget<'_>,
    timeout: Duration,
) -> Result<Vec<StreamPublication>, CommitError>
where
    C: CommitControlPort + ?Sized,
    D: PublishedObjectPort + ?Sized,
{
    let stored = control
        .read(&pointer_path(target.pipeline_id), timeout)?
        .ok_or(CommitError::InvalidPointer)?;
    let pointer = parse_pointer_object(&stored)?;
    let committed = Committed {
        pointer: &pointer,
        generation: stored.generation,
        run_id: pointer.history.last().map(|run| run.run_id.clone()),
    };
    // Looked up at most once, and only when a stream has no record.
    let mut unrecorded = None;
    Ok(target
        .streams
        .iter()
        .map(|stream| {
            let mut folder = None;
            let outcome = publish_stream(
                control,
                data,
                target,
                stream,
                &committed,
                &mut unrecorded,
                &mut folder,
                timeout,
            )
            .map_err(|error| match error {
                Failure::NameTaken => NAME_TAKEN,
                Failure::FolderOwned => clyote_core::raw_names::RAW_FOLDER_OWNED,
                Failure::Commit(error) => clyote_core::commit::safe_commit_error(&error),
            });
            StreamPublication {
                stream: stream.key.clone(),
                outcome,
                folder,
            }
        })
        .collect())
}

/// Whether a publication has placed `stream`: its record is there.
pub fn has_record<C: CommitControlPort + ?Sized>(
    control: &mut C,
    pipeline_id: &str,
    stream: &FlatStream,
    timeout: Duration,
) -> bool {
    matches!(
        read_state(control, pipeline_id, stream, timeout),
        Ok((_, Some(_)))
    )
}

/// Where the landed files of a Pipeline lie, for what collects them: beside the tables a record
/// puts in a folder of a step or of a `path`, else `before`.
pub fn files_folder<C: CommitControlPort + ?Sized>(
    control: &mut C,
    pipeline_id: &str,
    names: &BTreeMap<String, String>,
    before: &str,
    timeout: Duration,
) -> String {
    let streams = names
        .iter()
        .map(|(key, dir)| FlatStream {
            key: key.clone(),
            dir: dir.clone(),
            empty_part: None,
            home: None,
        })
        .collect::<Vec<_>>();
    published_home(control, pipeline_id, &streams, timeout)
        .filter(|home| home.starts_with('/') || clyote_core::raw_names::split_step(home).is_some())
        .unwrap_or_else(|| before.to_owned())
}

/// The folder of its own that the record of one of `streams` names.
pub fn published_home<C: CommitControlPort + ?Sized>(
    control: &mut C,
    pipeline_id: &str,
    streams: &[FlatStream],
    timeout: Duration,
) -> Option<String> {
    streams.iter().find_map(|stream| {
        read_state(control, pipeline_id, stream, timeout)
            .ok()?
            .0
            .home
    })
}

/// Whether a stream was published before tables had a folder of their own: its record names no
/// home, so the pipeline's tables stay where they are.
pub fn published_without_home<C: CommitControlPort + ?Sized>(
    control: &mut C,
    pipeline_id: &str,
    streams: &[FlatStream],
    timeout: Duration,
) -> bool {
    streams.iter().any(|stream| {
        matches!(
            read_state(control, pipeline_id, stream, timeout),
            Ok((state, Some(_))) if state.home.is_none()
        )
    })
}

/// The folder of each stream of `target`: the one its record names, and for a stream that has no
/// record yet the first of [`claim::candidates`] for `folder` that is free and claimed (`local`
/// claims the folder of this machine). A pipeline already published under its own id, or under
/// `raw/`, stays where it is. A stream whose claim cannot be had keeps `folder`, where the
/// publication refuses it and records nothing.
///
/// # Errors
/// What reading the control store or listing `raw/` gives.
pub fn place_in_data_folder<C, D>(
    control: &mut C,
    data: &mut D,
    target: FlatPartsTarget<'_>,
    folder: &str,
    local: &mut stage_table::ClaimFolder<'_>,
    timeout: Duration,
) -> Result<Vec<FlatStream>, CommitError>
where
    C: CommitControlPort + ?Sized,
    D: PublishedObjectPort + ?Sized,
{
    let mut streams = target.streams.to_vec();
    let mut new = Vec::new();
    for (position, stream) in target.streams.iter().enumerate() {
        if stream.home.is_some() {
            continue;
        }
        let (state, recorded) = read_state(control, target.pipeline_id, stream, timeout)?;
        if recorded.is_some() {
            streams[position].home = state.home;
        } else {
            new.push(position);
        }
    }
    if new.is_empty()
        // A Pipeline called as a step keeps the tables it has, and puts no new one among the
        // folders of the step.
        || (published_without_home(control, target.pipeline_id, target.streams, timeout)
            && target.raw_path != clyote_core::raw_names::STREAMS_STEP)
        || unrecorded_area(control, data, target, timeout)? != Area::Data
    {
        return Ok(streams);
    }
    let claimant = claim::Claimant {
        pipeline_id: target.pipeline_id,
        prefix: target.prefix,
        control_place: "",
    };
    for position in new {
        let stream = &target.streams[position];
        let names = BTreeMap::from([(stream.key.clone(), stream.dir.clone())]);
        let mut chosen = folder.to_owned();
        for candidate in claim::candidates(folder, target.pipeline_id) {
            let claimed = local(target.pipeline_id, &candidate, &names).and_then(|()| {
                claim::claim_folder(
                    control,
                    &mut claim::Published(&mut *data),
                    claimant,
                    &candidate,
                    &names,
                    &mut |_, _| false,
                    timeout,
                )
            });
            match claimed {
                Ok(()) => {
                    chosen = candidate;
                    break;
                }
                Err(RawFolderClaim::Unavailable) => {
                    chosen = candidate;
                    break;
                }
                Err(_) => {}
            }
        }
        streams[position].home = (chosen != target.raw_path).then_some(chosen);
    }
    Ok(streams)
}

/// Where a stream with no record publishes: under `raw/` when the pipeline was published there, by
/// the records of its streams or by what lies under `raw/<raw_path>/` beside its landed files, and
/// under `data/` otherwise.
fn unrecorded_area<C, D>(
    control: &mut C,
    data: &mut D,
    target: FlatPartsTarget<'_>,
    timeout: Duration,
) -> Result<Area, CommitError>
where
    C: CommitControlPort + ?Sized,
    D: PublishedObjectPort + ?Sized,
{
    let mut recorded = None;
    for stream in target.streams {
        if let Ok((state, Some(_))) = read_state(control, target.pipeline_id, stream, timeout) {
            if state.area == Area::Raw {
                return Ok(Area::Raw);
            }
            recorded = Some(Area::Data);
        }
    }
    if let Some(area) = recorded {
        return Ok(area);
    }
    let raw = raw_stream_prefix(target.prefix, target.raw_path, "");
    let files = format!("{raw}{}/", clyote_core::execution::FILES_DIRECTORY);
    match data.list_published(&raw, MAX_LISTED_OBJECTS, timeout) {
        Ok(listed) if listed.iter().all(|object| object.path.starts_with(&files)) => Ok(Area::Data),
        // More than a listing holds is more than nothing: the pipeline stays where it was.
        Ok(_) | Err(CommitError::StagingLimitExceeded) => Ok(Area::Raw),
        Err(error) => Err(error),
    }
}

/// Whether `folder` holds a file this layout names: a part, or the compacted file of a day. Other
/// files do not count. A listing over its limit counts as holding one.
fn holds_published_files<D: PublishedObjectPort + ?Sized>(
    data: &mut D,
    folder: &str,
    timeout: Duration,
) -> Result<bool, CommitError> {
    match data.list_published(folder, MAX_LISTED_OBJECTS, timeout) {
        Ok(listed) => Ok(listed.iter().any(|object| {
            published_name(folder, &object.path).is_some()
                || compaction::is_compacted_name(folder, &object.path)
        })),
        Err(CommitError::StagingLimitExceeded) => Ok(true),
        Err(error) => Err(error),
    }
}

/// Whether a run that committed nothing still has a publication to finish: a stream whose record
/// is missing, incomplete, from another run than `newest_committed_run`, or of a view that was
/// rewritten since without a run (`ops repartition`). An unreadable record counts as pending, so
/// the publication reports it.
pub fn flat_parts_pending<C: CommitControlPort + ?Sized>(
    control: &mut C,
    target: FlatPartsTarget<'_>,
    newest_committed_run: Option<&str>,
    timeout: Duration,
) -> bool {
    let pointer = control
        .read(&pointer_path(target.pipeline_id), timeout)
        .ok()
        .flatten()
        .and_then(|stored| parse_pointer_object(&stored).ok());
    target.streams.iter().any(|stream| {
        match read_state(control, target.pipeline_id, stream, timeout) {
            Ok((state, Some(_))) => {
                !state.complete()
                    || state.run_id.as_deref() != newest_committed_run
                    || pointer.as_ref().is_some_and(|pointer| {
                        rewritten(
                            control,
                            pointer,
                            &state,
                            target.pipeline_id,
                            stream,
                            timeout,
                        )
                    })
            }
            Ok((_, None)) => newest_committed_run.is_some(),
            Err(_) => true,
        }
    })
}

/// Whether the committed view of `stream` is no longer the one `state` published: another length,
/// or another object at its end.
fn rewritten<C: CommitControlPort + ?Sized>(
    control: &mut C,
    pointer: &CommitPointer,
    state: &FlatPartsState,
    pipeline_id: &str,
    stream: &FlatStream,
    timeout: Duration,
) -> bool {
    let Some(view) = pointer.streams.get(&stream.key) else {
        return false;
    };
    let Some(length) = view_len(view) else {
        return true;
    };
    if state.empty_part {
        return length != 0;
    }
    if length != state.count {
        return true;
    }
    length > 0
        && view_objects_range(
            control,
            pipeline_id,
            &stream.key,
            view,
            length - 1,
            length,
            timeout,
        )
        .map_or(true, |objects| {
            objects.first().map(PublishedIdentity::from) != state.last
        })
}

struct Committed<'a> {
    pointer: &'a CommitPointer,
    generation: u64,
    run_id: Option<String>,
}

/// A stream's record and its generation, or an empty record when none was written yet.
pub(crate) fn read_state<C: CommitControlPort + ?Sized>(
    control: &mut C,
    pipeline_id: &str,
    stream: &FlatStream,
    timeout: Duration,
) -> Result<(FlatPartsState, Option<u64>), CommitError> {
    let Some(stored) = control.read(&state_path(pipeline_id, &stream.dir), timeout)? else {
        return Ok((FlatPartsState::empty(pipeline_id, &stream.key), None));
    };
    let state: FlatPartsState =
        serde_json::from_slice(&stored.bytes).map_err(|_| CommitError::InvalidManifest)?;
    // A record whose first positions keep the names of the numbering before the per-folder one
    // (`sequenced`, `fresh`) is not read: its names would be numbered again.
    let earlier_numbering = serde_json::from_slice::<serde_json::Value>(&stored.bytes)
        .map_err(|_| CommitError::InvalidManifest)?
        .as_object()
        .is_some_and(|record| {
            ["sequenced", "fresh"].iter().any(|key| {
                record
                    .get(*key)
                    .is_some_and(|value| value.as_u64() != Some(0))
            })
        });
    if earlier_numbering
        || !state.area.reads(state.schema_version)
        || state.pipeline_id != pipeline_id
        || state.stream != stream.key
        || state.verified > state.count
        || !state.folders_valid()
        || (state.home.is_some() && state.area == Area::Raw)
        || (state.empty_part && (state.count != 1 || state.last.is_some()))
    {
        return Err(CommitError::InvalidManifest);
    }
    Ok((state, Some(stored.generation)))
}

fn write_state<C: CommitControlPort + ?Sized>(
    control: &mut C,
    path: &str,
    expected: Option<u64>,
    state: &FlatPartsState,
    timeout: Duration,
) -> Result<u64, CommitError> {
    let bytes = serde_json::to_vec(state).map_err(|_| CommitError::InvalidManifest)?;
    match control.compare_and_swap(path, expected, bytes, timeout)? {
        CasResult::Written { generation } => Ok(generation),
        CasResult::Conflict => Err(CommitError::ConcurrentModification),
    }
}

/// The reason a stream reports when a published name holds other bytes than the committed object,
/// or when a stream with no record finds files of an earlier list in its folder.
pub const NAME_TAKEN: &str = "published_name_taken";

/// Why one stream's publication stopped.
enum Failure {
    /// A published name holds other bytes; it is never overwritten.
    NameTaken,
    /// The folder is another Pipeline's or stream's: nothing is written there.
    FolderOwned,
    Commit(CommitError),
}

impl From<CommitError> for Failure {
    fn from(error: CommitError) -> Self {
        Self::Commit(error)
    }
}

fn publish_empty_part_object<D: PublishedObjectPort + ?Sized>(
    data: &mut D,
    name: &str,
    bytes: &[u8],
    created: &mut Vec<(String, u64)>,
    timeout: Duration,
) -> Result<(u64, u64), Failure> {
    let expected_len = bytes.len() as u64;
    let expected_sha = clyote_core::digest::sha256_hex(bytes);
    if data.holds_exactly(name, expected_len, &expected_sha, timeout)? {
        return Ok((0, 1));
    }
    match data.put_create_only(name, bytes.to_vec(), timeout) {
        Ok(generation) => {
            created.push((name.to_owned(), generation));
            Ok((1, 0))
        }
        Err(CommitError::ConcurrentModification | CommitError::StoreFailure) => {
            if data.holds_exactly(name, expected_len, &expected_sha, timeout)? {
                Ok((0, 1))
            } else if data
                .list_published(name, 2, timeout)?
                .iter()
                .any(|listed| listed.path == name)
            {
                Err(Failure::NameTaken)
            } else {
                Err(CommitError::StoreFailure.into())
            }
        }
        Err(error) => Err(error.into()),
    }
}

#[allow(clippy::too_many_arguments)]
fn publish_stream<C, D>(
    control: &mut C,
    data: &mut D,
    target: FlatPartsTarget<'_>,
    stream: &FlatStream,
    committed: &Committed<'_>,
    unrecorded: &mut Option<Area>,
    written_to: &mut Option<String>,
    timeout: Duration,
) -> Result<FlatPartsOutcome, Failure>
where
    C: CommitControlPort + ?Sized,
    D: PublishedObjectPort + ?Sized,
{
    let path = state_path(target.pipeline_id, &stream.dir);
    let (mut state, mut expected) = read_state(control, target.pipeline_id, stream, timeout)?;
    if state.pointer_generation > committed.generation {
        return Ok(FlatPartsOutcome::Stale);
    }
    if expected.is_none() {
        let area = if stream.home.is_some() {
            // A stage's table that nothing published lies under `data/`, wherever the rest is.
            state.home.clone_from(&stream.home);
            Area::Data
        } else {
            let area = match *unrecorded {
                Some(area) => area,
                None => unrecorded_area(control, data, target, timeout)?,
            };
            *unrecorded = Some(area);
            area
        };
        state.place(area);
        let folder = state.folder(target.prefix, target.raw_path, &stream.dir);
        if holds_published_files(data, &folder, timeout)? {
            // A publisher that wrote the record since it was read above put those files there.
            return match read_state(control, target.pipeline_id, stream, timeout)?.1 {
                Some(_) => Err(CommitError::ConcurrentModification.into()),
                None => Err(Failure::NameTaken),
            };
        }
    }
    *written_to = Some(state.folder(target.prefix, target.raw_path, &stream.dir));
    // Whatever is written is claimed first, and a folder of another owner is never written.
    let names = BTreeMap::from([(stream.key.clone(), stream.dir.clone())]);
    let claimed = claim::claim_folder(
        control,
        &mut claim::Published(&mut *data),
        claim::Claimant {
            pipeline_id: target.pipeline_id,
            prefix: target.prefix,
            control_place: "",
        },
        state.home.as_deref().unwrap_or(target.raw_path),
        &names,
        &mut |_, _| false,
        timeout,
    );
    match claimed {
        Ok(()) => {}
        // A record says the folder was written by this stream: an identity that may not reach
        // the markers goes on as it did before there were any.
        Err(RawFolderClaim::Unavailable) if expected.is_some() => {}
        Err(RawFolderClaim::Unavailable) => return Err(CommitError::StoreFailure.into()),
        Err(RawFolderClaim::Owned { .. } | RawFolderClaim::LetterCase { .. }) => {
            return Err(Failure::FolderOwned);
        }
    }
    let empty = StreamView {
        identity: clyote_core::mapping::OutputIdentity {
            schema: String::new(),
            format: String::new(),
        },
        objects: Vec::new(),
        segments: Vec::new(),
        previous_identities: Vec::new(),
        identity_reset: false,
    };
    let committed_view = committed.pointer.streams.get(&stream.key);
    let view = committed_view.unwrap_or(&empty);
    let length = view_len(view).ok_or(CommitError::InvalidPointer)?;
    let publish_empty = committed_view.is_some() && length == 0 && stream.empty_part.is_some();
    let target_count = if publish_empty { 1 } else { length };
    let read = |control: &mut C, from: u64, to: u64| {
        view_objects_range(
            control,
            target.pipeline_id,
            &stream.key,
            view,
            from,
            to,
            timeout,
        )
    };
    let stream_prefix = state.folder(target.prefix, target.raw_path, &stream.dir);
    // The view continues the published list when it is at least as long and still holds the last
    // published object at its position (or both are the synthetic empty part); otherwise it was
    // replaced and starts a new list.
    let continues = if publish_empty {
        state.empty_part && state.count == 1
    } else {
        !state.empty_part
            && state.count <= length
            && match (&state.last, state.count) {
                (_, 0) => true,
                (Some(last), count) => read(control, count - 1, count)?
                    .first()
                    .is_some_and(|object| PublishedIdentity::from(object) == *last),
                (None, _) => false,
            }
    };
    let last = match length {
        0 => None,
        _ => read(control, length - 1, length)?
            .first()
            .map(PublishedIdentity::from),
    };
    // What an earlier replacement left to probe, and what this publication adds when it replaces.
    let owed = state.at_risk.clone();
    let mut fresh_at_risk = BTreeMap::new();
    let mut next = FlatPartsState {
        pointer_generation: committed.generation,
        run_id: committed.run_id.clone(),
        count: target_count,
        last,
        empty_part: publish_empty,
        ..state.clone()
    };
    if continues {
        // The new positions take the next numbers of their folders. Nothing is written yet: the
        // copy resumes at `verified` under the record's cursor, so a replay numbers them the same.
        let mut counters = state.next.clone();
        let mut first = state.first.clone();
        let mut from = state.count;
        while from < length {
            let to = from.saturating_add(COPY_WINDOW).min(length);
            number_objects(&mut counters, &mut first, &read(control, from, to)?)?;
            from = to;
        }
        next.next = counters;
        next.first = first;
        // The new positions' numbers are recorded before any copy of them, as a replaced list's are.
        // A copy that a deadline cut and the store carried out later, and a prune running beside
        // this publication, then both meet numbers the record already holds: the stream's next list
        // starts above them, and prune keeps them.
        if next.count != state.count
            || next.next != state.next
            || next.first != state.first
            || next.last != state.last
        {
            expected = Some(write_state(control, &path, expected, &next, timeout)?);
        }
    } else {
        next.base = state
            .base
            .checked_add(state.count)
            .ok_or(CommitError::InvalidManifest)?;
        next.verified = 0;
        next.labels.clear();
        next.retire = state.count > 0 || state.retire;
        // What the replaced list had reserved and not copied is probed by name later, and what an
        // earlier replacement left to probe stays until it is.
        fresh_at_risk = state.unfinished_ranges();
        next.at_risk = merge_ranges(&state.at_risk, &fresh_at_risk);
        // The new list starts above every number the stream has used, so no name an earlier list
        // holds, or a copy of one still in flight, is taken.
        next.cursor = state.next.clone();
        let mut counters = state.next.clone();
        let mut first = BTreeMap::new();
        if publish_empty {
            let empty_spec = stream
                .empty_part
                .as_ref()
                .expect("publish_empty requires empty_part");
            let folder = if empty_spec.partitioned {
                EMPTY_PARTITION_DAY.to_owned()
            } else {
                String::new()
            };
            let number = take_number(&mut counters, &folder)?;
            first.insert(folder, number);
        } else {
            let mut from = 0;
            while from < length {
                let to = from.saturating_add(COPY_WINDOW).min(length);
                number_objects(&mut counters, &mut first, &read(control, from, to)?)?;
                from = to;
            }
        }
        next.next = counters;
        next.first = first;
        // The new list's names are fixed before any copy, so a crash leaves them reproducible.
        expected = Some(write_state(control, &path, expected, &next, timeout)?);
    }
    let unchanged = FlatPartsState {
        pointer_generation: state.pointer_generation,
        ..next.clone()
    } == state;
    if unchanged && next.complete() {
        return Ok(FlatPartsOutcome::AlreadyPublished);
    }
    let (mut copied, mut reused) = (0_u64, 0_u64);
    let mut created = Vec::new();
    // A list that an earlier attempt left unfinished may have files under names this one would not
    // give them, such as the `part-` names of an earlier release: each is looked for by number.
    let existing = if continues && state.verified < state.count {
        copied_already(data, &stream_prefix, &next, timeout)?
    } else {
        BTreeMap::new()
    };
    if next.verified < next.count {
        next.schema_version = state.area.schema_version();
    }
    let mut saved = Instant::now();
    let mut unsaved = 0_u64;
    // Saves `next` over the record, and takes back this attempt's copies when a newer publication
    // has the stream.
    macro_rules! save {
        () => {
            match write_state(control, &path, expected, &next, timeout) {
                Ok(generation) => expected = Some(generation),
                Err(CommitError::ConcurrentModification) => {
                    remove_if_superseded(control, data, target, stream, &next, &created, timeout);
                    return Err(CommitError::ConcurrentModification.into());
                }
                Err(error) => return Err(error.into()),
            }
        };
    }
    if publish_empty {
        if next.verified < next.count {
            let empty_spec = stream
                .empty_part
                .as_ref()
                .expect("publish_empty requires empty_part");
            let folder = if empty_spec.partitioned {
                EMPTY_PARTITION_DAY
            } else {
                ""
            };
            let number = *next.first.get(folder).ok_or(CommitError::InvalidManifest)?;
            if let Some(name) = existing.get(&(folder.to_owned(), number))
                && data.holds_exactly(
                    name,
                    empty_spec.bytes.len() as u64,
                    &clyote_core::digest::sha256_hex(&empty_spec.bytes),
                    timeout,
                )?
            {
                reused += 1;
            } else {
                let (key, label) = label_of(
                    control,
                    target.pipeline_id,
                    committed.pointer,
                    &next.labels,
                    None,
                    timeout,
                )?;
                if next.labels.insert(key, label.clone()).is_none() {
                    save!();
                }
                let name = empty_part_name(&stream_prefix, empty_spec.partitioned, &label, number);
                let (c, r) = publish_empty_part_object(
                    data,
                    &name,
                    &empty_spec.bytes,
                    &mut created,
                    timeout,
                )?;
                copied += c;
                reused += r;
            }
        }
    } else {
        // The counters the copy walks, from the record's resume point, must end at the list's end.
        let mut cursor = next.cursor.clone();
        let mut from = next.verified;
        while from < next.count {
            let to = from.saturating_add(COPY_WINDOW).min(next.count);
            let window = read(control, from, to)?;
            // The labels of the window's runs are in the record before its first copy.
            let mut labelled = Vec::with_capacity(window.len());
            let mut added = false;
            for object in &window {
                let (key, label) = label_of(
                    control,
                    target.pipeline_id,
                    committed.pointer,
                    &next.labels,
                    Some(&object.path),
                    timeout,
                )?;
                added |= next.labels.insert(key, label.clone()).is_none();
                labelled.push(label);
            }
            if added {
                save!();
            }
            for (position, (object, label)) in (from..).zip(window.iter().zip(labelled)) {
                let folder = staged_folder(&object.path)?;
                let number = take_number(&mut cursor, &folder)?;
                if let Some(name) = existing.get(&(folder, number)) {
                    // Another file holds the number: never write beside it.
                    if !data.holds_exactly(name, object.bytes, &object.sha256, timeout)? {
                        return Err(Failure::NameTaken);
                    }
                    reused += 1;
                } else {
                    let name = part_name(&stream_prefix, &object.path, &label, number)?;
                    match data.copy_create_only(object, &name, timeout)? {
                        Some(generation) => {
                            copied += 1;
                            created.push((name, generation));
                        }
                        None if data.holds_exactly(
                            &name,
                            object.bytes,
                            &object.sha256,
                            timeout,
                        )? =>
                        {
                            reused += 1;
                        }
                        // Something else holds the name: never overwrite it.
                        None => return Err(Failure::NameTaken),
                    }
                }
                unsaved += 1;
                // How far the copy got is saved as it goes, so that each attempt gets further.
                if (unsaved >= COPY_WINDOW || saved.elapsed() >= SAVE_EVERY)
                    && position + 1 < next.count
                {
                    next.verified = position + 1;
                    next.cursor.clone_from(&cursor);
                    save!();
                    unsaved = 0;
                    saved = Instant::now();
                }
            }
            from = to;
        }
        if cursor != next.next {
            // The walk and the counters of the list disagree: the record is not written, and the stream
            // stays pending for a publisher that reads it again.
            return Err(CommitError::InvalidManifest.into());
        }
    }
    next.verified = next.count;
    next.cursor = next.next.clone();
    next.labels.clear();
    save!();
    // Cleanup comes after the record says the copies are verified, so a cleanup that fails or runs
    // out of time never keeps a list unverified: the stream is pending for it, and the next
    // publication repeats it.
    let mut retired = 0;
    if next.retire || !owed.is_empty() {
        control.confirm_place(target.pipeline_id, timeout)?;
        if next.retire {
            retired += retire_below_first(data, &stream_prefix, &next, timeout)?;
            // Compacted files of the replaced list are named by the compaction record, not by name.
            retired +=
                compaction::retire_outputs(control, data, target.pipeline_id, stream, timeout)?;
            next.retire = false;
        }
        if !owed.is_empty() {
            retired += sweep_at_risk(data, &stream_prefix, &next, &owed, timeout)?;
        }
        next.at_risk = fresh_at_risk;
        write_state(control, &path, expected, &next, timeout)?;
    }
    Ok(FlatPartsOutcome::Published {
        copied,
        reused,
        retired,
    })
}

pub mod claim;
pub mod compaction;
pub mod prune;
pub mod stage_table;
mod sweep;

use sweep::{merge_ranges, remove_if_superseded, retire_below_first, sweep_at_risk};

pub use prune::{PruneOutcome, prune_flat_parts, prune_flat_parts_counted};
