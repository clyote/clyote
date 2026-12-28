//! The names of published files: how one is spelled, read back and numbered.
use super::*;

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
pub(super) fn staged_extension(staged: &str) -> Result<&str, CommitError> {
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
pub(super) fn counter(counters: &BTreeMap<String, u64>, folder: &str) -> u64 {
    counters.get(folder).copied().unwrap_or(0)
}

/// Takes the next number of `folder` and advances its counter.
pub(super) fn take_number(
    counters: &mut BTreeMap<String, u64>,
    folder: &str,
) -> Result<u64, CommitError> {
    let number = counter(counters, folder);
    let next = number.checked_add(1).ok_or(CommitError::InvalidManifest)?;
    counters.insert(folder.to_owned(), next);
    Ok(number)
}

/// Numbers one window of a list in view order: each object takes the next number of its folder,
/// and a folder new to the list records the number its first object takes in `first`.
pub(super) fn number_objects(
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
pub(super) const RUN_ID_CHARS: usize = 8;

/// The length of the start of a run as a file name spells it, `20261227T130050Z`.
pub(super) const STAMP_CHARS: usize = 16;

/// Whether `text` is the `<UTC start>-<run>` part of a file name.
pub(super) fn names_a_run(text: &str) -> bool {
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
pub(super) fn stamp(started: &str) -> Option<String> {
    let stamp = started
        .get(..19)?
        .chars()
        .filter(|character| !matches!(character, '-' | ':'))
        .chain(['Z'])
        .collect::<String>();
    names_a_run(&format!("{stamp}-r")).then_some(stamp)
}

/// The run and attempt that staged the object at `path`.
pub(super) fn staged_by(pipeline_id: &str, path: &str) -> Option<(String, String)> {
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
pub(super) fn started<C: CommitControlPort + ?Sized>(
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
pub(super) fn label_of<C: CommitControlPort + ?Sized>(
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
pub(super) fn copied_already<D: PublishedObjectPort + ?Sized>(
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
