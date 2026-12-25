//! Which `append_deduped` tables a run may merge one committed object at a time: those the whole
//! merge is bound to refuse, and those it tries whole first.
use super::StreamCommitPreflight;
use crate::commit::{CommitControlPort, MAX_POINTER_BYTES, ObjectRef, SourceSyncMode, WriteMode};
use crate::dedup::{ByObjectStream, grouped_count};
use crate::execution::ExecutionError;
use serde_json::Value;
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::time::Duration;

/// Left of a commit record for its new objects and its other fields.
const RECORD_MARGIN_BYTES: usize = 64 * 1024;
/// A view of fewer rows that the whole merge is expected to take has its keys read again if it
/// ever goes by object, instead of the record of its last commit being read on every run.
const PROOF_ROWS: u64 = 10_000;

/// What bounds the whole merges of one run.
pub(super) struct WholeMergeLimits {
    /// The rows one stream's merge ranks: the committed rows and the run's.
    pub(super) max_records: usize,
    /// The committed bytes the merges of all streams read together.
    pub(super) read_bytes: usize,
}

/// What the choice knows of one selected stream, in the order of the preflights.
pub(super) struct SelectedStream<'a> {
    pub(super) name: &'a str,
    pub(super) mode: WriteMode,
    pub(super) key_paths: &'a [Vec<String>],
    pub(super) schema: &'a Value,
    /// Written in date folders, which the merge by object does not do.
    pub(super) date_partitioned: bool,
}

struct Candidate<'a> {
    stream: &'a SelectedStream<'a>,
    index: usize,
    objects: &'a [ObjectRef],
    schema_changed: bool,
    rows: u64,
    bytes: u64,
    proven: bool,
    whole_first: bool,
    /// What a commit record takes to list every object of the view.
    listed: usize,
}

/// The streams this run may merge by object, by stream index. `run_rows` answers `None` when the
/// sink cannot; `timeout` renews the lease when due and bounds the next read.
pub(super) fn object_merges<'a, S: CommitControlPort>(
    supervisor: &mut S,
    pipeline_id: &str,
    streams: &'a [SelectedStream<'a>],
    preflights: &'a [StreamCommitPreflight],
    run_rows: impl Fn(usize) -> Option<usize>,
    limits: &WholeMergeLimits,
    mut timeout: impl FnMut(&mut S) -> Result<Duration, ExecutionError>,
) -> Result<BTreeMap<usize, ByObjectStream>, ExecutionError> {
    let mut candidates = Vec::new();
    // What the whole merges would read.
    let mut read_bytes = 0_u64;
    for (stream, (index, source_mode, _, _, view, appends_delta)) in streams.iter().zip(preflights)
    {
        if *source_mode != SourceSyncMode::Incremental || stream.mode != WriteMode::AppendDeduped {
            continue;
        }
        let (rows, bytes) = view
            .objects
            .iter()
            .fold((0_u64, 0_u64), |(rows, bytes), object| {
                (
                    rows.saturating_add(object.records),
                    bytes.saturating_add(object.bytes),
                )
            });
        read_bytes = read_bytes.saturating_add(bytes);
        if *appends_delta || view.objects.is_empty() || stream.date_partitioned {
            continue;
        }
        let Some(held) = run_rows(*index) else {
            continue;
        };
        candidates.push(Candidate {
            stream,
            index: *index,
            objects: &view.objects,
            schema_changed: view.schema_changed,
            rows,
            bytes,
            proven: false,
            whole_first: rows.saturating_add(held as u64) <= limits.max_records as u64,
            listed: serde_json::to_vec(&view.objects)
                .map_err(|_| ExecutionError::Sink)?
                .len(),
        });
    }
    let read_bytes_fit = read_bytes <= limits.read_bytes as u64;
    for candidate in &mut candidates {
        if candidate.whole_first && read_bytes_fit && candidate.rows < PROOF_ROWS {
            continue;
        }
        let rule =
            crate::dedup::key_rule_digest(candidate.stream.key_paths, candidate.stream.schema);
        let read_timeout = timeout(supervisor)?;
        candidate.proven = crate::commit::view_deduplicated_by(
            supervisor,
            pipeline_id,
            candidate.stream.name,
            candidate.objects,
            &rule,
            read_timeout,
        )
        .map_err(|_| ExecutionError::Sink)?;
    }
    // The largest tables leave the whole merge first, proven ones before the others, until what
    // stays fits the read.
    candidates.sort_by_key(|candidate| (!candidate.proven, Reverse(candidate.bytes)));
    let mut remaining = candidates
        .iter()
        .filter(|candidate| !candidate.whole_first)
        .fold(read_bytes, |total, candidate| {
            total.saturating_sub(candidate.bytes)
        });
    for candidate in &mut candidates {
        if candidate.whole_first && remaining > limits.read_bytes as u64 {
            candidate.whole_first = false;
            remaining = remaining.saturating_sub(candidate.bytes);
        }
    }
    // Only a stream merged by object lists the files it keeps in the commit record.
    let record_bytes = candidates
        .iter()
        .filter(|candidate| !candidate.whole_first)
        .fold(RECORD_MARGIN_BYTES, |total, candidate| {
            total.saturating_add(candidate.listed)
        });
    if record_bytes > MAX_POINTER_BYTES
        && let Some(candidate) = candidates.iter().find(|candidate| !candidate.whole_first)
    {
        return Err(too_many_objects(candidate));
    }
    // A table tried whole first goes by object only if the record can still list its files;
    // else the whole merge refuses it as before.
    candidates.retain(|candidate| {
        !candidate.whole_first || record_bytes.saturating_add(candidate.listed) <= MAX_POINTER_BYTES
    });
    Ok(candidates
        .into_iter()
        .map(|candidate| {
            (
                candidate.index,
                ByObjectStream {
                    name: candidate.stream.name.to_owned(),
                    objects: candidate.objects.to_vec(),
                    proven: candidate.proven,
                    schema_changed: candidate.schema_changed,
                    whole_first: candidate.whole_first,
                },
            )
        })
        .collect())
}

/// The streams whose committed rows the sink is not given.
pub(super) fn by_object_only(by_object: &BTreeMap<usize, ByObjectStream>) -> Vec<usize> {
    by_object
        .iter()
        .filter(|(_, stream)| !stream.whole_first)
        .map(|(index, _)| *index)
        .collect()
}

/// Whether a merge was refused because of the size of what it holds.
pub(super) fn outgrows_the_merge(error: &ExecutionError) -> bool {
    matches!(
        error.primary_error(),
        ExecutionError::Budget
            | ExecutionError::DedupBufferExceeded
            | ExecutionError::DedupSpillCapExceeded
    )
}

/// The refusal of a table whose files one commit record cannot list.
fn too_many_objects(candidate: &Candidate<'_>) -> ExecutionError {
    let error = ExecutionError::Budget;
    crate::sources::failure::note_refused_line(format!(
        "{}: {} holds {} rows in {} files, too many files for one commit record, so it cannot \
         be merged file by file. Use a database or a warehouse for this table.",
        error.code(),
        candidate.stream.name,
        grouped_count(candidate.rows),
        grouped_count(candidate.objects.len() as u64),
    ));
    error
}

#[cfg(test)]
#[path = "../../../tests/unit/execution/execute_commit/by_object_tests.rs"]
mod tests;
