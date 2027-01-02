//! Which cursor streams the last runs left waiting.
//!
//! The streams of a run share its limits, so the ones read first can leave the next ones no room.
//! A source that reads tables begins with the stream that waits the longest: see
//! [`crate::sources::TableRead::order`]. What it needs is in the records the runs leave anyway. A
//! stream waited in a committed run when the run left work (`windows_remaining`), does not name
//! the stream as read to its end (`ended_streams`), and the position of the stream is still the
//! one that run began from (`cursor_boundaries`).
//!
//! The runs that failed since the last commit count as well. A stream with a value that fits no run
//! waits for ever and would begin each of them, so after a failure the run begins with the next
//! stream in turn.
//!
//! The order is a preference and never a condition: a record that is missing, does not read, or
//! was written before these fields existed ends the count, and no error of it reaches the run.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use super::external::terminal_record_reader;
use super::validation::read_verified_record;
use super::{
    CommitControlPort, CommitPointer, HistoryReadContext, ObjectRef, PreparedCommitRecord,
    WriteMode,
};
use crate::execution::StreamTurns;

/// Where the path of the record of a run that failed, was cancelled or was ended by recovery begins.
const FAILED_PREFIX: &str = "outcomes/";

/// How many records the walk back reads at most. Streams that no run can load wait in every run, so
/// no record tells two of them apart, and each command would read all the history. A destination
/// with a database bills each read as a statement. The pointer is sure to hold only 256 entries, one
/// for each stream of a run, so the bound shortens the sure chains of three streams alone, from 84
/// runs to 63.
const RECORDS_READ: usize = 64;

/// What the pointer a run claimed says of the runs before it. Nothing is read for it.
#[derive(Default)]
pub(crate) struct EarlierRuns {
    /// The committed ones, the newest first, as far back as the pointer holds them.
    runs: Vec<EarlierRun>,
    /// How many runs ended without a commit since the newest of them.
    failed: usize,
    /// The digest of the position each stream of this run begins from.
    positions: BTreeMap<String, String>,
}

struct EarlierRun {
    run_id: String,
    record: ObjectRef,
    /// The streams the pointer itself shows to have moved: an append that wrote objects.
    wrote: BTreeSet<String>,
}

/// What the record of a run says of its streams.
struct Left {
    selected: Vec<String>,
    ended: Vec<String>,
    positions: BTreeMap<String, String>,
}

impl EarlierRuns {
    /// The runs before the one that holds `pointer`, for its cursor streams. Empty for fewer than
    /// two streams, which have no order.
    pub(crate) fn of(pointer: &CommitPointer, streams: &[&str]) -> Self {
        let Some(active) = pointer.active_run.as_ref() else {
            return Self::default();
        };
        if streams.len() < 2 {
            return Self::default();
        }
        let mut runs: Vec<EarlierRun> = Vec::new();
        for entry in pointer.history.iter().rev() {
            // A repair reads another range of one stream.
            if entry.repair_id.is_some() {
                continue;
            }
            if runs.last().is_none_or(|run| run.run_id != entry.run_id) {
                let Some(record) = entry.prepared_record.clone() else {
                    break;
                };
                runs.push(EarlierRun {
                    run_id: entry.run_id.clone(),
                    record,
                    wrote: BTreeSet::new(),
                });
            }
            if entry.mode == WriteMode::Append
                && !entry.objects.is_empty()
                && let Some(run) = runs.last_mut()
            {
                run.wrote.insert(entry.stream.clone());
            }
        }
        Self {
            runs,
            failed: pointer
                .terminal_outcomes
                .iter()
                .rev()
                .take_while(|last| last.path.starts_with(FAILED_PREFIX))
                .count(),
            positions: active.cursor_boundaries.clone(),
        }
    }

    /// What the order of `streams` depends on. It reads one record for each committed run, until
    /// at most one stream is left to tell apart, and takes no longer than `budget`.
    ///
    /// The runs of one `--max-runs` chain begin with the same stream, so the first and the second
    /// in turn can be as many runs apart as the chains of all the other streams have: with `n`
    /// streams and chains of `m` runs it takes `(n - 2) * m + 1` records to tell them apart. Fewer
    /// show two streams in turn and not the third that never was, so the order is sure while that
    /// is within [`RECORDS_READ`] and the history of the pointer.
    pub(crate) fn turns(
        &self,
        store: &mut impl CommitControlPort,
        pipeline_id: &str,
        streams: &[&str],
        budget: Duration,
    ) -> StreamTurns {
        let mut waited = vec![0; streams.len()];
        let time = HistoryReadContext::new(budget, None);
        let mut waiting: Vec<usize> = (0..streams.len()).collect();
        for (depth, run) in self.runs.iter().take(RECORDS_READ).enumerate() {
            // One stream waited in more runs than any other: it is the first, whatever its count.
            if depth > 0 && waiting.len() == 1 {
                break;
            }
            waiting.retain(|stream| !run.wrote.contains(streams[*stream]));
            if waiting.is_empty() {
                break;
            }
            let Some(left) = time
                .timeout(budget)
                .ok()
                .and_then(|timeout| left_by(store, pipeline_id, run, timeout))
            else {
                break;
            };
            waiting.retain(|stream| left.waited(streams[*stream], &self.positions));
            for stream in &waiting {
                waited[*stream] += 1;
            }
        }
        StreamTurns {
            waited,
            failed: self.failed,
        }
    }
}

impl Left {
    fn waited(&self, stream: &str, now: &BTreeMap<String, String>) -> bool {
        let names = |streams: &[String]| streams.iter().any(|name| name == stream);
        names(&self.selected)
            && !names(&self.ended)
            && self.positions.get(stream) == now.get(stream)
    }
}

/// What `run` left, or `None` when it left nothing or its record does not say.
fn left_by(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    run: &EarlierRun,
    timeout: Duration,
) -> Option<Left> {
    let bytes = read_verified_record(store, &run.record, timeout).ok()?;
    if let Some(reader) = terminal_record_reader(&run.record.path) {
        let manifest = reader
            .run_manifest(&run.record, &bytes, pipeline_id, &run.run_id)
            .ok()?;
        return manifest.windows_remaining.then_some(Left {
            selected: manifest.configuration.selected_stream_names,
            ended: manifest.ended_streams,
            positions: manifest.cursor_boundaries,
        });
    }
    let record: PreparedCommitRecord = serde_json::from_slice(&bytes).ok()?;
    let left = record.streams.iter().any(|stream| stream.windows_remaining);
    (left && record.pipeline_id == pipeline_id && record.run_id == run.run_id).then_some(Left {
        selected: record.manifest_inputs.selected_stream_names,
        ended: record.ended_streams,
        positions: record.cursor_boundaries,
    })
}

#[cfg(test)]
#[path = "../../tests/unit/commit/waiting/tests.rs"]
mod tests;
