//! The streams that the later runs of a `--max-runs` chain leave out.
//!
//! A run that reads tables can end with work left in one of them while it read the others to their
//! end. The next run of the chain goes on with the ones left and does not read the others again: a
//! table read whole would be written once for each run, and so would the last instant of a date
//! cursor that more rows share than the state remembers. The next command reads every stream.

use std::collections::BTreeSet;

use clyote_core::commit::RunManifest;
use clyote_core::execution::ExecutionPlan;

/// Leave out of `plan`, which the next run of the chain follows, the streams that the run of
/// `manifest` read to their end. The record of the run names them, so a chain started again with
/// the same key, which meets the stored run, selects what the first one selected.
pub(super) fn goes_on(plan: &mut ExecutionPlan, manifest: &RunManifest) {
    let ended: BTreeSet<usize> = plan
        .selected_stream_descriptors()
        .into_iter()
        .filter(|stream| manifest.ended_streams.contains(&stream.stream_key))
        .map(|stream| stream.source_index)
        .collect();
    plan.leave_out(&ended);
}
