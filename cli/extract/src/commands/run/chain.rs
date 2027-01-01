//! The streams that the later runs of a `--max-runs` chain leave out.
//!
//! A run that reads tables can end with work left in one of them while it read the others to their
//! end. The next run of the chain goes on with the ones left and does not read the others again: a
//! table read whole would be written once for each run, and so would the last instant of a date
//! cursor that more rows share than the state remembers. The next command reads every stream.

use std::collections::BTreeSet;

use clyote_core::commit::RunManifest;
use clyote_core::execution::ExecutionPlan;

/// What the runs of a chain selected so far.
#[derive(Default)]
pub(super) struct Chain {
    /// The streams of the run before, by stream key, as its record names them.
    before: Vec<String>,
}

impl Chain {
    /// After the run `manifest` tells of, which left work: leave out of `plan` the streams `ended`
    /// that the run read to their end. A stored run (`reused`), which a chain started again with
    /// the same key meets, does not say which those were; but the streams that the run before it
    /// had and it has not ended in the run before it.
    pub(super) fn goes_on(
        &mut self,
        plan: &mut ExecutionPlan,
        manifest: &RunManifest,
        reused: bool,
        ended: &BTreeSet<usize>,
    ) {
        let selected = &manifest.configuration.selected_stream_names;
        if reused {
            let ended: BTreeSet<usize> = plan
                .selected_stream_descriptors()
                .into_iter()
                .filter(|stream| {
                    self.before.contains(&stream.stream_key)
                        && !selected.contains(&stream.stream_key)
                })
                .map(|stream| stream.source_index)
                .collect();
            plan.leave_out(&ended);
        } else {
            plan.leave_out(ended);
        }
        self.before.clone_from(selected);
    }
}
