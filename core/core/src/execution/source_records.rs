//! Which selected streams keep a record of the job they started.
//!
//! An asynchronous job is started once and found again by a later attempt, through a record that
//! the destination of the run keeps. A destination without a place for such records cannot load
//! these streams.
use super::*;
use std::collections::BTreeSet;

impl ExecutionPlan {
    /// The keys of the selected streams that start a job, or read a parent that does.
    pub(crate) fn streams_with_job_records(&self) -> BTreeSet<&str> {
        self.selected
            .iter()
            .zip(&self.selected_stream_keys)
            .filter(|(index, _)| self.starts_a_job(**index))
            .map(|(_, key)| key.as_str())
            .collect()
    }

    fn starts_a_job(&self, selected: usize) -> bool {
        let mut pending = vec![selected];
        let mut read = BTreeSet::new();
        while let Some(index) = pending.pop() {
            if !read.insert(index) {
                continue;
            }
            for stream in self.forms_read(index) {
                if stream.async_retriever.is_some() {
                    return true;
                }
                if let Some(partition) = &stream.partition {
                    pending.extend(partition.parent_indices());
                }
            }
        }
        false
    }

    /// The forms of a stream that a run of this Pipeline can read: its declaration, and what a
    /// delegating stream reads with a cursor, which only an incremental selection has.
    fn forms_read(&self, index: usize) -> impl Iterator<Item = &Stream> {
        let incremental = self
            .selected
            .iter()
            .zip(&self.selected_modes)
            .any(|(selected, mode)| *selected == index && *mode == SyncMode::Incremental);
        let delegated = self
            .delegated_incremental
            .get(&index)
            .filter(|_| incremental)
            .map(|delegation| &*delegation.incremental);
        self.streams.get(index).into_iter().chain(delegated)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/source_records/tests.rs"]
mod tests;
