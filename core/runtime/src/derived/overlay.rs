//! A control store that reads a pipeline's real state and keeps every write in memory, for a
//! command that goes through a run's steps and leaves nothing behind.

use std::collections::BTreeMap;
use std::time::Duration;

use clyote_core::commit::{CasResult, CommitControlPort, CommitError, ObjectRef, VersionedObject};
use clyote_core::destinations::DestinationStore;

/// Whether `path` is a control record of `pipeline_id` itself: its cursor, its lease and its runs.
#[must_use]
pub fn is_record_of(pipeline_id: &str, path: &str) -> bool {
    [
        "pipelines/",
        "runs/",
        "commits/",
        "outcomes/",
        "maintenance/",
    ]
    .iter()
    .any(|root| {
        path.strip_prefix(root)
            .and_then(|rest| rest.strip_prefix(pipeline_id))
            .is_some_and(|rest| rest.starts_with('/'))
    })
}

/// A store that reads the pipeline's real state and keeps every write in memory.
pub struct Overlay {
    real: Option<DestinationStore>,
    /// The pipeline whose real records are not read.
    from_start: Option<String>,
    written: BTreeMap<String, VersionedObject>,
    counter: u64,
}

impl Overlay {
    /// An overlay over nothing: the pipeline looks new, so its input is read from the start.
    #[must_use]
    pub fn fresh() -> Self {
        Self::over(None)
    }

    /// An overlay over the real state, when there is one: the pipeline reads from its own cursor.
    #[must_use]
    pub fn over(real: Option<DestinationStore>) -> Self {
        Self {
            real,
            from_start: None,
            written: BTreeMap::new(),
            counter: 0,
        }
    }

    /// An overlay over the real state in which the pipeline `pipeline_id` looks new: its input is
    /// read from the start, and the records of its output tables are the real ones.
    #[must_use]
    pub fn from_start(real: Option<DestinationStore>, pipeline_id: &str) -> Self {
        Self {
            from_start: Some(pipeline_id.to_owned()),
            ..Self::over(real)
        }
    }

    fn visible(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        if let Some(object) = self.written.get(path) {
            return Ok(Some(object.clone()));
        }
        if self
            .from_start
            .as_deref()
            .is_some_and(|pipeline_id| is_record_of(pipeline_id, path))
        {
            return Ok(None);
        }
        match self.real.as_mut() {
            Some(real) => real.read(path, timeout),
            None => Ok(None),
        }
    }

    fn write(&mut self, path: &str, bytes: Vec<u8>) -> u64 {
        self.counter += 1;
        // Generations the overlay hands out are far above the real ones, so a stale one never matches.
        let generation = u64::MAX / 2 + self.counter;
        self.written
            .insert(path.to_owned(), VersionedObject { bytes, generation });
        generation
    }
}

impl CommitControlPort for Overlay {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.visible(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        match self.compare_and_swap(path, None, bytes, timeout)? {
            CasResult::Written { generation } => Ok(generation),
            CasResult::Conflict => Err(CommitError::ConcurrentModification),
        }
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        let current = self.visible(path, timeout)?.map(|object| object.generation);
        if current != expected_generation {
            return Ok(CasResult::Conflict);
        }
        Ok(CasResult::Written {
            generation: self.write(path, bytes),
        })
    }

    /// Every output object is one that a real run wrote, since a planning run writes none.
    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.real
            .as_mut()
            .ok_or(CommitError::StoreFailure)?
            .verify_output(object, timeout)
    }
}
