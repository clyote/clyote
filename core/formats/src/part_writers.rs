//! Staged parts written at once (`write_parallelism` above 1). The sink still cuts, names and
//! lists its parts on the run's thread: a writing thread only hashes one finished part and writes
//! it. At most `limit` writes run at once, the sink waits while they all do, and each object joins
//! the sink's list in the order its part was cut, so the list is the one a run writing in turn
//! makes. The first failure stops new writes, waits for the running ones and is the answer of
//! every later call, so no list is taken with a part missing.
use crate::StagedObject;
use clyote_core::execution::{ExecutionError, ObjectPort, write_immutable_part};
use std::collections::VecDeque;
use std::thread::JoinHandle;
use std::time::Duration;

/// How often a sink that waits for a write looks again.
const WAIT_TICK: Duration = Duration::from_millis(1);

type Writer = Box<dyn ObjectPort + Send>;

/// One finished part, ready to be written.
pub(crate) struct Part {
    pub(crate) stream_index: usize,
    pub(crate) part: usize,
    pub(crate) records: usize,
    pub(crate) path: String,
    pub(crate) data: Vec<u8>,
}

impl Part {
    /// Write the part with `store` and say what was staged.
    pub(crate) fn write(
        self,
        store: &mut (impl ObjectPort + ?Sized),
        timeout: Duration,
    ) -> Result<StagedObject, ExecutionError> {
        let Self {
            stream_index,
            part,
            records,
            path,
            data,
        } = self;
        let bytes = data.len();
        let object = write_immutable_part(store, path, data, records as u64, timeout)?;
        Ok(StagedObject {
            path: object.path,
            stream_index,
            part,
            records,
            bytes,
            generation: object.generation,
            sha256: object.sha256,
        })
    }
}

type Writing = JoinHandle<(Writer, Result<StagedObject, ExecutionError>)>;

/// One write, in the order its part was cut.
enum Upload {
    Running {
        /// The memory the part holds until its write ends.
        held: usize,
        thread: Writing,
    },
    Ended(Result<StagedObject, ExecutionError>),
}

impl Upload {
    fn has_finished(&self) -> bool {
        matches!(self, Self::Running { thread, .. } if thread.is_finished())
    }

    /// Wait for a running write and give its writer back to `idle`.
    fn join(&mut self, idle: &mut Vec<Writer>) {
        if matches!(self, Self::Ended(_)) {
            return;
        }
        // A writing thread that panicked answers as this placeholder, and its writer is gone.
        let running = std::mem::replace(self, Self::Ended(Err(ExecutionError::Concurrency)));
        if let Self::Running { thread, .. } = running
            && let Ok((writer, result)) = thread.join()
        {
            idle.push(writer);
            *self = Self::Ended(result);
        }
    }
}

/// The writes of one sink. Dropping it waits for those that run, so a run that fails, is cancelled
/// or loses its lease writes nothing after it has ended.
pub(crate) struct PartWriters {
    limit: usize,
    idle: Vec<Writer>,
    writes: VecDeque<Upload>,
    failed: Option<ExecutionError>,
}

impl PartWriters {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit,
            idle: Vec::new(),
            writes: VecDeque::new(),
            failed: None,
        }
    }

    /// The memory of the parts being written.
    pub(crate) fn held(&self) -> usize {
        self.writes
            .iter()
            .map(|write| match write {
                Upload::Running { held, .. } => *held,
                Upload::Ended(_) => 0,
            })
            .fold(0, usize::saturating_add)
    }

    fn running(&self) -> usize {
        self.writes
            .iter()
            .filter(|write| matches!(write, Upload::Running { .. }))
            .count()
    }

    /// Start the write of `part` on a thread of its own, waiting while `limit` writes run. The
    /// part comes back when `store` forks no writer: the caller then writes it itself, after every
    /// earlier part has been listed.
    pub(crate) fn start(
        &mut self,
        store: &impl ObjectPort,
        part: Part,
        timeout: Duration,
        staged: &mut Vec<StagedObject>,
    ) -> Result<Option<Part>, ExecutionError> {
        self.wait(staged, |writers| writers.running() >= writers.limit)?;
        let Some(mut writer) = self.idle.pop().or_else(|| store.fork_for_writer()) else {
            self.finish(staged)?;
            return Ok(Some(part));
        };
        let held = part.data.capacity();
        let spawned = std::thread::Builder::new()
            .name(format!("{}-write", clyote_core::product::NAME))
            .spawn(move || {
                let result = part.write(writer.as_mut(), timeout);
                (writer, result)
            });
        match spawned {
            Ok(thread) => {
                self.writes.push_back(Upload::Running { held, thread });
                Ok(None)
            }
            // The part went with the closure: no later call may answer as if it had been written.
            Err(_) => Err(self.stop(ExecutionError::Concurrency)),
        }
    }

    /// Wait until the parts being written hold at most `room` bytes.
    pub(crate) fn make_room(
        &mut self,
        room: usize,
        staged: &mut Vec<StagedObject>,
    ) -> Result<(), ExecutionError> {
        self.wait(staged, |writers| writers.held() > room)
    }

    /// Wait for every write, so `staged` lists every part handed over.
    pub(crate) fn finish(&mut self, staged: &mut Vec<StagedObject>) -> Result<(), ExecutionError> {
        self.wait(staged, |writers| !writers.writes.is_empty())
    }

    fn wait(
        &mut self,
        staged: &mut Vec<StagedObject>,
        busy: impl Fn(&Self) -> bool,
    ) -> Result<(), ExecutionError> {
        self.collect(staged)?;
        while busy(self) {
            std::thread::sleep(WAIT_TICK);
            self.collect(staged)?;
        }
        Ok(())
    }

    /// Take the writes that have ended and list those at the front, in order.
    fn collect(&mut self, staged: &mut Vec<StagedObject>) -> Result<(), ExecutionError> {
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        for write in &mut self.writes {
            if write.has_finished() {
                write.join(&mut self.idle);
            }
        }
        if self
            .writes
            .iter()
            .any(|write| matches!(write, Upload::Ended(Err(_))))
        {
            return Err(self.stop(ExecutionError::Concurrency));
        }
        while matches!(self.writes.front(), Some(Upload::Ended(_))) {
            if let Some(Upload::Ended(Ok(object))) = self.writes.pop_front() {
                staged.push(object);
            }
        }
        Ok(())
    }

    /// Wait for the running writes and keep the failure of the earliest part that has one, the one
    /// a run writing in turn meets; `otherwise` when none has.
    fn stop(&mut self, otherwise: ExecutionError) -> ExecutionError {
        for write in &mut self.writes {
            write.join(&mut self.idle);
        }
        let error = self
            .writes
            .drain(..)
            .find_map(|write| match write {
                Upload::Ended(Err(error)) => Some(error),
                _ => None,
            })
            .unwrap_or(otherwise);
        self.failed = Some(error.clone());
        error
    }
}

impl Drop for PartWriters {
    fn drop(&mut self) {
        for write in &mut self.writes {
            write.join(&mut self.idle);
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/part_writers/tests.rs"]
mod tests;
