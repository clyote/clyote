//! The clock a source reads by: its elapsed time starts with the read. The runs of a `--max-runs`
//! chain share one clock, and a source holds its time to the deadline of its own run
//! (`limits.elapsed`), so without this a chain longer than one deadline would end at it.

use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::execution::Clock;

/// The clock of a run, with its elapsed time counted from the start of the read.
pub(super) struct ReadClock<'a> {
    clock: &'a mut dyn Clock,
    began: Duration,
}

impl<'a> ReadClock<'a> {
    pub(super) fn begin(clock: &'a mut dyn Clock) -> Self {
        let began = clock.elapsed();
        Self { clock, began }
    }
}

impl Clock for ReadClock<'_> {
    fn now(&self) -> DateTime<Utc> {
        self.clock.now()
    }
    fn elapsed(&self) -> Duration {
        self.clock.elapsed().saturating_sub(self.began)
    }
    fn sleep(&mut self, duration: Duration) {
        self.clock.sleep(duration);
    }
    fn jitter_unit(&self) -> f64 {
        self.clock.jitter_unit()
    }
    fn fork_for_worker(&self) -> Option<Box<dyn Clock + Send>> {
        let clock = self.clock.fork_for_worker()?;
        Some(Box::new(Forked {
            clock,
            began: self.began,
        }))
    }
}

/// The same clock for a worker of the read.
struct Forked {
    clock: Box<dyn Clock + Send>,
    began: Duration,
}

impl Clock for Forked {
    fn now(&self) -> DateTime<Utc> {
        self.clock.now()
    }
    fn elapsed(&self) -> Duration {
        self.clock.elapsed().saturating_sub(self.began)
    }
    fn sleep(&mut self, duration: Duration) {
        self.clock.sleep(duration);
    }
    fn jitter_unit(&self) -> f64 {
        self.clock.jitter_unit()
    }
    fn fork_for_worker(&self) -> Option<Box<dyn Clock + Send>> {
        let clock = self.clock.fork_for_worker()?;
        Some(Box::new(Self {
            clock,
            began: self.began,
        }))
    }
}
