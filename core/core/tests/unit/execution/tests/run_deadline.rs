use super::*;

use crate::execution::{DeduplicationProgress, SinkCompletion};

/// A clock the sink moves.
struct Moved(Rc<Cell<u64>>);
impl Clock for Moved {
    fn now(&self) -> DateTime<Utc> {
        parse_datetime("2026-09-27T00:00:00Z").unwrap()
            + chrono::Duration::seconds(self.0.get() as i64)
    }
    fn elapsed(&self) -> Duration {
        Duration::from_secs(self.0.get())
    }
    fn sleep(&mut self, _: Duration) {}
}

/// A finish whose work goes on: the lease is checked at `checked` seconds into the run, and the
/// work in flight ends at `ended`, past the lease.
struct SlowFinish {
    clock: Rc<Cell<u64>>,
    checked: u64,
    ended: u64,
}
impl RecordSink for SlowFinish {
    fn page(&mut self, _: usize, _: &[Value]) -> Result<()> {
        Ok(())
    }
}
impl CompletingRecordSink for SlowFinish {
    fn finish(self) -> Result<Vec<crate::commit::ObjectRef>> {
        Err(ExecutionError::Sink)
    }

    fn finish_supervised_with_metrics(
        self,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<SinkCompletion> {
        self.clock.set(self.checked);
        let stopped = progress.checkpoint();
        self.clock.set(self.ended);
        Err(stopped.err().unwrap_or(ExecutionError::Sink))
    }
}

/// Runs a finish that checks the lease at `checked` and ends at `ended`, with a lease of 60
/// seconds in a run of `deadline` seconds.
fn slow_run(deadline: u64, checked: u64, ended: u64) -> CommittedExecutionError {
    let clock = Rc::new(Cell::new(0));
    let mut control = CommitStore::default();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":1}]})),
        (200, json!({"items":[{"id":2}]})),
    ]);
    two_stream_plan()
        .execute_and_commit_selected_streams(
            &mut control,
            "test",
            "run-slow".into(),
            "attempt-slow".into(),
            "worker-a",
            crate::commit::LeasePolicy::new(
                Duration::from_secs(60),
                Duration::from_secs(5),
                Duration::from_secs(1),
                Duration::from_secs(deadline),
                Duration::from_secs(5),
            )
            .unwrap(),
            &NeverCancelled,
            &mut http,
            &mut Secrets::default(),
            &mut Moved(clock.clone()),
            SlowFinish {
                clock,
                checked,
                ended,
            },
            &Limits::default(),
            &BTreeMap::new(),
        )
        .map(|_| ())
        .unwrap_err()
}

#[test]
fn a_run_past_its_time_limit_says_so_and_a_lapsed_lease_still_says_lease() {
    // The time limit, then work in flight that outlives the lease, which ends with the limit.
    let error = slow_run(30, 26, 40);
    assert!(
        matches!(
            error,
            CommittedExecutionError::Execution(ExecutionError::Deadline)
        ),
        "{error:?}"
    );
    // The lease lapsed with time still left: that is a lost lease.
    let error = slow_run(3000, 100, 100);
    assert!(
        matches!(
            error,
            CommittedExecutionError::Commit(crate::commit::CommitError::LeaseExpired)
        ),
        "{error:?}"
    );
}
