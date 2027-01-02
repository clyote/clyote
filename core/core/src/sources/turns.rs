//! The order a run reads its tables in, when it is not the one of the file: the streams the last
//! runs left waiting go first. The run goes on, and the command says it once in its log.
//!
//! The runs of a `--max-runs` chain keep the order of the first of them that read. A chain leaves
//! out a stream that reached its end, so it comes to every stream, and a stream whose read always
//! fails stays behind the ones the chain can still load.

use std::cell::RefCell;

/// Which stream a run began with in the place of the one the file names first, and why.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Turn {
    /// The stream read first of those read by a cursor, by its name in command output.
    pub stream: String,
    /// In how many of the last committed runs it waited.
    pub waited_runs: usize,
    /// How many runs ended without a commit since the last one that had one. Each of them moved
    /// the start to the next stream.
    pub failed_runs: usize,
}

#[derive(Default)]
struct Noted {
    turn: Option<Turn>,
    /// The source indexes of the streams, in the order of the last read.
    read: Option<Vec<usize>>,
    /// The order the later runs of a chain keep.
    kept: Option<Vec<usize>>,
}

thread_local! {
    static NOTED: RefCell<Noted> = RefCell::default();
}

/// Note how the read this thread is executing begins, for [`take`].
pub(super) fn note(turn: Turn) {
    NOTED.with_borrow_mut(|noted| noted.turn = Some(turn));
}

/// Note the order of the streams this thread reads, for [`Chain::keep`].
pub(super) fn note_order(order: Vec<usize>) {
    NOTED.with_borrow_mut(|noted| noted.read = Some(order));
}

/// The order the chain this thread executes keeps.
pub(super) fn kept() -> Option<Vec<usize>> {
    NOTED.with_borrow(|noted| noted.kept.clone())
}

/// What was noted on this thread since the last take, taken. `None` for the order of the file.
pub fn take() -> Option<Turn> {
    NOTED.with_borrow_mut(|noted| noted.turn.take())
}

/// The runs of one command, on this thread. Dropping it forgets their order.
pub struct Chain(());

impl Chain {
    /// Begin a chain, which has read nothing yet.
    #[must_use]
    pub fn begin() -> Self {
        NOTED.take();
        Self(())
    }

    /// Keep the order of the run that just ended for the ones that follow. A stored result read
    /// nothing, so the next run then takes its own.
    pub fn keep(&self) {
        NOTED.with_borrow_mut(|noted| noted.kept = noted.read.clone());
    }
}

impl Drop for Chain {
    fn drop(&mut self) {
        NOTED.take();
    }
}
