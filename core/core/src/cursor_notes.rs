//! What a run says about the cursor values it read: the warnings of the streams whose cursor
//! loses records or repeats them. Stream and field names and counts only, never a value.
use std::cell::RefCell;

/// The code of [`CursorNoteKind::NotSorted`].
const NOT_SORTED_CODE: &str = "CLY-RUN-CURSOR-NOT-SORTED";

/// One warning about the cursor of one stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorNote {
    pub stream: String,
    pub field: String,
    pub kind: CursorNoteKind,
}

/// What was found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CursorNoteKind {
    /// Records with no readable cursor value.
    Unreadable { records: usize },
    /// A record's time is finer than the granularity between two request windows.
    FinerThanGranularity,
    /// The cursor is sent in a format that keeps only the `unit`, under `append`.
    CoarserFormat { unit: &'static str },
    /// `oldest_first` under pages asked for by number or offset.
    CountedPages,
    /// `oldest_first`, and a record older than one already read arrived.
    NotSorted,
}

impl CursorNote {
    /// The closed name of what was found, for the event.
    #[must_use]
    pub fn reason(&self) -> &'static str {
        match self.kind {
            CursorNoteKind::Unreadable { .. } => "unreadable",
            CursorNoteKind::FinerThanGranularity => "finer_than_granularity",
            CursorNoteKind::CoarserFormat { .. } => "coarser_format",
            CursorNoteKind::CountedPages => "counted_pages",
            CursorNoteKind::NotSorted => "not_sorted",
        }
    }

    /// The records counted, where the warning counts any.
    #[must_use]
    pub fn records(&self) -> Option<usize> {
        match self.kind {
            CursorNoteKind::Unreadable { records } => Some(records),
            _ => None,
        }
    }

    /// The warning a person reads.
    #[must_use]
    pub fn message(&self) -> String {
        let Self {
            stream,
            field,
            kind,
        } = self;
        match kind {
            CursorNoteKind::Unreadable { records } => format!(
                "Stream {stream}: {records} records have no readable cursor value in `{field}` (missing, null, or in a form `incremental.read_formats` does not name). They were read and did not move the cursor. If the source changed the form, add it to read_formats."
            ),
            CursorNoteKind::FinerThanGranularity => format!(
                "Stream {stream}: `{field}` is finer than `incremental.granularity`, so records dated between two request windows can be missed if the source compares the full time. Set granularity: PT0S."
            ),
            CursorNoteKind::CoarserFormat { unit } => format!(
                "Stream {stream}: `{field}` is sent in a format that keeps only the {unit}, and the records hold more, so with append the records of the last {unit} are written again on every run. Use is_client_side_incremental: true or write_mode: append_deduped."
            ),
            CursorNoteKind::CountedPages => format!(
                "Stream {stream}: oldest_first on `{field}` with page or offset paging: a record changed during a read can shift pages and be missed."
            ),
            CursorNoteKind::NotSorted => format!(
                "Stream {stream}: `{field}` is not oldest first: remove oldest_first from the manifest ({NOT_SORTED_CODE})."
            ),
        }
    }
}

thread_local! {
    static NOTED: RefCell<Vec<CursorNote>> = const { RefCell::new(Vec::new()) };
}

/// Note a warning of the run this thread is executing, for [`take`].
pub(crate) fn note(found: CursorNote) {
    NOTED.with(|noted| noted.borrow_mut().push(found));
}

/// The warnings of the last run of this thread since the last take, taken.
pub fn take() -> Vec<CursorNote> {
    NOTED.with(|noted| std::mem::take(&mut *noted.borrow_mut()))
}
