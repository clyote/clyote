//! What `clyote run --sample` reads of a table: the pages it asks for, of each stream. A stream that has
//! them ends with success and the next one starts, and its statement asks for no more rows than
//! that. A run reads whole tables under the limits of the run.

use crate::execution::{Limits, Mode};

/// The rows of one page of a sample.
const PAGE_ROWS: usize = 512;
/// The most stored objects a page of a sample reads, so that a place of many small or empty
/// objects is never read whole.
const PAGE_OBJECTS: usize = 64;

/// The sample of one stream. In a run that is no sample every method leaves the read as it is.
pub struct TableSample {
    pages: Option<usize>,
    sent: usize,
}

impl TableSample {
    /// The sample of one stream.
    #[must_use]
    pub fn of(mode: Mode, limits: &Limits) -> Self {
        let pages = match mode {
            Mode::Sample { pages } => Some(pages.min(limits.pages)),
            _ => None,
        };
        Self { pages, sent: 0 }
    }

    /// The pages a read may take of all its streams together. A sample counts them for each
    /// stream instead.
    #[must_use]
    pub fn run_pages(mode: Mode, limits: &Limits) -> usize {
        match mode {
            Mode::Sample { .. } => usize::MAX,
            _ => limits.pages,
        }
    }

    /// The most rows the sample takes of the stream.
    #[must_use]
    pub fn rows(&self) -> Option<usize> {
        self.pages.map(|pages| pages.saturating_mul(PAGE_ROWS))
    }

    /// The most stored objects the sample reads of the stream, for a source that reads whole
    /// objects.
    #[must_use]
    pub fn objects(&self) -> Option<usize> {
        self.pages.map(|pages| pages.saturating_mul(PAGE_OBJECTS))
    }

    /// The row limit of the statement: one row more than the sample takes, which tells a table
    /// read in full from one read in part.
    #[must_use]
    pub fn row_limit(&self) -> Option<usize> {
        self.rows().map(|rows| rows.saturating_add(1))
    }

    /// Whether the stream has its pages, so that a further row is left unread.
    #[must_use]
    pub fn full(&self) -> bool {
        self.pages.is_some_and(|pages| self.sent >= pages)
    }

    /// Count a page of the stream.
    pub fn page_sent(&mut self) {
        self.sent += 1;
    }
}

#[cfg(test)]
#[path = "../../tests/unit/sources/sample/tests.rs"]
mod tests;
