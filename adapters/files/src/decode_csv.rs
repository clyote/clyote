//! CSV object decoder for the `files` source family.

use std::cell::Cell as Slot;
use std::io::Read as _;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use serde_json::Value;

use crate::columns::Declared;
use crate::decode::{DecodeBudget, DecodeError};
use crate::decode_tabular::{
    Cell, Columns, RowSink, TableReader, table_to_batches, table_to_declared_batches,
};
use crate::format::FormatOptions;

/// What is read after the file's own text. The reader closes an open quote at the end of its
/// input without a word, so this comes back as a row of its own only when every quote was closed.
/// The mark is outside ASCII, so it holds no delimiter a stream can name.
const END_OF_FILE: &str = "\n\u{ffff}";
/// The one cell of the row [`END_OF_FILE`] makes.
const END_MARK: &str = "\u{ffff}";

const LONGER_ROW: &str = "A row of an object does not fit its header, so the run stopped before it committed. Quote a cell that holds the delimiter, or name the missing column in the header.";

/// The rows of one object with fewer cells than its header.
#[derive(Clone, Copy)]
pub(crate) struct ShortRows {
    pub(crate) count: usize,
    pub(crate) first_line: usize,
}

thread_local! {
    /// The [`ShortRows`] of the object last read on this thread. Set, never added to: an object
    /// is read twice.
    static SHORT_ROWS: Slot<Option<ShortRows>> = const { Slot::new(None) };
}

/// The short rows of the object last decoded on this thread.
pub(crate) fn take_short_rows() -> Option<ShortRows> {
    SHORT_ROWS.take()
}

/// The line, from 1, of the row the reader places at `byte` of `text`. The reader's own count
/// is not used: it places a row before the line ends it has yet to skip.
fn line_at(text: &[u8], byte: u64) -> usize {
    let mut start = usize::try_from(byte).map_or(text.len(), |byte| byte.min(text.len()));
    while matches!(text.get(start), Some(b'\r' | b'\n')) {
        start += 1;
    }
    let ends = text
        .iter()
        .enumerate()
        .take(start)
        .filter(|&(at, &byte)| byte == b'\n' || (byte == b'\r' && text.get(at + 1) != Some(&b'\n')))
        .count();
    ends + 1
}

pub(crate) fn decode_csv(
    bytes: Vec<u8>,
    stream: Option<&SchemaRef>,
    options: &FormatOptions,
    budget: DecodeBudget,
) -> Result<(SchemaRef, Vec<RecordBatch>), DecodeError> {
    let table = CsvTable::new(&bytes, options.delimiter, budget)?;
    table_to_batches(&table, stream, &options.text, bytes.len(), budget)
}

pub(crate) fn decode_csv_declared(
    bytes: Vec<u8>,
    declared: &Declared,
    options: &FormatOptions,
    budget: DecodeBudget,
) -> Result<Vec<RecordBatch>, DecodeError> {
    let table = CsvTable::new(&bytes, options.delimiter, budget)?;
    table_to_declared_batches(&table, declared, bytes.len(), budget)
}

struct CsvTable<'a> {
    text: &'a [u8],
    delimiter: u8,
}

impl<'a> CsvTable<'a> {
    fn new(bytes: &'a [u8], delimiter: u8, budget: DecodeBudget) -> Result<Self, DecodeError> {
        if bytes.len() > budget.max_bytes {
            return Err(DecodeError::Budget);
        }
        // Strip optional UTF-8 BOM so spreadsheets exported from Excel/Office parse cleanly.
        let text = bytes.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(bytes);
        Ok(Self { text, delimiter })
    }
}

impl TableReader for CsvTable<'_> {
    fn cells_are_text(&self) -> bool {
        true
    }

    fn read(&self, columns: &mut Columns<'_>, row: &mut RowSink<'_>) -> Result<(), DecodeError> {
        if self.text.iter().all(|byte| matches!(byte, b'\r' | b'\n')) {
            return Err(DecodeError::Unreadable);
        }
        let mut reader = csv::ReaderBuilder::new()
            .delimiter(self.delimiter)
            .has_headers(true)
            // Rows of another width are checked here: a short one is read.
            .flexible(true)
            .from_reader(self.text.chain(END_OF_FILE.as_bytes()));
        let headers = reader.headers().map_err(|_| DecodeError::Unreadable)?;
        if headers.is_empty() {
            return Err(DecodeError::Unreadable);
        }
        let width = headers.len();
        // Where the row last read starts.
        let mut last = headers.position().map_or(0, csv::Position::byte);
        for (position, header) in headers.iter().enumerate() {
            let name = header.trim();
            if name.is_empty() {
                return Err(DecodeError::Damaged(format!(
                    "column {} of the header has no name",
                    position + 1
                )));
            }
            columns.push(name.to_owned())?;
        }
        let end = (self.text.len() + END_OF_FILE.len()) as u64;
        let mut record = csv::StringRecord::new();
        let mut cells = Vec::new();
        // The count of the short rows and where the first one starts.
        let mut short: Option<(usize, u64)> = None;
        loop {
            if !reader
                .read_record(&mut record)
                .map_err(|_| DecodeError::Unreadable)?
            {
                return Err(DecodeError::Damaged(format!(
                    "the row that starts on line {} opens a quote that is never closed",
                    line_at(self.text, last)
                )));
            }
            if record.len() == 1
                && record.get(0) == Some(END_MARK)
                && reader.position().byte() == end
            {
                break;
            }
            last = record.position().map_or(0, csv::Position::byte);
            if record.len() > width {
                return Err(DecodeError::Row {
                    message: LONGER_ROW,
                    detail: format!(
                        "line {} has {} cells where the header has {width}",
                        line_at(self.text, last),
                        record.len()
                    ),
                });
            }
            if record.len() < width {
                short.get_or_insert((0, last)).0 += 1;
            }
            cells.clear();
            for (position, cell) in record.iter().enumerate() {
                if columns.wants(position) && !cell.trim().is_empty() {
                    cells.push((position, Cell::Value(Value::String(cell.to_owned()))));
                }
            }
            row(&cells)?;
        }
        SHORT_ROWS.set(short.map(|(count, first)| ShortRows {
            count,
            first_line: line_at(self.text, first),
        }));
        Ok(())
    }
}
