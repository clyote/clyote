//! CSV object decoder for the `files` source family.

use std::io::Cursor;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use serde_json::Value;

use crate::columns::Declared;
use crate::decode::{DecodeBudget, DecodeError};
use crate::decode_tabular::{
    Cell, Columns, RowSink, TableReader, table_to_batches, table_to_declared_batches,
};
use crate::format::FormatOptions;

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
        let mut reader = csv::ReaderBuilder::new()
            .delimiter(self.delimiter)
            .has_headers(true)
            .flexible(true)
            .from_reader(Cursor::new(self.text));
        let headers = reader.headers().map_err(|_| DecodeError::Unreadable)?;
        if headers.is_empty() {
            return Err(DecodeError::Unreadable);
        }
        let width = headers.len();
        for header in headers {
            let name = header.trim();
            if name.is_empty() {
                return Err(DecodeError::Unreadable);
            }
            columns.push(name.to_owned())?;
        }
        let mut record = csv::StringRecord::new();
        let mut cells = Vec::new();
        while reader
            .read_record(&mut record)
            .map_err(|_| DecodeError::Unreadable)?
        {
            cells.clear();
            for (position, cell) in record.iter().take(width).enumerate() {
                if columns.wants(position) && !cell.trim().is_empty() {
                    cells.push((position, Cell::Value(Value::String(cell.to_owned()))));
                }
            }
            row(&cells)?;
        }
        Ok(())
    }
}
