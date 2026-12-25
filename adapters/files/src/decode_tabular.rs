//! Shared tabular-row to Arrow [`RecordBatch`] builder and Arrow-to-JSON conversion.
//!
//! CSV, JSON/JSONL, Avro and Excel `.xlsx` decoders are readers of rows ([`TableReader`]) and are
//! built here, so schema inference, declared-column projection, nullability enforcement and budget
//! checks behave identically across every format.
//!
//! An object is read twice. The first pass learns its columns, their types, its rows and the text
//! they hold, and keeps none of the values. The arrays those rows need are compared with the budget
//! then, before any is allocated, and the second pass fills them one row at a time.

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, BooleanArray, BooleanBuilder, Date32Array,
    Date32Builder, Float64Array, Float64Builder, Int64Array, Int64Builder, RecordBatch,
    StringArray, StringBuilder, TimestampMicrosecondBuilder,
};
use arrow::datatypes::{
    DataType, Field, Float16Type, Float32Type, Schema, SchemaRef, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType,
};
use chrono::{DateTime, NaiveDate, Utc};
use clyote_core::execution::{NullReason, Replaced, RowNulls};
use clyote_core::mapping::value_forms::{NumberColumn, NumberColumns};
use serde_json::{Map, Value};

use crate::columns::{ColumnType, Declared};
use crate::decode::{DecodeBudget, DecodeError, EXACT_INTEGER_LIMIT, plain_type};

/// What one column takes besides its values: its name, its field and its array.
const COLUMN_BYTES: usize = 256;

const REPEATED_NAME: &str = "An object names two columns alike, so the run stopped before it committed. Rename one, or declare columns without it.";

/// One value of a row, as a reader gives it.
pub(crate) enum Cell {
    Value(Value),
    /// A shared string of a workbook: every cell that shows it points at the one copy.
    Shared(Arc<str>),
    /// A value the file holds and no column can: its column holds null.
    Replaced(NullReason),
}

thread_local! {
    /// The [`Cell::Replaced`] values of the object last built on this thread, by row.
    static REPLACED: RefCell<Vec<(usize, RowNulls)>> = const { RefCell::new(Vec::new()) };
}

/// The values replaced by null while the object last decoded on this thread was built, by the row
/// of its batch.
pub(crate) fn take_replaced() -> Vec<(usize, RowNulls)> {
    REPLACED.take()
}

/// Add to `replaced` the values of `batch` that its rows as JSON, `records`, hold as null: a
/// number or date JSON cannot hold. `found` holds those inside a nested value.
pub(crate) fn note_unheld(
    batch: &RecordBatch,
    records: &[Value],
    mut found: Vec<(usize, Replaced)>,
    replaced: &mut Vec<(usize, RowNulls)>,
) {
    let schema = batch.schema();
    for (column, field) in schema.fields().iter().enumerate() {
        let array = batch.column(column);
        for (row, record) in records.iter().enumerate() {
            if record.get(field.name()).is_some_and(Value::is_null) && !array.is_null(row) {
                found.push((row, Replaced::new(field.name(), NullReason::OutOfRange)));
            }
        }
    }
    if found.is_empty() {
        return;
    }
    // One entry for each row.
    let mut rows: BTreeMap<usize, RowNulls> = std::mem::take(replaced).into_iter().collect();
    for (row, value) in found {
        rows.entry(row).or_default().replaced.push(value);
    }
    replaced.extend(rows);
}

/// The columns of an object, as one pass over it meets them.
pub(crate) struct Columns<'a> {
    names: Vec<String>,
    index: BTreeMap<String, usize>,
    /// The columns the stream declares, when it does: no other is read.
    declared: Option<&'a Declared>,
    wanted: Vec<bool>,
    /// Columns met by name, in the values of each row, rather than listed in a header.
    by_name: bool,
    met_any: bool,
    bytes: usize,
    memory_bytes: usize,
}

impl<'a> Columns<'a> {
    fn new(declared: Option<&'a Declared>, memory_bytes: usize) -> Self {
        Self {
            names: Vec::new(),
            index: BTreeMap::new(),
            declared,
            wanted: Vec::new(),
            by_name: false,
            met_any: false,
            bytes: 0,
            memory_bytes,
        }
    }

    fn declares(&self, name: &str) -> bool {
        self.declared
            .is_none_or(|declared| declared.columns.iter().any(|column| column.name == name))
    }

    /// The next column of a header row.
    pub(crate) fn push(&mut self, name: String) -> Result<usize, DecodeError> {
        self.met_any = true;
        self.bytes = self
            .bytes
            .saturating_add(name.len())
            .saturating_add(COLUMN_BYTES);
        if self.bytes > self.memory_bytes {
            return Err(DecodeError::Budget);
        }
        let position = self.names.len();
        let wanted = self.declares(&name);
        // Two columns of one name: only one of them could be read.
        if wanted && self.index.contains_key(&name) {
            return Err(DecodeError::Row {
                message: REPEATED_NAME,
                detail: format!("the header has column {name} twice"),
            });
        }
        self.wanted.push(wanted);
        self.index.insert(name.clone(), position);
        self.names.push(name);
        Ok(position)
    }

    /// The column `name`, for a reader that meets its columns by name. `None` when the stream
    /// declares its columns and this is not one of them.
    pub(crate) fn named(&mut self, name: &str) -> Result<Option<usize>, DecodeError> {
        self.met_any = true;
        self.by_name = true;
        if let Some(&position) = self.index.get(name) {
            return Ok(Some(position));
        }
        if !self.declares(name) {
            return Ok(None);
        }
        self.push(name.to_owned()).map(Some)
    }

    /// Whether the values of the column at `position` are read.
    pub(crate) fn wants(&self, position: usize) -> bool {
        self.wanted.get(position).copied().unwrap_or(false)
    }

    /// Adds the values of one object to `cells`, by the columns their keys name.
    pub(crate) fn object_cells(
        &mut self,
        object: Map<String, Value>,
        cells: &mut Vec<(usize, Cell)>,
    ) -> Result<(), DecodeError> {
        cells.clear();
        for (name, value) in object {
            if let Some(position) = self.named(&name)?
                && !value.is_null()
            {
                cells.push((position, Cell::Value(value)));
            }
        }
        Ok(())
    }
}

/// What a reader calls with each row: its values that are not null, by column position, and the
/// ones it replaced by null.
pub(crate) type RowSink<'a> = dyn FnMut(&[(usize, Cell)]) -> Result<(), DecodeError> + 'a;

/// The rows of one object, read from its bytes as many times as asked, the same each time.
pub(crate) trait TableReader {
    /// The cells are the file's own text, as in CSV: a text column keeps them as they are, and
    /// any other column reads its value from them.
    fn cells_are_text(&self) -> bool {
        false
    }

    /// Reads the object from its start, naming its columns in `columns` and giving `row` each row.
    fn read(&self, columns: &mut Columns<'_>, row: &mut RowSink<'_>) -> Result<(), DecodeError>;
}

/// What the first pass keeps of one column.
#[derive(Clone, Copy, Debug, Default)]
struct Seen {
    int: bool,
    float: bool,
    boolean: bool,
    other: bool,
    wide_int: bool,
    /// The bytes of its text, which a text column holds.
    text: usize,
}

impl Seen {
    fn note(&mut self, cell: &Cell, cells_are_text: bool, infer: bool) {
        let value = match cell {
            Cell::Replaced(_) => return,
            Cell::Shared(text) => {
                self.other = true;
                self.text = self.text.saturating_add(text.len());
                return;
            }
            Cell::Value(value) => value,
        };
        self.text = self.text.saturating_add(match value {
            Value::String(text) => text.len(),
            Value::Array(_) | Value::Object(_) => value.to_string().len(),
            _ => 0,
        });
        if !infer {
            return;
        }
        // A cell of a text file counts as a number or a boolean when reading it as one loses
        // nothing, else it is the text it already is.
        let scalar;
        let value = match value {
            Value::String(text) if cells_are_text => match scalar_cell(text) {
                Some(found) if !(found.is_number() && number_loses_text(text.trim())) => {
                    scalar = found;
                    &scalar
                }
                _ => value,
            },
            value => value,
        };
        match value {
            Value::Null => {}
            Value::Bool(_) => self.boolean = true,
            Value::Number(n) => {
                if let Some(integer) = n.as_i64() {
                    self.int = true;
                    self.wide_int |= beyond_float(integer);
                } else if is_integer_text(&n.to_string()) {
                    // Past 64 bits: the float next to it is another number.
                    self.other = true;
                } else {
                    self.float = true;
                }
            }
            Value::String(_) | Value::Array(_) | Value::Object(_) => self.other = true,
        }
    }

    fn data_type(&self, cells_are_text: bool) -> DataType {
        // A float column would round an integer past 2^53 of a text file.
        let other = self.other || (cells_are_text && self.float && self.wide_int);
        if other {
            DataType::Utf8
        } else if self.boolean && !self.int && !self.float {
            DataType::Boolean
        } else if self.float && !self.boolean {
            DataType::Float64
        } else if self.int && !self.boolean {
            DataType::Int64
        } else {
            DataType::Utf8
        }
    }
}

/// What the first pass over an object learns.
struct Survey<'a> {
    columns: Columns<'a>,
    seen: Vec<Seen>,
    rows: usize,
}

fn survey<'a>(
    table: &dyn TableReader,
    declared: Option<&'a Declared>,
    budget: DecodeBudget,
) -> Result<Survey<'a>, DecodeError> {
    let mut columns = Columns::new(declared, budget.memory_bytes);
    let mut seen: Vec<Seen> = Vec::new();
    let mut rows = 0_usize;
    let cells_are_text = table.cells_are_text();
    table.read(&mut columns, &mut |cells| {
        if rows >= budget.max_records {
            return Err(DecodeError::Budget);
        }
        rows += 1;
        for (position, cell) in cells {
            if *position >= seen.len() {
                seen.resize(position + 1, Seen::default());
            }
            seen[*position].note(cell, cells_are_text, declared.is_none());
        }
        Ok(())
    })?;
    if !columns.met_any {
        return Err(DecodeError::Unreadable);
    }
    seen.resize(columns.names.len(), Seen::default());
    Ok(Survey {
        columns,
        seen,
        rows,
    })
}

/// Reads a table into Arrow [`RecordBatch`]es, conforming to `stream` when an earlier object
/// already established the stream schema, or inferring a normalized schema otherwise. The columns
/// named in `text` are text whatever their cells hold.
pub(crate) fn table_to_batches(
    table: &dyn TableReader,
    stream: Option<&SchemaRef>,
    text: &BTreeSet<String>,
    held_bytes: usize,
    budget: DecodeBudget,
) -> Result<(SchemaRef, Vec<RecordBatch>), DecodeError> {
    let survey = survey(table, None, budget)?;
    let inferred = infer_schema(&survey, table.cells_are_text(), text);
    let schema = match stream {
        Some(existing) => {
            check_schema_match(&inferred, existing)?;
            existing.clone()
        }
        None => inferred,
    };
    let batches = build_batches(table, &schema, &survey, false, held_bytes, budget)?;
    Ok((schema, batches))
}

/// Reads a table projected onto `declared` columns, casting and checking nullability strictly.
pub(crate) fn table_to_declared_batches(
    table: &dyn TableReader,
    declared: &Declared,
    held_bytes: usize,
    budget: DecodeBudget,
) -> Result<Vec<RecordBatch>, DecodeError> {
    let survey = survey(table, Some(declared), budget)?;
    for col in &declared.columns {
        if !survey.columns.index.contains_key(&col.name) {
            return Err(DecodeError::Mismatch(format!(
                "column {} is missing where the declared type is {}",
                col.name,
                col.column_type.name()
            )));
        }
    }
    build_batches(table, &declared.schema, &survey, true, held_bytes, budget)
}

fn check_schema_match(object: &Schema, stream: &Schema) -> Result<(), DecodeError> {
    for field in stream.fields() {
        match object.field_with_name(field.name()) {
            Err(_) => {
                return Err(DecodeError::Mismatch(format!(
                    "column {} is missing",
                    field.name()
                )));
            }
            Ok(found) if !compatible_inferred(found.data_type(), field.data_type()) => {
                return Err(DecodeError::Mismatch(format!(
                    "column {} is {} where the stream has {}",
                    field.name(),
                    found.data_type(),
                    field.data_type()
                )));
            }
            Ok(_) => {}
        }
    }
    if let Some(extra) = object
        .fields()
        .iter()
        .find(|f| stream.field_with_name(f.name()).is_err())
    {
        return Err(DecodeError::Mismatch(format!(
            "column {} is not in the stream",
            extra.name()
        )));
    }
    Ok(())
}

fn compatible_inferred(found: &DataType, expected: &DataType) -> bool {
    found == expected
        || matches!(
            (found, expected),
            (DataType::Int64, DataType::Float64) | (_, DataType::Utf8)
        )
}

fn infer_schema(survey: &Survey<'_>, cells_are_text: bool, text: &BTreeSet<String>) -> SchemaRef {
    let names = &survey.columns.names;
    let mut order: Vec<usize> = (0..names.len()).collect();
    // Columns met by name have no order of their own: a header's columns keep theirs.
    if survey.columns.by_name {
        order.sort_by(|a, b| names[*a].cmp(&names[*b]));
    }
    let fields: Vec<Field> = order
        .into_iter()
        .map(|position| {
            let data_type = if text.contains(&names[position]) {
                DataType::Utf8
            } else {
                survey.seen[position].data_type(cells_are_text)
            };
            Field::new(&names[position], data_type, true)
        })
        .collect();
    Arc::new(Schema::new(fields))
}

/// The least an array of `rows` values takes: what is compared with the budget before it is made.
fn array_bytes(data_type: &DataType, rows: usize, text: usize) -> usize {
    match data_type {
        DataType::Utf8 | DataType::Binary => rows.saturating_mul(4).saturating_add(text),
        DataType::Int64 | DataType::Float64 | DataType::Timestamp(..) => rows.saturating_mul(8),
        DataType::Date32 => rows.saturating_mul(4),
        _ => rows / 8,
    }
}

/// The array of one column, filled a row at a time.
enum Column {
    Text(StringBuilder),
    Integer(Int64Builder),
    Number(Float64Builder),
    Boolean(BooleanBuilder),
    Date(Date32Builder),
    Timestamp(TimestampMicrosecondBuilder, Option<Arc<str>>),
    Binary(BinaryBuilder),
}

impl Column {
    fn new(data_type: &DataType, rows: usize, text: usize) -> Result<Self, DecodeError> {
        Ok(match data_type {
            DataType::Utf8 => Self::Text(StringBuilder::with_capacity(rows, text)),
            DataType::Int64 => Self::Integer(Int64Builder::with_capacity(rows)),
            DataType::Float64 => Self::Number(Float64Builder::with_capacity(rows)),
            DataType::Boolean => Self::Boolean(BooleanBuilder::with_capacity(rows)),
            DataType::Date32 => Self::Date(Date32Builder::with_capacity(rows)),
            DataType::Timestamp(TimeUnit::Microsecond, zone) => Self::Timestamp(
                TimestampMicrosecondBuilder::with_capacity(rows),
                zone.clone(),
            ),
            DataType::Binary => Self::Binary(BinaryBuilder::with_capacity(rows, text)),
            _ => return Err(DecodeError::Unreadable),
        })
    }

    fn append_null(&mut self) {
        match self {
            Self::Text(builder) => builder.append_null(),
            Self::Integer(builder) => builder.append_null(),
            Self::Number(builder) => builder.append_null(),
            Self::Boolean(builder) => builder.append_null(),
            Self::Date(builder) => builder.append_null(),
            Self::Timestamp(builder, _) => builder.append_null(),
            Self::Binary(builder) => builder.append_null(),
        }
    }

    fn append(
        &mut self,
        field: &Field,
        found: Option<&Cell>,
        cells_are_text: bool,
        strict_declared: bool,
    ) -> Result<(), DecodeError> {
        let mismatch = || {
            DecodeError::Mismatch(format!(
                "column {} has a value that does not convert to {}",
                field.name(),
                field.data_type()
            ))
        };
        // A text column takes a shared string as it is, with no copy of its own.
        if let (Self::Text(builder), Some(Cell::Shared(text))) = (&mut *self, found) {
            builder.append_value(text);
            return Ok(());
        }
        let value = cell(found, field.data_type(), cells_are_text);
        let value: &Value = &value;
        if value.is_null() {
            if !field.is_nullable() {
                let reason = if strict_declared {
                    "the document declares it nullable: false"
                } else {
                    "the stream's first object declares it required"
                };
                return Err(DecodeError::Mismatch(format!(
                    "column {} holds a null where {reason}",
                    field.name()
                )));
            }
            self.append_null();
            return Ok(());
        }
        match self {
            Self::Text(builder) => match value {
                Value::String(s) => builder.append_value(s),
                Value::Bool(b) => builder.append_value(if *b { "true" } else { "false" }),
                Value::Number(n) => builder.append_value(n.to_string()),
                other => builder.append_value(other.to_string()),
            },
            Self::Integer(builder) => {
                builder.append_value(value_as_i64(value).ok_or_else(mismatch)?);
            }
            Self::Number(builder) => {
                let parsed = value_as_f64(value).ok_or_else(mismatch)?;
                // A later object whose integers the stream's float column would round.
                if cells_are_text && !strict_declared && value.as_i64().is_some_and(beyond_float) {
                    return Err(mismatch());
                }
                builder.append_value(parsed);
            }
            Self::Boolean(builder) => {
                builder.append_value(value_as_bool(value).ok_or_else(mismatch)?);
            }
            Self::Date(builder) => {
                builder.append_value(value_as_date32(value).ok_or_else(mismatch)?);
            }
            Self::Timestamp(builder, _) => {
                builder.append_value(value_as_timestamp_micros(value).ok_or_else(mismatch)?);
            }
            Self::Binary(builder) => {
                builder.append_value(value.as_str().ok_or_else(mismatch)?.as_bytes());
            }
        }
        Ok(())
    }

    fn finish(self) -> ArrayRef {
        match self {
            Self::Text(mut builder) => Arc::new(builder.finish()),
            Self::Integer(mut builder) => Arc::new(builder.finish()),
            Self::Number(mut builder) => Arc::new(builder.finish()),
            Self::Boolean(mut builder) => Arc::new(builder.finish()),
            Self::Date(mut builder) => Arc::new(builder.finish()),
            Self::Timestamp(mut builder, zone) => {
                let array = builder.finish();
                Arc::new(match zone {
                    Some(zone) => array.with_timezone(zone),
                    None => array,
                })
            }
            Self::Binary(mut builder) => Arc::new(builder.finish()),
        }
    }
}

/// The second pass: the batch of `schema`, filled from the table within the budget. No batch for a
/// table with no row.
fn build_batches(
    table: &dyn TableReader,
    schema: &SchemaRef,
    survey: &Survey<'_>,
    strict_declared: bool,
    held_bytes: usize,
    budget: DecodeBudget,
) -> Result<Vec<RecordBatch>, DecodeError> {
    let mut sources = Vec::with_capacity(schema.fields().len());
    let mut needed = held_bytes;
    for field in schema.fields() {
        let Some(&source) = survey.columns.index.get(field.name().as_str()) else {
            return Err(DecodeError::Mismatch(format!(
                "column {} is missing",
                field.name()
            )));
        };
        let text = survey.seen[source].text;
        needed = needed.saturating_add(array_bytes(field.data_type(), survey.rows, text));
        sources.push(source);
    }
    // Rows times width, before any of it is allocated.
    if needed > budget.memory_bytes {
        return Err(DecodeError::Budget);
    }
    let mut columns = schema
        .fields()
        .iter()
        .zip(&sources)
        .map(|(field, source)| {
            Column::new(field.data_type(), survey.rows, survey.seen[*source].text)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let cells_are_text = table.cells_are_text();
    let mut again = Columns::new(survey.columns.declared, budget.memory_bytes);
    // Where each column of the object is in the row at hand.
    let mut at = vec![usize::MAX; survey.columns.names.len()];
    let mut replaced = Vec::new();
    let mut row = 0_usize;
    table.read(&mut again, &mut |cells| {
        for (index, (position, _)) in cells.iter().enumerate() {
            at[*position] = index;
        }
        let mut nulls = RowNulls::default();
        for ((column, field), source) in columns.iter_mut().zip(schema.fields()).zip(&sources) {
            let found = cells.get(at[*source]).map(|(_, found)| found);
            column.append(field, found, cells_are_text, strict_declared)?;
            if let Some(Cell::Replaced(reason)) = found {
                nulls.replaced.push(Replaced::new(field.name(), *reason));
            }
        }
        if !nulls.is_empty() {
            replaced.push((row, nulls));
        }
        row += 1;
        for (position, _) in cells {
            at[*position] = usize::MAX;
        }
        Ok(())
    })?;
    REPLACED.set(replaced);
    let batch = RecordBatch::try_new_with_options(
        schema.clone(),
        columns.into_iter().map(Column::finish).collect(),
        &arrow::array::RecordBatchOptions::new().with_row_count(Some(survey.rows)),
    )
    .map_err(|_| DecodeError::Unreadable)?;
    let memory = held_bytes.saturating_add(batch.get_array_memory_size());
    if memory > budget.memory_bytes {
        return Err(DecodeError::Budget);
    }
    if batch.num_rows() == 0 {
        Ok(Vec::new())
    } else {
        Ok(vec![batch])
    }
}

/// The cell as a column of `data_type` reads it. The text of a file stays text for a text column,
/// and for an integer column when it is an integer, so that it is read whole or refused.
fn cell<'a>(found: Option<&'a Cell>, data_type: &DataType, cells_are_text: bool) -> Cow<'a, Value> {
    match found {
        Some(Cell::Value(Value::String(text)))
            if cells_are_text
                && !matches!(data_type, DataType::Utf8)
                && !(matches!(data_type, DataType::Int64) && is_integer_text(text.trim())) =>
        {
            Cow::Owned(parse_scalar_cell(text))
        }
        Some(Cell::Value(value)) => Cow::Borrowed(value),
        Some(Cell::Shared(text)) => Cow::Owned(Value::String(text.to_string())),
        Some(Cell::Replaced(_)) | None => Cow::Owned(Value::Null),
    }
}

fn value_as_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Number(n) => n.as_i64().or_else(|| {
            // An integer past 64 bits is refused: the float next to it is another number.
            if is_integer_text(&n.to_string()) {
                return None;
            }
            let f = n.as_f64()?;
            (f.is_finite() && f.fract() == 0.0 && f >= i64::MIN as f64 && f < i64::MAX as f64)
                .then_some(f as i64)
        }),
        Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn value_as_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Number(n) => n.as_f64().filter(|f| f.is_finite()),
        Value::String(s) => s.trim().parse::<f64>().ok().filter(|f| f.is_finite()),
        _ => None,
    }
}

fn value_as_bool(value: &Value) -> Option<bool> {
    match value {
        Value::Bool(b) => Some(*b),
        Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Some(true),
            "false" | "0" | "no" => Some(false),
            _ => None,
        },
        Value::Number(n) => match n.as_i64() {
            Some(1) => Some(true),
            Some(0) => Some(false),
            _ => None,
        },
        _ => None,
    }
}

fn value_as_date32(value: &Value) -> Option<i32> {
    let text = value.as_str()?.trim();
    let date = clyote_core::time::parse_date(text)?;
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1)?;
    i32::try_from(date.signed_duration_since(epoch).num_days()).ok()
}

fn value_as_timestamp_micros(value: &Value) -> Option<i64> {
    if let Some(n) = value.as_i64() {
        return Some(n);
    }
    let text = value.as_str()?.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(text) {
        return Some(dt.with_timezone(&Utc).timestamp_micros());
    }
    if let Some(naive) = clyote_core::time::parse_naive_timestamp(text) {
        return Some(naive.and_utc().timestamp_micros());
    }
    if let Some(date) = clyote_core::time::parse_date(text) {
        return Some(date.and_hms_opt(0, 0, 0)?.and_utc().timestamp_micros());
    }
    None
}

/// Whether `text` is written as an integer: digits, with an optional sign.
fn is_integer_text(text: &str) -> bool {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
}

/// Whether a float column may round `integer`.
fn beyond_float(integer: i64) -> bool {
    i128::from(integer).abs() > EXACT_INTEGER_LIMIT
}

/// The digits of `mantissa` without the zeros that lead or trail them.
fn significant_digits(mantissa: &str) -> String {
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    digits.trim_matches('0').to_owned()
}

/// Whether `text`, which reads as a number, says more than the number keeps: a `+` sign, a
/// leading zero, an integer past 64 bits, or a decimal with more digits than a float holds.
fn number_loses_text(text: &str) -> bool {
    if text.starts_with('+') {
        return true;
    }
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    let mantissa = unsigned.split(['e', 'E']).next().unwrap_or(unsigned);
    if matches!(mantissa.as_bytes(), [b'0', b'0'..=b'9', ..]) {
        return true;
    }
    if is_integer_text(text) {
        return text.parse::<i64>().is_err();
    }
    let significant = significant_digits(mantissa);
    if significant.is_empty() {
        return false;
    }
    let Ok(number) = text.parse::<f64>() else {
        return false;
    };
    // A number too small for a float reads as zero, or with fewer digits than it has.
    if !number.is_normal() {
        return true;
    }
    match significant.len() {
        ..=15 => false,
        // A float written by a common tool has up to 17 digits: it is that float when the
        // float, written with as many, gives the same ones.
        count @ (16 | 17) => {
            let written = format!("{number:.*e}", count - 1);
            let mantissa = written.split('e').next().unwrap_or(&written);
            significant_digits(mantissa) != significant
        }
        _ => true,
    }
}

/// What a column that is not text reads from a cell of a text file.
fn parse_scalar_cell(raw: &str) -> Value {
    scalar_cell(raw).unwrap_or_else(|| Value::String(raw.to_owned()))
}

/// The null, boolean or number a cell reads as; `None` when it is only text.
fn scalar_cell(raw: &str) -> Option<Value> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Some(Value::Null);
    }
    if trimmed.eq_ignore_ascii_case("true") {
        return Some(Value::Bool(true));
    }
    if trimmed.eq_ignore_ascii_case("false") {
        return Some(Value::Bool(false));
    }
    if let Ok(i) = trimmed.parse::<i64>() {
        // With a leading zero it is read as a float below: `00123` is a number to a declared
        // integer or number, and `01` is no boolean.
        if !(trimmed.len() > 1 && (trimmed.starts_with('0') || trimmed.starts_with("-0"))) {
            return Some(Value::Number(i.into()));
        }
    }
    if let Ok(f) = trimmed.parse::<f64>()
        && f.is_finite()
        && let Some(num) = serde_json::Number::from_f64(f)
    {
        return Some(Value::Number(num));
    }
    None
}

/// The forms the values of one stream take as JSON. By default a number that JSON has no own
/// form for is its text, and a nested value is JSON.
#[derive(Debug, Default)]
pub(crate) struct JsonForms {
    /// The columns that take a number.
    pub(crate) numbers: NumberColumns,
    /// The columns a rule of `protect` names: their numbers are text whatever `numbers` says.
    pub(crate) protected: BTreeSet<String>,
    /// The columns whose nested values are the text Arrow shows.
    pub(crate) shown: BTreeSet<String>,
}

/// How a number of one column is written.
#[derive(Clone, Copy)]
enum Numeric {
    Text,
    Any,
    For(NumberColumn),
}

impl JsonForms {
    fn numeric(&self, name: &str) -> Numeric {
        if self.protected.contains(name) {
            return Numeric::Text;
        }
        match &self.numbers {
            NumberColumns::All => Numeric::Any,
            NumberColumns::Only(columns) => columns
                .get(name)
                .map_or(Numeric::Text, |column| Numeric::For(*column)),
        }
    }
}

/// Converts an Arrow [`RecordBatch`] into JSON object rows for standard Clyote sinks that do not
/// consume Arrow batches directly via `typed_page`.
pub fn batch_to_json_records(batch: &RecordBatch) -> Result<Vec<Value>, DecodeError> {
    json_records(batch, &JsonForms::default(), &mut Vec::new())
}

/// [`batch_to_json_records`] in the forms of one stream. `lost` takes each nested value written
/// with a null for a value it held.
pub(crate) fn json_records(
    batch: &RecordBatch,
    forms: &JsonForms,
    lost: &mut Vec<(usize, Replaced)>,
) -> Result<Vec<Value>, DecodeError> {
    let schema = batch.schema();
    let num_rows = batch.num_rows();
    let columns: Vec<(Numeric, bool)> = schema
        .fields()
        .iter()
        .map(|field| {
            (
                forms.numeric(field.name()),
                forms.shown.contains(field.name()),
            )
        })
        .collect();
    let mut rows = Vec::with_capacity(num_rows);
    for row_idx in 0..num_rows {
        let mut obj = Map::with_capacity(schema.fields().len());
        for (col_idx, field) in schema.fields().iter().enumerate() {
            let col = batch.column(col_idx);
            let (numeric, shown) = columns[col_idx];
            let mut unheld = false;
            let value = array_cell_to_json(col.as_ref(), row_idx, numeric, shown, &mut unheld);
            if unheld {
                lost.push((row_idx, Replaced::new(field.name(), NullReason::OutOfRange)));
            }
            obj.insert(field.name().clone(), value);
        }
        rows.push(Value::Object(obj));
    }
    Ok(rows)
}

fn array_cell_to_json(
    array: &dyn Array,
    row: usize,
    numeric: Numeric,
    shown: bool,
    lost: &mut bool,
) -> Value {
    if array.is_null(row) {
        return Value::Null;
    }
    match array.data_type() {
        DataType::Boolean => array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .map_or(Value::Null, |a| Value::Bool(a.value(row))),
        DataType::Int64 => array
            .as_any()
            .downcast_ref::<Int64Array>()
            .map_or(Value::Null, |a| Value::Number(a.value(row).into())),
        DataType::Float64 => array
            .as_any()
            .downcast_ref::<Float64Array>()
            .and_then(|a| serde_json::Number::from_f64(a.value(row)))
            .map_or(Value::Null, Value::Number),
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Decimal128(..) => match numeric {
            Numeric::Text => display_text(array, row).map_or(Value::Null, Value::String),
            Numeric::Any => number_or_text(array, row, |text| text.parse().ok()),
            Numeric::For(column) => number_or_text(array, row, |text| column.number(text)),
        },
        DataType::Utf8 => array
            .as_any()
            .downcast_ref::<StringArray>()
            .map_or(Value::Null, |a| Value::String(a.value(row).to_owned())),
        DataType::Date32 => array
            .as_any()
            .downcast_ref::<Date32Array>()
            .and_then(|a| {
                let epoch = NaiveDate::from_ymd_opt(1970, 1, 1)?;
                let date =
                    epoch.checked_add_signed(chrono::Duration::days(i64::from(a.value(row))))?;
                Some(Value::String(date.format("%Y-%m-%d").to_string()))
            })
            .unwrap_or(Value::Null),
        DataType::Timestamp(unit @ TimeUnit::Microsecond, _) => timestamp(array, row, *unit),
        DataType::Binary => array
            .as_any()
            .downcast_ref::<arrow::array::BinaryArray>()
            .map_or(Value::Null, |a| {
                use base64::Engine as _;
                Value::String(base64::engine::general_purpose::STANDARD.encode(a.value(row)))
            }),
        // Arrow's text of these quotes nothing, so it cannot be read back.
        DataType::List(_)
        | DataType::LargeList(_)
        | DataType::FixedSizeList(..)
        | DataType::Struct(_)
        | DataType::Map(..)
            if !shown =>
        {
            Value::String(nested_to_json(array, row, lost).to_string())
        }
        _ => display_text(array, row).map_or(Value::Null, Value::String),
    }
}

fn display_text(array: &dyn Array, row: usize) -> Option<String> {
    arrow::util::display::array_value_to_string(array, row).ok()
}

/// The number `read` finds in Arrow's text of a cell, or else that text; null for `NaN` or an
/// infinity, which no number holds.
fn number_or_text(
    array: &dyn Array,
    row: usize,
    read: impl FnOnce(&str) -> Option<serde_json::Number>,
) -> Value {
    let not_finite = match array.data_type() {
        DataType::Float16 => array
            .as_primitive_opt::<Float16Type>()
            .is_some_and(|values| !values.value(row).is_finite()),
        DataType::Float32 => array
            .as_primitive_opt::<Float32Type>()
            .is_some_and(|values| !values.value(row).is_finite()),
        _ => false,
    };
    if not_finite {
        return Value::Null;
    }
    display_text(array, row).map_or(Value::Null, |text| {
        read(&text).map_or(Value::String(text), Value::Number)
    })
}

fn timestamp(array: &dyn Array, row: usize, unit: TimeUnit) -> Value {
    instant(array, row, unit).map_or(Value::Null, |at| Value::String(at.to_rfc3339()))
}

/// The instant of a timestamp cell, when it is one a date can hold.
fn instant(array: &dyn Array, row: usize, unit: TimeUnit) -> Option<DateTime<Utc>> {
    match unit {
        TimeUnit::Second => array
            .as_primitive_opt::<TimestampSecondType>()
            .and_then(|a| DateTime::from_timestamp(a.value(row), 0)),
        TimeUnit::Millisecond => array
            .as_primitive_opt::<TimestampMillisecondType>()
            .and_then(|a| DateTime::from_timestamp_millis(a.value(row))),
        TimeUnit::Microsecond => array
            .as_primitive_opt::<TimestampMicrosecondType>()
            .and_then(|a| DateTime::from_timestamp_micros(a.value(row))),
        TimeUnit::Nanosecond => array
            .as_primitive_opt::<TimestampNanosecondType>()
            .map(|a| DateTime::from_timestamp_nanos(a.value(row))),
    }
}

/// A value inside a list, a struct or a map, or one of these itself, as JSON. A decimal is a
/// number here. `lost` is set when a value that is held is written as null.
fn nested_to_json(array: &dyn Array, row: usize, lost: &mut bool) -> Value {
    if array.data_type() == &DataType::Null || array.is_null(row) {
        return Value::Null;
    }
    // Inside a nested value a type keeps the file's spelling: a dictionary, a view, a large text.
    let plain = plain_type(array.data_type());
    if &plain != array.data_type() {
        return match arrow::compute::cast(array.slice(row, 1).as_ref(), &plain) {
            Ok(one) => nested_to_json(one.as_ref(), 0, lost),
            Err(_) => {
                *lost = true;
                Value::Null
            }
        };
    }
    let value = match array.data_type() {
        DataType::List(_) => list_to_json(array.as_list::<i32>().value(row).as_ref(), lost),
        DataType::LargeList(_) => list_to_json(array.as_list::<i64>().value(row).as_ref(), lost),
        DataType::FixedSizeList(..) => {
            list_to_json(array.as_fixed_size_list().value(row).as_ref(), lost)
        }
        DataType::Struct(_) => {
            let columns = array.as_struct();
            Value::Object(
                columns
                    .fields()
                    .iter()
                    .zip(columns.columns())
                    .map(|(field, column)| {
                        let value = nested_to_json(column.as_ref(), row, lost);
                        (field.name().clone(), value)
                    })
                    .collect(),
            )
        }
        DataType::Map(..) => {
            let entries = array.as_map().value(row);
            let pairs = (0..entries.len())
                .map(|entry| {
                    let key = nested_to_json(entries.column(0).as_ref(), entry, lost);
                    let value = nested_to_json(entries.column(1).as_ref(), entry, lost);
                    (key, value)
                })
                .collect();
            map_to_json(pairs)
        }
        DataType::Decimal32(..) | DataType::Decimal64(..) | DataType::Decimal256(..) => {
            number_or_text(array, row, |text| text.parse().ok())
        }
        DataType::Timestamp(unit, _) => timestamp(array, row, *unit),
        _ => array_cell_to_json(array, row, Numeric::Any, false, lost),
    };
    *lost |= value.is_null();
    value
}

fn list_to_json(items: &dyn Array, lost: &mut bool) -> Value {
    Value::Array(
        (0..items.len())
            .map(|item| nested_to_json(items, item, lost))
            .collect(),
    )
}

/// A map as an object when its keys are texts that all differ, else as a list of its entries.
fn map_to_json(pairs: Vec<(Value, Value)>) -> Value {
    let by_name = {
        let mut names = BTreeSet::new();
        pairs
            .iter()
            .all(|(key, _)| key.as_str().is_some_and(|key| names.insert(key)))
    };
    if by_name {
        Value::Object(
            pairs
                .into_iter()
                .filter_map(|(key, value)| Some((key.as_str()?.to_owned(), value)))
                .collect(),
        )
    } else {
        Value::Array(
            pairs
                .into_iter()
                .map(|(key, value)| serde_json::json!({"key": key, "value": value}))
                .collect(),
        )
    }
}

/// Converts a declared [`ColumnType`] into its JSON Schema property representation for discovery.
pub(crate) fn column_type_json_schema(column_type: ColumnType, nullable: bool) -> Value {
    let base = match column_type {
        ColumnType::String | ColumnType::Binary => "string",
        ColumnType::Integer => "integer",
        ColumnType::Number => "number",
        ColumnType::Boolean => "boolean",
        ColumnType::Timestamp => "string",
        ColumnType::Date => "string",
    };
    let mut map = Map::new();
    if nullable {
        map.insert("type".to_owned(), serde_json::json!([base, "null"]));
    } else {
        map.insert("type".to_owned(), serde_json::json!(base));
    }
    match column_type {
        ColumnType::Timestamp => {
            map.insert("format".to_owned(), serde_json::json!("date-time"));
        }
        ColumnType::Date => {
            map.insert("format".to_owned(), serde_json::json!("date"));
        }
        _ => {}
    }
    Value::Object(map)
}
