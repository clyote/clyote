//! The merge of a deduplicated view one committed object at a time, for a table too large to
//! merge whole. How it goes, for one stream:
//!
//! 1. The run's rows alone are deduplicated as any run's are: by the external sort, the winners
//!    kept in a file of the spill directory, or in the buffer when the sink does not spill.
//! 2. An index keeps, for each winner, 16 bytes of the SHA-256 of its key, its place and what
//!    became of it. The digest only finds a candidate: the full key decides.
//! 3. A view that no commit record proves to hold one row for each key is first read once for
//!    its keys, and refused when one repeats. Nothing is written before that.
//! 4. Each object is read in view order, one at a time, with the lease, the deadline and
//!    cancellation checked. Every committed row passes the key and cursor checks.
//! 5. A committed row of a higher rank than the run's row, or equal to it in value, stays, and
//!    the run's row is dropped. A row of the key that differs is replaced: its object is written
//!    again without it, from a second decode of the bytes held.
//! 6. Under a new schema every object is written again, and so are the small ones once more than
//!    16 hold fewer than half the rows of the largest. For `table: iceberg` an object that lacks
//!    the table's field IDs is written again too.
//! 7. A run key met in a second committed row fails the run. The winners not dropped are written
//!    after the objects.
//! 8. The sink answers with the places of the objects written again; the commit keeps the others.
use super::dedup::{KeyColumns, primary_key_bytes};
use super::dedup_spill::PlacedRows;
use super::retained::RetainedMeter;
use clyote_core::commit::{MAX_OBJECT_BYTES, MAX_OBJECT_RECORDS, ObjectRef};
use clyote_core::dedup::{
    ByObjectReport, CursorColumn, MAX_DEDUP_BYTES, WinnerRank, grouped_count, note_by_object,
};
use clyote_core::digest::BodyDigest;
use clyote_core::execution::{
    ByObjectStream, DeduplicationProgress, DestinationFormat, ExecutionError, retained_value_bytes,
};
use clyote_core::sources::failure::note_refused_line;
use parquet::file::metadata::ParquetMetaDataReader;
use serde_json::Value;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

/// More small objects than this are written again, together.
const SMALL_OBJECTS_KEPT: usize = 16;
/// The bytes the check of an unproven view holds for each committed row.
const DIGEST_BYTES: u64 = std::mem::size_of::<u128>() as u64;
/// The most rows one run deduplicates, which a refusal may name as a setting.
const MAX_RUN_RECORDS: u64 = 1_000_000;

/// The first 16 bytes of the SHA-256 of a key.
pub(crate) fn key_digest(key: &[u8]) -> u128 {
    let mut digest = BodyDigest::new();
    digest.update(key);
    let mut first = [0_u8; 16];
    first.copy_from_slice(&digest.finalize_bytes()[..16]);
    u128::from_be_bytes(first)
}

/// How the rows of one stream are read, keyed and ranked.
pub(crate) struct Rule<'a> {
    pub(crate) format: DestinationFormat,
    pub(crate) schema: &'a Value,
    pub(crate) primary_key: &'a [Vec<String>],
    pub(crate) columns: KeyColumns,
    pub(crate) cursor: Option<&'a CursorColumn>,
    /// [`key_digest`]; a test gives one that collides.
    pub(crate) digest: fn(&[u8]) -> u128,
    /// The Iceberg field ID of each column of the files this run writes, for `table: iceberg`.
    pub(crate) field_ids: Option<BTreeMap<String, i64>>,
}

/// Where the run's winners are kept.
pub(crate) enum RunRows {
    Memory(Vec<Value>),
    Spilled(PlacedRows),
}

impl RunRows {
    fn row(&mut self, place: u64) -> Result<Cow<'_, Value>, ExecutionError> {
        match self {
            Self::Memory(rows) => usize::try_from(place)
                .ok()
                .and_then(|place| rows.get(place))
                .map(Cow::Borrowed)
                .ok_or(ExecutionError::Sink),
            Self::Spilled(rows) => clyote_core::parse_written_json(&rows.row(place)?)
                .map(Cow::Owned)
                .map_err(|_| ExecutionError::Sink),
        }
    }

    /// The row at `place`, which is not asked for again.
    fn take(&mut self, place: u64) -> Result<Value, ExecutionError> {
        match self {
            Self::Memory(rows) => usize::try_from(place)
                .ok()
                .and_then(|place| rows.get_mut(place))
                .map(std::mem::take)
                .ok_or(ExecutionError::Sink),
            Self::Spilled(_) => self.row(place).map(Cow::into_owned),
        }
    }
}

/// What the committed rows read so far did to a winner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    /// No committed row had its key.
    Unmet,
    /// It replaces a committed row.
    Replaces,
    /// A committed row beats it, or already holds its value.
    Dropped,
}

/// One winner of the run in the index.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Winner {
    digest: u128,
    place: u64,
    fate: Fate,
}

impl Winner {
    /// The index entry of `row`, kept at `place`, charged to `meter`.
    pub(crate) fn new(
        rule: &Rule<'_>,
        row: &Value,
        place: u64,
        meter: &mut RetainedMeter,
    ) -> Result<Self, ExecutionError> {
        let key = primary_key_bytes(row, rule.primary_key, &rule.columns)?;
        meter.charge(std::mem::size_of::<Self>())?;
        Ok(Self {
            digest: (rule.digest)(&key),
            place,
            fate: Fate::Unmet,
        })
    }
}

/// What a committed row does to the run's winners.
enum Met {
    Stays,
    Replaced,
    /// A second committed row has the key of a winner.
    Twice,
}

/// The run's winners, found by the digest of their key.
pub(crate) struct Winners {
    rows: RunRows,
    index: Vec<Winner>,
}

impl Winners {
    pub(crate) fn new(rows: RunRows, mut index: Vec<Winner>) -> Self {
        index.sort_unstable_by_key(|winner| (winner.digest, winner.place));
        Self { rows, index }
    }

    /// The winners of a run that holds them in the buffer, in the order given.
    pub(crate) fn in_memory(
        rule: &Rule<'_>,
        rows: Vec<Value>,
        meter: &mut RetainedMeter,
    ) -> Result<Self, ExecutionError> {
        let index = rows
            .iter()
            .enumerate()
            .map(|(place, row)| Winner::new(rule, row, place as u64, meter))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self::new(RunRows::Memory(rows), index))
    }

    fn find(&mut self, rule: &Rule<'_>, key: &[u8]) -> Result<Option<usize>, ExecutionError> {
        let digest = (rule.digest)(key);
        let first = self.index.partition_point(|winner| winner.digest < digest);
        for at in first..self.index.len() {
            if self.index[at].digest != digest {
                break;
            }
            let row = self.rows.row(self.index[at].place)?;
            if primary_key_bytes(&row, rule.primary_key, &rule.columns)? == key {
                return Ok(Some(at));
            }
        }
        Ok(None)
    }

    fn meet(
        &mut self,
        rule: &Rule<'_>,
        record: &Value,
        position: usize,
    ) -> Result<Met, ExecutionError> {
        let key = committed_key(rule, record)?;
        let rank = WinnerRank::of(record, rule.cursor, false, position)?;
        let Some(at) = self.find(rule, &key)? else {
            return Ok(Met::Stays);
        };
        if self.index[at].fate != Fate::Unmet {
            return Ok(Met::Twice);
        }
        let row = self.rows.row(self.index[at].place)?;
        let stays = rank > WinnerRank::of(&row, rule.cursor, true, position)? || *row == *record;
        self.index[at].fate = if stays { Fate::Dropped } else { Fate::Replaces };
        Ok(if stays { Met::Stays } else { Met::Replaced })
    }

    /// Hands the winners not dropped to `write` in the order of their places, which is key order,
    /// and returns how many there were and the charge given back for those held in memory.
    fn write(
        mut self,
        meter: &mut RetainedMeter,
        write: &mut Write<'_>,
    ) -> Result<(usize, usize), ExecutionError> {
        self.index.sort_unstable_by_key(|winner| winner.place);
        let mut written = 0;
        let mut moved = 0;
        for winner in &self.index {
            if winner.fate != Fate::Dropped {
                let row = self.rows.take(winner.place)?;
                // A row in memory moves to `write`, which charges it where it goes.
                if matches!(self.rows, RunRows::Memory(_)) {
                    let bytes = retained_value_bytes(&row);
                    meter.release(bytes);
                    moved += bytes;
                }
                write(meter, row)?;
                written += 1;
            }
        }
        meter.release(self.index.len() * std::mem::size_of::<Winner>());
        Ok((written, moved))
    }
}

/// Takes one row of the merged view that is written anew.
pub(crate) type Write<'a> = dyn FnMut(&mut RetainedMeter, Value) -> Result<(), ExecutionError> + 'a;

/// What a merge by object did.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Merged {
    /// The places in the view of the objects written again, ascending.
    pub(crate) replaced: Vec<usize>,
    /// The run's rows written.
    pub(crate) run_rows: usize,
    /// The committed rows copied from the objects written again.
    pub(crate) copied_rows: u64,
    /// The committed objects and rows read.
    pub(crate) read_objects: usize,
    pub(crate) read_rows: u64,
    /// The charge given back for the run's rows in memory as they went to be written.
    pub(crate) moved_bytes: usize,
}

fn refuse(line: &str) -> ExecutionError {
    let error = ExecutionError::Budget;
    note_refused_line(format!("{}: {line}", error.code()));
    error
}

fn rows_of(objects: &[ObjectRef]) -> u64 {
    objects
        .iter()
        .fold(0, |sum, object| sum.saturating_add(object.records))
}

/// The refusal of a view that holds a key more than once, which only a whole merge repairs.
fn repeated_keys(stream: &ByObjectStream, run_rows: usize) -> ExecutionError {
    let rows = rows_of(&stream.objects);
    let setting = if rows.saturating_add(run_rows as u64) <= MAX_RUN_RECORDS {
        "Raise limits.max_records and limits.max_total_bytes until the whole table fits, or load"
    } else {
        "Load"
    };
    refuse(&format!(
        "{} holds {} rows and some keys more than once, so it cannot be merged file by file. \
         {setting} it into a new table with append_deduped: its runs leave one row per key.",
        stream.name,
        grouped_count(rows),
    ))
}

/// Says how far the merge got when the deadline stops it.
fn stopped(error: ExecutionError, stream: &ByObjectStream, read: usize) -> ExecutionError {
    if matches!(error, ExecutionError::Deadline) {
        note_refused_line(format!(
            "{}: {}: the run's deadline was reached after {} of {} files of the table were read. \
             Raise limits.deadline_seconds.",
            error.code(),
            stream.name,
            grouped_count(read as u64),
            grouped_count(stream.objects.len() as u64),
        ));
    }
    error
}

/// The key of a committed row. One written under an earlier type of a key column is refused: it
/// would not meet the same key in the run's rows, and the table would hold that key twice.
fn committed_key(rule: &Rule<'_>, record: &Value) -> Result<Vec<u8>, ExecutionError> {
    if !rule.columns.holds_key(record, rule.primary_key) {
        return Err(ExecutionError::Unsupported);
    }
    primary_key_bytes(record, rule.primary_key, &rule.columns)
}

/// The bytes of one committed object, charged to `meter`.
fn read_object(
    reference: &ObjectRef,
    meter: &mut RetainedMeter,
    progress: &mut dyn DeduplicationProgress,
) -> Result<bytes::Bytes, ExecutionError> {
    progress.checkpoint()?;
    let bytes = progress.read_committed(reference, MAX_OBJECT_BYTES)?;
    meter.charge(bytes.len())?;
    Ok(bytes.into())
}

/// Decodes one committed object row by row. The Parquet and ORC readers share `bytes`, so the
/// memory the caller charged for them is what the object takes.
fn visit_object(
    rule: &Rule<'_>,
    bytes: &bytes::Bytes,
    meter: &mut RetainedMeter,
    progress: &mut dyn DeduplicationProgress,
    visit: &mut Write<'_>,
) -> Result<(), ExecutionError> {
    // One object is bounded on its own: the run's limits are for its rows, not the table's.
    let (max_bytes, max_records) = (MAX_DEDUP_BYTES, MAX_OBJECT_RECORDS);
    match rule.format {
        DestinationFormat::Avro => super::decode::visit_avro_records(
            bytes,
            Some(rule.schema),
            max_bytes,
            max_records,
            progress,
            &mut |record| visit(meter, record),
        ),
        DestinationFormat::Parquet => super::decode::visit_shared_parquet_records(
            bytes.clone(),
            Some(rule.schema),
            max_bytes,
            max_records,
            progress,
            meter,
            visit,
        ),
        DestinationFormat::Orc => super::orc_read::visit_shared_orc_records(
            bytes.clone(),
            rule.schema,
            max_bytes,
            max_records,
            progress,
            meter,
            visit,
        ),
        DestinationFormat::Csv => super::csv_read::visit_csv_records(
            bytes,
            &super::parquet_columns(rule.schema)?,
            max_bytes,
            max_records,
            progress,
            &mut |record| visit(meter, record),
        ),
        DestinationFormat::Jsonl => super::jsonl_read::visit_jsonl_records(
            bytes,
            &super::parquet_columns(rule.schema)?,
            max_bytes,
            max_records,
            progress,
            &mut |record| visit(meter, record),
        ),
    }
}

/// Whether a committed Parquet file has the field IDs the table gives its columns. A reader of
/// the table finds a column by its ID, so a file written before `table: iceberg`, or for another
/// table, is written again instead of kept.
pub(crate) fn holds_field_ids(
    bytes: &[u8],
    field_ids: &BTreeMap<String, i64>,
) -> Result<bool, ExecutionError> {
    // The footer ends the file: the schema's bytes, their length in four and the magic in four.
    let end = bytes.len().checked_sub(8).ok_or(ExecutionError::Sink)?;
    let length: [u8; 4] = bytes[end..end + 4]
        .try_into()
        .map_err(|_| ExecutionError::Sink)?;
    let start = usize::try_from(u32::from_le_bytes(length))
        .ok()
        .and_then(|length| end.checked_sub(length))
        .ok_or(ExecutionError::Sink)?;
    // Only the schema is decoded, so the file is not copied.
    let schema = ParquetMetaDataReader::decode_schema(&bytes[start..end])
        .map_err(|_| ExecutionError::Sink)?;
    let columns = schema.root_schema().get_fields();
    Ok(columns.iter().all(|column| {
        let info = column.get_basic_info();
        if !info.has_id() {
            return false;
        }
        let id = i64::from(info.id());
        match field_ids.get(column.name()) {
            Some(expected) => *expected == id,
            // A column the schema no longer names must not share the ID of one it does.
            None => !field_ids.values().any(|expected| *expected == id),
        }
    }))
}

/// Reads the keys of a view that no commit record proves, and refuses one that repeats. Only
/// their digests are held; a repeated digest is settled by reading the full keys again.
pub(crate) fn require_one_row_per_key(
    rule: &Rule<'_>,
    stream: &ByObjectStream,
    run_rows: usize,
    meter: &mut RetainedMeter,
    progress: &mut dyn DeduplicationProgress,
) -> Result<(), ExecutionError> {
    let rows = rows_of(&stream.objects);
    let needed = rows.saturating_mul(DIGEST_BYTES);
    let limit = meter.metrics().limit_bytes;
    let too_large = || {
        refuse(&format!(
            "{} holds {} rows and no commit record says their keys are unique. Checking them \
             takes {} MiB, at most half of the destination buffer, which is {} MiB here. Run it \
             once with more memory: that run records the result, and later runs need no check.",
            stream.name,
            grouped_count(rows),
            grouped_count(needed.div_ceil(1024 * 1024)),
            grouped_count(limit as u64 / (1024 * 1024)),
        ))
    };
    let held = usize::try_from(needed)
        .ok()
        .filter(|needed| *needed <= limit / 2)
        .ok_or_else(too_large)?;
    meter.charge(held).map_err(|_| too_large())?;
    let mut digests = Vec::with_capacity(held / std::mem::size_of::<u128>());
    let mut position = 0_usize;
    for (read, reference) in stream.objects.iter().enumerate() {
        let bytes = read_object(reference, meter, progress)
            .map_err(|error| stopped(error, stream, read))?;
        visit_object(rule, &bytes, meter, progress, &mut |_, record| {
            let key = committed_key(rule, &record)?;
            WinnerRank::of(&record, rule.cursor, false, position)?;
            position += 1;
            digests.push((rule.digest)(&key));
            Ok(())
        })
        .map_err(|error| stopped(error, stream, read))?;
        meter.release(bytes.len());
    }
    digests.sort_unstable();
    let mut suspects = digests
        .windows(2)
        .filter(|pair| pair[0] == pair[1])
        .map(|pair| pair[0])
        .collect::<Vec<_>>();
    suspects.dedup();
    if !suspects.is_empty() {
        let mut keys = BTreeSet::new();
        for (read, reference) in stream.objects.iter().enumerate() {
            let bytes = read_object(reference, meter, progress)
                .map_err(|error| stopped(error, stream, read))?;
            visit_object(rule, &bytes, meter, progress, &mut |_, record| {
                let key = primary_key_bytes(&record, rule.primary_key, &rule.columns)?;
                if suspects.binary_search(&(rule.digest)(&key)).is_ok() && !keys.insert(key) {
                    return Err(repeated_keys(stream, run_rows));
                }
                Ok(())
            })
            .map_err(|error| stopped(error, stream, read))?;
            meter.release(bytes.len());
        }
    }
    meter.release(held);
    Ok(())
}

/// The objects written again whatever the run's keys are: all of them under a new schema, and
/// the small ones once there are too many.
fn rewritten_ahead(objects: &[ObjectRef], schema_changed: bool) -> BTreeSet<usize> {
    if schema_changed {
        return (0..objects.len()).collect();
    }
    let largest = objects.iter().map(|object| object.records).max();
    let largest = largest.unwrap_or(0);
    let small = objects
        .iter()
        .enumerate()
        .filter(|(_, object)| object.records.saturating_mul(2) < largest)
        .map(|(place, _)| place)
        .collect::<BTreeSet<_>>();
    if small.len() > SMALL_OBJECTS_KEPT {
        small
    } else {
        BTreeSet::new()
    }
}

/// Merges the run's winners into the view of `stream`, one object at a time. `write` takes every
/// row that is written anew: the rows copied from the objects written again, then the run's.
pub(crate) fn merge(
    rule: &Rule<'_>,
    stream: &ByObjectStream,
    mut winners: Winners,
    meter: &mut RetainedMeter,
    progress: &mut dyn DeduplicationProgress,
    write: &mut Write<'_>,
) -> Result<Merged, ExecutionError> {
    let mut merged = Merged::default();
    // A run with no row changes nothing, and reads nothing.
    if winners.index.is_empty() && !stream.schema_changed {
        return Ok(merged);
    }
    let run_rows = winners.index.len();
    let ahead = rewritten_ahead(&stream.objects, stream.schema_changed);
    let mut position = 0_usize;
    let mut copied = 0_u64;
    for (place, reference) in stream.objects.iter().enumerate() {
        let bytes = read_object(reference, meter, progress)
            .map_err(|error| stopped(error, stream, place))?;
        let whole = ahead.contains(&place)
            || match &rule.field_ids {
                Some(field_ids) => !holds_field_ids(&bytes, field_ids)?,
                None => false,
            };
        // The rows of this object, by their number in it, that the run replaces.
        let mut replaced = Vec::new();
        let mut row = 0_usize;
        visit_object(rule, &bytes, meter, progress, &mut |meter, record| {
            let met = winners.meet(rule, &record, position)?;
            position += 1;
            match met {
                Met::Stays if whole => {
                    copied += 1;
                    write(meter, record)?;
                }
                Met::Stays => {}
                Met::Replaced => replaced.push(row),
                Met::Twice => return Err(repeated_keys(stream, run_rows)),
            }
            row += 1;
            Ok(())
        })
        .map_err(|error| stopped(error, stream, place))?;
        if !whole && !replaced.is_empty() {
            let mut row = 0_usize;
            visit_object(rule, &bytes, meter, progress, &mut |meter, record| {
                if replaced.binary_search(&row).is_err() {
                    copied += 1;
                    write(meter, record)?;
                }
                row += 1;
                Ok(())
            })
            .map_err(|error| stopped(error, stream, place))?;
        }
        if whole || !replaced.is_empty() {
            merged.replaced.push(place);
        }
        meter.release(bytes.len());
        merged.read_objects += 1;
    }
    merged.copied_rows = copied;
    merged.read_rows = position as u64;
    (merged.run_rows, merged.moved_bytes) = winners.write(meter, write)?;
    let files_replaced = merged.replaced.len() as u64;
    note_by_object(ByObjectReport {
        stream: stream.name.clone(),
        rows_read: merged.read_rows,
        files_read: merged.read_objects as u64,
        files_replaced,
        files_kept: (merged.read_objects as u64).saturating_sub(files_replaced),
        files_written: 0,
    });
    Ok(merged)
}

#[cfg(test)]
#[path = "../tests/unit/dedup_by_object/tests.rs"]
mod tests;
