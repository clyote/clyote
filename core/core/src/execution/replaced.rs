//! Which values a run wrote as null, why, and in which rows: per field a count, a reason from a
//! closed list and at most [`MAX_IDS_PER_FIELD`] raw ids. Declared field names, counters and row
//! ids only: never a value. A value the source already held as null is not replaced and is counted
//! apart.
//!
//! A run keeps it beside its quality record, in one control record named by pipeline and run, so a
//! publication that is resumed by another attempt still finds it.
use super::NulledValues;
use crate::commit::{CasResult, CommitControlPort};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Duration;

/// The most raw ids kept for one field and reason.
pub const MAX_IDS_PER_FIELD: usize = 20;
/// The most field and reason pairs of one stream that keep raw ids; a source with thousands of
/// fields must not make the run's memory grow with them. The pairs beyond are only counted.
pub const MAX_PAIRS_WITH_IDS: usize = 200;
/// The most field and reason pairs of one stream a record lists, the ones with most values.
pub const MAX_PAIRS_LISTED: usize = 20;
/// The most fields of one stream a record lists as null in the source.
pub const MAX_SOURCE_NULLS_LISTED: usize = 20;
/// The version of the stored record.
pub const NULLS_RECORD_VERSION: u64 = 1;

/// Why a value was written as null. The words are part of the output: a new one is added, and
/// none changes its meaning.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NullReason {
    /// The value is not of the declared type.
    TypeMismatch,
    /// The value is not a date or time.
    InvalidDate,
    /// A number or date the row cannot hold.
    OutOfRange,
    /// The source holds an error in the place of the value.
    Unreadable,
    /// The source did not send the value.
    NotSent,
}

impl NullReason {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::TypeMismatch => "type_mismatch",
            Self::InvalidDate => "invalid_date",
            Self::OutOfRange => "out_of_range",
            Self::Unreadable => "unreadable",
            Self::NotSent => "not_sent",
        }
    }
}

/// One value of one row written as null.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Replaced {
    pub field: String,
    pub reason: NullReason,
}

impl Replaced {
    #[must_use]
    pub fn new(field: impl Into<String>, reason: NullReason) -> Self {
        Self {
            field: field.into(),
            reason,
        }
    }
}

/// What one row had written as null: the values that were replaced, and the fields the source
/// already held as null although their column does not declare it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RowNulls {
    pub replaced: Vec<Replaced>,
    pub already_null: Vec<String>,
}

impl RowNulls {
    /// A row whose `fields` were replaced for the one `reason`.
    #[must_use]
    pub fn of(fields: impl IntoIterator<Item = String>, reason: NullReason) -> Self {
        Self {
            replaced: fields
                .into_iter()
                .map(|field| Replaced { field, reason })
                .collect(),
            already_null: Vec::new(),
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.replaced.is_empty() && self.already_null.is_empty()
    }
}

/// The count of one field and reason, and the first rows that had it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Named {
    pub count: usize,
    pub raw_ids: Vec<String>,
}

/// What a run keeps of one stream's replaced values.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamNulls {
    /// Records with at least one value replaced by null.
    pub rows: usize,
    /// The fields with the most replaced values first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fields: Vec<FieldNulls>,
    /// Field and reason pairs `fields` does not list, and the values they hold.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub other_fields: usize,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub other_values: usize,
    /// Values the source already held as null in a field that does not declare it, by field.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub null_in_source: BTreeMap<String, usize>,
    /// Such values in the fields `null_in_source` does not list.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub other_null_in_source: usize,
    /// The stream is deduplicated: a later row with the same key replaces the one named.
    #[serde(default)]
    pub deduplicated: bool,
}

/// One field and reason of one stream.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldNulls {
    pub field: String,
    pub reason: NullReason,
    pub count: usize,
    /// At most [`MAX_IDS_PER_FIELD`] `_clyote_raw_id` values; none when the rows cannot be named.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub raw_ids: Vec<String>,
    /// The command that reads those rows, where one can: said when the record is read, never
    /// stored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub find_rows: Option<String>,
}

fn is_zero(count: &usize) -> bool {
    *count == 0
}

impl StreamNulls {
    /// The bounded form of one stream's counts; `None` when nothing was null.
    #[must_use]
    pub fn of(values: &NulledValues, deduplicated: bool) -> Option<Self> {
        if values.is_empty() {
            return None;
        }
        let mut pairs: Vec<_> = values.reasons.iter().collect();
        // The most values first; the name and reason settle a tie, so the list is stable.
        pairs.sort_by(|a, b| b.1.count.cmp(&a.1.count).then_with(|| a.0.cmp(b.0)));
        let listed = pairs.len().min(MAX_PAIRS_LISTED);
        let other = &pairs[listed..];
        let mut source: Vec<_> = values.null_in_source.iter().collect();
        source.sort_by(|a, b| b.1.cmp(a.1).then_with(|| a.0.cmp(b.0)));
        let source_listed = source.len().min(MAX_SOURCE_NULLS_LISTED);
        Some(Self {
            rows: values.rows,
            fields: pairs[..listed]
                .iter()
                .map(|((field, reason), named)| FieldNulls {
                    field: field.clone(),
                    reason: *reason,
                    count: named.count,
                    raw_ids: named.raw_ids.clone(),
                    find_rows: None,
                })
                .collect(),
            other_fields: other.len(),
            other_values: other
                .iter()
                .fold(0, |total, (_, named)| total.saturating_add(named.count)),
            null_in_source: source[..source_listed]
                .iter()
                .map(|(field, count)| ((*field).clone(), **count))
                .collect(),
            other_null_in_source: source[source_listed..]
                .iter()
                .fold(0, |total, (_, count)| total.saturating_add(**count)),
            deduplicated,
        })
    }
}

/// The logical control path of the record of one run.
#[must_use]
pub fn nulls_record_path(pipeline_id: &str, run_id: &str) -> String {
    format!("quality/{pipeline_id}/{run_id}/nulls.json")
}

/// The stored record of the values one run wrote as null.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NullsRecord {
    pub version: u64,
    pub run_id: String,
    pub attempt_id: String,
    /// By stream key.
    pub streams: BTreeMap<String, StreamNulls>,
}

impl NullsRecord {
    /// Store the record of a run, replacing the one of an earlier attempt of it. A store that
    /// cannot take it leaves the run as it is: the counts are still in the run's own result.
    pub fn write(
        &self,
        store: &mut (impl CommitControlPort + ?Sized),
        pipeline_id: &str,
        timeout: Duration,
    ) -> bool {
        let Ok(bytes) = serde_json::to_vec(self) else {
            return false;
        };
        let path = nulls_record_path(pipeline_id, &self.run_id);
        let generation = match store.read(&path, timeout) {
            Ok(held) => held.map(|held| held.generation),
            Err(_) => return false,
        };
        matches!(
            store.compare_and_swap(&path, generation, bytes, timeout),
            Ok(CasResult::Written { .. })
        )
    }

    /// The stored record of a run, or `None` when it kept none or it cannot be read.
    pub fn read(
        store: &mut (impl CommitControlPort + ?Sized),
        pipeline_id: &str,
        run_id: &str,
        timeout: Duration,
    ) -> Option<Self> {
        let stored = store
            .read(&nulls_record_path(pipeline_id, run_id), timeout)
            .ok()??;
        serde_json::from_slice::<Self>(&stored.bytes)
            .ok()
            .filter(|record| record.version == NULLS_RECORD_VERSION && record.run_id == run_id)
    }
}

impl super::ExecutionPlan {
    /// Whether the selected stream of `stream_key` is written deduplicated.
    #[must_use]
    pub fn deduplicates(&self, stream_key: &str) -> bool {
        // The write modes are listed in the order of the selection, as the descriptors are.
        self.selected_stream_descriptors()
            .iter()
            .position(|stream| stream.stream_key == stream_key)
            .and_then(|position| self.selected_destination_write_modes().get(position))
            .is_some_and(|mode| mode.is_deduplicated())
    }

    /// Keep what a run that extracted wrote as null, before it publishes. A run that nulled
    /// nothing keeps no record and touches the control store no more than before.
    pub(super) fn record_nulls(
        &self,
        store: &mut (impl CommitControlPort + ?Sized),
        (pipeline_id, run_id, attempt_id): (&str, &str, &str),
        report: &super::ExecutionReport,
        timeout: Duration,
    ) {
        if report.nulled_values.is_empty() {
            return;
        }
        let streams = self
            .selected_stream_descriptors()
            .into_iter()
            .filter_map(|stream| {
                let nulls = StreamNulls::of(
                    report.nulled_values.get(&stream.source_index)?,
                    self.deduplicates(&stream.stream_key),
                )?;
                Some((stream.stream_key, nulls))
            })
            .collect::<BTreeMap<_, _>>();
        if streams.is_empty() {
            return;
        }
        let record = NullsRecord {
            version: NULLS_RECORD_VERSION,
            run_id: run_id.to_owned(),
            attempt_id: attempt_id.to_owned(),
            streams,
        };
        let _ = record.write(store, pipeline_id, timeout);
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/replaced/tests.rs"]
mod tests;
