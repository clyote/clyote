//! Safe source-schema diagnostics, independent of destination record validation.
use super::replaced::{MAX_IDS_PER_FIELD, MAX_PAIRS_WITH_IDS, Named, NullReason, RowNulls};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

/// Observations after source normalization and before pipeline filtering or mapping.
/// A stream without a usable source validator has no observation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Counts")]
pub struct SourceSchemaObservation {
    pub examined: usize,
    pub matching: usize,
    pub mismatching: usize,
}

#[derive(Deserialize)]
struct Counts {
    examined: usize,
    matching: usize,
    mismatching: usize,
}

impl TryFrom<Counts> for SourceSchemaObservation {
    type Error = &'static str;
    fn try_from(value: Counts) -> Result<Self, Self::Error> {
        let observation = Self {
            examined: value.examined,
            matching: value.matching,
            mismatching: value.mismatching,
        };
        observation
            .is_valid()
            .then_some(observation)
            .ok_or("invalid source schema observation")
    }
}

impl SourceSchemaObservation {
    pub fn is_valid(&self) -> bool {
        self.matching.checked_add(self.mismatching) == Some(self.examined)
    }

    pub(super) fn merge(&mut self, other: Self) {
        // Runtime record/page limits bound these totals before this merge.
        self.examined = self
            .examined
            .checked_add(other.examined)
            .expect("bounded schema observations");
        self.matching = self
            .matching
            .checked_add(other.matching)
            .expect("bounded schema observations");
        self.mismatching = self
            .mismatching
            .checked_add(other.mismatching)
            .expect("bounded schema observations");
    }
}

/// The most declared field names a [`SchemaValidation`] lists one by one; the values nulled in the
/// other fields are counted together.
pub const MAX_NULLED_FIELDS_LISTED: usize = 20;

/// The values written as null in the records of one stream, because their column cannot hold them:
/// another JSON type, a text that is not the date or time of the column (see [`crate::mapping`]),
/// or a value the source adapter cannot read. Counters, declared field names and row ids only:
/// never a value. The run report carries `rows` and `by_field`; the rest is what the run's
/// [`super::NullsRecord`] keeps.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct NulledValues {
    /// Records with at least one value replaced by null.
    pub rows: usize,
    /// Values replaced by null, by declared field name. At most the stream's declared fields.
    pub by_field: BTreeMap<String, usize>,
    /// The same values by field and reason, with the first rows that had each.
    #[serde(skip)]
    pub reasons: BTreeMap<(String, NullReason), Named>,
    /// Values the source already held as null in a field that does not declare it, by field.
    #[serde(skip)]
    pub null_in_source: BTreeMap<String, usize>,
    /// The records the `valid_records` check counts as invalid: a value of theirs was not of the
    /// declared type or not a date or time, or the source held null where the column takes none.
    /// A value nulled for another reason is counted and shown and judges nothing, so a check gives
    /// the verdicts it gave before such values were counted. A record with both counts once.
    #[serde(skip)]
    pub rows_invalid: usize,
    /// The pairs of `reasons` that hold ids.
    #[serde(skip)]
    pairs_with_ids: usize,
}

impl NulledValues {
    /// Count one record, whose raw id is `id` when its rows can be named. Nothing null: nothing
    /// counted.
    pub fn note_row(&mut self, id: Option<&str>, row: &RowNulls) {
        for field in &row.already_null {
            add(&mut self.null_in_source, field, 1);
        }
        if !row.already_null.is_empty()
            || row.replaced.iter().any(|value| value.reason.invalidates())
        {
            self.rows_invalid = self.rows_invalid.saturating_add(1);
        }
        if row.replaced.is_empty() {
            return;
        }
        self.rows = self.rows.saturating_add(1);
        for value in &row.replaced {
            add(&mut self.by_field, &value.field, 1);
            let named = self
                .reasons
                .entry((value.field.clone(), value.reason))
                .or_default();
            named.count = named.count.saturating_add(1);
            if let Some(id) = id {
                let first = named.raw_ids.is_empty();
                if named.raw_ids.len() < MAX_IDS_PER_FIELD
                    && (!first || self.pairs_with_ids < MAX_PAIRS_WITH_IDS)
                {
                    named.raw_ids.push(id.to_owned());
                    self.pairs_with_ids += usize::from(first);
                }
            }
        }
    }

    /// Whether no value was null, replaced or in the source.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rows == 0 && self.null_in_source.is_empty()
    }

    pub(super) fn merge(&mut self, other: &Self) {
        self.rows = self.rows.saturating_add(other.rows);
        self.rows_invalid = self.rows_invalid.saturating_add(other.rows_invalid);
        for (field, count) in &other.by_field {
            add(&mut self.by_field, field, *count);
        }
        for (field, count) in &other.null_in_source {
            add(&mut self.null_in_source, field, *count);
        }
        for (pair, more) in &other.reasons {
            let named = self.reasons.entry(pair.clone()).or_default();
            named.count = named.count.saturating_add(more.count);
            let first = named.raw_ids.is_empty();
            if first && self.pairs_with_ids >= MAX_PAIRS_WITH_IDS {
                continue;
            }
            let room = MAX_IDS_PER_FIELD.saturating_sub(named.raw_ids.len());
            named
                .raw_ids
                .extend(more.raw_ids.iter().take(room).cloned());
            self.pairs_with_ids += usize::from(first && !named.raw_ids.is_empty());
        }
    }
}

fn add(counts: &mut BTreeMap<String, usize>, field: &str, more: usize) {
    match counts.get_mut(field) {
        Some(count) => *count = count.saturating_add(more),
        None => {
            counts.insert(field.to_owned(), more);
        }
    }
}

/// What the validation of one stream's records against its declared schema found in a run: the
/// source observation (records that match or not) and the values the mapper wrote as null. The
/// run's JSON result, the `clyote_schema_validation` event, the metrics and the `valid_records`
/// quality check all read these numbers. Counters and declared field names only; it is not
/// persisted in the run record.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct SchemaValidation {
    pub examined: usize,
    pub matching: usize,
    pub mismatching: usize,
    /// Records with at least one value written as null.
    pub rows_with_nulled_values: usize,
    /// Values written as null, by declared field name: at most [`MAX_NULLED_FIELDS_LISTED`]
    /// fields, the ones with most values.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub nulled_by_field: BTreeMap<String, usize>,
    /// Values written as null in the declared fields `nulled_by_field` does not list.
    #[serde(skip_serializing_if = "is_zero")]
    pub nulled_in_other_fields: usize,
    /// Why, and in which rows, for the summary a person reads and the run's record.
    #[serde(skip)]
    pub replaced: NulledValues,
}

fn is_zero(count: &usize) -> bool {
    *count == 0
}

impl SchemaValidation {
    /// The validation of one stream from its source observation and its nulled values.
    #[must_use]
    pub fn of(observation: Option<SourceSchemaObservation>, nulled: Option<&NulledValues>) -> Self {
        let observation = observation.unwrap_or_default();
        let mut validation = Self {
            examined: observation.examined,
            matching: observation.matching,
            mismatching: observation.mismatching,
            ..Self::default()
        };
        if let Some(nulled) = nulled {
            validation.replaced = nulled.clone();
            validation.rows_with_nulled_values = nulled.rows;
            let mut fields: Vec<(&String, &usize)> = nulled.by_field.iter().collect();
            // The fields with the most values first; the name settles a tie, so the list is stable.
            fields.sort_by(|a, b| b.1.cmp(a.1).then_with(|| a.0.cmp(b.0)));
            for (position, (field, count)) in fields.into_iter().enumerate() {
                if position < MAX_NULLED_FIELDS_LISTED {
                    validation.nulled_by_field.insert(field.clone(), *count);
                } else {
                    validation.nulled_in_other_fields =
                        validation.nulled_in_other_fields.saturating_add(*count);
                }
            }
        }
        validation
    }

    /// Values written as null, in every field.
    #[must_use]
    pub fn nulled_values(&self) -> usize {
        self.nulled_by_field
            .values()
            .fold(self.nulled_in_other_fields, |total, count| {
                total.saturating_add(*count)
            })
    }

    /// Whether a record did not match the schema or a value was written as null.
    #[must_use]
    pub fn found_problems(&self) -> bool {
        self.mismatching > 0 || self.rows_with_nulled_values > 0
    }

    /// The records the `valid_records` check counts as invalid: those that do not match the schema,
    /// or those [`NulledValues::rows_invalid`] counts. A value is replaced for its type only where
    /// the schema rejects it, so such a record is normally counted by both numbers; the larger is
    /// the count, so one record is never counted twice.
    #[must_use]
    pub fn invalid_records(&self) -> usize {
        self.mismatching.max(self.replaced.rows_invalid)
    }

    /// What this validation holds beyond `earlier`, an earlier cumulative snapshot of the same
    /// stream: the records and values of one commit unit. Its values written as null are not split
    /// by field: they are all counted in `nulled_in_other_fields`.
    #[must_use]
    pub fn since(&self, earlier: &Self) -> Self {
        Self {
            examined: self.examined.saturating_sub(earlier.examined),
            matching: self.matching.saturating_sub(earlier.matching),
            mismatching: self.mismatching.saturating_sub(earlier.mismatching),
            rows_with_nulled_values: self
                .rows_with_nulled_values
                .saturating_sub(earlier.rows_with_nulled_values),
            nulled_by_field: BTreeMap::new(),
            nulled_in_other_fields: self.nulled_values().saturating_sub(earlier.nulled_values()),
            replaced: NulledValues {
                rows_invalid: self
                    .replaced
                    .rows_invalid
                    .saturating_sub(earlier.replaced.rows_invalid),
                ..NulledValues::default()
            },
        }
    }
}

/// What the latest run of a plan validated, by source index, shared by the clones of the plan so
/// the caller that ran it reads the numbers whether the run committed or not. The runner publishes
/// a snapshot at every commit unit and at the end of the run; the run's metrics count what each
/// snapshot adds.
#[derive(Clone, Debug, Default)]
pub struct SchemaValidationSlot {
    last: Arc<Mutex<BTreeMap<usize, SchemaValidation>>>,
}

impl SchemaValidationSlot {
    /// Forget the previous run's numbers.
    pub(crate) fn begin(&self) {
        self.last
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    /// Keep `current`, the cumulative numbers of the run so far, and count in the metrics what it
    /// adds to the previous snapshot of the run.
    pub(crate) fn publish(&self, current: BTreeMap<usize, SchemaValidation>) {
        let mut held = self.last.lock().unwrap_or_else(PoisonError::into_inner);
        #[cfg(feature = "otel")]
        {
            let (mut valid, mut mismatching, mut nulled) = (0_usize, 0_usize, 0_usize);
            for (index, now) in &current {
                let added = match held.get(index) {
                    Some(before) => now.since(before),
                    None => now.since(&SchemaValidation::default()),
                };
                valid = valid.saturating_add(added.matching);
                mismatching = mismatching.saturating_add(added.mismatching);
                nulled = nulled.saturating_add(added.nulled_values());
            }
            if valid > 0 || mismatching > 0 || nulled > 0 {
                crate::telemetry::schema_validation(valid, mismatching, nulled);
            }
        }
        *held = current;
    }

    /// What the latest run validated, by source index; empty before the first run.
    #[must_use]
    pub fn last(&self) -> BTreeMap<usize, SchemaValidation> {
        self.last
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/schema_observation/tests.rs"]
mod tests;
