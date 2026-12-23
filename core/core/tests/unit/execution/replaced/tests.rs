use super::*;
use crate::commit::{CommitError, VersionedObject};
use serde_json::{Value, json};

fn row(field: &str) -> RowNulls {
    RowNulls::of([field.to_owned()], NullReason::TypeMismatch)
}

#[test]
fn a_field_keeps_the_ids_of_its_first_twenty_rows_and_counts_every_one() {
    let mut values = NulledValues::default();
    for number in 0..100 {
        values.note_row(Some(&format!("id-{number}")), &row("amount"));
    }
    let nulls = StreamNulls::of(&values, false).unwrap();
    assert_eq!(nulls.rows, 100);
    assert_eq!(nulls.fields.len(), 1);
    assert_eq!(nulls.fields[0].count, 100);
    assert_eq!(nulls.fields[0].raw_ids.len(), MAX_IDS_PER_FIELD);
    assert_eq!(nulls.fields[0].raw_ids[0], "id-0");
}

#[test]
fn thousands_of_fields_are_counted_and_only_a_bounded_number_keeps_ids_and_is_listed() {
    let mut values = NulledValues::default();
    let many = RowNulls::of(
        (0..3000).map(|number| format!("field_{number:04}")),
        NullReason::OutOfRange,
    );
    values.note_row(Some("first"), &many);
    values.note_row(Some("second"), &row("field_2999"));
    let with_ids = |values: &NulledValues| {
        values
            .reasons
            .values()
            .filter(|named| !named.raw_ids.is_empty())
            .count()
    };
    assert_eq!(with_ids(&values), MAX_PAIRS_WITH_IDS);
    let mut merged = NulledValues::default();
    merged.merge(&values);
    merged.merge(&values);
    assert_eq!(with_ids(&merged), MAX_PAIRS_WITH_IDS);

    let nulls = StreamNulls::of(&values, false).unwrap();
    assert_eq!(nulls.fields.len(), MAX_PAIRS_LISTED);
    // `field_2999` has a second reason, so 3001 pairs, of which 20 are listed.
    assert_eq!(nulls.other_fields, 3001 - MAX_PAIRS_LISTED);
    let listed: usize = nulls.fields.iter().map(|field| field.count).sum();
    assert_eq!(listed + nulls.other_values, 3001);
}

#[test]
fn a_value_already_null_in_the_source_is_counted_apart() {
    let mut values = NulledValues::default();
    values.note_row(
        Some("only-source"),
        &RowNulls {
            replaced: Vec::new(),
            already_null: vec!["amount".to_owned()],
        },
    );
    assert!(!values.is_empty());
    assert_eq!((values.rows, values.rows_null_in_source_only), (0, 1));
    assert!(values.by_field.is_empty() && values.reasons.is_empty());
    let nulls = StreamNulls::of(&values, true).unwrap();
    assert_eq!(nulls.rows, 0);
    assert!(nulls.fields.is_empty() && nulls.deduplicated);
    assert_eq!(
        nulls.null_in_source,
        BTreeMap::from([("amount".to_owned(), 1)])
    );
    assert_eq!(StreamNulls::of(&NulledValues::default(), false), None);
}

#[derive(Default)]
struct Store(BTreeMap<String, VersionedObject>);

impl CommitControlPort for Store {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.0.get(path).cloned())
    }
    fn create_immutable(&mut self, _: &str, _: Vec<u8>, _: Duration) -> Result<u64, CommitError> {
        Err(CommitError::StoreFailure)
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        if self.0.get(path).map(|held| held.generation) != expected {
            return Ok(CasResult::Conflict);
        }
        let generation = expected.unwrap_or(0) + 1;
        self.0
            .insert(path.to_owned(), VersionedObject { bytes, generation });
        Ok(CasResult::Written { generation })
    }
}

#[test]
fn the_record_of_a_run_is_replaced_by_a_later_attempt_and_read_back() {
    let timeout = Duration::from_secs(1);
    let mut store = Store::default();
    let mut values = NulledValues::default();
    values.note_row(Some("abc"), &row("amount"));
    let mut record = NullsRecord {
        version: NULLS_RECORD_VERSION,
        run_id: "run-1".into(),
        attempt_id: "attempt-1".into(),
        streams: BTreeMap::from([("items".into(), StreamNulls::of(&values, false).unwrap())]),
    };
    assert!(record.write(&mut store, "orders", timeout));
    record.attempt_id = "attempt-2".into();
    assert!(record.write(&mut store, "orders", timeout));
    assert_eq!(
        NullsRecord::read(&mut store, "orders", "run-1", timeout),
        Some(record)
    );
    assert_eq!(
        NullsRecord::read(&mut store, "orders", "run-2", timeout),
        None
    );
    let stored: Value =
        serde_json::from_slice(&store.0["quality/orders/run-1/nulls.json"].bytes).unwrap();
    assert_eq!(
        stored["streams"]["items"]["fields"][0],
        json!({"field": "amount", "reason": "type_mismatch", "count": 1, "raw_ids": ["abc"]})
    );
    // The words of the closed list are the ones the record holds.
    for reason in [
        NullReason::TypeMismatch,
        NullReason::InvalidDate,
        NullReason::OutOfRange,
        NullReason::Unreadable,
        NullReason::NotSent,
    ] {
        assert_eq!(
            serde_json::to_value(reason).unwrap(),
            json!(reason.as_str())
        );
    }
}
