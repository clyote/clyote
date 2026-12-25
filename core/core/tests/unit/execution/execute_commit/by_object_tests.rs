//! Which streams a run merges one committed object at a time.
use super::super::preflight::PreviousView;
use super::*;
use crate::commit::{CasResult, CommitError, VersionedObject};
use serde_json::json;

/// A control store with no commit record, so no view is proven.
struct NoRecords;

impl CommitControlPort for NoRecords {
    fn read(&mut self, _: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(None)
    }

    fn create_immutable(&mut self, _: &str, _: Vec<u8>, _: Duration) -> Result<u64, CommitError> {
        Err(CommitError::StoreFailure)
    }

    fn compare_and_swap(
        &mut self,
        _: &str,
        _: Option<u64>,
        _: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        Err(CommitError::StoreFailure)
    }
}

/// A view of `count` objects of one row and `bytes` bytes each, or of the rows given.
fn view(count: u64, rows: u64, bytes: u64) -> Vec<ObjectRef> {
    (0..count)
        .map(|number| ObjectRef {
            path: format!("staging/conn/run-1/attempt/stream-00000/part-{number:05}.parquet"),
            generation: number + 1,
            sha256: "0".repeat(64),
            bytes,
            records: rows,
        })
        .collect()
}

fn preflight(index: usize, objects: Vec<ObjectRef>, delta: bool) -> StreamCommitPreflight {
    (
        index,
        SourceSyncMode::Incremental,
        None,
        None,
        PreviousView {
            objects,
            schema_changed: false,
        },
        delta,
    )
}

/// The choice for a run of 10 rows of each stream.
fn choose(
    preflights: &[StreamCommitPreflight],
    max_records: usize,
    read_bytes: usize,
) -> Result<BTreeMap<usize, ByObjectStream>, ExecutionError> {
    let schema = json!({"type": "object", "properties": {"id": {"type": "integer"}}});
    let key = vec![vec!["id".to_owned()]];
    let streams = preflights
        .iter()
        .map(|_| SelectedStream {
            name: "orders",
            mode: WriteMode::AppendDeduped,
            key_paths: &key,
            schema: &schema,
            date_partitioned: false,
        })
        .collect::<Vec<_>>();
    object_merges(
        &mut NoRecords,
        "conn",
        &streams,
        preflights,
        |_| Some(10),
        &WholeMergeLimits {
            max_records,
            read_bytes,
        },
        |_| Ok(Duration::from_secs(1)),
    )
}

#[test]
fn a_table_that_fits_is_tried_whole() {
    let choice = choose(&[preflight(0, view(2, 100, 500), false)], 1_000, 10_000).unwrap();
    assert!(choice[&0].whole_first);
}

#[test]
fn a_table_over_the_records_of_a_run_goes_by_object() {
    let choice = choose(&[preflight(0, view(1, 995, 500), false)], 1_000, 10_000).unwrap();
    assert!(!choice[&0].whole_first);
    assert!(!choice[&0].proven);
}

#[test]
fn the_largest_table_leaves_the_whole_merge_when_the_bytes_do_not_add_up() {
    let preflights = [
        preflight(0, view(1, 10, 600), false),
        preflight(1, view(1, 10, 500), false),
    ];
    let choice = choose(&preflights, 1_000, 1_000).unwrap();
    assert!(!choice[&0].whole_first);
    assert!(choice[&1].whole_first);
}

#[test]
fn a_delta_run_and_a_view_without_objects_are_left_alone() {
    let preflights = [
        preflight(0, view(1, 995, 500), true),
        preflight(1, Vec::new(), false),
    ];
    assert!(choose(&preflights, 1_000, 10_000).unwrap().is_empty());
}

#[test]
fn a_record_that_would_be_too_large_is_refused_before_any_object_is_read() {
    let preflights = [preflight(0, view(6_000, 1, 1), false)];
    assert_eq!(
        choose(&preflights, 1_000, 1 << 20),
        Err(ExecutionError::Budget)
    );
    // A table the whole merge takes is left to it.
    assert!(choose(&preflights, 100_000, 1 << 20).unwrap().is_empty());
}

#[test]
fn a_table_merged_whole_adds_nothing_to_the_record_of_another() {
    // Together the two lists are over one commit record; the one merged by object is not.
    let preflights = [
        preflight(0, view(4_000, 1, 1), false),
        preflight(1, view(2_000, 100, 1), false),
    ];
    let choice = choose(&preflights, 100_000, 1 << 20).unwrap();
    assert!(!choice[&1].whole_first);
    assert!(!choice.contains_key(&0), "its list would not fit beside");
}
