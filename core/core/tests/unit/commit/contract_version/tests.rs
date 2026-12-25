use super::*;
use crate::commit::store_contract::MemoryObjectStore;
use crate::commit::{CasResult, CommitPointer, POINTER_SCHEMA_VERSION, StreamView, pointer_path};
use crate::mapping::OutputIdentity;

const T: Duration = Duration::from_secs(5);
const PIPELINE: &str = "p";

fn snapshot(store: &mut MemoryObjectStore) -> Vec<(String, u64)> {
    let mut all = store
        .list_objects("", 10_000, T)
        .unwrap()
        .into_iter()
        .map(|object| (object.path, object.generation))
        .collect::<Vec<_>>();
    all.sort();
    all
}

/// A destination that holds data, one stream view, and no version record.
fn unrecorded_destination() -> MemoryObjectStore {
    let mut store = MemoryObjectStore::default();
    let mut pointer = CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION,
        ..CommitPointer::default()
    };
    pointer.streams.insert(
        "items".into(),
        StreamView {
            identity: OutputIdentity {
                schema: "a".repeat(64),
                format: "parquet".into(),
            },
            objects: Vec::new(),
            segments: Vec::new(),
            identity_reset: false,
            previous_identities: Vec::new(),
        },
    );
    write_pointer(&mut store, &pointer);
    store
}

/// A destination recorded under the version before the current one.
fn earlier_destination() -> MemoryObjectStore {
    let mut store = unrecorded_destination();
    record_version(&mut store, PIPELINE, CONTRACT_VERSION - 1, T).unwrap();
    store
}

fn write_pointer(store: &mut MemoryObjectStore, pointer: &CommitPointer) {
    let bytes = serde_json::to_vec(pointer).unwrap();
    assert!(matches!(
        store
            .compare_and_swap(&pointer_path(PIPELINE), None, bytes, T)
            .unwrap(),
        CasResult::Written { .. }
    ));
}

#[test]
fn a_store_with_nothing_written_is_new() {
    let mut store = MemoryObjectStore::default();
    assert_eq!(
        read_data_version(&mut store, PIPELINE, T).unwrap(),
        DataVersion::New
    );
    write_pointer(
        &mut store,
        &CommitPointer {
            schema_version: POINTER_SCHEMA_VERSION,
            ..CommitPointer::default()
        },
    );
    assert_eq!(
        read_data_version(&mut store, PIPELINE, T).unwrap(),
        DataVersion::New
    );
}

#[test]
fn a_pointer_with_a_view_and_no_record_is_unrecorded() {
    let mut store = unrecorded_destination();
    assert_eq!(
        read_data_version(&mut store, PIPELINE, T).unwrap(),
        DataVersion::Unrecorded
    );
}

#[test]
fn the_highest_recorded_version_is_the_version_of_the_data() {
    let mut store = unrecorded_destination();
    record_version(&mut store, PIPELINE, CONTRACT_VERSION, T).unwrap();
    assert_eq!(
        read_data_version(&mut store, PIPELINE, T).unwrap(),
        DataVersion::Version(CONTRACT_VERSION)
    );
    record_version(&mut store, PIPELINE, CONTRACT_VERSION + 1, T).unwrap();
    assert_eq!(
        read_data_version(&mut store, PIPELINE, T).unwrap(),
        DataVersion::Version(CONTRACT_VERSION + 1)
    );
}

#[test]
fn only_a_new_destination_and_the_current_version_are_not_refused() {
    assert_eq!(DataVersion::New.refusal(), None);
    assert_eq!(DataVersion::Version(CONTRACT_VERSION).refusal(), None);
    assert_eq!(DataVersion::Unrecorded.refusal(), Some(VERSION_MISSING));
    assert_eq!(
        DataVersion::Version(CONTRACT_VERSION - 1).refusal(),
        Some(VERSION_MISSING)
    );
    assert_eq!(
        DataVersion::Version(CONTRACT_VERSION + 1).refusal(),
        Some(VERSION_NEWER)
    );
}

#[test]
fn recording_a_version_twice_changes_nothing() {
    let mut store = MemoryObjectStore::default();
    record_version(&mut store, PIPELINE, 3, T).unwrap();
    let before = snapshot(&mut store);
    record_version(&mut store, PIPELINE, 3, T).unwrap();
    assert_eq!(snapshot(&mut store), before);
    assert!(matches!(
        record_version(&mut store, "../x", 3, T),
        Err(CommitError::InvalidPipelineId)
    ));
}

#[test]
fn a_run_against_data_of_another_contract_is_refused_before_anything_is_written() {
    for mut store in [unrecorded_destination(), earlier_destination()] {
        let before = snapshot(&mut store);
        assert!(matches!(
            require_current_contract(&mut store, PIPELINE, T),
            Err(RunFailure::Execution(VERSION_MISSING))
        ));
        // No version record and no pointer change: current rows cannot reach the other data.
        assert_eq!(snapshot(&mut store), before);
    }
}

#[test]
fn a_destination_with_no_data_is_new_and_is_recorded_as_current() {
    let mut store = MemoryObjectStore::default();
    require_current_contract(&mut store, PIPELINE, T).unwrap();
    assert_eq!(
        read_data_version(&mut store, PIPELINE, T).unwrap(),
        DataVersion::Version(CONTRACT_VERSION)
    );
    require_current_contract(&mut store, PIPELINE, T).unwrap();
}

#[test]
fn the_read_only_check_refuses_data_of_another_contract_and_writes_nothing() {
    for mut store in [unrecorded_destination(), earlier_destination()] {
        let before = snapshot(&mut store);
        assert!(matches!(
            check_current_contract(&mut store, PIPELINE, T),
            Err(RunFailure::Execution(VERSION_MISSING))
        ));
        assert_eq!(snapshot(&mut store), before);
    }
}

#[test]
fn the_refusal_of_data_with_no_record_says_how_to_go_on() {
    let hint = crate::diagnostic_registry::hint(VERSION_MISSING).expect("the code has a hint");
    assert!(
        hint.contains("output-contract/v3.json") && hint.contains("start in a new location"),
        "{hint}"
    );
    assert!(hint.chars().count() <= 160, "{hint}");
}

#[test]
fn the_read_only_check_leaves_a_new_destination_new_and_accepts_the_current_one() {
    let mut store = MemoryObjectStore::default();
    check_current_contract(&mut store, PIPELINE, T).unwrap();
    // Unlike `require_current_contract`, it records no version for a destination that holds nothing.
    assert!(snapshot(&mut store).is_empty());
    assert_eq!(
        read_data_version(&mut store, PIPELINE, T).unwrap(),
        DataVersion::New
    );
    record_version(&mut store, PIPELINE, CONTRACT_VERSION, T).unwrap();
    check_current_contract(&mut store, PIPELINE, T).unwrap();
}

#[test]
fn the_read_only_check_refuses_data_of_a_newer_version() {
    let mut store = MemoryObjectStore::default();
    record_version(&mut store, PIPELINE, CONTRACT_VERSION + 1, T).unwrap();
    assert!(matches!(
        check_current_contract(&mut store, PIPELINE, T),
        Err(RunFailure::Execution(VERSION_NEWER))
    ));
}

#[test]
fn data_of_a_newer_version_is_not_taken_for_current() {
    let mut store = MemoryObjectStore::default();
    record_version(&mut store, PIPELINE, CONTRACT_VERSION + 1, T).unwrap();
    assert!(matches!(
        require_current_contract(&mut store, PIPELINE, T),
        Err(RunFailure::Execution(VERSION_NEWER))
    ));
}

#[test]
fn data_of_a_newer_version_is_refused_with_its_own_code_and_an_upgrade_hint() {
    // The two checks, a run's and a companion's, report the same code, and it is not the one of
    // data this version does not read.
    let mut store = MemoryObjectStore::default();
    record_version(&mut store, PIPELINE, CONTRACT_VERSION + 1, T).unwrap();
    for refused in [
        require_current_contract(&mut store, PIPELINE, T),
        check_current_contract(&mut store, PIPELINE, T),
    ] {
        let Err(RunFailure::Execution(code)) = refused else {
            panic!("data of a newer version is refused: {refused:?}")
        };
        assert_eq!(code, VERSION_NEWER);
        assert_ne!(code, VERSION_MISSING);
    }
    // The refusal writes nothing: no record of the current version appears beside the newer one.
    assert!(
        store
            .read(&output_contract_version_path(PIPELINE, CONTRACT_VERSION), T)
            .unwrap()
            .is_none()
    );
    // The code is registered, and its hint tells the operator to upgrade.
    let hint = crate::diagnostic_registry::hint(VERSION_NEWER).expect("the code has a hint");
    assert!(
        hint.contains("newer version") && hint.contains("upgrade"),
        "{hint}"
    );
    assert!(hint.chars().count() <= 160, "{hint}");
}
