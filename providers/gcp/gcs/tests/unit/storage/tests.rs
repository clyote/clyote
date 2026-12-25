use super::*;
use crate::tests::*;
use sha2::{Digest, Sha256};

#[test]
fn object_store_delegates_to_an_injectable_storage_client() {
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    store
        .put(
            "staging/pipeline/run/attempt/stream-00000/part-00000.avro",
            vec![1],
            Duration::from_secs(1),
        )
        .unwrap();
    assert_eq!(
        store.client.requests,
        vec![(
            "example-bucket".into(),
            "staging/pipeline/run/attempt/stream-00000/part-00000.avro".into(),
            vec![1],
        )]
    );
}

#[test]
fn commit_control_adapter_writes_record_before_pointer_cas() {
    use clyote_core::{
        commit::{
            ObjectRef, PreparedStream, SourceSyncMode, WriteMode, claim_run_with_manifest_inputs,
            commit_selected_streams,
        },
        mapping::OutputIdentity,
    };

    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    let now = chrono::DateTime::parse_from_rfc3339("2026-09-28T12:00:00Z")
        .unwrap()
        .to_utc();
    let policy = clyote_core::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let (generation, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "run-1",
        "attempt-1",
        "worker",
        now,
        policy,
        Duration::from_secs(2),
        test_manifest_inputs(),
    )
    .unwrap();
    let output_path = "staging/conn/run-1/attempt-1/data.avro";
    let output_bytes = vec![b'x'; 20];
    let output_sha256 = hex::encode(Sha256::digest(&output_bytes));
    store.client.output.insert(
        format!("example-bucket/{output_path}"),
        VersionedObject {
            bytes: output_bytes,
            generation: 7,
        },
    );
    let receipt = commit_selected_streams(
        &mut store,
        vec![PreparedStream {
            source_schema_observation: None,
            pipeline_id: "conn".into(),
            run_id: "run-1".into(),
            attempt_id: "attempt-1".into(),
            stream: "items".into(),
            identity: OutputIdentity {
                schema: "a".repeat(64),
                format: "b".repeat(64),
            },
            mode: WriteMode::Overwrite,
            source_mode: SourceSyncMode::FullRefresh,
            cursor_checkpoint: None,
            expected_pointer_generation: Some(generation),
            objects: vec![ObjectRef {
                path: output_path.into(),
                generation: 7,
                sha256: output_sha256,
                bytes: 20,
                records: 2,
            }],
            evolves_from: None,
            windows_remaining: false,
            partition_states_evicted: 0,
            dedup_delta: false,
            kept_objects: Vec::new(),
            deduplicated_by: None,
        }],
        "worker",
        fence,
        now,
        Duration::from_secs(2),
    )
    .unwrap();
    assert_eq!(receipt.pointer_path, "pipelines/conn/commit-pointer.json");
    assert_eq!(receipt.prepared_path, "commits/conn/run-1/attempt-1.json");
    assert_eq!(store.client.requests.len(), 3);
    // The control records lie in the hidden area of the bucket.
    let hidden = |path: &str| format!("_clyote/control/{path}");
    assert_eq!(store.client.requests[0].1, hidden(&receipt.pointer_path));
    assert_eq!(store.client.requests[1].1, hidden(&receipt.prepared_path));
    assert_eq!(store.client.requests[2].1, hidden(&receipt.pointer_path));
}

#[test]
fn a_first_claim_reads_the_pointer_at_its_one_path_and_nothing_outside_the_prefix() {
    use clyote_core::commit::{LeasePolicy, claim_run_with_manifest_inputs, pointer_path};

    let timeout = Duration::from_secs(2);
    let policy = LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let mut store =
        GcsObjectStore::new("bucket".into(), FakeStorage::default()).in_prefix("prefix");
    // Objects with the pointer's name outside the control area of this prefix belong to someone
    // else: the claim neither reads nor refuses them.
    for name in [
        "prefix/_clyote/pipelines/conn/commit-pointer.json",
        "prefix/_clyote/control/pipeline-state/conn/commit-pointer.json",
        "pipelines/conn/commit-pointer.json",
    ] {
        store.client.control.insert(
            format!("bucket/{name}"),
            VersionedObject {
                bytes: vec![1],
                generation: 17,
            },
        );
    }
    claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "run",
        "attempt",
        "worker",
        chrono::DateTime::UNIX_EPOCH,
        policy,
        timeout,
        test_manifest_inputs(),
    )
    .unwrap();
    assert!(
        store
            .read(&pointer_path("conn"), timeout)
            .unwrap()
            .is_some()
    );
    assert!(!store.client.requests.is_empty());
    for (_, name, ..) in &store.client.requests {
        assert!(
            name.starts_with("prefix/_clyote/control/"),
            "the claim touched {name}"
        );
    }
}

#[test]
fn recovery_control_records_use_create_only_and_generation_cas() {
    use clyote_core::commit::{CasResult, CommitControlPort};
    let timeout = Duration::from_secs(1);
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    let path = "runs/conn/run.json";
    let bytes = b"canonical manifest".to_vec();
    let generation = store
        .create_immutable(path, bytes.clone(), timeout)
        .unwrap();
    assert_eq!(store.read(path, timeout).unwrap().unwrap().bytes, bytes);
    assert_eq!(
        store.create_immutable(path, b"overwrite".to_vec(), timeout),
        Err(CommitError::StoreFailure)
    );
    assert_eq!(
        store.compare_and_swap(path, Some(generation + 1), b"bad".to_vec(), timeout),
        Ok(CasResult::Conflict)
    );
    assert_eq!(store.read(path, timeout).unwrap().unwrap().bytes, bytes);
}

#[test]
fn pointer_reader_verifies_referenced_output_generation_and_digest() {
    use clyote_core::commit::{
        ObjectRef, PreparedStream, SourceSyncMode, WriteMode, claim_run_with_manifest_inputs,
        commit_selected_streams, resolve_stream_view,
    };
    use clyote_core::mapping::OutputIdentity;

    let timeout = Duration::from_secs(2);
    let now = chrono::DateTime::parse_from_rfc3339("2026-09-28T12:00:00Z")
        .unwrap()
        .to_utc();
    let policy = clyote_core::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    let path = "staging/conn/r1/a1/stream-00000/file.avro";
    let bytes = b"immutable-output".to_vec();
    let output_generation = store.put(path, bytes.clone(), timeout).unwrap();
    let (pointer_generation, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "r1",
        "a1",
        "worker",
        now,
        policy,
        timeout,
        test_manifest_inputs(),
    )
    .unwrap();
    commit_selected_streams(
        &mut store,
        vec![PreparedStream {
            source_schema_observation: None,
            pipeline_id: "conn".into(),
            run_id: "r1".into(),
            attempt_id: "a1".into(),
            stream: "items".into(),
            identity: OutputIdentity {
                schema: "a".repeat(64),
                format: "b".repeat(64),
            },
            mode: WriteMode::Append,
            source_mode: SourceSyncMode::FullRefresh,
            cursor_checkpoint: None,
            expected_pointer_generation: Some(pointer_generation),
            objects: vec![ObjectRef {
                path: path.into(),
                generation: output_generation,
                sha256: hex::encode(sha2::Sha256::digest(&bytes)),
                bytes: bytes.len() as u64,
                records: 1,
            }],
            evolves_from: None,
            windows_remaining: false,
            partition_states_evicted: 0,
            dedup_delta: false,
            kept_objects: Vec::new(),
            deduplicated_by: None,
        }],
        "worker",
        fence,
        now,
        timeout,
    )
    .unwrap();
    let visible = resolve_stream_view(&mut store, "conn", "items", timeout)
        .unwrap()
        .unwrap();
    assert_eq!(visible.objects.len(), 1);
    assert_eq!(visible.objects[0].generation, output_generation);
    let stored = store
        .client
        .output
        .get_mut(&format!("example-bucket/{path}"))
        .unwrap();
    stored.bytes[0] ^= 0xff;
    assert_eq!(
        resolve_stream_view(&mut store, "conn", "items", timeout),
        Err(CommitError::InvalidPreparedOutput)
    );
}

#[test]
fn output_reader_requires_exact_generation_integrity_and_size_budget() {
    use clyote_core::commit::{CommitControlPort, ObjectRef};

    let timeout = Duration::from_secs(1);
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    let path = "staging/conn/run/attempt/stream-00000/part.avro";
    let bytes = b"bounded immutable output".to_vec();
    let generation = store.put(path, bytes.clone(), timeout).unwrap();
    let object = ObjectRef {
        path: path.into(),
        generation,
        sha256: hex::encode(sha2::Sha256::digest(&bytes)),
        bytes: bytes.len() as u64,
        records: 1,
    };

    assert_eq!(
        store.read_output(&object, bytes.len(), timeout),
        Ok(bytes.clone())
    );
    assert_eq!(
        store.read_output(&object, bytes.len() - 1, timeout),
        Err(CommitError::InvalidPreparedOutput)
    );

    let mut wrong_generation = object.clone();
    wrong_generation.generation += 1;
    assert_eq!(
        store.read_output(&wrong_generation, bytes.len(), timeout),
        Err(CommitError::InvalidPreparedOutput)
    );

    let mut wrong_digest = object;
    wrong_digest.sha256 = "0".repeat(64);
    assert_eq!(
        store.read_output(&wrong_digest, bytes.len(), timeout),
        Err(CommitError::InvalidPreparedOutput)
    );
}

#[test]
fn an_upload_whose_response_was_lost_returns_the_object_it_created() {
    let mut store = GcsObjectStore::new(
        "bucket".into(),
        FakeStorage {
            lose_put_response: true,
            ..FakeStorage::default()
        },
    );
    let generation = store
        .put(
            "staging/part-00000.avro",
            b"data".to_vec(),
            Duration::from_secs(1),
        )
        .unwrap();
    assert_eq!(generation, 1);
    // A different object already at the path is still a failure.
    store.client.lose_put_response = true;
    assert!(
        store
            .put(
                "staging/part-00000.avro",
                b"other".to_vec(),
                Duration::from_secs(1)
            )
            .is_err()
    );
}

const RECORD: &str = "bucket/base/_clyote/location/conn/place.json";
const POINTER: &str = "pipelines/conn/commit-pointer.json";

/// A declared place in the bucket `name`, with a store of its own that holds nothing.
fn records_in(name: &str) -> clyote_core::destinations::DeclaredControl {
    use clyote_core::commit::CommitControlPort;
    let mut records = GcsObjectStore::new(name.into(), FakeStorage::default());
    records.keeps_records_only();
    clyote_core::destinations::DeclaredControl {
        records: Box::new(records),
        location: format!("gcs:{name}/"),
        place: serde_json::json!({"type": "gcs", "bucket": name}),
        data_prefix: "base".into(),
    }
}

/// The store of a destination's data, over what `bucket` already holds.
fn data_store(
    bucket: FakeStorage,
    declared: Option<clyote_core::destinations::DeclaredControl>,
) -> GcsObjectStore<FakeStorage> {
    GcsObjectStore::new("bucket".into(), bucket)
        .in_prefix("base")
        .with_declared_control(declared)
}

/// The data bucket after a first pointer went to the bucket `records`.
fn recorded_data_bucket() -> FakeStorage {
    use clyote_core::commit::CommitControlPort;
    let mut store = data_store(FakeStorage::default(), Some(records_in("records")));
    store
        .compare_and_swap(POINTER, None, b"{}".to_vec(), Duration::from_secs(1))
        .unwrap();
    std::mem::take(&mut store.client)
}

#[test]
fn the_first_pointer_elsewhere_records_the_place_beside_the_data() {
    let bucket = recorded_data_bucket();
    let record: serde_json::Value = serde_json::from_slice(&bucket.control[RECORD].bytes).unwrap();
    assert_eq!(
        record,
        serde_json::json!({
            "version": 1,
            "control": {"type": "gcs", "bucket": "records"},
            "committed": true,
        })
    );
    assert!(
        !bucket
            .control
            .keys()
            .any(|key| key.contains("commit-pointer")),
        "the pointer went elsewhere"
    );
}

#[test]
fn a_pointer_missing_where_a_record_names_another_place_is_refused() {
    use clyote_core::commit::{CommitControlPort, CommitError};
    let timeout = Duration::from_secs(1);
    // The block was removed: a run, a view and a command that looks for the pipeline refuse.
    let mut removed = data_store(recorded_data_bucket(), None);
    assert_eq!(
        removed.read(POINTER, timeout),
        Err(CommitError::ControlMoved)
    );
    let location = removed.control_location();
    assert_eq!(
        crate::require_pipeline(&mut removed, &location, "conn", timeout),
        Err(crate::PipelineLookup::Moved)
    );
    // The block names another place.
    let mut changed = data_store(recorded_data_bucket(), Some(records_in("other")));
    assert_eq!(
        changed.read(POINTER, timeout),
        Err(CommitError::ControlMoved)
    );
    // The block names the recorded place, and another pipeline has no record.
    let mut same = data_store(
        recorded_data_bucket(),
        Some(records_holding_a_pointer("records")),
    );
    assert!(same.read(POINTER, timeout).unwrap().is_some());
    assert_eq!(
        same.read("pipelines/new/commit-pointer.json", timeout),
        Ok(None)
    );
    // A store of records only asks nothing.
    let mut records = data_store(recorded_data_bucket(), None);
    records.keeps_records_only();
    assert_eq!(records.read(POINTER, timeout), Ok(None));
    // A record that cannot be read refuses too.
    let mut bucket = recorded_data_bucket();
    bucket.control.get_mut(RECORD).unwrap().bytes = b"{".to_vec();
    let mut unreadable = data_store(bucket, None);
    assert_eq!(
        unreadable.read(POINTER, timeout),
        Err(CommitError::ControlMoved)
    );
}

#[test]
fn a_collection_deletes_nothing_for_records_left_elsewhere() {
    let part = "base/_clyote/staging/conn/r1/attempt/stream-00000/part-00000.avro";
    let mut store = data_store(recorded_data_bucket(), None);
    store
        .put(part, b"x".to_vec(), Duration::from_secs(1))
        .unwrap();
    let hour = Duration::from_secs(3600);
    assert!(
        store
            .collect_staging_garbage("conn", "base", chrono::Utc::now(), &options(hour, true))
            .is_err()
    );
    assert!(store.client.output.contains_key(&format!("bucket/{part}")));
}

#[test]
fn a_reset_makes_the_record_name_where_the_document_points_now() {
    use clyote_core::commit::CommitControlPort;
    let timeout = Duration::from_secs(1);
    let mut store = data_store(recorded_data_bucket(), None);
    let asked = store.recorded_elsewhere("conn", None, false, timeout);
    assert_eq!(asked, Ok(Some("gcs:records/".to_owned())));
    let adopted = store.recorded_elsewhere("conn", None, true, timeout);
    assert_eq!(adopted, Ok(Some("gcs:records/".to_owned())));
    assert_eq!(
        store.recorded_elsewhere("conn", None, false, timeout),
        Ok(None)
    );
    assert_eq!(store.read(POINTER, timeout), Ok(None));
    let record: serde_json::Value =
        serde_json::from_slice(&store.client.control[RECORD].bytes).unwrap();
    assert_eq!(record["control"], serde_json::Value::Null);
}

/// A declared place in the bucket `name` that holds a commit pointer of `conn`.
fn records_holding_a_pointer(name: &str) -> clyote_core::destinations::DeclaredControl {
    let mut declared = records_in(name);
    declared
        .records
        .compare_and_swap(POINTER, None, b"{}".to_vec(), Duration::from_secs(1))
        .unwrap();
    declared
}

/// The data bucket after a `reset state` took `conn` from the bucket `records` to `newer`.
fn moved_data_bucket() -> FakeStorage {
    use clyote_core::commit::CommitControlPort;
    let mut store = data_store(recorded_data_bucket(), Some(records_in("newer")));
    let moved = store.recorded_elsewhere("conn", None, true, Duration::from_secs(1));
    assert_eq!(moved, Ok(Some("gcs:records/".to_owned())));
    std::mem::take(&mut store.client)
}

fn record_of(bucket: &FakeStorage) -> serde_json::Value {
    serde_json::from_slice(&bucket.control[RECORD].bytes).unwrap()
}

#[test]
fn a_place_left_by_a_reset_is_refused_though_its_pointer_is_still_there() {
    use clyote_core::commit::{CommitControlPort, CommitError};
    let timeout = Duration::from_secs(1);
    let bucket = moved_data_bucket();
    let record = serde_json::json!({
        "version": 1,
        "control": {"type": "gcs", "bucket": "newer"},
        "left": [{"type": "gcs", "bucket": "records"}],
    });
    assert_eq!(record_of(&bucket), record);
    let mut back = data_store(bucket, Some(records_holding_a_pointer("records")));
    let refused = Err(CommitError::ControlMoved);
    assert_eq!(back.read(POINTER, timeout), refused);
    assert_eq!(
        back.refuse_moved_control("conn", timeout),
        Err(CommitError::ControlMoved)
    );
    assert_eq!(
        back.confirm_place("conn", timeout),
        Err(CommitError::ControlMoved)
    );
    for adopt in [false, true] {
        assert_eq!(
            back.recorded_elsewhere("conn", None, adopt, timeout),
            Err(CommitError::ControlMoved)
        );
    }
    assert_eq!(record_of(&back.client), record, "a refusal writes nothing");
}

#[test]
fn a_left_place_with_no_pointer_starts_again_and_leaves_the_list() {
    use clyote_core::commit::{CommitControlPort, CommitError};
    let timeout = Duration::from_secs(1);
    let mut back = data_store(moved_data_bucket(), Some(records_in("records")));
    assert_eq!(back.read(POINTER, timeout), Err(CommitError::ControlMoved));
    let asked = back.recorded_elsewhere("conn", None, true, timeout);
    assert_eq!(asked, Ok(Some("gcs:newer/".to_owned())));
    assert_eq!(back.read(POINTER, timeout), Ok(None));
    assert_eq!(
        record_of(&back.client),
        serde_json::json!({
            "version": 1,
            "control": {"type": "gcs", "bucket": "records"},
            "left": [{"type": "gcs", "bucket": "newer"}],
        })
    );
    // Asked again, as after an answer that was never heard, nothing is left to do.
    assert_eq!(
        back.recorded_elsewhere("conn", None, true, timeout),
        Ok(None)
    );
}

#[test]
fn the_destination_itself_is_left_like_any_other_place() {
    use clyote_core::commit::{CommitControlPort, CommitError};
    let timeout = Duration::from_secs(1);
    // From `records` to no block, where a run then writes a pointer beside the data.
    let mut plain = data_store(recorded_data_bucket(), None);
    plain
        .recorded_elsewhere("conn", None, true, timeout)
        .unwrap();
    plain
        .compare_and_swap(POINTER, None, b"{}".to_vec(), timeout)
        .unwrap();
    // On to a third place: the pointer left beside the data does not stop it.
    let mut next = data_store(std::mem::take(&mut plain.client), Some(records_in("third")));
    assert!(
        next.recorded_elsewhere("conn", None, true, timeout)
            .unwrap()
            .is_some()
    );
    assert_eq!(next.read(POINTER, timeout), Ok(None));
    // And back beside the data is refused, pointer and all.
    let mut back = data_store(std::mem::take(&mut next.client), None);
    assert_eq!(back.read(POINTER, timeout), Err(CommitError::ControlMoved));
}

#[test]
fn a_record_lists_at_most_32_left_places() {
    use clyote_core::commit::{CommitControlPort, CommitError};
    let timeout = Duration::from_secs(1);
    let mut bucket = recorded_data_bucket();
    for place in 0..32 {
        let mut store = data_store(bucket, Some(records_in(&format!("place-{place}"))));
        assert!(
            store
                .recorded_elsewhere("conn", None, true, timeout)
                .unwrap()
                .is_some()
        );
        bucket = std::mem::take(&mut store.client);
    }
    let mut more = data_store(bucket, Some(records_in("one-more")));
    for adopt in [false, true] {
        assert_eq!(
            more.recorded_elsewhere("conn", None, adopt, timeout),
            Err(CommitError::ControlMoved)
        );
    }
    assert_eq!(
        record_of(&more.client)["left"].as_array().unwrap().len(),
        32
    );
    // Going back to a left place with no pointer takes one off the list and puts one on.
    let mut back = data_store(
        std::mem::take(&mut more.client),
        Some(records_in("records")),
    );
    assert!(
        back.recorded_elsewhere("conn", None, true, timeout)
            .unwrap()
            .is_some()
    );
}

#[test]
fn a_pointer_at_a_place_neither_recorded_nor_left_is_taken() {
    use clyote_core::commit::CommitControlPort;
    // A server with a new name, its records copied by the database's own tools.
    let mut renamed = data_store(
        recorded_data_bucket(),
        Some(records_holding_a_pointer("copy")),
    );
    assert!(
        renamed
            .read(POINTER, Duration::from_secs(1))
            .unwrap()
            .is_some()
    );
}

#[test]
fn a_pointer_elsewhere_with_no_record_beside_the_data_is_of_other_data() {
    use clyote_core::commit::{CommitControlPort, CommitError};
    let timeout = Duration::from_secs(1);
    let refused = Err(CommitError::ControlMoved);
    // Another copy of the project wrote the pointer: this bucket holds nothing.
    let other_copy = || {
        data_store(
            FakeStorage::default(),
            Some(records_holding_a_pointer("records")),
        )
    };
    assert_eq!(other_copy().read(POINTER, timeout), refused);
    assert_eq!(
        other_copy().refuse_moved_control("conn", timeout),
        Err(CommitError::ControlMoved)
    );
    let mut store = other_copy();
    let location = store.control_location();
    assert_eq!(
        crate::require_pipeline(&mut store, &location, "conn", timeout),
        Err(crate::PipelineLookup::Moved)
    );
    assert!(store.client.control.is_empty(), "a refusal writes nothing");
    // The record is there, beside the data under the prefix it was written with, and not under
    // another one.
    let mut prefixed = data_store(
        recorded_data_bucket(),
        Some(records_holding_a_pointer("records")),
    )
    .in_prefix("other");
    assert_eq!(prefixed.read(POINTER, timeout), refused);
    prefixed.set_control_prefix("base");
    assert!(prefixed.read(POINTER, timeout).unwrap().is_some());
    // A reset finds nothing to start over, and the read that follows it refuses.
    let mut store = other_copy();
    for adopt in [false, true] {
        assert_eq!(
            store.recorded_elsewhere("conn", None, adopt, timeout),
            Ok(None)
        );
    }
    assert_eq!(store.read(POINTER, timeout), refused);
    assert!(store.client.control.is_empty(), "a refusal writes nothing");
    // A start over asks the same, with every prefix a record may lie under.
    let base = Some("base".to_owned());
    let mut elsewhere = data_store(
        recorded_data_bucket(),
        Some(records_holding_a_pointer("records")),
    )
    .in_prefix("other");
    assert_eq!(
        elsewhere.refuse_other_data("conn", &[None], timeout),
        Err(CommitError::ControlMoved)
    );
    assert_eq!(
        elsewhere.refuse_other_data("conn", &[None, base], timeout),
        Ok(())
    );
    let mut nothing = data_store(FakeStorage::default(), Some(records_in("records")));
    assert_eq!(nothing.refuse_other_data("conn", &[None], timeout), Ok(()));
    // A store of records only, which holds no data, asks nothing.
    let mut records = other_copy();
    records.keeps_records_only();
    assert!(records.read(POINTER, timeout).unwrap().is_some());
}

#[test]
fn a_run_stopped_between_the_record_and_the_first_pointer_goes_on() {
    use clyote_core::commit::{CasResult, CommitControlPort};
    let timeout = Duration::from_secs(1);
    // The record is beside the data and the other place holds no pointer yet.
    let mut again = data_store(stopped_data_bucket(), Some(records_in("records")));
    assert_eq!(again.refuse_moved_control("conn", timeout), Ok(()));
    assert_eq!(again.read(POINTER, timeout), Ok(None));
    assert!(matches!(
        again.compare_and_swap(POINTER, None, b"{}".to_vec(), timeout),
        Ok(CasResult::Written { .. })
    ));
    assert!(again.read(POINTER, timeout).unwrap().is_some());
    assert_eq!(record_of(&again.client)["committed"], true);
}

/// The data bucket of a run that stopped before the record said that a pointer was written.
fn stopped_data_bucket() -> FakeStorage {
    let mut bucket = recorded_data_bucket();
    bucket.control.get_mut(RECORD).unwrap().bytes =
        br#"{"version":1,"control":{"type":"gcs","bucket":"records"}}"#.to_vec();
    bucket
}

#[test]
fn a_run_stopped_between_the_first_pointer_and_its_mark_marks_it_later() {
    use clyote_core::commit::{CasResult, CommitControlPort};
    let timeout = Duration::from_secs(1);
    let mut store = data_store(
        stopped_data_bucket(),
        Some(records_holding_a_pointer("records")),
    );
    let pointer = store.read(POINTER, timeout).unwrap().unwrap();
    assert_eq!(store.confirm_place("conn", timeout), Ok(()));
    assert!(
        record_of(&store.client).get("committed").is_none(),
        "a reader writes nothing"
    );
    // The next write of the pointer, as the claim of the next run.
    assert!(matches!(
        store.compare_and_swap(POINTER, Some(pointer.generation), b"{}".to_vec(), timeout),
        Ok(CasResult::Written { .. })
    ));
    assert_eq!(record_of(&store.client)["committed"], true);
}

#[test]
fn a_pointer_gone_where_the_record_says_one_was_written_is_refused() {
    use clyote_core::commit::{CommitControlPort, CommitError};
    let timeout = Duration::from_secs(1);
    let refused = Err(CommitError::ControlMoved);
    // The recorded place is there and holds nothing: emptied, made again or restored without it.
    let mut lost = data_store(recorded_data_bucket(), Some(records_in("records")));
    assert_eq!(lost.read(POINTER, timeout), refused);
    assert_eq!(
        lost.refuse_moved_control("conn", timeout),
        Err(CommitError::ControlMoved)
    );
    let location = lost.control_location();
    assert_eq!(
        crate::require_pipeline(&mut lost, &location, "conn", timeout),
        Err(crate::PipelineLookup::Moved)
    );
    assert_eq!(
        lost.recorded_elsewhere("conn", None, true, timeout),
        Ok(None),
        "nothing moved"
    );
    assert_eq!(
        record_of(&lost.client),
        record_of(&recorded_data_bucket()),
        "a refusal writes nothing"
    );
    // Another pipeline, which never committed, starts.
    assert_eq!(
        lost.read("pipelines/new/commit-pointer.json", timeout),
        Ok(None)
    );
}

#[test]
fn a_start_over_of_lost_records_starts_again_in_the_same_place() {
    use clyote_core::commit::{CommitControlPort, CommitError};
    let timeout = Duration::from_secs(1);
    let was = Ok(Some("gcs:records/".to_owned()));
    let mut lost = data_store(recorded_data_bucket(), Some(records_in("records")));
    assert_eq!(lost.records_lost("conn", None, false, timeout), was);
    assert_eq!(record_of(&lost.client)["committed"], true);
    assert_eq!(lost.records_lost("conn", None, true, timeout), was);
    assert!(record_of(&lost.client).get("committed").is_none());
    assert_eq!(lost.records_lost("conn", None, true, timeout), Ok(None));
    assert_eq!(lost.read(POINTER, timeout), Ok(None));
    lost.compare_and_swap(POINTER, None, b"{}".to_vec(), timeout)
        .unwrap();
    assert_eq!(record_of(&lost.client)["committed"], true);

    // Nothing is lost with the pointer there, with a run that stopped before its mark, or with a
    // block that names another place.
    let mut kept = data_store(
        recorded_data_bucket(),
        Some(records_holding_a_pointer("records")),
    );
    assert_eq!(kept.records_lost("conn", None, true, timeout), Ok(None));
    let mut stopped = data_store(stopped_data_bucket(), Some(records_in("records")));
    assert_eq!(stopped.records_lost("conn", None, true, timeout), Ok(None));
    let mut removed = data_store(recorded_data_bucket(), None);
    assert_eq!(removed.records_lost("conn", None, true, timeout), Ok(None));
    assert_eq!(record_of(&removed.client)["committed"], true);
    assert_eq!(
        removed.read(POINTER, timeout),
        Err(CommitError::ControlMoved)
    );
}

#[test]
fn a_first_run_and_its_stages_read_the_pointers_they_write() {
    use clyote_core::commit::CommitControlPort;
    let timeout = Duration::from_secs(1);
    let mut store = data_store(FakeStorage::default(), Some(records_in("records")));
    for id in ["conn", "names-stage", "names-stage--item_names"] {
        let pointer = clyote_core::commit::pointer_path(id);
        assert_eq!(store.read(&pointer, timeout), Ok(None));
        store
            .compare_and_swap(&pointer, None, b"{}".to_vec(), timeout)
            .unwrap();
        assert!(store.read(&pointer, timeout).unwrap().is_some(), "{id}");
        assert_eq!(store.confirm_place(id, timeout), Ok(()));
    }
}

#[test]
fn the_record_is_read_again_before_a_found_pointer_is_refused() {
    use clyote_core::commit::CommitControlPort;
    let timeout = Duration::from_secs(1);
    let mut store = data_store(
        FakeStorage::default(),
        Some(records_holding_a_pointer("records")),
    );
    // Asked before anything is deleted, with no record and no refusal: a destination that has
    // only paid results has neither a record nor a pointer.
    assert_eq!(store.confirm_place("conn", timeout), Ok(()));
    // Another handle of the same data writes the record after that.
    store.client.control.insert(
        RECORD.to_owned(),
        recorded_data_bucket().control[RECORD].clone(),
    );
    assert!(store.read(POINTER, timeout).unwrap().is_some());
}

#[test]
fn a_record_that_cannot_be_read_is_never_overwritten() {
    use clyote_core::commit::{CommitControlPort, CommitError};
    let timeout = Duration::from_secs(1);
    let mut bucket = recorded_data_bucket();
    bucket.control.get_mut(RECORD).unwrap().bytes = br#"{"version":2}"#.to_vec();
    let mut store = data_store(bucket, None);
    assert_eq!(
        store.recorded_elsewhere("conn", None, true, timeout),
        Err(CommitError::ControlMoved)
    );
    assert_eq!(record_of(&store.client), serde_json::json!({"version": 2}));
}

#[test]
fn a_collection_reads_the_record_again_before_it_deletes() {
    use clyote_core::commit::{CommitControlPort, CommitError};
    let timeout = Duration::from_secs(1);
    let mut store = garbage_store(2).with_declared_control(None);
    // Read while the Pipeline was here; a `reset state` then moves it.
    assert!(store.read(POINTER, timeout).unwrap().is_some());
    store.client.inner.control.insert(
        RECORD.to_owned(),
        VersionedObject {
            bytes: br#"{"version":1,"control":{"type":"gcs","bucket":"newer"},"left":[null]}"#
                .to_vec(),
            generation: 99,
        },
    );
    assert!(
        store.read(POINTER, timeout).unwrap().is_some(),
        "what was read is kept for the run"
    );
    let report = store.collect_staging_garbage(
        "conn",
        "base",
        chrono::Utc::now(),
        &options(Duration::from_secs(3600), true),
    );
    assert_eq!(report.err(), Some(CommitError::ControlMoved));
    assert!(store.client.delete_timeouts.is_empty());
    assert_eq!(store.client.inner.output.len(), 2);
}

#[test]
fn staging_garbage_of_records_kept_elsewhere_keeps_what_their_pointer_names() {
    use clyote_core::commit::CommitControlPort;
    let part =
        |run: &str| format!("base/_clyote/staging/conn/{run}/attempt/stream-00000/part-00000.avro");
    let mut store = data_store(FakeStorage::default(), Some(records_in("records")));
    for run in ["r1", "r2"] {
        store
            .put(&part(run), b"x".to_vec(), Duration::from_secs(1))
            .unwrap();
    }
    let pointer = serde_json::json!({
        "schema_version": clyote_core::commit::POINTER_SCHEMA_VERSION,
        "streams": {"[null,\"items\"]": {
            "identity": {"schema": "a".repeat(64), "format": "b".repeat(64)},
            "objects": [{
                "path": part("r1"), "generation": 1, "sha256": "c".repeat(64), "bytes": 1, "records": 1
            }]
        }}
    });
    store
        .compare_and_swap(
            "pipelines/conn/commit-pointer.json",
            None,
            serde_json::to_vec(&pointer).unwrap(),
            Duration::from_secs(1),
        )
        .unwrap();
    // The pointer went to the other place, and the collection reads it there.
    let pointers = |store: &GcsObjectStore<FakeStorage>| {
        store
            .client
            .control
            .keys()
            .any(|key| key.contains("commit-pointer"))
    };
    assert!(!pointers(&store));
    let hour = Duration::from_secs(3600);
    let report = store
        .collect_staging_garbage("conn", "base", chrono::Utc::now(), &options(hour, true))
        .unwrap();
    assert_eq!(
        report
            .deleted
            .iter()
            .map(|object| object.path.clone())
            .collect::<Vec<_>>(),
        [part("r2")]
    );
    assert!(
        store
            .client
            .output
            .contains_key(&format!("bucket/{}", part("r1")))
    );
}

#[test]
fn staging_garbage_is_listed_and_deleted_only_when_nothing_references_it() {
    use clyote_core::commit::CommitControlPort;
    let part =
        |run: &str| format!("base/_clyote/staging/conn/{run}/attempt/stream-00000/part-00000.avro");
    let mut store = GcsObjectStore::new("bucket".into(), FakeStorage::default()).in_prefix("base");
    for run in ["r1", "r2", "r3", "r5"] {
        store
            .put(&part(run), b"x".to_vec(), Duration::from_secs(1))
            .unwrap();
    }
    // r3 was written a minute ago; r5 belongs to the run in progress.
    store.client.updated_at.insert(
        part("r3"),
        chrono::Utc::now() - chrono::Duration::minutes(1),
    );
    let pointer = serde_json::json!({
        "schema_version": clyote_core::commit::POINTER_SCHEMA_VERSION,
        "active_run": {
            "run_id": "r5", "attempt_id": "attempt", "owner": "o", "fence": 1,
            "lease_deadline": "2999-01-01T00:00:00Z"
        },
        "streams": {"[null,\"items\"]": {
            "identity": {"schema": "a".repeat(64), "format": "b".repeat(64)},
            "objects": [{
                "path": part("r1"), "generation": 1, "sha256": "c".repeat(64), "bytes": 1, "records": 1
            }]
        }}
    });
    store
        .compare_and_swap(
            "pipelines/conn/commit-pointer.json",
            None,
            serde_json::to_vec(&pointer).unwrap(),
            Duration::from_secs(1),
        )
        .unwrap();
    let now = chrono::Utc::now();
    let hour = Duration::from_secs(3600);
    let found = store
        .collect_staging_garbage("conn", "base", now, &options(hour, false))
        .unwrap();
    assert_eq!(
        found
            .found
            .iter()
            .map(|object| object.path.clone())
            .collect::<Vec<_>>(),
        [part("r2")]
    );
    // Listing deletes nothing; `delete` removes exactly the unreferenced part.
    assert_eq!(store.client.output.len(), 4);
    let report = store
        .collect_staging_garbage("conn", "base", now, &options(hour, true))
        .unwrap();
    assert_eq!(report.deleted.len(), 1);
    assert!(
        !store
            .client
            .output
            .contains_key(&format!("bucket/{}", part("r2")))
    );
    for kept in ["r1", "r3", "r5"] {
        assert!(
            store
                .client
                .output
                .contains_key(&format!("bucket/{}", part(kept))),
            "{kept}"
        );
    }
}

#[test]
fn a_part_rewritten_or_gone_since_it_was_listed_is_skipped_not_failed() {
    let path = "base/_clyote/staging/conn/r2/attempt/stream-00000/part-00000.avro";
    let mut client = FakeStorage::default();
    client
        .put("bucket", path, b"x".to_vec(), Duration::from_secs(1))
        .unwrap();
    // Generation 2 is not the object's (1): skipped, as a rewrite or a concurrent gc would be.
    assert_eq!(
        client.delete_generation("bucket", path, 2, Duration::from_secs(1)),
        Ok(false)
    );
}

fn options(min_age: Duration, delete: bool) -> StagingGcOptions<'static> {
    StagingGcOptions {
        min_age,
        delete,
        timeout: Duration::from_secs(1),
        max_listed_objects: 1000,
        cancellation: None,
    }
}

/// A store with `parts` unpublished, old staged parts and an idle commit pointer.
fn garbage_store(parts: usize) -> GcsObjectStore<Spy> {
    use clyote_core::commit::CommitControlPort;
    // The pointer lies under the hidden root of the destination prefix the collection names.
    let mut store = GcsObjectStore::new("bucket".into(), Spy::default()).in_prefix("base");
    for index in 0..parts {
        store
            .put(
                &format!(
                    "base/_clyote/staging/conn/r{index:03}/attempt/stream-00000/part-00000.avro"
                ),
                b"x".to_vec(),
                Duration::from_secs(1),
            )
            .unwrap();
    }
    store
        .compare_and_swap(
            "pipelines/conn/commit-pointer.json",
            None,
            serde_json::to_vec(&serde_json::json!({
                "schema_version": clyote_core::commit::POINTER_SCHEMA_VERSION
            }))
            .unwrap(),
            Duration::from_secs(1),
        )
        .unwrap();
    store
}

/// `FakeStorage` that records each call's timeout and can slow deletions or raise a
/// cancellation signal after a call, as the real storage client's effects would.
#[derive(Default)]
struct Spy {
    inner: FakeStorage,
    delete_timeouts: Vec<Duration>,
    delete_delay: Duration,
    cancel: std::sync::Arc<std::sync::atomic::AtomicBool>,
    cancel_after_list: bool,
    cancel_after_deletes: Option<usize>,
    cancel_after_control_reads: Option<usize>,
    control_reads: usize,
}

struct Signal(std::sync::Arc<std::sync::atomic::AtomicBool>);

impl clyote_core::execution::CancellationPort for Signal {
    fn is_cancelled(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl StorageClient for Spy {
    fn check_write_access(
        &mut self,
        bucket: &str,
        timeout: Duration,
    ) -> Result<(), ExecutionError> {
        self.inner.check_write_access(bucket, timeout)
    }

    fn put(
        &mut self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        self.inner.put(bucket, object, data, timeout)
    }

    fn read_control(
        &mut self,
        bucket: &str,
        object: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.control_reads += 1;
        let read = self.inner.read_control(bucket, object, timeout);
        if self.cancel_after_control_reads == Some(self.control_reads) {
            self.cancel.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        read
    }

    fn compare_exchange_control(
        &mut self,
        bucket: &str,
        object: &str,
        expected_generation: Option<u64>,
        data: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.inner
            .compare_exchange_control(bucket, object, expected_generation, data, timeout)
    }

    fn verify_output_control(
        &mut self,
        bucket: &str,
        object: &clyote_core::commit::ObjectRef,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        self.inner.verify_output_control(bucket, object, timeout)
    }

    fn list_objects(
        &mut self,
        bucket: &str,
        prefix: &str,
        timeout: Duration,
    ) -> Result<Vec<clyote_core::commit::StagedListing>, CommitError> {
        let listed = self.inner.list_objects(bucket, prefix, timeout);
        if self.cancel_after_list {
            self.cancel.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        listed
    }

    fn delete_generation(
        &mut self,
        bucket: &str,
        object: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.delete_timeouts.push(timeout);
        std::thread::sleep(self.delete_delay);
        let deleted = self
            .inner
            .delete_generation(bucket, object, generation, timeout);
        if self.cancel_after_deletes == Some(self.delete_timeouts.len()) {
            self.cancel.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        deleted
    }
}

#[test]
fn a_listing_past_the_object_limit_fails_before_any_deletion() {
    let mut store = garbage_store(5);
    let report = store.collect_staging_garbage(
        "conn",
        "base",
        chrono::Utc::now(),
        &StagingGcOptions {
            max_listed_objects: 4,
            ..options(Duration::from_secs(3600), true)
        },
    );
    assert_eq!(report.err(), Some(CommitError::StagingLimitExceeded));
    assert!(store.client.delete_timeouts.is_empty());
    assert_eq!(store.client.inner.output.len(), 5);
    // At the limit it still runs.
    let report = store
        .collect_staging_garbage(
            "conn",
            "base",
            chrono::Utc::now(),
            &StagingGcOptions {
                max_listed_objects: 5,
                ..options(Duration::from_secs(3600), true)
            },
        )
        .unwrap();
    assert_eq!(report.deleted.len(), 5);
}

#[test]
fn cancellation_after_a_successful_listing_deletes_nothing() {
    let mut store = garbage_store(3);
    store.client.cancel_after_list = true;
    let signal = Signal(store.client.cancel.clone());
    let report = store.collect_staging_garbage(
        "conn",
        "base",
        chrono::Utc::now(),
        &StagingGcOptions {
            cancellation: Some(&signal),
            ..options(Duration::from_secs(3600), true)
        },
    );
    assert!(matches!(
        report,
        Err(CommitError::HistoryRead(
            clyote_core::commit::HistoryReadDiagnostic {
                failure: clyote_core::commit::HistoryReadFailure::Cancelled,
                ..
            }
        ))
    ));
    assert!(store.client.delete_timeouts.is_empty());
    assert_eq!(store.client.inner.output.len(), 3);
}

/// `garbage_store` whose commit pointer lists one view segment that names none of the staged
/// parts, so collecting garbage must enter the view-segment phase and read it before reaching a
/// verdict. With `segment_exists` false the segment the pointer names is not stored.
fn garbage_store_with_a_view_segment(parts: usize, segment_exists: bool) -> GcsObjectStore<Spy> {
    use clyote_core::commit::CommitControlPort;
    use sha2::Digest;
    let mut store = garbage_store(parts);
    let segment = serde_json::to_vec(&clyote_core::commit::ViewSegment {
        schema_version: clyote_core::commit::VIEW_SEGMENT_SCHEMA_VERSION,
        pipeline_id: "conn".into(),
        stream: "items".into(),
        objects: vec![clyote_core::commit::ObjectRef {
            path: "base/_clyote/staging/conn/published/attempt/stream-00000/part-00000.avro".into(),
            generation: 1,
            sha256: "c".repeat(64),
            bytes: 1,
            records: 1,
        }],
    })
    .unwrap();
    let sha256 = hex::encode(sha2::Sha256::digest(&segment));
    let path = clyote_core::commit::view_segment_path("conn", &sha256);
    let generation = if segment_exists {
        store
            .create_immutable(&path, segment.clone(), Duration::from_secs(1))
            .unwrap()
    } else {
        1
    };
    let pointer = serde_json::json!({
        "schema_version": clyote_core::commit::POINTER_SCHEMA_VERSION_VIEW_SEGMENTS,
        "streams": {"items": {
            "identity": {"schema": "a".repeat(64), "format": "b".repeat(64)},
            "objects": [],
            "segments": [{
                "path": path, "generation": generation, "sha256": sha256,
                "bytes": segment.len(), "objects": 1
            }]
        }}
    });
    let pointer_generation = store
        .read("pipelines/conn/commit-pointer.json", Duration::from_secs(1))
        .unwrap()
        .unwrap()
        .generation;
    store
        .compare_and_swap(
            "pipelines/conn/commit-pointer.json",
            Some(pointer_generation),
            serde_json::to_vec(&pointer).unwrap(),
            Duration::from_secs(1),
        )
        .unwrap();
    // The setup reads and writes are not part of the collection under test.
    store.client.control_reads = 0;
    store
}

#[test]
fn cancellation_while_visiting_view_segments_deletes_nothing() {
    let mut store = garbage_store_with_a_view_segment(3, true);
    // Cancelled right after the view segment was read (the second control read, after the
    // pointer): the scan ends incomplete, so none of the unreferenced-looking parts may be
    // deleted.
    store.client.cancel_after_control_reads = Some(2);
    let signal = Signal(store.client.cancel.clone());
    let report = store.collect_staging_garbage(
        "conn",
        "base",
        chrono::Utc::now(),
        &StagingGcOptions {
            cancellation: Some(&signal),
            ..options(Duration::from_secs(3600), true)
        },
    );
    assert!(matches!(
        report,
        Err(CommitError::HistoryRead(
            clyote_core::commit::HistoryReadDiagnostic {
                failure: clyote_core::commit::HistoryReadFailure::Cancelled,
                ..
            }
        ))
    ));
    assert_eq!(
        store.client.control_reads, 2,
        "the pointer and the view segment, then the scan stopped"
    );
    assert!(store.client.delete_timeouts.is_empty());
    let staged = |store: &GcsObjectStore<Spy>| {
        store
            .client
            .inner
            .output
            .keys()
            .filter(|path| path.contains("/staging/conn/"))
            .count()
    };
    assert_eq!(staged(&store), 3, "every staged part is still stored");
}

#[test]
fn an_unreadable_view_segment_deletes_nothing() {
    // Not cancelled: the segment the pointer names does not exist, so the scan cannot finish.
    let mut store = garbage_store_with_a_view_segment(3, false);
    let report = store.collect_staging_garbage(
        "conn",
        "base",
        chrono::Utc::now(),
        &options(Duration::from_secs(3600), true),
    );
    assert!(report.is_err(), "{report:?}");
    assert_eq!(
        store.client.control_reads, 2,
        "the pointer, then the segment"
    );
    assert!(store.client.delete_timeouts.is_empty());
    assert_eq!(
        store
            .client
            .inner
            .output
            .keys()
            .filter(|path| path.contains("/staging/conn/"))
            .count(),
        3
    );
}

#[test]
fn cancellation_between_deletions_leaves_the_rest_untouched_and_reported() {
    let mut store = garbage_store(4);
    store.client.cancel_after_deletes = Some(2);
    let signal = Signal(store.client.cancel.clone());
    let report = store
        .collect_staging_garbage(
            "conn",
            "base",
            chrono::Utc::now(),
            &StagingGcOptions {
                cancellation: Some(&signal),
                ..options(Duration::from_secs(3600), true)
            },
        )
        .unwrap();
    assert_eq!(report.deleted.len(), 2);
    assert_eq!(report.not_attempted.len(), 2);
    assert!(report.failed.is_empty() && report.skipped.is_empty());
    assert_eq!(
        report.stopped.map(|stopped| stopped.failure),
        Some(clyote_core::commit::HistoryReadFailure::Cancelled)
    );
    assert_eq!(
        store.client.delete_timeouts.len(),
        2,
        "no third deletion began"
    );
    // What was not attempted is still stored, at the generation it was listed.
    for object in &report.not_attempted {
        assert!(
            store
                .client
                .inner
                .output
                .contains_key(&format!("bucket/{}", object.path))
        );
    }
}

#[test]
fn one_deadline_bounds_every_deletion_not_each_deletion() {
    let mut store = garbage_store(10);
    store.client.delete_delay = Duration::from_millis(60);
    let budget = Duration::from_millis(200);
    let report = store
        .collect_staging_garbage(
            "conn",
            "base",
            chrono::Utc::now(),
            &StagingGcOptions {
                timeout: budget,
                ..options(Duration::from_secs(3600), true)
            },
        )
        .unwrap();
    // Each deletion alone is far inside the budget; ten of them are not.
    assert!(report.deleted.len() < 10);
    assert!(!report.not_attempted.is_empty());
    assert_eq!(
        report.deleted.len() + report.failed.len() + report.not_attempted.len(),
        10
    );
    assert_eq!(
        report.stopped.map(|stopped| stopped.failure),
        Some(clyote_core::commit::HistoryReadFailure::DeadlineExceeded)
    );
    // Each call received at most what was left, so the timeouts only shrink.
    let timeouts = &store.client.delete_timeouts;
    assert!(timeouts.iter().all(|timeout| *timeout <= budget));
    assert!(timeouts.windows(2).all(|pair| pair[1] <= pair[0]));
    assert_eq!(timeouts.len(), report.deleted.len() + report.failed.len());
}

#[test]
fn an_unreadable_history_deletes_nothing() {
    let mut store = garbage_store(3);
    // A pointer that names an archive segment nobody stored: the references are unknowable.
    store.client.inner.control.insert(
        "bucket/base/_clyote/control/pipelines/conn/commit-pointer.json".into(),
        VersionedObject {
            bytes: serde_json::to_vec(&serde_json::json!({
                "schema_version": clyote_core::commit::POINTER_SCHEMA_VERSION_ARCHIVED,
                "archive_head": {
                    "path": format!("pipelines/conn/pointer-archive/1-{}.json", "a".repeat(64)),
                    "generation": 1,
                    "sha256": "a".repeat(64),
                    "bytes": 10,
                    "sequence": 1
                }
            }))
            .unwrap(),
            generation: 9,
        },
    );
    let report = store.collect_staging_garbage(
        "conn",
        "base",
        chrono::Utc::now(),
        &options(Duration::from_secs(3600), true),
    );
    assert!(report.is_err());
    assert!(store.client.delete_timeouts.is_empty());
    assert_eq!(store.client.inner.output.len(), 3);
}

#[test]
fn the_control_store_lists_with_sizes_and_deletes_one_exact_generation() {
    use clyote_core::commit::CommitControlPort;
    let timeout = Duration::from_secs(1);
    let mut store = GcsObjectStore::new("bucket".into(), FakeStorage::default());
    assert!(store.collects_objects());
    let first = store
        .create_immutable(
            "pipelines/conn/run-index/root-1-a.json",
            b"12345".to_vec(),
            timeout,
        )
        .unwrap();
    store
        .create_immutable(
            "pipelines/conn/run-index/page-16-0-b.json",
            b"123".to_vec(),
            timeout,
        )
        .unwrap();
    store
        .create_immutable(
            "pipelines/other/run-index/root-1-c.json",
            b"1".to_vec(),
            timeout,
        )
        .unwrap();
    let listed = store
        .list_objects("pipelines/conn/run-index/", 10, timeout)
        .unwrap();
    assert_eq!(
        listed
            .iter()
            .map(|object| (object.path.as_str(), object.bytes))
            .collect::<Vec<_>>(),
        vec![
            ("pipelines/conn/run-index/page-16-0-b.json", 3),
            ("pipelines/conn/run-index/root-1-a.json", 5)
        ]
    );
    assert!(
        store
            .client
            .output
            .contains_key("bucket/_clyote/control/pipelines/conn/run-index/root-1-a.json"),
        "a control record is an object of the hidden area"
    );
    assert_eq!(
        store.list_objects("pipelines/conn/run-index/", 1, timeout),
        Err(CommitError::StagingLimitExceeded)
    );
    // A stale generation deletes nothing; the exact one deletes the object.
    let path = "pipelines/conn/run-index/root-1-a.json";
    assert_eq!(
        store.delete_object_generation(path, first + 100, timeout),
        Ok(false)
    );
    assert_eq!(
        store.delete_object_generation(path, first, timeout),
        Ok(true)
    );
    assert_eq!(
        store.delete_object_generation(path, first, timeout),
        Ok(false)
    );
    assert_eq!(
        store
            .list_objects("pipelines/conn/run-index/", 10, timeout)
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn control_records_lie_under_the_prefix_and_another_prefix_does_not_find_the_pipeline() {
    use clyote_core::commit::CommitControlPort;
    let timeout = Duration::from_secs(1);
    let mut store =
        GcsObjectStore::new("bucket".into(), FakeStorage::default()).in_prefix("herbarium/");
    assert_eq!(store.control_root(), "herbarium/_clyote");
    assert_eq!(store.control_location(), "gs://bucket/herbarium/_clyote/");
    store
        .create_immutable(
            &clyote_core::commit::pointer_path("conn"),
            b"{}".to_vec(),
            timeout,
        )
        .unwrap();
    assert!(
        store
            .client
            .output
            .contains_key("bucket/herbarium/_clyote/control/pipelines/conn/commit-pointer.json")
    );
    let location = store.control_location();
    assert_eq!(
        crate::require_pipeline(&mut store, &location, "conn", timeout),
        Ok(())
    );
    // The same bucket opened without the prefix, or under another one, has no such pipeline: a
    // tool refuses instead of treating it as new.
    let fake = std::mem::take(&mut store.client);
    let mut elsewhere = GcsObjectStore::new("bucket".into(), fake).in_prefix("other");
    let location = elsewhere.control_location();
    assert_eq!(
        crate::require_pipeline(&mut elsewhere, &location, "conn", timeout),
        Err(crate::PipelineLookup::NotFound {
            location: "gs://bucket/other/_clyote/".into()
        })
    );
    let refusal = crate::require_pipeline(&mut elsewhere, &location, "conn", timeout)
        .unwrap_err()
        .to_string();
    assert!(refusal.starts_with("pipeline_not_found"), "{refusal}");
}

#[test]
fn control_records_use_the_one_canonical_control_directory() {
    let timeout = Duration::from_secs(1);
    let mut store =
        GcsObjectStore::new("example-bucket".into(), FakeStorage::default()).in_prefix("warehouse");
    let path = "owners/raw/trailers.json";
    let bytes = b"table claim".to_vec();
    let result = store.compare_and_swap(path, None, bytes.clone(), timeout);
    assert!(matches!(result, Ok(CasResult::Written { .. })));
    assert_eq!(store.read(path, timeout).unwrap().unwrap().bytes, bytes);
    assert!(
        store
            .client
            .control
            .contains_key("example-bucket/warehouse/_clyote/control/owners/raw/trailers.json")
    );
}

#[test]
fn the_hidden_area_writes_only_staging_and_control() {
    use clyote_core::commit::CommitControlPort;
    use clyote_core::commit::hidden_area::CONTROL_ROOTS;
    use clyote_core::execution::ObjectPort;
    let timeout = Duration::from_secs(1);
    let mut store = GcsObjectStore::new("bucket".into(), FakeStorage::default()).in_prefix("pre");
    store
        .put(
            "pre/_clyote/staging/conn/run/attempt/part.avro",
            b"x".to_vec(),
            timeout,
        )
        .unwrap();
    for root in CONTROL_ROOTS {
        store
            .create_immutable(&format!("{root}/conn/record.json"), b"{}".to_vec(), timeout)
            .unwrap();
    }
    let mut top = std::collections::BTreeSet::new();
    for key in store.client.control.keys() {
        let rest = key
            .strip_prefix("bucket/pre/_clyote/")
            .expect("every record lies under the hidden root");
        top.insert(rest.split('/').next().unwrap().to_owned());
    }
    assert_eq!(
        top,
        std::collections::BTreeSet::from(["control".to_owned(), "staging".to_owned()]),
        "the hidden area holds staging and control and nothing else"
    );
    for retired in [
        "pipelines/",
        "runs/",
        "commits/",
        "outcomes/",
        "maintenance/",
        "raw-owners/",
        "_clyote_enrich/",
    ] {
        assert!(
            !store
                .client
                .control
                .keys()
                .any(|key| key.contains(&format!("_clyote/{retired}"))),
            "no record is written under the retired name {retired}"
        );
    }
}

/// An upload whose response never comes ends at its timeout, and the check of whether it landed
/// anyway used to get ten fresh seconds on top, past the lease the caller bounded the upload by.
/// The upload and the check now share the one timeout.
#[test]
fn an_upload_and_the_check_that_follows_it_end_together_by_the_timeout_the_upload_was_given() {
    let storage = FakeStorage {
        put_delay: Duration::from_secs(60),
        ..FakeStorage::default()
    };
    let mut store = GcsObjectStore::new("example-bucket".into(), storage);
    let timeout = Duration::from_millis(400);
    let started = std::time::Instant::now();
    let result = store.put("staging/c/r/a/part.avro", vec![1], timeout);
    let took = started.elapsed();
    assert!(result.is_err(), "the upload never answers");
    let given: Duration = store
        .client
        .put_timeouts
        .iter()
        .chain(&store.client.verify_timeouts)
        .sum();
    assert!(
        given <= timeout,
        "the upload and its check were given {given:?} of a timeout of {timeout:?}"
    );
    assert!(
        took < timeout + Duration::from_millis(100),
        "the call ran {took:?}"
    );
}

/// Puts `name` into the fake store's control objects, as a store of an earlier release holds it.
fn plant(store: &mut GcsObjectStore<FakeStorage>, name: &str) {
    store.client.control.insert(
        format!("{}/{name}", store.bucket),
        VersionedObject {
            bytes: vec![1],
            generation: 3,
        },
    );
}

/// The object name of the commit pointer of `conn` under the hidden area `area` of `prefix`.
fn pointer_object(prefix: &str, area: &str) -> String {
    let path = clyote_core::commit::pointer_path("conn");
    if prefix.is_empty() {
        format!("{area}/control/{path}")
    } else {
        format!("{prefix}/{area}/control/{path}")
    }
}

#[test]
fn a_destination_holding_the_former_pointer_and_none_of_its_own_is_refused_and_untouched() {
    use clyote_core::commit::read_data_version;
    let timeout = Duration::from_secs(1);
    for prefix in ["", "prefix", "a/b"] {
        let mut store = GcsObjectStore::new("bucket".into(), FakeStorage::default());
        if !prefix.is_empty() {
            store = store.in_prefix(prefix);
        }
        plant(
            &mut store,
            &pointer_object(prefix, clyote_core::legacy_store::HIDDEN_AREA),
        );
        assert_eq!(store.holds_former_name_store("conn", timeout), Ok(true));
        assert_eq!(
            read_data_version(&mut store, "conn", timeout),
            Err(CommitError::FormerNameStore),
            "prefix `{prefix}`"
        );
        // Another pipeline of the destination has no former pointer: it is new.
        assert_eq!(store.holds_former_name_store("other", timeout), Ok(false));
        // The check only reads.
        assert!(store.client.requests.is_empty());
    }
}

#[test]
fn a_destination_with_no_marker_of_either_name_is_new() {
    use clyote_core::commit::{DataVersion, read_data_version};
    let timeout = Duration::from_secs(1);
    let mut store =
        GcsObjectStore::new("bucket".into(), FakeStorage::default()).in_prefix("prefix");
    // A former pointer of another prefix, or outside any hidden area, belongs to someone else.
    plant(
        &mut store,
        &pointer_object("other", clyote_core::legacy_store::HIDDEN_AREA),
    );
    plant(&mut store, &clyote_core::commit::pointer_path("conn"));
    assert_eq!(store.holds_former_name_store("conn", timeout), Ok(false));
    assert_eq!(
        read_data_version(&mut store, "conn", timeout),
        Ok(DataVersion::New)
    );
    assert!(store.client.requests.is_empty());
}

#[test]
fn a_destination_with_its_own_marker_is_not_refused_for_a_former_pointer_beside_it() {
    use clyote_core::commit::{DataVersion, output_contract_version_path, read_data_version};
    let timeout = Duration::from_secs(1);
    let mut store =
        GcsObjectStore::new("bucket".into(), FakeStorage::default()).in_prefix("prefix");
    plant(
        &mut store,
        &pointer_object("prefix", clyote_core::legacy_store::HIDDEN_AREA),
    );
    let own_marker = clyote_core::commit::hidden_area::control_object_name(
        store.control_root(),
        &output_contract_version_path("conn", clyote_core::output_contract::CONTRACT_VERSION),
    )
    .into_owned();
    plant(&mut store, &own_marker);
    assert_eq!(
        read_data_version(&mut store, "conn", timeout),
        Ok(DataVersion::Version(
            clyote_core::output_contract::CONTRACT_VERSION
        ))
    );
}

#[test]
fn a_record_that_a_tool_names_in_full_stays_beside_the_data() {
    use clyote_core::commit::CommitControlPort;
    use clyote_core::commit::hidden_area::{control_object_name, hidden_root};

    let second = Duration::from_secs(1);
    // The name `clyote enrich` gives an entry of its cache, as in 0.3.3.
    let name = control_object_name(&hidden_root("base"), "enrich/shared/cache/summary/a.json")
        .into_owned();
    assert_eq!(
        name,
        "base/_clyote/control/enrich/shared/cache/summary/a.json"
    );

    let mut store = data_store(FakeStorage::default(), Some(records_in("records")));
    store
        .create_immutable(&name, b"{}".to_vec(), second)
        .unwrap();
    // A store with no `control` block, over the same bucket, finds it.
    let mut plain = data_store(std::mem::take(&mut store.client), None);
    assert!(plain.read(&name, second).unwrap().is_some());
}
