//! `layout: flat_parts` over the in-memory Cloud Storage fake: names, idempotence, completion after a
//! crash, replaced views and the committed-only guarantee.
use crate::GcsObjectStore;
use crate::flat_parts::*;
use crate::tests::FakeStorage;
use clyote_core::commit::{
    CasResult, CommitControlPort, CommitError, CommitPointer, CommittedRun, ObjectRef,
    POINTER_SCHEMA_VERSION, SourceSyncMode, StagedListing, StreamView, VersionedObject, WriteMode,
    parse_pointer_object, pointer_path,
};
use clyote_core::execution::ObjectPort;
use clyote_core::mapping::OutputIdentity;
use serde_json::{Value, json};
use sha2::Digest;
use std::time::Duration;

pub(crate) const T: Duration = Duration::from_secs(5);
pub(crate) const BUCKET: &str = "example-bucket";
pub(crate) const CONN: &str = "conn";
pub(crate) const PREFIX: &str = "pre";
pub(crate) const KEY: &str = "[null,\"items\"]";

/// One fake bucket shared by the control store and the data store, as a default run has them.
#[derive(Clone, Default)]
pub(crate) struct Shared(std::sync::Arc<std::sync::Mutex<FakeStorage>>);

impl Shared {
    pub(crate) fn fake(&self) -> std::sync::MutexGuard<'_, FakeStorage> {
        self.0.lock().unwrap()
    }
}

impl clyote_gcs_client::StorageClient for Shared {
    fn check_write_access(
        &mut self,
        bucket: &str,
        timeout: Duration,
    ) -> Result<(), clyote_core::execution::ExecutionError> {
        self.fake().check_write_access(bucket, timeout)
    }
    fn put(
        &mut self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, clyote_core::execution::ExecutionError> {
        self.fake().put(bucket, object, data, timeout)
    }
    fn read_control(
        &mut self,
        bucket: &str,
        object: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.fake().read_control(bucket, object, timeout)
    }
    fn compare_exchange_control(
        &mut self,
        bucket: &str,
        object: &str,
        expected: Option<u64>,
        data: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.fake()
            .compare_exchange_control(bucket, object, expected, data, timeout)
    }
    fn verify_output_control(
        &mut self,
        bucket: &str,
        object: &ObjectRef,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        self.fake().verify_output_control(bucket, object, timeout)
    }
    fn read_output_control(
        &mut self,
        bucket: &str,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.fake()
            .read_output_control(bucket, object, max_bytes, timeout)
    }
    fn list_objects(
        &mut self,
        bucket: &str,
        prefix: &str,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        self.fake().list_objects(bucket, prefix, timeout)
    }
    fn list_objects_limited_counted(
        &mut self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, clyote_gcs_client::ListingFailure> {
        self.fake()
            .list_objects_limited_counted(bucket, prefix, max_objects, timeout)
    }
    fn list_sized_objects(
        &mut self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<clyote_core::commit::ListedObject>, CommitError> {
        self.fake()
            .list_sized_objects(bucket, prefix, max_objects, timeout)
    }
    fn delete_generation(
        &mut self,
        bucket: &str,
        object: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.fake()
            .delete_generation(bucket, object, generation, timeout)
    }
    fn existing_object(
        &mut self,
        bucket: &str,
        object: &str,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        self.fake()
            .existing_object(bucket, object, bytes, sha256, timeout)
    }
    fn read_generation(
        &mut self,
        bucket: &str,
        object: &str,
        generation: u64,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        self.fake()
            .read_generation(bucket, object, generation, max_bytes, timeout)
    }
    fn copy_object_create_only(
        &mut self,
        bucket: &str,
        source: &str,
        source_generation: u64,
        destination: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        self.fake()
            .copy_object_create_only(bucket, source, source_generation, destination, timeout)
    }
}

pub(crate) type Store = GcsObjectStore<Shared>;

pub(crate) fn store() -> Store {
    GcsObjectStore::new(BUCKET.to_owned(), Shared::default())
}

/// A stream published under `raw/`: its record names no area.
pub(crate) fn published_under_raw(store: &mut Store) {
    let record = serde_json::to_vec(&FlatPartsState::empty(CONN, KEY)).unwrap();
    assert!(matches!(
        store.compare_and_swap(&state_path(CONN, "items"), None, record, T),
        Ok(CasResult::Written { .. })
    ));
}

pub(crate) fn streams() -> Vec<FlatStream> {
    vec![FlatStream {
        key: KEY.to_owned(),
        dir: raw_stream_dir(None, "items"),
        empty_part: None,
        home: None,
    }]
}

pub(crate) fn target(streams: &[FlatStream]) -> FlatPartsTarget<'_> {
    FlatPartsTarget {
        pipeline_id: CONN,
        prefix: PREFIX,
        raw_path: CONN,
        streams,
    }
}

/// Stage one part of a run as the writer does, under the hidden area.
pub(crate) fn stage(store: &mut Store, run: &str, part: usize, day: Option<&str>) -> ObjectRef {
    let day = day
        .map(|day| format!("partition_date={day}/"))
        .unwrap_or_default();
    let path =
        format!("{PREFIX}/_clyote/staging/{CONN}/{run}/a/stream=items/{day}part-{part:05}.parquet");
    let bytes = format!("{run}-{part}").into_bytes();
    let generation = ObjectPort::put(store, &path, bytes.clone(), T).unwrap();
    ObjectRef {
        path,
        generation,
        sha256: hex::encode(sha2::Sha256::digest(&bytes)),
        bytes: bytes.len() as u64,
        records: 1,
    }
}

/// The record a commit leaves of its run, which holds the run's start. One written by the test
/// before is kept.
pub(crate) fn record_run(store: &mut Store, pipeline: &str, run: &str) {
    let record = serde_json::to_vec(&json!({"created_at": "2026-12-01T10:00:00Z"})).unwrap();
    CommitControlPort::compare_and_swap(
        store,
        &format!("commits/{pipeline}/{run}/a.json"),
        None,
        record,
        T,
    )
    .unwrap();
}

/// Commit `objects` as the stream's whole view (`replace`) or appended to it, as run `run`.
pub(crate) fn commit(store: &mut Store, run: &str, objects: Vec<ObjectRef>, replace: bool) {
    commit_as(store, CONN, KEY, run, objects, replace);
}

/// As [`commit`], for the pipeline `pipeline` and the pointer key `key` of its stream.
pub(crate) fn commit_as(
    store: &mut Store,
    pipeline: &str,
    key: &str,
    run: &str,
    objects: Vec<ObjectRef>,
    replace: bool,
) {
    record_run(store, pipeline, run);
    let path = pointer_path(pipeline);
    let current = CommitControlPort::read(store, &path, T).unwrap();
    let mut pointer = current
        .as_ref()
        .map(|stored| parse_pointer_object(stored).unwrap())
        .unwrap_or(CommitPointer {
            schema_version: POINTER_SCHEMA_VERSION,
            ..CommitPointer::default()
        });
    let view = pointer
        .streams
        .entry(key.to_owned())
        .or_insert_with(|| StreamView {
            identity: OutputIdentity {
                schema: "1".repeat(64),
                format: "2".repeat(64),
            },
            objects: Vec::new(),
            segments: Vec::new(),
            previous_identities: Vec::new(),
            identity_reset: false,
        });
    if replace {
        view.objects.clear();
    }
    view.objects.extend(objects.iter().cloned());
    pointer.history.push(CommittedRun {
        repair_id: None,
        source_schema_observation: None,
        run_id: run.to_owned(),
        attempt_id: "a".to_owned(),
        stream: key.to_owned(),
        mode: if replace {
            WriteMode::Overwrite
        } else {
            WriteMode::Append
        },
        source_mode: SourceSyncMode::FullRefresh,
        objects,
        prepared_record: None,
    });
    let written = CommitControlPort::compare_and_swap(
        store,
        &path,
        current.map(|stored| stored.generation),
        serde_json::to_vec(&pointer).unwrap(),
        T,
    )
    .unwrap();
    assert!(matches!(written, CasResult::Written { .. }));
}

pub(crate) fn publish(store: &mut Store) -> Result<FlatPartsOutcome, &'static str> {
    let streams = streams();
    let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
    let mut published = publish_flat_parts(store, &mut data, target(&streams), T).unwrap();
    assert_eq!(published.len(), 1);
    published.remove(0).outcome
}

/// A published file's name in the `part-<number>` form, which these tests compare numbers and
/// folders by; the start and the run a name carries are asserted on their own.
fn by_number(path: &str) -> String {
    let (folder, file) = path.rsplit_once('/').map_or(("", path), |(a, b)| (a, b));
    let split = file
        .rsplit_once('.')
        .and_then(|(stem, extension)| Some((stem.rsplit_once('-')?, extension)));
    match split {
        Some(((start, number), extension))
            if start.as_bytes().get(8) == Some(&b'T')
                && start.as_bytes().get(15) == Some(&b'Z') =>
        {
            let number: u64 = number.parse().unwrap();
            let slash = if folder.is_empty() { "" } else { "/" };
            format!("{folder}{slash}part-{number:08}.{extension}")
        }
        _ => path.to_owned(),
    }
}

/// The published objects under the raw area, by name, with their bytes.
pub(crate) fn raw(store: &Store) -> Vec<(String, Vec<u8>)> {
    let fake = store.client().fake();
    let mut found = fake
        .output
        .iter()
        .filter_map(|(key, object)| {
            let name = key.strip_prefix(&format!("{BUCKET}/{PREFIX}/"))?;
            let name = name
                .strip_prefix("data/")
                .or_else(|| name.strip_prefix("raw/"))?;
            Some((by_number(name), object.bytes.clone()))
        })
        .collect::<Vec<_>>();
    found.sort();
    found
}

pub(crate) fn names(store: &Store) -> Vec<String> {
    raw(store).into_iter().map(|(name, _)| name).collect()
}

#[test]
fn only_committed_objects_are_published_with_sequential_deterministic_names() {
    let mut store = store();
    let first = vec![
        stage(&mut store, "r1", 0, None),
        stage(&mut store, "r1", 1, None),
    ];
    commit(&mut store, "r1", first.clone(), false);
    // A run that staged its part and failed before its commit.
    stage(&mut store, "r2", 0, None);
    assert_eq!(
        publish(&mut store),
        Ok(FlatPartsOutcome::Published {
            copied: 2,
            reused: 0,
            retired: 0
        })
    );
    assert_eq!(
        raw(&store),
        vec![
            (
                "conn/items/part-00000000.parquet".to_owned(),
                b"r1-0".to_vec()
            ),
            (
                "conn/items/part-00000001.parquet".to_owned(),
                b"r1-1".to_vec()
            ),
        ]
    );
    // The next committed run continues the sequence.
    let third = stage(&mut store, "r3", 0, None);
    commit(&mut store, "r3", vec![third], false);
    publish(&mut store).unwrap();
    assert_eq!(
        names(&store),
        [
            "conn/items/part-00000000.parquet",
            "conn/items/part-00000001.parquet",
            "conn/items/part-00000002.parquet"
        ]
    );
    assert_eq!(raw(&store)[2].1, b"r3-0");
    // The record lives in the hidden area, never under the raw prefix.
    assert!(store.client().fake().control.contains_key(&format!(
        "{BUCKET}/_clyote/control/pipelines/{CONN}/flat-parts/items.json"
    )));
}

#[test]
fn a_rerun_publishes_nothing_twice() {
    let mut store = store();
    let objects = vec![stage(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", objects, false);
    publish(&mut store).unwrap();
    let copies = store.client().fake().copy_calls;
    let cas = store.client().fake().cas_calls;
    assert_eq!(publish(&mut store), Ok(FlatPartsOutcome::AlreadyPublished));
    assert_eq!(store.client().fake().copy_calls, copies);
    assert_eq!(store.client().fake().cas_calls, cas, "nothing is written");
}

#[test]
fn a_publication_cut_short_after_the_commit_is_finished_by_the_next_one_under_the_same_names() {
    let mut store = store();
    let objects = (0..3)
        .map(|part| stage(&mut store, "r1", part, None))
        .collect();
    commit(&mut store, "r1", objects, false);
    // The process dies after its first copy: the second never happens.
    store.client().fake().fail_copy_on = Some(2);
    let streams = streams();
    let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
    let cut = publish_flat_parts(&mut store, &mut data, target(&streams), T).unwrap();
    assert_eq!(cut[0].outcome, Err("storage_failed"));
    assert_eq!(names(&store), ["conn/items/part-00000000.parquet"]);
    assert!(flat_parts_pending(
        &mut store,
        target(&streams),
        Some("r1"),
        T
    ));
    // The next run (or `clyote ops flat-parts`) finishes it: the first name is checked, not copied again.
    assert_eq!(
        publish(&mut store),
        Ok(FlatPartsOutcome::Published {
            copied: 2,
            reused: 1,
            retired: 0
        })
    );
    assert_eq!(
        raw(&store),
        (0..3)
            .map(|part| (
                format!("conn/items/part-{part:08}.parquet"),
                format!("r1-{part}").into_bytes()
            ))
            .collect::<Vec<_>>()
    );
    assert!(!flat_parts_pending(
        &mut store,
        target(&streams),
        Some("r1"),
        T
    ));
    assert!(flat_parts_pending(
        &mut store,
        target(&streams),
        Some("r2"),
        T
    ));
}

#[test]
fn a_name_carries_the_start_and_the_id_of_the_run_that_wrote_the_rows() {
    let mut store = store();
    let run = "1d290a32-7c1e-4a55-9f0e-000000000000";
    let record = json!({"created_at": "2026-12-27T13:00:50.250Z"});
    CommitControlPort::compare_and_swap(
        &mut store,
        &format!("commits/{CONN}/{run}/a.json"),
        None,
        serde_json::to_vec(&record).unwrap(),
        T,
    )
    .unwrap();
    let objects = vec![stage(&mut store, run, 0, None)];
    commit(&mut store, run, objects, false);
    publish(&mut store).unwrap();
    let expected =
        format!("{BUCKET}/{PREFIX}/data/{CONN}/items/20261227T130050Z-1d290a32-0000.parquet");
    assert!(store.client().fake().output.contains_key(&expected));
}

#[test]
fn a_replaced_view_takes_new_names_and_the_old_ones_go_after_it_is_complete() {
    let mut store = store();
    let objects = (0..2)
        .map(|part| stage(&mut store, "r1", part, None))
        .collect();
    commit(&mut store, "r1", objects, false);
    publish(&mut store).unwrap();
    let replacement = vec![stage(&mut store, "r2", 0, None)];
    commit(&mut store, "r2", replacement, true);
    assert_eq!(
        publish(&mut store),
        Ok(FlatPartsOutcome::Published {
            copied: 1,
            reused: 0,
            retired: 2
        })
    );
    assert_eq!(
        raw(&store),
        vec![(
            "conn/items/part-00000002.parquet".to_owned(),
            b"r2-0".to_vec()
        )]
    );
    // An empty overwrite empties the prefix and keeps the sequence moving.
    commit(&mut store, "r3", Vec::new(), true);
    publish(&mut store).unwrap();
    assert!(raw(&store).is_empty());
    let next = vec![stage(&mut store, "r4", 0, None)];
    commit(&mut store, "r4", next, false);
    publish(&mut store).unwrap();
    assert_eq!(names(&store), ["conn/items/part-00000003.parquet"]);
}

#[test]
fn a_date_partitioned_object_is_published_under_its_hive_day() {
    let mut store = store();
    let objects = vec![
        stage(&mut store, "r1", 0, Some("2026-11-19")),
        stage(&mut store, "r1", 0, Some("2026-11-20")),
    ];
    commit(&mut store, "r1", objects, false);
    publish(&mut store).unwrap();
    assert_eq!(
        names(&store),
        [
            "conn/items/dt=2026-11-19/part-00000000.parquet",
            "conn/items/dt=2026-11-20/part-00000000.parquet"
        ]
    );
}

#[test]
fn a_name_held_by_other_bytes_is_never_overwritten() {
    let mut store = store();
    let objects = vec![stage(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", objects, false);
    ObjectPort::put(
        &mut store,
        &format!("{PREFIX}/data/{CONN}/items/part-00000000.parquet"),
        b"foreign".to_vec(),
        T,
    )
    .unwrap();
    assert_eq!(publish(&mut store), Err(NAME_TAKEN));
    assert_eq!(raw(&store)[0].1, b"foreign");
}

#[test]
fn a_stream_with_no_record_is_not_published_into_a_folder_that_holds_parts() {
    // A part, and the compacted file of a day, of a day the committed view does not reach: no
    // name of the view collides with them.
    for left in [
        "dt=2026-01-01/part-00000000.parquet",
        "dt=2026-01-01/compacted-0123456789abcdef0123456789abcdef.parquet",
    ] {
        let mut store = store();
        let name = format!("{PREFIX}/data/{CONN}/items/{left}");
        ObjectPort::put(&mut store, &name, b"old".to_vec(), T).unwrap();
        let objects = vec![stage(&mut store, "r1", 0, Some("2026-12-23"))];
        commit(&mut store, "r1", objects, false);
        assert_eq!(publish(&mut store), Err(NAME_TAKEN), "{left}");
        // Nothing is copied, nothing is deleted and no record is written.
        assert_eq!(names(&store), [format!("{CONN}/items/{left}")]);
        let record = CommitControlPort::read(&mut store, &state_path(CONN, "items"), T).unwrap();
        assert!(record.is_none(), "{left}");
        // Once a person moves the file away, the whole view is published.
        let moved = store
            .client()
            .fake()
            .output
            .remove(&format!("{BUCKET}/{name}"));
        assert!(moved.is_some());
        assert!(matches!(
            publish(&mut store),
            Ok(FlatPartsOutcome::Published { copied: 1, .. })
        ));
    }
}

#[test]
fn an_empty_part_left_behind_keeps_a_stream_with_no_record_out() {
    let empty_bytes = b"PAR1empty".to_vec();
    let streams = empty_streams(false, &empty_bytes);
    let mut store = store();
    commit(&mut store, "r1", Vec::new(), true);
    ObjectPort::put(
        &mut store,
        &format!("{PREFIX}/data/{CONN}/items/part-00000000.parquet"),
        empty_bytes.clone(),
        T,
    )
    .unwrap();
    assert_eq!(publish_with(&mut store, &streams), Err(NAME_TAKEN));
    let record = CommitControlPort::read(&mut store, &state_path(CONN, "items"), T).unwrap();
    assert!(record.is_none());
}

#[test]
fn a_first_publication_beside_a_persons_files_goes_through() {
    let mut store = store();
    let theirs = [
        ".owner.json",
        "notes.csv",
        "dt=2026-12-23/report.parquet",
        "archive/part-00000000.parquet",
    ];
    for name in theirs {
        let name = format!("{PREFIX}/data/{CONN}/items/{name}");
        ObjectPort::put(&mut store, &name, b"mine".to_vec(), T).unwrap();
    }
    let objects = vec![stage(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", objects, false);
    assert!(matches!(
        publish(&mut store),
        Ok(FlatPartsOutcome::Published { copied: 1, .. })
    ));
    assert_eq!(names(&store).len(), theirs.len() + 1);
}

#[test]
fn a_record_with_a_higher_number_does_not_keep_a_publisher_out() {
    let mut store = store();
    let objects = vec![stage(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", objects, false);
    // A generation is no order: on S3 it is a digest, and an earlier pointer's may be higher.
    let mut record = FlatPartsState::empty(CONN, KEY);
    record.pointer_generation = u64::MAX;
    CommitControlPort::compare_and_swap(
        &mut store,
        &state_path(CONN, "items"),
        None,
        serde_json::to_vec(&record).unwrap(),
        T,
    )
    .unwrap();
    assert!(matches!(
        publish(&mut store),
        Ok(FlatPartsOutcome::Published { copied: 1, .. })
    ));
    assert_eq!(raw(&store).len(), 1);
}

#[test]
fn prune_removes_names_outside_the_current_list_and_leaves_foreign_objects() {
    let mut store = store();
    published_under_raw(&mut store);
    let objects = vec![stage(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", objects, false);
    publish(&mut store).unwrap();
    for name in ["part-00000007.parquet", "notes.txt"] {
        ObjectPort::put(
            &mut store,
            &format!("{PREFIX}/raw/{CONN}/items/{name}"),
            b"x".to_vec(),
            T,
        )
        .unwrap();
    }
    let streams = streams();
    let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
    assert_eq!(
        prune_flat_parts(&mut store, &mut data, target(&streams), &streams[0], T),
        Ok(1)
    );
    assert_eq!(
        names(&store),
        ["conn/items/notes.txt", "conn/items/part-00000000.parquet"]
    );
}

/// The data store of a publication or a prune that runs a hook at one point of its calls: after the
/// first copy it applies, or before it lists. The hook stands for the other process working on the
/// same bucket at that moment.
struct Beside<'a> {
    inner: GcsObjectStore<Shared>,
    after_first_copy: Option<Box<dyn FnOnce() + 'a>>,
    before_first_list: Option<Box<dyn FnOnce() + 'a>>,
    after_first_list: Option<Box<dyn FnOnce() + 'a>>,
}

impl<'a> Beside<'a> {
    fn new(store: &Store) -> Self {
        Self {
            inner: GcsObjectStore::new(BUCKET.to_owned(), store.client().clone()),
            after_first_copy: None,
            before_first_list: None,
            after_first_list: None,
        }
    }
}

impl PublishedObjectPort for Beside<'_> {
    fn copy_create_only(
        &mut self,
        source: &ObjectRef,
        name: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        let copied = self.inner.copy_create_only(source, name, timeout)?;
        if let Some(hook) = self.after_first_copy.take() {
            hook();
        }
        Ok(copied)
    }

    fn holds_exactly(
        &mut self,
        name: &str,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.inner.holds_exactly(name, bytes, sha256, timeout)
    }

    fn list_published(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        if let Some(hook) = self.before_first_list.take() {
            hook();
        }
        let listed = self.inner.list_published(prefix, max_objects, timeout)?;
        if let Some(hook) = self.after_first_list.take() {
            hook();
        }
        Ok(listed)
    }

    fn delete_published(
        &mut self,
        name: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.inner.delete_published(name, generation, timeout)
    }
}

/// Another handle on the bucket of `store`, as another process opens it.
fn handle(store: &Store) -> Store {
    GcsObjectStore::new(BUCKET.to_owned(), store.client().clone())
}

/// Prune with the record and the listing of `store`, as `clyote ops flat-parts --prune` runs it.
fn prune_beside(store: &Store) -> Result<u64, CommitError> {
    let streams = streams();
    let mut control = handle(store);
    let mut data = Beside::new(store);
    prune_flat_parts(&mut control, &mut data, target(&streams), &streams[0], T)
}

/// A prune that runs while an append is being published deleted the
/// part the append had copied and not yet recorded as verified. The numbers of the new positions are
/// recorded before the first copy, so the prune finds them in the record and keeps them.
#[test]
fn a_prune_beside_an_append_keeps_the_part_that_append_has_copied() {
    let mut store = store();
    let first = vec![stage(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", first, false);
    publish(&mut store).unwrap();
    let second = vec![stage(&mut store, "r2", 0, None)];
    commit(&mut store, "r2", second, false);

    let pruned = std::cell::Cell::new(None);
    let streams = streams();
    let beside = handle(&store);
    let mut data = Beside::new(&store);
    data.after_first_copy = Some(Box::new(|| pruned.set(Some(prune_beside(&beside)))));
    let outcome = publish_flat_parts(&mut store, &mut data, target(&streams), T).unwrap();

    assert_eq!(
        pruned.get(),
        Some(Ok(0)),
        "the prune found nothing outside the list"
    );
    assert!(outcome[0].outcome.is_ok(), "{:?}", outcome[0].outcome);
    assert_eq!(
        names(&store),
        [
            "conn/items/part-00000000.parquet",
            "conn/items/part-00000001.parquet"
        ]
    );
}

/// A publication of a later run finishes before the prune lists. The record is read after the
/// listing, so what the listing holds of that publication is in it. (The interleavings after the
/// listing are the next tests.)
#[test]
fn a_prune_that_lists_after_a_publication_finished_keeps_its_part() {
    let mut store = store();
    let first = vec![stage(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", first, false);
    publish(&mut store).unwrap();
    let second = vec![stage(&mut store, "r2", 0, None)];
    commit(&mut store, "r2", second, false);

    let streams = streams();
    let mut control = handle(&store);
    let mut other = handle(&store);
    let mut data = Beside::new(&store);
    data.before_first_list = Some(Box::new(|| {
        publish(&mut other).unwrap();
    }));
    let pruned = prune_flat_parts(&mut control, &mut data, target(&streams), &streams[0], T);

    assert_eq!(pruned, Ok(0));
    assert_eq!(
        names(&store),
        [
            "conn/items/part-00000000.parquet",
            "conn/items/part-00000001.parquet"
        ]
    );
}

/// The stream is pending for `run`: its record is incomplete or from another run, as an idle run
/// asks.
fn pending_for(store: &mut Store, run: &str) -> bool {
    let streams = streams();
    flat_parts_pending(store, target(&streams), Some(run), T)
}

/// Review findings 2 and 4: a copy a deadline cut that the store carried out after the replacement
/// of its list had settled leaves a name below the new list's first number, with no listing left to
/// meet it. The replacement records the numbers the cut publication had reserved; the next
/// publication, idle or not, probes those names, deletes what it finds with the generation it
/// probed, keeps the list's names, a compacted file and a foreign object, and the stream is pending
/// until then.
#[test]
fn a_late_copy_after_a_settled_replacement_is_swept_by_the_next_publication() {
    let mut store = store();
    let one = vec![stage(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", one, true);
    assert!(
        publish_cut(&mut store, 1).is_err(),
        "the copy of list 1 is cut"
    );
    let two = vec![stage(&mut store, "r2", 0, None)];
    commit(&mut store, "r2", two, true);
    publish(&mut store).unwrap();
    assert_eq!(names(&store), ["conn/items/part-00000001.parquet"]);
    assert!(
        pending_for(&mut store, "r2"),
        "the numbers list 1 reserved are still to be probed"
    );

    // The cut copy reaches the store after the replacement settled.
    let prefix = format!("{PREFIX}/data/{CONN}/items/");
    let compacted =
        crate::flat_parts::compaction::compacted_name(&prefix, "2026-11-13", &"ab".repeat(32));
    for name in [
        format!("{prefix}part-00000000.parquet"),
        format!("{prefix}notes.txt"),
        compacted.clone(),
    ] {
        ObjectPort::put(&mut store, &name, b"late".to_vec(), T).unwrap();
    }

    assert!(matches!(
        publish(&mut store),
        Ok(FlatPartsOutcome::Published { retired: 1, .. })
    ));

    let mut expected = vec![
        "conn/items/dt=2026-11-13/".to_owned() + compacted.rsplit('/').next().unwrap(),
        "conn/items/notes.txt".to_owned(),
        "conn/items/part-00000001.parquet".to_owned(),
    ];
    expected.sort();
    assert_eq!(
        names(&store),
        expected,
        "the late copy is gone, nothing else"
    );
    assert!(
        !pending_for(&mut store, "r2"),
        "the stream is complete again"
    );
    assert_eq!(publish(&mut store), Ok(FlatPartsOutcome::AlreadyPublished));
}

/// Review findings 1 and 11: a publication runs between the prune's listing and its read of the
/// record. An append that finishes there is in the record the prune reads, and the part it added is
/// not in the listing, so nothing is deleted.
#[test]
fn an_append_that_finishes_between_the_prune_listing_and_its_record_read_loses_nothing() {
    let mut store = store();
    let first = vec![stage(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", first, false);
    publish(&mut store).unwrap();
    let second = vec![stage(&mut store, "r2", 0, None)];
    commit(&mut store, "r2", second, false);

    let streams = streams();
    let mut control = handle(&store);
    let mut other = handle(&store);
    let mut data = Beside::new(&store);
    data.after_first_list = Some(Box::new(|| {
        publish(&mut other).unwrap();
    }));
    let pruned =
        prune_flat_parts_counted(&mut control, &mut data, target(&streams), &streams[0], T)
            .unwrap();

    assert_eq!(pruned.deleted, 0);
    assert_eq!(
        names(&store),
        [
            "conn/items/part-00000000.parquet",
            "conn/items/part-00000001.parquet"
        ]
    );
}

/// Review findings 1 and 11: a replacement reserves its range between the prune's listing and its
/// read of the record, and stops before it copies anything. The record is incomplete, so the prune
/// deletes nothing and reports the publication as pending: the list the raw readers see is the last
/// complete one.
#[test]
fn a_replacement_that_reserves_between_the_prune_listing_and_its_record_read_deletes_nothing() {
    let mut store = store();
    let first = vec![stage(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", first, true);
    publish(&mut store).unwrap();
    let second = vec![stage(&mut store, "r2", 0, None)];
    commit(&mut store, "r2", second, true);

    let streams = streams();
    let mut control = handle(&store);
    let mut other = handle(&store);
    let mut data = Beside::new(&store);
    data.after_first_list = Some(Box::new(|| {
        assert!(
            publish_cut(&mut other, 1).is_err(),
            "the replacement stops at its copy"
        );
    }));
    let pruned =
        prune_flat_parts_counted(&mut control, &mut data, target(&streams), &streams[0], T)
            .unwrap();

    assert!(pruned.publication_pending);
    assert_eq!(pruned.deleted, 0);
    assert_eq!(names(&store), ["conn/items/part-00000000.parquet"]);
}

/// Without a race: a prune after a replacement that reserved its range and
/// stopped deletes nothing; once the publication is finished, the same prune finds nothing left,
/// and a stream with no record at all is left alone.
#[test]
fn prune_never_acts_on_an_absent_or_incomplete_record() {
    let mut store = store();
    let streams = streams();
    let raw = format!("{PREFIX}/raw/{CONN}/items/part-00000003.parquet");
    ObjectPort::put(&mut store, &raw, b"x".to_vec(), T).unwrap();
    let mut data = handle(&store);
    let pruned =
        prune_flat_parts_counted(&mut store, &mut data, target(&streams), &streams[0], T).unwrap();
    assert!(pruned.publication_pending, "no record, no list to keep");
    assert_eq!(names(&store), ["conn/items/part-00000003.parquet"]);

    let mut store = self::store();
    let first = vec![stage(&mut store, "r1", 0, None)];
    commit(&mut store, "r1", first, true);
    publish(&mut store).unwrap();
    let second = vec![stage(&mut store, "r2", 0, None)];
    commit(&mut store, "r2", second, true);
    assert!(publish_cut(&mut store, 1).is_err());
    let mut data = handle(&store);
    let pruned =
        prune_flat_parts_counted(&mut store, &mut data, target(&streams), &streams[0], T).unwrap();
    assert!(pruned.publication_pending);
    assert_eq!(names(&store), ["conn/items/part-00000000.parquet"]);

    publish(&mut store).unwrap();
    assert_eq!(names(&store), ["conn/items/part-00000001.parquet"]);
}

/// An interrupted append is verified without any listing of the stream, so a
/// stream too large to list is not kept pending by cleanup. The publication runs over a store that
/// refuses every listing.
#[test]
fn an_interrupted_append_is_verified_without_listing_the_stream() {
    let mut store = store();
    let one = vec![
        stage(&mut store, "r1", 0, None),
        stage(&mut store, "r1", 1, None),
    ];
    commit(&mut store, "r1", one, false);
    assert!(
        publish_cut(&mut store, 2).is_err(),
        "the second copy is cut"
    );
    let streams = streams();
    let mut data = Unlisted {
        inner: &mut handle(&store),
    };
    let outcome = publish_flat_parts(&mut store, &mut data, target(&streams), T).unwrap();
    assert_eq!(
        outcome[0].outcome,
        Ok(FlatPartsOutcome::Published {
            copied: 1,
            reused: 1,
            retired: 0
        })
    );
    assert!(!pending_for(&mut store, "r1"));
}

fn published_sequence(prefix: &str, name: &str) -> Option<u64> {
    published_name(prefix, name).map(|name| name.number)
}

#[test]
fn names_parse_back_to_their_sequence_and_refuse_other_shapes() {
    let prefix = raw_stream_prefix("pre/", "conn", "items");
    assert_eq!(prefix, "pre/raw/conn/items/");
    assert_eq!(raw_stream_prefix("", "conn", "a.b"), "raw/conn/a.b/");
    assert_eq!(
        raw_stream_dir(Some("sales"), "orders v2"),
        "sales.orders%20v2"
    );
    let staged =
        "pre/_clyote/staging/conn/r/a/stream=items/partition_date=2026-11-20/part-00003.avro";
    let name = part_name(&prefix, staged, "20261227T130050Z-1d290a32", 12).unwrap();
    assert_eq!(
        name,
        "pre/raw/conn/items/dt=2026-11-20/20261227T130050Z-1d290a32-0012.avro"
    );
    assert_eq!(published_sequence(&prefix, &name), Some(12));
    assert_eq!(
        published_sequence(&prefix, "pre/raw/conn/items/part-123456789.parquet"),
        Some(123_456_789)
    );
    // A compacted file is named by the compaction record, not by number, and neither is a file
    // with another writer's name.
    for other in [
        "pre/raw/conn/items/dt=2026-11-19/part-00000003-00000040.parquet",
        "pre/raw/conn/items/dt=2026-11-19/compacted-0123456789abcdef0123456789abcdef.parquet",
        "pre/raw/conn/items/dt=2026-11-19/backfill-part-00000001.parquet",
        "pre/raw/conn/items/part-3f9a2c1d-00000002.parquet",
        "pre/raw/conn/items/part-00000009-00000002.parquet",
        "pre/raw/conn/items/part-1.parquet",
        "pre/raw/conn/items/20261227T130050Z-1d290a32-1.parquet",
        "pre/raw/conn/items/2026-12-27-1d290a32-0001.parquet",
        "pre/raw/conn/items/part-00000001.json",
        "pre/raw/conn/items/x/part-00000001.parquet",
        "pre/raw/conn/other/part-00000001.parquet",
    ] {
        assert_eq!(published_sequence(&prefix, other), None, "{other}");
    }
    for refused in [
        "pre/_clyote/staging/conn/r/a/stream=items/part-00000.json",
        "pre/_clyote/staging/conn/r/a/stream=items/partition_date=26-11-20/part-00000.avro",
    ] {
        assert_eq!(
            part_name(&prefix, refused, "r", 0),
            Err(CommitError::InvalidPointer)
        );
    }
}

#[test]
fn the_tables_are_published_unless_iceberg_holds_them() {
    crate::register_gcs().unwrap();
    let base = json!({"type":"gcs","bucket":"example-bucket","format":"parquet","write_mode":"append","schema":{"type":"object"}});
    assert!(declares_flat_parts(&base));
    let mut table = base.clone();
    table["table"] = json!("iceberg");
    assert!(!declares_flat_parts(&table));
    table["layout"] = json!("staging");
    assert!(!declares_flat_parts(&table));
    assert!(validate_layout(&base).is_empty());
    let codes = |document: &Value| {
        validate_layout(document)
            .iter()
            .map(|error| error.code)
            .collect::<Vec<_>>()
    };
    let mut flat = base.clone();
    flat["layout"] = json!("flat_parts");
    assert!(declares_flat_parts(&flat));
    assert!(codes(&flat).is_empty());
    let mut staging = base.clone();
    staging["layout"] = json!("staging");
    assert!(declares_flat_parts(&staging));
    assert!(codes(&staging).is_empty());
    for value in [json!("flat"), json!(true), json!(null)] {
        let mut wrong = base.clone();
        wrong["layout"] = value;
        assert_eq!(codes(&wrong), ["CLY-DESTINATION-LAYOUT-INVALID"]);
    }
    let mut iceberg = flat.clone();
    iceberg["table"] = json!("iceberg");
    assert_eq!(codes(&iceberg), ["CLY-DESTINATION-LAYOUT-WITH-ICEBERG"]);
    for prefix in ["_clyote", "_clyote/x"] {
        let mut reserved = base.clone();
        reserved["prefix"] = json!(prefix);
        assert_eq!(codes(&reserved), ["CLY-DESTINATION-PREFIX-RESERVED"]);
    }
    // The hidden area's directories are inside it; naming a prefix after one cannot collide.
    for prefix in [
        "pipelines/x",
        "commits",
        "control",
        "config",
        "staging",
        "enrich",
    ] {
        let mut accepted = base.clone();
        accepted["prefix"] = json!(prefix);
        assert!(codes(&accepted).is_empty(), "{prefix}");
    }
    assert!(!declares_empty_part(&flat));
    let mut empty_flat = flat.clone();
    empty_flat["empty_part"] = json!(true);
    assert!(declares_empty_part(&empty_flat));
    assert!(codes(&empty_flat).is_empty());
    let mut empty_false = base.clone();
    empty_false["empty_part"] = json!(false);
    assert!(!declares_empty_part(&empty_false));
    assert!(codes(&empty_false).is_empty());
    for invalid in [
        json!({"type":"gcs","bucket":"example-bucket","format":"parquet","write_mode":"append","schema":{"type":"object"},"table":"iceberg","empty_part":true}),
        json!({"type":"gcs","bucket":"example-bucket","format":"avro","write_mode":"append","schema":{"type":"object"},"layout":"flat_parts","empty_part":true}),
        json!({"type":"gcs","bucket":"example-bucket","format":"csv","write_mode":"append","schema":{"type":"object"},"layout":"flat_parts","empty_part":true}),
        json!({"type":"gcs","bucket":"example-bucket","format":"orc","write_mode":"append","schema":{"type":"object"},"layout":"flat_parts","empty_part":true}),
        json!({"type":"gcs","bucket":"example-bucket","format":"parquet","write_mode":"append","schema":{"type":"object"},"layout":"flat_parts","empty_part":"yes"}),
    ] {
        assert_eq!(
            codes(&invalid),
            ["CLY-DESTINATION-EMPTY-PART-INVALID"],
            "{invalid}"
        );
    }
}

struct NoMerge;

impl crate::flat_parts::compaction::DayMerge for NoMerge {
    fn merge(&mut self, inputs: &[Vec<u8>]) -> Result<(Vec<u8>, u64), &'static str> {
        Ok((inputs.join(&b'|'), 0))
    }

    fn rows(&mut self, _file: &[u8]) -> Result<u64, &'static str> {
        Ok(0)
    }
}

fn empty_streams(partitioned: bool, bytes: &[u8]) -> Vec<FlatStream> {
    vec![FlatStream {
        key: KEY.to_owned(),
        dir: raw_stream_dir(None, "items"),
        empty_part: Some(EmptyPart {
            partitioned,
            bytes: bytes.to_vec(),
        }),
        home: None,
    }]
}

fn publish_with(
    store: &mut Store,
    streams: &[FlatStream],
) -> Result<FlatPartsOutcome, &'static str> {
    let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
    let mut published = publish_flat_parts(store, &mut data, target(streams), T).unwrap();
    assert_eq!(published.len(), 1);
    published.remove(0).outcome
}

#[test]
fn empty_part_publishes_only_when_committed_and_handles_retire_prune_and_name_taken() {
    let empty_bytes = b"PAR1empty".to_vec();
    let streams = empty_streams(false, &empty_bytes);

    // Uncommitted stream (other stream committed, this one absent from pointer): nothing published.
    let mut store_a = store();
    let other_ref = stage(&mut store_a, "r0", 0, None);
    commit_as(
        &mut store_a,
        CONN,
        "[null,\"other\"]",
        "r0",
        vec![other_ref],
        true,
    );
    assert_eq!(
        publish_with(&mut store_a, &streams),
        Ok(FlatPartsOutcome::Published {
            copied: 0,
            reused: 0,
            retired: 0
        })
    );
    assert!(raw(&store_a).is_empty());

    // Committed empty view publishes one zero-row part; re-run is idempotent.
    commit(&mut store_a, "r1", Vec::new(), true);
    assert_eq!(
        publish_with(&mut store_a, &streams),
        Ok(FlatPartsOutcome::Published {
            copied: 1,
            reused: 0,
            retired: 0
        })
    );
    assert_eq!(
        raw(&store_a),
        vec![(
            "conn/items/part-00000000.parquet".to_owned(),
            empty_bytes.clone()
        )]
    );
    assert_eq!(
        publish_with(&mut store_a, &streams),
        Ok(FlatPartsOutcome::AlreadyPublished)
    );

    // Prune keeps the active empty part and leaves a file it never named.
    let other = format!("{PREFIX}/data/{CONN}/items/part-00000007.parquet");
    ObjectPort::put(&mut store_a, &other, b"other".to_vec(), T).unwrap();
    let mut data = GcsObjectStore::new(BUCKET.to_owned(), store_a.client().clone());
    assert_eq!(
        prune_flat_parts(&mut store_a, &mut data, target(&streams), &streams[0], T),
        Ok(0)
    );
    let generation = data
        .list_published(&other, 1, T)
        .unwrap()
        .remove(0)
        .generation;
    assert!(data.delete_published(&other, generation, T).unwrap());
    assert_eq!(names(&store_a), ["conn/items/part-00000000.parquet"]);

    // Subsequent rows (even append) retire the empty part and move the sequence forward.
    let real = vec![stage(&mut store_a, "r2", 0, None)];
    commit(&mut store_a, "r2", real, false);
    assert_eq!(
        publish_with(&mut store_a, &streams),
        Ok(FlatPartsOutcome::Published {
            copied: 1,
            reused: 0,
            retired: 1
        })
    );
    assert_eq!(
        raw(&store_a),
        vec![(
            "conn/items/part-00000001.parquet".to_owned(),
            b"r2-0".to_vec()
        )]
    );

    // Subsequent empty overwrite replaces the real part with a new empty part.
    commit(&mut store_a, "r3", Vec::new(), true);
    assert_eq!(
        publish_with(&mut store_a, &streams),
        Ok(FlatPartsOutcome::Published {
            copied: 1,
            reused: 0,
            retired: 1
        })
    );
    assert_eq!(
        raw(&store_a),
        vec![(
            "conn/items/part-00000002.parquet".to_owned(),
            empty_bytes.clone()
        )]
    );

    // Foreign object at the empty part name is never overwritten.
    let mut taken_store = store();
    commit(&mut taken_store, "r1", Vec::new(), true);
    ObjectPort::put(
        &mut taken_store,
        &format!("{PREFIX}/data/{CONN}/items/part-00000000.parquet"),
        b"foreign".to_vec(),
        T,
    )
    .unwrap();
    assert_eq!(publish_with(&mut taken_store, &streams), Err(NAME_TAKEN));
    assert_eq!(raw(&taken_store)[0].1, b"foreign");
}

#[test]
fn partitioned_empty_part_publishes_under_epoch_day_and_compaction_keeps_it() {
    let empty_bytes = b"PAR1empty".to_vec();
    let streams = empty_streams(true, &empty_bytes);
    let mut store_a = store();
    commit(&mut store_a, "r1", Vec::new(), true);
    assert_eq!(
        publish_with(&mut store_a, &streams),
        Ok(FlatPartsOutcome::Published {
            copied: 1,
            reused: 0,
            retired: 0
        })
    );
    assert_eq!(
        names(&store_a),
        ["conn/items/dt=1970-01-01/part-00000000.parquet"]
    );
    let mut data = GcsObjectStore::new(BUCKET.to_owned(), store_a.client().clone());
    let compacted = crate::flat_parts::compaction::compact_closed_days(
        &mut store_a,
        &mut data,
        target(&streams),
        &streams[0],
        crate::flat_parts::compaction::CompactionLimits {
            closed_before: "2026-11-20",
            max_day_bytes: 1 << 20,
            timeout: T,
        },
        &mut NoMerge,
    )
    .unwrap();
    assert!(compacted.is_empty());
    assert_eq!(
        names(&store_a),
        ["conn/items/dt=1970-01-01/part-00000000.parquet"]
    );
}

// Where a stream is published: data/ for a new one, raw/ for one already published there.

/// Every object under the destination prefix that is not the hidden area's, by its key.
fn published_keys(store: &Store) -> Vec<String> {
    let under = format!("{BUCKET}/{PREFIX}/");
    let mut keys = store
        .client()
        .fake()
        .output
        .keys()
        .filter_map(|key| key.strip_prefix(&under))
        .filter(|key| !key.starts_with("_clyote/"))
        .map(by_number)
        .collect::<Vec<_>>();
    keys.sort();
    keys
}

fn record(store: &mut Store, dir: &str) -> Value {
    let stored = CommitControlPort::read(store, &state_path(CONN, dir), T)
        .unwrap()
        .unwrap();
    serde_json::from_slice(&stored.bytes).unwrap()
}

fn committed_once(store: &mut Store) {
    let objects = vec![stage(store, "r1", 0, None)];
    commit(store, "r1", objects, false);
}

#[test]
fn a_new_stream_is_published_under_data_and_its_record_says_so() {
    let mut store = store();
    committed_once(&mut store);
    publish(&mut store).unwrap();
    assert_eq!(
        published_keys(&store),
        ["data/conn/items/part-00000000.parquet"]
    );
    let record = record(&mut store, "items");
    assert_eq!(record["area"], "data");
    assert_eq!(record["schema_version"], 5);
    assert_eq!(publish(&mut store), Ok(FlatPartsOutcome::AlreadyPublished));
}

#[test]
fn a_record_without_an_area_is_published_under_raw_and_stays_there() {
    let mut store = store();
    published_under_raw(&mut store);
    committed_once(&mut store);
    publish(&mut store).unwrap();
    assert_eq!(
        published_keys(&store),
        ["raw/conn/items/part-00000000.parquet"]
    );
    let record = record(&mut store, "items");
    assert_eq!(record.get("area"), None);
    assert_eq!(record["schema_version"], 4);
}

#[test]
fn files_under_raw_keep_a_pipeline_there_and_its_landed_files_alone_do_not() {
    for (present, published) in [
        ("raw/conn/items/part-00000000.parquet", "raw/conn/orders/"),
        ("raw/conn/other/notes.txt", "raw/conn/orders/"),
        ("raw/conn/_files/items/memo.opus", "data/conn/orders/"),
        (
            "raw/another/items/part-00000000.parquet",
            "data/conn/orders/",
        ),
    ] {
        let mut store = store();
        ObjectPort::put(&mut store, &format!("{PREFIX}/{present}"), b"x".to_vec(), T).unwrap();
        let orders = "[null,\"orders\"]";
        let objects = vec![stage(&mut store, "r1", 0, None)];
        commit_as(&mut store, CONN, orders, "r1", objects, false);
        let streams = vec![FlatStream {
            key: orders.to_owned(),
            dir: "orders".to_owned(),
            empty_part: None,
            home: None,
        }];
        let mut data = handle(&store);
        publish_flat_parts(&mut store, &mut data, target(&streams), T).unwrap()[0]
            .outcome
            .clone()
            .unwrap();
        assert!(
            published_keys(&store).contains(&format!("{published}part-00000000.parquet")),
            "{present}: {:?}",
            published_keys(&store)
        );
    }
}

#[test]
fn a_stream_added_to_a_pipeline_under_raw_joins_it() {
    let mut store = store();
    published_under_raw(&mut store);
    committed_once(&mut store);
    let orders = "[null,\"orders\"]";
    let objects = vec![stage(&mut store, "r2", 0, None)];
    commit_as(&mut store, CONN, orders, "r2", objects, false);
    let mut both = streams();
    both.push(FlatStream {
        key: orders.to_owned(),
        dir: "orders".to_owned(),
        empty_part: None,
        home: None,
    });
    let mut data = handle(&store);
    for publication in publish_flat_parts(&mut store, &mut data, target(&both), T).unwrap() {
        publication.outcome.unwrap();
    }
    assert_eq!(
        published_keys(&store),
        [
            "raw/conn/items/part-00000000.parquet",
            "raw/conn/orders/part-00000000.parquet",
        ]
    );
}

#[test]
fn a_prune_under_data_leaves_a_number_the_record_never_handed_out() {
    let mut store = store();
    committed_once(&mut store);
    publish(&mut store).unwrap();
    let other = format!("{PREFIX}/data/{CONN}/items/part-00000007.parquet");
    ObjectPort::put(&mut store, &other, b"other".to_vec(), T).unwrap();
    let streams = streams();
    let mut data = handle(&store);
    assert_eq!(
        prune_flat_parts(&mut store, &mut data, target(&streams), &streams[0], T),
        Ok(0)
    );
    assert_eq!(
        published_keys(&store),
        [
            "data/conn/items/part-00000000.parquet",
            "data/conn/items/part-00000007.parquet",
        ]
    );
}

#[test]
fn each_name_is_one_folder_under_data_and_as_it_is_under_raw() {
    assert_eq!(
        published_prefix("pre/", Area::Data, "conn", "a.b"),
        "pre/data/conn/a.b/"
    );
    assert_eq!(
        published_prefix("", Area::Data, "..", "a/b"),
        "data/~2E~2E/a~2Fb/"
    );
    assert_eq!(
        published_prefix("", Area::Raw, "conn", "con"),
        "raw/conn/con/"
    );
    assert_eq!(
        published_prefix("", Area::Data, "conn", "con"),
        "data/conn/~63on/"
    );
}

mod compaction_tests {
    use super::*;
    use crate::flat_parts::compaction::{
        CompactionError, CompactionLimits, DayCompaction, DayMerge, compact_closed_days,
        record_path,
    };

    /// A stand-in merge: a file holds one row per `|`-separated piece, and the merge joins its inputs.
    /// `lie` makes it report one row too many, as a broken merge would.
    #[derive(Default)]
    struct Join {
        lie: bool,
    }

    fn pieces(file: &[u8]) -> u64 {
        file.split(|byte| *byte == b'|').count() as u64
    }

    impl DayMerge for Join {
        fn merge(&mut self, inputs: &[Vec<u8>]) -> Result<(Vec<u8>, u64), &'static str> {
            let rows: u64 = inputs.iter().map(|input| pieces(input)).sum();
            Ok((inputs.join(&b'|'), rows + u64::from(self.lie)))
        }

        fn rows(&mut self, file: &[u8]) -> Result<u64, &'static str> {
            Ok(pieces(file))
        }
    }

    type Data = GcsObjectStore<Shared>;

    /// A data port a crash or a failed check cuts short: deletions stop after `deletes` succeed,
    /// the write of the merged file can fail, and the check of a stored file can report a mismatch.
    struct Crash<'a> {
        inner: &'a mut Data,
        deletes: Option<usize>,
        fail_put: bool,
        unverified: bool,
    }

    impl<'a> Crash<'a> {
        fn after_deletes(inner: &'a mut Data, deletes: usize) -> Self {
            Self {
                inner,
                deletes: Some(deletes),
                fail_put: false,
                unverified: false,
            }
        }
    }

    impl PublishedObjectPort for Crash<'_> {
        fn copy_create_only(
            &mut self,
            source: &ObjectRef,
            name: &str,
            timeout: Duration,
        ) -> Result<Option<u64>, CommitError> {
            self.inner.copy_create_only(source, name, timeout)
        }

        fn holds_exactly(
            &mut self,
            name: &str,
            bytes: u64,
            sha256: &str,
            timeout: Duration,
        ) -> Result<bool, CommitError> {
            if self.unverified {
                return Ok(false);
            }
            self.inner.holds_exactly(name, bytes, sha256, timeout)
        }

        fn list_published(
            &mut self,
            prefix: &str,
            max_objects: usize,
            timeout: Duration,
        ) -> Result<Vec<StagedListing>, CommitError> {
            self.inner.list_published(prefix, max_objects, timeout)
        }

        fn delete_published(
            &mut self,
            name: &str,
            generation: u64,
            timeout: Duration,
        ) -> Result<bool, CommitError> {
            if let Some(left) = self.deletes.as_mut() {
                if *left == 0 {
                    return Err(CommitError::StoreFailure);
                }
                *left -= 1;
            }
            self.inner.delete_published(name, generation, timeout)
        }

        fn read_published(
            &mut self,
            name: &str,
            generation: u64,
            max_bytes: usize,
            timeout: Duration,
        ) -> Result<Option<Vec<u8>>, CommitError> {
            self.inner
                .read_published(name, generation, max_bytes, timeout)
        }

        fn put_create_only(
            &mut self,
            name: &str,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<u64, CommitError> {
            if self.fail_put {
                return Err(CommitError::StoreFailure);
            }
            self.inner.put_create_only(name, bytes, timeout)
        }
    }

    fn sha(bytes: &[u8]) -> String {
        clyote_core::digest::sha256_hex(bytes)
    }

    /// The compacted file of day `day` holding `bytes`, relative to `data/`.
    fn compacted(day: &str, bytes: &[u8]) -> String {
        format!(
            "{CONN}/items/dt={day}/compacted-{}.parquet",
            &sha(bytes)[..32]
        )
    }

    /// The same file's full object name.
    fn compacted_object(day: &str, bytes: &[u8]) -> String {
        format!("{PREFIX}/data/{}", compacted(day, bytes))
    }

    fn compact(
        store: &mut Store,
        closed_before: &str,
    ) -> Result<Vec<DayCompaction>, CompactionError> {
        let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
        compact_with(store, &mut data, closed_before, &mut Join::default())
    }

    fn compact_with<D: PublishedObjectPort + ?Sized>(
        store: &mut Store,
        data: &mut D,
        closed_before: &str,
        merge: &mut dyn DayMerge,
    ) -> Result<Vec<DayCompaction>, CompactionError> {
        let streams = streams();
        compact_closed_days(
            store,
            data,
            target(&streams),
            &streams[0],
            CompactionLimits {
                closed_before,
                max_day_bytes: 1 << 20,
                timeout: T,
            },
            merge,
        )
    }

    fn snapshot(store: &Store) -> (Vec<u8>, Vec<u8>) {
        let fake = store.client().fake();
        let pointer = fake.control[&format!("{BUCKET}/_clyote/control/{}", pointer_path(CONN))]
            .bytes
            .clone();
        let state = fake.control
            [&format!("{BUCKET}/_clyote/control/{}", state_path(CONN, "items"))]
            .bytes
            .clone();
        (pointer, state)
    }

    /// Two published parts of day `day` from run `run`, and the publication.
    fn two_parts(store: &mut Store, run: &str, day: &str) {
        let objects = vec![
            stage(store, run, 0, Some(day)),
            stage(store, run, 1, Some(day)),
        ];
        commit(store, run, objects, false);
        publish(store).unwrap();
    }

    #[test]
    fn a_closed_day_becomes_one_file_and_the_open_day_and_the_view_are_untouched() {
        let mut store = store();
        let objects = vec![
            stage(&mut store, "r1", 0, Some("2026-11-18")),
            stage(&mut store, "r1", 0, Some("2026-11-19")),
            stage(&mut store, "r1", 0, Some("2026-11-20")),
        ];
        commit(&mut store, "r1", objects, false);
        let later = vec![
            stage(&mut store, "r2", 0, Some("2026-11-18")),
            stage(&mut store, "r2", 0, Some("2026-11-20")),
        ];
        commit(&mut store, "r2", later, false);
        publish(&mut store).unwrap();
        let before = snapshot(&store);
        let done = compact(&mut store, "2026-11-20").unwrap();
        assert_eq!(
            done,
            [DayCompaction {
                day: "2026-11-18".into(),
                name: compacted_object("2026-11-18", b"r1-0|r2-0"),
                merged: 2,
                rows: 2,
                deleted: 2,
            }]
        );
        assert_eq!(
            raw(&store),
            vec![
                (compacted("2026-11-18", b"r1-0|r2-0"), b"r1-0|r2-0".to_vec()),
                (
                    "conn/items/dt=2026-11-19/part-00000000.parquet".to_owned(),
                    b"r1-0".to_vec()
                ),
                (
                    "conn/items/dt=2026-11-20/part-00000000.parquet".to_owned(),
                    b"r1-0".to_vec()
                ),
                (
                    "conn/items/dt=2026-11-20/part-00000001.parquet".to_owned(),
                    b"r2-0".to_vec()
                ),
            ]
        );
        // The pointer and the publication record are the same objects: a reader through the
        // pointer sees the same rows, and the collector has nothing new to consider.
        assert_eq!(snapshot(&store), before);
        // A re-run finds nothing to do and writes nothing.
        let after = names(&store);
        assert!(compact(&mut store, "2026-11-20").unwrap().is_empty());
        assert_eq!(names(&store), after);
        assert_eq!(publish(&mut store), Ok(FlatPartsOutcome::AlreadyPublished));
    }

    #[test]
    fn a_crash_after_the_output_is_finished_by_the_next_run_without_merging_a_source_twice() {
        let mut store = store();
        let objects = vec![
            stage(&mut store, "r1", 0, Some("2026-11-18")),
            stage(&mut store, "r1", 1, Some("2026-11-18")),
            stage(&mut store, "r1", 2, Some("2026-11-18")),
        ];
        commit(&mut store, "r1", objects, false);
        publish(&mut store).unwrap();
        let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
        // The process dies after the first source is deleted.
        let crashed = compact_with(
            &mut store,
            &mut Crash::after_deletes(&mut data, 1),
            "2026-11-19",
            &mut Join::default(),
        );
        assert_eq!(
            crashed,
            Err(CompactionError::Store(CommitError::StoreFailure))
        );
        assert_eq!(names(&store).len(), 3, "the output and two sources remain");
        // The next run deletes what is left of the sources and merges nothing again.
        assert!(compact(&mut store, "2026-11-19").unwrap().is_empty());
        assert_eq!(
            raw(&store),
            vec![(
                compacted("2026-11-18", b"r1-0|r1-1|r1-2"),
                b"r1-0|r1-1|r1-2".to_vec()
            )]
        );
    }

    #[test]
    fn a_crash_before_the_output_is_undone_and_the_next_run_merges_the_sources() {
        let mut store = store();
        two_parts(&mut store, "r1", "2026-11-18");
        let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
        let crashed = compact_with(
            &mut store,
            &mut Crash {
                inner: &mut data,
                deletes: None,
                fail_put: true,
                unverified: false,
            },
            "2026-11-19",
            &mut Join::default(),
        );
        assert_eq!(
            crashed,
            Err(CompactionError::Store(CommitError::StoreFailure))
        );
        assert_eq!(names(&store).len(), 2, "no output, both sources kept");
        let done = compact(&mut store, "2026-11-19").unwrap();
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].merged, 2);
        assert_eq!(names(&store), [compacted("2026-11-18", b"r1-0|r1-1")]);
    }

    #[test]
    fn a_refused_merge_deletes_nothing() {
        let mut store = store();
        two_parts(&mut store, "r1", "2026-11-18");
        let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
        let refused = compact_with(&mut store, &mut data, "2026-11-19", &mut Join { lie: true });
        assert_eq!(refused, Err(CompactionError::Verification("rows_mismatch")));
        assert_eq!(names(&store).len(), 2, "both sources kept, no output");
        let done = compact(&mut store, "2026-11-19").unwrap();
        assert_eq!(done.len(), 1);
    }

    #[test]
    fn an_output_that_does_not_read_back_is_removed_and_the_sources_are_kept() {
        let mut store = store();
        two_parts(&mut store, "r1", "2026-11-18");
        let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
        let refused = compact_with(
            &mut store,
            &mut Crash {
                inner: &mut data,
                deletes: None,
                fail_put: false,
                unverified: true,
            },
            "2026-11-19",
            &mut Join::default(),
        );
        assert_eq!(
            refused,
            Err(CompactionError::Verification("output_not_stored"))
        );
        assert_eq!(
            names(&store).len(),
            2,
            "the output is gone, the sources stay"
        );
        assert_eq!(compact(&mut store, "2026-11-19").unwrap().len(), 1);
    }

    #[test]
    fn every_parquet_file_of_a_closed_raw_day_is_merged_whatever_its_name() {
        let mut store = store();
        published_under_raw(&mut store);
        two_parts(&mut store, "r1", "2026-11-18");
        let raw_day = |day: &str, file: &str| format!("{PREFIX}/raw/{CONN}/items/dt={day}/{file}");
        for (object, bytes) in [
            (
                raw_day("2026-11-18", "backfill-part-00000001.parquet"),
                &b"backfill-1"[..],
            ),
            (
                raw_day("2026-11-18", "part-3f9a2c1d-00000002.parquet"),
                b"hashed-2",
            ),
            // Not Parquet, a deeper folder, and an open day: all left alone.
            (raw_day("2026-11-18", "part-00000009.avro"), b"avro-9"),
            (raw_day("2026-11-18", "nested/x.parquet"), b"nested-x"),
            (
                raw_day("2026-11-20", "backfill-part-00000001.parquet"),
                b"open-day",
            ),
        ] {
            ObjectPort::put(&mut store, &object, bytes.to_vec(), T).unwrap();
        }
        let merged = b"r1-0|r1-1|backfill-1|hashed-2";
        let done = compact(&mut store, "2026-11-19").unwrap();
        assert_eq!(
            done,
            [DayCompaction {
                day: "2026-11-18".into(),
                name: format!("{PREFIX}/raw/{}", compacted("2026-11-18", merged)),
                merged: 4,
                rows: 4,
                deleted: 4,
            }]
        );
        assert_eq!(
            names(&store),
            [
                compacted("2026-11-18", merged),
                "conn/items/dt=2026-11-18/nested/x.parquet".to_owned(),
                "conn/items/dt=2026-11-18/part-00000009.avro".to_owned(),
                "conn/items/dt=2026-11-20/backfill-part-00000001.parquet".to_owned(),
            ]
        );
    }

    #[test]
    fn a_closed_day_under_data_keeps_the_files_the_stream_did_not_write() {
        let mut store = store();
        two_parts(&mut store, "r1", "2026-11-18");
        let other = format!("{PREFIX}/data/{CONN}/items/dt=2026-11-18/notes.parquet");
        ObjectPort::put(&mut store, &other, b"mine".to_vec(), T).unwrap();
        let done = compact(&mut store, "2026-11-19").unwrap();
        assert_eq!(done[0].merged, 2);
        assert_eq!(
            names(&store),
            [
                compacted("2026-11-18", b"r1-0|r1-1"),
                "conn/items/dt=2026-11-18/notes.parquet".to_owned(),
            ]
        );
    }

    #[test]
    fn a_late_file_of_a_compacted_day_is_merged_with_its_output() {
        let mut store = store();
        two_parts(&mut store, "r1", "2026-11-18");
        compact(&mut store, "2026-11-19").unwrap();
        let late = vec![stage(&mut store, "r2", 0, Some("2026-11-18"))];
        commit(&mut store, "r2", late, false);
        publish(&mut store).unwrap();
        let done = compact(&mut store, "2026-11-19").unwrap();
        assert_eq!((done[0].merged, done[0].deleted), (2, 2));
        assert_eq!(
            raw(&store),
            vec![(
                compacted("2026-11-18", b"r1-0|r1-1|r2-0"),
                b"r1-0|r1-1|r2-0".to_vec()
            )]
        );
    }

    #[test]
    fn a_replaced_view_retires_its_compacted_files() {
        let mut store = store();
        two_parts(&mut store, "r1", "2026-11-18");
        compact(&mut store, "2026-11-19").unwrap();
        let replacement = vec![stage(&mut store, "r2", 0, Some("2026-11-19"))];
        commit(&mut store, "r2", replacement, true);
        assert_eq!(
            publish(&mut store),
            Ok(FlatPartsOutcome::Published {
                copied: 1,
                reused: 0,
                retired: 1
            })
        );
        assert_eq!(
            names(&store),
            ["conn/items/dt=2026-11-19/part-00000000.parquet"]
        );
    }

    #[test]
    fn a_replaced_view_retires_the_output_of_a_compaction_that_was_cut_short() {
        let mut store = store();
        two_parts(&mut store, "r1", "2026-11-18");
        let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
        // The output is written and recorded; the process dies before any source is deleted.
        let crashed = compact_with(
            &mut store,
            &mut Crash::after_deletes(&mut data, 0),
            "2026-11-19",
            &mut Join::default(),
        );
        assert_eq!(
            crashed,
            Err(CompactionError::Store(CommitError::StoreFailure))
        );
        assert_eq!(names(&store).len(), 3);
        let replacement = vec![stage(&mut store, "r2", 0, Some("2026-11-19"))];
        commit(&mut store, "r2", replacement, true);
        // Two sources by name, and the output by the record.
        assert_eq!(
            publish(&mut store),
            Ok(FlatPartsOutcome::Published {
                copied: 1,
                reused: 0,
                retired: 3
            })
        );
        assert_eq!(
            names(&store),
            ["conn/items/dt=2026-11-19/part-00000000.parquet"]
        );
    }

    #[test]
    fn a_late_part_of_a_compacted_day_takes_a_number_never_used_before() {
        let mut store = store();
        two_parts(&mut store, "r1", "2026-11-18");
        compact(&mut store, "2026-11-19").unwrap();
        let late = vec![stage(&mut store, "r2", 0, Some("2026-11-18"))];
        commit(&mut store, "r2", late, false);
        publish(&mut store).unwrap();
        assert_eq!(
            names(&store),
            [
                compacted("2026-11-18", b"r1-0|r1-1"),
                "conn/items/dt=2026-11-18/part-00000002.parquet".to_owned(),
            ]
        );
    }

    #[test]
    fn an_incomplete_publication_is_not_compacted() {
        let mut store = store();
        let objects = vec![
            stage(&mut store, "r1", 0, Some("2026-11-18")),
            stage(&mut store, "r1", 1, Some("2026-11-18")),
        ];
        commit(&mut store, "r1", objects, false);
        // Nothing published yet: nothing to compact.
        assert_eq!(compact(&mut store, "2026-11-19"), Ok(Vec::new()));
        publish(&mut store).unwrap();
        // A record whose copies are not all done refuses the compaction.
        let path = state_path(CONN, "items");
        let stored = CommitControlPort::read(&mut store, &path, T)
            .unwrap()
            .unwrap();
        let mut incomplete: FlatPartsState = serde_json::from_slice(&stored.bytes).unwrap();
        incomplete.verified = 1;
        CommitControlPort::compare_and_swap(
            &mut store,
            &path,
            Some(stored.generation),
            serde_json::to_vec(&incomplete).unwrap(),
            T,
        )
        .unwrap();
        assert_eq!(
            compact(&mut store, "2026-11-19"),
            Err(CompactionError::PublicationPending)
        );
        assert_eq!(names(&store).len(), 2);
        assert_eq!(
            record_path(CONN, "items"),
            "pipelines/conn/flat-parts-compaction/items.json"
        );
    }
}

/// A publication cut short: the copy after the `after`-th copy from now fails, as a crash would.
fn publish_cut(store: &mut Store, after: usize) -> Result<FlatPartsOutcome, &'static str> {
    let copies = store.client().fake().copy_calls;
    store.client().fake().fail_copy_on = Some(copies + after);
    let streams = streams();
    let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
    let mut published = publish_flat_parts(store, &mut data, target(&streams), T).unwrap();
    store.client().fake().fail_copy_on = None;
    published.remove(0).outcome
}

#[test]
fn a_new_part_starts_at_zero_and_the_next_one_in_its_folder_takes_one() {
    let mut store = store();
    let first = vec![
        stage(&mut store, "r1", 0, Some("2026-11-13")),
        stage(&mut store, "r1", 1, Some("2026-11-24")),
    ];
    commit(&mut store, "r1", first, false);
    publish(&mut store).unwrap();
    assert_eq!(
        names(&store),
        [
            "conn/items/dt=2026-11-13/part-00000000.parquet",
            "conn/items/dt=2026-11-24/part-00000000.parquet"
        ]
    );
    let second = vec![stage(&mut store, "r2", 0, Some("2026-11-13"))];
    commit(&mut store, "r2", second, false);
    publish(&mut store).unwrap();
    assert_eq!(
        raw(&store)[1],
        (
            "conn/items/dt=2026-11-13/part-00000001.parquet".to_owned(),
            b"r2-0".to_vec()
        )
    );
    assert_eq!(names(&store).len(), 3);
}

#[test]
fn a_replay_of_a_cut_publication_names_what_an_uncut_one_names() {
    let commits = |store: &mut Store| {
        let first = vec![
            stage(store, "r1", 0, Some("2026-11-13")),
            stage(store, "r1", 1, Some("2026-11-13")),
        ];
        commit(store, "r1", first, false);
        publish(store).unwrap();
        let second = vec![
            stage(store, "r2", 0, Some("2026-11-13")),
            stage(store, "r2", 1, Some("2026-11-24")),
            stage(store, "r2", 2, Some("2026-11-13")),
        ];
        commit(store, "r2", second, false);
    };
    let mut straight = store();
    commits(&mut straight);
    assert!(matches!(
        publish(&mut straight),
        Ok(FlatPartsOutcome::Published { copied: 3, .. })
    ));
    // The same commits, the second publication cut after its first copy and replayed.
    let mut replayed = store();
    commits(&mut replayed);
    let copies = replayed.client().fake().copy_calls;
    replayed.client().fake().fail_copy_on = Some(copies + 2);
    let streams = streams();
    let mut data = GcsObjectStore::new(BUCKET.to_owned(), replayed.client().clone());
    let cut = publish_flat_parts(&mut replayed, &mut data, target(&streams), T).unwrap();
    assert_eq!(cut[0].outcome, Err("storage_failed"));
    assert_eq!(
        names(&replayed),
        [
            "conn/items/dt=2026-11-13/part-00000000.parquet",
            "conn/items/dt=2026-11-13/part-00000001.parquet",
            "conn/items/dt=2026-11-13/part-00000002.parquet"
        ]
    );
    replayed.client().fake().fail_copy_on = None;
    assert_eq!(
        publish(&mut replayed),
        Ok(FlatPartsOutcome::Published {
            copied: 2,
            reused: 1,
            retired: 0
        })
    );
    assert_eq!(raw(&replayed), raw(&straight));
    assert_eq!(
        names(&straight),
        [
            "conn/items/dt=2026-11-13/part-00000000.parquet",
            "conn/items/dt=2026-11-13/part-00000001.parquet",
            "conn/items/dt=2026-11-13/part-00000002.parquet",
            "conn/items/dt=2026-11-13/part-00000003.parquet",
            "conn/items/dt=2026-11-24/part-00000000.parquet"
        ]
    );
}

#[test]
fn a_replaced_list_cut_short_replays_under_the_names_of_an_uncut_one() {
    let mut straight = store();
    let objects = (0..2)
        .map(|part| stage(&mut straight, "r1", part, Some("2026-11-13")))
        .collect();
    commit(&mut straight, "r1", objects, false);
    publish(&mut straight).unwrap();
    let replacement = vec![
        stage(&mut straight, "r2", 0, Some("2026-11-13")),
        stage(&mut straight, "r2", 1, Some("2026-11-24")),
    ];
    commit(&mut straight, "r2", replacement, true);
    assert_eq!(
        publish(&mut straight),
        Ok(FlatPartsOutcome::Published {
            copied: 2,
            reused: 0,
            retired: 2
        })
    );
    let mut replayed = store();
    let objects = (0..2)
        .map(|part| stage(&mut replayed, "r1", part, Some("2026-11-13")))
        .collect();
    commit(&mut replayed, "r1", objects, false);
    publish(&mut replayed).unwrap();
    let replacement = vec![
        stage(&mut replayed, "r2", 0, Some("2026-11-13")),
        stage(&mut replayed, "r2", 1, Some("2026-11-24")),
    ];
    commit(&mut replayed, "r2", replacement, true);
    // The first copy of the new list lands; the second is cut short.
    assert_eq!(publish_cut(&mut replayed, 2), Err("storage_failed"));
    assert_eq!(
        publish(&mut replayed),
        Ok(FlatPartsOutcome::Published {
            copied: 1,
            reused: 1,
            retired: 2
        })
    );
    assert_eq!(raw(&replayed), raw(&straight));
    assert_eq!(
        names(&straight),
        [
            "conn/items/dt=2026-11-13/part-00000002.parquet",
            "conn/items/dt=2026-11-24/part-00000000.parquet"
        ]
    );
}

#[test]
fn a_replaced_list_cut_short_and_appended_to_is_finished_under_the_names_it_began_with() {
    let replacement = |store: &mut Store| {
        vec![
            stage(store, "r2", 0, Some("2026-11-13")),
            stage(store, "r2", 1, Some("2026-11-24")),
        ]
    };
    let mut straight = store();
    let objects = (0..2)
        .map(|part| stage(&mut straight, "r1", part, Some("2026-11-13")))
        .collect();
    commit(&mut straight, "r1", objects, false);
    publish(&mut straight).unwrap();
    let objects = replacement(&mut straight);
    commit(&mut straight, "r2", objects, true);
    let appended = vec![stage(&mut straight, "r3", 0, Some("2026-11-13"))];
    commit(&mut straight, "r3", appended, false);
    assert_eq!(
        publish(&mut straight),
        Ok(FlatPartsOutcome::Published {
            copied: 3,
            reused: 0,
            retired: 2
        })
    );
    let mut cut = store();
    let objects = (0..2)
        .map(|part| stage(&mut cut, "r1", part, Some("2026-11-13")))
        .collect();
    commit(&mut cut, "r1", objects, false);
    publish(&mut cut).unwrap();
    let objects = replacement(&mut cut);
    commit(&mut cut, "r2", objects, true);
    assert_eq!(publish_cut(&mut cut, 2), Err("storage_failed"));
    let appended = vec![stage(&mut cut, "r3", 0, Some("2026-11-13"))];
    commit(&mut cut, "r3", appended, false);
    assert_eq!(
        publish(&mut cut),
        Ok(FlatPartsOutcome::Published {
            copied: 2,
            reused: 1,
            retired: 2
        })
    );
    assert_eq!(raw(&cut), raw(&straight));
    assert_eq!(
        names(&cut),
        [
            "conn/items/dt=2026-11-13/part-00000002.parquet",
            "conn/items/dt=2026-11-13/part-00000003.parquet",
            "conn/items/dt=2026-11-24/part-00000000.parquet"
        ]
    );
}

/// A data port whose listings fail as a stream past the listing bound does.
struct Unlisted<'a> {
    inner: &'a mut Store,
}

impl PublishedObjectPort for Unlisted<'_> {
    fn copy_create_only(
        &mut self,
        source: &ObjectRef,
        name: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        self.inner.copy_create_only(source, name, timeout)
    }

    fn holds_exactly(
        &mut self,
        name: &str,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.inner.holds_exactly(name, bytes, sha256, timeout)
    }

    fn list_published(
        &mut self,
        _prefix: &str,
        _max_objects: usize,
        _timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        Err(CommitError::StagingLimitExceeded)
    }

    fn delete_published(
        &mut self,
        name: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.inner.delete_published(name, generation, timeout)
    }
}

// One object, one name for ever.

/// The keys under `data/`, as they are.
fn data_keys(store: &Store) -> Vec<String> {
    let under = format!("{BUCKET}/{PREFIX}/data/{CONN}/items/");
    let fake = store.client().fake();
    let mut keys = fake
        .output
        .keys()
        .filter_map(|key| key.strip_prefix(&under).map(str::to_owned))
        .collect::<Vec<_>>();
    keys.sort();
    keys
}

fn rename(store: &Store, from: &str, to: &str) {
    let under = format!("{BUCKET}/{PREFIX}/data/{CONN}/items/");
    let mut fake = store.client().fake();
    let object = fake.output.remove(&format!("{under}{from}")).unwrap();
    fake.output.insert(format!("{under}{to}"), object);
}

fn three_committed(store: &mut Store) {
    let objects = (0..3).map(|part| stage(store, "r1", part, None)).collect();
    commit(store, "r1", objects, false);
}

#[test]
fn a_cut_publication_is_finished_under_the_label_its_record_holds() {
    let mut store = store();
    three_committed(&mut store);
    let _ = publish_cut(&mut store, 2);
    assert_eq!(data_keys(&store), ["20261201T100000Z-r1-0000.parquet"]);
    assert_eq!(
        record(&mut store, "items")["labels"]["r1/a"],
        "20261201T100000Z-r1"
    );
    // The record of the run says another start now: the name is the one recorded.
    let path = format!("commits/{CONN}/r1/a.json");
    let generation = CommitControlPort::read(&mut store, &path, T)
        .unwrap()
        .unwrap()
        .generation;
    let other = serde_json::to_vec(&json!({"created_at": "2027-01-01T00:00:00Z"})).unwrap();
    CommitControlPort::compare_and_swap(&mut store, &path, Some(generation), other, T).unwrap();

    publish(&mut store).unwrap();

    assert_eq!(
        data_keys(&store),
        [
            "20261201T100000Z-r1-0000.parquet",
            "20261201T100000Z-r1-0001.parquet",
            "20261201T100000Z-r1-0002.parquet",
        ]
    );
    assert_eq!(record(&mut store, "items").get("labels"), None);
}

#[test]
fn a_half_done_publication_of_an_earlier_release_is_finished_without_a_second_copy() {
    let mut store = store();
    three_committed(&mut store);
    // Cut after two copies, then spelled as 0.1.3 would have left it: `part-` names, no label,
    // its record version.
    let _ = publish_cut(&mut store, 3);
    rename(
        &store,
        "20261201T100000Z-r1-0000.parquet",
        "part-00000000.parquet",
    );
    rename(
        &store,
        "20261201T100000Z-r1-0001.parquet",
        "part-00000001.parquet",
    );
    let path = state_path(CONN, "items");
    let stored = CommitControlPort::read(&mut store, &path, T)
        .unwrap()
        .unwrap();
    let mut earlier: Value = serde_json::from_slice(&stored.bytes).unwrap();
    earlier.as_object_mut().unwrap().remove("labels");
    earlier["schema_version"] = json!(3);
    assert_eq!(earlier["verified"], 0);
    CommitControlPort::compare_and_swap(
        &mut store,
        &path,
        Some(stored.generation),
        serde_json::to_vec(&earlier).unwrap(),
        T,
    )
    .unwrap();

    publish(&mut store).unwrap();

    assert_eq!(
        data_keys(&store),
        [
            "20261201T100000Z-r1-0002.parquet",
            "part-00000000.parquet",
            "part-00000001.parquet",
        ]
    );
    assert_eq!(record(&mut store, "items")["schema_version"], 5);
}

#[test]
fn a_run_with_no_record_of_its_start_stays_pending() {
    let mut store = store();
    three_committed(&mut store);
    let path = format!("commits/{CONN}/r1/a.json");
    let generation = CommitControlPort::read(&mut store, &path, T)
        .unwrap()
        .unwrap()
        .generation;
    CommitControlPort::compare_and_swap(&mut store, &path, Some(generation), b"{}".to_vec(), T)
        .unwrap();

    assert!(publish(&mut store).is_err());
    assert_eq!(data_keys(&store), Vec::<String>::new());
}

/// A publication that is cut after one window and a little more gets further at each attempt.
#[test]
fn a_publication_that_is_cut_again_and_again_ends() {
    let mut store = store();
    let objects = (0..2_500)
        .map(|part| stage(&mut store, "r1", part, None))
        .collect();
    commit(&mut store, "r1", objects, false);

    let mut attempts = 1;
    while publish_cut(&mut store, 1_100).is_err() {
        attempts += 1;
        assert!(attempts <= 4, "no progress");
    }

    assert_eq!(data_keys(&store).len(), 2_500);
}

fn claim_as(
    control: &mut Store,
    data: &mut Store,
    pipeline_id: &str,
    control_place: &str,
    folder: &str,
    tables: &[&str],
) -> Result<(), clyote_core::raw_names::RawFolderClaim> {
    let names = tables
        .iter()
        .map(|table| ((*table).to_owned(), (*table).to_owned()))
        .collect::<std::collections::BTreeMap<_, _>>();
    claim::claim_folder(
        control,
        &mut claim::Published(data),
        claim::Claimant {
            pipeline_id,
            prefix: PREFIX,
            control_place,
            seen: 0,
            keeps_case: false,
        },
        folder,
        &names,
        &mut |control, owner| claim::owns_nothing(control, owner, T),
        T,
    )
}

#[test]
fn a_folder_is_one_pipelines_however_far_apart_the_control_records_are() {
    use clyote_core::raw_names::RawFolderClaim;
    let (mut first, mut second) = (store(), store());
    let mut bucket = GcsObjectStore::new(BUCKET.to_owned(), first.client().clone());
    claim_as(&mut first, &mut bucket, "a", "here", "shop", &["orders"]).unwrap();
    assert!(matches!(
        claim_as(&mut second, &mut bucket, "b", "there", "shop", &["orders"]),
        Err(RawFolderClaim::Owned { .. })
    ));
    assert!(matches!(
        claim_as(&mut second, &mut bucket, "b", "there", "Shop", &["orders"]),
        Err(RawFolderClaim::LetterCase { .. })
    ));
    // The same control place in another bucket refuses nothing.
    let mut other = GcsObjectStore::new(BUCKET.to_owned(), Shared::default());
    claim_as(&mut first, &mut other, "b", "here", "shop", &["orders"]).unwrap();
}

#[test]
fn a_refused_claim_of_two_tables_takes_neither() {
    let mut control = store();
    let mut bucket = GcsObjectStore::new(BUCKET.to_owned(), control.client().clone());
    claim_as(&mut control, &mut bucket, "a", "there", "shop", &["orders"]).unwrap();
    claim_as(
        &mut control,
        &mut bucket,
        "b",
        "here",
        "shop",
        &["charges", "orders"],
    )
    .unwrap_err();
    claim_as(&mut control, &mut bucket, "c", "here", "shop", &["charges"]).unwrap();
}

#[test]
fn a_claim_whose_owner_committed_nothing_in_the_same_place_is_taken_over() {
    let mut control = store();
    let mut bucket = GcsObjectStore::new(BUCKET.to_owned(), control.client().clone());
    claim_as(&mut control, &mut bucket, "a", "here", "shop", &["orders"]).unwrap();
    // Two that start at once: the first has no commit pointer yet, and keeps its claim.
    claim_as(&mut control, &mut bucket, "b", "here", "shop", &["orders"]).unwrap_err();
    // A run of the first has come and gone with nothing committed.
    let pointer = serde_json::to_vec(&CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION,
        ..CommitPointer::default()
    })
    .unwrap();
    CommitControlPort::compare_and_swap(&mut control, &pointer_path("a"), None, pointer, T)
        .unwrap();
    claim_as(&mut control, &mut bucket, "b", "here", "shop", &["orders"]).unwrap();
    claim_as(&mut control, &mut bucket, "a", "there", "shop", &["orders"]).unwrap_err();
}

#[test]
fn a_folder_of_another_pipeline_is_not_written_even_when_its_table_is_empty() {
    let mut store = store();
    let mut bucket = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
    claim_as(&mut store, &mut bucket, "other", "there", CONN, &["items"]).unwrap();
    three_committed(&mut store);
    assert_eq!(
        publish(&mut store),
        Err(clyote_core::raw_names::RAW_FOLDER_OWNED)
    );
    assert!(data_keys(&store).is_empty());
}

#[test]
fn the_tables_of_a_path_lie_in_it_as_written() {
    assert_eq!(
        published_prefix("", Area::Data, "/warehouse/shop", "items"),
        "warehouse/shop/items/"
    );
    assert_eq!(
        claim::delivery_marker("", "/warehouse/shop", "items"),
        "_clyote/owners/warehouse/shop/items.json"
    );
    let (mut first, mut second) = (store(), store());
    let mut bucket = GcsObjectStore::new(BUCKET.to_owned(), first.client().clone());
    claim_as(
        &mut first,
        &mut bucket,
        "a",
        "here",
        "/warehouse",
        &["items"],
    )
    .unwrap();
    claim_as(
        &mut second,
        &mut bucket,
        "b",
        "there",
        "/warehouse",
        &["items"],
    )
    .unwrap_err();
    assert_eq!(claim::candidates("/warehouse", "b"), ["/warehouse"]);
    assert_eq!(
        claim::candidates("raw/shop", "b"),
        ["raw/shop", "raw/b", "raw/shop_b"]
    );
}

/// The codes the Cloud Storage destination refuses `destination` with.
fn codes(destination: &Value) -> Vec<&'static str> {
    use clyote_core::destinations::DestinationContract as _;
    crate::gcs_destination::GcsDestinationContract
        .validate(destination, &[])
        .iter()
        .map(|error| error.code)
        .collect()
}

#[test]
fn a_path_is_refused_beside_the_other_places_and_outside_folder_names() {
    let base = json!({"type":"gcs","bucket":"example-bucket","format":"parquet","write_mode":"append","schema":{"type":"object"},"path":"warehouse/shop"});
    assert!(codes(&base).is_empty());
    for (field, value) in [
        ("prefix", json!("pre")),
        ("raw_path", json!("shop")),
        ("path", json!("/warehouse")),
        ("path", json!("warehouse//shop")),
        ("path", json!("warehouse/../shop")),
        ("path", json!("warehouse/_clyote")),
    ] {
        let mut wrong = base.clone();
        wrong[field] = value;
        assert_eq!(codes(&wrong), ["CLY-DESTINATION-PATH-INVALID"], "{wrong}");
    }
}

#[test]
fn a_table_published_before_path_was_written_keeps_its_folder() {
    let mut store = store();
    three_committed(&mut store);
    publish(&mut store).unwrap();
    let streams = streams();
    let mut data = GcsObjectStore::new(BUCKET.to_owned(), store.client().clone());
    let placed = place_in_data_folder(
        &mut store,
        &mut data,
        target(&streams),
        "/warehouse",
        &mut |_, _, _| Ok(()),
        T,
    )
    .unwrap();
    assert_eq!(placed[0].home, None);
}

#[test]
fn the_folders_of_the_steps_never_meet_the_older_areas() {
    use clyote_core::raw_names::RawFolderClaim;
    // The `raw/` of the releases before 0.1.3 is at the root; the streams' step is under `data/`.
    assert_eq!(
        published_prefix("", Area::Raw, "shop", "items"),
        "raw/shop/items/"
    );
    assert_eq!(
        published_prefix("", Area::Data, "raw/shop", "items"),
        "data/raw/shop/items/"
    );
    // A Pipeline called `raw` that published the table `shop` of 0.1.3 holds `data/raw/shop/`:
    // nothing of the source `shop` goes inside it.
    let (mut control, mut other) = (store(), store());
    let mut bucket = GcsObjectStore::new(BUCKET.to_owned(), control.client().clone());
    claim_as(&mut control, &mut bucket, "raw", "here", "raw", &["shop"]).unwrap();
    assert!(matches!(
        claim_as(
            &mut other,
            &mut bucket,
            "new",
            "there",
            "raw/shop",
            &["items"]
        ),
        Err(RawFolderClaim::Nested { .. })
    ));
    claim_as(
        &mut other,
        &mut bucket,
        "new",
        "there",
        "raw/new",
        &["items"],
    )
    .unwrap();
}

/// Markers in memory, listed as a bucket lists them.
#[derive(Default)]
struct Markers(std::collections::BTreeMap<String, Vec<u8>>);

impl claim::MarkerPort for Markers {
    fn marker(
        &mut self,
        name: &str,
        op: clyote_core::raw_names::MarkerOp<'_>,
        _timeout: Duration,
    ) -> Result<Option<Vec<u8>>, clyote_core::commit::CommitError> {
        use clyote_core::raw_names::MarkerOp;
        Ok(match op {
            MarkerOp::Read => self.0.get(name).cloned(),
            MarkerOp::Create(bytes) => match self.0.get(name) {
                Some(there) => Some(there.clone()),
                None => {
                    self.0.insert(name.to_owned(), bytes.to_vec());
                    Some(bytes.to_vec())
                }
            },
            MarkerOp::Replace { was, bytes } => {
                let there = self
                    .0
                    .entry(name.to_owned())
                    .or_insert_with(|| was.to_vec());
                if there.as_slice() == was {
                    *there = bytes.to_vec();
                }
                Some(there.clone())
            }
            MarkerOp::Below => {
                let below = self
                    .0
                    .iter()
                    .filter(|(there, _)| there.starts_with(name))
                    .map(|(_, bytes)| String::from_utf8_lossy(bytes).into_owned())
                    .collect::<Vec<_>>();
                (!below.is_empty()).then(|| format!("[{}]", below.join(",")).into_bytes())
            }
        })
    }
}

fn claim_in(
    markers: &mut Markers,
    pipeline_id: &str,
    keeps_case: bool,
    folder: &str,
    tables: &[&str],
) -> Result<(), clyote_core::raw_names::RawFolderClaim> {
    let names = tables
        .iter()
        .map(|table| ((*table).to_owned(), (*table).to_owned()))
        .collect::<std::collections::BTreeMap<_, _>>();
    claim::claim_folder(
        &mut store(),
        markers,
        claim::Claimant {
            pipeline_id,
            prefix: "",
            control_place: "",
            seen: 0,
            keeps_case,
        },
        folder,
        &names,
        &mut |_, _| false,
        T,
    )
}

#[test]
fn a_marker_is_named_after_the_folder_however_it_was_chosen() {
    assert_eq!(
        claim::delivery_marker("", "raw/stripe", "charges"),
        claim::delivery_marker("", "/data/raw/stripe", "charges")
    );
    let mut markers = Markers::default();
    claim_in(&mut markers, "a", false, "raw/stripe", &["charges"]).unwrap();
    claim_in(&mut markers, "b", false, "/data/raw/stripe", &["charges"]).unwrap_err();
    // A `path` that spells out a prefix meets the Pipeline that has that prefix.
    assert_eq!(
        claim::delivery_marker("Warehouse", "raw/stripe", "charges"),
        claim::delivery_marker("", "/Warehouse/data/raw/stripe", "charges")
    );
    assert_eq!(
        claim::delivery_marker("", "/Warehouse/data/raw/stripe", "Charges"),
        "Warehouse/_clyote/owners/data/raw/stripe/charges.json"
    );
}

#[test]
fn no_table_folder_is_taken_inside_the_table_folder_of_another_pipeline() {
    use clyote_core::raw_names::RawFolderClaim;
    let nested = |claimed| matches!(claimed, Err(RawFolderClaim::Nested { .. }));
    // Above: the folder asked for lies inside a table.
    let mut markers = Markers::default();
    claim_in(&mut markers, "a", false, "/warehouse", &["shop"]).unwrap();
    assert!(nested(claim_in(
        &mut markers,
        "b",
        false,
        "/warehouse/shop",
        &["orders"]
    )));
    claim_in(&mut markers, "a", false, "/warehouse/shop", &["orders"]).unwrap();
    // Below: the table asked for would hold one.
    let mut markers = Markers::default();
    claim_in(&mut markers, "a", false, "/warehouse/shop", &["orders"]).unwrap();
    assert!(nested(claim_in(
        &mut markers,
        "b",
        false,
        "/warehouse",
        &["shop"]
    )));
    claim_in(&mut markers, "b", false, "/warehouse", &["shops"]).unwrap();
}

#[test]
fn an_upgrade_keeps_two_streams_that_differ_only_in_case() {
    use clyote_core::raw_names::RawFolderClaim;
    let both = ["Orders", "orders"];
    assert!(matches!(
        claim_in(&mut Markers::default(), "a", false, "shop", &both),
        Err(RawFolderClaim::LetterCase { .. })
    ));
    let mut markers = Markers::default();
    claim_in(&mut markers, "a", true, "shop", &both).unwrap();
    claim_in(&mut markers, "a", true, "shop", &both).unwrap();
    // Another Pipeline is still refused.
    claim_in(&mut markers, "b", true, "shop", &["ORDERS"]).unwrap_err();
}

/// The record keeps a label only for the runs that still have something to copy, so it stays
/// small however many runs the history has.
#[test]
fn the_record_of_a_long_publication_holds_the_labels_of_one_window() {
    let mut store = store();
    let objects = (0..2_500)
        .map(|run| {
            let run = format!("r{run}");
            record_run(&mut store, CONN, &run);
            stage(&mut store, &run, 0, None)
        })
        .collect();
    commit(&mut store, "last", objects, false);

    assert!(publish_cut(&mut store, 2_200).is_err());
    let labels = record(&mut store, "items")["labels"]
        .as_object()
        .unwrap()
        .len();
    assert!(labels <= 1_000, "{labels}");

    publish(&mut store).unwrap();
    assert_eq!(data_keys(&store).len(), 2_500);
}

#[test]
fn a_takeover_that_lost_the_race_leaves_the_other_pipeline_its_folder() {
    use clyote_core::raw_names::MarkerOp;
    let mut markers = Markers::default();
    let old = br#"{"pipeline_id":"c","stream":"orders","table":"shop/orders","control":"here"}"#;
    markers.0.insert("m".to_owned(), old.to_vec());
    let replace = |markers: &mut Markers, bytes: &[u8]| {
        claim::MarkerPort::marker(markers, "m", MarkerOp::Replace { was: old, bytes }, T)
    };
    assert_eq!(replace(&mut markers, b"a").unwrap(), Some(b"a".to_vec()));
    // The second read the same old marker: it writes nothing over what is there now.
    assert_eq!(replace(&mut markers, b"b").unwrap(), Some(b"a".to_vec()));
}
