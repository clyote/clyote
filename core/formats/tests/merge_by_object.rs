//! A deduplicated table over the limits of a run: its next run merges it one committed file at a
//! time, keeps the files it does not change, and refuses what it cannot prove.
use clyote_core::{
    commit::*,
    date_partitioning,
    execution::{
        CancellationPort, ExecutionError, Limits, NeverCancelled, ObjectPort, SecretPort,
        SecretValue,
    },
};
use clyote_formats::{BatchLimits, ConfiguredRecordSink, DedupSpill, iceberg::IcebergFieldIds};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

#[allow(dead_code)]
#[path = "date_partitioning/support.rs"]
mod support;
use support::*;
#[allow(dead_code)]
#[path = "date_partitioning/execution.rs"]
mod execution;
use execution::*;

const FORMATS: [&str; 5] = ["parquet", "avro", "orc", "csv", "jsonl"];

fn project(label: &str, format: &str, mode: &str) -> Project {
    let mut project = Project::new(label, format, mode, true, false);
    project
        .destination
        .as_object_mut()
        .unwrap()
        .remove("date_partitioning");
    project
}

/// What bounds one run of a test.
struct Bounds<'a> {
    records: usize,
    total_bytes: usize,
    spill: Option<&'a DedupSpill>,
    /// The Iceberg table's IDs the sink writes, for `table: iceberg`.
    field_ids: Option<&'a IcebergFieldIds>,
}

impl Bounds<'_> {
    fn records(records: usize) -> Self {
        Self {
            records,
            total_bytes: MAX_BYTES,
            spill: None,
            field_ids: None,
        }
    }
}

struct NoCredentials;

impl SecretPort for NoCredentials {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        panic!("no secret backend may be accessed")
    }
}

/// One run of `rows`, written two rows to a file.
fn run_bounded<S: CommitControlPort + ObjectPort + Clone>(
    project: &Project,
    store: &mut S,
    run: &str,
    rows: Vec<Value>,
    bounds: &Bounds<'_>,
    cancellation: &impl CancellationPort,
) -> Result<(RunManifest, bool), RunFailure> {
    let mut time = Time::new("2026-11-01T01:00:00Z");
    run_at(project, store, run, rows, bounds, cancellation, &mut time)
}

/// [`run_bounded`] by the clock `time`.
fn run_at<S: CommitControlPort + ObjectPort + Clone>(
    project: &Project,
    store: &mut S,
    run: &str,
    rows: Vec<Value>,
    bounds: &Bounds<'_>,
    cancellation: &impl CancellationPort,
    time: &mut Time,
) -> Result<(RunManifest, bool), RunFailure> {
    let loaded = project.load().unwrap();
    let output = store.clone();
    let limits = Limits {
        requests: 16,
        pages: 16,
        records: bounds.records,
        response_bytes: bounds.total_bytes,
        total_bytes: bounds.total_bytes,
        retries: 0,
        ..Limits::default()
    };
    run_object_with_ports(
        &loaded,
        run,
        "a1",
        "worker",
        &limits,
        |destination| {
            ConfiguredRecordSink::new(
                output,
                destination,
                loaded.pipeline_id.clone(),
                run.into(),
                "a1".into(),
                BatchLimits {
                    records: 2,
                    bytes: MAX_BYTES,
                    upload_timeout: TIMEOUT,
                },
            )?
            .with_iceberg_field_ids(bounds.field_ids.cloned())?
            .with_buffer_limit(1 << 20)?
            .with_dedup_spill(bounds.spill)
        },
        store,
        &mut Http::rows(rows),
        &mut NoCredentials,
        time,
        cancellation,
        LeasePolicy::new(
            Duration::from_secs(30),
            Duration::from_secs(5),
            Duration::from_secs(1),
            Duration::from_secs(300),
            Duration::from_secs(10),
        )
        .unwrap(),
    )
}

/// A run that commits, and the files of the table after it.
fn commit(
    project: &Project,
    store: &mut Store,
    run: &str,
    rows: Vec<Value>,
    bounds: &Bounds<'_>,
) -> Vec<ObjectRef> {
    let (manifest, _) =
        run_bounded(project, store, run, rows, bounds, &NeverCancelled).expect("the run commits");
    assert_eq!(
        manifest.status,
        TerminalStatus::Succeeded,
        "{run}: {:?}",
        manifest.safe_error_code
    );
    store.visible().objects
}

fn row(id: u64, revision: u64, name: &str) -> Value {
    json!({"id": id, "revision": revision, "modified": "2026-11-01T00:00:00Z", "name": name})
}

fn rows(ids: std::ops::RangeInclusive<u64>, revision: u64) -> Vec<Value> {
    ids.map(|id| row(id, revision, "seed")).collect()
}

fn records(objects: &[ObjectRef]) -> u64 {
    objects.iter().map(|object| object.records).sum()
}

#[test]
fn a_table_over_max_records_takes_the_next_run() {
    for format in FORMATS {
        let project = project(&format!("records-{format}"), format, "append_deduped");
        let mut store = Store::new(&format!("records-{format}"));
        let bounds = Bounds::records(4);
        let seed = commit(&project, &mut store, "r1", rows(1..=4, 1), &bounds);
        assert_eq!((seed.len(), records(&seed)), (2, 4), "{format}");

        let added = commit(&project, &mut store, "r2", rows(5..=6, 2), &bounds);
        assert_eq!(added[..2], seed[..], "{format}: new keys keep every file");
        assert_eq!(records(&added), 6, "{format}");

        let changed = commit(&project, &mut store, "r3", vec![row(1, 3, "new")], &bounds);
        assert_eq!(
            changed[..2],
            added[1..3],
            "{format}: only the file of the changed key is written again"
        );
        assert!(!changed.contains(&added[0]), "{format}");
        assert_eq!(records(&changed), 6, "{format}");
    }
}

#[test]
fn a_file_without_the_iceberg_field_ids_is_written_again() {
    let project = project("iceberg", "parquet", "append_deduped");
    let mut store = Store::new("iceberg");
    let plain = Bounds::records(4);
    let seed = commit(&project, &mut store, "r1", rows(1..=4, 1), &plain);
    // The IDs of a table that was just created for this schema.
    let table = IcebergFieldIds::default();
    let iceberg = Bounds {
        field_ids: Some(&table),
        ..Bounds::records(4)
    };

    // `table: iceberg` is turned on: the run of one new key writes every file again.
    let numbered = commit(&project, &mut store, "r2", rows(5..=5, 2), &iceberg);
    assert!(seed.iter().all(|object| !numbered.contains(object)));
    assert_eq!(records(&numbered), 5);

    let added = commit(&project, &mut store, "r3", rows(6..=6, 3), &iceberg);
    assert_eq!(
        added[..numbered.len()],
        numbered[..],
        "no file is written twice"
    );
    assert_eq!(records(&added), 6);
}

#[test]
fn an_incremental_merge_keeps_no_file_without_the_iceberg_field_ids() {
    let mut project = project("iceberg-kept", "parquet", "append_deduped");
    project.destination["incremental_merge"] = json!(true);
    let mut store = Store::new("iceberg-kept");
    let seed = commit(
        &project,
        &mut store,
        "r1",
        rows(1..=4, 1),
        &Bounds::records(32),
    );
    let table = IcebergFieldIds::default();
    let iceberg = Bounds {
        field_ids: Some(&table),
        ..Bounds::records(32)
    };

    let numbered = commit(&project, &mut store, "r2", rows(5..=5, 2), &iceberg);
    assert!(seed.iter().all(|object| !numbered.contains(object)));
    assert_eq!(records(&numbered), 5);

    let added = commit(&project, &mut store, "r3", rows(6..=6, 3), &iceberg);
    assert_eq!(
        added[..numbered.len()],
        numbered[..],
        "files with the IDs are kept"
    );
}

#[test]
fn a_table_over_max_total_bytes_takes_the_next_run() {
    use sha2::{Digest, Sha256};
    // Names that do not compress away, so every format holds more bytes than the run may read.
    let name = |id: u64| {
        (0..7)
            .map(|part| hex::encode(Sha256::digest(format!("{id}-{part}"))))
            .collect::<String>()
    };
    for format in FORMATS {
        let project = project(&format!("bytes-{format}"), format, "append_deduped");
        let mut store = Store::new(&format!("bytes-{format}"));
        let seed_rows = (1..=8).map(|id| row(id, 1, &name(id))).collect();
        let seed = commit(&project, &mut store, "r1", seed_rows, &Bounds::records(32));
        let bounds = Bounds {
            records: 32,
            total_bytes: 1_500,
            spill: None,
            field_ids: None,
        };
        assert!(seed.iter().map(|object| object.bytes).sum::<u64>() > 1_500);

        let added = commit(&project, &mut store, "r2", vec![row(9, 2, "new")], &bounds);

        assert_eq!(added[..seed.len()], seed[..], "{format}");
        assert_eq!(records(&added), 9, "{format}");
    }
}

/// The files compress to far less than the limit. The table's rows fit it and so do the run's, each
/// as the sink holds them: the columns and the whole record, twice the text of the source. Only the
/// two together are over it.
#[test]
fn a_table_that_fits_only_without_the_runs_rows_takes_the_next_run() {
    let long = "seed ".repeat(600);
    let named = |ids: std::ops::RangeInclusive<u64>, revision| -> Vec<Value> {
        ids.map(|id| row(id, revision, &long)).collect()
    };
    let json_bytes: usize = named(1..=32, 1)
        .iter()
        .map(|row| row.to_string().len())
        .sum();
    for incremental_merge in [false, true] {
        let label = format!("together-{incremental_merge}");
        let mut project = project(&label, "parquet", "append_deduped");
        project.destination["incremental_merge"] = json!(incremental_merge);
        let mut store = Store::new(&label);
        let seed = commit(
            &project,
            &mut store,
            "r1",
            named(1..=32, 1),
            &Bounds::records(128),
        );
        let read: u64 = seed.iter().map(|object| object.bytes).sum();
        assert!(read < json_bytes as u64, "{label}: the files alone fit");
        let bounds = Bounds {
            records: 128,
            total_bytes: json_bytes * 3,
            spill: None,
            field_ids: None,
        };

        let added = commit(&project, &mut store, "r2", named(33..=64, 2), &bounds);

        assert_eq!(added[..seed.len()], seed[..], "{label}: every file is kept");
        assert_eq!(records(&added), 64, "{label}");
    }
}

#[test]
fn a_schema_change_writes_every_file_again_between_compactions() {
    let mut project = project("evolved", "parquet", "append_deduped");
    project.destination["compact_every_runs"] = json!(3);
    let mut store = Store::new("evolved");
    let bounds = Bounds::records(32);
    let seed = commit(&project, &mut store, "r1", rows(1..=4, 1), &bounds);
    project.destination["schema"]["properties"]["note"] = json!({"type": "string"});

    let evolved = commit(&project, &mut store, "r2", rows(5..=5, 2), &bounds);

    assert!(
        seed.iter().all(|object| !evolved.contains(object)),
        "no file of the earlier schema stays: {evolved:?}"
    );
    assert_eq!(records(&evolved), 5);
}

#[test]
fn a_table_that_fits_is_merged_whole() {
    let project = project("fits", "parquet", "append_deduped");
    let mut store = Store::new("fits");
    let bounds = Bounds::records(32);
    let seed = commit(&project, &mut store, "r1", rows(1..=4, 1), &bounds);

    let merged = commit(&project, &mut store, "r2", rows(5..=5, 2), &bounds);

    assert!(merged.iter().all(|object| !seed.contains(object)));
    assert_eq!(records(&merged), 5);
}

/// Takes the field that names the key rule out of the commit record of `run`, as a release
/// before it wrote the record.
fn forget_the_rule(store: &mut Store, run: &str) {
    let path = format!("commits/conn/{run}/a1.json");
    let mut stored = store.read(&path, TIMEOUT).unwrap().unwrap();
    let mut record: Value = serde_json::from_slice(&stored.bytes).unwrap();
    let removed = record["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("deduplicated_by");
    assert!(removed.is_some(), "the record names the key rule");
    stored.bytes = serde_json::to_vec(&record).unwrap();
    store.replace_for_test(&path, Some(stored));
}

#[test]
fn a_table_with_no_record_of_its_keys_is_proven_by_reading_and_then_by_record() {
    let project = project("unproven", "parquet", "append_deduped");
    let mut store = Store::new("unproven");
    let seed = commit(
        &project,
        &mut store,
        "r1",
        rows(1..=4, 1),
        &Bounds::records(32),
    );
    forget_the_rule(&mut store, "r1");
    let bounds = Bounds::records(4);

    let before = store.output_reads();
    let added = commit(&project, &mut store, "r2", rows(5..=5, 2), &bounds);
    assert_eq!(store.output_reads() - before, 2 * seed.len());

    let before = store.output_reads();
    commit(&project, &mut store, "r3", rows(6..=6, 3), &bounds);
    assert_eq!(store.output_reads() - before, added.len());
}

#[test]
fn repeated_keys_are_never_merged_by_object() {
    let append = project("repeats-append", "parquet", "append");
    let mut store = Store::new("repeats");
    commit(
        &append,
        &mut store,
        "r1",
        rows(1..=2, 1),
        &Bounds::records(32),
    );
    let table = commit(
        &append,
        &mut store,
        "r2",
        vec![row(1, 2, "again"), row(3, 2, "new")],
        &Bounds::records(32),
    );
    let deduplicated = project("repeats-deduped", "parquet", "append_deduped");
    let _ = clyote_core::sources::failure::take_refused_source();

    let result = run_bounded(
        &deduplicated,
        &mut store,
        "r3",
        vec![row(9, 3, "new")],
        &Bounds::records(3),
        &NeverCancelled,
    );

    assert!(!matches!(&result, Ok((manifest, _)) if manifest.status == TerminalStatus::Succeeded));
    let line = clyote_core::sources::failure::take_refused_source().unwrap_or_default();
    assert!(line.contains("some keys more than once"), "{line}");
    assert_eq!(store.visible().objects, table);
}

#[test]
fn a_cancel_between_two_files_commits_nothing() {
    struct CancelledAfterARead {
        store: Store,
        reads: usize,
    }
    impl CancellationPort for CancelledAfterARead {
        fn is_cancelled(&self) -> bool {
            self.store.output_reads() > self.reads
        }
    }
    let project = project("cancel", "parquet", "append_deduped");
    let mut store = Store::new("cancel");
    let bounds = Bounds::records(4);
    let seed = commit(&project, &mut store, "r1", rows(1..=4, 1), &bounds);
    let cancellation = CancelledAfterARead {
        store: store.clone(),
        reads: store.output_reads(),
    };

    let result = run_bounded(
        &project,
        &mut store,
        "r2",
        vec![row(1, 2, "new")],
        &bounds,
        &cancellation,
    );

    assert!(!matches!(&result, Ok((manifest, _)) if manifest.status == TerminalStatus::Succeeded));
    assert_eq!(store.visible().objects, seed);
}

#[test]
fn the_spill_cap_moves_the_stream_to_the_merge_by_object() {
    let directory = std::env::temp_dir().join(format!("clyote-by-object-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    // Room for the rows of a run of one row, not for the table.
    let spill = DedupSpill {
        dir: directory.clone(),
        max_bytes: 3_000,
    };
    let project = project("spill-cap", "parquet", "append_deduped");
    let mut store = Store::new("spill-cap");
    let name = "n".repeat(500);
    let seed_rows = (1..=8).map(|id| row(id, 1, &name)).collect();
    let seed = commit(&project, &mut store, "r1", seed_rows, &Bounds::records(32));
    let bounds = Bounds {
        records: 32,
        total_bytes: MAX_BYTES,
        spill: Some(&spill),
        field_ids: None,
    };

    let added = commit(&project, &mut store, "r2", vec![row(9, 2, "new")], &bounds);

    assert_eq!(added[..seed.len()], seed[..]);
    assert_eq!(records(&added), 9);
    std::fs::remove_dir_all(&directory).unwrap();
}

/// What happens to a run while it is under way, once unless the case says otherwise.
#[derive(Clone)]
enum Meanwhile {
    /// The first committed file takes longer to read than the lease lasts.
    LeaseRunsOut(Time),
    /// Another writer replaces the view just before the run publishes.
    ViewMoves,
    /// No write that ends the run reaches the pointer, though the commit record was written: the
    /// publication, its retry and the record of the failure.
    PublicationFails,
}

#[derive(Clone)]
struct Interrupted {
    inner: Store,
    meanwhile: Meanwhile,
    armed: Arc<AtomicBool>,
}

impl Interrupted {
    fn new(store: &Store, meanwhile: Meanwhile) -> Self {
        Self {
            inner: store.clone(),
            meanwhile,
            armed: Arc::new(AtomicBool::new(true)),
        }
    }
}

impl ObjectPort for Interrupted {
    fn put(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        self.inner.put(path, bytes, timeout)
    }
}

impl CommitControlPort for Interrupted {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.inner.read(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.inner.create_immutable(path, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        // The publication is the write of the pointer that ends the run.
        let publishes = path.ends_with("/commit-pointer.json")
            && serde_json::from_slice::<CommitPointer>(&bytes)
                .is_ok_and(|pointer| pointer.active_run.is_none());
        if matches!(self.meanwhile, Meanwhile::PublicationFails) && publishes {
            return Err(CommitError::StoreFailure);
        }
        if matches!(self.meanwhile, Meanwhile::ViewMoves)
            && publishes
            && self.armed.swap(false, Ordering::SeqCst)
        {
            let mut moved = self.inner.pointer();
            let mut view = moved.streams[STREAM].clone();
            view.objects.remove(0);
            moved.streams.insert(STREAM.into(), view);
            let generation = self
                .inner
                .read(path, timeout)?
                .map(|stored| stored.generation);
            let written = self.inner.compare_and_swap(
                path,
                generation,
                serde_json::to_vec(&moved).unwrap(),
                timeout,
            )?;
            assert!(matches!(written, CasResult::Written { .. }));
        }
        self.inner.compare_and_swap(path, expected, bytes, timeout)
    }

    fn verify_output(
        &mut self,
        reference: &ObjectRef,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        self.inner.verify_output(reference, timeout)
    }

    fn read_output(
        &mut self,
        reference: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        if let Meanwhile::LeaseRunsOut(time) = &self.meanwhile
            && self.armed.swap(false, Ordering::SeqCst)
        {
            *time.0.lock().unwrap() = at("2026-11-01T01:02:00Z");
        }
        self.inner.read_output(reference, max_bytes, timeout)
    }
}

#[test]
fn a_lost_lease_between_two_files_commits_nothing() {
    let project = project("lease", "parquet", "append_deduped");
    let mut store = Store::new("lease");
    let bounds = Bounds::records(4);
    let seed = commit(&project, &mut store, "r1", rows(1..=4, 1), &bounds);
    let mut time = Time::new("2026-11-01T01:00:00Z");
    let mut slow = Interrupted::new(&store, Meanwhile::LeaseRunsOut(time.clone()));
    let before = store.output_reads();

    let result = run_at(
        &project,
        &mut slow,
        "r2",
        vec![row(1, 2, "new")],
        &bounds,
        &NeverCancelled,
        &mut time,
    );

    assert!(!matches!(&result, Ok((manifest, _)) if manifest.status == TerminalStatus::Succeeded));
    assert_eq!(store.output_reads() - before, 1, "no second file is read");
    assert_eq!(store.visible().objects, seed);
}

#[test]
fn a_moved_view_refuses_the_kept_files() {
    let project = project("moved", "parquet", "append_deduped");
    let mut store = Store::new("moved");
    let bounds = Bounds::records(4);
    let seed = commit(&project, &mut store, "r1", rows(1..=4, 1), &bounds);
    let mut racing = Interrupted::new(&store, Meanwhile::ViewMoves);

    let (manifest, _) = run_bounded(
        &project,
        &mut racing,
        "r2",
        vec![row(5, 2, "new")],
        &bounds,
        &NeverCancelled,
    )
    .unwrap();

    assert_eq!(manifest.status, TerminalStatus::Failed);
    assert_eq!(
        manifest.safe_error_code.as_deref(),
        Some("commit_concurrent_modification")
    );
    assert_eq!(store.visible().objects, seed[1..]);
}

#[test]
fn a_crash_between_record_and_pointer_leaves_the_old_table() {
    let project = project("publication", "parquet", "append_deduped");
    let mut store = Store::new("publication");
    let bounds = Bounds::records(4);
    let seed = commit(&project, &mut store, "r1", rows(1..=4, 1), &bounds);
    let mut failing = Interrupted::new(&store, Meanwhile::PublicationFails);

    let result = run_bounded(
        &project,
        &mut failing,
        "r2",
        vec![row(5, 2, "new")],
        &bounds,
        &NeverCancelled,
    );

    assert!(!matches!(&result, Ok((manifest, _)) if manifest.status == TerminalStatus::Succeeded));
    assert!(
        store.contains("commits/conn/r2/a1.json"),
        "the record was written"
    );
    assert_eq!(store.visible().objects, seed);

    // After the lease of the failed run, the next one merges by file as if it had not been.
    let mut later = Time::new("2026-11-01T01:10:00Z");
    let (manifest, _) = run_at(
        &project,
        &mut store,
        "r3",
        vec![row(5, 2, "new")],
        &bounds,
        &NeverCancelled,
        &mut later,
    )
    .expect("the next run commits");
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    let table = store.visible().objects;
    assert_eq!(table[..seed.len()], seed[..]);
    assert_eq!(records(&table), 5);
}

/// The files a stage reads of the table past `cursor`, and where it got to.
fn read_since(store: &mut Store, cursor: Option<&ViewCursor>) -> (Vec<ObjectRef>, ViewStep) {
    let mut read = Vec::new();
    let step = read_view_increment(
        store,
        "conn",
        STREAM,
        TIMEOUT,
        cursor,
        |_, _, batch| {
            read.extend_from_slice(batch);
            Ok::<(), CommitError>(())
        },
        |error| error,
    )
    .unwrap()
    .expect("a view");
    (read, step)
}

#[test]
fn a_stage_reads_only_the_new_files_after_new_keys() {
    let project = project("increment", "parquet", "append_deduped");
    let mut store = Store::new("increment");
    let bounds = Bounds::records(4);
    let seed = commit(&project, &mut store, "r1", rows(1..=4, 1), &bounds);
    let (read, first) = read_since(&mut store, None);
    assert_eq!(read, seed);

    let added = commit(&project, &mut store, "r2", rows(5..=6, 2), &bounds);
    let (read, second) = read_since(&mut store, Some(&first.cursor));
    assert!(!second.rewritten);
    assert_eq!(read, added[seed.len()..]);

    // A changed key replaces a file, so the stage reads the whole table again.
    let changed = commit(&project, &mut store, "r3", vec![row(1, 3, "new")], &bounds);
    let (read, third) = read_since(&mut store, Some(&second.cursor));
    assert!(third.rewritten);
    assert_eq!(read, changed);
}
