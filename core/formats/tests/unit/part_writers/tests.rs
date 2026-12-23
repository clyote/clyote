//! Parts written at once (`with_write_parallelism`), against the same sink writing in turn.
use crate::{BatchLimits, ConfiguredRecordSink, StagedObject};
use clyote_core::execution::{
    DestinationConfig, DestinationFormat, ExecutionError, ObjectPort, RecordSink, WriteMode,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// How long a write takes when the test gives its path no time of its own.
const PACE: Duration = Duration::from_millis(20);
const TIMEOUT: Duration = Duration::from_secs(7);

/// A store every handle of which writes into the same state.
#[derive(Clone, Default)]
struct Store(Arc<State>);

#[derive(Default)]
struct State {
    objects: Mutex<BTreeMap<String, Vec<u8>>>,
    /// Paths in the order their writes ended, failed ones too.
    ended: Mutex<Vec<String>>,
    timeouts: Mutex<Vec<Duration>>,
    writing: AtomicUsize,
    most_at_once: AtomicUsize,
    forks: AtomicUsize,
    /// How long a write of a path with this suffix takes; any other takes `PACE`.
    delays: Vec<(&'static str, Duration)>,
    /// What a write of a path with this suffix fails with.
    failures: Vec<(&'static str, ExecutionError)>,
}

impl Store {
    fn with(
        delays: Vec<(&'static str, Duration)>,
        failures: Vec<(&'static str, ExecutionError)>,
    ) -> Self {
        Self(Arc::new(State {
            delays,
            failures,
            ..State::default()
        }))
    }

    fn objects(&self) -> BTreeMap<String, Vec<u8>> {
        self.0.objects.lock().unwrap().clone()
    }

    fn ended(&self) -> Vec<String> {
        self.0.ended.lock().unwrap().clone()
    }

    fn writing(&self) -> usize {
        self.0.writing.load(Ordering::SeqCst)
    }

    fn most_at_once(&self) -> usize {
        self.0.most_at_once.load(Ordering::SeqCst)
    }

    fn forks(&self) -> usize {
        self.0.forks.load(Ordering::SeqCst)
    }
}

impl ObjectPort for Store {
    fn put(&mut self, path: &str, data: Vec<u8>, timeout: Duration) -> Result<u64, ExecutionError> {
        let state = &self.0;
        let writing = state.writing.fetch_add(1, Ordering::SeqCst) + 1;
        state.most_at_once.fetch_max(writing, Ordering::SeqCst);
        let delay = state
            .delays
            .iter()
            .find(|(suffix, _)| path.ends_with(suffix))
            .map_or(PACE, |(_, delay)| *delay);
        std::thread::sleep(delay);
        state.timeouts.lock().unwrap().push(timeout);
        let failure = state
            .failures
            .iter()
            .find(|(suffix, _)| path.ends_with(suffix))
            .map(|(_, error)| error.clone());
        if failure.is_none() {
            state.objects.lock().unwrap().insert(path.to_owned(), data);
        }
        state.ended.lock().unwrap().push(path.to_owned());
        state.writing.fetch_sub(1, Ordering::SeqCst);
        match failure {
            Some(error) => Err(error),
            // The same generation for the same name, whatever the order of the writes.
            None => Ok(
                u64::from_str_radix(&clyote_core::digest::sha256_hex(path)[..15], 16).unwrap() + 1,
            ),
        }
    }

    fn fork_for_writer(&self) -> Option<Box<dyn ObjectPort + Send>> {
        self.0.forks.fetch_add(1, Ordering::SeqCst);
        Some(Box::new(self.clone()))
    }
}

/// A store that hands out no other handle.
struct InTurn(Store);

impl ObjectPort for InTurn {
    fn put(&mut self, path: &str, data: Vec<u8>, timeout: Duration) -> Result<u64, ExecutionError> {
        self.0.put(path, data, timeout)
    }
}

/// A sink that cuts a part every four records.
fn open<O: ObjectPort>(
    store: O,
    format: DestinationFormat,
    writes: usize,
) -> ConfiguredRecordSink<O> {
    let destination = DestinationConfig {
        date_partitioning: None,
        bucket: "bucket".into(),
        prefix: "base".into(),
        format,
        write_mode: WriteMode::Append,
        schema: json!({"type":"object","properties":{"id":{"type":"integer"},"name":{"type":"string"}}}),
        stream_schemas: BTreeMap::new(),
        stream_overrides: Default::default(),
        stream_dirs: BTreeMap::new(),
        compact_every_runs: 1,
        incremental_merge: false,
        compression: clyote_core::execution::Compression::Default,
        reject_empty_overwrite: false,
    };
    ConfiguredRecordSink::new(
        store,
        &destination,
        "conn".into(),
        "run".into(),
        "attempt".into(),
        BatchLimits {
            records: 4,
            bytes: 16 * 1024 * 1024,
            upload_timeout: TIMEOUT,
        },
    )
    .unwrap()
    .with_write_parallelism(writes)
}

fn row(id: usize, bytes: usize) -> Value {
    let name: String = (0..bytes)
        .map(|at| char::from(b'a' + ((id + at) % 26) as u8))
        .collect();
    json!({"id":id,"name":name,"_clyote_record_json":"{}"})
}

fn rows(count: usize) -> Vec<Value> {
    (0..count).map(|id| row(id, 8)).collect()
}

/// The whole of a run of one page: what the page or the finish answers.
fn write_all<O: ObjectPort>(
    mut sink: ConfiguredRecordSink<O>,
    records: &[Value],
) -> Result<Vec<StagedObject>, ExecutionError> {
    sink.page(0, records)?;
    Ok(sink.finish()?.objects)
}

#[test]
fn eight_writes_at_once_stage_what_writes_in_turn_stage() {
    for format in [
        DestinationFormat::Jsonl,
        DestinationFormat::Csv,
        DestinationFormat::Parquet,
    ] {
        let run = |writes| {
            let store = Store::default();
            let mut sink = open(store.clone(), format, writes);
            // Two streams in turn, each ending with a part the finish writes.
            for (page, records) in rows(46).chunks(6).enumerate() {
                sink.page(page % 2, records).unwrap();
            }
            let objects = sink.finish().unwrap().objects;
            (store, objects)
        };
        let (in_turn, expected) = run(1);
        let (at_once, objects) = run(8);
        assert_eq!(expected.len(), 12);
        assert_eq!(objects, expected);
        assert_eq!(at_once.objects(), in_turn.objects());
        assert_eq!(in_turn.forks(), 0);
        assert_eq!(in_turn.most_at_once(), 1);
        assert!(at_once.most_at_once() > 1);
        assert_eq!(*at_once.0.timeouts.lock().unwrap(), vec![TIMEOUT; 12]);
    }
}

#[test]
fn the_list_keeps_the_order_the_parts_were_cut_in_when_the_first_write_ends_last() {
    let store = Store::with(vec![("part-00000.jsonl", PACE * 10)], Vec::new());
    let sink = open(store.clone(), DestinationFormat::Jsonl, 8);
    let objects = write_all(sink, &rows(32)).unwrap();
    assert_eq!(
        objects.iter().map(|object| object.part).collect::<Vec<_>>(),
        (0..8).collect::<Vec<_>>()
    );
    assert!(store.ended().last().unwrap().ends_with("part-00000.jsonl"));
}

#[test]
fn a_part_that_fails_first_in_the_middle_or_last_fails_the_sink_as_it_does_in_turn() {
    for writes in [1, 8] {
        for failing in ["part-00000.jsonl", "part-00003.jsonl", "part-00007.jsonl"] {
            for error in [ExecutionError::Sink, ExecutionError::Deadline] {
                let store = Store::with(Vec::new(), vec![(failing, error.clone())]);
                let sink = open(store.clone(), DestinationFormat::Jsonl, writes);
                assert_eq!(write_all(sink, &rows(32)), Err(error));
                assert_eq!(store.writing(), 0);
            }
        }
    }
}

#[test]
fn of_two_parts_that_fail_the_earlier_one_is_the_answer() {
    let store = Store::with(
        vec![
            ("part-00001.jsonl", PACE * 5),
            ("part-00005.jsonl", Duration::ZERO),
        ],
        vec![
            ("part-00001.jsonl", ExecutionError::Sink),
            ("part-00005.jsonl", ExecutionError::Deadline),
        ],
    );
    let sink = open(store, DestinationFormat::Jsonl, 8);
    assert_eq!(write_all(sink, &rows(32)), Err(ExecutionError::Sink));
}

#[test]
fn a_failed_write_stops_new_ones_and_every_later_call_gets_it() {
    let store = Store::with(
        vec![("part-00000.jsonl", Duration::ZERO)],
        vec![("part-00000.jsonl", ExecutionError::Sink)],
    );
    let mut sink = open(store.clone(), DestinationFormat::Jsonl, 2);
    assert_eq!(sink.page(0, &rows(80)), Err(ExecutionError::Sink));
    let written = store.ended().len();
    assert!(written < 20, "{written} of 20 parts were written");
    assert_eq!(sink.page(0, &rows(4)), Err(ExecutionError::Sink));
    assert_eq!(sink.finish().map(|_| ()), Err(ExecutionError::Sink));
    assert_eq!(store.ended().len(), written);
}

/// A cancelled run, a lost lease and a passed deadline drop their sink without finishing it.
#[test]
fn a_sink_dropped_with_writes_in_flight_has_ended_them_when_the_drop_returns() {
    let store = Store::with(vec![(".jsonl", PACE * 5)], Vec::new());
    let mut sink = open(store.clone(), DestinationFormat::Jsonl, 8);
    sink.page(0, &rows(16)).unwrap();
    assert!(store.ended().len() < 4);
    drop(sink);
    assert_eq!(store.writing(), 0);
    assert_eq!(store.ended().len(), 4);
    assert_eq!(store.objects().len(), 4);
}

#[test]
fn a_checkpoint_takes_its_parts_only_after_their_writes_ended() {
    let store = Store::with(vec![("part-00000.jsonl", PACE * 5)], Vec::new());
    let mut sink = open(store.clone(), DestinationFormat::Jsonl, 8)
        .with_checkpoints(true)
        .unwrap();
    sink.page(0, &rows(10)).unwrap();
    let taken = sink.take_checkpoint_objects(0).unwrap().unwrap();
    assert_eq!(store.writing(), 0);
    assert_eq!(
        taken.iter().map(|object| &object.path).collect::<Vec<_>>(),
        store.objects().keys().collect::<Vec<_>>()
    );
    assert_eq!(taken.len(), 3);

    let store = Store::with(Vec::new(), vec![("part-00002.jsonl", ExecutionError::Sink)]);
    let mut sink = open(store, DestinationFormat::Jsonl, 8)
        .with_checkpoints(true)
        .unwrap();
    sink.page(0, &rows(10)).unwrap();
    assert_eq!(
        sink.take_checkpoint_objects(0).map(|_| ()),
        Err(ExecutionError::Sink)
    );
}

#[test]
fn parts_being_written_stay_within_the_buffer_limit() {
    let store = Store::default();
    let mut sink = open(store.clone(), DestinationFormat::Jsonl, 8)
        .with_buffer_limit(40_000)
        .unwrap();
    let records = (0..64).map(|id| row(id, 2_000)).collect::<Vec<_>>();
    for page in records.chunks(4) {
        sink.page(0, page).unwrap();
    }
    let output = sink.finish().unwrap();
    assert_eq!(output.objects.len(), 16);
    assert!(output.buffer_metrics.peak_buffered_bytes <= 40_000);
    // About four parts of 8 to 16 KiB fit, so the limit holds the eight writes back.
    let most = store.most_at_once();
    assert!(most > 1 && most < 8, "{most} writes at once");
}

#[test]
fn a_store_that_forks_no_handle_is_written_in_turn() {
    let store = Store::default();
    let sink = open(InTurn(store.clone()), DestinationFormat::Jsonl, 8);
    assert_eq!(write_all(sink, &rows(32)).unwrap().len(), 8);
    assert_eq!(store.most_at_once(), 1);
    assert_eq!(*store.0.timeouts.lock().unwrap(), vec![TIMEOUT; 8]);
}
