//! What the records of the earlier runs say of the streams that waited, and what reading them costs.
use super::super::tests::*;
use super::super::*;
use super::*;
use std::collections::BTreeMap;

const STREAMS: [&str; 3] = ["a", "b", "c"];
const TIME: Duration = Duration::from_secs(5);

/// A Pipeline of the streams [`STREAMS`], run by run.
struct Pipeline {
    store: MemoryStore,
    pointer: CommitPointer,
    /// How often each stream moved.
    position: BTreeMap<String, u32>,
    runs: usize,
}

/// What a run did with its streams.
#[derive(Clone, Copy, Default)]
struct Did<'a> {
    moved: &'a [&'a str],
    ended: &'a [&'a str],
    left: bool,
    writes: bool,
}

/// It filled up with `moved`.
fn left<'a>(moved: &'a [&'a str]) -> Did<'a> {
    Did {
        moved,
        left: true,
        ..Did::default()
    }
}

impl Pipeline {
    fn new() -> Self {
        Self {
            store: MemoryStore::default(),
            pointer: CommitPointer::empty(),
            position: STREAMS.iter().map(|name| ((*name).to_owned(), 0)).collect(),
            runs: 0,
        }
    }

    fn boundaries(&self) -> BTreeMap<String, String> {
        self.position
            .iter()
            .map(|(stream, at)| (stream.clone(), format!("{at:064}")))
            .collect()
    }

    fn put(&mut self, path: &str, bytes: Vec<u8>) -> ObjectRef {
        let generation = self
            .store
            .create_immutable(path, bytes.clone(), TIME)
            .unwrap();
        ObjectRef {
            path: path.into(),
            generation,
            sha256: crate::digest::sha256_hex(&bytes),
            bytes: bytes.len() as u64,
            records: 0,
        }
    }

    fn commit(&mut self, did: Did<'_>) {
        self.runs += 1;
        let run_id = format!("run-{}", self.runs);
        let names = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect();
        let record = PreparedCommitRecord {
            destination_buffer_peak_bytes: None,
            memory_estimate: None,
            continuation: BTreeMap::new(),
            run_progress: None,
            ended_streams: names(did.ended),
            schema_version: POINTER_SCHEMA_VERSION,
            pipeline_id: "conn".into(),
            run_id: run_id.clone(),
            attempt_id: "attempt".into(),
            streams: vec![PreparedStream {
                source_schema_observation: None,
                pipeline_id: "conn".into(),
                run_id: run_id.clone(),
                attempt_id: "attempt".into(),
                stream: "a".into(),
                identity: identity("schema", "avro"),
                mode: WriteMode::Append,
                source_mode: SourceSyncMode::Incremental,
                cursor_checkpoint: None,
                expected_pointer_generation: Some(1),
                objects: Vec::new(),
                evolves_from: None,
                windows_remaining: did.left,
                partition_states_evicted: 0,
                dedup_delta: false,
                kept_objects: Vec::new(),
                deduplicated_by: None,
            }],
            resolved_secret_versions: BTreeMap::new(),
            created_at: Some(now()),
            finished_at: Some(now()),
            manifest_inputs: test_manifest_inputs(names(&STREAMS)),
            cursor_boundaries: self.boundaries(),
            carried: BTreeMap::new(),
        };
        let path = format!("commits/conn/{run_id}/attempt.json");
        let reference = self.put(&path, serde_json::to_vec(&record).unwrap());
        for stream in STREAMS {
            let wrote = did.writes && did.moved.contains(&stream);
            self.pointer.history.push(CommittedRun {
                source_schema_observation: None,
                run_id: run_id.clone(),
                attempt_id: "attempt".into(),
                stream: stream.into(),
                mode: WriteMode::Append,
                source_mode: SourceSyncMode::Incremental,
                objects: wrote.then(|| reference.clone()).into_iter().collect(),
                prepared_record: Some(reference.clone()),
                repair_id: None,
            });
        }
        self.pointer.terminal_outcomes.push(reference);
        for stream in did.moved {
            *self.position.get_mut(*stream).unwrap() += 1;
        }
    }

    fn fail(&mut self) {
        self.runs += 1;
        let path = format!("outcomes/conn/run-{}/attempt.json", self.runs);
        let reference = self.put(&path, b"{}".to_vec());
        self.pointer.terminal_outcomes.push(reference);
    }

    /// What the next run learns, and how many records it reads for it.
    fn turns_of(&mut self, streams: &[&str]) -> (StreamTurns, usize) {
        self.pointer.active_run = Some(ActiveRun {
            repair_id: None,
            source_schema_observations: Default::default(),
            run_id: "next".into(),
            attempt_id: "attempt".into(),
            owner: "worker".into(),
            fence: 1,
            lease_deadline: now(),
            created_at: Some(now()),
            manifest_inputs: ManifestInputs::default(),
            cursor_boundaries: self.boundaries(),
            resolved_secret_versions: BTreeMap::new(),
        });
        let earlier = EarlierRuns::of(&self.pointer, streams);
        let before = self.store.read_calls;
        let turns = earlier.turns(&mut self.store, "conn", streams, TIME);
        (turns, self.store.read_calls - before)
    }

    fn waited(&mut self) -> Vec<usize> {
        self.turns_of(&STREAMS).0.waited
    }

    /// The bytes of the record of run number `run`.
    fn record(&mut self, run: usize) -> &mut VersionedObject {
        let path = format!("commits/conn/run-{run}/attempt.json");
        self.store.objects.get_mut(&path).unwrap()
    }
}

#[test]
fn a_stream_waits_while_runs_leave_it_where_it_is() {
    let mut pipeline = Pipeline::new();
    assert_eq!(
        pipeline.turns_of(&STREAMS),
        (
            StreamTurns {
                waited: vec![0; 3],
                failed: 0
            },
            0
        )
    );
    pipeline.commit(left(&["a"]));
    assert_eq!(pipeline.waited(), [0, 1, 1]);
    pipeline.commit(left(&["b"]));
    assert_eq!(pipeline.waited(), [1, 0, 2]);
    pipeline.commit(left(&["a"]));
    // `c` waited in all three, and two records are enough to put it first.
    assert_eq!(pipeline.waited(), [0, 1, 2]);
}

#[test]
fn a_stream_read_to_its_end_does_not_wait() {
    let mut pipeline = Pipeline::new();
    // `b` had nothing new, which is an end, and `c` was not reached.
    pipeline.commit(Did {
        ended: &["b"],
        ..left(&["a"])
    });
    assert_eq!(pipeline.waited(), [0, 0, 1]);
}

#[test]
fn a_run_that_left_no_work_ends_the_count_after_one_record() {
    let mut pipeline = Pipeline::new();
    pipeline.commit(left(&["a"]));
    pipeline.commit(Did::default());
    let (turns, reads) = pipeline.turns_of(&STREAMS);
    assert_eq!((turns.waited, reads), (vec![0; 3], 1));
}

#[test]
fn nothing_is_read_when_no_stream_can_have_waited() {
    // One stream with a cursor has no order.
    let mut pipeline = Pipeline::new();
    pipeline.commit(left(&["a"]));
    assert_eq!(
        pipeline.turns_of(&["a"]),
        (
            StreamTurns {
                waited: vec![0],
                failed: 0
            },
            0
        )
    );
    // Each stream wrote rows in the last run: the pointer says that by itself.
    pipeline.commit(Did {
        writes: true,
        ..left(&STREAMS)
    });
    let (turns, reads) = pipeline.turns_of(&STREAMS);
    assert_eq!((turns.waited, reads), (vec![0; 3], 0));
}

#[test]
fn the_walk_back_stops_at_the_record_that_leaves_one_stream_in_the_lead() {
    let mut pipeline = Pipeline::new();
    for stream in ["b", "b", "b", "a", "b"] {
        pipeline.commit(left(&[stream]));
    }
    let (turns, reads) = pipeline.turns_of(&STREAMS);
    assert_eq!((turns.waited, reads), (vec![1, 0, 2], 2));
    // The runs of a chain all begin with one stream, so a walk back passes a whole chain.
    let mut pipeline = Pipeline::new();
    for stream in ["a"; 10].into_iter().chain(["b"; 10]) {
        pipeline.commit(left(&[stream]));
    }
    let (turns, reads) = pipeline.turns_of(&STREAMS);
    assert_eq!((turns.waited, reads), (vec![10, 0, 11], 11));
}

#[test]
fn the_walk_back_reads_no_more_than_64_records() {
    // Two streams that never move are not told apart, however far back it goes.
    let mut pipeline = Pipeline::new();
    for _ in 0..100 {
        pipeline.commit(left(&["a"]));
    }
    let (turns, reads) = pipeline.turns_of(&STREAMS);
    assert_eq!((turns.waited, reads), (vec![0, 64, 64], 64));
    // Three streams are told apart after chains of 63 runs, which takes all of them, and no longer
    // after chains of 64.
    for (max_runs, waited) in [(63, [63, 0, 64]), (64, [64, 0, 64])] {
        let mut pipeline = Pipeline::new();
        for stream in ["a", "b"] {
            for _ in 0..max_runs {
                pipeline.commit(left(&[stream]));
            }
        }
        let (turns, reads) = pipeline.turns_of(&STREAMS);
        assert_eq!((turns.waited, reads), (waited.to_vec(), 64));
    }
}

/// What the pointer shows by itself and the early stop spare reads and never change the order,
/// whatever streams began the last commands and however many runs each of them made.
#[test]
fn the_order_is_the_one_of_the_whole_count() {
    const COMMANDS: u32 = 4;
    let order = |waited: &[usize]| {
        let mut order: Vec<usize> = (0..STREAMS.len()).collect();
        order.sort_by_key(|stream| std::cmp::Reverse(waited[*stream]));
        order
    };
    for max_runs in [1, 2, 3, 4, 10] {
        for case in 0..STREAMS.len().pow(COMMANDS) {
            for writes in [false, true] {
                let mut pipeline = Pipeline::new();
                let mut whole = vec![0_usize; STREAMS.len()];
                let mut rest = case;
                for _ in 0..COMMANDS {
                    let moved = rest % STREAMS.len();
                    rest /= STREAMS.len();
                    for _ in 0..max_runs {
                        pipeline.commit(Did {
                            writes,
                            ..left(&[STREAMS[moved]])
                        });
                        for (stream, waited) in whole.iter_mut().enumerate() {
                            *waited = if stream == moved { 0 } else { *waited + 1 };
                        }
                    }
                }
                let (turns, _) = pipeline.turns_of(&STREAMS);
                assert_eq!(
                    order(&turns.waited),
                    order(&whole),
                    "{max_runs} {case} {whole:?} {turns:?}"
                );
            }
        }
    }
}

#[test]
fn the_runs_that_failed_since_the_last_commit_are_counted() {
    let mut pipeline = Pipeline::new();
    pipeline.fail();
    pipeline.commit(left(&["a"]));
    assert_eq!(pipeline.turns_of(&STREAMS).0.failed, 0);
    pipeline.fail();
    pipeline.fail();
    let (turns, _) = pipeline.turns_of(&STREAMS);
    // A failed run moved nothing, so what waited before it still does.
    assert_eq!((turns.waited, turns.failed), (vec![0, 1, 1], 2));
    // Before the first commit as well, and without a read.
    let mut pipeline = Pipeline::new();
    pipeline.fail();
    assert_eq!(
        pipeline.turns_of(&STREAMS),
        (
            StreamTurns {
                waited: vec![0; 3],
                failed: 1
            },
            0
        )
    );
}

#[test]
fn a_repair_is_not_a_run_that_left_a_stream_waiting() {
    let mut pipeline = Pipeline::new();
    pipeline.commit(left(&["a"]));
    pipeline.commit(left(&["a"]));
    let entries = pipeline.pointer.history.len();
    for entry in &mut pipeline.pointer.history[entries - STREAMS.len()..] {
        entry.repair_id = Some("repair".into());
    }
    pipeline.position.insert("a".into(), 1);
    assert_eq!(pipeline.waited(), [0, 1, 1]);
}

#[test]
fn a_record_that_does_not_read_ends_the_count_and_never_the_run() {
    let spoilt: [fn(&mut Pipeline); 4] = [
        // Missing.
        |pipeline| {
            drop(
                pipeline
                    .store
                    .objects
                    .remove("commits/conn/run-1/attempt.json"),
            )
        },
        // Not the bytes the pointer names.
        |pipeline| pipeline.record(1).bytes = b"{}".to_vec(),
        // Of another release: these fields are not in it.
        |pipeline| {
            let object = pipeline.record(1);
            let mut record: serde_json::Value = serde_json::from_slice(&object.bytes).unwrap();
            record["streams"][0]
                .as_object_mut()
                .unwrap()
                .remove("windows_remaining");
            object.bytes = serde_json::to_vec(&record).unwrap();
            let (bytes, sha256) = (
                object.bytes.len() as u64,
                crate::digest::sha256_hex(&object.bytes),
            );
            for entry in &mut pipeline.pointer.history[..STREAMS.len()] {
                let reference = entry.prepared_record.as_mut().unwrap();
                (reference.bytes, reference.sha256) = (bytes, sha256.clone());
            }
        },
        // An entry older than the reference to its record.
        |pipeline| {
            for entry in &mut pipeline.pointer.history[..STREAMS.len()] {
                entry.prepared_record = None;
            }
        },
    ];
    for spoil in spoilt {
        let mut pipeline = Pipeline::new();
        pipeline.commit(left(&["a"]));
        pipeline.commit(left(&["a"]));
        assert_eq!(pipeline.waited(), [0, 2, 2]);
        spoil(&mut pipeline);
        assert_eq!(pipeline.waited(), [0, 1, 1]);
    }
    // A store that fails at the first record.
    let mut pipeline = Pipeline::new();
    pipeline.commit(left(&["a"]));
    pipeline.store.fail_read_on = Some(pipeline.store.read_calls + 1);
    assert_eq!(pipeline.waited(), [0; 3]);
}
