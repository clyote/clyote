use super::*;
use crate::dedup::{deduplicate_current, merge_output_records_with_progress};
use crate::{BatchLimits, ConfiguredRecordSink, DedupSpill, StagedObject};
use clyote_core::dedup::CursorType;
use clyote_core::execution::{
    CompletingRecordSink, Compression, DeduplicationInput, DestinationConfig, ObjectPort,
    RecordSink, SinkCompletion, StreamDestinationOverride, WriteMode,
};
use clyote_core::output_contract::PAYLOAD_COLUMN;
use serde_json::json;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;

/// The committed objects, by path.
#[derive(Default)]
struct Reads(BTreeMap<String, Vec<u8>>);

impl DeduplicationProgress for Reads {
    fn checkpoint(&mut self) -> Result<(), ExecutionError> {
        Ok(())
    }

    fn bound_write_timeout(&mut self, requested: Duration) -> Result<Duration, ExecutionError> {
        Ok(requested)
    }

    fn read_committed(
        &mut self,
        object: &ObjectRef,
        _max_bytes: usize,
    ) -> Result<Vec<u8>, ExecutionError> {
        self.0
            .get(&object.path)
            .cloned()
            .ok_or(ExecutionError::Sink)
    }
}

fn schema() -> Value {
    json!({"type": "object", "properties": {
        "id": {"type": "integer"},
        "v": {"type": "string"},
    }})
}

fn row(id: u64, v: &str) -> Value {
    with_payload(json!({"id": id, "v": v}))
}

/// `row` with the column that every row holds by the time a sink takes it.
fn with_payload(mut row: Value) -> Value {
    row[PAYLOAD_COLUMN] = json!(format!("{{\"id\":{}}}", row["id"]));
    row
}

/// A view of JSON Lines objects under `schema`, one for each of `objects`, as a sink writes them.
fn view(reads: &mut Reads, schema: &Value, objects: &[Vec<Value>]) -> ByObjectStream {
    let objects = objects
        .iter()
        .enumerate()
        .flat_map(|(number, rows)| {
            write(
                reads,
                DestinationFormat::Jsonl,
                schema,
                &format!("view-{number}"),
                rows,
                rows.len(),
            )
        })
        .collect();
    ByObjectStream {
        name: "orders".to_owned(),
        objects,
        proven: false,
        schema_changed: false,
        whole_first: false,
    }
}

/// Every digest is the same, so only the full keys can tell two rows apart.
fn colliding(_: &[u8]) -> u128 {
    0
}

fn colliding_rule<'a>(schema: &'a Value, key: &'a [Vec<String>]) -> Rule<'a> {
    Rule {
        format: DestinationFormat::Jsonl,
        schema,
        primary_key: key,
        columns: KeyColumns::of(schema),
        cursor: None,
        digest: colliding,
        field_ids: None,
    }
}

#[test]
fn two_keys_with_one_digest_are_both_kept() {
    let (schema, key) = (schema(), vec![vec!["id".to_owned()]]);
    let rule = colliding_rule(&schema, &key);
    let mut reads = Reads::default();
    let stream = view(&mut reads, &schema, &[vec![row(1, "a"), row(2, "b")]]);
    let mut meter = RetainedMeter::unbounded();
    require_one_row_per_key(&rule, &stream, 2, &mut meter, &mut reads).unwrap();
    let winners =
        Winners::in_memory(&rule, vec![row(2, "changed"), row(3, "c")], &mut meter).unwrap();
    let mut written = Vec::new();

    let merged = merge(
        &rule,
        &stream,
        winners,
        &mut meter,
        &mut reads,
        &mut |_, row| {
            written.push(row);
            Ok(())
        },
    )
    .unwrap();

    assert_eq!(merged.replaced, [0]);
    assert_eq!(written, [row(1, "a"), row(2, "changed"), row(3, "c")]);
    assert_eq!((merged.run_rows, merged.copied_rows), (2, 1));
    assert_eq!(meter.used(), 0, "the merge releases every charge");
}

#[test]
fn a_key_in_two_objects_is_found_among_colliding_digests() {
    let (schema, key) = (schema(), vec![vec!["id".to_owned()]]);
    let rule = colliding_rule(&schema, &key);
    let mut reads = Reads::default();
    let stream = view(
        &mut reads,
        &schema,
        &[vec![row(1, "a"), row(2, "b")], vec![row(1, "again")]],
    );

    let refused = require_one_row_per_key(
        &rule,
        &stream,
        1,
        &mut RetainedMeter::unbounded(),
        &mut reads,
    );

    assert_eq!(refused, Err(ExecutionError::Budget));
}

/// An object kept from before a key column was widened holds the key in its old type.
#[test]
fn a_key_of_an_earlier_type_is_not_one_the_column_holds() {
    let schema = json!({"type": "object", "properties": {
        "id": {"type": "string"},
        "at": {"type": "string", "format": "date-time"},
    }});
    let columns = KeyColumns::of(&schema);
    let key = [vec!["id".to_owned()], vec!["at".to_owned()]];
    let now = json!({"id": "5", "at": "2026-01-01T00:00:00Z"});
    assert!(columns.holds_key(&now, &key));
    for earlier in [
        json!({"id": 5, "at": "2026-01-01T00:00:00Z"}),
        json!({"id": "5", "at": "2026-01-01"}),
    ] {
        assert!(!columns.holds_key(&earlier, &key), "{earlier}");
    }
}

fn rule<'a>(
    format: DestinationFormat,
    schema: &'a Value,
    key: &'a [Vec<String>],
    cursor: Option<&'a CursorColumn>,
) -> Rule<'a> {
    Rule {
        format,
        schema,
        primary_key: key,
        columns: KeyColumns::of(schema),
        cursor,
        digest: key_digest,
        field_ids: None,
    }
}

/// Merges `rows`, one for each key, into `stream`: what it did and the rows it wrote.
fn run(
    rule: &Rule<'_>,
    stream: &ByObjectStream,
    reads: &mut Reads,
    rows: Vec<Value>,
) -> (Merged, Vec<Value>) {
    let mut meter = RetainedMeter::unbounded();
    let winners = Winners::in_memory(rule, rows, &mut meter).unwrap();
    let mut written = Vec::new();
    let merged = merge(rule, stream, winners, &mut meter, reads, &mut |_, row| {
        written.push(row);
        Ok(())
    })
    .unwrap();
    (merged, written)
}

fn two_objects(reads: &mut Reads, schema: &Value) -> ByObjectStream {
    view(
        reads,
        schema,
        &[
            vec![row(1, "a"), row(2, "b")],
            vec![row(3, "c"), row(4, "d")],
        ],
    )
}

#[test]
fn only_the_file_of_a_changed_key_is_written_again() {
    let (schema, key) = (schema(), vec![vec!["id".to_owned()]]);
    let rule = rule(DestinationFormat::Jsonl, &schema, &key, None);
    let mut reads = Reads::default();
    let stream = two_objects(&mut reads, &schema);

    let (merged, written) = run(&rule, &stream, &mut reads, vec![row(3, "changed")]);

    assert_eq!(merged.replaced, [1]);
    assert_eq!(written, [row(4, "d"), row(3, "changed")]);
    assert_eq!((merged.read_objects, merged.read_rows), (2, 4));
}

#[test]
fn a_run_of_new_keys_keeps_every_file() {
    let (schema, key) = (schema(), vec![vec!["id".to_owned()]]);
    let rule = rule(DestinationFormat::Jsonl, &schema, &key, None);
    let mut reads = Reads::default();
    let stream = two_objects(&mut reads, &schema);

    let (merged, written) = run(&rule, &stream, &mut reads, vec![row(5, "e")]);

    assert!(merged.replaced.is_empty());
    assert_eq!(written, [row(5, "e")]);
}

#[test]
fn an_equal_row_touches_no_file() {
    let (schema, key) = (schema(), vec![vec!["id".to_owned()]]);
    let rule = rule(DestinationFormat::Jsonl, &schema, &key, None);
    let mut reads = Reads::default();
    let stream = two_objects(&mut reads, &schema);

    let (merged, written) = run(&rule, &stream, &mut reads, vec![row(3, "c")]);

    assert!(merged.replaced.is_empty());
    assert!(written.is_empty());
}

#[test]
fn a_lower_cursor_loses_and_touches_no_file() {
    let schema = json!({"type": "object", "properties": {
        "id": {"type": "integer"},
        "at": {"type": "integer"},
    }});
    let key = vec![vec!["id".to_owned()]];
    let cursor = CursorColumn {
        field: "at".to_owned(),
        kind: CursorType::Integer,
    };
    let rule = rule(DestinationFormat::Jsonl, &schema, &key, Some(&cursor));
    let mut reads = Reads::default();
    let committed = with_payload(json!({"id": 1, "at": 5}));
    let stream = view(&mut reads, &schema, &[vec![committed]]);
    let lower = with_payload(json!({"id": 1, "at": 4}));

    let (merged, written) = run(&rule, &stream, &mut reads, vec![lower]);

    assert!(merged.replaced.is_empty());
    assert!(written.is_empty());
}

#[test]
fn a_file_left_without_rows_leaves_the_table() {
    let (schema, key) = (schema(), vec![vec!["id".to_owned()]]);
    let rule = rule(DestinationFormat::Jsonl, &schema, &key, None);
    let mut reads = Reads::default();
    let stream = view(&mut reads, &schema, &[vec![row(1, "a")], vec![row(2, "b")]]);

    let (merged, written) = run(&rule, &stream, &mut reads, vec![row(1, "changed")]);

    assert_eq!(merged.replaced, [0]);
    assert_eq!(written, [row(1, "changed")]);
    assert_eq!(merged.copied_rows, 0);
}

#[test]
fn a_schema_change_writes_every_file_once() {
    let (schema, key) = (schema(), vec![vec!["id".to_owned()]]);
    let rule = rule(DestinationFormat::Jsonl, &schema, &key, None);
    let mut reads = Reads::default();
    let mut stream = two_objects(&mut reads, &schema);
    stream.schema_changed = true;

    let (merged, written) = run(&rule, &stream, &mut reads, Vec::new());

    assert_eq!(merged.replaced, [0, 1]);
    assert_eq!(written.len(), 4);
    assert_eq!(merged.copied_rows, 4);
}

#[test]
fn a_delete_row_of_change_capture_wins_its_key() {
    let schema = json!({"type": "object", "properties": {
        "id": {"type": "integer"},
        "v": {"type": "string"},
        "_clyote_cdc_op": {"type": "string"},
    }});
    let key = vec![vec!["id".to_owned()]];
    let rule = rule(DestinationFormat::Jsonl, &schema, &key, None);
    let mut reads = Reads::default();
    let stream = two_objects(&mut reads, &schema);
    let delete = with_payload(json!({"id": 1, "v": "a", "_clyote_cdc_op": "d"}));

    let (merged, written) = run(&rule, &stream, &mut reads, vec![delete.clone()]);

    assert_eq!(merged.replaced, [0]);
    assert_eq!(written.last(), Some(&delete));
}

#[test]
fn small_files_are_written_together_and_their_count_stays_bounded() {
    let (schema, key) = (schema(), vec![vec!["id".to_owned()]]);
    let rule = rule(DestinationFormat::Jsonl, &schema, &key, None);
    let mut reads = Reads::default();
    let first = (0..100).map(|id| row(id, "seed")).collect::<Vec<_>>();
    let mut stream = view(&mut reads, &schema, &[first]);
    for number in 0..500_u64 {
        let (merged, written) = run(&rule, &stream, &mut reads, vec![row(100 + number, "new")]);
        let mut objects = stream
            .objects
            .iter()
            .enumerate()
            .filter(|(place, _)| !merged.replaced.contains(place))
            .map(|(_, object)| object.clone())
            .collect::<Vec<_>>();
        objects.extend(write(
            &mut reads,
            DestinationFormat::Jsonl,
            &schema,
            &format!("run-{number}"),
            &written,
            1_000,
        ));
        stream.objects = objects;
        // At most 17 small files, and each other file holds half the rows of the first.
        assert!(
            stream.objects.len() <= SMALL_OBJECTS_KEPT + 1 + 600 / 50,
            "run {number} left {} files",
            stream.objects.len()
        );
    }
    let rows = stream
        .objects
        .iter()
        .map(|object| object.records)
        .sum::<u64>();
    assert_eq!(rows, 600);
}

/// Objects written by a sink, by path.
#[derive(Clone, Default)]
struct Written(Rc<RefCell<BTreeMap<String, Vec<u8>>>>);

impl ObjectPort for Written {
    fn put(&mut self, path: &str, data: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
        self.0.borrow_mut().insert(path.to_owned(), data);
        Ok(1)
    }
}

fn destination(
    format: DestinationFormat,
    write_mode: WriteMode,
    schema: &Value,
) -> DestinationConfig {
    DestinationConfig {
        date_partitioning: None,
        bucket: "bucket".to_owned(),
        prefix: "prefix".to_owned(),
        format,
        write_mode,
        schema: schema.clone(),
        stream_overrides: BTreeMap::new(),
        stream_schemas: BTreeMap::new(),
        stream_dirs: BTreeMap::new(),
        compact_every_runs: 1,
        incremental_merge: false,
        compression: Compression::Default,
        reject_empty_overwrite: false,
    }
}

/// A sink of the streams `selected` that puts what it stages in `written`.
fn sink(
    destination: &DestinationConfig,
    written: &Written,
    name: &str,
    selected: &[usize],
    per_object: usize,
) -> ConfiguredRecordSink<Written> {
    ConfiguredRecordSink::new_for_selection(
        written.clone(),
        destination,
        "conn".to_owned(),
        name.to_owned(),
        "attempt".to_owned(),
        BatchLimits {
            records: per_object,
            bytes: 1 << 20,
            upload_timeout: Duration::from_secs(1),
        },
        selected,
    )
    .unwrap()
    .with_buffer_limit(1 << 22)
    .unwrap()
}

/// Writes `rows` as the objects of one run, at most `per_object` in each.
fn write(
    reads: &mut Reads,
    format: DestinationFormat,
    schema: &Value,
    name: &str,
    rows: &[Value],
    per_object: usize,
) -> Vec<ObjectRef> {
    if rows.is_empty() {
        return Vec::new();
    }
    let written = Written::default();
    let destination = destination(format, WriteMode::Append, schema);
    let mut sink = sink(&destination, &written, name, &[0], per_object);
    for chunk in rows.chunks(per_object) {
        sink.page(0, chunk).unwrap();
    }
    let objects = sink
        .finish()
        .unwrap()
        .objects
        .into_iter()
        .map(StagedObject::object_ref)
        .collect::<Vec<_>>();
    for object in &objects {
        let bytes = written.0.borrow()[&object.path].clone();
        reads.0.insert(object.path.clone(), bytes);
    }
    objects
}

/// The rows of a view by key, which no two of its rows may share.
fn rows_by_key(rule: &Rule<'_>, reads: &mut Reads, objects: &[ObjectRef]) -> BTreeMap<u64, Value> {
    let mut rows = BTreeMap::new();
    for object in objects {
        let bytes = bytes::Bytes::from(reads.0[&object.path].clone());
        visit_object(
            rule,
            &bytes,
            &mut RetainedMeter::unbounded(),
            reads,
            &mut |_, row| {
                let id = row["id"].as_u64().unwrap();
                assert!(
                    rows.insert(id, row).is_none(),
                    "key {id} is twice in a view"
                );
                Ok(())
            },
        )
        .unwrap();
    }
    rows
}

#[test]
fn by_object_equals_the_whole_merge_over_random_runs() {
    let schema = json!({"type": "object", "required": ["id"], "properties": {
        "id": {"type": "integer"},
        "at": {"type": "integer"},
        "v": {"type": "string"},
    }});
    let key = vec![vec!["id".to_owned()]];
    let cursor = CursorColumn {
        field: "at".to_owned(),
        kind: CursorType::Integer,
    };
    let formats = [
        DestinationFormat::Parquet,
        DestinationFormat::Avro,
        DestinationFormat::Orc,
        DestinationFormat::Csv,
        DestinationFormat::Jsonl,
    ];
    for (number, format) in formats.into_iter().enumerate() {
        let mut state = (number as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut next = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        for sequence in 0..200 {
            let cursor = (sequence % 2 == 0).then_some(&cursor);
            let rule = rule(format, &schema, &key, cursor);
            let mut reads = Reads::default();
            let (mut whole, mut by_object) = (Vec::new(), Vec::new());
            for step in 0..5 {
                let count = next(6);
                let rows = (0..count)
                    .map(|_| {
                        let at = next(5);
                        with_payload(json!({
                            "id": next(12),
                            "at": (at < 4).then_some(at),
                            "v": format!("v{}", next(3)),
                        }))
                    })
                    .collect::<Vec<_>>();
                let name = format!("{sequence}-{step}");

                let committed = whole
                    .iter()
                    .map(|object: &ObjectRef| reads.0[&object.path].clone())
                    .collect::<Vec<_>>();
                let merged = merge_output_records_with_progress(
                    format,
                    &schema,
                    &committed,
                    &mut rows.clone(),
                    &key,
                    cursor,
                    1_000,
                    1 << 20,
                    &mut reads,
                    &mut RetainedMeter::unbounded(),
                    false,
                )
                .unwrap();
                whole = write(
                    &mut reads,
                    format,
                    &schema,
                    &format!("whole-{name}"),
                    &merged.rows,
                    1_000,
                );

                let winners = deduplicate_current(
                    &schema,
                    rows,
                    &key,
                    cursor,
                    1_000,
                    1 << 20,
                    &mut reads,
                    &mut RetainedMeter::unbounded(),
                )
                .unwrap();
                let stream = ByObjectStream {
                    name: "orders".to_owned(),
                    objects: by_object,
                    proven: true,
                    schema_changed: false,
                    whole_first: false,
                };
                let (merged, written) = run(&rule, &stream, &mut reads, winners.rows);
                by_object = stream
                    .objects
                    .into_iter()
                    .enumerate()
                    .filter(|(place, _)| !merged.replaced.contains(place))
                    .map(|(_, object)| object)
                    .collect();
                by_object.extend(write(
                    &mut reads,
                    format,
                    &schema,
                    &format!("object-{name}"),
                    &written,
                    3,
                ));

                assert_eq!(
                    rows_by_key(&rule, &mut reads, &by_object),
                    rows_by_key(&rule, &mut reads, &whole),
                    "{format:?}, sequence {sequence}, step {step}"
                );
            }
        }
    }
}

/// What ends the run of a deduplicated stream `index`, keyed on `id`.
fn input(
    index: usize,
    committed: Vec<Vec<u8>>,
    by_object: Option<ByObjectStream>,
    max_records: usize,
) -> DeduplicationInput {
    DeduplicationInput {
        committed_objects: (!committed.is_empty())
            .then_some((index, committed))
            .into_iter()
            .collect(),
        primary_keys: BTreeMap::from([(index, vec![vec!["id".to_owned()]])]),
        cursors: BTreeMap::new(),
        max_records,
        max_bytes: 1 << 20,
        by_object: by_object
            .map(|stream| (index, stream))
            .into_iter()
            .collect(),
    }
}

/// The bytes a run of `rows` stages for one deduplicated table, object by object.
fn staged(
    format: DestinationFormat,
    rows: &[Value],
    input: DeduplicationInput,
    spill: Option<&DedupSpill>,
    reads: &mut Reads,
) -> Vec<Vec<u8>> {
    let written = Written::default();
    let destination = destination(format, WriteMode::AppendDeduped, &schema());
    let mut sink = sink(&destination, &written, "run", &[0], 100)
        .with_dedup_spill(spill)
        .unwrap();
    sink.page(0, rows).unwrap();
    let completion = sink
        .finish_deduplicated_supervised_with_metrics(input, reads)
        .unwrap();
    completion
        .objects
        .iter()
        .map(|object| written.0.borrow()[&object.path].clone())
        .collect()
}

/// A spill directory of its own, holding at most `max_bytes`.
fn spill_directory(label: &str, max_bytes: u64) -> DedupSpill {
    let dir = std::env::temp_dir().join(format!(
        "clyote-by-object-unit-{}-{label}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    DedupSpill { dir, max_bytes }
}

/// The committed bytes of a view, as a whole merge is given them.
fn bytes_of(reads: &Reads, objects: &[ObjectRef]) -> Vec<Vec<u8>> {
    objects
        .iter()
        .map(|object| reads.0[&object.path].clone())
        .collect()
}

#[test]
fn a_table_that_fits_is_written_byte_for_byte_as_before() {
    let spill = spill_directory("fits", 1 << 20);
    // Avro is left out: the library draws the marker of each file at random.
    for format in [
        DestinationFormat::Parquet,
        DestinationFormat::Orc,
        DestinationFormat::Csv,
        DestinationFormat::Jsonl,
    ] {
        let mut reads = Reads::default();
        let seed = (0..6).map(|id| row(id, "seed")).collect::<Vec<_>>();
        let objects = write(&mut reads, format, &schema(), "seed", &seed, 2);
        let committed = bytes_of(&reads, &objects);
        let rows = [row(1, "changed"), row(6, "new")];
        let offered = ByObjectStream {
            name: "orders".to_owned(),
            objects,
            proven: true,
            schema_changed: false,
            whole_first: true,
        };
        for spill in [None, Some(&spill)] {
            let before = input(0, committed.clone(), None, 1_000);
            let after = input(0, committed.clone(), Some(offered.clone()), 1_000);
            assert_eq!(
                staged(format, &rows, after, spill, &mut reads),
                staged(format, &rows, before, spill, &mut reads),
                "{format:?}, spill {}",
                spill.is_some()
            );
        }
    }
    std::fs::remove_dir_all(&spill.dir).unwrap();
}

#[test]
fn the_spill_holds_only_the_rows_of_the_run() {
    let mut reads = Reads::default();
    let long = "n".repeat(200);
    // Sixteen rows of over 200 bytes are past the cap, a run of one row is far under it.
    let stream = view(
        &mut reads,
        &schema(),
        &[(0..16).map(|id| row(id, &long)).collect()],
    );
    let spill = spill_directory("run-rows", 2_000);
    let destination = destination(
        DestinationFormat::Jsonl,
        WriteMode::AppendDeduped,
        &schema(),
    );
    let finish = |input: DeduplicationInput, reads: &mut Reads| {
        let written = Written::default();
        let mut sink = sink(&destination, &written, "run", &[0], 100)
            .with_dedup_spill(Some(&spill))
            .unwrap();
        sink.page(0, &[row(16, &long)]).unwrap();
        sink.finish_deduplicated_supervised_with_metrics(input, reads)
    };

    let committed = bytes_of(&reads, &stream.objects);
    let whole = finish(input(0, committed, None, 1_000), &mut reads);
    assert!(
        matches!(whole, Err(ExecutionError::DedupSpillCapExceeded)),
        "the table does not fit the spill"
    );
    let completion: SinkCompletion =
        finish(input(0, Vec::new(), Some(stream), 1_000), &mut reads).unwrap();

    assert_eq!(completion.incremental, BTreeMap::from([(0, Vec::new())]));
    assert_eq!(
        completion
            .objects
            .iter()
            .map(|object| object.records)
            .sum::<u64>(),
        1
    );
    std::fs::remove_dir_all(&spill.dir).unwrap();
}

#[test]
fn without_a_spill_directory_the_run_rows_stay_in_the_buffer() {
    let mut reads = Reads::default();
    let objects = (0..200).map(|id| vec![row(id, "seed")]).collect::<Vec<_>>();
    let stream = view(&mut reads, &schema(), &objects);
    let destination = destination(
        DestinationFormat::Jsonl,
        WriteMode::AppendDeduped,
        &schema(),
    );
    // Room for the rows of the run and one file, not for the two hundred rows of the table.
    let finish = |input: DeduplicationInput, reads: &mut Reads| {
        let written = Written::default();
        let mut sink = sink(&destination, &written, "run", &[0], 100)
            .with_buffer_limit(16 * 1024)
            .unwrap();
        sink.page(0, &[row(3, "changed"), row(200, "new")]).unwrap();
        sink.finish_deduplicated_supervised_with_metrics(input, reads)
    };

    let committed = bytes_of(&reads, &stream.objects);
    let whole = finish(input(0, committed, None, 1_000), &mut reads);
    assert!(whole.is_err(), "the table does not fit the buffer");
    let completion = finish(input(0, Vec::new(), Some(stream), 1_000), &mut reads).unwrap();

    assert_eq!(completion.incremental, BTreeMap::from([(0, vec![3])]));
    assert_eq!(
        completion
            .objects
            .iter()
            .map(|object| object.records)
            .sum::<u64>(),
        2
    );
}

#[test]
fn a_mixed_run_counts_only_its_own_rows() {
    let mut reads = Reads::default();
    let stream = view(
        &mut reads,
        &schema(),
        &[(0..10).map(|id| row(id, "seed")).collect()],
    );
    let mut destination = destination(DestinationFormat::Jsonl, WriteMode::Append, &schema());
    destination.stream_overrides.insert(
        1,
        StreamDestinationOverride {
            write_mode: Some(WriteMode::AppendDeduped),
            date_partitioning: None,
        },
    );
    let written = Written::default();
    let mut sink = sink(&destination, &written, "mixed", &[0, 1], 100);
    sink.page(0, &[row(20, "a"), row(21, "b")]).unwrap();
    sink.page(1, &[row(3, "changed")]).unwrap();

    // Twelve rows are staged and nine of them are copied: the run brought three of its four.
    let completion = sink
        .finish_deduplicated_supervised_with_metrics(
            input(1, Vec::new(), Some(stream), 4),
            &mut reads,
        )
        .unwrap();

    assert_eq!(completion.incremental, BTreeMap::from([(1, vec![0])]));
    assert_eq!(
        completion
            .objects
            .iter()
            .map(|object| object.records)
            .sum::<u64>(),
        12
    );
}

/// Counts the spill files under `dir` each time a committed object is read.
struct Watching {
    reads: Reads,
    dir: std::path::PathBuf,
    seen: Vec<(String, usize)>,
}

fn files_under(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            if path.is_dir() { files_under(&path) } else { 1 }
        })
        .sum()
}

impl DeduplicationProgress for Watching {
    fn checkpoint(&mut self) -> Result<(), ExecutionError> {
        Ok(())
    }

    fn bound_write_timeout(&mut self, requested: Duration) -> Result<Duration, ExecutionError> {
        Ok(requested)
    }

    fn read_committed(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
    ) -> Result<Vec<u8>, ExecutionError> {
        self.seen
            .push((object.path.clone(), files_under(&self.dir)));
        self.reads.read_committed(object, max_bytes)
    }
}

#[test]
fn the_winners_of_a_merged_stream_leave_the_spill_directory() {
    let mut reads = Reads::default();
    let mut views = BTreeMap::new();
    let mut last = String::new();
    for (index, name) in ["orders", "customer"].into_iter().enumerate() {
        let format = DestinationFormat::Jsonl;
        let seed = [row(1, "seed"), row(2, "seed")];
        let objects = write(&mut reads, format, &schema(), name, &seed, 2);
        last = objects[0].path.clone();
        views.insert(
            index,
            ByObjectStream {
                name: name.to_owned(),
                objects,
                proven: true,
                schema_changed: false,
                whole_first: false,
            },
        );
    }
    let spill = spill_directory("winners", 1 << 20);
    let destination = destination(
        DestinationFormat::Jsonl,
        WriteMode::AppendDeduped,
        &schema(),
    );
    let written = Written::default();
    let mut sink = sink(&destination, &written, "run", &[0, 1], 100)
        .with_dedup_spill(Some(&spill))
        .unwrap();
    sink.page(0, &[row(1, "changed")]).unwrap();
    sink.page(1, &[row(2, "changed")]).unwrap();
    let mut input = input(0, Vec::new(), None, 1_000);
    input.primary_keys.insert(1, vec![vec!["id".to_owned()]]);
    input.by_object = views;
    let mut watching = Watching {
        reads,
        dir: spill.dir.clone(),
        seen: Vec::new(),
    };

    sink.finish_deduplicated_supervised_with_metrics(input, &mut watching)
        .unwrap();

    let of_the_last = watching
        .seen
        .iter()
        .filter(|(path, _)| *path == last)
        .map(|(_, files)| *files)
        .collect::<Vec<_>>();
    assert_eq!(of_the_last, [1], "only its own winners are on disk");
    std::fs::remove_dir_all(&spill.dir).unwrap();
}

#[test]
fn the_reader_of_a_committed_object_shares_its_bytes() {
    let (schema, key) = (schema(), vec![vec!["id".to_owned()]]);
    for format in [DestinationFormat::Parquet, DestinationFormat::Orc] {
        let mut reads = Reads::default();
        let objects = write(&mut reads, format, &schema, "shared", &[row(1, "a")], 1);
        let bytes = bytes::Bytes::from(reads.0[&objects[0].path].clone());
        let mut rule = colliding_rule(&schema, &key);
        rule.format = format;
        let mut shared = false;

        visit_object(
            &rule,
            &bytes,
            &mut RetainedMeter::unbounded(),
            &mut reads,
            &mut |_, _| {
                shared = !bytes.is_unique();
                Ok(())
            },
        )
        .unwrap();

        assert!(shared, "{format:?}: the reader holds a copy");
    }
}

#[test]
fn run_rows_that_fill_most_of_the_buffer_are_merged_by_object() {
    let mut reads = Reads::default();
    let seed = (0..20).map(|id| vec![row(id, "seed")]).collect::<Vec<_>>();
    let stream = ByObjectStream {
        proven: true,
        whole_first: true,
        ..view(&mut reads, &schema(), &seed)
    };
    let long = "n".repeat(2_000);
    let rows = (20..36).map(|id| row(id, &long)).collect::<Vec<_>>();
    // The run's rows take four fifths of the buffer: the table does not fit beside them, and the
    // rows on their way to the writer only if they are not counted a second time.
    let limit = rows.iter().map(retained_value_bytes).sum::<usize>() * 5 / 4;
    let destination = destination(
        DestinationFormat::Jsonl,
        WriteMode::AppendDeduped,
        &schema(),
    );
    let written = Written::default();
    let mut sink = sink(&destination, &written, "run", &[0], 100)
        .with_buffer_limit(limit)
        .unwrap();
    sink.page(0, &rows).unwrap();
    let committed = bytes_of(&reads, &stream.objects);

    let completion = sink
        .finish_deduplicated_supervised_with_metrics(
            input(0, committed, Some(stream), 1_000),
            &mut reads,
        )
        .unwrap();

    assert_eq!(completion.incremental, BTreeMap::from([(0, Vec::new())]));
    assert_eq!(
        completion
            .objects
            .iter()
            .map(|object| object.records)
            .sum::<u64>(),
        16
    );
}
