use super::*;
use serde_json::json;
use std::collections::BTreeMap;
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
    json!({"id": id, "v": v})
}

/// A view of JSON Lines objects, one for each of `objects`.
fn view(reads: &mut Reads, objects: &[Vec<Value>]) -> ByObjectStream {
    let objects = objects
        .iter()
        .enumerate()
        .map(|(number, rows)| {
            let path = format!("part-{number}");
            let bytes = rows
                .iter()
                .map(|row| format!("{row}\n"))
                .collect::<String>()
                .into_bytes();
            let reference = ObjectRef {
                path: path.clone(),
                generation: 1,
                sha256: "0".repeat(64),
                bytes: bytes.len() as u64,
                records: rows.len() as u64,
            };
            reads.0.insert(path, bytes);
            reference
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
    }
}

#[test]
fn two_keys_with_one_digest_are_both_kept() {
    let (schema, key) = (schema(), vec![vec!["id".to_owned()]]);
    let rule = colliding_rule(&schema, &key);
    let mut reads = Reads::default();
    let stream = view(&mut reads, &[vec![row(1, "a"), row(2, "b")]]);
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
