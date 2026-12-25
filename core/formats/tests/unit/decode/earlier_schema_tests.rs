//! Objects written under an earlier schema of a view, read under the view's schema, in every
//! format, by each reader of committed objects.
use crate::{
    AvroRecordSink, BatchLimits, CsvRecordSink, JsonlRecordSink, OrcRecordSink, ParquetRecordSink,
    committed_records_batch, decode_committed_batches, decode_committed_records,
    decode_committed_records_batched, merge_output_records,
};
use clyote_core::execution::{DestinationFormat, ExecutionError, ObjectPort, RecordSink};
use clyote_core::mapping::Mapper;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const MAX_BYTES: usize = 16 * 1024 * 1024;
const MEMORY: usize = 64 << 20;

const FORMATS: [(DestinationFormat, &str); 5] = [
    (DestinationFormat::Parquet, "parquet"),
    (DestinationFormat::Avro, "avro"),
    (DestinationFormat::Orc, "orc"),
    (DestinationFormat::Csv, "csv"),
    (DestinationFormat::Jsonl, "jsonl"),
];

#[derive(Clone, Default)]
struct Objects(Arc<Mutex<Vec<Vec<u8>>>>);

impl ObjectPort for Objects {
    fn put(
        &mut self,
        _path: &str,
        data: Vec<u8>,
        _timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        let mut objects = self.0.lock().unwrap();
        objects.push(data);
        Ok(objects.len() as u64)
    }
}

fn mapper(declared: &Value, format: &str) -> Mapper {
    Mapper::compile_with_metadata(declared, format).unwrap()
}

/// One object of `records`, as a run under the schema `declared` wrote it.
fn object(format: DestinationFormat, name: &str, declared: &Value, records: &[Value]) -> Vec<u8> {
    let mapper = mapper(declared, name);
    let extracted_at = chrono::DateTime::parse_from_rfc3339("2026-11-18T00:00:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let rows: Vec<Value> = records
        .iter()
        .enumerate()
        .map(|(index, record)| {
            mapper
                .map_record_with_metadata(0, index, record, extracted_at, &[])
                .unwrap()
        })
        .collect();
    let store = Objects::default();
    let limits = BatchLimits {
        records: 100,
        bytes: MAX_BYTES,
        upload_timeout: Duration::from_secs(1),
    };
    macro_rules! written_by {
        ($sink:ident) => {{
            let mut sink = $sink::new(
                store.clone(),
                "base".into(),
                "pipeline".into(),
                "run".into(),
                "attempt".into(),
                mapper.format_schema(),
                limits,
            )
            .unwrap();
            sink.page(0, &rows).unwrap();
            sink.finish().unwrap();
        }};
    }
    match format {
        DestinationFormat::Parquet => written_by!(ParquetRecordSink),
        DestinationFormat::Avro => written_by!(AvroRecordSink),
        DestinationFormat::Orc => written_by!(OrcRecordSink),
        DestinationFormat::Csv => written_by!(CsvRecordSink),
        DestinationFormat::Jsonl => written_by!(JsonlRecordSink),
    }
    let mut objects = store.0.lock().unwrap();
    assert_eq!(objects.len(), 1);
    objects.remove(0)
}

/// The rows of `bytes` as the view of the schema `declared` reads them.
fn read(
    format: DestinationFormat,
    name: &str,
    bytes: &[u8],
    declared: &Value,
) -> Result<Vec<Value>, ExecutionError> {
    let mapper = mapper(declared, name);
    decode_committed_records(
        format,
        bytes,
        mapper.identity_document(),
        &mapper.identity(),
        MAX_BYTES,
        100,
        MEMORY,
    )
}

/// The batched rows and the typed batches agree with [`read`].
fn assert_every_reader_agrees(
    format: DestinationFormat,
    name: &str,
    bytes: &[u8],
    declared: &Value,
    rows: &[Value],
) {
    let mapper = mapper(declared, name);
    let mut batched = Vec::new();
    decode_committed_records_batched(
        format,
        bytes,
        mapper.identity_document(),
        &mapper.identity(),
        MAX_BYTES,
        100,
        MEMORY,
        100,
        |batch| {
            batched.extend_from_slice(batch);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(batched, rows, "{name}");

    let mut batches = Vec::new();
    let count = decode_committed_batches(
        format,
        bytes.to_vec(),
        mapper.identity_document(),
        &mapper.identity(),
        MAX_BYTES,
        100,
        MEMORY,
        100,
        |batch| {
            batches.push(batch.clone());
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(count, rows.len() as u64, "{name}");
    let typed =
        committed_records_batch(format, mapper.identity_document(), &mapper.identity(), rows)
            .unwrap();
    assert_eq!(batches, [typed], "{name}");
}

/// The rows a deduplicated write reads from `bytes` under the schema `declared`, in key order.
fn merged(format: DestinationFormat, name: &str, bytes: &[u8], declared: &Value) -> Vec<Value> {
    merge_output_records(
        format,
        mapper(declared, name).format_schema(),
        &[bytes.to_vec()],
        Vec::new(),
        &[vec!["id".to_owned()]],
        None,
        100,
        MAX_BYTES,
    )
    .unwrap()
}

fn declared(required: &[&str], properties: &Value) -> Value {
    json!({"type": "object", "required": required, "properties": properties})
}

fn with_city() -> Value {
    declared(
        &["id"],
        &json!({
            "id": {"type": "integer"},
            "city": {"type": "string"},
            "name": {"type": "string"}
        }),
    )
}

fn orders() -> [Value; 2] {
    [
        json!({"id": 1, "city": "Recife", "name": "Ana"}),
        json!({"id": 2, "city": null, "name": "Bia"}),
    ]
}

#[test]
fn a_column_the_schema_no_longer_has_is_left_out_in_every_format() {
    let without = declared(
        &["id"],
        &json!({"id": {"type": "integer"}, "name": {"type": "string"}}),
    );
    for (format, name) in FORMATS {
        let bytes = object(format, name, &with_city(), &orders());
        let rows = read(format, name, &bytes, &without).unwrap();
        assert_eq!(rows.len(), 2, "{name}");
        for (row, expected) in rows.iter().zip(["Ana", "Bia"]) {
            assert!(row.get("city").is_none(), "{name}: {row}");
            assert_eq!(row["name"], expected, "{name}");
        }
        assert_every_reader_agrees(format, name, &bytes, &without, &rows);
        assert_eq!(merged(format, name, &bytes, &without), rows, "{name}");
    }
}

#[test]
fn a_column_leaves_and_another_is_added_in_every_format() {
    let changed = declared(
        &["id"],
        &json!({
            "id": {"type": "integer"},
            "name": {"type": "string"},
            "region": {"type": "string"}
        }),
    );
    for (format, name) in FORMATS {
        let bytes = object(format, name, &with_city(), &orders());
        let rows = read(format, name, &bytes, &changed).unwrap();
        assert_eq!(rows.len(), 2, "{name}");
        for row in &rows {
            assert!(row.get("city").is_none(), "{name}: {row}");
            assert_eq!(row.get("region"), Some(&Value::Null), "{name}: {row}");
        }
        assert_every_reader_agrees(format, name, &bytes, &changed, &rows);
        assert_eq!(merged(format, name, &bytes, &changed), rows, "{name}");
    }
}

#[test]
fn a_required_column_the_object_lacks_is_refused_in_every_format() {
    let requires = declared(
        &["id", "region"],
        &json!({
            "id": {"type": "integer"},
            "name": {"type": "string"},
            "region": {"type": "string"}
        }),
    );
    for (format, name) in FORMATS {
        let bytes = object(format, name, &with_city(), &orders());
        assert_eq!(
            read(format, name, &bytes, &requires),
            Err(ExecutionError::Unsupported),
            "{name}"
        );
    }
}

#[test]
fn a_type_no_widening_gives_is_refused_in_every_format() {
    let retyped = declared(
        &["id"],
        &json!({"id": {"type": "integer"}, "name": {"type": "integer"}}),
    );
    for (format, name) in FORMATS {
        let bytes = object(format, name, &with_city(), &orders());
        // A CSV or JSON Lines object states no type: its value is what is refused.
        assert!(read(format, name, &bytes, &retyped).is_err(), "{name}");
    }
}

#[test]
fn a_cut_or_foreign_object_is_refused_in_every_format() {
    let without = declared(
        &["id"],
        &json!({"id": {"type": "integer"}, "name": {"type": "string"}}),
    );
    for (format, name) in FORMATS {
        let bytes = object(format, name, &with_city(), &orders());
        let cut = &bytes[..bytes.len() - 3];
        assert!(read(format, name, cut, &without).is_err(), "{name}");
        assert!(
            read(format, name, b"id;name\n1;Ana\n", &without).is_err(),
            "{name}"
        );
    }
}

#[test]
fn a_widened_column_is_given_in_the_new_type_in_every_format() {
    let decimal = |precision: u8, scale: u8| {
        json!({
            "type": "number",
            "format": "decimal",
            "x-clyote-precision": precision,
            "x-clyote-scale": scale
        })
    };
    let before = declared(
        &["id", "name"],
        &json!({
            "id": {"type": "integer"},
            "name": {"type": "string"},
            "amount": decimal(10, 2),
            "price": decimal(10, 2),
            "day": {"type": "string", "format": "date"},
            "count": {"type": "integer"},
            "total": {"type": "integer"},
            "paid": {"type": "boolean"},
            "ratio": {"type": "number"}
        }),
    );
    let after = declared(
        &["id"],
        &json!({
            "id": {"type": "integer"},
            "name": {"type": "string"},
            "amount": decimal(12, 3),
            "price": {"type": "string"},
            "day": {"type": "string", "format": "date-time"},
            "count": {"type": "number"},
            "total": decimal(21, 2),
            "paid": {"type": "string"},
            "ratio": {"type": "string"}
        }),
    );
    let records = [
        json!({"id": 1, "name": "Ana", "amount": 1.5, "price": 2.5, "day": "2026-01-02",
               "count": 7, "total": 40, "paid": true, "ratio": 1.5}),
        // An integer above 2^53 is rounded as a number, as the drift policy says.
        json!({"id": 2, "name": "Bia", "amount": null, "price": null, "day": null,
               "count": 9_007_199_254_740_993_i64, "total": null, "paid": null, "ratio": null}),
    ];
    let number = |text: &str| serde_json::from_str::<Value>(text).unwrap();
    let columns = [
        "name", "amount", "price", "day", "count", "total", "paid", "ratio",
    ];
    let expected = [
        [
            json!("Ana"),
            number("1.500"),
            json!("2.50"),
            json!("2026-01-02T00:00:00Z"),
            json!(7.0),
            number("40.00"),
            json!("true"),
            json!("1.5"),
        ],
        [
            json!("Bia"),
            Value::Null,
            Value::Null,
            Value::Null,
            number("9007199254740992"),
            Value::Null,
            Value::Null,
            Value::Null,
        ],
    ];
    for (format, name) in FORMATS {
        let bytes = object(format, name, &before, &records);
        let rows = read(format, name, &bytes, &after).unwrap();
        assert_eq!(rows.len(), 2, "{name}");
        for (row, values) in rows.iter().zip(&expected) {
            for (column, value) in columns.iter().zip(values) {
                assert_eq!(&row[*column], value, "{name}: {column}");
            }
        }
        assert_every_reader_agrees(format, name, &bytes, &after, &rows);
        assert_eq!(merged(format, name, &bytes, &after), rows, "{name}");
    }
}
