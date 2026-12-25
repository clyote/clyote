use super::*;
use clyote_core::date_partitioning::{DateFieldKind, DatePartitionPolicy, PARTITION_COLUMN};
use clyote_core::execution::WriteMode;
use clyote_core::mapping::{Mapper, OutputIdentity};
use std::sync::Mutex;

#[derive(Clone, Default)]
struct Store(Arc<Mutex<StoredObjects>>);

type StoredObjects = Vec<(String, Vec<u8>)>;

impl ObjectPort for Store {
    fn put(&mut self, path: &str, data: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
        let mut objects = self.0.lock().unwrap();
        objects.push((path.into(), data));
        Ok(objects.len() as u64)
    }
}

fn policy() -> DatePartitionPolicy {
    DatePartitionPolicy::new(vec!["modified".into()], DateFieldKind::DateTime).unwrap()
}

#[test]
fn verified_mapper_accepts_explicit_invalid_date_fallback_identity() {
    let fallback = DatePartitionPolicy::from_configuration(
        &json!({"source_path":["modified"],"source_type":"date-time","fallback_invalid":true}),
    )
    .unwrap();
    let schema = fallback
        .output_schema(&json!({"type":"object","properties":{}}))
        .unwrap();
    for (format, name) in [
        (DestinationFormat::Avro, "avro"),
        (DestinationFormat::Parquet, "parquet"),
    ] {
        let mapper = Mapper::compile_with_metadata(&schema, name).unwrap();
        let document = fallback.identity_document(&mapper);
        let identity = fallback.output_identity(&mapper).unwrap();
        assert!(crate::repartition::verified_mapper(&document, &identity, format).is_ok());
        assert_ne!(
            identity.schema,
            policy().output_identity(&mapper).unwrap().schema
        );
    }
}

fn setup(format: DestinationFormat) -> (Mapper, Mapper, DestinationConfig, RepartitionMapping) {
    let schema = json!({"type":"object","properties":{"id":{"type":"integer"},"modified":{"type":["string","null"],"format":"date-time"}},"required":["id"]});
    let name = match format {
        DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
        DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
        DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
        DestinationFormat::Avro => "avro",
        DestinationFormat::Parquet => "parquet",
    };
    let source = Mapper::compile_with_metadata(&schema, name).unwrap();
    let target =
        Mapper::compile_with_metadata(&policy().output_schema(&schema).unwrap(), name).unwrap();
    let identity = policy().output_identity(&target).unwrap();
    let document = policy().identity_document(&target);
    let mapping = RepartitionMapping::new(
        source.identity_document(),
        &source.identity(),
        &document,
        &identity,
        format,
        policy(),
    )
    .unwrap();
    let destination = DestinationConfig {
        date_partitioning: Some(policy()),
        bucket: "fixture".into(),
        prefix: "prefix".into(),
        format,
        // A deduplicated ordinary destination must still use a regular rewrite writer.
        write_mode: WriteMode::AppendDeduped,
        schema: target.format_schema().clone(),
        stream_schemas: BTreeMap::new(),
        stream_overrides: Default::default(),
        stream_dirs: BTreeMap::new(),
        compact_every_runs: 1,
        incremental_merge: false,
        compression: clyote_core::execution::Compression::Default,
        reject_empty_overwrite: false,
    };
    (source, target, destination, mapping)
}

#[test]
fn repartition_refuses_csv_and_orc_because_it_rewrites_avro_and_parquet_only() {
    let schema = json!({"type":"object","properties":{"id":{"type":"integer"},"modified":{"type":["string","null"],"format":"date-time"}},"required":["id"]});
    let target = policy().output_schema(&schema).unwrap();
    let mapper = Mapper::compile_with_metadata(&target, "parquet").unwrap();
    let document = policy().identity_document(&mapper);
    let identity = policy().output_identity(&mapper).unwrap();
    assert!(
        crate::repartition::verified_mapper(&document, &identity, DestinationFormat::Parquet)
            .is_ok()
    );
    for format in [DestinationFormat::Csv, DestinationFormat::Orc] {
        assert!(matches!(
            RepartitionMapping::new(&document, &identity, &document, &identity, format, policy()),
            Err(ExecutionError::Unsupported)
        ));
    }
}

#[test]
fn verified_mapper_accepts_only_well_formed_stream_mode_identity_wrappers() {
    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        let (_, mapper, _, _) = setup(format);
        let base = policy().identity_document(&mapper);
        for mode in ["append", "overwrite", "append_deduped", "overwrite_deduped"] {
            let document = json!({
                "mapping_policy":base["mapping_policy"].clone(),
                "base_output":base.clone(),
                "stream_write_mode":{"policy":"clyote-stream-write-mode-v1","mode":mode},
            });
            let identity = OutputIdentity {
                schema: clyote_core::mapping::schema_document_identity(&document).unwrap(),
                format: mapper.identity().format,
            };
            assert!(crate::repartition::verified_mapper(&document, &identity, format).is_ok());
            for altered in [
                {
                    let mut value = document.clone();
                    value["stream_write_mode"]["policy"] = json!("unknown");
                    value
                },
                {
                    let mut value = document.clone();
                    value["stream_write_mode"]["mode"] = json!("unknown");
                    value
                },
                {
                    let mut value = document.clone();
                    value["stream_write_mode"]["extra"] = json!(true);
                    value
                },
                {
                    let mut value = document.clone();
                    value["unexpected"] = json!(true);
                    value
                },
                {
                    let mut value = document.clone();
                    value["mapping_policy"] = json!("mismatched");
                    value
                },
            ] {
                let altered_identity = OutputIdentity {
                    schema: clyote_core::mapping::schema_document_identity(&altered).unwrap(),
                    format: identity.format.clone(),
                };
                assert!(
                    crate::repartition::verified_mapper(&altered, &altered_identity, format)
                        .is_err()
                );
            }
        }
    }
}

/// A repair reads the rows of a stream whose identity binds a composition. A repartition, which
/// would make them again, does not take it, and neither takes an altered wrapper.
#[test]
fn a_bound_composition_is_read_and_not_repartitioned() {
    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        let (source, mapper, _, _) = setup(format);
        let base = policy().identity_document(&mapper);
        let identity_of = |document: &Value| OutputIdentity {
            schema: clyote_core::mapping::schema_document_identity(document).unwrap(),
            format: mapper.identity().format,
        };
        let composition =
            json!({"policy":"partition-record-composition-v1","declarations_sha256":"00"});
        let wrapped = |inner: &Value| {
            json!({
                "mapping_policy":inner["mapping_policy"].clone(),
                "base_output":inner.clone(),
                "composition":composition.clone(),
            })
        };
        let mode = json!({
            "mapping_policy":base["mapping_policy"].clone(),
            "base_output":base.clone(),
            "stream_write_mode":{"policy":"clyote-stream-write-mode-v1","mode":"append"},
        });
        for document in [wrapped(&base), wrapped(&mode)] {
            let identity = identity_of(&document);
            let read = crate::repartition::reading_mapper(&document, &identity, format).unwrap();
            assert_eq!(read.format_schema(), mapper.format_schema());
            assert!(crate::repartition::verified_mapper(&document, &identity, format).is_err());
            assert!(matches!(
                RepartitionMapping::new(
                    &document,
                    &identity,
                    &base,
                    &identity_of(&base),
                    format,
                    policy()
                ),
                Err(ExecutionError::Unsupported)
            ));
            let mut extra = document.clone();
            extra["unexpected"] = json!(true);
            let mut other_policy = document.clone();
            other_policy["mapping_policy"] = json!("mismatched");
            for altered in [extra, other_policy, wrapped(source.identity_document())] {
                assert!(
                    crate::repartition::reading_mapper(&altered, &identity_of(&altered), format)
                        .is_err()
                );
            }
            assert!(
                crate::repartition::reading_mapper(&document, &identity_of(&base), format).is_err()
            );
        }
    }
}

/// What `transform`, `enrich` and `query` call reads the composition a date partitioned stream
/// binds, and still refuses a changed wrapper.
#[test]
fn committed_rows_under_a_composition_are_read_and_a_changed_wrapper_is_refused() {
    const MEMORY: usize = 16 * 1024 * 1024;
    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        let (_, mapper, _, _) = setup(format);
        let base = policy().identity_document(&mapper);
        let identity_of = |document: &Value| OutputIdentity {
            schema: clyote_core::mapping::schema_document_identity(document).unwrap(),
            format: mapper.identity().format,
        };
        let wrapped = |inner: &Value| {
            json!({
                "mapping_policy":inner["mapping_policy"].clone(),
                "base_output":inner.clone(),
                "composition":{"policy":"partition-record-composition-v1","declarations_sha256":"00"},
            })
        };
        let document = wrapped(&base);
        let identity = identity_of(&document);
        let empty = crate::committed_records_batch(format, &document, &identity, &[]).unwrap();
        assert_eq!(empty.num_rows(), 0);

        let mut extra = document.clone();
        extra["unexpected"] = json!(true);
        let mut edited = document.clone();
        edited["composition"]["declarations_sha256"] = json!("11");
        let twice = wrapped(&document);
        for (altered, identity) in [
            (extra.clone(), identity_of(&extra)),
            (twice.clone(), identity_of(&twice)),
            // Another composition under the identity of the view.
            (edited, identity.clone()),
        ] {
            assert!(matches!(
                crate::committed_records_batch(format, &altered, &identity, &[]),
                Err(ExecutionError::Unsupported)
            ));
            assert!(matches!(
                crate::decode_committed_records(format, &[], &altered, &identity, 1, 1, MEMORY),
                Err(ExecutionError::Unsupported)
            ));
            assert!(matches!(
                crate::decode_committed_batches(
                    format,
                    Vec::new(),
                    &altered,
                    &identity,
                    1,
                    1,
                    MEMORY,
                    1,
                    |_| Ok(()),
                ),
                Err(ExecutionError::Unsupported)
            ));
        }
    }
}

fn source_bytes(
    store: &Store,
    source: &Mapper,
    destination: &DestinationConfig,
    records: &[Value],
) -> Vec<u8> {
    let mut old = destination.clone();
    old.date_partitioning = None;
    old.schema = source.format_schema().clone();
    let mut sink = ConfiguredRecordSink::new_regular(
        store.clone(),
        &old,
        "old".into(),
        "run".into(),
        "attempt".into(),
        BatchLimits::run_default(),
    )
    .unwrap();
    sink.page(0, records).unwrap();
    let output = sink.finish().unwrap();
    let objects = store.0.lock().unwrap();
    objects
        .iter()
        .find(|(path, _)| path == &output.objects[0].path)
        .unwrap()
        .1
        .clone()
}

fn mapped(source: &Mapper, value: &Value, index: usize) -> Value {
    source
        .map_record_with_metadata(
            0,
            index,
            value,
            chrono::DateTime::parse_from_rfc3339("2026-10-31T12:00:00Z")
                .unwrap()
                .to_utc(),
            &[],
        )
        .unwrap()
}

fn rewrite(
    store: &Store,
    destination: &DestinationConfig,
    mapping: RepartitionMapping,
    bytes: &[u8],
) -> Result<CompleteOutput, ExecutionError> {
    let mut writer = RepartitionWriter::new(
        mapping,
        store.clone(),
        destination,
        "new".into(),
        "run".into(),
        "attempt".into(),
        BatchLimits {
            records: 1,
            ..BatchLimits::run_default()
        },
        32 * 1024 * 1024,
        0,
        100,
    )?;
    writer.rewrite_object(bytes, 100, &mut NoopDeduplicationProgress)?;
    assert!(writer.decoder_peak_bytes() > 0);
    assert!(writer.decoder_peak_bytes() <= 8 * 1024 * 1024);
    writer.finish()
}

#[test]
fn preserves_physical_rows_payload_metadata_order_and_duplicates_in_both_formats() {
    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        let store = Store::default();
        let (source, _, destination, mapping) = setup(format);
        let first = mapped(
            &source,
            &json!({"id":1,"modified":"2026-11-01T00:30:00+02:00","nested":{"x":1}}),
            0,
        );
        let second = mapped(
            &source,
            &json!({"id":2,"modified":"2026-11-01T00:30:00Z"}),
            1,
        );
        let missing = mapped(&source, &json!({"id":3}), 2);
        let rows = vec![first.clone(), second, first, missing];
        let bytes = source_bytes(&store, &source, &destination, &rows);
        match format {
            DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Avro => assert_eq!(
                apache_avro::Reader::new(bytes.as_slice())
                    .unwrap()
                    .writer_schema(),
                &avro_writer_schema(source.format_schema()).unwrap()
            ),
            DestinationFormat::Parquet => {
                let builder =
                    parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                        bytes::Bytes::copy_from_slice(&bytes),
                    )
                    .unwrap();
                assert_eq!(
                    builder.schema().fields(),
                    parquet_columns(source.format_schema())
                        .unwrap()
                        .schema
                        .fields()
                );
            }
        }
        let rows = match format {
            DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Avro => decode_avro_records(&bytes, bytes.len(), 100).unwrap(),
            DestinationFormat::Parquet => decode_parquet_records(&bytes, bytes.len(), 100).unwrap(),
        };
        let output = rewrite(&store, &destination, mapping, &bytes)
            .unwrap_or_else(|error| panic!("{format:?}: {error:?}"));
        let objects = store.0.lock().unwrap();
        let mut actual = Vec::new();
        for reference in &output.objects {
            let bytes = &objects
                .iter()
                .find(|(path, _)| path == &reference.path)
                .unwrap()
                .1;
            actual.extend(match format {
                DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Avro => decode_avro_records(bytes, bytes.len(), 100).unwrap(),
                DestinationFormat::Parquet => {
                    decode_parquet_records(bytes, bytes.len(), 100).unwrap()
                }
            });
        }
        assert_eq!(actual.len(), rows.len());
        for (index, (actual, expected)) in actual.iter_mut().zip(rows.iter()).enumerate() {
            let date = actual
                .as_object_mut()
                .unwrap()
                .remove(PARTITION_COLUMN)
                .unwrap();
            assert_eq!(
                date,
                if index == 1 {
                    "2026-11-01"
                } else {
                    "2026-10-31"
                }
            );
            // Readers return absent optional columns as null; both are the same physical cell.
            let mut expected = expected.clone();
            if expected.get("modified").is_none() {
                expected["modified"] = Value::Null;
            }
            assert_eq!(*actual, expected);
        }
    }
}

#[test]
fn input_boundaries_flush_partitioned_output_and_preserve_order_and_limits() {
    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        let store = Store::default();
        let (source, _, destination, mapping) = setup(format);
        let rows = vec![
            mapped(
                &source,
                &json!({"id":1,"modified":"2026-11-01T00:00:00Z"}),
                0,
            ),
            mapped(
                &source,
                &json!({"id":2,"modified":"2026-11-02T00:00:00Z"}),
                1,
            ),
            mapped(
                &source,
                &json!({"id":1,"modified":"2026-11-01T00:00:00Z"}),
                0,
            ),
        ];
        let input = source_bytes(&store, &source, &destination, &rows);
        let mut writer = RepartitionWriter::new(
            mapping,
            store.clone(),
            &destination,
            "new".into(),
            "run".into(),
            "attempt".into(),
            BatchLimits::run_default(),
            32 * 1024 * 1024,
            0,
            6,
        )
        .unwrap();
        let mut references = Vec::new();
        for _ in 0..2 {
            assert_eq!(
                writer
                    .rewrite_object(&input, 3, &mut NoopDeduplicationProgress)
                    .unwrap(),
                3
            );
            let boundary = writer.finish_input_object().unwrap();
            assert_eq!(boundary.len(), 3);
            references.extend(boundary);
        }
        assert!(writer.finish().unwrap().objects.is_empty());
        let objects = store.0.lock().unwrap();
        let mut ids = Vec::new();
        for reference in &references {
            let bytes = &objects
                .iter()
                .find(|(path, _)| path == &reference.path)
                .unwrap()
                .1;
            let decoded = match format {
                DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
                DestinationFormat::Avro => decode_avro_records(bytes, bytes.len(), 100).unwrap(),
                DestinationFormat::Parquet => {
                    decode_parquet_records(bytes, bytes.len(), 100).unwrap()
                }
            };
            ids.extend(decoded.into_iter().map(|row| row["id"].clone()));
        }
        assert_eq!(
            ids,
            vec![json!(1), json!(2), json!(1), json!(1), json!(2), json!(1)]
        );
        drop(objects);

        let (_, _, _, mapping) = setup(format);
        let mut resumed = RepartitionWriter::new(
            mapping,
            store.clone(),
            &destination,
            "new".into(),
            "run".into(),
            "retry".into(),
            BatchLimits::run_default(),
            32 * 1024 * 1024,
            0,
            5,
        )
        .unwrap()
        .with_confirmed_output_objects(3)
        .unwrap();
        assert!(matches!(
            resumed
                .rewrite_object(&input, 3, &mut NoopDeduplicationProgress)
                .and_then(|_| resumed.finish_input_object()),
            Err(ExecutionError::Budget)
        ));
        let (_, _, _, mapping) = setup(format);
        let mut bounded = RepartitionWriter::new(
            mapping,
            store.clone(),
            &destination,
            "new".into(),
            "run".into(),
            "bounded".into(),
            BatchLimits::run_default(),
            32 * 1024 * 1024,
            0,
            6,
        )
        .unwrap()
        .with_boundary_object_limit(2)
        .unwrap();
        assert!(matches!(
            bounded
                .rewrite_object(&input, 3, &mut NoopDeduplicationProgress)
                .and_then(|_| bounded.finish_input_object()),
            Err(ExecutionError::Budget)
        ));
    }
}

#[test]
fn null_invalid_and_reserved_collision_fail_and_budget_is_enforced() {
    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        for bad in [
            json!({"id":1,"modified":null}),
            json!({"id":1,"modified":123}),
            json!({"id":1,(PARTITION_COLUMN):"2026-01-01"}),
        ] {
            let store = Store::default();
            let (source, _, destination, mapping) = setup(format);
            let bytes = source_bytes(&store, &source, &destination, &[mapped(&source, &bad, 0)]);
            assert!(rewrite(&store, &destination, mapping, &bytes).is_err());
        }
        let store = Store::default();
        let (source, _, destination, mapping) = setup(format);
        let bytes = source_bytes(
            &store,
            &source,
            &destination,
            &[mapped(&source, &json!({"id":1}), 0)],
        );
        let mut writer = RepartitionWriter::new(
            mapping,
            store,
            &destination,
            "x".into(),
            "r".into(),
            "a".into(),
            BatchLimits::run_default(),
            4_096,
            0,
            10,
        )
        .unwrap();
        assert!(matches!(
            writer.rewrite_object(&bytes, 10, &mut NoopDeduplicationProgress),
            Err(ExecutionError::Budget)
        ));
    }
}

#[test]
fn repeated_maintenance_uses_the_preserved_original_payload() {
    for format in [DestinationFormat::Avro, DestinationFormat::Parquet] {
        let store = Store::default();
        let (source, target, destination, mapping) = setup(format);
        let original = mapped(
            &source,
            &json!({"id":1,"modified":"2026-11-01T12:00:00Z"}),
            0,
        );
        let bytes = source_bytes(
            &store,
            &source,
            &destination,
            std::slice::from_ref(&original),
        );
        let first = rewrite(&store, &destination, mapping, &bytes).unwrap();
        let first_bytes = store
            .0
            .lock()
            .unwrap()
            .iter()
            .find(|(path, _)| path == &first.objects[0].path)
            .unwrap()
            .1
            .clone();
        let next =
            DatePartitionPolicy::new(vec!["missing".into()], DateFieldKind::DateTime).unwrap();
        let first_document = policy().identity_document(&target);
        let first_identity = policy().output_identity(&target).unwrap();
        let next_document = next.identity_document(&target);
        let next_identity = next.output_identity(&target).unwrap();
        let mapping = RepartitionMapping::new(
            &first_document,
            &first_identity,
            &next_document,
            &next_identity,
            format,
            next.clone(),
        )
        .unwrap();
        let mut next_destination = destination;
        next_destination.date_partitioning = Some(next);
        let mut writer = RepartitionWriter::new(
            mapping,
            store.clone(),
            &next_destination,
            "third".into(),
            "run".into(),
            "attempt".into(),
            BatchLimits::run_default(),
            32 * 1024 * 1024,
            0,
            10,
        )
        .unwrap();
        writer
            .rewrite_object(&first_bytes, 10, &mut NoopDeduplicationProgress)
            .unwrap();
        let output = writer.finish().unwrap();
        let objects = store.0.lock().unwrap();
        let encoded = &objects
            .iter()
            .find(|(path, _)| path == &output.objects[0].path)
            .unwrap()
            .1;
        let rows = match format {
            DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Avro => decode_avro_records(encoded, encoded.len(), 10).unwrap(),
            DestinationFormat::Parquet => {
                decode_parquet_records(encoded, encoded.len(), 10).unwrap()
            }
        };
        assert_eq!(rows[0][PARTITION_COLUMN], "2026-10-31");
        assert_eq!(
            rows[0]["_clyote_record_json"],
            original["_clyote_record_json"]
        );
    }
}

#[test]
fn schema_identity_and_metadata_are_required_for_admission() {
    let format = DestinationFormat::Avro;
    let (source, target, _, _) = setup(format);
    let target_document = policy().identity_document(&target);
    let target_identity = policy().output_identity(&target).unwrap();
    let mut tampered = source.identity_document().clone();
    tampered["record_layout"] = json!("direct");
    assert!(
        RepartitionMapping::new(
            &tampered,
            &source.identity(),
            &target_document,
            &target_identity,
            format,
            policy()
        )
        .is_err()
    );
    let plain = Mapper::compile(&source.identity_document()["schema"], "avro").unwrap();
    assert!(
        RepartitionMapping::new(
            plain.identity_document(),
            &plain.identity(),
            &target_document,
            &target_identity,
            format,
            policy()
        )
        .is_err()
    );
}
