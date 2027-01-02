use super::*;

/// Load a registered source family's own document format, over documents already read, then
/// attach its neutral plan to the same execution/commit envelope used by the manifest compiler.
/// This path intentionally does not call `manifest::resolve` or the manifest compiler.
/// The destination type is the one the Destination document selected. The destination is read
/// only once the source family has accepted its own document, as a missing destination file
/// never hides a source error.
#[allow(clippy::too_many_arguments)]
pub(super) fn load_registered_source(
    source_path: &Path,
    source_type: &str,
    source_bytes: Vec<u8>,
    pipeline_path: &Path,
    pipeline_bytes: Vec<u8>,
    destination_path: &Path,
    read_destination: impl FnOnce() -> Result<Vec<u8>, ValidationFailure>,
    selected_destination_type: &str,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    let source_type = source_type.to_owned();
    let mut source = parse_document(&source_bytes, "source", source_path)
        .map_err(|error| ValidationFailure(vec![error]))?;
    // The `config_schema` of a family document is read by the Pipeline value check and by
    // nothing below. Leaving it out of the document the family compiles and digests keeps the
    // family identity, and so every checkpoint, as it was before the key existed.
    if let Some(document) = source.as_object_mut() {
        document.remove("config_schema");
    }
    let pipeline = parse_document(&pipeline_bytes, "pipeline", pipeline_path)
        .map_err(|error| ValidationFailure(vec![error]))?;
    let manifest_policy = ManifestPolicy::active();
    // What the run reads. A setting relative to the Pipeline's folder is bound here and nowhere
    // else, so the documents and their digests keep what was written.
    let mut config = pipeline
        .get("config")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    if let Some(adapter) = sources::registered(&source_type) {
        let folder = pipeline_path.parent().unwrap_or(Path::new("."));
        adapter
            .resolve_config(folder, &mut config)
            .map_err(|error| ValidationFailure(vec![error]))?;
    }
    let secrets = pipeline
        .get("secrets")
        .and_then(Value::as_object)
        .map(|references| {
            references
                .iter()
                .filter_map(|(field, value)| {
                    value
                        .as_str()
                        .map(|reference| (field.clone(), reference.to_owned()))
                })
                .collect::<BTreeMap<_, _>>()
        })
        .unwrap_or_default();
    // A native source reads whole config fields; a path into an object field is for
    // declarative manifests.
    if secrets.keys().any(|key| key.contains('.')) {
        return Err(ValidationFailure(vec![diagnostic(
            "CLY-SECRET-REFERENCE-INVALID",
            "pipeline",
            "/secrets",
            "A source takes secret references by config field name, not by a dotted path.",
        )]));
    }
    let pipeline_id = pipeline
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| {
            !id.trim().is_empty()
                && id.len() <= 128
                && id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        })
        .ok_or_else(|| {
            ValidationFailure(vec![diagnostic(
                "CLY-PIPELINE-ID-INVALID",
                "pipeline",
                "/id",
                "Pipeline requires a valid id.",
            )])
        })?
        .to_owned();
    let mut errors = Vec::new();
    reject_unknown_fields(
        &pipeline,
        "pipeline",
        "",
        &[
            "id",
            "source_identity",
            "streams",
            "schedule",
            crate::calendar::TIME_ZONE_FIELD,
            "interval_seconds",
            "maintenance",
            "limits",
            "resources",
            "secrets",
            "config",
            "transform",
            "enrich",
            crate::protect::KEY_FIELD,
        ],
        &mut errors,
    );
    let protected = declared_protection(&source_type, &pipeline, &mut errors);
    crate::validation::validate_source_identity(&pipeline, &mut errors);
    crate::execution::validate_pipeline_limits(&pipeline, &mut errors);
    crate::execution::validate_pipeline_resources(&pipeline, &mut errors);
    crate::calendar::validate_time_zone(&pipeline, &mut errors);
    crate::interval::validate_interval_seconds(&pipeline, &mut errors);
    crate::maintenance::validate_maintenance(&pipeline, &mut errors);
    crate::quality::refuse_for_family(&pipeline, &mut errors);
    inspect_inline_secrets(&source, "source", "", &mut errors);
    inspect_inline_secrets(&pipeline, "pipeline", "", &mut errors);
    if !errors.is_empty() {
        return Err(ValidationFailure(errors));
    }

    let mut source_plan = sources::compile_source_document(
        &source_type,
        &source,
        &sources::row_filter::without(without_protection(&pipeline)),
    )
    .map_err(|error| ValidationFailure(vec![error]))?;
    let where_rules = sources::registered(&source_type).and_then(|adapter| adapter.where_rules());
    sources::row_filter::apply(where_rules, &pipeline, &mut source_plan)
        .map_err(ValidationFailure)?;
    if selected_destination_type.is_empty() {
        let mut plan = execution::ExecutionPlan::from_source_document_plan(
            source_plan.clone(),
            config,
            execution::SecretRefs::from_map(secrets),
            None,
            None,
            None,
            Vec::new(),
        )
        .map_err(|_| {
            ValidationFailure(vec![diagnostic(
                "CLY-MANIFEST-PLAN-INVALID",
                "source",
                "",
                "Source type returned an invalid compiled plan.",
            )])
        })?;
        plan.bind_family_protection(protected, None)
            .map_err(ValidationFailure)?;
        let source_semantic_sha256 =
            semantic_sha256(&source).map_err(|error| ValidationFailure(vec![error]))?;
        let pipeline_semantic_sha256 =
            semantic_sha256(&pipeline).map_err(|error| ValidationFailure(vec![error]))?;
        let cursor_definition_sha256 = semantic_sha256(
            &serde_json::to_value(
                source_plan
                    .streams
                    .iter()
                    .map(|stream| {
                        serde_json::json!({
                            "name": stream.name,
                            "namespace": stream.namespace,
                            "cursor_field": stream.cursor_field,
                            "cursor_kind": stream.cursor_kind,
                            "partitioned_cursor_state": stream.partitioned_cursor_state,
                        })
                    })
                    .collect::<Vec<_>>(),
            )
            .expect("source metadata is serializable"),
        )
        .and_then(|digest| crate::validation::bind_source_identity(&pipeline, digest))
        .map_err(|error| ValidationFailure(vec![error]))?;
        plan.set_interval_policy(&pipeline);
        plan.set_source_identity_bound(pipeline.get("source_identity").is_some());
        let source_sha256 = sha256(&source_bytes);
        let pipeline_sha256 = sha256(&pipeline_bytes);
        let report = ValidationReport {
            manifest_policy,
            applied_overlay: None,
            source_type: source_type.clone(),
            dynamic_source_origin: false,
            source_sha256: source_sha256.clone(),
            source_semantic_sha256: source_semantic_sha256.clone(),
            pipeline_sha256: pipeline_sha256.clone(),
            pipeline_semantic_sha256: pipeline_semantic_sha256.clone(),
            destination_sha256: String::new(),
            destination_semantic_sha256: String::new(),
            cursor_definition_sha256,
            selected_streams: source_plan.selected_streams.len(),
            ignored_streams: crate::partial::IgnoredStreams::default(),
        };
        plan.set_manifest_inputs(commit::ManifestInputs {
            schema_version: commit::MANIFEST_INPUTS_SCHEMA_VERSION,
            source_sha256,
            source_semantic_sha256,
            pipeline_sha256,
            pipeline_semantic_sha256,
            destination_sha256: String::new(),
            destination_semantic_sha256: String::new(),
            source_type: Some(source_type.clone()),
            destination_type: String::new(),
            destination_bucket: String::new(),
            selected_streams: report.selected_streams,
            selected_stream_names: plan.selected_stream_keys().to_vec(),
            runtime_execution_id: None,
        });
        return Ok(ValidatedConfiguration {
            report,
            plan,
            pipeline_id,
            source_bytes,
            pipeline_bytes,
            destination_bytes: Vec::new(),
            output_identity: mapping::OutputIdentity {
                schema: String::new(),
                format: String::new(),
            },
            destination_type: String::new(),
            commit_granularity: CommitGranularity::from_pipeline(&pipeline),
            source_type,
            external_destination: None,
            object_destination: None,
            resolver_secret_pins: BTreeMap::new(),
            resolver_report: execution::ExecutionReport::default(),
            resolver_elapsed: Duration::ZERO,
            normalized_config: Value::Null,
            file_sha256: None,
            stage_home: None,
            table_home: None,
            data_folder: None,
            stage_inputs: Vec::new(),
            pipeline_dir: Some(
                pipeline_path
                    .parent()
                    .filter(|dir| !dir.as_os_str().is_empty())
                    .unwrap_or_else(|| Path::new("."))
                    .to_path_buf(),
            ),
            write_parallelism: 1,
        });
    }
    let destination_bytes = read_destination()?;
    let mut destination =
        destination_settings::parse_destination(&destination_bytes, destination_path)?;
    // The drift policy is the pipeline's, not the destination's: no adapter reads or hashes it.
    let drift_settings = super::schema_drift::take(&mut destination);
    let record_as_word = super::record_as::take(&mut destination);
    let destination_bytes =
        if drift_settings.is_empty() && !destination_settings::keeps_resolved(&destination) {
            destination_bytes
        } else {
            serde_json::to_vec(&destination).expect("a JSON value serializes")
        };
    // A pipeline that declares no schema is written with the one the source declares, when its
    // selected streams all declare the same one. An output pipeline of a `clyote-transform` or an
    // `enrich` block keeps its own rule, below.
    let derived = pipeline.get("transform").is_some() || pipeline.get("enrich").is_some();
    // What the settings of each stream are looked up by: of all of them, and of the selected.
    let descriptor = |stream: &sources::SourceStreamDefinition| {
        Some(crate::StreamDescriptor {
            namespace: stream.namespace.clone(),
            name: stream.name.clone(),
        })
    };
    let stream_names = destinations::settings_keys(
        &source_plan
            .streams
            .iter()
            .map(descriptor)
            .collect::<Vec<_>>(),
    );
    let selected_keys: Vec<String> = destinations::settings_keys(
        &source_plan
            .selected_streams
            .iter()
            .map(|selected| descriptor(&source_plan.streams[selected.source_index]))
            .collect::<Vec<_>>(),
    )
    .into_iter()
    .flatten()
    .collect();
    let names: Vec<&str> = selected_keys.iter().map(String::as_str).collect();
    let schemas: Vec<Option<Value>> = source_plan
        .selected_streams
        .iter()
        .map(|selected| {
            source_plan.streams[selected.source_index]
                .json_schema
                .clone()
        })
        .collect();
    let destination_bytes = if !derived
        && crate::documents::default_output_schemas(&mut destination, &names, &schemas, false)
    {
        serde_json::to_vec(&destination).expect("a JSON value serializes")
    } else {
        destination_bytes
    };
    // The rows written no longer hold what was protected: the declared schema says so.
    if !protected.is_empty() {
        let declared: Vec<_> = source_plan
            .selected_streams
            .iter()
            .zip(&names)
            .map(|(selected, name)| {
                let stream = &source_plan.streams[selected.source_index];
                (*name, stream.json_schema.as_ref())
            })
            .collect();
        errors.extend(protected.shared_drops(&destination, false, &declared));
    }
    let destination_bytes = if protected.rewrite_destination(&mut destination, false) {
        serde_json::to_vec(&destination).expect("a JSON value serializes")
    } else {
        destination_bytes
    };
    // After the schemas of the source are in: `record_as` chooses the columns of what is written.
    let streams = if record_as_word.is_some() {
        source_plan
            .selected_streams
            .iter()
            .zip(&names)
            .map(|(selected, name)| {
                let stream = &source_plan.streams[selected.source_index];
                super::record_as::Stream::new(
                    name,
                    stream.json_schema.clone(),
                    &stream.primary_key,
                    stream.cursor_field.as_deref(),
                    &protected,
                )
            })
            .collect()
    } else {
        Vec::new()
    };
    // The run reads what the schemas were: see `ExecutionPlan::authored_schema_of`.
    let authored = record_as_word.is_some().then(|| destination.clone());
    let selection = super::record_as::Selection {
        source_type: &source_type,
        stage: derived,
        // A family writes every stream with one schema.
        per_stream: false,
        split_if_needed: false,
        streams,
    };
    let (record_as, recast) =
        super::record_as::apply(&mut destination, record_as_word, &selection)?;
    let keyless = super::record_as::keys_without_column(record_as, &destination, &selection);
    let destination_bytes = if recast {
        serde_json::to_vec(&destination).expect("a JSON value serializes")
    } else {
        destination_bytes
    };
    let destination = destination;
    let destination_type = destination
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    if destination_type != selected_destination_type {
        return Err(ValidationFailure(vec![diagnostic(
            "CLY-PIPELINE-DESTINATION-MISMATCH",
            "destination",
            "/type",
            "Selected destination type does not match the type of the destination block.",
        )]));
    }
    inspect_inline_secrets(&destination, "destination", "", &mut errors);
    if !errors.is_empty() {
        return Err(ValidationFailure(errors));
    }

    let registration = destinations::registered(&destination_type).ok_or_else(|| {
        ValidationFailure(vec![
            if let Some(message) = destinations::not_compiled(&destination_type) {
                crate::adapters::not_compiled_diagnostic("destination", "/type", message)
            } else {
                diagnostic(
                    "CLY-DESTINATION-UNSUPPORTED",
                    "destination",
                    "/type",
                    destinations::unsupported_message(),
                )
            },
        ])
    })?;
    let object_storage =
        registration.contract.storage_requirements().data == destinations::DataStorage::Objects;
    // Native source plans do not implement per-stream object schemas, periodic
    // compaction or page continuations. Reject these options before effects. A pipeline with a
    // `clyote-transform` or an `enrich` block is the exception for `stream_schemas`: there it holds the
    // destination table schema of each output table, which the composition root reads. The input
    // stream is never written.
    let transform = pipeline.get("transform").is_some() || pipeline.get("enrich").is_some();
    let fields = registration
        .contract
        .allowed_fields()
        .iter()
        .copied()
        .filter(|field| {
            !object_storage
                || ![
                    "stream_schemas",
                    "stream_overrides",
                    "compact_every_runs",
                    "resume_full_refresh",
                    "resume_max_age_seconds",
                ]
                .contains(field)
                || (transform && *field == "stream_schemas")
        })
        // A table destination declares no per-stream schema of its own, and a stage's output
        // tables still need theirs.
        .chain((transform && !object_storage).then_some("stream_schemas"))
        .chain(registration.contract.internal_fields().iter().copied())
        .collect::<Vec<_>>();
    reject_unknown_fields(&destination, "destination", "", &fields, &mut errors);
    // A run ranks the rows of one key by the cursor column, so `validate` asks the destination for
    // that column now. A transform or enrich Pipeline never writes these streams.
    let ranked = !transform && !sources::reads_oldest_first(&source_type);
    let selections = source_plan
        .selected_streams
        .iter()
        .zip(&names)
        .map(|(selected, name)| {
            let stream = &source_plan.streams[selected.source_index];
            destinations::StreamSelection {
                index: selected.source_index,
                name: Some((*name).to_owned()),
                sync_mode: Some(match selected.sync_mode {
                    execution::SyncMode::FullRefresh => "full_refresh".into(),
                    execution::SyncMode::Incremental => "incremental".into(),
                }),
                primary_key: Ok(Some(stream.primary_key.clone())),
                cursor: stream
                    .cursor_field
                    .as_ref()
                    .filter(|_| ranked && deduplicates(&destination, name))
                    .filter(|_| stream.cursor_kind != Some(sources::SourceCursorKind::SyncToken))
                    .map(|field| {
                        ranking_cursor(&destination, selected.source_index, stream, field)
                    }),
            }
        })
        .collect::<Vec<_>>();
    if object_storage
        && destination
            .get("write_mode")
            .and_then(Value::as_str)
            .and_then(destinations::parse_write_mode)
            .is_some_and(destinations::is_deduplicated)
    {
        for selection in &selections {
            errors.extend(crate::dedup::object_primary_key_diagnostic(
                &selection.primary_key,
                selection.index,
            ));
            if let Some(cursor) = &selection.cursor {
                errors.extend(crate::dedup::object_cursor_diagnostic(
                    destination.get("schema"),
                    cursor,
                ));
            }
        }
    }
    if let Some(column) = sources::committed_record_key_of(&source_type) {
        errors.extend(deduplication_refusals(&destination, &source_plan, column));
    }
    // A transform or enrich pipeline never writes its input streams, so a destination with no
    // top-level `schema` is complete: each output table has its own `stream_schemas` entry. The
    // adapters still need one, so they see an empty object schema; the user's document, and every
    // digest taken from it, stay as written.
    // A table destination takes one schema and no `stream_schemas`: the adapter sees the document
    // without the output tables' schemas, each of which reaches it as the `schema` of that table's
    // own run.
    let effective_destination: std::borrow::Cow<'_, Value> =
        if transform && object_storage && destination.get("schema").is_none() {
            let mut owned = destination.clone();
            if let Some(object) = owned.as_object_mut() {
                object.insert("schema".to_owned(), serde_json::json!({"type": "object"}));
            }
            std::borrow::Cow::Owned(owned)
        } else if transform && !object_storage {
            let mut owned = destination.clone();
            if let Some(object) = owned.as_object_mut() {
                object.remove("stream_schemas");
                object
                    .entry("schema")
                    .or_insert_with(|| serde_json::json!({"type": "object"}));
                // The input stream is read and never written, so no key of it is checked against
                // a table: the write mode of the pipeline is the one of its output tables.
                object.insert("write_mode".to_owned(), serde_json::json!("append"));
            }
            std::borrow::Cow::Owned(owned)
        } else {
            std::borrow::Cow::Borrowed(&destination)
        };
    errors.extend(
        registration
            .contract
            .validate(&effective_destination, &selections),
    );
    errors.extend(super::source_records::family_refusals(
        &source_type,
        &pipeline,
        (&destination_type, &destination),
    ));
    if errors.is_empty() {
        let modes = selections
            .iter()
            .filter_map(|stream| {
                stream
                    .sync_mode
                    .as_deref()
                    .and_then(destinations::parse_source_mode)
            })
            .collect::<Vec<_>>();
        errors.extend(
            destinations::preflight_operation(
                &destination_type,
                destinations::DestinationOperation::NativeRun,
                &effective_destination,
                &modes,
            )
            .err(),
        );
    }
    if !errors.is_empty() {
        super::record_as::nested_places(&mut errors, &effective_destination);
        return Err(ValidationFailure(errors));
    }
    let (mapper, output_identity, destination_config, external_destination, object_destination) =
        super::object_destination::load_destination(&destination_type, &effective_destination)
            .map_err(|mut failure| {
                super::record_as::nested_places(&mut failure.0, &effective_destination);
                failure
            })?;
    // A stage on a table destination reads its input into memory and writes none of it. Its input
    // run still follows the object run's protocol, in the destination's control store, so the plan
    // carries the settings of a sink that holds nothing: no bucket, no prefix, an open schema.
    let destination_config = if transform && !object_storage {
        Some(execution::DestinationConfig {
            date_partitioning: None,
            bucket: String::new(),
            prefix: String::new(),
            format: execution::DestinationFormat::Parquet,
            write_mode: execution::WriteMode::Append,
            schema: serde_json::json!({"type": "object"}),
            stream_schemas: std::collections::BTreeMap::new(),
            stream_overrides: std::collections::BTreeMap::new(),
            stream_dirs: std::collections::BTreeMap::new(),
            compact_every_runs: 1,
            incremental_merge: false,
            reject_empty_overwrite: false,
            compression: execution::Compression::default(),
        })
    } else {
        destination_config
    };
    let selected_modes = source_plan
        .selected_streams
        .iter()
        .map(|selected| match selected.sync_mode {
            execution::SyncMode::FullRefresh => crate::commit::SourceSyncMode::FullRefresh,
            execution::SyncMode::Incremental => crate::commit::SourceSyncMode::Incremental,
        })
        .collect::<Vec<_>>();
    let destination_write_modes = if let Some(loaded) = &external_destination {
        selected_modes
            .iter()
            .map(|mode| {
                loaded
                    .write_mode(*mode)
                    .map_err(|error| ValidationFailure(vec![error]))
            })
            .collect::<Result<Vec<_>, _>>()?
    } else {
        let mode = match destination_config
            .as_ref()
            .expect("object config is present")
            .write_mode
        {
            execution::WriteMode::Append => commit::WriteMode::Append,
            execution::WriteMode::Overwrite => commit::WriteMode::Overwrite,
            execution::WriteMode::AppendDeduped => commit::WriteMode::AppendDeduped,
            execution::WriteMode::OverwriteDeduped => commit::WriteMode::OverwriteDeduped,
        };
        vec![mode; selected_modes.len()]
    };
    let destination_bucket = destination_config
        .as_ref()
        .map(|config| config.bucket.clone())
        .unwrap_or_default();
    let mut plan = execution::ExecutionPlan::from_source_document_plan(
        source_plan.clone(),
        config,
        execution::SecretRefs::from_map(secrets),
        mapper,
        destination_config,
        Some(output_identity.clone()),
        destination_write_modes,
    )
    .map_err(|_| {
        ValidationFailure(vec![diagnostic(
            "CLY-MANIFEST-PLAN-INVALID",
            "source",
            "",
            "Source type returned an invalid compiled plan.",
        )])
    })?;
    super::object_destination::validate_partition_plan(&plan)?;
    plan.bind_family_protection(protected, Some(&destination))
        .map_err(ValidationFailure)?;
    let source_semantic_sha256 =
        semantic_sha256(&source).map_err(|error| ValidationFailure(vec![error]))?;
    let pipeline_semantic_sha256 =
        semantic_sha256(&pipeline).map_err(|error| ValidationFailure(vec![error]))?;
    let destination_semantic_sha256 =
        semantic_sha256(&destination).map_err(|error| ValidationFailure(vec![error]))?;
    let cursor_definition_sha256 = semantic_sha256(
        &serde_json::to_value(
            source_plan
                .streams
                .iter()
                .map(|stream| {
                    serde_json::json!({
                        "name": stream.name,
                        "namespace": stream.namespace,
                        "cursor_field": stream.cursor_field,
                        "cursor_kind": stream.cursor_kind,
                        "partitioned_cursor_state": stream.partitioned_cursor_state,
                    })
                })
                .collect::<Vec<_>>(),
        )
        .expect("source metadata is serializable"),
    )
    .and_then(|digest| crate::validation::bind_source_identity(&pipeline, digest))
    .map_err(|error| ValidationFailure(vec![error]))?;
    let mut stream_cursor_identities = BTreeMap::new();
    let family_version = format!("{source_type}:1");
    for selected in &source_plan.selected_streams {
        let stream = &source_plan.streams[selected.source_index];
        let entry = serde_json::json!({
            "name": stream.name,
            "namespace": stream.namespace,
            "cursor_field": stream.cursor_field,
            "cursor_kind": stream.cursor_kind,
            "partitioned_cursor_state": stream.partitioned_cursor_state,
        });
        let stream_cursor = semantic_sha256(&serde_json::Value::Array(vec![entry]))
            .and_then(|digest| crate::validation::bind_source_identity(&pipeline, digest))
            .map_err(|error| ValidationFailure(vec![error]))?;
        stream_cursor_identities.insert(
            selected.source_index,
            commit::CursorIdentity {
                manifest_version: family_version.clone(),
                manifest_sha256: source_semantic_sha256.clone(),
                cursor_definition_sha256: stream_cursor,
                cursor_meaning: None,
            },
        );
    }
    plan.set_interval_policy(&pipeline);
    plan.set_source_identity_bound(pipeline.get("source_identity").is_some());
    plan.set_stream_cursor_identities(stream_cursor_identities);
    super::schema_drift::bind(
        &mut plan,
        &stream_names,
        &pipeline,
        &destination_type,
        &drift_settings,
        record_as == super::record_as::RecordAs::Json,
    )?;
    if let Some(authored) = authored.filter(|_| record_as != super::record_as::RecordAs::Fields) {
        let columns = crate::mapping::RecordColumns::new(
            record_as.word(),
            &stream_names,
            &authored,
            &destination,
        );
        plan.set_record_columns(columns.without_columns(keyless));
    }
    let source_sha256 = sha256(&source_bytes);
    let pipeline_sha256 = sha256(&pipeline_bytes);
    let destination_sha256 = sha256(&destination_bytes);
    let report = ValidationReport {
        manifest_policy,
        applied_overlay: None,
        source_type: source_type.clone(),
        dynamic_source_origin: false,
        source_sha256: source_sha256.clone(),
        source_semantic_sha256: source_semantic_sha256.clone(),
        pipeline_sha256: pipeline_sha256.clone(),
        pipeline_semantic_sha256: pipeline_semantic_sha256.clone(),
        destination_sha256: destination_sha256.clone(),
        destination_semantic_sha256: destination_semantic_sha256.clone(),
        cursor_definition_sha256: cursor_definition_sha256.clone(),
        selected_streams: source_plan.selected_streams.len(),
        ignored_streams: crate::partial::IgnoredStreams::default(),
    };
    plan.set_manifest_inputs(commit::ManifestInputs {
        schema_version: commit::MANIFEST_INPUTS_SCHEMA_VERSION,
        source_sha256,
        source_semantic_sha256,
        pipeline_sha256,
        pipeline_semantic_sha256,
        destination_sha256,
        destination_semantic_sha256,
        source_type: Some(source_type.clone()),
        destination_type: destination_type.clone(),
        destination_bucket,
        selected_streams: report.selected_streams,
        selected_stream_names: plan.selected_stream_keys().to_vec(),
        runtime_execution_id: None,
    });
    Ok(ValidatedConfiguration {
        report,
        plan,
        pipeline_id,
        source_bytes,
        pipeline_bytes,
        destination_bytes,
        output_identity,
        destination_type,
        commit_granularity: CommitGranularity::from_pipeline(&pipeline),
        source_type: source_type.clone(),
        external_destination,
        object_destination,
        resolver_secret_pins: BTreeMap::new(),
        resolver_report: execution::ExecutionReport::default(),
        resolver_elapsed: Duration::ZERO,
        normalized_config: Value::Null,
        file_sha256: None,
        stage_home: None,
        table_home: None,
        data_folder: None,
        stage_inputs: Vec::new(),
        pipeline_dir: Some(
            pipeline_path
                .parent()
                .filter(|dir| !dir.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."))
                .to_path_buf(),
        ),
        write_parallelism: 1,
    })
}

/// The refusals of a family whose records can be delivered again: each selected stream must write a
/// deduplicating mode, and its primary key must be the family's record column alone. Without both,
/// a repeated record appends a second row that the destination never removes. A family's plan takes
/// no `stream_overrides`, so the destination's `write_mode` decides every selected stream.
fn deduplication_refusals(
    destination: &Value,
    source_plan: &sources::SourceDocumentPlan,
    column: &str,
) -> Vec<Diagnostic> {
    let deduplicated = destination
        .get("write_mode")
        .and_then(Value::as_str)
        .and_then(destinations::parse_write_mode)
        .is_some_and(destinations::is_deduplicated);
    source_plan
        .selected_streams
        .iter()
        .filter_map(|selected| {
            let stream = &source_plan.streams[selected.source_index];
            let keyed_by_column = stream.primary_key == [vec![column.to_owned()]];
            (!(deduplicated && keyed_by_column)).then(|| {
                diagnostic(
                    "CLY-SOURCE-DEDUPLICATION-REQUIRED",
                    "destination",
                    "/write_mode",
                    "This source can deliver a record again, so each stream must write a deduplicating mode with its record column as the only primary key.",
                )
            })
        })
        .collect()
}

/// What a family Pipeline protects. Refused where the rows are not this source's to protect: a
/// view reads rows already written, and a stage reads its source itself.
fn declared_protection(
    source_type: &str,
    pipeline: &Value,
    errors: &mut Vec<Diagnostic>,
) -> crate::protect::Declared {
    let view = sources::committed_record_key_of(source_type).is_some();
    let staged = pipeline.get("transform").is_some() || pipeline.get("enrich").is_some();
    if view || staged {
        let message = if view {
            "A view reads rows already written. Add protect to the Pipeline that writes them."
        } else {
            "A transform or enrich stage reads this source itself, so protect cannot apply. Write the protected rows with a Pipeline of their own and let the stage read them."
        };
        let streams = pipeline.get("streams").and_then(Value::as_array);
        for (position, stream) in streams.into_iter().flatten().enumerate() {
            if stream.get(crate::protect::FIELD).is_some() {
                errors.push(diagnostic(
                    crate::protect::CODE_SOURCE_UNSUPPORTED,
                    "pipeline",
                    format!("/streams/{position}/{}", crate::protect::FIELD),
                    message,
                ));
            }
        }
        return crate::protect::Declared::default();
    }
    let mut declared = crate::protect::Declared::parse(pipeline).unwrap_or_else(|found| {
        errors.extend(found);
        crate::protect::Declared::default()
    });
    if let Some(adapter) = sources::registered(source_type) {
        declared.flat = adapter.nested_values_are_text();
        declared.text_objects = adapter.gives_objects_as_text();
    }
    declared
}

/// The Pipeline as a source family reads it: the core applies what it protects, and a family
/// refuses a key it does not know.
fn without_protection(pipeline: &Value) -> Value {
    let mut pipeline = pipeline.clone();
    if let Some(map) = pipeline.as_object_mut() {
        map.remove(crate::protect::KEY_FIELD);
    }
    let streams = pipeline.get_mut("streams").and_then(Value::as_array_mut);
    for stream in streams.into_iter().flatten() {
        if let Some(stream) = stream.as_object_mut() {
            stream.remove(crate::protect::FIELD);
        }
    }
    pipeline
}

/// Whether the stream `name` is written with one row for each primary key.
fn deduplicates(destination: &Value, name: &str) -> bool {
    destinations::effective_destination(destination, Some(name))
        .get("write_mode")
        .and_then(Value::as_str)
        .and_then(destinations::parse_write_mode)
        .is_some_and(destinations::is_deduplicated)
}

/// The cursor of a table as the destination has to hold it: an integer, or for a date or time
/// cursor the date or date-time its column declares.
fn ranking_cursor(
    destination: &Value,
    index: usize,
    stream: &sources::SourceStreamDefinition,
    field: &str,
) -> crate::dedup::SourceCursor {
    let dates = stream.cursor_kind == Some(sources::SourceCursorKind::Datetime);
    let declared = destination
        .get("schema")
        .and_then(|schema| crate::dedup::declared_cursor(schema, field));
    let format = match declared {
        _ if !dates => "%s",
        Some(crate::dedup::CursorType::Date) => "%Y-%m-%d",
        _ => "%Y-%m-%dT%H:%M:%SZ",
    };
    crate::dedup::SourceCursor {
        field: field.to_owned(),
        input_formats: vec![format.to_owned()],
        path: format!("/streams/{index}/cursor_field"),
    }
}
