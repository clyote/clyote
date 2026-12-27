//! The schema a stream is written with when the pipeline declares none: the one its source
//! declares for it. A schema the pipeline does declare is checked against the source's, so a
//! column whose type no record can have is refused by `validate` and not by the first record.
use super::*;

/// The code of a declared output schema that contradicts the source's schema of the stream.
const INCOMPATIBLE: &str = "CLY-DESTINATION-SCHEMA-INCOMPATIBLE";

/// One selected stream: where the pipeline selects it and what the source declares for it.
struct Selected {
    index: usize,
    /// What its per-stream settings are looked up by.
    name: String,
    /// The source's schema of the stream, when it declares a usable one.
    declared: Option<Value>,
}

/// Fill the merged `destination` of a manifest source with the schemas its streams are written
/// with by default, and refuse a declared schema that contradicts the manifest. Returns whether
/// `destination` changed.
///
/// A pipeline with a `clyote-transform` or an `enrich` block is left as written: its schemas are those
/// of its output tables. While HTTP-resolved dynamic streams are still stand-ins (`resolved` is
/// false) a selected stream the source does not name yet is written as an open object.
///
/// With `one_first`, streams that declare unlike schemas are left to the caller, which writes one
/// schema for all of them where one can hold them (`record_as: json` into a table).
pub(super) fn apply_manifest_schemas(
    source: &Value,
    pipeline: &Value,
    destination: &mut Value,
    resolved: bool,
    protected: &crate::protect::Declared,
    one_first: bool,
) -> Result<bool, ValidationFailure> {
    if pipeline.get("transform").is_some() || pipeline.get("enrich").is_some() {
        return Ok(false);
    }
    let streams = source.get("streams").and_then(Value::as_array);
    let keys = selection_keys(pipeline);
    let selected = pipeline
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .zip(keys)
        .enumerate()
        .filter_map(|(index, (selection, name))| {
            let wanted = crate::stream_descriptor(selection)?;
            let found = streams.into_iter().flatten().find(|stream| {
                crate::stream_descriptor(stream).is_some_and(|declared| declared == wanted)
            });
            let mut declared = match found {
                Some(stream) => manifest_schema(stream),
                None if !resolved => Some(serde_json::json!({"type": "object"})),
                None => None,
            };
            let name = name?;
            if let Some(schema) = &mut declared {
                protected.rewrite_stream_schema(&name, schema);
            }
            Some(Selected {
                index,
                name,
                declared,
            })
        })
        .collect::<Vec<_>>();
    let schemas: Vec<Option<Value>> = selected.iter().map(|s| s.declared.clone()).collect();
    let names: Vec<&str> = selected.iter().map(|s| s.name.as_str()).collect();
    refuse_incompatible(&selected, destination)?;
    let per_stream = per_stream(destination) && !one_first;
    let filled =
        crate::documents::default_output_schemas(destination, &names, &schemas, per_stream);
    Ok(fold_one_stream(destination, &names) || filled)
}

/// A table destination with one selected stream has one schema, that stream's own when it has one:
/// what reads the schema without a stream name, a repair among them, reads the one written with.
fn fold_one_stream(destination: &mut Value, names: &[&str]) -> bool {
    let [name] = names else {
        return false;
    };
    if writes_objects(destination) {
        return false;
    }
    let Some(object) = destination.as_object_mut() else {
        return false;
    };
    let Some(schemas) = object
        .get_mut("stream_schemas")
        .and_then(Value::as_object_mut)
    else {
        return false;
    };
    let Some(own) = schemas.remove(*name) else {
        return false;
    };
    if schemas.is_empty() {
        object.remove("stream_schemas");
    }
    object.insert("schema".to_owned(), own);
    true
}

/// Whether `destination` writes files into an object store or a folder, not tables.
pub(super) fn writes_objects(destination: &Value) -> bool {
    destination
        .get("type")
        .and_then(Value::as_str)
        .is_some_and(destinations::uses_object_storage)
}

/// Whether each stream of `destination` is written with a schema of its own when it declares one.
/// A table destination that was given one `schema` and no stream one keeps writing every stream
/// with it: its tables have those columns.
pub(super) fn per_stream(destination: &Value) -> bool {
    let one_schema_given = !writes_objects(destination)
        && destination.get("schema").is_some()
        && destination.get("stream_schemas").is_none();
    destination
        .get("type")
        .and_then(Value::as_str)
        .and_then(destinations::registered)
        .is_some_and(|registration| {
            registration
                .contract
                .allowed_fields()
                .contains(&"stream_schemas")
        })
        && destination.get("decimal").is_none()
        && !one_schema_given
}

/// `failure` with the refusal of a column moved to where its author wrote it, when the schema the
/// destination holds is the one [`apply_manifest_schemas`] took from the manifest: the column of
/// the stream in `manifest`. `own` are the streams the Pipeline gave a schema of their own.
pub(super) fn as_authored(
    mut failure: ValidationFailure,
    manifest: &Value,
    pipeline: &Value,
    own: &BTreeSet<String>,
) -> ValidationFailure {
    let selected: Vec<&str> = pipeline
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|stream| stream.get("name")?.as_str())
        .collect();
    for diagnostic in &mut failure.0 {
        if diagnostic.document != "destination"
            || diagnostic.code != "CLY-DESTINATION-MAPPING-UNSUPPORTED"
        {
            continue;
        }
        let (stream, below) = match diagnostic.path.strip_prefix("/stream_schemas/") {
            Some(rest) => match rest.split_once('/') {
                Some((stream, below)) => (Some(stream), below),
                None => continue,
            },
            None => match diagnostic.path.strip_prefix("/schema/") {
                Some(below) => (None, below),
                None => continue,
            },
        };
        let Some(column) = below.strip_prefix("properties/") else {
            continue;
        };
        let names: Vec<&str> = selected
            .iter()
            .copied()
            .filter(|name| !own.contains(*name))
            .filter(|name| {
                stream.is_none_or(|stream| crate::documents::pointer_segment(name) == stream)
            })
            .collect();
        let declared = format!("/schema/properties/{column}");
        let index = names.iter().find_map(|name| {
            manifest
                .get("streams")?
                .as_array()?
                .iter()
                .position(|stream| {
                    stream["name"].as_str() == Some(name) && stream.pointer(&declared).is_some()
                })
        });
        if let Some(index) = index {
            diagnostic.path = format!("/streams/{index}{declared}");
            diagnostic.document = "source";
        }
    }
    failure
}

/// The schema a manifest stream declares, when it is an object schema a destination can compile.
fn manifest_schema(stream: &Value) -> Option<Value> {
    let loader = stream.get("schema_source")?;
    if loader.get("type").and_then(Value::as_str) != Some("InlineSchema") {
        return None;
    }
    let mut schema = loader.get("schema")?.clone();
    execution::dedupe_schema_types(&mut schema);
    (schema.get("type").and_then(Value::as_str) == Some("object")
        && jsonschema::validator_for(&schema).is_ok())
    .then_some(schema)
}

/// What the per-stream settings of each item of `streams` of `pipeline` are looked up by.
fn selection_keys(pipeline: &Value) -> Vec<Option<String>> {
    let selected: Vec<_> = pipeline
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(crate::stream_descriptor)
        .collect();
    crate::destinations::settings_keys(&selected)
}

/// Each selected stream with the schema its source declares for it.
pub(super) fn declared_by_source(source: &Value, pipeline: &Value) -> Vec<(String, Option<Value>)> {
    let streams = source.get("streams").and_then(Value::as_array);
    pipeline
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .zip(selection_keys(pipeline))
        .filter_map(|(selection, name)| {
            let wanted = crate::stream_descriptor(selection)?;
            let declared = streams
                .into_iter()
                .flatten()
                .find(|stream| {
                    crate::stream_descriptor(stream).is_some_and(|declared| declared == wanted)
                })
                .and_then(manifest_schema);
            Some((name?, declared))
        })
        .collect()
}

/// Each selected stream as `record_as` reads it: the schema, the primary key and the cursor its
/// source declares for it.
pub(super) fn record_streams(
    source: &Value,
    pipeline: &Value,
    protected: &crate::protect::Declared,
) -> Vec<super::record_as::Stream> {
    let streams = source.get("streams").and_then(Value::as_array);
    pipeline
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .zip(selection_keys(pipeline))
        .filter_map(|(selection, name)| {
            let wanted = crate::stream_descriptor(selection)?;
            let found = streams.into_iter().flatten().find(|stream| {
                crate::stream_descriptor(stream).is_some_and(|declared| declared == wanted)
            });
            let primary_key = found
                .and_then(|stream| stream.get("primary_key"))
                .and_then(|key| crate::mapping::parse_primary_key(key).ok())
                .unwrap_or_default();
            let cursor = found
                .and_then(|stream| stream.get("cursor_sync"))
                .map(|cursor| crate::resolve_local_ref(source, cursor).unwrap_or(cursor))
                .and_then(|cursor| cursor.get("cursor_field"))
                .and_then(Value::as_str);
            Some(super::record_as::Stream::new(
                &name?,
                found.and_then(manifest_schema),
                &primary_key,
                cursor,
                protected,
            ))
        })
        .collect()
}

/// Refuse a schema the pipeline declares for a stream when one of its columns has a type no
/// value of the manifest's column can have.
fn refuse_incompatible(
    selected: &[Selected],
    destination: &Value,
) -> Result<(), ValidationFailure> {
    let mut errors = Vec::new();
    for stream in selected {
        let Some(declared) = &stream.declared else {
            continue;
        };
        let own = destination
            .get("stream_schemas")
            .and_then(Value::as_object)
            .and_then(|schemas| crate::destinations::stream_entry(schemas, &stream.name))
            .map(|(_, schema)| schema);
        let (written, base) = match (own, destination.get("schema")) {
            (Some(schema), _) => (schema, format!("/streams/{}/schema", stream.index)),
            (None, Some(schema)) => (schema, "/output/schema".to_owned()),
            (None, None) => continue,
        };
        let mut paths = Vec::new();
        contradictions(declared, written, &base, &mut paths);
        errors.extend(paths.into_iter().map(|path| {
            diagnostic(
                INCOMPATIBLE,
                "pipeline",
                path,
                "The output schema gives this column a type that no value of the manifest's schema for the stream can have.",
            )
        }));
    }
    // One `output.schema` is checked once per stream: report each column once.
    let mut reported = BTreeSet::new();
    errors.retain(|error| reported.insert(error.path.clone()));
    if errors.is_empty() {
        Ok(())
    } else {
        Err(ValidationFailure(errors))
    }
}

/// The JSON types a schema allows, without `null`; `None` when it does not say.
fn types(schema: &Value) -> Option<BTreeSet<&str>> {
    let found: BTreeSet<&str> = match schema.get("type")? {
        Value::String(kind) => [kind.as_str()].into(),
        Value::Array(kinds) => kinds.iter().filter_map(Value::as_str).collect(),
        _ => return None,
    };
    Some(found.into_iter().filter(|kind| *kind != "null").collect())
}

/// The paths, below `base`, of the columns of `written` whose types share no value with the same
/// column of `declared`. An integer is a number, so those two overlap.
fn contradictions(declared: &Value, written: &Value, base: &str, paths: &mut Vec<String>) {
    let (Some(declared), Some(written)) = (
        declared.get("properties").and_then(Value::as_object),
        written.get("properties").and_then(Value::as_object),
    ) else {
        return;
    };
    for (name, column) in written {
        let Some(source) = declared.get(name) else {
            continue;
        };
        let path = format!(
            "{base}/properties/{}",
            crate::documents::pointer_segment(name)
        );
        let (Some(from), Some(to)) = (types(source), types(column)) else {
            continue;
        };
        if from.is_empty() || to.is_empty() {
            continue;
        }
        let numeric =
            |kinds: &BTreeSet<&str>| kinds.contains("integer") || kinds.contains("number");
        if from.is_disjoint(&to) && !(numeric(&from) && numeric(&to)) {
            paths.push(path);
        } else if from.contains("object") && to.contains("object") {
            contradictions(source, column, &path, paths);
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/load/manifest_schemas/tests.rs"]
mod tests;
