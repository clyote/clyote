//! The backfill pipeline stub that `clyote enrich taxonomy approve` writes for a classification whose
//! `on_version_change` is `reclassify`.
//!
//! The stub is a one-shot pipeline, `<stage>-reclassify-<operation>-v<N>`, that reads **the input of
//! the stage** and runs that classification over it, with the operations it reads its text from, so
//! that `from: audio`, `from: input.<column>` and `from: <operation>` all read what they read in the
//! stage. Every setting of the stage that changes what is sent or what it costs is kept as written
//! (`model`, `audio`, `mode`, `batch`, `limits`, `budget`, `rate`, `allow_input`, `skip`, `only`,
//! `recency`, and `prompt`, `metadata` and `model` of each operation), and a result already in the
//! cache, such as a transcript, is not paid again. It writes its own table, `<operation>_v<N>`, keyed
//! by the input's primary key, with `<operation>_taxonomy_version` beside the labels, so the main table
//! is never rewritten and the texts of the other operations are not stored a second time.
//!
//! The source of the stub is the stage's: the same `source` block when the stage reads a `view` or
//! `files` source as it is, else a `clyote-view` manifest of the stream the stage reads, written in the
//! `manifests` directory of the bundle. Both documents are written create-only.
//!
//! The stub is built as a value and checked with the engine's own parser, so what is written is a
//! stage `clyote enrich validate` accepts.

use clyote_enrich::{Diagnostic, Mode, OutputSpec, Source, Taxonomy, VersionChange, YamlNode};
use serde_json::{Map, Value, json};

use super::Target;
use super::approve::written_destination;
use crate::types::never_null;
use crate::validate::{Valid, pipeline_value};

/// The documents of the stub.
pub(crate) struct Stub {
    pub pipeline_id: String,
    /// The Pipeline document, to write as `<pipeline_id>.yaml` beside the pipeline.
    pub pipeline: String,
    /// The view manifest, to write as `manifests/<pipeline_id>/manifest.yaml` of the bundle, when
    /// the stub does not read the `source` block of the Pipeline.
    pub manifest: Option<String>,
}

/// The keys of a stage that the stub writes anew or does not take: the rest is copied as written.
const NOT_COPIED: [&str; 5] = ["input", "output", "serve", "destination", "outputs"];

fn problem(detail: impl Into<String>) -> Diagnostic {
    Diagnostic::new(
        "ENR-TAXONOMY-WRITE-FAILED",
        "taxonomy",
        "",
        "A taxonomy or backfill file could not be written.",
    )
    .with_detail(detail)
}

/// The classification `name` and the operations it reads its text from, as the stage writes them.
fn chain(
    spec: &OutputSpec,
    written: &Map<String, Value>,
    name: &str,
) -> Result<Map<String, Value>, Diagnostic> {
    let mut kept = Map::new();
    let mut next = Some(name);
    while let Some(name) = next {
        let (Some(operation), Some(raw)) = (spec.operation(name), written.get(name)) else {
            return Err(problem(format!(
                "the operation `{name}` is not in the Pipeline document"
            )));
        };
        kept.insert(name.to_owned(), raw.clone());
        next = match &operation.from {
            Source::Operation(from) => Some(from.as_str()),
            _ => None,
        };
    }
    Ok(kept)
}

/// The streams of the Pipeline that the stage reads: its input and the lists of rows.
fn streams_read(valid: &Valid, root: &Value) -> Vec<Value> {
    let block = &valid.block;
    let lists = [&block.skip, &block.only]
        .into_iter()
        .filter_map(|list| list.as_ref()?.stream.as_deref());
    let wanted: Vec<&str> = std::iter::once(block.stream.as_str())
        .chain(lists)
        .collect();
    root.get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|stream| {
            stream
                .get("name")
                .and_then(Value::as_str)
                .is_some_and(|name| wanted.contains(&name))
        })
        .cloned()
        .collect()
}

/// The `clyote-view` manifest of the stream the stage reads, from the view the stage itself is
/// loaded with. A directory is named absolutely: the manifest lies in another folder.
fn view_manifest(valid: &Valid) -> Result<String, Diagnostic> {
    let mut view: Value = serde_json::from_slice(&valid.loaded.source_bytes)
        .map_err(|_| problem("the view of the stage's input does not read"))?;
    if let Some(path) = view.pointer_mut("/origin/path")
        && let Some(written) = path.as_str()
    {
        let absolute = std::path::absolute(written)
            .map_err(|e| problem(format!("the working directory: {}", e.kind())))?;
        *path = json!(absolute.display().to_string());
    }
    let entries = ["api_version", "kind", "origin", "streams"]
        .into_iter()
        .filter_map(|key| Some((key.to_owned(), YamlNode::of(view.get(key)?))))
        .collect();
    Ok(YamlNode::Map(entries).emit())
}

/// The stub for `target` once `taxonomy` is approved. `written` is the Pipeline document as the
/// person wrote it, and `in_place` says that the stage reads its `source` as it is.
pub(crate) fn stub(
    valid: &Valid,
    target: &Target<'_>,
    taxonomy: &Taxonomy,
    written: &Value,
    in_place: bool,
) -> Result<Stub, Diagnostic> {
    let pipeline = pipeline_value(&valid.loaded);
    let operation = target.operation;
    let stage_id = valid.loaded.pipeline_id.as_str();
    let id = format!(
        "{stage_id}-reclassify-{}-v{}",
        operation.name, taxonomy.version
    );
    let table = format!("{}_v{}", operation.name, taxonomy.version);
    let relation = valid.block.stream.as_str();
    let spec = valid
        .block
        .outputs
        .iter()
        .find(|o| o.table == target.table)
        .ok_or_else(|| problem("the table of the classification is not in the stage"))?;
    let stage = written
        .get("enrich")
        .and_then(|stages| stages.get(stage_id))
        .and_then(Value::as_object)
        .ok_or_else(|| problem("the stage is not in the Pipeline document"))?;
    let operations = stage
        .get("outputs")
        .and_then(|outputs| outputs.get(target.table))
        .and_then(|output| output.get("operations"))
        .and_then(Value::as_object)
        .ok_or_else(|| problem("the table has no operations in the Pipeline document"))?;
    let mut kept = chain(spec, operations, &operation.name)?;
    if let Some(Value::Object(classification)) = kept.get_mut(&operation.name) {
        // The backfill is the one run of this version: it proposes nothing and starts no other.
        for key in ["propose", "drift", "on_version_change"] {
            classification.remove(key);
        }
    }

    let root = written.get("extract").unwrap_or(written);
    let (source, manifest, streams) = if in_place {
        let source = root
            .get("source")
            .cloned()
            .ok_or_else(|| problem("the pipeline has no source block"))?;
        (source, None, streams_read(valid, root))
    } else {
        let streams = vec![json!({"name": relation, "sync_mode": "incremental"})];
        (
            json!({"manifest": id}),
            Some(view_manifest(valid)?),
            streams,
        )
    };

    // The columns of the other operations: they are asked for, and not stored again.
    let read_from: Vec<String> = spec
        .operations
        .iter()
        .filter(|other| other.name != operation.name)
        .flat_map(clyote_enrich::operation_columns)
        .map(|column| column.name)
        .collect();
    let order_by = spec
        .order_by
        .as_ref()
        .filter(|column| !read_from.contains(column));

    let mut block = stage.clone();
    block.retain(|key, _| !NOT_COPIED.contains(&key.as_str()));
    let mut output = Map::new();
    output.insert("primary_key".to_owned(), json!(spec.primary_key));
    if let Some(order_by) = order_by {
        output.insert("order_by".to_owned(), json!(order_by));
    }
    output.insert("operations".to_owned(), Value::Object(kept));

    let mut checked = block.clone();
    checked.insert("stream".to_owned(), json!(relation));
    checked.insert("outputs".to_owned(), json!({table.clone(): output.clone()}));
    let checked =
        clyote_enrich::parse_enrich(&Value::Object(checked), &json!({"streams": streams}), None)
            .map_err(|found| {
                problem(
                    found
                        .first()
                        .map_or_else(|| "the stub does not parse".to_owned(), ToString::to_string),
                )
            })?;
    let mut schema = clyote_enrich::output_schema(&checked, &table)
        .ok_or_else(|| problem("the stub has no schema for its table"))?;
    if let Some(Value::Object(properties)) = schema.get_mut("properties") {
        properties.retain(|name, _| !read_from.contains(name));
    }
    // The key and order columns are the input's: they keep the types the main table declares.
    let declared = main_schema(&pipeline, target.table);
    let declared =
        |column: &String| declared.and_then(|s| s.pointer(&format!("/properties/{column}")));
    for column in &spec.primary_key {
        if let Some(property) = declared(column) {
            schema["properties"][column] = never_null(property);
        }
    }
    if let Some(column) = order_by
        && schema["properties"].get(column).is_none()
        && let Some(property) = declared(column)
    {
        schema["properties"][column] = property.clone();
    }
    runnable(&mut schema);
    output.insert("schema".to_owned(), schema);

    block.insert("input".to_owned(), json!({"stream": relation}));
    let placement: Map<String, Value> = stage
        .get("output")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .filter(|(key, _)| matches!(key.as_str(), "prefix" | "table_prefix"))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    if !placement.is_empty() {
        block.insert("output".to_owned(), Value::Object(placement));
    }
    block.insert("outputs".to_owned(), json!({table.clone(): output}));

    // The stub is a Pipeline document of one stage, named as the stub is.
    let head = YamlNode::Map(vec![
        (
            "api_version".to_owned(),
            YamlNode::text(clyote_core::product::document::API_VERSION),
        ),
        ("kind".to_owned(), YamlNode::text("pipeline")),
        ("id".to_owned(), YamlNode::text(&id)),
    ]);
    let mut extract = vec![("source".to_owned(), YamlNode::of(&source))];
    // The stub writes where the stage writes: it repeats that destination block.
    let destination = written_destination(written, stage_id);
    if let Some(destination) = destination {
        extract.push(("destination".to_owned(), YamlNode::of(destination)));
    }
    extract.push(("streams".to_owned(), YamlNode::of(&Value::Array(streams))));
    for key in ["config", "secrets"] {
        if let Some(value) = root.get(key) {
            extract.push((key.to_owned(), YamlNode::of(value)));
        }
    }
    let extract = YamlNode::Map(vec![("extract".to_owned(), YamlNode::Map(extract))]);
    let enrich = YamlNode::Map(vec![(
        "enrich".to_owned(),
        YamlNode::Map(vec![(id.clone(), YamlNode::of(&Value::Object(block)))]),
    )]);
    let mut header = format!(
        "# One-shot backfill written by `clyote enrich taxonomy approve` for {}@{}.\n# It classifies the stream {relation} again with the approved taxonomy, from the input and with\n# the settings of stage {stage_id}, and writes the table {table}. The main table is not rewritten,\n# and a result already in the cache, such as a transcript, is not paid again.\n# Run it once: clyote run {id}.yaml --with-enrich --idempotency-key reclassify-{}-v{}\n",
        taxonomy.name, taxonomy.version, operation.name, taxonomy.version
    );
    if valid.block.mode == Mode::Batch {
        header.push_str(
            "# The stage runs in batch mode: run it again, with a new key each time, until it commits.\n",
        );
    }
    if let VersionChange::ReclassifySince(date) = &target.classification.on_version_change {
        header.push_str(&format!(
            "# The pipeline asks to reclassify only the rows since {date}. This stub reads the whole input,\n# because the enrich stage has no row filter yet: take the rows since {date} when you read the table.\n"
        ));
    }
    if let Some(recency) = &valid.block.recency {
        header.push_str(&format!(
            "# enrich.recency of the stage applies here too: a row whose {} is over {} days old is left out.\n",
            recency.column, recency.max_age_days
        ));
    }
    if destination.is_none() {
        header.push_str(
            "# TODO: add the `destination` block under `extract` (the pipeline has none).\n",
        );
    }
    // A blank line sets `extract` and `enrich` apart.
    let pipeline_text = format!(
        "{header}{}\n{}\n{}",
        head.emit(),
        extract.emit(),
        enrich.emit()
    );

    Ok(Stub {
        pipeline_id: id,
        pipeline: pipeline_text,
        manifest,
    })
}

fn main_schema<'a>(pipeline: &'a Value, table: &str) -> Option<&'a Value> {
    pipeline.pointer(&format!("/output/stream_schemas/{table}"))
}

/// Rewrites the engine's schema into the form the output writer reads: a column that may be null
/// is `{type: T, nullable: true}`, not a union with `null`, and `required` names a column once.
fn runnable(schema: &mut Value) {
    if let Some(Value::Object(properties)) = schema.get_mut("properties") {
        for property in properties.values_mut() {
            let Some(kinds) = property.get("type").and_then(Value::as_array).cloned() else {
                continue;
            };
            let named: Vec<&Value> = kinds.iter().filter(|k| *k != "null").collect();
            if let (Some(kind), true) = (named.first(), kinds.len() != named.len()) {
                property["type"] = (*kind).clone();
                property["nullable"] = json!(true);
                if let Some(options) = property.get_mut("enum").and_then(Value::as_array_mut) {
                    options.retain(|option| !option.is_null());
                }
            }
        }
    }
    if let Some(Value::Array(required)) = schema.get_mut("required") {
        let mut seen = std::collections::BTreeSet::new();
        required.retain(|name| seen.insert(name.to_string()));
    }
}
