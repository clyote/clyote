//! Stages: the `clyote-transform` and `enrich` keys of a Pipeline as maps from a stage id to a stage (unit
//! Pipeline stage definitions).
//!
//! A stage names the streams it reads, and holds the tool's own keys. The core checks the part
//! every stage shares (its id, its inputs, the placement of its outputs and each output's schema)
//! and rebuilds, from the stage and the Pipeline that holds it, the Pipeline a companion
//! reads: the id of the stage, a `clyote-view` source over the Pipeline's own committed rows,
//! and the destination the Pipeline writes. A stage may name a `destination` of its own, which it
//! writes instead; it then reads each input from the store that input was written to. That rebuilt value is what the separate companion
//! Pipeline a companion reads, so every key a companion derives its state from (the commit
//! pointer, the output ids, the run keys, the ownership markers, the family digest) is computed
//! from the same strings.
//!
//! Every key of the block is a stage id. The keys of the tool's own block (`outputs`, `stream`,
//! ...) are not stage ids, so a block that holds one is refused (`CLY-STAGE-ID-INVALID`).

use crate::diagnostics::{Diagnostic, diagnostic};
use crate::documents::{pointer_segment, valid_document_id};
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;

/// The tool a stage is run by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tool {
    Transform,
    Enrich,
}

impl Tool {
    /// Both tools.
    pub const ALL: [Self; 2] = [Self::Transform, Self::Enrich];

    /// The Pipeline key that holds the tool's stages.
    #[must_use]
    pub const fn key(self) -> &'static str {
        match self {
            Self::Transform => "transform",
            Self::Enrich => "enrich",
        }
    }

    /// The id a stage takes when the person names none: `<pipeline>-transform` or `<pipeline>-enrich`.
    #[must_use]
    pub fn default_stage_id(self, pipeline_id: &str) -> String {
        format!("{pipeline_id}-{}", self.key())
    }

    /// The keys of the tool's own block, which a stage holds: a stage id is never one of them.
    const fn block_keys(self) -> &'static [&'static str] {
        match self {
            Self::Transform => &["outputs"],
            Self::Enrich => &[
                "stream",
                "skip",
                "only",
                "recency",
                "allow_input",
                "mode",
                "batch",
                "audio",
                "model",
                "rate",
                "budget",
                "limits",
                "outputs",
            ],
        }
    }

    /// The key of the streams the stage reads: a list for `clyote-transform`, one object for `clyote enrich`.
    const fn input_key(self) -> &'static str {
        match self {
            Self::Transform => "inputs",
            Self::Enrich => "input",
        }
    }

    /// The stage keys the core reads and the tool's own block does not hold.
    fn envelope_keys(self) -> &'static [&'static str] {
        match self {
            Self::Transform => &["inputs", "output", "limits", "destination"],
            Self::Enrich => &["input", "output", "serve", "destination"],
        }
    }
}

/// One stage found in a Pipeline.
#[derive(Clone, Copy, Debug)]
pub struct Entry<'a> {
    /// The stage id.
    pub id: &'a str,
    pub value: &'a Value,
}

/// The stages of `tool` in `pipeline`: none when the key is absent or is not a map, one for each
/// key of a map.
#[must_use]
pub fn stages(pipeline: &Value, tool: Tool) -> Vec<Entry<'_>> {
    pipeline
        .get(tool.key())
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .map(|(id, value)| Entry {
            id: id.as_str(),
            value,
        })
        .collect()
}

/// The classifications of the enrich stage `id` of `pipeline` whose taxonomy file is not written:
/// their labels are still to be proposed and approved. `directory` is the Pipeline's.
#[must_use]
pub fn unlabelled<'a>(pipeline: &'a Value, directory: &std::path::Path, id: &str) -> Vec<&'a str> {
    pipeline[Tool::Enrich.key()][id]["outputs"]
        .as_object()
        .into_iter()
        .flatten()
        .flat_map(|(_, output)| output["operations"].as_object().into_iter().flatten())
        .filter(|(_, operation)| {
            operation["kind"] == "classification"
                && operation["taxonomy"]["file"]
                    .as_str()
                    .is_some_and(|file| !directory.join(file).exists())
        })
        .map(|(name, _)| name.as_str())
        .collect()
}

/// Removes each tool's key from `pipeline`. The Pipeline a run of the extraction reads holds no
/// stage, so editing a stage cannot change what identifies the extraction.
pub fn strip_stages(pipeline: &mut Value) {
    if let Some(map) = pipeline.as_object_mut() {
        for tool in Tool::ALL {
            map.remove(tool.key());
        }
    }
}

/// The stage a command runs: `wanted` when named, else the only stage of the tool. The error is a
/// registered code: `CLY-STAGE-NOT-FOUND` when the Pipeline holds no such stage, and
/// `CLY-STAGE-REQUIRED` when it holds several and none is named.
pub fn select<'a>(
    pipeline: &'a Value,
    tool: Tool,
    wanted: Option<&str>,
) -> Result<Entry<'a>, &'static str> {
    let mut found = stages(pipeline, tool);
    match wanted {
        Some(wanted) => found
            .into_iter()
            .find(|entry| entry.id == wanted)
            .ok_or("CLY-STAGE-NOT-FOUND"),
        None if found.len() > 1 => Err("CLY-STAGE-REQUIRED"),
        None => found.pop().ok_or("CLY-STAGE-NOT-FOUND"),
    }
}

/// The Pipeline and the documents a companion reads.
#[derive(Clone, Debug, PartialEq)]
pub struct Companion {
    /// The Pipeline document: `source` and `destination` name the two documents below.
    pub pipeline: Value,
    /// The Source document: type `view`, over [`Companion::origin`].
    pub source: Value,
    /// The `clyote-view` document that says where the extraction wrote.
    pub origin: Value,
    /// The Destination document: the one the extraction writes, without its Pipeline-owned fields.
    pub destination: Value,
}

/// The fields a stage's `output` may hold: placement, and the schema drift policy of its tables.
const OUTPUT_PLACEMENT: &[&str] = &[
    "prefix",
    "table_prefix",
    "raw_path",
    "date_partitioning",
    "events",
    crate::schema_drift::POLICY_FIELD,
];

/// What the checks and the rebuild take from one stage.
struct Flat {
    /// The tool's own block: the stage without the keys of the envelope.
    block: Value,
    /// `output` of the companion: the stage's placement and the schema of each output table.
    output: Map<String, Value>,
    limits: Option<Value>,
    /// The streams the stage reads.
    inputs: Vec<Input>,
}

/// One stream a stage reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Input {
    /// The stream's name where it was committed.
    pub(crate) stream: String,
    /// The Pipeline, or the output `<stage>--<table>`, that committed it, when that is not the
    /// stage's own Pipeline.
    pub(crate) pipeline: Option<String>,
    /// The name the stage reads it under: `as`, else the stream's name.
    pub(crate) relation: String,
    /// The stage the input names in `stage`, when it is written as `stage` and `table` rather
    /// than by `pipeline` and `stream`: where its diagnostics point.
    pub(crate) stage: Option<String>,
}

/// The three ways an input is written.
const INPUT_FORMS: &str = "An input is written one of three ways: stream, for a stream extract reads; stage and table, for a table a stage of this file writes; or pipeline and stream, for another Pipeline of the bundle. A transform stage may add as.";

/// The streams the stage `id` of `tool` reads, as `pipeline` writes them.
pub(crate) fn inputs_of(pipeline: &Value, tool: Tool, id: &str) -> Vec<Input> {
    stages(pipeline, tool)
        .into_iter()
        .find(|entry| entry.id == id)
        .and_then(|entry| entry.value.as_object())
        .map(|map| inputs(tool, id, map, &mut Vec::new()))
        .unwrap_or_default()
}

impl Input {
    /// Whether the input is a stream of the stage's own Pipeline under its own name.
    fn is_plain(&self) -> bool {
        self.pipeline.is_none() && self.relation == self.stream
    }

    /// The stream of the view document the stage's input run reads.
    fn view_stream(&self) -> Value {
        if self.is_plain() {
            return json!({"name": self.stream});
        }
        let mut origin = Map::new();
        if let Some(pipeline) = &self.pipeline {
            origin.insert("pipeline_id".to_owned(), json!(pipeline));
        }
        if self.relation != self.stream || origin.is_empty() {
            origin.insert("stream".to_owned(), json!(self.stream));
        }
        json!({"name": self.relation, "origin": origin})
    }
}

impl Flat {
    /// The streams of the Pipeline a companion reads: one for each input, under its relation.
    fn streams(&self) -> Value {
        self.inputs
            .iter()
            .map(|input| json!({"name": input.relation, "sync_mode": "incremental"}))
            .collect()
    }
}

fn at(tool: Tool, id: &str, rest: &str) -> String {
    format!("/{}/{}{rest}", tool.key(), pointer_segment(id))
}

/// The pointer of the stage `id` of `tool`.
pub(crate) fn stage_pointer(tool: Tool, id: &str) -> String {
    at(tool, id, "")
}

fn problem(code: &'static str, path: String, message: &'static str) -> Diagnostic {
    diagnostic(code, "pipeline", path, message)
}

/// Splits one stage into the tool's block and the keys of the envelope.
fn flatten(tool: Tool, id: &str, stage: &Value, errors: &mut Vec<Diagnostic>) -> Option<Flat> {
    let Some(map) = stage.as_object() else {
        errors.push(problem(
            "CLY-STAGE-INVALID",
            at(tool, id, ""),
            "A stage is a mapping of the tool's keys, with the streams it reads.",
        ));
        return None;
    };
    let before = errors.len();
    let inputs = inputs(tool, id, map, errors);
    if tool == Tool::Enrich && map.get("serve").is_some_and(|serve| !serve.is_boolean()) {
        errors.push(problem(
            "CLY-STAGE-INVALID",
            at(tool, id, "/serve"),
            "serve of an enrich stage is true or false: true lets the serve command run the stage, which calls a model.",
        ));
    }
    let mut output = Map::new();
    match map.get("output") {
        None => {}
        Some(Value::Object(placement)) => {
            for (key, value) in placement {
                // Not a value of the companion's `output`: its input run always writes
                // append_deduped, and the output runs are told by the plan.
                if tool == Tool::Transform && key == "write_mode" {
                    if value.as_str() != Some("overwrite") {
                        errors.push(problem(
                            "CLY-STAGE-OUTPUT-INVALID",
                            at(tool, id, "/output/write_mode"),
                            "output.write_mode of a transform stage is overwrite, which replaces its tables each run. Leave it out to keep them append_deduped.",
                        ));
                    }
                } else if OUTPUT_PLACEMENT.contains(&key.as_str()) {
                    output.insert(key.clone(), value.clone());
                } else {
                    errors.push(problem(
                        "CLY-STAGE-OUTPUT-INVALID",
                        at(tool, id, &format!("/output/{}", pointer_segment(key))),
                        "A stage's output holds placement and a drift policy: prefix, table_prefix, raw_path, date_partitioning, events, schema_drift. A transform stage also takes write_mode.",
                    ));
                }
            }
        }
        Some(_) => errors.push(problem(
            "CLY-STAGE-OUTPUT-INVALID",
            at(tool, id, "/output"),
            "A stage's output holds placement and a drift policy: prefix, table_prefix, raw_path, date_partitioning, events, schema_drift. A transform stage also takes write_mode.",
        )),
    }
    let mut block = Map::new();
    let mut schemas = Map::new();
    for (key, value) in map {
        if tool.envelope_keys().contains(&key.as_str()) {
            continue;
        }
        if key == "outputs" {
            block.insert(
                key.clone(),
                without_schemas(tool, id, value, &mut schemas, errors),
            );
        } else {
            block.insert(key.clone(), value.clone());
        }
    }
    if tool == Tool::Enrich
        && let Some(input) = inputs.first()
    {
        block.insert("stream".to_owned(), json!(input.relation));
    }
    output.insert("stream_schemas".to_owned(), Value::Object(schemas));
    if errors.len() > before {
        return None;
    }
    Some(Flat {
        block: Value::Object(block),
        output,
        limits: if tool == Tool::Transform {
            map.get("limits").cloned()
        } else {
            None
        },
        inputs,
    })
}

/// The stage's `outputs` without each table's `schema`, which is collected by table. A transform
/// stage names every schema; an enrich stage may leave one out, and the schema Clyote Enrich
/// writes is then used.
fn without_schemas(
    tool: Tool,
    id: &str,
    outputs: &Value,
    schemas: &mut Map<String, Value>,
    errors: &mut Vec<Diagnostic>,
) -> Value {
    let Some(tables) = outputs.as_object() else {
        return outputs.clone();
    };
    let mut kept = Map::new();
    for (table, output) in tables {
        let mut output = output.clone();
        if let Some(fields) = output.as_object_mut() {
            match fields.remove("schema") {
                Some(schema) if schema.is_object() => {
                    schemas.insert(table.clone(), schema);
                }
                None if tool == Tool::Enrich => {}
                _ => errors.push(problem(
                    "CLY-STAGE-OUTPUT-INVALID",
                    at(
                        tool,
                        id,
                        &format!("/outputs/{}/schema", pointer_segment(table)),
                    ),
                    "Every output names the JSON schema of its table in schema.",
                )),
            }
        }
        kept.insert(table.clone(), output);
    }
    Value::Object(kept)
}

/// Whether `name` can be read as a relation: a lower-case identifier of at most 64 bytes.
fn is_relation_name(name: &str) -> bool {
    let mut chars = name.chars();
    name.len() <= 64
        && chars
            .next()
            .is_some_and(|first| first.is_ascii_lowercase() || first == '_')
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// The streams a stage reads: `inputs` for `clyote-transform`, `input` for `clyote enrich`.
fn inputs(
    tool: Tool,
    id: &str,
    stage: &Map<String, Value>,
    errors: &mut Vec<Diagnostic>,
) -> Vec<Input> {
    let key = tool.input_key();
    let path = at(tool, id, &format!("/{key}"));
    let Some(value) = stage.get(key) else {
        errors.push(problem(
            "CLY-STAGE-INPUT-REQUIRED",
            path,
            "A stage names the streams it reads: a transform stage in inputs, an enrich stage in input. The loader never fills them from streams.",
        ));
        return Vec::new();
    };
    let items: Vec<(&Value, String)> = match (tool, value) {
        (Tool::Transform, Value::Array(list)) if !list.is_empty() => list
            .iter()
            .enumerate()
            .map(|(index, item)| (item, format!("{path}/{index}")))
            .collect(),
        (Tool::Enrich, Value::Object(_)) => vec![(value, path.clone())],
        _ => {
            errors.push(problem(
                "CLY-STAGE-INPUT-INVALID",
                path,
                "inputs of a transform stage is a non-empty list, and input of an enrich stage one mapping, each naming a stream.",
            ));
            return Vec::new();
        }
    };
    let allowed: &[&str] = match tool {
        Tool::Transform => &["stream", "pipeline", "stage", "table", "as"],
        Tool::Enrich => &["stream", "pipeline", "stage", "table"],
    };
    let mut found = Vec::new();
    let mut relations = BTreeSet::new();
    for (item, here) in items {
        let Some(fields) = item.as_object() else {
            errors.push(problem(
                "CLY-STAGE-INPUT-INVALID",
                here,
                "An input is a mapping with a stream.",
            ));
            continue;
        };
        let before = errors.len();
        for field in fields
            .keys()
            .filter(|field| !allowed.contains(&field.as_str()))
        {
            errors.push(problem(
                "CLY-STAGE-INPUT-INVALID",
                format!("{here}/{}", pointer_segment(field)),
                INPUT_FORMS,
            ));
        }
        let text = |field: &str| fields.get(field).map(Value::as_str);
        let written = if fields.contains_key("stage") || fields.contains_key("table") {
            stage_table(fields, &here, errors)
        } else {
            stream_of(fields, &here, errors)
        };
        let Some((stream, pipeline, stage)) = written else {
            continue;
        };
        let relation = match text("as") {
            None => stream.as_str(),
            Some(Some(name)) if is_relation_name(name) => name,
            Some(_) => {
                errors.push(problem(
                    "CLY-TRANSFORM-INPUT-NAME-INVALID",
                    format!("{here}/as"),
                    "as names the relation: a lower-case identifier of letters, digits and underscores.",
                ));
                stream.as_str()
            }
        };
        if !relations.insert(relation.to_owned()) {
            errors.push(problem(
                "CLY-TRANSFORM-INPUT-NAME-TAKEN",
                here.clone(),
                "Two inputs give the same relation name: name one of them with as.",
            ));
        }
        if errors.len() == before {
            found.push(Input {
                relation: relation.to_owned(),
                stream,
                pipeline,
                stage,
            });
        }
    }
    found
}

/// An input's stream, the Pipeline or output that committed it, and the stage it names.
type Written = (String, Option<String>, Option<String>);

/// An input written as `stage` and `table`: the table is the stream, committed by the output
/// `<stage>--<table>`.
fn stage_table(
    fields: &Map<String, Value>,
    here: &str,
    errors: &mut Vec<Diagnostic>,
) -> Option<Written> {
    let mut refuse = |field: &str| {
        errors.push(problem(
            "CLY-STAGE-INPUT-INVALID",
            format!("{here}{field}"),
            INPUT_FORMS,
        ));
    };
    if fields.contains_key("stream") || fields.contains_key("pipeline") {
        refuse("");
        return None;
    }
    let stage = fields
        .get("stage")
        .and_then(Value::as_str)
        .filter(|id| valid_document_id(id));
    let table = fields
        .get("table")
        .and_then(Value::as_str)
        .filter(|table| !table.is_empty());
    if stage.is_none() {
        refuse("/stage");
    }
    if table.is_none() {
        refuse("/table");
    }
    let (stage, table) = (stage?, table?);
    Some((
        table.to_owned(),
        Some(format!("{stage}--{table}")),
        Some(stage.to_owned()),
    ))
}

/// An input written as `stream`, with `pipeline` when another Pipeline committed it.
fn stream_of(
    fields: &Map<String, Value>,
    here: &str,
    errors: &mut Vec<Diagnostic>,
) -> Option<Written> {
    let stream = fields
        .get("stream")
        .and_then(Value::as_str)
        .filter(|stream| !stream.is_empty());
    let Some(stream) = stream else {
        errors.push(problem(
            "CLY-STAGE-INPUT-INVALID",
            format!("{here}/stream"),
            INPUT_FORMS,
        ));
        return None;
    };
    let pipeline = match fields.get("pipeline").map(Value::as_str) {
        None => None,
        Some(Some(pipeline)) if valid_document_id(pipeline) => Some(pipeline.to_owned()),
        Some(_) => {
            errors.push(problem(
                "CLY-STAGE-INPUT-INVALID",
                format!("{here}/pipeline"),
                "pipeline names another Pipeline of the bundle by its id.",
            ));
            None
        }
    };
    Some((stream.to_owned(), pipeline, None))
}

/// The tables the stage `id` of this file writes, or `None` when it holds no such stage.
fn tables_of<'a>(pipeline: &'a Value, id: &str) -> Option<Vec<&'a str>> {
    Tool::ALL
        .into_iter()
        .flat_map(|tool| stages(pipeline, tool))
        .find(|entry| entry.id == id)
        .map(|entry| {
            entry
                .value
                .get("outputs")
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
                .map(|(table, _)| table.as_str())
                .collect()
        })
}

/// The field of an input that says where another Pipeline or a stage committed it.
fn elsewhere_field(input: &Input) -> &'static str {
    if input.stage.is_some() {
        "/stage"
    } else {
        "/pipeline"
    }
}

/// Whether an input written as `stage` and `table` names a table a stage of `pipeline` writes;
/// any other input is left to the checks of its own form.
fn names_a_table(pipeline: &Value, input: &Input) -> bool {
    input.stage.as_ref().is_none_or(|stage| {
        tables_of(pipeline, stage).is_some_and(|tables| tables.contains(&input.stream.as_str()))
    })
}

/// Refuses an input written as `stage` and `table` that names no table of this file's stages.
fn check_stage_table(
    pipeline: &Value,
    tool: Tool,
    id: &str,
    index: usize,
    input: &Input,
    errors: &mut Vec<Diagnostic>,
) {
    let Some(writer) = &input.stage else {
        return;
    };
    let (field, message, generic) = match tables_of(pipeline, writer) {
        None => {
            let held: Vec<&str> = Tool::ALL
                .into_iter()
                .flat_map(|tool| stages(pipeline, tool))
                .map(|entry| entry.id)
                .collect();
            (
                "/stage",
                format!(
                    "stage names a stage of this file. Its stages: {}.",
                    held.join(", ")
                ),
                "stage names a stage of this file.",
            )
        }
        Some(tables) if !tables.contains(&input.stream.as_str()) => (
            "/table",
            format!(
                "table names a table the stage writes in outputs. Stage {writer} writes: {}.",
                tables.join(", ")
            ),
            "table names a table the stage writes in outputs.",
        ),
        Some(_) => return,
    };
    errors.push(problem(
        "CLY-STAGE-INPUT-INVALID",
        input_at(tool, id, index, field),
        crate::diagnostics::dynamic_message(message, generic),
    ));
}

/// The pointer of the input `index` of the stage `id`.
fn input_at(tool: Tool, id: &str, index: usize, rest: &str) -> String {
    match tool {
        Tool::Transform => at(tool, id, &format!("/inputs/{index}{rest}")),
        Tool::Enrich => at(tool, id, &format!("/input{rest}")),
    }
}

/// The names of the streams a Pipeline selects.
fn selected(pipeline: &Value) -> Vec<&str> {
    pipeline
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|stream| stream.get("name").and_then(Value::as_str))
        .collect()
}

/// The Pipeline value the stage's own keys are parsed against: the stage's streams and output schemas.
fn parse_context(flat: &Flat) -> Value {
    json!({
        "streams": flat.streams(),
        "output": {"stream_schemas": flat.output.get("stream_schemas").cloned().unwrap_or(Value::Null)},
    })
}

/// Checks every stage of `pipeline`. The checks that need the stage's source type take
/// `source_type`, the type the Pipeline's source resolves to when it is known.
pub fn check(pipeline: &Value, source_type: Option<&str>, errors: &mut Vec<Diagnostic>) {
    let own_streams = selected(pipeline);
    let pipeline_id = pipeline.get("id").and_then(Value::as_str);
    let own_id_allowed = matches!(source_type, Some("view" | "files"));
    let mut seen: Vec<(Tool, &str, Vec<String>)> = Vec::new();
    for tool in Tool::ALL {
        let Some(block) = pipeline.get(tool.key()) else {
            continue;
        };
        if !block.is_object() {
            errors.push(problem(
                "CLY-STAGE-ID-INVALID",
                format!("/{}", tool.key()),
                "The key holds a map from stage id to stage.",
            ));
            continue;
        }
        for entry in stages(pipeline, tool) {
            let id = entry.id;
            if !valid_document_id(id) || tool.block_keys().contains(&id) {
                errors.push(problem(
                    "CLY-STAGE-ID-INVALID",
                    at(tool, id, ""),
                    "A stage id has the rules of a pipeline id, and is not a key of the tool's own block.",
                ));
                continue;
            }
            let Some(flat) = flatten(tool, id, entry.value, errors) else {
                continue;
            };
            let tables: Vec<String> = flat
                .block
                .get("outputs")
                .and_then(Value::as_object)
                .map(|outputs| {
                    outputs
                        .keys()
                        .map(|table| format!("{id}--{table}"))
                        .collect()
                })
                .unwrap_or_default();
            let taken = (!own_id_allowed && pipeline_id == Some(id))
                || seen.iter().any(|(_, other, outputs)| {
                    *other == id || outputs.iter().any(|output| output == id)
                })
                || tables.iter().any(|output| {
                    pipeline_id == Some(output.as_str())
                        || seen.iter().any(|(_, other, _)| other == output)
                });
            if taken {
                errors.push(problem(
                    "CLY-STAGE-ID-TAKEN",
                    at(tool, id, ""),
                    "A stage id is taken: it may not be the Pipeline's id, another stage's id or an output id <stage>--<table>.",
                ));
            }
            for (index, input) in flat.inputs.iter().enumerate() {
                check_stage_table(pipeline, tool, id, index, input, errors);
                if input.pipeline.is_some() {
                    // A source that is read as it is holds no committed view to read beside it.
                    if own_id_allowed {
                        errors.push(problem(
                            "CLY-STAGE-INPUT-ELSEWHERE",
                            input_at(tool, id, index, elsewhere_field(input)),
                            "A stage over a view or files source reads that source as it is: it cannot also read another Pipeline or a stage's table.",
                        ));
                    }
                } else if !own_streams.contains(&input.stream.as_str()) {
                    errors.push(problem(
                        "CLY-STAGE-INPUT-INVALID",
                        input_at(tool, id, index, "/stream"),
                        "An input names a stream the Pipeline selects in streams.",
                    ));
                }
            }
            if let Some(limits) = &flat.limits {
                let mut found = Vec::new();
                crate::execution::validate_pipeline_limits(&json!({"limits": limits}), &mut found);
                errors.extend(found.into_iter().map(|mut error| {
                    if let Some(rest) = error.path.strip_prefix("/limits") {
                        error.path = at(tool, id, &format!("/limits{rest}"));
                    }
                    error
                }));
            }
            if tool == Tool::Transform {
                let parsed = super::block::parse(&flat.block, &parse_context(&flat));
                if let Err(found) = parsed {
                    errors.extend(
                        found
                            .into_iter()
                            .filter(|error| {
                                // The stream names of the context are the stage's own; the Pipeline's
                                // streams are checked once, by the Pipeline.
                                !error.path.starts_with("/streams/")
                            })
                            .map(|error| remap(tool, id, error)),
                    );
                }
            }
            seen.push((tool, id, tables));
        }
    }
    if let Err(circle) = run_order(pipeline) {
        let tool = Tool::ALL
            .into_iter()
            .find(|tool| {
                stages(pipeline, *tool)
                    .iter()
                    .any(|entry| circle.first().is_some_and(|id| id == entry.id))
            })
            .unwrap_or(Tool::Transform);
        let first = circle.first().map(String::as_str).unwrap_or_default();
        errors.push(problem(
            "CLY-STAGE-CYCLE",
            at(tool, first, &format!("/{}", tool.input_key())),
            crate::diagnostics::dynamic_message(
                format!(
                    "Stages read each other in a circle: {} reads {first}. One of them must read a stream or an earlier stage instead.",
                    circle.join(" reads ")
                ),
                "Stages read each other in a circle. One of them must read a stream or an earlier stage instead.",
            ),
        ));
    }
}

/// Whether the stage's tables are replaced each run: `output.write_mode: overwrite`, which a
/// transform stage takes.
pub fn replaces_tables(stage: &Value) -> bool {
    stage.pointer("/output/write_mode").and_then(Value::as_str) == Some("overwrite")
}

/// A stage that replaces its tables reads only what one commit rewrites whole: streams of this
/// Pipeline's own extraction written with overwrite. `destination` is the extraction's merged
/// destination, `Null` when the Pipeline has none.
pub fn check_replacements(
    pipeline: &Value,
    source_type: &str,
    destination: &Value,
    errors: &mut Vec<Diagnostic>,
) {
    let own_streams = selected(pipeline);
    let read_as_it_is = matches!(source_type, "view" | "files");
    for entry in stages(pipeline, Tool::Transform) {
        if !replaces_tables(entry.value) {
            continue;
        }
        let whole = !read_as_it_is
            && inputs_of(pipeline, Tool::Transform, entry.id)
                .iter()
                .all(|input| {
                    input.pipeline.is_none()
                        && own_streams.contains(&input.stream.as_str())
                        && overwritten(destination, &input.stream)
                });
        if !whole {
            errors.push(problem(
                "CLY-STAGE-OUTPUT-INVALID",
                at(Tool::Transform, entry.id, "/output/write_mode"),
                "write_mode overwrite replaces the stage's tables, so each input must be a stream of this Pipeline's own extraction, itself written with overwrite.",
            ));
        }
    }
}

/// Whether a run of the extraction rewrites `stream` whole.
fn overwritten(destination: &Value, stream: &str) -> bool {
    destination
        .pointer(&format!(
            "/stream_overrides/{}/write_mode",
            pointer_segment(stream)
        ))
        .or_else(|| destination.get("write_mode"))
        .and_then(Value::as_str)
        .and_then(crate::execution::WriteMode::parse)
        .is_some_and(|mode| {
            matches!(
                mode,
                crate::execution::WriteMode::Overwrite
                    | crate::execution::WriteMode::OverwriteDeduped
            )
        })
}

/// One stage in the order a run applies them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Step {
    pub tool: Tool,
    pub id: String,
    /// The stages of the same Pipeline whose outputs this stage reads.
    pub after: Vec<String>,
}

/// The stage of `pipeline` that writes `named`, an output `<stage>--<table>`.
fn producer<'a>(pipeline: &'a Value, named: &str) -> Option<&'a str> {
    let (stage, table) = named.rsplit_once("--")?;
    Tool::ALL
        .into_iter()
        .flat_map(|tool| stages(pipeline, tool))
        .find(|entry| {
            entry.id == stage
                && entry
                    .value
                    .pointer(&format!("/outputs/{}", pointer_segment(table)))
                    .is_some()
        })
        .map(|entry| entry.id)
}

/// The stages of `pipeline` in the order they run: a stage follows every stage whose output it
/// reads, and stages that read nothing of each other keep the order they are listed in,
/// `transform` first.
///
/// # Errors
///
/// The ids of stages that read each other in a circle, each reading the next one.
pub fn run_order(pipeline: &Value) -> Result<Vec<Step>, Vec<String>> {
    let mut waiting = Vec::new();
    for tool in Tool::ALL {
        for entry in stages(pipeline, tool) {
            let after: BTreeSet<&str> = entry
                .value
                .as_object()
                .map(|map| inputs(tool, entry.id, map, &mut Vec::new()))
                .unwrap_or_default()
                .into_iter()
                .filter_map(|input| input.pipeline)
                .filter_map(|named| producer(pipeline, &named))
                .collect();
            waiting.push(Step {
                tool,
                id: entry.id.to_owned(),
                after: after.into_iter().map(str::to_owned).collect(),
            });
        }
    }
    let mut ordered: Vec<Step> = Vec::with_capacity(waiting.len());
    while !waiting.is_empty() {
        let ready = waiting.iter().position(|step| {
            step.after
                .iter()
                .all(|id| ordered.iter().any(|done| &done.id == id))
        });
        match ready {
            Some(index) => ordered.push(waiting.remove(index)),
            None => return Err(circle(&waiting)),
        }
    }
    Ok(ordered)
}

/// The circle among stages none of which can run first: follow what each one waits for until a
/// stage is met again.
fn circle(waiting: &[Step]) -> Vec<String> {
    let mut path: Vec<&Step> = Vec::new();
    let mut next = waiting.first();
    while let Some(step) = next {
        if let Some(start) = path.iter().position(|seen| seen.id == step.id) {
            return path[start..].iter().map(|step| step.id.clone()).collect();
        }
        path.push(step);
        next = step
            .after
            .iter()
            .find_map(|id| waiting.iter().find(|other| &other.id == id));
    }
    path.iter().map(|step| step.id.clone()).collect()
}

/// The ids a Pipeline file takes in its bundle: its own id, the id of each stage it holds, and
/// each output id `<stage>--<table>`.
fn names_taken(pipeline: &Value) -> Vec<String> {
    let mut names: Vec<String> = pipeline
        .get("id")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .into_iter()
        .collect();
    for tool in Tool::ALL {
        for entry in stages(pipeline, tool) {
            let id = entry.id;
            names.push(id.to_owned());
            for table in entry
                .value
                .get("outputs")
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
                .map(|(table, _)| table)
            {
                names.push(format!("{id}--{table}"));
            }
        }
    }
    names
}

/// The store a Pipeline with blocks writes to: its destination's `bucket` or `path`.
fn store_of(pipeline: &Value) -> Option<&Value> {
    let config = pipeline.pointer("/destination/config")?;
    config.get("bucket").or_else(|| config.get("path"))
}

/// The prefix a Pipeline's extraction writes under.
fn prefix_of(pipeline: &Value) -> Option<&Value> {
    pipeline.pointer("/output/prefix")
}

/// Whether `named`, a Pipeline of the bundle or an output `<stage>--<table>` of one, commits
/// `stream` where the committed view of `pipeline` is read: the same store and the same prefix.
fn reads_same_store(
    pipeline: &Value,
    siblings: &[&(String, Value)],
    named: &str,
    stream: &str,
) -> bool {
    let same_place = |other: &Value, stage: Option<&Value>, prefix: Option<&Value>| {
        let same_store = match stage.filter(|stage| stage.get("destination").is_some()) {
            // A stage with a destination of its own: the same kind of store, and the same one.
            Some(stage) => {
                stage.pointer("/destination/manifest") == pipeline.pointer("/destination/manifest")
                    && store_of(stage).is_some()
                    && store_of(stage) == store_of(pipeline)
            }
            None => {
                std::ptr::eq(other, pipeline)
                    || (store_of(other).is_some() && store_of(other) == store_of(pipeline))
            }
        };
        same_store && prefix == prefix_of(pipeline)
    };
    let files = || std::iter::once(pipeline).chain(siblings.iter().map(|(_, sibling)| sibling));
    let extraction = files().find(|file| file.get("id").and_then(Value::as_str) == Some(named));
    if let Some(file) = extraction {
        return selected(file).contains(&stream) && same_place(file, None, prefix_of(file));
    }
    // An output is a table of a stage: it is committed as the stream of its table's name.
    let Some((stage, table)) = named.rsplit_once("--") else {
        return false;
    };
    table == stream
        && files().any(|file| {
            Tool::ALL.into_iter().any(|tool| {
                stages(file, tool).into_iter().any(|entry| {
                    entry.id == stage
                        && entry
                            .value
                            .pointer(&format!("/outputs/{}", pointer_segment(table)))
                            .is_some()
                        && same_place(
                            file,
                            Some(entry.value),
                            entry.value.pointer("/output/prefix"),
                        )
                })
            })
        })
}

/// Whether a stage of `pipeline` names a `destination` of its own.
fn declares_destinations(pipeline: &Value) -> bool {
    Tool::ALL.into_iter().any(|tool| {
        stages(pipeline, tool)
            .iter()
            .any(|entry| entry.value.get("destination").is_some())
    })
}

/// Where `stage`, one that names a destination of its own, keeps what it writes, as a person
/// reads it: the manifest, the bucket or directory as written, and the stage's prefix. `None` for
/// a stage that writes where the extraction does.
pub fn own_store(stage: &Value) -> Option<String> {
    let destination = stage.get("destination")?;
    let mut shown = destination.get("manifest")?.as_str()?.to_owned();
    if let Some(store) = ["bucket", "path"].iter().find_map(|key| {
        destination
            .get("config")
            .and_then(|config| config.get(key))
            .and_then(Value::as_str)
    }) {
        shown = format!("{shown} {store}");
    }
    match stage.pointer("/output/prefix").and_then(Value::as_str) {
        Some(prefix) if !prefix.is_empty() => Some(format!("{shown} under {prefix}")),
        _ => Some(shown),
    }
}

/// The stage of this file that writes `input`; `None` for a stream of the extraction and for
/// another Pipeline.
fn writer_of<'a>(pipeline: &'a Value, input: &Input) -> Option<(Tool, Entry<'a>)> {
    let id = producer(pipeline, input.pipeline.as_deref()?)?;
    Tool::ALL.into_iter().find_map(|tool| {
        stages(pipeline, tool)
            .into_iter()
            .find(|entry| entry.id == id)
            .map(|entry| (tool, entry))
    })
}

/// Where the rows a stage reads are committed, as the file writes it.
pub(crate) struct Origin<'a> {
    /// The `destination` of the stage that writes them, with that stage's pointer, when it names
    /// one; `None` for the extraction's.
    pub(crate) destination: Option<(String, &'a Value)>,
    /// The `output.prefix` they are written under.
    pub(crate) prefix: Option<&'a Value>,
}

/// Where the stage `id` of `tool` reads its inputs: where the first is written, which is where all
/// of them are (see [`check_bundle`]).
pub(crate) fn origin_of_stage<'a>(pipeline: &'a Value, tool: Tool, id: &str) -> Origin<'a> {
    let writer = inputs_of(pipeline, tool, id)
        .first()
        .and_then(|input| writer_of(pipeline, input));
    match writer {
        Some((tool, writer)) => Origin {
            destination: writer
                .value
                .get("destination")
                .map(|block| (at(tool, writer.id, ""), block)),
            prefix: writer.value.pointer("/output/prefix"),
        },
        None => Origin {
            destination: None,
            prefix: prefix_of(pipeline),
        },
    }
}

/// What tells one store from another: the destination's manifest, its bucket or directory, the
/// prefix and the format of the objects.
#[derive(PartialEq)]
struct Place<'a> {
    manifest: Option<&'a Value>,
    store: Option<&'a Value>,
    prefix: Option<&'a Value>,
    format: &'a str,
}

/// The place `writer`, a stage of `pipeline`, or else its extraction writes to.
fn place_of<'a>(pipeline: &'a Value, writer: Option<Entry<'a>>) -> Place<'a> {
    let destination = writer
        .and_then(|writer| writer.value.get("destination"))
        .or_else(|| pipeline.get("destination"));
    let config = destination.and_then(|destination| destination.get("config"));
    let value = |key: &str| config.and_then(|config| config.get(key));
    Place {
        manifest: destination.and_then(|destination| destination.get("manifest")),
        store: value("bucket").or_else(|| value("path")),
        prefix: match writer {
            Some(writer) => writer.value.pointer("/output/prefix"),
            None => prefix_of(pipeline),
        },
        format: value("format").and_then(Value::as_str).unwrap_or("parquet"),
    }
}

/// An input as a message names it.
fn input_name(pipeline: &Value, input: &Input) -> String {
    match (writer_of(pipeline, input), &input.pipeline) {
        (Some((_, writer)), _) => format!("{} of stage {}", input.stream, writer.id),
        (None, Some(other)) => format!("{} of {other}", input.stream),
        (None, None) => format!("{} of extract", input.stream),
    }
}

/// Refuses a stage whose inputs are written to two stores: a stage reads all of them from one.
fn check_one_store(
    pipeline: &Value,
    tool: Tool,
    id: &str,
    inputs: &[Input],
    errors: &mut Vec<Diagnostic>,
) {
    // A stage or table this file does not have is refused by the stage's own check.
    let mut read = inputs
        .iter()
        .enumerate()
        .filter(|(_, input)| names_a_table(pipeline, input));
    let Some((_, first)) = read.next() else {
        return;
    };
    let place_read = |input: &Input| {
        place_of(
            pipeline,
            writer_of(pipeline, input).map(|(_, writer)| writer),
        )
    };
    let place = place_read(first);
    for (index, input) in read {
        if place_read(input) == place {
            continue;
        }
        let field = if input.pipeline.is_some() {
            elsewhere_field(input)
        } else {
            "/stream"
        };
        let message = format!(
            "A stage reads its inputs from one store, and {} and {} are written to two. Give what writes them one destination and output.prefix, or read them in separate stages.",
            input_name(pipeline, first),
            input_name(pipeline, input)
        );
        errors.push(problem(
            "CLY-STAGE-INPUT-ELSEWHERE",
            input_at(tool, id, index, field),
            crate::diagnostics::dynamic_message(
                message,
                "A stage reads its inputs from one store, and two of them are written to different stores.",
            ),
        ));
    }
}

/// The checks of a Pipeline's stages against the other Pipeline files of its bundle.
///
/// `siblings` are the other files, each with the name it is shown by. `origin` is the `origin` of
/// the view document when the Pipeline's source is a `view`. A stage id, or an output id
/// `<stage>--<table>`, that another file already takes is refused (`CLY-STAGE-ID-TAKEN`), because
/// the id names the stage's state. A view Pipeline whose origin is a Pipeline of the bundle on
/// the same store is refused (`CLY-STAGE-BELONGS-IN-ORIGIN`): its stages belong in that file, so a
/// pipeline in one bundle has one way to be written.
pub fn check_bundle(
    pipeline: &Value,
    origin: Option<&Value>,
    siblings: &[(String, Value)],
    errors: &mut Vec<Diagnostic>,
) {
    let mapped: Vec<(Tool, &str, &Value)> = Tool::ALL
        .into_iter()
        .flat_map(|tool| {
            stages(pipeline, tool)
                .into_iter()
                .map(move |entry| (tool, entry.id, entry.value))
        })
        .collect();
    if mapped.is_empty() {
        return;
    }
    let own_id = pipeline.get("id").and_then(Value::as_str);
    // A file with this Pipeline's own id is a copy of it (the temporary file `create stage`
    // checks before it replaces the Pipeline), not another Pipeline.
    let siblings: Vec<&(String, Value)> = siblings
        .iter()
        .filter(|(_, sibling)| sibling.get("id").and_then(Value::as_str) != own_id)
        .collect();
    for (tool, id, stage) in &mapped {
        let mut wanted = vec![(*id).to_owned()];
        wanted.extend(
            stage
                .get("outputs")
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
                .map(|(table, _)| format!("{id}--{table}")),
        );
        let holder = siblings.iter().find(|(_, sibling)| {
            let taken = names_taken(sibling);
            wanted.iter().any(|name| taken.contains(name))
        });
        if let Some((file, _)) = holder {
            errors.push(problem(
                "CLY-STAGE-ID-TAKEN",
                at(*tool, id, ""),
                crate::diagnostics::dynamic_message(
                    format!(
                        "The stage id, or one of its output ids <stage>--<table>, is taken by {file} in this bundle: a stage id names its state, so it is used once."
                    ),
                    "The stage id, or one of its output ids <stage>--<table>, is taken by another Pipeline file of this bundle.",
                ),
            ));
        }
    }
    // With destinations of their own, what one stage reads of another is judged by where each is
    // written rather than by where the extraction writes.
    let apart = declares_destinations(pipeline);
    for (tool, id, stage) in &mapped {
        let Some(map) = stage.as_object() else {
            continue;
        };
        // The shape of the inputs is reported by the stage's own check.
        let read = inputs(*tool, id, map, &mut Vec::new());
        for (index, input) in read.iter().enumerate() {
            let Some(named) = &input.pipeline else {
                continue;
            };
            if apart && writer_of(pipeline, input).is_some() {
                continue;
            }
            // A stage or table this file does not have is refused by the stage's own check.
            if names_a_table(pipeline, input)
                && !reads_same_store(pipeline, &siblings, named, &input.stream)
            {
                let message = if input.stage.is_some() {
                    "The input's table is written below another prefix than this Pipeline's extraction: give the stage that writes it the same output.prefix, or none when extract writes none."
                } else {
                    "An input of another Pipeline names a Pipeline of this bundle that selects the stream, or an output <stage>--<table>, written to this Pipeline's destination store and prefix."
                };
                errors.push(problem(
                    "CLY-STAGE-INPUT-ELSEWHERE",
                    input_at(*tool, id, index, elsewhere_field(input)),
                    message,
                ));
            }
        }
        if apart {
            check_one_store(pipeline, *tool, id, &read, errors);
        }
    }
    let Some(origin) = origin else { return };
    let origin_id = origin.get("pipeline_id").and_then(Value::as_str);
    let origin_store = origin.get("bucket").or_else(|| origin.get("path"));
    let belongs = siblings.iter().find(|(_, sibling)| {
        let id = sibling.get("id").and_then(Value::as_str);
        id.is_some()
            && id == origin_id
            && id != own_id
            && store_of(sibling) == origin_store
            && origin_store.is_some()
    });
    if let Some((file, _)) = belongs {
        let (tool, id, _) = mapped[0];
        errors.push(problem(
            "CLY-STAGE-BELONGS-IN-ORIGIN",
            at(tool, id, ""),
            crate::diagnostics::dynamic_message(
                format!(
                    "This Pipeline reads the committed view of a Pipeline of the same bundle, on the same store: write the stage in {file}, the Pipeline it reads."
                ),
                "This Pipeline reads the committed view of a Pipeline of the same bundle, on the same store: write the stage in the Pipeline it reads.",
            ),
        ));
    }
}

std::thread_local! {
    static NOTED: std::cell::RefCell<Option<(Tool, String)>> = const { std::cell::RefCell::new(None) };
}

/// Notes, for this thread, the stage a companion command loaded, or `None` when it loaded the old
/// block. A diagnostic that names `/transform/...` or `/enrich/...` is then shown at the stage's own
/// pointer by [`retarget`], so every refusal of a stage names the stage.
pub fn note_stage(tool: Tool, id: Option<&str>) {
    NOTED.with(|noted| *noted.borrow_mut() = id.map(|id| (tool, id.to_owned())));
}

/// `path` of the rebuilt companion at the pointer of the stage `id` of `tool`, or `None` when the
/// path is not in the companion or is in the stage already. The block (`/enrich/outputs/t`) becomes
/// the stage (`/enrich/<stage>/outputs/t`), and the table schemas the companion collects under
/// `output.stream_schemas` (`/output/stream_schemas/t/properties/p`) become the `schema` the
/// document holds in the stage (`/enrich/<stage>/outputs/t/schema/properties/p`).
fn at_stage(tool: Tool, id: &str, path: &str) -> Option<String> {
    let old = format!("/{}", tool.key());
    let own = at(tool, id, "");
    if path == own || path.starts_with(&format!("{own}/")) {
        return None;
    }
    if path == old || path.starts_with(&format!("{old}/")) {
        return Some(format!("{own}{}", &path[old.len()..]));
    }
    const SCHEMAS: &str = "/output/stream_schemas";
    if path == SCHEMAS {
        return Some(format!("{own}/outputs"));
    }
    let rest = path.strip_prefix(SCHEMAS)?.strip_prefix('/')?;
    let (table, tail) = rest.find('/').map_or((rest, ""), |at| rest.split_at(at));
    Some(format!("{own}/outputs/{table}/schema{tail}"))
}

/// `path` of the rebuilt companion of the stage `id` of `tool` as the Pipeline document holds it: what
/// [`retarget`] does for the noted stage, for a caller that knows the stage and notes none.
#[must_use]
pub fn shown_in(tool: Tool, id: &str, path: &str) -> String {
    at_stage(tool, id, path).unwrap_or_else(|| path.to_owned())
}

/// `path` at the pointer of the noted stage: `/enrich/outputs/t` becomes `/enrich/<stage>/outputs/t`,
/// and `/output/stream_schemas/t` becomes `/enrich/<stage>/outputs/t/schema`. A path that names no
/// block and no schema, or no stage noted, is returned as it is.
#[must_use]
pub fn retarget(path: &str) -> String {
    NOTED.with(|noted| match noted.borrow().as_ref() {
        Some((tool, id)) => at_stage(*tool, id, path).unwrap_or_else(|| path.to_owned()),
        None => path.to_owned(),
    })
}

/// Moves the pointer of a diagnostic of the rebuilt block (`/transform/...`) to the stage's.
fn remap(tool: Tool, id: &str, mut error: Diagnostic) -> Diagnostic {
    if let Some(path) = at_stage(tool, id, &error.path) {
        error.path = path;
    }
    error
}

/// Moves the pointers of a failure of the rebuilt companion to the stage's.
#[must_use]
pub fn remap_all(tool: Tool, id: &str, errors: Vec<Diagnostic>) -> Vec<Diagnostic> {
    errors
        .into_iter()
        .map(|error| remap(tool, id, error))
        .collect()
}

/// Destination types a companion writes today, and so reads.
const COMPANION_DESTINATIONS: &[&str] = &["gcs", "local"];

/// Whether a stage writes to a destination of the type `destination_type`.
pub(crate) fn writes_to(destination_type: &str) -> bool {
    COMPANION_DESTINATIONS.contains(&destination_type)
}

/// Rebuilds the companion of the stage `id` of `tool` in `pipeline`: a stage that writes to the
/// merged destination `destination` and reads rows committed to the merged destination `origin`
/// under `prefix`, both the extraction's unless a stage names its own. The Pipeline's own `output`
/// carries the extraction's placement and does not apply to what the stage writes.
pub fn companion(
    pipeline: &Value,
    origin: &Value,
    prefix: Option<&Value>,
    destination: &Value,
    tool: Tool,
    id: &str,
) -> Result<Companion, Vec<Diagnostic>> {
    let mut errors = Vec::new();
    let Some(entry) = stages(pipeline, tool)
        .into_iter()
        .find(|entry| entry.id == id)
    else {
        return Err(vec![problem(
            "CLY-STAGE-NOT-FOUND",
            format!("/{}", tool.key()),
            "The Pipeline holds no such stage.",
        )]);
    };
    let flat = flatten(tool, id, entry.value, &mut errors).ok_or_else(|| errors.clone())?;
    let companion_streams = flat.streams();
    let destination_type = destination
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !writes_to(destination_type) {
        return Err(vec![problem(
            "CLY-STAGE-DESTINATION-UNSUPPORTED",
            at(tool, id, ""),
            "A stage writes its outputs to an object store or a local destination; this Pipeline's destination is another type.",
        )]);
    }
    let origin_type = origin.get("type").and_then(Value::as_str);
    if !origin_type.is_some_and(writes_to) {
        return Err(vec![problem(
            "CLY-STAGE-DESTINATION-UNSUPPORTED",
            at(tool, id, ""),
            "A stage reads its inputs from an object store or a local destination; they are written to another type.",
        )]);
    }
    let pipeline_id = pipeline
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let mut location = Map::new();
    location.insert("pipeline_id".to_owned(), json!(pipeline_id));
    for key in ["bucket", "path"] {
        if let Some(value) = origin.get(key) {
            location.insert(key.to_owned(), value.clone());
        }
    }
    // A bucket is read under the prefix its rows were written with. A directory is its whole
    // store, and an empty prefix is none.
    if let Some(prefix) = prefix
        && origin.get("bucket").is_some()
        && prefix.as_str() != Some("")
    {
        location.insert("prefix".to_owned(), prefix.clone());
    }
    location.insert(
        "format".to_owned(),
        origin
            .get("format")
            .cloned()
            .unwrap_or_else(|| json!("parquet")),
    );
    let origin = json!({
        "api_version": crate::product::document::API_VERSION,
        "kind": crate::product::document::VIEW_KIND,
        "origin": location,
        "streams": flat.inputs.iter().map(Input::view_stream).collect::<Vec<_>>(),
    });
    let mut owned = Map::new();
    for (key, value) in destination.as_object().into_iter().flatten() {
        if !crate::documents::PIPELINE_OWNED_DESTINATION_FIELDS.contains(&key.as_str()) {
            owned.insert(key.clone(), value.clone());
        }
    }
    owned.insert(
        "api_version".to_owned(),
        json!(crate::product::document::API_VERSION),
    );
    owned.insert("kind".to_owned(), json!("destination"));
    owned.insert("id".to_owned(), json!(destination_type));
    let mut output = flat.output;
    output.insert("schema".to_owned(), json!({"type": "object"}));
    output.insert("write_mode".to_owned(), json!("append_deduped"));
    let mut companion = Map::new();
    companion.insert(
        "api_version".to_owned(),
        json!(crate::product::document::API_VERSION),
    );
    companion.insert("kind".to_owned(), json!("pipeline"));
    companion.insert("id".to_owned(), json!(id));
    companion.insert("source".to_owned(), json!("source.yaml"));
    companion.insert("destination".to_owned(), json!("destination.yaml"));
    companion.insert("output".to_owned(), Value::Object(output));
    companion.insert(tool.key().to_owned(), flat.block);
    companion.insert("streams".to_owned(), companion_streams);
    if let Some(limits) = flat.limits {
        companion.insert("limits".to_owned(), limits);
    }
    Ok(Companion {
        pipeline: Value::Object(companion),
        source: json!({
            "api_version": crate::product::document::API_VERSION,
            "kind": "source",
            "id": id,
            "manifest": "origin.yaml",
            "type": "view",
        }),
        origin,
        destination: Value::Object(owned),
    })
}

/// The Pipeline value a companion reads when the Pipeline's source is a `view` or `files`
/// source, which the stage reads as it is: the Pipeline with its id replaced by the stage's, its
/// stream selection and `output` replaced by the stage's, its `destination` by the stage's when the
/// stage names one, and the stage's own block under the tool's key.
pub fn in_place(pipeline: &Value, tool: Tool, id: &str) -> Result<Value, Vec<Diagnostic>> {
    let mut errors = Vec::new();
    let Some(entry) = stages(pipeline, tool)
        .into_iter()
        .find(|entry| entry.id == id)
    else {
        return Err(vec![problem(
            "CLY-STAGE-NOT-FOUND",
            format!("/{}", tool.key()),
            "The Pipeline holds no such stage.",
        )]);
    };
    let flat = flatten(tool, id, entry.value, &mut errors).ok_or_else(|| errors.clone())?;
    let relations = flat.streams();
    let mut value = pipeline.clone();
    strip_stages(&mut value);
    let map = value.as_object_mut().expect("a Pipeline is an object");
    map.insert("id".to_owned(), json!(id));
    let mut output = flat.output;
    output.insert("schema".to_owned(), json!({"type": "object"}));
    output.insert("write_mode".to_owned(), json!("append_deduped"));
    map.insert("output".to_owned(), Value::Object(output));
    if let Some(destination) = entry.value.get("destination") {
        map.insert("destination".to_owned(), destination.clone());
    }
    // The streams the stage reads, as the Pipeline writes them: its inputs, and the streams an
    // `clyote enrich` stage reads a list of rows from (`skip.stream`, `only.stream`).
    if flat.inputs.iter().any(|input| input.pipeline.is_some()) {
        return Err(vec![problem(
            "CLY-STAGE-INPUT-ELSEWHERE",
            at(tool, id, &format!("/{}", tool.input_key())),
            "A stage over a view or files source reads that source as it is: it cannot also read another Pipeline.",
        )]);
    }
    let mut wanted: Vec<String> = flat
        .inputs
        .iter()
        .map(|input| input.stream.clone())
        .collect();
    for list in ["skip", "only"] {
        if let Some(stream) = flat
            .block
            .get(list)
            .and_then(|list| list.get("stream"))
            .and_then(Value::as_str)
        {
            wanted.push(stream.to_owned());
        }
    }
    let written = pipeline.get("streams").and_then(Value::as_array);
    let mut streams: Vec<Value> = written
        .into_iter()
        .flatten()
        .filter(|stream| {
            stream
                .get("name")
                .and_then(Value::as_str)
                .is_some_and(|name| wanted.iter().any(|wanted| wanted == name))
        })
        .cloned()
        .collect();
    if streams.is_empty() {
        streams = relations.as_array().cloned().unwrap_or_default();
    }
    map.insert("streams".to_owned(), Value::Array(streams));
    map.insert(tool.key().to_owned(), flat.block);
    match flat.limits {
        Some(limits) => map.insert("limits".to_owned(), limits),
        None => map.remove("limits"),
    };
    Ok(value)
}

#[cfg(test)]
#[path = "../../tests/unit/transform/stage/tests.rs"]
mod tests;
