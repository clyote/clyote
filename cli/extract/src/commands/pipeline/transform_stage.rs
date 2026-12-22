//! The `transform` stage `create stage --kind transform` writes: the streams it reads, one output table
//! for each with a starter SQL file, the primary key, and the table's schema.
use super::{Built, Problem, StreamInfo};
use clyote_runtime::table::clean;
use serde_json::{Map, Value, json};
use std::path::PathBuf;

/// The most characters of a table name a starter SQL file is written for.
const MAX_TABLE_NAME: usize = 64;

/// The flags of the `transform` stage.
#[derive(Default)]
pub(super) struct Flags {
    pub(super) stage: Option<String>,
    pub(super) inputs: Vec<String>,
    pub(super) tables: Vec<String>,
    pub(super) keys: Vec<String>,
}

/// One input of the stage.
struct Input {
    stream: String,
    pipeline: Option<String>,
    relation: String,
}

impl Input {
    /// The input as the stage writes it: `pipeline` and `as` only when they say something.
    fn value(&self) -> Value {
        let mut input = Map::new();
        if let Some(pipeline) = &self.pipeline {
            input.insert("pipeline".to_owned(), json!(pipeline));
        }
        input.insert("stream".to_owned(), json!(self.stream));
        if self.relation != self.stream {
            input.insert("as".to_owned(), json!(self.relation));
        }
        Value::Object(input)
    }
}

/// A table name that is also a safe file name and a plain SQL identifier.
fn valid_table(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|first| first.is_ascii_lowercase() || first == '_')
        && name.len() <= MAX_TABLE_NAME
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

fn quoted(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn property_names(schema: &Value) -> Vec<String> {
    schema["properties"]
        .as_object()
        .map(|properties| properties.keys().cloned().collect())
        .unwrap_or_default()
}

/// The column a refusal proposes as the key: `id`, else the first one whose name ends in `id`,
/// else the placeholder `COLUMN`.
pub(super) fn suggested_key(columns: &[String]) -> &str {
    columns
        .iter()
        .find(|column| column.as_str() == "id")
        .or_else(|| columns.iter().find(|column| column.ends_with("id")))
        .map_or("COLUMN", String::as_str)
}

/// The deduplication key of a table: the source's primary key, or else the schema's required
/// columns, which the `bool` says it is.
fn key_columns(stream: &StreamInfo, columns: &[String]) -> Option<(Vec<String>, bool)> {
    let usable = |key: &[String]| !key.is_empty() && key.iter().all(|c| columns.contains(c));
    let declared: Vec<String> = stream
        .primary_key
        .iter()
        .filter_map(|path| match path.as_slice() {
            [column] => Some(column.clone()),
            _ => None,
        })
        .collect();
    if usable(&declared) && declared.len() == stream.primary_key.len() {
        return Some((declared, false));
    }
    let required: Vec<String> = stream
        .schema
        .as_ref()
        .and_then(|schema| schema["required"].as_array())
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    usable(&required).then_some((required, true))
}

/// The schema of a table that holds the columns of a stream: a column the raw relation keeps as
/// JSON text (an array, an object or several types) is declared as that text, since a table column
/// holds one scalar type. The second value names those columns.
fn table_schema(stream_schema: &Value) -> (Value, Vec<String>) {
    let mut schema = stream_schema.clone();
    let mut texts = Vec::new();
    if let Some(properties) = schema.get_mut("properties").and_then(Value::as_object_mut) {
        for (name, property) in properties {
            if let Some(text) = clyote_core::mapping::json_text_column(stream_schema, property) {
                *property = text;
                texts.push(name.clone());
            }
        }
        schema["type"] = json!("object");
    }
    // Neither says anything about a table: its columns are the properties.
    if let Some(object) = schema.as_object_mut() {
        object.remove("$schema");
        if object.get("additionalProperties") == Some(&Value::Bool(true)) {
            object.remove("additionalProperties");
        }
    }
    (schema, texts)
}

fn starter_sql(relation: &str, columns: &[String], texts: &[String]) -> String {
    let list: Vec<String> = columns
        .iter()
        .map(|column| format!("  {}", quoted(column)))
        .collect();
    let note = if texts.is_empty() {
        String::new()
    } else {
        let names: Vec<String> = texts
            .iter()
            .map(|name| format!("`{}`", clean(name)))
            .collect();
        format!(
            "-- {}: arrays, objects and mixed types arrive as JSON text, and the schema declares them as strings.\n",
            names.join(", ")
        )
    };
    // Names come from the source's own keys: a line break would end a `--` comment and leave
    // the rest of the name as SQL.
    let shown = clean(relation);
    let from = if valid_table(relation) {
        relation.to_owned()
    } else {
        quoted(relation)
    };
    format!(
        "-- Starter SQL of a transform stage for stream `{shown}`. Edit freely: rename, cast and filter columns.\n\
         -- `{shown}` is the raw relation: the rows the raw pipeline committed.\n\
         {note}SELECT\n{}\nFROM {from}\n",
        list.join(",\n")
    )
}

/// `NAME=VALUE` as the pair, or a refusal naming the flag.
fn pair<'a>(flag: &str, text: &'a str) -> Result<(&'a str, &'a str), Problem> {
    text.split_once('=')
        .ok_or_else(|| Problem::refused(format!("{flag} takes NAME=VALUE, not {text:?}")))
}

pub(super) fn build(
    pipeline_id: &str,
    streams: &[StreamInfo],
    selected: &[String],
    flags: &Flags,
) -> Result<Built, Problem> {
    let id = flags
        .stage
        .clone()
        .unwrap_or_else(|| format!("{pipeline_id}-transform"));
    // Each input: the stream, the Pipeline that committed it when it is another one, and the
    // relation the SQL reads it as.
    let mut inputs: Vec<Input> = Vec::new();
    for text in &flags.inputs {
        let (place, relation) = match text.split_once('=') {
            Some((place, relation)) => (place, Some(relation)),
            None => (text.as_str(), None),
        };
        let (pipeline, stream) = match place.split_once(':') {
            Some((pipeline, stream)) => (Some(pipeline), stream),
            None => (None, place),
        };
        if pipeline.is_none() && !selected.iter().any(|name| name == stream) {
            return Err(Problem::coded(
                "CLY-STAGE-INPUT-INVALID",
                format!("--transform-input {text:?} is not a stream this Pipeline selects"),
            ));
        }
        inputs.push(Input {
            stream: stream.to_owned(),
            pipeline: pipeline.map(str::to_owned),
            relation: relation.unwrap_or(stream).to_owned(),
        });
    }
    if inputs.is_empty() {
        inputs = selected
            .iter()
            .map(|stream| Input {
                stream: stream.clone(),
                pipeline: None,
                relation: stream.clone(),
            })
            .collect();
    }
    // One table for each input of the Pipeline's own, named after its relation, unless
    // --transform-table names them. A starter is written from the stream's declared columns, which
    // only the Pipeline's own source gives.
    let mut tables: Vec<(String, String)> = Vec::new();
    for entry in &flags.tables {
        let (table, relation) = pair("--transform-table", entry)?;
        if !inputs.iter().any(|input| input.relation == relation) {
            return Err(Problem::coded(
                "CLY-STAGE-INPUT-INVALID",
                format!("--transform-table {entry:?}: {relation:?} is not an input of the stage"),
            ));
        }
        tables.push((table.to_owned(), relation.to_owned()));
    }
    if tables.is_empty() {
        tables = inputs
            .iter()
            .filter(|input| input.pipeline.is_none())
            .map(|input| (input.relation.clone(), input.relation.clone()))
            .collect();
    }
    if tables.is_empty() {
        return Err(Problem::refused(
            "the stage reads no stream of this Pipeline, so no starter table can be written: add one of its streams with --transform-input",
        ));
    }
    let mut keys = Map::new();
    for entry in &flags.keys {
        let (table, columns) = pair("--transform-key", entry)?;
        keys.insert(
            table.to_owned(),
            json!(columns.split(',').map(str::to_owned).collect::<Vec<_>>()),
        );
    }
    let mut outputs = Map::new();
    let mut files = Vec::new();
    let mut notes = vec![
        (
            "inputs".to_owned(),
            "What the SQL reads: the rows committed for each stream.".to_owned(),
        ),
        (
            "outputs".to_owned(),
            "The tables the stage writes. Edit the SQL file of each.".to_owned(),
        ),
    ];
    for (table, relation) in &tables {
        if !valid_table(table) {
            return Err(Problem::refused(format!(
                "{table:?} cannot name a table of a transform stage: use lower-case letters, digits and '_' (at most {MAX_TABLE_NAME} characters, not starting with a digit)"
            )));
        }
        let input = inputs
            .iter()
            .find(|input| &input.relation == relation)
            .expect("a table names an input");
        if input.pipeline.is_some() {
            return Err(Problem::refused(format!(
                "--transform-table {table}={relation}: {relation:?} is a stream of another Pipeline, whose columns this command does not read; name a stream of this Pipeline, and join the other in the SQL"
            )));
        }
        let stream = streams
            .iter()
            .find(|stream| stream.name == input.stream)
            .ok_or_else(|| {
                Problem::refused(format!("the source offers no stream {:?}", input.stream))
            })?;
        let schema = stream.schema.clone().unwrap_or(Value::Null);
        let columns = property_names(&schema);
        if columns.is_empty() {
            return Err(Problem::refused(format!(
                "stream {relation:?} declares no columns, so there is nothing to select for its table in the transform stage"
            )));
        }
        let key = match keys.get(table) {
            Some(key) => key.clone(),
            None => {
                let (key, required) = key_columns(stream, &columns).ok_or_else(|| {
                    Problem::refused(format!(
                        "stream {relation:?} has no primary key and no required columns to deduplicate on: name the key with --transform-key {table}={}",
                        suggested_key(&columns)
                    ))
                })?;
                if required {
                    notes.push((
                        format!("outputs/{table}/primary_key"),
                        "No primary key to use: these are the required columns. Keep those that identify a row.".to_owned(),
                    ));
                }
                json!(key)
            }
        };
        let sql = format!("sql/{table}.sql");
        let (schema, texts) = table_schema(&schema);
        outputs.insert(
            table.clone(),
            json!({"sql": sql, "primary_key": key, "schema": schema}),
        );
        files.push((PathBuf::from(sql), starter_sql(relation, &columns, &texts)));
    }
    Ok(Built {
        id,
        fields: vec![
            (
                "inputs".to_owned(),
                Value::Array(inputs.iter().map(Input::value).collect()),
            ),
            ("outputs".to_owned(), Value::Object(outputs)),
        ],
        notes,
        files,
    })
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/pipeline/transform_stage.rs"]
mod tests;
