//! The `transform` stage `create stage --kind transform` writes: what it reads, one output table for
//! each stream of the source, or one for the first table of a stage when it reads no stream, with a
//! starter SQL file and the primary key; and the table's schema where the columns cannot be planned
//! from the SQL. A table has the name of its stage, and the stream after it when there are several.
//! `--transform-sql` gives a table's SQL: it is written as given, the check of the stage plans it,
//! and the table's columns are those it gives.
use super::{Built, Problem, StageTable, StreamInfo, key_example};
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
    /// The SQL given for output tables, each `TABLE=SELECT`: written in place of the starter.
    pub(super) sql: Vec<String>,
    pub(super) keys: Vec<String>,
    /// The tables the stages of this file write.
    pub(super) stage_tables: Vec<StageTable>,
    /// Each table needs its `schema`, as the columns cannot be planned from the SQL: an Iceberg
    /// destination, or a source that is read as it is.
    pub(super) declare: bool,
}

/// One input of the stage.
struct Input {
    /// The stream, or the table of `stage`.
    stream: String,
    /// The stage of this file that writes the table the input reads.
    stage: Option<String>,
    pipeline: Option<String>,
    relation: String,
}

impl Input {
    /// Whether the input is a stream of the Pipeline's own source.
    fn own(&self) -> bool {
        self.stage.is_none() && self.pipeline.is_none()
    }

    /// The input as the stage writes it: the table of a stage as `stage` and `table`, a stream as
    /// `stream`, with `pipeline` when another Pipeline writes it; `as` only when it says something.
    fn value(&self) -> Value {
        let mut input = Map::new();
        if let Some(stage) = &self.stage {
            input.insert("stage".to_owned(), json!(stage));
            input.insert("table".to_owned(), json!(self.stream));
        } else {
            if let Some(pipeline) = &self.pipeline {
                input.insert("pipeline".to_owned(), json!(pipeline));
            }
            input.insert("stream".to_owned(), json!(self.stream));
        }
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
/// holds one scalar type. The second value names those columns. What says nothing about a table,
/// the dialect of the document and that other columns are allowed, is left out.
fn table_schema(stream_schema: &Value) -> (Value, Vec<String>) {
    let mut schema = stream_schema.clone();
    if let Some(keys) = schema.as_object_mut() {
        keys.remove("$schema");
        if keys.get("additionalProperties") == Some(&Value::Bool(true)) {
            keys.remove("additionalProperties");
        }
    }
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
    (schema, texts)
}

fn starter_sql(input: &Input, columns: &[String], texts: &[String], declare: bool) -> String {
    let relation = input.relation.as_str();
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
        let declared = if declare {
            ", and the schema declares them as strings"
        } else {
            ""
        };
        format!(
            "-- {}: arrays, objects and mixed types arrive as JSON text{declared}.\n",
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
    let (read, rows) = match &input.stage {
        Some(stage) => (
            format!(
                "table `{}` of stage `{}`",
                clean(&input.stream),
                clean(stage)
            ),
            format!("`{shown}` holds the rows that stage committed."),
        ),
        None => (
            format!("stream `{shown}`"),
            format!("`{shown}` is the raw relation: the rows the raw pipeline committed."),
        ),
    };
    format!(
        "-- Starter SQL of a transform stage for {read}. Edit freely: rename, cast and filter columns.\n\
         -- {rows}\n\
         {note}SELECT\n{}\nFROM {from}\n",
        list.join(",\n")
    )
}

/// The table of a stage, read as a stream is: its declared columns and key.
fn as_stream(written: &StageTable) -> StreamInfo {
    StreamInfo {
        name: written.table.clone(),
        schema: written.schema.clone(),
        primary_key: written
            .primary_key
            .iter()
            .map(|column| vec![column.clone()])
            .collect(),
    }
}

/// The default table of the stage `id`: its name with `_` where it has `-`, and after it the
/// relation when the stage writes `several`. `None` when that cannot name a table.
pub(super) fn default_table(id: &str, relation: &str, several: bool) -> Option<String> {
    let stage = id.replace('-', "_");
    let named = if several {
        format!("{stage}_{relation}")
    } else {
        stage
    };
    valid_table(&named).then_some(named)
}

/// `name`, or `name_2`, `name_3` and so on when a stage of the file writes a table of that name.
pub(super) fn unused_table(name: &str, tables: &[StageTable]) -> String {
    let written = |wanted: &str| tables.iter().any(|table| table.table == wanted);
    if !written(name) {
        return name.to_owned();
    }
    (2..)
        .map(|number| format!("{name}_{number}"))
        .find(|numbered| !written(numbered))
        .expect("a file holds finitely many tables")
}

/// The tables `--transform-sql` names, each with its SQL. The first `=` splits, so the SQL keeps
/// its own.
fn given_sql(entries: &[String]) -> Result<Vec<(&str, &str)>, Problem> {
    let mut given: Vec<(&str, &str)> = Vec::new();
    for entry in entries {
        let Some((table, sql)) = entry
            .split_once('=')
            .filter(|(_, sql)| !sql.trim().is_empty())
        else {
            return Err(Problem::refused(format!(
                "--transform-sql takes TABLE=SELECT, the table and then its SQL, not {:?}",
                clean(entry)
            )));
        };
        if given.iter().any(|(named, _)| *named == table) {
            return Err(Problem::refused(format!(
                "--transform-sql gives the SQL of the table {table:?} twice: give it once"
            )));
        }
        given.push((table, sql));
    }
    Ok(given)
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
    // Each input: the stream or table, the stage or other Pipeline that committed it when it is
    // not this Pipeline's source, and the relation the SQL reads it as.
    let mut inputs: Vec<Input> = Vec::new();
    for text in &flags.inputs {
        let (place, relation) = match text.split_once('=') {
            Some((place, relation)) => (place, Some(relation)),
            None => (text.as_str(), None),
        };
        let (named, stream) = match place.split_once(':') {
            Some((named, stream)) => (Some(named), stream),
            None => (None, place),
        };
        // A table of a stage of this file: `STAGE:TABLE`, or `<stage>--<table>:TABLE`.
        let stage = named
            .and_then(|named| StageTable::find(&flags.stage_tables, named, stream))
            .map(|written| written.stage.clone());
        if stage.is_none()
            && let Some(named) = named
            && flags
                .stage_tables
                .iter()
                .any(|written| written.stage == named)
        {
            let tables = StageTable::listed(&flags.stage_tables);
            return Err(Problem::coded(
                "CLY-STAGE-INPUT-INVALID",
                format!(
                    "--stream {text:?}: the stage {named:?} writes no table {stream:?}; the tables of this file are {tables}"
                ),
            ));
        }
        if named.is_none() && !selected.iter().any(|name| name == stream) {
            let tables = StageTable::listed(&flags.stage_tables);
            return Err(Problem::coded(
                "CLY-STAGE-INPUT-INVALID",
                format!(
                    "--stream {text:?} is not a stream this Pipeline selects, and a stage's table is read as STAGE:TABLE; the tables of this file are {tables}"
                ),
            ));
        }
        inputs.push(Input {
            stream: stream.to_owned(),
            pipeline: named.filter(|_| stage.is_none()).map(str::to_owned),
            stage,
            relation: relation.unwrap_or(stream).to_owned(),
        });
    }
    if inputs.is_empty() {
        inputs = selected
            .iter()
            .map(|stream| Input {
                stream: stream.clone(),
                stage: None,
                pipeline: None,
                relation: stream.clone(),
            })
            .collect();
    }
    // One table for each input of the Pipeline's own, named after its relation, unless
    // --transform-table or --transform-sql names them. A starter is written from declared columns:
    // those of a stream of the Pipeline's own source, or of a table of a stage of this file. Each
    // table has the relation it is made from, or none when only its SQL says what it reads.
    let written = given_sql(&flags.sql)?;
    let mut tables: Vec<(String, Option<String>)> = Vec::new();
    for entry in &flags.tables {
        let (table, relation) = pair("--transform-table", entry)?;
        if !inputs.iter().any(|input| input.relation == relation) {
            let why = if inputs.iter().any(|input| input.relation == table) {
                format!(
                    "the table comes first, then the input it is made from: write --transform-table {relation}={table}"
                )
            } else {
                format!("{relation:?} is not an input of the stage")
            };
            return Err(Problem::coded(
                "CLY-STAGE-INPUT-INVALID",
                format!("--transform-table {entry:?}: {why}"),
            ));
        }
        tables.push((table.to_owned(), Some(relation.to_owned())));
    }
    for (table, _) in &written {
        if !tables.iter().any(|(named, _)| named == table) {
            let only = match inputs.as_slice() {
                [only] => Some(only.relation.clone()),
                _ => None,
            };
            tables.push(((*table).to_owned(), only));
        }
    }
    if tables.is_empty() {
        let own: Vec<&Input> = inputs.iter().filter(|input| input.own()).collect();
        tables = own
            .iter()
            .map(|input| {
                let table = default_table(&id, &input.relation, own.len() > 1)
                    .unwrap_or_else(|| input.relation.clone());
                let table = unused_table(&table, &flags.stage_tables);
                (table, Some(input.relation.clone()))
            })
            .collect();
    }
    // A stage that reads no stream starts from the first table of a stage it reads. Its output
    // is named apart from the tables the file already writes, whose SQL files are there.
    if tables.is_empty()
        && let Some(input) = inputs.iter().find(|input| input.stage.is_some())
    {
        let table =
            default_table(&id, &input.relation, false).unwrap_or_else(|| input.relation.clone());
        tables.push((
            unused_table(&table, &flags.stage_tables),
            Some(input.relation.clone()),
        ));
    }
    if tables.is_empty() {
        return Err(Problem::refused(
            "the stage reads no stream of this Pipeline and no table of its stages, so no starter table can be written: add one with --stream",
        ));
    }
    // Without `schema` a table has the columns its SQL gives, so an edit of the SQL is enough.
    // The columns of a table of a stage, or of another Pipeline, are not known before a run.
    let declare = flags.declare || inputs.iter().any(|input| !input.own());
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
        let given = written
            .iter()
            .find(|(named, _)| named == table)
            .map(|(_, sql)| *sql);
        let input = relation.as_ref().map(|relation| {
            inputs
                .iter()
                .find(|input| &input.relation == relation)
                .expect("a table names an input")
        });
        if given.is_none()
            && let Some(input) = input.filter(|input| input.pipeline.is_some())
        {
            let relation = &input.relation;
            return Err(Problem::refused(format!(
                "--transform-table {table}={relation}: {relation:?} is a stream of another Pipeline, whose columns this command does not read; name a stream of this Pipeline, and join the other in the SQL"
            )));
        }
        let of_stage;
        let stream = match input {
            Some(input) if input.pipeline.is_none() => match &input.stage {
                Some(stage) => {
                    of_stage = flags
                        .stage_tables
                        .iter()
                        .find(|written| &written.stage == stage && written.table == input.stream)
                        .map(as_stream)
                        .expect("an input of a stage names one of its tables");
                    Some(&of_stage)
                }
                None => Some(
                    streams
                        .iter()
                        .find(|stream| stream.name == input.stream)
                        .ok_or_else(|| {
                            Problem::refused(format!(
                                "the source offers no stream {:?}",
                                input.stream
                            ))
                        })?,
                ),
            },
            _ => None,
        };
        let schema = stream
            .and_then(|stream| stream.schema.clone())
            .unwrap_or(Value::Null);
        let columns = property_names(&schema);
        if given.is_none()
            && columns.is_empty()
            && let Some(input) = input
        {
            return Err(Problem::refused(format!(
                "stream {:?} declares no columns, so there is nothing to select for its table in the transform stage",
                input.relation
            )));
        }
        let key = match keys.get(table) {
            Some(key) => key.clone(),
            None => {
                let found = stream.and_then(|stream| key_columns(stream, &columns));
                let Some((key, required)) = found else {
                    return Err(Problem::refused(match input {
                        Some(input) if given.is_none() => format!(
                            "stream {:?} has no primary key and no required columns to deduplicate on: name the key with --transform-key {table}={}",
                            input.relation,
                            key_example(columns.iter())
                        ),
                        _ => format!(
                            "the table {table:?} has no key to deduplicate on: name a column of its result with --transform-key {table}=COLUMN[,COLUMN]"
                        ),
                    }));
                };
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
        let mut output = json!({"sql": sql, "primary_key": key});
        let content = match (given, input) {
            // The columns of SQL that was given are those it gives, so no schema is written.
            (Some(given), _) => format!("{}\n", given.trim_end()),
            (None, Some(input)) => {
                let (schema, texts) = table_schema(&schema);
                if declare {
                    output["schema"] = schema;
                }
                starter_sql(input, &columns, &texts, declare)
            }
            (None, None) => unreachable!("a table without SQL names an input"),
        };
        outputs.insert(table.clone(), output);
        files.push((PathBuf::from(sql), content));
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
