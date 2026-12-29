//! What `create pipeline` chooses for a source that reads a database: which tables, whether to
//! read whole tables, only new or updated rows or the changes of the log, and the column each
//! table is read by.
use super::super::{
    Problem,
    interactive::{Prompter, ask_with_attempts, or_near},
    probe::Scratch,
    selection::{Chosen, Offered},
};
use super::{Block, refused};
use crate::commands::{
    discover::{DiscoverArgs, discover_catalog},
    source::source_type,
};
use serde_json::{Map, Value, json};
use std::path::Path;

/// Whether the source kind reads the tables of a database, which a Pipeline names by itself.
pub(super) fn reads_tables(kind: &str) -> bool {
    source_type(kind).is_some_and(|entry| entry.tables)
}

/// A `--stream` of `schema.table[:mode]` as `schema/table[:mode]`, the form that names the
/// namespace, for the kinds whose adapters read the two as one name.
pub(crate) fn with_namespace(kind: &str, request: &str) -> String {
    if !source_type(kind).is_some_and(|entry| entry.dotted_tables) || request.contains('/') {
        request.to_owned()
    } else {
        request.replacen('.', "/", 1)
    }
}

/// The one mode a type of declared streams reads in, when it has one.
pub(super) fn only_mode(kind: &str) -> Option<&'static str> {
    source_type(kind).and_then(|entry| entry.only_mode)
}

/// The streams a manifest declares itself, as those of the `files` and `sheets` types do.
pub(super) fn declared_streams(kind: &str, document: &Value) -> Vec<Offered> {
    let modes: Vec<String> = only_mode(kind).map_or_else(
        || vec!["full_refresh".to_owned(), "incremental".to_owned()],
        |mode| vec![mode.to_owned()],
    );
    ["streams", "sheets"]
        .into_iter()
        .filter_map(|key| document.get(key).and_then(Value::as_array))
        .flatten()
        .filter_map(|stream| {
            Some(Offered {
                name: stream["name"].as_str()?.to_owned(),
                namespace: stream["namespace"].as_str().map(str::to_owned),
                modes: modes.clone(),
            })
        })
        .collect()
}

/// What to say of the streams the manifest of a source type declares, written to `manifest`:
/// they are an example. The streams of an API manifest are the API's own.
pub(super) fn example_note(kind: &str, document: &Value, manifest: &Path) -> Option<String> {
    (kind != "manifest" && !declared_streams(kind, document).is_empty()).then(|| {
        format!(
            "The streams in {} are an example: replace them with yours",
            manifest.display()
        )
    })
}

/// A streaming stream, such as a webhook, is read incrementally and no other way: that is its mode
/// when neither `--sync-mode` nor a `NAME:MODE` chose one.
pub(super) fn read_streaming_incrementally(
    document: &Value,
    requests: &[String],
    mode: Option<&str>,
    chosen: &mut [Chosen],
) {
    if mode.is_some() || requests.iter().any(|request| request.contains(':')) {
        return;
    }
    let streaming = |name: &str| {
        document["streams"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|stream| stream["name"] == name && stream.get("streaming").is_some())
    };
    for item in chosen
        .iter_mut()
        .filter(|item| streaming(&item.stream.name))
    {
        item.mode = "incremental".to_owned();
    }
}

/// Whether the values of the type choose between whole tables and only changes.
pub(super) fn offers_changes(schema: &Value) -> bool {
    schema["properties"]["replication_method"]["enum"]
        .as_array()
        .is_some_and(|allowed| {
            ["standard", "cdc"]
                .into_iter()
                .all(|method| allowed.iter().any(|value| value.as_str() == Some(method)))
        })
}

/// Whether the source reads only what changed.
pub(super) fn reads_changes(config: &Map<String, Value>) -> bool {
    config.get("replication_method").and_then(Value::as_str) == Some("cdc")
}

/// How the tables of a database are read on each run.
#[derive(Debug, PartialEq)]
pub(super) enum Reading {
    Tables,
    /// Only the rows that are new or updated, by a column of each table.
    New,
    Changes,
}

/// Ask how to read the tables; `changes_offered` says whether the type reads the log too.
pub(super) fn ask_reading(
    prompter: &mut dyn Prompter,
    changes_offered: bool,
) -> Result<Reading, Vec<Problem>> {
    let (question, expected) = if changes_offered {
        (
            "Read whole tables on each run, only new or updated rows, or changes from the log: tables, new or changes [tables]:",
            "tables, new or changes",
        )
    } else {
        (
            "Read whole tables on each run, or only new or updated rows: tables or new [tables]:",
            "tables or new",
        )
    };
    ask_with_attempts(
        prompter,
        question,
        "tables: every row on each run. new: the rows added or changed since the last run, told by a column such as updated_at. changes: each insert, update and delete, from the database's log.",
        "input ended before the question was answered; give --cursor NAME=COLUMN, or --source-value replication_method=standard or =cdc",
        |answer| match answer {
            "" | "tables" => Ok(Reading::Tables),
            "new" => Ok(Reading::New),
            "changes" if changes_offered => Ok(Reading::Changes),
            written => Err(or_near(
                expected,
                written,
                ["tables", "new", "changes"]
                    .into_iter()
                    .filter(|word| changes_offered || *word != "changes"),
            )),
        },
    )
    .map_err(refused)
}

/// The tables of the source with their columns, read as `list streams` reads them, through a
/// Pipeline of a scratch folder that names no table.
pub(super) fn read_catalog(
    source_id: &str,
    manifest: &[u8],
    source: &Block,
) -> Result<Value, String> {
    let scratch = Scratch::new(source_id, manifest)?;
    scratch.write_pipeline(&source.config, &source.secrets, &[])?;
    discover_catalog(&DiscoverArgs {
        pipeline: Some(scratch.pipeline.clone()),
        json: false,
    })
    .map_err(|error| error.to_string())
}

/// What a chosen table is read by, beyond its name and mode.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct TableRead {
    /// The column, and whether it holds dates or times.
    column: Option<(String, bool)>,
    primary_key: Vec<String>,
    /// The columns of a key taken without being asked for ([`Reads::keys_wanted`]), as the
    /// output schema declares them.
    wanted_columns: Map<String, Value>,
    /// The table has a key, and the output schema cannot declare the columns a deduplicating
    /// write reads: it is appended.
    unkept: bool,
}

impl TableRead {
    /// Whether the table has a key to keep one row of.
    pub(super) fn keyed(&self) -> bool {
        !self.primary_key.is_empty()
    }

    /// Whether the table has a key that its Pipeline cannot keep.
    pub(super) fn unkept(&self) -> bool {
        self.unkept
    }

    /// The key columns the output schema declares for a key that was not asked for.
    pub(super) fn wanted_columns(&self) -> &Map<String, Value> {
        &self.wanted_columns
    }

    /// The table without its key, for a write that appends.
    pub(super) fn without_key(&self) -> Self {
        Self {
            column: self.column.clone(),
            ..Self::default()
        }
    }

    /// Add the column and the key to the Pipeline's `stream`.
    pub(super) fn write(&self, stream: &mut Value) {
        if let Some((column, datetime)) = &self.column {
            stream["cursor_field"] = json!(column);
            if *datetime {
                stream["cursor_kind"] = json!("datetime");
            }
        }
        if !self.primary_key.is_empty() {
            stream["primary_key"] = json!(self.primary_key);
        }
    }
}

/// What the flags and the answers say of the read.
pub(super) struct Reads<'a> {
    pub(super) kind: &'a str,
    /// The source reads the log.
    pub(super) changes: bool,
    /// The manifest declares streams itself, so no table is named by the Pipeline alone.
    pub(super) declared: bool,
    /// The `--stream` values and `--sync-mode`.
    pub(super) requests: &'a [String],
    pub(super) mode: Option<&'a str>,
    /// The write mode keeps one row for each key.
    pub(super) deduped: bool,
    /// Such a write ranks the rows of one key by the column the table is read by, so the output
    /// schema declares that column too. A source that reads oldest first needs none.
    pub(super) cursor_ranks: bool,
    /// The destination can keep one row for each key and no write mode was asked for: the key of
    /// each table read by a column is taken where the source gives one.
    pub(super) keys_wanted: bool,
    /// The person at the terminal asked for only new or updated rows.
    pub(super) ask_columns: bool,
}

/// One `--cursor NAME=COLUMN`, with what its suffix says of the column.
struct CursorFlag {
    table: String,
    column: String,
    datetime: Option<bool>,
}

fn cursor_flag(kind: &str, text: &str) -> Result<CursorFlag, String> {
    let parts = text.split_once('=').map(|(table, rest)| {
        let (column, datetime) = match rest.rsplit_once(':') {
            Some((column, "datetime")) => (column, Some(true)),
            Some((column, "incrementing")) => (column, Some(false)),
            _ => (rest, None),
        };
        (table, column, datetime)
    });
    match parts {
        Some((table, column, datetime))
            if !table.is_empty() && !column.is_empty() && !column.contains(':') =>
        {
            Ok(CursorFlag {
                table: with_namespace(kind, table),
                column: column.to_owned(),
                datetime,
            })
        }
        _ => Err(format!("--cursor expects NAME=COLUMN, not {text:?}.")),
    }
}

/// Whether `name`, a `NAME` or `NAMESPACE/NAME`, names `stream`.
fn names(name: &str, stream: &Offered) -> bool {
    match name.split_once('/') {
        Some((namespace, bare)) => {
            stream.name == bare && stream.namespace.as_deref() == Some(namespace)
        }
        None => stream.name == name,
    }
}

fn shown(stream: &Offered) -> String {
    match &stream.namespace {
        Some(namespace) => format!("{namespace}/{}", stream.name),
        None => stream.name.clone(),
    }
}

/// Whether the flags ask for `stream` to be read whole.
fn asked_whole(reads: &Reads<'_>, stream: &Offered) -> bool {
    let own = reads
        .requests
        .iter()
        .filter_map(|request| request.rsplit_once(':'))
        .find(|(name, _)| names(name, stream))
        .map(|(_, mode)| mode);
    own.or(reads.mode) == Some("full_refresh")
}

/// Whether the column of a table, as the source describes it, holds dates or times; `None` when
/// it cannot be a cursor.
fn column_is_time(property: &Value) -> Option<bool> {
    let kind = match &property["type"] {
        Value::Array(kinds) => kinds.iter().find(|kind| *kind != "null")?,
        kind => kind,
    };
    match (kind.as_str()?, property["format"].as_str()) {
        ("integer", _) => Some(false),
        ("string", Some("date" | "date-time")) => Some(true),
        _ => None,
    }
}

/// The table of `catalog` that `stream` names.
fn catalog_table<'a>(catalog: &'a Value, stream: &Offered) -> Result<&'a Value, String> {
    let found: Vec<&Value> = catalog["streams"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|table| {
            table["name"].as_str() == Some(stream.name.as_str())
                && stream
                    .namespace
                    .as_deref()
                    .is_none_or(|namespace| table["namespace"].as_str() == Some(namespace))
        })
        .collect();
    match found.as_slice() {
        [table] => Ok(table),
        [] => Err(format!("The source has no table {}.", shown(stream))),
        _ => Err(format!(
            "Several schemas have a table {}: name it as SCHEMA/TABLE.",
            stream.name
        )),
    }
}

/// The columns of `table` that can be a cursor.
fn cursor_columns(table: &Value, time_cursor: bool) -> Vec<String> {
    table["json_schema"]["properties"]
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(_, property)| column_is_time(property).is_some_and(|time| time_cursor || !time))
        .map(|(name, _)| name.clone())
        .collect()
}

fn ask_column(
    prompter: &mut dyn Prompter,
    stream: &Offered,
    columns: &[String],
) -> Result<String, Vec<Problem>> {
    let usual = columns.iter().find(|column| *column == "updated_at");
    let suggested = usual.map_or_else(String::new, |column| format!(" [{column}]"));
    ask_with_attempts(
        prompter,
        &format!(
            "Column of {} that grows with each new or updated row, one of {}{suggested}:",
            shown(stream),
            columns.join(", ")
        ),
        "The column whose value grows when a row is added or changed, such as updated_at or an id that counts up.",
        "input ended before the question was answered; give --cursor NAME=COLUMN",
        |answer| {
            if answer.is_empty()
                && let Some(column) = usual
            {
                return Ok(column.clone());
            }
            columns
                .iter()
                .find(|column| *column == answer)
                .cloned()
                .ok_or_else(|| {
                    or_near(
                        format!("one of {}", columns.join(", ")),
                        answer,
                        columns.iter().map(String::as_str),
                    )
                })
        },
    )
    .map_err(refused)
}

fn invalid(message: impl Into<String>) -> Vec<Problem> {
    vec![Problem::new(
        "CLY-PIPELINE-STREAM-INVALID",
        "pipeline",
        "/extract/streams",
        message.into(),
    )]
}

/// How the chosen tables are read, and what the output schema of the Pipeline declares for them.
#[derive(Debug)]
pub(super) struct ReadPlan {
    pub(super) tables: Vec<TableRead>,
    /// The key columns of a deduplicating write. It finds the key among typed columns only, and
    /// a table of a database declares none without this.
    pub(super) key_columns: Map<String, Value>,
    /// The keys wanted are unknown: the source could not be read.
    pub(super) unread: bool,
}

/// The type a key column is declared with.
fn key_type(property: &Value) -> Option<&str> {
    let kind = match &property["type"] {
        Value::Array(kinds) => kinds.iter().find(|kind| *kind != "null")?,
        kind => kind,
    };
    // A decimal would be written as a floating-point number, which does not keep a key exact.
    kind.as_str()
        .filter(|kind| matches!(*kind, "integer" | "string" | "boolean"))
}

/// How the output schema declares a column a table is read by: an integer, or a text that says
/// it holds dates or date-times. `None` for a column that is neither.
fn cursor_declaration(property: &Value) -> Option<Value> {
    Some(if column_is_time(property)? {
        json!({"type": ["string", "null"], "format": property["format"]})
    } else {
        json!({"type": ["integer", "null"]})
    })
}

/// The declaration of the column `table` is read by. `None` when the column cannot be declared,
/// or another of the chosen tables has a column of that name with another type: one output schema
/// serves every table.
fn ranked_column(catalog: &Value, chosen: &[Chosen], table: &Value, column: &str) -> Option<Value> {
    let declared = cursor_declaration(&table["json_schema"]["properties"][column])?;
    let agreed = chosen.iter().all(|other| {
        catalog_table(catalog, &other.stream).is_ok_and(|other| {
            let property = &other["json_schema"]["properties"][column];
            property.is_null() || cursor_declaration(property).as_ref() == Some(&declared)
        })
    });
    agreed.then_some(declared)
}

/// The key of each chosen table, added to the table it is read as, and the columns that hold them.
/// One output schema serves every table, so a column of a key has one type in all of them.
fn key_columns(
    catalog: &Value,
    chosen: &[Chosen],
    planned: &mut [TableRead],
    cursor_ranks: bool,
) -> Result<Map<String, Value>, String> {
    let tables = chosen
        .iter()
        .map(|item| catalog_table(catalog, &item.stream))
        .collect::<Result<Vec<_>, _>>()?;
    let mut columns = Map::new();
    for ((item, table), read) in chosen.iter().zip(&tables).zip(planned.iter_mut()) {
        let key: Vec<String> = table["primary_key"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|path| path[0].as_str().map(str::to_owned))
            .collect();
        if key.is_empty() {
            return Err(format!(
                "{} has no primary key, which a deduplicating write mode needs: create with --write-mode append.",
                shown(&item.stream)
            ));
        }
        for column in &key {
            let kind = key_type(&table["json_schema"]["properties"][column]).ok_or_else(|| {
                format!(
                    "The key column {column} of {} is not an integer or a text, so a deduplicating write mode cannot keep it: create with --write-mode append.",
                    shown(&item.stream)
                )
            })?;
            columns.insert(column.clone(), json!({"type": [kind, "null"]}));
        }
        read.primary_key = key;
    }
    for (column, declared) in &columns {
        for (item, table) in chosen.iter().zip(&tables) {
            let property = &table["json_schema"]["properties"][column];
            if !property.is_null() && key_type(property) != declared["type"][0].as_str() {
                return Err(format!(
                    "One Pipeline writes one schema for all its tables, and column {column} of {} has another type than the key column of that name: create a Pipeline for each.",
                    shown(&item.stream)
                ));
            }
        }
    }
    for ((item, table), read) in chosen.iter().zip(&tables).zip(planned.iter()) {
        let Some((column, _)) = read.column.as_ref().filter(|_| cursor_ranks) else {
            continue;
        };
        let declared = ranked_column(catalog, chosen, table, column).ok_or_else(|| {
            format!(
                "A deduplicating write ranks the rows of {} by column {column}, which is not one integer, date or timestamp column in all the tables of this Pipeline: create with --write-mode append, or a Pipeline for each table.",
                shown(&item.stream)
            )
        })?;
        columns.insert(column.clone(), declared);
    }
    Ok(columns)
}

/// The key of each table read by a column, where it has one that a deduplicating write keeps:
/// a table without one, or whose key column has another type in another table, stays as it is.
fn wanted_keys(catalog: &Value, chosen: &[Chosen], planned: &mut [TableRead], cursor_ranks: bool) {
    let mut declared = Map::new();
    for (item, read) in chosen.iter().zip(planned) {
        if read.column.is_none() {
            continue;
        }
        let Ok(table) = catalog_table(catalog, &item.stream) else {
            continue;
        };
        let key: Vec<String> = table["primary_key"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|path| path[0].as_str().map(str::to_owned))
            .collect();
        let columns: Option<Map<String, Value>> = key
            .iter()
            .map(|column| {
                let kind = key_type(&table["json_schema"]["properties"][column])?;
                let same = chosen.iter().all(|other| {
                    catalog_table(catalog, &other.stream).is_ok_and(|other| {
                        let property = &other["json_schema"]["properties"][column];
                        property.is_null() || key_type(property) == Some(kind)
                    })
                });
                let declared_so = declared
                    .get(column)
                    .is_none_or(|found: &Value| found["type"][0] == kind);
                (same && declared_so).then(|| (column.clone(), json!({"type": [kind, "null"]})))
            })
            .collect();
        if key.is_empty() {
            continue;
        }
        let columns = columns.and_then(|mut columns| {
            if let Some((column, _)) = read.column.as_ref().filter(|_| cursor_ranks) {
                let ranked = ranked_column(catalog, chosen, table, column)?;
                if declared
                    .get(column)
                    .is_some_and(|found: &Value| found["type"] != ranked["type"])
                {
                    return None;
                }
                columns.insert(column.clone(), ranked);
            }
            Some(columns)
        });
        match columns {
            Some(columns) => {
                declared.extend(columns.clone());
                read.primary_key = key;
                read.wanted_columns = columns;
            }
            None => read.unkept = true,
        }
    }
}

/// The column each chosen table is read by, from `--cursor` or from the answers, which are added
/// to `cursors`. A table with one is incremental. The source is read, with `catalog`, only for
/// what the flags leave unsaid: the kind of a column, or the keys a deduplicating write needs.
pub(super) fn plan_reads(
    reads: &Reads<'_>,
    chosen: &mut [Chosen],
    cursors: &mut Vec<String>,
    catalog: impl FnOnce() -> Result<Value, String>,
    prompter: &mut dyn Prompter,
) -> Result<ReadPlan, Vec<Problem>> {
    let tables = reads_tables(reads.kind) && !reads.declared;
    if !cursors.is_empty() && (!tables || reads.changes) {
        return Err(invalid(if reads.changes {
            "--cursor and replication_method=cdc are two ways to read only what changed: give one."
        } else {
            "--cursor names a column of a database table, and this source reads none."
        }));
    }
    let mut planned: Vec<TableRead> = chosen.iter().map(|_| TableRead::default()).collect();
    if !tables || reads.changes {
        return Ok(ReadPlan {
            tables: planned,
            key_columns: Map::new(),
            unread: false,
        });
    }
    let mut given: Vec<Option<CursorFlag>> = chosen.iter().map(|_| None).collect();
    for text in cursors.iter() {
        let flag = cursor_flag(reads.kind, text).map_err(invalid)?;
        let matches: Vec<usize> = (0..chosen.len())
            .filter(|index| names(&flag.table, &chosen[*index].stream))
            .collect();
        let [index] = matches.as_slice() else {
            return Err(invalid(format!(
                "--cursor {text:?} names {} of the selected tables; name one with --stream, as SCHEMA/TABLE where two schemas have it.",
                if matches.is_empty() {
                    "none"
                } else {
                    "several"
                }
            )));
        };
        if asked_whole(reads, &chosen[*index].stream) {
            return Err(invalid(format!(
                "{} is asked as full_refresh and given a cursor: drop one of the two.",
                shown(&chosen[*index].stream)
            )));
        }
        if given[*index].replace(flag).is_some() {
            return Err(invalid(format!(
                "{} was given two cursors.",
                chosen[*index].stream.name
            )));
        }
    }
    let asks = |index: usize, item: &Chosen| {
        reads.ask_columns && given[index].is_none() && !asked_whole(reads, &item.stream)
    };
    let unsaid = reads.deduped
        || chosen.iter().enumerate().any(|(index, item)| {
            asks(index, item)
                || given[index]
                    .as_ref()
                    .is_some_and(|flag| flag.datetime.is_none())
        });
    // The keys nobody asked for are no reason to fail: a source that cannot be read gives none.
    let wanted = reads.keys_wanted
        && !reads.deduped
        && chosen
            .iter()
            .enumerate()
            .any(|(index, item)| given[index].is_some() || asks(index, item));
    let mut unread = false;
    let catalog = if unsaid {
        Some(catalog().map_err(|error| {
            invalid(if reads.deduped {
                format!(
                    "A deduplicating write mode needs the primary key of each table, and the source could not be read: {error}. Create with --write-mode append, then add primary_key to each stream and the key columns to output.schema in the Pipeline."
                )
            } else {
                format!(
                    "The table could not be read: {error}. Say what the column holds: --cursor NAME=COLUMN:datetime, or :incrementing."
                )
            })
        })?)
    } else if wanted {
        let found = catalog().ok();
        unread = found.is_none();
        found
    } else {
        None
    };
    let time_cursor = source_type(reads.kind).is_some_and(|entry| entry.time_cursor);
    let asked: Vec<bool> = chosen
        .iter()
        .enumerate()
        .map(|(index, item)| asks(index, item))
        .collect();
    for (index, item) in chosen.iter_mut().enumerate() {
        let table = catalog
            .as_ref()
            .map(|catalog| catalog_table(catalog, &item.stream))
            .transpose();
        let column = match (given[index].take(), asked[index]) {
            (Some(flag), _) => {
                let datetime = match flag.datetime {
                    Some(datetime) => datetime,
                    None => {
                        let table = table.map_err(invalid)?;
                        let property = table.map_or(&Value::Null, |table| {
                            &table["json_schema"]["properties"][&flag.column]
                        });
                        column_is_time(property).ok_or_else(|| {
                            invalid(format!(
                                "{} has no integer, date or timestamp column {}.",
                                shown(&item.stream),
                                flag.column
                            ))
                        })?
                    }
                };
                (flag.column, datetime)
            }
            (None, true) => {
                let table = table.map_err(invalid)?.unwrap_or(&Value::Null);
                let columns = cursor_columns(table, time_cursor);
                if columns.is_empty() {
                    return Err(invalid(format!(
                        "{} has no column it can be read by: read it whole.",
                        shown(&item.stream)
                    )));
                }
                let column = ask_column(prompter, &item.stream, &columns)?;
                let datetime =
                    column_is_time(&table["json_schema"]["properties"][&column]) == Some(true);
                cursors.push(format!(
                    "{}={column}:{}",
                    shown(&item.stream),
                    if datetime { "datetime" } else { "incrementing" }
                ));
                (column, datetime)
            }
            (None, false) => continue,
        };
        if column.1 && !time_cursor {
            return Err(invalid(format!(
                "This source type reads by an integer column only, and {} holds dates.",
                column.0
            )));
        }
        item.mode = "incremental".to_owned();
        planned[index].column = Some(column);
    }
    if let Some((item, _)) = chosen
        .iter()
        .zip(&planned)
        .find(|(item, read)| item.mode == "incremental" && read.column.is_none())
    {
        return Err(invalid(format!(
            "An incremental table is read by a column: name it with --cursor {}=COLUMN, or read only changes with --source-value replication_method=cdc.",
            shown(&item.stream)
        )));
    }
    let key_columns = match &catalog {
        Some(catalog) if reads.deduped => {
            key_columns(catalog, chosen, &mut planned, reads.cursor_ranks).map_err(invalid)?
        }
        Some(catalog) if wanted => {
            wanted_keys(catalog, chosen, &mut planned, reads.cursor_ranks);
            Map::new()
        }
        _ => Map::new(),
    };
    Ok(ReadPlan {
        tables: planned,
        key_columns,
        unread,
    })
}

/// Ask which tables to read, from those the database has: it is read as `list streams` reads it,
/// through a Pipeline of a scratch folder that names no table.
pub(super) fn ask_tables(
    prompter: &mut dyn Prompter,
    source_id: &str,
    manifest: &[u8],
    source: &Block,
) -> Result<Vec<String>, Vec<Problem>> {
    let unlisted = |message: String| {
        vec![Problem::new(
            "CLY-PIPELINE-SAMPLE-FAILED",
            "pipeline",
            "/extract/source",
            format!(
                "The tables could not be listed: {message}. Name each one with --stream SCHEMA.TABLE."
            ),
        )]
    };
    prompter.tell("Listing the tables of the source");
    let catalog = read_catalog(source_id, manifest, source).map_err(unlisted)?;
    let tables: Vec<String> = catalog["streams"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|stream| {
            let name = stream["name"].as_str()?;
            Some(match stream["namespace"].as_str() {
                Some(namespace) => format!("{namespace}/{name}"),
                None => name.to_owned(),
            })
        })
        .collect();
    if tables.is_empty() {
        return Err(unlisted("the source has no table".to_owned()));
    }
    prompter.tell(&format!("Tables: {}", tables.join(", ")));
    let chosen = ask_with_attempts(
        prompter,
        "Tables to read, separated by commas; empty for all:",
        "The tables to copy, as they are listed above. An empty answer takes every one.",
        "input ended before the question was answered; give --stream",
        |answer| {
            let names: Vec<String> = answer
                .split(',')
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .map(|name| {
                    if name.contains('/') {
                        name.to_owned()
                    } else {
                        name.replacen('.', "/", 1)
                    }
                })
                .collect();
            let unknown = names.iter().find(|name| {
                !tables.iter().any(|table| {
                    table == *name
                        || table
                            .split_once('/')
                            .is_some_and(|(_, bare)| bare == **name)
                })
            });
            match unknown {
                Some(unknown) => Err(or_near(
                    format!("{unknown} is not a table of the list"),
                    unknown,
                    tables.iter().map(String::as_str),
                )),
                None => Ok(names),
            }
        },
    )
    .map_err(refused)?;
    Ok(if chosen.is_empty() { tables } else { chosen })
}

#[cfg(test)]
#[path = "../../../../tests/unit/commands/pipeline/create/database/tests.rs"]
mod tests;
