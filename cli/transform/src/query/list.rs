//! The tables of a Pipeline, listed: what `query` answers when it is given no SELECT. Each table
//! has the name SQL reads it by, its rows, its columns, the step and the stage that make it and
//! the folder it lies in. Nothing is run over the rows, and nothing is written.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::path::Path;
use std::sync::PoisonError;

use arrow::datatypes::{DataType, SchemaRef};
use clyote_core::ValidatedConfiguration;
use clyote_core::mapping::CLYOTE_COLUMN_PREFIX;
use clyote_core::output_contract::PAYLOAD_COLUMN;
use clyote_core::transform::Tool;
use clyote_runtime::exit::EXIT_SUCCESS;
use clyote_runtime::flat_parts::published_address;
use clyote_runtime::result::Console;
use clyote_runtime::suggest::Asked;
use clyote_runtime::{load, samples, table};
use serde_json::{Value, json};

use super::names::{Part, written};
use super::{
    Failure, Opened, Place, QueryArgs, READ_TIMEOUT, Refusal, Table, database_table, stored_table,
    tables_of,
};
use crate::command::register;

/// The columns a line of the text list names before it counts the rest.
const NAMED_COLUMNS: usize = 4;
/// The code of a table that was never committed, which the list says of the table and goes on.
const NOT_COMMITTED: &str = "CLY-QUERY-TABLE-NOT-COMMITTED";

/// One table of the list.
#[derive(Debug)]
struct Listed {
    part: Part,
    /// The name SQL reads it by.
    name: String,
    stage: Option<String>,
    /// `None` when no run has committed the table.
    rows: Option<u64>,
    columns: Vec<(String, &'static str)>,
    /// The folder of its files, when a data folder holds them.
    folder: Option<String>,
    /// The command that commits it.
    command: String,
}

/// What a committed table holds.
struct Held {
    rows: u64,
    columns: Vec<(String, &'static str)>,
    folder: Option<String>,
}

/// Prints the list of the tables of the Pipeline and returns the exit code.
pub(super) fn list(
    args: &QueryArgs,
    path: &Path,
    loaded: &ValidatedConfiguration,
    document: &Value,
    asked: Asked<'_>,
    sample: Option<&samples::Record>,
    console: &mut dyn Console,
) -> Result<u8, Failure> {
    let tables = tables_of(loaded, document);
    let mut opened = Opened::default();
    let mut stages: BTreeMap<(&str, &str), ValidatedConfiguration> = BTreeMap::new();
    let mut listed = Vec::new();
    for table in &tables {
        let held = match &table.place {
            Place::Stream { key } => {
                held(table, loaded, &loaded.pipeline_id, key, asked, &mut opened)
            }
            Place::Stage { tool, id } => {
                // Each stage is loaded once, for its first table.
                let stage = match stages.entry((tool.key(), id.as_str())) {
                    Entry::Occupied(loaded) => loaded.into_mut(),
                    Entry::Vacant(slot) => slot.insert(
                        load::load_stage(Some(path), *tool, Some(id), register)
                            .map_err(Failure::Load)?,
                    ),
                };
                let pipeline_id = format!("{id}--{}", table.name);
                let key = clyote_core::commit::stream_key(None, &table.name);
                held(table, stage, &pipeline_id, &key, asked, &mut opened)
            }
        };
        let held = match held {
            Ok(held) => Some(held),
            Err(refusal) if refusal.code == NOT_COMMITTED => None,
            Err(refusal) => return Err(refusal.into()),
        };
        let stage = table.stage();
        let enriches = matches!(
            table.place,
            Place::Stage {
                tool: Tool::Enrich,
                ..
            }
        );
        let (rows, columns, folder) = match held {
            Some(held) => (Some(held.rows), held.columns, held.folder),
            None => (None, Vec::new(), None),
        };
        listed.push(Listed {
            part: table.part(),
            name: written(table, &tables).to_string(),
            stage: stage.map(str::to_owned),
            rows,
            columns,
            folder,
            command: asked.run(stage, enriches),
        });
    }
    opened.release();
    // The parts in the order of the steps; within one, the order of the Pipeline.
    listed.sort_by_key(|listed| listed.part);
    if args.json || !table::at_terminal() {
        console.out(&as_json(&listed, sample).to_string());
    } else {
        if let Some(sample) = sample {
            console.out(&sample.line());
        }
        for line in as_text(&listed, asked, sample.is_some()) {
            console.out(&line);
        }
    }
    Ok(EXIT_SUCCESS)
}

/// The rows, columns and folder of `table`, which the run `pipeline_id` of `loaded` wrote under
/// the stream `key`.
fn held(
    table: &Table,
    loaded: &ValidatedConfiguration,
    pipeline_id: &str,
    key: &str,
    asked: Asked<'_>,
    opened: &mut Opened,
) -> Result<Held, Refusal> {
    if clyote_core::destinations::runtime(&loaded.destination_type)
        .is_some_and(|runtime| runtime.reads_tables())
    {
        let relation = database_table(table, loaded, pipeline_id, key, asked, opened)?;
        let rows = relation
            .database
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .rows(relation.committed())
            .map_err(|message| Refusal::during("CLY-QUERY-READ-FAILED", message))?;
        return Ok(Held {
            rows,
            columns: columns_of(&relation.schema),
            folder: None,
        });
    }
    let relation = stored_table(table, loaded, pipeline_id, key, asked)?;
    let folder = published_address(
        &mut *relation
            .store
            .lock()
            .unwrap_or_else(PoisonError::into_inner),
        loaded,
        pipeline_id,
        key,
        READ_TIMEOUT,
    );
    Ok(Held {
        rows: relation.objects.iter().map(|object| object.records).sum(),
        columns: columns_of(&relation.schema),
        folder,
    })
}

/// The columns a person asks of: those of the writer are left out, but what enrich says of a row,
/// and the stored record where a table has no column of its own.
fn columns_of(schema: &SchemaRef) -> Vec<(String, &'static str)> {
    let column = |name: &str, data_type: &DataType| (name.to_owned(), type_word(data_type));
    let kept: Vec<(String, &'static str)> = schema
        .fields()
        .iter()
        .filter(|field| {
            field
                .name()
                .strip_prefix(CLYOTE_COLUMN_PREFIX)
                .is_none_or(|rest| rest == "enrich_status")
        })
        .map(|field| column(field.name(), field.data_type()))
        .collect();
    if !kept.is_empty() {
        return kept;
    }
    schema
        .fields()
        .iter()
        .filter(|field| field.name() == PAYLOAD_COLUMN)
        .map(|field| column(field.name(), field.data_type()))
        .collect()
}

/// The word for a column's type.
fn type_word(data_type: &DataType) -> &'static str {
    match data_type {
        DataType::Null => "null",
        DataType::Boolean => "boolean",
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string",
        DataType::Date32 | DataType::Date64 => "date",
        DataType::Timestamp(..) => "timestamp",
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => "binary",
        DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..) => "array",
        DataType::Struct(_) | DataType::Map(..) => "object",
        other if other.is_integer() => "integer",
        other if other.is_numeric() => "number",
        _ => "other",
    }
}

/// The list as one JSON document, told apart from a result by its key.
fn as_json(listed: &[Listed], sample: Option<&samples::Record>) -> Value {
    let tables: Vec<Value> = listed
        .iter()
        .map(|listed| {
            let columns: Vec<Value> = listed
                .columns
                .iter()
                .map(|(name, kind)| json!({"name": name, "type": kind}))
                .collect();
            let mut entry = json!({
                "name": listed.name,
                "step": listed.part.step(),
                "rows": listed.rows,
                "columns": columns,
                "folder": listed.folder,
            });
            if let Some(stage) = &listed.stage {
                entry["stage"] = json!(stage);
            }
            entry
        })
        .collect();
    let mut document = json!({"tables": tables});
    if let Some(sample) = sample {
        document["sample"] = sample.to_json();
    }
    document
}

/// `count` with a comma between each three digits.
fn grouped(count: u64) -> String {
    let digits = count.to_string();
    let mut grouped = String::new();
    for (at, digit) in digits.chars().enumerate() {
        if at > 0 && (digits.len() - at).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    grouped
}

/// The folder above the table folder `folder`, as a person reads it.
fn above(folder: &str) -> Option<String> {
    let (above, _) = folder.trim_end_matches('/').rsplit_once('/')?;
    Some(format!("{}/", clyote_core::home::shown(Path::new(above))))
}

/// The columns of one line: the first ones, and how many more there are.
fn named_columns(columns: &[(String, &'static str)]) -> String {
    let named: Vec<String> = columns
        .iter()
        .take(NAMED_COLUMNS)
        .map(|(name, _)| table::clean(name))
        .collect();
    let named = named.join(", ");
    match columns.len().saturating_sub(NAMED_COLUMNS) {
        0 => named,
        more => format!("{named}, and {more} more"),
    }
}

/// The list as a person reads it: a line for each part, a line for each table, and one command
/// that asks a table that is there.
fn as_text(listed: &[Listed], asked: Asked<'_>, sample: bool) -> Vec<String> {
    let mut lines = Vec::new();
    for part in Part::ALL {
        let of_part: Vec<&Listed> = listed.iter().filter(|listed| listed.part == part).collect();
        if of_part.is_empty() {
            continue;
        }
        // One folder is named for the part only when every table of it lies there.
        let folders: Vec<Option<String>> = of_part
            .iter()
            .filter_map(|listed| listed.folder.as_deref())
            .map(above)
            .collect();
        let folder = folders
            .first()
            .filter(|first| folders.iter().all(|folder| folder == *first))
            .and_then(Clone::clone)
            .unwrap_or_default();
        let from = format!("from {}", part.step());
        lines.push(
            format!("{:<15}{from:<32}{}", part.schema(), table::clean(&folder))
                .trim_end()
                .to_owned(),
        );
        for listed in &of_part {
            let name = table::clean(&listed.name);
            let rest = match listed.rows {
                Some(rows) => {
                    let noun = if rows == 1 { "row" } else { "rows" };
                    let rows = format!("{} {noun}", grouped(rows));
                    format!("{rows:<14}{}", named_columns(&listed.columns))
                }
                None => {
                    let why = if sample {
                        "not in the sample:"
                    } else {
                        "not run yet:"
                    };
                    format!("{why}  {}", listed.command)
                }
            };
            // Two stages of a part may write one name; each line then says which it is.
            let twice = match &listed.stage {
                Some(stage)
                    if of_part
                        .iter()
                        .filter(|other| other.name == listed.name)
                        .count()
                        > 1 =>
                {
                    format!("  (stage {stage})")
                }
                _ => String::new(),
            };
            lines.push(format!("  {name:<30} {rest}{twice}").trim_end().to_owned());
        }
    }
    if lines.is_empty() {
        lines.push("This Pipeline has no table.".to_owned());
        return lines;
    }
    // A table of a later step says more than what it was made from.
    let ask = [Part::Transformed, Part::Enriched, Part::Raw]
        .into_iter()
        .find_map(|part| {
            listed
                .iter()
                .find(|listed| listed.part == part && listed.rows.is_some())
        });
    if let Some(listed) = ask {
        lines.push(String::new());
        lines.push(format!("  Ask: {}", asked.rows_of(&listed.name)));
    }
    lines
}

#[cfg(test)]
#[path = "../../tests/unit/query/list.rs"]
mod tests;
