//! Tables a person reads at a terminal. A pipe or a file gets the lines a program read before,
//! so a command lays its result out only where [`at_terminal`] says so.

use std::borrow::Cow;
use std::io::IsTerminal;

use clyote_core::mapping::CLYOTE_COLUMN_PREFIX;
use clyote_core::output_contract::PAYLOAD_COLUMN;
use serde_json::Value;

/// The width of a table when neither the terminal nor `COLUMNS` says one.
const DEFAULT_WIDTH: usize = 100;

/// The narrowest a column is cut to before columns are left out.
const NARROWEST: usize = 8;

/// Whether standard output is a terminal.
#[must_use]
pub fn at_terminal() -> bool {
    std::io::stdout().is_terminal()
}

/// The columns of the terminal standard output writes to.
#[must_use]
pub fn width() -> usize {
    #[cfg(unix)]
    if let Ok(size) = rustix::termios::tcgetwinsize(std::io::stdout())
        && size.ws_col > 0
    {
        return size.ws_col.into();
    }
    std::env::var("COLUMNS")
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|width| *width > 0)
        .unwrap_or(DEFAULT_WIDTH)
}

/// The columns of a table of records a person reads: the source's own, without those the writer
/// adds. The status of an enrich stage stays, since it says whether a row has its answers. Records
/// with no column of their own keep them all.
pub fn leave_out_control_columns(columns: &mut Vec<String>) {
    let own = |name: &String| {
        name.strip_prefix(CLYOTE_COLUMN_PREFIX)
            .is_none_or(|rest| rest == "enrich_status")
    };
    if columns.iter().any(own) {
        columns.retain(own);
    }
}

/// The row of a stream with no declared columns, which is stored whole in one column: its own
/// keys, with the status of an enrich stage. Any other record is as it is.
#[must_use]
pub fn unpacked(record: &Value) -> Cow<'_, Value> {
    let own = record.as_object().filter(|object| {
        object
            .keys()
            .all(|name| name.starts_with(CLYOTE_COLUMN_PREFIX))
    });
    let stored = own.and_then(|object| match object.get(PAYLOAD_COLUMN)? {
        Value::String(text) => serde_json::from_str::<Value>(text).ok(),
        other => Some(other.clone()),
    });
    let (Some(object), Some(Value::Object(mut row))) = (own, stored) else {
        return Cow::Borrowed(record);
    };
    let status = object
        .iter()
        .find(|(name, _)| name.strip_prefix(CLYOTE_COLUMN_PREFIX) == Some("enrich_status"));
    if let Some((name, value)) = status {
        row.insert(name.clone(), value.clone());
    }
    Cow::Owned(Value::Object(row))
}

/// The columns and cells of JSON records: one column for each key, in the order they are first
/// seen, those the writer adds left out ([`leave_out_control_columns`]).
#[must_use]
pub fn of_records(records: &[&Value]) -> (Vec<String>, Vec<Vec<String>>) {
    let records: Vec<Cow<'_, Value>> = records.iter().map(|record| unpacked(record)).collect();
    let mut columns: Vec<String> = Vec::new();
    for record in &records {
        for key in record
            .as_object()
            .into_iter()
            .flat_map(|object| object.keys())
        {
            if !columns.contains(key) {
                columns.push(key.clone());
            }
        }
    }
    if columns.is_empty() {
        let rows = records.iter().map(|record| vec![cell(record)]).collect();
        return (vec!["value".to_owned()], rows);
    }
    leave_out_control_columns(&mut columns);
    let rows = records
        .iter()
        .map(|record| columns.iter().map(|key| cell(&record[key])).collect())
        .collect();
    (cleaned(&columns), rows)
}

/// The `Schema:` block of a description: one line for each column when a person reads it at a
/// terminal, the JSON schema elsewhere.
#[must_use]
pub fn schema_lines(schema: &Value, terminal: bool) -> Vec<String> {
    let body = if terminal {
        column_lines(schema)
    } else {
        serde_json::to_string_pretty(schema)
            .expect("a JSON value serializes")
            .lines()
            .map(str::to_owned)
            .collect()
    };
    let title = if terminal { "Columns:" } else { "Schema:" };
    std::iter::once(title.to_owned())
        .chain(body.into_iter().map(|line| format!("  {line}")))
        .collect()
}

/// The columns of a table's JSON schema, one line each: the name, its type, and whether it may
/// be null. A column that is not required, or whose type allows `null`, may be.
#[must_use]
pub fn column_lines(schema: &Value) -> Vec<String> {
    let required = schema["required"].as_array();
    let rows: Vec<Vec<String>> = schema["properties"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(name, property)| {
            let mut kinds: Vec<&str> = match &property["type"] {
                Value::String(kind) => vec![kind.as_str()],
                Value::Array(kinds) => kinds.iter().filter_map(Value::as_str).collect(),
                _ => Vec::new(),
            };
            let nullable = kinds.contains(&"null")
                || !required.is_some_and(|names| names.iter().any(|one| one == name.as_str()));
            kinds.retain(|kind| *kind != "null");
            let mut kind = if kinds.is_empty() {
                "any".to_owned()
            } else {
                kinds.join(" or ")
            };
            if let Some(format) = property["format"].as_str() {
                kind = format!("{kind} ({format})");
            }
            let null = if nullable { "may be null" } else { "" };
            vec![name.clone(), kind, null.to_owned()]
        })
        .collect();
    aligned(&rows)
}

/// A value as one line of a cell: text as it is, nothing for `null`, anything else as JSON.
#[must_use]
pub fn cell(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(text) => clean(text),
        other => clean(&other.to_string()),
    }
}

/// `text` with a space for each control character: a name or a value that came from a source
/// sends no escape sequence to a terminal.
#[must_use]
pub fn clean(text: &str) -> String {
    text.chars()
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .collect()
}

/// A bordered table no wider than `width`: long cells are cut and marked with `…`, and columns
/// that cannot fit are left out, which the last column says.
#[must_use]
pub fn boxed(columns: &[String], rows: &[Vec<String>], width: usize) -> Vec<String> {
    let mut columns = cleaned(columns);
    let mut rows: Vec<Vec<String>> = rows.iter().map(|row| cleaned(row)).collect();
    // Each column takes its cells, two spaces and a border; one border closes the line.
    let fit = (width.saturating_sub(1) / (NARROWEST + 3)).max(1);
    if columns.len() > fit {
        let shown = fit.saturating_sub(1).max(1);
        let left_out = columns.len() - shown;
        columns.truncate(shown);
        columns.push(format!("+{left_out} more"));
        for row in &mut rows {
            row.truncate(shown);
            row.push("…".to_owned());
        }
    }
    let mut widths: Vec<usize> = columns
        .iter()
        .enumerate()
        .map(|(at, name)| {
            rows.iter()
                .filter_map(|row| row.get(at))
                .chain([name])
                .map(|cell| cell.chars().count())
                .max()
                .unwrap_or_default()
        })
        .collect();
    while widths.iter().sum::<usize>() + 3 * widths.len() + 1 > width {
        let Some(widest) = widths
            .iter_mut()
            .filter(|column| **column > NARROWEST)
            .max_by_key(|column| **column)
        else {
            break;
        };
        *widest -= 1;
    }
    let border = widths.iter().fold("+".to_owned(), |line, column| {
        line + &"-".repeat(column + 2) + "+"
    });
    let line = |cells: &[String]| {
        widths
            .iter()
            .zip(cells)
            .fold("|".to_owned(), |line, (column, cell)| {
                format!("{line} {} |", padded(&cut(cell, *column), *column))
            })
    };
    let mut lines = vec![border.clone(), line(&columns), border.clone()];
    lines.extend(rows.iter().map(|row| line(row)));
    lines.push(border);
    lines
}

/// The rows as aligned columns, two spaces apart. No cell is cut: a path or a name stays whole.
#[must_use]
pub fn aligned(rows: &[Vec<String>]) -> Vec<String> {
    let rows: Vec<Vec<String>> = rows.iter().map(|row| cleaned(row)).collect();
    let columns = rows.iter().map(Vec::len).max().unwrap_or_default();
    let widths: Vec<usize> = (0..columns)
        .map(|at| {
            rows.iter()
                .filter_map(|row| row.get(at))
                .map(|cell| cell.chars().count())
                .max()
                .unwrap_or_default()
        })
        .collect();
    rows.iter()
        .map(|row| {
            row.iter()
                .zip(&widths)
                .map(|(cell, width)| padded(cell, *width))
                .collect::<Vec<_>>()
                .join("  ")
                .trim_end()
                .to_owned()
        })
        .collect()
}

/// The lines of a listing: aligned columns at a terminal, tab-separated ones elsewhere.
#[must_use]
pub fn listing(header: &[&str], rows: Vec<Vec<String>>, terminal: bool) -> Vec<String> {
    let mut all = vec![header.iter().map(|name| (*name).to_owned()).collect()];
    all.extend(rows);
    if terminal {
        aligned(&all)
    } else {
        all.iter().map(|row: &Vec<String>| row.join("\t")).collect()
    }
}

fn cleaned(cells: &[String]) -> Vec<String> {
    cells.iter().map(|cell| clean(cell)).collect()
}

fn cut(cell: &str, width: usize) -> String {
    if cell.chars().count() <= width {
        return cell.to_owned();
    }
    let mut cut: String = cell.chars().take(width.saturating_sub(1)).collect();
    cut.push('…');
    cut
}

fn padded(cell: &str, width: usize) -> String {
    format!("{cell:<width$}")
}

#[cfg(test)]
#[path = "../tests/unit/table/tests.rs"]
mod tests;
