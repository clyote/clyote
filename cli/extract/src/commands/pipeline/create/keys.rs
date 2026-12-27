//! The streams of a new Pipeline that keep one row for each primary key, with write mode
//! `append_deduped`: the incremental ones whose key is known, where the destination has that mode
//! and no `--write-mode` chose another. A run reads some records again (a lookback, the last date
//! read, a run that failed half way), and appending them would keep two rows of one record.
use clyote_core::{dedup::declared_cursor, execution::DiscoveredStream};
use serde_json::Value;

/// What a manifest says of the key of one of its streams.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Key {
    /// The stream declares no primary key: there is nothing to keep one row of.
    Absent,
    /// It declares one a deduplicating write cannot keep: not a declared top-level column of one
    /// type that compares exactly, or a cursor that is no typed column.
    Unusable,
    Usable,
}

/// Whether the one type of a column, null aside, is one whose values compare exactly.
fn exact(property: &Value) -> bool {
    let kinds: Vec<&str> = match &property["type"] {
        Value::Array(kinds) => kinds
            .iter()
            .filter_map(Value::as_str)
            .filter(|kind| *kind != "null")
            .collect(),
        kind => kind.as_str().into_iter().collect(),
    };
    matches!(kinds.as_slice(), ["integer" | "string" | "boolean"])
}

pub(super) fn of_manifest(stream: &DiscoveredStream) -> Key {
    if stream.primary_key.is_empty() {
        return Key::Absent;
    }
    let Some(schema) = &stream.json_schema else {
        return Key::Unusable;
    };
    let keyed = stream.primary_key.iter().all(|path| match path.as_slice() {
        [field] => exact(&schema["properties"][field]),
        _ => false,
    });
    let ranked = stream
        .cursor_field
        .as_ref()
        .is_none_or(|field| declared_cursor(schema, field).is_some());
    if keyed && ranked {
        Key::Usable
    } else {
        Key::Unusable
    }
}

/// `a`, `a and b` or `a, b and c`.
fn listed(names: &[String]) -> String {
    match names.split_last() {
        Some((last, [])) => last.clone(),
        Some((last, rest)) => format!("{} and {last}", rest.join(", ")),
        None => String::new(),
    }
}

fn verb(names: &[String]) -> &'static str {
    if names.len() == 1 { "has" } else { "have" }
}

fn be(names: &[String]) -> &'static str {
    if names.len() == 1 { "is" } else { "are" }
}

/// The streams `keyed` that could keep one row for each key and are appended, because the
/// destination has one write mode for every stream and `others` cannot take it.
pub(super) fn held_back(keyed: &[String], others: &[String]) -> String {
    format!(
        "Warning: {} {} a primary key and {} appended all the same, because this destination takes one write mode for all streams and {} cannot take append_deduped: a record read again adds a row. For one row for each key, create a second Pipeline that names only {} with --stream.",
        listed(keyed),
        verb(keyed),
        be(keyed),
        listed(others),
        listed(keyed),
    )
}

/// The streams that declare a key which `append_deduped` cannot work with.
pub(super) fn refused(names: &[String]) -> String {
    format!(
        "Warning: {} {} a primary key and {} appended all the same, because append_deduped cannot keep that key or rank that cursor: a record read again adds a row.",
        listed(names),
        verb(names),
        be(names),
    )
}

/// The tables of a database whose keys are unknown, as the source could not be read.
pub(super) const UNREAD: &str = "Warning: the source could not be read, so the primary keys of the tables are not known and a row changed at the source is added again. To keep one row for each key, create the Pipeline again with --force when the source answers.";

#[cfg(test)]
#[path = "../../../../tests/unit/commands/pipeline/create/keys/tests.rs"]
mod tests;
