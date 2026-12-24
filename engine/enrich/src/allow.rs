//! The allow-list of input fields (`allow_input`): which columns of an input row, and which
//! paths into a JSON column, may reach the model.
//!
//! An entry is a column name (`body`) or a path of names joined by dots (`payload.customer.note`):
//! the first name is an input column, the others are keys of nested objects in it. The list is
//! applied where a prompt is rendered, before anything is counted, hashed, cached, batched or sent:
//! the row that the instruction and the `metadata` template see holds the allowed fields and
//! nothing else, so a template that names another column fails on that row. The text an operation
//! reads with `from: input.<column>` must be a whole column that the list names, which `parse`
//! checks offline.
//!
//! With or without the list, a template is given only the columns it names ([`Takes`]), or all of
//! them when it takes the row as a whole. What [`sent_columns`] says is made from the same names.
//!
//! A path reaches objects only: a name that is a key of an array element is not a path. A path that
//! a row lacks is simply absent from that row's `input`.

use std::collections::BTreeSet;

use serde_json::{Map, Value};

use crate::block::{Operation, OperationKind, Source};
use crate::template;

/// The most names one entry may join.
pub(crate) const MAX_DEPTH: usize = 8;
/// The most entries one list may hold.
pub(crate) const MAX_ENTRIES: usize = 64;

/// The names of `entry`, or `None` when it is not a column name or a path of at most
/// [`MAX_DEPTH`] names.
pub(crate) fn segments(entry: &str) -> Option<Vec<&str>> {
    let parts: Vec<&str> = entry.split('.').collect();
    (parts.len() <= MAX_DEPTH && parts.iter().all(|part| crate::read::is_column_name(part)))
        .then_some(parts)
}

fn value_at<'a>(columns: &'a Map<String, Value>, path: &[&str]) -> Option<&'a Value> {
    let (first, rest) = path.split_first()?;
    let mut value = columns.get(*first)?;
    for name in rest {
        value = value.as_object()?.get(*name)?;
    }
    Some(value)
}

fn insert(out: &mut Map<String, Value>, path: &[&str], value: &Value) {
    let Some((first, rest)) = path.split_first() else {
        return;
    };
    if rest.is_empty() {
        out.insert((*first).to_owned(), value.clone());
        return;
    }
    let slot = out
        .entry((*first).to_owned())
        .or_insert_with(|| Value::Object(Map::new()));
    if let Value::Object(inner) = slot {
        insert(inner, rest, value);
    }
}

/// The part of `columns` the list `allow` names. An entry that is not a valid entry, or that the row
/// lacks, adds nothing. A whole column and a path into it give the whole column.
pub(crate) fn project(columns: &Map<String, Value>, allow: &[String]) -> Map<String, Value> {
    let mut entries: Vec<Vec<&str>> = allow.iter().filter_map(|entry| segments(entry)).collect();
    // Whole columns first, so a path into one of them changes nothing.
    entries.sort_by_key(Vec::len);
    let mut out = Map::new();
    for path in entries {
        if let Some(value) = value_at(columns, &path) {
            insert(&mut out, &path, value);
        }
    }
    out
}

/// What of a row one template takes.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Takes {
    /// It takes the row as a whole.
    whole: bool,
    /// The columns it names.
    columns: BTreeSet<String>,
}

impl Takes {
    /// A `metadata` template sees the columns of the row by their names. `debug()` prints all
    /// that a template sees.
    pub(crate) fn by_metadata(source: &str) -> Self {
        let mut takes = Self::default();
        for name in template::variables(source) {
            if name == "debug" {
                takes.whole = true;
            } else {
                takes.columns.insert(column_of(&name).to_owned());
            }
        }
        takes
    }

    /// A prompt template sees the row as `input`.
    pub(crate) fn by_prompt(source: &str) -> Self {
        let mut takes = Self::default();
        for name in template::variables(source) {
            match name.split_once('.') {
                Some(("input", path)) => {
                    takes.columns.insert(column_of(path).to_owned());
                }
                _ => takes.whole |= name == "input" || name == "debug",
            }
        }
        takes
    }

    /// `row` as the template is given it.
    pub(crate) fn of(&self, row: &Map<String, Value>) -> Map<String, Value> {
        row.iter()
            .filter(|(name, _)| self.whole || self.columns.contains(name.as_str()))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect()
    }
}

/// The `prompt:` text of an operation when it is a template. A structured operation sends its
/// instruction files as written.
pub(crate) fn prompt_template<'a>(
    kind: &OperationKind,
    prompt: Option<&'a str>,
) -> Option<&'a str> {
    prompt.filter(|_| !matches!(kind, OperationKind::Structured { .. }))
}

/// What [`sent_columns`] says when a template can reach the whole input row.
const EVERY_COLUMN: &str = "every column";
/// What [`sent_columns`] says for `from: audio`, which sends the file of the row.
const AUDIO_FILE: &str = "the audio file";

/// What of an input row `operations` send to their model, each with the text of its `prompt:` file:
/// the column it reads with `from`, and every column its `metadata` template or its prompt template
/// names. A template that takes the row as a whole gives every column. With `allow_input`, only
/// what the list lets through is named.
pub fn sent_columns<'a>(
    allow: Option<&[String]>,
    operations: impl IntoIterator<Item = (&'a Operation, Option<&'a str>)>,
) -> Vec<String> {
    let mut audio = false;
    let mut whole = false;
    let mut columns = BTreeSet::new();
    for (operation, prompt) in operations {
        match &operation.from {
            Source::Audio => audio = true,
            Source::Input(column) => {
                columns.insert(column.clone());
            }
            // What it reads came from the input of the other operation, which is counted there.
            Source::Operation(_) => {}
        }
        let metadata = operation.metadata.as_deref().map(Takes::by_metadata);
        let prompted = prompt_template(&operation.kind, prompt).map(Takes::by_prompt);
        for takes in metadata.into_iter().chain(prompted) {
            whole |= takes.whole;
            columns.extend(takes.columns);
        }
    }
    let mut sent: Vec<String> = match (allow, whole) {
        (Some(allow), _) => allow
            .iter()
            .filter(|entry| whole || columns.contains(column_of(entry)))
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect(),
        (None, true) => vec![EVERY_COLUMN.to_owned()],
        (None, false) => columns.into_iter().collect(),
    };
    if audio {
        sent.insert(0, AUDIO_FILE.to_owned());
    }
    sent
}

/// The column of a name or of an `allow_input` entry: what comes before the first dot.
fn column_of(path: &str) -> &str {
    path.split_once('.').map_or(path, |(column, _)| column)
}

#[cfg(test)]
#[path = "../tests/unit/allow/tests.rs"]
mod tests;
