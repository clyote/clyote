//! Whether a second page holds the records of the first. Whole records are not compared: a search
//! score or the time of the answer changes from one request to the next, the same page then
//! passes for another one, and a parameter the API ignores looks like one it honours.

use serde_json::{Map, Value};

use crate::commands::manifest::records::value_at;

/// The names a record usually carries its identity under.
const IDENTITY: [&str; 4] = ["id", "_id", "uuid", "guid"];

/// What a follow-up request gave beside the first one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Answer {
    /// The records of the first page.
    Same,
    /// Mostly other records.
    Other,
    /// No record, or many of the first page among others: proof of nothing.
    Unclear,
    /// Refused, or no JSON.
    Refused,
}

impl Answer {
    pub(super) fn said(self) -> &'static str {
        match self {
            Self::Same => "the API answered the records of the first page: it seems to ignore that",
            Self::Other => "the API answered other records",
            Self::Unclear => {
                "the API answered no record, or many of the first page again, which proves nothing"
            }
            Self::Refused => "the request was refused, or its response is not JSON",
        }
    }
}

/// Compare the records at `records` of two responses. `key` is the declared primary key.
pub(super) fn compare(
    first: &Value,
    second: &Value,
    records: &[String],
    key: &[Vec<String>],
) -> Answer {
    let (first, second) = (rows(first, records), rows(second, records));
    if second.is_empty() {
        return if first.is_empty() {
            Answer::Same
        } else {
            Answer::Unclear
        };
    }
    let again = seen_again(first, second, key);
    if again == second.len() && first.len() == second.len() {
        Answer::Same
    } else if again * 2 < second.len() {
        Answer::Other
    } else {
        Answer::Unclear
    }
}

fn rows<'a>(body: &'a Value, records: &[String]) -> &'a [Value] {
    match value_at(body, records) {
        Some(Value::Array(rows)) => rows,
        Some(one @ Value::Object(_)) => std::slice::from_ref(one),
        _ => &[],
    }
}

/// How many records of `second` are records of `first`: by the declared key, else by a field
/// that names a record, else by the field with the most values of the first page among those that
/// differ in every record, else by the record without its fractional numbers, which are scores
/// and measures.
fn seen_again(first: &[Value], second: &[Value], key: &[Vec<String>]) -> usize {
    let by_name = |name: &str| by_paths(first, second, &[vec![name.to_owned()]]);
    if let Some(again) =
        by_paths(first, second, key).or_else(|| IDENTITY.iter().find_map(|name| by_name(name)))
    {
        return again;
    }
    first
        .first()
        .and_then(Value::as_object)
        .into_iter()
        .flat_map(Map::keys)
        .filter_map(|name| by_name(name))
        .max()
        .unwrap_or_else(|| {
            let first: Vec<Value> = first.iter().map(without_fractions).collect();
            second
                .iter()
                .filter(|row| first.contains(&without_fractions(row)))
                .count()
        })
}

/// `None` unless `paths` names each record of both pages.
fn by_paths(first: &[Value], second: &[Value], paths: &[Vec<String>]) -> Option<usize> {
    if paths.is_empty() {
        return None;
    }
    let first = names(first, paths)?;
    Some(
        names(second, paths)?
            .iter()
            .filter(|name| first.contains(name))
            .count(),
    )
}

/// What `paths` holds in each record. `None` when a record lacks one, holds there something else
/// than a text or a whole number, or two records hold the same.
fn names<'a>(rows: &'a [Value], paths: &[Vec<String>]) -> Option<Vec<Vec<&'a Value>>> {
    let mut named: Vec<Vec<&Value>> = Vec::with_capacity(rows.len());
    for row in rows {
        let name = paths
            .iter()
            .map(|path| {
                value_at(row, path)
                    .filter(|value| value.is_string() || value.is_i64() || value.is_u64())
            })
            .collect::<Option<Vec<_>>>()?;
        if named.contains(&name) {
            return None;
        }
        named.push(name);
    }
    Some(named)
}

fn without_fractions(value: &Value) -> Value {
    let fraction = |value: &Value| value.is_number() && !value.is_i64() && !value.is_u64();
    match value {
        Value::Object(fields) => Value::Object(
            fields
                .iter()
                .filter(|(_, value)| !fraction(value))
                .map(|(name, value)| (name.clone(), without_fractions(value)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(without_fractions).collect()),
        other => other.clone(),
    }
}
