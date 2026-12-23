//! Which column of a table each value of a binlog row belongs to.
//!
//! A row of the log carries its values by position, as the table was when the row was written,
//! and a later run reads it under the columns the table has now. The two differ after an `ALTER
//! TABLE`. With `binlog_row_metadata=FULL` the event names its columns and the values are placed
//! by name. Without names (`MINIMAL`, the server default) the saved position keeps the columns as
//! they were at that position, and a row is placed only when nothing but columns added at the end
//! can tell the two apart. Every other case is refused: a value under the wrong column is never
//! written.

use clyote_core::commit::MAX_SYNC_TOKEN_BYTES;
use clyote_core::digest::sha256_hex;
use clyote_core::execution::{ExecutionError, SourceRefusal};
use mysql_async::binlog::events::{OptionalMetadataField, TableMapEvent};
use serde_json::{Value, json};

use crate::cdc::type_labels;
use crate::charset;

/// A row of the log cannot be placed under the columns of its table.
pub(crate) const COLUMNS_CHANGED_CODE: &str = "CLY-SOURCE-CDC-COLUMNS-CHANGED";

/// The columns a saved position was written under. Each is a name and what the decoder takes from
/// the declared type ([`decoding`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Saved {
    /// A position written before the columns were kept.
    Unknown,
    Columns(Vec<(String, String)>),
    /// A table with too many columns for their names to fit the position.
    Digest {
        count: usize,
        digest: String,
    },
}

/// What the decoder takes from a column's declared type, so what must not change between the
/// write of a value and its read. One form per branch of the decoder; empty for a type the value
/// is read without.
fn decoding(column_type: &str) -> String {
    let lower = column_type.to_ascii_lowercase();
    for kind in ["enum", "set"] {
        if lower.starts_with(&format!("{kind}(")) {
            let labels = type_labels(column_type);
            return format!("{kind}:{}:{}", labels.len(), labels_digest(&labels));
        }
    }
    if lower == "tinyint(1)" {
        "bool".to_owned()
    } else if lower.starts_with("decimal") || lower.starts_with("numeric") {
        "decimal".to_owned()
    } else if lower.starts_with("timestamp") {
        "timestamp".to_owned()
    } else if lower.starts_with("year") {
        "year".to_owned()
    } else if lower.starts_with("bit") {
        let form = if lower == "bit(1)" { "bit1" } else { "bit" };
        form.to_owned()
    } else if lower.starts_with("binary(") || lower == "date" {
        lower
    } else if lower.ends_with("blob")
        || lower.starts_with("varbinary")
        || lower.starts_with("geom")
        || lower.ends_with("point")
        || lower.ends_with("linestring")
        || lower.ends_with("polygon")
    {
        "bytes".to_owned()
    } else {
        charset::form(&lower).unwrap_or_default().to_owned()
    }
}

/// Whether a form is of a column that holds text, which a position saved before the character
/// set was kept left empty.
fn is_text_form(form: &str) -> bool {
    matches!(form, "utf8" | "latin1")
}

fn labels_digest(labels: &[String]) -> String {
    let mut digest = sha256_hex(labels.join("\0"));
    digest.truncate(16);
    digest
}

/// Whether a value written under the `saved` declaration reads the same under `column_type`: the
/// same way of decoding, or labels added at the end of an `enum` or a `set`.
fn reads_as(saved: &str, column_type: &str) -> bool {
    let now = decoding(column_type);
    if saved == now || (saved.is_empty() && is_text_form(&now)) {
        return true;
    }
    let mut parts = saved.splitn(3, ':');
    match (parts.next(), parts.next(), parts.next()) {
        (Some(kind @ ("enum" | "set")), Some(count), Some(digest)) => {
            let labels = type_labels(column_type);
            now.starts_with(&format!("{kind}:"))
                && count
                    .parse::<usize>()
                    .ok()
                    .and_then(|count| labels.get(..count))
                    .is_some_and(|first| labels_digest(first) == digest)
        }
        _ => false,
    }
}

fn layout_digest(columns: &[(String, String)]) -> String {
    digest_of(columns, decoding)
}

/// Whether `digest` is the one of `columns`, as written now or before the character set of a
/// text column was part of it.
fn same_layout(columns: &[(String, String)], digest: &str) -> bool {
    layout_digest(columns) == digest
        || digest_of(columns, |column_type| {
            let form = decoding(column_type);
            if is_text_form(&form) {
                String::new()
            } else {
                form
            }
        }) == digest
}

fn digest_of(columns: &[(String, String)], form: impl Fn(&str) -> String) -> String {
    let text: String = columns
        .iter()
        .map(|(name, column_type)| format!("{name}\0{}\n", form(column_type)))
        .collect();
    sha256_hex(text)
}

/// The token of the position `file`, `pos`, at which the table had `columns`.
pub(crate) fn position_token(file: &str, pos: u64, columns: &[(String, String)]) -> String {
    let kept: Vec<Value> = columns
        .iter()
        .map(|(name, column_type)| match decoding(column_type) {
            form if form.is_empty() => json!(name),
            form => json!([name, form]),
        })
        .collect();
    let token = json!({ "mode": "cdc", "file": file, "pos": pos, "columns": kept }).to_string();
    if token.len() <= MAX_SYNC_TOKEN_BYTES {
        return token;
    }
    json!({
        "mode": "cdc",
        "file": file,
        "pos": pos,
        "columns_digest": { "count": columns.len(), "digest": layout_digest(columns) },
    })
    .to_string()
}

/// The columns a parsed token keeps.
pub(crate) fn saved_columns(token: &Value) -> Result<Saved, ExecutionError> {
    let invalid = || ExecutionError::SourceCursorInvalid;
    if let Some(kept) = token.get("columns") {
        let columns = kept
            .as_array()
            .ok_or_else(invalid)?
            .iter()
            .map(|column| match column {
                Value::String(name) => Ok((name.clone(), String::new())),
                Value::Array(pair) => match pair.as_slice() {
                    [Value::String(name), Value::String(form)] => Ok((name.clone(), form.clone())),
                    _ => Err(invalid()),
                },
                _ => Err(invalid()),
            })
            .collect::<Result<Vec<_>, _>>()?;
        return Ok(Saved::Columns(columns));
    }
    if let Some(kept) = token.get("columns_digest") {
        let count = kept
            .get("count")
            .and_then(Value::as_u64)
            .and_then(|count| usize::try_from(count).ok())
            .ok_or_else(invalid)?;
        let digest = kept
            .get("digest")
            .and_then(Value::as_str)
            .ok_or_else(invalid)?
            .to_owned();
        return Ok(Saved::Digest { count, digest });
    }
    Ok(Saved::Unknown)
}

/// The column names a table map event carries, when the server writes them
/// (`binlog_row_metadata=FULL`).
pub(crate) fn event_column_names(
    table_map: &TableMapEvent<'_>,
) -> Result<Option<Vec<String>>, ExecutionError> {
    for field in table_map.iter_optional_meta() {
        if let OptionalMetadataField::ColumnName(names) =
            field.map_err(|_| ExecutionError::Response)?
        {
            return names
                .iter_names()
                .map(|name| {
                    name.map(|name| name.name().into_owned())
                        .map_err(|_| ExecutionError::Response)
                })
                .collect::<Result<Vec<_>, _>>()
                .map(Some);
        }
    }
    Ok(None)
}

/// The refusal of `table`. `what` names columns and counts only, never a value.
pub(crate) fn columns_changed(table: &str, what: &str) -> ExecutionError {
    ExecutionError::SourceRefused(SourceRefusal {
        code: COLUMNS_CHANGED_CODE,
        detail: format!("Table {table}: {what}."),
    })
}

/// What a refusal says of a row written without column names, when names could have placed it.
const NAMES_ADVICE: &str =
    " With binlog_row_metadata=FULL on the server, later added and dropped columns pass.";

fn needs_names(table: &str, what: &str) -> ExecutionError {
    ExecutionError::SourceRefused(SourceRefusal {
        code: COLUMNS_CHANGED_CODE,
        detail: format!("Table {table}: {what}.{NAMES_ADVICE}"),
    })
}

/// `error` for a server that already writes the column names: a row without them is older than
/// the setting, and there is nothing to set.
pub(crate) fn without_names_advice(error: ExecutionError) -> ExecutionError {
    match error {
        ExecutionError::SourceRefused(mut refusal) => {
            if let Some(detail) = refusal.detail.strip_suffix(NAMES_ADVICE) {
                refusal.detail = detail.to_owned();
            }
            ExecutionError::SourceRefused(refusal)
        }
        other => other,
    }
}

/// `column a` or `columns a, b`, naming at most ten.
fn named(names: &[&str]) -> String {
    let noun = if names.len() == 1 {
        "column"
    } else {
        "columns"
    };
    let shown = names[..names.len().min(10)].join(", ");
    match names.len().saturating_sub(10) {
        0 => format!("{noun} {shown}"),
        more => format!("{noun} {shown} and {more} more"),
    }
}

fn has(columns: &[(String, String)], name: &str) -> bool {
    columns.iter().any(|(column, _)| column == name)
}

/// Why `now` is not `saved` with columns added at the end, or `None` when it is.
fn moved(saved: &[(String, String)], now: &[(String, String)]) -> Option<String> {
    if saved.len() <= now.len() && saved.iter().zip(now).all(|(old, new)| old.0 == new.0) {
        return None;
    }
    let dropped: Vec<&str> = saved
        .iter()
        .filter(|(name, _)| !has(now, name))
        .map(|(name, _)| name.as_str())
        .collect();
    let inserted: Vec<&str> = now
        .iter()
        .take(saved.len())
        .filter(|(name, _)| !has(saved, name))
        .map(|(name, _)| name.as_str())
        .collect();
    let mut found = Vec::new();
    if !dropped.is_empty() {
        found.push(format!("{} no longer in the table", named(&dropped)));
    }
    if !inserted.is_empty() {
        found.push(format!("{} added before the end", named(&inserted)));
    }
    Some(if found.is_empty() {
        "the columns are in another order".to_owned()
    } else {
        found.join(", ")
    })
}

/// Refuse when a column of `now` would decode an older value of `saved` another way. The two are
/// paired by name, and a column only one of them has is not compared.
fn same_decoding(
    table: &str,
    saved: &[(String, String)],
    now: &[&(String, String)],
) -> Result<(), ExecutionError> {
    let changed: Vec<&str> = now
        .iter()
        .filter(|(name, column_type)| {
            saved
                .iter()
                .any(|(old, form)| old == name && !reads_as(form, column_type))
        })
        .map(|(name, _)| name.as_str())
        .collect();
    if changed.is_empty() {
        Ok(())
    } else {
        Err(columns_changed(
            table,
            &format!("the declared type of {} changed", named(&changed)),
        ))
    }
}

/// Where the value of each column of `now` is in a row of the log of `width` values, or `None`
/// for a column the row was written without. `names` are the names the event carries, if any.
pub(crate) fn place(
    table: &str,
    now: &[(String, String)],
    saved: &Saved,
    width: usize,
    names: Option<&[String]>,
) -> Result<Vec<Option<usize>>, ExecutionError> {
    // A position that kept only a digest says nothing about a single column.
    if let Saved::Digest { count, digest } = saved
        && now
            .get(..*count)
            .is_none_or(|first| !same_layout(first, digest))
    {
        return Err(columns_changed(
            table,
            "its first columns are not the ones of the saved position",
        ));
    }
    if let Some(names) = names {
        if names.len() != width {
            return Err(ExecutionError::Response);
        }
        let gone: Vec<&str> = names
            .iter()
            .filter(|name| !has(now, name))
            .map(String::as_str)
            .collect();
        let slots: Vec<Option<usize>> = now
            .iter()
            .map(|(name, _)| names.iter().position(|written| written == name))
            .collect();
        let new: Vec<&str> = now
            .iter()
            .zip(&slots)
            .filter(|(_, slot)| slot.is_none())
            .map(|((name, _), _)| name.as_str())
            .collect();
        if !gone.is_empty() && !new.is_empty() {
            return Err(columns_changed(
                table,
                &format!(
                    "a row of the log has {} and not {}, which may be a rename",
                    named(&gone),
                    named(&new)
                ),
            ));
        }
        if let Saved::Columns(saved) = saved {
            let written: Vec<&(String, String)> = now
                .iter()
                .zip(&slots)
                .filter(|(_, slot)| slot.is_some())
                .map(|(column, _)| column)
                .collect();
            same_decoding(table, saved, &written)?;
        }
        return Ok(slots);
    }
    let kept = match saved {
        // Nothing is known of the columns then, so only a row as wide as the table is placed.
        Saved::Unknown => now.len(),
        Saved::Columns(saved) => {
            if let Some(what) = moved(saved, now) {
                return Err(needs_names(table, &what));
            }
            same_decoding(table, saved, &now.iter().collect::<Vec<_>>())?;
            saved.len()
        }
        Saved::Digest { count, .. } => *count,
    };
    if !(kept..=now.len()).contains(&width) {
        return Err(needs_names(
            table,
            &format!(
                "a row of the log has {width} values and the table has {} columns",
                now.len()
            ),
        ));
    }
    Ok((0..now.len()).map(|i| (i < width).then_some(i)).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(columns: &[(&str, &str)]) -> Vec<(String, String)> {
        columns
            .iter()
            .map(|(name, column_type)| ((*name).to_owned(), (*column_type).to_owned()))
            .collect()
    }

    /// The columns a position written under `columns` gives back.
    fn saved(columns: &[(String, String)]) -> Saved {
        let token = position_token("binlog.000001", 4, columns);
        saved_columns(&serde_json::from_str(&token).expect("a token")).expect("columns")
    }

    fn detail(result: Result<Vec<Option<usize>>, ExecutionError>) -> String {
        match result {
            Err(ExecutionError::SourceRefused(refusal)) => {
                assert_eq!(refusal.code, COLUMNS_CHANGED_CODE);
                refusal.detail
            }
            other => panic!("not refused: {other:?}"),
        }
    }

    fn names(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_owned()).collect()
    }

    const BEFORE: [(&str, &str); 4] = [
        ("id", "int"),
        ("legacy", "varchar(10)"),
        ("email", "varchar(40)"),
        ("name", "varchar(40)"),
    ];

    #[test]
    fn a_dropped_column_is_refused_without_names_and_left_out_with_them() {
        let old = saved(&table(&BEFORE));
        let now = table(&[BEFORE[0], BEFORE[2], BEFORE[3]]);
        for width in [3, 4] {
            assert_eq!(
                detail(place("app.people", &now, &old, width, None)),
                format!("Table app.people: column legacy no longer in the table.{NAMES_ADVICE}")
            );
        }
        let written = names(&["id", "legacy", "email", "name"]);
        assert_eq!(
            place("app.people", &now, &old, 4, Some(&written)).expect("by name"),
            [Some(0), Some(2), Some(3)]
        );
    }

    #[test]
    fn a_column_added_in_the_middle_is_refused_without_names_and_null_with_them() {
        let old = saved(&table(&BEFORE));
        let mut now = table(&BEFORE);
        now.insert(1, ("nick".to_owned(), "varchar(10)".to_owned()));
        assert_eq!(
            detail(place("app.people", &now, &old, 4, None)),
            format!("Table app.people: column nick added before the end.{NAMES_ADVICE}")
        );
        let written = names(&["id", "legacy", "email", "name"]);
        assert_eq!(
            place("app.people", &now, &old, 4, Some(&written)).expect("by name"),
            [Some(0), None, Some(1), Some(2), Some(3)]
        );
    }

    #[test]
    fn columns_added_at_the_end_leave_older_rows_null() {
        let old = saved(&table(&BEFORE));
        let mut now = table(&BEFORE);
        now.push(("nick".to_owned(), "varchar(10)".to_owned()));
        now.push(("age".to_owned(), "int".to_owned()));
        assert_eq!(
            place("app.people", &now, &old, 4, None).expect("older row"),
            [Some(0), Some(1), Some(2), Some(3), None, None]
        );
        // A row written between the two additions.
        assert_eq!(
            place("app.people", &now, &old, 5, None).expect("between"),
            [Some(0), Some(1), Some(2), Some(3), Some(4), None]
        );
        for width in [3, 7] {
            detail(place("app.people", &now, &old, width, None));
        }
    }

    #[test]
    fn an_unchanged_table_takes_only_rows_of_its_own_width() {
        let columns = table(&BEFORE);
        let old = saved(&columns);
        assert_eq!(
            place("app.people", &columns, &old, 4, None).expect("same"),
            [Some(0), Some(1), Some(2), Some(3)]
        );
        for width in [3, 5] {
            assert!(
                detail(place("app.people", &columns, &old, width, None))
                    .contains(&format!("{width} values"))
            );
        }
    }

    #[test]
    fn a_change_of_character_set_is_refused_and_an_earlier_position_is_still_read() {
        let utf8 = table(&[("body", "text character set utf8mb4")]);
        let latin1 = table(&[("body", "text character set latin1")]);
        for (old, now) in [(&utf8, &latin1), (&latin1, &utf8)] {
            assert_eq!(
                detail(place("app.notes", now, &saved(old), 1, None)),
                "Table app.notes: the declared type of column body changed."
            );
        }
        for columns in [&utf8, &latin1] {
            place("app.notes", columns, &saved(columns), 1, None).expect("same set");
            // A position written before the set was kept holds no form for a text column.
            let earlier = saved(&table(&[("body", "text")]));
            place("app.notes", columns, &earlier, 1, None).expect("an earlier position");
            let digest = Saved::Digest {
                count: 1,
                digest: layout_digest(&table(&[("body", "text")])),
            };
            place("app.notes", columns, &digest, 1, None).expect("an earlier digest");
        }
    }

    #[test]
    fn a_rename_is_refused_with_and_without_names() {
        let old = saved(&table(&BEFORE));
        let now = table(&[BEFORE[0], BEFORE[1], ("mail", "varchar(40)"), BEFORE[3]]);
        assert_eq!(
            detail(place("app.people", &now, &old, 4, None)),
            format!(
                "Table app.people: column email no longer in the table, column mail added before the end.{NAMES_ADVICE}"
            )
        );
        let written = names(&["id", "legacy", "email", "name"]);
        assert_eq!(
            detail(place("app.people", &now, &old, 4, Some(&written))),
            "Table app.people: a row of the log has column email and not column mail, which may be a rename."
        );
    }

    #[test]
    fn columns_in_another_order_are_refused_without_names() {
        let old = saved(&table(&BEFORE));
        let now = table(&[BEFORE[0], BEFORE[1], BEFORE[3], BEFORE[2]]);
        assert_eq!(
            detail(place("app.people", &now, &old, 4, None)),
            format!("Table app.people: the columns are in another order.{NAMES_ADVICE}")
        );
    }

    #[test]
    fn a_server_that_writes_names_is_not_told_to_write_them() {
        let old = saved(&table(&BEFORE));
        let now = table(&[BEFORE[0], BEFORE[2], BEFORE[3]]);
        let error = place("app.people", &now, &old, 4, None).expect_err("refused");
        assert_eq!(
            detail(Err(without_names_advice(error))),
            "Table app.people: column legacy no longer in the table."
        );
    }

    #[test]
    fn labels_may_be_added_at_the_end_of_an_enum_and_not_moved() {
        let kinds = |column_type: &str| table(&[("id", "int"), ("state", column_type)]);
        let old = saved(&kinds("enum('new','paid')"));
        let written = names(&["id", "state"]);
        for names in [None, Some(written.as_slice())] {
            place("a.b", &kinds("enum('new','paid','sent')"), &old, 2, names).expect("appended");
            for changed in [
                "enum('paid','new')",
                "enum('new')",
                "enum('sent','new','paid')",
                "varchar(10)",
            ] {
                assert_eq!(
                    detail(place("a.b", &kinds(changed), &old, 2, names)),
                    "Table a.b: the declared type of column state changed.",
                    "{changed}"
                );
            }
        }
        let flags = saved(&kinds("set('a','b')"));
        place("a.b", &kinds("set('a','b','c')"), &flags, 2, None).expect("appended");
        detail(place("a.b", &kinds("set('b','a')"), &flags, 2, None));
    }

    #[test]
    fn a_type_the_value_is_decoded_by_may_not_change() {
        let one = |column_type: &str| table(&[("v", column_type)]);
        for (old, new) in [
            ("tinyint(1)", "tinyint"),
            ("timestamp", "datetime"),
            ("binary(4)", "binary(8)"),
            ("varbinary(4)", "varchar(4)"),
            ("decimal(10,2)", "varchar(12)"),
            ("date", "datetime"),
            ("bit(1)", "bit(8)"),
            ("year", "int"),
        ] {
            detail(place("a.b", &one(new), &saved(&one(old)), 1, None));
        }
        for (old, new) in [
            ("int", "bigint"),
            ("varchar(4)", "text"),
            ("decimal(10,2)", "decimal(12,4)"),
        ] {
            place("a.b", &one(new), &saved(&one(old)), 1, None).expect("read the same");
        }
    }

    #[test]
    fn a_position_without_columns_takes_only_rows_as_wide_as_the_table() {
        let token = json!({ "mode": "cdc", "file": "binlog.000001", "pos": 4 });
        let old = saved_columns(&token).expect("an earlier position");
        assert_eq!(old, Saved::Unknown);
        let now = table(&BEFORE);
        place("app.people", &now, &old, 4, None).expect("same width");
        for width in [3, 5] {
            detail(place("app.people", &now, &old, width, None));
        }
        // With names the row says where its values belong.
        let written = names(&["id", "email", "name"]);
        assert_eq!(
            place("app.people", &now, &old, 3, Some(&written)).expect("by name"),
            [Some(0), None, Some(1), Some(2)]
        );
    }

    #[test]
    fn a_table_too_wide_for_its_names_keeps_a_digest() {
        let mut columns: Vec<(String, String)> = (0..1_000)
            .map(|i| {
                (
                    format!("a_column_with_a_long_name_{i:04}"),
                    "int".to_owned(),
                )
            })
            .collect();
        let token = position_token("binlog.000001", 4, &columns);
        assert!(token.len() <= MAX_SYNC_TOKEN_BYTES, "{}", token.len());
        let old = saved(&columns);
        assert!(matches!(old, Saved::Digest { count: 1_000, .. }));
        place("a.b", &columns, &old, 1_000, None).expect("same");
        columns.push(("added".to_owned(), "int".to_owned()));
        place("a.b", &columns, &old, 1_000, None).expect("added at the end");
        columns.swap(0, 1);
        detail(place("a.b", &columns, &old, 1_001, None));
    }
}
