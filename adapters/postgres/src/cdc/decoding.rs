//! The text of the `test_decoding` output: the table prefix of a change, its commit position and
//! time, and the column values it lists.

use clyote_core::mapping::value_forms::number_of_double;
use clyote_core::output_contract::{CDC_CURSOR_COLUMN, CDC_DELETED_AT_COLUMN, CDC_OP_COLUMN};
use serde_json::{Map, Value, json};

/// The change text after `table schema.table: `. The server quotes a name that is not plain
/// lower case or is a keyword, so each part is accepted bare or quoted. A quoted part doubles
/// every embedded double quote, exactly as the server's own identifier quoting does.
pub(super) fn strip_table_prefix<'a>(data: &'a str, schema: &str, table: &str) -> Option<&'a str> {
    fn part<'a>(rest: &'a str, name: &str) -> Option<&'a str> {
        let quoted = crate::quote_identifier(name);
        rest.strip_prefix(quoted.as_str())
            .or_else(|| rest.strip_prefix(name))
    }
    let rest = data.strip_prefix("table ")?;
    let rest = part(rest, schema)?.strip_prefix('.')?;
    part(rest, table)?.strip_prefix(": ")
}

/// One identifier of a decoded relation name: quoted with doubled embedded quotes, or bare up to
/// the next `.`, `,` or `:`. Returns the unquoted name and the text after it.
fn decoded_identifier(input: &str) -> Option<(String, &str)> {
    if let Some(quoted) = input.strip_prefix('"') {
        let mut name = String::new();
        let mut chars = quoted.char_indices();
        while let Some((index, ch)) = chars.next() {
            if ch != '"' {
                name.push(ch);
            } else if quoted[index + 1..].starts_with('"') {
                name.push('"');
                chars.next();
            } else {
                return Some((name, &quoted[index + 1..]));
            }
        }
        None
    } else {
        let end = input.find(['.', ',', ':'])?;
        (end > 0).then(|| (input[..end].to_owned(), &input[end..]))
    }
}

/// The change text of a `TRUNCATE` line when the table is among the relations it names.
///
/// The decoder writes one line for a statement, `table a.x, b.y: TRUNCATE: (no-flags)`, so the
/// list is read name by name; a quoted name can hold a comma. The text returned starts at
/// `TRUNCATE:` and is handled like the tuple text of the other changes.
pub(super) fn truncate_change<'a>(data: &'a str, schema: &str, table: &str) -> Option<&'a str> {
    let mut rest = data.strip_prefix("table ")?;
    let mut found = false;
    loop {
        let (relation_schema, after) = decoded_identifier(rest)?;
        let (relation_table, after) = decoded_identifier(after.strip_prefix('.')?)?;
        found |= relation_schema == schema && relation_table == table;
        if let Some(next) = after.strip_prefix(", ") {
            rest = next;
        } else {
            let change = after.strip_prefix(": ")?;
            return (found && change.starts_with("TRUNCATE:")).then_some(change);
        }
    }
}

pub(crate) fn parse_lsn_u64(lsn: &str) -> Option<u64> {
    let (hi, lo) = lsn.split_once('/')?;
    let hi = u64::from_str_radix(hi, 16).ok()?;
    let lo = u64::from_str_radix(lo, 16).ok()?;
    (hi <= u64::from(u32::MAX) && lo <= u64::from(u32::MAX)).then_some((hi << 32) | lo)
}

pub(super) fn format_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

pub(super) fn parse_commit_timestamp(data: &str) -> Option<String> {
    let rest = data.strip_prefix("COMMIT")?;
    let (_, ts) = rest.split_once("(at ")?;
    let ts = ts.strip_suffix(')')?.trim();
    Some(ts.to_owned())
}

/// Parse one `test_decoding` tuple line after `table schema.table: `. Returns the record and the
/// columns whose value the server left out of it, because an `UPDATE` did not change them.
pub(crate) fn parse_test_decoding_change(
    rest: &str,
    lsn: &str,
    commit_ts: Option<&str>,
) -> Option<(Value, Vec<String>)> {
    if rest.starts_with("TRUNCATE:") {
        // A marker row: the table was emptied at this position. It carries no column values.
        let mut obj = Map::new();
        obj.insert(CDC_OP_COLUMN.to_owned(), json!("t"));
        obj.insert(CDC_CURSOR_COLUMN.to_owned(), json!(lsn));
        obj.insert(CDC_DELETED_AT_COLUMN.to_owned(), Value::Null);
        return Some((Value::Object(obj), Vec::new()));
    }
    let mut old_key = None;
    let (op, cols_str) = if let Some(s) = rest.strip_prefix("INSERT: ") {
        ("c", s)
    } else if let Some(s) = rest.strip_prefix("UPDATE: ") {
        // When REPLICA IDENTITY FULL is set, `old-key: ... new-tuple: ...` appears.
        // The words are the server's only at the start and outside a quoted value: a text of
        // the row may hold them too.
        let tuple = s
            .strip_prefix("old-key: ")
            .and_then(split_at_new_tuple)
            .map_or(s, |(old, new)| {
                old_key = Some(old);
                new
            });
        ("u", tuple)
    } else {
        let s = rest.strip_prefix("DELETE: ")?;
        ("d", s)
    };
    let (mut obj, mut left_out) = parse_decoding_columns(cols_str);
    // A large value an UPDATE left alone is not written again; the old row, when the server
    // wrote it, still has it.
    let (old_row, _) = old_key.map(parse_decoding_columns).unwrap_or_default();
    for (name, value) in old_row {
        obj.entry(name).or_insert(value);
    }
    left_out.retain(|name| !obj.contains_key(name));
    obj.insert(CDC_OP_COLUMN.to_owned(), json!(op));
    obj.insert(CDC_CURSOR_COLUMN.to_owned(), json!(lsn));
    obj.insert(
        CDC_DELETED_AT_COLUMN.to_owned(),
        if op == "d" {
            Value::String(
                commit_ts
                    .map(iso_timestamp)
                    .unwrap_or_else(|| chrono::Utc::now().to_rfc3339()),
            )
        } else {
            Value::Null
        },
    );
    Some((Value::Object(obj), left_out))
}

/// The old key and the new row of an `UPDATE` that writes both, split at the first
/// `new-tuple: ` that is inside no quoted value and no quoted name.
fn split_at_new_tuple(text: &str) -> Option<(&str, &str)> {
    let mut quote = None;
    for (index, ch) in text.char_indices() {
        match quote {
            // A doubled quote closes and opens again, which leaves the state as it was.
            Some(open) if ch == open => quote = None,
            Some(_) => {}
            None if ch == '\'' || ch == '"' => quote = Some(ch),
            None => {
                if let Some(new) = text[index..].strip_prefix("new-tuple: ") {
                    return Some((&text[..index], new));
                }
            }
        }
    }
    None
}

/// The values of a tuple text, and the names of the columns it lists without one.
fn parse_decoding_columns(input: &str) -> (Map<String, Value>, Vec<String>) {
    let mut out = Map::new();
    let mut left_out = Vec::new();
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        while i < bytes.len() && bytes[i] == b' ' {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        // Column name up to '['; the server quotes a name that is not plain lower case.
        let col_name = if bytes[i] == b'"' {
            let Some((name, after)) = decoded_identifier(&input[i..]) else {
                break;
            };
            i = input.len() - after.len();
            if !after.starts_with('[') {
                break;
            }
            name
        } else {
            let Some(length) = input[i..].find('[') else {
                break;
            };
            let name = input[i..i + length].to_owned();
            i += length;
            name
        };
        i += 1; // skip '['
        // An array type has brackets of its own, so the type ends at "]:".
        let Some(length) = input[i..].find("]:") else {
            break;
        };
        let col_type = &input[i..i + length];
        i += length + 2; // skip "]:"
        // The mark of a value the server did not write again is unquoted, unlike any text.
        let val = if i < bytes.len() && bytes[i] == b'\'' {
            i += 1;
            let mut text = String::new();
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        text.push('\'');
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    let ch = input[i..].chars().next().unwrap();
                    text.push(ch);
                    i += ch.len_utf8();
                }
            }
            convert_decoded_value(col_type, &text, true)
        } else {
            let val_start = i;
            while i < bytes.len() && bytes[i] != b' ' {
                i += 1;
            }
            let raw = &input[val_start..i];
            if raw == "unchanged-toast-datum" {
                left_out.push(col_name);
                continue;
            }
            convert_decoded_value(col_type, raw, false)
        };
        out.insert(col_name, val);
    }
    (out, left_out)
}

fn convert_decoded_value(col_type: &str, raw: &str, quoted: bool) -> Value {
    if !quoted && raw == "null" {
        return Value::Null;
    }
    match col_type {
        "boolean" => match raw {
            "true" | "t" => Value::Bool(true),
            "false" | "f" => Value::Bool(false),
            _ => Value::String(raw.to_owned()),
        },
        "smallint" | "integer" | "bigint" => raw
            .parse::<i64>()
            .map_or_else(|_| Value::String(raw.to_owned()), |n| json!(n)),
        "real" | "double precision" => raw
            .parse::<f64>()
            .ok()
            .and_then(number_of_double)
            .map_or_else(|| Value::String(raw.to_owned()), Value::Number),
        // Kept as the server wrote it: a float would round it. `NaN` and `Infinity` are not
        // numbers of JSON and stay text, as in a table read.
        "numeric" => raw
            .parse::<serde_json::Number>()
            .map_or_else(|_| Value::String(raw.to_owned()), Value::Number),
        "json" | "jsonb" => {
            serde_json::from_str(raw).unwrap_or_else(|_| Value::String(raw.to_owned()))
        }
        "timestamp without time zone" | "timestamp with time zone" => {
            Value::String(iso_timestamp(raw))
        }
        _ => Value::String(raw.to_owned()),
    }
}

/// The server's text of a timestamp (`2026-01-02 03:04:05+00`) in the form a table read gives
/// (`2026-01-02T03:04:05+00:00`), so a row looks the same in the snapshot and in a change.
fn iso_timestamp(text: &str) -> String {
    let mut iso = text.replacen(' ', "T", 1);
    let bytes = iso.as_bytes();
    let hours_only = bytes.len() > 3
        && matches!(bytes[bytes.len() - 3], b'+' | b'-')
        && bytes[bytes.len() - 2..].iter().all(u8::is_ascii_digit);
    if hours_only {
        iso.push_str(":00");
    }
    iso
}
