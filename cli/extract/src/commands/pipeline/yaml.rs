//! The block YAML `create pipeline`, `create stage` and the commands of a manifest write. One
//! writer serves them all, so a file reads the same whichever command wrote its lines. A mapping or
//! a list with entries is written one key or item to a line, never as `{key: value}` or `[item]`.

use serde_json::Value;
use std::fmt::Write;

/// A comment written above a key: the keys down to it joined by `/`, and the text.
pub(super) type Note = (String, String);

/// The keys of a Pipeline a reader looks for first, in this order; any other key follows, sorted.
const PIPELINE_ORDER: [&str; 13] = [
    "id",
    "source",
    "destination",
    "streams",
    "output",
    "manifest",
    "config",
    "secrets",
    "name",
    "namespace",
    "sync_mode",
    "from",
    "expires_on",
];

/// The same for the keys inside a stage.
const STAGE_ORDER: [&str; 23] = [
    "stage",
    "table",
    "pipeline",
    "stream",
    "as",
    "provider",
    "project",
    "location",
    "endpoint",
    "name",
    "api_key_secret",
    "kind",
    "from",
    "taxonomy",
    "file",
    "propose",
    "type",
    "format",
    "sql",
    "primary_key",
    "schema",
    "properties",
    "required",
];

/// The keys of a manifest in the order a person reads them, at whatever depth they stand: those of
/// the document, of a stream, and of the blocks under them (`type` leads every block). Any other
/// key follows, sorted, and [`MANIFEST_LAST`] after those.
const MANIFEST_ORDER: &[&str] = &[
    "$schema",
    "type",
    "api_version",
    "kind",
    "id",
    "version",
    "description",
    "name",
    "namespace",
    "base_url",
    "url",
    "path",
    "method",
    "auth",
    "config_schema",
    "params",
    "headers",
    "body",
    "records_path",
    "primary_key",
    "cursor_field",
    "incremental",
    "pagination",
    "required",
    "additionalProperties",
    "properties",
];

/// The keys of a manifest and of a stream that are read after all the others, in this order.
const MANIFEST_LAST: &[&str] = &["check", "streams", "schema"];

struct Layout<'a> {
    order: &'a [&'a str],
    /// The keys that follow those `order` does not name.
    last: &'a [&'a str],
    /// The spaces of one level.
    step: usize,
    notes: &'a [Note],
}

/// A manifest as a YAML document that reads back as `manifest`.
pub(crate) fn manifest_yaml(manifest: &Value) -> String {
    let layout = Layout {
        order: MANIFEST_ORDER,
        last: MANIFEST_LAST,
        step: 2,
        notes: &[],
    };
    if !holds_entries(manifest) {
        return scalar_yaml(manifest) + "\n";
    }
    let mut out = String::new();
    block_yaml(manifest, &layout, 0, "", &mut out);
    out
}

/// The lines of the keys of a Pipeline document.
pub(super) fn pipeline_lines(fields: &Value, out: &mut String) {
    let layout = Layout {
        order: &PIPELINE_ORDER,
        last: &[],
        step: 2,
        notes: &[],
    };
    block_yaml(fields, &layout, 0, "", out);
}

/// The lines of a stage as it stands under the key of its tool: the id at `indent`, which is one
/// level of the file, and the keys one level deeper, in the order given.
pub(super) fn stage_lines(
    indent: &str,
    id: &str,
    fields: &[(String, Value)],
    notes: &[Note],
) -> Vec<String> {
    let layout = Layout {
        order: &STAGE_ORDER,
        last: &[],
        step: indent.len(),
        notes,
    };
    let mut body = String::new();
    for (key, value) in fields {
        entry(key, value, &layout, 2 * indent.len(), "", &mut body);
    }
    let mut lines = vec![format!("{indent}{}:", scalar_text(id))];
    lines.extend(body.lines().map(str::to_owned));
    lines
}

/// The lines of a non-empty mapping or list, indented by `indent` spaces. `path` is the keys down
/// to it.
fn block_yaml(value: &Value, layout: &Layout<'_>, indent: usize, path: &str, out: &mut String) {
    let pad = " ".repeat(indent);
    match value {
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            // The columns of a schema are not keys a reader looks for. A column may itself be
            // named `properties`, and its block is one.
            let columns = path
                .rsplit('/')
                .take_while(|segment| *segment == "properties")
                .count()
                % 2
                == 1;
            if !columns {
                entries.sort_by_key(|(key, _)| (rank(layout, key), key.as_str()));
            }
            for (key, value) in entries {
                entry(key, value, layout, indent, path, out);
            }
        }
        Value::Array(items) => {
            for item in items {
                out.push_str(&pad);
                out.push_str("- ");
                if holds_entries(item) {
                    // The item's first line shares the line of its dash.
                    let mut nested = String::new();
                    block_yaml(item, layout, indent + 2, path, &mut nested);
                    out.push_str(&nested[indent + 2..]);
                } else {
                    out.push_str(&scalar_yaml(item));
                    out.push('\n');
                }
            }
        }
        _ => {}
    }
}

/// One key of a mapping and its value.
fn entry(
    key: &str,
    value: &Value,
    layout: &Layout<'_>,
    indent: usize,
    path: &str,
    out: &mut String,
) {
    let pad = " ".repeat(indent);
    let here = if path.is_empty() {
        key.to_owned()
    } else {
        format!("{path}/{key}")
    };
    for (_, text) in layout.notes.iter().filter(|(at, _)| *at == here) {
        out.push_str(&pad);
        out.push_str("# ");
        out.push_str(text);
        out.push('\n');
    }
    out.push_str(&pad);
    out.push_str(&scalar_text(key));
    out.push(':');
    if !holds_entries(value) {
        out.push(' ');
        out.push_str(&scalar_yaml(value));
        out.push('\n');
    } else {
        out.push('\n');
        block_yaml(value, layout, indent + layout.step, &here, out);
    }
}

fn rank(layout: &Layout<'_>, key: &str) -> usize {
    let place = |keys: &[&str]| keys.iter().position(|known| *known == key);
    let unnamed = layout.order.len();
    place(layout.last)
        .map(|at| unnamed + 1 + at)
        .or_else(|| place(layout.order))
        .unwrap_or(unnamed)
}

fn holds_entries(value: &Value) -> bool {
    match value {
        Value::Object(map) => !map.is_empty(),
        Value::Array(items) => !items.is_empty(),
        _ => false,
    }
}

/// A value on one line, a scalar or an empty mapping or list: a string as `scalar_text`, anything
/// else as JSON, which YAML reads.
fn scalar_yaml(value: &Value) -> String {
    match value {
        Value::String(text) => scalar_text(text),
        other => other.to_string(),
    }
}

/// A string without quotes when YAML can only read it back as that string, quoted otherwise.
fn scalar_text(text: &str) -> String {
    // The two keys of JSON Schema that start with `$`, which YAML reads as written.
    let schema_key = matches!(text, "$schema" | "$ref");
    let plain = text.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_' || c == '/')
        && !text.ends_with(':')
        && text
            .chars()
            // `official:id@x.y.z`: an `@` is reserved only at the start of a scalar.
            .all(|c| {
                c.is_ascii_alphanumeric()
                    || "_./:-".contains(c)
                    || (c == '@' && text.starts_with(clyote_core::official::PREFIX))
            })
        && !["true", "false", "null", "yes", "no", "on", "off", "y", "n"]
            .iter()
            .any(|word| word.eq_ignore_ascii_case(text));
    if plain || schema_key {
        text.to_owned()
    } else {
        quoted(text)
    }
}

/// `text` as a double-quoted scalar: a JSON string, with the characters that JSON leaves as they are
/// and a YAML reader refuses or may take for a line break written as escapes.
fn quoted(text: &str) -> String {
    let json = Value::String(text.to_owned()).to_string();
    let mut out = String::with_capacity(json.len());
    for character in json.chars() {
        if matches!(
            character,
            '\u{7f}'..='\u{9f}' | '\u{2028}' | '\u{2029}' | '\u{feff}' | '\u{fffe}' | '\u{ffff}'
        ) {
            // Writing to a `String` does not fail.
            let _ = write!(out, "\\u{:04x}", u32::from(character));
        } else {
            out.push(character);
        }
    }
    out
}
