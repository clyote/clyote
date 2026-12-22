//! The block YAML `create pipeline` and `create stage` write. One writer serves both, so a file
//! reads the same whichever command wrote its lines. A mapping with entries is written one key to
//! a line, never as `{key: value}`.

use serde_json::Value;

/// A comment written above a key: the keys down to it joined by `/`, and the text.
pub(super) type Note = (String, String);

/// The keys of a Pipeline a reader looks for first, in this order; any other key follows, sorted.
const PIPELINE_ORDER: [&str; 11] = [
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
];

/// The same for the keys inside a stage.
const STAGE_ORDER: [&str; 21] = [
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

/// The longest list kept on the line of its key.
const ONE_LINE: usize = 80;

struct Layout<'a> {
    order: &'a [&'a str],
    /// The spaces of one level.
    step: usize,
    /// Whether a short list of plain values stays on one line.
    compact: bool,
    notes: &'a [Note],
}

/// The lines of the keys of a Pipeline document.
pub(super) fn pipeline_lines(fields: &Value, out: &mut String) {
    let layout = Layout {
        order: &PIPELINE_ORDER,
        step: 2,
        compact: false,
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
        step: indent.len(),
        compact: true,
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
            // The columns of a schema are not keys a reader looks for.
            if !path.ends_with("/properties") {
                entries.sort_by_key(|(key, _)| (rank(layout.order, key), key.as_str()));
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
    } else if let Some(line) = one_line(value, layout) {
        out.push(' ');
        out.push_str(&line);
        out.push('\n');
    } else {
        out.push('\n');
        block_yaml(value, layout, indent + layout.step, &here, out);
    }
}

/// A short list of plain values as it stands on the line of its key, when the layout keeps it
/// there.
fn one_line(value: &Value, layout: &Layout<'_>) -> Option<String> {
    let Value::Array(items) = value else {
        return None;
    };
    if !layout.compact || items.iter().any(holds_entries) {
        return None;
    }
    let items: Vec<String> = items.iter().map(scalar_yaml).collect();
    Some(format!("[{}]", items.join(", "))).filter(|line| line.len() <= ONE_LINE)
}

fn rank(order: &[&str], key: &str) -> usize {
    order
        .iter()
        .position(|known| *known == key)
        .unwrap_or(order.len())
}

fn holds_entries(value: &Value) -> bool {
    match value {
        Value::Object(map) => !map.is_empty(),
        Value::Array(items) => !items.is_empty(),
        _ => false,
    }
}

/// A value on one line: a string as `scalar_text`, anything else as JSON, which YAML reads.
fn scalar_yaml(value: &Value) -> String {
    match value {
        Value::String(text) => scalar_text(text),
        other => other.to_string(),
    }
}

/// A string without quotes when YAML can only read it back as that string, quoted otherwise. No
/// plain string holds a character that means something inside `[]`.
fn scalar_text(text: &str) -> String {
    let plain = text.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_' || c == '/')
        && !text.ends_with(':')
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_./:-".contains(c))
        && !["true", "false", "null", "yes", "no", "on", "off", "y", "n"]
            .iter()
            .any(|word| word.eq_ignore_ascii_case(text));
    if plain {
        text.to_owned()
    } else {
        Value::String(text.to_owned()).to_string()
    }
}
