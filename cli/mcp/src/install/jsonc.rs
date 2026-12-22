//! Edits of a JSON file that may hold comments and trailing commas: one member is set or removed,
//! and every other byte is kept.
use serde_json::{Map, Value};

/// Arrays and objects nested past this are refused, so a file cannot exhaust the stack.
const MAX_DEPTH: usize = 64;

struct Node {
    start: usize,
    end: usize,
    value: Value,
    /// The members, when the node is an object.
    members: Vec<Member>,
}

struct Member {
    key: String,
    start: usize,
    node: Node,
    comma: Option<usize>,
}

struct Parser<'a> {
    text: &'a str,
    at: usize,
}

const MALFORMED: &str = "it is not valid JSON";

impl Parser<'_> {
    fn rest(&self) -> &str {
        &self.text[self.at..]
    }

    fn skip(&mut self) {
        loop {
            let rest = self.rest();
            let spaces = rest.len() - rest.trim_start().len();
            if spaces > 0 {
                self.at += spaces;
            } else if rest.starts_with("//") {
                self.at += rest.find('\n').unwrap_or(rest.len());
            } else if let Some(body) = rest.strip_prefix("/*") {
                self.at += body.find("*/").map_or(rest.len(), |end| end + 4);
            } else {
                return;
            }
        }
    }

    fn eat(&mut self, expected: char) -> bool {
        let found = self.rest().starts_with(expected);
        if found {
            self.at += expected.len_utf8();
        }
        found
    }

    fn string(&mut self) -> Result<String, &'static str> {
        let start = self.at;
        if !self.eat('"') {
            return Err(MALFORMED);
        }
        let mut escaped = false;
        for (offset, character) in self.text[self.at..].char_indices() {
            match character {
                _ if escaped => escaped = false,
                '\\' => escaped = true,
                '"' => {
                    self.at += offset + 1;
                    return serde_json::from_str(&self.text[start..self.at]).map_err(|_| MALFORMED);
                }
                _ => {}
            }
        }
        Err(MALFORMED)
    }

    fn node(&mut self, depth: usize) -> Result<Node, &'static str> {
        if depth > MAX_DEPTH {
            return Err("it is nested too deeply");
        }
        self.skip();
        let start = self.at;
        let mut members = Vec::new();
        let value = if self.eat('{') {
            let mut object = Map::new();
            loop {
                self.skip();
                if self.eat('}') {
                    break;
                }
                let key_start = self.at;
                let key = self.string()?;
                self.skip();
                if !self.eat(':') {
                    return Err(MALFORMED);
                }
                let node = self.node(depth + 1)?;
                self.skip();
                let comma = self.rest().starts_with(',').then_some(self.at);
                object.insert(key.clone(), node.value.clone());
                members.push(Member {
                    key,
                    start: key_start,
                    node,
                    comma,
                });
                if !self.eat(',') {
                    self.skip();
                    if !self.eat('}') {
                        return Err(MALFORMED);
                    }
                    break;
                }
            }
            Value::Object(object)
        } else if self.eat('[') {
            let mut items = Vec::new();
            loop {
                self.skip();
                if self.eat(']') {
                    break;
                }
                items.push(self.node(depth + 1)?.value);
                self.skip();
                if !self.eat(',') {
                    self.skip();
                    if !self.eat(']') {
                        return Err(MALFORMED);
                    }
                    break;
                }
            }
            Value::Array(items)
        } else if self.rest().starts_with('"') {
            Value::String(self.string()?)
        } else {
            let length = self
                .rest()
                .find(|c: char| c.is_whitespace() || matches!(c, ',' | '}' | ']' | '/'))
                .unwrap_or(self.rest().len());
            let word = &self.rest()[..length];
            let value = serde_json::from_str(word).map_err(|_| MALFORMED)?;
            self.at += length;
            value
        };
        Ok(Node {
            start,
            end: self.at,
            value,
            members,
        })
    }
}

fn parse(text: &str) -> Result<Node, &'static str> {
    let at = if text.starts_with('\u{feff}') { 3 } else { 0 };
    let mut parser = Parser { text, at };
    let root = parser.node(0)?;
    parser.skip();
    if !parser.rest().is_empty() {
        return Err(MALFORMED);
    }
    if !root.value.is_object() {
        return Err("it does not hold a JSON object");
    }
    Ok(root)
}

/// The value at `path`, or `None` when the file has no such member.
pub(super) fn get(text: &str, path: &[&str]) -> Result<Option<Value>, &'static str> {
    if text.trim().is_empty() {
        return Ok(None);
    }
    let root = parse(text)?;
    let mut value = &root.value;
    for key in path {
        match value.get(key) {
            Some(next) => value = next,
            None => return Ok(None),
        }
    }
    Ok(Some(value.clone()))
}

/// Whether the file holds what a plain JSON reader refuses: a comment or a trailing comma.
pub(super) fn has_extensions(text: &str) -> bool {
    !text.trim().is_empty() && serde_json::from_str::<Value>(text).is_err()
}

/// The blank space that starts the line holding byte `at`.
fn indent_at(text: &str, at: usize) -> &str {
    let line = text[..at].rfind('\n').map_or(0, |newline| newline + 1);
    let length = text[line..]
        .find(|c: char| c != ' ' && c != '\t')
        .unwrap_or(text.len() - line);
    &text[line..line + length]
}

/// `value` laid out for a line indented by `indent`, one level being `unit`.
fn render(value: &Value, indent: &str, unit: &str) -> String {
    let pretty = serde_json::to_string_pretty(value).unwrap_or_default();
    let lines: Vec<String> = pretty
        .lines()
        .enumerate()
        .map(|(index, line)| {
            let body = line.trim_start_matches(' ');
            let levels = (line.len() - body.len()) / 2;
            let start = if index == 0 { "" } else { indent };
            format!("{start}{}{body}", unit.repeat(levels))
        })
        .collect();
    lines.join("\n")
}

/// `text` with the member at `path` set to `value`, the objects on the way created as needed.
pub(super) fn set(text: &str, path: &[&str], value: &Value) -> Result<String, &'static str> {
    let text = if text.trim().is_empty() { "{}\n" } else { text };
    let root = parse(text)?;
    let unit = root
        .members
        .first()
        .map(|member| indent_at(text, member.start))
        .filter(|indent| !indent.is_empty())
        .unwrap_or("  ");
    let mut node = &root;
    for (index, key) in path.iter().enumerate() {
        let found = node.members.iter().rev().find(|member| member.key == *key);
        let Some(member) = found else {
            let nested = path[index + 1..]
                .iter()
                .rev()
                .fold(value.clone(), |inner, key| {
                    let mut object = Map::new();
                    object.insert((*key).to_owned(), inner);
                    Value::Object(object)
                });
            return Ok(insert(text, node, key, &nested, unit));
        };
        if index + 1 == path.len() {
            let rendered = render(value, indent_at(text, member.start), unit);
            let mut edited = text.to_owned();
            edited.replace_range(member.node.start..member.node.end, &rendered);
            return Ok(edited);
        }
        if !member.node.value.is_object() {
            return Err("a member on the way to the server list is not an object");
        }
        node = &member.node;
    }
    Err("no member is named")
}

fn insert(text: &str, node: &Node, key: &str, value: &Value, unit: &str) -> String {
    let closing = node.end - 1;
    let outer = indent_at(text, node.start);
    let indent = match node.members.first() {
        Some(first) if text[node.start..first.start].contains('\n') => {
            indent_at(text, first.start).to_owned()
        }
        _ => format!("{outer}{unit}"),
    };
    let key = Value::from(key);
    let mut added = format!("\n{indent}{key}: {}", render(value, &indent, unit));
    let after = text[..closing].trim_end().len();
    if !text[after..closing].contains('\n') {
        added.push('\n');
        added.push_str(outer);
    }
    let mut edited = text.to_owned();
    edited.insert_str(after, &added);
    if let Some(last) = node.members.last()
        && last.comma.is_none()
    {
        edited.insert(last.node.end, ',');
    }
    edited
}

/// `text` without the member at `path`; `None` when there is none.
pub(super) fn remove(text: &str, path: &[&str]) -> Result<Option<String>, &'static str> {
    if text.trim().is_empty() {
        return Ok(None);
    }
    let root = parse(text)?;
    let mut node = &root;
    for (index, key) in path.iter().enumerate() {
        let Some(at) = node.members.iter().rposition(|member| member.key == *key) else {
            return Ok(None);
        };
        let member = &node.members[at];
        if index + 1 < path.len() {
            node = &member.node;
            continue;
        }
        let end = member.comma.map_or(member.node.end, |comma| comma + 1);
        let blank = text[..member.start].trim_end_matches([' ', '\t']).len();
        let start = if text[..blank].ends_with('\n') {
            blank - 1
        } else {
            member.start
        };
        let mut edited = text.to_owned();
        edited.replace_range(start..end, "");
        // The member before was followed by a comma only because this one came after it.
        if member.comma.is_none()
            && at > 0
            && let Some(comma) = node.members[at - 1].comma
        {
            edited.remove(comma);
        }
        return Ok(Some(edited));
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const COMMENTED: &str = "{\n    // mine\n    \"theme\": \"dark\", /* kept */\n    \"mcpServers\": {\n        \"other\": { \"command\": \"x\", \"args\": [1, 2,], }, // theirs\n    },\n}\n";

    #[test]
    fn a_member_is_added_and_every_comment_is_kept() {
        let edited = set(COMMENTED, &["mcpServers", "new"], &json!({"command": "c"})).unwrap();
        for kept in ["// mine", "/* kept */", "// theirs", "\"theme\": \"dark\""] {
            assert!(edited.contains(kept), "{edited}");
        }
        assert_eq!(
            get(&edited, &["mcpServers", "new"]).unwrap(),
            Some(json!({"command": "c"}))
        );
        assert!(get(&edited, &["mcpServers", "other"]).unwrap().is_some());
        let removed = remove(&edited, &["mcpServers", "new"]).unwrap().unwrap();
        assert_eq!(get(&removed, &["mcpServers", "new"]).unwrap(), None);
        assert!(removed.contains("// theirs"), "{removed}");
    }

    #[test]
    fn a_member_is_replaced_and_removed_in_place() {
        let text = "{\n  \"a\": {\"x\": 1},\n  \"b\": 2\n}\n";
        let replaced = set(text, &["a", "x"], &json!(3)).unwrap();
        assert_eq!(replaced, "{\n  \"a\": {\"x\": 3},\n  \"b\": 2\n}\n");
        assert_eq!(
            remove(text, &["b"]).unwrap().unwrap(),
            "{\n  \"a\": {\"x\": 1}\n}\n"
        );
        assert_eq!(remove(text, &["a"]).unwrap().unwrap(), "{\n  \"b\": 2\n}\n");
        assert_eq!(remove(text, &["c"]).unwrap(), None);
    }

    #[test]
    fn missing_objects_are_created_in_an_empty_file_and_in_an_empty_object() {
        for text in ["", "{}", "{\n}\n", "{ \"a\": 1 }"] {
            let edited = set(text, &["mcp", "servers", "n"], &json!(true)).unwrap();
            let value: Value =
                serde_json::from_str(&edited).unwrap_or_else(|error| panic!("{error}: {edited}"));
            assert_eq!(value["mcp"]["servers"]["n"], true, "{edited}");
        }
    }

    #[test]
    fn what_cannot_be_edited_is_refused() {
        for text in ["[1]", "{", "{\"a\": }", "{} {}"] {
            assert!(set(text, &["a"], &json!(1)).is_err(), "{text}");
        }
        assert!(set("{\"a\": 1}", &["a", "b"], &json!(1)).is_err());
        assert!(set(&"[".repeat(10_000), &["a"], &json!(1)).is_err());
        assert!(!has_extensions("{\"a\": \"// not a comment\"}"));
        assert!(has_extensions("{\"a\": 1,}"));
    }
}
