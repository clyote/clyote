//! A manifest's text, changed where its streams changed and nowhere else, so that the comments and
//! the layout a person wrote stay. The edit is made line by line in block style and is kept only
//! when it reads as the intended document.
use crate::commands::pipeline::{Problem, manifest_yaml};
use serde_json::{Map, Value, json};
use std::path::Path;

const EDIT_REFUSED: &str = "CLY-MANIFEST-EDIT-REFUSED";

/// The text that reads as `after`, made from `text` of the file `source`, which reads as `before`.
/// A file that cannot be edited line by line is written whole when it has no comment to lose, or
/// when the result goes elsewhere (`in_place` is false).
pub(super) fn rewrite(
    source: &Path,
    text: &str,
    before: &Value,
    after: &Value,
    in_place: bool,
) -> Result<String, String> {
    if before == after {
        return Ok(text.to_owned());
    }
    if let Some(edited) = edit_streams(text, before, after)
        && clyote_core::parse_config_yaml(edited.as_bytes())
            .ok()
            .as_ref()
            == Some(after)
    {
        return Ok(edited);
    }
    if serde_json::from_str::<Value>(text).is_ok() {
        return serde_json::to_string_pretty(after)
            .map(|written| written + "\n")
            .map_err(|_| "the manifest could not be written as JSON".to_owned());
    }
    if has_comment(text) {
        if in_place {
            return Err(Problem::new(
                EDIT_REFUSED,
                "source",
                "/streams",
                format!(
                    "{} has comments, and it is written in a way that cannot be added to line by line, such as flow style; nothing was written. Give --out FILE for a rewritten copy.",
                    source.display()
                ),
            )
            .text());
        }
        eprintln!(
            "The comments of {} are not in this copy: the file cannot be added to line by line.",
            source.display()
        );
    }
    Ok(manifest_yaml(after))
}

/// Whether a line of `text` holds a YAML comment: a `#` at its start or after a space, outside a
/// quoted value.
fn has_comment(text: &str) -> bool {
    text.lines().any(line_has_comment)
}

fn line_has_comment(line: &str) -> bool {
    let mut quote = None;
    let mut escaped = false;
    let mut previous = ' ';
    for (at, character) in line.char_indices() {
        if let Some(open) = quote {
            if !escaped && character == open {
                quote = None;
            }
            escaped = !escaped && open == '"' && character == '\\';
        } else if matches!(character, '"' | '\'') {
            // A quote opens a value only where a value starts: `don't` is a plain word.
            let before = line[..at].trim_end();
            if before.is_empty() || before.ends_with([':', '-', '[', '{', ',']) {
                quote = Some(character);
            }
        } else if character == '#' && previous.is_whitespace() {
            return true;
        }
        previous = character;
    }
    false
}

/// How far a line is indented, and what it says.
fn parts(line: &str) -> (usize, &str) {
    let line = line.trim_end_matches(['\r', '\n']);
    let content = line.trim_start_matches(' ');
    (line.len() - content.len(), content.trim_end())
}

/// Whether a line says something: it is not blank and not a comment.
fn says(content: &str) -> bool {
    !content.is_empty() && !content.starts_with('#')
}

/// `text` with the keys that differ between the streams of `before` and of `after`. `None` when
/// something else differs or the streams are not written as a block list of block mappings.
fn edit_streams(text: &str, before: &Value, after: &Value) -> Option<String> {
    let mut rest_before = before.as_object()?.clone();
    let mut rest_after = after.as_object()?.clone();
    let old = rest_before.remove("streams")?;
    let new = rest_after.remove("streams")?;
    let (old, new) = (old.as_array()?, new.as_array()?);
    if rest_before != rest_after || old.len() != new.len() {
        return None;
    }
    let ending = if text.contains("\r\n") { "\r\n" } else { "\n" };
    let mut lines: Vec<String> = text.split_inclusive('\n').map(str::to_owned).collect();
    if let Some(last) = lines.last_mut()
        && !last.ends_with('\n')
    {
        last.push_str(ending);
    }
    let key = lines.iter().position(|line| {
        let (indent, content) = parts(line);
        indent == 0
            && content.strip_prefix("streams:").is_some_and(|rest| {
                let rest = rest.trim_start();
                rest.is_empty() || rest.starts_with('#')
            })
    })?;
    let first = (key + 1..lines.len()).find(|&at| says(parts(&lines[at]).1))?;
    let (item_indent, content) = parts(&lines[first]);
    let starts_item = |content: &str| content == "-" || content.starts_with("- ");
    if !starts_item(content) {
        return None;
    }
    let end = (first..lines.len())
        .find(|&at| {
            let (indent, content) = parts(&lines[at]);
            says(content)
                && (indent < item_indent || indent == item_indent && !starts_item(content))
        })
        .unwrap_or(lines.len());
    let starts: Vec<usize> = (first..end)
        .filter(|&at| {
            let (indent, content) = parts(&lines[at]);
            indent == item_indent && starts_item(content)
        })
        .collect();
    if starts.len() != old.len() {
        return None;
    }
    // From the last stream up, so that the lines of the earlier ones stay where they are.
    for index in (0..starts.len()).rev() {
        if old[index] == new[index] {
            continue;
        }
        let start = starts[index];
        let next = starts.get(index + 1).copied().unwrap_or(end);
        let (indent, content) = parts(&lines[start]);
        let after_dash = &content[1..];
        let indent = if says(after_dash.trim_start()) {
            indent + 1 + after_dash.len() - after_dash.trim_start().len()
        } else {
            let at = (start + 1..next).find(|&at| says(parts(&lines[at]).1))?;
            parts(&lines[at]).0
        };
        let mut item = Mapping {
            lines: &mut lines,
            start,
            end: next,
            indent,
            dashed: Some(start),
            ending,
        };
        item.change(old[index].as_object()?, new[index].as_object()?)?;
    }
    Some(lines.concat())
}

/// The lines `start..end` of a block mapping whose keys are at column `indent`.
struct Mapping<'a> {
    lines: &'a mut Vec<String>,
    start: usize,
    end: usize,
    indent: usize,
    /// The line that starts a list item with `- `, whose key is not moved or removed.
    dashed: Option<usize>,
    ending: &'static str,
}

impl Mapping<'_> {
    fn change(&mut self, old: &Map<String, Value>, new: &Map<String, Value>) -> Option<()> {
        for (name, value) in old {
            match new.get(name) {
                Some(wanted) if wanted == value => {}
                Some(wanted) => self.replace(name, value, wanted)?,
                None => self.remove(name)?,
            }
        }
        for (name, value) in new {
            if !old.contains_key(name) {
                self.append(name, value)?;
            }
        }
        Some(())
    }

    /// The column and the text of a line of this mapping, a list item's `- ` counted as indent.
    fn at(&self, at: usize) -> (usize, &str) {
        let (indent, content) = parts(&self.lines[at]);
        if Some(at) == self.dashed {
            let rest = content[1..].trim_start();
            (indent + content.len() - rest.len(), rest)
        } else {
            (indent, content)
        }
    }

    /// The line of the key `name`, and the line after its value.
    fn block(&self, name: &str) -> Option<(usize, usize)> {
        let written = [
            format!("{name}:"),
            format!("\"{name}\":"),
            format!("'{name}':"),
        ];
        let key = (self.start..self.end).find(|&at| {
            let (indent, content) = self.at(at);
            indent == self.indent
                && written.iter().any(|key| {
                    content
                        .strip_prefix(key.as_str())
                        .is_some_and(|rest| rest.is_empty() || rest.starts_with(' '))
                })
        })?;
        let mut end = key + 1;
        for at in key + 1..self.end {
            let (indent, content) = self.at(at);
            if content.is_empty() {
                continue;
            }
            // A sequence may stand at the column of its key; anything else there is the next key.
            let inside = indent > self.indent
                || indent == self.indent && (content == "-" || content.starts_with("- "));
            if inside {
                end = at + 1;
            } else if says(content) {
                break;
            }
        }
        Some((key, end))
    }

    /// Drop the lines of a key with its value, unless that would lose a comment.
    fn cut(&mut self, key: usize, end: usize) -> Option<()> {
        if Some(key) == self.dashed
            || self.lines[key..end]
                .iter()
                .any(|line| line_has_comment(line))
        {
            return None;
        }
        self.lines.drain(key..end);
        self.end -= end - key;
        Some(())
    }

    fn insert(&mut self, at: usize, name: &str, value: &Value) -> Option<()> {
        let mut wrapped = Map::new();
        wrapped.insert(name.to_owned(), value.clone());
        let yaml = manifest_yaml(&json!(wrapped));
        let block: Vec<String> = yaml
            .lines()
            .map(|line| format!("{}{line}{}", " ".repeat(self.indent), self.ending))
            .collect();
        self.end += block.len();
        self.lines.splice(at..at, block);
        Some(())
    }

    fn remove(&mut self, name: &str) -> Option<()> {
        let (key, end) = self.block(name)?;
        self.cut(key, end)
    }

    /// A block mapping under a key is changed inside; anything else is written again.
    fn replace(&mut self, name: &str, value: &Value, wanted: &Value) -> Option<()> {
        let (key, end) = self.block(name)?;
        let header = self.at(key).1;
        let rest = header
            .split_once(':')
            .map_or("", |(_, rest)| rest.trim_start());
        if let (Some(value), Some(wanted)) = (value.as_object(), wanted.as_object())
            && !says(rest)
            && let Some(child) = (key + 1..end).find(|&at| says(parts(&self.lines[at]).1))
        {
            let indent = parts(&self.lines[child]).0;
            let before = self.lines.len();
            let mut inner = Mapping {
                lines: &mut *self.lines,
                start: key + 1,
                end,
                indent,
                dashed: None,
                ending: self.ending,
            };
            inner.change(value, wanted)?;
            self.end = self.end + self.lines.len() - before;
            return Some(());
        }
        self.cut(key, end)?;
        self.insert(key, name, wanted)
    }

    /// A new key goes after the last line of the mapping, or before its `schema`, which is read
    /// last. A `$schema` goes first.
    fn append(&mut self, name: &str, value: &Value) -> Option<()> {
        if name == "$schema" && self.dashed.is_none() {
            return self.insert(self.start, name, value);
        }
        // After the last line that says something, so a comment above `schema` stays with it.
        if let Some((key, _)) = self.block("schema")
            && let Some(last) = (self.start..key).rfind(|&line| says(self.at(line).1))
        {
            return self.insert(last + 1, name, value);
        }
        let mut at = self.start;
        for line in self.start..self.end {
            let (indent, content) = self.at(line);
            if says(content) || content.starts_with('#') && indent >= self.indent {
                at = line + 1;
            }
        }
        self.insert(at, name, value)
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/manifest/edit/tests.rs"]
mod tests;
