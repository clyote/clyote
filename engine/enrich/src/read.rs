//! Reading JSON documents with JSON pointers and collected diagnostics.

use serde_json::{Map, Value};

use crate::diagnostics::Diagnostic;

/// The pointer segment of an object key: `~` as `~0` and `/` as `~1`.
pub(crate) fn segment(key: &str) -> String {
    key.replace('~', "~0").replace('/', "~1")
}

/// Collects the diagnostics of one document while its values are read.
pub(crate) struct Reader {
    document: &'static str,
    pub(crate) errors: Vec<Diagnostic>,
}

pub(crate) const REQUIRED: &str = "A required field is missing.";
pub(crate) const INVALID: &str = "The value has the wrong type or is out of range.";
const UNKNOWN: &str = "The field is not part of this document.";

impl Reader {
    pub(crate) fn new(document: &'static str) -> Self {
        Self {
            document,
            errors: Vec::new(),
        }
    }

    pub(crate) fn push(&mut self, code: &'static str, at: &str, message: &'static str) {
        self.errors
            .push(Diagnostic::new(code, self.document, at, message));
    }

    pub(crate) fn push_detail(
        &mut self,
        code: &'static str,
        at: &str,
        message: &'static str,
        detail: String,
    ) {
        self.errors
            .push(Diagnostic::new(code, self.document, at, message).with_detail(detail));
    }

    pub(crate) fn invalid(&mut self, at: &str, expected: &str) {
        self.push_detail("ENR-FIELD-INVALID", at, INVALID, expected.to_owned());
    }

    pub(crate) fn required(&mut self, at: &str) {
        self.push("ENR-FIELD-REQUIRED", at, REQUIRED);
    }

    /// The object at `at`, or `None` after reporting that it is not one.
    pub(crate) fn object<'a>(
        &mut self,
        value: &'a Value,
        at: &str,
    ) -> Option<&'a Map<String, Value>> {
        match value.as_object() {
            Some(map) => Some(map),
            None => {
                self.invalid(at, "an object");
                None
            }
        }
    }

    /// Reports each key of `map` that is not in `allowed`.
    pub(crate) fn only(&mut self, map: &Map<String, Value>, allowed: &[&str], at: &str) {
        self.only_near(map, allowed, &[], at);
    }

    /// [`Self::only`], naming the key that was probably meant when one is close: a key of
    /// `allowed`, or one of `elsewhere`, a key of another block and how that block writes it.
    pub(crate) fn only_near(
        &mut self,
        map: &Map<String, Value>,
        allowed: &[&str],
        elsewhere: &[(&str, &str)],
        at: &str,
    ) {
        for key in map.keys().filter(|key| !allowed.contains(&key.as_str())) {
            let path = format!("{at}/{}", segment(key));
            let here = allowed.iter().map(|name| (*name, None));
            let there = elsewhere.iter().map(|(name, full)| (*name, Some(*full)));
            let near = here
                .chain(there)
                .filter_map(|(name, full)| closeness(key, name).map(|score| (score, name, full)))
                .min_by_key(|(score, ..)| *score);
            match near {
                Some((_, _, Some(full))) => {
                    self.push_detail("ENR-UNKNOWN-KEY", &path, UNKNOWN, format!("set {full}"));
                }
                Some((_, name, None)) => self.push_detail(
                    "ENR-UNKNOWN-KEY",
                    &path,
                    UNKNOWN,
                    format!("did you mean `{name}`?"),
                ),
                None => self.push("ENR-UNKNOWN-KEY", &path, UNKNOWN),
            }
        }
    }

    /// An optional string of at most `max` bytes that `accept` takes.
    pub(crate) fn string(
        &mut self,
        map: &Map<String, Value>,
        key: &str,
        at: &str,
        max: usize,
        accept: impl Fn(&str) -> bool,
        expected: &str,
    ) -> Option<String> {
        let value = map.get(key)?;
        match value.as_str() {
            Some(text) if !text.is_empty() && text.len() <= max && accept(text) => {
                Some(text.to_owned())
            }
            _ => {
                self.invalid(&format!("{at}/{key}"), expected);
                None
            }
        }
    }

    /// A required string: [`Self::string`], and a missing field is reported.
    pub(crate) fn required_string(
        &mut self,
        map: &Map<String, Value>,
        key: &str,
        at: &str,
        max: usize,
        accept: impl Fn(&str) -> bool,
        expected: &str,
    ) -> Option<String> {
        if !map.contains_key(key) {
            self.required(&format!("{at}/{key}"));
            return None;
        }
        self.string(map, key, at, max, accept, expected)
    }

    /// An optional integer in `low..=high`.
    pub(crate) fn integer(
        &mut self,
        map: &Map<String, Value>,
        key: &str,
        at: &str,
        low: u64,
        high: u64,
    ) -> Option<u64> {
        let value = map.get(key)?;
        match value.as_u64().filter(|n| (low..=high).contains(n)) {
            Some(n) => Some(n),
            None => {
                self.invalid(
                    &format!("{at}/{key}"),
                    &format!("an integer from {low} to {high}"),
                );
                None
            }
        }
    }

    /// An optional finite number that is `low` or more, and at most `high` when given.
    pub(crate) fn number(
        &mut self,
        map: &Map<String, Value>,
        key: &str,
        at: &str,
        low: f64,
        high: Option<f64>,
    ) -> Option<f64> {
        let value = map.get(key)?;
        match value
            .as_f64()
            .filter(|n| n.is_finite() && *n >= low && high.is_none_or(|h| *n <= h))
        {
            Some(n) => Some(n),
            None => {
                let expected = match high {
                    Some(high) => format!("a number from {low} to {high}"),
                    None => format!("a number of {low} or more"),
                };
                self.invalid(&format!("{at}/{key}"), &expected);
                None
            }
        }
    }

    /// An optional boolean.
    pub(crate) fn boolean(
        &mut self,
        map: &Map<String, Value>,
        key: &str,
        at: &str,
    ) -> Option<bool> {
        let value = map.get(key)?;
        match value.as_bool() {
            Some(b) => Some(b),
            None => {
                self.invalid(&format!("{at}/{key}"), "a boolean");
                None
            }
        }
    }
}

/// How close a key that was written is to a known one, lower for closer: up to two edits, or
/// the start of the known key's name (`max_output_tokens` of `max_output_tokens_per_item`).
/// `None` when it is not close.
fn closeness(written: &str, known: &str) -> Option<usize> {
    let written = written.to_ascii_lowercase().replace('-', "_");
    if written.len() > 64 || written.len() < 3 {
        return None;
    }
    let mut row: Vec<usize> = (0..=known.len()).collect();
    for (i, a) in written.bytes().enumerate() {
        let mut diagonal = row[0];
        row[0] = i + 1;
        for (j, b) in known.bytes().enumerate() {
            let substituted = diagonal + usize::from(a != b);
            diagonal = row[j + 1];
            row[j + 1] = substituted.min(row[j] + 1).min(row[j + 1] + 1);
        }
    }
    let edits = row[known.len()];
    // Two edits of a very short name are another name.
    if edits <= 2 && edits * 2 < known.len() {
        return Some(edits);
    }
    let prefix = known
        .strip_prefix(written.as_str())
        .is_some_and(|rest| rest.starts_with('_'));
    prefix.then_some(3)
}

/// A lower-case identifier of letters, digits and underscores that starts with a letter, at most
/// `max` bytes.
pub(crate) fn is_identifier(text: &str, max: usize) -> bool {
    let mut chars = text.chars();
    text.len() <= max
        && chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// A column name an input may have: letters, digits and underscores, at most 64 bytes. A column
/// of the Clyote control set starts with an underscore.
pub(crate) fn is_column_name(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 64
        && text.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !text.starts_with(|c: char| c.is_ascii_digit())
}

/// A relative path, as a document names its other files: forward slashes, no empty segment, no
/// control byte and a `suffix`. `..` segments are allowed, as in the `source` of a Pipeline
/// document: the reader resolves the path against the document's directory.
pub(crate) fn is_relative_path(text: &str, suffix: &str) -> bool {
    !text.starts_with('/')
        && !text.contains('\\')
        && text.ends_with(suffix)
        && text.split('/').all(|part| !part.is_empty())
        && !text.chars().any(char::is_control)
}
