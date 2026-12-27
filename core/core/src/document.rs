//! Reading and parsing configuration documents: bounded reads, strict JSON
//! or budgeted YAML, unknown-field checks, and exact and canonical digests.
use crate::diagnostics::{Diagnostic, ValidationFailure, diagnostic};
use crate::parse_strict_json;
use serde_json::Value;
use std::collections::BTreeSet;
use std::{io::Read, path::Path};

/// A stream descriptor: the optional namespace and the stream name.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct StreamDescriptor {
    pub namespace: Option<String>,
    pub name: String,
}

/// Read a stream descriptor. A namespace that is present must be a string; a name must be a string.
pub fn stream_descriptor(value: &Value) -> Option<StreamDescriptor> {
    if value
        .get("namespace")
        .is_some_and(|namespace| !namespace.is_string())
    {
        return None;
    }
    Some(StreamDescriptor {
        namespace: value
            .get("namespace")
            .and_then(Value::as_str)
            .map(str::to_owned),
        name: value.get("name")?.as_str()?.to_owned(),
    })
}

pub(crate) fn resolve_local_ref<'a>(source: &'a Value, value: &'a Value) -> Option<&'a Value> {
    let mut current = value;
    let mut seen = BTreeSet::new();
    while let Some(reference) = current.get("$ref").and_then(Value::as_str) {
        if !reference.starts_with("#/") || !seen.insert(reference) {
            return None;
        }
        current = source.pointer(&reference[1..])?;
    }
    Some(current)
}

#[cfg(test)]
#[path = "../tests/unit/document/property_tests.rs"]
mod property_tests;

const MAX_CONFIG_BYTES: usize = 16 * 1024 * 1024;

pub(crate) fn reject_unknown_fields(
    value: &Value,
    document: &'static str,
    path: &str,
    allowed: &[&str],
    errors: &mut Vec<Diagnostic>,
) {
    if let Some(object) = value.as_object() {
        for key in object.keys().filter(|key| !allowed.contains(&key.as_str())) {
            errors.push(diagnostic(
                "CLY-DOCUMENT-UNKNOWN-FIELD",
                document,
                format!("{path}/{}", key.replace('~', "~0").replace('/', "~1")),
                "Document contains an unknown field; remove it or use a supported field.",
            ));
        }
    }
}

/// Parse the bytes of a document. A Pipeline's `extract` block is lifted to its top level (see
/// [`crate::documents::lift_extract`]), so nothing that reads a Pipeline knows the block.
pub(crate) fn parse_document(
    bytes: &[u8],
    document: &'static str,
    path: &Path,
) -> Result<Value, Diagnostic> {
    if document == "pipeline" {
        parse_pipeline(bytes, path).map(|(value, _)| value)
    } else {
        parse_as_written(bytes, document, path)
    }
}

/// [`parse_document`] of a Pipeline, with whether it wrote an `extract` block: a diagnostic about
/// a key of that block names the path under it.
pub(crate) fn parse_pipeline(bytes: &[u8], path: &Path) -> Result<(Value, bool), Diagnostic> {
    let mut value = parse_as_written(bytes, "pipeline", path)?;
    let under_extract = crate::documents::lift_extract(&mut value)?;
    if !under_extract {
        crate::documents::refuse_parallel_at_top(&value)?;
    }
    crate::secrets::expiry::lift(&mut value, under_extract)?;
    Ok((value, under_extract))
}

pub(crate) fn parse_as_written(
    bytes: &[u8],
    document: &'static str,
    path: &Path,
) -> Result<Value, Diagnostic> {
    if bytes.len() > MAX_CONFIG_BYTES {
        return Err(diagnostic(
            "CLY-DOCUMENT-TOO-LARGE",
            document,
            "",
            "Document exceeds the 16 MiB validation limit.",
        ));
    }
    std::str::from_utf8(bytes).map_err(|_| {
        diagnostic(
            "CLY-DOCUMENT-INVALID-UTF8",
            document,
            "",
            "Document must be valid UTF-8.",
        )
    })?;
    let json_only = path
        .extension()
        .is_some_and(|extension| extension.eq_ignore_ascii_case("json"));
    if json_only {
        return parse_strict_json(bytes).map_err(|_| {
            diagnostic(
                "CLY-DOCUMENT-MALFORMED",
                document,
                "",
                "Document is not valid JSON.",
            )
        });
    }
    if let Ok(value) = parse_strict_json(bytes) {
        return Ok(value);
    }
    match parse_yaml(bytes, serde_saphyr::DuplicateKeyPolicy::Error) {
        Ok(value) => Ok(value),
        // A repeated key is no parse error for a YAML reader. It is accepted only when keeping the
        // first and keeping the last give the same document, so no parser can read it two ways.
        Err(strict) => {
            let malformed = |what| {
                diagnostic(
                    "CLY-DOCUMENT-MALFORMED",
                    document,
                    "",
                    located(&strict, what, (what == NOT_YAML).then_some(bytes)),
                )
            };
            let first = parse_yaml(bytes, serde_saphyr::DuplicateKeyPolicy::FirstWins)
                .map_err(|_| malformed(NOT_YAML))?;
            let last = parse_yaml(bytes, serde_saphyr::DuplicateKeyPolicy::LastWins)
                .map_err(|_| malformed(NOT_YAML))?;
            if first == last {
                Ok(first)
            } else {
                Err(malformed("A key is written twice, with different values"))
            }
        }
    }
}

const NOT_YAML: &str = "Document is not valid supported YAML";

/// `what` with the line and column the reader stopped at, and the likely cause when the
/// indentation of that line shows one. Neither the reader's own text nor a line of the document is
/// used: both can hold a value.
fn located(
    error: &serde_saphyr::Error,
    what: &'static str,
    document: Option<&[u8]>,
) -> &'static str {
    let text = match error.location() {
        Some(at) => {
            let cause = document
                .and_then(|bytes| std::str::from_utf8(bytes).ok())
                .and_then(|text| likely_cause(text, usize::try_from(at.line()).unwrap_or(0)));
            let cause = cause.map(|cause| format!(" {cause}")).unwrap_or_default();
            format!("{what}: line {}, column {}.{cause}", at.line(), at.column())
        }
        None => format!("{what}."),
    };
    crate::diagnostics::dynamic_message(text, NOT_YAML)
}

/// A tab, or an indentation that fits no line above, at line `line` (from 1) or the one before:
/// the reader may stop on the line after the mistake.
fn likely_cause(text: &str, line: usize) -> Option<String> {
    let lines: Vec<&str> = text.lines().collect();
    [line, line.saturating_sub(1)]
        .into_iter()
        .find_map(|number| indentation_cause(&lines, number))
}

/// What is wrong with the indentation of line `number`, read against the lines above it.
fn indentation_cause(lines: &[&str], number: usize) -> Option<String> {
    let line = lines.get(number.checked_sub(1)?)?;
    let written = line.trim_start_matches([' ', '\t']);
    if written.is_empty() || written.starts_with('#') {
        return None;
    }
    let before = &line[..line.len() - written.len()];
    if before.contains('\t') {
        return Some(format!("Line {number} is indented with a tab: use spaces."));
    }
    let indent = before.len();
    // The columns a line above starts at: a list item starts one at its dash and one after it.
    let mut columns = vec![0];
    let mut above = None;
    for (at, earlier) in lines[..number - 1].iter().enumerate() {
        let written = earlier.trim_start_matches(' ');
        if written.is_empty() || written.starts_with('#') {
            continue;
        }
        let mut column = earlier.len() - written.len();
        columns.push(column);
        if let Some(item) = written.strip_prefix("- ") {
            column += written.len() - item.trim_start().len();
            columns.push(column);
        }
        above = Some((at + 1, column, item_of(written)));
    }
    let (above_number, above_column, above_written) = above?;
    if columns.contains(&indent) || indent > above_column {
        return None;
    }
    let spaces = |count: usize| {
        if count == 1 {
            "1 space".to_owned()
        } else {
            format!("{count} spaces")
        }
    };
    let named = key_of(above_written).map_or_else(
        || format!("line {above_number}"),
        |key| format!("`{key}:` on line {above_number}"),
    );
    Some(format!(
        "Line {number} is indented {}, which matches no line above; {named} has {}.",
        spaces(indent),
        spaces(above_column)
    ))
}

/// `written` without the dash of a list item.
fn item_of(written: &str) -> &str {
    written.strip_prefix("- ").map_or(written, str::trim_start)
}

/// The key of a `key:` line, only when it is a plain name: any other text may be a value.
fn key_of(written: &str) -> Option<&str> {
    let (key, _) = written.split_once(':')?;
    (!key.is_empty()
        && key.len() <= 40
        && key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-'))
    .then_some(key)
}

/// Parse an externally loaded YAML configuration with duplicate and merge keys disabled.
pub fn parse_config_yaml(bytes: &[u8]) -> Result<Value, Diagnostic> {
    if bytes.len() > MAX_CONFIG_BYTES {
        return Err(diagnostic(
            "CLY-DOCUMENT-TOO-LARGE",
            "configuration",
            "",
            "Document exceeds the 16 MiB validation limit.",
        ));
    }
    parse_yaml(bytes, serde_saphyr::DuplicateKeyPolicy::Error).map_err(|error| {
        diagnostic(
            "CLY-DOCUMENT-MALFORMED",
            "configuration",
            "",
            located(&error, NOT_YAML, Some(bytes)),
        )
    })
}

fn parse_yaml(
    bytes: &[u8],
    policy: serde_saphyr::DuplicateKeyPolicy,
) -> Result<Value, serde_saphyr::Error> {
    let mut options = serde_saphyr::Options::default();
    options.duplicate_keys = policy;
    options.merge_keys = serde_saphyr::MergeKeyPolicy::Error;
    options.budget = serde_saphyr::budget! {
        max_events: 200_000,
        max_aliases: 10_000,
        max_anchors: 10_000,
        max_recorded_anchor_events: 200_000,
        max_recorded_anchor_bytes: 16 * 1024 * 1024,
    };
    options.alias_limits = serde_saphyr::alias_limits! {
        max_total_replayed_events: 100_000,
        max_replay_stack_depth: 32,
        max_alias_expansions_per_anchor: 1_000,
    };
    serde_saphyr::from_slice_with_options::<crate::strict_json::YamlValue>(bytes, options)
        .map(|value| value.0)
}

/// Lowercase hex SHA-256 of `bytes`. A concrete slice parameter keeps existing
/// `&Vec<u8>` callers free of `needless_borrows_for_generic_args`.
pub(crate) fn sha256(bytes: &[u8]) -> String {
    crate::digest::sha256_hex(bytes)
}

pub(crate) fn semantic_sha256(value: &Value) -> Result<String, Diagnostic> {
    crate::digest::canonical_sha256_hex(value).map_err(|_| {
        diagnostic(
            "CLY-DOCUMENT-CANONICALIZATION",
            "configuration",
            "",
            "Document cannot be represented as canonical JSON.",
        )
    })
}

pub(crate) fn read_config_file(
    path: &Path,
    document: &'static str,
) -> Result<Vec<u8>, ValidationFailure> {
    let failure = |code, message| ValidationFailure(vec![diagnostic(code, document, "", message)]);
    let bytes = match crate::candidate::held(path) {
        Some(held) => held,
        None => {
            let mut file = std::fs::File::open(path)
                .map_err(|_| failure("CLY-FILE-READ", "Document file could not be read."))?;
            if file
                .metadata()
                .is_ok_and(|metadata| metadata.len() > MAX_CONFIG_BYTES as u64)
            {
                return Err(failure(
                    "CLY-DOCUMENT-TOO-LARGE",
                    "Document exceeds the 16 MiB validation limit.",
                ));
            }
            let mut bytes = Vec::new();
            file.by_ref()
                .take((MAX_CONFIG_BYTES + 1) as u64)
                .read_to_end(&mut bytes)
                .map_err(|_| failure("CLY-FILE-READ", "Document file could not be read."))?;
            bytes
        }
    };
    if bytes.len() > MAX_CONFIG_BYTES {
        return Err(failure(
            "CLY-DOCUMENT-TOO-LARGE",
            "Document exceeds the 16 MiB validation limit.",
        ));
    }
    Ok(bytes)
}

#[cfg(test)]
#[path = "../tests/unit/document/tests.rs"]
mod tests;
