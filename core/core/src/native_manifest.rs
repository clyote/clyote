//! Front end for native HTTP manifests on the declarative execution seam.
use std::sync::LazyLock;

use serde_json::{Value, json};

use crate::product::document::{MANIFEST_NEEDS_NEWER, MIN_VERSION_KEY, MIN_VERSION_PATH};
use crate::{Diagnostic, ValidationFailure, diagnostic};

mod auth;
mod conditional_get;
mod config_rules;
mod dynamic;
mod files;
mod incremental;
mod job;
mod pagination;
mod partitions;
mod records;
mod requester;
mod retry;
mod source;
mod stream;
mod streaming;
mod timeout;
mod unknown_key;

use source::lower_validated;
use unknown_key::unknown_key;

static SCHEMA: LazyLock<jsonschema::Validator> = LazyLock::new(|| {
    let schema = serde_json::from_str(include_str!(
        "../packaged/schemas/clyote-manifest.schema.json"
    ))
    .expect("bundled native manifest schema is JSON");
    jsonschema::validator_for(&schema).expect("bundled native manifest schema is valid")
});

pub(crate) fn is_native(value: &Value) -> bool {
    value["api_version"] == crate::product::document::API_VERSION && value["kind"] == "manifest"
}

fn invalid(path: impl Into<String>, message: &'static str) -> Diagnostic {
    diagnostic("CLY-MANIFEST-INVALID", "source", path, message)
}

fn unsupported(path: impl Into<String>, message: &'static str) -> Diagnostic {
    diagnostic("CLY-MANIFEST-UNSUPPORTED", "source", path, message)
}

/// The release of a version such as `0.3.1` or `0.3.1-rc.1`, to compare.
fn release(version: &str) -> Option<[u64; 3]> {
    let mut parts = version.split('-').next()?.split('.').map(str::parse);
    Some([
        parts.next()?.ok()?,
        parts.next()?.ok()?,
        parts.next()?.ok()?,
    ])
}

/// Refuse a manifest whose `min_clyote` is newer than this build. Looked at before the schema: a
/// newer manifest may hold keys this build does not know, and its version is the thing to say.
fn require_clyote(document: &Value) -> Result<(), ValidationFailure> {
    let asked = document[MIN_VERSION_KEY].as_str().and_then(release);
    if asked.is_some_and(|asked| release(env!("CARGO_PKG_VERSION")).is_some_and(|own| asked > own))
    {
        return Err(ValidationFailure(vec![diagnostic(
            "CLY-MANIFEST-CLYOTE-TOO-OLD",
            "source",
            MIN_VERSION_PATH,
            MANIFEST_NEEDS_NEWER,
        )]));
    }
    Ok(())
}

/// The `questions` of a manifest, as far as they are what its schema accepts: at most 10 plain
/// sentences of at most 200 characters, without a line break, a control character or a mark that
/// reorders text. They are the author's words, for a person to read and never to be followed.
pub fn questions(document: &Value) -> Vec<&str> {
    let plain = |text: &str| {
        !text.is_empty()
            && text.chars().count() <= 200
            && !text.chars().any(|c| {
                c.is_control()
                    || matches!(c, '\u{2028}' | '\u{2029}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
            })
    };
    document["questions"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .filter(|text| plain(text))
        .take(10)
        .collect()
}

/// Validate the parsed native document and lower it to the compiler's declarative graph.
/// The loader resolves the generated local stream references and hydrates bundled schemas.
pub fn lower(document: &Value) -> Result<Value, ValidationFailure> {
    require_clyote(document)?;
    if let Err(error) = SCHEMA.validate(document) {
        // Schema errors can contain input values. Report only locations and property names.
        // An unknown key is reported before anything else: a misspelled key is also why a
        // required one is missing.
        if let Some(path) = SCHEMA
            .iter_errors(document)
            .find_map(|error| unknown_key(&error))
        {
            let message = "Remove this unknown field from the manifest.";
            return Err(ValidationFailure(vec![invalid(path, message)]));
        }
        let mut path = error.instance_path().to_string();
        use jsonschema::error::ValidationErrorKind;
        let native_block = path.starts_with("/streams/")
            && matches!(path.split('/').nth(3), Some("job" | "files" | "streaming"));
        let message = if native_block {
            match error.kind() {
                ValidationErrorKind::Required { property } => {
                    if let Some(key) = property.as_str() {
                        path.push('/');
                        path.push_str(&crate::documents::pointer_segment(key));
                    }
                    "Add this required field to the manifest block."
                }
                _ => "Use the field type and values defined in the manifest schema.",
            }
        } else {
            "Field does not match the clyote/v1 manifest schema."
        };
        return Err(ValidationFailure(vec![invalid(path, message)]));
    }
    lower_validated(document).map_err(|error| ValidationFailure(vec![error]))
}

/// Compile a native config schema with the supported string formats as assertions.
pub(crate) fn config_validator(
    schema: &Value,
) -> Result<jsonschema::Validator, jsonschema::ValidationError<'static>> {
    jsonschema::options()
        .with_keyword("format", |_, format, _| {
            let validator = match format.as_str() {
                Some("date" | "date-time" | "uri") => Some(
                    jsonschema::options()
                        .should_validate_formats(true)
                        .build(&json!({"format": format}))?,
                ),
                _ => None,
            };
            Ok(Box::new(ConfigFormat(validator)))
        })
        .build(schema)
}

struct ConfigFormat(Option<jsonschema::Validator>);

impl<'i> jsonschema::Keyword<'i> for ConfigFormat {
    fn validate(&self, instance: &'i Value) -> Result<(), jsonschema::ValidationError<'i>> {
        self.0
            .as_ref()
            .map_or(Ok(()), |validator| validator.validate(instance))
    }

    fn is_valid(&self, instance: &'i Value) -> bool {
        self.0
            .as_ref()
            .is_none_or(|validator| validator.is_valid(instance))
    }
}

fn copy_fields(from: &Value, to: &mut Value, fields: &[(&str, &str)]) {
    for &(key, target) in fields {
        if let Some(value) = from.get(key) {
            to[target] = value.clone();
        }
    }
}

fn request_option(name: &Value, location: &str) -> Value {
    json!({"type": "RequestOption", "field_name": name, "inject_into": location})
}

fn require_fields(value: &Value, path: &str, keys: &[&str]) -> Result<(), Diagnostic> {
    for key in keys {
        if value.get(key).is_none() || value[*key].as_str() == Some("") {
            return Err(invalid(
                format!("{path}/{key}"),
                "This strategy requires a value for this field.",
            ));
        }
    }
    Ok(())
}

fn refuse_fields(value: &Value, path: &str, keys: &[&str]) -> Result<(), Diagnostic> {
    for key in keys {
        if value.get(key).is_some() {
            return Err(invalid(
                format!("{path}/{key}"),
                "Field does not apply to a datetime cursor.",
            ));
        }
    }
    Ok(())
}

fn allow_fields(value: &Value, path: &str, keys: &[&str]) -> Result<(), Diagnostic> {
    for key in value.as_object().unwrap().keys() {
        if key != "type" && !keys.contains(&key.as_str()) {
            return Err(invalid(
                format!("{path}/{key}"),
                "Field does not apply to this strategy.",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "../tests/unit/native_manifest/tests.rs"]
mod tests;
