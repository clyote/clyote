//! What the streams of a manifest are read with, and the words of a refusal of that reading.
use super::{Problem, Resolved, manifest_problem, missing_problem};
use crate::commands::values::ValueDescription;
use serde_json::{Map, Value};

/// The values the source is read with: those given, and the schema's default of every other value
/// that is not a secret, so that the templates of the manifest render.
pub(super) fn with_schema_defaults(
    schema: &Value,
    descriptions: &[ValueDescription],
    given: &Map<String, Value>,
) -> Map<String, Value> {
    let mut values = given.clone();
    if let Some(properties) = schema["properties"].as_object() {
        for (key, field) in properties {
            let secret = descriptions
                .iter()
                .any(|value| value.secret && value.name.split('.').next() == Some(key));
            if !secret && let Some(default) = field.get("default") {
                values.entry(key.clone()).or_insert_with(|| default.clone());
            }
        }
    }
    values
}

/// The problems of a manifest whose streams could not be read. A value that only the selected
/// sign-in reads is refused as a required one, not as the component that could not be built
/// without it.
pub(super) fn refusal(
    source: &Resolved,
    document: &Value,
    config: &Map<String, Value>,
    secrets: &Map<String, Value>,
    found: &[clyote_core::Diagnostic],
) -> Vec<Problem> {
    let may_lack = found.iter().any(|diagnostic| {
        matches!(
            diagnostic.code,
            "CLY-MANIFEST-COMPONENT-UNSUPPORTED" | "CLY-SECRET-REFERENCE-REQUIRED"
        )
    });
    if may_lack {
        let names = clyote_core::missing_sign_in_values(document, config, secrets);
        let lacking: Vec<Problem> = source
            .descriptions
            .iter()
            .filter(|value| names.contains(&value.name))
            .map(|value| missing_problem(&source.id, value))
            .collect();
        if !lacking.is_empty() {
            return lacking;
        }
    }
    found.iter().map(manifest_problem).collect()
}
