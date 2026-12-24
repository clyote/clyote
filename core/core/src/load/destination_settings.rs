//! Parse a destination document and let its registered adapter resolve settings that are
//! relative to the document.
//!
//! The core does not name any adapter's fields: an adapter that has a document-relative setting
//! implements [`crate::destinations::DestinationContract::resolve_document`], and every loader
//! that reads a destination document goes through here.
use crate::diagnostics::ValidationFailure;
use crate::document::parse_document;
use serde_json::{Map, Value};
use std::path::Path;

/// Whether the adapter of `destination` wants the loaded bytes to hold the resolved document.
pub(super) fn keeps_resolved(destination: &Value) -> bool {
    destination
        .get("type")
        .and_then(Value::as_str)
        .and_then(crate::destinations::registered)
        .is_some_and(|registered| registered.contract.keeps_resolved_document())
}

pub(super) fn parse_destination(
    bytes: &[u8],
    document_path: &Path,
) -> Result<Value, ValidationFailure> {
    let mut destination = parse_document(bytes, "destination", document_path)
        .map_err(|error| ValidationFailure(vec![error]))?;
    let destination_type = destination
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    if let Some(registered) = crate::destinations::registered(&destination_type) {
        registered
            .contract
            .resolve_document(document_path, &mut destination)
            .map_err(ValidationFailure)?;
    }
    Ok(destination)
}

/// Give the merged `destination` of `pipeline`, in the file `document`, the settings its adapter
/// has a default for.
pub(super) fn default_settings(pipeline: &Value, document: Option<&Path>, destination: &mut Value) {
    let Some(id) = pipeline.get("id").and_then(Value::as_str) else {
        return;
    };
    let registered = destination
        .get("type")
        .and_then(Value::as_str)
        .and_then(crate::destinations::registered);
    if let Some(registered) = registered {
        registered
            .contract
            .default_settings(id, document, destination);
    }
}

/// The `config` of the destination block of `pipeline` with those defaults, which is what the
/// values a manifest requires are checked against.
pub(super) fn with_defaults(
    pipeline: &Value,
    destination_type: &str,
    config: &Map<String, Value>,
) -> Map<String, Value> {
    let mut destination = config.clone();
    destination.insert(
        "type".to_owned(),
        Value::String(destination_type.to_owned()),
    );
    let mut destination = Value::Object(destination);
    default_settings(pipeline, None, &mut destination);
    let Value::Object(mut defaulted) = destination else {
        return config.clone();
    };
    defaulted.remove("type");
    defaulted
}
