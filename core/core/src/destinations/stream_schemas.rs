//! The schema each stream of a table destination is written with, and the refusal of an empty
//! overwrite, which every destination words alike.
use std::collections::BTreeMap;

use serde_json::{Map, Value};

/// The merged destination's field that holds the schema of each stream that has one of its own.
pub const STREAM_SCHEMAS_FIELD: &str = "stream_schemas";

/// The code of a refused empty overwrite, as a person reads it.
const EMPTY_OVERWRITE: &str = "CLY-EXECUTION-EMPTY-OVERWRITE-REJECTED";

/// The schemas a destination gives streams of their own, by stream name. The other streams are
/// written with its `schema`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct StreamSchemas(BTreeMap<String, Value>);

impl StreamSchemas {
    /// Read `stream_schemas` of the destination document; `usable` says whether the adapter can
    /// make a table of a schema. An entry equal to `schema` says nothing and is dropped, so the
    /// identities of what is written stay those of the one schema.
    ///
    /// # Errors
    /// The path of the field, or of the first entry, that cannot be used.
    pub fn parse(
        destination: &Map<String, Value>,
        usable: impl Fn(&Value) -> bool,
    ) -> Result<Self, String> {
        let Some(entries) = destination.get(STREAM_SCHEMAS_FIELD) else {
            return Ok(Self::default());
        };
        let entries = entries
            .as_object()
            .ok_or_else(|| format!("/{STREAM_SCHEMAS_FIELD}"))?;
        let shared = destination.get("schema");
        let mut schemas = BTreeMap::new();
        for (name, schema) in entries {
            if Some(schema) == shared {
                continue;
            }
            if schema.get("type").and_then(Value::as_str) != Some("object") || !usable(schema) {
                return Err(format!(
                    "/{STREAM_SCHEMAS_FIELD}/{}",
                    crate::documents::pointer_segment(name)
                ));
            }
            schemas.insert(name.clone(), schema.clone());
        }
        Ok(Self(schemas))
    }

    /// The schema of its own of the stream of `stream`, a stream key or a stream name.
    #[must_use]
    pub fn of(&self, stream: &str) -> Option<&Value> {
        if self.0.is_empty() {
            return None;
        }
        self.0.get(&name_of(stream))
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Add the schemas to the identity document of a commit. A destination with none leaves the
    /// document, and so the identity, as it was.
    pub fn add_to(&self, identity: &mut Value) {
        if self.0.is_empty() {
            return;
        }
        if let Some(identity) = identity.as_object_mut() {
            let schemas = self
                .0
                .iter()
                .map(|(name, schema)| (name.clone(), schema.clone()))
                .collect();
            identity.insert(STREAM_SCHEMAS_FIELD.to_owned(), Value::Object(schemas));
        }
    }
}

/// The name of the stream of a key `[namespace, name]`; any other text is the name itself.
fn name_of(stream: &str) -> String {
    serde_json::from_str::<(Option<String>, String)>(stream)
        .map_or_else(|_| stream.to_owned(), |(_, name)| name)
}

/// Keep the line that says which stream an overwrite of nothing was refused for, for the person
/// who ran it. `target` names what holds the rows, and `setting` says whether this destination can
/// be told to replace them with nothing.
pub fn note_empty_overwrite(stream: &str, target: &str, setting: bool) {
    crate::sources::failure::note_refused_line(empty_overwrite_line(stream, target, setting));
}

/// The line of [`note_empty_overwrite`].
#[must_use]
pub fn empty_overwrite_line(stream: &str, target: &str, setting: bool) -> String {
    let stream = crate::commit::stream_label(stream);
    let option = if setting {
        "reject_empty_overwrite is not false"
    } else {
        "reject_empty_overwrite cannot be switched off here"
    };
    format!(
        "{EMPTY_OVERWRITE}: stream {stream} gave no row and {target} holds rows, so nothing was changed ({option})."
    )
}

#[cfg(test)]
#[path = "../../tests/unit/destinations/stream_schemas_tests.rs"]
mod tests;
