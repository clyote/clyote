//! What a plan protects, as the commands that describe a Pipeline say it: names and the secret
//! reference of the key, never a value.
use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use super::{Action, CODE_FIELD_IN_TEXT, CODE_FIELD_UNDECLARED, Protection};

/// The `protect` of one stream of a Pipeline.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ProtectedStream {
    pub stream: String,
    /// The namespace of the stream, when it has one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    /// Each field by its path as the Pipeline writes it, with `hash` or `drop`.
    pub fields: BTreeMap<String, &'static str>,
    /// The secret reference of the key, when a field is hashed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// The fields whose level of the stream's schema declares nothing: only a run checks how
    /// they are spelled.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub undeclared: Vec<String>,
    /// The fields inside an object that the source gives as text: a run stops at its first
    /// value.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub in_text: Vec<String>,
}

impl ProtectedStream {
    /// `Protected: customers: email (hash), address.street (drop); key env:HASH_KEY`
    #[must_use]
    pub fn line(&self) -> String {
        let fields = self
            .fields
            .iter()
            .map(|(path, action)| format!("{path} ({action})"))
            .collect::<Vec<_>>()
            .join(", ");
        let key = self
            .key
            .as_ref()
            .map(|reference| format!("; key {reference}"))
            .unwrap_or_default();
        format!("Protected: {}: {fields}{key}", self.label())
    }

    fn label(&self) -> String {
        match &self.namespace {
            Some(namespace) => format!("{namespace}.{}", self.stream),
            None => self.stream.clone(),
        }
    }

    /// The warning for the fields a run of this source cannot reach.
    #[must_use]
    pub fn in_text_warning(&self) -> Option<String> {
        (!self.in_text.is_empty()).then(|| {
            format!(
                "{CODE_FIELD_IN_TEXT}: stream {}: this source gives an object as text, so protect cannot reach {} and a run stops at the first such value. Protect the whole column; a column whose name holds the dot is protected as written.",
                self.label(),
                self.in_text.join(", ")
            )
        })
    }

    /// The warning for the fields the schema does not declare.
    #[must_use]
    pub fn warning(&self) -> Option<String> {
        (!self.undeclared.is_empty()).then(|| {
            format!(
                "{CODE_FIELD_UNDECLARED}: stream {}: the schema does not declare {}. Check the spelling with a sample.",
                self.label(),
                self.undeclared.join(", ")
            )
        })
    }
}

impl Protection {
    /// The protected streams, one for each name in each namespace, ordered by both.
    #[must_use]
    pub fn described(&self) -> Vec<ProtectedStream> {
        let mut streams = BTreeMap::new();
        for rules in self.streams.iter().flat_map(|streams| streams.values()) {
            let mut fields = BTreeMap::new();
            let mut undeclared = BTreeSet::new();
            let mut in_text = BTreeSet::new();
            for field in &rules.fields {
                let action = match field.action {
                    Action::Hash => "hash",
                    Action::Drop => "drop",
                };
                fields.insert(field.path.clone(), action);
                if field.in_text {
                    in_text.insert(field.path.clone());
                } else if field.undeclared {
                    undeclared.insert(field.path.clone());
                }
            }
            let hashes = rules
                .fields
                .iter()
                .any(|field| field.action == Action::Hash);
            streams.insert(
                (rules.namespace.clone(), rules.stream.clone()),
                ProtectedStream {
                    stream: rules.stream.clone(),
                    namespace: rules.namespace.clone(),
                    fields,
                    key: hashes
                        .then(|| self.key_reference.as_deref().map(str::to_owned))
                        .flatten(),
                    undeclared: undeclared.into_iter().collect(),
                    in_text: in_text.into_iter().collect(),
                },
            );
        }
        streams.into_values().collect()
    }
}
