//! The `error_message` of a retry rule, as the error that ends a run shows it: rendered over the
//! response the rule matched, with the secrets of the run masked, on one line and short. It stays
//! in memory: no run record, log field or telemetry carries it.
use super::retry::Rule;
use super::{HttpRequest, HttpResponse, SourceHttpDiagnostic};
use crate::recording::{MIN_SECRET_BYTES, SecretForms};
use serde_json::Value;
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

const MAX_CHARS: usize = 300;

/// A message ready to be shown. `Debug` does not print it, so an error that is logged whole
/// carries no text of a response. The text is behind one pointer: every diagnostic holds room for
/// it, and errors are passed by value.
#[derive(Clone, PartialEq, Eq)]
pub struct SourceMessage(Arc<String>);

impl SourceMessage {
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for SourceMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SourceMessage(..)")
    }
}

/// The line under the error that ends a run, when the retry rule that matched has a message.
#[must_use]
pub fn source_message_note(diagnostic: Option<&SourceHttpDiagnostic>) -> Option<String> {
    let message = diagnostic?.source_message.as_ref()?;
    Some(format!("Source message: {}", message.as_str()))
}

/// The secrets a run has read or been handed, to take out of a message.
#[derive(Default)]
pub(super) struct RunSecrets(Mutex<BTreeSet<String>>);

impl RunSecrets {
    pub(super) fn hide(&self, secret: &str) {
        if !secret.is_empty() {
            self.lock().insert(secret.to_owned());
        }
    }

    /// A resolved secret, and the fields of one that holds a JSON object (a service account).
    pub(super) fn hide_value(&self, value: &Value) {
        let Value::String(text) = value else {
            self.hide_fields(value);
            return;
        };
        self.hide(text);
        if let Ok(inner @ (Value::Object(_) | Value::Array(_))) = serde_json::from_str(text) {
            self.hide_fields(&inner);
        }
    }

    fn hide_fields(&self, value: &Value) {
        match value {
            Value::String(text) if text.len() >= MIN_SECRET_BYTES => self.hide(text),
            Value::Array(items) => items.iter().for_each(|item| self.hide_fields(item)),
            Value::Object(map) => map.values().for_each(|item| self.hide_fields(item)),
            _ => {}
        }
    }

    /// The message of `rule` over the `response` to `request`, or `None` when the rule has none
    /// or it does not render.
    pub(super) fn message(
        &self,
        rule: &Rule,
        response: &HttpResponse,
        request: &HttpRequest,
    ) -> Option<SourceMessage> {
        let rendered = rule.message_for(response)?;
        let mut secrets: Vec<String> = self.lock().iter().cloned().collect();
        // An `Authorization` value may be made of secrets (`Basic`), and an answer may echo it.
        for (name, value) in &request.headers {
            if name.eq_ignore_ascii_case("authorization") {
                secrets.push(value.clone());
                if let Some((_, credential)) = value.split_once(' ') {
                    secrets.push(credential.to_owned());
                    secrets.push(credential.trim_end_matches('=').to_owned());
                }
            }
        }
        // Masked first: a secret with a line break must be found as it is.
        let line: String = SecretForms::new(&secrets)
            .redact(&rendered)
            .chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect();
        let short: String = line.trim().chars().take(MAX_CHARS).collect();
        (!short.is_empty()).then(|| SourceMessage(Arc::new(short)))
    }

    fn lock(&self) -> MutexGuard<'_, BTreeSet<String>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
