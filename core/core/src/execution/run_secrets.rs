//! The secrets of a run, and the `error_message` of a retry rule rendered over the response the rule
//! matched, with those secrets masked, on one line and short.
use super::retry::Rule;
use super::{HttpRequest, HttpResponse, SourceMessage};
use crate::recording::{MIN_SECRET_BYTES, SecretForms};
use serde_json::Value;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

/// The secrets a run has read or been handed, to take out of a message.
#[derive(Default)]
pub(super) struct RunSecrets {
    values: Mutex<BTreeSet<String>>,
    /// The run protects a field: a response may hold a value of it, which no mask finds.
    protects: AtomicBool,
}

impl RunSecrets {
    /// From now on, no message that reads a response is shown.
    pub(super) fn protect(&self) {
        self.protects.store(true, Ordering::Relaxed);
    }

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

    /// The message of `rule` over the `response` to `request`, or `None` when the rule has none,
    /// it does not render, or it reads the response of a run that protects a field.
    pub(super) fn message(
        &self,
        rule: &Rule,
        response: &HttpResponse,
        request: &HttpRequest,
    ) -> Option<SourceMessage> {
        if self.protects.load(Ordering::Relaxed) && rule.message_quotes_response() {
            return None;
        }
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
        SourceMessage::of(&line)
    }

    fn lock(&self) -> MutexGuard<'_, BTreeSet<String>> {
        self.values.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
