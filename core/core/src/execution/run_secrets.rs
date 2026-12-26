//! The secrets of a run, and what a manifest says with the error that ends it: the `error_message`
//! of a retry rule, rendered over the response the rule matched, and the `failure_message` of
//! `split_window`, which is text alone. Both with those secrets masked, on one line and short.
use super::retry::Rule;
use super::{HttpRequest, HttpResponse, SourceMessage};
use crate::recording::{MIN_SECRET_BYTES, SecretForms};
use serde_json::Value;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

/// The most characters shown of what a source said, when no rule of its manifest says anything.
const ANSWER_CHARS: usize = 200;

/// An `Authorization` value may be made of secrets (`Basic`), and an answer may echo it.
fn echoed(request: &HttpRequest) -> Vec<String> {
    let mut echoed = Vec::new();
    for (name, value) in &request.headers {
        if name.eq_ignore_ascii_case("authorization") {
            echoed.push(value.clone());
            if let Some((_, credential)) = value.split_once(' ') {
                echoed.push(credential.to_owned());
                echoed.push(credential.trim_end_matches('=').to_owned());
            }
        }
    }
    echoed
}

/// The message an error body carries, under the names APIs give it, or the body itself.
fn said_by(body: &[u8]) -> Option<String> {
    const NAMES: [&str; 6] = [
        "/error/message",
        "/message",
        "/error_description",
        "/errors/0/message",
        "/detail",
        "/error",
    ];
    // The whole of a huge page is not worth reading for 200 characters.
    let text = String::from_utf8_lossy(&body[..body.len().min(64 * 1024)]);
    let text = text.trim();
    if text.is_empty() || text.starts_with('<') {
        return None;
    }
    if let Ok(value) = serde_json::from_str::<Value>(text)
        && let Some(said) = NAMES
            .iter()
            .find_map(|name| value.pointer(name)?.as_str())
            .filter(|said| !said.trim().is_empty())
    {
        return Some(said.to_owned());
    }
    Some(text.to_owned())
}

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
        self.masked(&rendered, echoed(request))
    }

    /// What the source itself said when it refused `request`, for a rule that has no message of
    /// its own: the message of a JSON answer or the start of a text one, at most
    /// [`ANSWER_CHARS`] characters. `None` for an HTML page and in a run that protects a field.
    pub(super) fn answer(
        &self,
        response: &HttpResponse,
        request: &HttpRequest,
    ) -> Option<SourceMessage> {
        if self.protects.load(Ordering::Relaxed) {
            return None;
        }
        let said = said_by(&response.body)?;
        let masked = self.masked(&said, echoed(request))?;
        let words: Vec<&str> = masked.as_str().split_whitespace().collect();
        SourceMessage::of(
            &words
                .join(" ")
                .chars()
                .take(ANSWER_CHARS)
                .collect::<String>(),
        )
    }

    /// A message the manifest writes out whole. It reads no response, so a run that protects a
    /// field shows it too.
    pub(super) fn written(&self, text: &str) -> Option<SourceMessage> {
        self.masked(text, Vec::new())
    }

    /// `text` on one line and short, with the secrets of the run and `more` masked.
    fn masked(&self, text: &str, more: Vec<String>) -> Option<SourceMessage> {
        let mut secrets: Vec<String> = self.lock().iter().cloned().collect();
        secrets.extend(more);
        // Masked first: a secret with a line break must be found as it is.
        let line: String = SecretForms::new(&secrets)
            .redact(text)
            .chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect();
        SourceMessage::of(&line)
    }

    fn lock(&self) -> MutexGuard<'_, BTreeSet<String>> {
        self.values.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/run_secrets/tests.rs"]
mod tests;
