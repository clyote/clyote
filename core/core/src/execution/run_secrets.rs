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

/// Whether a header of this name carries a credential.
fn authenticates(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    [
        "auth",
        "cookie",
        "token",
        "secret",
        "key",
        "session",
        "signature",
        "password",
        "credential",
    ]
    .iter()
    .any(|word| name.contains(word))
}

/// What the headers of authentication of `request` hold: such a value may be made of secrets
/// (`Basic`, a signature, a session), and an answer may echo it. A header is one by its name, or
/// because it holds a secret of the run.
fn echoed(request: &HttpRequest, known: &SecretForms) -> Vec<String> {
    let mut echoed = Vec::new();
    for (name, value) in &request.headers {
        let standard = name.eq_ignore_ascii_case("authorization");
        // A short value under another name is a marker or a version, and would mask ordinary
        // words.
        let named = authenticates(name) && value.len() >= MIN_SECRET_BYTES;
        if !(standard || named || known.redact(value) != *value) {
            continue;
        }
        echoed.push(value.clone());
        if let Some((_, credential)) = value.split_once(' ') {
            echoed.push(credential.to_owned());
            echoed.push(credential.trim_end_matches('=').to_owned());
        }
        // The values of a cookie, one by one.
        for part in value.split(';') {
            if let Some((_, one)) = part.split_once('=')
                && one.len() >= MIN_SECRET_BYTES
            {
                echoed.push(one.to_owned());
            }
        }
    }
    echoed
}

/// The message a JSON error body carries, under the names APIs give it. A body of another shape
/// is never quoted: nothing says it is a message, and it can hold anything. Nor is one unbroken
/// run of characters: it is a code or a value, and a value can be a secret.
fn said_by(body: &[u8]) -> Option<String> {
    const NAMES: [&str; 6] = [
        "/error/message",
        "/message",
        "/error_description",
        "/errors/0/message",
        "/detail",
        "/error",
    ];
    let value = serde_json::from_slice::<Value>(body).ok()?;
    NAMES
        .iter()
        .filter_map(|name| value.pointer(name)?.as_str())
        .find(|said| said.trim().contains(char::is_whitespace))
        .map(str::to_owned)
}

/// The secrets a run has read or been handed, to take out of a message.
#[derive(Default)]
pub(super) struct RunSecrets {
    values: Mutex<BTreeSet<String>>,
    /// The run protects a field: a response may hold a value of it, which no mask finds.
    protects: AtomicBool,
    /// A secret holds a JSON field too short to mask: no message that reads a response is shown.
    unmaskable: AtomicBool,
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
            // Masked, a text this short would take words out of any message; shown, it may be
            // the secret itself.
            Value::String(text) if !text.is_empty() => {
                self.unmaskable.store(true, Ordering::Relaxed);
            }
            Value::Number(_) => self.unmaskable.store(true, Ordering::Relaxed),
            Value::Array(items) => items.iter().for_each(|item| self.hide_fields(item)),
            Value::Object(map) => map.values().for_each(|item| self.hide_fields(item)),
            _ => {}
        }
    }

    /// Whether a response may be quoted: not when the run protects a field, or holds a secret
    /// that cannot be masked.
    fn quotes(&self) -> bool {
        !(self.protects.load(Ordering::Relaxed) || self.unmaskable.load(Ordering::Relaxed))
    }

    /// The message of `rule` over the `response` to `request`, or `None` when the rule has none,
    /// it does not render, or it reads the response of a run that may not quote one.
    pub(super) fn message(
        &self,
        rule: &Rule,
        response: &HttpResponse,
        request: &HttpRequest,
    ) -> Option<SourceMessage> {
        if !self.quotes() && rule.message_quotes_response() {
            return None;
        }
        let rendered = rule.message_for(response)?;
        self.masked(&rendered, Some(request))
    }

    /// What the source itself said when it refused `request`, for a rule that has no message of
    /// its own: the message of a JSON answer, at most [`ANSWER_CHARS`] characters. `None` for
    /// any other answer and in a run that may not quote one.
    pub(super) fn answer(
        &self,
        response: &HttpResponse,
        request: &HttpRequest,
    ) -> Option<SourceMessage> {
        if !self.quotes() {
            return None;
        }
        let said = said_by(&response.body)?;
        let masked = self.masked(&said, Some(request))?;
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
        self.masked(text, None)
    }

    /// The address of a page, with the secrets of the run masked. `None` in a run that may not
    /// quote a response: a value that no mask finds, a short field of a secret or a protected
    /// field, may be part of the address.
    pub(super) fn address(&self, url: &str) -> Option<SourceMessage> {
        if !self.quotes() {
            return None;
        }
        self.masked(url, None)
    }

    /// `text` on one line and short, with the secrets of the run masked, and what the
    /// authentication of `request` sent.
    fn masked(&self, text: &str, request: Option<&HttpRequest>) -> Option<SourceMessage> {
        let mut secrets: Vec<String> = self.lock().iter().cloned().collect();
        if let Some(request) = request {
            let echoed = echoed(request, &SecretForms::new(&secrets));
            secrets.extend(echoed);
        }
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
