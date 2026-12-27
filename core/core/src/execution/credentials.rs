//! What a refused request says about the credential it went with: the secrets of the source by
//! name and reference, never a value. The reader of a stream notes it, and whoever words the
//! failure adds it to the source's answer.

use std::collections::BTreeMap;
use std::sync::{Mutex, Once, PoisonError};

use chrono::{DateTime, Utc};
use serde_json::{Map, Value};

use super::request::header_value_ok;
use super::{ExecutionError, SourceHttpAction, SourceHttpDiagnostic};
use crate::secrets::SecretRef;

/// The status of the last request a source refused, and what to say beside it.
static NOTE: Mutex<Option<(u16, String)>> = Mutex::new(None);

/// The stream of the last request a source answered 401 or 403: the parent, when a parent was
/// refused.
static ASKED: Mutex<Option<String>> = Mutex::new(None);

/// How the line of a 403 starts that says the key may not read a stream.
pub const MAY_NOT_READ: &str = "The key is accepted but may not read";

/// How to sign in to the source, when its manifest has a way and the Pipeline chose none.
static SIGN_IN: Mutex<Option<String>> = Mutex::new(None);

/// How the line starts that says a source's limit of requests is used up.
pub const LIMIT_USED_UP: &str = "The limit of requests is used up";

/// The source is read without signing in; `how` names the choice that signs in, if it has one.
pub(crate) fn offers_sign_in(how: Option<String>) {
    *SIGN_IN.lock().unwrap_or_else(PoisonError::into_inner) = how;
}

/// Note an answer the source's rules read as its limit of requests being used up, and when it
/// takes requests again, if it says so.
pub(crate) fn limited(status: Option<u16>, until: Option<DateTime<Utc>>, now: DateTime<Utc>) {
    let Some(status) = status else {
        return;
    };
    let sign_in = SIGN_IN
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    let note = limit_words(until, now, sign_in.as_deref());
    *NOTE.lock().unwrap_or_else(PoisonError::into_inner) = Some((status, note));
}

/// The time is rounded up to the minute, so a run at that time is not early.
fn limit_words(until: Option<DateTime<Utc>>, now: DateTime<Utc>, sign_in: Option<&str>) -> String {
    let until = until.and_then(|at| {
        let seconds = at.timestamp() + i64::from(at.timestamp_subsec_nanos() > 0);
        DateTime::from_timestamp(seconds.checked_add(59)? / 60 * 60, 0)
    });
    let (until, when) = match until {
        Some(at) => {
            let day = if at.date_naive() == now.date_naive() {
                ""
            } else {
                "%Y-%m-%d "
            };
            let at = at.format(&format!("{day}%H:%M UTC")).to_string();
            (format!(" until {at}"), "then")
        }
        None => (String::new(), "later"),
    };
    let sign_in = sign_in.map_or_else(String::new, |how| format!(", or sign in: {how}"));
    format!("{LIMIT_USED_UP}{until}. Run again {when}{sign_in}.")
}

/// A source answered 401 or 403 to a request of `stream`.
pub(crate) fn answered_no(stream: &str) {
    *ASKED.lock().unwrap_or_else(PoisonError::into_inner) = Some(stream.to_owned());
}

/// Note a 401 or 403 of a source that reads `references`; `no_auth` says its manifest sends no
/// credential.
pub(crate) fn refused(
    error: &ExecutionError,
    references: &BTreeMap<String, SecretRef>,
    no_auth: bool,
) {
    let Some(diagnostic) = error.source_http_diagnostic() else {
        return;
    };
    // A used-up limit answers 403 too, and `limited` has said it: no key is wrong.
    let status = diagnostic
        .status
        .filter(|status| matches!(status, 401 | 403))
        .filter(|_| diagnostic.action != SourceHttpAction::RateLimited);
    let Some(status) = status else {
        return;
    };
    let asked = ASKED.lock().unwrap_or_else(PoisonError::into_inner).clone();
    // An earlier note of the same status is not about this refusal.
    *NOTE.lock().unwrap_or_else(PoisonError::into_inner) =
        note_of(status, references, no_auth, asked.as_deref()).map(|note| (status, note));
}

/// [`words`], after the line that names the stream of a 403 to a key.
fn note_of(
    status: u16,
    references: &BTreeMap<String, SecretRef>,
    no_auth: bool,
    asked: Option<&str>,
) -> Option<String> {
    let note = words(status, references, no_auth)?;
    match asked.filter(|_| status == 403 && !references.is_empty()) {
        Some(stream) => Some(format!(
            "{MAY_NOT_READ} `{stream}`: give it that right, or remove the stream.\n{note}"
        )),
        None => Some(note),
    }
}

/// Says which secrets of the source hold a character that a header cannot carry, when a request
/// was refused as unsafe: their names and references, never the character and never the value.
pub(crate) fn unsendable(
    error: &ExecutionError,
    references: &BTreeMap<String, SecretRef>,
    config: &Map<String, Value>,
) {
    if !matches!(error.primary_error(), ExecutionError::UnsafeRequest) {
        return;
    }
    if let Some(line) = unsendable_words(references, config) {
        // Every stream of the source is refused for the same key, and once is enough.
        static TOLD: Once = Once::new();
        TOLD.call_once(|| eprintln!("{line}"));
    }
}

fn unsendable_words(
    references: &BTreeMap<String, SecretRef>,
    config: &Map<String, Value>,
) -> Option<String> {
    let held: Vec<String> = references
        .iter()
        .filter(|(name, _)| {
            crate::secret_paths::lookup(config, name)
                .and_then(Value::as_str)
                .is_some_and(|value| !header_value_ok(value))
        })
        .map(|(name, reference)| format!("`{name}` ({reference})"))
        .collect();
    (!held.is_empty()).then(|| {
        format!(
            "The secret {} holds a character that a header cannot carry, so the request was not sent. Copy the key again as the API gave it: no line break, accent or symbol added.",
            held.join(", ")
        )
    })
}

fn words(status: u16, references: &BTreeMap<String, SecretRef>, no_auth: bool) -> Option<String> {
    if references.is_empty() {
        return no_auth.then(|| {
            format!(
                "This source has no key registered, and the API seems to ask for one (a {status} can have other reasons). To add it: `auth` in the manifest, then the secret under `secrets` of the source in the Pipeline."
            )
        });
    }
    let used: Vec<String> = references
        .iter()
        .map(|(name, reference)| format!("`{name}` ({reference})"))
        .collect();
    let mut note = format!("Secrets the source used: {}.", used.join(", "));
    if status == 401 {
        for (name, reference) in references {
            if let Some(date) = crate::secrets::expiry::past(reference) {
                note.push_str(&format!(
                    " `{name}` has `expires_on` {date}: the key has probably expired."
                ));
            }
        }
    }
    Some(note)
}

/// What to say beside `diagnostic`, the evidence of a source's refusal.
#[must_use]
pub fn credential_note(diagnostic: Option<&SourceHttpDiagnostic>) -> Option<String> {
    let status = diagnostic?.status?;
    NOTE.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .filter(|(noted, _)| *noted == status)
        .map(|(_, note)| note.clone())
}

#[cfg(test)]
#[path = "../../tests/unit/execution/credentials/tests.rs"]
mod tests;
