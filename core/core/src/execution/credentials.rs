//! What a refused request says about the credential it went with: the secrets of the source by
//! name and reference, never a value. The reader of a stream notes it, and whoever words the
//! failure adds it to the source's answer.

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};

use super::{ExecutionError, SourceHttpDiagnostic};
use crate::secrets::SecretRef;

/// The status of the last request a source refused, and what to say beside it.
static NOTE: Mutex<Option<(u16, String)>> = Mutex::new(None);

/// Note a 401 or 403 of a source that reads `references`; `no_auth` says its manifest sends no
/// credential.
pub(crate) fn refused(
    error: &ExecutionError,
    references: &BTreeMap<String, SecretRef>,
    no_auth: bool,
) {
    let status = error
        .source_http_diagnostic()
        .and_then(|diagnostic| diagnostic.status);
    let Some(status) = status.filter(|status| matches!(status, 401 | 403)) else {
        return;
    };
    if let Some(note) = words(status, references, no_auth) {
        *NOTE.lock().unwrap_or_else(PoisonError::into_inner) = Some((status, note));
    }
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
