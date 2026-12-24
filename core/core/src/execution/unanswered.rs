//! Where a request that got no answer went, so that a failure can name the host. A host is no
//! secret. Only the host and a port the URL wrote are kept: never a path, a query, or a user and
//! password.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};

use super::SourceHttpDiagnostic;

/// What to do about a host that does not answer, in place of the action of the code the run
/// stopped with: a longer wait budget does not make a wrong name or a closed port answer.
pub const UNANSWERED_ACTION: &str =
    "Check that the host name is right and reachable from this machine, then run again.";

/// The sentence about the last request that got no answer.
static NOTE: Mutex<Option<String>> = Mutex::new(None);
/// Whether the first retry of a request that got no answer is said as it happens.
static SAY: AtomicBool = AtomicBool::new(false);

fn sentence(url: &url::Url, why: &str) -> Option<String> {
    let host: String = url.host_str()?.chars().take(253).collect();
    let at = url
        .port()
        .map_or_else(|| host.clone(), |port| format!("{host}:{port}"));
    Some(format!("Nothing answers at {at}: {why}."))
}

/// Note a request to `url` that got no answer. `why` is a closed phrase of the transport, never
/// the text of a client or of a server.
pub fn note_unanswered(url: &url::Url, why: &'static str) {
    if let Some(sentence) = sentence(url, why) {
        *NOTE.lock().unwrap_or_else(PoisonError::into_inner) = Some(sentence);
    }
}

/// The host and the failure of the last request that got no answer, for a caller that knows its
/// failure is that one.
#[must_use]
pub fn last_unanswered() -> Option<String> {
    NOTE.lock().unwrap_or_else(PoisonError::into_inner).clone()
}

/// [`last_unanswered`] beside the evidence of a failure: nothing when an answer arrived.
#[must_use]
pub fn unanswered_note(diagnostic: Option<&SourceHttpDiagnostic>) -> Option<String> {
    if diagnostic?.status.is_some() {
        return None;
    }
    last_unanswered()
}

/// `text`, a failure with the action of `code` under it, with [`UNANSWERED_ACTION`] in its place.
#[must_use]
pub fn unanswered_action_in(text: String, code: &str) -> String {
    match crate::diagnostic_registry::hint(code) {
        Some(action) => text.replace(
            &format!("Action: {action}"),
            &format!("Action: {UNANSWERED_ACTION}"),
        ),
        None => text,
    }
}

/// Say the first retry of a request that got no answer, for a person who waits at a terminal.
pub fn say_unanswered_retries(say: bool) {
    SAY.store(say, Ordering::Relaxed);
}

/// Called before the wait of retry number `attempt` of a request.
pub(in crate::execution) fn before_retry(
    diagnostic: Option<&SourceHttpDiagnostic>,
    attempt: usize,
) {
    if attempt == 1
        && SAY.load(Ordering::Relaxed)
        && let Some(note) = unanswered_note(diagnostic)
    {
        eprintln!("{note} Trying again.");
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/unanswered/tests.rs"]
mod tests;
