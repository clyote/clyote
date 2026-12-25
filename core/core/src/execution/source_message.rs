//! The `error_message` of a retry rule, as the error that ends a run shows it. It stays in memory:
//! no run record, log field or telemetry carries it. `run_secrets` makes one.
use super::SourceHttpDiagnostic;
use std::sync::Arc;

const MAX_CHARS: usize = 300;

/// A message ready to be shown. `Debug` does not print it, so an error that is logged whole
/// carries no text of a response. The text is behind one pointer: every diagnostic holds room for
/// it, and errors are passed by value.
#[derive(Clone, PartialEq, Eq)]
pub struct SourceMessage(Arc<String>);

impl SourceMessage {
    /// The start of `line`, whose secrets are masked already; `None` when nothing is left.
    pub(super) fn of(line: &str) -> Option<Self> {
        let short: String = line.trim().chars().take(MAX_CHARS).collect();
        (!short.is_empty()).then(|| Self(Arc::new(short)))
    }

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
