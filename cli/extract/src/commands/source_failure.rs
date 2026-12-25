//! Preserve runtime causes until a source operation reaches its output boundary.
use clyote_core::execution::{ExecutionError, SourceHttpDiagnostic};

#[derive(Debug)]
pub(crate) enum SourceOperationError {
    Preflight(String),
    Validation(clyote_core::ValidationFailure),
    Runtime(ExecutionError),
}

impl SourceOperationError {
    pub(crate) fn http_error(&self) -> Option<&SourceHttpDiagnostic> {
        match self {
            Self::Runtime(error) => error.source_http_diagnostic(),
            Self::Preflight(_) => None,
            Self::Validation(failure) => failure.source_http_diagnostic(),
        }
    }

    pub(crate) fn code(&self) -> String {
        match self {
            Self::Runtime(error) => error.code().to_owned(),
            _ => {
                // The text is `CODE`, or `CODE: detail` when a cause carries context. The colon
                // separates the two and is not part of the code.
                let text = self.to_string();
                text.split_whitespace()
                    .next()
                    .map(|first| first.trim_end_matches(':'))
                    .filter(|code| !code.is_empty())
                    .unwrap_or("CLY-EXECUTION-UNKNOWN")
                    .to_owned()
            }
        }
    }

    /// The failure as a text error on standard error: its text, the registry action of its code
    /// under it, and the line that names `clyote explain`. The JSON forms do not carry these lines.
    pub(crate) fn stderr_text(&self) -> String {
        match self {
            Self::Validation(failure) => failure.stderr_text(),
            _ => {
                let code = self.code();
                let mut said = self.to_string();
                if let Some(note) = clyote_core::execution::source_message_note(self.http_error()) {
                    said = format!("{said}\n{note}");
                }
                let text = clyote_core::diagnostic_stderr_text([(code.as_str(), said)]);
                match self.unanswered() {
                    Some(_) => clyote_core::execution::unanswered_action_in(text, &code),
                    None => text,
                }
            }
        }
    }

    /// The host that gave no answer and why, when that is the failure.
    fn unanswered(&self) -> Option<String> {
        clyote_core::execution::unanswered_note(self.http_error())
    }

    pub(crate) fn json(&self, message_key: &str) -> serde_json::Value {
        let mut value = serde_json::json!({message_key: self.to_string()});
        if let Some(diagnostic) = self.http_error() {
            add_http_error(&mut value, diagnostic);
        }
        value
    }

    pub(crate) fn structured_json(&self) -> serde_json::Value {
        let mut value = serde_json::json!({
            "code": self.code(),
            "message": self.to_string(),
        });
        if let Some(diagnostic) = self.http_error() {
            add_http_error(&mut value, diagnostic);
        }
        let mut value = clyote_core::diagnostic_registry::with_hint(value);
        if self.unanswered().is_some() {
            value["hint"] = serde_json::json!(clyote_core::execution::UNANSWERED_ACTION);
        }
        value
    }
}

/// `http_error`, and beside it the message of the retry rule that matched, when it has one.
fn add_http_error(value: &mut serde_json::Value, diagnostic: &SourceHttpDiagnostic) {
    value["http_error"] = serde_json::json!(diagnostic);
    if let Some(message) = &diagnostic.source_message {
        value["source_message"] = serde_json::json!(message.as_str());
    }
}

impl From<String> for SourceOperationError {
    fn from(message: String) -> Self {
        Self::Preflight(message)
    }
}

impl From<&str> for SourceOperationError {
    fn from(message: &str) -> Self {
        Self::Preflight(message.to_owned())
    }
}

impl From<ExecutionError> for SourceOperationError {
    fn from(error: ExecutionError) -> Self {
        Self::Runtime(error)
    }
}

impl From<clyote_core::ValidationFailure> for SourceOperationError {
    fn from(failure: clyote_core::ValidationFailure) -> Self {
        Self::Validation(failure)
    }
}

impl std::fmt::Display for SourceOperationError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Preflight(message) => formatter.write_str(message),
            Self::Runtime(error) => error.fmt(formatter),
            Self::Validation(failure) => failure.fmt(formatter),
        }?;
        if let Some(note) = self.unanswered() {
            write!(formatter, "\n{note}")?;
        }
        // Which secrets a refused request went with.
        match clyote_core::execution::credential_note(self.http_error()) {
            Some(note) => write!(formatter, "\n{note}"),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commands/source_failure/tests.rs"]
mod tests;
