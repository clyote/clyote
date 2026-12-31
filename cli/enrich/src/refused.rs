//! What a person is told when a stage commits nothing because of what the model answered: the
//! registered code and one sentence that names the model and what to do. The words are Clyote's;
//! none of the server's text is in them.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};

use clyote_enrich::{ModelConfig, Provider, StopReason};

/// Said at the end of each sentence: what the failure left behind. It is of this run alone: one
/// before it can have committed the first tables of the same rows.
const KEPT: &str = "The run committed nothing: the tables stay as they were.";

/// The code of a row whose text the model's server cut to fit its context.
pub(crate) const CONTEXT_EXCEEDED: &str = "context_exceeded";

/// What to do about it.
pub(crate) const RAISE_CONTEXT: &str = "A text did not fit the model's context: raise it (OLLAMA_CONTEXT_LENGTH for the Ollama server, or num_ctx in a Modelfile) or send less text.";

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Failure {
    /// The registered code of the refusal.
    pub(crate) code: &'static str,
    pub(crate) message: String,
}

impl Failure {
    /// The failure of a stop that says no row can succeed; `None` for every other stop.
    pub(crate) fn of_stop(stop: &StopReason, model: &ModelConfig) -> Option<Self> {
        let chat = model.provider.is_chat();
        let ollama = model.provider == Provider::Ollama;
        let (code, said) = match stop {
            StopReason::Unreachable => return Some(Self::unreachable(model)),
            StopReason::ModelNotFound(model) => (
                "ENR-MODEL-NOT-FOUND",
                if ollama {
                    format!(
                        "The model `{model}` is not on the server (404). Run `ollama pull {model}`, or fix model.name."
                    )
                } else if chat {
                    format!(
                        "The model `{model}` is not on the server (404). With Ollama: `ollama pull {model}`. Otherwise check model.name and model.endpoint."
                    )
                } else {
                    format!(
                        "The model `{model}` was not found (404). Check model.name, model.project and model.location."
                    )
                },
            ),
            StopReason::RequestRejected(model) => (
                "ENR-MODEL-REQUEST-REFUSED",
                format!(
                    "The server refuses every request to the model `{model}` (400): the model or a field of the request is not accepted. Use a chat model that takes a JSON schema."
                ),
            ),
            StopReason::Auth => (
                "ENR-MODEL-AUTH-FAILED",
                if chat {
                    "The server refused the key (401 or 403). Check model.api_key_secret and what the key may use.".to_owned()
                } else {
                    "The model refused the credentials (401 or 403). Grant the caller the Vertex AI user role in the project.".to_owned()
                },
            ),
            StopReason::KeyUnreadable => {
                let reference = model.api_key_secret.as_deref().unwrap_or_default();
                let next = if reference.starts_with("env:") {
                    clyote_core::secrets::dotenv::hint(reference)
                } else {
                    "Check the reference, and that this machine may read it.".to_owned()
                };
                (
                    "CLY-SECRET-BACKEND-UNAVAILABLE",
                    format!(
                        "The key of the model endpoint, model.api_key_secret ({reference}), could not be read, so nothing was sent to the model. {next}"
                    ),
                )
            }
            _ => return None,
        };
        Some(Self {
            code,
            message: format!("{said} {KEPT}"),
        })
    }

    /// The run's time limit ran out while the stage was asking the model.
    pub(crate) fn out_of_time(stage: &str) -> Self {
        let key = format!("enrich.{stage}.limits.deadline_seconds");
        Self {
            code: "CLY-EXECUTION-DEADLINE",
            message: format!(
                "The run's time limit ran out before the stage finished. {KEPT} The answers received are kept in the result cache, so the next run asks only for the rest: run again, or raise {key}."
            ),
        }
    }

    /// The stage's time limit is at or under what a run holds back to end.
    pub(crate) fn time_limit_too_short(stage: &str, why: &str) -> Self {
        Self {
            code: "ENR-FIELD-INVALID",
            message: format!(
                "enrich.{stage}.limits.deadline_seconds is {why} The run made no call. {KEPT}"
            ),
        }
    }

    /// Nothing listens at the model's address. Only a chat-completions client says so.
    pub(crate) fn unreachable(model: &ModelConfig) -> Self {
        let address = model.endpoint.as_deref().unwrap_or_default();
        let start = if model.provider == Provider::Ollama {
            "Start Ollama with `ollama serve` or open its app."
        } else {
            "With Ollama: start it with `ollama serve` or open its app. Otherwise check model.endpoint."
        };
        let private = if model.allow_private_http {
            " With allow_private_http, every address of the host must be private."
        } else {
            ""
        };
        Self {
            code: "ENR-MODEL-UNREACHABLE",
            message: format!(
                "Nothing answers at {address}: the connection failed. {start}{private} {KEPT}"
            ),
        }
    }

    /// Every row of `table` that was asked failed. `codes` are the codes its rows hold, and
    /// `messages` what their errors say.
    pub(crate) fn of_rows(
        table: &str,
        rows: u64,
        codes: &BTreeSet<String>,
        messages: &BTreeSet<String>,
    ) -> Self {
        let advice = if codes.contains(CONTEXT_EXCEEDED) {
            RAISE_CONTEXT
        } else {
            "Fix the cause, then run again."
        };
        let codes: Vec<&str> = codes.iter().map(String::as_str).collect();
        let said = messages
            .iter()
            .map(|message| format!(" In a failed row, {message}."))
            .collect::<Vec<_>>()
            .concat();
        Self {
            code: "ENR-ROWS-ALL-FAILED",
            message: format!(
                "No row of `{table}` was answered: {rows} row(s) failed ({}).{said} {KEPT} {advice}",
                codes.join(", ")
            ),
        }
    }
}

/// Where a stage reports its failure, for the command to print.
#[derive(Clone, Debug, Default)]
pub(crate) struct SharedFailure(Arc<Mutex<Option<Failure>>>);

impl SharedFailure {
    pub(crate) fn set(&self, failure: Failure) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert(failure);
    }

    pub(crate) fn get(&self) -> Option<Failure> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}
