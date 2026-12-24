//! What `clyote check` asks a model server: does it answer, and does it list the stage's models.
//! Nothing is generated and no row is read. Only a `chat_completions` or `ollama` stage has a
//! server to ask; for another stage this says nothing.
//!
//! One sentence for each model goes to standard output, or one refusal to standard error.

use std::collections::BTreeSet;
use std::process::ExitCode;

use clyote_enrich::ModelErrorKind;
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::result::{Console, Process};

use crate::validate::{ValidateArgs, check};

/// Checks the documents offline, then the model server: exit code `0` when every model is listed or
/// the server has no list, `2` otherwise.
pub(crate) fn reach(args: &ValidateArgs) -> ExitCode {
    ExitCode::from(execute(args, &mut Process))
}

fn execute(args: &ValidateArgs, console: &mut dyn Console) -> u8 {
    let valid = match check(args) {
        Ok(valid) => valid,
        Err(failure) => {
            console.err_raw(&failure.stderr_text());
            return EXIT_NOT_STARTED;
        }
    };
    let block = &valid.block;
    if !block.model.provider.is_chat() {
        return EXIT_SUCCESS;
    }
    if let Some(diagnostic) = crate::models::unreadable_key(block) {
        console.err(&diagnostic.to_string());
        return EXIT_NOT_STARTED;
    }
    let address = block.model.endpoint.as_deref().unwrap_or_default();
    let Ok(mut server) = crate::models::chat_model(block) else {
        console.err(&format!(
            "No client can be built for the model server at {address}."
        ));
        return EXIT_NOT_STARTED;
    };
    let models: BTreeSet<&str> = block
        .outputs
        .iter()
        .flat_map(|output| &output.operations)
        .map(|operation| operation.model_name(&block.model))
        .collect();
    for model in models {
        match server.lists(model) {
            Ok(Some(true)) => console.out(&format!("`{model}` is on the server at {address}.")),
            Ok(None) => console.out(&format!(
                "The server at {address} answers, but lists no models, so `{model}` was not looked up."
            )),
            Ok(Some(false)) => {
                console.err(&format!(
                    "ENR-MODEL-NOT-FOUND: the model `{model}` is not on the server at {address}. With Ollama: `ollama pull {model}`. Otherwise check model.name and model.endpoint."
                ));
                return EXIT_NOT_STARTED;
            }
            Err(error) => {
                console.err(&match error.kind {
                    ModelErrorKind::Unreachable => format!(
                        "ENR-MODEL-UNREACHABLE: nothing answers at {address}. With Ollama: start it with `ollama serve` or open its app. Otherwise check model.endpoint."
                    ),
                    ModelErrorKind::Auth => format!(
                        "ENR-MODEL-AUTH-FAILED: the server at {address} refused the key (401 or 403). Check model.api_key_secret."
                    ),
                    ModelErrorKind::KeyUnreadable => format!(
                        "{}: model.api_key_secret ({}) could not be read, so nothing was sent to {address}.",
                        "CLY-SECRET-BACKEND-UNAVAILABLE",
                        block.model.api_key_secret.as_deref().unwrap_or_default()
                    ),
                    _ => format!(
                        "The server at {address} did not say which models it has. Run check again."
                    ),
                });
                return EXIT_NOT_STARTED;
            }
        }
    }
    EXIT_SUCCESS
}
