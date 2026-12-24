//! The secrets a command needs, looked at together and before anything is sent: each `env:`
//! reference with no value is named with its field. A command lists what it will read; a secret it
//! will not read is left out, so a command is never refused for one it does not need.
//!
//! Only `env:` references can be looked at without a request. A reference of a secret store is read,
//! and named when that fails, at the time it is needed.

use std::time::Duration;

use clyote_core::ValidationFailure;
use clyote_core::execution::ExecutionPlan;
use clyote_core::secrets::EnvSecrets;
use clyote_core::transform::{Tool, stages};
use serde_json::Value;

/// Long enough to look up one environment variable.
const LOOK_TIMEOUT: Duration = Duration::from_secs(1);

/// One secret reference of a Pipeline, and the words that say where the Pipeline names it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NamedSecret {
    pub place: String,
    pub reference: String,
}

fn named(place: impl Into<String>, reference: impl Into<String>) -> NamedSecret {
    NamedSecret {
        place: place.into(),
        reference: reference.into(),
    }
}

/// The reference a `secrets` entry holds: the text, or the `from` of a block that also says when
/// the secret expires.
fn reference_of(value: &Value) -> Option<&str> {
    value
        .as_str()
        .or_else(|| value.get("from").and_then(Value::as_str))
}

fn entries(block: Option<&Value>) -> impl Iterator<Item = (&String, &str)> {
    block
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .filter_map(|(key, value)| Some((key, reference_of(value)?)))
}

/// The secrets of the source of `plan`.
pub fn of_source(plan: &ExecutionPlan) -> Vec<NamedSecret> {
    plan.secret_references()
        .iter()
        .map(|(key, reference)| named(format!("`secrets.{key}` of the source"), &**reference))
        .collect()
}

/// [`of_source`], and the key `protect` hashes with: what reading records needs.
pub fn of_records(plan: &ExecutionPlan) -> Vec<NamedSecret> {
    let mut needed = of_source(plan);
    needed.extend(
        plan.protection()
            .unresolved_key()
            .map(|reference| named("`output.protect_key`", reference)),
    );
    needed
}

/// The secrets of a source side as the loader takes it: the `secrets` of `source`.
pub fn of_source_values(source: &Value) -> Vec<NamedSecret> {
    entries(source.get("secrets"))
        .map(|(key, reference)| named(format!("`secrets.{key}` of the source"), reference))
        .collect()
}

/// The secrets of the destination the Pipeline `document` writes to: those of `destination.secrets`,
/// and the credential of an Iceberg catalog.
pub fn of_destination(document: &Value) -> Vec<NamedSecret> {
    // A Pipeline with stages may keep its extraction under `extract`.
    let block = document
        .get("destination")
        .or_else(|| document.pointer("/extract/destination"));
    let Some(block) = block else {
        return Vec::new();
    };
    of_destination_block(block, "of the destination")
}

fn of_destination_block(block: &Value, owner: &str) -> Vec<NamedSecret> {
    let mut found: Vec<NamedSecret> = entries(block.get("secrets"))
        .map(|(key, reference)| named(format!("`secrets.{key}` {owner}"), reference))
        .collect();
    catalog_credentials(block.get("config"), owner, &mut found);
    found
}

fn catalog_credentials(value: Option<&Value>, owner: &str, found: &mut Vec<NamedSecret>) {
    for (key, value) in value.and_then(Value::as_object).into_iter().flatten() {
        match value.as_str() {
            Some(reference) if key == "credentials_ref" => {
                found.push(named(
                    format!("`catalog.credentials_ref` {owner}"),
                    reference,
                ));
            }
            _ => catalog_credentials(Some(value), owner, found),
        }
    }
}

/// The key of the model of the enrich stage `id`, when it calls one that takes a key.
pub fn of_model(document: &Value, id: &str) -> Vec<NamedSecret> {
    stages(document, Tool::Enrich)
        .into_iter()
        .filter(|stage| stage.id == id)
        .filter_map(|stage| stage.value.pointer("/model/api_key_secret")?.as_str())
        .map(|reference| named(format!("`enrich.{id}.model.api_key_secret`"), reference))
        .collect()
}

/// The secrets of the destination the stage `id` names for itself.
pub fn of_stage_destination(document: &Value, tool: Tool, id: &str) -> Vec<NamedSecret> {
    stages(document, tool)
        .into_iter()
        .filter(|stage| stage.id == id)
        .filter_map(|stage| stage.value.get("destination"))
        .flat_map(|block| of_destination_block(block, &format!("of the destination of stage {id}")))
        .collect()
}

/// The address of each target of `notify`.
pub fn of_notify(document: &Value) -> Vec<NamedSecret> {
    clyote_core::notify::targets(document)
        .into_iter()
        .enumerate()
        .map(|(index, target)| named(format!("`notify[{index}].url`"), target.url))
        .collect()
}

fn has_no_value(reference: &str) -> bool {
    EnvSecrets::handles(reference) && EnvSecrets.access(reference, LOOK_TIMEOUT).is_err()
}

/// The refusal of `code` that names every one of `needed` with no value, each once; `None` when
/// all of them have one.
pub fn missing(needed: &[NamedSecret], code: &'static str) -> Option<ValidationFailure> {
    let mut absent: Vec<&NamedSecret> = Vec::new();
    for secret in needed {
        if has_no_value(&secret.reference) && !absent.contains(&secret) {
            absent.push(secret);
        }
    }
    let references: Vec<&str> = absent
        .iter()
        .map(|secret| secret.reference.as_str())
        .collect();
    let next = clyote_core::secrets::dotenv::hint_for(&references);
    let said = match absent.as_slice() {
        [] => return None,
        [one] => format!(
            "{} reads {}, and that environment variable is not set or is empty. {next}",
            one.place, one.reference
        ),
        several => {
            let each = several
                .iter()
                .map(|secret| format!("{} reads {}", secret.place, secret.reference))
                .collect::<Vec<_>>()
                .join("; ");
            format!("{each}. Those environment variables are not set or are empty. {next}")
        }
    };
    let message = clyote_core::dynamic_message(
        said,
        "An environment variable that a secret reference names is not set or is empty.",
    );
    Some(ValidationFailure(vec![clyote_core::diagnostic(
        code, "pipeline", "", message,
    )]))
}

#[cfg(test)]
#[path = "../tests/unit/needed_secrets/tests.rs"]
mod tests;
