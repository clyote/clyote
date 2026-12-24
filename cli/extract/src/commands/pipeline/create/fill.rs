//! The values nobody gave on the command line: the question at a terminal, the reference written
//! for a required secret, and the lines that say what is left to set.
use super::super::interactive::{Prompter, ask_with_attempts};
use super::{Block, Done, Problem, check_block, choices, plain, typed};
use crate::commands::values::{Role, ValueDescription};
use clyote_core::execution::valid_secret_reference;
use clyote_core::secrets::expiry;
use serde_json::{Map, Value, json};
use std::path::Path;

/// One reference `create pipeline` wrote for the person to give a value.
pub(super) struct ToFill {
    pub(super) role: Role,
    /// The secret's name in the manifest.
    pub(super) name: String,
    /// `env:VARIABLE`.
    pub(super) reference: String,
}

impl ToFill {
    pub(super) fn variable(&self) -> &str {
        self.reference.trim_start_matches("env:")
    }
}

/// What a destination suggests for a value it cannot do without.
pub(super) fn suggestion(role: Role, value: &ValueDescription) -> Option<&Value> {
    value
        .suggestion
        .as_ref()
        .filter(|_| role == Role::Destination && value.required && !value.secret)
}

/// The reference written for a required secret nobody gave: a variable named after the manifest
/// and the field, `env:STRIPE_API_KEY`.
fn reference_to_fill(manifest_id: &str, value: &ValueDescription) -> Value {
    let variable: String = format!("{manifest_id}_{}", value.name)
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_uppercase()
            } else {
                '_'
            }
        })
        .collect();
    json!(format!("env:{variable}"))
}

/// What an empty answer takes: the reference of a secret that is `missing`, or what the
/// destination suggests.
pub(super) fn fallback(
    role: Role,
    manifest_id: &str,
    value: &ValueDescription,
    missing: &[ValueDescription],
) -> Option<Value> {
    if value.secret {
        missing
            .iter()
            .any(|lacking| lacking.name == value.name)
            .then(|| reference_to_fill(manifest_id, value))
    } else {
        suggestion(role, value).cloned()
    }
}

/// The secret a type cannot run without and its schema cannot mark as required, because another
/// value decides it: how the user logs in.
fn needed_by_type(role: Role, kind: &str, block: &Block) -> Option<&'static str> {
    let user_without_token =
        |token: &str| block.config.contains_key("username") && !block.secrets.contains_key(token);
    match (role, kind) {
        (Role::Source, "postgres")
            if block.config.get("auth").and_then(Value::as_str) != Some("gcp_iam") =>
        {
            Some("password")
        }
        (Role::Source, "mysql") => Some("password"),
        (Role::Source, "mssql") if user_without_token("access_token") => Some("password"),
        (Role::Destination, "mssql") if user_without_token("access_token_secret") => {
            Some("password_secret")
        }
        _ => None,
    }
}

/// Write the reference of every required secret `block` still lacks, so that the files are
/// complete and the commands that need a value name its variable.
pub(super) fn fill_secrets(
    role: Role,
    manifest_id: &str,
    kind: &str,
    schema: &Value,
    descriptions: &[ValueDescription],
    block: &mut Block,
    to_fill: &mut Vec<ToFill>,
) {
    let (_, missing) = check_block(role, manifest_id, schema, descriptions, block);
    let by_type = needed_by_type(role, kind, block)
        .filter(|name| !block.secrets.contains_key(*name))
        .and_then(|name| {
            descriptions
                .iter()
                .find(|value| value.secret && value.name == name)
        })
        // A schema that does require it has it among the missing ones already.
        .filter(|value| !missing.iter().any(|lacking| lacking.name == value.name));
    for value in missing.iter().filter(|value| value.secret).chain(by_type) {
        put_answer(
            role,
            manifest_id,
            value,
            reference_to_fill(manifest_id, value),
            block,
            to_fill,
        );
    }
}

/// Take `given` for `value`, and note a reference that is the one to fill.
pub(super) fn put_answer(
    role: Role,
    manifest_id: &str,
    value: &ValueDescription,
    given: Value,
    block: &mut Block,
    to_fill: &mut Vec<ToFill>,
) {
    if value.secret && given == reference_to_fill(manifest_id, value) {
        to_fill.push(ToFill {
            role,
            name: value.name.clone(),
            reference: plain(&given),
        });
    }
    block.put(value, given);
}

/// Ask for one value; a secret is asked as a reference. An empty answer takes `fallback`.
pub(super) fn ask_value(
    prompter: &mut dyn Prompter,
    role: Role,
    value: &ValueDescription,
    fallback: Option<&Value>,
) -> Result<Option<Value>, String> {
    let choices = choices(value);
    let what = if value.secret {
        "reference to the secret (env:NAME or projects/P/secrets/S/versions/V)"
    } else {
        choices.as_deref().unwrap_or(&value.kind)
    };
    let need = if value.required {
        "required"
    } else {
        "optional, empty skips"
    };
    let title = value
        .title
        .as_ref()
        .map_or_else(String::new, |title| format!(", {title}"));
    let shown = fallback.map_or_else(String::new, |found| format!(" [{}]", plain(found)));
    let question = format!(
        "{} {}{title} ({what}; {need}){shown}:",
        role.as_str(),
        value.name
    );
    let eof = format!(
        "input ended before {} was answered; give {}",
        value.name, value.flag
    );
    ask_with_attempts(prompter, &question, &eof, |answer| {
        if answer.is_empty() {
            return match fallback {
                Some(found) => Ok(Some(found.clone())),
                None if value.required => Err(format!("{} is required", value.name)),
                None => Ok(None),
            };
        }
        if value.secret {
            return if valid_secret_reference(answer) {
                Ok(Some(Value::String(answer.to_owned())))
            } else {
                Err("a secret is a reference, never the secret itself".to_owned())
            };
        }
        let given =
            typed(&value.kind, answer).map_err(|expected| format!("expected {expected}"))?;
        match value.rules.get("enum").and_then(Value::as_array) {
            Some(allowed) if !allowed.contains(&given) => Err(format!("expected {what}")),
            _ => Ok(Some(given)),
        }
    })
}

/// Read the `--*-secret-expires` flags of one block.
pub(super) fn read_expiries(
    role: Role,
    given: &[String],
    block: &mut Block,
    problems: &mut Vec<Problem>,
) {
    for text in given {
        let read = text
            .split_once('=')
            .filter(|(name, day)| !name.is_empty() && expiry::date(day).is_some());
        let repeated = match read {
            Some((name, day)) => block
                .expires
                .insert(name.to_owned(), day.to_owned())
                .is_some(),
            None => false,
        };
        if read.is_none() || repeated {
            problems.push(expiry_problem(
                role,
                format!(
                    "{}-expires expects NAME=YYYY-MM-DD, once for each name.",
                    role.secret_flag()
                ),
            ));
        }
    }
}

/// An expiry whose name no secret of the block has.
pub(super) fn unmatched_expiries(role: Role, block: &Block) -> Vec<Problem> {
    block
        .expires
        .keys()
        .filter(|name| !block.secrets.contains_key(*name))
        .map(|name| {
            expiry_problem(
                role,
                format!(
                    "{}-expires names {name}, and no secret of that name is given or required.",
                    role.secret_flag()
                ),
            )
        })
        .collect()
}

fn expiry_problem(role: Role, message: String) -> Problem {
    Problem::new(
        "CLY-VALUE-INVALID",
        "pipeline",
        format!("/extract/{}/secrets", role.as_str()),
        message,
    )
}

/// The `secrets` of a block as the file writes them: one line each, or a block of `from` and
/// `expires_on` for a secret with a date.
pub(super) fn written_secrets(block: &Block) -> Map<String, Value> {
    block
        .secrets
        .iter()
        .map(|(name, reference)| {
            let written = match block.expires.get(name) {
                Some(day) => json!({"from": reference, "expires_on": day}),
                None => reference.clone(),
            };
            (name.clone(), written)
        })
        .collect()
}

/// What a person still has to set, and where: the last lines of the answer.
pub(super) fn to_fill_lines(done: &Done) -> String {
    if done.to_fill.is_empty() {
        return String::new();
    }
    let file = if done.dir == Path::new(".") {
        "`.env`".to_owned()
    } else {
        format!("`.env` in {}", done.dir.display())
    };
    let connector = done.destination.as_deref().unwrap_or_default();
    let place = if clyote_core::secrets::dotenv::withheld_for(connector) {
        format!("{file} is read only with --dotenv here, as the run's state is not on this machine")
    } else {
        format!("or as NAME=value lines of {file}")
    };
    let values: String = done
        .to_fill
        .iter()
        .map(|value| {
            format!(
                "  {}  ({} {})\n",
                value.variable(),
                value.role.as_str(),
                value.name
            )
        })
        .collect();
    format!("\nSet before running, as environment variables ({place}):\n{values}")
}
