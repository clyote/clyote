//! The values of one block, from the `--*-value` and `--*-secret` flags: typed, checked against
//! the manifest's `config_schema`, and said when one is still missing.
use super::reading::with_schema_defaults;
use super::{Problem, refused};
use crate::commands::source;
use crate::commands::values::{Role, ValueDescription, values_of};
use clyote_core::ValueRole;
use serde_json::{Map, Value};
use std::collections::BTreeMap;

/// The values one block holds: non-secret values by name, secrets as references by name.
#[derive(Default)]
pub(super) struct Block {
    pub(super) config: Map<String, Value>,
    pub(super) secrets: Map<String, Value>,
    /// The day each of those secrets that has one expires, by name.
    pub(super) expires: BTreeMap<String, String>,
}

impl Block {
    pub(super) fn holds(&self, value: &ValueDescription) -> bool {
        if value.secret {
            return self.secrets.contains_key(&value.name);
        }
        let mut node = Some(&self.config);
        let mut parts = value.name.split('.').peekable();
        while let Some(part) = parts.next() {
            match node.and_then(|map| map.get(part)) {
                Some(next) if parts.peek().is_none() => return !next.is_null(),
                Some(Value::Object(map)) => node = Some(map),
                _ => return false,
            }
        }
        false
    }

    pub(super) fn put(&mut self, value: &ValueDescription, given: Value) {
        if value.secret {
            self.secrets.insert(value.name.clone(), given);
        } else {
            insert_dotted(&mut self.config, &value.name, given).ok();
        }
    }
}

/// Put `value` at a dotted name, making the nested objects; `Err` when a parent holds a plain value.
pub(super) fn insert_dotted(
    map: &mut Map<String, Value>,
    name: &str,
    value: Value,
) -> Result<(), ()> {
    match name.split_once('.') {
        None => {
            if map.contains_key(name) {
                return Err(());
            }
            map.insert(name.to_owned(), value);
            Ok(())
        }
        Some((head, rest)) => match map
            .entry(head.to_owned())
            .or_insert_with(|| Value::Object(Map::new()))
        {
            Value::Object(inner) => insert_dotted(inner, rest, value),
            _ => Err(()),
        },
    }
}

/// The text of a flag as the schema's `type` says; numbers and booleans keep their type. A space
/// around a number is not part of it.
pub(super) fn typed(kind: &str, text: &str) -> Result<Value, String> {
    let number = text.trim();
    match kind {
        "string" => Ok(Value::String(text.to_owned())),
        "integer" => number
            .parse::<i64>()
            .map(Value::from)
            .map_err(|_| "an integer".to_owned()),
        "number" => number
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map(Value::Number)
            .ok_or_else(|| "a number".to_owned()),
        "boolean" => match text {
            "true" => Ok(Value::Bool(true)),
            "false" => Ok(Value::Bool(false)),
            _ => Err("true or false".to_owned()),
        },
        "array" | "object" => serde_json::from_str::<Value>(text)
            .ok()
            .filter(|parsed| {
                if kind == "array" {
                    parsed.is_array()
                } else {
                    parsed.is_object()
                }
            })
            .ok_or_else(|| format!("a JSON {kind}")),
        // A property the schema does not describe keeps a number or boolean only when it reads back unchanged.
        _ => Ok(match serde_json::from_str::<Value>(number) {
            Ok(parsed @ Value::Number(_)) if *number == *parsed.to_string() => parsed,
            Ok(parsed @ Value::Bool(_)) if *text == *parsed.to_string() => parsed,
            _ => Value::String(text.to_owned()),
        }),
    }
}

/// Read the `--*-value` and `--*-secret` flags of one block, as the manifest's schema types them.
pub(super) fn read_flags(
    role: Role,
    manifest_id: &str,
    descriptions: &[ValueDescription],
    values: &[String],
    secrets: &[String],
    problems: &mut Vec<Problem>,
) -> Block {
    let mut block = Block::default();
    let role_name = role.as_str();
    for (flag, texts, secret_flag) in [
        (role.value_flag(), values, false),
        (role.secret_flag(), secrets, true),
    ] {
        for text in texts {
            let Some((name, given)) = text.split_once('=').filter(|(name, _)| !name.is_empty())
            else {
                problems.push(Problem::new(
                    "CLY-VALUE-INVALID",
                    "pipeline",
                    format!("/extract/{role_name}"),
                    format!("{flag} expects NAME=VALUE, and the text given has no name before an equals sign."),
                ));
                continue;
            };
            let known = descriptions.iter().find(|value| value.name == name);
            let pointer = format!(
                "/extract/{role_name}/{}/{}",
                if secret_flag { "secrets" } else { "config" },
                name.replace('.', "/")
            );
            if secret_flag {
                if block.secrets.contains_key(name) {
                    problems.push(Problem::new(
                        "CLY-VALUE-INVALID",
                        "pipeline",
                        pointer,
                        format!("{name} was given twice with {flag}."),
                    ));
                } else {
                    block
                        .secrets
                        .insert(name.to_owned(), Value::String(given.to_owned()));
                }
                continue;
            }
            if known.is_some_and(|value| value.secret) {
                // Neither the text given nor a value of the same name goes anywhere.
                problems.push(Problem::new(
                    "CLY-INLINE-SECRET",
                    "pipeline",
                    pointer,
                    format!(
                        "{name} is a secret in the manifest {manifest_id}: give it as a reference with {} {name}=REFERENCE, never as a value.",
                        role.secret_flag()
                    ),
                ));
                continue;
            }
            let kind = known.map_or("", |value| value.kind.as_str());
            match typed(kind, given) {
                Ok(parsed) => {
                    if insert_dotted(&mut block.config, name, parsed).is_err() {
                        problems.push(Problem::new(
                            "CLY-VALUE-INVALID",
                            "pipeline",
                            pointer,
                            format!("{name} was given twice, or a value that holds other values was also given as a plain value."),
                        ));
                    }
                }
                Err(expected) => problems.push(Problem::new(
                    "CLY-VALUE-INVALID",
                    "pipeline",
                    pointer,
                    format!("{name} expects {expected}; the manifest {manifest_id} declares type {kind}."),
                )),
            }
        }
    }
    block
}

/// The refusals of the manifest's schema for one block, and the values it still asks for.
pub(super) fn check_block(
    role: Role,
    manifest_id: &str,
    schema: &Value,
    descriptions: &[ValueDescription],
    block: &Block,
) -> (Vec<Problem>, Vec<ValueDescription>) {
    let role_of = match role {
        Role::Source => ValueRole::Source,
        Role::Destination => ValueRole::Destination,
    };
    let mut problems = Vec::new();
    let mut missing = Vec::new();
    for diagnostic in
        clyote_core::check_values(manifest_id, schema, role_of, &block.config, &block.secrets)
    {
        // The check names the block itself; the author writes it under `extract`.
        let mut problem = Problem::of(&diagnostic);
        problem.path = format!("/extract{}", problem.path);
        match diagnostic.code {
            "CLY-VALUE-REQUIRED" => {
                if let Some(value) = descriptions.iter().find(|value| value.path == problem.path) {
                    missing.push(value.clone());
                } else {
                    problems.push(problem);
                }
            }
            // The flags never put a secret under `config`: the refusal was given above.
            "CLY-INLINE-SECRET" => {}
            _ => problems.push(problem),
        }
    }
    (problems, missing)
}

pub(super) fn missing_problem(manifest_id: &str, value: &ValueDescription) -> Problem {
    let allowed = choices(value).map_or_else(String::new, |found| format!(", one of {found}"));
    let mut problem = Problem::new(
        "CLY-VALUE-REQUIRED",
        "pipeline",
        value.path.clone(),
        format!(
            "{} is required by the manifest {manifest_id}: give {}{allowed}.",
            value.name, value.flag
        ),
    );
    problem.value = Some(value.to_json());
    problem
}

/// The values `enum` allows, as one says them: `a, b or c`.
pub(super) fn choices(value: &ValueDescription) -> Option<String> {
    let allowed: Vec<String> = value
        .rules
        .get("enum")?
        .as_array()?
        .iter()
        .map(plain)
        .collect();
    match allowed.split_last() {
        Some((last, [])) => Some(last.clone()),
        Some((last, rest)) => Some(format!("{} or {last}", rest.join(", "))),
        None => None,
    }
}

/// A value without the quotes of a string.
pub(super) fn plain(value: &Value) -> String {
    value
        .as_str()
        .map_or_else(|| value.to_string(), str::to_owned)
}

/// The `config` and `secrets` of a source block.
pub(crate) type SourceValues = (Map<String, Value>, Map<String, Value>);

/// The `config` and `secrets` a manifest alone is read with, from `--source-value` and
/// `--source-secret`: checked against its schema as a Pipeline's would be.
pub(crate) fn source_values_of_flags(
    manifest_id: &str,
    document: &Value,
    values: &[String],
    secrets: &[String],
) -> Result<SourceValues, Vec<Problem>> {
    let (given, lacking) = source_flags(manifest_id, document, values, secrets)?;
    if lacking.is_empty() {
        Ok(given)
    } else {
        Err(lacking
            .iter()
            .map(|value| missing_problem(manifest_id, value))
            .collect())
    }
}

/// What the flags give of a manifest's source values, and the values it still asks for. `Err` says
/// what is wrong with what was given, and then also names what is missing.
pub(crate) fn source_flags(
    manifest_id: &str,
    document: &Value,
    values: &[String],
    secrets: &[String],
) -> Result<(SourceValues, Vec<ValueDescription>), Vec<Problem>> {
    let schema = source::schema_of(document).map_err(refused)?;
    let descriptions = values_of(&schema, Role::Source);
    let mut problems = Vec::new();
    let block = read_flags(
        Role::Source,
        manifest_id,
        &descriptions,
        values,
        secrets,
        &mut problems,
    );
    if !problems.is_empty() {
        return Err(problems);
    }
    let (mut problems, lacking) =
        check_block(Role::Source, manifest_id, &schema, &descriptions, &block);
    if !problems.is_empty() {
        problems.extend(
            lacking
                .iter()
                .map(|value| missing_problem(manifest_id, value)),
        );
        return Err(problems);
    }
    let config = with_schema_defaults(&schema, &descriptions, &block.config);
    Ok(((config, block.secrets), lacking))
}
