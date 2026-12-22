//! What `create pipeline` chooses for a source that reads a database: which tables, and whether to
//! read whole tables or only what changed.
use super::super::{
    Problem,
    interactive::{Prompter, ask_with_attempts},
    probe::Scratch,
    selection::Offered,
};
use super::{Block, refused};
use crate::commands::discover::{DiscoverArgs, discover_catalog};
use serde_json::{Map, Value};

/// Whether the source kind reads the tables of a database, which a Pipeline names by itself.
pub(super) fn reads_tables(kind: &str) -> bool {
    matches!(kind, "bigquery" | "duckdb" | "mssql" | "mysql" | "postgres")
}

/// A `--stream` of `schema.table[:mode]` as `schema/table[:mode]`, the form that names the
/// namespace, for the kinds whose adapters read the two as one name.
pub(super) fn with_namespace(kind: &str, request: &str) -> String {
    if !matches!(kind, "mssql" | "mysql" | "postgres") || request.contains('/') {
        request.to_owned()
    } else {
        request.replacen('.', "/", 1)
    }
}

/// The one mode a type of declared streams reads in, when it has one: a `files` source reads the
/// files it has not read yet, and a `sheets` tab is read whole.
pub(super) fn only_mode(kind: &str) -> Option<&'static str> {
    match kind {
        "files" => Some("incremental"),
        "sheets" => Some("full_refresh"),
        _ => None,
    }
}

/// The streams a manifest declares itself, as those of the `files` and `sheets` types do.
pub(super) fn declared_streams(kind: &str, document: &Value) -> Vec<Offered> {
    let modes: Vec<String> = only_mode(kind).map_or_else(
        || vec!["full_refresh".to_owned(), "incremental".to_owned()],
        |mode| vec![mode.to_owned()],
    );
    ["streams", "sheets"]
        .into_iter()
        .filter_map(|key| document.get(key).and_then(Value::as_array))
        .flatten()
        .filter_map(|stream| {
            Some(Offered {
                name: stream["name"].as_str()?.to_owned(),
                namespace: stream["namespace"].as_str().map(str::to_owned),
                modes: modes.clone(),
            })
        })
        .collect()
}

/// Whether the values of the type choose between whole tables and only changes.
pub(super) fn offers_changes(schema: &Value) -> bool {
    schema["properties"]["replication_method"]["enum"]
        .as_array()
        .is_some_and(|allowed| {
            ["standard", "cdc"]
                .into_iter()
                .all(|method| allowed.iter().any(|value| value.as_str() == Some(method)))
        })
}

/// Whether the source reads only what changed.
pub(super) fn reads_changes(config: &Map<String, Value>) -> bool {
    config.get("replication_method").and_then(Value::as_str) == Some("cdc")
}

/// Ask whether to read whole tables or only changes: `true` for changes.
pub(super) fn ask_changes(prompter: &mut dyn Prompter) -> Result<bool, Vec<Problem>> {
    ask_with_attempts(
        prompter,
        "Read whole tables on each run, or only what changed: tables or changes [tables]:",
        "input ended before the question was answered; give --source-value replication_method=standard or =cdc",
        |answer| match answer {
            "" | "tables" => Ok(false),
            "changes" => Ok(true),
            _ => Err("tables or changes".to_owned()),
        },
    )
    .map_err(refused)
}

/// Ask which tables to read, from those the database has: it is read as `list streams` reads it,
/// through a Pipeline of a scratch folder that names no table.
pub(super) fn ask_tables(
    prompter: &mut dyn Prompter,
    source_id: &str,
    manifest: &[u8],
    source: &Block,
) -> Result<Vec<String>, Vec<Problem>> {
    let unlisted = |message: String| {
        vec![Problem::new(
            "CLY-PIPELINE-SAMPLE-FAILED",
            "pipeline",
            "/extract/source",
            format!(
                "The tables could not be listed: {message}. Name each one with --stream SCHEMA.TABLE."
            ),
        )]
    };
    prompter.tell("Listing the tables of the source");
    let scratch = Scratch::new(source_id, manifest).map_err(refused)?;
    scratch
        .write_pipeline(&source.config, &source.secrets, &[])
        .map_err(refused)?;
    let catalog = discover_catalog(&DiscoverArgs {
        pipeline: Some(scratch.pipeline.clone()),
        json: false,
    })
    .map_err(|error| unlisted(error.to_string()))?;
    let tables: Vec<String> = catalog["streams"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|stream| {
            let name = stream["name"].as_str()?;
            Some(match stream["namespace"].as_str() {
                Some(namespace) => format!("{namespace}/{name}"),
                None => name.to_owned(),
            })
        })
        .collect();
    if tables.is_empty() {
        return Err(unlisted("the source has no table".to_owned()));
    }
    prompter.tell(&format!("Tables: {}", tables.join(", ")));
    let chosen = ask_with_attempts(
        prompter,
        "Tables to read, separated by commas; empty for all:",
        "input ended before the question was answered; give --stream",
        |answer| {
            let names: Vec<String> = answer
                .split(',')
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .map(|name| {
                    if name.contains('/') {
                        name.to_owned()
                    } else {
                        name.replacen('.', "/", 1)
                    }
                })
                .collect();
            let unknown = names.iter().find(|name| {
                !tables.iter().any(|table| {
                    table == *name
                        || table
                            .split_once('/')
                            .is_some_and(|(_, bare)| bare == **name)
                })
            });
            match unknown {
                Some(unknown) => Err(format!("{unknown} is not a table of the list")),
                None => Ok(names),
            }
        },
    )
    .map_err(refused)?;
    Ok(if chosen.is_empty() { tables } else { chosen })
}

#[cfg(test)]
#[path = "../../../../tests/unit/commands/pipeline/create/database/tests.rs"]
mod tests;
