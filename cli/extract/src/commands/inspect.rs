//! `clyote show` of a document: a pipeline, a manifest, a destination manifest or a run record.
//! Nothing else is printed: the file a person or an agent names can be a `.env`, a credentials
//! file or any other document that holds a secret.
use clyote_runtime::outln;
use std::collections::BTreeSet;
use std::path::Path;
use std::process::ExitCode;

use clyote_core::ValidatedConfiguration;
use clyote_core::commit::RunManifest;
use clyote_core::product::document::{API_VERSION, VIEW_KIND};
use clyote_core::secrets::expiry::Expiring;
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::table;
use serde_json::Value;

/// The code of a file that is none of the documents `show` knows.
const DOCUMENT_UNKNOWN: &str = "CLY-INSPECT-DOCUMENT-UNKNOWN";

/// The endings of the names of the packaged schemas of the manifests `show` checks: a destination
/// manifest, and the manifest of a `files` or `view` source.
const DESTINATION_SCHEMA: &str = "-destination-manifest.schema.json";
const FILES_SCHEMA: &str = "-files.schema.json";
const VIEW_SCHEMA: &str = "-view.schema.json";

/// `clyote show` of a file: a pipeline, a manifest, a destination manifest or a run record.
pub(crate) fn file(path: &Path, json: bool) -> ExitCode {
    let Ok(bytes) = std::fs::read(path) else {
        eprintln!("CLY-INSPECT-READ-FAILED: cannot read {}", path.display());
        return ExitCode::from(EXIT_NOT_STARTED);
    };
    let text = String::from_utf8_lossy(&bytes);
    let value: Value = match serde_saphyr::from_str(&text) {
        Ok(v) => v,
        // The parser error can quote the document, which can hold a credential.
        Err(_) => {
            eprintln!("CLY-INSPECT-PARSE-FAILED: Document could not be parsed.");
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    match value.get("kind").and_then(Value::as_str) {
        Some("pipeline") => return inspect_pipeline(path, json),
        // A manifest that `validate` refuses is not shown as if it were one.
        Some("manifest") => {
            if let Err(failure) = super::validate::checked_manifest(path) {
                return super::validate::refuse(&failure, json);
            }
        }
        _ => {}
    }
    // The message holds no byte of the file, nor its name.
    let Some((kind, shown)) = recognised(value) else {
        eprintln!(
            "{DOCUMENT_UNKNOWN}: The file is not a Pipeline, a manifest, a destination manifest or a run record, so nothing of it is shown."
        );
        return ExitCode::from(EXIT_NOT_STARTED);
    };
    if json {
        outln!(
            "{}",
            serde_json::to_string_pretty(&shown).unwrap_or_else(|_| "{}".to_string())
        );
    } else {
        outln!("kind: {kind}");
        if let Some(streams) = shown.get("streams").and_then(|v| v.as_array()) {
            outln!("streams: {}", streams.len());
            for s in streams {
                if let Some(name) = s.get("name").and_then(|v| v.as_str()) {
                    outln!("  - {name}");
                }
            }
        }
        super::source::print_questions(&clyote_core::native_manifest::questions(&shown));
        print_run_progress(&shown);
    }
    ExitCode::from(EXIT_SUCCESS)
}

/// What `value` is, by its whole shape, and what is printed of it. The word of the kind is one of
/// this program's, never a text of the file. `None` for anything else. A `manifest` was checked by
/// the caller, as `validate` checks it.
fn recognised(value: Value) -> Option<(&'static str, Value)> {
    let Some(kind) = value.as_object()?.get("kind") else {
        // A run record declares no kind: it is what the type of one reads, and it is written again
        // from that type, so a key the type does not know is not printed.
        let record: RunManifest = serde_json::from_value(value).ok()?;
        return Some(("run record", serde_json::to_value(record).ok()?));
    };
    let kind = match kind.as_str()? {
        "manifest" => "manifest",
        "destination_manifest" => {
            follows(DESTINATION_SCHEMA, &value).then_some("destination_manifest")?
        }
        other => source_manifest_kind(other, &value)?,
    };
    Some((kind, value))
}

/// The kind of the manifest of a source type, of a `files` or `view` source or of a table source:
/// the keys the type takes and no other, no credential written as a value, and the type's schema
/// where the project has one.
fn source_manifest_kind(kind: &str, value: &Value) -> Option<&'static str> {
    let (kind, own): (&'static str, &[&str]) = if kind == VIEW_KIND {
        (VIEW_KIND, &["origin", "streams"])
    } else {
        let entry = super::source::source_type(kind)?;
        (entry.id, entry.document_keys)
    };
    let object = value.as_object()?;
    if object.get("api_version").and_then(Value::as_str) != Some(API_VERSION)
        || !object.keys().all(|key| {
            ["api_version", "kind", "config_schema"].contains(&key.as_str())
                || own.contains(&key.as_str())
        })
        || object
            .get("config_schema")
            .is_some_and(|schema| !schema.is_object())
    {
        return None;
    }
    // As the loader reads it: `config_schema` declares values and holds none.
    let mut document = value.clone();
    document.as_object_mut()?.remove("config_schema");
    if clyote_core::source_holds_literal_credential(&document) {
        return None;
    }
    let shaped = match kind {
        VIEW_KIND => follows(VIEW_SCHEMA, &document),
        "files" => follows(FILES_SCHEMA, &document),
        _ => ["streams", "sheets"].iter().all(|key| {
            document.get(*key).is_none_or(|list| {
                list.as_array()
                    .is_some_and(|items| items.iter().all(|item| item["name"].is_string()))
            })
        }),
    };
    shaped.then_some(kind)
}

/// Whether `value` follows the bundled `schema`. A validation error quotes the value, so none is
/// read.
fn follows(ending: &str, value: &Value) -> bool {
    let (_, schema) = super::assets::SCHEMAS
        .iter()
        .find(|(name, _)| name.ends_with(ending))
        .expect("the schema is packaged");
    let schema: Value = serde_json::from_slice(schema).expect("a bundled schema is JSON");
    jsonschema::validator_for(&schema)
        .expect("a bundled schema is valid")
        .is_valid(value)
}

/// What a run record says its run moved, in text. A record without `run_progress` was written
/// before the field existed, or by a destination that does not keep it: it prints nothing,
/// because its progress is unknown and `progress: false` would claim more.
fn print_run_progress(value: &Value) {
    let Some(progress) = value.get("run_progress").and_then(|progress| {
        serde_json::from_value::<clyote_core::run_progress::RunProgress>(progress.clone()).ok()
    }) else {
        return;
    };
    outln!("progress: {}", progress.progress);
    for stream in &progress.streams {
        outln!("  - {}: {}", stream.stream, stream.reason.as_str());
    }
    for stream in &progress.empty {
        outln!("Empty at the source: {stream}");
    }
}

/// A Pipeline goes through the loader, which refuses a literal credential, and only a redacted
/// summary is printed: the document itself is never echoed.
fn inspect_pipeline(file: &Path, json: bool) -> ExitCode {
    // The secret names and the manifests come from the Pipeline as written: what the load keeps
    // of it is the merged form its checks read, with the source's secrets alone.
    // One with no destination is shown too: its source side is all there is to load.
    let read = clyote_core::read_document_value(file, "pipeline").and_then(|document| {
        let loaded = if has_no_destination(&document) {
            super::load_pipeline_for_source(Some(file))?
        } else {
            super::load_pipeline(Some(file))?
        };
        Ok((
            loaded,
            clyote_core::settings::written_beside(file, document),
        ))
    });
    match read {
        Ok((loaded, document)) => {
            let secrets = secret_names(&document);
            let expiring = clyote_core::secrets::expiry::of_file(file);
            if json {
                let mut summary = summary(&loaded, &document, &secrets);
                mark_expiry(&mut summary, &expiring);
                outln!("{summary}");
            } else if table::at_terminal() {
                match terminal_lines(&document, &loaded, &secrets) {
                    Ok(lines) => {
                        for line in lines.into_iter().chain(expiry_lines(&expiring)) {
                            outln!("{line}");
                        }
                    }
                    Err(message) => {
                        eprint!("{message}");
                        return ExitCode::from(EXIT_NOT_STARTED);
                    }
                }
            } else {
                for line in program_lines(&loaded, &secrets) {
                    outln!("{line}");
                }
                for line in expiry_lines(&expiring) {
                    outln!("{line}");
                }
                for line in super::notify::lines(&document, Some(&loaded)) {
                    outln!("{line}");
                }
            }
            ExitCode::from(EXIT_SUCCESS)
        }
        Err(failure) => {
            if json {
                eprintln!(
                    "{}",
                    serde_json::to_string(&failure.0).expect("diagnostics serialize")
                );
            } else {
                eprint!("{}", failure.stderr_text());
            }
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}

/// What `--json` prints of a loaded Pipeline: the names of what it connects, so that a program
/// needs no second look at the file, and no value of it but the checked source config.
///
/// The config is the one the load checked and a run reads: the manifest's `config_normalization`
/// applied, every value its schema marks secret redacted. A secret itself is a reference; only
/// the names of the references are shown.
fn summary(loaded: &ValidatedConfiguration, document: &Value, secrets: &[String]) -> Value {
    let streams: Vec<String> = loaded
        .plan
        .selected_stream_descriptors()
        .iter()
        .map(|stream| clyote_core::commit::stream_label(&stream.stream_key))
        .collect();
    let mut summary = serde_json::json!({
        "kind": "pipeline",
        "pipeline": loaded.pipeline_id,
        "selected_streams": loaded.report.selected_streams,
        "streams": streams,
    });
    for side in ["source", "destination"] {
        if let Some(name) = document[side]["manifest"].as_str() {
            summary[side] = serde_json::json!(name);
        }
    }
    // The load already ordered the stages of the file, so this finds no problem.
    let stages: Vec<Value> = clyote_core::transform::run_order(document)
        .unwrap_or_default()
        .iter()
        .map(|step| {
            let mut stage = serde_json::json!({"id": step.id, "kind": step.tool.key()});
            if let Some(own) =
                document[step.tool.key()][step.id.as_str()]["destination"]["manifest"].as_str()
            {
                stage["destination"] = serde_json::json!(own);
            }
            stage
        })
        .collect();
    if !stages.is_empty() {
        summary["stages"] = Value::Array(stages);
    }
    super::protected::mark(&mut summary, loaded);
    super::notify::mark(&mut summary, document, Some(loaded));
    super::filtered::mark(&mut summary, loaded);
    if !loaded.normalized_config.is_null() {
        summary["config"] = loaded.normalized_config.clone();
    }
    if !secrets.is_empty() {
        summary["secrets"] = serde_json::json!(secrets);
    }
    if !loaded.plan.quality().is_empty() {
        summary["quality"] = super::quality::configured(loaded);
    }
    summary
}

/// Whether the Pipeline `document` says nowhere for the rows of its extraction to go.
fn has_no_destination(document: &Value) -> bool {
    let extraction = document.get("extract").unwrap_or(document);
    extraction.get("destination").is_none()
}

/// The lines a pipe or a file gets without `--json`.
fn program_lines(loaded: &ValidatedConfiguration, secrets: &[String]) -> Vec<String> {
    let mut lines = vec![
        "kind: pipeline".to_owned(),
        format!("streams: {}", loaded.report.selected_streams),
    ];
    let config = &loaded.normalized_config;
    if !config.is_null() {
        lines.push(format!(
            "config (normalized): {}",
            serde_json::to_string(config).unwrap_or_default()
        ));
    }
    if !secrets.is_empty() {
        lines.push(format!("secrets: {}", secrets.join(", ")));
    }
    let quality = loaded.plan.quality().describe();
    for (stream, checks) in quality.as_object().into_iter().flatten() {
        lines.push(format!("quality {stream}: {checks}"));
    }
    lines.extend(super::protected::lines(loaded));
    lines.extend(super::filtered::lines(loaded));
    lines
}

/// What a person at a terminal reads of a Pipeline: the overview, the source's settings, the
/// names of the secrets and the quality checks, with no line of raw JSON.
fn terminal_lines(
    document: &Value,
    loaded: &ValidatedConfiguration,
    secrets: &[String],
) -> Result<Vec<String>, String> {
    let mut lines = overview_lines(document, loaded)?;
    // A setting named like a secret is left out, whatever it holds.
    let secret = |name: &str| {
        secrets.iter().any(|secret| secret == name) || clyote_core::authoring::credential_name(name)
    };
    lines.extend(block("source settings", &loaded.normalized_config, &secret));
    if !secrets.is_empty() {
        lines.push(table::clean(&format!("secrets: {}", secrets.join(", "))));
    }
    lines.extend(
        super::protected::lines(loaded)
            .into_iter()
            .chain(super::notify::lines(document, Some(loaded)))
            .map(|line| table::clean(&line)),
    );
    lines.extend(super::filtered::lines(loaded));
    let quality = loaded.plan.quality().describe();
    for (stream, checks) in quality.as_object().into_iter().flatten() {
        let title = format!("quality {}", clyote_core::commit::stream_label(stream));
        lines.extend(block(&title, checks, &|_| false));
    }
    Ok(lines)
}

/// Rows of cells, aligned under a title.
fn indented(rows: &[Vec<String>]) -> impl Iterator<Item = String> {
    table::aligned(rows)
        .into_iter()
        .map(|row| format!("  {row}"))
}

/// `values` under `title` as aligned `name: value` lines; nothing when there is none to show.
fn block(title: &str, values: &Value, hidden: &dyn Fn(&str) -> bool) -> Vec<String> {
    let mut rows = Vec::new();
    named_values("", values, hidden, &mut rows);
    if rows.is_empty() {
        return Vec::new();
    }
    std::iter::once(format!("{}:", table::clean(title)))
        .chain(indented(&rows))
        .collect()
}

/// A row for each value under `value`, the names of nested ones joined with dots. A list of
/// plain values is one row.
fn named_values(
    name: &str,
    value: &Value,
    hidden: &dyn Fn(&str) -> bool,
    rows: &mut Vec<Vec<String>>,
) {
    let under = |key: &str| {
        if name.is_empty() {
            key.to_owned()
        } else {
            format!("{name}.{key}")
        }
    };
    let text = match value {
        Value::Object(object) => {
            for (key, child) in object {
                if !hidden(key) {
                    named_values(&under(key), child, hidden, rows);
                }
            }
            return;
        }
        Value::Array(items) if items.iter().any(|item| item.is_object() || item.is_array()) => {
            for (at, item) in items.iter().enumerate() {
                named_values(&under(&at.to_string()), item, hidden, rows);
            }
            return;
        }
        Value::Array(items) if !items.is_empty() => {
            items.iter().map(table::cell).collect::<Vec<_>>().join(", ")
        }
        Value::Array(_) | Value::Null => return,
        // What the load redacted says nothing to a person.
        Value::String(text) if text == "[redacted]" => return,
        Value::String(text) if text.is_empty() => "\"\"".to_owned(),
        other => table::cell(other),
    };
    rows.push(vec![format!("{name}:"), text]);
}

/// What a pipeline is, as a person reads it: where it reads from and writes to, how, which
/// streams and which stages. No value of its configuration is printed here.
///
/// The names come from `document`, the Pipeline as written, because the merged form names no
/// manifest. The write modes come from the loaded plan, so that a default and a stream's own mode
/// are told as a run applies them.
fn overview_lines(
    document: &Value,
    loaded: &ValidatedConfiguration,
) -> Result<Vec<String>, String> {
    let named = |side: &str| document[side]["manifest"].as_str();
    let mut lines = vec![format!("pipeline: {}", loaded.pipeline_id)];
    if let Some(source) = named("source") {
        lines.push(format!("source: {source}"));
    }
    let destination = named("destination");
    if let Some(destination) = destination {
        lines.push(format!("destination: {destination}"));
    } else if has_no_destination(document) {
        lines.push("destination: none yet".to_owned());
    }

    let word = |value: serde_json::Result<Value>| {
        value
            .ok()
            .and_then(|value| value.as_str().map(str::to_owned))
            .unwrap_or_default()
    };
    let planned = loaded.plan.selected_destination_write_modes();
    let mut streams = Vec::new();
    let mut modes = Vec::new();
    for (at, stream) in loaded.plan.selected_stream_descriptors().iter().enumerate() {
        streams.push(vec![
            clyote_core::commit::stream_label(&stream.stream_key),
            word(serde_json::to_value(stream.source_mode)),
        ]);
        let mode = loaded.plan.destination().map_or_else(
            || planned.get(at).copied(),
            |to| Some(to.write_mode_of(stream.source_index)),
        );
        if let (Some(_), Some(mode)) = (destination, mode) {
            modes.push(word(serde_json::to_value(mode)));
        }
    }
    // One mode for the Pipeline is a line of its own; modes that differ go beside their streams.
    if let Some(first) = modes.first() {
        if modes.iter().all(|mode| mode == first) {
            lines.push(format!("write mode: {first}"));
        } else {
            for (row, mode) in streams.iter_mut().zip(&modes) {
                row.push(mode.clone());
            }
        }
    }

    lines.push("streams:".to_owned());
    lines.extend(indented(&streams));
    let stages: Vec<Vec<String>> = clyote_core::transform::run_order(document)
        .map_err(|problems| format!("{}\n", problems.join("\n")))?
        .iter()
        .map(|step| {
            // A stage that names a destination of its own says which.
            let own = document[step.tool.key()][step.id.as_str()]["destination"]["manifest"]
                .as_str()
                .map(|destination| format!("{} to {destination}", step.tool.key()));
            vec![
                step.id.clone(),
                own.unwrap_or_else(|| step.tool.key().to_owned()),
            ]
        })
        .collect();
    if !stages.is_empty() {
        lines.push("stages:".to_owned());
        lines.extend(indented(&stages));
    }
    Ok(lines)
}

/// The date of each secret that has one, under `secret_expiry`.
fn mark_expiry(summary: &mut Value, expiring: &[Expiring]) {
    if !expiring.is_empty() {
        summary["secret_expiry"] = expiring
            .iter()
            .map(|secret| {
                serde_json::json!({
                    "owner": secret.owner,
                    "secret_name": secret.name,
                    "expires_on": secret.expires_on.to_string(),
                })
            })
            .collect();
    }
}

fn expiry_lines(expiring: &[Expiring]) -> Vec<String> {
    expiring
        .iter()
        .map(|secret| {
            table::clean(&format!(
                "expires: {} ({}) on {}",
                secret.name, secret.owner, secret.expires_on
            ))
        })
        .collect()
}

/// The names the Pipeline gives its secrets, of the source and of the destination, never the
/// references themselves.
fn secret_names(document: &Value) -> Vec<String> {
    ["source", "destination"]
        .into_iter()
        .filter_map(|side| document[side]["secrets"].as_object())
        .flat_map(|secrets| secrets.keys().cloned())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

#[cfg(all(test, feature = "http", feature = "localfs"))]
#[path = "../../tests/unit/commands/inspect/tests.rs"]
mod tests;
