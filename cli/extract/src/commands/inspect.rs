//! `clyote show` of a document: a pipeline, a manifest or a run record.
use std::path::Path;
use std::process::ExitCode;

use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::table;

/// `clyote show` of a file: a pipeline, a manifest or a run record.
pub(crate) fn file(path: &Path, json: bool) -> ExitCode {
    let Ok(bytes) = std::fs::read(path) else {
        eprintln!("CLY-INSPECT-READ-FAILED: cannot read {}", path.display());
        return ExitCode::from(EXIT_NOT_STARTED);
    };
    let text = String::from_utf8_lossy(&bytes);
    let value: serde_json::Value = match serde_saphyr::from_str(&text) {
        Ok(v) => v,
        // The parser error can quote the document, which can hold a credential.
        Err(_) => {
            eprintln!("CLY-INSPECT-PARSE-FAILED: Document could not be parsed.");
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    if value.get("kind").and_then(|v| v.as_str()) == Some("pipeline") {
        return inspect_pipeline(path, json);
    }
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&value).unwrap_or_else(|_| "{}".to_string())
        );
    } else {
        let kind = value
            .get("kind")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown");
        println!("kind: {kind}");
        if let Some(streams) = value.get("streams").and_then(|v| v.as_array()) {
            println!("streams: {}", streams.len());
            for s in streams {
                if let Some(name) = s.get("name").and_then(|v| v.as_str()) {
                    println!("  - {name}");
                }
            }
        }
        print_run_progress(&value);
    }
    ExitCode::from(EXIT_SUCCESS)
}

/// What a run record says its run moved, in text. A record without `run_progress` was written
/// before the field existed, or by a destination that does not keep it: it prints nothing,
/// because its progress is unknown and `progress: false` would claim more.
fn print_run_progress(value: &serde_json::Value) {
    let Some(progress) = value.get("run_progress").and_then(|progress| {
        serde_json::from_value::<clyote_core::run_progress::RunProgress>(progress.clone()).ok()
    }) else {
        return;
    };
    println!("progress: {}", progress.progress);
    for stream in &progress.streams {
        println!("  - {}: {}", stream.stream, stream.reason.as_str());
    }
    for stream in &progress.empty {
        println!("Empty at the source: {stream}");
    }
}

/// A Pipeline goes through the loader, which refuses a literal credential, and only a redacted
/// summary is printed: the document itself is never echoed.
fn inspect_pipeline(file: &std::path::Path, json: bool) -> ExitCode {
    match super::load_pipeline(Some(file)) {
        Ok(loaded) => {
            let selected = loaded.report.selected_streams;
            // The config the load checked and a run reads: the manifest's `config_normalization`
            // applied, every value its schema marks secret redacted. A secret itself is a
            // reference; only the names of the references are shown.
            let config = &loaded.normalized_config;
            let secrets = secret_names(&loaded.pipeline_bytes);
            if json {
                let mut summary =
                    serde_json::json!({"kind": "pipeline", "selected_streams": selected});
                if !config.is_null() {
                    summary["config"] = config.clone();
                }
                if !secrets.is_empty() {
                    summary["secrets"] = serde_json::json!(secrets);
                }
                if !loaded.plan.quality().is_empty() {
                    summary["quality"] = super::quality::configured(&loaded);
                }
                println!("{summary}");
            } else {
                if table::at_terminal() {
                    match overview_lines(file, &loaded) {
                        Ok(lines) => {
                            for line in lines {
                                println!("{line}");
                            }
                        }
                        Err(message) => {
                            eprint!("{message}");
                            return ExitCode::from(EXIT_NOT_STARTED);
                        }
                    }
                } else {
                    println!("kind: pipeline");
                    println!("streams: {selected}");
                }
                if !config.is_null() {
                    println!(
                        "config (normalized): {}",
                        serde_json::to_string(config).unwrap_or_default()
                    );
                }
                if !secrets.is_empty() {
                    println!("secrets: {}", secrets.join(", "));
                }
                for (stream, checks) in loaded
                    .plan
                    .quality()
                    .describe()
                    .as_object()
                    .into_iter()
                    .flatten()
                {
                    println!("quality {stream}: {checks}");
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

/// What a pipeline is, as a person reads it: where it reads from and writes to, how, which
/// streams and which stages. No value of its configuration is printed here.
///
/// The names come from the Pipeline at `path` as written: what the load keeps of it is the merged
/// form its checks read, which names no manifest. The write modes come from the loaded plan, so
/// that a default and a stream's own mode are told as a run applies them.
fn overview_lines(
    path: &Path,
    loaded: &clyote_core::ValidatedConfiguration,
) -> Result<Vec<String>, String> {
    let document = clyote_core::read_document_value(path, "pipeline")
        .map_err(|failure| failure.stderr_text())?;
    let named = |side: &str| document[side]["manifest"].as_str();
    let mut lines = vec![format!("pipeline: {}", loaded.pipeline_id)];
    if let Some(source) = named("source") {
        lines.push(format!("source: {source}"));
    }
    let destination = named("destination");
    if let Some(destination) = destination {
        lines.push(format!("destination: {destination}"));
    }

    let word = |value: serde_json::Result<serde_json::Value>| {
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

    let indented = |rows: &[Vec<String>]| {
        table::aligned(rows)
            .into_iter()
            .map(|row| format!("  {row}"))
            .collect::<Vec<_>>()
    };
    lines.push("streams:".to_owned());
    lines.extend(indented(&streams));
    let stages: Vec<Vec<String>> = clyote_core::transform::run_order(&document)
        .map_err(|problems| format!("{}\n", problems.join("\n")))?
        .iter()
        .map(|step| vec![step.id.clone(), step.tool.key().to_owned()])
        .collect();
    if !stages.is_empty() {
        lines.push("stages:".to_owned());
        lines.extend(indented(&stages));
    }
    Ok(lines)
}

/// The names the Pipeline gives its secret references, never the references themselves.
fn secret_names(pipeline_bytes: &[u8]) -> Vec<String> {
    let text = String::from_utf8_lossy(pipeline_bytes);
    serde_saphyr::from_str::<serde_json::Value>(&text)
        .ok()
        .and_then(|pipeline| {
            pipeline
                .get("secrets")
                .and_then(serde_json::Value::as_object)
                .map(|secrets| secrets.keys().cloned().collect())
        })
        .unwrap_or_default()
}

#[cfg(all(test, feature = "http", feature = "localfs"))]
#[path = "../../tests/unit/commands/inspect/tests.rs"]
mod tests;
