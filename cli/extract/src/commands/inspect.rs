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
                    let streams = loaded
                        .plan
                        .selected_stream_descriptors()
                        .into_iter()
                        .map(|stream| {
                            let mode = serde_json::to_value(stream.source_mode)
                                .ok()
                                .and_then(|mode| mode.as_str().map(str::to_owned))
                                .unwrap_or_default();
                            (clyote_core::commit::stream_label(&stream.stream_key), mode)
                        })
                        .collect::<Vec<_>>();
                    match overview(file, &streams) {
                        Ok(lines) => lines.iter().for_each(|line| println!("{line}")),
                        Err(failure) => {
                            eprint!("{}", failure.stderr_text());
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

/// [`overview_lines`] of the Pipeline file as it is written. The bytes a load keeps are the
/// merged configuration, which holds none of the keys the lines read.
fn overview(
    file: &std::path::Path,
    streams: &[(String, String)],
) -> Result<Vec<String>, clyote_core::ValidationFailure> {
    let document = clyote_core::read_document_value(file, "pipeline")?;
    Ok(overview_lines(&document, streams))
}

/// What a pipeline is, as a person reads it: where it reads from and writes to, how, which
/// streams and which stages. No value of its configuration is printed here.
fn overview_lines(document: &serde_json::Value, streams: &[(String, String)]) -> Vec<String> {
    let manifest = |side: &str| {
        let block = &document[side];
        ["manifest", "type"]
            .iter()
            .find_map(|key| block[*key].as_str())
            .or_else(|| block.as_str())
            .unwrap_or("-")
            .to_owned()
    };
    let mut lines = vec![
        format!("pipeline: {}", document["id"].as_str().unwrap_or("-")),
        format!("source: {}", manifest("source")),
        format!("destination: {}", manifest("destination")),
        format!(
            "write mode: {}",
            document["output"]["write_mode"]
                .as_str()
                .unwrap_or("append")
        ),
        "streams:".to_owned(),
    ];
    let indented = |rows: &[Vec<String>]| {
        table::aligned(rows)
            .into_iter()
            .map(|row| format!("  {row}"))
            .collect::<Vec<_>>()
    };
    lines.extend(indented(
        &streams
            .iter()
            .map(|(name, mode)| vec![name.clone(), mode.clone()])
            .collect::<Vec<_>>(),
    ));
    let stages: Vec<Vec<String>> = clyote_core::transform::run_order(document)
        .unwrap_or_default()
        .iter()
        .map(|step| vec![step.id.clone(), step.tool.key().to_owned()])
        .collect();
    if !stages.is_empty() {
        lines.push("stages:".to_owned());
        lines.extend(indented(&stages));
    }
    lines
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

#[cfg(test)]
mod tests {
    use super::overview;

    #[test]
    fn a_pipeline_file_is_shown_with_its_ends_its_streams_and_its_stages() {
        let file = std::env::temp_dir().join(format!("overview-{}.yaml", uuid::Uuid::new_v4()));
        std::fs::write(
            &file,
            "api_version: clyote/v1\nkind: pipeline\nid: pokemon\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: local\n  config: {path: data}\noutput:\n  write_mode: overwrite\ntransform:\n  short_names:\n    inputs: [{stream: pokemon}]\n    outputs: {}\n",
        )
        .unwrap();

        let lines = overview(&file, &[("pokemon".to_owned(), "full_refresh".to_owned())]).unwrap();

        assert_eq!(
            lines,
            [
                "pipeline: pokemon",
                "source: pokeapi",
                "destination: local",
                "write mode: overwrite",
                "streams:",
                "  pokemon  full_refresh",
                "stages:",
                "  short_names  transform",
            ]
        );
        std::fs::remove_file(&file).unwrap();
        assert!(overview(&file, &[]).is_err());
    }
}
