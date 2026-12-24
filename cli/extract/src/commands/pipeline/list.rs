//! `clyote pipeline list`: the Pipeline files of one bundle, read without contacting anything.
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::table;
use serde_json::{Value, json};
use std::{path::PathBuf, process::ExitCode};

#[derive(clap::Args)]
pub(crate) struct ListArgs {
    /// The project: the directory that holds `manifests/` and `pipelines/`. Without it, the
    /// config location, else the current folder.
    #[arg(long)]
    dir: Option<PathBuf>,
}

/// One Pipeline file, as listed.
struct Listed {
    id: String,
    source: Option<String>,
    destination: Option<String>,
    streams: Vec<String>,
    path: String,
    /// The diagnostic of a file that does not parse.
    problem: Option<String>,
}

impl Listed {
    fn to_json(&self) -> Value {
        json!({
            "id": self.id,
            "source": self.source,
            "destination": self.destination,
            "streams": self.streams,
            "path": self.path,
            "problem": self.problem,
        })
    }
}

/// The folder names under `<dir>/pipelines`, sorted; none when the folder is absent.
fn pipeline_folders(dir: &std::path::Path) -> Result<Vec<String>, String> {
    let folder = dir.join("pipelines");
    if !folder.is_dir() {
        return Ok(Vec::new());
    }
    let mut ids: Vec<String> = std::fs::read_dir(&folder)
        .map_err(|_| "the pipelines folder could not be read".to_owned())?
        .flatten()
        .filter_map(|entry| entry.file_name().to_str().map(str::to_owned))
        .collect();
    ids.sort();
    Ok(ids)
}

fn read(dir: &std::path::Path, id: &str) -> Option<Listed> {
    let relative = format!("pipelines/{id}/pipeline.yaml");
    let file = dir.join(&relative);
    if !std::fs::metadata(&file).is_ok_and(|metadata| metadata.is_file()) {
        return None;
    }
    let broken = |problem: String| Listed {
        id: id.to_owned(),
        source: None,
        destination: None,
        streams: Vec::new(),
        path: relative.clone(),
        problem: Some(problem),
    };
    let document = match clyote_core::read_document_value(&file, "pipeline") {
        Ok(document) => document,
        Err(failure) => return Some(broken(failure.to_string().trim_end().to_owned())),
    };
    // A block names its manifest; a Pipeline that links documents names a file, which is shown as is.
    let named = |key: &str| match document.get(key) {
        Some(Value::Object(block)) => block
            .get("manifest")
            .and_then(Value::as_str)
            .map(str::to_owned),
        Some(Value::String(link)) => Some(link.clone()),
        _ => None,
    };
    let streams = document
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|stream| {
            stream
                .get("name")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .collect();
    Some(Listed {
        id: document
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or(id)
            .to_owned(),
        source: named("source"),
        destination: named("destination"),
        streams,
        path: relative,
        problem: None,
    })
}

pub(crate) fn run(args: &ListArgs, json: bool) -> ExitCode {
    let dir = match super::super::bundle_dir(args.dir.clone(), json) {
        Ok(dir) => dir,
        Err(code) => return code,
    };
    let ids = match pipeline_folders(&dir) {
        Ok(ids) => ids,
        Err(message) => {
            eprintln!("{}", clyote_runtime::view::refusal(&message));
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    let listed: Vec<Listed> = ids.iter().filter_map(|id| read(&dir, id)).collect();
    if json {
        let all: Vec<Value> = listed.iter().map(Listed::to_json).collect();
        clyote_runtime::result::print_line(
            &serde_json::to_string_pretty(&json!({"schema_version": 1, "pipelines": all}))
                .expect("a pipeline list serializes"),
        );
        return ExitCode::from(EXIT_SUCCESS);
    }
    let rows = listed
        .iter()
        .map(|item| {
            let dash = || "-".to_owned();
            match &item.problem {
                Some(problem) => vec![
                    item.id.to_string(),
                    dash(),
                    dash(),
                    dash(),
                    item.path.to_string(),
                    problem.to_string(),
                ],
                None => vec![
                    item.id.to_string(),
                    item.source.as_deref().map_or_else(dash, str::to_owned),
                    item.destination.as_deref().map_or_else(dash, str::to_owned),
                    if item.streams.is_empty() {
                        dash()
                    } else {
                        item.streams.join(",")
                    },
                    item.path.to_string(),
                ],
            }
        })
        .collect();
    for line in table::listing(
        &["ID", "SOURCE", "DESTINATION", "STREAMS", "PATH"],
        rows,
        table::at_terminal(),
    ) {
        clyote_runtime::result::print_line(&line);
    }
    ExitCode::from(EXIT_SUCCESS)
}
