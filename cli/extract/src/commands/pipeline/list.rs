//! `clyote pipeline list`: the Pipeline files of one bundle, read without contacting anything.
use crate::commands::project_dir;
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::pipeline_arg::flat_pipelines;
use clyote_runtime::table;
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::PathBuf, process::ExitCode};

#[derive(clap::Args)]
pub(crate) struct ListArgs {
    /// The project: the directory that holds `manifests/` and `pipelines/`. Without it, the
    /// config location, else the current folder when it is a project, else your own folder,
    /// `~/.clyote`.
    #[arg(long, value_parser = crate::commands::project_dir::dir_parser())]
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

/// Each name under `<dir>/pipelines` that may be a Pipeline, with its file below `dir`, sorted by
/// name: a folder, or a Pipeline written as one file when no folder has its name. None when the
/// folder is absent.
/// Those of the folder of one's own include the ones 0.1.3 with `--dir` wrote above `config/`,
/// each with its whole path.
pub(crate) fn candidates(dir: &std::path::Path) -> Result<Vec<(String, String)>, String> {
    let mut found = in_folder(dir)?;
    if project_dir::is_own(dir)
        && let Some(above) = dir.parent()
    {
        for (name, relative) in in_folder(above)? {
            found
                .entry(name)
                .or_insert_with(|| above.join(relative).display().to_string());
        }
    }
    Ok(found.into_iter().collect())
}

fn in_folder(dir: &std::path::Path) -> Result<BTreeMap<String, String>, String> {
    let folder = dir.join("pipelines");
    if !folder.is_dir() {
        return Ok(BTreeMap::new());
    }
    let mut found: BTreeMap<String, String> = flat_pipelines(&folder)
        .into_iter()
        .filter_map(|(name, path)| {
            let file = path.file_name()?.to_str()?;
            Some((name, format!("pipelines/{file}")))
        })
        .collect();
    for entry in std::fs::read_dir(&folder)
        .map_err(|_| "the pipelines folder could not be read".to_owned())?
        .flatten()
    {
        let name = entry.file_name();
        if let Some(name) = name.to_str()
            && entry.path().join("pipeline.yaml").is_file()
        {
            found.insert(name.to_owned(), format!("pipelines/{name}/pipeline.yaml"));
        }
    }
    Ok(found)
}

fn read(dir: &std::path::Path, id: &str, relative: &str) -> Option<Listed> {
    let file = dir.join(relative);
    if !std::fs::metadata(&file).is_ok_and(|metadata| metadata.is_file()) {
        return None;
    }
    let broken = |problem: String| Listed {
        id: id.to_owned(),
        source: None,
        destination: None,
        streams: Vec::new(),
        path: relative.to_owned(),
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
        path: relative.to_owned(),
        problem: None,
    })
}

pub(crate) fn run(args: &ListArgs, json: bool) -> ExitCode {
    let dir = match project_dir::read(args.dir.clone(), json) {
        Ok(dir) => dir,
        Err(code) => return code,
    };
    let found = match candidates(&dir) {
        Ok(found) => found,
        Err(message) => {
            eprintln!("{}", clyote_runtime::view::refusal(&message));
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    let listed: Vec<Listed> = found
        .iter()
        .filter_map(|(id, relative)| read(&dir, id, relative))
        .collect();
    if json {
        let all: Vec<Value> = listed.iter().map(Listed::to_json).collect();
        clyote_runtime::result::print_line(
            &serde_json::to_string_pretty(&json!({"schema_version": 1, "pipelines": all}))
                .expect("a pipeline list serializes"),
        );
        return ExitCode::from(EXIT_SUCCESS);
    }
    if args.dir.is_none() && !listed.is_empty() && !clyote_runtime::config_location::is_set() {
        if project_dir::is_own(&dir) {
            eprintln!(
                "Pipelines of {} (no project here):",
                project_dir::shown(&dir)
            );
        } else {
            let project = std::path::absolute(&dir).unwrap_or_else(|_| dir.clone());
            eprintln!("Pipelines of the project {}:", project_dir::shown(&project));
        }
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

#[cfg(test)]
#[path = "../../../tests/unit/commands/pipeline/list/tests.rs"]
mod tests;
