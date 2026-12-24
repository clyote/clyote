//! `clyote list pipelines`, `clyote create pipeline` and `clyote create stage`: read the
//! Pipeline files of a bundle, write one Pipeline from flags and from what each manifest's
//! `config_schema` says must be filled, and add one stage of a companion tool (`clyote-transform` or `clyote enrich`) to a
//! Pipeline file that exists, checked against the schemas before the file is touched.
pub(crate) mod add;
pub(crate) mod create;
pub(crate) use create::{quote, source_flags, source_values_of_flags};
mod enrich_stage;
mod insert;
mod install;
pub(super) mod interactive;
pub(crate) mod list;
pub(crate) mod probe;
pub(super) mod selection;
mod transform_stage;
mod yaml;
pub(crate) use yaml::manifest_yaml;

use serde_json::{Value, json};
use std::{collections::BTreeMap, path::PathBuf};

/// The files one creation writes, by path relative to the project.
type Files = BTreeMap<PathBuf, Vec<u8>>;

/// One selected stream of the Pipeline's source, as a stage needs it.
pub(crate) struct StreamInfo {
    pub(crate) name: String,
    /// The stream's JSON schema; absent when the manifest declares a runtime-discovered one.
    pub(crate) schema: Option<Value>,
    /// The source's primary key, one column per entry; empty when the manifest declares none.
    pub(crate) primary_key: Vec<Vec<String>>,
}

/// One table a stage of the Pipeline writes, as another stage reads it.
pub(crate) struct StageTable {
    pub(crate) stage: String,
    pub(crate) table: String,
    /// The columns the stage declares for the table; absent when it declares none, as an enrich
    /// stage may, whose columns are computed.
    pub(crate) schema: Option<Value>,
    pub(crate) primary_key: Vec<String>,
}

impl StageTable {
    /// The table `--stream` names as `STAGE:TABLE`, or as `<stage>--<table>:TABLE`.
    fn find<'a>(tables: &'a [Self], place: &str, table: &str) -> Option<&'a Self> {
        tables.iter().find(|written| {
            written.table == table
                && (place == written.stage || place == format!("{}--{table}", written.stage))
        })
    }

    /// Every table, as `--stream` names it, for a refusal.
    fn listed(tables: &[Self]) -> String {
        let listed: Vec<String> = tables
            .iter()
            .map(|written| format!("{}:{}", written.stage, written.table))
            .collect();
        if listed.is_empty() {
            "none".to_owned()
        } else {
            listed.join(", ")
        }
    }
}

/// A stage the flags describe: its id, the value of each of its keys in the order to write them,
/// the comments to write above keys, and the starter files it needs beside the Pipeline file (path
/// relative to that file, content).
#[derive(Clone)]
pub(crate) struct Built {
    pub(crate) id: String,
    pub(crate) fields: Vec<(String, Value)>,
    pub(crate) notes: Vec<(String, String)>,
    pub(crate) files: Vec<(PathBuf, String)>,
}

/// One refusal of `create pipeline` or `create stage`, in the shape of every diagnostic: code, document, JSON pointer,
/// message. A refusal about a value that is missing also carries the description of that value, so a
/// caller reads it as it reads `show manifest --json`.
#[derive(Debug)]
pub(crate) struct Problem {
    pub(crate) code: &'static str,
    pub(crate) document: &'static str,
    pub(crate) path: String,
    pub(crate) message: String,
    pub(crate) value: Option<Value>,
}

impl Problem {
    pub(crate) fn new(
        code: &'static str,
        document: &'static str,
        path: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code,
            document,
            path: path.into(),
            message: message.into(),
            value: None,
        }
    }

    /// A refusal with its own registered code.
    pub(crate) fn coded(code: &'static str, message: impl Into<String>) -> Self {
        Self::new(code, "pipeline", "", message)
    }

    /// A refusal of the flags of `create stage` that no more specific code names.
    pub(crate) fn refused(message: impl Into<String>) -> Self {
        Self::coded("CLY-PIPELINE-ADD-REFUSED", message)
    }

    pub(crate) fn of(diagnostic: &clyote_core::Diagnostic) -> Self {
        Self::new(
            diagnostic.code,
            diagnostic.document,
            diagnostic.path.clone(),
            diagnostic.message,
        )
    }

    pub(crate) fn text(&self) -> String {
        // The pointer closes the line of a message. After a message of several lines it would
        // close an unrelated one, so it is left to `--json`.
        let path = if self.message.contains('\n') {
            ""
        } else {
            &self.path
        };
        clyote_core::diagnostic_text_line(self.code, self.document, &self.message, path)
    }

    pub(crate) fn to_json(&self) -> Value {
        let mut found = json!({
            "code": self.code,
            "document": self.document,
            "path": self.path,
            "message": self.message,
        });
        if let Some(value) = &self.value {
            found["value"] = value.clone();
        }
        found
    }
}

/// The column an example of a key option names: `id`, else the first whose name ends in `id`,
/// else the word `COLUMN`, for a person to fill.
fn key_example<'a>(columns: impl Iterator<Item = &'a String> + Clone) -> String {
    columns
        .clone()
        .find(|name| *name == "id")
        .or_else(|| {
            columns
                .clone()
                .find(|name| name.to_ascii_lowercase().ends_with("id"))
        })
        .map_or_else(|| "COLUMN".to_owned(), |name| create::quote(name))
}

/// Print every refusal on stderr: one line each, or one JSON array with `--json`.
pub(crate) fn print_problems(problems: &[Problem], json: bool) {
    if json {
        let all: Vec<Value> = problems.iter().map(Problem::to_json).collect();
        eprintln!("{}", Value::Array(all));
    } else {
        for problem in problems {
            eprintln!("{}", clyote_runtime::view::refusal(&problem.text()));
        }
    }
}
