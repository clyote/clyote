//! The derived Pipeline of `run --sample`: the Pipeline as written, with the one change that its
//! rows go to a `local` store inside the sample folder, and without what names a place outside it
//! or sends a message.
//!
//! Every key is classified, and a key that is not is refused: a key of a later release cannot lead
//! to a real place because nobody looked at it. `tests/unit/commands/samples/derive` walks the
//! Pipeline schema and fails on a key that is in none of the tables below.

use clyote_core::transform::Tool;
use clyote_runtime::samples as area;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::path::Path;

/// What becomes of one key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Fate {
    /// Written as it is, with what is below it.
    Kept,
    /// Its own keys are classified one by one.
    Entered,
    Removed,
    /// Written again for the sample.
    Replaced,
}

/// The keys of a Pipeline, at its top and under `extract`. `control` and `iceberg` are refused by
/// the loader where they are written today; they are named so that they are never kept.
pub(super) const PIPELINE: &[(&str, Fate)] = &[
    ("api_version", Fate::Kept),
    ("kind", Fate::Kept),
    ("id", Fate::Kept),
    ("extract", Fate::Entered),
    ("source_identity", Fate::Kept),
    ("source", Fate::Entered),
    ("destination", Fate::Replaced),
    ("streams", Fate::Entered),
    ("output", Fate::Entered),
    ("limits", Fate::Kept),
    ("resources", Fate::Kept),
    ("parallel", Fate::Kept),
    ("async_download_origins", Fate::Kept),
    ("commit_granularity", Fate::Removed),
    ("schedule", Fate::Removed),
    ("schedule_time_zone", Fate::Removed),
    ("interval_seconds", Fate::Removed),
    ("notify", Fate::Removed),
    ("maintenance", Fate::Removed),
    ("control", Fate::Removed),
    ("transform", Fate::Entered),
    ("enrich", Fate::Entered),
];

pub(super) const SOURCE: &[(&str, Fate)] = &[
    ("manifest", Fate::Kept),
    ("config", Fate::Kept),
    ("secrets", Fate::Kept),
    ("network", Fate::Kept),
    ("budget_group", Fate::Kept),
    ("alias", Fate::Kept),
];

pub(super) const STREAM: &[(&str, Fate)] = &[
    ("name", Fate::Kept),
    ("namespace", Fate::Kept),
    ("sync_mode", Fate::Kept),
    ("cursor_field", Fate::Kept),
    ("cursor_kind", Fate::Kept),
    ("primary_key", Fate::Kept),
    ("raw_name", Fate::Kept),
    ("configured_schema_properties", Fate::Kept),
    ("columns", Fate::Kept),
    ("where", Fate::Kept),
    ("files", Fate::Kept),
    ("partition_retry", Fate::Kept),
    ("schema", Fate::Kept),
    ("write_mode", Fate::Kept),
    ("date_partitioning", Fate::Kept),
    ("protect", Fate::Kept),
    ("quality", Fate::Kept),
    ("schema_drift", Fate::Kept),
];

pub(super) const OUTPUT: &[(&str, Fate)] = &[
    ("write_mode", Fate::Kept),
    ("schema", Fate::Kept),
    ("date_partitioning", Fate::Kept),
    ("schema_drift", Fate::Kept),
    ("protect_key", Fate::Kept),
    ("prefix", Fate::Removed),
    ("table_prefix", Fate::Removed),
    ("raw_path", Fate::Removed),
    ("events", Fate::Removed),
    ("iceberg", Fate::Removed),
];

/// The keys of a `transform` stage. A stage with a `destination` of its own would write to the
/// real place: it is taken out, and the stage writes where the extraction does.
pub(super) const TRANSFORM: &[(&str, Fate)] = &[
    ("inputs", Fate::Kept),
    ("outputs", Fate::Kept),
    ("limits", Fate::Kept),
    ("output", Fate::Entered),
    ("destination", Fate::Removed),
];

pub(super) const ENRICH: &[(&str, Fate)] = &[
    ("input", Fate::Kept),
    ("outputs", Fate::Kept),
    ("limits", Fate::Kept),
    ("mode", Fate::Kept),
    ("batch", Fate::Kept),
    ("audio", Fate::Kept),
    ("model", Fate::Kept),
    ("rate", Fate::Kept),
    ("budget", Fate::Kept),
    ("skip", Fate::Kept),
    ("only", Fate::Kept),
    ("allow_input", Fate::Kept),
    ("recency", Fate::Kept),
    ("serve", Fate::Kept),
    ("output", Fate::Entered),
    ("destination", Fate::Removed),
];

/// The keys of a stage's `output`.
pub(super) const STAGE_OUTPUT: &[(&str, Fate)] = &[
    ("write_mode", Fate::Kept),
    ("date_partitioning", Fate::Kept),
    ("schema_drift", Fate::Kept),
    ("prefix", Fate::Removed),
    ("table_prefix", Fate::Removed),
    ("raw_path", Fate::Removed),
    ("events", Fate::Removed),
    ("iceberg", Fate::Removed),
];

/// The derived Pipeline.
#[derive(Debug)]
pub(super) struct Derived {
    pub(super) document: Value,
    /// The stages the sample does not run, in the order of a run.
    pub(super) left_out: Vec<LeftOut>,
}

/// One stage the sample does not run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct LeftOut {
    pub(super) stage: String,
    pub(super) why: Why,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Why {
    /// It reads this Pipeline, whose rows are not in the sample.
    OtherPipeline(String),
    /// It calls a model and `--with-enrich` was not given.
    NoEnrich,
    /// It sends batch jobs, which would outlive the sample.
    BatchJobs,
    /// It reads this stage, which is left out.
    Reads { stage: String, needs_enrich: bool },
}

impl LeftOut {
    /// The line a person reads.
    pub(super) fn sentence(&self) -> String {
        let stage = &self.stage;
        match &self.why {
            Why::OtherPipeline(pipeline) => format!(
                "Stage {stage} is left out: it reads the Pipeline {pipeline}, whose rows are not in a sample."
            ),
            Why::NoEnrich => {
                format!("Stage {stage} is left out: it calls a model. Add --with-enrich.")
            }
            Why::BatchJobs => format!(
                "Stage {stage} is left out: it sends batch jobs, which would outlive the sample."
            ),
            Why::Reads {
                stage: other,
                needs_enrich,
            } => {
                let add = if *needs_enrich {
                    " Add --with-enrich."
                } else {
                    ""
                };
                format!(
                    "Stage {stage} is left out: it reads stage {other}, which is left out.{add}"
                )
            }
        }
    }

    fn needs_enrich(&self) -> bool {
        matches!(
            self.why,
            Why::NoEnrich
                | Why::Reads {
                    needs_enrich: true,
                    ..
                }
        )
    }
}

/// Why no sample can be taken of a Pipeline, by what is to be put right.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Refused {
    /// A key that is in none of the tables.
    UnknownKey(String),
    /// Anything else of the Pipeline.
    Pipeline(String),
    /// The folder of samples, whatever the Pipeline is.
    Folder(String),
}

impl Refused {
    /// What to do about it: the action of the code is about the folder of samples.
    pub(super) fn action(&self) -> Option<&'static str> {
        match self {
            Self::UnknownKey(_) => {
                Some("Correct or remove that key in the Pipeline, then sample again.")
            }
            Self::Pipeline(_) => Some(CORRECT_PIPELINE),
            Self::Folder(_) => clyote_core::diagnostic_registry::hint(area::UNSAFE),
        }
    }

    pub(super) fn into_message(self) -> String {
        match self {
            Self::UnknownKey(message) | Self::Pipeline(message) | Self::Folder(message) => message,
        }
    }
}

/// What to do about a Pipeline that no sample can be taken of as it is written.
pub(super) const CORRECT_PIPELINE: &str = "Correct the Pipeline, then sample again.";

/// The derived Pipeline of `document`, writing to `store`. The error says why no sample can be
/// taken of it.
pub(super) fn derive(
    document: &Value,
    store: &Path,
    with_enrich: bool,
) -> Result<Derived, Refused> {
    let written = object(document, "")?;
    let store = store.to_str().ok_or_else(|| {
        Refused::Folder("The path of the sample folder is not valid UTF-8.".to_owned())
    })?;
    let left_out = left_out(document, with_enrich)?;
    let mut derived = block(written, PIPELINE, "")?;
    if let Some(extract) = written.get("extract") {
        let pointer = "/extract";
        let extract = object(extract, pointer)?;
        let mut inner = block(extract, PIPELINE, pointer)?;
        default_write_mode(extract, &mut inner);
        inner.insert("destination".to_owned(), destination(extract, store));
        derived.insert("extract".to_owned(), Value::Object(inner));
    } else {
        default_write_mode(written, &mut derived);
        derived.insert("destination".to_owned(), destination(written, store));
    }
    for tool in Tool::ALL {
        let Some(stages) = written.get(tool.key()) else {
            continue;
        };
        let pointer = format!("/{}", tool.key());
        let keys = match tool {
            Tool::Transform => TRANSFORM,
            Tool::Enrich => ENRICH,
        };
        let mut kept = Map::new();
        for (id, stage) in object(stages, &pointer)? {
            if left_out.iter().any(|left| left.stage == *id) {
                continue;
            }
            let pointer = format!("{pointer}/{id}");
            let stage = object(stage, &pointer)?;
            let mut taken = block(stage, keys, &pointer)?;
            if let Some(output) = stage.get("output") {
                let pointer = format!("{pointer}/output");
                let output = block(object(output, &pointer)?, STAGE_OUTPUT, &pointer)?;
                if !output.is_empty() {
                    taken.insert("output".to_owned(), Value::Object(output));
                }
            }
            kept.insert(id.clone(), Value::Object(taken));
        }
        if !kept.is_empty() {
            derived.insert(tool.key().to_owned(), Value::Object(kept));
        }
    }
    Ok(Derived {
        document: Value::Object(derived),
        left_out,
    })
}

fn object<'a>(value: &'a Value, pointer: &str) -> Result<&'a Map<String, Value>, Refused> {
    value
        .as_object()
        .ok_or_else(|| Refused::Pipeline(format!("The Pipeline is not a mapping at `{pointer}`.")))
}

/// The keys of `map` that are kept, and those below the entered keys of a Pipeline. What is
/// replaced, and the stages, are written by the caller.
fn block(
    map: &Map<String, Value>,
    keys: &[(&str, Fate)],
    pointer: &str,
) -> Result<Map<String, Value>, Refused> {
    let mut kept = Map::new();
    for (key, value) in map {
        let here = format!("{pointer}/{key}");
        let Some((_, fate)) = keys.iter().find(|(name, _)| name == key) else {
            return Err(Refused::UnknownKey(format!(
                "The Pipeline has a key a sample does not know, `{here}`, so it cannot tell that the key leads nowhere real."
            )));
        };
        match fate {
            Fate::Kept => {
                kept.insert(key.clone(), value.clone());
            }
            Fate::Removed | Fate::Replaced => {}
            Fate::Entered => match key.as_str() {
                "source" => {
                    let source = block(object(value, &here)?, SOURCE, &here)?;
                    kept.insert(key.clone(), Value::Object(source));
                }
                "output" if pointer.is_empty() || pointer == "/extract" => {
                    let output = block(object(value, &here)?, OUTPUT, &here)?;
                    if !output.is_empty() {
                        kept.insert(key.clone(), Value::Object(output));
                    }
                }
                "streams" => {
                    let streams = value
                        .as_array()
                        .ok_or_else(|| Refused::Pipeline(format!("`{here}` is not a list.")))?;
                    let mut taken = Vec::new();
                    for (index, stream) in streams.iter().enumerate() {
                        let here = format!("{here}/{index}");
                        taken.push(Value::Object(block(object(stream, &here)?, STREAM, &here)?));
                    }
                    kept.insert(key.clone(), Value::Array(taken));
                }
                // `extract`, the stages and the `output` of a stage are the caller's.
                _ => {}
            },
        }
    }
    Ok(kept)
}

/// The destination of the sample, in the shape of `extract.destination`: a `local` one at `store`,
/// with the records written as the Pipeline writes them.
fn destination(extraction: &Map<String, Value>, store: &str) -> Value {
    let mut destination = json!({
        "manifest": "local",
        "config": {"path": store, "format": "parquet", "reject_empty_overwrite": false},
    });
    if let Some(record_as) = extraction
        .get("destination")
        .and_then(|block| block.get("record_as"))
    {
        destination["record_as"] = record_as.clone();
    }
    destination
}

/// Whether `document` says nowhere for the rows of its extraction to go.
pub(super) fn has_no_destination(document: &Value) -> bool {
    let extraction = document.get("extract").unwrap_or(document);
    extraction.get("destination").is_none()
}

/// A Pipeline with no destination may say no write mode, and the `local` store of the sample takes
/// one: what the sync modes allow.
fn default_write_mode(extraction: &Map<String, Value>, derived: &mut Map<String, Value>) {
    if extraction.contains_key("destination") {
        return;
    }
    let full = extraction
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .all(|stream| {
            stream
                .get("sync_mode")
                .and_then(Value::as_str)
                .is_none_or(|mode| mode == "full_refresh")
        });
    let mode = if full { "overwrite" } else { "append" };
    if let Some(output) = derived
        .entry("output")
        .or_insert_with(|| json!({}))
        .as_object_mut()
    {
        output.entry("write_mode").or_insert_with(|| json!(mode));
    }
}

/// An open `output.schema` for a derived Pipeline that says none: a built-in source kind declares
/// no schema of a stream, and a Pipeline with no destination may leave it out.
pub(super) fn open_schema(derived: &mut Value) {
    let extraction = if derived.get("extract").is_some() {
        &mut derived["extract"]
    } else {
        derived
    };
    if let Some(output) = extraction.get_mut("output").and_then(Value::as_object_mut) {
        output
            .entry("schema")
            .or_insert_with(|| json!({"type": "object"}));
    }
}

/// The stages a sample of `document` does not run, in the order a run takes them.
fn left_out(document: &Value, with_enrich: bool) -> Result<Vec<LeftOut>, Refused> {
    let steps = clyote_core::transform::run_order(document).map_err(|_| {
        Refused::Pipeline("Stages of the Pipeline read each other in a circle.".to_owned())
    })?;
    let own = document.get("id").and_then(Value::as_str);
    let ids: Vec<&str> = steps.iter().map(|step| step.id.as_str()).collect();
    let mut left: BTreeMap<String, bool> = BTreeMap::new();
    let mut found = Vec::new();
    for step in &steps {
        let stage = &document[step.tool.key()][step.id.as_str()];
        let why = if let Some(pipeline) = other_pipeline(step.tool, stage, own, &ids) {
            Why::OtherPipeline(pipeline)
        } else if let Some((other, needs_enrich)) =
            step.after.iter().find_map(|id| Some((id, *left.get(id)?)))
        {
            Why::Reads {
                stage: other.clone(),
                needs_enrich,
            }
        } else if step.tool == Tool::Enrich && !with_enrich {
            Why::NoEnrich
        } else if step.tool == Tool::Enrich && stage["mode"] == "batch" {
            Why::BatchJobs
        } else {
            continue;
        };
        let entry = LeftOut {
            stage: step.id.clone(),
            why,
        };
        left.insert(step.id.clone(), entry.needs_enrich());
        found.push(entry);
    }
    Ok(found)
}

/// The other Pipeline an input of `stage` reads, if one does: `pipeline` that is neither this
/// Pipeline nor an output `<stage>--<table>` of one of its stages.
fn other_pipeline(tool: Tool, stage: &Value, own: Option<&str>, ids: &[&str]) -> Option<String> {
    let inputs: Vec<&Value> = match tool {
        Tool::Transform => stage["inputs"].as_array().into_iter().flatten().collect(),
        Tool::Enrich => stage.get("input").into_iter().collect(),
    };
    inputs
        .into_iter()
        .filter_map(|input| input.get("pipeline").and_then(Value::as_str))
        .find(|named| {
            Some(*named) != own
                && !named
                    .rsplit_once("--")
                    .is_some_and(|(stage, _)| ids.contains(&stage))
        })
        .map(str::to_owned)
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/samples/derive/tests.rs"]
mod tests;
