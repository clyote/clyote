//! What a stage reads and where that is written: the inputs a replacement needs, the one store
//! the inputs of a stage come from, and the ids and reads across the Pipeline files of a bundle.

use super::{
    Entry, Input, Tool, at, elsewhere_field, input_at, inputs, inputs_of, names_a_table, prefix_of,
    problem, replaces_tables, selected, stages, writer_of,
};
use crate::diagnostics::Diagnostic;
use crate::documents::pointer_segment;
use serde_json::Value;

/// The runs of a transform stage with `output.write_mode: overwrite`: each output table is
/// replaced by what the stage's SQL gives in the run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Replacement {
    /// The destination's `reject_empty_overwrite`: an output with no row refuses the whole run.
    pub refuse_empty: bool,
}

/// Refuses a table name that two stages of one tool write: SQL reads it as `transformed.<table>`
/// or `enriched.<table>`, which has to be one table. `validate` asks this and a run does not, so a
/// Pipeline that runs today goes on running.
pub fn check_tables_written_once(pipeline: &Value, errors: &mut Vec<Diagnostic>) {
    for (tool, part) in [(Tool::Transform, "transformed"), (Tool::Enrich, "enriched")] {
        let mut writers = std::collections::BTreeMap::new();
        for entry in stages(pipeline, tool) {
            for table in entry
                .value
                .get("outputs")
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
                .map(|(table, _)| table)
            {
                let Some(first) = writers.insert(table.clone(), entry.id) else {
                    continue;
                };
                errors.push(problem(
                    "CLY-STAGE-TABLE-TAKEN",
                    at(
                        tool,
                        entry.id,
                        &format!("/outputs/{}", pointer_segment(table)),
                    ),
                    crate::dynamic_message(
                        format!(
                            "Stages `{first}` and `{}` both write `{part}.{table}`: give one of the tables another name.",
                            entry.id
                        ),
                        "Two stages write one table: give one of the tables another name.",
                    ),
                ));
            }
        }
    }
}

/// A stage that replaces its tables reads only what one commit rewrites whole: streams of this
/// Pipeline's own extraction written with overwrite. `destination` is the extraction's merged
/// destination, `Null` when the Pipeline has none.
pub fn check_replacements(
    pipeline: &Value,
    source_type: &str,
    destination: &Value,
    errors: &mut Vec<Diagnostic>,
) {
    let own_streams = selected(pipeline);
    let read_as_it_is = matches!(source_type, "view" | "files");
    for entry in stages(pipeline, Tool::Transform) {
        if !replaces_tables(entry.value) {
            continue;
        }
        let whole = !read_as_it_is
            && inputs_of(pipeline, Tool::Transform, entry.id)
                .iter()
                .all(|input| {
                    input.pipeline.is_none()
                        && own_streams.contains(&input.stream.as_str())
                        && overwritten(destination, &input.stream)
                });
        if !whole {
            errors.push(problem(
                "CLY-STAGE-OUTPUT-INVALID",
                at(Tool::Transform, entry.id, "/output/write_mode"),
                "write_mode overwrite replaces the stage's tables, so each input must be a stream of this Pipeline's own extraction, itself written with overwrite.",
            ));
        }
    }
}

/// Whether a run of the extraction rewrites `stream` whole.
fn overwritten(destination: &Value, stream: &str) -> bool {
    destination
        .pointer(&format!(
            "/stream_overrides/{}/write_mode",
            pointer_segment(stream)
        ))
        .or_else(|| destination.get("write_mode"))
        .and_then(Value::as_str)
        .and_then(crate::execution::WriteMode::parse)
        .is_some_and(|mode| {
            matches!(
                mode,
                crate::execution::WriteMode::Overwrite
                    | crate::execution::WriteMode::OverwriteDeduped
            )
        })
}

/// The ids a Pipeline file takes in its bundle: its own id, the id of each stage it holds, and
/// each output id `<stage>--<table>`.
fn names_taken(pipeline: &Value) -> Vec<String> {
    let mut names: Vec<String> = pipeline
        .get("id")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .into_iter()
        .collect();
    for tool in Tool::ALL {
        for entry in stages(pipeline, tool) {
            let id = entry.id;
            names.push(id.to_owned());
            for table in entry
                .value
                .get("outputs")
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
                .map(|(table, _)| table)
            {
                names.push(format!("{id}--{table}"));
            }
        }
    }
    names
}

/// The store a Pipeline with blocks writes to: its destination's `bucket` or `path`.
fn store_of(pipeline: &Value) -> Option<&Value> {
    let config = pipeline.pointer("/destination/config")?;
    config.get("bucket").or_else(|| config.get("path"))
}

/// The place `pipeline`, or a stage with a destination of its own, keeps its control records in,
/// when its destination names one.
fn control_of(pipeline: &Value) -> Option<&Value> {
    pipeline.pointer("/destination/config/control")
}

/// Whether `named`, a Pipeline of the bundle or an output `<stage>--<table>` of one, commits
/// `stream` where the committed view of `pipeline` is read: the same store and the same prefix.
fn reads_same_store(
    pipeline: &Value,
    siblings: &[&(String, Value)],
    named: &str,
    stream: &str,
) -> bool {
    let same_place = |other: &Value, stage: Option<&Value>, prefix: Option<&Value>| {
        let same_store = match stage.filter(|stage| stage.get("destination").is_some()) {
            // A stage with a destination of its own: the same kind of store, and the same one.
            Some(stage) => {
                stage.pointer("/destination/manifest") == pipeline.pointer("/destination/manifest")
                    && store_of(stage).is_some()
                    && store_of(stage) == store_of(pipeline)
                    && control_of(stage) == control_of(pipeline)
            }
            None => {
                std::ptr::eq(other, pipeline)
                    || (store_of(other).is_some()
                        && store_of(other) == store_of(pipeline)
                        && control_of(other) == control_of(pipeline))
            }
        };
        same_store && prefix == prefix_of(pipeline)
    };
    let files = || std::iter::once(pipeline).chain(siblings.iter().map(|(_, sibling)| sibling));
    let extraction = files().find(|file| file.get("id").and_then(Value::as_str) == Some(named));
    if let Some(file) = extraction {
        return selected(file).contains(&stream) && same_place(file, None, prefix_of(file));
    }
    // An output is a table of a stage: it is committed as the stream of its table's name.
    let Some((stage, table)) = named.rsplit_once("--") else {
        return false;
    };
    table == stream
        && files().any(|file| {
            Tool::ALL.into_iter().any(|tool| {
                stages(file, tool).into_iter().any(|entry| {
                    entry.id == stage
                        && entry
                            .value
                            .pointer(&format!("/outputs/{}", pointer_segment(table)))
                            .is_some()
                        && same_place(
                            file,
                            Some(entry.value),
                            entry.value.pointer("/output/prefix"),
                        )
                })
            })
        })
}

/// Whether a stage of `pipeline` names a `destination` of its own.
fn declares_destinations(pipeline: &Value) -> bool {
    Tool::ALL.into_iter().any(|tool| {
        stages(pipeline, tool)
            .iter()
            .any(|entry| entry.value.get("destination").is_some())
    })
}

/// What tells one store from another: the destination's manifest, its bucket or directory, the
/// prefix and the format of the objects.
#[derive(PartialEq)]
struct Place<'a> {
    manifest: Option<&'a Value>,
    store: Option<&'a Value>,
    control: Option<&'a Value>,
    prefix: Option<&'a Value>,
    format: &'a str,
}

/// The place `writer`, a stage of `pipeline`, or else its extraction writes to.
fn place_of<'a>(pipeline: &'a Value, writer: Option<Entry<'a>>) -> Place<'a> {
    let destination = writer
        .and_then(|writer| writer.value.get("destination"))
        .or_else(|| pipeline.get("destination"));
    let config = destination.and_then(|destination| destination.get("config"));
    let value = |key: &str| config.and_then(|config| config.get(key));
    Place {
        manifest: destination.and_then(|destination| destination.get("manifest")),
        store: value("bucket").or_else(|| value("path")),
        control: value("control"),
        prefix: match writer {
            Some(writer) => writer.value.pointer("/output/prefix"),
            None => prefix_of(pipeline),
        },
        format: value("format").and_then(Value::as_str).unwrap_or("parquet"),
    }
}

/// An input as a message names it.
fn input_name(pipeline: &Value, input: &Input) -> String {
    match (writer_of(pipeline, input), &input.pipeline) {
        (Some((_, writer)), _) => format!("{} of stage {}", input.stream, writer.id),
        (None, Some(other)) => format!("{} of {other}", input.stream),
        (None, None) => format!("{} of extract", input.stream),
    }
}

/// Refuses a stage whose inputs are written to two stores: a stage reads all of them from one.
fn check_one_store(
    pipeline: &Value,
    tool: Tool,
    id: &str,
    inputs: &[Input],
    errors: &mut Vec<Diagnostic>,
) {
    // A stage or table this file does not have is refused by the stage's own check.
    let mut read = inputs
        .iter()
        .enumerate()
        .filter(|(_, input)| names_a_table(pipeline, input));
    let Some((_, first)) = read.next() else {
        return;
    };
    let place_read = |input: &Input| {
        place_of(
            pipeline,
            writer_of(pipeline, input).map(|(_, writer)| writer),
        )
    };
    let place = place_read(first);
    for (index, input) in read {
        if place_read(input) == place {
            continue;
        }
        let field = if input.pipeline.is_some() {
            elsewhere_field(input)
        } else {
            "/stream"
        };
        let message = format!(
            "A stage reads its inputs from one store, and {} and {} are written to two. Give what writes them one destination and output.prefix, or read them in separate stages.",
            input_name(pipeline, first),
            input_name(pipeline, input)
        );
        errors.push(problem(
            "CLY-STAGE-INPUT-ELSEWHERE",
            input_at(tool, id, index, field),
            crate::diagnostics::dynamic_message(
                message,
                "A stage reads its inputs from one store, and two of them are written to different stores.",
            ),
        ));
    }
}

/// The checks of a Pipeline's stages against the other Pipeline files of its bundle.
///
/// `siblings` are the other files, each with the name it is shown by. `origin` is the `origin` of
/// the view document when the Pipeline's source is a `view`. A stage id, or an output id
/// `<stage>--<table>`, that another file already takes is refused (`CLY-STAGE-ID-TAKEN`), because
/// the id names the stage's state. A view Pipeline whose origin is a Pipeline of the bundle on
/// the same store is refused (`CLY-STAGE-BELONGS-IN-ORIGIN`): its stages belong in that file, so a
/// pipeline in one bundle has one way to be written.
pub fn check_bundle(
    pipeline: &Value,
    origin: Option<&Value>,
    siblings: &[(String, Value)],
    errors: &mut Vec<Diagnostic>,
) {
    let mapped: Vec<(Tool, &str, &Value)> = Tool::ALL
        .into_iter()
        .flat_map(|tool| {
            stages(pipeline, tool)
                .into_iter()
                .map(move |entry| (tool, entry.id, entry.value))
        })
        .collect();
    if mapped.is_empty() {
        return;
    }
    let own_id = pipeline.get("id").and_then(Value::as_str);
    // A file with this Pipeline's own id is a copy of it (the temporary file `create stage`
    // checks before it replaces the Pipeline), not another Pipeline.
    let siblings: Vec<&(String, Value)> = siblings
        .iter()
        .filter(|(_, sibling)| sibling.get("id").and_then(Value::as_str) != own_id)
        .collect();
    for (tool, id, stage) in &mapped {
        let mut wanted = vec![(*id).to_owned()];
        wanted.extend(
            stage
                .get("outputs")
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
                .map(|(table, _)| format!("{id}--{table}")),
        );
        let holder = siblings.iter().find(|(_, sibling)| {
            let taken = names_taken(sibling);
            wanted.iter().any(|name| taken.contains(name))
        });
        if let Some((file, _)) = holder {
            errors.push(problem(
                "CLY-STAGE-ID-TAKEN",
                at(*tool, id, ""),
                crate::diagnostics::dynamic_message(
                    format!(
                        "The stage id, or one of its output ids <stage>--<table>, is taken by {file} in this bundle: a stage id names its state, so it is used once."
                    ),
                    "The stage id, or one of its output ids <stage>--<table>, is taken by another Pipeline file of this bundle.",
                ),
            ));
        }
    }
    // With destinations of their own, what one stage reads of another is judged by where each is
    // written rather than by where the extraction writes.
    let apart = declares_destinations(pipeline);
    for (tool, id, stage) in &mapped {
        let Some(map) = stage.as_object() else {
            continue;
        };
        // The shape of the inputs is reported by the stage's own check.
        let read = inputs(*tool, id, map, &mut Vec::new());
        for (index, input) in read.iter().enumerate() {
            let Some(named) = &input.pipeline else {
                continue;
            };
            if apart && writer_of(pipeline, input).is_some() {
                continue;
            }
            // A stage or table this file does not have is refused by the stage's own check.
            if names_a_table(pipeline, input)
                && !reads_same_store(pipeline, &siblings, named, &input.stream)
            {
                let message = if input.stage.is_some() {
                    "The input's table is written below another prefix than this Pipeline's extraction: give the stage that writes it the same output.prefix, or none when extract writes none."
                } else {
                    "An input of another Pipeline names a Pipeline of this bundle that selects the stream, or an output <stage>--<table>, written to this Pipeline's destination store and prefix."
                };
                errors.push(problem(
                    "CLY-STAGE-INPUT-ELSEWHERE",
                    input_at(*tool, id, index, elsewhere_field(input)),
                    message,
                ));
            }
        }
        if apart {
            check_one_store(pipeline, *tool, id, &read, errors);
        }
    }
    let Some(origin) = origin else { return };
    let origin_id = origin.get("pipeline_id").and_then(Value::as_str);
    let origin_store = origin.get("bucket").or_else(|| origin.get("path"));
    let belongs = siblings.iter().find(|(_, sibling)| {
        let id = sibling.get("id").and_then(Value::as_str);
        id.is_some()
            && id == origin_id
            && id != own_id
            && store_of(sibling) == origin_store
            && origin_store.is_some()
    });
    if let Some((file, _)) = belongs {
        let (tool, id, _) = mapped[0];
        errors.push(problem(
            "CLY-STAGE-BELONGS-IN-ORIGIN",
            at(tool, id, ""),
            crate::diagnostics::dynamic_message(
                format!(
                    "This Pipeline reads the committed view of a Pipeline of the same bundle, on the same store: write the stage in {file}, the Pipeline it reads."
                ),
                "This Pipeline reads the committed view of a Pipeline of the same bundle, on the same store: write the stage in the Pipeline it reads.",
            ),
        ));
    }
}
