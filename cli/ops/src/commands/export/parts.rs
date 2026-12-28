//! What a part names of the tables of a Pipeline, `raw`, `transformed` and `enriched`, each whole
//! or one table of it, and which tables an export of the Pipeline alone leaves out.

use super::*;
use clyote_runtime::pipeline_arg::{self, shell_word};
use clyote_runtime::suggest::Asked;
use serde_json::Value;

/// The parts, by the word a person types, the step that makes them and the tool of its stages.
const PARTS: [(&str, &str, Option<Tool>); 3] = [
    ("raw", "extract", None),
    ("transformed", "transform", Some(Tool::Transform)),
    ("enriched", "enrich", Some(Tool::Enrich)),
];

/// The tables an export of the Pipeline alone does not write, and the line that says so.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct LeftOut {
    pub(super) tables: Vec<String>,
    pub(super) message: String,
}

/// An export after its part is read: the arguments that name its tables, and the stages after the
/// first whose tables are exported too.
pub(super) struct Resolved {
    pub(super) args: ExportArgs,
    pub(super) more: Vec<String>,
}

/// The stages of `tool` and the tables each writes.
fn written(document: &Value, tool: Tool) -> Vec<(&str, Vec<&str>)> {
    stages(document, tool)
        .into_iter()
        .map(|entry| {
            let tables: Vec<&str> = entry.value["outputs"]
                .as_object()
                .map(|outputs| outputs.keys().map(String::as_str).collect())
                .unwrap_or_default();
            (entry.id, tables)
        })
        .filter(|(_, tables)| !tables.is_empty())
        .collect()
}

/// The words of the command that writes what `asked` names the way this export was asked to.
fn way(args: &ExportArgs) -> String {
    match &args.out {
        Some(out) => format!(" --out {}", shell_word(&out.display().to_string())),
        None if args.jsonl => " --jsonl".to_owned(),
        None => String::new(),
    }
}

/// Whether the stages `ids` of `tool` write where one export reads them all: none has a
/// destination of its own, and all have the same placement.
fn in_one_place(document: &Value, tool: Tool, ids: &[&str]) -> bool {
    let placed = |id: &str| {
        let stage = &document[tool.key()][id];
        (
            stage.get("destination"),
            stage.pointer("/output/prefix"),
            stage.pointer("/output/raw_path"),
        )
    };
    ids.iter().all(|id| {
        let (destination, prefix, raw_path) = placed(id);
        destination.is_none() && (prefix, raw_path) == (placed(ids[0]).1, placed(ids[0]).2)
    })
}

/// What an export of the Pipeline alone leaves out: the tables of its stages.
fn left_out(document: &Value, asked: Asked<'_>, way: &str) -> Option<LeftOut> {
    let mut tables = Vec::new();
    let mut commands = Vec::new();
    for (part, _, tool) in PARTS {
        let Some(tool) = tool else { continue };
        let before = tables.len();
        for (_, names) in written(document, tool) {
            tables.extend(names.into_iter().map(|name| format!("{part}.{name}")));
        }
        if tables.len() > before {
            commands.push(format!("{}{way}", asked.export(part)));
        }
    }
    let them = match tables.len() {
        0 => return None,
        1 => "it",
        _ => "them",
    };
    let message = format!(
        "Not exported: {}. Add {them} with {}",
        tables.join(", "),
        commands.join(" and ")
    );
    Some(LeftOut { tables, message })
}

/// Reads the part that `args` name, when they name one, into the stage and the stream that hold
/// its tables. `--tables` says it; so does a `--stream` with a part's word that no stream of the
/// Pipeline has as its name.
pub(super) fn resolve(
    args: &ExportArgs,
    loaded: &clyote_core::ValidatedConfiguration,
    document: &Value,
    json: bool,
) -> Result<Resolved, Exit> {
    let mut args = args.clone();
    let name = pipeline_arg::shown(&args.pipeline);
    let asked = Asked::Pipeline {
        name: &name,
        sample: args.sample_folder.is_some(),
    };
    let way = way(&args);
    let listed = |stream: &str| {
        loaded
            .plan
            .selected_stream_descriptors()
            .iter()
            .any(|descriptor| {
                descriptor.stream_key == stream || stream_label(&descriptor.stream_key) == stream
            })
    };
    let part_word = |text: &str| {
        let word = text.split_once('.').map_or(text, |(word, _)| word);
        PARTS.iter().any(|(part, ..)| *part == word)
    };
    let named = match (&args.tables, &args.stage, &args.stream) {
        (Some(tables), ..) => Some(tables.clone()),
        (None, None, Some(stream)) if part_word(stream) && !listed(stream) => Some(stream.clone()),
        (None, None, None) => {
            args.left_out = left_out(document, asked, &way);
            None
        }
        _ => None,
    };
    let done = |args| {
        Ok(Resolved {
            args,
            more: Vec::new(),
        })
    };
    let Some(text) = named else {
        return done(args);
    };
    args.stream = None;
    let refuse = |args: &ExportArgs, message: String| -> Result<Resolved, Exit> {
        Err(emit_error(
            args,
            json,
            EXIT_USAGE,
            "export_stream_unknown",
            Some(&message),
        ))
    };
    let (word, table) = match text.split_once('.') {
        Some((word, table)) => (word, Some(table)),
        None => (text.as_str(), None),
    };
    let whole =
        |part: &str| table.map_or_else(|| part.to_owned(), |table| format!("{part}.{table}"));
    let Some(&(part, _, tool)) = PARTS.iter().find(|(part, ..)| *part == word) else {
        let message = match PARTS.iter().find(|(_, step, _)| *step == word) {
            Some((part, step, _)) => format!(
                "`{step}` is a step; its tables are in `{part}`: {}{way}",
                asked.export(&whole(part))
            ),
            None => format!(
                "`{word}` names no tables: they are `raw`, `transformed` and `enriched`. This lists them: {}",
                asked.list()
            ),
        };
        return refuse(&args, message);
    };
    let Some(tool) = tool else {
        args.stream = table.map(str::to_owned);
        return done(args);
    };
    let stages = written(document, tool);
    // The export of one stage, which the old form names: the way out when a part cannot be read
    // as one.
    let sample = if args.sample_folder.is_some() {
        " --sample"
    } else {
        ""
    };
    let of_stage = |id: &str| {
        format!(
            "{} export pipeline {}{sample}",
            clyote_core::product::command::CLI,
            shell_word(&format!("{name}.{id}"))
        )
    };
    if let Some(table) = table {
        let writers: Vec<&str> = stages
            .iter()
            .filter(|(_, tables)| tables.contains(&table))
            .map(|(id, _)| *id)
            .collect();
        return match writers.as_slice() {
            [id] => {
                args.stage = Some((*id).to_owned());
                args.stream = Some(table.to_owned());
                done(args)
            }
            [] => {
                let elsewhere = PARTS.iter().find(|(_, _, other)| {
                    other.is_some_and(|other| {
                        written(document, other)
                            .iter()
                            .any(|(_, tables)| tables.contains(&table))
                    })
                });
                let message = match elsewhere {
                    Some((other, ..)) => format!(
                        "No table is named `{part}.{table}`; it is `{other}.{table}`: {}{way}",
                        asked.export(&format!("{other}.{table}"))
                    ),
                    None => format!(
                        "No table is named `{part}.{table}`. This lists the tables: {}",
                        asked.list()
                    ),
                };
                refuse(&args, message)
            }
            [first, ..] => {
                let message = format!(
                    "Two stages write `{table}`: export one stage at a time: {} --stream {}{way}",
                    of_stage(first),
                    shell_word(table)
                );
                refuse(&args, message)
            }
        };
    }
    let ids: Vec<&str> = stages.iter().map(|(id, _)| *id).collect();
    let Some((first, rest)) = ids.split_first() else {
        let message = format!(
            "This Pipeline has no `{part}` table. This lists its tables: {}",
            asked.list()
        );
        return refuse(&args, message);
    };
    let mut tables: Vec<&str> = stages
        .iter()
        .flat_map(|(_, tables)| tables.clone())
        .collect();
    let count = tables.len();
    tables.sort_unstable();
    tables.dedup();
    if !rest.is_empty() && (tables.len() < count || !in_one_place(document, tool, &ids)) {
        let message = format!(
            "`{part}` holds the tables of {} stages that one export cannot write: export one stage at a time: {}{way}",
            ids.len(),
            of_stage(first)
        );
        return refuse(&args, message);
    }
    args.stage = Some((*first).to_owned());
    let more = rest.iter().map(|id| (*id).to_owned()).collect();
    Ok(Resolved { args, more })
}
