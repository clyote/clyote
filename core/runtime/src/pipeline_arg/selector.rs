//! `-s PIPELINE[.PART]`: which pipeline a command works on, and which part of it. This is the one
//! parser and the one resolver of the selector. The position of a command is its short form.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clyote_core::product::env::PIPELINE_FILE;
use clyote_core::transform::{Tool, stages};
use serde_json::Value;

use super::{PipelineName, Places, Selection, refuse_unknown, select};
use crate::exit::EXIT_USAGE;
use crate::suggest::Asked;

const CLI: &str = clyote_core::product::command::CLI;

/// The `-s` option of a command, beside its position.
#[derive(clap::Args, Clone, Debug, Default)]
pub struct Selector {
    /// The pipeline, or a part of it as PIPELINE.PART: extract, transform, enrich, a stage or a stream.
    #[arg(
        short = 's',
        long = "select",
        value_name = "PIPELINE[.PART]",
        num_args = 1..,
        action = clap::ArgAction::Append,
        conflicts_with = "name",
        hide = true
    )]
    pub select: Vec<String>,
}

/// What a command takes of a selection, with the slot of the option that names the same part.
pub enum Takes<'a> {
    /// The whole pipeline.
    Whole,
    /// One stage: the slot of `--stage`.
    Stage(&'a mut Option<String>),
    /// One stream: the slot of `--stream`.
    Stream(&'a mut Option<String>),
    /// One stage or one stream. A stream beside a stage is a table of that stage. The text, of a
    /// command that exports, is the options of `export` that a command for the tables of every
    /// stage keeps.
    StageOrStream(
        &'a mut Option<String>,
        &'a mut Option<String>,
        Option<&'a str>,
    ),
}

/// A part of a pipeline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Part {
    /// The extraction.
    Extract,
    /// Every stage of one tool.
    Tool(Tool),
    /// A stage, by its id.
    Stage(String),
    /// A stream, by its name.
    Stream(String),
    /// A word that is no stage and no stream the pipeline lists: a stream of the manifest, or a
    /// mistake.
    Word(String),
}

/// One pipeline of a selection: its document, and the parts named. No part is the whole.
#[derive(Debug)]
pub struct Chosen {
    /// The pipeline as it was written: its name, or its file.
    pub name: String,
    pub path: PathBuf,
    /// Each part, with the selector that named it.
    pub parts: Vec<(Part, String)>,
}

/// Why a selection is refused.
#[derive(Debug, PartialEq, Eq)]
pub enum Refused {
    /// No pipeline has the name.
    Unknown { name: String, names: Vec<String> },
    /// What to say.
    Said(String),
}

impl Refused {
    /// Prints the refusal as a usage error and returns its exit code.
    pub fn print(&self, json: bool) -> ExitCode {
        match self {
            Self::Unknown { name, names } => refuse_unknown(name, names, json),
            Self::Said(message) => say(message, json),
        }
        ExitCode::from(EXIT_USAGE)
    }
}

fn say(message: &str, json: bool) {
    if json {
        eprintln!(
            "{}",
            serde_json::json!({"error": "usage", "message": message})
        );
    } else {
        eprintln!("{}", crate::view::refusal(&format!("error: {message}")));
    }
}

/// One value of the selector: the pipeline as it is written, and the part after it. The longest
/// pipeline name the value starts with wins, so a name with a dot is read whole. A parent process
/// that checked a file names it in [`PIPELINE_FILE`], and that file comes before both.
#[must_use]
pub fn split<'a>(
    places: &Places,
    known: &BTreeMap<String, PathBuf>,
    value: &'a str,
) -> (&'a str, Option<&'a str>) {
    let checked = std::env::var(PIPELINE_FILE).ok();
    split_after(checked.as_deref(), value).unwrap_or_else(|| split_found(places, known, value))
}

/// `value` split after the file `checked`, when it is that file or a part of it. What lies on the
/// disk is not asked: a file called `orders.yaml.extract` is not the part `extract`.
fn split_after<'a>(checked: Option<&str>, value: &'a str) -> Option<(&'a str, Option<&'a str>)> {
    let checked = checked.filter(|file| !file.is_empty())?;
    let rest = value.strip_prefix(checked)?;
    if rest.is_empty() {
        return Some((value, None));
    }
    let part = rest.strip_prefix('.')?;
    Some((&value[..checked.len()], Some(part)))
}

/// [`split`] by the names and the files there are.
fn split_found<'a>(
    places: &Places,
    known: &BTreeMap<String, PathBuf>,
    value: &'a str,
) -> (&'a str, Option<&'a str>) {
    // A file of the folder one is in, or of the project found above it.
    let is_file = |file: &str| Path::new(file).is_file() || places.project.join(file).is_file();
    if known.contains_key(value) || is_file(value) {
        return (value, None);
    }
    let named = known
        .keys()
        .filter(|name| {
            value
                .strip_prefix(name.as_str())
                .and_then(|rest| rest.strip_prefix('.'))
                // `orders.yaml` is a file that is not there, not a part of `orders`.
                .is_some_and(|part| !["yaml", "yml", "json"].contains(&part))
        })
        .map(String::len)
        .max();
    if let Some(end) = named {
        return (&value[..end], Some(&value[end + 1..]));
    }
    // A file with a part after it.
    for extension in [".yaml.", ".yml.", ".json."] {
        if let Some(at) = value.find(extension) {
            let end = at + extension.len() - 1;
            if is_file(&value[..end]) {
                return (&value[..end], Some(&value[end + 1..]));
            }
        }
    }
    (value, None)
}

/// Whether the pipeline `document` lists the stream `text`, by name or `namespace/name`.
fn lists_stream(document: &Value, text: &str) -> bool {
    [
        document.get("streams"),
        document.pointer("/extract/streams"),
    ]
    .into_iter()
    .flatten()
    .filter_map(Value::as_array)
    .flatten()
    .any(|stream| {
        let name = stream.get("name").and_then(Value::as_str);
        let namespace = stream.get("namespace").and_then(Value::as_str);
        name == Some(text)
            || namespace
                .zip(name)
                .is_some_and(|(namespace, name)| text == format!("{namespace}/{name}"))
    })
}

/// What the word `text` after `pipeline.` names. A word with two meanings is refused with a way
/// to say each.
pub fn part(document: &Value, pipeline: &str, text: &str) -> Result<Part, String> {
    let ids = |tool: Tool| -> Vec<&str> {
        stages(document, tool)
            .into_iter()
            .map(|entry| entry.id)
            .collect()
    };
    let staged = Tool::ALL
        .into_iter()
        .find(|tool| ids(*tool).contains(&text));
    let tool = Tool::ALL.into_iter().find(|tool| tool.key() == text);
    if text == "extract" || tool.is_some() {
        // A stage with the name of a step means the step only when it is all of it.
        if let Some(staged) = staged
            && tool.is_none_or(|tool| tool != staged || ids(tool).len() > 1)
        {
            return Err(format!(
                "`{pipeline}.{text}` is a stage and a step: write `{pipeline}.{}.{text}` for the \
                 stage.",
                staged.key()
            ));
        }
        return Ok(tool.map_or(Part::Extract, Part::Tool));
    }
    if let Some(stream) = text.strip_prefix("extract.") {
        return Ok(Part::Stream(stream.to_owned()));
    }
    for tool in Tool::ALL {
        if let Some(stage) = text
            .strip_prefix(tool.key())
            .and_then(|rest| rest.strip_prefix('.'))
        {
            return Ok(Part::Stage(stage.to_owned()));
        }
    }
    match (staged, lists_stream(document, text)) {
        (Some(tool), true) => Err(format!(
            "`{pipeline}.{text}` is a stage and a stream: write `{pipeline}.{}.{text}` for the \
             stage or `{pipeline}.extract.{text}` for the stream.",
            tool.key()
        )),
        (Some(_), false) => Ok(Part::Stage(text.to_owned())),
        (None, true) => Ok(Part::Stream(text.to_owned())),
        (None, false) => Ok(Part::Word(text.to_owned())),
    }
}

/// How the stage `id` of the pipeline `document` is written after the name of its pipeline: its id,
/// or `transform.ID` or `enrich.ID` where the id alone is a stream or a step too.
#[must_use]
pub fn stage_word(document: &Value, id: &str) -> String {
    if matches!(part(document, "", id), Ok(Part::Stage(_) | Part::Word(_))) {
        return id.to_owned();
    }
    Tool::ALL
        .into_iter()
        .find(|tool| stages(document, *tool).iter().any(|entry| entry.id == id))
        .map_or_else(|| id.to_owned(), |tool| format!("{}.{id}", tool.key()))
}

/// [`stage_word`] of the pipeline at `path`: the id where it cannot be read.
#[must_use]
pub fn stage_word_at(path: &Path, id: &str) -> String {
    clyote_core::read_document_value(path, "pipeline")
        .map_or_else(|_| id.to_owned(), |document| stage_word(&document, id))
}

/// The pipelines the selector values name, each once, in the order they were first named.
pub fn choose(places: &Places, values: &[String]) -> Result<Vec<Chosen>, Refused> {
    let known = places.pipelines();
    let mut chosen: Vec<(Chosen, bool)> = Vec::new();
    for value in values {
        let (written, text) = split(places, &known, value);
        let path = match select(places, Some(written)) {
            Selection::Named(path) => path,
            Selection::Unknown { name, names } => return Err(Refused::Unknown { name, names }),
            _ => unreachable!("an argument selects a file or a name"),
        };
        let at = chosen
            .iter()
            .position(|(one, _)| one.path == path)
            .unwrap_or_else(|| {
                chosen.push((
                    Chosen {
                        name: written.to_owned(),
                        path: path.clone(),
                        parts: Vec::new(),
                    },
                    false,
                ));
                chosen.len() - 1
            });
        let (one, whole) = &mut chosen[at];
        match text {
            None => *whole = true,
            Some(text) => {
                // A document that cannot be read is reported by the load of the command.
                let document = document_of(&path);
                let found = part(&document, written, text).map_err(Refused::Said)?;
                if !one.parts.iter().any(|(known, _)| *known == found) {
                    one.parts.push((found, value.clone()));
                }
            }
        }
    }
    Ok(chosen
        .into_iter()
        .map(|(mut one, whole)| {
            if whole {
                one.parts.clear();
            }
            one
        })
        .collect())
}

/// Whether one export reads the tables of every stage of `tool` together: none writes to a
/// destination of its own, all place their tables alike, and no two write a table of one name. A
/// stage with no table takes no part.
#[must_use]
pub fn one_export_reads(document: &Value, tool: Tool) -> bool {
    let mut tables = std::collections::BTreeSet::new();
    let mut places = Vec::new();
    for entry in stages(document, tool) {
        let Some(outputs) = entry.value["outputs"]
            .as_object()
            .filter(|outputs| !outputs.is_empty())
        else {
            continue;
        };
        if !outputs.keys().all(|table| tables.insert(table.as_str())) {
            return false;
        }
        places.push((
            entry.value.get("destination"),
            entry.value.pointer("/output/prefix"),
            entry.value.pointer("/output/raw_path"),
        ));
    }
    places.len() < 2
        || places
            .iter()
            .all(|place| place.0.is_none() && (place.1, place.2) == (places[0].1, places[0].2))
}

fn document_of(path: &Path) -> Value {
    clyote_core::documents::read_document_value(path, "pipeline").unwrap_or(Value::Null)
}

/// Puts the one part of `chosen` where `takes` wants it.
fn fill(takes: Takes<'_>, chosen: &Chosen, command: &str) -> Result<(), String> {
    let [(found, written)] = chosen.parts.as_slice() else {
        if chosen.parts.is_empty() {
            return Ok(());
        }
        let named: Vec<&str> = chosen
            .parts
            .iter()
            .map(|(_, written)| written.as_str())
            .collect();
        return Err(format!(
            "`{CLI} {command}` takes one part at a time: {} were named.",
            named.join(", ")
        ));
    };
    let put = |slot: &mut Option<String>, value: &str| {
        if slot.is_some() {
            return Err(format!(
                "name the part once: `{written}` already names it, without the option."
            ));
        }
        *slot = Some(value.to_owned());
        Ok(())
    };
    // `all` is the command that takes every stage of the tool at once, when there is one.
    let only = |tool: Tool, all: Option<String>| -> Result<String, String> {
        let document = document_of(&chosen.path);
        let ids: Vec<&str> = stages(&document, tool)
            .into_iter()
            .map(|entry| entry.id)
            .collect();
        match ids.as_slice() {
            [one] => Ok((*one).to_owned()),
            [] => Err(format!(
                "pipeline {} has no {} stage.",
                chosen.name,
                tool.key()
            )),
            many => Err(format!(
                "`{written}` names {} stages: name one ({}).{}",
                many.len(),
                many.iter()
                    .map(|id| format!("{}.{id}", chosen.name))
                    .collect::<Vec<_>>()
                    .join(", "),
                all.map(|all| format!("\nTheir tables together: {all}"))
                    .unwrap_or_default()
            )),
        }
    };
    let no_stage = || format!("`{CLI} {command}` works on a stage: `{written}` is not one.");
    let no_stream = || format!("`{CLI} {command}` works on a stream: `{written}` is not one.");
    match takes {
        Takes::Whole => Err(format!(
            "`{CLI} {command}` works on a whole pipeline: `{written}` names a part of it."
        )),
        Takes::Stage(slot) => match found {
            Part::Stage(id) | Part::Word(id) => put(slot, id),
            Part::Tool(tool) => put(slot, &only(*tool, None)?),
            Part::Extract | Part::Stream(_) => Err(no_stage()),
        },
        Takes::Stream(slot) => match found {
            Part::Stream(name) | Part::Word(name) => put(slot, name),
            Part::Extract | Part::Tool(_) | Part::Stage(_) => Err(no_stream()),
        },
        Takes::StageOrStream(stage, stream, options) => match found {
            Part::Stage(id) => put(stage, id),
            Part::Tool(tool) => {
                let tables = match tool {
                    Tool::Transform => "transformed",
                    Tool::Enrich => "enriched",
                };
                let asked = Asked::Pipeline {
                    name: &chosen.name,
                    sample: false,
                };
                let all = options
                    .filter(|_| one_export_reads(&document_of(&chosen.path), *tool))
                    .map(|options| format!("{}{options}", asked.export(tables)));
                put(stage, &only(*tool, all)?)
            }
            Part::Stream(name) | Part::Word(name) => {
                if stage.is_some() {
                    return Err(format!(
                        "name the part once: `--stage` is there beside `{written}`."
                    ));
                }
                put(stream, name)
            }
            // The extraction is what is there without a stage.
            Part::Extract => Ok(()),
        },
    }
}

/// The commands that read a Pipeline and nothing it keeps: they work on any published one.
const READS_THE_DOCUMENT_ONLY: [&str; 6] = [
    "validate pipeline",
    "transform validate",
    "enrich validate",
    "list streams",
    "show pipeline",
    "run pipeline --sample",
];

impl PipelineName {
    /// What the command line wrote of the selector: the values of `-s`, or the position.
    #[must_use]
    pub fn values(&self) -> Vec<String> {
        if self.selector.select.is_empty() {
            self.name.iter().cloned().collect()
        } else {
            self.selector.select.clone()
        }
    }

    /// Sets `pipeline` from `-s`, the position or `--pipeline`, or from the only pipeline there is, and puts the part that was named where `takes` says. `command` is the
    /// command's words, such as `run` or `ops repartition`.
    pub fn choose_into(
        &self,
        pipeline: &mut Option<PathBuf>,
        takes: Takes<'_>,
        command: &str,
        json: bool,
    ) -> Result<(), ExitCode> {
        let by_option = pipeline.is_some();
        if by_option && !self.selector.select.is_empty() {
            return Err(Refused::Said(
                "`--pipeline` and `-s` both name the pipeline: give one.".to_owned(),
            )
            .print(json));
        }
        let values = if by_option { Vec::new() } else { self.values() };
        if values.is_empty() {
            self.select_into(pipeline, json)?;
        } else {
            let places = Places::of_values(&values, json)?;
            let mut chosen = choose(&places, &values).map_err(|refused| refused.print(json))?;
            if chosen.len() > 1 {
                let named: Vec<&str> = chosen.iter().map(|one| one.name.as_str()).collect();
                return Err(Refused::Said(format!(
                    "`{CLI} {command}` works on one pipeline at a time: {} were named.",
                    named.join(", ")
                ))
                .print(json));
            }
            let one = chosen.remove(0);
            fill(takes, &one, command).map_err(|message| Refused::Said(message).print(json))?;
            *pipeline = Some(one.path);
        }
        if !READS_THE_DOCUMENT_ONLY.contains(&command)
            && let Some(refusal) = pipeline
                .as_deref()
                .and_then(crate::config_location::local_state_refusal)
        {
            return Err(refusal.exit(json));
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "../../tests/unit/pipeline_arg/selector.rs"]
mod tests;
