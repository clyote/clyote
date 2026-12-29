//! `pipeline` written as NAME.PART, as `-s` and the position of `clyote` take it: read with the
//! CLI's own rule and turned into the arguments of the tool, before anything is judged. The call is
//! then the same as one that gives them, under the same guard.
use clyote_core::transform::{Tool as StageTool, stages};
use clyote_runtime::pipeline_arg::{Part, part, split};
use serde_json::{Map, Value};
use std::path::Path;

use crate::confine::{ARGUMENT_INVALID, Refusal};
use crate::guard;
use crate::tools::{Kind, Server, Tool, pointer};

/// The arguments of a call of `tool` whose `pipeline` names a part, with the name alone under
/// `pipeline` and the part under `stage`, `step` or `stream`. `None` where it names no part.
pub(crate) fn arguments(
    server: &Server,
    tool: &Tool,
    given: &Map<String, Value>,
) -> Result<Option<Map<String, Value>>, Refusal> {
    let takes = |name: &str, kind: fn(&Kind) -> bool| {
        tool.properties
            .iter()
            .any(|property| property.name == name && kind(&property.kind))
    };
    if !takes("pipeline", |kind| matches!(kind, Kind::Pipeline(_))) {
        return Ok(None);
    }
    let Some(text) = given.get("pipeline").and_then(Value::as_str) else {
        return Ok(None);
    };
    let places = crate::location::places(server.workdir.root());
    let (written, word) = split(&places, &places.pipelines(), text);
    let argument = pointer("pipeline");
    // The list comes before anything is read: a Pipeline that is not on it is answered the same
    // whether or not it is there.
    let may_name_a_part = Path::new(text).extension().is_some_and(|extension| {
        !["yaml", "yml", "json"]
            .iter()
            .any(|document| extension.eq_ignore_ascii_case(document))
    });
    if may_name_a_part {
        let named = guard::pipeline_path(server, written);
        let named = server
            .workdir
            .file(&named.display().to_string(), &argument)
            .unwrap_or(named);
        guard::on_pipeline_list(server, &named, &argument)?;
    }
    let Some(word) = word else {
        return Ok(None);
    };
    let refuse = |message: String| Refusal::new(ARGUMENT_INVALID, &argument, message);
    // Judged before it is read: its stages and streams say what the word means.
    let file = guard::pipeline_path(server, written);
    let file = server
        .workdir
        .file(&file.display().to_string(), &argument)?;
    guard::listed(server, &file, &argument)?;
    let document = clyote_core::read_document_value(&file, "pipeline").unwrap_or(Value::Null);
    let found = part(&document, written, word).map_err(refuse)?;

    let run = tool.name == "run";
    let stage = takes("stage", |kind| matches!(kind, Kind::Text));
    // Only a `stream` of one name is a part; the list of the manifest tools is not.
    let stream = takes("stream", |kind| matches!(kind, Kind::Text));
    let only = |of: StageTool| match stages(&document, of).as_slice() {
        [one] => Ok(one.id.to_owned()),
        [] => Err(refuse(format!(
            "pipeline {written} has no {} stage.",
            of.key()
        ))),
        _ => Err(refuse(format!(
            "`{text}` names more than one stage: give `pipeline` as `{written}` and `stage` as one of them."
        ))),
    };
    let target = match found {
        Part::Extract if run => Some(("step", "extract".to_owned())),
        // The extraction is what `export` reads without a stage.
        Part::Extract if stage && stream => None,
        Part::Tool(of) if run => Some(("step", of.key().to_owned())),
        Part::Tool(of) if stage => Some(("stage", only(of)?)),
        Part::Stage(id) if stage => Some(("stage", id)),
        // SQL and `clyote export` name tables by these words; a tool takes a stage or a stream.
        Part::Word(ref word) if stream && names_tables(word) => {
            return Err(refuse(format!(
                "`{text}` names tables, which `{}` does not take in `pipeline`: give `pipeline` as `{written}`, with `stage` or `stream`.",
                tool.name
            )));
        }
        Part::Stream(name) | Part::Word(name) if stream => Some(("stream", name)),
        Part::Word(id) if stage && !run => Some(("stage", id)),
        _ if run => {
            return Err(refuse(format!(
                "`run` takes the extraction and the stages of a Pipeline, and `{text}` is neither: it cannot run one stream alone."
            )));
        }
        _ if stage => {
            return Err(refuse(format!(
                "`{}` works on a stage, and `{text}` is not one.",
                tool.name
            )));
        }
        _ if stream => {
            return Err(refuse(format!(
                "`{}` works on a stream, and `{text}` is not one.",
                tool.name
            )));
        }
        _ => {
            return Err(refuse(format!(
                "`{}` works on a whole Pipeline: give `pipeline` as `{written}`.",
                tool.name
            )));
        }
    };
    let mut split = given.clone();
    split.insert("pipeline".to_owned(), Value::from(written));
    if let Some((name, value)) = target {
        // `run` says one part, by `stage` or by `step`; `export` takes a stream of a stage.
        let taken = given.contains_key(name)
            || (run && (given.contains_key("stage") || given.contains_key("step")))
            || (stage && name == "stream" && given.contains_key("stage"));
        if taken {
            return Err(refuse(format!(
                "Name the part once: `{text}` in `pipeline` already names it."
            )));
        }
        split.insert(name.to_owned(), Value::from(value));
    }
    Ok(Some(split))
}

/// Whether `word` names the tables of a step: `raw`, `transformed` or `enriched`, with or without
/// a table after it.
fn names_tables(word: &str) -> bool {
    let step = word.split('.').next().unwrap_or(word);
    ["raw", "transformed", "enriched"].contains(&step)
}
