//! What an agent reads first of a result: the status, the rows, the cause of a failure and the
//! next step. Digests and memory estimates are left out unless the call asks for `details`.
use std::path::Path;

use clyote_core::commit::stream_label;
use clyote_core::execution::SourceHttpDiagnostic;
use clyote_core::secrets::named_variable;
use clyote_core::transform::{Tool, stages as stages_of, unlabelled};
use clyote_runtime::config_location::Location;
use clyote_runtime::exit::EXIT_RETRY_LATER;
use serde_json::{Map, Value, json};

use super::{Called, Reply, Server, Tool as ServerTool, WRITE, run};
use crate::confine::ARGUMENT_INVALID;
use crate::guard;
use crate::report::output_codes;

/// The keys that lead the text of a result, in this order.
pub(crate) const LEADING: [&str; 7] = [
    "status",
    "rows",
    "rows_total",
    "sample",
    "cause",
    "stages",
    "next",
];

/// The argument that keeps the digests and estimates of a result.
pub(super) const DETAILS: &str = "details";

/// The advice to sample, which [`for_the_person`] replaces where `sample` refuses the source.
const VALIDATE_THEN_SAMPLE: &str = "Call validate, then sample.";
const SAMPLE_NEXT: &str = "Call sample.";

/// The code of a run whose extraction committed and a stage failed.
const RUN_STAGE_FAILED: &str = "CLY-RUN-STAGE-FAILED";
/// The code of a `query` or an `export` of a sample that was never made.
const SAMPLE_NOT_FOUND: &str = "CLY-SAMPLE-NOT-FOUND";
/// The code of `status` and its like where no run has written yet.
const NOTHING_COMMITTED: &str = "pipeline_not_found";
/// The code of a run of an enrich stage that was not allowed to spend.
const ENRICH_NOT_ALLOWED: &str = "CLY-RUN-ENRICH-NOT-ALLOWED";
/// The codes of a secret that the command could not read.
const SECRET_UNREAD: [&str; 2] = ["CLY-SECRET-BACKEND-UNAVAILABLE", "CLY-EXECUTION-SECRET"];
/// The next step after a run.
const RUN_THEN: &str = "Call status to see what is committed, or export to read the rows.";
/// The same where `export` and `query` do not read the destination.
const RUN_THEN_IN_PLACE: &str = "Call status to see what is committed. `export` and `query` read only a `local`, `gcs`, `s3`, `azure_blob`, `duckdb` or `postgres` destination: the person reads the rows in the destination itself, such as the tables of the database it names.";
/// The next step after a failure that has a cause.
const FIX_THE_CAUSE: &str = "Fix the cause, then call this tool again.";
/// What is said of a run or a repair that may or may not have written, as the skill and the
/// `diagnose_run` prompt say it.
const RECONCILE_FIRST: &str = "The commit outcome is unknown: the run may or may not have written. Do not call `run` or `repair` to write. Ask the person to reconcile the destination first; `repair` with `plan` writes nothing and shows what a repair would do.";
/// The code of a request to the source that failed.
const SOURCE_HTTP: &str = "CLY-SOURCE-HTTP";
/// The code a failed `sample` of a stage gets when its command names none.
const STAGE_SAMPLE_FAILED: &str = "CLY-MCP-STAGE-SAMPLE-FAILED";

/// What the Pipeline of a call says about its enrich stages, for the `next` of its result.
#[derive(Default)]
struct EnrichStages {
    /// The enrich stages the call is about: the one it names, or every one.
    ids: Vec<String>,
    /// Each classification of those whose labels are not written: the stage and the operation.
    unlabelled: Vec<(String, String)>,
    /// A call that pays their model would be refused: the server has no approved digest of the
    /// Pipeline as it is.
    unapproved: bool,
}

impl EnrichStages {
    /// Read them from the Pipeline file `path` of a call of tool `name`; `pin` is the
    /// digest the server has as the operator's approval. None for a tool whose `next` does not
    /// depend on them, or a Pipeline that cannot be read.
    fn of(name: &str, path: &Path, arguments: &Map<String, Value>, pin: Option<&str>) -> Self {
        let pays = matches!(name, "run" | "enrich_propose_taxonomy");
        let wanted = (pays || matches!(name, "validate" | "create_stage"))
            && !matches!(
                arguments.get("step").and_then(Value::as_str),
                Some("extract" | "transform")
            );
        let Some(document) = wanted
            .then(|| clyote_core::read_document_value(path, "pipeline").ok())
            .flatten()
        else {
            return Self::default();
        };
        let directory = path.parent().unwrap_or(Path::new("."));
        // `stage` of the other tools is the one stage they are about.
        let named = (name != "create_stage")
            .then(|| arguments.get("stage")?.as_str())
            .flatten();
        let mut found = Self::default();
        for stage in stages_of(&document, Tool::Enrich) {
            if named.is_some_and(|named| named != stage.id) {
                continue;
            }
            found.ids.push(stage.id.to_owned());
            for operation in unlabelled(&document, directory, stage.id) {
                found
                    .unlabelled
                    .push((stage.id.to_owned(), operation.to_owned()));
            }
        }
        found.unapproved = pays
            && !found.ids.is_empty()
            && !std::fs::read(path).is_ok_and(|bytes| {
                let digest = clyote_core::digest::sha256_hex(&bytes);
                pin.is_some_and(|pin| pin.eq_ignore_ascii_case(&digest))
            });
        found
    }

    /// What comes before a person is asked to consent to a call the server would refuse: said by
    /// the plan of such a call and by the answer that waits for `confirm`.
    fn approval_first(&self, status: &str, arguments: &Map<String, Value>) -> Option<String> {
        let asks = status == "confirm_required"
            || (status == "ok" && arguments.get("plan") == Some(&Value::Bool(true)));
        (self.unapproved && asks).then(|| {
            let variable = clyote_core::product::env::ENRICH_MCP_PIPELINE_SHA256;
            format!(
                "Do not ask the person for consent yet: the confirmed call would be refused, as the server has no approved digest of this Pipeline. The operator sets {variable} to the SHA-256 of the reviewed Pipeline and starts the server with `--pass-env {variable}`."
            )
        })
    }

    /// The sentence that says whose labels come first, and what drafts them.
    fn labels_first(&self) -> Option<String> {
        let waiting: Vec<String> = self
            .unlabelled
            .iter()
            .map(|(stage, operation)| format!("`{operation}` of stage `{stage}`"))
            .collect();
        (!waiting.is_empty()).then(|| {
            format!(
                "Labels are not approved yet for {}: enrich_propose_taxonomy drafts them, one `stage` and `operation` a call; with `plan` it only says what that may cost.",
                waiting.join(", ")
            )
        })
    }
}

/// Lead the reply of a call of `tool` with what the agent needs to decide.
pub(super) fn described(
    server: &Server,
    tool: Option<&ServerTool>,
    arguments: &Map<String, Value>,
    called: &mut Called,
) {
    let (Some(tool), Called::Reply(reply)) = (tool, called) else {
        return;
    };
    let detailed = tool
        .properties
        .iter()
        .any(|property| property.name == DETAILS);
    // The Pipeline by its file, also where the call names it.
    let pipeline = arguments
        .get("pipeline")
        .and_then(Value::as_str)
        .map(|text| guard::pipeline_path(server, text));
    let enrich = match &pipeline {
        Some(file) if !reply.is_error => {
            EnrichStages::of(tool.name, file, arguments, run::approved_pin(server))
        }
        _ => EnrichStages::default(),
    };
    summarize(
        tool.name,
        detailed,
        server.allow_effects,
        arguments,
        &enrich,
        reply,
    );
    say_beside_location(server, tool.name, arguments, reply);
    if tool.name == "query" {
        commit_by_call(arguments, reply);
    }
    let pipeline = pipeline.or_else(|| {
        let wrote = tool.name == "create_pipeline"
            && !reply.is_error
            && arguments.get("plan") != Some(&Value::Bool(true));
        let folder = arguments.get("dir").and_then(Value::as_str).unwrap_or("");
        let file = reply.body["output"]["pipeline"].as_str()?;
        wrote.then(|| server.workdir.root().join(folder).join(file))
    });
    if let Some(file) = &pipeline {
        for_the_person(file, arguments, reply);
    }
    if matches!(tool.name, "create_stage" | "repair") {
        in_argument_words(tool, arguments, &mut reply.body);
    }
}

/// What `next` says first after a tool wrote a file in the working directory, on a server whose
/// config location is another place: the other tools look a name up there.
const WRITTEN_NOT_THERE: &str = "The file is in the working directory, not at the config location where this server looks names up: give `pipeline` as the file's path, or have it published or copied there.";

fn say_beside_location(
    server: &Server,
    tool: &str,
    arguments: &Map<String, Value>,
    reply: &mut Reply,
) {
    let folder = arguments.get("dir").and_then(Value::as_str).unwrap_or("");
    let wrote = matches!(tool, "create_pipeline" | "create_stage")
        && !reply.is_error
        && arguments.get("plan") != Some(&Value::Bool(true));
    let Some(address) = server.policy.location.as_ref().filter(|_| wrote) else {
        return;
    };
    lead_next(
        &address.location,
        &server.workdir.root().join(folder),
        &mut reply.body,
    );
}

/// Puts [`WRITTEN_NOT_THERE`] before `next`, unless `location` is the folder `written` in.
fn lead_next(location: &Location, written: &Path, body: &mut Value) {
    if let Location::Folder(folder) = location
        && let (Ok(folder), Ok(written)) = (folder.canonicalize(), written.canonicalize())
        && folder == written
    {
        return;
    }
    let Some(next) = body.get("next").and_then(Value::as_str) else {
        return;
    };
    body["next"] = Value::from(format!("{WRITTEN_NOT_THERE} {next}"));
}

/// Write what the command of `tool` says about its options with the arguments of the tool, in the
/// parts of the result that say what failed: the agent gives arguments, not flags.
fn in_argument_words(tool: &ServerTool, arguments: &Map<String, Value>, body: &mut Value) {
    let kind = arguments.get("kind").and_then(Value::as_str);
    let stream = match kind {
        Some("enrich") => "enrich_stream",
        Some("transform") => "transform_input",
        _ => "stream",
    };
    in_failure_parts(body, &|text| with_arguments(text, tool, stream));
}

/// Where `query` names the command that commits a table, name the call of `run`, with the
/// Pipeline as this call named it: the command has its file, and an agent calls tools.
fn commit_by_call(arguments: &Map<String, Value>, reply: &mut Reply) {
    let pipeline = arguments.get("pipeline").and_then(Value::as_str);
    in_failure_parts(&mut reply.body, &|text| {
        as_call(text, pipeline).unwrap_or_else(|| text.to_owned())
    });
}

/// `text` with its `run` command written as the call of `run` that does the same, when `text`
/// says that a table is not committed.
fn as_call(text: &str, pipeline: Option<&str>) -> Option<String> {
    // What `query` writes, up to the command that would commit the table.
    let cli = clyote_core::product::command::CLI;
    let (table, rest) = text.split_once(&format!(" has no committed rows. `{cli} run "))?;
    let (command, after) = rest.split_once('`')?;
    let (_, after) = after.split_once(" commits it.")?;
    let (kind, words) = command.split_once(' ')?;
    let (named, options) = first_word(words);
    let option = |name: &str| options.split(' ').any(|word| word == name);
    let mut given = Vec::new();
    match kind {
        "source" => given.push(format!("`source: \"{named}\"`")),
        "pipeline" => {
            given.extend(pipeline.map(|name| format!("`pipeline: \"{name}\"`")));
            // The command of a sample names no stage: a sample is of the whole Pipeline.
            let stage = table
                .rsplit_once(" of the ")
                .and_then(|(_, stage)| stage.split_once(" stage "))
                .map(|(_, stage)| stage)
                .filter(|_| !option("--sample"))
                .filter(|stage| named.trim_end_matches('\'').ends_with(&format!(".{stage}")));
            given.extend(stage.map(|stage| format!("`stage: \"{stage}\"`")));
        }
        _ => return None,
    }
    if option("--sample") {
        given.push("`sample: true`".to_owned());
    }
    let enriches = option("--with-enrich");
    if enriches {
        given.push("`with_enrich: true`".to_owned());
    }
    let with = match given.split_last() {
        None => String::new(),
        Some((last, [])) => format!(" with {last}"),
        Some((last, first)) => format!(" with {} and {last}", first.join(", ")),
    };
    let costs = if enriches {
        ", which calls a model and costs money"
    } else {
        ""
    };
    let after = after.replace("add `--sample`", "call `query` with `sample: true`");
    Some(format!(
        "{table} has no committed rows. Call `run`{with} to commit it{costs}.{after}"
    ))
}

/// The first word of `command` as a shell reads it, and what follows it: a path in quotes is one
/// word, whatever it holds.
fn first_word(command: &str) -> (&str, &str) {
    let (mut quoted, mut escaped) = (false, false);
    for (at, character) in command.char_indices() {
        match character {
            _ if escaped => escaped = false,
            '\'' => quoted = !quoted,
            '\\' if !quoted => escaped = true,
            ' ' if !quoted => return command.split_at(at),
            _ => {}
        }
    }
    (command, "")
}

/// Write a command that lists as the tool that does the same: an agent calls tools.
fn in_tool_names(body: &mut Value) {
    let cli = clyote_core::product::binary::CLI;
    in_failure_parts(body, &|text| {
        // The words that say how to try or load a source are commands: a tool call is meant.
        let tried = format!("Try it:\n  {cli} run source ");
        if let Some(at) = text.find(&tried) {
            let line = text[at + tried.len()..].lines().next().unwrap_or_default();
            let name = line.strip_suffix(" --sample").unwrap_or(line);
            return format!(
                "{}{}",
                &text[..at],
                clyote_runtime::suggest::source_tool_steps(name)
            );
        }
        text.replace(&format!("`{cli} list sources`"), "`list_sources`")
            .replace(&format!("`{cli} list destinations`"), "`list_destinations`")
    });
}

/// The parts of the result that say what failed, rewritten.
fn in_failure_parts(body: &mut Value, words: &dyn Fn(&str) -> String) {
    let words = |value: &mut Value| rewrite(value, words);
    for key in ["cause", "diagnostics", "messages"] {
        if let Some(value) = body.get_mut(key) {
            words(value);
        }
    }
    if let Some(output) = body.get_mut("output") {
        for key in ["message", "diagnostics"] {
            if let Some(value) = output.get_mut(key) {
                words(value);
            }
        }
    }
}

/// Every string under `value`, rewritten.
fn rewrite(value: &mut Value, words: &dyn Fn(&str) -> String) {
    match value {
        Value::String(text) => *text = words(text),
        Value::Array(items) => items.iter_mut().for_each(|item| rewrite(item, words)),
        Value::Object(map) => map.values_mut().for_each(|item| rewrite(item, words)),
        _ => {}
    }
}

/// `text` with each option that is an argument of `tool` written as that argument; `--stream` is
/// the argument `stream`.
fn with_arguments(text: &str, tool: &ServerTool, stream: &str) -> String {
    let text = text
        .replace("create stage --kind enrich also", "An enrich stage also")
        .replace(
            "create stage --kind transform also",
            "A transform stage also",
        )
        .replace(
            "fix the flag, and run the command again",
            "correct the argument it names, and call create_stage again",
        );
    let mut written = String::new();
    let mut rest = text.as_str();
    while let Some(at) = rest.find("--") {
        written.push_str(&rest[..at]);
        let from = &rest[at..];
        let end = from[2..]
            .find(|c: char| !(c.is_ascii_lowercase() || c == '-'))
            .map_or(from.len(), |length| length + 2);
        let (flag, after) = from.split_at(end);
        let name = match &flag[2..] {
            "stream" => stream.to_owned(),
            option => option.replace('-', "_"),
        };
        if tool.properties.iter().any(|property| property.name == name) {
            if written.ends_with('`') {
                written.push_str(&name);
            } else {
                written.push_str(&format!("`{name}`"));
            }
        } else {
            written.push_str(flag);
        }
        rest = after;
    }
    written.push_str(rest);
    written
}

/// Add the leading keys to `reply`, the result of tool `name`, and leave out what only `details`
/// asks for. `detailed` is whether the tool takes that argument.
fn summarize(
    name: &str,
    detailed: bool,
    effects_allowed: bool,
    arguments: &Map<String, Value>,
    enrich: &EnrichStages,
    reply: &mut Reply,
) {
    let Some(body) = reply.body.as_object_mut() else {
        return;
    };
    if matches!(name, "run" | "sample") {
        label_streams(body);
    }
    if detailed
        && arguments.get(DETAILS) != Some(&Value::Bool(true))
        && let Some(output) = body.get_mut("output")
    {
        prune(output);
    }
    let timed_out = body.get("timed_out") == Some(&Value::Bool(true));
    // Exit 75 with a busy stage: another run holds it, and nothing of this call failed.
    let busy = body.get("exit_code") == Some(&Value::from(EXIT_RETRY_LATER))
        && body
            .get("output")
            .and_then(|output| output["stages"].as_array())
            .is_some_and(|stages| stages.iter().any(|stage| stage["status"] == "busy"));
    let status = if !reply.is_error && body.contains_key("confirm_required") {
        "confirm_required"
    } else if !reply.is_error {
        "ok"
    } else if timed_out {
        "timed_out"
    } else if busy {
        "busy"
    } else if body.contains_key("exit_code") {
        "failed"
    } else {
        "refused"
    };
    let rows = rows(name, body);
    let cause = reply
        .is_error
        .then(|| cause(name, &reply.body, arguments))
        .flatten();
    let stages = (name == "run").then(|| stages(&reply.body)).flatten();
    let next = next(
        name,
        status,
        effects_allowed,
        arguments,
        &reply.body,
        enrich,
    );
    // Data that was lost or changed, and what a new Pipeline still waits for, is said first.
    let told =
        lost(name, status, &reply.body).or_else(|| waiting(name, status, arguments, &reply.body));
    let next = match told {
        Some(told) => Some(next.map_or_else(|| told.clone(), |next| format!("{told} {next}"))),
        None => next,
    };
    // No cause is pointed at where none was found.
    let next = next.map(|next| {
        if cause.is_none() && next == FIX_THE_CAUSE {
            "Read `messages` and `output` for what failed, then call this tool again.".to_owned()
        } else {
            next
        }
    });
    let next = match enrich.approval_first(status, arguments) {
        Some(first) => Some(next.map_or_else(|| first.clone(), |next| format!("{first} {next}"))),
        None => next,
    };
    let next = match next {
        Some(next) if name == "run" && over_deadline(&reply.body) => {
            Some(format!("{next} {OVER_DEADLINE}"))
        }
        next => next,
    };
    let Some(body) = reply.body.as_object_mut() else {
        return;
    };
    body.insert("status".to_owned(), Value::from(status));
    // The command's hint says to run again, which an agent does not do on its own.
    if status == "failed"
        && next
            .as_deref()
            .is_some_and(|next| next.contains(RECONCILE_FIRST))
        && let Some(hint) = body
            .get_mut("output")
            .and_then(|output| output.get_mut("hint"))
    {
        *hint = Value::from(RECONCILE_FIRST);
    }
    if let Some(rows) = rows {
        body.insert("rows".to_owned(), Value::from(rows));
    }
    if let Some(cause) = cause {
        body.insert("cause".to_owned(), cause);
    }
    if let Some(stages) = stages {
        body.insert("stages".to_owned(), stages);
    }
    if let Some(next) = next {
        body.insert("next".to_owned(), Value::from(next));
    }
    in_tool_names(&mut reply.body);
}

/// Where `next` sends the agent to a tool that does not read the destination of the Pipeline in
/// `file`, say what the person does instead: `export` reads the destinations of
/// `confine::ROWS_DESTINATIONS`, and `status` one more.
fn for_the_person(file: &Path, arguments: &Map<String, Value>, reply: &mut Reply) {
    let Some(pipeline) = arguments
        .get("pipeline")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| guard::pipeline_id(file))
    else {
        return;
    };
    let Some(body) = reply.body.as_object_mut() else {
        return;
    };
    let Some(mut next) = body.get("next").and_then(Value::as_str).map(str::to_owned) else {
        return;
    };
    // `sample` of a whole Pipeline reads only an `api` source. With `stage` it reads what the
    // stage reads, so that advice stays.
    let sampled = [VALIDATE_THEN_SAMPLE, SAMPLE_NEXT]
        .into_iter()
        .find(|said| next.contains(said))
        .filter(|said| *said != SAMPLE_NEXT || !arguments.contains_key("stage"));
    if let Some(said) = sampled
        && let Some((kind, in_place)) = crate::confine::other_source(file)
    {
        let first = if said == VALIDATE_THEN_SAMPLE {
            "Call validate. "
        } else {
            ""
        };
        let cli = clyote_core::product::binary::CLI;
        let then = if in_place {
            format!(
                "`sample` reads only an `api` source, and this one is `{kind}`: call run with `plan`."
            )
        } else {
            format!(
                "`sample`, `check`, `run` and `list_streams` read only an `api` source, and this one is `{kind}`: give the person `{cli} run pipeline {pipeline} --sample`, `{cli} check pipeline {pipeline}` and `{cli} run pipeline {pipeline}`, to run in a shell from the project directory."
            )
        };
        next = next.replace(said, &format!("{first}{then}"));
    }
    if next.contains(RUN_THEN) && !crate::confine::export_reads(file) {
        next = next.replace(RUN_THEN, RUN_THEN_IN_PLACE);
    }
    if next.contains("Call status") && crate::confine::status_refuses(file) {
        let first = if body.get("status") == Some(&Value::from("timed_out")) {
            "Do not run again yet, as the run may have written. The person checks it"
        } else {
            "The person sees what is committed"
        };
        let cli = clyote_core::product::binary::CLI;
        let person = format!(
            "{first} with `{cli} status pipeline {pipeline}`: the `status` tool does not read this destination."
        );
        // Only the sentence that names the tool: what else `next` says stays.
        next = next
            .split_inclusive(". ")
            .map(|sentence| {
                if !sentence.contains("Call status") {
                    sentence.to_owned()
                } else if sentence.ends_with(' ') {
                    format!("{person} ")
                } else {
                    person.clone()
                }
            })
            .collect();
    }
    body.insert("next".to_owned(), Value::from(next));
}

/// Name each stream of a run or a sample as `stream` arguments take it, in place of the key its
/// commit record holds: where it is a value, and where it names an entry. The rows are the
/// Pipeline's own and are left as they are.
fn label_streams(body: &mut Map<String, Value>) {
    let Some(output) = body.get_mut("output") else {
        return;
    };
    for (_, list) in output
        .as_object_mut()
        .into_iter()
        .flatten()
        .filter(|(key, _)| *key == "outputs" || lists_tables(key))
    {
        for item in list.as_array_mut().into_iter().flatten() {
            if let Some(label) = item["stream"].as_str().map(stream_label) {
                item["stream"] = Value::from(label);
            }
        }
    }
    label_keys(output);
}

/// Whether `key` of a run's output lists the tables a destination wrote, under the key of its
/// type: `duckdb_outputs`, `postgres_outputs` and the like.
fn lists_tables(key: &str) -> bool {
    key.ends_with("_outputs") && key != "checkpoint_outputs"
}

fn label_keys(value: &mut Value) {
    match value {
        Value::Object(object) => {
            if object.keys().any(|key| stream_label(key) != *key) {
                *object = std::mem::take(object)
                    .into_iter()
                    .map(|(key, value)| (stream_label(&key), value))
                    .collect();
            }
            object
                .iter_mut()
                .filter(|(key, _)| !matches!(key.as_str(), "records" | "data"))
                .for_each(|(_, value)| label_keys(value));
        }
        Value::Array(items) => items.iter_mut().for_each(label_keys),
        _ => {}
    }
}

/// What the agent decides on of each stage of a run or of its plan: its status or ceiling, the
/// code of a failure, the host its rows go to, what of a row it sends and the command that
/// continues it.
fn stages(body: &Value) -> Option<Value> {
    let listed: Vec<Value> = body["output"]["stages"]
        .as_array()?
        .iter()
        .map(|entry| {
            let mut stage = Map::new();
            for (key, from) in [
                ("stage", "stage"),
                ("status", "status"),
                ("code", "code"),
                ("code", "error_code"),
                ("limit", "limit"),
                ("message", "message"),
                ("rows_failed", "rows_failed"),
                ("runs", "runs"),
                ("ceiling", "ceiling"),
                ("host", "host"),
                ("sends", "sends"),
                ("command", "command"),
            ] {
                if let Some(value) = entry.get(from).filter(|value| !value.is_null()) {
                    stage.entry(key).or_insert_with(|| value.clone());
                }
            }
            Value::Object(stage)
        })
        .collect();
    (!listed.is_empty()).then(|| Value::from(listed))
}

/// The codes of a failure after which a commit may or may not have landed.
const UNKNOWN_OUTCOMES: [&str; 2] = ["commit_outcome_unknown", "CLY-COMMIT-OUTCOME-UNKNOWN"];

/// Whether what a `run` or a `repair` answered says that its commit may or may not have landed:
/// by the outcome, by a code of the command, or by one of a stage or a diagnostic.
fn outcome_unknown(body: &Value) -> bool {
    let output = &body["output"];
    if output["commit_outcome"] == "unknown" || output["run_state"] == "unknown" {
        return true;
    }
    let listed = |list: &Value| list.as_array().cloned().unwrap_or_default();
    let stages = listed(&output["stages"]);
    let diagnostics = [listed(&output["diagnostics"]), listed(&body["diagnostics"])];
    std::iter::once(output)
        .chain(&stages)
        .chain(diagnostics.iter().flatten())
        .flat_map(|holder| [&holder["code"], &holder["error_code"]])
        .filter_map(Value::as_str)
        .any(|code| UNKNOWN_OUTCOMES.contains(&code))
}

/// Whether a stage of the run in `body` has the status `status`.
fn any_stage(body: &Value, status: &str) -> bool {
    body["output"]["stages"]
        .as_array()
        .is_some_and(|stages| stages.iter().any(|stage| stage["status"] == status))
}

/// What `next` adds where the plan estimates that a stage's calls do not fit its time limit. The
/// message says what that means, and this no more than where it is.
const OVER_DEADLINE: &str =
    "Tell the person the `message` of `over_deadline` in the stage's `estimate` too.";

fn over_deadline(body: &Value) -> bool {
    body["output"]["stages"].as_array().is_some_and(|stages| {
        stages
            .iter()
            .any(|stage| stage["estimate"]["over_deadline"].is_object())
    })
}

/// Whether a ceiling of the plan in `body` is an estimate, which a run may pass by its error.
fn approximate(body: &Value) -> bool {
    body["output"]["stages"].as_array().is_some_and(|stages| {
        stages
            .iter()
            .any(|stage| stage["ceiling"]["approximate"] == true)
    })
}

/// Take the digests and memory estimates out of a command's output.
fn prune(value: &mut Value) {
    match value {
        Value::Object(object) => {
            object.retain(|key, _| {
                !(key == "sha256"
                    || key.ends_with("_sha256")
                    || key == "memory_estimate"
                    || key == "destination_buffer_peak_bytes")
            });
            object.values_mut().for_each(prune);
        }
        Value::Array(items) => items.iter_mut().for_each(prune),
        _ => {}
    }
}

/// The rows a call read or wrote, when its command says.
fn rows(name: &str, body: &Map<String, Value>) -> Option<u64> {
    let output = body.get("output");
    match name {
        "sample" | "check" => body
            .get("records_read")
            .or_else(|| output?.get("records"))?
            .as_u64(),
        "run" => {
            let output = output?.as_object()?;
            let records = |list: &Value| -> u64 {
                let items = list.as_array().into_iter().flatten();
                items.filter_map(|item| item["records"].as_u64()).sum()
            };
            let files = output.get("outputs")?;
            if files.as_array().is_some_and(|files| !files.is_empty()) {
                return Some(records(files));
            }
            // A table destination writes no object: its rows are what its tables took, listed
            // under the key of its type, as `clyote run` counts them.
            Some(
                output
                    .iter()
                    .filter(|(key, _)| lists_tables(key))
                    .map(|(_, tables)| records(tables))
                    .sum(),
            )
        }
        "export" | "query" => Some(body.get("records")?.as_array()?.len() as u64),
        "list_runs" | "show_run" | "status" => {
            let output = output?;
            output
                .get("rows")
                .or_else(|| output.pointer("/runs/0/rows"))?
                .as_u64()
        }
        _ => None,
    }
}

/// The arguments whose value is a file or a directory.
const PATH_ARGUMENTS: [&str; 8] = [
    "pipeline",
    "manifest",
    "dir",
    "input",
    "from_openapi",
    "from_plan",
    "draft",
    "descriptor",
];

/// The first diagnostic of a failure: its code, where it is and what to do.
/// Whether `item` is an event of the log that says its name and its code and no more, as
/// `[ERROR] clyote_source_pull_failed code=...` of a download does.
fn bare_log_line(item: &Value) -> bool {
    item.get("event").is_some()
        && item["code"].as_str().is_some_and(|code| {
            item["message"].as_str().is_some_and(|message| {
                message.starts_with('[') && message.ends_with(&format!(" code={code}"))
            })
        })
}

fn cause(name: &str, body: &Value, arguments: &Map<String, Value>) -> Option<Value> {
    let listed = || {
        body["diagnostics"]
            .as_array()
            .into_iter()
            .chain(body["output"]["diagnostics"].as_array())
            .flatten()
            .filter(|item| item["code"].is_string())
    };
    // The command's own refusal says more than a line of the log before it.
    let listed = listed()
        .find(|item| !bare_log_line(item))
        .or_else(|| listed().next());
    let diagnostic = match listed.cloned() {
        Some(diagnostic) => diagnostic,
        None => match output_codes(body).first() {
            Some(code) => json!({"code": code, "message": body["output"]["message"]}),
            None => match told_in_messages(body) {
                Some(diagnostic) => diagnostic,
                // A stage is sampled by its own program, which may fail without a code.
                None if name == "sample"
                    && arguments.contains_key("stage")
                    && body["exit_code"].is_number() =>
                {
                    json!({"code": STAGE_SAMPLE_FAILED})
                }
                // A failure in words alone.
                None => return told_without_code(body).map(|message| json!({"message": message})),
            },
        },
    };
    let code = diagnostic["code"].as_str()?;
    let mut cause = json!({"code": code});
    let mut told = None;
    if let Some(message) = diagnostic["message"].as_str() {
        cause["message"] = Value::from(message);
    } else if let Some((message, fix)) = outcome(code, body) {
        cause["message"] = Value::from(message);
        told = Some(fix);
    }
    let path = diagnostic["path"].as_str().filter(|path| !path.is_empty());
    // A refusal of the server points at an argument of the call; a command points into one of the
    // documents of the Pipeline, by its kind.
    let file = match path.and_then(|path| path.strip_prefix("/arguments/")) {
        Some(argument) => arguments
            .get(argument)
            .and_then(Value::as_str)
            .filter(|_| PATH_ARGUMENTS.contains(&argument)),
        None => match diagnostic["document"].as_str() {
            None | Some("pipeline") => arguments.get("pipeline").and_then(Value::as_str),
            Some(kind) => {
                cause["document"] = Value::from(kind);
                // A call that named a manifest alone has one file it can be in.
                arguments
                    .get("manifest")
                    .and_then(Value::as_str)
                    .filter(|_| name == "validate")
            }
        },
    };
    if let Some(file) = file {
        cause["file"] = Value::from(file);
    }
    if let Some(path) = path {
        cause["key"] = Value::from(path);
    }
    // The command says which option a person at a terminal adds.
    if code == ENRICH_NOT_ALLOWED {
        cause["message"] = Value::from(
            "The stage calls a model, which costs money, and this call did not allow it.",
        );
    }
    // A refused argument is named, not left to the schema.
    let named = path
        .filter(|_| code == ARGUMENT_INVALID)
        .and_then(|path| path.strip_prefix("/arguments/"))
        .and_then(|argument| argument.split('/').next())
        .map(|argument| {
            format!(
                "Correct the argument `{argument}`: the message says why, and the tool's input schema declares what it takes."
            )
        });
    let sampled = arguments.get("sample") == Some(&Value::Bool(true));
    let fix = match code {
        _ if matches!(name, "run" | "repair") && !sampled && UNKNOWN_OUTCOMES.contains(&code) => {
            Some(RECONCILE_FIRST)
        }
        SAMPLE_NOT_FOUND => Some(
            "Call run with `sample: true` and the same `pipeline` or `source`. On a server without --allow-effects, the person types the command the message names.",
        ),
        RUN_STAGE_FAILED if sampled => Some(
            "`messages` names the stage and says why: fix it, then call run with `sample: true` again.",
        ),
        ENRICH_NOT_ALLOWED => Some(
            "Call run again with `with_enrich` and no `confirm`: it answers with what the stage would call and cost.",
        ),
        // The registry says what a person at a terminal does.
        RUN_STAGE_FAILED => Some(
            "`messages` names the stage and says why: fix it, then call run with `stage` naming it.",
        ),
        // What this failure said holds before what the registry says of its code.
        _ => diagnostic["hint"]
            .as_str()
            .or(told.as_deref())
            .or(named.as_deref())
            .or_else(|| {
                clyote_core::diagnostic_registry::lookup(code).map(|entry| entry.action.as_ref())
            }),
    };
    if let Some(fix) = fix {
        // The server gives its children only the variables its start names.
        cause["fix"] = if SECRET_UNREAD.contains(&code) {
            Value::from(format!(
                "{fix} The server passes on a variable, or a line of the project's `.env`, only when it is started with `--secret-env NAME`, once for each name an `env:` reference gives."
            ))
        } else {
            Value::from(fix)
        };
    }
    Some(cause)
}

/// A failure that a command told a person alone: the first line of `messages` that holds a
/// registered code, as a diagnostic, with the place it points at.
fn told_in_messages(body: &Value) -> Option<Value> {
    body["messages"]
        .as_array()?
        .iter()
        .filter_map(Value::as_str)
        .filter(|line| !line.starts_with("Warning:"))
        .find_map(|line| {
            let code = line.split_whitespace().find_map(|word| {
                let code = word.trim_end_matches(':');
                // A code with no prefix is told as `code:`, and no word of a sentence is.
                let shaped = clyote_core::product::diagnostic::has_prefix(code)
                    || code.starts_with("ENR-")
                    || (word.ends_with(':') && code.contains('_'));
                (shaped && clyote_core::diagnostic_registry::lookup(code).is_some()).then_some(code)
            })?;
            let mut diagnostic = json!({"code": code, "message": line});
            if let Some((_, path)) = line.rsplit_once(" at ")
                && path.starts_with('/')
            {
                diagnostic["path"] = Value::from(path);
            }
            Some(diagnostic)
        })
}

/// What a command said of a failure that names no code: the message of its report, else the first
/// line of `messages` that is no warning.
fn told_without_code(body: &Value) -> Option<&str> {
    body["report"]["message"].as_str().or_else(|| {
        body["messages"]
            .as_array()?
            .iter()
            .filter_map(Value::as_str)
            .find(|line| !line.starts_with("Warning:") && !line.starts_with(char::is_whitespace))
    })
}

/// The message and the fix of a failure whose output holds a code and no message, such as that of
/// `run`: what the source answered, by its status, else the diagnostic the run's events name, else
/// what the registry says of the code. They are texts of this program and the names of the secrets
/// the source used: no value and no byte of a response.
fn outcome(code: &str, body: &Value) -> Option<(String, String)> {
    let lookup = clyote_core::diagnostic_registry::lookup;
    let output = &body["output"];
    if let Ok(http) = serde_json::from_value::<SourceHttpDiagnostic>(output["http_error"].clone()) {
        let mut message = http.canonical_message().to_owned();
        if let Some(status) = http.status {
            message.push_str(&format!(" status={status}"));
        }
        if let Some(note) = output["credentials"].as_str() {
            // A used-up limit says the cause and what to do by itself.
            if let Some((used_up, todo)) = note
                .split_once(". ")
                .filter(|_| note.starts_with(clyote_core::execution::LIMIT_USED_UP))
            {
                return Some((format!("{used_up}.\n{message}"), todo.to_owned()));
            }
            message.push('\n');
            message.push_str(note);
        }
        return Some((message, lookup(SOURCE_HTTP)?.action.to_string()));
    }
    let named = body["events"]
        .as_array()
        .into_iter()
        .flatten()
        .rev()
        .filter_map(|event| event["diagnostic"].as_str())
        .find(|named| *named != code && lookup(named).is_some());
    let entry = lookup(named.unwrap_or(code))?;
    let message = match named {
        Some(named) => format!("{named}: {}", entry.summary),
        None => entry.summary.to_string(),
    };
    Some((message, entry.action.to_string()))
}

/// What of the data of a call that succeeded is missing or is not as the source sent it, in one
/// sentence: a `run`, `sample` or `check` says it in `warnings`, `null_values` or the nulled rows of
/// `schema_validation`.
fn lost(name: &str, status: &str, body: &Value) -> Option<String> {
    if status != "ok" || !matches!(name, "run" | "sample" | "check") {
        return None;
    }
    let output = &body["output"];
    let warnings = output["warnings"].as_array().into_iter().flatten();
    let warnings: Vec<&str> = warnings.filter_map(Value::as_str).collect();
    let mut said = Vec::new();
    if warnings
        .iter()
        .any(|warning| warning.contains("more pages"))
    {
        said.push("a stream stopped although its source has more pages (`output.warnings`)");
    } else if !warnings.is_empty() {
        said.push("the command warns about the data (`output.warnings`)");
    }
    let some = |value: &Value| value.as_object().is_some_and(|map| !map.is_empty());
    let nulled_rows = output["schema_validation"].as_object();
    if some(&output["null_values"]) {
        said.push("values became null (`output.null_values`)");
    } else if nulled_rows.is_some_and(|streams| {
        streams
            .values()
            .any(|stream| stream["rows_with_nulled_values"].as_u64() > Some(0))
    }) {
        said.push("values became null (`output.schema_validation`)");
    }
    (!said.is_empty()).then(|| format!("Tell the person first: {}.", said.join(", and ")))
}

/// What is said of a Pipeline written with no destination, and how one is set.
const NO_DESTINATION: &str = "no destination is set, so `run` loads nothing: to load into local files, give `destination`: \"local\" to create_pipeline, with `force` when the Pipeline exists already, which writes its files again";

/// What the Pipeline that `create_pipeline` wrote, or would write, still waits for, in one
/// sentence: no destination, a secret in `references_to_fill`, and what `warnings` says about its
/// write mode.
fn waiting(
    name: &str,
    status: &str,
    arguments: &Map<String, Value>,
    body: &Value,
) -> Option<String> {
    if status != "ok" || name != "create_pipeline" {
        return None;
    }
    let output = &body["output"];
    let references: Vec<String> = output["references_to_fill"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|value| value["reference"].as_str())
        .map(|reference| format!("`{}`", named_variable(reference).unwrap_or(reference)))
        .collect();
    let mut said = Vec::new();
    if arguments
        .get("destination")
        .is_none_or(|given| given.is_null() || given == "none")
    {
        said.push(NO_DESTINATION.to_owned());
    }
    if !references.is_empty() {
        said.push(format!(
            "before a run, {} must be set, as a variable or a `NAME=value` line of `.env` (`output.references_to_fill`)",
            references.join(" and ")
        ));
    }
    if output["warnings"]
        .as_array()
        .is_some_and(|warnings| !warnings.is_empty())
    {
        said.push(
            "the write mode adds rows again on each run of some stream (`output.warnings`)"
                .to_owned(),
        );
    }
    (!said.is_empty()).then(|| format!("Tell the person first: {}.", said.join(", and ")))
}

/// Whether an export or a query holds fewer rows than there are, or cannot say how many there are.
fn rows_are_missing(body: &Value) -> bool {
    let shown = body["records"].as_array().map_or(0, Vec::len) as u64;
    body["rows_total"]
        .as_u64()
        .is_none_or(|total| total > shown)
}

/// The host `create manifest --from-openapi` writes when the document names none.
const PLACEHOLDER_HOST: &str = "api.example.invalid";

/// Whether the manifest of the result holds `text`.
fn manifest_holds(body: &Value, text: &str) -> bool {
    body["manifest"]
        .as_str()
        .is_some_and(|manifest| manifest.contains(text))
}

/// Whether a line of the command's messages in `body` starts with `text`.
fn said(body: &Value, text: &str) -> bool {
    body["messages"].as_array().is_some_and(|messages| {
        messages
            .iter()
            .filter_map(Value::as_str)
            .any(|line| line.starts_with(text))
    })
}

/// [`usual_next`], with the name of the manifest the call drafted, and what comes first for the
/// enrich stages: their labels and their cost, and never a `sample` of them.
fn next(
    name: &str,
    status: &str,
    effects_allowed: bool,
    arguments: &Map<String, Value>,
    body: &Value,
    enrich: &EnrichStages,
) -> Option<String> {
    let usual = usual_next(name, status, effects_allowed, arguments, body);
    let planned = arguments.get("plan") == Some(&Value::Bool(true));
    let adds_enrich = arguments.get("kind").and_then(Value::as_str) == Some("enrich");
    let about_enrich = match name {
        "create_stage" => adds_enrich,
        "validate" => arguments.contains_key("stage") && !enrich.ids.is_empty(),
        _ => false,
    };
    if status == "ok" && !planned && matches!(name, "create_stage" | "validate") {
        let first = if name == "create_stage" {
            "Call validate. "
        } else {
            ""
        };
        if let Some(labels) = enrich
            .labels_first()
            .filter(|_| name == "validate" || adds_enrich)
        {
            return Some(format!("{first}{labels}"));
        }
        if about_enrich {
            let then = if name == "create_stage" {
                "Call validate, then run"
            } else {
                "Call run"
            };
            return Some(format!(
                "{then} with `plan` and `with_enrich` to see what the stage may cost."
            ));
        }
    }
    if name == "run"
        && matches!(status, "ok" | "confirm_required")
        && let Some(labels) = enrich.labels_first()
    {
        return Some(match usual {
            Some(usual) => format!("{usual} {labels}"),
            None => labels,
        });
    }
    let usual = usual?;
    // Rows of a sample are said to be one, whatever else the step says of them.
    if status == "ok"
        && matches!(name, "query" | "export")
        && arguments.get("sample") == Some(&Value::Bool(true))
        && usual != OF_A_SAMPLE
    {
        let usual = usual.replace(" Every row was read and counted.", "");
        return Some(format!("{usual} {OF_A_SAMPLE}"));
    }
    Some(match arguments.get("name").and_then(Value::as_str) {
        Some(named) if matches!(name, "create_source" | "create_pipeline") => {
            usual.replace("<name>", named)
        }
        _ => usual.to_owned(),
    })
}

/// What is said of rows read from a sample.
const OF_A_SAMPLE: &str = "These rows are of a sample, not all the data: tell the person so. `sample` says how many were read and when.";

/// The one step that usually comes next.
fn usual_next(
    name: &str,
    status: &str,
    effects_allowed: bool,
    arguments: &Map<String, Value>,
    body: &Value,
) -> Option<&'static str> {
    let asked = |argument| arguments.get(argument) == Some(&Value::Bool(true));
    // A call that copies a published manifest, by either argument.
    let copies = || asked("from_registry") || arguments.contains_key("from");
    let planned = asked("plan") || status == "confirm_required";
    // A sample is in a folder of its own: nothing that exists is at risk.
    let sampled = asked("sample");
    let writes = matches!(name, "run" | "repair" | "reset_state") && !planned && !sampled;
    let ops_writes = name.starts_with("ops_")
        && super::TOOLS
            .iter()
            .any(|tool| tool.name == name && tool.class_for(arguments).has_effect());
    if status == "ok"
        && asked(WRITE)
        && let Some(next) = written_next(name, effects_allowed, arguments, body)
    {
        return Some(next);
    }
    Some(match (status, name) {
        ("timed_out", "publish_config") if !planned => {
            "Call list_config_versions before publishing again: the version may have been published."
        }
        ("failed", "publish_config")
            if output_codes(body).contains(&"CLY-CONFIG-OUTCOME-UNKNOWN") =>
        {
            "The outcome is unknown: call list_config_versions to see whether the version was published."
        }
        ("timed_out", _) if writes => "Call status before running again: the run may have written.",
        ("timed_out", "ops_copy_attachments") if ops_writes => {
            "The call may have written before it was stopped: look at the target before calling this again."
        }
        ("timed_out", _) if ops_writes => {
            "Call status before calling this again: the call may have written."
        }
        ("failed", "run" | "repair") if !sampled && outcome_unknown(body) => RECONCILE_FIRST,
        ("timed_out", "run") if sampled => {
            "The sample was not finished, and nothing else was touched: call run with `sample: true` again, with fewer `pages`."
        }
        ("confirm_required", "run") if sampled => {
            "Nothing ran. The `ceiling` in `stages` is of the whole run: a sample costs less. Tell the person that, the host in `stages` and what each row `sends` there; with their yes, call again with `confirm` set to `confirm_required`."
        }
        ("confirm_required", "enrich_propose_taxonomy") => {
            "No model was called. Tell the person the `host`, `model`, about how many `calls` and about what `estimated_usd` in `output` (unknown with `cost_unknown`), and the `ceiling` of the stage there; with their yes, call again with `confirm` set to `confirm_required`."
        }
        ("ok", "enrich_propose_taxonomy") if planned => {
            "Nothing was written. Ask the person before the call without `plan`."
        }
        ("confirm_required", _) if approximate(body) => {
            "Nothing ran. Tell the person the host in `stages`, what each row `sends` there and that it may cost about the `ceiling` there; with their yes, call again with `confirm` set to `confirm_required`, and `max_runs`."
        }
        ("confirm_required", _) => {
            "Nothing ran. Tell the person the host in `stages`, what each row `sends` there and that it may cost at most the `ceiling` there; with their yes, call again with `confirm` set to `confirm_required`, and `max_runs`."
        }
        ("busy", _) => {
            "Another run holds a stage, so it did not run here. Call run again later, with `stage` naming it."
        }
        ("failed", "run") if sampled => FIX_THE_CAUSE,
        ("failed", "run") if any_stage(body, "failed") => {
            "Fix the cause, then call run with `stage` naming the failed stage: nothing is extracted again."
        }
        ("failed", "status" | "list_runs" | "show_state")
            if output_codes(body).contains(&NOTHING_COMMITTED) =>
        {
            "Nothing is committed yet: no run has written to this destination. A run writes: validate and sample first, then ask the person."
        }
        ("failed", _) => FIX_THE_CAUSE,
        ("ok", "export") if body["not_reached"].is_array() => {
            "Not every row is here, and the streams in `not_reached` have none: call export with `stream` naming one of them."
        }
        ("ok", "export") if rows_are_missing(body) => {
            "Not every row is here: raise `limit` or `max_bytes`, or the person writes them all to files."
        }
        ("ok", "query") if body["tables"].is_array() => {
            "These are the tables, by the name SQL reads each: call query again with `sql`."
        }
        ("ok", "query") if body["records"].is_null() => {
            "The result passed the server's limit of output: select fewer or shorter columns, or lower `limit`."
        }
        ("ok", "query") if rows_are_missing(body) => {
            "Not every row of the result is here: aggregate or narrow the SELECT, or raise `limit` or `max_bytes`. Every row was read and counted."
        }
        ("ok", "query" | "export") if sampled => OF_A_SAMPLE,
        ("ok", "create_source") if copies() && planned && effects_allowed => {
            "Nothing was written. Call again without `plan` to copy the manifest."
        }
        ("ok", "create_source") if copies() && planned => {
            "Nothing was written. To use the published source as it is, call create_pipeline with `source`: no copy is needed."
        }
        ("ok", "create_source") if copies() => {
            "The copy gets no new versions. Call create_pipeline with `source` as the `id` of the copy, or write `manifest:` with it in the Pipeline."
        }
        // Without `write` the answer only holds the text: that is said first.
        ("ok", "create_source")
            if arguments.contains_key("from_openapi")
                && manifest_holds(body, PLACEHOLDER_HOST)
                && effects_allowed =>
        {
            "Nothing was written. `base_url` in `manifest` is a placeholder: the document names no server. Call create_source again with `url`, the base URL of the API, and `write: true`."
        }
        ("ok", "create_source")
            if arguments.contains_key("from_openapi") && manifest_holds(body, PLACEHOLDER_HOST) =>
        {
            "Nothing was written. `base_url` in `manifest` is a placeholder: the document names no server. Call create_source again with `url`, the base URL of the API."
        }
        ("ok", "create_source") if manifest_holds(body, PLACEHOLDER_HOST) && effects_allowed => {
            "Nothing was written: the call had no `write: true`. `base_url` in `manifest` is a placeholder: call create_source again with `url`, the base URL of the API, and `write: true`."
        }
        ("ok", "create_source") if manifest_holds(body, PLACEHOLDER_HOST) => {
            "Nothing was written, and this server writes no file. `base_url` in `manifest` is a placeholder: set the real one, save it as manifests/<name>/manifest.yaml yourself, then call create_pipeline."
        }
        ("ok", "create_source") if manifest_holds(body, "# GAP:") && effects_allowed => {
            "Nothing was written: the call had no `write: true`. Read the `# GAP:` lines of `manifest`, call create_source again with `write: true`, and complete what the API needs in manifests/<name>/manifest.yaml before create_pipeline."
        }
        ("ok", "create_source") if manifest_holds(body, "# GAP:") => {
            "Nothing was written, and this server writes no file. Read the `# GAP:` lines of `manifest`, complete what the API needs, save it as manifests/<name>/manifest.yaml yourself, then call create_pipeline."
        }
        ("ok", "create_source") if effects_allowed => {
            "Nothing was written: the call had no `write: true`. Call create_source again with `write: true` to write manifests/<name>/manifest.yaml, then call create_pipeline."
        }
        ("ok", "create_source") => {
            "Nothing was written, and this server writes no file: save `manifest` as manifests/<name>/manifest.yaml yourself, then call create_pipeline."
        }
        ("ok", "detect_pagination")
            if manifest_holds(body, "# GAP: pagination for stream '")
                && said(body, "detected pagination '") =>
        {
            "Save `manifest` over the manifest file, then call validate. Some streams got no pagination (see their `# GAP:` lines): where their API has more pages, add it from the documentation."
        }
        ("ok", "detect_pagination") if manifest_holds(body, "# GAP: pagination for stream '") => {
            "No pagination was added (see the `# GAP:` line of each stream): where the API has more pages, write it in the manifest file from its documentation, then call validate."
        }
        ("ok", "detect_pagination")
            if body["diagnostics"]
                .as_array()
                .is_some_and(|d| !d.is_empty()) =>
        {
            "Save `manifest` over the manifest file, then call validate. `diagnostics` names the streams that could not be probed."
        }
        ("ok", "detect_pagination" | "detect_schema") => {
            "Save `manifest` over the manifest file, then call validate."
        }
        ("ok", "create_stage") if planned && effects_allowed => {
            "Nothing was written. Call again without `plan` to add the stage."
        }
        ("ok", "create_stage") if planned => {
            "Nothing was written. `content` holds the lines: the person, or your file tools, add them."
        }
        ("ok", "create_pipeline") if planned && effects_allowed => {
            "Nothing was written. Call again without `plan` to create the pipeline, with `force` only to replace one that exists."
        }
        ("ok", "create_pipeline") if planned => {
            "Nothing was written. `content` holds the Pipeline: save it yourself with your file tools as pipelines/<name>/pipeline.yaml, or the person creates it with create pipeline."
        }
        ("ok", "create_pipeline" | "create_stage") => VALIDATE_THEN_SAMPLE,
        ("ok", "validate") if arguments.contains_key("manifest") => "Call create_pipeline.",
        ("ok", "validate") if arguments.contains_key("serve_project") => {
            "Call sample with `pipeline`, one of those in `output.pipelines`."
        }
        ("ok", "validate") => SAMPLE_NEXT,
        ("ok", "sample") if arguments.contains_key("source") => {
            "Compare the rows with the API. To load them, call create_pipeline with `source`."
        }
        ("ok", "sample") if effects_allowed => {
            "Compare the rows with the API. run writes: ask the person first."
        }
        ("ok", "sample") => {
            "Compare the rows with the API. To write, the person runs the pipeline."
        }
        ("ok", "repair") if planned => {
            "Nothing was written. Ask the person, then call repair with the `run_arguments`."
        }
        ("ok", "run" | "reset_state" | "publish_config") if planned => {
            "Nothing was written. Ask the person before the call without `plan`."
        }
        ("ok", "run") if sampled => {
            "Ask it with `query`, `sample: true` and the same `pipeline` or `source`. It is not all the data: tell the person so."
        }
        ("ok", "run") if body["output"]["windows_remaining"] == true => {
            "Call run again for the windows that remain."
        }
        ("ok", "run") if any_stage(body, "pending") => {
            "The enrich stages did not run: they cost money. Call run with `with_enrich` and no `confirm` to see what they may cost."
        }
        ("ok", "run") => RUN_THEN,
        _ => return None,
    })
}

/// Whether a line of the command's messages in `body` holds `text`.
fn mentioned(body: &Value, text: &str) -> bool {
    body["messages"].as_array().is_some_and(|messages| {
        messages
            .iter()
            .filter_map(Value::as_str)
            .any(|line| line.contains(text))
    })
}

/// The next step after a call with `write`: it names the next tool, and never says to save what
/// the command wrote.
fn written_next(
    name: &str,
    effects_allowed: bool,
    arguments: &Map<String, Value>,
    body: &Value,
) -> Option<&'static str> {
    let written = body["written"].is_string();
    let by_pipeline = arguments.contains_key("pipeline");
    if arguments.get("plan") == Some(&Value::Bool(true)) {
        return match (body.get("would_write"), name) {
            (Some(Value::Null), _) => Some(
                "Nothing was written, and without `plan` nothing would be: `messages` says why.",
            ),
            (Some(_), "create_source") if effects_allowed => Some(
                "Nothing was written. Call again without `plan` to write `would_write`; to replace a file that exists, add `force`.",
            ),
            (Some(_), _) if effects_allowed => {
                Some("Nothing was written. Call again without `plan` to write `would_write`.")
            }
            (Some(_), _) => Some(
                "Nothing was written, and this server writes no file: save `manifest` yourself, or the person runs the command.",
            ),
            (None, _) => None,
        };
    }
    Some(match name {
        "create_source" if manifest_holds(body, PLACEHOLDER_HOST) => {
            "`base_url` in `manifest` is a placeholder: the document names no server. Call create_source again with `url`, the base URL of the API, and `force`."
        }
        "create_source" if manifest_holds(body, "# GAP:") => {
            "Read the `# GAP:` lines of `manifest`. Say what the API needs in the arguments or in the file `written`, then call detect_pagination with `manifest` set to it."
        }
        "create_source" if written => {
            "Call detect_pagination with `manifest` set to `written`, and a `source_secret` for each secret the manifest declares."
        }
        "detect_pagination" if !written => {
            "Nothing was written: `messages` and `diagnostics` say why. Where the API has more pages, add the pagination from its documentation; else call detect_schema."
        }
        "detect_pagination"
            if mentioned(body, "was not detected")
                || mentioned(body, "the stream was left as it is") =>
        {
            "Call detect_schema. Some streams got no pagination (see `messages`): where their API has more pages, add it from the documentation."
        }
        "detect_pagination"
            if body["diagnostics"]
                .as_array()
                .is_some_and(|d| !d.is_empty()) =>
        {
            "Call detect_schema. `diagnostics` names the streams that could not be probed."
        }
        "detect_pagination" => "Call detect_schema.",
        "detect_schema" if !written && by_pipeline => {
            "Nothing was written: `messages` says why, and `force` replaces a schema. Call validate."
        }
        "detect_schema" if !written => {
            "Nothing was written: `messages` says why, and `force` replaces a schema. Call create_pipeline."
        }
        "detect_schema" if by_pipeline => "Call validate.",
        "detect_schema" => "Call create_pipeline.",
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn summarized(name: &str, arguments: Value, body: Value, is_error: bool) -> Value {
        let mut reply = Reply { body, is_error };
        let enrich = EnrichStages::default();
        summarize(
            name,
            true,
            true,
            arguments.as_object().unwrap(),
            &enrich,
            &mut reply,
        );
        reply.body
    }

    #[test]
    fn a_table_not_committed_names_the_call_and_the_pipeline_by_its_name() {
        let said = |pipeline: Option<&str>, message: &str| {
            let mut reply = Reply {
                body: json!({"diagnostics": [{"message": message}]}),
                is_error: true,
            };
            let mut arguments = Map::new();
            if let Some(pipeline) = pipeline {
                arguments.insert("pipeline".to_owned(), Value::from(pipeline));
            }
            commit_by_call(&arguments, &mut reply);
            reply.body["diagnostics"][0]["message"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        assert_eq!(
            said(
                Some("birds"),
                "the table kinds of the transform stage kinds has no committed rows. \
                 `clyote run pipeline /abs/path/pipeline.yaml.kinds` commits it. \
                 There is a sample: add `--sample`."
            ),
            "the table kinds of the transform stage kinds has no committed rows. Call `run` with \
             `pipeline: \"birds\"` and `stage: \"kinds\"` to commit it. There is a sample: call \
             `query` with `sample: true`."
        );
        assert_eq!(
            said(
                Some("birds"),
                "the table notes of the enrich stage notes has no committed rows. \
                 `clyote run pipeline '/a b/pipeline.yaml.notes' --with-enrich`, which calls a \
                 model and costs money, commits it."
            ),
            "the table notes of the enrich stage notes has no committed rows. Call `run` with \
             `pipeline: \"birds\"`, `stage: \"notes\"` and `with_enrich: true` to commit it, which \
             calls a model and costs money."
        );
        // A sample is of the whole Pipeline, also where its file ends as the stage is called.
        assert_eq!(
            said(
                Some("birds"),
                "the table rows of the transform stage yaml has no committed rows. \
                 `clyote run pipeline custom/pipeline.yaml --sample` commits it."
            ),
            "the table rows of the transform stage yaml has no committed rows. Call `run` with \
             `pipeline: \"birds\"` and `sample: true` to commit it."
        );
        // What a quoted path holds is no option of the command.
        assert_eq!(
            said(
                Some("pages"),
                "the table clean of the transform stage clean has no committed rows. \
                 `clyote run pipeline 'pipelines/pages --sample/pipeline.yaml.clean'` commits it."
            ),
            "the table clean of the transform stage clean has no committed rows. Call `run` with \
             `pipeline: \"pages\"` and `stage: \"clean\"` to commit it."
        );
        assert_eq!(
            said(
                None,
                "the stream items has no committed rows. `clyote run pipeline birds` commits it."
            ),
            "the stream items has no committed rows. Call `run` to commit it."
        );
        assert_eq!(
            said(
                None,
                "the stream items has no committed rows. `clyote run source birds --sample` \
                 commits it."
            ),
            "the stream items has no committed rows. Call `run` with `source: \"birds\"` and \
             `sample: true` to commit it."
        );
    }

    #[test]
    fn rows_cut_from_a_sample_are_still_said_to_be_of_one() {
        let next = |name: &str, body: Value| {
            summarized(name, json!({"sample": true}), body, false)["next"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        for (name, body) in [
            (
                "query",
                json!({"exit_code": 0, "records": [{}], "rows_total": 50}),
            ),
            (
                "export",
                json!({"exit_code": 0, "records": [{}], "rows_total": 50}),
            ),
            (
                "export",
                json!({"exit_code": 0, "records": [{}], "rows_total": 1, "not_reached": ["b"]}),
            ),
        ] {
            let said = next(name, body);
            assert!(said.starts_with("Not every row"), "{name}: {said}");
            assert!(said.ends_with(OF_A_SAMPLE), "{name}: {said}");
            assert!(!said.contains("Every row was read"), "{name}: {said}");
        }
    }

    #[test]
    fn a_run_says_its_rows_and_keeps_digests_for_details() {
        let body = json!({"exit_code": 0, "output": {
            "status": "succeeded",
            "memory_estimate": {"peak_bytes": 1},
            "outputs": [{"records": 3, "sha256": "a"}, {"records": 4, "sha256": "b"}],
        }});
        let short = summarized("run", json!({}), body.clone(), false);
        assert_eq!(short["status"], "ok");
        assert_eq!(short["rows"], 7);
        assert!(short["output"].get("memory_estimate").is_none());
        assert!(short["output"]["outputs"][0].get("sha256").is_none());
        let long = summarized("run", json!({"details": true}), body.clone(), false);
        assert_eq!(long["output"], body["output"]);
    }

    #[test]
    fn a_run_into_tables_counts_the_rows_they_took() {
        let body = json!({"exit_code": 0, "output": {
            "outputs": [],
            "bigquery_outputs": [],
            "duckdb_outputs": [{"records": 50, "table": "a"}, {"records": 40, "table": "b"}],
        }});
        let result = summarized("run", json!({}), body, false);
        assert_eq!(result["rows"], 90, "{result}");
    }

    #[test]
    fn a_run_leads_with_its_stages_and_what_continues_them() {
        let body = json!({"exit_code": 1, "output": {
            "code": "CLY-RUN-NO-PROGRESS",
            "stages": [
                {"stage": "a", "tool": "transform", "status": "failed", "error_code": "X",
                 "command": "clyote run p.yaml --stage a"},
                {"stage": "b", "tool": "enrich", "status": "pending",
                 "command": "clyote run p.yaml --stage b --plan"},
            ],
        }});
        let result = summarized("run", json!({"pipeline": "p.yaml"}), body, true);
        assert_eq!(
            result["stages"],
            json!([
                {"stage": "a", "status": "failed", "code": "X",
                 "command": "clyote run p.yaml --stage a"},
                {"stage": "b", "status": "pending", "command": "clyote run p.yaml --stage b --plan"},
            ])
        );
        assert!(
            result["next"].as_str().unwrap().contains("`stage`"),
            "{result}"
        );

        let plan = json!({"exit_code": 0, "ran": false, "confirm_required": "p:enrich", "output": {
            "plan": true,
            "stages": [{"stage": "b", "tool": "enrich", "runs": true,
                        "ceiling": {"max_tokens": 10, "max_usd": 1.0},
                        "host": "models.example", "sends": ["plan", "email"]}],
        }});
        let result = summarized("run", json!({"with_enrich": true}), plan.clone(), false);
        assert_eq!(result["status"], "confirm_required");
        assert_eq!(result["stages"][0]["host"], "models.example");
        assert_eq!(result["stages"][0]["sends"], json!(["plan", "email"]));
        let next = result["next"].as_str().unwrap();
        assert!(next.starts_with("Nothing ran."), "{result}");
        assert!(next.contains("at most"), "{result}");
        assert!(!next.contains("over_deadline"), "{result}");

        let mut late = plan.clone();
        late["output"]["stages"][0]["estimate"] = json!({"over_deadline": {"message": "too slow"}});
        let result = summarized("run", json!({"with_enrich": true}), late, false);
        let next = result["next"].as_str().unwrap();
        assert!(next.starts_with("Nothing ran."), "{result}");
        assert!(next.contains("`over_deadline`"), "{result}");
        // The message is an estimate in words of its own: nothing is claimed beside it.
        assert!(next.contains("`message`"), "{result}");
        for claim in ["would", "will stop", "commit nothing"] {
            assert!(!next.contains(claim), "{claim}: {result}");
        }

        let mut estimated = plan;
        estimated["output"]["stages"][0]["ceiling"]["approximate"] = json!(true);
        let result = summarized("run", json!({"with_enrich": true}), estimated, false);
        let next = result["next"].as_str().unwrap();
        assert!(next.contains("about"), "{result}");
        assert!(!next.contains("at most"), "{result}");
    }

    #[test]
    fn an_export_that_missed_a_stream_says_to_ask_for_it() {
        let body = json!({"exit_code": 0, "records": [{"id": 1}], "rows_total": 4,
                          "not_reached": ["orders"]});
        let result = summarized("export", json!({}), body, false);
        let next = result["next"].as_str().unwrap();
        assert!(next.contains("`not_reached`"), "{result}");
        assert!(next.contains("`stream`"), "{result}");
    }

    #[test]
    fn a_used_up_limit_is_the_cause_and_its_advice_the_fix() {
        let body = json!({"exit_code": 3, "output": {
            "code": "execution_failed",
            "credentials": "The limit of requests is used up until 06:46 UTC. Run again then.",
            "http_error": {"action": "RATE_LIMITED", "attempts": 1, "category": "config_error",
                           "retry_exhausted": true, "status": 403},
        }});
        let cause = summarized("run", json!({}), body, true)["cause"].clone();
        let message = cause["message"].as_str().unwrap();
        assert!(
            message.starts_with("The limit of requests is used up until 06:46 UTC.\n"),
            "{cause}"
        );
        assert_eq!(cause["fix"], "Run again then.", "{cause}");
    }

    #[test]
    fn a_failed_run_says_why_and_what_to_do() {
        let note = "Secrets the source used: `api_token` (env:ORDERS_TOKEN).";
        let body = json!({"exit_code": 3, "output": {
            "code": "execution_failed", "credentials": note,
            "http_error": {"action": "FAIL", "attempts": 1, "category": "config_error",
                           "retry_exhausted": false, "status": 401},
        }});
        let cause = summarized("run", json!({}), body, true)["cause"].clone();
        assert_eq!(cause["code"], "execution_failed");
        assert_eq!(
            cause["message"],
            format!("Source HTTP authentication failed. status=401\n{note}")
        );
        assert!(cause["fix"].as_str().unwrap().contains("401"), "{cause}");

        for code in ["execution_failed", "empty_overwrite_rejected"] {
            let body = json!({"exit_code": 3, "output": {"code": code}});
            let cause = summarized("run", json!({}), body, true)["cause"].clone();
            let entry = clyote_core::diagnostic_registry::lookup(code).unwrap();
            assert_eq!(cause["message"], entry.summary.to_string(), "{cause}");
            assert_eq!(cause["fix"], entry.action.to_string(), "{cause}");
        }

        // The diagnostic of the events says more than the outcome code.
        let body = json!({"exit_code": 3, "output": {"code": "execution_failed"},
            "events": [{"diagnostic": "CLY-SOURCE-HTTP"}]});
        let cause = summarized("run", json!({}), body, true)["cause"].clone();
        assert!(
            cause["message"]
                .as_str()
                .unwrap()
                .starts_with("CLY-SOURCE-HTTP: "),
            "{cause}"
        );
    }

    #[test]
    fn a_failure_told_in_words_has_a_cause() {
        let warning = "Warning: plain HTTP is enabled.";
        let enrich =
            "ENR-FIELD-REQUIRED [pipeline] A required field is missing. at /enrich/tag/model";
        let body = json!({"exit_code": 2, "messages": [warning, "Stage tag (enrich) is not valid:", enrich]});
        let result = summarized("validate", json!({"pipeline": "p.yaml"}), body, true);
        assert_eq!(result["cause"]["code"], "ENR-FIELD-REQUIRED", "{result}");
        assert_eq!(result["cause"]["message"], enrich);
        assert_eq!(result["cause"]["key"], "/enrich/tag/model");
        assert_eq!(result["cause"]["file"], "p.yaml");
        assert!(result["cause"]["fix"].is_string(), "{result}");

        for (message, code) in [
            (
                "State reset failed: CLY-STATE-RESET-STREAM-UNKNOWN: the pipeline does not select stream `nope`.",
                "CLY-STATE-RESET-STREAM-UNKNOWN",
            ),
            (
                "State reset failed: pipeline_not_found: nothing is committed yet.",
                "pipeline_not_found",
            ),
        ] {
            let body = json!({"exit_code": 2, "messages": [message]});
            let result = summarized("reset_state", json!({}), body, true);
            assert_eq!(result["cause"]["code"], code, "{result}");
        }

        let body = json!({"exit_code": 2, "messages": [warning, "Read-state file must be JSON."]});
        let result = summarized("sample", json!({}), body, true);
        assert_eq!(
            result["cause"],
            json!({"message": "Read-state file must be JSON."})
        );
        assert_eq!(result["next"], FIX_THE_CAUSE);

        let body = json!({"exit_code": 2, "messages": [warning]});
        let result = summarized("list_streams", json!({}), body, true);
        assert!(result.get("cause").is_none(), "{result}");
        assert!(
            result["next"]
                .as_str()
                .unwrap()
                .starts_with("Read `messages`")
        );
    }

    #[test]
    fn lost_data_leads_the_next_step() {
        let body = json!({"exit_code": 0, "output": {
            "outputs": [],
            "warnings": ["The response of stream `orders` shows more pages and only one was read."],
            "schema_validation": {"orders": {"rows_with_nulled_values": 2}},
        }});
        let result = summarized("run", json!({}), body, false);
        let next = result["next"].as_str().unwrap();
        assert!(next.starts_with("Tell the person first: "), "{next}");
        assert!(next.contains("more pages (`output.warnings`)"), "{next}");
        assert!(next.contains("became null"), "{next}");
        assert!(next.ends_with(RUN_THEN), "{next}");

        let body = json!({"exit_code": 0, "output": {"null_values": {"orders": {"fields": []}}}});
        let result = summarized("check", json!({}), body, false);
        assert_eq!(
            result["next"],
            "Tell the person first: values became null (`output.null_values`)."
        );

        let clean = json!({"exit_code": 0, "output": {
            "schema_validation": {"orders": {"rows_with_nulled_values": 0}},
        }});
        let result = summarized("run", json!({}), clean, false);
        assert_eq!(result["next"], RUN_THEN);
    }

    #[test]
    fn a_held_stage_is_busy_and_not_failed() {
        let body = |exit_code: u8| {
            json!({"exit_code": exit_code, "output": {"stages": [
                {"stage": "a", "tool": "transform", "status": "busy",
                 "error_code": "pipeline_active", "command": "clyote run p.yaml --stage a"},
            ]}})
        };
        let result = summarized("run", json!({}), body(75), true);
        assert_eq!(result["status"], "busy");
        assert_eq!(result["stages"][0]["status"], "busy");
        let next = result["next"].as_str().unwrap();
        assert!(next.starts_with("Another run holds"), "{result}");
        assert!(next.contains("later"), "{result}");
        let result = summarized("run", json!({}), body(1), true);
        assert_eq!(result["status"], "failed");
    }

    #[test]
    fn status_before_a_first_run_says_that_nothing_is_committed() {
        let body = json!({"exit_code": 2, "output": {"code": "pipeline_not_found"}});
        let read = summarized("status", json!({}), body, true);
        let next = read["next"].as_str().unwrap();
        assert!(next.starts_with("Nothing is committed yet"), "{next}");
    }

    #[test]
    fn a_destination_status_does_not_read_is_checked_by_the_person() {
        let dir = std::env::temp_dir().join(format!("clyote-mcp-next-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        for (file, destination) in [
            ("remote.yaml", "clickhouse"),
            ("local.yaml", "local"),
            ("database.yaml", "duckdb"),
            ("server.yaml", "postgres"),
            ("objects.yaml", "s3"),
            ("warehouse.yaml", "bigquery"),
        ] {
            std::fs::write(
                dir.join(file),
                format!("destination: {{manifest: {destination}}}\n"),
            )
            .unwrap();
        }
        let after = |file: &str, status: &str| {
            let mut reply = Reply {
                body: json!({"status": status, "next": "Call status before running again."}),
                is_error: false,
            };
            let arguments = json!({ "pipeline": file });
            for_the_person(&dir.join(file), arguments.as_object().unwrap(), &mut reply);
            reply.body["next"].as_str().unwrap().to_owned()
        };
        let refused = after("remote.yaml", "timed_out");
        assert!(
            refused.contains("status pipeline remote.yaml`"),
            "{refused}"
        );
        assert!(refused.starts_with("Do not run again yet"), "{refused}");
        assert_eq!(
            after("local.yaml", "ok"),
            "Call status before running again."
        );
        // After a run, `export` is not offered where it reads nothing.
        let ran = |file: &str| {
            let mut reply = Reply {
                body: json!({"status": "ok", "next": format!("{RUN_THEN} Labels wait.")}),
                is_error: false,
            };
            let arguments = json!({ "pipeline": "orders" });
            for_the_person(&dir.join(file), arguments.as_object().unwrap(), &mut reply);
            reply.body["next"].as_str().unwrap().to_owned()
        };
        assert_eq!(ran("local.yaml"), format!("{RUN_THEN} Labels wait."));
        // A DuckDB file, a PostgreSQL database and a bucket are read by `export` and `query` too.
        for read in ["database.yaml", "server.yaml", "objects.yaml"] {
            assert_eq!(ran(read), format!("{RUN_THEN} Labels wait."), "{read}");
        }
        // `status` reads a BigQuery table, and `export` does not.
        assert_eq!(
            ran("warehouse.yaml"),
            format!("{RUN_THEN_IN_PLACE} Labels wait.")
        );
        let refused_by_both = ran("remote.yaml");
        assert!(
            refused_by_both.contains("`clyote status pipeline orders`"),
            "{refused_by_both}"
        );
        assert!(
            refused_by_both.contains("read only a `local`"),
            "{refused_by_both}"
        );
        assert!(
            refused_by_both.ends_with("Labels wait."),
            "{refused_by_both}"
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_planned_stage_says_that_nothing_was_written() {
        // Without effects the agent has the whole document and says where it goes.
        let mut reply = Reply {
            body: json!({"exit_code": 0, "output": {"plan": true, "content": "id: shop"}}),
            is_error: false,
        };
        summarize(
            "create_pipeline",
            false,
            false,
            json!({"name": "shop", "plan": true}).as_object().unwrap(),
            &EnrichStages::default(),
            &mut reply,
        );
        let next = reply.body["next"].as_str().unwrap().to_owned();
        assert!(
            next.contains("save it yourself") && next.contains("pipelines/shop/pipeline.yaml"),
            "{next}"
        );
        let body = json!({"exit_code": 0, "output": {"plan": true, "content": "transform:"}});
        let planned = summarized("create_stage", json!({"plan": true}), body.clone(), false);
        assert!(
            planned["next"]
                .as_str()
                .unwrap()
                .starts_with("Nothing was written."),
            "{planned}"
        );
        for (name, arguments) in [
            (
                "create_pipeline",
                json!({"plan": true, "destination": "local"}),
            ),
            (
                "create_source",
                json!({"plan": true, "from_registry": true}),
            ),
        ] {
            let planned = summarized(name, arguments, body.clone(), false);
            assert!(
                planned["next"]
                    .as_str()
                    .unwrap()
                    .starts_with("Nothing was written."),
                "{planned}"
            );
        }
        let added = summarized("create_stage", json!({}), body, false);
        assert_eq!(added["next"], "Call validate, then sample.");
    }

    #[test]
    fn a_new_pipeline_says_first_what_it_waits_for() {
        let body = json!({"exit_code": 0, "output": {
            "pipeline": "pipelines/shop/pipeline.yaml",
            "references_to_fill": [{"role": "source", "name": "password", "reference": "env:SHOP_DB_PASSWORD"}],
            "warnings": ["Stream `orders` is appended whole on every run."],
        }});
        let local = json!({"destination": "local"});
        let created = summarized("create_pipeline", local.clone(), body.clone(), false);
        let next = created["next"].as_str().unwrap();
        assert!(next.starts_with("Tell the person first: "), "{next}");
        assert!(next.contains("`SHOP_DB_PASSWORD` must be set"), "{next}");
        assert!(next.contains("`output.warnings`"), "{next}");
        assert!(next.ends_with(VALIDATE_THEN_SAMPLE), "{next}");
        let plain = json!({"exit_code": 0, "output": {"pipeline": "pipelines/shop/pipeline.yaml"}});
        let loaded = summarized("create_pipeline", local, plain.clone(), false);
        assert_eq!(loaded["next"], VALIDATE_THEN_SAMPLE);
        for arguments in [json!({}), json!({"destination": "none"})] {
            let none = summarized("create_pipeline", arguments, plain.clone(), false);
            let next = none["next"].as_str().unwrap();
            assert!(next.contains("no destination is set"), "{next}");
            assert!(next.contains("`destination`: \"local\""), "{next}");
            assert!(next.ends_with(VALIDATE_THEN_SAMPLE), "{next}");
        }
    }

    #[test]
    fn a_source_sample_refuses_is_run_by_the_person() {
        let dir = std::env::temp_dir().join(format!("clyote-mcp-source-{}", std::process::id()));
        for folder in ["pipelines", "manifests/shop", "manifests/api"] {
            std::fs::create_dir_all(dir.join(folder)).unwrap();
        }
        std::fs::write(dir.join("manifests/shop/manifest.yaml"), "kind: mysql\n").unwrap();
        std::fs::write(dir.join("manifests/api/manifest.yaml"), "kind: manifest\n").unwrap();
        for name in ["shop", "api"] {
            std::fs::write(
                dir.join(format!("pipelines/{name}.yaml")),
                format!("id: {name}\nsource: {{manifest: {name}}}\n"),
            )
            .unwrap();
        }
        let after = |name: &str, arguments: Value, said: &str| {
            let mut reply = Reply {
                body: json!({"status": "ok", "next": said}),
                is_error: false,
            };
            let file = dir.join(format!("pipelines/{name}.yaml"));
            for_the_person(&file, arguments.as_object().unwrap(), &mut reply);
            reply.body["next"].as_str().unwrap().to_owned()
        };
        // `create_pipeline` names no Pipeline: the one it wrote gives its id.
        let created = after("shop", json!({}), VALIDATE_THEN_SAMPLE);
        assert!(created.starts_with("Call validate. "), "{created}");
        assert!(
            created.contains("`clyote run pipeline shop --sample`"),
            "{created}"
        );
        assert!(created.contains("`clyote run pipeline shop`"), "{created}");
        let validated = after("shop", json!({"pipeline": "shop"}), SAMPLE_NEXT);
        assert!(!validated.contains("Call sample"), "{validated}");
        assert!(validated.contains("`mysql`"), "{validated}");
        for name in ["api", "shop"] {
            let arguments = if name == "api" {
                json!({"pipeline": name})
            } else {
                json!({"pipeline": name, "stage": "clean"})
            };
            assert_eq!(after(name, arguments, SAMPLE_NEXT), SAMPLE_NEXT);
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_refused_argument_is_named_by_the_fix() {
        let body = json!({"diagnostics": [{"code": ARGUMENT_INVALID, "path": "/arguments/manifest",
            "message": "No file with this name is in the working directory."}]});
        let result = summarized("detect_pagination", json!({"manifest": "shop"}), body, true);
        let fix = result["cause"]["fix"].as_str().unwrap();
        assert!(fix.starts_with("Correct the argument `manifest`"), "{fix}");
        assert!(!fix.contains("help install"), "{fix}");
    }

    #[test]
    fn an_id_without_a_manifest_is_told_in_the_commands_words_and_names_the_tool() {
        let cli = clyote_core::product::binary::CLI;
        let said = format!(
            "No manifest has this id: run `{cli} list sources` to see the ids. Did you mean `usgs-earthquakes`?"
        );
        let body = json!({"exit_code": 2, "diagnostics": [
            {
                "code": "CLY-SOURCE-PULL-ID-UNKNOWN",
                "event": "clyote_source_pull_failed",
                "level": "ERROR",
                "message": "[ERROR] clyote_source_pull_failed code=CLY-SOURCE-PULL-ID-UNKNOWN",
            },
            {"code": "CLY-MANIFEST-NOT-FOUND", "level": "ERROR", "message": said},
        ]});
        let result = summarized("create_pipeline", json!({}), body, true);
        assert_eq!(
            result["cause"]["code"], "CLY-MANIFEST-NOT-FOUND",
            "{result}"
        );
        assert_eq!(
            result["cause"]["message"],
            "No manifest has this id: run `list_sources` to see the ids. Did you mean `usgs-earthquakes`?"
        );
        let fix = result["cause"]["fix"].as_str().unwrap();
        assert!(fix.contains("`list_sources`"), "{fix}");
        assert!(fix.contains("`list_destinations`"), "{fix}");
        assert!(!result["diagnostics"].to_string().contains("list sources"));

        // A line of the log is still the cause when the command says no more.
        let body = json!({"exit_code": 4, "diagnostics": [{
            "code": "CLY-SOURCE-PULL-OFFLINE",
            "event": "clyote_source_pull_failed",
            "message": "[ERROR] clyote_source_pull_failed code=CLY-SOURCE-PULL-OFFLINE",
        }]});
        let result = summarized("create_pipeline", json!({}), body, true);
        assert_eq!(
            result["cause"]["code"], "CLY-SOURCE-PULL-OFFLINE",
            "{result}"
        );
    }

    #[test]
    fn a_refusal_of_a_command_names_arguments_not_flags() {
        let tool = |name: &str| {
            let tools = crate::tools::TOOLS.iter();
            tools.into_iter().find(|tool| tool.name == name).unwrap()
        };
        let mut body = json!({"diagnostics": [{"message": "create stage --kind enrich also needs: --stream NAME; --enrich-max-tokens N."}],
            "cause": {"fix": "Read the message, fix the flag, and run the command again."}});
        let arguments = json!({"kind": "enrich"});
        in_argument_words(
            tool("create_stage"),
            arguments.as_object().unwrap(),
            &mut body,
        );
        assert_eq!(
            body["diagnostics"][0]["message"],
            "An enrich stage also needs: `enrich_stream` NAME; `enrich_max_tokens` N."
        );
        assert_eq!(
            body["cause"]["fix"],
            "Read the message, correct the argument it names, and call create_stage again."
        );
        let said = with_arguments(
            "add `--client-side-range`, or see `--help`.",
            tool("repair"),
            "stream",
        );
        assert_eq!(said, "add `client_side_range`, or see `--help`.");
    }

    #[test]
    fn an_export_says_how_many_of_how_many_it_holds() {
        let body = json!({"exit_code": 0, "records": [{"id": 1}], "rows_total": 98});
        let result = summarized("export", json!({}), body, false);
        assert_eq!(result["rows"], 1);
        assert_eq!(result["rows_total"], 98);
        assert!(
            result["next"].as_str().unwrap().contains("limit"),
            "{result}"
        );
        let whole = json!({"exit_code": 0, "records": [{"id": 1}], "rows_total": 1});
        let result = summarized("export", json!({}), whole, false);
        assert!(result.get("next").is_none(), "{result}");
    }

    #[test]
    fn a_run_names_its_streams_and_says_what_to_call() {
        let body = json!({"exit_code": 0, "output": {
            "outputs": [{"stream": "[null,\"orders\"]", "records": 3}],
            "postgres_outputs": [{"stream": "[null,\"customers\"]", "records": 2}],
        }});
        let result = summarized("run", json!({}), body, false);
        assert_eq!(result["output"]["outputs"][0]["stream"], "orders");
        assert_eq!(
            result["output"]["postgres_outputs"][0]["stream"],
            "customers"
        );
        let next = result["next"].as_str().unwrap();
        assert!(
            next.contains("status") && next.contains("export"),
            "{result}"
        );
    }

    #[test]
    fn a_manifest_with_something_left_out_says_so_first() {
        let next = |name: &str, manifest: &str| {
            let body = json!({"exit_code": 0, "manifest": manifest});
            summarized(name, json!({}), body, false)["next"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        let draft =
            "# GAP: url_base: replace placeholder\nbase_url: https://api.example.invalid/\n";
        for manifest in [draft, "# GAP: auth\n", "id: a\n"] {
            let said = next("create_source", manifest);
            assert!(
                said.starts_with("Nothing was written: the call had no `write: true`."),
                "{said}"
            );
        }
        assert!(next("create_source", draft).contains("`base_url`"));
        assert!(next("create_source", "# GAP: auth\n").contains("`# GAP:`"));
        let missed = "# GAP: pagination for stream 'a' was not detected\n";
        assert!(next("detect_pagination", missed).starts_with("No pagination was added"));
        assert!(next("detect_pagination", "id: a\n").starts_with("Save"));
        let body = json!({"exit_code": 0, "manifest": missed,
                          "messages": ["detected pagination 'offset' for stream 'b' using 2 GET request(s)"]});
        let result = summarized("detect_pagination", json!({}), body, false);
        let some = result["next"].as_str().unwrap();
        assert!(
            some.starts_with("Save") && some.contains("Some streams"),
            "{result}"
        );
        let body = json!({"exit_code": 0, "manifest": "id: a\n"});
        let result = summarized("create_source", json!({"name": "shop"}), body, false);
        assert_eq!(
            result["next"],
            "Nothing was written: the call had no `write: true`. Call create_source again with `write: true` to write manifests/shop/manifest.yaml, then call create_pipeline."
        );
        // A server that writes no file does not ask for `write`.
        let mut reply = Reply {
            body: json!({"exit_code": 0, "manifest": "id: a\n"}),
            is_error: false,
        };
        let arguments = json!({"name": "shop"});
        summarize(
            "create_source",
            true,
            false,
            arguments.as_object().unwrap(),
            &EnrichStages::default(),
            &mut reply,
        );
        assert_eq!(
            reply.body["next"],
            "Nothing was written, and this server writes no file: save `manifest` as manifests/shop/manifest.yaml yourself, then call create_pipeline."
        );
    }

    #[test]
    fn an_enrich_stage_is_never_sampled_and_its_labels_come_first() {
        let next = |name: &str, arguments: Value, enrich: &EnrichStages| {
            let mut reply = Reply {
                body: json!({"exit_code": 0, "output": {}}),
                is_error: false,
            };
            summarize(
                name,
                true,
                true,
                arguments.as_object().unwrap(),
                enrich,
                &mut reply,
            );
            reply.body["next"].as_str().unwrap().to_owned()
        };
        let labelled = EnrichStages {
            ids: vec!["notes".to_owned()],
            unlabelled: Vec::new(),
            unapproved: false,
        };
        let waiting = EnrichStages {
            ids: vec!["notes".to_owned()],
            unlabelled: vec![("notes".to_owned(), "topic".to_owned())],
            unapproved: false,
        };
        for (name, arguments) in [
            ("create_stage", json!({"kind": "enrich"})),
            ("validate", json!({"stage": "notes"})),
        ] {
            let ready = next(name, arguments.clone(), &labelled);
            assert!(ready.contains("`with_enrich`"), "{ready}");
            assert!(!ready.contains("sample"), "{ready}");
            let first = next(name, arguments, &waiting);
            assert!(first.contains("enrich_propose_taxonomy"), "{first}");
            assert!(first.contains("`topic` of stage `notes`"), "{first}");
            assert!(!first.contains("sample"), "{first}");
        }
        let planned = next("run", json!({"plan": true}), &waiting);
        assert!(planned.contains("enrich_propose_taxonomy"), "{planned}");
        let other = next("validate", json!({}), &labelled);
        assert_eq!(other, "Call sample.");
    }

    #[test]
    fn a_stage_failure_has_a_code_and_a_fix_in_the_words_of_the_tools() {
        let body = json!({"exit_code": 3, "messages": ["transform output a: no table columns"]});
        let result = summarized("sample", json!({"stage": "clean"}), body.clone(), true);
        assert_eq!(
            result["cause"]["code"], "CLY-MCP-STAGE-SAMPLE-FAILED",
            "{result}"
        );
        assert!(
            result["cause"]["fix"]
                .as_str()
                .unwrap()
                .contains("`messages`")
        );
        // A call that samples no stage takes the words alone, and no stage code.
        let result = summarized("sample", json!({}), body, true);
        assert_eq!(
            result["cause"],
            json!({"message": "transform output a: no table columns"}),
            "{result}"
        );
        let body = json!({"exit_code": 3, "output": {"code": "CLY-RUN-STAGE-FAILED"}});
        let result = summarized("run", json!({}), body, true);
        let fix = result["cause"]["fix"].as_str().unwrap();
        assert!(
            fix.contains("call run with `stage`") && !fix.contains("stderr"),
            "{result}"
        );
    }

    #[test]
    fn a_consent_that_would_be_refused_for_the_digest_is_not_asked_for() {
        let dir = std::env::temp_dir().join(format!("clyote-mcp-approval-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let text = "kind: pipeline\nid: c\nenrich:\n  notes: {}\n";
        std::fs::write(dir.join("c.yaml"), text).unwrap();
        std::fs::write(dir.join("t.yaml"), "kind: pipeline\nid: t\n").unwrap();
        let pin = clyote_core::digest::sha256_hex(text.as_bytes());
        let next = |name: &str, arguments: Value, waits: bool, pin: Option<&str>| {
            let arguments = arguments.as_object().unwrap().clone();
            let mut body = json!({"exit_code": 0, "output": {}});
            if waits {
                body["confirm_required"] = Value::from("c:enrich");
            }
            let mut reply = Reply {
                body,
                is_error: false,
            };
            let file = dir.join(arguments["pipeline"].as_str().unwrap_or_default());
            let enrich = EnrichStages::of(name, &file, &arguments, pin);
            summarize(name, true, true, &arguments, &enrich, &mut reply);
            reply.body["next"].as_str().unwrap_or_default().to_owned()
        };
        let variable = "--pass-env CLYOTE_ENRICH_MCP_PIPELINE_SHA256";
        let other = "0".repeat(64);
        for name in ["run", "enrich_propose_taxonomy"] {
            let plan = json!({"pipeline": "c.yaml", "plan": true});
            let consent = json!({"pipeline": "c.yaml"});
            for pin in [None, Some(other.as_str())] {
                assert!(next(name, plan.clone(), false, pin).contains(variable));
                assert!(next(name, consent.clone(), true, pin).contains(variable));
            }
            assert!(!next(name, plan, false, Some(&pin)).contains(variable));
            assert!(!next(name, consent.clone(), true, Some(&pin)).contains(variable));
            // A call that ran was not refused, and a Pipeline with no enrich stage pays nothing.
            assert!(!next(name, consent, false, None).contains(variable));
            let free = json!({"pipeline": "t.yaml", "plan": true});
            assert!(!next(name, free, false, None).contains(variable));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_secret_that_cannot_be_read_names_the_option_that_passes_it_on() {
        for code in SECRET_UNREAD {
            let body = json!({"exit_code": 2, "diagnostics": [{"code": code, "hint": "Set it."}]});
            let result = summarized("run", json!({}), body, true);
            let fix = result["cause"]["fix"].as_str().unwrap();
            assert!(
                fix.starts_with("Set it.") && fix.contains("`--secret-env NAME`"),
                "{fix}"
            );
        }
        let body = json!({"exit_code": 2, "diagnostics": [{"code": "CLY-X", "hint": "Set it."}]});
        let result = summarized("run", json!({}), body, true);
        assert_eq!(result["cause"]["fix"], "Set it.");
    }

    #[test]
    fn a_run_whose_commit_is_unknown_is_never_told_to_run_again() {
        for output in [
            json!({"code": "commit_outcome_unknown", "commit_outcome": "unknown",
                   "hint": "Run again with the same idempotency key."}),
            json!({"error_code": "CLY-COMMIT-OUTCOME-UNKNOWN"}),
            json!({"run_state": "unknown"}),
            json!({"stages": [{"stage": "clean", "status": "failed",
                               "code": "commit_outcome_unknown"}]}),
        ] {
            for name in ["run", "repair"] {
                let body = json!({"exit_code": 3, "output": output.clone()});
                let result = summarized(name, json!({"pipeline": "p.yaml"}), body, true);
                let next = result["next"].as_str().unwrap();
                assert!(next.contains("Do not call `run` or `repair`"), "{result}");
                assert!(!next.contains("call this tool again"), "{result}");
                assert!(!next.contains("call run with `stage`"), "{result}");
                assert!(!result.to_string().contains("Run again"), "{result}");
            }
        }
        let body = json!({"exit_code": 3, "output": {"code": "execution_failed"}});
        let result = summarized("run", json!({"pipeline": "p.yaml"}), body, true);
        assert!(
            !result["next"].as_str().unwrap().contains("unknown"),
            "{result}"
        );
    }

    #[test]
    fn a_stopped_ops_call_that_writes_says_what_to_look_at() {
        let stopped = |name: &str, arguments: Value| {
            let body = json!({"timed_out": true});
            summarized(name, arguments, body, true)["next"]
                .as_str()
                .map(str::to_owned)
        };
        for (name, arguments) in [
            ("ops_repartition", json!({"pipeline": "p.yaml"})),
            ("ops_expire_snapshots", json!({"pipeline": "p.yaml"})),
            ("ops_publish_files", json!({"pipeline": "p.yaml"})),
            ("ops_clean", json!({"pipeline": "p.yaml", "delete": true})),
            ("ops_index_history", json!({"pipeline": "p.yaml"})),
            ("ops_copy_attachments", json!({})),
        ] {
            let next = stopped(name, arguments).unwrap_or_default();
            assert!(next.contains("may have written"), "{name}: {next}");
        }
        for (name, arguments) in [
            ("ops_clean", json!({"pipeline": "p.yaml"})),
            ("ops_audit_history", json!({"pipeline": "p.yaml"})),
        ] {
            assert_eq!(stopped(name, arguments), None, "{name}");
        }
    }

    #[test]
    fn a_failure_names_the_file_the_key_and_the_fix() {
        let body = json!({"exit_code": 2, "diagnostics": [{
            "code": "CLY-DOCUMENT-UNKNOWN-FIELD", "document": "pipeline", "path": "/foo",
            "message": "Unknown field.", "hint": "Remove it."
        }]});
        let result = summarized("validate", json!({"pipeline": "p.yaml"}), body, true);
        assert_eq!(result["status"], "failed");
        assert_eq!(
            result["cause"],
            json!({"code": "CLY-DOCUMENT-UNKNOWN-FIELD", "message": "Unknown field.",
                   "file": "p.yaml", "key": "/foo", "fix": "Remove it."})
        );
        let refused = json!({"diagnostics": [{
            "code": "CLY-MCP-ARGUMENT-INVALID", "path": "/arguments/pipeline", "message": "m"
        }]});
        let result = summarized("sample", json!({"pipeline": "../x"}), refused, true);
        assert_eq!(result["status"], "refused");
        assert_eq!(result["cause"]["file"], "../x");
        assert!(result["cause"]["fix"].is_string(), "{result}");
        assert!(result.get("next").is_none(), "{result}");
        let refused = json!({"diagnostics": [{
            "code": "CLY-MCP-ARGUMENT-INVALID", "path": "/arguments/run_id", "message": "m"
        }]});
        let result = summarized("status", json!({"run_id": "r"}), refused, true);
        assert!(result["cause"].get("file").is_none(), "{result}");
    }

    #[test]
    fn a_file_written_beside_a_config_location_is_said_to_be_elsewhere() {
        let here = std::env::temp_dir();
        let next = |location: &str| {
            let mut body = json!({"next": "Call validate, then sample."});
            lead_next(&Location::parse(location).unwrap(), &here, &mut body);
            body["next"].as_str().unwrap().to_owned()
        };
        let told = next("gs://example-bucket/config");
        assert!(
            told.starts_with("The file is in the working directory"),
            "{told}"
        );
        assert!(told.ends_with("Call validate, then sample."), "{told}");
        assert_eq!(
            next(&here.display().to_string()),
            "Call validate, then sample."
        );
    }
}
