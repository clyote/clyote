//! The tools that need one command and no module of their own: what each passes to the command and
//! how it hands back what the command printed. `explain` reads the registry and starts nothing.
use super::*;

pub(super) fn validate(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    // The word after `validate` says which kind the call named.
    let project = admitted.path("serve_project");
    let manifest = admitted.path("manifest");
    let (word, file) = if !project.as_os_str().is_empty() {
        ("project", Some(project))
    } else if !manifest.as_os_str().is_empty() {
        ("source", Some(manifest))
    } else {
        ("pipeline", None)
    };
    let mut argv = words(&["validate", word, "--json"]);
    match file {
        Some(file) => {
            argv.push("--".into());
            argv.push(file.into());
        }
        // A stage belongs to a Pipeline: the guard refuses it with the other two.
        None => name_part(&mut argv, arguments, admitted, &["stage"]),
    }
    let captured = clyote_with(server, id, admitted, ChildEnvironment::Probe, argv)?;
    Ok(report(captured, Shape::Json))
}

pub(super) fn explain(
    _: &Server,
    arguments: &Arguments<'_>,
    _: &Value,
    _: &Admitted,
) -> Result<Reply, Stop> {
    let code = arguments.required_text("code");
    let Some(entry) = clyote_core::diagnostic_registry::lookup(code) else {
        return Err(Stop::Refused(Refusal::new(
            ARGUMENT_INVALID,
            &pointer("code"),
            "No diagnostic code with this name is registered.",
        )));
    };
    Ok(Reply {
        body: json!({
            "output": {
                "code": entry.code,
                "summary": entry.summary,
                "action": entry.action,
            }
        }),
        is_error: false,
    })
}

/// Ends `argv` with the Pipeline of the call, by position, as every command takes it.
pub(super) fn name_pipeline(argv: &mut Vec<OsString>, admitted: &Admitted) {
    argv.push("--".into());
    argv.push(admitted.pipeline().into());
}

/// [`name_pipeline`] with the part of the Pipeline that the arguments `named` give: `stage`,
/// `step` or `stream`.
pub(super) fn name_part(
    argv: &mut Vec<OsString>,
    arguments: &Arguments<'_>,
    admitted: &Admitted,
    named: &[&str],
) {
    let parts = part_words(arguments, admitted.pipeline(), named);
    match parts.as_slice() {
        [] => name_pipeline(argv, admitted),
        [one] => {
            argv.push("--".into());
            argv.push(one.clone());
        }
        // Two parts are more than one position says. No tool takes two: the check of the
        // arguments refuses `stage` with `step`.
        several => argv.extend(several.iter().map(|part| {
            let mut word = OsString::from("--select=");
            word.push(part);
            word
        })),
    }
}

/// The Pipeline `file` and one part as one word, for each argument of `named` that the call gives:
/// `FILE.extract.STREAM`, `FILE.TOOL.STAGE` or `FILE.STEP`, the forms that name one part only.
/// [`spawn`] says which file it is, so the word is never taken for another file.
pub(super) fn part_words(arguments: &Arguments<'_>, file: &Path, named: &[&str]) -> Vec<OsString> {
    named
        .iter()
        .filter_map(|name| {
            let text = arguments.text(name)?;
            let mut word = file.as_os_str().to_owned();
            word.push(match *name {
                "stream" => format!(".extract.{text}"),
                "stage" => format!(".{}.{text}", stage_tool(file, text)),
                _ => format!(".{text}"),
            });
            Some(word)
        })
        .collect()
}

/// The step that declares the stage `stage`. A stage that no step declares is written as a
/// transform stage, and the command says that there is none.
fn stage_tool(file: &Path, stage: &str) -> &'static str {
    use clyote_core::transform::{Tool, stages};
    let document = clyote_core::read_document_value(file, "pipeline").unwrap_or(Value::Null);
    Tool::ALL
        .into_iter()
        .find(|tool| {
            stages(&document, *tool)
                .iter()
                .any(|entry| entry.id == stage)
        })
        .unwrap_or(Tool::Transform)
        .key()
}

/// A command that takes `--json` and the Pipeline, and reads from the source.
fn source_command(
    server: &Server,
    id: &Value,
    admitted: &Admitted,
    command: &[&str],
    extra: Vec<OsString>,
) -> Result<Reply, Stop> {
    let mut argv = words(command);
    argv.push("--json".into());
    argv.extend(extra);
    name_pipeline(&mut argv, admitted);
    Ok(report(clyote(server, id, admitted, argv)?, Shape::Json))
}

pub(super) fn list_streams(
    server: &Server,
    _: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    source_command(
        server,
        id,
        admitted,
        &["list", "streams", "pipeline"],
        Vec::new(),
    )
}

pub(super) fn sample(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    if arguments.value("all") == Some(&Value::Bool(true)) {
        let mut argv = words(&["run", "pipeline", "--sample", "--all-records"]);
        let state = admitted.path("state");
        if !state.as_os_str().is_empty() {
            argv.push(path_flag("--state", state));
        }
        name_pipeline(&mut argv, admitted);
        let returned = arguments.number("max_returned_records").unwrap_or(50) as usize;
        return Ok(report(
            clyote(server, id, admitted, argv)?,
            Shape::Records { returned },
        ));
    }
    if arguments
        .text("stage")
        .is_some_and(|stage| is_enrich_stage(admitted.pipeline(), stage))
    {
        return Err(Refusal::new(
            ARGUMENT_INVALID,
            &pointer("stage"),
            "A sample of an enrich stage would call its model, which costs money, so there is none.",
        )
        .with_hint(
            "Call run with `stage`, `with_enrich` and no `confirm`: it answers with what the stage would call and cost.",
        )
        .into());
    }
    let source = arguments.text("source");
    let kind = if source.is_some() {
        "source"
    } else {
        "pipeline"
    };
    // The tool keeps nothing: `run` with `sample` is the one that does.
    let mut argv = words(&["run", kind, "--sample", "--json", "--no-keep"]);
    for name in ["pages", "limit", "stream"] {
        arguments.flag(name, &format!("--{name}"), &mut argv);
    }
    if let Some(source) = source {
        for name in ["source_value", "source_secret"] {
            arguments.flag(name, &format!("--{}", name.replace('_', "-")), &mut argv);
        }
        argv.push("--".into());
        argv.push(source.into());
        return Ok(report(clyote(server, id, admitted, argv)?, Shape::Json));
    }
    let input = admitted.path("input");
    if !input.as_os_str().is_empty() {
        argv.push(path_flag("--input", input));
    }
    name_part(&mut argv, arguments, admitted, &["stage"]);
    // A sample of a stage reads what was committed, with what its stores need.
    let captured = if arguments.text("stage").is_some() {
        let command = command_for_read(server, &server.clyote, &admitted.stores, false);
        spawn_clyote(server, id, admitted, command, argv)?
    } else {
        clyote_with(server, id, admitted, ChildEnvironment::Clyote, argv)?
    };
    let mut reply = report(captured, Shape::Json);
    if arguments.value("stage").is_some() {
        export::drop_sample_control_columns(&mut reply.body);
    }
    Ok(reply)
}

fn is_enrich_stage(pipeline: &Path, stage: &str) -> bool {
    clyote_core::read_document_value(pipeline, "pipeline").is_ok_and(|document| {
        clyote_core::transform::stages(&document, clyote_core::transform::Tool::Enrich)
            .iter()
            .any(|entry| entry.id == stage)
    })
}

pub(super) fn check(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut extra = Vec::new();
    arguments.flag("timeout_seconds", "--timeout-seconds", &mut extra);
    // Reaches this line only with --allow-effects: a call with `notify` is one with an effect.
    arguments.flag("notify", "--notify", &mut extra);
    // The destination check asks the store for write access with the server's credentials, so a
    // read-only server reaches the source alone.
    if !server.allow_effects {
        extra.push("--only=source".into());
    }
    // A model key goes only to a Pipeline the operator approved by digest, which a check is not.
    extra.push("--keyless-models".into());
    // Where the operator approved a Pipeline, the address another one names is not asked.
    let unasked = if server.allow_effects {
        unapproved_models(server, admitted.pipeline())
    } else {
        Vec::new()
    };
    if !unasked.is_empty() {
        extra.push("--no-models".into());
    }
    let mut reply = source_command(server, id, admitted, &["check", "pipeline"], extra)?;
    say_unasked(&mut reply.body, &unasked);
    Ok(reply)
}

pub(super) fn create_pipeline(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    // The command reads an address or a document given as `--source`, with the secrets named
    // beside it: here the address is the agent's to write, so only an id is taken.
    if arguments.text("source").is_some_and(names_a_document) {
        return Err(Stop::Refused(Refusal::new(
            ARGUMENT_INVALID,
            &pointer("source"),
            guard::ID_ONLY,
        )));
    }
    let mut argv = words(&["create", "pipeline", "--json", "--yes"]);
    argv.push(path_flag("--dir", admitted.path("dir")));
    for name in [
        "source",
        "destination",
        "source_value",
        "source_secret",
        "destination_value",
        "destination_secret",
        "stream",
        "cursor",
        "sync_mode",
        "write_mode",
        "record_as",
        "force",
        "plan",
    ] {
        arguments.flag(name, &format!("--{}", name.replace('_', "-")), &mut argv);
    }
    // With `--yes` the command takes `local`; an agent writes a destination only where it names one.
    if arguments.value("destination").is_none() {
        argv.extend(["--destination".into(), "none".into()]);
    }
    // A plan writes nothing, so it needs no `force` to say what a call would write.
    let planned = arguments.value("plan") == Some(&Value::Bool(true));
    if planned && arguments.value("force") != Some(&Value::Bool(true)) {
        argv.push("--force".into());
    }
    // The name is the command's NAME: after `--`, a text that starts with a dash is never a flag.
    if let Some(name) = arguments.text("name") {
        argv.push("--".into());
        argv.push(name.into());
    }
    let mut command = command_for(server, &server.clyote, ChildEnvironment::Probe);
    // A plan writes nothing in the bundle, its scratch files included.
    if !planned {
        for variable in ["TMPDIR", "TMP", "TEMP"] {
            command.env(variable, admitted.path("dir"));
        }
    }
    let captured = spawn(
        server,
        id,
        admitted,
        command,
        argv,
        CLYOTE_UNAVAILABLE,
        "The clyote executable",
    )?;
    let mut reply = command_report(captured);
    name_the_arguments(&mut reply);
    Ok(reply)
}

/// The options of `create pipeline` that a message of the command can name, and whether the
/// argument of `create_pipeline` that each one is takes a list.
const CREATE_OPTIONS: [(&str, bool); 12] = [
    ("source_value", true),
    ("source_secret", true),
    ("destination_value", true),
    ("destination_secret", true),
    ("stream", true),
    ("cursor", true),
    ("source", false),
    ("destination", false),
    ("write_mode", false),
    ("record_as", false),
    ("sync_mode", false),
    ("force", false),
];

/// The command speaks of its options; the agent gives arguments of a tool.
fn name_the_arguments(reply: &mut Reply) {
    // `get_mut`, not an index, which would add `diagnostics: null` to a result that has none.
    let Some(items) = reply
        .body
        .get_mut("diagnostics")
        .and_then(Value::as_array_mut)
    else {
        return;
    };
    for item in items {
        let Some(message) = item["message"].as_str() else {
            continue;
        };
        let said = in_arguments(message);
        if said == message {
            continue;
        }
        item["message"] = Value::from(said);
        // What the registry says of a missing value is where a person writes it in a file.
        if item["code"] == "CLY-VALUE-REQUIRED" {
            item["hint"] = Value::from(
                "Give it in the argument the message names and call create_pipeline again.",
            );
        }
    }
}

/// `text` with each option of `create pipeline`, and the value written after it, as the argument of
/// the tool: `--destination-value path=VALUE` is `destination_value: ["path=VALUE"]`.
fn in_arguments(text: &str) -> String {
    let mut said = String::new();
    let mut rest = text;
    while let Some(at) = rest.find("--") {
        said.push_str(&rest[..at]);
        let from = &rest[at..];
        let end = from[2..]
            .find(|c: char| !(c.is_ascii_lowercase() || c == '-'))
            .map_or(from.len(), |found| found + 2);
        let option = &from[..end];
        rest = &from[end..];
        let argument = option[2..].replace('-', "_");
        let Some(&(_, list)) = CREATE_OPTIONS.iter().find(|(name, _)| *name == argument) else {
            said.push_str(option);
            continue;
        };
        said.push_str(&argument);
        let value = rest.strip_prefix(' ').map(|after| {
            let end = after
                .find(|c: char| c.is_whitespace() || matches!(c, ',' | ';' | '`' | ')'))
                .unwrap_or(after.len());
            after[..end].trim_end_matches(['.', ':'])
        });
        // A word of the sentence is not a value: one is `NAME=...`, or written in capitals.
        if let Some(value) = value.filter(|value| {
            value.contains('=')
                || (!value.is_empty() && value.chars().all(|c| c.is_ascii_uppercase() || c == '_'))
        }) {
            let quoted = Value::from(value).to_string();
            said.push_str(": ");
            if list {
                said.push('[');
                said.push_str(&quoted);
                said.push(']');
            } else {
                said.push_str(&quoted);
            }
            rest = &rest[1 + value.len()..];
        }
    }
    said.push_str(rest);
    said
}

pub(super) fn show_pipeline(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["show", "pipeline", "--json"]);
    name_part(&mut argv, arguments, admitted, &["stage"]);
    // The description of an enrich stage names the installation's token limit.
    let environment = if arguments
        .text("stage")
        .is_some_and(|stage| is_enrich_stage(admitted.pipeline(), stage))
    {
        ChildEnvironment::Limits
    } else {
        ChildEnvironment::Probe
    };
    let captured = clyote_with(server, id, admitted, environment, argv)?;
    Ok(report(captured, Shape::Json))
}

pub(super) fn show_manifest(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["show", "source", "--json"]);
    argv.push(path_flag("--dir", admitted.path("dir")));
    argv.push("--".into());
    let file = admitted.path("name");
    if file.as_os_str().is_empty() {
        argv.push(arguments.required_text("name").into());
    } else {
        argv.push(file.into());
    }
    let captured = clyote_with(server, id, admitted, ChildEnvironment::Probe, argv)?;
    Ok(report(captured, Shape::Json))
}

/// What reads the commit pointer of a destination: the environment has what its stores need and
/// no credential of a source.
fn pointer_command(
    server: &Server,
    id: &Value,
    admitted: &Admitted,
    argv: Vec<OsString>,
) -> Result<Reply, Stop> {
    let captured = clyote_reading(server, id, admitted, true, argv)?;
    Ok(report(captured, Shape::Json))
}

pub(super) fn status(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["status", "pipeline", "--json"]);
    name_part(&mut argv, arguments, admitted, &["stage"]);
    pointer_command(server, id, admitted, argv)
}

pub(super) fn list_runs(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["list", "runs", "pipeline", "--json"]);
    arguments.flag("limit", "--limit", &mut argv);
    name_pipeline(&mut argv, admitted);
    pointer_command(server, id, admitted, argv)
}

pub(super) fn show_run(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["show", "run", "--json"]);
    let pipeline = admitted.pipeline();
    if !pipeline.as_os_str().is_empty() {
        argv.push(path_flag("--pipeline", pipeline));
    }
    argv.push("--".into());
    let file = admitted.path("run");
    if file.as_os_str().is_empty() {
        argv.push(arguments.required_text("run").into());
    } else {
        argv.push(file.into());
    }
    pointer_command(server, id, admitted, argv)
}

/// `clyote show state` of one Pipeline: the committed state of its streams, with every cursor
/// value left out (`--redact-cursors` is always given).
pub(super) fn show_state(
    server: &Server,
    _arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["show", "state", "pipeline", "--json", "--redact-cursors"]);
    name_pipeline(&mut argv, admitted);
    pointer_command(server, id, admitted, argv)
}

/// The options of `create stage`, as the arguments of the tool name them: the name without `--`
/// and with `_` for `-`.
pub(super) const STAGE_OPTIONS: &[&str] = &[
    "kind",
    "transform_input",
    "transform_table",
    "transform_sql",
    "transform_key",
    "enrich_stream",
    "enrich_input",
    "enrich_taxonomy",
    "enrich_operation",
    "enrich_table",
    "enrich_key",
    "enrich_provider",
    "enrich_endpoint",
    "enrich_model",
    "enrich_api_key_secret",
    "enrich_max_tokens",
    "enrich_period",
    "enrich_max_input_tokens_per_item",
    "enrich_max_output_tokens_per_item",
    "enrich_pricing",
    "plan",
];

/// `clyote create stage`: one stage inserted into a Pipeline document of the working
/// directory. The command writes only that document and, for a `transform` stage, starter SQL
/// files named after its tables beside it. The taxonomy file it reads is confined here, because
/// the command resolves it from the Pipeline's directory.
pub(super) fn create_stage(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let path = admitted.pipeline();
    if let Some(taxonomy) = arguments.text("enrich_taxonomy") {
        let directory = path.parent().unwrap_or(server.workdir.root());
        server
            .workdir
            .inside(directory, taxonomy, &pointer("enrich_taxonomy"))?;
    }
    let mut argv = words(&["create", "stage", "--json"]);
    argv.push(path_flag("--pipeline", path));
    for name in STAGE_OPTIONS {
        // The stream a stage reads is `--stream` for both kinds of stage.
        let flag = match *name {
            "enrich_stream" | "transform_input" => "--stream".to_owned(),
            other => format!("--{}", other.replace('_', "-")),
        };
        arguments.flag(name, &flag, &mut argv);
    }
    if let Some(name) = arguments.text("name") {
        argv.push("--".into());
        argv.push(name.into());
    }
    let captured = clyote_with(server, id, admitted, ChildEnvironment::Probe, argv)?;
    Ok(report(captured, Shape::Json))
}

#[cfg(test)]
#[path = "../../tests/unit/tools/commands/tests.rs"]
mod tests;
