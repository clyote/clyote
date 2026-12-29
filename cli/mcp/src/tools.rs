//! The tools: one for each command the server offers, named with the command's words. A verb has
//! one tool: `run`, `validate`, `sample` and `status` cover the stages of a Pipeline too. A tool
//! checks its arguments, keeps every path inside the working directory, runs the command with its
//! own flags and hands back what it printed. No tool extracts, validates or writes by itself.
use std::ffi::OsString;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use clyote_runtime::companion::{Located, LocationSource};
use clyote_runtime::source_names::names_a_document;
use serde_json::{Map, Value, json};

use crate::audit::{self, Audit, Call};
use crate::child::{Captured, Ended, Running};
use crate::companion::{self, Companion, Executables};
use crate::confine::{ARGUMENT_INVALID, Refusal, Use, Workdir};
use crate::guard::{self, Admitted, Class, Policy};
use crate::part;
use crate::redact::Mask;
use crate::report::{Shape, output_codes, report};

mod arguments;
mod catalog;
mod commands;
mod config;
mod environment;
mod export;
mod help;
mod listing;
mod maintenance;
mod manifest;
mod output;
mod query;
mod refusal;
mod run;
mod summary;
pub(crate) use arguments::{Arguments, Kind, pointer};
use arguments::{Property, one_of_rule, optional, required};
pub(crate) use catalog::TOOLS;
use catalog::path_flag;
use commands::{
    check, create_pipeline, create_stage, explain, list_runs, list_streams, name_part,
    name_pipeline, part_words, sample, show_manifest, show_pipeline, show_run, show_state, status,
    validate,
};
use config::{list_config_versions, publish_config};
pub(crate) use environment::{ChildEnvironment, command_for, command_for_read};
use listing::{list_pipelines, update};
use maintenance::{
    command_report, ops_clean, ops_expire_snapshots, ops_index_history, ops_publish_files,
    ops_repartition, repair,
};
use manifest::{create_manifest, detect_pagination, detect_schema};
pub(crate) use output::catalog as output_schema_catalog;
pub(crate) use output::offered as output_schemas_offered;
use refusal::{Dispatched, NOT_REFUSED, UNKNOWN_TOOL, refuse};
use run::{approved_enrich, reset_state, run, say_unasked, taxonomy_propose, unapproved_models};
pub(crate) use summary::LEADING;
use summary::{DETAILS, described};

pub(crate) const EFFECTS_DISABLED: &str = "CLY-MCP-EFFECTS-DISABLED";
/// The argument by which a tool that drafts or completes a manifest writes its file. Only a server
/// started with `--allow-effects` offers it.
pub(crate) const WRITE: &str = "write";
// Known feature-gated commands are offered only if the installed binary reports them available.
type FeatureCommand = (
    &'static str,
    &'static [&'static str],
    Option<Companion>,
    &'static str,
);
pub(crate) const FEATURE_COMMANDS: &[FeatureCommand] = &[
    (
        "ops_expire_snapshots",
        &["expire", "snapshots"],
        Some(Companion::Ops),
        "iceberg",
    ),
    (
        "ops_copy_attachments",
        &["copy", "attachments"],
        Some(Companion::Ops),
        "http",
    ),
];

pub(crate) const CLYOTE_UNAVAILABLE: &str = "CLY-MCP-CLYOTE-UNAVAILABLE";

/// What the server was started with.
pub(crate) struct Server {
    pub(crate) workdir: Workdir,
    /// `--allow-effects`: the tools that write are offered.
    pub(crate) allow_effects: bool,
    /// The `clyote` executable.
    pub(crate) clyote: Located,
    /// The `clyote-transform`, `clyote enrich` and clyote ops found at start-up. A companion that was not
    /// found has none.
    pub(crate) companions: Executables,
    pub(crate) feature_commands: std::collections::BTreeSet<&'static str>,
    /// The whole environment of a child: the same for `clyote`, `clyote-transform` and `clyote enrich`.
    pub(crate) environment: Vec<(OsString, OsString)>,
    pub(crate) mask: Mask,
    pub(crate) running: Arc<Running>,
    /// `--allow-pipeline`, `--allow-destination-location` and `--max-destructive-calls`.
    pub(crate) policy: Policy,
    /// `--audit-log`: one line for every call. Required with `--allow-effects`.
    pub(crate) audit: Option<Audit>,
}

/// The result of a tool: the structured content, and whether it reports a failure.
pub(crate) struct Reply {
    pub(crate) body: Value,
    pub(crate) is_error: bool,
}

pub(crate) enum Called {
    Reply(Reply),
    /// The client cancelled the request: no response is sent.
    Cancelled,
    /// No tool has this name.
    Unknown,
    /// The request had no tool name, or its `arguments` was not an object: the reason, which the
    /// protocol answers as an invalid-params error. The call still has a span and a count.
    Invalid(&'static str),
}

/// What a `tools/call` request carried: the tool name and its arguments, or why the request is
/// malformed.
pub(crate) type Request<'a> = Result<(&'a str, &'a Map<String, Value>), &'static str>;

/// Why a tool stopped before it had a result of `clyote`.
enum Stop {
    Refused(Refusal),
    Cancelled,
}

impl From<Refusal> for Stop {
    fn from(refusal: Refusal) -> Self {
        Self::Refused(refusal)
    }
}

pub(crate) struct Tool {
    pub(crate) name: &'static str,
    title: &'static str,
    description: &'static str,
    /// What the tool does to what is committed. Every class but `Read` is offered only with
    /// `--allow-effects`.
    pub(crate) class: Class,
    /// The tool sends requests to the source or to a store outside this machine.
    pub(crate) network: bool,
    /// The companion executable the tool runs. The tool is offered only when the server found it.
    pub(crate) companion: Option<Companion>,
    /// Exactly one of these arguments is given, when there are any: see [`one_of_rule`].
    one_of: &'static [&'static str],
    pub(crate) properties: &'static [Property],
    call: fn(&Server, &Arguments<'_>, &Value, &Admitted) -> Result<Reply, Stop>,
}

/// Arguments a tool still takes and no longer lists, so that a call written for 0.1.x works:
/// a published manifest comes into a project with `create_pipeline` and its `source`, and `from`
/// takes a document.
const UNLISTED: [(&str, &str); 2] = [
    ("create_source", "from_registry"),
    ("create_source", "from_openapi"),
];

pub(crate) fn unlisted(tool: &str, argument: &str) -> bool {
    UNLISTED.contains(&(tool, argument))
}

/// Whether a `run` call with these arguments may spend: `with_enrich`, or the enrich step, which
/// is the same request for the enrich stages and nothing else.
pub(crate) fn run_spends<'a>(argument: impl Fn(&str) -> Option<&'a Value>) -> bool {
    argument("with_enrich") == Some(&Value::Bool(true))
        || argument("step").and_then(Value::as_str) == Some("enrich")
}

impl Tool {
    pub(crate) fn class_for(&self, arguments: &Map<String, Value>) -> Class {
        let enabled = |name| arguments.get(name) == Some(&Value::Bool(true));
        let deletes = |effect| Class::Deletes {
            effect,
            scope: None,
        };
        match self.name {
            _ if self.read_form().is_some_and(enabled) => Class::Read,
            "create_source" if enabled("from_registry") || arguments.contains_key("from") => {
                Class::Writes("writes_files")
            }
            // Every stream and stage, not one: its own consent.
            "reset_state" if enabled("start_over") => deletes("start_over"),
            "create_source" | "detect_pagination" | "detect_schema"
                if enabled(WRITE) && !enabled("plan") =>
            {
                Class::Writes("writes_files")
            }
            // A test notice leaves the machine for whoever the Pipeline names.
            "check" if enabled("notify") => Class::Writes("sends_notice"),
            "run" if run_spends(|name| arguments.get(name)) => Class::Spends,
            // Raw rows are put on a disk.
            "run" if enabled("sample") => Class::Writes("writes_sample"),
            "repair" if arguments.contains_key("abandon") => deletes("repair_abandon"),
            "repair" if catalog::replaces_rows(arguments) => catalog::REPAIR_REPLACE,
            // The command asks before every repair that writes.
            "repair" => Class::Deletes {
                effect: "repair",
                scope: Some("stream"),
            },
            "ops_clean" if enabled("delete") && enabled("cache") => deletes("cache_prune"),
            "ops_clean" if enabled("delete") => deletes("gc"),
            // Opening a local cache can create its store.
            "ops_clean" if enabled("cache") => Class::Writes("writes_destination"),
            "ops_repartition" if arguments.contains_key("from_plan") => {
                deletes("repartition_apply")
            }
            // Without `out` the file is the Pipeline's own, and no name is typed for it.
            "enrich_approve_taxonomy" if !arguments.contains_key("out") => {
                deletes("taxonomy_approve")
            }
            "ops_publish_files" if enabled("prune") => deletes("flat_parts"),
            "ops_index_history" if enabled("plan") => Class::Read,
            "ops_index_history" if enabled("remove") || enabled("collect") => {
                deletes("history_index")
            }
            _ => self.class,
        }
    }

    /// The boolean argument that makes a call of a tool with an effect write nothing. A server
    /// without `--allow-effects` offers such a tool with that argument required to be true.
    fn read_form(&self) -> Option<&'static str> {
        match self.name {
            "create_pipeline"
            | "create_source"
            | "create_stage"
            | "run"
            | "repair"
            | "reset_state"
            | "ops_expire_snapshots"
            | "enrich_propose_taxonomy"
            | "publish_config" => Some("plan"),
            _ => None,
        }
    }

    /// Whether a tool that reads has an argument with an effect: `notify` of `check` sends a
    /// notice, and `delete` of `ops_clean` removes.
    fn has_effect_argument(&self) -> bool {
        matches!(self.name, "check" | "ops_clean")
    }

    fn takes_write(&self) -> bool {
        self.properties
            .iter()
            .any(|property| property.name == WRITE)
    }

    fn accepts_conditional_confirmation(&self) -> bool {
        self.properties
            .iter()
            .any(|property| matches!(property.kind, Kind::Confirm) && !property.required)
    }
}

/// Arguments that a server without `--allow-effects` does not list: they are of `run --sample`,
/// which writes. Such a server offers `run` as its plan alone, which takes a Pipeline.
fn of_a_sample_run(tool: &str, argument: &str) -> bool {
    tool == "run"
        && [
            "sample",
            "pages",
            "source",
            "source_value",
            "source_secret",
            "stream",
        ]
        .contains(&argument)
}

/// What `tools/list` says of `tool`.
fn description(tool: &Tool, effects: bool) -> String {
    match one_of_rule(tool).filter(|_| effects || tool.name != "run") {
        Some(rule) => format!("{} {rule}", tool.description),
        None => tool.description.to_owned(),
    }
}

/// The `inputSchema` of `tool`. With `effects` false, on a server without `--allow-effects`, the
/// argument that writes a manifest is not offered.
fn input_schema(tool: &Tool, effects: bool) -> Value {
    let mut properties = Map::new();
    let mut required = Vec::new();
    for property in tool.properties {
        let not_offered =
            !effects && (property.name == WRITE || of_a_sample_run(tool.name, property.name));
        if not_offered || unlisted(tool.name, property.name) {
            continue;
        }
        let mut schema = match property.kind {
            Kind::Boolean => json!({"type": "boolean"}),
            Kind::TextList { .. } => {
                json!({"type": "array", "items": {"type": "string", "minLength": 1}})
            }
            Kind::Path
            | Kind::OutputPath
            | Kind::Bundle
            | Kind::ServeProject
            | Kind::NameOrFile
            | Kind::Pipeline(_)
            | Kind::Text
            | Kind::Source
            | Kind::Confirm => {
                json!({"type": "string", "minLength": 1})
            }
            Kind::Texts { max } | Kind::Pipelines { max } => json!({
                "type": "array",
                "minItems": 1,
                "maxItems": max,
                "items": {"type": "string", "minLength": 1},
            }),
            Kind::Integer { min, max } => {
                json!({"type": "integer", "minimum": min, "maximum": max})
            }
            Kind::Choice(choices) => json!({"type": "string", "enum": choices}),
        };
        // The `plan` of a tool that only writes with `write` does nothing where that is not offered,
        // and neither do the arguments of `run` that no plan takes.
        let idle = !effects
            && match property.name {
                "plan" => matches!(tool.name, "detect_pagination" | "detect_schema"),
                "confirm" | "max_runs" | "idempotency_key" => tool.name == "run",
                _ => false,
            };
        schema["description"] = Value::from(if idle {
            "No effect."
        } else {
            property.description
        });
        properties.insert(property.name.to_owned(), schema);
        if property.required || (!effects && tool.name == "run" && property.name == "pipeline") {
            required.push(property.name);
        }
    }
    // Nothing else at the top: see `one_of_rule`.
    json!({
        "type": "object",
        "properties": properties,
        "required": required,
        "additionalProperties": false,
    })
}

/// The `tools/list` result: the tools this server offers with the options it was started with.
///
/// With `output_schemas` each tool also carries the `outputSchema` of its structured result: the
/// session negotiated a revision that defines it ([`output::offered`]).
pub(crate) fn list(server: &Server, output_schemas: bool) -> Value {
    let tools: Vec<Value> = TOOLS
        .iter()
        .filter(|tool| {
            server.allow_effects || !tool.class.has_effect() || tool.read_form().is_some()
        })
        .filter(|tool| missing_feature(server, tool).is_none())
        .filter(|tool| config::not_started_for(&server.policy, tool.name).is_none())
        .filter(|tool| {
            tool.companion
                .is_none_or(|companion| server.companions.get(companion).is_some())
        })
        .map(|tool| {
            let mut schema = input_schema(tool, server.allow_effects);
            // An annotation holds for the worst the tool can do: a tool that writes with `write`
            // (`create_source` also with `from_registry`), or that has an effect with another
            // argument, reads only where the server offers no effect.
            let mut reads = !tool.class.has_effect()
                && !(server.allow_effects && (tool.takes_write() || tool.has_effect_argument()));
            // A server without effects deletes nothing, whatever a tool can do with them.
            let destructive = server.allow_effects
                && (tool.class.is_destructive() || tool.accepts_conditional_confirmation());
            // Without effects, a tool that has a form that writes nothing is offered in that form.
            if !server.allow_effects
                && !reads
                && let Some(only) = tool.read_form()
            {
                schema["properties"][only]["const"] = Value::Bool(true);
                if let Some(required) = schema["required"].as_array_mut() {
                    required.push(Value::from(only));
                }
                reads = true;
            }
            let mut listed = json!({
                "name": tool.name,
                "description": description(tool, server.allow_effects),
                "inputSchema": schema,
                "annotations": {
                    "readOnlyHint": reads,
                    "destructiveHint": destructive,
                    "idempotentHint": reads,
                    "openWorldHint": tool.network,
                },
            });
            if !tool.title.is_empty() {
                listed["title"] = Value::from(tool.title);
            }
            // What every result has. The full shape of each tool is a resource.
            if output_schemas {
                listed["outputSchema"] = json!({
                    "type": "object",
                    "properties": {"status": {"type": "string"}},
                    "required": ["status"],
                });
            }
            listed
        })
        .collect();
    json!({ "tools": tools })
}

fn refused(refusal: Refusal) -> Reply {
    let mut diagnostic = json!({
        "code": refusal.code,
        "path": refusal.path,
        "message": refusal.message,
    });
    if let Some(hint) = refusal.hint {
        diagnostic["hint"] = Value::from(hint);
    }
    Reply {
        body: json!({"diagnostics": [diagnostic]}),
        is_error: true,
    }
}

/// The effect a tool span names: the one the guard and the audit record apply to this call, not
/// the catalog's default class of a tool whose effect depends on its arguments.
fn span_effect(tool: Option<&Tool>, arguments: &Map<String, Value>) -> &'static str {
    tool.map_or("unknown", |tool| tool.class_for(arguments).effect())
}

/// The name of the tool that answers `name`: a tool that had another name is still answered by
/// it, and listed by the one it has now.
fn now_named(name: &str) -> &str {
    match name {
        "list_manifests" => "list_sources",
        "show_manifest" => "show_source",
        "create_manifest" => "create_source",
        "update" => "list_updates",
        "infer_schema" => "detect_schema",
        "ops_iceberg" => "ops_expire_snapshots",
        "ops_flat_parts" => "ops_publish_files",
        "ops_history_index" => "ops_index_history",
        "enrich_taxonomy_propose" => "enrich_propose_taxonomy",
        "enrich_taxonomy_approve" => "enrich_approve_taxonomy",
        "enrich_taxonomy_drift" => "enrich_detect_drift",
        "ops_attachments_inventory" => "ops_list_attachments",
        "ops_attachments_sync" => "ops_copy_attachments",
        "ops_history_audit" => "ops_audit_history",
        name => name,
    }
}

/// The arguments that had another name: the tool, that name and the one listed.
const FORMER_ARGUMENTS: [(&str, &str, &str); 5] = [
    ("create_pipeline", "mode", "sync_mode"),
    ("sample", "show", "limit"),
    ("query", "max_records", "limit"),
    ("export", "max_records", "limit"),
    ("detect_schema", "max_pages", "pages"),
];

/// `arguments` with the former names of `tool`'s written as today's; `None` when there is none.
/// The `from` of `create_source` that names a document is read as `from_openapi`, which the guard
/// takes as a path.
fn now_arguments(tool: &str, arguments: &Map<String, Value>) -> Option<Map<String, Value>> {
    // The command's own rule: what it reads as a file is what the guard takes as a path.
    let document = |value: &Value| value.as_str().is_some_and(names_a_document);
    let mut renames: Vec<(&str, &str)> = FORMER_ARGUMENTS
        .iter()
        .filter(|(of, was, is)| {
            *of == tool && arguments.contains_key(*was) && !arguments.contains_key(*is)
        })
        .map(|&(_, was, is)| (was, is))
        .collect();
    if tool == "create_source"
        && arguments.get("from").is_some_and(document)
        && !arguments.contains_key("from_openapi")
    {
        renames.push(("from", "from_openapi"));
    }
    if renames.is_empty() {
        return None;
    }
    let mut today = arguments.clone();
    for (was, is) in renames {
        if let Some(value) = today.remove(was) {
            today.insert(is.to_owned(), value);
        }
    }
    Some(today)
}

/// Call the tool `request` names for request `id`, and record the call in the audit log when there
/// is one. A malformed request is a failed call with the tool name `unknown` and the refusal code
/// of an invalid argument; it runs nothing and has no audit line.
pub(crate) fn call(server: &Server, request: Request<'_>, id: &Value) -> Called {
    let clock = std::time::Instant::now();
    let no_arguments = Map::new();
    let (name, arguments, malformed) = match request {
        Ok((name, arguments)) => (name, arguments, None),
        Err(reason) => ("", &no_arguments, Some(reason)),
    };
    let name = now_named(name);
    let tool = TOOLS.iter().find(|tool| tool.name == name);
    let renamed = now_arguments(name, arguments);
    let arguments = renamed.as_ref().unwrap_or(arguments);
    // The values of `.env` are masked before any line is written.
    server
        .mask
        .add_dotenv_named(server.workdir.root(), arguments);
    // A server with a config location reads its current version now, and the call keeps it.
    let reading = tool.map_or(Ok(None), |tool| {
        crate::location::enter(&server.policy, tool.name)
    });
    // `pipeline` as NAME.PART is read as a call that gives the part by its argument, before the
    // span and the audit log see it: what the part does is what they record. A call whose part is
    // refused is recorded as it was written.
    let parts = match (&reading, tool) {
        (Ok(_), Some(tool)) => part::arguments(server, tool, arguments),
        (Ok(_), None) => Ok(None),
        (Err(refusal), _) => Err(refusal.clone()),
    };
    let split = parts.as_ref().ok().and_then(Option::as_ref);
    let read = split.unwrap_or(arguments);
    let call = Call::new(tool, name, read);
    let tool_name = tool.map_or("unknown", |tool| tool.name);
    // The span starts first, so a call the audit log refuses is a span, a count and an event too.
    let operation = clyote_runtime::telemetry::Operation::start(
        "clyote.mcp.tool.call",
        &[("tool.effect", span_effect(tool, read))],
    );
    // A call with an effect is recorded before it runs, and does not run when that fails.
    let Ok(intent) = audit::begin(server, &call) else {
        let (mut called, label) = refuse(audit::failure());
        described(server, tool, read, &mut called);
        operation.finish_with(
            "failed",
            &[("tool.name", tool_name), ("refusal.code", label)],
        );
        return called;
    };
    let (mut called, refusal) = match (malformed, &parts) {
        (Some(reason), _) => (Called::Invalid(reason), ARGUMENT_INVALID),
        (None, Err(refusal)) => refuse(refusal.clone()),
        (None, Ok(_)) => dispatch(server, name, read, id),
    };
    described(server, tool, read, &mut called);
    operation.finish_with(
        match &called {
            Called::Reply(reply) if !reply.is_error => "succeeded",
            Called::Reply(_) | Called::Unknown | Called::Invalid(_) => "failed",
            Called::Cancelled => "cancelled",
        },
        &[("tool.name", tool_name), ("refusal.code", refusal)],
    );
    if malformed.is_none()
        && let Some(audit) = &server.audit
    {
        let call = Call {
            took: clock.elapsed(),
            ..call
        };
        audit.record(&server.mask, &call, &called, intent.as_deref());
    }
    called
}

fn missing_feature(server: &Server, tool: &Tool) -> Option<&'static str> {
    FEATURE_COMMANDS.iter().find_map(|&(name, _, _, feature)| {
        (tool.name == name && !server.feature_commands.contains(name)).then_some(feature)
    })
}

/// The guard, in the order a call meets it: read-only mode, the audit log, the companion, the
/// arguments, the paths and the lists, the confirmation and the bound. A refusal starts no child.
fn dispatch(server: &Server, name: &str, arguments: &Map<String, Value>, id: &Value) -> Dispatched {
    let Some(tool) = TOOLS.iter().find(|tool| tool.name == name) else {
        return (Called::Unknown, UNKNOWN_TOOL);
    };
    if tool
        .companion
        .is_none_or(|companion| server.companions.get(companion).is_some())
        && let Some(feature) = missing_feature(server, tool)
    {
        return refuse(Refusal::new(
            clyote_runtime::exit::COMMAND_NOT_COMPILED,
            "",
            format!("{name} requires the {feature} feature in the installed executable."),
        ));
    }
    if let Some((how, fix)) = config::not_started_for(&server.policy, tool.name) {
        let message = format!("This server was not started for `{name}`. {how}");
        return refuse(Refusal::new(guard::NOT_ALLOWED, "", message).with_hint(fix));
    }
    let class = tool.class_for(arguments);
    if class.has_effect() && !server.allow_effects {
        let otherwise = sample_typed(name, arguments)
            .or_else(|| {
                tool.read_form()
                    .map(|argument| format!(" With `{argument}`: true it writes nothing."))
            })
            .or_else(|| {
                tool.takes_write()
                    .then(|| format!(" Without `{WRITE}` it writes nothing."))
            })
            .unwrap_or_default();
        return refuse(Refusal::new(
            EFFECTS_DISABLED,
            "",
            format!(
                "`{name}` has an effect, and this server offers only what reads and validates. A person can start clyote mcp with --allow-effects to offer it.{otherwise}"
            ),
        ));
    }
    if class.has_effect() && server.audit.as_ref().is_some_and(Audit::failed) {
        return refuse(audit::failure());
    }
    if let Some(companion) = tool.companion
        && server.companions.get(companion).is_none()
    {
        return refuse(Refusal::new(
            companion::UNAVAILABLE,
            "",
            format!(
                "`{name}` runs the {} executable, and this server was started without it. {}",
                companion.shown(),
                companion::install_hint(companion)
            ),
        ));
    }
    let result = Arguments::checked(tool, arguments)
        .and_then(|arguments| {
            let admitted = guard::admit(server, tool, &arguments, class)?;
            server
                .mask
                .add_dotenv(server.workdir.root(), admitted.every_path());
            Ok((arguments, admitted))
        })
        .map_err(Stop::from)
        .and_then(|(arguments, admitted)| (tool.call)(server, &arguments, id, &admitted));
    match result {
        Ok(reply) => (Called::Reply(reply), NOT_REFUSED),
        Err(Stop::Refused(refusal)) => refuse(refusal),
        Err(Stop::Cancelled) => (Called::Cancelled, NOT_REFUSED),
    }
}

/// What a server that writes nothing says of a sample: the person types the command, and `query`
/// of this server reads what it kept. A name is repeated only where it is a plain id.
fn sample_typed(name: &str, arguments: &Map<String, Value>) -> Option<String> {
    if name != "run" || arguments.get("sample") != Some(&Value::Bool(true)) {
        return None;
    }
    let text = |argument| arguments.get(argument).and_then(Value::as_str);
    let plain = |id: &str, otherwise: &str| {
        if clyote_core::valid_document_id(id) {
            id.to_owned()
        } else {
            otherwise.to_owned()
        }
    };
    let what = match text("source") {
        Some(source) => format!(
            "source {}",
            plain(clyote_core::official::id_of(source), "ID")
        ),
        None => format!(
            "pipeline {}",
            plain(text("pipeline").unwrap_or_default(), "PIPELINE")
        ),
    };
    let cli = clyote_core::product::binary::CLI;
    Some(format!(
        " A person can also type `{cli} run {what} --sample`, and `query` with `sample`: true then reads it."
    ))
}

/// Runs `program` with `argv` for request `id` and waits for it. A program that does not start is
/// refused with `code`; `what` names it in the message.
fn spawn(
    server: &Server,
    id: &Value,
    admitted: &Admitted,
    mut command: Command,
    argv: Vec<OsString>,
    code: &'static str,
    what: &str,
) -> Result<Captured, Stop> {
    // The last look before the child starts: the files the guard admitted are still the same.
    admitted.verify(&server.workdir)?;
    clyote_runtime::telemetry::configure_child(&mut command);
    // `FILE.PART` in `argv` is a part of the file the guard checked, whatever else is on the disk.
    let checked = clyote_core::product::env::PIPELINE_FILE;
    if admitted.pipeline().as_os_str().is_empty() {
        command.env_remove(checked);
    } else {
        command.env(checked, admitted.pipeline());
    }
    command.args(argv);
    match server.running.run(id, command) {
        Ended::Finished(captured) => Ok(captured),
        Ended::Cancelled => Err(Stop::Cancelled),
        Ended::NotStarted(error) => Err(Stop::Refused(Refusal::new(
            code,
            "",
            format!("{what} did not start: {}.", error.kind()),
        ))),
    }
}

fn clyote(
    server: &Server,
    id: &Value,
    admitted: &Admitted,
    argv: Vec<OsString>,
) -> Result<Captured, Stop> {
    spawn(
        server,
        id,
        admitted,
        command_for(server, &server.clyote, ChildEnvironment::Clyote),
        argv,
        CLYOTE_UNAVAILABLE,
        "The clyote executable",
    )
}

/// Runs the companion executable `companion` for request `id`. The tool checks it is offered before
/// it gets here; a missing executable is refused all the same.
fn companion_run(
    server: &Server,
    id: &Value,
    admitted: &Admitted,
    companion: Companion,
    argv: Vec<OsString>,
    pin: Option<&str>,
) -> Result<Captured, Stop> {
    let Some(program) = server.companions.get(companion) else {
        return Err(Stop::Refused(Refusal::new(
            companion::UNAVAILABLE,
            "",
            companion::install_hint(companion),
        )));
    };
    // A call that spends gets what the operator named for the server, as `run` does: the key of the
    // model is one of those variables.
    let environment = match pin {
        Some(_) => ChildEnvironment::Clyote,
        None => ChildEnvironment::Companion,
    };
    let mut command = command_for(server, program, environment);
    if let Some(pin) = pin {
        command.env(clyote_core::product::env::PIPELINE_CONFIG_SHA256, pin);
    }
    spawn(
        server,
        id,
        admitted,
        command,
        argv,
        companion::UNAVAILABLE,
        &format!("The {} executable", companion.shown()),
    )
}

fn words(words: &[&str]) -> Vec<OsString> {
    words.iter().map(OsString::from).collect()
}

/// Name to a child the stage tools that are files of their own; one built into this executable is
/// built into the child too.
fn name_stage_tools(server: &Server, command: &mut Command) {
    for (companion, variable) in [
        (
            Companion::Transform,
            clyote_core::product::env::TRANSFORM_BIN,
        ),
        (Companion::Enrich, clyote_core::product::env::ENRICH_BIN),
    ] {
        if let Some(found) = server.companions.get(companion)
            && !matches!(found.source, LocationSource::Own(_))
        {
            command.env(variable, &found.path);
        }
    }
}

/// Runs `command`, a command of `clyote`, told where the stage tools are.
fn spawn_clyote(
    server: &Server,
    id: &Value,
    admitted: &Admitted,
    mut command: Command,
    argv: Vec<OsString>,
) -> Result<Captured, Stop> {
    name_stage_tools(server, &mut command);
    spawn(
        server,
        id,
        admitted,
        command,
        argv,
        CLYOTE_UNAVAILABLE,
        "The clyote executable",
    )
}

/// Runs `clyote` with the environment of `environment`.
fn clyote_with(
    server: &Server,
    id: &Value,
    admitted: &Admitted,
    environment: ChildEnvironment,
    argv: Vec<OsString>,
) -> Result<Captured, Stop> {
    let command = command_for(server, &server.clyote, environment);
    spawn_clyote(server, id, admitted, command, argv)
}

/// Runs `clyote` for a call that reads what was committed, with what its stores need. `status`
/// is a call of the status tools.
fn clyote_reading(
    server: &Server,
    id: &Value,
    admitted: &Admitted,
    status: bool,
    argv: Vec<OsString>,
) -> Result<Captured, Stop> {
    let mut command = command_for_read(server, &server.clyote, &admitted.stores, status);
    // `query` and `export` read the Pipeline that was checked, or the one the operator pinned.
    let pin = clyote_core::product::env::PIPELINE_CONFIG_SHA256;
    let operator = server.environment.iter().any(|(name, _)| name == pin);
    if let Some(digest) = admitted.pipeline_digest().filter(|_| !status && !operator) {
        command.env(pin, digest);
    }
    spawn_clyote(server, id, admitted, command, argv)
}

/// Lift what a command warns about its rows, the lines of standard error with the key `rounded`,
/// into `warnings`.
fn lift_warnings(body: &mut Map<String, Value>) {
    let Some(events) = body.get_mut("events").and_then(Value::as_array_mut) else {
        return;
    };
    let mut warnings = Vec::new();
    events.retain(|event| {
        let warning = event["rounded"].is_object();
        if warning {
            warnings.push(event["message"].clone());
        }
        !warning
    });
    if events.is_empty() {
        body.remove("events");
    }
    if !warnings.is_empty() {
        body.insert("warnings".to_owned(), Value::Array(warnings));
    }
}

#[cfg(test)]
mod tests {
    use super::commands::STAGE_OPTIONS;
    use super::manifest::manifest_with_report;
    use super::refusal::{REFUSAL_CODES, REFUSED_OTHER, refusal_label};
    use super::run::check_enrich_pipeline;
    use super::*;
    use std::ffi::OsStr;

    #[test]
    fn from_that_names_a_document_is_the_argument_the_guard_resolves() {
        let read = |from: &str| {
            let arguments = json!({"name": "x", "from": from});
            now_arguments("create_source", arguments.as_object().unwrap())
        };
        for document in [
            "../other/openapi-spec",
            "/nowhere/spec.YAML",
            "specs/openapi",
            "specs\\shop",
            "spec.Json",
            "https://example.com/openapi",
        ] {
            let today = read(document).unwrap();
            assert_eq!(today["from_openapi"], document);
            assert!(!today.contains_key("from"), "{document}");
        }
        for manifest in ["pokeapi", "openapi", "official:pokeapi@0.1.0"] {
            assert!(read(manifest).is_none(), "{manifest}");
        }
    }

    #[test]
    fn a_kept_pipeline_is_taken_by_name_from_the_config_location() {
        let base =
            std::env::temp_dir().join(format!("clyote-mcp-tools-keep-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        // The files are in the location only: the working directory is empty.
        let location = base.join("location");
        std::fs::create_dir_all(base.join("work")).unwrap();
        let document = |id: &str| {
            format!(
                "api_version: clyote/v1\nkind: pipeline\nid: {id}\nstreams:\n  - name: orders\n"
            )
        };
        for id in ["orders", "other"] {
            let folder = location.join("pipelines").join(id);
            std::fs::create_dir_all(&folder).unwrap();
            std::fs::write(folder.join("pipeline.yaml"), document(id)).unwrap();
        }
        let text = location.display().to_string();
        let mut policy = crate::guard::Policy::new(Vec::new(), Vec::new(), 1);
        policy.location = Some(crate::guard::Address {
            location: clyote_runtime::config_location::Location::parse(&text).unwrap(),
            text,
        });
        let server = Server {
            workdir: Workdir::open(&base.join("work")).unwrap(),
            allow_effects: true,
            clyote: crate::companion::beside("/nonexistent/clyote"),
            companions: Default::default(),
            feature_commands: Default::default(),
            environment: Vec::new(),
            mask: crate::redact::Mask::new(&[]),
            running: Default::default(),
            policy,
            audit: None,
        };
        let _scope = crate::location::enter(&server.policy, "ops_clean").unwrap();
        let tool = TOOLS.iter().find(|tool| tool.name == "ops_clean").unwrap();
        let given = json!({"pipeline": "orders", "cache": true, "keep": ["other"]});
        let arguments = Arguments::checked(tool, given.as_object().unwrap())
            .unwrap_or_else(|refusal| panic!("{}", refusal.message));
        guard::admit(&server, tool, &arguments, tool.class)
            .unwrap_or_else(|refusal| panic!("{}", refusal.message));
        let _ = std::fs::remove_dir_all(base);
    }

    #[test]
    fn a_span_names_the_effective_effect_of_a_conditional_tool() {
        let tool = |name| TOOLS.iter().find(|tool| tool.name == name);
        let arguments = |value: Value| value.as_object().unwrap().clone();
        assert_eq!(
            span_effect(tool("ops_clean"), &arguments(json!({}))),
            "none"
        );
        assert_eq!(
            span_effect(tool("ops_clean"), &arguments(json!({"delete": true}))),
            "gc"
        );
        assert_eq!(
            span_effect(
                tool("ops_clean"),
                &arguments(json!({"delete": true, "cache": true}))
            ),
            "cache_prune"
        );
        assert_eq!(span_effect(None, &arguments(json!({}))), "unknown");
    }

    #[test]
    fn a_manifest_from_a_document_takes_what_differs_and_one_from_the_registry_takes_nothing() {
        let tool = TOOLS
            .iter()
            .find(|tool| tool.name == "create_source")
            .unwrap();
        let checked = |value: Value| {
            Arguments::checked(tool, value.as_object().unwrap())
                .map(|_| ())
                .map_err(|refusal| refusal.message)
        };
        let document = json!({"name": "a", "from_openapi": "o.json", "url": "https://a.example/",
            "stream": ["orders"], "records_path": ["orders=data"], "primary_key": ["orders=id"],
            "auth": "bearer"});
        assert_eq!(checked(document), Ok(()));
        for refused in [
            json!({"name": "a", "url": "https://a.example/", "from_registry": true}),
            json!({"name": "a", "from_openapi": "o.json", "from_registry": true}),
            json!({"name": "a", "from_registry": true, "stream": ["orders"]}),
            json!({"name": "a"}),
        ] {
            assert!(checked(refused.clone()).is_err(), "{refused}");
        }
    }

    /// A `status` and a `sample` of a stage open its destination, so they are held to the list of
    /// places as any other read is.
    #[test]
    fn a_status_and_a_sample_of_a_stage_are_judged_as_reads() {
        let root =
            std::env::temp_dir().join(format!("clyote-mcp-stage-read-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("pipelines")).unwrap();
        std::fs::write(
            root.join("pipelines/orders.yaml"),
            "id: orders\ndestination:\n  manifest: gcs\n  config:\n    bucket: rows\n    control: {type: postgres, host: cp.internal, database: ctl, target_schema: clyote}\n    control_secret: \"env:CTLPASS\"\ntransform:\n  clean:\n    reads: [items]\n",
        )
        .unwrap();
        let mut server = plain_server();
        server.workdir = Workdir::open(&root).unwrap();
        for name in ["status", "sample"] {
            let tool = TOOLS.iter().find(|tool| tool.name == name).unwrap();
            let given = json!({"pipeline": "pipelines/orders.yaml", "stage": "clean"});
            let given = given.as_object().unwrap();
            let arguments = Arguments::checked(tool, given)
                .unwrap_or_else(|refusal| panic!("{}", refusal.message));
            let class = tool.class_for(given);
            let Err(refusal) = guard::admit(&server, tool, &arguments, class) else {
                panic!("{name} is refused")
            };
            assert_eq!(
                refusal.code,
                crate::guard::NOT_ALLOWED,
                "{name}: {}",
                refusal.message
            );
        }
        // Over a file of its own, a sample opens no destination: there is no place to judge.
        std::fs::write(root.join("rows.parquet"), "").unwrap();
        let tool = TOOLS.iter().find(|tool| tool.name == "sample").unwrap();
        let given =
            json!({"pipeline": "pipelines/orders.yaml", "stage": "clean", "input": "rows.parquet"});
        let given = given.as_object().unwrap();
        let arguments =
            Arguments::checked(tool, given).unwrap_or_else(|refusal| panic!("{}", refusal.message));
        let admitted = guard::admit(&server, tool, &arguments, tool.class_for(given))
            .unwrap_or_else(|refusal| panic!("{}", refusal.message));
        assert_eq!(admitted.stores, crate::stores::Stores::default());
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    #[cfg(unix)]
    fn only_the_status_of_an_enrich_stage_is_given_the_token_ledger() {
        use crate::stores::Stores;
        let root = std::env::temp_dir().join(format!("clyote-mcp-ledger-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let pipeline = root.join("orders.yaml");
        std::fs::write(
            &pipeline,
            "id: orders\ntransform:\n  clean:\n    reads: [items]\nenrich:\n  label:\n    reads: [items]\n",
        )
        .unwrap();
        let server = given_server(&["CLYOTE_TOKEN_LEDGER", "CLYOTE_TOKEN_LIMIT"], "");
        let given = |stage: Option<&str>| {
            let mut stores = Stores::default();
            stores.add_ledger(&server, &pipeline, stage);
            read_environment(&server, &stores, true)
                .into_iter()
                .filter(|entry| {
                    [
                        clyote_core::product::env::TOKEN_LIMIT,
                        clyote_core::product::env::TOKEN_LEDGER,
                    ]
                    .iter()
                    .any(|name| entry.starts_with(name))
                })
                .collect::<Vec<_>>()
        };
        for stage in [None, Some("clean")] {
            assert_eq!(given(stage), Vec::<String>::new(), "{stage:?}");
        }
        assert_eq!(
            given(Some("label")),
            [
                "CLYOTE_TOKEN_LEDGER=value-of-CLYOTE_TOKEN_LEDGER",
                "CLYOTE_TOKEN_LIMIT=value-of-CLYOTE_TOKEN_LIMIT"
            ]
        );
        std::fs::remove_dir_all(&root).unwrap();
    }

    /// The ledger that `settings.yaml` names is opened with the sign-in of its store, unless a
    /// variable of the server names another.
    #[test]
    #[cfg(unix)]
    fn the_ledger_of_the_settings_file_is_read_with_the_google_sign_in() {
        use crate::stores::Stores;
        let root =
            std::env::temp_dir().join(format!("clyote-mcp-ledger-file-{}", std::process::id()));
        std::fs::create_dir_all(root.join("pipelines")).unwrap();
        let pipeline = root.join("pipelines/orders.yaml");
        std::fs::write(
            &pipeline,
            "id: orders\nenrich:\n  label:\n    reads: [items]\n",
        )
        .unwrap();
        let google = |ledger: &str, names: &[&str]| {
            std::fs::write(
                root.join("settings.yaml"),
                format!(
                    "api_version: clyote/v1\nkind: settings\nenrich:\n  token_limit: 1000\n  token_ledger: {ledger}\n"
                ),
            )
            .unwrap();
            let settings = clyote_core::settings::of_pipeline(&pipeline)
                .unwrap()
                .unwrap();
            assert_eq!(
                settings
                    .token_variable(clyote_core::product::env::TOKEN_LEDGER)
                    .as_deref(),
                Some(ledger)
            );
            let mut stores = Stores::default();
            stores.add_ledger(&given_server(names, ""), &pipeline, Some("label"));
            stores.google
        };
        assert!(google("gs://ledger-bucket/ledger", &[]));
        assert!(!google("/srv/ledger", &[]));
        assert!(!google(
            "gs://ledger-bucket/ledger",
            &["CLYOTE_TOKEN_LEDGER"]
        ));
        std::fs::remove_dir_all(&root).unwrap();
    }

    /// A server given the variables `names`, each with a value of its own, and the list of
    /// `--secret-env` `secret`.
    #[cfg(unix)]
    fn given_server(names: &[&str], secret: &str) -> Server {
        let mut server = plain_server();
        server.environment = names
            .iter()
            .map(|name| ((*name).into(), format!("value-of-{name}").into()))
            .collect();
        server.environment.push((
            clyote_core::product::env::DOTENV_NAMES.into(),
            secret.into(),
        ));
        server
    }

    /// Every variable of the command of a read call, `NAME=VALUE`, sorted.
    #[cfg(unix)]
    fn read_environment(
        server: &Server,
        stores: &crate::stores::Stores,
        status: bool,
    ) -> Vec<String> {
        let program = crate::companion::beside("/bin/sh");
        let mut given: Vec<String> = command_for_read(server, &program, stores, status)
            .get_envs()
            .filter_map(|(name, value)| Some(format!("{}={}", name.to_str()?, value?.to_str()?)))
            .filter(|entry| !entry.starts_with("TRACEPARENT="))
            .collect();
        given.sort();
        given
    }

    #[test]
    #[cfg(unix)]
    fn a_read_is_given_only_what_its_stores_need() {
        use crate::stores::Stores;
        // What a server may hold: the keys of a source and of a model, the password of the token
        // ledger and of another destination, and the credentials of every cloud.
        let cloud = [
            "PATH",
            "HOME",
            "GOOGLE_APPLICATION_CREDENTIALS",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AZURE_CLIENT_ID",
            "CLYOTE_LOCAL_SECRETS_FILE",
            "CLYOTE_TOKEN_LEDGER",
            "CLYOTE_TOKEN_LEDGER_SECRET",
            "SOURCE_API_KEY",
            "MODEL_API_KEY",
            "LEDGER_PASSWORD",
            "OTHER_PASSWORD",
            "PG_PASSWORD",
        ];
        let secret = "SOURCE_API_KEY,MODEL_API_KEY,LEDGER_PASSWORD,OTHER_PASSWORD,PG_PASSWORD";
        let server = given_server(&cloud, secret);
        let own = ["PATH=value-of-PATH"];
        let off = [
            "CLYOTE_DOTENV=off",
            "CLYOTE_DOTENV_NAMES=",
            "CLYOTE_SECRET_REFS=",
        ];
        let expected = |more: &[&str]| {
            let mut all: Vec<String> = own.iter().chain(more).map(|&e| e.to_owned()).collect();
            all.sort();
            all
        };
        let with_off = |more: &[&str]| expected(&[&off[..], more].concat());
        let store = |google, aws, azure| Stores {
            google,
            aws,
            azure,
            ..Stores::default()
        };
        // `query` and `export` keep the pin of the document and the limits of a spill; the
        // status tools are not given them.
        let pinned = given_server(
            &["CLYOTE_PIPELINE_CONFIG_SHA256", "CLYOTE_DEDUP_SPILL_DIR"],
            "",
        );
        assert_eq!(
            read_environment(&pinned, &Stores::default(), false).len(),
            off.len() + 2
        );
        assert_eq!(
            read_environment(&pinned, &Stores::default(), true).len(),
            off.len()
        );
        // A local or DuckDB destination, and a sample.
        assert_eq!(
            read_environment(&server, &Stores::default(), false),
            with_off(&[])
        );
        assert_eq!(
            read_environment(&server, &store(true, false, false), false),
            with_off(&[
                "HOME=value-of-HOME",
                "GOOGLE_APPLICATION_CREDENTIALS=value-of-GOOGLE_APPLICATION_CREDENTIALS",
            ])
        );
        // S3: the keys, and no file under a HOME.
        assert_eq!(
            read_environment(&server, &store(false, true, false), false),
            with_off(&[
                "AWS_ACCESS_KEY_ID=value-of-AWS_ACCESS_KEY_ID",
                "AWS_SECRET_ACCESS_KEY=value-of-AWS_SECRET_ACCESS_KEY",
                "AWS_SHARED_CREDENTIALS_FILE=",
                "AWS_CONFIG_FILE=",
            ])
        );
        // S3 and a Google store: HOME, and still no file of AWS keys under it.
        let both = read_environment(&server, &store(true, true, false), false);
        for entry in [
            "HOME=value-of-HOME",
            "AWS_SHARED_CREDENTIALS_FILE=",
            "AWS_CONFIG_FILE=",
        ] {
            assert!(both.iter().any(|given| given == entry), "{entry}: {both:?}");
        }
        assert_eq!(
            read_environment(&server, &store(false, false, true), false),
            with_off(&["AZURE_CLIENT_ID=value-of-AZURE_CLIENT_ID"])
        );
        // A PostgreSQL destination: its password and no other.
        let postgres = Stores {
            env_names: ["PG_PASSWORD".to_owned()].into(),
            ..Stores::default()
        };
        assert_eq!(
            read_environment(&server, &postgres, true),
            expected(&[
                "PG_PASSWORD=value-of-PG_PASSWORD",
                "CLYOTE_DOTENV_NAMES=PG_PASSWORD",
                "CLYOTE_SECRET_REFS=",
                "CLYOTE_LOCAL_SECRETS_FILE=value-of-CLYOTE_LOCAL_SECRETS_FILE",
            ])
        );
        // A name that is not on `--secret-env` is not given, though the server holds it.
        let unlisted = Stores {
            env_names: ["CLYOTE_TOKEN_LEDGER_SECRET".to_owned()].into(),
            ..Stores::default()
        };
        let given = read_environment(&server, &unlisted, false);
        assert!(
            !given
                .iter()
                .any(|entry| entry.starts_with("CLYOTE_TOKEN_LEDGER")),
            "{given:?}"
        );
    }

    #[test]
    #[cfg(unix)]
    fn a_read_names_the_only_secret_references_it_may_resolve() {
        use crate::stores::Stores;
        let named = "projects/p/secrets/password/versions/1";
        let other = "projects/p/secrets/other/versions/1";
        let stores = Stores {
            google: true,
            references: [named.to_owned(), other.to_owned()].into(),
            ..Stores::default()
        };
        // Without `--secret-ref` the list is what the stores name, and never absent.
        let mut server = given_server(&["PATH"], "");
        let references = |server: &Server, stores: &Stores| {
            read_environment(server, stores, false)
                .into_iter()
                .find_map(|entry| entry.strip_prefix("CLYOTE_SECRET_REFS=").map(str::to_owned))
                .expect("always set")
        };
        assert_eq!(references(&server, &stores), format!("{other}\n{named}"));
        assert_eq!(references(&server, &Stores::default()), "");
        // With it, a reference it does not hold is not on the list of the command.
        server
            .environment
            .push((clyote_core::product::env::SECRET_REFS.into(), named.into()));
        assert_eq!(references(&server, &stores), named);
        assert_eq!(references(&server, &Stores::default()), "");
    }

    #[test]
    fn child_environments_exclude_unrelated_source_credentials() {
        let credential = OsStr::new("SOURCE_API_TOKEN");
        assert!(ChildEnvironment::Clyote.allows(credential));
        assert!(!ChildEnvironment::Companion.allows(credential));
        assert!(!ChildEnvironment::Probe.allows(credential));
        // Only the command that reads a source reads `.env` and `env:` variables. The list of
        // names it is given is one of the variables of the server.
        let names = clyote_core::product::env::DOTENV_NAMES;
        assert!(ChildEnvironment::Clyote.allows(OsStr::new(names)));
        assert!(ChildEnvironment::Clyote.overrides().is_empty());
        for other in [ChildEnvironment::Probe, ChildEnvironment::Companion] {
            assert!(!other.allows(OsStr::new(names)));
            assert_eq!(
                other.overrides(),
                [(clyote_core::product::env::DOTENV, "off"), (names, "")]
            );
        }
        // Every child gets the folder the server checks paths against, and the list of
        // `--secret-ref`.
        let folder = OsStr::new(clyote_core::product::env::CONFIG_DIR);
        let own = OsStr::new(clyote_core::product::env::OWN_FOLDER);
        let references = OsStr::new(clyote_core::product::env::SECRET_REFS);
        for environment in [
            ChildEnvironment::Probe,
            ChildEnvironment::Clyote,
            ChildEnvironment::Unkeyed,
            ChildEnvironment::Limits,
            ChildEnvironment::Companion,
        ] {
            assert!(environment.allows(folder));
            assert!(environment.allows(own));
            assert!(environment.allows(references));
        }
        let adc = OsStr::new("GOOGLE_APPLICATION_CREDENTIALS");
        assert!(ChildEnvironment::Companion.allows(adc));
        assert!(!ChildEnvironment::Probe.allows(adc));
        assert!(
            !ChildEnvironment::Companion
                .allows(OsStr::new("GOOGLE_EXTERNAL_ACCOUNT_ALLOW_EXECUTABLES"))
        );
        for name in [
            "CLYOTE_TOKEN_LIMIT",
            "CLYOTE_TOKEN_LIMIT_PERIOD",
            "CLYOTE_TOKEN_LEDGER",
            "CLYOTE_TOKEN_LEDGER_USERNAME",
            "CLYOTE_TOKEN_LEDGER_SECRET",
            "CLYOTE_TOKEN_LEDGER_SCHEMA",
            "CLYOTE_TOKEN_LEDGER_SSL_MODE",
        ] {
            assert!(
                ChildEnvironment::Companion.allows(OsStr::new(name)),
                "{name}"
            );
            assert!(!ChildEnvironment::Probe.allows(OsStr::new(name)), "{name}");
            assert!(ChildEnvironment::Limits.allows(OsStr::new(name)), "{name}");
        }
        // What describes an enrich stage is given those and no login.
        assert!(!ChildEnvironment::Limits.allows(adc));
        // Without the secrets: what the operator passed on stays, such as a proxy.
        let mut server = plain_server();
        server.environment = vec![
            ("SOURCE_API_TOKEN".into(), "value".into()),
            ("HTTPS_PROXY".into(), "http://proxy.example".into()),
            (names.into(), "SOURCE_API_TOKEN".into()),
        ];
        let program = crate::companion::beside("/bin/sh");
        let given = |environment| -> Vec<String> {
            command_for(&server, &program, environment)
                .get_envs()
                .filter(|(_, value)| value.is_some_and(|value| !value.is_empty()))
                .filter_map(|(name, _)| name.to_str().map(str::to_owned))
                .collect()
        };
        let unkeyed = given(ChildEnvironment::Unkeyed);
        assert!(
            unkeyed.iter().any(|name| name == "HTTPS_PROXY"),
            "{unkeyed:?}"
        );
        assert!(!unkeyed.iter().any(|name| name == "SOURCE_API_TOKEN"));
        assert!(!unkeyed.iter().any(|name| name == names));
        let keyed = given(ChildEnvironment::Clyote);
        assert!(
            keyed.iter().any(|name| name == "SOURCE_API_TOKEN"),
            "{keyed:?}"
        );
    }

    /// A server with effects over a fresh directory, whose `clyote` is a shell that runs the file
    /// named after the first word of each command.
    #[cfg(unix)]
    fn shell_server(name: &str, files: &[(&str, &str)]) -> (std::path::PathBuf, Server) {
        let dir = std::env::temp_dir().join(format!("clyote-mcp-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        for (file, text) in files {
            let path = dir.join(file);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        }
        let mut server = plain_server();
        server.workdir = Workdir::open(&dir).unwrap();
        server.allow_effects = true;
        server.clyote = crate::companion::beside("/bin/sh");
        (dir, server)
    }

    #[cfg(unix)]
    #[test]
    fn a_tool_that_reads_no_source_is_given_no_secret() {
        let script = "/usr/bin/env >> env.txt\necho '{}'\n";
        let (dir, mut server) = shell_server(
            "no-secret",
            &[
                ("show", script),
                ("help", script),
                ("create", script),
                (
                    "pipelines/orders/pipeline.yaml",
                    "api_version: clyote/v1\nkind: pipeline\nid: orders\n",
                ),
            ],
        );
        let names = clyote_core::product::env::DOTENV_NAMES;
        server.environment = vec![
            ("SOURCE_API_TOKEN".into(), "madeup-source-value".into()),
            (names.into(), "SOURCE_API_TOKEN".into()),
        ];
        for (name, arguments) in [
            ("show_source", json!({"name": "pokeapi"})),
            ("help", json!({})),
            (
                "create_stage",
                json!({"pipeline": "pipelines/orders/pipeline.yaml", "kind": "transform"}),
            ),
            (
                "create_source",
                json!({"name": "orders-api", "url": "https://api.example/"}),
            ),
        ] {
            let arguments = arguments.as_object().unwrap();
            let (_, label) = dispatch(&server, name, arguments, &json!(1));
            assert_eq!(label, NOT_REFUSED, "{name}");
        }
        let seen = std::fs::read_to_string(dir.join("env.txt")).unwrap();
        assert!(!seen.contains("madeup-source-value"), "{seen}");
        let off = format!("{}=off", clyote_core::product::env::DOTENV);
        assert_eq!(
            seen.lines().filter(|line| *line == off).count(),
            4,
            "{seen}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn check_asks_no_model_server_of_a_pipeline_that_was_not_approved() {
        let pipeline = "api_version: clyote/v1\nkind: pipeline\nid: orders\nenrich:\n  notes:\n    model: {provider: chat_completions, endpoint: 'https://model.example/v1'}\n  keyed:\n    model: {provider: ollama, api_key_secret: 'env:MODEL_KEY'}\n  cloud:\n    model: {provider: vertex}\n";
        let (dir, mut server) = shell_server(
            "unapproved",
            &[
                ("check", "echo \"$@\" >> argv.txt\necho '{\"records\":0}'\n"),
                ("orders.yaml", pipeline),
            ],
        );
        let file = dir.join("orders.yaml");
        let approve = |server: &mut Server, pin: &str| {
            server.environment = vec![(
                clyote_core::product::env::ENRICH_MCP_PIPELINE_SHA256.into(),
                pin.into(),
            )];
        };
        // No approval in use, and an approved Pipeline: each server is asked, as before.
        assert!(unapproved_models(&server, &file).is_empty());
        approve(
            &mut server,
            &clyote_core::digest::sha256_hex(pipeline.as_bytes()),
        );
        assert!(unapproved_models(&server, &file).is_empty());
        approve(&mut server, &"0".repeat(64));
        assert_eq!(unapproved_models(&server, &file), ["notes"]);
        let arguments = json!({"pipeline": "orders.yaml"});
        let (called, _) = dispatch(&server, "check", arguments.as_object().unwrap(), &json!(1));
        let Called::Reply(reply) = called else {
            panic!("the command answers")
        };
        let argv = std::fs::read_to_string(dir.join("argv.txt")).unwrap();
        assert!(argv.contains("--no-models"), "{argv}");
        let models = &reply.body["output"]["models"];
        assert_eq!(models[0]["stage"], "notes", "{}", reply.body);
        assert_eq!(models[0]["status"], "not_asked");
        let why = models[0]["message"].as_str().unwrap();
        assert!(why.contains(clyote_core::product::env::ENRICH_MCP_PIPELINE_SHA256));
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn captured(exit_code: i32, stdout: &str, stderr: &str) -> Captured {
        Captured {
            exit_code: Some(exit_code),
            stdout: stdout.as_bytes().to_vec(),
            stderr: stderr.as_bytes().to_vec(),
            stdout_cut: false,
            stderr_cut: false,
            timed_out: false,
        }
    }

    #[test]
    fn a_refusal_without_a_code_keeps_its_words() {
        let reply = command_report(captured(
            2,
            "",
            r#"{"error":"refused","message":"these pipelines are not named: b. Add --keep b."}"#,
        ));
        assert!(reply.is_error);
        assert_eq!(
            reply.body["diagnostics"][0]["message"],
            "these pipelines are not named: b. Add --keep b. Here: name them in the input `keep`."
        );
    }

    #[test]
    fn a_telemetry_warning_before_the_report_does_not_replace_it() {
        let warning =
            r#"{"severity":"WARNING","level":"WARN","message":"clyote_telemetry_exporter_failed"}"#;
        let created = r#"{"status":"ok","id":"orders-api","streams":2,"auth":"bearer","secrets":["api_token"]}"#;
        for stderr in [
            format!("{warning}\n{created}"),
            format!("{created}\n{warning}"),
            format!("{warning}\n{warning}\n{created}"),
        ] {
            let reply = manifest_with_report(captured(0, "kind: manifest\n", &stderr));
            assert_eq!(reply.body["report"]["status"], "ok", "{stderr}");
            assert_eq!(reply.body["report"]["id"], "orders-api", "{stderr}");
            assert_eq!(reply.body["report"]["streams"], 2, "{stderr}");
            assert_eq!(reply.body["report"]["secrets"], json!(["api_token"]));
            // The warning is kept, apart from the report.
            let events = reply.body["events"].as_array().expect("the warning stays");
            assert!(events.iter().all(|event| event["severity"] == "WARNING"));
        }
        // Without a report there is none: a warning alone is never taken for it.
        let reply = manifest_with_report(captured(0, "kind: manifest\n", warning));
        assert!(reply.body.get("report").is_none(), "{}", reply.body);
        assert_eq!(reply.body["events"][0]["severity"], "WARNING");
    }

    #[test]
    fn the_report_and_the_manifest_come_from_one_document_of_standard_output() {
        let warning =
            r#"{"severity":"WARNING","level":"WARN","message":"clyote_telemetry_exporter_failed"}"#;
        let document = r#"{"status":"ok","id":"orders-api","streams":2,"auth":"bearer","secrets":["api_token"],"plan":true,"content":"kind: manifest\n"}"#;
        let reply = manifest_with_report(captured(0, document, warning));
        assert_eq!(reply.body["manifest"], "kind: manifest\n");
        assert_eq!(
            reply.body["report"],
            json!({"status":"ok","id":"orders-api","streams":2,"auth":"bearer","secrets":["api_token"]})
        );
        assert_eq!(reply.body["events"][0]["severity"], "WARNING");
        // A refusal with its code is a diagnostic and the report.
        let refusal = r#"{"status":"error","code":"CLY-MANIFEST-NOT-FOUND","message":"m"}"#;
        let reply = manifest_with_report(captured(2, "", refusal));
        assert_eq!(reply.body["report"]["status"], "error", "{}", reply.body);
        assert_eq!(
            reply.body["diagnostics"][0]["code"],
            "CLY-MANIFEST-NOT-FOUND"
        );
    }

    #[test]
    fn only_the_stream_cut_at_the_cap_loses_its_partial_line() {
        let mut output = captured(0, "partial credential", r#"{"code":"diagnostic"}"#);
        output.stdout_cut = true;
        let reply = report(output, Shape::Json);
        assert!(reply.body.get("output").is_none());
        assert_eq!(reply.body["diagnostics"][0]["code"], "diagnostic");

        let mut output = captured(0, r#"{"status":"ok"}"#, "partial credential");
        output.stderr_cut = true;
        let reply = report(output, Shape::Json);
        assert_eq!(reply.body["output"]["status"], "ok");
        assert!(reply.body.get("messages").is_none());
    }

    #[test]
    fn a_refused_validation_keeps_each_diagnostic_and_its_path() {
        let reply = report(
            captured(
                2,
                "",
                "[{\"code\":\"CLY-SYNC-MODE-INVALID\",\"document\":\"pipeline\",\"path\":\"/streams/0/sync_mode\",\"message\":\"m\"}]\n",
            ),
            Shape::Json,
        );
        assert!(reply.is_error);
        assert_eq!(reply.body["exit_code"], 2);
        assert_eq!(
            reply.body["diagnostics"][0]["code"],
            "CLY-SYNC-MODE-INVALID"
        );
        assert_eq!(reply.body["diagnostics"][0]["path"], "/streams/0/sync_mode");
        assert!(reply.body.get("output").is_none());
    }

    #[test]
    fn text_on_standard_error_is_a_message_or_a_coded_diagnostic() {
        let reply = report(
            captured(
                2,
                "",
                "Warning: plain HTTP is enabled.\n  Insecure host: 127.0.0.1:1\nCLY-RUN-BUDGET\nCLY-MANIFEST-INVALID: stream 'a' is wrong.\n{\"code\":\"CLY-SOURCE-HTTP\"}\n{\"event\":\"clyote_run_progress\",\"error_code\":null}\n",
            ),
            Shape::Json,
        );
        let codes: Vec<&str> = reply.body["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .map(|diagnostic| diagnostic["code"].as_str().unwrap())
            .collect();
        assert_eq!(
            codes,
            ["CLY-RUN-BUDGET", "CLY-MANIFEST-INVALID", "CLY-SOURCE-HTTP"]
        );
        assert_eq!(reply.body["messages"].as_array().unwrap().len(), 2);
        assert_eq!(reply.body["events"][0]["event"], "clyote_run_progress");
    }

    #[test]
    fn read_lines_become_records_and_state_and_the_count_is_of_all() {
        let stdout = "{\"record\":{\"stream\":\"items\",\"data\":{\"id\":1}}}\n{\"record\":{\"stream\":\"items\",\"data\":{\"id\":2}}}\n{\"state\":{\"streams\":{}}}\n";
        let reply = report(captured(0, stdout, ""), Shape::Records { returned: 1 });
        assert!(!reply.is_error);
        assert_eq!(reply.body["records_read"], 2);
        assert_eq!(reply.body["records"].as_array().unwrap().len(), 1);
        assert_eq!(reply.body["records"][0]["data"]["id"], 1);
        assert_eq!(reply.body["state"], json!({"streams": {}}));
    }

    #[test]
    fn a_cut_output_drops_its_partial_line_and_says_so() {
        let mut cut = captured(0, "{\"record\":{\"data\":1}}\n{\"record\":{\"da", "");
        cut.stdout_cut = true;
        let reply = report(cut, Shape::Records { returned: 10 });
        assert_eq!(reply.body["records_read"], 1);
        assert_eq!(reply.body["truncated"], true);
    }

    #[test]
    fn every_tool_has_a_closed_schema_and_unknown_arguments_are_refused() {
        for tool in TOOLS {
            let schema = input_schema(tool, true);
            assert_eq!(schema["additionalProperties"], false, "{}", tool.name);
            let mut arguments = Map::new();
            arguments.insert("no_such_argument".to_owned(), json!(1));
            let refusal = Arguments::checked(tool, &arguments).err().unwrap();
            assert_eq!(refusal.code, ARGUMENT_INVALID, "{}", tool.name);
            assert_eq!(refusal.path, "/arguments/no_such_argument");
        }
    }

    /// The Anthropic API refuses a combinator at the top of an input schema, and Claude Code
    /// leaves such a tool out. It also takes no property name outside `[a-zA-Z0-9_.-]{1,64}`.
    #[test]
    fn no_input_schema_has_what_a_client_leaves_a_tool_out_for() {
        for tool in TOOLS {
            for effects in [false, true] {
                let schema = input_schema(tool, effects);
                assert_eq!(schema["type"], "object", "{}", tool.name);
                let mut top: Vec<&str> = schema
                    .as_object()
                    .unwrap()
                    .keys()
                    .map(String::as_str)
                    .collect();
                top.sort_unstable();
                assert_eq!(
                    top,
                    ["additionalProperties", "properties", "required", "type"],
                    "{}",
                    tool.name
                );
                for (name, property) in schema["properties"].as_object().unwrap() {
                    assert!(
                        (1..=64).contains(&name.len())
                            && name
                                .chars()
                                .all(|c| c.is_ascii_alphanumeric() || "_.-".contains(c)),
                        "{} {name}",
                        tool.name
                    );
                    assert!(property["type"].is_string(), "{} {name}", tool.name);
                }
            }
        }
    }

    #[test]
    fn a_call_of_0_1_with_from_registry_is_taken_and_no_tool_list_says_it() {
        let tool = TOOLS
            .iter()
            .find(|tool| tool.name == "create_source")
            .unwrap();
        for effects in [false, true] {
            let schema = input_schema(tool, effects);
            assert!(
                schema["properties"].get("from_registry").is_none(),
                "{schema}"
            );
            assert!(!schema.to_string().contains("from_registry"), "{schema}");
        }
        assert!(!description(tool, true).contains("from_registry"));
        let arguments = json!({"name": "a", "from_registry": true});
        assert!(Arguments::checked(tool, arguments.as_object().unwrap()).is_ok());
    }

    #[test]
    fn a_tool_of_one_of_several_arguments_says_the_rule_and_enforces_it() {
        const EXACTLY_A_SOURCE: &str = "Give exactly one of `pipeline` or `manifest`.";
        const A_SOURCE: &str = "Give at least one of `url` or `from`.";
        const A_TARGET: &str = "Give exactly one of `pipeline` or `manifest` or `serve_project`.";
        const A_STEP: &str = "Give exactly one of `out` or `from_plan`.";
        const A_SUBJECT: &str = "Give exactly one of `pipeline` or `source`.";
        let rules = [
            ("sample", A_SUBJECT),
            ("run", A_SUBJECT),
            ("query", A_SUBJECT),
            ("export", A_SUBJECT),
            ("create_source", A_SOURCE),
            ("detect_pagination", EXACTLY_A_SOURCE),
            ("detect_schema", EXACTLY_A_SOURCE),
            ("validate", A_TARGET),
            ("ops_repartition", A_STEP),
        ];
        for tool in TOOLS {
            let rule = rules.iter().find(|(name, _)| *name == tool.name);
            assert_eq!(
                one_of_rule(tool).as_deref(),
                rule.map(|(_, rule)| *rule),
                "{}",
                tool.name
            );
            if let Some((_, rule)) = rule {
                assert!(
                    description(tool, true).ends_with(&format!(" {rule}")),
                    "{}",
                    tool.name
                );
            }
        }
        let refused = |name: &str, arguments: Value| {
            let tool = TOOLS.iter().find(|tool| tool.name == name).unwrap();
            let refusal = Arguments::checked(tool, arguments.as_object().unwrap())
                .err()
                .unwrap_or_else(|| panic!("{name} {arguments}"));
            assert_eq!(refusal.code, ARGUMENT_INVALID, "{name} {arguments}");
            refusal.message
        };
        assert_eq!(refused("create_source", json!({"name": "a"})), A_SOURCE);
        assert_eq!(
            refused(
                "create_source",
                json!({"name": "a", "url": "https://api.example.com", "from_registry": true})
            ),
            "`from_registry` takes neither `url` nor a document."
        );
        assert_eq!(
            refused(
                "create_source",
                json!({"name": "a", "from_registry": false})
            ),
            A_SOURCE
        );
        // A copy of a published manifest takes its id when no name is given.
        let manifest = TOOLS
            .iter()
            .find(|tool| tool.name == "create_source")
            .unwrap();
        let copy = json!({"from": "official:pokeapi@0.1.0", "force": true});
        assert!(Arguments::checked(manifest, copy.as_object().unwrap()).is_ok());
        assert_eq!(
            refused("create_source", json!({"url": "https://api.example.com"})),
            "Required without `from`."
        );
        assert_eq!(
            refused(
                "create_source",
                json!({"from": "official:pokeapi", "write": true})
            ),
            "Not with `from`: it always writes."
        );
        assert_eq!(
            refused(
                "create_source",
                json!({"from": "official:pokeapi", "url": "https://api.example.com"})
            ),
            "`from` takes neither `url` nor a document."
        );
        for name in ["detect_pagination", "detect_schema"] {
            assert_eq!(refused(name, json!({})), EXACTLY_A_SOURCE);
            assert_eq!(
                refused(name, json!({"pipeline": "c.yaml", "manifest": "a"})),
                EXACTLY_A_SOURCE
            );
        }
        assert_eq!(refused("validate", json!({})), A_TARGET);
        assert_eq!(
            refused("validate", json!({"pipeline": "c.yaml", "manifest": "a"})),
            A_TARGET
        );
        assert_eq!(
            refused("ops_repartition", json!({"pipeline": "c.yaml"})),
            A_STEP
        );
        assert_eq!(
            refused(
                "ops_repartition",
                json!({"pipeline": "c.yaml", "out": "p.json", "from_plan": "q.json"})
            ),
            A_STEP
        );
    }

    #[test]
    fn arguments_are_checked_for_presence_type_and_range() {
        let tool = TOOLS.iter().find(|tool| tool.name == "sample").unwrap();
        let check = |value: Value| {
            let arguments = value.as_object().unwrap().clone();
            Arguments::checked(tool, &arguments)
                .map(|_| ())
                .map_err(|refusal| refusal.path)
        };
        assert_eq!(check(json!({"pipeline": "c.yaml"})), Ok(()));
        assert_eq!(check(json!({"pipeline": "c.yaml", "pages": 10})), Ok(()));
        assert_eq!(check(json!({})), Err("/arguments/pipeline".to_owned()));
        assert_eq!(
            check(json!({"pipeline": 7})),
            Err("/arguments/pipeline".to_owned())
        );
        for pages in [json!(0), json!(11), json!("2"), json!(-1), json!(1.5)] {
            assert_eq!(
                check(json!({"pipeline": "c.yaml", "pages": pages})),
                Err("/arguments/pages".to_owned())
            );
        }
    }

    #[test]
    fn an_optional_value_is_passed_in_the_form_that_cannot_be_a_flag() {
        let arguments = json!({"stream": "--write", "max_pages": 4});
        let arguments = Arguments(arguments.as_object().unwrap());
        let mut argv = Vec::new();
        arguments.flag("stream", "--stream", &mut argv);
        arguments.flag("max_pages", "--max-pages", &mut argv);
        arguments.flag("absent", "--absent", &mut argv);
        assert_eq!(argv, words(&["--stream=--write", "--max-pages=4"]));
    }

    /// The commands of the four help trees that have no tool, each with the reason that
    /// `docs/operations/mcp.md` gives in its row, `None. <reason>`. A command has a tool or an
    /// entry here. A new command with neither fails
    /// `every_golden_command_has_one_tool_or_an_exclusion`, and so does an entry for a command
    /// that has a tool or that no tree lists.
    const EXCLUDED: &[(&str, &str)] = &[
        (
            "clyote remove pipeline",
            "It removes files of the person's project, which the person does or confirms.",
        ),
        (
            "clyote list samples",
            "It lists what the person sampled on this machine; `query` with `sample` reads those rows.",
        ),
        (
            "clyote remove source",
            "It removes files of the person's project, which the person does or confirms.",
        ),
        (
            "clyote remove stage",
            "It removes files of the person's project, which the person does or confirms.",
        ),
        (
            "clyote remove sample",
            "It erases rows the person sampled, which the person does or confirms.",
        ),
        (
            "clyote validate pipeline",
            "The `validate` tool does this with `pipeline`.",
        ),
        (
            "clyote validate source",
            "The `validate` tool does this with `manifest`.",
        ),
        (
            "clyote validate project",
            "The `validate` tool does this with `serve_project`.",
        ),
        (
            "clyote completions",
            "Shell setup is performed outside MCP.",
        ),
        (
            "clyote serve",
            "This is a long-lived HTTP service with its own clients.",
        ),
        (
            "clyote serve token-digest",
            "This is an offline helper that reads a token from standard input, and the token must not pass through the agent.",
        ),
        (
            "clyote enrich",
            "It starts the `clyote enrich` commands, and the enrich_ tools below run them.",
        ),
        (
            "clyote ops",
            "It starts the `clyote ops` commands, and the ops_ tools below run them.",
        ),
        (
            "clyote mcp",
            "It starts this server, which no tool can start.",
        ),
        (
            "clyote mcp install",
            "It writes the configuration of an AI client on the person's machine: the person runs it.",
        ),
        (
            "clyote mcp remove",
            "It changes the configuration of an AI client on the person's machine: the person runs it.",
        ),
        (
            "clyote enrich evaluate",
            "It calls models and spends tokens, and its labelled set holds data the agent should not hand over: run it from a shell.",
        ),
        (
            "clyote enrich release budget",
            "The installation-wide ledger can release reservations still held by live runs. The operator verifies the run has stopped before releasing its reservations from a shell.",
        ),
    ];

    /// The words of a command without the kind that is before its name: `run pipeline` and
    /// `run source` are one command to an agent, and `run` is its tool. `validate` keeps its
    /// words, one command for each kind.
    fn without_kind<'a>(binary: &str, mut path: Vec<&'a str>) -> Vec<&'a str> {
        use clyote_runtime::grammar::{CLYOTE, ENRICH, OPS};
        let grammar = match binary {
            "clyote" => &CLYOTE,
            "clyote ops" => &OPS,
            "clyote enrich" => &ENRICH,
            _ => return path,
        };
        if let Some((&("pipeline" | "source" | "project"), verb)) = path.split_last()
            && verb != ["validate"]
            && grammar.verbs.iter().any(|known| known.words == verb)
        {
            path.pop();
        }
        path
    }

    /// The leaf commands of `clyote`, `clyote enrich`, `clyote ops` and
    /// `clyote mcp` against the catalog and the table of `docs/operations/mcp.md`, in both directions.
    ///
    /// The binaries are crates of their own with no library, so the server cannot call their
    /// `Cli::command()`. It reads the four `help --json` goldens instead. Each binary's own help
    /// test compares its real `help --json` (the walk of its clap tree, hidden commands left out)
    /// with its golden, so a command added to a tree changes the golden, and the golden then
    /// reaches this test. The chain is a gap in a build that turns off the golden comparison
    /// (`clyote`: `iceberg-rest`; `clyote ops`: `gcs` with `http`).
    #[test]
    fn every_golden_command_has_one_tool_or_an_exclusion() {
        let trees = [
            include_str!("../../extract/tests/fixtures/help/clyote-help.golden.json"),
            include_str!("../../enrich/tests/fixtures/help/enrich-help.golden.json"),
            include_str!("../../ops/tests/fixtures/help/clyote-ops-help.golden.json"),
            include_str!("../tests/fixtures/help/clyote-mcp-help.golden.json"),
        ];
        let doc = include_str!("../../../docs/operations/mcp.md");
        let mut rows = std::collections::BTreeMap::new();
        let table = doc
            .lines()
            .skip_while(|line| !line.starts_with("| Command path |"))
            .skip(2)
            .take_while(|line| line.starts_with('|'));
        for line in table {
            let mut fields = line.trim_matches('|').split('|').map(str::trim);
            // A row writes the command with its kind; the trees are read without it, so is the row.
            let path = fields.next().unwrap().trim_matches('`');
            // `run pipeline --sample` is the row of the tool `sample`: the kind goes, the flag stays.
            let (path, flag) = match path.strip_suffix(" --sample") {
                Some(path) => (path, " --sample"),
                None => (path, ""),
            };
            let words: Vec<&str> = path.split(' ').collect();
            let of_binary = match words.get(1) {
                Some(&("enrich" | "ops" | "mcp")) if words.len() > 2 => 2,
                _ => 1,
            };
            let binary = words[..of_binary].join(" ");
            let words = without_kind(&binary, words[of_binary..].to_vec());
            let path = format!("{binary} {}{flag}", words.join(" "));
            let entry = fields.next().unwrap();
            assert!(
                rows.insert(path.clone(), entry).is_none(),
                "duplicate command {path}"
            );
        }
        let mut tools = std::collections::BTreeSet::new();
        let mut excluded = std::collections::BTreeSet::new();
        let mut seen = std::collections::BTreeSet::new();
        for golden in trees {
            let tree: Value = serde_json::from_str(golden).unwrap();
            let binary = tree["binary"].as_str().unwrap();
            for entry in tree["commands"].as_array().unwrap() {
                let path: Vec<&str> = entry["path"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|word| word.as_str().unwrap())
                    .collect();
                // The server itself has its row in the tree of `clyote`.
                if path.is_empty() {
                    continue;
                }
                let path = without_kind(binary, path);
                let command = format!("{binary} {}", path.join(" "));
                if !seen.insert(command.clone()) {
                    continue;
                }
                let row = rows
                    .remove(command.as_str())
                    .unwrap_or_else(|| panic!("{command} is missing from docs/operations/mcp.md"));
                let verb = path.join("_").replace('-', "_");
                let (prefix, companion) = match binary {
                    "clyote" => ("", None),
                    "clyote enrich" => ("enrich_", Some(Companion::Enrich)),
                    "clyote ops" => ("ops_", Some(Companion::Ops)),
                    "clyote mcp" => ("mcp_", None),
                    _ => panic!("unexpected binary {binary}"),
                };
                let expected = format!("{prefix}{verb}");
                let matching: Vec<_> = TOOLS.iter().filter(|tool| tool.name == expected).collect();
                if let Some(&(_, reason)) = EXCLUDED.iter().find(|entry| entry.0 == command) {
                    assert!(
                        matching.is_empty(),
                        "{command} has the tool {expected} and an entry in EXCLUDED: drop one"
                    );
                    assert!(
                        reason.ends_with('.') && reason.len() > 10,
                        "{command} needs a reason"
                    );
                    assert_eq!(
                        row,
                        format!("None. {reason}").as_str(),
                        "the row of {command} in docs/operations/mcp.md is not its entry in EXCLUDED"
                    );
                    assert!(excluded.insert(command.clone()), "{command}");
                    continue;
                }
                assert_eq!(
                    matching.len(),
                    1,
                    "{command} has no tool named {expected} and no entry in EXCLUDED"
                );
                assert_eq!(row.trim_matches('`'), expected, "{command}");
                assert_eq!(matching[0].companion, companion, "{command}");
                assert!(tools.insert(matching[0].name), "{command}");
                if let Some(feature) = entry["feature"].as_str() {
                    assert!(
                        FEATURE_COMMANDS.contains(&(matching[0].name, &path, companion, feature)),
                        "{command}"
                    );
                }
            }
        }
        // `sample` is no command of its own: it is what `run` does with `--sample`.
        assert!(seen.contains("clyote run"));
        assert_eq!(rows.remove("clyote run --sample"), Some("`sample`"));
        assert!(tools.insert("sample"));
        assert!(rows.is_empty(), "obsolete command rows: {rows:?}");
        let listed: std::collections::BTreeSet<String> =
            EXCLUDED.iter().map(|entry| entry.0.to_owned()).collect();
        assert_eq!(listed.len(), EXCLUDED.len(), "a command is excluded twice");
        assert_eq!(
            listed, excluded,
            "an entry of EXCLUDED names a command that no help tree lists"
        );
        assert_eq!(
            tools.len(),
            TOOLS.len(),
            "a tool of the catalog mirrors no command of a help tree"
        );
    }

    /// Options a tool sends that no help shows, which the command takes: one table of a stage
    /// beside the position, and two parts of a Pipeline, which only this test asks of one call.
    /// Each is joined to its value.
    #[cfg(unix)]
    const TAKEN_AND_NOT_SHOWN: &[(&str, &str)] = &[
        ("export pipeline", "--stream"),
        ("run pipeline", "--select"),
    ];

    /// The words one call gave an executable, against the `help --json` tree of its binary: what is
    /// wrong with them, one line each.
    #[cfg(unix)]
    fn refused_by_the_tree(tree: &Value, words: &[&str]) -> Vec<String> {
        let path_of = |command: &Value| -> Vec<String> {
            let path = command["path"].as_array().unwrap().iter();
            path.map(|word| word.as_str().unwrap().to_owned()).collect()
        };
        let commands = tree["commands"].as_array().unwrap().iter();
        let Some((path, command)) = commands
            .map(|command| (path_of(command), command))
            .filter(|(path, _)| words.len() >= path.len() && path[..] == words[..path.len()])
            .max_by_key(|(path, _)| path.len())
        else {
            return vec![format!("no command of the tree starts {words:?}")];
        };
        let name = path.join(" ");
        let arguments: Vec<&Value> = (command["arguments"].as_array().unwrap().iter())
            .chain(tree["global_arguments"].as_array().unwrap())
            .collect();
        let mut wrong = Vec::new();
        let mut positionals = 0;
        let mut only_positionals = false;
        let mut rest = words[path.len()..].iter();
        while let Some(word) = rest.next() {
            if !only_positionals && *word == "--" {
                only_positionals = true;
            } else if !only_positionals && word.starts_with("--") {
                let (option, joined) = match word.split_once('=') {
                    Some((option, _)) => (option, true),
                    None => (*word, false),
                };
                let declared = arguments.iter().find(|a| a["long"] == option);
                let Some(declared) = declared else {
                    let taken = TAKEN_AND_NOT_SHOWN
                        .iter()
                        .any(|&(command, hidden)| command == name && hidden == option);
                    if !taken {
                        wrong.push(format!("`{name}` has no {option}"));
                    }
                    continue;
                };
                let boolean = declared["value_type"] == "boolean";
                if boolean && joined {
                    wrong.push(format!("{option} of `{name}` takes no value"));
                } else if !boolean && !joined && rest.next().is_none() {
                    wrong.push(format!("{option} of `{name}` needs a value"));
                }
            } else {
                positionals += 1;
            }
        }
        let taken: Vec<&&Value> = (arguments.iter())
            .filter(|a| a["positional"].is_string())
            .collect();
        if positionals > taken.len() && !taken.iter().any(|a| a["repeatable"] == true) {
            wrong.push(format!(
                "`{name}` takes {} positional values, not {positionals}: {words:?}",
                taken.len()
            ));
        }
        wrong
    }

    /// A tool names its command's options itself, and a name the command does not have fails only
    /// when the tool is called. Every tool is called with every argument, without each one, and
    /// with each boolean alone. `/bin/sh` stands for the executables and writes down what it was
    /// given, which is held against the goldens of the command trees: no `clyote` is started.
    #[cfg(unix)]
    #[test]
    fn every_option_a_tool_sends_is_one_its_command_takes() {
        let tree = |golden: &str| -> Value { serde_json::from_str(golden).unwrap() };
        let clyote = tree(include_str!(
            "../../extract/tests/fixtures/help/clyote-help.golden.json"
        ));
        let transform = tree(include_str!(
            "../../transform/tests/fixtures/help/transform-help.golden.json"
        ));
        let enrich = tree(include_str!(
            "../../enrich/tests/fixtures/help/enrich-help.golden.json"
        ));
        let ops = tree(include_str!(
            "../../ops/tests/fixtures/help/clyote-ops-help.golden.json"
        ));
        let dir = std::env::temp_dir().join(format!("clyote-mcp-words-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("work/pipelines")).unwrap();
        let dir = dir.canonicalize().unwrap();
        let work = dir.join("work");
        let log = dir.join("words.log");
        let script = format!(
            "{{ printf '%s\\n' \"$0\" \"$@\"; echo --end--; }} >> '{}'\n",
            log.display()
        );
        for golden in [&clyote, &transform, &enrich, &ops] {
            for command in golden["commands"].as_array().unwrap() {
                let first = command["path"][0].as_str().unwrap();
                std::fs::write(work.join(first), &script).unwrap();
            }
        }
        let pipeline = work.join("pipelines/c.yaml");
        std::fs::write(&pipeline, "kind: pipeline\nid: c\nsource:\n  manifest: s\n").unwrap();
        let file = work.join("file");
        // A path an argument names beside the Pipeline, such as a taxonomy.
        std::fs::write(work.join("pipelines/x"), "").unwrap();
        let pin = clyote_core::digest::sha256_hex(std::fs::read(&pipeline).unwrap());
        let mut server = Server {
            workdir: Workdir::open(&work).unwrap(),
            allow_effects: false,
            clyote: crate::companion::beside("/bin/sh"),
            companions: Executables::default(),
            feature_commands: Default::default(),
            environment: vec![(
                clyote_core::product::env::ENRICH_MCP_PIPELINE_SHA256.into(),
                pin.into(),
            )],
            mask: Mask::new(&[]),
            running: Default::default(),
            policy: crate::guard::Policy::open(),
            audit: None,
        };
        for companion in [Companion::Transform, Companion::Enrich, Companion::Ops] {
            let located = crate::companion::beside("/bin/sh");
            server.companions.set(companion, located);
        }

        let mut wrong = std::collections::BTreeSet::new();
        // `help` passes the words it is asked about, and `explain` starts nothing.
        for tool in TOOLS
            .iter()
            .filter(|tool| !matches!(tool.name, "help" | "explain"))
        {
            let full: Map<String, Value> = (tool.properties.iter())
                .map(|property| {
                    let value = match property.kind {
                        Kind::Boolean => json!(true),
                        Kind::Integer { min, .. } => json!(min),
                        Kind::Choice(choices) => json!(choices[0]),
                        Kind::TextList { secrets: true } => json!(["a=env:A"]),
                        Kind::TextList { .. } | Kind::Texts { .. } | Kind::Pipelines { .. } => {
                            json!(["a=b"])
                        }
                        _ => json!("x"),
                    };
                    (property.name.to_owned(), value)
                })
                .collect();
            let booleans: Vec<&str> = (tool.properties.iter())
                .filter(|property| matches!(property.kind, Kind::Boolean))
                .map(|property| property.name)
                .collect();
            let mut bare = full.clone();
            bare.retain(|name, _| !booleans.contains(&name.as_str()));
            let mut calls = vec![full.clone(), bare.clone()];
            for property in tool.properties {
                let mut without = full.clone();
                without.remove(property.name);
                calls.push(without);
            }
            for name in &booleans {
                let mut one = bare.clone();
                one.insert((*name).to_owned(), json!(true));
                calls.push(one);
            }
            let golden = match tool.companion {
                None => &clyote,
                Some(Companion::Transform) => &transform,
                Some(Companion::Enrich) => &enrich,
                Some(Companion::Ops) => &ops,
            };
            let _ = std::fs::remove_file(&log);
            for (index, given) in calls.iter().enumerate() {
                let mut pipelines = Vec::new();
                let mut paths = Vec::new();
                let mut kept = Vec::new();
                for property in tool.properties {
                    if !given.contains_key(property.name) {
                        continue;
                    }
                    match property.kind {
                        // What `Use` asks of a document is judged elsewhere: `Read` asks least,
                        // and the call only has to pass the last look before its child starts.
                        Kind::Pipeline(_) => {
                            pipelines.push((pipeline.clone(), Use::Read));
                            paths.push((property.name, pipeline.clone()));
                        }
                        Kind::Path
                        | Kind::OutputPath
                        | Kind::Bundle
                        | Kind::ServeProject
                        | Kind::NameOrFile => paths.push((property.name, file.clone())),
                        Kind::Pipelines { .. } => kept.push(pipeline.clone()),
                        _ => {}
                    }
                }
                let admitted = crate::guard::Admitted::for_test(pipelines, paths, kept);
                let _ = (tool.call)(&server, &Arguments(given), &json!(1), &admitted);
                // The first call has every argument.
                if index == 0 && !log.exists() {
                    wrong.insert(format!("{}: started no command", tool.name));
                }
            }
            let said = std::fs::read_to_string(&log).unwrap_or_default();
            for call in said.split("--end--\n").filter(|call| !call.is_empty()) {
                let words: Vec<&str> = call.lines().collect();
                for line in refused_by_the_tree(golden, &words) {
                    // Hidden from help, and still taken: see `UNLISTED`.
                    if line != "`create source` has no --from-registry" {
                        wrong.insert(format!("{}: {line}", tool.name));
                    }
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_former_name_is_answered_by_its_tool_and_is_not_listed() {
        for (former, named) in [
            ("list_manifests", "list_sources"),
            ("show_manifest", "show_source"),
            ("create_manifest", "create_source"),
            ("update", "list_updates"),
            ("infer_schema", "detect_schema"),
            ("ops_iceberg", "ops_expire_snapshots"),
            ("ops_flat_parts", "ops_publish_files"),
            ("ops_history_index", "ops_index_history"),
            ("enrich_taxonomy_propose", "enrich_propose_taxonomy"),
            ("enrich_taxonomy_approve", "enrich_approve_taxonomy"),
            ("enrich_taxonomy_drift", "enrich_detect_drift"),
            ("ops_attachments_inventory", "ops_list_attachments"),
            ("ops_attachments_sync", "ops_copy_attachments"),
            ("ops_history_audit", "ops_audit_history"),
        ] {
            assert_eq!(now_named(former), named);
            assert!(TOOLS.iter().all(|tool| tool.name != former), "{former}");
            assert!(TOOLS.iter().any(|tool| tool.name == named), "{named}");
        }
    }

    #[test]
    fn run_takes_max_runs_from_one_to_one_thousand() {
        let tool = TOOLS.iter().find(|tool| tool.name == "run").unwrap();
        let check = |value: Value| {
            let arguments = value.as_object().unwrap().clone();
            Arguments::checked(tool, &arguments)
                .map(|_| ())
                .map_err(|refusal| refusal.path)
        };
        assert_eq!(check(json!({"pipeline": "c.yaml"})), Ok(()));
        for runs in [json!(1), json!(1000)] {
            assert_eq!(
                check(json!({"pipeline": "c.yaml", "max_runs": runs})),
                Ok(())
            );
        }
        for runs in [json!(0), json!(1001), json!("2"), json!(-1), json!(1.5)] {
            assert_eq!(
                check(json!({"pipeline": "c.yaml", "max_runs": runs})),
                Err("/arguments/max_runs".to_owned())
            );
        }
        let schema = input_schema(tool, true);
        assert_eq!(schema["required"], json!([]));
        assert_eq!(input_schema(tool, false)["required"], json!(["pipeline"]));
        assert_eq!(schema["properties"]["max_runs"]["minimum"], 1);
        assert_eq!(schema["properties"]["max_runs"]["maximum"], 1000);
        // The tool kept its other argument and its class.
        assert!(schema["properties"].get("idempotency_key").is_some());
        assert_eq!(tool.class.effect(), "writes_destination");
    }

    #[test]
    fn status_and_list_runs_take_a_pipeline_and_no_run_id() {
        let status = TOOLS.iter().find(|tool| tool.name == "status").unwrap();
        for valid in [
            json!({"pipeline": "c.yaml"}),
            json!({"pipeline": "c.yaml", "stage": "clean"}),
        ] {
            assert!(Arguments::checked(status, valid.as_object().unwrap()).is_ok());
        }
        let runs = TOOLS.iter().find(|tool| tool.name == "list_runs").unwrap();
        assert!(
            Arguments::checked(
                runs,
                json!({"pipeline": "c.yaml", "limit": 20})
                    .as_object()
                    .unwrap()
            )
            .is_ok()
        );
        for (tool, rejected) in [
            (status, json!({"pipeline": "c.yaml", "run_id": "r"})),
            (status, json!({})),
            (runs, json!({"pipeline": "c.yaml", "limit": 0})),
            (runs, json!({"pipeline": "c.yaml", "limit": 101})),
        ] {
            let err = Arguments::checked(tool, rejected.as_object().unwrap())
                .err()
                .unwrap();
            assert_eq!(err.code, ARGUMENT_INVALID, "{rejected}");
        }
        assert_eq!(
            input_schema(runs, true)["properties"]["limit"]["maximum"],
            100
        );
    }

    /// What a command takes only beside another argument is refused without it, and a run that
    /// may spend says how many runs.
    #[test]
    fn an_argument_that_needs_another_is_refused_alone() {
        let check = |name: &str, value: Value| {
            let tool = TOOLS.iter().find(|tool| tool.name == name).unwrap();
            Arguments::checked(tool, value.as_object().unwrap())
                .map(|_| ())
                .map_err(|refusal| refusal.path)
        };
        for (name, alone, path) in [
            ("sample", json!({"pipeline": "c", "state": "s"}), "state"),
            (
                "sample",
                json!({"pipeline": "c", "all": false, "max_returned_records": 1}),
                "max_returned_records",
            ),
            ("sample", json!({"pipeline": "c", "input": "i"}), "input"),
            (
                "create_source",
                json!({"name": "a", "url": "https://a.test", "force": true}),
                "force",
            ),
            (
                "create_source",
                json!({"name": "a", "from_registry": true, "write": true}),
                "write",
            ),
            ("run", json!({"pipeline": "c", "backfill": "a"}), "backfill"),
            ("run", json!({"pipeline": "c", "pages": 2}), "pages"),
            ("run", json!({"source": "a"}), "source"),
            (
                "run",
                json!({"pipeline": "c", "sample": true, "stream": ["a"]}),
                "stream",
            ),
            (
                "run",
                json!({"pipeline": "c", "sample": true, "plan": true}),
                "plan",
            ),
            (
                "run",
                json!({"pipeline": "c", "sample": true, "stage": "t"}),
                "stage",
            ),
            (
                "run",
                json!({"pipeline": "c", "sample": true, "step": "extract"}),
                "step",
            ),
            (
                "run",
                json!({"pipeline": "c", "sample": true, "max_runs": 1}),
                "max_runs",
            ),
            (
                "run",
                json!({"pipeline": "c", "sample": true, "idempotency_key": "k"}),
                "idempotency_key",
            ),
            (
                "run",
                json!({"source": "a", "sample": true, "with_enrich": true}),
                "with_enrich",
            ),
            (
                "run",
                json!({"pipeline": "c", "source": "a", "sample": true}),
                "pipeline",
            ),
            ("query", json!({"source": "a", "sql": "SELECT 1"}), "source"),
            ("export", json!({"source": "a", "sample": false}), "source"),
            (
                "export",
                json!({"source": "a", "sample": true, "stage": "t"}),
                "stage",
            ),
            (
                "sample",
                json!({"pipeline": "c", "source_value": ["a=b"]}),
                "source_value",
            ),
            ("sample", json!({"source": "a", "all": true}), "source"),
            ("sample", json!({"source": "a", "stage": "t"}), "source"),
            (
                "sample",
                json!({"pipeline": "c", "stage": "t", "pages": 2}),
                "pages",
            ),
            (
                "sample",
                json!({"pipeline": "c", "stage": "t", "all": true}),
                "all",
            ),
            (
                "detect_schema",
                json!({"pipeline": "c", "source_secret": ["t=env:T"]}),
                "source_secret",
            ),
            (
                "run",
                json!({"pipeline": "c", "with_enrich": true, "confirm": "c:enrich"}),
                "max_runs",
            ),
            (
                "run",
                json!({"pipeline": "c", "step": "enrich", "confirm": "c:enrich"}),
                "max_runs",
            ),
            ("reset_state", json!({"pipeline": "c"}), "stream"),
            (
                "reset_state",
                json!({"pipeline": "c", "stream": "s", "start_over": true}),
                "stream",
            ),
        ] {
            assert_eq!(
                check(name, alone),
                Err(format!("/arguments/{path}")),
                "{name}"
            );
        }
        for (name, given) in [
            (
                "create_source",
                json!({"name": "a", "url": "https://a.test", "write": true, "force": true}),
            ),
            (
                "sample",
                json!({"pipeline": "c", "all": true, "state": "s"}),
            ),
            (
                "sample",
                json!({"source": "a", "source_value": ["a=b"], "stream": "s", "pages": 2}),
            ),
            (
                "run",
                json!({"pipeline": "c", "sample": true, "pages": 2, "with_enrich": true,
                       "confirm": "c:enrich"}),
            ),
            (
                "run",
                json!({"source": "a", "sample": true, "stream": ["a", "b"]}),
            ),
            (
                "query",
                json!({"source": "a", "sample": true, "sql": "SELECT 1"}),
            ),
            (
                "sample",
                json!({"pipeline": "c", "stage": "t", "input": "i"}),
            ),
            (
                "run",
                json!({"pipeline": "c", "with_enrich": true, "plan": true}),
            ),
            (
                "run",
                json!({"pipeline": "c", "with_enrich": true, "max_runs": 1}),
            ),
            (
                "run",
                json!({"pipeline": "c", "step": "enrich", "plan": true}),
            ),
            (
                "run",
                json!({"pipeline": "c", "step": "enrich", "max_runs": 1}),
            ),
            ("reset_state", json!({"pipeline": "c", "stream": "s"})),
            ("reset_state", json!({"pipeline": "c", "start_over": true})),
            // A client that fills in every default says `false` where nothing was asked.
            (
                "create_source",
                json!({
                    "name": "a", "url": "https://a.test", "stream": ["s"], "write": true,
                    "force": false, "from_registry": false, "plan": false,
                }),
            ),
            (
                "create_source",
                json!({"name": "a", "from_registry": true, "force": false}),
            ),
            (
                "sample",
                json!({"pipeline": "c", "stage": "t", "all": false}),
            ),
        ] {
            assert_eq!(check(name, given), Ok(()), "{name}");
        }
    }

    /// One verb has one tool, so the class is that of the call: the form that writes nothing
    /// reads, and only `with_enrich` and the enrich step spend.
    #[test]
    fn the_class_of_a_verb_follows_its_arguments() {
        let effect = |name: &str, value: Value| {
            let tool = TOOLS.iter().find(|tool| tool.name == name).unwrap();
            tool.class_for(value.as_object().unwrap()).effect()
        };
        for (name, arguments, expected) in [
            ("run", json!({}), "writes_destination"),
            ("run", json!({"with_enrich": true}), "spends"),
            ("run", json!({"sample": true}), "writes_sample"),
            ("run", json!({"sample": false}), "writes_destination"),
            (
                "run",
                json!({"sample": true, "with_enrich": true}),
                "spends",
            ),
            ("query", json!({"sample": true}), "none"),
            ("export", json!({"sample": true}), "none"),
            ("sample", json!({"source": "a"}), "none"),
            ("run", json!({"with_enrich": true, "plan": true}), "none"),
            ("run", json!({"step": "enrich"}), "spends"),
            ("run", json!({"step": "enrich", "plan": true}), "none"),
            ("run", json!({"step": "extract"}), "writes_destination"),
            ("run", json!({"step": "transform"}), "writes_destination"),
            ("run", json!({"plan": "true"}), "writes_destination"),
            ("repair", json!({"dedup": "skip_existing"}), "repair"),
            ("repair", json!({}), "repair_replace"),
            ("repair", json!({"plan": true}), "none"),
            ("repair", json!({"abandon": "r"}), "repair_abandon"),
            ("repair", json!({"abandon": "r", "plan": true}), "none"),
            ("ops_expire_snapshots", json!({"plan": true}), "none"),
            ("ops_clean", json!({}), "none"),
            ("ops_clean", json!({"cache": true}), "writes_destination"),
            ("ops_repartition", json!({"out": "p.json"}), "writes_files"),
            (
                "ops_repartition",
                json!({"from_plan": "p.json"}),
                "repartition_apply",
            ),
            ("reset_state", json!({}), "state_reset"),
            ("reset_state", json!({"start_over": false}), "state_reset"),
            ("reset_state", json!({"start_over": true}), "start_over"),
            (
                "reset_state",
                json!({"start_over": true, "plan": true}),
                "none",
            ),
            ("reset_state", json!({"plan": true}), "none"),
            ("create_source", json!({}), "none"),
            ("create_source", json!({"write": true}), "writes_files"),
            ("create_source", json!({"write": false}), "none"),
            (
                "create_source",
                json!({"write": true, "plan": true}),
                "none",
            ),
            ("detect_pagination", json!({}), "none"),
            ("detect_pagination", json!({"write": true}), "writes_files"),
            (
                "detect_pagination",
                json!({"write": true, "plan": true}),
                "none",
            ),
            ("detect_schema", json!({"write": false}), "none"),
            ("detect_schema", json!({"write": true}), "writes_files"),
            (
                "create_source",
                json!({"from_registry": true}),
                "writes_files",
            ),
            (
                "create_source",
                json!({"from_registry": true, "plan": true}),
                "none",
            ),
            (
                "create_source",
                json!({"from": "official:pokeapi"}),
                "writes_files",
            ),
            (
                "create_source",
                json!({"from": "official:pokeapi", "plan": true}),
                "none",
            ),
            ("create_pipeline", json!({}), "writes_files"),
            ("create_pipeline", json!({"plan": true}), "none"),
            ("check", json!({}), "none"),
            ("check", json!({"notify": false}), "none"),
            ("check", json!({"notify": true}), "sends_notice"),
        ] {
            assert_eq!(
                effect(name, arguments.clone()),
                expected,
                "{name} {arguments}"
            );
        }
    }

    #[test]
    fn show_state_takes_a_pipeline_only_and_reads() {
        let tool = TOOLS.iter().find(|tool| tool.name == "show_state").unwrap();
        assert!(!tool.class.has_effect());
        let schema = input_schema(tool, true);
        assert_eq!(schema["required"], json!(["pipeline"]));
        assert_eq!(schema["properties"].as_object().unwrap().len(), 1);
        for rejected in [
            json!({}),
            json!({"pipeline": "c.yaml", "redact_cursors": false}),
        ] {
            let err = Arguments::checked(tool, rejected.as_object().unwrap())
                .err()
                .unwrap();
            assert_eq!(err.code, ARGUMENT_INVALID, "{rejected}");
        }
    }

    #[test]
    fn create_stage_writes_files_and_gives_a_repeated_option_once_for_each_item() {
        let tool = TOOLS
            .iter()
            .find(|tool| tool.name == "create_stage")
            .unwrap();
        assert_eq!(tool.class.effect(), "writes_files");
        assert!(tool.class.has_effect() && !tool.network);
        // With `plan` the call writes nothing, so it needs no permission to.
        let planned = json!({"plan": true});
        let planned = planned.as_object().unwrap();
        assert!(!tool.class_for(planned).has_effect());
        assert!(tool.class_for(&Map::new()).has_effect());
        let mut argv = Vec::new();
        Arguments(planned).flag("plan", "--plan", &mut argv);
        assert_eq!(argv, ["--plan"]);
        let schema = input_schema(tool, true);
        assert_eq!(schema["required"], json!(["pipeline", "kind"]));
        assert_eq!(schema["properties"]["transform_input"]["type"], "array");
        // Every option of the command but `--select` is an argument of the same name, beside
        // the stage's `name`.
        for name in STAGE_OPTIONS {
            assert!(schema["properties"].get(*name).is_some(), "{name}");
        }
        assert_eq!(
            schema["properties"].as_object().unwrap().len(),
            STAGE_OPTIONS.len() + 2
        );
        let given = json!({
            "pipeline": "c.yaml",
            "kind": "transform",
            "transform_input": ["items", "other:orders=other_orders"],
        });
        let arguments = Arguments::checked(tool, given.as_object().unwrap())
            .ok()
            .unwrap();
        let mut argv = Vec::new();
        arguments.flag("transform_input", "--stream", &mut argv);
        assert_eq!(
            argv,
            ["--stream=items", "--stream=other:orders=other_orders"]
        );
        for wrong in [json!("items"), json!([]), json!([""]), json!([1])] {
            let given =
                json!({"pipeline": "c.yaml", "kind": "transform", "transform_input": wrong});
            assert!(
                Arguments::checked(tool, given.as_object().unwrap()).is_err(),
                "{wrong}"
            );
        }
    }

    #[test]
    fn a_taxonomy_approval_needs_no_out_and_is_still_confirmed() {
        let tool = TOOLS
            .iter()
            .find(|tool| tool.name == "enrich_approve_taxonomy")
            .unwrap();
        let required = input_schema(tool, true)["required"].clone();
        let required = required.as_array().unwrap();
        assert!(!required.contains(&json!("out")), "{required:?}");
        assert!(required.contains(&json!("confirm")), "{required:?}");
        assert!(matches!(
            tool.class_for(&Map::new()),
            Class::Deletes {
                effect: "taxonomy_approve",
                scope: None
            }
        ));
        let named = json!({"out": "topics.yaml"});
        assert!(matches!(
            tool.class_for(named.as_object().unwrap()),
            Class::Deletes {
                effect: "taxonomy_approve",
                scope: Some("out")
            }
        ));
    }

    /// Whatever makes a call delete or reset, the tool takes `confirm`, and only the exact text
    /// passes.
    #[test]
    fn every_call_that_deletes_needs_the_typed_confirmation() {
        let dir = std::env::temp_dir().join(format!("clyote-mcp-confirm-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let pipeline = dir.join("pipeline.yaml");
        std::fs::write(&pipeline, "id: orders\n").unwrap();
        let mut seen = 0;
        for tool in TOOLS {
            let flags = tool
                .properties
                .iter()
                .filter(|property| matches!(property.kind, Kind::Boolean))
                .map(|property| Some(property.name));
            for flag in std::iter::once(None).chain(flags) {
                let mut arguments = Map::new();
                if let Some(flag) = flag {
                    arguments.insert(flag.to_owned(), json!(true));
                }
                let Class::Deletes { effect, scope } = tool.class_for(&arguments) else {
                    continue;
                };
                seen += 1;
                assert!(
                    tool.properties
                        .iter()
                        .any(|property| property.name == "confirm"),
                    "{}",
                    tool.name
                );
                let mut expected = format!("orders:{effect}");
                if let Some(scope) = scope {
                    arguments.insert(scope.to_owned(), json!("items"));
                    expected.push_str(":items");
                }
                let wrong = [
                    None,
                    Some(json!(true)),
                    Some(json!("orders")),
                    Some(json!(format!("other:{effect}"))),
                    Some(json!(format!("{expected} "))),
                ];
                for wrong in wrong {
                    let mut given = arguments.clone();
                    if let Some(wrong) = wrong {
                        given.insert("confirm".to_owned(), wrong);
                    }
                    let refusal =
                        crate::guard::confirmed(&pipeline, &Arguments(&given), effect, scope)
                            .unwrap_err();
                    assert_eq!(
                        refusal.code,
                        crate::guard::CONFIRM_REQUIRED,
                        "{}",
                        tool.name
                    );
                }
                arguments.insert("confirm".to_owned(), json!(expected));
                assert!(
                    crate::guard::confirmed(&pipeline, &Arguments(&arguments), effect, scope)
                        .is_ok(),
                    "{}",
                    tool.name
                );
            }
        }
        assert!(seen > 3, "{seen}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Every tool that can delete or rewrite, with every set of its switches. Without the typed
    /// confirmation a form that does either starts no command, and no other form says `--yes`.
    /// With it, the command of each of them is reached, so the walk is known to get that far.
    #[cfg(unix)]
    #[test]
    fn a_call_without_the_typed_confirmation_never_says_yes() {
        let dir = std::env::temp_dir().join(format!("clyote-mcp-consent-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let dir = dir.canonicalize().unwrap();
        std::fs::write(
            dir.join("pipeline.yaml"),
            "api_version: clyote/v1\nkind: pipeline\nid: orders\ndestination:\n  manifest: local\n  config:\n    path: data\n",
        )
        .unwrap();
        std::fs::write(dir.join("input.json"), "{}").unwrap();
        // `/bin/sh` stands for every executable: it runs the file that the first word of a command
        // names in the working directory, which records the words it got.
        let log = dir.join("words.log");
        for word in [
            "approve",
            "audit",
            "cache",
            "clean",
            "copy",
            "detect",
            "expire",
            "gc",
            "index",
            "list",
            "propose",
            "publish",
            "repair",
            "repartition",
            "reset",
            "run",
        ] {
            let script = format!("echo \"$0 $*\" >> '{}'\n", log.display());
            std::fs::write(dir.join(word), script).unwrap();
        }
        let shell = || crate::companion::beside("/bin/sh");
        let mut companions = Executables::default();
        for companion in Companion::ALL {
            companions.set(companion, shell());
        }
        let server = Server {
            workdir: Workdir::open(&dir).unwrap(),
            allow_effects: true,
            clyote: shell(),
            companions,
            feature_commands: FEATURE_COMMANDS.iter().map(|entry| entry.0).collect(),
            environment: Vec::new(),
            mask: Mask::new(&[]),
            running: Default::default(),
            policy: crate::guard::Policy::new(Vec::new(), Vec::new(), usize::MAX),
            audit: None,
        };
        // The words of the command a call starts, empty when it starts none.
        let started = |tool: &Tool, arguments: &Map<String, Value>| {
            let _ = std::fs::remove_file(&log);
            let (_, label) = dispatch(&server, tool.name, arguments, &json!(1));
            let words = std::fs::read_to_string(&log).unwrap_or_default();
            (words, label)
        };
        // The forms a verb takes beside its required arguments and its switches.
        let more = |tool: &Tool| -> Vec<Value> {
            match tool.name {
                "repair" => vec![
                    json!({}),
                    json!({"dedup": "skip_existing"}),
                    json!({"abandon": "r1"}),
                ],
                "ops_repartition" => vec![
                    json!({"out": "out.json"}),
                    json!({"from_plan": "input.json"}),
                ],
                _ => vec![json!({})],
            }
        };
        let mut walked = 0;
        for tool in TOOLS {
            let switches: Vec<&str> = tool
                .properties
                .iter()
                .filter(|property| matches!(property.kind, Kind::Boolean))
                .map(|property| property.name)
                .collect();
            let forms: Vec<Map<String, Value>> = more(tool)
                .iter()
                .flat_map(|extra| (0..1u32 << switches.len()).map(move |set| (extra, set)))
                .map(|(extra, set)| {
                    let mut form = extra.as_object().cloned().unwrap_or_default();
                    for property in tool.properties {
                        // A plan file says its own streams, so `--stream` is not given with it.
                        let stream = property.name == "stream" && !form.contains_key("from_plan");
                        if !property.required && !stream {
                            continue;
                        }
                        let value = match property.kind {
                            Kind::Pipeline(_) => json!("pipeline.yaml"),
                            Kind::Path => json!("input.json"),
                            Kind::OutputPath => json!("out.json"),
                            Kind::Text => json!("items"),
                            Kind::Integer { min, .. } => json!(min),
                            Kind::Choice(choices) => json!(choices[0]),
                            _ => continue,
                        };
                        form.insert(property.name.to_owned(), value);
                    }
                    for (bit, switch) in switches.iter().enumerate() {
                        if set & (1 << bit) != 0 {
                            form.insert((*switch).to_owned(), json!(true));
                        }
                    }
                    form
                })
                .collect();
            if !forms
                .iter()
                .any(|form| tool.class_for(form).is_destructive())
            {
                continue;
            }
            walked += 1;
            let mut reached = false;
            for form in &forms {
                let class = tool.class_for(form);
                for confirm in [None, Some(json!(true)), Some(json!("orders"))] {
                    let mut given = form.clone();
                    if let Some(confirm) = confirm {
                        given.insert("confirm".to_owned(), confirm);
                    }
                    let (words, _) = started(tool, &given);
                    let said: Vec<&str> = words.split_whitespace().collect();
                    assert!(
                        !said.contains(&"--yes") && !said.contains(&"--delete"),
                        "{} {given:?}: {words}",
                        tool.name
                    );
                    if class.is_destructive() {
                        assert!(words.is_empty(), "{} {given:?}: {words}", tool.name);
                    }
                    // A command that removes unless told otherwise is told to only look.
                    let asks = ["reset", "clean", "expire"];
                    if said
                        .first()
                        .is_some_and(|script| asks.iter().any(|word| script.ends_with(word)))
                    {
                        assert!(said.contains(&"--plan"), "{} {given:?}: {words}", tool.name);
                    }
                }
                if let Class::Deletes { effect, scope } = class {
                    let mut given = form.clone();
                    let mut confirm = format!("orders:{effect}");
                    if let Some(scope) = scope {
                        confirm.push(':');
                        confirm.push_str(given[scope].as_str().unwrap());
                    }
                    given.insert("confirm".to_owned(), json!(confirm));
                    let (words, label) = started(tool, &given);
                    reached |= !words.is_empty();
                    assert!(
                        !words.is_empty() || label != NOT_REFUSED,
                        "{} {given:?} started nothing and said nothing",
                        tool.name
                    );
                }
            }
            assert!(
                reached,
                "{}: no confirmed form started its command",
                tool.name
            );
        }
        assert!(walked >= 8, "{walked}");

        // What spends: without the typed confirmation, the command is told to only plan.
        let run = TOOLS.iter().find(|tool| tool.name == "run").unwrap();
        // `with_enrich` and `step: enrich` ask the same thing, so both are confirmed alike.
        for spending in [
            json!({"pipeline": "pipeline.yaml", "with_enrich": true}),
            json!({"pipeline": "pipeline.yaml", "step": "enrich"}),
        ] {
            for confirm in [None, Some("orders"), Some("orders:enrich ")] {
                let mut given = spending.clone();
                if let Some(confirm) = confirm {
                    given["confirm"] = json!(confirm);
                    given["max_runs"] = json!(1);
                }
                let (words, _) = started(run, given.as_object().unwrap());
                let said: Vec<&str> = words.split_whitespace().collect();
                assert!(said.contains(&"--with-enrich"), "{given}: {words}");
                assert!(said.contains(&"--plan"), "{given}: {words}");
                assert!(!said.contains(&"--yes"), "{given}: {words}");
                assert!(!words.contains("--max-runs"), "{given}: {words}");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A manifest file that shares its id with the manifest of a project never gets the secrets of
    /// that project's Pipeline through this server: named alone, it gets the values of the call.
    #[cfg(unix)]
    #[test]
    fn a_manifest_named_alone_takes_the_secrets_of_no_pipeline() {
        let dir = std::env::temp_dir().join(format!("clyote-mcp-manifest-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("outside")).unwrap();
        std::fs::create_dir_all(dir.join("work/pipelines/shop")).unwrap();
        std::fs::create_dir_all(dir.join("work/manifests/shop")).unwrap();
        std::fs::create_dir_all(dir.join("work/downloads")).unwrap();
        let dir = dir.canonicalize().unwrap();
        let work = dir.join("work");
        let manifest = "api_version: clyote/v1\nkind: manifest\nid: shop\nversion: 1.0.0\n";
        std::fs::write(work.join("manifests/shop/manifest.yaml"), manifest).unwrap();
        std::fs::write(work.join("downloads/shop.yaml"), manifest).unwrap();
        std::fs::write(dir.join("outside/shop.yaml"), manifest).unwrap();
        std::fs::write(
            work.join("pipelines/shop/pipeline.yaml"),
            "api_version: clyote/v1\nkind: pipeline\nid: shop\nsource:\n  manifest: shop\n  secrets:\n    token: env:SHOP_TOKEN\n",
        )
        .unwrap();
        let log = dir.join("words.log");
        let script = format!("echo \"$0 $*\" >> '{}'\n", log.display());
        std::fs::write(work.join("detect"), script).unwrap();
        let mut server = Server {
            workdir: Workdir::open(&work).unwrap(),
            allow_effects: false,
            clyote: crate::companion::beside("/bin/sh"),
            companions: Executables::default(),
            feature_commands: Default::default(),
            environment: Vec::new(),
            mask: Mask::new(&[]),
            running: Default::default(),
            policy: crate::guard::Policy::open(),
            audit: None,
        };
        let started = |server: &Server, arguments: Value| {
            let _ = std::fs::remove_file(&log);
            let arguments = arguments.as_object().unwrap().clone();
            let (_, label) = dispatch(server, "detect_pagination", &arguments, &json!(1));
            (std::fs::read_to_string(&log).unwrap_or_default(), label)
        };
        for (named, file) in [
            ("downloads/shop.yaml", "downloads/shop.yaml"),
            ("shop", "manifests/shop/manifest.yaml"),
        ] {
            let (words, _) = started(&server, json!({"manifest": named}));
            let file = work.join(file);
            assert!(
                words.contains(&format!("--dir={}", file.display())),
                "{words}"
            );
            assert!(
                words
                    .trim_end()
                    .ends_with(&format!("-- {}", file.display())),
                "{words}"
            );
            assert!(
                !words.contains("--pipeline") && !words.contains("SHOP_TOKEN"),
                "{words}"
            );
        }
        let (words, label) = started(&server, json!({"manifest": "../outside/shop.yaml"}));
        assert!(words.is_empty(), "{words}");
        assert_eq!(label, crate::confine::PATH_OUTSIDE);
        // A server that allows its listed Pipelines alone reads no manifest beside them.
        server.policy = crate::guard::Policy::new(
            vec![work.join("pipelines/shop/pipeline.yaml")],
            Vec::new(),
            1,
        );
        let (words, label) = started(&server, json!({"manifest": "downloads/shop.yaml"}));
        assert!(words.is_empty(), "{words}");
        assert_eq!(label, crate::guard::NOT_ALLOWED);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn no_argument_of_run_spends_by_default() {
        let tool = TOOLS.iter().find(|tool| tool.name == "run").unwrap();
        let schema = input_schema(tool, true);
        assert_eq!(schema["required"], json!([]));
        assert_eq!(input_schema(tool, false)["required"], json!(["pipeline"]));
        for name in ["with_enrich", "max_runs"] {
            assert!(
                schema["properties"][name].get("default").is_none(),
                "{name}"
            );
        }
        assert!(tool.description.contains("only with `with_enrich`"));
    }

    #[test]
    fn enrich_reads_a_pipeline_and_refuses_one_it_cannot_read_or_that_changed_after_approval() {
        let dir = std::env::temp_dir().join(format!("clyote-mcp-budget-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let capped = dir.join("capped.yaml");
        std::fs::write(
            &capped,
            "kind: pipeline\nenrich:\n  capped:\n    budget:\n      max_tokens: 1000000\n",
        )
        .unwrap();
        let uncapped = dir.join("uncapped.yaml");
        std::fs::write(
            &uncapped,
            "kind: pipeline\nenrich:\n  uncapped:\n    model: {}\n",
        )
        .unwrap();
        let broken = dir.join("broken.yaml");
        std::fs::write(&broken, "kind: [\n").unwrap();
        let pin = clyote_core::digest::sha256_hex(std::fs::read(&capped).unwrap());
        assert!(check_enrich_pipeline(&capped, "/a", Some(&pin)).is_ok());
        assert!(check_enrich_pipeline(&capped, "/a", None).is_err());
        // `clyote enrich`, not this server, refuses a block with no token total.
        let uncapped_pin = clyote_core::digest::sha256_hex(std::fs::read(&uncapped).unwrap());
        assert!(check_enrich_pipeline(&uncapped, "/a", Some(&uncapped_pin)).is_ok());
        assert!(check_enrich_pipeline(&broken, "/a", Some(&pin)).is_err());

        let mut changed = std::fs::read_to_string(&capped).unwrap();
        changed.push_str("    model:\n      pricing: {input_text: 0, input_audio: 0, output: 0}\n");
        std::fs::write(&capped, changed).unwrap();
        assert!(check_enrich_pipeline(&capped, "/a", Some(&pin)).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_stage_that_is_not_there_is_said_whatever_the_source_is() {
        let dir = std::env::temp_dir().join(format!("clyote-mcp-nostage-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("manifests/m")).unwrap();
        std::fs::create_dir_all(dir.join("pipelines")).unwrap();
        std::fs::write(
            dir.join("manifests/m/manifest.yaml"),
            "api_version: clyote/v1\nkind: manifest\nid: m\n",
        )
        .unwrap();
        let pipeline = "kind: pipeline\nid: c\nsource:\n  manifest: m\ndestination:\n  manifest: local\n  config:\n    path: data\n";
        std::fs::write(dir.join("pipelines/bare.yaml"), pipeline).unwrap();
        std::fs::write(
            dir.join("pipelines/staged.yaml"),
            format!("{pipeline}transform:\n  counted: {{}}\n"),
        )
        .unwrap();
        let mut server = plain_server();
        server.workdir = Workdir::open(&dir).unwrap();
        server.allow_effects = true;
        for name in ["run", "sample", "status", "validate"] {
            for (file, said) in [
                ("pipelines/bare.yaml", "it holds no stage"),
                ("pipelines/staged.yaml", "Its stages: `counted`"),
            ] {
                let arguments = json!({"pipeline": file, "stage": "nothing"});
                let (called, label) =
                    dispatch(&server, name, arguments.as_object().unwrap(), &json!(1));
                let Called::Reply(reply) = called else {
                    panic!("a refusal is a reply")
                };
                assert_eq!(label, ARGUMENT_INVALID, "{name} {file}: {}", reply.body);
                let message = reply.body["diagnostics"][0]["message"].as_str().unwrap();
                assert!(message.contains(said), "{name} {file}: {message}");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn plain_server() -> Server {
        Server {
            workdir: Workdir::open(&std::env::temp_dir()).unwrap(),
            allow_effects: false,
            clyote: crate::companion::beside("/nonexistent/clyote"),
            companions: Executables::default(),
            feature_commands: Default::default(),
            environment: Vec::new(),
            mask: Mask::new(&[]),
            running: Arc::new(Running::default()),
            policy: Policy::open(),
            audit: None,
        }
    }

    #[test]
    fn a_refusal_label_is_a_listed_code_or_other() {
        for code in REFUSAL_CODES {
            assert_eq!(refusal_label(code), code);
            assert!(code.starts_with("CLY-"), "{code}");
        }
        let unique: std::collections::BTreeSet<_> = REFUSAL_CODES.iter().collect();
        assert_eq!(unique.len(), REFUSAL_CODES.len());
        // A code that is not listed, and a value a caller could shape, is one bounded label.
        assert_eq!(refusal_label("CLY-MCP-NEW-CODE"), REFUSED_OTHER);
        assert_eq!(refusal_label("/tmp/secret/path"), REFUSED_OTHER);
        assert_eq!(refusal_label(""), REFUSED_OTHER);
    }

    #[test]
    fn a_read_of_a_secret_is_refused_before_a_command_starts() {
        let root = std::env::temp_dir().join(format!("clyote-mcp-place-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("pipelines")).unwrap();
        std::fs::write(
            root.join("pipelines/orders.yaml"),
            "id: orders\ndestination:\n  manifest: postgres\n  config: {host: db.internal, database: shop, user: reader}\n  secrets: {password_secret: \"env:PGPASS\"}\n",
        )
        .unwrap();
        let mut server = plain_server();
        server.workdir = Workdir::open(&root).unwrap();
        server.environment = vec![(
            clyote_core::product::env::DOTENV_NAMES.into(),
            "PGPASS".into(),
        )];
        let pipeline = "pipelines/orders.yaml";
        let calls = [
            ("query", json!({"pipeline": pipeline})),
            ("export", json!({"pipeline": pipeline})),
            ("status", json!({"pipeline": pipeline})),
            ("list_runs", json!({"pipeline": pipeline})),
            ("show_state", json!({"pipeline": pipeline})),
            (
                "show_run",
                json!({"pipeline": pipeline, "run": "00000000-0000-0000-0000-000000000000"}),
            ),
        ];
        let label = |server: &Server, tool: &str, arguments: &Value| {
            let (_, label) = dispatch(server, tool, arguments.as_object().unwrap(), &json!(1));
            label
        };
        for (tool, arguments) in &calls {
            assert_eq!(
                label(&server, tool, arguments),
                crate::guard::NOT_ALLOWED,
                "{tool}"
            );
        }
        // With its place listed, the same call goes on to start a command, which is not there.
        server.policy.locations = vec!["db.internal/shop/public".to_owned()];
        for (tool, arguments) in &calls {
            assert_ne!(
                label(&server, tool, arguments),
                crate::guard::NOT_ALLOWED,
                "{tool}"
            );
        }
        std::fs::remove_dir_all(&root).unwrap();
    }

    /// The list of Pipelines is judged first: one that is not on it is answered the same whatever
    /// it holds, by its name, by its file and as NAME.PART.
    #[test]
    fn a_pipeline_off_the_list_is_refused_before_it_is_read() {
        let root = std::env::temp_dir().join(format!("clyote-mcp-off-list-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        for (name, document) in [
            (
                "orders",
                "destination:\n  manifest: postgres\n  config: {host: db.internal, database: shop, user: reader}\n  secrets: {password_secret: \"env:PGPASS\"}\ntransform:\n  clean:\n    reads: [items]\n",
            ),
            ("tables", "destination:\n  manifest: iceberg\n"),
            (
                "listed",
                "destination:\n  manifest: local\n  config: {path: data}\n",
            ),
        ] {
            // A Pipeline is found by its name in a folder of that name.
            let folder = root.join(format!("pipelines/{name}"));
            std::fs::create_dir_all(&folder).unwrap();
            let file = folder.join("pipeline.yaml");
            std::fs::write(file, format!("id: {name}\n{document}")).unwrap();
        }
        let mut server = plain_server();
        server.workdir = Workdir::open(&root).unwrap();
        let listed = |server: &Server, name: &str| {
            let file = format!("pipelines/{name}/pipeline.yaml");
            vec![server.workdir.root().join(file)]
        };
        server.policy.pipelines = listed(&server, "listed");
        let said = |server: &Server, tool: &str, pipeline: &str| {
            let mut arguments = json!({"pipeline": pipeline});
            if tool == "show_run" {
                arguments["run"] = json!("00000000-0000-0000-0000-000000000000");
            }
            let request = Ok((tool, arguments.as_object().unwrap()));
            let Called::Reply(reply) = call(server, request, &json!(1)) else {
                panic!("{tool} answers")
            };
            reply.body["diagnostics"][0]["message"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        };
        let off = "This Pipeline is not on a list this server was started with.";
        for tool in [
            "query",
            "export",
            "status",
            "list_runs",
            "show_state",
            "show_run",
        ] {
            for pipeline in ["pipelines/orders/pipeline.yaml", "orders", "tables"] {
                assert_eq!(said(&server, tool, pipeline), off, "{tool} {pipeline}");
            }
        }
        for tool in ["export", "status"] {
            assert_eq!(said(&server, tool, "orders.clean"), off, "{tool}");
        }
        // The same for a Pipeline that a serve project or `keep` names.
        std::fs::write(
            root.join("serve.yaml"),
            "pipelines:\n  - pipeline: pipelines/orders/pipeline.yaml\n",
        )
        .unwrap();
        let messages = [
            ("validate", json!({"serve_project": "serve.yaml"})),
            (
                "ops_clean",
                json!({"pipeline": "listed", "cache": true, "keep": ["orders"]}),
            ),
        ]
        .map(|(name, arguments)| {
            let tool = TOOLS.iter().find(|entry| entry.name == name).unwrap();
            let arguments = arguments.as_object().unwrap();
            let checked = Arguments::checked(tool, arguments).unwrap();
            let class = tool.class_for(arguments);
            let Err(refusal) = crate::guard::admit(&server, tool, &checked, class) else {
                panic!("{name} is refused")
            };
            (name, refusal.message)
        });
        assert_eq!(
            messages,
            [("validate", off.to_owned()), ("ops_clean", off.to_owned())]
        );
        // On the list, NAME.PART reaches the rule of a read with a secret as the two arguments.
        server.policy.pipelines = listed(&server, "orders");
        let message = said(&server, "export", "orders.clean");
        assert!(
            message.contains("--allow-destination-location db.internal/shop/public"),
            "{message}"
        );
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_dispatched_call_reports_its_refusal_label() {
        let server = plain_server();
        let arguments = Map::new();
        let id = json!(1);
        // No tool has the name: not a refusal reply, and its own label.
        let (called, label) = dispatch(&server, "no_such_tool", &arguments, &id);
        assert!(matches!(called, Called::Unknown));
        assert_eq!(label, UNKNOWN_TOOL);
        // A tool with an effect on a server without `--allow-effects`.
        let (called, label) = dispatch(&server, "run", &arguments, &id);
        let Called::Reply(reply) = called else {
            panic!("a refusal is a reply")
        };
        assert!(reply.is_error);
        assert_eq!(label, EFFECTS_DISABLED);
        // A tool with no effect and no value for its required `code`: the argument refusal.
        let (called, label) = dispatch(&server, "explain", &arguments, &id);
        let Called::Reply(reply) = called else {
            panic!("a refusal is a reply")
        };
        assert!(reply.is_error);
        assert_eq!(label, ARGUMENT_INVALID);
    }

    #[test]
    fn the_reset_state_text_names_every_destination_type_its_guard_admits() {
        // The guard of `reset_state` is `Use::Destination`: it takes no type out, so a `local`
        // store is admitted, and the text says so beside `gcs` and `bigquery`.
        let tool = TOOLS
            .iter()
            .find(|tool| tool.name == "reset_state")
            .expect("the tool is in the catalog");
        for name in ["`gcs`", "`local`", "`bigquery`"] {
            assert!(tool.description.contains(name), "{name}");
        }
    }

    #[test]
    fn a_malformed_request_is_a_failed_call_that_runs_nothing() {
        let server = plain_server();
        let id = json!(1);
        let called = call(&server, Err("`name` is required."), &id);
        assert!(matches!(called, Called::Invalid("`name` is required.")));
        let called = call(&server, Err("`arguments` is an object."), &id);
        assert!(matches!(
            called,
            Called::Invalid("`arguments` is an object.")
        ));
        // A well-formed request is dispatched as before.
        let arguments = Map::new();
        let called = call(&server, Ok(("no_such_tool", &arguments)), &id);
        assert!(matches!(called, Called::Unknown));
    }

    #[test]
    fn a_refusal_carries_its_code_to_the_label_not_its_message() {
        let (called, label) = refuse(Refusal::new(
            guard::NOT_ALLOWED,
            "/etc/passwd",
            "The path /etc/passwd is not allowed.",
        ));
        assert_eq!(label, guard::NOT_ALLOWED);
        let Called::Reply(reply) = called else {
            panic!("a refusal is a reply")
        };
        assert_eq!(reply.body["diagnostics"][0]["code"], guard::NOT_ALLOWED);
        let (_, other) = refuse(Refusal::new("CLY-MCP-NEW-CODE", "", "x"));
        assert_eq!(other, REFUSED_OTHER);
    }

    /// A tool that some argument gives an effect is one the listing does not call read-only.
    #[test]
    fn a_tool_that_can_have_an_effect_is_not_listed_as_read_only() {
        for tool in TOOLS {
            let all: Map<String, Value> = (tool.properties.iter())
                .filter(|property| {
                    matches!(property.kind, Kind::Boolean) && property.name != "plan"
                })
                .map(|property| (property.name.to_owned(), json!(true)))
                .collect();
            assert!(
                !tool.class_for(&all).has_effect()
                    || tool.class.has_effect()
                    || tool.takes_write()
                    || tool.has_effect_argument(),
                "{}",
                tool.name
            );
        }
    }
}
