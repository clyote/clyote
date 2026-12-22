//! The catalog: the table of tools, one per mirrored command, with the argument descriptions and
//! the small helpers the table shares.
use std::ffi::OsString;
use std::path::Path;

use super::*;
use clyote_core::authoring::{MAX_DOCUMENTATION, MAX_STREAMS};

const PIPELINE: &str = "Path of the Pipeline document (`kind: pipeline`), inside the working directory. The Source, Destination and manifest it links must be inside it too.";
const CLYOTE_ENRICH_PIPELINE: &str = "Path of the Pipeline document (`kind: pipeline`) with an `enrich` block, inside the working directory. Its model endpoint must be Google's Vertex origin, and it has no `audio` block. An operator must approve its pricing and budget by passing its SHA-256 digest in CLYOTE_ENRICH_MCP_PIPELINE_SHA256. The Source, Destination and manifest it links must be inside it too.";
/// What `confirm` is, for every tool that deletes or resets.
const CONFIRM: &str = "Confirms the call: the id of the Pipeline, the effect and the stream, joined by `:`, such as `orders:state_reset:items`. A boolean, or any other text, is refused.";
/// What `ops_migrate` says of itself.
const MIGRATE_ABOUT: &str = "Move the data of a Pipeline's destination to the current output contract version, in place, one version at a time (`clyote ops migrate`). This rewrites committed data. `confirm` is required, as `<pipeline id>:migrate`, unless `dry_run` is true: a dry run reports what would be rewritten or renamed, and writes, renames and deletes nothing. The server stops a call after 900 seconds; the command finishes a migration that stopped halfway when it runs again.";
/// What `confirm` is for `ops_migrate`, which names no stream and needs none for a dry run.
const MIGRATE_CONFIRM: &str = "Confirms the call: the id of the Pipeline and the effect, joined by `:`, as in `orders:migrate`. Required unless `dry_run` is true. A boolean, or any other text, is refused.";

// Small commands use the same path handling and argument encoding as the hand-written wrappers.
macro_rules! command_tool {
    ($name:literal, $description:literal, $class:expr, $network:expr, $companion:expr,
        [$($word:literal),+], [$($property:expr),* $(,)?], [$($positional:literal),* $(,)?],
        [$($fixed:literal),* $(,)?]) => {
        Tool {
            name: $name,
            title: $description,
            description: $description,
            class: $class,
            network: $network,
            companion: $companion,
            one_of: &[],
            properties: &[$($property),*],
            call: |server, arguments, id, admitted| {
                let mut argv = words(&[$($word),+, $($fixed,)*]);
                let positional: &[&str] = &[$($positional),*];
                for property in &[$($property),*] as &[Property] {
                    let name = property.name;
                    if matches!(property.kind, Kind::Confirm) || positional.contains(&name) {
                        continue;
                    }
                    let flag = format!("--{}", name.replace('_', "-"));
                    if matches!(property.kind, Kind::Path | Kind::OutputPath | Kind::Bundle | Kind::ServeProject | Kind::Pipeline(_)) {
                        if !admitted.path(name).as_os_str().is_empty() {
                            argv.push(path_flag(&flag, admitted.path(name)));
                        }
                    } else {
                        arguments.flag(name, &flag, &mut argv);
                    }
                }
                if !positional.is_empty() {
                    argv.push("--".into());
                    argv.extend(positional.iter().filter_map(|name| arguments.text(name)).map(OsString::from));
                }
                let captured = match $companion {
                    Some(companion) => {
                        let pin = ($class == Class::Spends)
                            .then(|| approved_enrich(server, admitted.pipeline()))
                            .transpose()?;
                        companion_run(server, id, admitted, companion, argv, pin.as_deref())?
                    },
                    None => clyote(server, id, admitted, argv)?,
                };
                Ok(command_report(captured))
            },
        }
    };
}

const DIR: Property = optional(
    "dir",
    Kind::Bundle,
    "Bundle directory inside the working directory. Defaults to the working directory.",
);
const DESTINATION_PIPELINE: Property =
    required("pipeline", Kind::Pipeline(Use::Destination), PIPELINE);
const COMPANION_PIPELINE: Property = required("pipeline", Kind::Pipeline(Use::Companion), PIPELINE);
const STAGE: Property = optional("stage", Kind::Text, "Stage id.");
const STREAM: Property = optional("stream", Kind::Text, "Stream name.");
const TIMEOUT: Property = optional(
    "timeout_seconds",
    Kind::Integer { min: 1, max: 900 },
    "Deadline in seconds.",
);
const BACKFILL: Property = optional("backfill", Kind::Text, "Comma-separated analysis fields.");
const TYPED_CONFIRM: Property = required("confirm", Kind::Confirm, CONFIRM);

const OPTIONAL_CONFIRM: Property = optional("confirm", Kind::Confirm, CONFIRM);
const OPERATION: Property = optional("operation", Kind::Text, "Classification operation name.");

mod repair;
use repair::{REPAIR_ABANDON, REPAIR_LIST, REPAIR_PLAN, REPAIR_RUN};
pub(crate) use repair::{REPAIR_REPLACE, replaces_rows};

pub(super) fn path_flag(flag: &str, path: &Path) -> OsString {
    let mut value = OsString::from(flag);
    value.push("=");
    value.push(path);
    value
}

pub(crate) const TOOLS: &[Tool] = &[
    Tool {
        name: "validate",
        title: "Validate a pipeline",
        description: "Run `clyote validate --pipeline <path> --json`: check a Pipeline document with the Source, Destination and manifest it links, offline. A refusal lists diagnostics, each with a `code`, the `document` and the JSON Pointer `path` of the field at fault.",
        class: Class::Read,
        network: false,
        companion: None,
        one_of: &["pipeline", "serve_project"],
        properties: &[
            optional("pipeline", Kind::Pipeline(Use::Validate), PIPELINE),
            optional(
                "serve_project",
                Kind::ServeProject,
                "Serve project file inside the working directory.",
            ),
        ],
        call: validate,
    },
    Tool {
        name: "explain",
        title: "Explain a diagnostic code",
        description: "What `clyote explain <code>` prints: the summary of a registered diagnostic code and the action that resolves it.",
        class: Class::Read,
        network: false,
        companion: None,
        one_of: &[],
        properties: &[required(
            "code",
            Kind::Text,
            "A diagnostic code, such as CLY-SYNC-MODE-INVALID.",
        )],
        call: explain,
    },
    Tool {
        name: "discover",
        title: "List streams and schemas",
        description: "Run `clyote list streams --pipeline <path> --json`: the streams the source of a pipeline offers, each with its JSON Schema and sync modes. It may send requests to the source, under the network rules and the limits of the pipeline.",
        class: Class::Read,
        network: true,
        companion: None,
        one_of: &[],
        properties: &[required("pipeline", Kind::Pipeline(Use::Read), PIPELINE)],
        call: discover,
    },
    Tool {
        name: "sample",
        title: "Read a bounded sample",
        description: "Run `clyote sample --pipeline <path> --json`: read a few pages from the source and discard the records. Nothing is written to the destination and no state is saved. The result counts requests, pages and records, and how many records matched the declared schema.",
        class: Class::Read,
        network: true,
        companion: None,
        one_of: &[],
        properties: &[
            required("pipeline", Kind::Pipeline(Use::Read), PIPELINE),
            optional(
                "pages",
                Kind::Integer { min: 1, max: 10 },
                "Pages to read per stream. Default 1.",
            ),
        ],
        call: sample,
    },
    Tool {
        name: "check",
        title: "Run the check of a manifest",
        description: "Run `clyote check --pipeline <path> --json`: the check the manifest declares, with its records discarded. Nothing is written.",
        class: Class::Read,
        network: true,
        companion: None,
        one_of: &[],
        properties: &[required("pipeline", Kind::Pipeline(Use::Read), PIPELINE)],
        call: check,
    },
    Tool {
        name: "read",
        title: "Read records without writing",
        description: "Run `clyote sample --all --pipeline <path>`: read the selected streams and return their records and the state the read reached. Nothing is written to the destination and no state is saved. The read is whole: a stream larger than the limits of the pipeline is refused with CLY-RUN-BUDGET, and `sample` then gives a sample count.",
        class: Class::Read,
        network: true,
        companion: None,
        one_of: &[],
        properties: &[
            required("pipeline", Kind::Pipeline(Use::Read), PIPELINE),
            optional(
                "max_returned_records",
                Kind::Integer { min: 1, max: 1000 },
                "Records to return, from the first one read. Default 50. `records_read` counts all of them.",
            ),
        ],
        call: read,
    },
    Tool {
        name: "manifest_import",
        title: "Import a manifest",
        description: "Run `clyote create manifest --from-openapi <input> --report-json`: derive a draft manifest from an OpenAPI 3 document and return the manifest YAML with the report. No file is written: save the `manifest` text yourself.",
        class: Class::Read,
        network: false,
        companion: None,
        one_of: &[],
        properties: &[
            required(
                "from",
                Kind::Choice(&["openapi"]),
                "Format of the input (`--from`): `openapi`, an OpenAPI 3 document saved in the working directory.",
            ),
            required(
                "input",
                Kind::Path,
                "Path of the OpenAPI document, inside the working directory.",
            ),
            optional(
                "id",
                Kind::Text,
                "The `id` of the manifest written. Default: the name of the input file, or of its directory when the file is named `manifest`.",
            ),
        ],
        call: manifest_import,
    },
    Tool {
        name: "manifest_create",
        title: "Create a manifest",
        description: "Run `clyote create manifest --report-json`: write a minimal manifest from the base URL, the streams and the authentication, offline, and return the manifest YAML with the report. No file is written: save the `manifest` text yourself, then call `pipeline_create`. A credential becomes a `config_schema` entry marked secret, which `pipeline_create` takes as a reference; no credential value is accepted here. Nothing named in `documentation` is opened or fetched: it is recorded in the manifest `description`.",
        class: Class::Read,
        network: false,
        companion: None,
        one_of: &[],
        properties: &[
            required(
                "id",
                Kind::Text,
                "The `id` of the manifest: a lowercase letter, then lowercase letters, digits, hyphens or underscores, at most 64 characters.",
            ),
            required(
                "base_url",
                Kind::Text,
                "The base URL of the API, `https://` only, without user information, query or fragment.",
            ),
            required(
                "stream",
                Kind::Texts { max: MAX_STREAMS },
                "One entry for each stream, `NAME=PATH`: its name and its request path relative to the base URL, which may end in a query.",
            ),
            optional(
                "param",
                Kind::Texts { max: MAX_STREAMS },
                "Query parameters every stream sends, `KEY=VALUE`, as written. A credential is refused: use `auth`.",
            ),
            optional(
                "header",
                Kind::Texts { max: MAX_STREAMS },
                "Headers every request sends, `NAME=VALUE`, as written. A credential is refused: use `auth`.",
            ),
            optional(
                "records_path",
                Kind::Texts { max: MAX_STREAMS },
                "Where the records are inside a stream's response, `NAME=FIELD[.FIELD...]`. Without it the response is read as the records.",
            ),
            optional(
                "primary_key",
                Kind::Texts { max: MAX_STREAMS },
                "The primary key of a stream, `NAME=FIELD[,FIELD...]`; several fields make a composite key.",
            ),
            optional(
                "auth",
                Kind::Choice(&["none", "bearer", "api_key", "basic"]),
                "How the API authenticates a request. Default `none`.",
            ),
            optional(
                "auth_header",
                Kind::Text,
                "With `auth` `api_key`: the header that carries the key.",
            ),
            optional(
                "auth_param",
                Kind::Text,
                "With `auth` `api_key`: the query parameter that carries the key.",
            ),
            optional(
                "documentation",
                Kind::Texts {
                    max: MAX_DOCUMENTATION,
                },
                "Documentation the manifest is written from: an `https://` URL without user information, query or fragment, or a relative path. It is recorded in the `description` and never opened or fetched.",
            ),
        ],
        call: manifest_create,
    },
    Tool {
        name: "source_describe",
        title: "Describe a manifest",
        description: "Run `clyote show manifest <id> --json`: the streams of one manifest and every value its `config_schema` asks for, each with the `create pipeline` flag that gives it. The id is one `clyote list manifests` shows: a manifest this binary ships, or one under `manifests/` of the working directory. It reads files and sends no request.",
        class: Class::Read,
        network: false,
        companion: None,
        one_of: &[],
        properties: &[required("id", Kind::Text, "Manifest id."), DIR],
        call: source_describe,
    },
    Tool {
        name: "manifest_infer_schema",
        title: "Infer stream schemas",
        description: "Run `clyote infer schema --pipeline <path>`: read a bounded sample of the source the Pipeline names and return its manifest YAML with the inferred JSON Schema of each stream that declares none. No file is written.",
        class: Class::Read,
        network: true,
        companion: None,
        one_of: &[],
        properties: &[
            required("pipeline", Kind::Pipeline(Use::Read), PIPELINE),
            optional(
                "stream",
                Kind::Text,
                "Infer only this stream. Default: every selected stream.",
            ),
            optional(
                "max_pages",
                Kind::Integer { min: 1, max: 10 },
                "Pages to read per stream. Default 3.",
            ),
            optional(
                "max_records",
                Kind::Integer { min: 1, max: 5000 },
                "Records to sample in all. Default 500.",
            ),
        ],
        call: manifest_infer_schema,
    },
    Tool {
        name: "manifest_detect_pagination",
        title: "Detect pagination",
        description: "Run `clyote detect pagination --pipeline <path> --stream <name>`: probe one stream of the source the Pipeline names with at most three GET requests and return its manifest YAML with the pagination found. A stream that already declares pagination is refused. No file is written.",
        class: Class::Read,
        network: true,
        companion: None,
        one_of: &[],
        properties: &[
            required("pipeline", Kind::Pipeline(Use::Read), PIPELINE),
            required("stream", Kind::Text, "The stream to probe."),
            optional(
                "max_requests",
                Kind::Integer { min: 1, max: 3 },
                "GET requests allowed. Default 2.",
            ),
        ],
        call: manifest_detect_pagination,
    },
    Tool {
        name: "status",
        title: "Status of a run",
        description: "Run `clyote show run <run_id> --pipeline <path> --json`, or `clyote list runs` without `run_id`: the status of one run, or the newest runs of the Pipeline (`limit`, default 10, at most 100), each with its id, start, end, outcome, rows and exit code. It reads the commit pointer of the Pipeline's destination (`gcs`, `bigquery`, or `duckdb`) and writes nothing. Cloud credentials come from the environment the server was started with, never from an argument. This tool does not take a `local` directory destination; the result of `run` carries the status of that run.",
        class: Class::Read,
        network: true,
        companion: None,
        one_of: &[],
        properties: &[
            required("pipeline", Kind::Pipeline(Use::Status), PIPELINE),
            optional(
                "run_id",
                Kind::Text,
                "The id of one run, a UUID. Omit it to list the newest runs.",
            ),
            optional(
                "limit",
                Kind::Integer { min: 1, max: 100 },
                "How many of the newest runs to list when no run_id is given. Default 10.",
            ),
        ],
        call: status,
    },
    Tool {
        name: "state_show",
        title: "Committed state of a pipeline",
        description: "Run `clyote show state --pipeline <path> --redact-cursors --json`: the committed state of every stream of a Pipeline, read from the commit pointer of its destination (`gcs`, `bigquery`, or `duckdb`) and writing nothing: the last committed run, the output schema version and the cursor of each stream. Cursor values are never returned here: each cursor shows its kind, its sync mode and the manifest version only; run the command in a terminal for the values. Cloud credentials come from the environment the server was started with, never from an argument.",
        class: Class::Read,
        network: true,
        companion: None,
        one_of: &[],
        properties: &[required("pipeline", Kind::Pipeline(Use::Status), PIPELINE)],
        call: state_show,
    },
    Tool {
        name: "run",
        title: "Run a pipeline",
        description: "Run `clyote run --pipeline <path> --json`: read the selected streams and commit them to the destination, with the state. This writes. A destination `path` must be inside the working directory. `max_runs` (default 1) runs again while each run succeeds leaving windows for the next; the server stops a call after 900 seconds.",
        class: Class::Writes("writes_destination"),
        network: true,
        companion: None,
        one_of: &[],
        properties: &[
            required("pipeline", Kind::Pipeline(Use::Write), PIPELINE),
            optional(
                "max_runs",
                Kind::Integer { min: 1, max: 1000 },
                "Runs in all, up to 1000, while each succeeds leaving windows for the next. Default 1. A streaming source ignores it.",
            ),
            optional(
                "idempotency_key",
                Kind::Text,
                "Names this run: a run started again with the same key returns the outcome of the first.",
            ),
        ],
        call: run,
    },
    Tool {
        name: "state_reset",
        title: "Reset the state of one stream",
        description: "Run `clyote reset state --pipeline <path> --stream <stream> --yes`: clear the saved state of exactly one stream of a pipeline whose destination keeps its commit state in a store the command can open, such as `gcs`, `local` or `bigquery`; any other type is refused by the command. This deletes state, and the next incremental run of the stream reads from its start. `confirm` is required: the id of the Pipeline, `state_reset` and the stream, joined by `:`.",
        class: Class::Deletes {
            effect: "state_reset",
            scope: Some("stream"),
        },
        network: true,
        companion: None,
        one_of: &[],
        properties: &[
            required("pipeline", Kind::Pipeline(Use::Destination), PIPELINE),
            required(
                "stream",
                Kind::Text,
                "The stream to reset: its name, or `namespace/name`.",
            ),
            required("confirm", Kind::Confirm, CONFIRM),
        ],
        call: state_reset,
    },
    REPAIR_PLAN,
    REPAIR_RUN,
    REPAIR_LIST,
    REPAIR_ABANDON,
    Tool {
        name: "transform_run",
        title: "Run `clyote transform` on a pipeline",
        description: "Run `clyote transform run --json --quiet --pipeline <path>`: run the `transform` block of a Pipeline document. It reads the input, a `view` or `files` source, runs one SQL file per output and commits the outputs to a destination of type `gcs` or `local`. This writes. The limits of the Pipeline document apply: the command's limit and resource flags are not offered. `max_runs` defaults to 1. The tool is offered only when the server has `clyote transform`: built into its executable, or `clyote transform` beside it or named by `CLYOTE_TRANSFORM_BIN`.",
        class: Class::Writes("writes_destination"),
        network: true,
        companion: Some(Companion::Transform),
        one_of: &[],
        properties: &[
            required("pipeline", Kind::Pipeline(Use::Companion), PIPELINE),
            optional(
                "max_runs",
                Kind::Integer { min: 1, max: 1000 },
                "Runs in all, up to 1000, while each succeeds leaving windows for the next. Default 1.",
            ),
            optional(
                "idempotency_key",
                Kind::Text,
                "Names this run: a run started again with the same key returns the outcome of the first.",
            ),
            optional(
                "stage",
                Kind::Text,
                "The stage to run: its key under the tool's key of the Pipeline (`--stage`). Needed only when the Pipeline holds more than one stage of the tool.",
            ),
        ],
        call: transform_run,
    },
    Tool {
        name: "enrich_run",
        title: "Run `clyote enrich` on a pipeline",
        description: "Run `clyote enrich run --json --quiet --pipeline <path> --max-runs <n>`: run the `enrich` block of a Pipeline document. The rows of its input go to a model, and the model's answers are committed to a destination of type `gcs` or `local`. This calls a paid model service and writes. No argument has a default that spends: `max_runs` must be given, and the Pipeline document must set `enrich.budget.max_tokens` (`clyote enrich` refuses the run without it) and the installation's `CLYOTE_TOKEN_LIMIT`, when set in the server's environment, is passed on. Calls go only to Google's Vertex origin, and a pipeline with an `audio` block is refused. The tool is offered only when the server has `clyote enrich`: built into its executable, or `clyote enrich` beside it or named by `CLYOTE_ENRICH_BIN`.",
        class: Class::Spends,
        network: true,
        companion: Some(Companion::Enrich),
        one_of: &[],
        properties: &[
            required(
                "pipeline",
                Kind::Pipeline(Use::Companion),
                CLYOTE_ENRICH_PIPELINE,
            ),
            required(
                "max_runs",
                Kind::Integer { min: 1, max: 1000 },
                "Runs in all, up to 1000, while each succeeds leaving windows for the next. Required: the number of runs that may spend is given, never assumed.",
            ),
            optional(
                "idempotency_key",
                Kind::Text,
                "Names this run: a run started again with the same key returns the outcome of the first.",
            ),
            optional(
                "backfill",
                Kind::Text,
                "Analysis fields to backfill, comma-separated. The input is read from its start, and the model is asked only for the missing fields; rows that need nothing make no call.",
            ),
            optional(
                "stage",
                Kind::Text,
                "The stage to run: its key under the tool's key of the Pipeline (`--stage`). Needed only when the Pipeline holds more than one stage of the tool.",
            ),
        ],
        call: enrich_run,
    },
    command_tool!(
        "source_list",
        "List the manifests shipped with Clyote and those in the bundle.",
        Class::Read,
        false,
        None,
        ["list", "manifests"],
        [DIR],
        [],
        ["--json"]
    ),
    Tool {
        name: "source_pull",
        title: "Download one published version of an official manifest into the bundle's manifests folder, checked against the SHA-256 of the published index. A manifest already there is replaced only with `replace`; stored cursors are kept. It sends requests to the public repository of Clyote.",
        description: "Download one published version of an official manifest into the bundle's manifests folder, checked against the SHA-256 of the published index. A manifest already there is replaced only with `replace`; stored cursors are kept. It sends requests to the public repository of Clyote.",
        class: Class::Writes("writes_files"),
        network: true,
        companion: None,
        one_of: &[],
        properties: &[
            required(
                "id",
                Kind::Text,
                "Manifest id, optionally followed by @ and a version as x.y.z, for example `pokeapi@0.1.0`. Without a version: the newest one this clyote supports.",
            ),
            DIR,
            optional(
                "replace",
                Kind::Boolean,
                "Replace the manifest of the bundle when it differs from the one pulled.",
            ),
        ],
        call: source_pull,
    },
    command_tool!(
        "destination_list",
        "List destinations and their availability.",
        Class::Read,
        false,
        None,
        ["list", "destinations"],
        [],
        [],
        ["--json"]
    ),
    Tool {
        name: "destination_describe",
        title: "Describe the destination's formats, write modes and values.",
        description: "Describe the destination's formats, write modes and values.",
        class: Class::Read,
        network: false,
        companion: None,
        one_of: &[],
        properties: &[required("id", Kind::Text, "Destination id.")],
        call: destination_describe,
    },
    Tool {
        name: "destination_check",
        title: "Check write access to the destination of a pipeline.",
        description: "Check write access to the destination of a pipeline.",
        class: Class::Writes("writes_destination"),
        network: true,
        companion: None,
        one_of: &[],
        properties: &[DESTINATION_PIPELINE, TIMEOUT],
        call: destination_check,
    },
    command_tool!(
        "pipeline_list",
        "List the Pipelines of a bundle.",
        Class::Read,
        false,
        None,
        ["list", "pipelines"],
        [DIR],
        [],
        ["--json"]
    ),
    Tool {
        name: "pipeline_create",
        title: "Create a Pipeline",
        description: "Generate a Pipeline and its bundle files. Existing files are replaced only with force. Secrets are references.",
        class: Class::Writes("writes_files"),
        network: false,
        companion: None,
        one_of: &[],
        properties: &[
            required("pipeline", Kind::Text, "New Pipeline id."),
            required("source", Kind::Text, "Manifest id."),
            optional("destination", Kind::Text, "Destination id."),
            DIR,
            optional(
                "source_value",
                Kind::TextList { secrets: false },
                "Non-secret source NAME=VALUE entries.",
            ),
            optional(
                "source_secret",
                Kind::TextList { secrets: true },
                "Source NAME=REFERENCE entries.",
            ),
            optional(
                "destination_value",
                Kind::TextList { secrets: false },
                "Non-secret destination NAME=VALUE entries.",
            ),
            optional(
                "destination_secret",
                Kind::TextList { secrets: true },
                "Destination NAME=REFERENCE entries.",
            ),
            optional(
                "stream",
                Kind::TextList { secrets: false },
                "Streams to select. Defaults to all static streams.",
            ),
            optional(
                "mode",
                Kind::Choice(&["full_refresh", "incremental"]),
                "Default sync mode.",
            ),
            optional(
                "write_mode",
                Kind::Choice(&["append", "overwrite", "append_deduped", "overwrite_deduped"]),
                "Output write mode.",
            ),
            optional("force", Kind::Boolean, "Replace existing generated files."),
        ],
        call: pipeline_create,
    },
    Tool {
        name: "pipeline_add",
        title: "Add a stage to a Pipeline",
        description: "Run `clyote create stage --pipeline <path> --kind <tool>`: add one `clyote transform` or `clyote enrich` stage to a Pipeline document that exists. This writes files in the working directory: the stage's lines are inserted into the Pipeline document, which is otherwise kept byte for byte, and a `clyote transform` stage also writes one starter SQL file for each table beside it. Nothing is written when a check fails. It contacts no source, destination or model. With `with: transform` give the `transform_*` arguments, with `with: enrich` the `enrich_*` ones; `enrich_input`, `enrich_model` and `enrich_max_tokens` are required for a `clyote enrich` stage.",
        class: Class::Writes("writes_files"),
        network: false,
        companion: None,
        one_of: &[],
        properties: &[
            required("pipeline", Kind::Pipeline(Use::Validate), PIPELINE),
            required(
                "with",
                Kind::Choice(&["transform", "enrich"]),
                "The tool of the stage (`--kind`).",
            ),
            optional(
                "transform_stage",
                Kind::Text,
                "The stage id. Default `<pipeline id>-transform`.",
            ),
            optional(
                "transform_input",
                Kind::Texts { max: 16 },
                "The streams the stage reads, each `STREAM`, or `PIPELINE:STREAM` for another Pipeline of the bundle, with `=AS` to name the relation. Default every selected stream.",
            ),
            optional(
                "transform_table",
                Kind::Texts { max: 16 },
                "The output tables, each `TABLE=RELATION`. Default one table named after each input.",
            ),
            optional(
                "transform_key",
                Kind::Texts { max: 16 },
                "The deduplication keys, each `TABLE=COLUMN[,COLUMN]`. Default the stream's primary key.",
            ),
            optional(
                "enrich_stage",
                Kind::Text,
                "The stage id. Default `<pipeline id>-enrich`.",
            ),
            optional(
                "enrich_stream",
                Kind::Text,
                "The stream the stage reads. Needed when the Pipeline selects several streams.",
            ),
            optional(
                "enrich_input",
                Kind::Text,
                "What the model reads: `text:COLUMN`, `file`, or `files:CONTENT_TYPE_PREFIX`.",
            ),
            optional(
                "enrich_taxonomy",
                Kind::Text,
                "An approved taxonomy file, relative to the Pipeline document and inside the working directory. Default: a taxonomy to propose and approve.",
            ),
            optional(
                "enrich_operation",
                Kind::Text,
                "The classification operation's name. Default `classification`.",
            ),
            optional(
                "enrich_table",
                Kind::Text,
                "The output table. Default `<stream>_enriched`.",
            ),
            optional(
                "enrich_key",
                Kind::Text,
                "The output table's key, `COLUMN[,COLUMN]`. Default the stream's primary key.",
            ),
            optional(
                "enrich_model",
                Kind::Text,
                "The Vertex model, `PROJECT/LOCATION/NAME`.",
            ),
            optional(
                "enrich_max_tokens",
                Kind::Integer {
                    min: 1,
                    max: 1_000_000_000_000_000,
                },
                "The most tokens, input plus output, the stage may use.",
            ),
            optional(
                "enrich_period",
                Kind::Choice(&["day", "month"]),
                "The period of that limit. Default: the total never restarts.",
            ),
            optional(
                "enrich_max_input_tokens_per_item",
                Kind::Integer {
                    min: 1,
                    max: 1_000_000_000_000,
                },
                "The most input tokens one call may use.",
            ),
            optional(
                "enrich_max_output_tokens_per_item",
                Kind::Integer {
                    min: 1,
                    max: 1_000_000_000_000,
                },
                "The most output tokens one call may use.",
            ),
            optional(
                "enrich_pricing",
                Kind::Text,
                "Model prices for reporting, `INPUT_TEXT,INPUT_AUDIO,OUTPUT`, USD per million tokens.",
            ),
        ],
        call: pipeline_add,
    },
    Tool {
        name: "inspect",
        title: "Inspect a local document or run record.",
        description: "Inspect a local document or run record.",
        class: Class::Read,
        network: false,
        companion: None,
        one_of: &[],
        properties: &[required("file", Kind::Path, "File to inspect.")],
        call: inspect,
    },
    command_tool!(
        "help",
        "Return the Clyote command tree.",
        Class::Read,
        false,
        None,
        ["help"],
        [],
        [],
        ["--json"]
    ),
    command_tool!(
        "transform_help",
        "Return the `clyote transform` command tree.",
        Class::Read,
        false,
        Some(Companion::Transform),
        ["help"],
        [],
        [],
        ["--json"]
    ),
    command_tool!(
        "enrich_help",
        "Return the `clyote enrich` command tree.",
        Class::Read,
        false,
        Some(Companion::Enrich),
        ["help"],
        [],
        [],
        ["--json"]
    ),
    command_tool!(
        "ops_help",
        "Return the clyote ops command tree.",
        Class::Read,
        false,
        Some(Companion::Ops),
        ["help"],
        [],
        [],
        ["--json"]
    ),
    command_tool!(
        "transform_validate",
        "Validate the `clyote transform` stages of a Pipeline offline.",
        Class::Read,
        false,
        Some(Companion::Transform),
        ["validate"],
        [COMPANION_PIPELINE],
        [],
        ["--json"]
    ),
    command_tool!(
        "transform_describe",
        "Describe the outputs of a `clyote transform` stage.",
        Class::Read,
        false,
        Some(Companion::Transform),
        ["describe"],
        [COMPANION_PIPELINE, STAGE],
        [],
        ["--json"]
    ),
    command_tool!(
        "enrich_validate",
        "Validate the `clyote enrich` stages of a Pipeline offline.",
        Class::Read,
        false,
        Some(Companion::Enrich),
        ["validate"],
        [COMPANION_PIPELINE],
        [],
        ["--json"]
    ),
    command_tool!(
        "enrich_describe",
        "Describe the outputs and token limits of a `clyote enrich` stage.",
        Class::Read,
        false,
        Some(Companion::Enrich),
        ["describe"],
        [
            COMPANION_PIPELINE,
            STAGE,
            optional("table", Kind::Text, "Table to describe.")
        ],
        [],
        ["--json"]
    ),
    command_tool!(
        "enrich_plan",
        "Estimate a `clyote enrich` run without making model calls.",
        Class::Read,
        true,
        Some(Companion::Enrich),
        ["plan"],
        [COMPANION_PIPELINE, BACKFILL],
        [],
        ["--json"]
    ),
    command_tool!(
        "enrich_status",
        "List the open batch jobs, the token reservations and the usage of a `clyote enrich` stage, without making model calls.",
        Class::Read,
        true,
        Some(Companion::Enrich),
        ["status"],
        [COMPANION_PIPELINE, STAGE],
        [],
        ["--json"]
    ),
    command_tool!(
        "iceberg_maintain",
        "Expire Iceberg snapshots.",
        Class::Deletes {
            effect: "iceberg_maintain",
            scope: None
        },
        true,
        Some(Companion::Ops),
        ["iceberg"],
        [
            DESTINATION_PIPELINE,
            TYPED_CONFIRM,
            optional(
                "retain_snapshots",
                Kind::Integer {
                    min: 1,
                    max: u32::MAX as u64
                },
                "Minimum retained snapshots."
            )
        ],
        [],
        ["--yes"]
    ),
    command_tool!(
        "ops_attachments_inventory",
        "Inventory committed attachment metadata.",
        Class::Read,
        true,
        Some(Companion::Ops),
        ["attachments", "inventory"],
        [
            DESTINATION_PIPELINE,
            required("stream", Kind::Text, "Stream name."),
            required(
                "pointer_generation",
                Kind::Integer {
                    min: 1,
                    max: u64::MAX
                },
                "Commit pointer generation."
            ),
            required("descriptor", Kind::Path, "Attachment descriptor file."),
            required(
                "format",
                Kind::Choice(&["parquet", "avro", "csv", "orc", "jsonl"]),
                "Committed part format."
            )
        ],
        [],
        []
    ),
    command_tool!(
        "ops_export",
        "Export committed rows as JSON Lines.",
        Class::Read,
        true,
        Some(Companion::Ops),
        ["export"],
        [
            DESTINATION_PIPELINE,
            STREAM,
            optional(
                "max_records",
                Kind::Integer { min: 1, max: 10000 },
                "Maximum records to return."
            )
        ],
        [],
        ["--jsonl"]
    ),
    command_tool!(
        "ops_flat_parts",
        "Finish publishing flat parts.",
        Class::Writes("writes_destination"),
        true,
        Some(Companion::Ops),
        ["flat-parts"],
        [
            DESTINATION_PIPELINE,
            optional("prune", Kind::Boolean, "Delete stray flat part names."),
            OPTIONAL_CONFIRM,
        ],
        [],
        ["--json", "--yes"]
    ),
    Tool {
        name: "ops_gc",
        title: "Collect staged objects not referenced by committed state.",
        description: "Collect staged objects not referenced by committed state.",
        class: Class::Read,
        network: true,
        companion: Some(Companion::Ops),
        one_of: &[],
        properties: &[
            DESTINATION_PIPELINE,
            optional("files", Kind::Boolean, "List file staging objects."),
            TIMEOUT,
            optional("delete", Kind::Boolean, "Delete eligible objects."),
            OPTIONAL_CONFIRM,
        ],
        call: ops_gc,
    },
    command_tool!(
        "ops_history_audit",
        "Verify a committed archive chain.",
        Class::Read,
        true,
        Some(Companion::Ops),
        ["history", "audit"],
        [DESTINATION_PIPELINE, TIMEOUT],
        [],
        ["--json"]
    ),
    command_tool!(
        "ops_history_index",
        "Rebuild, remove or collect the committed run index.",
        Class::Writes("changes_state"),
        true,
        Some(Companion::Ops),
        ["history", "index"],
        [
            DESTINATION_PIPELINE,
            TIMEOUT,
            optional(
                "collect",
                Kind::Boolean,
                "List index objects eligible for collection."
            ),
            optional(
                "apply",
                Kind::Boolean,
                "Delete listed objects. Requires collect."
            ),
            optional(
                "remove",
                Kind::Boolean,
                "Remove the index from the commit pointer."
            ),
            OPTIONAL_CONFIRM,
        ],
        [],
        ["--json"]
    ),
    Tool {
        name: "ops_migrate",
        title: MIGRATE_ABOUT,
        description: MIGRATE_ABOUT,
        class: Class::Deletes {
            effect: "migrate",
            scope: None,
        },
        network: true,
        companion: Some(Companion::Ops),
        one_of: &[],
        properties: &[
            DESTINATION_PIPELINE,
            optional(
                "dry_run",
                Kind::Boolean,
                "Report what would be rewritten or renamed, and write, rename and delete nothing. A dry run needs no `confirm`.",
            ),
            TIMEOUT,
            optional("confirm", Kind::Confirm, MIGRATE_CONFIRM),
        ],
        call: ops_migrate,
    },
    Tool {
        name: "ops_repartition_plan",
        title: "Write a plan for reorganizing committed parts.",
        description: "Write a plan for reorganizing committed parts.",
        class: Class::Writes("writes_files"),
        network: true,
        companion: Some(Companion::Ops),
        one_of: &[],
        properties: &[
            DESTINATION_PIPELINE,
            required("plan", Kind::OutputPath, "Plan file to create."),
            STREAM,
            TIMEOUT,
        ],
        call: ops_repartition_plan,
    },
    Tool {
        name: "ops_repartition_apply",
        title: "Apply an existing repartition plan.",
        description: "Apply an existing repartition plan.",
        class: Class::Deletes {
            effect: "repartition_apply",
            scope: None,
        },
        network: true,
        companion: Some(Companion::Ops),
        one_of: &[],
        properties: &[
            DESTINATION_PIPELINE,
            required("plan", Kind::Path, "Plan file to apply."),
            TYPED_CONFIRM,
        ],
        call: ops_repartition_apply,
    },
    command_tool!(
        "enrich_cache_prune",
        "List or delete expired and unreferenced `clyote enrich` cache entries.",
        Class::Writes("writes_destination"),
        true,
        Some(Companion::Enrich),
        ["cache", "prune"],
        [
            COMPANION_PIPELINE,
            optional("delete", Kind::Boolean, "Delete expired entries."),
            OPTIONAL_CONFIRM,
            optional(
                "retention_days",
                Kind::Integer {
                    min: 30,
                    max: u32::MAX as u64
                },
                "Minimum age in days."
            )
        ],
        [],
        ["--json"]
    ),
    command_tool!(
        "transform_develop",
        "Run one local SQL file against one Parquet input.",
        Class::Read,
        false,
        Some(Companion::Transform),
        ["develop"],
        [
            required("input", Kind::Path, "Parquet input file."),
            required("sql", Kind::Path, "SQL file containing one SELECT."),
            optional(
                "output",
                Kind::OutputPath,
                "New Parquet file for the result."
            ),
            optional(
                "relation",
                Kind::Text,
                "Name of the input relation. Default raw."
            ),
        ],
        [],
        []
    ),
    command_tool!(
        "enrich_taxonomy_propose",
        "Draft a taxonomy with the approved Pipeline and token limits.",
        Class::Spends,
        true,
        Some(Companion::Enrich),
        ["taxonomy", "propose"],
        [
            COMPANION_PIPELINE,
            OPERATION,
            optional("name", Kind::Text, "Taxonomy name."),
            optional(
                "version",
                Kind::Integer {
                    min: 1,
                    max: u32::MAX as u64
                },
                "Draft version."
            ),
            optional(
                "sample_size",
                Kind::Integer {
                    min: 1,
                    max: 100000
                },
                "Maximum number of texts sampled."
            ),
        ],
        [],
        ["--json"]
    ),
    command_tool!(
        "enrich_taxonomy_approve",
        "Approve an edited taxonomy draft.",
        Class::Deletes {
            effect: "taxonomy_approve",
            scope: Some("out")
        },
        false,
        Some(Companion::Enrich),
        ["taxonomy", "approve"],
        [
            COMPANION_PIPELINE,
            OPERATION,
            required("draft", Kind::Path, "Edited taxonomy draft."),
            required("out", Kind::OutputPath, "Approved taxonomy output file."),
            required("by", Kind::Text, "Approver name."),
            TYPED_CONFIRM,
        ],
        [],
        ["--json"]
    ),
    command_tool!(
        "enrich_taxonomy_drift",
        "Check recorded classification statistics and draft a revision if needed.",
        Class::Writes("writes_destination"),
        true,
        Some(Companion::Enrich),
        ["taxonomy", "drift"],
        [
            COMPANION_PIPELINE,
            OPERATION,
            optional("name", Kind::Text, "Taxonomy name."),
            optional(
                "window_days",
                Kind::Integer { min: 1, max: 365 },
                "Days of statistics to examine."
            ),
        ],
        [],
        ["--json"]
    ),
    command_tool!(
        "ops_attachments_sync",
        "Copy attachments from a pinned committed stream.",
        Class::Writes("writes_destination"),
        true,
        Some(Companion::Ops),
        ["attachments", "sync"],
        [
            DESTINATION_PIPELINE,
            required("stream", Kind::Text, "Stream name."),
            required(
                "pointer_generation",
                Kind::Integer {
                    min: 1,
                    max: u64::MAX
                },
                "Commit pointer generation."
            ),
            required("descriptor", Kind::Path, "Attachment descriptor file."),
            required(
                "format",
                Kind::Choice(&["parquet", "avro", "csv", "orc", "jsonl"]),
                "Committed part format."
            ),
            required("target_bucket", Kind::Text, "Target Cloud Storage bucket."),
            required("target_prefix", Kind::Text, "Target object prefix."),
            required(
                "allowed_origin",
                Kind::Text,
                "An origin permitted for attachment downloads."
            ),
        ],
        [],
        []
    ),
];
