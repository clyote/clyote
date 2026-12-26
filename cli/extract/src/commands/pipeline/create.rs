//! `clyote create pipeline`: connect a source to a destination, from flags and from what each
//! manifest's `config_schema` says must be filled. At a terminal it asks for what is missing
//! (`guided`), and it writes the source's manifest first when the source is an OpenAPI document or
//! the address of an API.
//!
//! Every refusal happens before a file is written: the Pipeline is loaded as `validate` loads it
//! while the files are held in memory at their paths, and only then are they installed. With
//! `--plan` nothing is written.
use super::install;
use super::interactive::{Prompter, Terminal};
use super::selection::{Chosen, Offered, choose_all, choose_named};
use super::{Files, Problem, print_problems, yaml};
mod database;
mod fill;
mod guided;
mod one_schema;
mod reading;
mod repeats;
mod told;
use fill::{
    ToFill, ask_value, fallback, fill_secrets, put_answer, read_expiries, suggestion,
    unmatched_expiries, written_secrets,
};
pub(crate) use guided::{split_url, stream_name_of};
use reading::with_schema_defaults;
use told::{plan_summary, summary, summary_steps};

use crate::commands::{
    assets,
    source::{self, SourceManifest},
    source_index::{self, RECORD_FILE},
    source_record,
    values::{Role, ValueDescription, values_of},
};
use clyote_core::{
    ValueRole,
    digest::{BodyDigest, sha256_hex},
    valid_document_id,
};
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::pipeline_arg::flat_pipelines;
use clyote_runtime::view;
use serde_json::{Map, Value, json};
use std::{
    collections::BTreeMap,
    io::IsTerminal,
    path::{Path, PathBuf},
    process::ExitCode,
};

const WRITE_MODES: [&str; 4] = ["append", "overwrite", "append_deduped", "overwrite_deduped"];
const RECORD_AS: [&str; 3] = ["json", "fields", "flat"];

#[derive(clap::Args, Debug)]
pub(crate) struct CreateArgs {
    /// The Pipeline's id and folder name. It names the state, so it is chosen, never derived.
    #[arg(value_name = "PIPELINE")]
    name: Option<String>,
    /// A manifest id `list manifests` shows, or `id@x.y.z` for one published version. A published one the project lacks is downloaded; the manifest is written in `manifests/` and pinned in `product.lock`.
    #[arg(long, conflicts_with_all = ["from_openapi", "url"])]
    source: Option<String>,
    /// An OpenAPI 3 document, a file or an `https://` URL: its manifest is written first.
    #[arg(long = "from-openapi", value_name = "FILE|URL", conflicts_with = "url")]
    from_openapi: Option<String>,
    /// The URL of one list of an API, with --stream NAME, or its base URL, with --stream NAME=PATH:
    /// the manifest is written first.
    #[arg(long, value_name = "URL")]
    url: Option<String>,
    /// With --url: how the API authenticates a request. Default none.
    #[arg(long, value_parser = ["none", "bearer", "api_key", "basic"])]
    auth: Option<String>,
    /// With `--auth api_key`: the header that carries the key.
    #[arg(long = "auth-header", value_name = "HEADER")]
    auth_header: Option<String>,
    /// With `--auth api_key`: the query parameter that carries the key.
    #[arg(long = "auth-param", value_name = "PARAMETER")]
    auth_param: Option<String>,
    /// With --url: a header every request sends, NAME=VALUE. Repeatable.
    #[arg(long = "header", value_name = "NAME=VALUE")]
    header: Vec<String>,
    /// With --url: the field of the response that holds the records, when it is not found.
    #[arg(long = "records-path", value_name = "FIELD[.FIELD]")]
    records_path: Option<String>,
    /// A destination id `list destinations` shows as available. Optional for a Pipeline that only
    /// reads: `validate`, `check`, `sample` and `list streams`.
    #[arg(long)]
    destination: Option<String>,
    /// A non-secret value of the source, NAME=VALUE; NAME is dotted for a nested property. Repeatable.
    #[arg(long = "source-value", value_name = "NAME=VALUE")]
    source_value: Vec<String>,
    /// A secret of the source, given as a reference: NAME=env:VARIABLE or NAME=projects/P/secrets/S/versions/V. Repeatable.
    #[arg(long = "source-secret", value_name = "NAME=REFERENCE")]
    source_secret: Vec<String>,
    /// The day a secret of the source expires: NAME=YYYY-MM-DD. A warning starts 14 days before. Repeatable.
    #[arg(long = "source-secret-expires", value_name = "NAME=YYYY-MM-DD")]
    source_secret_expires: Vec<String>,
    /// A non-secret value of the destination, NAME=VALUE; NAME is dotted for a nested property. Repeatable.
    #[arg(long = "destination-value", value_name = "NAME=VALUE")]
    destination_value: Vec<String>,
    /// A secret of the destination, given as a reference, NAME=REFERENCE. Repeatable.
    #[arg(long = "destination-secret", value_name = "NAME=REFERENCE")]
    destination_secret: Vec<String>,
    /// The day a secret of the destination expires, NAME=YYYY-MM-DD. Repeatable.
    #[arg(long = "destination-secret-expires", value_name = "NAME=YYYY-MM-DD")]
    destination_secret_expires: Vec<String>,
    /// Select NAME[:MODE] or NAMESPACE/NAME[:MODE]. Repeatable. With --url, NAME=PATH also says
    /// where the list is under it.
    #[arg(long = "stream", value_name = "NAME[:MODE]")]
    stream: Vec<String>,
    /// Select every static stream (also the default).
    #[arg(long, conflicts_with = "stream")]
    all: bool,
    /// The sync mode of a selected stream that names none. Default full_refresh; incremental for files and with replication_method=cdc.
    #[arg(long, value_parser = ["full_refresh", "incremental"])]
    mode: Option<String>,
    /// Read a database table by a column, only new or updated rows: NAME=COLUMN, with `:datetime` or `:incrementing` when the source cannot be read now. Repeatable.
    #[arg(long = "cursor", value_name = "NAME=COLUMN")]
    cursor: Vec<String>,
    /// How the destination takes the records; one of the destination's `write_modes`. Default overwrite when every stream is a full refresh and the destination has it, else append.
    #[arg(long, value_parser = WRITE_MODES)]
    write_mode: Option<String>,
    /// How a record becomes the columns of its table. Default fields: one for each field, objects as JSON.
    #[arg(long, value_parser = RECORD_AS)]
    record_as: Option<String>,
    /// The project: the directory that holds `manifests/` and `pipelines/`. No git command is run.
    #[arg(long, default_value = ".")]
    dir: PathBuf,
    /// Replace existing generated files.
    #[arg(long)]
    force: bool,
    /// Ask for every value the flags do not give, optional ones too. Needs a terminal on stdin.
    #[arg(long, conflicts_with = "yes")]
    interactive: bool,
    /// Never ask: a missing required value is an error.
    #[arg(long)]
    yes: bool,
    /// Say what would be written, and write nothing.
    #[arg(long)]
    plan: bool,
}

/// What a successful run reports.
struct Done {
    name: String,
    source: String,
    destination: Option<String>,
    dir: PathBuf,
    pipeline: String,
    files: Vec<String>,
    equivalent: Option<String>,
    /// How the destination takes the records, when there is a destination.
    write_mode: Option<String>,
    /// The values taken from what the destination suggests, without a question.
    suggested: Vec<String>,
    /// The source reads only what changed: each change is a row.
    changes: bool,
    /// A table is read by a column: each run takes its new and updated rows.
    by_column: bool,
    /// What is left for a person to do in the files.
    notes: Vec<String>,
    /// The published manifest this command brought into the project: its id and version.
    published_manifest: Option<(String, String)>,
    /// Said when the source is an experimental one.
    experimental: Option<String>,
    /// What the command's own choices will do that a person may not want.
    warnings: Vec<String>,
    /// The destination holds rows only, and the Pipeline has no `control` block.
    needs_control_place: bool,
    /// With `--plan`: the Pipeline document that was not written.
    planned: Option<String>,
    /// The references written for required secrets nobody gave.
    to_fill: Vec<ToFill>,
}

pub(crate) fn run(args: CreateArgs, json: bool) -> ExitCode {
    let terminal = std::io::stdin().is_terminal();
    match create(args, &mut Terminal, terminal) {
        Ok(done) => {
            if json {
                let mut report = serde_json::json!({
                    "schema_version": 1,
                    "pipeline": done.pipeline,
                    "files": done.files,
                    "equivalent_command": done.equivalent,
                });
                if !done.warnings.is_empty() {
                    report["warnings"] = json!(done.warnings);
                }
                if let Some((id, version)) = &done.published_manifest {
                    report["published_manifest"] = json!({
                        "id": id,
                        "version": version,
                        "path": format!("manifests/{id}/manifest.yaml"),
                    });
                }
                if let Some(notice) = &done.experimental {
                    report["experimental_source"] = json!({
                        "source_id": done.source,
                        "stability": "experimental",
                        "notice": notice,
                    });
                }
                if let Some(document) = &done.planned {
                    report["plan"] = json!(true);
                    report["content"] = json!(document);
                }
                if !done.to_fill.is_empty() {
                    report["references_to_fill"] = done
                        .to_fill
                        .iter()
                        .map(|value| {
                            json!({"role": value.role.as_str(), "name": value.name, "reference": value.reference})
                        })
                        .collect();
                }
                clyote_runtime::outln!(
                    "{}",
                    serde_json::to_string_pretty(&report).expect("a creation result serializes")
                );
            } else {
                if let Some(command) = &done.equivalent {
                    clyote_runtime::outln!("{command}");
                }
                match &done.planned {
                    Some(document) => clyote_runtime::out!("{}", plan_summary(&done, document)),
                    None if view::steps_on_stdout() => {
                        clyote_runtime::out!("{}", summary_steps(&done))
                    }
                    None => clyote_runtime::out!("{}", summary(&done)),
                }
            }
            ExitCode::from(EXIT_SUCCESS)
        }
        Err(problems) => {
            print_problems(&problems, json);
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}

const README: &str = "# Pipelines\n\nNext steps:\n\n1. Review the values and secret references in `pipelines/`.\n2. Run `clyote validate pipeline <id>`.\n3. Commit this repository, including `product.lock`, schemas and `manifests/`.\n\nBefore running a pipeline, set the secrets it references as environment variables or as `NAME=value` lines of `.env`, which Git ignores.\n";

/// The refusal of a source type this build lacks; `message` names its Cargo feature.
fn type_not_compiled(message: String) -> Vec<Problem> {
    vec![Problem::new(
        clyote_core::adapters::ADAPTER_NOT_COMPILED,
        "source",
        "/extract/source",
        message,
    )]
}

/// The refusal of an id that names no manifest.
fn no_such_manifest() -> Vec<Problem> {
    vec![Problem::new(
        "CLY-MANIFEST-NOT-FOUND",
        "source",
        "/extract/source",
        "No manifest has this id: run `clyote list manifests` to see the ids.",
    )]
}

/// Refuses `--source id@x.y.z` that names no version that could be had: not `x.y.z`, or a source
/// type, which has no versions.
fn check_version(id: &str, version: &str) -> Result<(), Vec<Problem>> {
    let message = if source::source_type(id).is_some() {
        format!("{id} is a source type, which has no versions: write --source {id}.")
    } else if source_index::Version::parse(version).is_none() {
        "Write --source <id> or --source <id>@<version>, the version as x.y.z.".to_owned()
    } else {
        return Ok(());
    };
    Err(vec![Problem::new(
        "CLY-SOURCE-PULL-ARGUMENT-INVALID",
        "source",
        "/extract/source",
        message,
    )])
}

/// Refuses a version other than the one the manifest of the project holds: other pipelines may
/// read that file, so it is not replaced here.
fn held_version(held: &SourceManifest, wanted: &str) -> Result<(), Vec<Problem>> {
    let version = held.version();
    if version.as_deref() == Some(wanted) {
        return Ok(());
    }
    let id = &held.id;
    let version = version.map_or_else(
        || "a manifest with no version".to_owned(),
        |version| format!("version {version}"),
    );
    Err(refused(format!(
        "manifests/{id}/manifest.yaml of this project is {version}, not {wanted}: --source {id} reads it. To take another version, run `clyote remove manifest {id}` first, when no Pipeline reads it."
    )))
}

/// Why the published manifest of the source could not be had. An id the registry does not list
/// names no manifest.
fn not_published(refusal: source_index::Refusal) -> Vec<Problem> {
    if refusal.code == "CLY-SOURCE-PULL-ID-UNKNOWN" {
        return no_such_manifest();
    }
    vec![Problem::new(
        refusal.code,
        "source",
        "/extract/source",
        refusal.message,
    )]
}

fn refused(message: impl Into<String>) -> Vec<Problem> {
    vec![Problem::new(
        "CLY-PIPELINE-WRITE-REFUSED",
        "pipeline",
        "",
        message,
    )]
}

/// The values one block holds: non-secret values by name, secrets as references by name.
#[derive(Default)]
struct Block {
    config: Map<String, Value>,
    secrets: Map<String, Value>,
    /// The day each of those secrets that has one expires, by name.
    expires: BTreeMap<String, String>,
}

impl Block {
    fn holds(&self, value: &ValueDescription) -> bool {
        if value.secret {
            return self.secrets.contains_key(&value.name);
        }
        let mut node = Some(&self.config);
        let mut parts = value.name.split('.').peekable();
        while let Some(part) = parts.next() {
            match node.and_then(|map| map.get(part)) {
                Some(next) if parts.peek().is_none() => return !next.is_null(),
                Some(Value::Object(map)) => node = Some(map),
                _ => return false,
            }
        }
        false
    }

    fn put(&mut self, value: &ValueDescription, given: Value) {
        if value.secret {
            self.secrets.insert(value.name.clone(), given);
        } else {
            insert_dotted(&mut self.config, &value.name, given).ok();
        }
    }
}

/// Put `value` at a dotted name, making the nested objects; `Err` when a parent holds a plain value.
fn insert_dotted(map: &mut Map<String, Value>, name: &str, value: Value) -> Result<(), ()> {
    match name.split_once('.') {
        None => {
            if map.contains_key(name) {
                return Err(());
            }
            map.insert(name.to_owned(), value);
            Ok(())
        }
        Some((head, rest)) => match map
            .entry(head.to_owned())
            .or_insert_with(|| Value::Object(Map::new()))
        {
            Value::Object(inner) => insert_dotted(inner, rest, value),
            _ => Err(()),
        },
    }
}

/// The text of a flag as the schema's `type` says; numbers and booleans keep their type.
fn typed(kind: &str, text: &str) -> Result<Value, String> {
    match kind {
        "string" => Ok(Value::String(text.to_owned())),
        "integer" => text
            .parse::<i64>()
            .map(Value::from)
            .map_err(|_| "an integer".to_owned()),
        "number" => text
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map(Value::Number)
            .ok_or_else(|| "a number".to_owned()),
        "boolean" => match text {
            "true" => Ok(Value::Bool(true)),
            "false" => Ok(Value::Bool(false)),
            _ => Err("true or false".to_owned()),
        },
        "array" | "object" => serde_json::from_str::<Value>(text)
            .ok()
            .filter(|parsed| {
                if kind == "array" {
                    parsed.is_array()
                } else {
                    parsed.is_object()
                }
            })
            .ok_or_else(|| format!("a JSON {kind}")),
        // A property the schema does not describe keeps a number or boolean only when it reads back unchanged.
        _ => Ok(match serde_json::from_str::<Value>(text) {
            Ok(parsed @ (Value::Number(_) | Value::Bool(_))) if *text == *parsed.to_string() => {
                parsed
            }
            _ => Value::String(text.to_owned()),
        }),
    }
}

/// Read the `--*-value` and `--*-secret` flags of one block, as the manifest's schema types them.
fn read_flags(
    role: Role,
    manifest_id: &str,
    descriptions: &[ValueDescription],
    values: &[String],
    secrets: &[String],
    problems: &mut Vec<Problem>,
) -> Block {
    let mut block = Block::default();
    let role_name = role.as_str();
    for (flag, texts, secret_flag) in [
        (role.value_flag(), values, false),
        (role.secret_flag(), secrets, true),
    ] {
        for text in texts {
            let Some((name, given)) = text.split_once('=').filter(|(name, _)| !name.is_empty())
            else {
                problems.push(Problem::new(
                    "CLY-VALUE-INVALID",
                    "pipeline",
                    format!("/extract/{role_name}"),
                    format!("{flag} expects NAME=VALUE, and the text given has no name before an equals sign."),
                ));
                continue;
            };
            let known = descriptions.iter().find(|value| value.name == name);
            let pointer = format!(
                "/extract/{role_name}/{}/{}",
                if secret_flag { "secrets" } else { "config" },
                name.replace('.', "/")
            );
            if secret_flag {
                if block.secrets.contains_key(name) {
                    problems.push(Problem::new(
                        "CLY-VALUE-INVALID",
                        "pipeline",
                        pointer,
                        format!("{name} was given twice with {flag}."),
                    ));
                } else {
                    block
                        .secrets
                        .insert(name.to_owned(), Value::String(given.to_owned()));
                }
                continue;
            }
            if known.is_some_and(|value| value.secret) {
                // Neither the text given nor a value of the same name goes anywhere.
                problems.push(Problem::new(
                    "CLY-INLINE-SECRET",
                    "pipeline",
                    pointer,
                    format!(
                        "{name} is a secret in the manifest {manifest_id}: give it as a reference with {} {name}=REFERENCE, never as a value.",
                        role.secret_flag()
                    ),
                ));
                continue;
            }
            let kind = known.map_or("", |value| value.kind.as_str());
            match typed(kind, given) {
                Ok(parsed) => {
                    if insert_dotted(&mut block.config, name, parsed).is_err() {
                        problems.push(Problem::new(
                            "CLY-VALUE-INVALID",
                            "pipeline",
                            pointer,
                            format!("{name} was given twice, or a value that holds other values was also given as a plain value."),
                        ));
                    }
                }
                Err(expected) => problems.push(Problem::new(
                    "CLY-VALUE-INVALID",
                    "pipeline",
                    pointer,
                    format!("{name} expects {expected}; the manifest {manifest_id} declares type {kind}."),
                )),
            }
        }
    }
    block
}

/// The refusals of the manifest's schema for one block, and the values it still asks for.
fn check_block(
    role: Role,
    manifest_id: &str,
    schema: &Value,
    descriptions: &[ValueDescription],
    block: &Block,
) -> (Vec<Problem>, Vec<ValueDescription>) {
    let role_of = match role {
        Role::Source => ValueRole::Source,
        Role::Destination => ValueRole::Destination,
    };
    let mut problems = Vec::new();
    let mut missing = Vec::new();
    for diagnostic in
        clyote_core::check_values(manifest_id, schema, role_of, &block.config, &block.secrets)
    {
        // The check names the block itself; the author writes it under `extract`.
        let mut problem = Problem::of(&diagnostic);
        problem.path = format!("/extract{}", problem.path);
        match diagnostic.code {
            "CLY-VALUE-REQUIRED" => {
                if let Some(value) = descriptions.iter().find(|value| value.path == problem.path) {
                    missing.push(value.clone());
                } else {
                    problems.push(problem);
                }
            }
            // The flags never put a secret under `config`: the refusal was given above.
            "CLY-INLINE-SECRET" => {}
            _ => problems.push(problem),
        }
    }
    (problems, missing)
}

fn missing_problem(manifest_id: &str, value: &ValueDescription) -> Problem {
    let allowed = choices(value).map_or_else(String::new, |found| format!(", one of {found}"));
    let mut problem = Problem::new(
        "CLY-VALUE-REQUIRED",
        "pipeline",
        value.path.clone(),
        format!(
            "{} is required by the manifest {manifest_id}: give {}{allowed}.",
            value.name, value.flag
        ),
    );
    problem.value = Some(value.to_json());
    problem
}

/// The values `enum` allows, as one says them: `a, b or c`.
fn choices(value: &ValueDescription) -> Option<String> {
    let allowed: Vec<String> = value
        .rules
        .get("enum")?
        .as_array()?
        .iter()
        .map(plain)
        .collect();
    match allowed.split_last() {
        Some((last, [])) => Some(last.clone()),
        Some((last, rest)) => Some(format!("{} or {last}", rest.join(", "))),
        None => None,
    }
}

/// A value without the quotes of a string.
fn plain(value: &Value) -> String {
    value
        .as_str()
        .map_or_else(|| value.to_string(), str::to_owned)
}

struct Resolved {
    id: String,
    schema: Value,
    descriptions: Vec<ValueDescription>,
}

/// A problem of the manifest, as `validate` words it. Plain `http://` needs a list that no flag
/// of `create pipeline` writes, so that one also says where the Pipeline gets it.
fn manifest_problem(found: &clyote_core::Diagnostic) -> Problem {
    let mut problem = Problem::of(found);
    if found.code == "CLY-EGRESS-INSECURE-HTTP-HOST-NOT-LISTED" {
        problem.message.push_str(
            " `create pipeline` does not write that list, so write the Pipeline for this manifest by hand.",
        );
    }
    problem
}

fn create(
    mut args: CreateArgs,
    prompter: &mut dyn Prompter,
    terminal: bool,
) -> Result<Done, Vec<Problem>> {
    if args.interactive && !terminal {
        return Err(vec![Problem::new(
            "CLY-PIPELINE-INTERACTIVE-REFUSED",
            "pipeline",
            "",
            "--interactive needs a terminal on stdin.",
        )]);
    }
    let asking = !args.yes && terminal;
    let (id, mut asked) = guided::name(&args, prompter, asking)?;
    if !valid_document_id(&id) {
        return Err(vec![Problem::new(
            "CLY-PIPELINE-ID-INVALID",
            "pipeline",
            "/id",
            "A Pipeline id starts with a lowercase letter, uses lowercase letters, digits, '-' or '_', and has at most 64 characters.",
        )]);
    }
    args.name = Some(id.clone());
    // The look at the API reads the `.env` of the project written to, never that of a scratch one.
    clyote_core::secrets::dotenv::pin(&args.dir);
    // Refused before any question, as the installation would refuse it at the end.
    if args.dir.join("pipelines").join(&id).exists() && !args.force {
        return Err(refused(format!(
            "pipeline {id} already exists; use --force to replace it"
        )));
    }
    // The new folder would take the name from a pipeline written as one file.
    if let Some(file) = flat_pipelines(&args.dir.join("pipelines")).get(&id)
        && !args.force
    {
        return Err(refused(format!(
            "pipeline {id} already exists as {}; choose another name, or use --force to give the \
             name to pipelines/{id}/pipeline.yaml",
            file.display()
        )));
    }
    // The source: a manifest of the bundle, a source type, the published manifest of the id, or one
    // drafted now. The bundle's own manifest wins. Under the id of a source type, a manifest of
    // another kind would make the id mean two things, so it is refused until one is renamed.
    let (origin, chosen_at_terminal) = guided::origin(&args, &id, prompter, asking)?;
    asked |= chosen_at_terminal;
    let mut to_fill = Vec::new();
    // The version of the registry this command downloaded, to be written with the pipeline.
    let mut downloaded = None;
    let (source_id, manifests) = match &origin {
        guided::Origin::Manifest(asked_source) => {
            let (source_id, wanted) = asked_source
                .split_once('@')
                .map_or((asked_source.as_str(), None), |(id, version)| {
                    (id, Some(version))
                });
            if let Some(version) = wanted {
                check_version(source_id, version)?;
            }
            let mut manifests = source::collect(&args.dir).map_err(refused)?;
            match manifests.iter().find(|manifest| manifest.id == source_id) {
                Some(held) => {
                    if let Some(version) = wanted {
                        held_version(held, version)?;
                    }
                }
                None if source_index::is_id(source_id)
                    && source::source_type(source_id).is_none() =>
                {
                    let published = source::published(asked_source).map_err(not_published)?;
                    manifests.push(SourceManifest::downloaded(&published));
                    downloaded = Some(published);
                }
                None => {}
            }
            (source_id.to_owned(), manifests)
        }
        drafted => {
            let drafted = guided::draft(&mut args, &id, drafted, prompter, asking)?;
            asked |= drafted.asked;
            to_fill.extend(drafted.to_fill);
            (id.clone(), vec![drafted.manifest])
        }
    };
    // As asked, with its version, for the command that says the same again.
    args.source = Some(match &origin {
        guided::Origin::Manifest(asked_source) => asked_source.clone(),
        _ => source_id.clone(),
    });
    let manifest: &SourceManifest = manifests
        .iter()
        .find(|manifest| manifest.id == source_id)
        .ok_or_else(|| {
            source::not_built(&source_id).map_or_else(no_such_manifest, type_not_compiled)
        })?;
    if manifest.shadows_shipped {
        return Err(vec![Problem::new(
            "CLY-MANIFEST-ID-AMBIGUOUS",
            "source",
            "/extract/source",
            format!(
                "manifests/{}/manifest.yaml is not of the kind of the source type of that id; rename it.",
                manifest.id
            ),
        )]);
    }
    let document = manifest.document().ok_or_else(|| {
        vec![Problem::new(
            "CLY-MANIFEST-INVALID",
            "source",
            "/extract/source",
            "The manifest is not a readable document.",
        )]
    })?;
    if document.get("dynamic_streams").is_some() {
        return Err(vec![Problem::new(
            "CLY-MANIFEST-INVALID",
            "source",
            "/extract/source",
            "A manifest with dynamic_streams is not supported by create pipeline: the streams it offers are known only by reading the API.",
        )]);
    }
    let kind = document
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if let Some(message) = source::not_built(kind) {
        return Err(type_not_compiled(message));
    }
    let source_schema = source::schema_of(&document).map_err(refused)?;
    let source_side = Resolved {
        id: manifest.id.clone(),
        descriptions: values_of(&source_schema, Role::Source),
        schema: source_schema,
    };

    // The destination, when one is named: a manifest of the compiled catalog this build can run.
    let destination_asked = args.destination.is_none() && asking;
    if destination_asked {
        args.destination = guided::destination(prompter)?;
        asked |= args.destination.is_some();
    }
    let mut replaces_rows = false;
    let destination_side = match &args.destination {
        None => None,
        Some(id) => {
            let entry = clyote_core::destinations::catalog_entry(id).ok_or_else(|| {
                vec![Problem::new(
                    "CLY-MANIFEST-NOT-FOUND",
                    "destination",
                    "/extract/destination",
                    "No destination has this id: run `clyote list destinations` to see the ids.",
                )]
            })?;
            if !crate::commands::destination::availability(&entry.connector).0 {
                let message = clyote_core::destinations::not_compiled(&entry.connector)
                    .map_or_else(
                        || format!("Destination type {id} is not available in this release."),
                        str::to_owned,
                    );
                return Err(vec![Problem::new(
                    clyote_core::adapters::ADAPTER_NOT_COMPILED,
                    "destination",
                    "/extract/destination",
                    message,
                )]);
            }
            let modes: Vec<&str> = entry
                .manifest
                .get("write_modes")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            replaces_rows = modes.contains(&"overwrite");
            if let Some(write_mode) = args.write_mode.as_deref()
                && !modes.is_empty()
                && !modes.contains(&write_mode)
            {
                return Err(vec![Problem::new(
                    "CLY-VALUE-INVALID",
                    "pipeline",
                    "/extract/output/write_mode",
                    format!(
                        "The destination {id} writes in {}, not {write_mode}.",
                        modes.join(", ")
                    ),
                )]);
            }
            let schema = entry
                .manifest
                .get("config_schema")
                .cloned()
                .unwrap_or_else(|| json!({}));
            Some(Resolved {
                id: id.clone(),
                descriptions: values_of(&schema, Role::Destination),
                schema,
            })
        }
    };
    if args.destination.is_none() && args.record_as.is_some() {
        return Err(vec![Problem::new(
            "CLY-VALUE-UNKNOWN",
            "pipeline",
            "/extract/destination",
            "--record-as needs --destination: no destination is named.",
        )]);
    }
    if args.record_as.is_none()
        && asking
        && (destination_asked || args.interactive)
        && let Some(destination) = &args.destination
        && let Some(word) = guided::record_as(prompter, destination, kind)?
    {
        // `fields` is what no key means, so nothing is written for it.
        args.record_as = (word != "fields").then_some(word);
        asked = true;
    }
    if args.destination.is_none()
        && !(args.destination_value.is_empty()
            && args.destination_secret.is_empty()
            && args.destination_secret_expires.is_empty())
    {
        return Err(vec![Problem::new(
            "CLY-VALUE-UNKNOWN",
            "pipeline",
            "/extract/destination",
            "A destination value needs --destination: no destination is named.",
        )]);
    }

    // The values: parsed as each schema types them, refused as each schema allows, asked for on a
    // terminal when required ones are missing.
    let mut problems = Vec::new();
    let mut source_block = read_flags(
        Role::Source,
        &source_side.id,
        &source_side.descriptions,
        &args.source_value,
        &args.source_secret,
        &mut problems,
    );
    let mut destination_block = destination_side
        .as_ref()
        .map(|side| {
            read_flags(
                Role::Destination,
                &side.id,
                &side.descriptions,
                &args.destination_value,
                &args.destination_secret,
                &mut problems,
            )
        })
        .unwrap_or_default();
    read_expiries(
        Role::Source,
        &args.source_secret_expires,
        &mut source_block,
        &mut problems,
    );
    read_expiries(
        Role::Destination,
        &args.destination_secret_expires,
        &mut destination_block,
        &mut problems,
    );
    if !problems.is_empty() {
        return Err(problems);
    }
    let mut pending: Vec<(Role, &Resolved)> = vec![(Role::Source, &source_side)];
    pending.extend(
        destination_side
            .as_ref()
            .map(|side| (Role::Destination, side)),
    );
    // What a destination suggested and nobody was there to confirm.
    let mut suggested = Vec::new();
    for (role, side) in pending {
        let block = match role {
            Role::Source => &mut source_block,
            Role::Destination => &mut destination_block,
        };
        let (_, missing) = check_block(role, &side.id, &side.schema, &side.descriptions, block);
        let wanted: Vec<&ValueDescription> = side
            .descriptions
            .iter()
            .filter(|value| !block.holds(value))
            .filter(|value| {
                missing.iter().any(|lacking| lacking.name == value.name)
                    || (args.interactive && value.default.is_none())
            })
            .collect();
        if asking && (!wanted.is_empty()) && (args.interactive || !missing.is_empty()) {
            for value in wanted {
                let fallback = fallback(role, &side.id, value, &missing);
                if let Some(given) =
                    ask_value(prompter, role, value, fallback.as_ref()).map_err(refused)?
                {
                    put_answer(role, &side.id, value, given, block, &mut to_fill);
                    asked = true;
                }
            }
        } else if !asking {
            for value in wanted {
                if let Some(found) = suggestion(role, value) {
                    block.put(value, found.clone());
                    suggested.push(format!(
                        "{} {} = {}",
                        role.as_str(),
                        value.name,
                        plain(found)
                    ));
                }
            }
        }
    }
    let mut missing_all = Vec::new();
    for (role, side, block) in [
        (Role::Source, Some(&source_side), &mut source_block),
        (
            Role::Destination,
            destination_side.as_ref(),
            &mut destination_block,
        ),
    ] {
        let Some(side) = side else {
            continue;
        };
        fill_secrets(
            role,
            &side.id,
            if role == Role::Source { kind } else { &side.id },
            &side.schema,
            &side.descriptions,
            block,
            &mut to_fill,
        );
        let (found, missing) = check_block(role, &side.id, &side.schema, &side.descriptions, block);
        problems.extend(found);
        problems.extend(unmatched_expiries(role, block));
        missing_all.extend(missing.iter().map(|value| missing_problem(&side.id, value)));
    }
    problems.extend(missing_all);
    if !problems.is_empty() {
        return Err(problems);
    }
    // Whole tables, new or updated rows, or changes: asked where no flag chose.
    let mut ask_columns = false;
    if asking
        && !source_block.config.contains_key("replication_method")
        && args.cursor.is_empty()
        && database::reads_tables(kind)
        && database::declared_streams(kind, &document).is_empty()
    {
        let offered = database::offers_changes(&source_side.schema);
        match database::ask_reading(prompter, offered)? {
            database::Reading::Tables => {}
            database::Reading::New => {
                ask_columns = true;
                asked = true;
            }
            database::Reading::Changes => {
                source_block
                    .config
                    .insert("replication_method".to_owned(), json!("cdc"));
                asked = true;
            }
        }
    }
    let changes = database::reads_changes(&source_block.config);

    // The manifest, the Pipeline and the files a first Pipeline brings are checked while they are
    // held at their paths: nothing is written before `publish`, and `--plan` writes nothing.
    install::check_path(&args.dir, Path::new("")).map_err(refused)?;
    let manifest_relative = PathBuf::from(format!("manifests/{}/manifest.yaml", source_side.id));
    let manifest_path = args.dir.join(&manifest_relative);
    let beside = downloaded
        .iter()
        .flat_map(|published| published.files.iter().skip(1))
        .map(|file| (manifest_path.with_file_name(&file.name), file.bytes.clone()));
    let held_manifest = clyote_core::candidate::hold(
        std::iter::once((manifest_path.clone(), manifest.bytes.clone())).chain(beside),
    );

    // The streams of an HTTP manifest come from the manifest, read with the defaults the schema
    // gives so its templates render; the file itself repeats only the values the flags gave. A
    // built-in source kind offers the streams its manifest declares; a database declares none, so
    // its tables are the ones named with `--stream`, or chosen at a terminal from those it has.
    let built_in = kind != "manifest";
    let (discovered, offered) = if !built_in {
        let discovery = with_schema_defaults(
            &source_side.schema,
            &source_side.descriptions,
            &source_block.config,
        );
        let loaded = clyote_core::load_source_execution(
            &manifest_path,
            json!({
                "id": id,
                "streams": [],
                "config": discovery,
                "secrets": source_block.secrets,
            }),
        )
        .map_err(|failure| {
            reading::refusal(
                &source_side,
                &document,
                &discovery,
                &source_block.secrets,
                &failure.0,
            )
        })?;
        let discovered = loaded.plan.discover_streams();
        let offered = offered_streams(&discovered).map_err(|message| {
            vec![Problem::new(
                "CLY-MANIFEST-INVALID",
                "source",
                "/extract/source",
                message,
            )]
        })?;
        (discovered, offered)
    } else {
        let declared = database::declared_streams(kind, &document);
        for request in &mut args.stream {
            *request = database::with_namespace(kind, request);
        }
        if args.stream.is_empty() && declared.is_empty() && asking {
            args.stream =
                database::ask_tables(prompter, &source_side.id, &manifest.bytes, &source_block)?;
            asked = true;
        }
        let offered = if args.stream.is_empty() && !declared.is_empty() {
            declared
        } else {
            named_streams(&args.stream)?
        };
        (Vec::new(), offered)
    };
    let default_mode = args
        .mode
        .as_deref()
        .or_else(|| database::only_mode(kind))
        .unwrap_or(if changes {
            "incremental"
        } else {
            "full_refresh"
        });
    let mut chosen = if args.stream.is_empty() {
        choose_all(&offered, default_mode)
    } else {
        choose_named(&offered, &args.stream, default_mode).map_err(|message| {
            vec![Problem::new(
                "CLY-PIPELINE-STREAM-INVALID",
                "pipeline",
                "/extract/streams",
                message,
            )]
        })?
    };
    database::read_streaming_incrementally(
        &document,
        &args.stream,
        args.mode.as_deref(),
        &mut chosen,
    );
    let reads = database::Reads {
        kind,
        changes,
        declared: !database::declared_streams(kind, &document).is_empty(),
        requests: &args.stream,
        mode: args.mode.as_deref(),
        deduped: (args.write_mode.as_deref()).is_some_and(|mode| mode.ends_with("_deduped")),
        ask_columns,
    };
    let read_plan = database::plan_reads(
        &reads,
        &mut chosen,
        &mut args.cursor,
        || database::read_catalog(&source_side.id, &manifest.bytes, &source_block),
        prompter,
    )?;
    // A full refresh reads everything again: appending it would add every row once more each run.
    let write_mode = args.write_mode.clone().unwrap_or_else(|| {
        let full_refresh = chosen.iter().all(|item| item.mode == "full_refresh");
        if replaces_rows && full_refresh {
            "overwrite".to_owned()
        } else {
            "append".to_owned()
        }
    });
    // With `json` only the key and cursor columns are written, which the load takes from the
    // manifest, so the Pipeline writes no schema of its own.
    let keys_only = args.record_as.as_deref() == Some("json");
    // A stream is written with the schema its manifest declares, so the Pipeline repeats none; a
    // stream the manifest gives no schema is written as an open object, which the Pipeline has to
    // say. A destination of one schema for streams that declare several is given it, below.
    let declared: Vec<Option<&Value>> = chosen
        .iter()
        .map(|item| {
            let found = discovered.iter().find(|found| {
                found.name == item.stream.name && found.namespace == item.stream.namespace
            });
            found.and_then(|found| found.json_schema.as_ref())
        })
        .collect();
    let shared = match &destination_side {
        Some(side) if !built_in && !keys_only => one_schema::for_destination(&side.id, &declared)?,
        _ => None,
    };
    let streams: Vec<Value> = chosen
        .iter()
        .zip(&declared)
        .zip(&read_plan.tables)
        .map(|((item, declared), read): ((&Chosen, _), _)| {
            let mut stream = json!({"name": item.stream.name, "sync_mode": item.mode});
            if let Some(namespace) = &item.stream.namespace {
                stream["namespace"] = json!(namespace);
            }
            // A built-in source kind declares no schema for a stream it learns by reading the
            // source: its Pipeline says so once, in `output.schema`, below, because the loader
            // takes no per-stream schema of a built-in kind into an object store.
            if !built_in && !keys_only && shared.is_none() && declared.is_none() {
                stream["schema"] = json!({"type": "object"});
            }
            read.write(&mut stream);
            stream
        })
        .collect();

    let block_of = |id: &str, block: &Block| {
        let mut value = json!({"manifest": id});
        if !block.config.is_empty() {
            value["config"] = Value::Object(block.config.clone());
        }
        if !block.secrets.is_empty() {
            value["secrets"] = Value::Object(written_secrets(block));
        }
        value
    };
    let mut extract = json!({
        "source": block_of(&source_side.id, &source_block),
        "streams": streams,
    });
    if let Some(side) = &destination_side {
        extract["destination"] = block_of(&side.id, &destination_block);
        if let Some(word) = args.record_as.as_deref().filter(|word| *word != "fields") {
            extract["destination"]["record_as"] = json!(word);
        }
        extract["output"] = json!({"write_mode": write_mode});
    } else if args.write_mode.is_some() {
        extract["output"] = json!({"write_mode": write_mode});
    }
    // The key columns a database gave are still needed with `json`: their types are read there.
    if built_in
        && extract.get("output").is_some()
        && (!keys_only || !read_plan.key_columns.is_empty())
    {
        extract["output"]["schema"] = json!({"type": "object"});
        if !read_plan.key_columns.is_empty() {
            extract["output"]["schema"]["properties"] = Value::Object(read_plan.key_columns);
        }
    }
    if let Some(schema) = shared {
        extract["output"]["schema"] = schema;
    }
    let pipeline_relative = format!("pipelines/{id}/pipeline.yaml");

    let mut files = Files::new();
    files.insert(manifest_relative.clone(), manifest.bytes.clone());
    if let Some(published) = &downloaded {
        for file in published.files.iter().skip(1) {
            files.insert(
                manifest_relative.with_file_name(&file.name),
                file.bytes.clone(),
            );
        }
        files.insert(
            manifest_relative.with_file_name(RECORD_FILE),
            published.record.clone(),
        );
    }
    files.insert(
        PathBuf::from(&pipeline_relative),
        render_pipeline(&id, &extract).into_bytes(),
    );
    let mut digest = BodyDigest::new();
    for (name, bytes) in assets::SCHEMAS {
        digest.update(name.as_bytes());
        digest.update(b"\0");
        digest.update(bytes);
        files.insert(PathBuf::from(format!("schemas/{name}")), bytes.to_vec());
    }
    let mut lock = json!({"api_version": clyote_core::product::document::API_VERSION, "clyote_version": env!("CARGO_PKG_VERSION"), "schemas_sha256": digest.finalize_hex(), "manifests": {}});
    let lock_path = args.dir.join("product.lock");
    let mut upgraded = false;
    install::check_path(&args.dir, Path::new("product.lock")).map_err(refused)?;
    if lock_path.exists() {
        let bytes =
            std::fs::read(&lock_path).map_err(|_| refused("product.lock could not be read"))?;
        let existing: Value =
            serde_json::from_slice(&bytes).map_err(|_| refused("product.lock is invalid"))?;
        upgraded = install::from_an_earlier_release(&existing, &lock);
        if !args.force
            && !upgraded
            && ["api_version", install::RELEASE, "schemas_sha256"]
                .iter()
                .any(|key| existing[key] != lock[key])
        {
            return Err(refused(
                "product.lock differs from this binary; use --force to replace generated files",
            ));
        }
        lock["manifests"] = existing
            .get("manifests")
            .filter(|value| value.is_object())
            .cloned()
            .ok_or_else(|| refused("product.lock has no manifests map"))?;
    }
    lock["manifests"][manifest_relative.to_string_lossy().as_ref()] =
        json!(sha256_hex(&manifest.bytes));
    files.insert(
        PathBuf::from("product.lock"),
        format!(
            "{}\n",
            serde_json::to_string_pretty(&lock).expect("a lock serializes")
        )
        .into_bytes(),
    );
    // A project somebody already has keeps its own README.md and .gitattributes, and its
    // .gitignore only gains lines.
    let mut wanted = vec![
        format!("{}/", clyote_core::product::PROJECT_DIRECTORY),
        "pipelines/*/data/".to_owned(),
        // A relative DuckDB path is beside the Pipeline; the last `*` takes its write-ahead log.
        "pipelines/*/*.duckdb*".to_owned(),
        clyote_core::secrets::dotenv::FILE.to_owned(),
    ];
    // A database of another name, or in another folder, has lines of its own.
    if let Some(registered) = destination_side
        .as_ref()
        .and_then(|side| clyote_core::destinations::registered(&side.id))
        && let Some(setting) = registered.contract.database_file_setting()
        && let Some(path) = destination_block
            .config
            .get(setting)
            .and_then(Value::as_str)
    {
        wanted.extend(install::database_ignores(&args.dir, &id, path));
    }
    // A local destination without a path keeps its state and its tables at the project's root.
    if destination_side
        .as_ref()
        .and_then(|side| clyote_core::destinations::registered(&side.id))
        .is_some_and(|registered| registered.contract.keeps_control_on_this_machine())
        && !destination_block.config.contains_key("path")
    {
        wanted.extend(["/control/".to_owned(), "/data/".to_owned()]);
    }
    let ignored = install::with_lines(
        &std::fs::read(args.dir.join(".gitignore")).unwrap_or_default(),
        &wanted,
    );
    files.insert(PathBuf::from(".gitignore"), ignored);
    if !install::has_files_of_its_own(&args.dir) {
        for (name, text) in [
            (".gitattributes", "* text=auto eol=lf\n"),
            ("README.md", README),
        ] {
            files.insert(PathBuf::from(name), text.as_bytes().to_vec());
        }
    }
    install::preflight(&args.dir, &files, &[id.as_str()], args.force, upgraded).map_err(refused)?;
    let held = clyote_core::candidate::hold(
        files
            .iter()
            .map(|(relative, bytes)| (args.dir.join(relative), bytes.clone())),
    );
    crate::commands::load_pipeline_for_source(Some(&args.dir.join(&pipeline_relative)))
        .map_err(|failure| failure.0.iter().map(Problem::of).collect::<Vec<_>>())?;
    drop((held, held_manifest));
    let mut written: Vec<String> = files
        .iter()
        .filter(|(relative, bytes)| {
            std::fs::read(args.dir.join(relative)).ok().as_ref() != Some(*bytes)
        })
        .map(|(relative, _)| relative.to_string_lossy().into_owned())
        .collect();
    written.sort();
    let planned = if args.plan {
        files
            .get(Path::new(&pipeline_relative))
            .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
    } else {
        install::publish(&args.dir, &files).map_err(refused)?;
        None
    };
    let equivalent = asked.then(|| equivalent_command(&args, &source_block, &destination_block));
    let example = database::example_note(kind, &document, &manifest_relative);
    let notes = example
        .filter(|_| manifest.path.is_none())
        .into_iter()
        .collect();
    let experimental =
        source_record::experimental_notice(&manifest.record, &manifest.id, &manifest.bytes);
    // Only of a mode this command chose: one given with `--write-mode` is what was asked for.
    let warnings = destination_side
        .as_ref()
        .filter(|_| args.write_mode.is_none() && replaces_rows && write_mode == "append")
        .and_then(|side| {
            let file = (!built_in).then_some(pipeline_relative.as_str());
            repeats::warning(&side.id, &chosen, file)
        })
        .into_iter()
        .collect();
    let needs_control_place = destination_side
        .as_ref()
        .and_then(|side| clyote_core::destinations::registered(&side.id))
        .is_some_and(|registered| {
            registered
                .contract
                .configured_control_bucket_type()
                .is_some()
        })
        && !destination_block.config.contains_key("control");
    Ok(Done {
        needs_control_place,
        name: id,
        source: source_id,
        destination: args.destination,
        dir: args.dir,
        pipeline: pipeline_relative,
        files: written,
        equivalent,
        write_mode: destination_side.as_ref().map(|_| write_mode),
        suggested,
        changes,
        by_column: !args.cursor.is_empty(),
        notes,
        published_manifest: downloaded.map(|published| (published.id, published.version)),
        experimental,
        warnings,
        planned,
        to_fill,
    })
}

/// The `config` and `secrets` of a source block.
pub(crate) type SourceValues = (Map<String, Value>, Map<String, Value>);

/// The `config` and `secrets` a manifest alone is read with, from `--source-value` and
/// `--source-secret`: checked against its schema as a Pipeline's would be.
pub(crate) fn source_values_of_flags(
    manifest_id: &str,
    document: &Value,
    values: &[String],
    secrets: &[String],
) -> Result<SourceValues, Vec<Problem>> {
    let (given, lacking) = source_flags(manifest_id, document, values, secrets)?;
    if lacking.is_empty() {
        Ok(given)
    } else {
        Err(lacking
            .iter()
            .map(|value| missing_problem(manifest_id, value))
            .collect())
    }
}

/// What the flags give of a manifest's source values, and the values it still asks for. `Err` says
/// what is wrong with what was given, and then also names what is missing.
pub(crate) fn source_flags(
    manifest_id: &str,
    document: &Value,
    values: &[String],
    secrets: &[String],
) -> Result<(SourceValues, Vec<ValueDescription>), Vec<Problem>> {
    let schema = source::schema_of(document).map_err(refused)?;
    let descriptions = values_of(&schema, Role::Source);
    let mut problems = Vec::new();
    let block = read_flags(
        Role::Source,
        manifest_id,
        &descriptions,
        values,
        secrets,
        &mut problems,
    );
    if !problems.is_empty() {
        return Err(problems);
    }
    let (mut problems, lacking) =
        check_block(Role::Source, manifest_id, &schema, &descriptions, &block);
    if !problems.is_empty() {
        problems.extend(
            lacking
                .iter()
                .map(|value| missing_problem(manifest_id, value)),
        );
        return Err(problems);
    }
    let config = with_schema_defaults(&schema, &descriptions, &block.config);
    Ok(((config, block.secrets), lacking))
}

/// The streams a built-in source kind offers: the ones named, each able to run in either mode.
fn named_streams(requests: &[String]) -> Result<Vec<Offered>, Vec<Problem>> {
    if requests.is_empty() {
        return Err(vec![Problem::new(
            "CLY-PIPELINE-STREAM-INVALID",
            "pipeline",
            "/extract/streams",
            "This source type lists its streams only by reading the source: name each one with --stream.",
        )]);
    }
    Ok(requests
        .iter()
        .map(|request| {
            let name = match request.rsplit_once(':') {
                Some((name, "full_refresh" | "incremental")) => name,
                _ => request.as_str(),
            };
            let (namespace, bare) = match name.split_once('/') {
                Some((namespace, bare)) => (Some(namespace.to_owned()), bare),
                None => (None, name),
            };
            Offered {
                name: bare.to_owned(),
                namespace,
                modes: vec!["full_refresh".to_owned(), "incremental".to_owned()],
            }
        })
        .collect())
}

fn offered_streams(
    streams: &[clyote_core::execution::DiscoveredStream],
) -> Result<Vec<Offered>, String> {
    let value = serde_json::to_value(streams).map_err(|_| "could not read static streams")?;
    let streams = value.as_array().expect("streams serialize as a list");
    if streams.is_empty() {
        return Err("the manifest declares no static streams".into());
    }
    streams
        .iter()
        .map(|stream| {
            Ok(Offered {
                name: stream["name"]
                    .as_str()
                    .ok_or("stream has no name")?
                    .to_owned(),
                namespace: stream["namespace"].as_str().map(str::to_owned),
                modes: stream["supported_sync_modes"]
                    .as_array()
                    .ok_or("stream has no modes")?
                    .iter()
                    .filter_map(|mode| mode.as_str().map(str::to_owned))
                    .collect(),
            })
        })
        .collect()
}

/// One YAML document a person can edit: the editor modeline for the Pipeline schema, the version
/// line, the kind, the id and, after a blank line, the `extract` block, in block style and in one
/// fixed order so the bytes are reproducible.
pub(super) fn render_pipeline(id: &str, extract: &Value) -> String {
    let mut yaml = String::from(
        "# yaml-language-server: $schema=../../schemas/clyote-pipeline.schema.json\napi_version: clyote/v1\nkind: pipeline\n",
    );
    yaml::pipeline_lines(&json!({"id": id}), &mut yaml);
    yaml.push('\n');
    yaml::pipeline_lines(&json!({"extract": extract}), &mut yaml);
    yaml
}

/// `text` as one word of a shell command.
pub(crate) fn quote(text: &str) -> String {
    if !text.is_empty()
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_@%+=:,./-".contains(c))
    {
        text.to_owned()
    } else {
        format!("'{}'", text.replace('\'', "'\\''"))
    }
}

/// The dotted leaves of a config map, as `name=value` flag texts.
fn leaves(map: &Map<String, Value>, prefix: &str, out: &mut Vec<String>) {
    for (key, value) in map {
        let name = if prefix.is_empty() {
            key.clone()
        } else {
            format!("{prefix}.{key}")
        };
        match value {
            Value::Object(inner) => leaves(inner, &name, out),
            Value::String(text) => out.push(format!("{name}={text}")),
            other => out.push(format!("{name}={other}")),
        }
    }
}

/// The flags command that gives the answers a terminal run collected, so the next run needs no terminal.
fn equivalent_command(args: &CreateArgs, source: &Block, destination: &Block) -> String {
    let mut parts = vec![
        "clyote create pipeline".to_owned(),
        quote(args.name.as_deref().unwrap_or_default()),
        format!(
            "--source {}",
            quote(args.source.as_deref().unwrap_or_default())
        ),
    ];
    if let Some(id) = &args.destination {
        parts.push(format!("--destination {}", quote(id)));
    }
    for (flag, block, secrets) in [
        ("--source-value", source, false),
        ("--source-secret", source, true),
        ("--destination-value", destination, false),
        ("--destination-secret", destination, true),
    ] {
        let mut texts = Vec::new();
        if secrets {
            for (name, reference) in &block.secrets {
                texts.push(format!("{name}={}", reference.as_str().unwrap_or_default()));
            }
        } else {
            leaves(&block.config, "", &mut texts);
        }
        for text in texts {
            parts.push(format!("{flag} {}", quote(&text)));
        }
        if secrets {
            for (name, date) in &block.expires {
                parts.push(format!(
                    "{flag}-expires {}",
                    quote(&format!("{name}={date}"))
                ));
            }
        }
    }
    for stream in &args.stream {
        parts.push(format!("--stream {}", quote(stream)));
    }
    if let Some(mode) = &args.mode {
        parts.push(format!("--mode {mode}"));
    }
    for cursor in &args.cursor {
        parts.push(format!("--cursor {}", quote(cursor)));
    }
    if let Some(mode) = &args.write_mode {
        parts.push(format!("--write-mode {mode}"));
    }
    if let Some(word) = &args.record_as {
        parts.push(format!("--record-as {word}"));
    }
    if args.dir != Path::new(".") {
        parts.push(format!("--dir {}", quote(&args.dir.to_string_lossy())));
    }
    if args.force {
        parts.push("--force".to_owned());
    }
    parts.push("--yes".to_owned());
    parts.join(" ")
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/pipeline/create/tests.rs"]
mod tests;
