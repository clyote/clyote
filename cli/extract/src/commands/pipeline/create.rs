//! `clyote create pipeline`: connect a source to a destination, from flags and from what each
//! manifest's `config_schema` says must be filled. At a terminal it asks for what is missing
//! (`guided`), and it writes the source's manifest first when the source is an OpenAPI document or
//! the address of an API.
//!
//! Every refusal happens before a file is written: the Pipeline is loaded as `validate` loads it
//! while the files are held in memory at their paths, and only then are they installed. With
//! `--plan` nothing is written.
use super::install;
use super::interactive::{Prompter, Stepping, Terminal};
use super::selection::{Chosen, Offered, choose_all, choose_named};
use super::{Files, Problem, print_problems, yaml};
mod alone;
mod by_id;
pub(in crate::commands) mod credentials;
mod database;
mod fill;
mod flags;
mod guided;
mod keys;
mod offered;
mod one_schema;
mod only_new;
mod product_lock;
mod reading;
mod repeats;
mod said;
mod told;
pub(crate) use alone::{Alone, SourceAlone, SourceRequest, source_alone};
use fill::{
    ToFill, ask_value, database_file, fallback, fill_secrets, named_to_fill, put_answer,
    read_expiries, suggestion, unmatched_expiries, written_secrets,
};
use flags::{Block, check_block, choices, missing_problem, plain, read_flags, typed};
pub(crate) use flags::{source_flags, source_values_of_flags};
pub(crate) use guided::{split_url, stream_name_of};
use offered::{named_streams, offered_streams};
use reading::with_schema_defaults;
pub(crate) use said::quote;
use said::{equivalent_command, leaves, so_far};
use told::{plan_summary, summary, summary_steps};

use crate::commands::project_dir;
use crate::commands::{
    assets,
    source::{self, SourceManifest},
    source_index::{Published, RECORD_FILE},
    source_record,
    values::{Role, ValueDescription, values_of},
};
use clyote_core::{official::Official, valid_document_id};
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::pipeline_arg::flat_pipelines;
use clyote_runtime::view;
use serde_json::{Value, json};
use std::{
    io::IsTerminal,
    path::{Path, PathBuf},
    process::ExitCode,
};

const WRITE_MODES: [&str; 4] = ["append", "overwrite", "append_deduped", "overwrite_deduped"];
const RECORD_AS: [&str; 3] = ["json", "fields", "flat"];

#[derive(clap::Args, Clone, Debug)]
pub(crate) struct CreateArgs {
    /// The Pipeline's id and folder name. It names the state, so it is chosen, never derived.
    #[arg(value_name = "PIPELINE")]
    name: Option<String>,
    /// Where the rows come from: an OpenAPI document or the address of one list of an API, as
    /// --from-openapi and --url take them, or a manifest id `list manifests` shows, or `official:id@x.y.z` for one version of a published one, which is what the Pipeline then names. One the project lacks is downloaded to `manifests/official/` and pinned in `product.lock`.
    #[arg(long, conflicts_with_all = ["from_openapi", "url"])]
    source: Option<String>,
    /// An OpenAPI 3 document, a file or an `https://` URL: its manifest is written first.
    #[arg(long = "from-openapi", value_name = "FILE|URL")]
    from_openapi: Option<String>,
    /// The URL of one list of an API, with --stream NAME, or its base URL, with --stream NAME=PATH:
    /// the manifest is written first. With --from-openapi: the base URL of the API, where the
    /// document names no https server.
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
    /// A destination id `list destinations` shows as available; `local` when none is given and
    /// nothing is asked. `none` writes a Pipeline that only reads: `validate`, `check`, `sample`
    /// and `list streams`.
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
    /// The `NAME=PATH` given with --url, of which `stream` keeps the name: the command that says
    /// the same again needs both.
    #[arg(skip)]
    stream_path: Option<String>,
    /// Select every static stream (also the default).
    #[arg(long, conflicts_with = "stream")]
    all: bool,
    /// The sync mode of a selected stream that names none. Default full_refresh; incremental for files and with replication_method=cdc.
    #[arg(long, value_parser = ["full_refresh", "incremental"])]
    mode: Option<String>,
    /// Read a database table by a column, only new or updated rows: NAME=COLUMN, with `:datetime` or `:incrementing` when the source cannot be read now. Repeatable.
    #[arg(long = "cursor", value_name = "NAME=COLUMN")]
    cursor: Vec<String>,
    /// How the destination takes the records; one of the destination's `write_modes`. Default: an incremental stream with a primary key is append_deduped, where the destination has it; overwrite when every stream is a full refresh and the destination has it; else append.
    #[arg(long, value_parser = WRITE_MODES)]
    write_mode: Option<String>,
    /// How a record becomes the columns of its table. Default fields: one for each field, objects as JSON.
    #[arg(long, value_parser = RECORD_AS)]
    record_as: Option<String>,
    /// The project: the directory that holds `manifests/` and `pipelines/`. Without it, the current folder when it is a project, else your own folder, `~/.clyote`. No git command is run.
    #[arg(id = "dir", long = "dir", value_name = "DIR")]
    given_dir: Option<PathBuf>,
    /// Where the files are written: `--dir`, else as [`project_dir::unsaid`] says.
    #[arg(skip)]
    dir: PathBuf,
    /// Whether they go to the folder of one's own because nobody said where.
    #[arg(skip)]
    own: bool,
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
    /// Set for `--source` with no Pipeline, which is [`prepare`] alone.
    #[arg(skip)]
    alone: Option<Alone>,
    /// What a sample of the same source was given, when a person is there to be offered it.
    #[arg(skip)]
    from_sample: Option<alone::FromSample>,
}

/// What a successful run reports.
struct Done {
    name: String,
    source: String,
    destination: Option<String>,
    dir: PathBuf,
    /// The files are in the folder of one's own, as `--dir` was not given and this is no project.
    own: bool,
    pipeline: String,
    files: Vec<String>,
    equivalent: Option<String>,
    /// How the destination takes the records, when there is a destination.
    write_mode: Option<String>,
    /// The streams written `append_deduped` on their own, where `write_mode` is not that.
    keyed: Vec<String>,
    /// The streams written `overwrite` on their own, as they are read in full beside others.
    replaced: Vec<String>,
    /// Whether a stream is left that takes `write_mode`.
    rest: bool,
    /// The full path of the database file that will hold the rows, for a destination that is one.
    database: Option<String>,
    /// The values taken from what the destination suggests, without a question.
    suggested: Vec<String>,
    /// The source reads only what changed: each change is a row.
    changes: bool,
    /// A table is read by a column: each run takes its new and updated rows.
    by_column: bool,
    /// What is left for a person to do in the files.
    notes: Vec<String>,
    /// For a Pipeline with no destination: the command that writes it again with one.
    destination_command: Option<String>,
    /// The published manifest this command brought into the project: its id and version.
    published_manifest: Option<(String, String)>,
    /// The manifest of the source, relative to the project.
    manifest: String,
    /// What the Pipeline names as its source manifest, when it names a file of the project.
    source_manifest: Option<by_id::Reported>,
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

/// What [`prepare`] worked out and holds in memory: nothing of it is in the project yet.
struct Prepared {
    /// The report, but for the files, which [`write`] lists.
    done: Done,
    files: Files,
    /// The manifest of the source: where it is in the project, its bytes and its key in
    /// `product.lock`.
    manifest_relative: PathBuf,
    manifest: Vec<u8>,
    lock_key: String,
    official: Option<Official>,
    downloaded: Option<Published>,
    force: bool,
    plan: bool,
}

impl CreateArgs {
    /// Says where the files are written, when nothing has.
    fn settle_dir(&mut self) {
        if self.dir.as_os_str().is_empty() {
            self.own = self.given_dir.is_none() && project_dir::is_own(&project_dir::unsaid());
            self.dir = self.given_dir.clone().unwrap_or_else(project_dir::unsaid);
        }
    }
}

pub(crate) fn run(mut args: CreateArgs, json: bool) -> ExitCode {
    args.settle_dir();
    let terminal = std::io::stdin().is_terminal();
    // Offered to a person alone: without one, the same flags write the same files.
    if terminal
        && !args.yes
        && !json
        && let Some(asked) = &args.source
    {
        args.from_sample = crate::commands::samples::source::remembered(asked, &args.dir)
            .map(|(day, given)| alone::FromSample { day, given });
    }
    let mut at_terminal = Terminal;
    let mut stepping = Stepping::new(&mut at_terminal);
    // Once more for each step back: nothing is written before the last question is answered.
    let outcome = loop {
        let outcome = create(args.clone(), &mut stepping, terminal);
        if !stepping.again() {
            break outcome;
        }
    };
    match outcome {
        Ok(done) => {
            if json {
                let mut report = serde_json::json!({
                    "schema_version": 1,
                    "pipeline": done.pipeline,
                    "files": done.files,
                    "equivalent_command": done.equivalent,
                });
                if let Some(database) = &done.database {
                    report["database"] = json!(database);
                }
                if done.own {
                    report["dir"] = json!(done.dir);
                }
                if !done.warnings.is_empty() {
                    report["warnings"] = json!(done.warnings);
                }
                if let Some((id, version)) = &done.published_manifest {
                    report["published_manifest"] = json!({
                        "id": id,
                        "version": version,
                        "path": done.manifest,
                    });
                }
                if let Some(source_manifest) = &done.source_manifest {
                    report["source_manifest"] = json!(source_manifest);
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
                // Where, before anything else: nobody said it.
                if done.own {
                    clyote_runtime::outln!("{}", told::own_folder_line(&done));
                } else if args.given_dir.is_none()
                    && let Some(line) = told::above_line(&done)
                {
                    clyote_runtime::outln!("{line}");
                }
                if let Some(command) = &done.equivalent {
                    clyote_runtime::outln!("The same without questions:\n  {command}");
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
            if !json && let Some(command) = stepping.so_far() {
                eprintln!("\nThe answers so far, as a command to run again:\n  {command}");
            }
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

fn refused(message: impl Into<String>) -> Vec<Problem> {
    vec![Problem::new(
        "CLY-PIPELINE-WRITE-REFUSED",
        "pipeline",
        "",
        message,
    )]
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
    args: CreateArgs,
    prompter: &mut dyn Prompter,
    terminal: bool,
) -> Result<Done, Vec<Problem>> {
    let prepared = prepare(args, prompter, terminal)?;
    write(prepared, prompter)
}

/// Everything of `create pipeline` up to the files, which are held in memory and loaded as
/// `validate` loads them.
fn prepare(
    mut args: CreateArgs,
    prompter: &mut dyn Prompter,
    terminal: bool,
) -> Result<Prepared, Vec<Problem>> {
    if args.interactive && !terminal {
        return Err(vec![Problem::new(
            "CLY-PIPELINE-INTERACTIVE-REFUSED",
            "pipeline",
            "",
            "--interactive needs a terminal on stdin.",
        )]);
    }
    args.settle_dir();
    let asking = !args.yes && terminal;
    let alone = args.alone.clone();
    let from_sample = args.from_sample.clone().filter(|_| asking);
    let mut said_from_sample = false;
    let (id, mut asked) = guided::name(&args, prompter, asking)?;
    let named_at_terminal = asked;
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
    // A source with no Pipeline reads that of the current folder, and with no project there, also
    // that of the folder of one's own.
    match std::env::current_dir().ok().filter(|_| alone.is_some()) {
        Some(here) => {
            let project = clyote_runtime::pipeline_arg::project_root();
            let outside = project.is_none();
            clyote_core::secrets::dotenv::pin_for_source(
                &project
                    .filter(|project| !project.as_os_str().is_empty())
                    .unwrap_or(here),
                outside,
            );
        }
        None => clyote_core::secrets::dotenv::pin(&args.dir),
    }
    // Refused before any question, as the installation would refuse it at the end.
    if alone.is_none() && args.dir.join("pipelines").join(&id).exists() && !args.force {
        return Err(refused(format!(
            "pipeline {id} already exists; choose another name, or add --force to write its files again, which loses the edits made to them"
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
    let none = Block::default();
    prompter.keep(so_far(&args, None, &none, &none));
    // The source: a manifest of the bundle, a source type, the published manifest of the id, or one
    // drafted now. The bundle's own manifest wins. Under the id of a source type, a manifest of
    // another kind would make the id mean two things, so it is refused until one is renamed.
    let (origin, chosen_at_terminal) = guided::origin(&args, &id, prompter, asking)?;
    // Stepped back from the question of what an address is: nothing is read from it.
    if prompter.abandoned() {
        return Err(Vec::new());
    }
    asked |= chosen_at_terminal;
    prompter.keep(so_far(&args, Some(&origin), &none, &none));
    let mut to_fill = Vec::new();
    // The version of the registry this command downloaded, to be written with the pipeline.
    let mut downloaded = None;
    let (mut official, mut source_warning) = (None, None);
    // The folder the manifest was read from, when it is a file.
    let mut from = None;
    let (source_id, manifests) = match &origin {
        guided::Origin::Manifest(asked_source) => {
            // A source read alone takes what the project has, with no question of which.
            let at_terminal: Option<&mut dyn Prompter> = if asking && alone.is_none() {
                Some(&mut *prompter)
            } else {
                None
            };
            let named = by_id::manifests_of(&args.dir, asked_source, at_terminal, alone.as_ref())?;
            (downloaded, official, source_warning, from) =
                (named.downloaded, named.official, named.warning, named.from);
            (named.id, named.manifests)
        }
        drafted => {
            let drafted = guided::draft(&mut args, &id, drafted, prompter, asking)?;
            asked |= drafted.asked;
            to_fill.extend(drafted.to_fill);
            (id.clone(), vec![drafted.manifest])
        }
    };
    // With its version, for the command that says the same again.
    args.source = Some(
        official
            .as_ref()
            .map_or_else(|| source_id.clone(), Official::key),
    );
    let manifest: &SourceManifest = manifests
        .iter()
        .find(|manifest| manifest.id == source_id)
        .ok_or_else(|| {
            source::not_built(&source_id)
                .map_or_else(|| by_id::no_such_manifest(""), type_not_compiled)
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
    // `none` writes a Pipeline with no destination, as that answer to the question does.
    let without_destination = args.destination.as_deref() == Some("none");
    if without_destination {
        args.destination = None;
    }
    // Without questions, what the question offers is taken, and said. What configures a
    // destination names it.
    let defaulted = !without_destination
        && !asking
        && alone.is_none()
        && args.destination.is_none()
        && args.record_as.is_none()
        && args.destination_value.is_empty()
        && args.destination_secret.is_empty()
        && args.destination_secret_expires.is_empty();
    if defaulted {
        args.destination = guided::offered_destination().map(str::to_owned);
    }
    let destination_asked = !without_destination && args.destination.is_none() && asking;
    if destination_asked {
        args.destination = guided::destination(prompter)?;
        asked |= args.destination.is_some();
        // What a drafted source was given is in the flags by now: the answers so far keep it.
        let mut given = read_flags(
            Role::Source,
            &source_side.id,
            &source_side.descriptions,
            &args.source_value,
            &args.source_secret,
            &mut Vec::new(),
        );
        read_expiries(
            Role::Source,
            &args.source_secret_expires,
            &mut given,
            &mut Vec::new(),
        );
        prompter.keep(so_far(&args, Some(&origin), &given, &none));
    }
    let (mut replaces_rows, mut dedupes) = (false, false);
    let destination_side = match &args.destination {
        None => None,
        Some(id) => {
            let entry = clyote_core::destinations::catalog_entry(id)
                .ok_or_else(|| by_id::no_such_destination(id))?;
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
            dedupes = modes.contains(&"append_deduped");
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
        let sampled = from_sample.as_ref().filter(|_| role == Role::Source);
        let wanted: Vec<&ValueDescription> = side
            .descriptions
            .iter()
            .filter(|value| !block.holds(value))
            .filter(|value| {
                missing.iter().any(|lacking| lacking.name == value.name)
                    || (args.interactive && value.default.is_none())
                    || sampled.is_some_and(|sample| sample.of(value).is_some())
            })
            // A source read alone asks for the secret itself, below, never for a reference.
            .filter(|value| alone.is_none() || !value.secret)
            .collect();
        let offers =
            sampled.is_some_and(|sample| wanted.iter().any(|value| sample.of(value).is_some()));
        if asking && (!wanted.is_empty()) && (args.interactive || offers || !missing.is_empty()) {
            for value in wanted {
                let remembered = sampled.and_then(|sample| {
                    let remembered = sample.of(value)?;
                    sample.say(prompter, &mut said_from_sample);
                    Some(remembered)
                });
                let fallback = remembered
                    .or_else(|| fallback(role, &side.id, value, &missing))
                    .or_else(|| database_file(role, &side.id, value, &id));
                if let Some(given) =
                    ask_value(prompter, role, value, fallback.as_ref()).map_err(refused)?
                {
                    let block = match role {
                        Role::Source => &mut source_block,
                        Role::Destination => &mut destination_block,
                    };
                    put_answer(role, &side.id, value, given, block, &mut to_fill);
                    asked = true;
                    prompter.keep(so_far(
                        &args,
                        Some(&origin),
                        &source_block,
                        &destination_block,
                    ));
                }
            }
        } else if !asking {
            let block = match role {
                Role::Source => &mut source_block,
                Role::Destination => &mut destination_block,
            };
            for value in wanted {
                // What the question would offer: the database file is named after the Pipeline.
                let offered = suggestion(role, value).cloned().or_else(|| {
                    database_file(role, &side.id, value, &id).filter(|_| value.required)
                });
                if let Some(found) = offered {
                    suggested.push(format!(
                        "{} {} = {}",
                        role.as_str(),
                        value.name,
                        plain(&found)
                    ));
                    block.put(value, found);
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
        named_to_fill(role, block, &mut to_fill);
        let (found, missing) = check_block(role, &side.id, &side.schema, &side.descriptions, block);
        problems.extend(found);
        problems.extend(unmatched_expiries(role, block));
        missing_all.extend(missing.iter().map(|value| missing_problem(&side.id, value)));
    }
    problems.extend(missing_all);
    if !problems.is_empty() {
        return Err(problems);
    }
    if let Some(alone) = &alone {
        // Before the source is read: a database's tables need the secret.
        if asking {
            alone::ask_secrets(&source_side.id, &to_fill, prompter);
        }
        alone::from_current_folder(kind, &alone.project, &mut source_block);
        alone::check_addresses(&source_block)?;
    }
    // Whole tables, new or updated rows, or changes: asked where no flag chose.
    let mut ask_columns = false;
    if asking
        && alone.is_none()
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
        prompter.keep(so_far(
            &args,
            Some(&origin),
            &source_block,
            &destination_block,
        ));
    }
    let changes = database::reads_changes(&source_block.config);

    // The manifest, the Pipeline and the files a first Pipeline brings are checked while they are
    // held at their paths: nothing is written before `publish`, and `--plan` writes nothing.
    if alone.is_none() {
        install::check_path(&args.dir, Path::new("")).map_err(refused)?;
    }
    // Where the files are held: the project, or the folder of a source read alone.
    let root = alone
        .as_ref()
        .map_or_else(|| args.dir.clone(), |alone| alone.root.clone());
    let manifest_relative = PathBuf::from(official.as_ref().map_or_else(
        || format!("manifests/{}/manifest.yaml", source_side.id),
        Official::manifest,
    ));
    let manifest_path = root.join(&manifest_relative);
    // What the manifest keeps beside it, which the folder of a source read alone does not have.
    let mut copied = Files::new();
    if alone.is_some()
        && let (Some(from), Some(folder)) = (&from, manifest_relative.parent())
    {
        alone::files_beside(&from.join(folder), folder, &mut copied);
        copied.remove(&manifest_relative);
    }
    let beside = downloaded
        .iter()
        .flat_map(|published| published.files.iter().skip(1))
        .map(|file| (manifest_path.with_file_name(&file.name), file.bytes.clone()))
        .chain(
            copied
                .iter()
                .map(|(relative, bytes)| (root.join(relative), bytes.clone())),
        );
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
        if args.stream.is_empty()
            && declared.is_empty()
            && let Some(sample) = &from_sample
            && !sample.given.streams.is_empty()
            && sample.streams_wanted(prompter, &mut said_from_sample)
        {
            args.stream = sample.given.streams.clone();
            asked = true;
        }
        if args.stream.is_empty() && declared.is_empty() && asking && alone.is_none() {
            args.stream =
                database::ask_tables(prompter, &source_side.id, &manifest.bytes, &source_block)?;
            asked = true;
            prompter.keep(so_far(
                &args,
                Some(&origin),
                &source_block,
                &destination_block,
            ));
        }
        let offered = if args.stream.is_empty() && !declared.is_empty() {
            declared
        } else {
            named_streams(&args.stream)?
        };
        (Vec::new(), offered)
    };
    // The sample of an API may have read fewer streams than it has.
    if !built_in
        && args.stream.is_empty()
        && let Some(sample) = &from_sample
        && !sample.given.streams.is_empty()
        && sample.given.streams.len() < offered.len()
        && sample.streams_wanted(prompter, &mut said_from_sample)
    {
        args.stream = sample.given.streams.clone();
        asked = true;
    }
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
    // Whether each stream of the Pipeline may say a write mode of its own.
    let per_stream = destination_side
        .as_ref()
        .and_then(|side| clyote_core::destinations::registered(&side.id))
        .is_some_and(|registered| {
            registered
                .contract
                .allowed_fields()
                .contains(&"stream_overrides")
        });
    // Asked of a person who answers the questions and chose no mode; a database has its own.
    let mut answered_new = false;
    let walking = asking
        && (named_at_terminal || chosen_at_terminal || destination_asked || args.interactive);
    if walking
        && !built_in
        && args.mode.is_none()
        && !args.stream.iter().any(|request| request.contains(':'))
    {
        let can: Vec<usize> = (0..chosen.len())
            .filter(|index| {
                let modes = &chosen[*index].stream.modes;
                chosen[*index].mode != "incremental"
                    && modes.iter().any(|mode| mode == "incremental")
            })
            .collect();
        let others = if args.write_mode.is_some() {
            "The others are read in full on each run."
        } else if per_stream && replaces_rows {
            "The others are read in full on each run, and their rows replaced."
        } else {
            "With `new`, this pipeline takes only these; the command for the others is printed at the end."
        };
        if !can.is_empty() && guided::only_new(prompter, &chosen, &can, others)? {
            for index in &can {
                chosen[*index].mode = "incremental".to_owned();
            }
            // The command that says the same without questions.
            for (request, item) in args.stream.iter_mut().zip(&chosen) {
                request.push(':');
                request.push_str(&item.mode);
            }
            args.mode = Some("incremental".to_owned());
            answered_new = true;
            asked = true;
            prompter.keep(so_far(
                &args,
                Some(&origin),
                &source_block,
                &destination_block,
            ));
        }
    }
    let reads = database::Reads {
        kind,
        changes,
        declared: !database::declared_streams(kind, &document).is_empty(),
        requests: &args.stream,
        mode: args.mode.as_deref(),
        deduped: (args.write_mode.as_deref()).is_some_and(|mode| mode.ends_with("_deduped")),
        cursor_ranks: !clyote_core::sources::reads_oldest_first(kind),
        // Changes of a log are kept each: a key would hide all but the last.
        keys_wanted: args.write_mode.is_none() && dedupes && !changes,
        ask_columns,
    };
    let mut read_plan = database::plan_reads(
        &reads,
        &mut chosen,
        &mut args.cursor,
        || database::read_catalog(&source_side.id, &manifest.bytes, &source_block),
        prompter,
    )?;
    let deduped = reads.deduped;
    // Only what is new never appends a stream that is read in full.
    let (replaced, left_out) = if changes {
        (Vec::new(), None)
    } else {
        only_new::settle(
            &mut args,
            &id,
            &mut chosen,
            &mut read_plan.tables,
            per_stream && replaces_rows,
            answered_new,
            |other| equivalent_command(other, Some(&origin), &source_block, &destination_block),
        )
    };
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
    let found: Vec<Option<&clyote_core::execution::DiscoveredStream>> = chosen
        .iter()
        .map(|item| {
            discovered.iter().find(|found| {
                found.name == item.stream.name && found.namespace == item.stream.namespace
            })
        })
        .collect();
    let declared: Vec<Option<&Value>> = found
        .iter()
        .map(|found| found.and_then(|found| found.json_schema.as_ref()))
        .collect();
    let shared = match &destination_side {
        Some(side) if !built_in && !keys_only => one_schema::for_destination(&side.id, &declared)?,
        _ => None,
    };
    // The Pipeline in which the streams at `keyed` keep one row for each primary key.
    let extract_with = |keyed: &[usize]| {
        // One write mode for all of them, when all are keyed; else each says its own.
        let every = !keyed.is_empty() && keyed.len() == chosen.len();
        let mut columns = read_plan.key_columns.clone();
        let streams: Vec<Value> = chosen
            .iter()
            .zip(&declared)
            .zip(&read_plan.tables)
            .enumerate()
            .map(
                |(index, ((item, declared), read)): (_, ((&Chosen, _), _))| {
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
                    if keyed.contains(&index) {
                        columns.extend(read.wanted_columns().clone());
                        read.write(&mut stream);
                        if !every {
                            stream["write_mode"] = json!("append_deduped");
                        }
                    } else if deduped {
                        read.write(&mut stream);
                    } else {
                        read.without_key().write(&mut stream);
                    }
                    if replaced.contains(&index) {
                        stream["write_mode"] = json!("overwrite");
                    }
                    stream
                },
            )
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
        let written_mode = if every { "append_deduped" } else { &write_mode };
        let mut extract = json!({
            "source": block_of(args.source.as_deref().unwrap_or(&source_side.id), &source_block),
            "streams": streams,
        });
        if let Some(side) = &destination_side {
            extract["destination"] = block_of(&side.id, &destination_block);
            if let Some(word) = args.record_as.as_deref().filter(|word| *word != "fields") {
                extract["destination"]["record_as"] = json!(word);
            }
            extract["output"] = json!({"write_mode": written_mode});
        } else if args.write_mode.is_some() {
            extract["output"] = json!({"write_mode": written_mode});
        }
        // The key columns a database gave are still needed with `json`: their types are read there.
        if built_in && extract.get("output").is_some() && (!keys_only || !columns.is_empty()) {
            extract["output"]["schema"] = json!({"type": "object"});
            if !columns.is_empty() {
                extract["output"]["schema"]["properties"] = Value::Object(columns);
            }
        }
        if let Some(schema) = shared.clone() {
            extract["output"]["schema"] = schema;
        }
        extract
    };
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
    files.extend(copied);
    for (name, bytes) in assets::SCHEMAS {
        files.insert(PathBuf::from(format!("schemas/{name}")), bytes.to_vec());
    }
    let lock_key = official.as_ref().map_or_else(
        || manifest_relative.to_string_lossy().into_owned(),
        Official::key,
    );
    // A source read alone keeps the pins of where its manifest came from.
    let pinned_in = match (&alone, &from) {
        (Some(_), Some(from)) => from,
        _ => &root,
    };
    let (lock, upgraded) =
        product_lock::with_manifest(pinned_in, args.force, &lock_key, &manifest.bytes)?;
    files.insert(
        PathBuf::from("product.lock"),
        crate::commands::official::lock_with_pins(
            lock,
            pinned_in,
            official.as_ref(),
            downloaded.as_ref(),
        ),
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
    // The folder of one's own is no repository: it gets what the load reads and nothing else.
    if !args.own {
        let ignored = install::with_lines(
            &std::fs::read(args.dir.join(".gitignore")).unwrap_or_default(),
            &wanted,
        );
        files.insert(PathBuf::from(".gitignore"), ignored);
    }
    if !args.own && !install::has_files_of_its_own(&args.dir) {
        for (name, text) in [
            (".gitattributes", "* text=auto eol=lf\n"),
            ("README.md", README),
        ] {
            files.insert(PathBuf::from(name), text.as_bytes().to_vec());
        }
    }
    // A source read alone holds what the load reads, and nothing a project keeps for a person.
    if alone.is_some() {
        files.retain(|relative, _| {
            relative.starts_with("manifests") || relative == Path::new("product.lock")
        });
    }
    // Every file, with the Pipeline in which the streams at `keyed` keep one row for each key, and
    // the same files loaded as `validate` loads them.
    let with_pipeline = |keyed: &[usize]| {
        let mut all = files.clone();
        all.insert(
            PathBuf::from(&pipeline_relative),
            render_pipeline(&id, &extract_with(keyed)).into_bytes(),
        );
        all
    };
    let loaded = |all: &Files| {
        let held = clyote_core::candidate::hold(
            all.iter()
                .map(|(relative, bytes)| (root.join(relative), bytes.clone())),
        );
        let outcome =
            crate::commands::load_pipeline_for_source(Some(&root.join(&pipeline_relative)));
        (held, outcome.map(drop))
    };
    let shown_names = |indexes: &[usize]| -> Vec<String> {
        indexes
            .iter()
            .map(|index| match &chosen[*index].stream.namespace {
                Some(namespace) => format!("{namespace}/{}", chosen[*index].stream.name),
                None => chosen[*index].stream.name.clone(),
            })
            .collect()
    };
    let may_dedup = args.write_mode.is_none() && dedupes && !changes;
    let incremental: Vec<usize> = (0..chosen.len())
        .filter(|index| may_dedup && chosen[*index].mode == "incremental")
        .collect();
    let key_of = |index: usize| {
        if built_in && read_plan.tables[index].keyed() {
            keys::Key::Usable
        } else if built_in && read_plan.tables[index].unkept() {
            keys::Key::Unusable
        } else if built_in {
            keys::Key::Absent
        } else {
            found[index].map_or(keys::Key::Absent, keys::of_manifest)
        }
    };
    let mut keyed: Vec<usize> = incremental
        .iter()
        .copied()
        .filter(|index| key_of(*index) == keys::Key::Usable)
        .collect();
    let mut unkept: Vec<usize> = incremental
        .iter()
        .copied()
        .filter(|index| key_of(*index) == keys::Key::Unusable)
        .collect();
    let mut held_back = None;
    if !per_stream && !keyed.is_empty() && keyed.len() != chosen.len() {
        let others: Vec<usize> = (0..chosen.len())
            .filter(|index| !keyed.contains(index))
            .collect();
        held_back = Some(keys::held_back(&shown_names(&keyed), &shown_names(&others)));
        keyed.clear();
    }
    // The loader has the last word on what `append_deduped` takes: a stream it refuses is
    // appended. A Pipeline that is wrong for another reason is refused below, as written.
    if !keyed.is_empty() && loaded(&with_pipeline(&keyed)).1.is_err() {
        let mut taken = keyed.clone();
        if per_stream {
            taken.retain(|index| loaded(&with_pipeline(&[*index])).1.is_ok());
        }
        if !per_stream || loaded(&with_pipeline(&taken)).1.is_err() {
            taken.clear();
        }
        unkept.extend(keyed.iter().filter(|index| !taken.contains(index)));
        unkept.sort_unstable();
        keyed = taken;
    }
    let files = with_pipeline(&keyed);
    let every = !keyed.is_empty() && keyed.len() == chosen.len();
    if alone.is_none() {
        install::preflight(&args.dir, &files, &[id.as_str()], args.force, upgraded)
            .map_err(refused)?;
    }
    let (held, outcome) = loaded(&files);
    outcome.map_err(|failure| failure.0.iter().map(Problem::of).collect::<Vec<_>>())?;
    drop((held, held_manifest));
    // A source written from an address or a document is said with it: its id means nothing in
    // another folder.
    let drafted_from = (!matches!(origin, guided::Origin::Manifest(_))).then_some(&origin);
    let equivalent =
        asked.then(|| equivalent_command(&args, drafted_from, &source_block, &destination_block));
    let example = database::example_note(kind, &document, &manifest_relative);
    let mut notes: Vec<String> = example
        .filter(|_| manifest.path.is_none())
        .into_iter()
        .collect();
    if let Some(destination) = args.destination.as_deref().filter(|_| defaulted) {
        notes.push(format!(
            "No --destination was given: it writes to `{destination}`. `--destination none` writes \
             one without."
        ));
    }
    let experimental =
        source_record::experimental_notice(&manifest.record, &manifest.id, &manifest.bytes);
    let source_manifest = by_id::reported(&source_side.id, manifest, official.as_ref());
    // Only of a mode this command chose: one given with `--write-mode` is what was asked for.
    // For a sample, only what is said of the source holds.
    let of_source = alone.as_ref().and_then(|_| source_warning.clone());
    let warnings: Vec<String> = destination_side
        .as_ref()
        .filter(|_| args.write_mode.is_none() && replaces_rows && write_mode == "append")
        .filter(|_| replaced.is_empty())
        .and_then(|side| {
            let file = (!built_in).then_some(pipeline_relative.as_str());
            repeats::warning(&side.id, &chosen, file)
        })
        .into_iter()
        .chain(left_out)
        .chain(held_back)
        .chain((!unkept.is_empty()).then(|| keys::refused(&shown_names(&unkept))))
        .chain((may_dedup && read_plan.unread).then(|| keys::UNREAD.to_owned()))
        .chain(source_warning)
        .collect();
    let warnings = if alone.is_some() {
        of_source.into_iter().collect()
    } else {
        warnings
    };
    let write_mode = if every {
        "append_deduped".to_owned()
    } else {
        write_mode
    };
    let keyed_alone = if every {
        Vec::new()
    } else {
        shown_names(&keyed)
    };
    // Whether a stream takes the write mode of the whole Pipeline.
    let rest = keyed_alone.len() + replaced.len() < chosen.len();
    let replaced = shown_names(&replaced);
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
    let destination_command = destination_side.is_none().then(|| {
        let mut given = args.clone();
        // A source drafted here is a manifest of the project now: it is named by its id.
        given.source = given
            .source
            .filter(|_| drafted_from.is_none())
            .or_else(|| Some(source_side.id.clone()));
        given.stream_path = None;
        given.destination = Some("local".to_owned());
        given.force = true;
        equivalent_command(&given, None, &source_block, &destination_block)
    });
    let done = Done {
        destination_command,
        database: told::database_file(
            destination_side.as_ref().map(|side| side.id.as_str()),
            &destination_block.config,
            &args.dir.join(&pipeline_relative),
        ),
        needs_control_place,
        name: id,
        source: source_id,
        destination: args.destination,
        dir: args.dir,
        own: args.own,
        pipeline: pipeline_relative,
        files: Vec::new(),
        equivalent,
        write_mode: destination_side.as_ref().map(|_| write_mode),
        keyed: keyed_alone,
        replaced,
        rest,
        suggested,
        changes,
        by_column: !args.cursor.is_empty(),
        notes,
        published_manifest: downloaded
            .as_ref()
            .map(|published| (published.id.clone(), published.version.clone())),
        manifest: manifest_relative.to_string_lossy().into_owned(),
        source_manifest,
        experimental,
        warnings,
        planned: None,
        to_fill,
    };
    Ok(Prepared {
        done,
        files,
        manifest_relative,
        manifest: manifest.bytes.clone(),
        lock_key,
        official,
        downloaded,
        force: args.force,
        plan: args.plan,
    })
}

/// Puts what [`prepare`] holds into the project; with `--plan`, only says what it would put.
fn write(prepared: Prepared, prompter: &mut dyn Prompter) -> Result<Done, Vec<Problem>> {
    let Prepared {
        mut done,
        mut files,
        manifest_relative,
        manifest,
        lock_key,
        official,
        downloaded,
        force,
        plan,
    } = prepared;
    let mut written: Vec<String> = files
        .iter()
        .filter(|(relative, bytes)| {
            std::fs::read(done.dir.join(relative)).ok().as_ref() != Some(*bytes)
        })
        .map(|(relative, _)| relative.to_string_lossy().into_owned())
        .collect();
    written.sort();
    done.files = written;
    done.planned = if plan {
        files
            .get(Path::new(&done.pipeline))
            .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
    } else if prompter.abandoned() {
        // Stepped back: this run of the questions writes nothing.
        return Err(Vec::new());
    } else {
        if done.own {
            project_dir::make_own()
                .map_err(|_| refused(format!("{} cannot be made.", done.dir.display())))?;
        }
        // The lock is read again with the project held, so that what another command pinned
        // meanwhile stays.
        let _project = crate::commands::official::lock_project(&done.dir);
        let (lock, _) = product_lock::with_manifest(&done.dir, force, &lock_key, &manifest)?;
        files.insert(
            PathBuf::from("product.lock"),
            crate::commands::official::lock_with_pins(
                lock,
                &done.dir,
                official.as_ref(),
                downloaded.as_ref(),
            ),
        );
        let version = downloaded.as_ref().and(manifest_relative.parent());
        install::publish_with_version(&done.dir, &files, version).map_err(refused)?;
        None
    };
    Ok(done)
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

#[cfg(test)]
#[path = "../../../tests/unit/commands/pipeline/create/tests.rs"]
mod tests;
