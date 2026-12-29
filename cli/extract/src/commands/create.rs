//! `clyote create`: a pipeline, a source or a stage.
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::Subcommand;
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS, EXIT_USAGE};

use super::{manifest, pipeline, project_dir, source, source_index};
use clyote_core::official::{self, SourceName};

/// `create source --from DOCUMENT` is read by the option that took a document alone: `--from`
/// names what a manifest is written from, a document or a manifest to copy.
pub(crate) fn document_after_from(args: &mut [OsString]) {
    let words: Vec<String> = args
        .iter()
        .map(|word| word.to_string_lossy().into_owned())
        .collect();
    let end = words
        .iter()
        .position(|word| word == "--")
        .unwrap_or(words.len());
    let written = words[..end]
        .windows(2)
        .position(|pair| pair[0] == "create" && matches!(pair[1].as_str(), "source" | "manifest"));
    let Some(at) = written else {
        return;
    };
    let document = |value: &str| {
        manifest::openapi::is_address(value) || pipeline::create::names_a_document(value)
    };
    for index in at + 2..end {
        if words[index] == "--from" {
            if words.get(index + 1).is_some_and(|value| document(value)) {
                args[index] = "--from-openapi".into();
            }
        } else if let Some(value) = words[index].strip_prefix("--from=")
            && document(value)
        {
            args[index] = format!("--from-openapi={value}").into();
        }
    }
}

/// The two examples `create pipeline --help` ends with.
fn examples() -> String {
    let create = format!("{} create pipeline", clyote_core::product::binary::CLI);
    format!(
        "Examples:\n  {create} orders\n  {create} pokemon --source pokeapi --destination local --yes"
    )
}

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct CreateArgs {
    #[command(subcommand)]
    pub(crate) command: CreateCommand,
}

#[derive(Subcommand)]
pub(crate) enum CreateCommand {
    /// Connect a source to a destination; at a terminal, asks for what is missing.
    #[command(
        after_help = examples()
    )]
    Pipeline(Box<pipeline::create::CreateArgs>),
    /// Write a source manifest of your own, from flags, an OpenAPI document or a published one.
    ///
    /// From a URL or a document, the API is then read for where the records are, how it pages and
    /// what a record holds. --offline contacts no API.
    #[command(name = "source", alias = "manifest")]
    Source(Box<ManifestArgs>),
    /// Add one transform or enrich stage to a pipeline, without reformatting the rest of its file.
    Stage(Box<pipeline::add::AddArgs>),
}

#[derive(clap::Args)]
pub(crate) struct ManifestArgs {
    #[command(flatten)]
    pub(crate) flags: manifest::create::CreateArgs,
    // What `--from` takes too, under its former name.
    #[arg(
        long = "from-openapi",
        value_name = "FILE|URL",
        hide = true,
        conflicts_with = "from_registry"
    )]
    from_openapi: Option<String>,
    /// Download the published manifest MANIFEST, or MANIFEST@VERSION, into the project: what
    /// `create source` of 0.1.x did with it. Not shown: `create pipeline --source` brings it.
    #[arg(
        long = "from-registry",
        hide = true,
        conflicts_with_all = [
            "base_url", "stream", "records_path", "param", "header", "primary_key", "auth",
            "auth_header", "auth_param", "documentation", "out",
        ]
    )]
    from_registry: bool,
    /// What to write it from. An OpenAPI 3 document, a file or an `https://` URL: the manifest is
    /// derived from it, and the other flags say what differs. Or a manifest to copy into one of
    /// your own, to edit it: one of the project first, then a published one (ID, ID@VERSION or
    /// official:ID). MANIFEST names the copy, else it keeps the id. Never needed to use a source.
    #[arg(
        long,
        value_name = "SOURCE|FILE|URL",
        conflicts_with_all = [
            "from_registry", "from_openapi", "base_url", "stream", "records_path", "param",
            "header", "primary_key", "auth", "auth_header", "auth_param", "documentation", "out",
            "source_value", "source_secret", "offline",
        ]
    )]
    from: Option<String>,
    /// The project: the directory that holds `manifests/` and `pipelines/`. Without it, the current folder when it is a project, else the project in a folder above, else your own folder, `~/.clyote`.
    #[arg(id = "dir", long = "dir", value_name = "DIR", conflicts_with = "out", value_parser = crate::commands::project_dir::dir_parser())]
    given_dir: Option<PathBuf>,
    /// Say what would be written, and write nothing. The manifest goes to standard output.
    #[arg(long)]
    plan: bool,
    /// Contact nothing: write only what the flags or the document say, without reading the API.
    #[arg(long, conflicts_with = "from_registry")]
    offline: bool,
    /// A non-secret value the API is read with, NAME=VALUE. Repeatable.
    #[arg(
        long = "source-value",
        value_name = "NAME=VALUE",
        conflicts_with_all = ["from_registry", "offline"]
    )]
    source_value: Vec<String>,
    /// A secret the API is read with, as a reference: NAME=env:VARIABLE. Repeatable.
    #[arg(
        long = "source-secret",
        value_name = "NAME=REFERENCE",
        conflicts_with_all = ["from_registry", "offline"]
    )]
    source_secret: Vec<String>,
}

impl ManifestArgs {
    /// Whether this command copies a manifest, with telemetry of its own.
    pub(crate) fn copies_published(&self) -> bool {
        self.from.is_some() || self.published().is_some()
    }

    /// The published manifest this command downloads, as MANIFEST or MANIFEST@VERSION: with
    /// `--from-registry` alone.
    pub(crate) fn published(&self) -> Option<&str> {
        self.flags.id.as_deref().filter(|_| self.from_registry)
    }

    /// The name given with nothing to write a manifest from: no document, no flag of one.
    fn name_alone(&self) -> Option<&str> {
        let written_here = self.from_openapi.is_some()
            || self.from.is_some()
            || !self.source_value.is_empty()
            || !self.source_secret.is_empty()
            || self.flags.drafts();
        self.flags.id.as_deref().filter(|_| !written_here)
    }
}

pub(crate) fn run(args: CreateArgs, json: bool) -> ExitCode {
    match args.command {
        CreateCommand::Pipeline(inner) => pipeline::create::run(*inner, json),
        CreateCommand::Stage(inner) => pipeline::add::run(*inner, json),
        CreateCommand::Source(inner) => create_manifest(*inner, json),
    }
}

/// The project `create source` writes: `--dir`, else as [`project_dir::unsaid`] says, then
/// said before anything, with the folder made. `--out` names its own file, so nothing changes for
/// it.
fn manifest_dir(args: &ManifestArgs, json: bool) -> Result<PathBuf, String> {
    if let Some(dir) = &args.given_dir {
        return Ok(dir.clone());
    }
    if args.flags.out.is_some() {
        return Ok(PathBuf::from("."));
    }
    let dir = project_dir::unsaid();
    if project_dir::is_own(&dir) && !args.plan {
        if !json {
            eprintln!(
                "No project here: the files go to {}. For a project in this folder, add --dir .",
                project_dir::shown(&dir)
            );
        }
        project_dir::make_own().map_err(|_| format!("{} cannot be made.", dir.display()))?;
    }
    Ok(dir)
}

fn create_manifest(args: ManifestArgs, json: bool) -> ExitCode {
    // A refusal of the words comes first, so that nothing is made or said for it.
    let writes = args.published().is_some()
        || args.from.is_some()
        || args.name_alone().is_none() && (args.flags.id.is_some() || args.from_openapi.is_some());
    let dir = if writes {
        match manifest_dir(&args, json) {
            Ok(dir) => dir,
            Err(message) => return refused(&message),
        }
    } else {
        project_dir::unsaid()
    };
    if let Some(argument) = args.published() {
        return source::pull_command(argument, None, &dir, args.flags.force, args.plan, json);
    }
    if let Some(reference) = args.from.as_deref() {
        return copy_of(reference, &args, &dir, json);
    }
    let nothing = args
        .name_alone()
        .and_then(|argument| nothing_to_write(argument, args.offline, json));
    let ManifestArgs {
        mut flags,
        from_openapi,
        from_registry: _,
        from: _,
        given_dir: _,
        plan,
        offline,
        source_value,
        source_secret,
    } = args;
    let needs_name = |of: &str| {
        let cli = clyote_core::product::command::CLI;
        let help = format!("{cli} help create source");
        let message = format!(
            "error: `{cli} create source` needs a SOURCE{of}.\n\nRun '{help}' for its arguments."
        );
        if json {
            let refusal = serde_json::json!({
                "error": "usage",
                "message": message,
                "help": ["create", "source"],
                "help_command": help,
            });
            eprintln!("{refusal}");
        } else {
            eprintln!("{}", clyote_runtime::view::refusal(&message));
        }
        ExitCode::from(EXIT_USAGE)
    };
    flags.report_json = json;
    // With `--json` a refusal that is a sentence alone is a JSON object too.
    let refuse = |message: &str| {
        if json {
            refused(&manifest::refusal_as_json(message))
        } else {
            refused(message)
        }
    };
    if flags.id.is_none() && from_openapi.is_none() {
        return needs_name("");
    }
    if let Some(message) = nothing {
        return refuse(&message);
    }
    // The look at the API reads the `.env` of the project written to.
    clyote_core::secrets::dotenv::pin(&dir);
    let api = manifest::look::Api {
        offline,
        source_value,
        source_secret,
        ..Default::default()
    };
    let written = match from_openapi {
        Some(location) => {
            // A file names the manifest when MANIFEST is not given; an address has no name of its own.
            let fetched = if manifest::openapi::is_address(&location) {
                if api.offline {
                    return refuse(
                        "--offline contacts nothing: download the document and give the file to --from.",
                    );
                }
                if flags.id.is_none() {
                    return needs_name(" with the URL of a document");
                }
                match manifest::openapi::fetch(&location) {
                    Ok(fetched) => Some(fetched),
                    Err(message) => return refuse(&message),
                }
            } else {
                None
            };
            manifest::import::run(manifest::import::ImportArgs {
                address: fetched.as_ref().map(|_| location.clone()),
                input: fetched
                    .as_ref()
                    .map_or_else(|| PathBuf::from(&location), |found| found.file.clone()),
                dir,
                plan,
                api,
                flags,
            })
        }
        None => manifest::create::run(flags, &dir, plan, &api),
    };
    match written {
        Ok(()) => ExitCode::from(EXIT_SUCCESS),
        Err(message) => refuse(&message),
    }
}

/// What the text of `--from` names, as `--source` reads it.
#[derive(Debug, PartialEq, Eq)]
enum CopyOf {
    /// A manifest of the project, by the path of its file.
    Project(String),
    /// A published manifest, `ID` or `ID@VERSION`.
    Published(String),
    SourceType,
    Invalid,
}

/// Reads the text of `--from`; `held` is the file of the manifest of the project with an id.
fn named_by_from(reference: &str, held: impl Fn(&str) -> Option<String>) -> CopyOf {
    match official::source_name(reference) {
        SourceName::Official(one) => CopyOf::Published(format!("{}@{}", one.id, one.version)),
        SourceName::Unversioned(id) => CopyOf::Published(id),
        // `official:` with nothing readable after it.
        _ if reference.starts_with(official::PREFIX) => CopyOf::Invalid,
        // A plain id means the project's file, also when one is published.
        _ => {
            if let Some(path) = held(reference) {
                return CopyOf::Project(path);
            }
            let (id, version) = reference
                .split_once('@')
                .map_or((reference, None), |(id, version)| (id, Some(version)));
            if source::source_type(id).is_some() {
                CopyOf::SourceType
            } else if source_index::is_id(id)
                && version.is_none_or(|text| source_index::Version::parse(text).is_some())
            {
                CopyOf::Published(reference.to_owned())
            } else {
                CopyOf::Invalid
            }
        }
    }
}

/// `create source [MANIFEST] --from SOURCE`: a copy of a manifest of the project, or of a
/// published one, under another name when one is given.
fn copy_of(reference: &str, args: &ManifestArgs, dir: &Path, json: bool) -> ExitCode {
    let refuse = |message: &str| {
        if json {
            refused(&manifest::refusal_as_json(message))
        } else {
            refused(message)
        }
    };
    let line =
        |code: &str, message: &str| clyote_core::diagnostic_text_line(code, "source", message, "");
    let manifests = match source::collect(dir) {
        Ok(manifests) => manifests,
        Err(message) => return refuse(&message),
    };
    let held = |id: &str| {
        manifests
            .iter()
            .find(|manifest| manifest.id == id)
            .and_then(|manifest| manifest.path.clone())
    };
    let named = named_by_from(reference, held);
    let id = official::id_of(reference);
    let name = args.flags.id.as_deref().filter(|name| *name != id);
    if let Some(name) = name {
        if !clyote_core::valid_document_id(name) {
            return refuse(&line(
                "CLY-DOCUMENT-ID-INVALID",
                "A manifest name is lower-case letters, digits, - and _.",
            ));
        }
        if let Err(problems) = manifest::create::check_id(name) {
            let lines: Vec<String> = problems.iter().map(pipeline::Problem::text).collect();
            return refuse(&lines.join("\n"));
        }
    }
    match named {
        CopyOf::Published(asked) => {
            source::pull_command(&asked, name, dir, args.flags.force, args.plan, json)
        }
        CopyOf::Project(path) => {
            let Some(name) = name else {
                let cli = clyote_core::product::command::CLI;
                return refuse(&line(
                    "CLY-MANIFEST-CREATE-FILE-EXISTS",
                    &format!(
                        "manifests/{id} is already in this project: give the copy a name, `{cli} create source NAME --from {id}`, or copy the published one with `--from {}{id}`.",
                        official::PREFIX
                    ),
                ));
            };
            let file = dir.join(path);
            let folder = file.parent().unwrap_or(dir);
            source::copy_command(folder, id, name, dir, args.flags.force, args.plan, json)
        }
        CopyOf::SourceType => refuse(&line(
            "CLY-SOURCE-PULL-ARGUMENT-INVALID",
            &format!("{id} is a source type of this program: it has no manifest to copy."),
        )),
        CopyOf::Invalid => refuse(&line(
            "CLY-SOURCE-PULL-ARGUMENT-INVALID",
            "Write --from <id>, <id>@<version> or official:<id>, the version as x.y.z.",
        )),
    }
}

/// The refusal of a name with nothing to write a manifest from, with the way to a published
/// manifest of that name. `None` when the name is one `create source` refuses for its own reason:
/// no id, or the id of a source type.
fn nothing_to_write(argument: &str, offline: bool, json: bool) -> Option<String> {
    let id = argument.split_once('@').map_or(argument, |(id, _)| id);
    // A word of the commands is refused as a name, not for what is missing beside it.
    if !source_index::is_id(id) || is_reserved(id) {
        return None;
    }
    let cli = clyote_core::product::command::CLI;
    let message = if source::source_type(id).is_some() {
        format!("`{id}` needs no source of its own: {cli} create pipeline NAME --source {id}")
    } else if source::is_published(id, offline) {
        format!(
            "`{id}` is published: nothing to create. Load it: {cli} run source {argument}. To edit a copy: {cli} create source mine --from {argument}"
        )
    } else {
        "Nothing was written: give --url, or --from with an OpenAPI document, to write a source of your own."
            .to_owned()
    };
    Some(manifest::create::missing_url(&message, json))
}

/// The words the commands use for what a name names: none of them is the name of a new pipeline
/// or source.
const RESERVED: [&str; 6] = [
    "source",
    "pipeline",
    "stage",
    "project",
    "destination",
    "manifest",
];

pub(crate) fn is_reserved(name: &str) -> bool {
    RESERVED.contains(&name)
}

/// What is said of a reserved name.
pub(crate) fn reserved_message(name: &str) -> String {
    format!("`{name}` is a word of the commands: choose another name.")
}

fn refused(message: &str) -> ExitCode {
    eprintln!("{}", clyote_runtime::view::refusal(message));
    ExitCode::from(EXIT_NOT_STARTED)
}

#[cfg(test)]
#[path = "../../tests/unit/commands/create/tests.rs"]
mod tests;
