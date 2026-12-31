//! The guard: what a call must pass before a child starts. One rule for every tool, from the
//! class of its effect:
//!
//! - a tool with an effect is refused unless the server was started with `--allow-effects`;
//! - a tool that deletes or resets takes `confirm`, `<pipeline id>:<effect>[:<stream>]`, and the
//!   server refuses the call after `--max-destructive-calls` of them;
//! - `--allow-pipeline` and `--allow-destination-location` bound the Pipelines a tool may
//!   load and the places it may write;
//! - every path the call names is resolved once, here, and the same files are compared again
//!   just before the child starts, so a link that is swapped in between is noticed.
//!
//! The lists and the bound are options of the server, never arguments of a tool. A tool that
//! spends has no check of its own here: `clyote enrich` enforces its token limits for every caller.
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use clyote_core::product::env::SECRET_REFS;
use clyote_runtime::composition::{
    SECRET_NOT_ALLOWED, not_listed_words, reference_listed, register_secret_syntaxes,
};
use clyote_runtime::config_location::Location;
use clyote_runtime::source_names::{self, Known};
use clyote_runtime::suggest;
use serde_json::Value;

use crate::confine::{
    ARGUMENT_INVALID, Refusal, SOURCE_TYPE_REFUSED, Use, Workdir, not_from_home, stage_destinations,
};
#[cfg(test)]
use crate::places::within;
use crate::places::{
    destination_allowed, destination_kind, locations_allowed, records_allowed, records_entry,
    server_entry, unlisted_destination, unlisted_records,
};
use crate::stores::Stores;
use crate::tools::{Arguments, Kind, Server, Tool, WRITE, pointer};

mod alone;
mod outputs;
mod pins;
pub(crate) use alone::ID_ONLY;
use alone::{manifest_alone, sample_asked, sample_place, source_alone};
use outputs::{pin_output, stage_outputs};
use pins::{Pinned, digest_of, pin_documents};

pub(crate) const NOT_ALLOWED: &str = "CLY-MCP-NOT-ALLOWED";
pub(crate) const CONFIRM_REQUIRED: &str = "CLY-MCP-CONFIRM-REQUIRED";
pub(crate) const DESTRUCTIVE_LIMIT: &str = "CLY-MCP-DESTRUCTIVE-LIMIT";
pub(crate) const DOCUMENT_CHANGED: &str = "CLY-MCP-DOCUMENT-CHANGED";
pub(crate) const AUDIT_LOG_EXPOSED: &str = "CLY-MCP-AUDIT-LOG-EXPOSED";

/// Whether `path` names a `.env` file or one of its variants, such as `.env.local`: the files that
/// hold a project's keys. The case is not looked at, as some file systems do not look at it.
pub(crate) fn names_env_file(path: &Path) -> bool {
    path.file_name().is_some_and(|name| {
        let name = name.to_string_lossy().to_ascii_lowercase();
        name == ".env" || name.starts_with(".env.")
    })
}

/// The refusal of a path that names an env file. No tool takes one, by an argument, by a name a
/// document holds or through a link.
pub(crate) fn env_file_refused(argument: &str) -> Refusal {
    Refusal::new(
        ARGUMENT_INVALID,
        argument,
        "This names a `.env` file, which holds secrets: no tool takes one.",
    )
    .with_hint(
        "Change the argument `path` names, or the file name in the document it gives. A secret is given as an `env:NAME` reference.",
    )
}

/// Refuse a call whose arguments name an env file, whatever the tool: a path, an entry of a list
/// or the value of a `NAME=VALUE` entry. The text of `sql` is no path, and an address is not one.
fn no_env_file(tool: &Tool, arguments: &Arguments<'_>) -> Result<(), Refusal> {
    for property in tool.properties {
        if matches!(property.kind, Kind::Confirm) || property.name == "sql" {
            continue;
        }
        let texts: Vec<&str> = match arguments.value(property.name) {
            Some(Value::Array(items)) => items.iter().filter_map(Value::as_str).collect(),
            Some(Value::String(text)) => vec![text],
            _ => continue,
        };
        for text in texts {
            let value = text.split_once('=').map_or(text, |(_, value)| value);
            if !value.contains("://")
                && (names_env_file(Path::new(text)) || names_env_file(Path::new(value)))
            {
                return Err(env_file_refused(&pointer(property.name)));
            }
        }
    }
    Ok(())
}

/// What a tool does to what is committed, from the help tree's `effect`.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Class {
    /// Reads and validates only: offered in read-only mode.
    Read,
    /// Writes, and keeps what was committed. The effect is named in the audit record.
    Writes(&'static str),
    /// Calls a paid model. `clyote enrich`'s token limits bound it.
    Spends,
    /// Deletes, or resets state that cannot be recovered. `effect` is the word of `confirm`;
    /// `scope`, when there is one, names the argument that narrows it (the stream).
    Deletes {
        effect: &'static str,
        scope: Option<&'static str>,
    },
}

impl Class {
    pub(crate) fn has_effect(self) -> bool {
        self != Self::Read
    }

    pub(crate) fn is_destructive(self) -> bool {
        matches!(self, Self::Deletes { .. })
    }

    /// The effect as the audit record names it.
    pub(crate) fn effect(self) -> &'static str {
        match self {
            Self::Read => "none",
            Self::Writes(effect) => effect,
            Self::Spends => "spends",
            Self::Deletes { effect, .. } => effect,
        }
    }
}

/// The lists and the bound the operator started the server with.
pub(crate) struct Policy {
    /// The Pipeline documents a tool may load, resolved. Empty: any inside the working directory.
    pub(crate) pipelines: Vec<PathBuf>,
    /// The places a tool may write, as the Destination document names them. Empty: any.
    pub(crate) locations: Vec<String>,
    /// The calls of tools that delete or reset that one process allows.
    pub(crate) max_destructive: usize,
    used: AtomicUsize,
    /// `--config-location`, or the variable: where the tools that read take the project from.
    pub(crate) location: Option<Address>,
    /// `--publish-to`: where `publish_config` publishes. Without it the tool is not offered.
    pub(crate) publish_to: Option<Address>,
}

/// A config location of the server: as it was written, which holds no secret, and as it reads.
pub(crate) struct Address {
    pub(crate) text: String,
    pub(crate) location: Location,
}

/// The default bound on destructive calls in one process.
pub(crate) const DEFAULT_MAX_DESTRUCTIVE: usize = 10;

impl Policy {
    pub(crate) fn new(
        pipelines: Vec<PathBuf>,
        locations: Vec<String>,
        max_destructive: usize,
    ) -> Self {
        Self {
            pipelines,
            locations,
            max_destructive,
            used: AtomicUsize::new(0),
            location: None,
            publish_to: None,
        }
    }

    /// The address whose versions `list_config_versions` shows: the config location when it
    /// keeps versions, else where the server publishes.
    pub(crate) fn versions_address(&self) -> Option<&str> {
        self.location
            .iter()
            .filter(|address| !matches!(address.location, Location::Folder(_)))
            .chain(&self.publish_to)
            .map(|address| address.text.as_str())
            .next()
    }

    /// No list, and the default bound.
    #[cfg(test)]
    pub(crate) fn open() -> Self {
        Self::new(Vec::new(), Vec::new(), DEFAULT_MAX_DESTRUCTIVE)
    }

    /// Count one destructive call, or refuse it when the bound is spent.
    fn spend_destructive_call(&self) -> Result<(), Refusal> {
        let taken = self
            .used
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |used| {
                (used < self.max_destructive).then_some(used + 1)
            });
        taken.map(|_| ()).map_err(|_| {
            Refusal::new(
                DESTRUCTIVE_LIMIT,
                "",
                format!(
                    "This server allows {} calls of tools that delete or reset, and they are used. A person can start a new server, or raise --max-destructive-calls.",
                    self.max_destructive
                ),
            )
        })
    }
}

/// What the guard let through: the paths of the call as they were resolved, once.
pub(crate) struct Admitted {
    pipelines: Vec<(PathBuf, Use)>,
    paths: Vec<(&'static str, PathBuf)>,
    /// The other Pipelines a call named, resolved.
    kept: Vec<PathBuf>,
    pins: Vec<Pinned>,
    /// What a call that reads what was committed opens; none for any other call.
    pub(crate) stores: Stores,
}

impl Admitted {
    /// A call that names no path.
    pub(crate) fn none() -> Self {
        Self {
            pipelines: Vec::new(),
            paths: Vec::new(),
            kept: Vec::new(),
            pins: Vec::new(),
            stores: Stores::default(),
        }
    }

    /// A call whose paths a test gives, without the checks of [`admit`].
    #[cfg(test)]
    pub(crate) fn for_test(
        pipelines: Vec<(PathBuf, Use)>,
        paths: Vec<(&'static str, PathBuf)>,
        kept: Vec<PathBuf>,
    ) -> Self {
        Self {
            pipelines,
            paths,
            kept,
            pins: Vec::new(),
            stores: Stores::default(),
        }
    }

    /// The Pipeline of the call. A tool that takes one is never run without it.
    pub(crate) fn pipeline(&self) -> &Path {
        self.pipelines
            .first()
            .map(|(path, _)| path.as_path())
            .unwrap_or_else(|| Path::new(""))
    }

    /// The digest of the Pipeline of the call as it was pinned before the checks.
    pub(crate) fn pipeline_digest(&self) -> Option<&str> {
        self.pins
            .iter()
            .find(|pinned| pinned.path == self.pipeline())
            .and_then(|pinned| pinned.digest.as_deref())
    }

    /// The path argument `name`, resolved.
    pub(crate) fn path(&self, name: &str) -> &Path {
        self.paths
            .iter()
            .find(|(argument, _)| *argument == name)
            .map(|(_, path)| path.as_path())
            .unwrap_or_else(|| Path::new(""))
    }

    /// Every file and folder the call was let to name.
    pub(crate) fn every_path(&self) -> impl Iterator<Item = &Path> {
        (self.pipelines.iter().map(|(path, _)| path.as_path()))
            .chain(self.paths.iter().map(|(_, path)| path.as_path()))
            .chain(self.kept())
    }

    /// The other Pipelines of the call, after its own.
    pub(crate) fn kept(&self) -> impl Iterator<Item = &Path> {
        self.kept.iter().map(PathBuf::as_path)
    }

    /// Resolve the same paths again and compare them with what the guard admitted: the files, their
    /// content, and the links the Pipeline follows. A change refuses the call.
    ///
    /// This closes the gap between the guard and the first thing a tool does. It does not close the
    /// instant between this check and the moment the child opens the file by name: the child, not
    /// this server, opens it, and a descriptor cannot be handed over without changing how every
    /// command reads its documents. A call can be changed only by someone who can write in the
    /// working directory, and the tools write there only the data the destination names.
    pub(crate) fn verify(&self, workdir: &Workdir) -> Result<(), Refusal> {
        let changed = |path: &Path| {
            Refusal::new(
                DOCUMENT_CHANGED,
                "",
                format!(
                    "{} changed after the call was checked, so the call is refused.",
                    path.display()
                ),
            )
        };
        for pinned in &self.pins {
            let here = pinned.path.to_str().unwrap_or_default();
            match workdir.inside(workdir.root(), here, "") {
                Ok(resolved) if pinned.resolved.as_ref() == Some(&resolved) => {}
                _ => return Err(changed(&pinned.path)),
            }
            if digest_of(&pinned.path) != pinned.digest {
                return Err(changed(&pinned.path));
            }
        }
        for (path, usage) in &self.pipelines {
            workdir
                .pipeline(path, &pointer("pipeline"), *usage)
                .map_err(|_| changed(path))?;
        }
        Ok(())
    }
}

/// The file of the working directory that a list names for `path`. A list names files of the
/// project: in a config location the same file is the same one.
pub(crate) fn as_listed(server: &Server, path: &Path) -> PathBuf {
    crate::location::root()
        .and_then(|copy| path.strip_prefix(copy).ok().map(Path::to_path_buf))
        .map_or_else(
            || path.to_path_buf(),
            |below| server.workdir.root().join(below),
        )
}

/// Check the Pipeline of a call against the lists, and what it reads of other Pipelines.
pub(crate) fn allowed(server: &Server, path: &Path, argument: &str) -> Result<(), Refusal> {
    listed(server, path, argument)?;
    crate::reads::check(server, path, argument)
}

fn off_list(what: &str, argument: &str) -> Refusal {
    Refusal::new(
        NOT_ALLOWED,
        argument,
        format!("{what} is not on a list this server was started with."),
    )
}

/// Refuses a Pipeline that is not on the `--allow-pipeline` list. Nothing of it is read.
pub(crate) fn on_pipeline_list(
    server: &Server,
    path: &Path,
    argument: &str,
) -> Result<(), Refusal> {
    let listed = &server.policy.pipelines;
    if listed.is_empty() || listed.contains(&as_listed(server, path)) {
        Ok(())
    } else {
        Err(off_list("This Pipeline", argument))
    }
}

/// Check the Pipeline itself against the lists. Nothing is learned that the call would not read
/// anyway: the document is read here once, and a document that cannot be read is not allowed when
/// a list is set.
pub(crate) fn listed(server: &Server, path: &Path, argument: &str) -> Result<(), Refusal> {
    on_pipeline_list(server, path, argument)?;
    let policy = &server.policy;
    let refuse = |what: &str| off_list(what, argument);
    if !policy.locations.is_empty() {
        let document = clyote_core::read_document_value(path, "pipeline")
            .map_err(|_| refuse("The destination of this Pipeline"))?;
        // With the `control` that `settings.yaml` gives it, which the run writes to.
        let document = clyote_core::settings::control_written_beside(path, document)
            .map_err(|_| refuse("The settings.yaml beside this Pipeline"))?;
        // The Pipeline's destination, and each one a stage names: every one is written.
        let named = stage_destinations(&document)
            .into_iter()
            .map(|block| serde_json::json!({ "destination": block }));
        for holder in std::iter::once(document.clone()).chain(named) {
            let unlisted = |setting, entry| {
                unlisted_destination(
                    argument,
                    setting,
                    "The destination of this Pipeline is not on a list this server was started with.",
                    entry,
                )
            };
            let block = holder
                .get("destination")
                .filter(|block| block.is_object())
                .ok_or_else(|| unlisted(None, None))?;
            let directory = path.parent().unwrap_or(server.workdir.root());
            let kind = destination_kind(path, &holder);
            let workdir = &server.workdir;
            destination_allowed(workdir, &policy.locations, directory, &kind, block).map_err(
                |setting| {
                    let entry = server_entry(workdir, directory, &kind, block, setting);
                    unlisted(setting, entry)
                },
            )?;
        }
        // The records of a view are opened where its manifest says. The view a stage builds over the
        // Pipeline's own rows is the destination judged above.
        if let Some(records) = crate::stores::view_records(server, path, &document) {
            let directory = path.parent().unwrap_or(server.workdir.root());
            clyote_runtime::composition::register_secret_syntaxes();
            if !records_allowed(&server.workdir, &policy.locations, directory, &records) {
                let entries = records_entry(&server.workdir, directory, &records);
                return Err(unlisted_records(argument, &records, entries));
            }
        }
    }
    Ok(())
}

/// The id of the Pipeline at `pipeline`, the first word of every `confirm`.
pub(crate) fn pipeline_id(pipeline: &Path) -> Option<String> {
    clyote_core::read_document_value(pipeline, "pipeline")
        .ok()
        .and_then(|document| {
            document
                .get("id")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
}

/// The `confirm` a call must carry: the Pipeline's id, the effect, and the stream when the tool
/// has one, joined by `:`. Anything else, a boolean among it, is refused.
pub(crate) fn confirmed(
    pipeline: &Path,
    arguments: &Arguments<'_>,
    effect: &str,
    scope: Option<&str>,
) -> Result<(), Refusal> {
    let id = pipeline_id(pipeline);
    let mut expected = format!("{}:{effect}", id.as_deref().unwrap_or_default());
    if let Some(scope) = scope {
        expected.push(':');
        expected.push_str(arguments.text(scope).unwrap_or_default());
    }
    let given = arguments.value("confirm").and_then(Value::as_str);
    if id.is_some() && given == Some(expected.as_str()) {
        return Ok(());
    }
    Err(Refusal::new(
        CONFIRM_REQUIRED,
        &pointer("confirm"),
        format!(
            "This call needs a typed confirmation. Set `confirm` to the text `{}`: the id of the Pipeline, the effect{}. A boolean is never accepted.",
            if id.is_some() {
                expected.as_str()
            } else {
                "<pipeline id>:<effect>"
            },
            if scope.is_some() {
                " and the target argument"
            } else {
                ""
            },
        ),
    ))
}

/// A path argument that resolves to the audit log, by any link or spelling, is refused: the log
/// is for the operator, and a tool must not read it back or point a command at it. Start-up keeps
/// the log outside the working directory, so a path that reaches it has passed through a link.
fn not_the_audit_log(server: &Server, text: &str, argument: &str) -> Result<(), Refusal> {
    not_from_home(text, argument)?;
    let Some(audit) = &server.audit else {
        return Ok(());
    };
    let path = Path::new(text);
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        server.workdir.root().join(path)
    };
    if Workdir::resolve(&absolute).is_some_and(|resolved| resolved == audit.path()) {
        return Err(Refusal::new(
            AUDIT_LOG_EXPOSED,
            argument,
            "This path is the audit log of the server, which no tool takes as an argument.",
        ));
    }
    Ok(())
}

/// The approval writes through a file beside `target`, which must not be there.
fn pin_taxonomy_temporary(
    server: &Server,
    target: &Path,
    argument: &str,
    admitted: &mut Admitted,
) -> Result<(), Refusal> {
    let mut temporary = target.as_os_str().to_owned();
    temporary.push(".enrich-tmp");
    let temporary = PathBuf::from(temporary);
    pin_output(
        &server.workdir,
        server.workdir.root(),
        &temporary,
        argument,
        admitted,
    )?;
    if temporary.exists() {
        return Err(Refusal::new(
            ARGUMENT_INVALID,
            argument,
            "The taxonomy temporary path is occupied.",
        ));
    }
    Ok(())
}

/// Every taxonomy file the document names.
fn taxonomy_files<'a>(document: &'a Value, found: &mut Vec<&'a str>) {
    match document {
        Value::Object(object) => {
            found.extend(
                object
                    .get("taxonomy")
                    .and_then(|taxonomy| taxonomy["file"].as_str()),
            );
            for value in object.values() {
                taxonomy_files(value, found);
            }
        }
        Value::Array(items) => {
            for item in items {
                taxonomy_files(item, found);
            }
        }
        _ => {}
    }
}

/// Without `out` the approval writes a taxonomy file the Pipeline names: each one it could be is
/// held to what `out` is held to.
fn pin_default_taxonomy(server: &Server, admitted: &mut Admitted) -> Result<(), Refusal> {
    let argument = pointer("pipeline");
    let pipeline = admitted.pipeline().to_path_buf();
    let Ok(document) = clyote_core::read_document_value(&pipeline, "pipeline") else {
        return Ok(());
    };
    let directory = pipeline.parent().unwrap_or(Path::new("."));
    let mut files = Vec::new();
    taxonomy_files(&document, &mut files);
    for file in files {
        let file = directory.join(file);
        let (Some(parent), Some(name)) = (file.parent().and_then(Path::to_str), file.file_name())
        else {
            continue;
        };
        not_the_audit_log(server, file.to_str().unwrap_or_default(), &argument)?;
        let parent = server
            .workdir
            .inside(server.workdir.root(), parent, &argument)?;
        pin_taxonomy_temporary(server, &parent.join(name), &argument, admitted)?;
    }
    Ok(())
}

fn bundle(
    server: &Server,
    tool: &Tool,
    arguments: &Arguments<'_>,
    admitted: &mut Admitted,
) -> Result<(), Refusal> {
    let workdir = &server.workdir;
    let at = &pointer("dir");
    // Without `dir`, a tool that reads takes the bundle of the config location.
    let bundle = crate::location::root().map(|copy| copy.display().to_string());
    let dir = arguments.text("dir").or(bundle.as_deref()).unwrap_or(".");
    let dir = workdir.inside(workdir.root(), dir, at)?;
    if !dir.is_dir() {
        return Err(Refusal::new(
            ARGUMENT_INVALID,
            at,
            "The project directory must exist.",
        ));
    }
    // `list_updates` reads the Pipelines and the manifests of the project.
    let catalogs: &[bool] = match tool.name {
        "list_pipelines" => &[true],
        "list_updates" => &[true, false],
        _ => &[false],
    };
    for &listing_pipelines in catalogs {
        catalog_files(server, admitted, &dir, listing_pipelines)?;
    }
    if tool.name == "create_pipeline" {
        create_paths(server, arguments, admitted, &dir)?;
    }
    if tool.name == "create_source" {
        if arguments.value("from_registry") == Some(&Value::Bool(true))
            || arguments.text("from").is_some()
        {
            pull_paths(server, arguments, admitted, &dir)?;
        } else if arguments.value(WRITE) == Some(&Value::Bool(true)) {
            write_paths(server, arguments, admitted, &dir)?;
        }
    }
    admitted.paths.push(("dir", dir));
    Ok(())
}

/// Holds the Pipelines of the project at `dir`, or its manifests, to the working directory, and
/// pins what the call reads.
fn catalog_files(
    server: &Server,
    admitted: &mut Admitted,
    dir: &Path,
    listing_pipelines: bool,
) -> Result<(), Refusal> {
    let workdir = &server.workdir;
    let at = &pointer("dir");
    let (folder, leaf) = if listing_pipelines {
        ("pipelines", "pipeline.yaml")
    } else {
        ("manifests", "manifest.yaml")
    };
    let catalog = workdir.inside(dir, folder, at)?;
    admitted.pins.push(Pinned::take(dir.join(folder)));
    if catalog.is_dir() {
        let unreadable = || {
            Refusal::new(
                ARGUMENT_INVALID,
                at,
                "The project catalog could not be read.",
            )
        };
        for entry in catalog.read_dir().map_err(|_| unreadable())? {
            let entry = entry.map_err(|_| unreadable())?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            // `list pipelines` reads a Pipeline written as one file too.
            let flat = listing_pipelines
                && !name.starts_with('.')
                && [".yaml", ".yml", ".json"]
                    .iter()
                    .any(|extension| name.ends_with(extension))
                && !entry.path().is_dir();
            let relative = if flat {
                format!("{folder}/{name}")
            } else {
                format!("{folder}/{name}/{leaf}")
            };
            let path = workdir.inside(dir, &relative, at)?;
            if path.is_file() {
                not_the_audit_log(server, path.to_str().unwrap_or_default(), at)?;
                if listing_pipelines {
                    // A Pipeline off the lists is not given, and is none of the call's.
                    if listed(server, &path, at).is_err() {
                        continue;
                    }
                    for linked in workdir.bundle_documents(&path) {
                        admitted.pins.push(Pinned::take(linked));
                    }
                }
                admitted.pins.push(Pinned::take(dir.join(relative)));
            }
        }
    }
    Ok(())
}

/// The one file `create_source` writes, `manifests/<id>/manifest.yaml` of the bundle: its folder
/// and the file are pinned like the files of `create_pipeline`, and a link in the way is refused.
/// A server started with `--allow-pipeline` does not let an agent write the manifest a listed
/// Pipeline reads: it says where that Pipeline's secrets are sent.
fn manifest_output(
    server: &Server,
    dir: &Path,
    id: &str,
    admitted: &mut Admitted,
) -> Result<PathBuf, Refusal> {
    let at = &pointer("name");
    let file = format!("manifests/{id}/manifest.yaml");
    for relative in [format!("manifests/{id}"), file.clone()] {
        pin_output(&server.workdir, dir, Path::new(&relative), at, admitted)?;
    }
    let target = dir.join(file);
    let resolved = Workdir::resolve(&target);
    let read_by = |pipeline: &PathBuf| {
        source_manifest(pipeline).is_some_and(|manifest| Workdir::resolve(&manifest) == resolved)
    };
    if server.policy.pipelines.iter().any(read_by) {
        return Err(Refusal::new(
            NOT_ALLOWED,
            at,
            "A Pipeline this server was started with reads this manifest, so it is not written.",
        ));
    }
    Ok(target)
}

/// The file `create_source` writes with `write`.
fn write_paths(
    server: &Server,
    arguments: &Arguments<'_>,
    admitted: &mut Admitted,
    dir: &Path,
) -> Result<(), Refusal> {
    let at = &pointer("name");
    let id = arguments.text("name").unwrap_or_default();
    if !clyote_core::valid_document_id(id) {
        return Err(Refusal::new(ARGUMENT_INVALID, at, "Supply a manifest id."));
    }
    let target = manifest_output(server, dir, id, admitted)?;
    admitted.paths.push((WRITE, target));
    Ok(())
}

/// The manifest file the source block of the Pipeline at `pipeline` names.
fn source_manifest(pipeline: &Path) -> Option<PathBuf> {
    let document = clyote_core::read_document_value(pipeline, "pipeline").ok()?;
    clyote_core::resolve_pipeline_blocks(pipeline, &document)?.source_manifest_path
}

/// The file `detect_pagination` and `detect_schema` write with `write`: the manifest they read, of
/// the call or of its Pipeline. It must be inside the working directory, links followed.
fn completed_manifest(server: &Server, admitted: &mut Admitted) -> Result<(), Refusal> {
    let named = admitted.path("manifest");
    let (target, argument) = if named.as_os_str().is_empty() {
        // Without one the command refuses the Pipeline, and it is run with `--plan`.
        let Some(target) = source_manifest(admitted.pipeline()) else {
            return Ok(());
        };
        (target, pointer("pipeline"))
    } else {
        (named.to_path_buf(), pointer("manifest"))
    };
    let text = target.to_str().ok_or_else(|| {
        Refusal::new(
            ARGUMENT_INVALID,
            &argument,
            "A UTF-8 output path is required.",
        )
    })?;
    server
        .workdir
        .inside(server.workdir.root(), text, &argument)?;
    not_the_audit_log(server, text, &argument)?;
    admitted.pins.push(Pinned::take(target.clone()));
    admitted.paths.push((WRITE, target));
    Ok(())
}

/// The files `create_source` writes for a copy of a published manifest: the folder of `name`,
/// else of the id `from` names.
fn pull_paths(
    server: &Server,
    arguments: &Arguments<'_>,
    admitted: &mut Admitted,
    dir: &Path,
) -> Result<(), Refusal> {
    let at = &pointer("name");
    let id = match arguments.text("name") {
        Some(name) => name.split_once('@').map_or(name, |(id, _)| id),
        None => clyote_core::official::id_of(arguments.text("from").unwrap_or_default()),
    };
    if !clyote_core::valid_document_id(id) {
        return Err(Refusal::new(
            ARGUMENT_INVALID,
            at,
            "Supply a manifest id, optionally followed by @ and a version.",
        ));
    }
    manifest_output(server, dir, id, admitted)?;
    let record = format!("manifests/{id}/registry.json");
    pin_output(&server.workdir, dir, Path::new(&record), at, admitted)?;
    Ok(())
}

/// Put a `NAME=VALUE` destination value where `create pipeline` puts it: a dotted name makes
/// nested objects, a JSON object is read as one, and a `port` is the number it is written as: the
/// one setting of a place that is no text. False when the name is taken.
fn insert_value(map: &mut serde_json::Map<String, Value>, name: &str, text: &str) -> bool {
    match name.split_once('.') {
        None if map.contains_key(name) => false,
        None => {
            let port = (name == "port").then(|| text.trim().parse::<u64>().ok());
            let value = port
                .flatten()
                .map(Value::from)
                .or_else(|| serde_json::from_str(text).ok().filter(Value::is_object))
                .unwrap_or_else(|| Value::from(text));
            map.insert(name.to_owned(), value);
            true
        }
        Some((head, rest)) => match map
            .entry(head.to_owned())
            .or_insert_with(|| Value::Object(serde_json::Map::new()))
        {
            Value::Object(inner) => insert_value(inner, rest, text),
            _ => false,
        },
    }
}

fn create_paths(
    server: &Server,
    arguments: &Arguments<'_>,
    admitted: &mut Admitted,
    dir: &Path,
) -> Result<(), Refusal> {
    let workdir = &server.workdir;
    let at = &pointer("name");
    let pipeline = arguments.text("name").unwrap_or_default();
    let asked = arguments.text("source").unwrap_or_default();
    // `official:id@x.y.z` is one version of a published id: the files are those of the id.
    let source = clyote_core::official::id_of(asked);
    for (name, value) in [("name", pipeline), ("source", source)] {
        if !clyote_core::valid_document_id(value) {
            return Err(Refusal::new(
                ARGUMENT_INVALID,
                &pointer(name),
                "Supply a document id.",
            ));
        }
    }
    let pipeline_file = format!("pipelines/{pipeline}/pipeline.yaml");
    // A published version is written below its own folder, whichever version it turns out to be.
    for relative in [
        pipeline_file.as_str(),
        &format!("manifests/{source}/manifest.yaml"),
        &format!("manifests/official/{source}"),
        "product.lock",
        ".gitattributes",
        ".gitignore",
        "README.md",
        "schemas",
    ] {
        pin_output(workdir, dir, Path::new(relative), at, admitted)?;
    }
    let schemas = dir.join("schemas");
    if schemas.is_dir() {
        for entry in schemas.read_dir().map_err(|_| {
            Refusal::new(
                ARGUMENT_INVALID,
                at,
                "The schemas directory could not be read.",
            )
        })? {
            let entry = entry.map_err(|_| {
                Refusal::new(
                    ARGUMENT_INVALID,
                    at,
                    "A schema file could not be inspected.",
                )
            })?;
            if Path::new(&entry.file_name())
                .extension()
                .is_some_and(|ext| ext == "json")
            {
                pin_output(
                    workdir,
                    &schemas,
                    Path::new(&entry.file_name()),
                    at,
                    admitted,
                )?;
            }
        }
    }
    let target = dir.join(pipeline_file);
    if !server.policy.pipelines.is_empty() && !server.policy.pipelines.contains(&target) {
        return Err(Refusal::new(
            NOT_ALLOWED,
            at,
            "The new Pipeline is not on the allow-list.",
        ));
    }
    // The destination as the new Pipeline will hold it: a dotted name is a nested value.
    let mut config = serde_json::Map::new();
    let mut secrets = serde_json::Map::new();
    for text in arguments
        .value("destination_secret")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        if let Some((key, reference)) = text.split_once('=') {
            secrets.insert(key.to_owned(), Value::from(reference));
        }
    }
    for name in ["source_value", "destination_value"] {
        let at = &pointer(name);
        let entries = arguments
            .value(name)
            .and_then(Value::as_array)
            .into_iter()
            .flatten();
        for entry in entries.filter_map(Value::as_str) {
            let (key, value) = entry
                .split_once('=')
                .ok_or_else(|| Refusal::new(ARGUMENT_INVALID, at, "Supply NAME=VALUE entries."))?;
            let field = key.rsplit('.').next().unwrap_or_default();
            if matches!(
                field,
                "path" | "file" | "extra_ca_file" | "credentials_file" | "temp_directory"
            ) {
                workdir.inside(dir, value, at)?;
                workdir.inside(target.parent().unwrap_or(dir), value, at)?;
                workdir.inside(workdir.root(), value, at)?;
            }
            if name == "destination_value" && !insert_value(&mut config, key, value) {
                return Err(Refusal::new(
                    ARGUMENT_INVALID,
                    at,
                    "A destination value was given twice.",
                ));
            }
        }
    }
    if !server.policy.locations.is_empty() {
        let id = arguments.text("destination").unwrap_or_default();
        let holder = serde_json::json!({
            "destination": {"manifest": id, "config": config, "secrets": secrets}
        });
        let holder =
            clyote_core::settings::control_written_beside(&target, holder).map_err(|_| {
                Refusal::new(
                    NOT_ALLOWED,
                    at,
                    "The settings.yaml beside this Pipeline could not be read.",
                )
            })?;
        let directory = target.parent().unwrap_or(dir);
        let kind = destination_kind(&target, &holder);
        let block = &holder["destination"];
        destination_allowed(workdir, &server.policy.locations, directory, &kind, block).map_err(
            |setting| {
                let entry = server_entry(workdir, directory, &kind, block, setting);
                unlisted_destination(
                    at,
                    setting,
                    "The new destination must name an explicit location on the allow-list.",
                    entry,
                )
            },
        )?;
    }
    Ok(())
}

fn serve_project(
    server: &Server,
    path: &Path,
    argument: &str,
    admitted: &mut Admitted,
) -> Result<(), Refusal> {
    let workdir = &server.workdir;
    admitted.pins.push(Pinned::take(path.to_owned()));
    let project = clyote_core::read_document_value(path, "serve").map_err(|_| {
        Refusal::new(
            ARGUMENT_INVALID,
            argument,
            "The serve project could not be read.",
        )
    })?;
    let Some(entries) = project["pipelines"].as_array() else {
        return Ok(());
    };
    let parent = path.parent().unwrap_or(workdir.root());
    for (index, entry) in entries.iter().enumerate() {
        let Some(text) = entry["pipeline"].as_str() else {
            continue;
        };
        let at = &format!("{argument}/pipelines/{index}/pipeline");
        let resolved = workdir.inside(parent, text, at)?;
        if !resolved.is_file() {
            return Err(Refusal::new(
                ARGUMENT_INVALID,
                at,
                "The serve project must name a regular Pipeline file.",
            ));
        }
        on_pipeline_list(server, &resolved, at)?;
        let written = parent.join(text);
        let (pins, _held) = pin_documents(workdir, &written);
        // Clyote loads each entry using the path as written, so relative links use that parent.
        // A Pipeline with a stage is served by a companion: a transform or an enrich stage.
        let usage =
            if clyote_core::read_document_value(&resolved, "pipeline").is_ok_and(|document| {
                document.get("transform").is_some() || document.get("enrich").is_some()
            }) {
                Use::Companion
            } else {
                Use::Validate
            };
        workdir.pipeline(&written, at, usage)?;
        allowed(server, &resolved, at)?;
        crate::reads::check(server, &written, at)?;
        admitted.pins.extend(pins);
        admitted.pipelines.push((written, usage));
    }
    Ok(())
}

/// The Pipelines of the list argument `name`, each its name or its file, checked
/// like the Pipeline of the call. It comes after that one, which stays the first.
fn other_pipelines(
    server: &Server,
    tool: &Tool,
    arguments: &Arguments<'_>,
    name: &str,
    admitted: &mut Admitted,
) -> Result<(), Refusal> {
    let entries = arguments.value(name).and_then(Value::as_array);
    for (index, text) in entries
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .enumerate()
    {
        let argument = format!("{}/{index}", pointer(name));
        let file = if is_file_spelling(&server.workdir, text) {
            text.to_owned()
        } else if clyote_core::valid_document_id(text) {
            pipeline_file(server, text, &argument)?
        } else {
            return Err(Refusal::new(
                ARGUMENT_INVALID,
                &argument,
                "Give the id of a Pipeline under pipelines/, or its file.",
            ));
        };
        not_the_audit_log(server, &file, &argument)?;
        let path = server.workdir.file(&file, &argument)?;
        on_pipeline_list(server, &path, &argument)?;
        let (pins, _held) = pin_documents(&server.workdir, &path);
        for usage in uses(tool, arguments, Use::Destination) {
            server.workdir.pipeline(&path, &argument, usage)?;
            admitted.pipelines.push((path.clone(), usage));
        }
        allowed(server, &path, &argument)?;
        admitted.pins.extend(pins);
        admitted.kept.push(path);
    }
    Ok(())
}

/// Whether a command reads `text`, its positional value, as a file and not as a name. It takes in
/// every spelling `clyote show` reads as a file, a path separator or a document extension, so no
/// value the guard passes on as a name is opened as a file.
fn is_file_spelling(workdir: &Workdir, text: &str) -> bool {
    text.contains('/')
        || text.contains(std::path::MAIN_SEPARATOR)
        || [".yaml", ".yml", ".json"]
            .iter()
            .any(|extension| text.ends_with(extension))
        || workdir.root().join(text).is_file()
}

/// The file the `pipeline` argument names: the file it spells, or, as the CLI takes it, the name of
/// a Pipeline of the bundle. A name only picks a path: that path is then judged as any path the
/// caller gives, with its links followed.
fn pipeline_file(server: &Server, text: &str, argument: &str) -> Result<String, Refusal> {
    if is_file_spelling(&server.workdir, text) {
        return Ok(text.to_owned());
    }
    crate::location::places(server.workdir.root())
        .pipelines()
        .remove(text)
        .and_then(|path| path.into_os_string().into_string().ok())
        .ok_or_else(|| {
            let message = no_pipeline(text, source_names::find(text, server.workdir.root()));
            Refusal::new(ARGUMENT_INVALID, argument, message)
        })
}

/// What a name that no Pipeline has is answered with: with the tools to call when it is, or may
/// be, the name of a source.
fn no_pipeline(name: &str, source: Option<Known>) -> String {
    let message = "No Pipeline has this name, and no file with it is in the working directory.";
    let claim = match source {
        Some(Known::Source) => format!("`{name}` is a source."),
        Some(Known::Unsure) => format!("If `{name}` is a source:"),
        Some(Known::Not) | None => return message.to_owned(),
    };
    format!("{message} {claim} {}", suggest::source_tool_steps(name))
}

/// The file of the `pipeline` argument `text` of a call, a name or a file, for what reads the
/// Pipeline once the call is admitted.
pub(crate) fn pipeline_path(server: &Server, text: &str) -> PathBuf {
    let root = server.workdir.root();
    pipeline_file(server, text, "").map_or_else(|_| root.join(text), |file| root.join(file))
}

/// The ways a call uses its Pipeline. A call about one stage reads and writes as its stage tool
/// does; a run that may spend is judged as both.
fn uses(tool: &Tool, arguments: &Arguments<'_>, usage: Use) -> Vec<Use> {
    let sampled = arguments.value("sample") == Some(&Value::Bool(true));
    let spends = tool.name == "run" && crate::tools::run_spends(|name| arguments.value(name));
    // A sample opens no destination. One that may spend can be answered with the plan of the real
    // run, which does: it is judged as that run.
    if sampled && !spends {
        return if tool.name == "run" {
            vec![Use::Read, Use::Sample]
        } else {
            vec![Use::Sample]
        };
    }
    // `export` of a stage only reads what was committed.
    if arguments.text("stage").is_some() && usage != Use::Rows {
        vec![Use::Companion]
    } else if spends
        // The cache of model answers is read and written by `clyote enrich`.
        || (tool.name == "ops_clean" && arguments.value("cache") == Some(&Value::Bool(true)))
    {
        vec![usage, Use::Companion]
    } else {
        vec![usage]
    }
}

/// Whether the call can send a request to the model endpoint a Pipeline names without being a
/// spending run, which is checked as it starts: an estimate, a sample or a status of a stage.
fn asks_a_model(tool: &Tool, arguments: &Arguments<'_>) -> bool {
    let stage = arguments.text("stage").is_some();
    match tool.name {
        "run" => {
            stage
                || arguments.value("plan") == Some(&Value::Bool(true))
                || crate::tools::run_spends(|name| arguments.value(name))
        }
        "sample" | "status" => stage,
        // With and without `confirm`: the plan refuses the endpoint the call would.
        "enrich_propose_taxonomy" => true,
        _ => false,
    }
}

/// A `stage` that a Pipeline with stages does not have is refused, naming the ones it has. With
/// `needs_one`, a Pipeline without stages refuses it too.
fn known_stage(pipeline: &Path, arguments: &Arguments<'_>, needs_one: bool) -> Result<(), Refusal> {
    let Some(wanted) = arguments.text("stage") else {
        return Ok(());
    };
    let Ok(document) = clyote_core::read_document_value(pipeline, "pipeline") else {
        return Ok(());
    };
    let ids: Vec<&str> = clyote_core::transform::Tool::ALL
        .into_iter()
        .flat_map(|tool| clyote_core::transform::stages(&document, tool))
        .map(|entry| entry.id)
        .collect();
    if ids.is_empty() && needs_one {
        return Err(Refusal::new(
            ARGUMENT_INVALID,
            &pointer("stage"),
            "The Pipeline has no such stage: it holds no stage.",
        )
        .with_hint("Call without `stage`, or add one with `create_stage`."));
    }
    if ids.is_empty() || ids.contains(&wanted) {
        return Ok(());
    }
    Err(Refusal::new(
        ARGUMENT_INVALID,
        &pointer("stage"),
        format!(
            "The Pipeline has no such stage. Its stages: `{}`.",
            ids.join("`, `")
        ),
    )
    .with_hint("Give one of the stage ids the message names."))
}

/// A call about a `stage` of a Pipeline that holds none is told that, not what the source of the
/// Pipeline is: the types a stage reads are judged only where there is a stage.
fn no_stage(pipeline: &Path, arguments: &Arguments<'_>, refusal: Refusal) -> Refusal {
    if refusal.code != SOURCE_TYPE_REFUSED || arguments.text("stage").is_none() {
        return refusal;
    }
    let holds_one = clyote_core::read_document_value(pipeline, "pipeline").is_ok_and(|document| {
        clyote_core::transform::Tool::ALL
            .into_iter()
            .any(|tool| !clyote_core::transform::stages(&document, tool).is_empty())
    });
    if holds_one {
        return refusal;
    }
    Refusal::new(
        ARGUMENT_INVALID,
        &pointer("stage"),
        "The Pipeline has no such stage: it holds no stage.",
    )
    .with_hint("Call without `stage`, or add one with `create_stage`.")
}

/// Let a call through, or refuse it before anything starts.
pub(crate) fn admit(
    server: &Server,
    tool: &Tool,
    arguments: &Arguments<'_>,
    class: Class,
) -> Result<Admitted, Refusal> {
    no_env_file(tool, arguments)?;
    let mut admitted = Admitted::none();
    for property in tool.properties {
        if matches!(property.kind, Kind::Bundle) {
            bundle(server, tool, arguments, &mut admitted)?;
            continue;
        }
        if matches!(property.kind, Kind::Pipelines { .. }) {
            other_pipelines(server, tool, arguments, property.name, &mut admitted)?;
            continue;
        }
        let Some(text) = arguments.text(property.name) else {
            continue;
        };
        let argument = pointer(property.name);
        if property.name == "from_openapi"
            && ["http://", "https://"]
                .iter()
                .any(|scheme| text.starts_with(scheme))
        {
            return Err(Refusal::new(
                ARGUMENT_INVALID,
                &argument,
                "`from` takes a source, or a file inside the working directory: not an address.",
            )
            .with_hint(
                "Download the document into the working directory, then give its path in `from`.",
            ));
        }
        if matches!(
            property.kind,
            Kind::Path | Kind::OutputPath | Kind::ServeProject | Kind::Pipeline(_)
        ) {
            not_the_audit_log(server, text, &argument)?;
        }
        match property.kind {
            Kind::Source => source_alone(server, text, &argument, &mut admitted)?,
            Kind::NameOrFile if property.name == "manifest" => {
                manifest_alone(server, text, &argument, &mut admitted)?;
            }
            Kind::NameOrFile => {
                if is_file_spelling(&server.workdir, text) {
                    not_the_audit_log(server, text, &argument)?;
                    let path = server.workdir.file(text, &argument)?;
                    admitted.pins.push(Pinned::take(path.clone()));
                    admitted.paths.push((property.name, path));
                } else if tool.name == "show_run" && arguments.text("pipeline").is_none() {
                    // Without it the command would pick a Pipeline this guard has not seen.
                    return Err(Refusal::new(
                        ARGUMENT_INVALID,
                        &pointer("pipeline"),
                        "Give the pipeline of the run, or the file of a run record.",
                    ));
                }
            }
            Kind::Path => {
                let path = server.workdir.file(text, &argument)?;
                admitted.pins.push(Pinned::take(path.clone()));
                admitted.paths.push((property.name, path));
            }
            Kind::OutputPath => {
                let path = server
                    .workdir
                    .inside(server.workdir.root(), text, &argument)?;
                if path.exists() && !path.is_file() {
                    return Err(Refusal::new(
                        ARGUMENT_INVALID,
                        &argument,
                        "The output path is occupied.",
                    ));
                }
                if tool.name == "enrich_approve_taxonomy" {
                    pin_taxonomy_temporary(server, &path, &argument, &mut admitted)?;
                }
                admitted.pins.push(Pinned::take(path.clone()));
                admitted.paths.push((property.name, path));
            }
            Kind::ServeProject => {
                let path = server.workdir.file(text, &argument)?;
                serve_project(server, &path, &argument, &mut admitted)?;
                admitted.paths.push((property.name, path));
            }
            Kind::Pipeline(usage) => {
                let file = pipeline_file(server, text, &argument)?;
                // Again on the file a name stands for.
                not_the_audit_log(server, &file, &argument)?;
                let path = server.workdir.file(&file, &argument)?;
                // Before the document is read: a Pipeline that is not on the list is answered
                // the same, whatever it holds.
                on_pipeline_list(server, &path, &argument)?;
                // Pinned before anything of them is checked: see `pin_documents`.
                let (pins, _held) = pin_documents(&server.workdir, &path);
                let uses = uses(tool, arguments, usage);
                for usage in &uses {
                    server
                        .workdir
                        .pipeline(&path, &argument, *usage)
                        .map_err(|refusal| no_stage(&path, arguments, refusal))?;
                }
                // Before the list is asked: a call that reads says which entry to add. `status` and
                // `sample` of a stage open its destination as `export` of it does, but a sample
                // over the file of `input` opens none.
                let stage = arguments.text("stage");
                if uses
                    .iter()
                    .any(|usage| matches!(usage, Use::Rows | Use::Status))
                    || (stage.is_some()
                        && matches!(tool.name, "status" | "sample")
                        && arguments.text("input").is_none())
                {
                    let opens = crate::stores::Opens::of(tool.name, stage);
                    admitted.stores = crate::stores::admit(server, &path, opens, &argument)?;
                    if tool.name == "status" {
                        admitted.stores.add_ledger(server, &path, stage);
                    }
                }
                allowed(server, &path, &argument)?;
                if tool.name == "create_stage" {
                    let inputs = arguments.value("transform_input");
                    crate::reads::check_added(server, inputs, &path, &argument)?;
                    stage_outputs(server, arguments, &path, &argument, &mut admitted)?;
                }
                if asks_a_model(tool, arguments) {
                    let document =
                        clyote_core::read_document_value(&path, "pipeline").map_err(|_| {
                            Refusal::new(
                                ARGUMENT_INVALID,
                                &argument,
                                "The Pipeline could not be read.",
                            )
                        })?;
                    crate::companion::check_enrich(&document, &argument)?;
                }
                if tool.name != "create_stage" {
                    known_stage(&path, arguments, uses.contains(&Use::Rows))?;
                }
                admitted.pins.extend(pins);
                admitted.paths.push((property.name, path.clone()));
                for usage in uses {
                    admitted.pipelines.push((path.clone(), usage));
                }
            }
            Kind::Bundle
            | Kind::Boolean
            | Kind::TextList { .. }
            | Kind::Text
            | Kind::Texts { .. }
            | Kind::Pipelines { .. }
            | Kind::Integer { .. }
            | Kind::Choice(_)
            | Kind::Confirm => {}
        }
    }
    if tool.name != "create_source" && arguments.value(WRITE) == Some(&Value::Bool(true)) {
        completed_manifest(server, &mut admitted)?;
    }
    if tool.name == "enrich_approve_taxonomy" && arguments.text("out").is_none() {
        pin_default_taxonomy(server, &mut admitted)?;
    }
    if arguments.value("sample") == Some(&Value::Bool(true)) {
        let source = arguments.text("source");
        if tool.name != "run" {
            sample_asked(server, source, &mut admitted)?;
        } else if source.is_none() {
            // Nothing is written outside the working directory.
            let pipeline = admitted.pipeline().to_path_buf();
            sample_place(server, &pipeline, &pointer("pipeline"))?;
        }
    }
    if let Class::Deletes { effect, scope } = class {
        confirmed(admitted.pipeline(), arguments, effect, scope)?;
        server.policy.spend_destructive_call()?;
    }
    if tool.name == "ops_copy_attachments" && !server.policy.locations.is_empty() {
        let bucket = arguments.text("target_bucket").unwrap_or_default();
        let prefix = arguments
            .text("target_prefix")
            .unwrap_or_default()
            .trim_matches('/');
        let target = [
            format!("{bucket}/{prefix}"),
            format!("gs://{bucket}/{prefix}"),
        ];
        if !locations_allowed(&server.workdir, &server.policy.locations, &target) {
            return Err(Refusal::new(
                NOT_ALLOWED,
                &pointer("target_bucket"),
                "The attachment target is outside the destination allow-list.",
            ));
        }
    }
    if tool.name == "validate" {
        listed_secrets(server, &admitted)?;
    }
    Ok(admitted)
}

/// Whether `text` is written as a reference of a secret store: `awssm:`, or
/// `projects/P/secrets/S/versions/V`, the form of the local secrets file too.
pub(crate) fn names_a_store(text: &str) -> bool {
    !text.chars().any(char::is_control)
        && (text.starts_with("awssm:")
            || matches!(
                text.split('/').collect::<Vec<_>>().as_slice(),
                ["projects", project, "secrets", secret, "versions", version]
                    if ![project, secret, version].iter().any(|part| part.is_empty())
            ))
}

/// The first reference of a store in `value` that `listed` does not hold.
fn unlisted_reference<'a>(value: &'a Value, listed: &[String]) -> Option<&'a str> {
    match value {
        // A reference is never a template, such as the path of a request can be.
        Value::String(text) => {
            (names_a_store(text) && !text.contains("{{") && !reference_listed(listed, text))
                .then_some(text.as_str())
        }
        Value::Array(items) => items
            .iter()
            .find_map(|item| unlisted_reference(item, listed)),
        Value::Object(entries) => entries
            .values()
            .find_map(|item| unlisted_reference(item, listed)),
        _ => None,
    }
}

/// `validate` reads no secret, so it says here what a run would be refused: a secret of a store
/// that a Pipeline of the call, or its source manifest, names and `--secret-ref` does not.
fn listed_secrets(server: &Server, admitted: &Admitted) -> Result<(), Refusal> {
    let Some(listed) = server
        .environment
        .iter()
        .find(|(name, _)| name == SECRET_REFS)
        .and_then(|(_, value)| value.to_str())
    else {
        return Ok(());
    };
    let listed: Vec<String> = listed.lines().map(str::to_owned).collect();
    // Which references are versions of a listed one is the store's rule.
    register_secret_syntaxes();
    let argument = if admitted.path("serve_project").as_os_str().is_empty() {
        "pipeline"
    } else {
        "serve_project"
    };
    for (path, _) in &admitted.pipelines {
        // The settings file gives only what `written_beside` writes: nothing else of it is read.
        let linked = server
            .workdir
            .bundle_documents(path)
            .into_iter()
            .filter(|file| file.file_name().is_none_or(|name| name != "settings.yaml"));
        for file in std::iter::once(path.clone()).chain(linked) {
            // A document that cannot be read is the command's to refuse.
            let Ok(document) = clyote_core::read_document_value(&file, "pipeline") else {
                continue;
            };
            let document = clyote_core::settings::written_beside(path, document);
            if let Some(reference) = unlisted_reference(&document, &listed) {
                return Err(Refusal::new(
                    SECRET_NOT_ALLOWED,
                    &pointer(argument),
                    not_listed_words(reference),
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_that_is_a_source_is_said_with_the_tools_to_call() {
        let said = no_pipeline("orders", Some(Known::Not));
        assert!(!said.contains("source"), "{said}");
        let said = no_pipeline("pokeapi", Some(Known::Source));
        assert!(
            said.contains("`pokeapi` is a source. Try it: call `sample`"),
            "{said}"
        );
        let said = no_pipeline("pokeapi", Some(Known::Unsure));
        assert!(said.contains("If `pokeapi` is a source: "), "{said}");
    }

    #[test]
    fn a_template_or_a_path_with_an_empty_part_is_no_reference() {
        let path = "projects/{{ config.project }}/secrets/{{ config.name }}/versions/latest";
        let document = serde_json::json!({"streams": [{"path": path}]});
        assert_eq!(unlisted_reference(&document, &[]), None);
        assert!(!names_a_store("projects//secrets/s/versions/1"));
        assert!(!names_a_store("projects/p/secrets//versions/1"));
        assert!(!names_a_store("projects/p/secrets/s/versions/"));
        let reference = "projects/p/secrets/s/versions/1";
        let document = serde_json::json!({"password_secret": reference});
        assert_eq!(unlisted_reference(&document, &[]), Some(reference));
    }

    #[test]
    fn a_list_entry_allows_the_place_it_names_and_the_places_below_it() {
        assert!(within("team-bucket", "team-bucket"));
        assert!(within("team-bucket/raw", "team-bucket"));
        assert!(within("team-bucket/raw", "team-bucket/"));
        assert!(!within("team-bucket-two", "team-bucket"));
        assert!(!within("team", "team-bucket"));
        assert!(within("db.internal/sales", "db.internal/sales"));
        assert!(!within("db.internal/sales", "db.internal/sale"));
    }

    #[test]
    fn a_bucket_behind_its_own_endpoint_is_allowed_only_by_an_entry_naming_that_origin() {
        let (_, workdir) = sandbox("endpoint");
        let check = |entries: &[&str], kind: &str, config: Value| {
            let entries: Vec<String> = entries.iter().map(|entry| (*entry).to_owned()).collect();
            let block = serde_json::json!({"manifest": kind, "config": config});
            destination_allowed(&workdir, &entries, workdir.root(), kind, &block)
        };
        let own = serde_json::json!({"bucket": "acme-lake"});
        let elsewhere = serde_json::json!({
            "bucket": "acme-lake", "endpoint": "https://Store.Example:443/"
        });
        // The provider's own endpoint: the old entries, and the store's own scheme.
        assert_eq!(check(&["acme-lake"], "s3", own.clone()), Ok(()));
        assert_eq!(check(&["s3://acme-lake"], "s3", own.clone()), Ok(()));
        assert_eq!(check(&["gs://acme-lake"], "gcs", own.clone()), Ok(()));
        // A Cloud Storage entry allows no S3 bucket of the same name.
        assert_eq!(check(&["gs://acme-lake"], "s3", own), Err(None));
        for entries in [&["acme-lake"][..], &["gs://acme-lake"], &["store.example"]] {
            assert_eq!(
                check(entries, "s3", elsewhere.clone()),
                Err(Some("endpoint")),
                "{entries:?}"
            );
        }
        let origin = "https://store.example/acme-lake";
        assert_eq!(check(&[origin], "s3", elsewhere.clone()), Ok(()));
        assert_eq!(
            check(&["https://store.example"], "s3", elsewhere.clone()),
            Ok(())
        );
        // The origin is named, with another bucket.
        assert_eq!(
            check(&["https://store.example/other"], "s3", elsewhere.clone()),
            Err(None)
        );
        assert_eq!(
            check(&["http://store.example/acme-lake"], "s3", elsewhere),
            Err(Some("endpoint"))
        );
    }

    #[test]
    fn every_address_setting_of_a_destination_needs_an_entry_naming_its_origin() {
        let (_, workdir) = sandbox("addresses");
        let listed: Vec<String> = vec!["acme-lake".to_owned()];
        let check = |entries: &[String], block: Value| {
            destination_allowed(&workdir, entries, workdir.root(), "gcs", &block)
        };
        let catalog = |catalog: Value| serde_json::json!({"config": {"bucket": "acme-lake", "iceberg": {"catalog": catalog}}});
        let biglake = catalog(serde_json::json!({
            "type": "biglake", "uri": "https://biglake.googleapis.com/iceberg/v1/restcatalog"
        }));
        assert_eq!(check(&listed, biglake), Ok(()));
        let rest = catalog(serde_json::json!({"uri": "https://catalog.example/api"}));
        assert_eq!(
            check(&listed, rest.clone()),
            Err(Some("iceberg.catalog.uri"))
        );
        let both = [listed.clone(), vec!["https://catalog.example".to_owned()]].concat();
        assert_eq!(check(&both, rest), Ok(()));
        let token = catalog(serde_json::json!({
            "uri": "https://catalog.example/api",
            "auth": {"token_uri": "https://login.example/token"}
        }));
        assert_eq!(
            check(&both, token),
            Err(Some("iceberg.catalog.auth.token_uri"))
        );
        for (setting, config) in [
            (
                "url",
                serde_json::json!({"bucket": "acme-lake", "url": "https://db.example"}),
            ),
            (
                "endpoint",
                serde_json::json!({"bucket": "acme-lake", "endpoint": "https://api.example"}),
            ),
            (
                "control.endpoint",
                serde_json::json!({"control": {"endpoint": "https://store.example"}}),
            ),
            (
                "endpoint",
                serde_json::json!({"bucket": "acme-lake", "endpoint": 1}),
            ),
        ] {
            let block = serde_json::json!({"config": config});
            assert_eq!(check(&listed, block), Err(Some(setting)), "{setting}");
        }
        let secret = serde_json::json!({
            "config": {"bucket": "acme-lake"}, "secrets": {"endpoint": "reference"}
        });
        assert_eq!(check(&listed, secret), Err(Some("endpoint")));
    }

    #[test]
    fn the_control_location_of_a_destination_is_a_place_of_the_list_too() {
        let (dir, workdir) = sandbox("control");
        // Each destination type with its own place, and a `control` block of each kind of store.
        let destinations = [
            (
                "gcs",
                serde_json::json!({"bucket": "acme-lake"}),
                "gs://acme-lake",
            ),
            (
                "s3",
                serde_json::json!({"bucket": "acme-lake"}),
                "s3://acme-lake",
            ),
            (
                "azure_blob",
                serde_json::json!({"account": "acme", "container": "lake"}),
                "azure://acme/lake",
            ),
            (
                "bigquery",
                serde_json::json!({"project": "acme", "dataset": "sales"}),
                "bigquery://acme/sales",
            ),
            (
                "databricks",
                serde_json::json!({"host": "dbc.example.com", "schema": "s", "target_schema": "s"}),
                "dbc.example.com/s",
            ),
            (
                "pubsub",
                serde_json::json!({"bucket": "acme-topic"}),
                "acme-topic",
            ),
        ];
        let local = dir.join("work/state").display().to_string();
        let controls = [
            (
                serde_json::json!({"type": "gcs", "bucket": "acme-control"}),
                "gs://acme-control".to_owned(),
            ),
            (
                serde_json::json!({"type": "s3", "bucket": "acme-control", "prefix": "state"}),
                "s3://acme-control".to_owned(),
            ),
            (
                serde_json::json!({"type": "azure_blob", "account": "acme", "container": "control"}),
                "azure://acme/control".to_owned(),
            ),
            (
                serde_json::json!({"type": "postgres", "host": "db.internal", "database": "state"}),
                "db.internal/state".to_owned(),
            ),
            (
                serde_json::json!({"type": "local", "path": local}),
                local.clone(),
            ),
        ];
        for (kind, config, own) in &destinations {
            for (control, place) in &controls {
                let mut config = config.clone();
                config["control"] = control.clone();
                let block = serde_json::json!({"manifest": kind, "config": config});
                let allow = |entries: &[&str]| {
                    let entries: Vec<String> =
                        entries.iter().map(|entry| (*entry).to_owned()).collect();
                    destination_allowed(&workdir, &entries, workdir.root(), kind, &block)
                };
                assert_eq!(allow(&[own]), Err(Some("control")), "{kind} {control}");
                assert_eq!(allow(&[own, place]), Ok(()), "{kind} {control}");
            }
        }
    }

    #[test]
    fn a_postgres_control_place_is_a_database_and_its_schema() {
        let (_, workdir) = sandbox("control-database");
        let block = |schema: Option<&str>| {
            let mut control = serde_json::json!({
                "type": "postgres", "host": "db", "port": 6432, "database": "production",
            });
            if let Some(schema) = schema {
                control["target_schema"] = schema.into();
            }
            serde_json::json!({"config": {"bucket": "acme-lake", "control": control}})
        };
        let allows = |entry: &str, block: &Value| {
            let entries = vec!["gs://acme-lake".to_owned(), entry.to_owned()];
            destination_allowed(&workdir, &entries, workdir.root(), "gcs", block).is_ok()
        };
        let named = block(Some("clyote"));
        for (entry, allowed) in [
            ("db:6432/production", true),
            ("db:6432/production/clyote", true),
            // A database of that name is not the schema, and no other database is.
            ("db:6432/clyote", false),
            ("db:6432/sandbox", false),
            ("db:6432/production/other", false),
            ("db:5433/production", false),
            // Without a port an entry names 5432.
            ("db/production", false),
            ("db/production/clyote", false),
        ] {
            assert_eq!(allows(entry, &named), allowed, "{entry}");
        }
        // A block that names no schema takes the one of control records.
        let unnamed = block(None);
        assert!(allows("db:6432/production", &unnamed));
        assert!(allows("db:6432/production/clyote", &unnamed));
        assert!(!allows("db:6432/production/public", &unnamed));
    }

    #[test]
    fn a_control_place_that_cannot_be_compared_is_refused() {
        let (_, workdir) = sandbox("control-unread");
        let entries: Vec<String> = ["gs://acme-lake", "gs://acme-control", "acme-control"]
            .iter()
            .map(|entry| (*entry).to_owned())
            .collect();
        let allow =
            |block: &Value| destination_allowed(&workdir, &entries, workdir.root(), "gcs", block);
        let listed = serde_json::json!({"type": "gcs", "bucket": "acme-control"});
        let block = |control: Value| serde_json::json!({"config": {"bucket": "acme-lake", "control": control}});
        assert_eq!(allow(&block(listed.clone())), Ok(()));
        for control in [
            serde_json::json!("gs://acme-control"),
            serde_json::json!({"bucket": "acme-control"}),
            serde_json::json!({"type": "tape", "bucket": "acme-control"}),
            serde_json::json!({"type": "gcs"}),
            // The store would open the bucket; a type that names a container would be compared.
            serde_json::json!({"type": "azure_blob", "bucket": "elsewhere", "account": "a", "container": "acme-control"}),
            serde_json::json!({"type": "postgres", "host": "db.internal", "database": "d", "bucket": "elsewhere"}),
        ] {
            assert_eq!(
                allow(&block(control.clone())),
                Err(Some("control")),
                "{control}"
            );
        }
        for secret in ["control", "control.bucket", "control.host"] {
            let mut taken = block(listed.clone());
            taken["secrets"] = serde_json::json!({secret: "env:PLACE"});
            assert_eq!(allow(&taken), Err(Some("control")), "{secret}");
        }
        // The credential of the store is not its place.
        let mut credential = block(listed);
        credential["secrets"] = serde_json::json!({"control_secret": "env:PASSWORD"});
        assert_eq!(allow(&credential), Ok(()));
    }

    #[test]
    fn the_control_location_of_settings_yaml_is_held_to_the_list() {
        let (dir, workdir) = sandbox("control-settings");
        let work = dir.join("work");
        std::fs::create_dir_all(work.join("pipelines")).unwrap();
        let pipeline = work.join("pipelines/c.yaml");
        std::fs::write(&pipeline, "kind: pipeline\n").unwrap();
        std::fs::write(
            work.join("settings.yaml"),
            "api_version: clyote/v1\nkind: settings\ncontrol:\n  type: gcs\n  bucket: acme-control\n",
        )
        .unwrap();
        let document = serde_json::json!({
            "destination": {"manifest": "gcs", "config": {"bucket": "acme-lake"}}
        });
        let written = clyote_core::settings::control_written_beside(&pipeline, document).unwrap();
        let entries = vec!["gs://acme-lake".to_owned()];
        assert_eq!(
            destination_allowed(
                &workdir,
                &entries,
                workdir.root(),
                "gcs",
                &written["destination"]
            ),
            Err(Some("control"))
        );
    }

    #[test]
    fn a_dataset_and_a_container_are_places_a_list_can_name() {
        let (_, workdir) = sandbox("datasets");
        let allows = |entry: &str, kind: &str, config: Value| {
            let entries = vec![entry.to_owned()];
            let block = serde_json::json!({"manifest": kind, "config": config});
            destination_allowed(&workdir, &entries, workdir.root(), kind, &block).is_ok()
        };
        let dataset = serde_json::json!({"project": "acme", "dataset": "sales"});
        for (entry, allowed) in [
            ("bigquery://acme/sales", true),
            ("bigquery://acme", true),
            ("bigquery://acme/other", false),
            // A bucket or a directory of the same name is another place.
            ("acme/sales", false),
            ("acme", false),
        ] {
            assert_eq!(
                allows(entry, "bigquery", dataset.clone()),
                allowed,
                "{entry}"
            );
        }
        let container = serde_json::json!({"account": "acme", "container": "lake", "path": "raw"});
        for (entry, allowed) in [
            ("azure://acme/lake", true),
            ("azure://acme", true),
            ("azure://acme/lake/raw", true),
            ("azure://acme/lake/curated", false),
            ("acme/lake", false),
            // The prefix in the container is no directory of this machine.
            ("raw", false),
            (".", false),
        ] {
            assert_eq!(
                allows(entry, "azure_blob", container.clone()),
                allowed,
                "{entry}"
            );
        }
        // Behind an endpoint of its own the place is of that origin.
        let own = serde_json::json!(
            {"account": "acme", "container": "lake", "endpoint": "https://store.example"}
        );
        assert!(allows(
            "https://store.example/acme/lake",
            "azure_blob",
            own.clone()
        ));
        assert!(!allows("azure://acme/lake", "azure_blob", own));
    }

    #[test]
    fn a_dotted_destination_value_is_read_as_the_nested_setting_it_becomes() {
        let mut config = serde_json::Map::new();
        assert!(insert_value(
            &mut config,
            "iceberg.catalog.uri",
            "https://c.example"
        ));
        assert!(insert_value(&mut config, "decimal", r#"{"precision": 38}"#));
        assert!(insert_value(&mut config, "port", " 3307 "));
        assert!(insert_value(&mut config, "control.port", "6432"));
        // Every other setting of a place is a text, also one that is all digits.
        assert!(insert_value(&mut config, "target_schema", "2026"));
        assert!(!insert_value(
            &mut config,
            "iceberg.catalog.uri",
            "https://d.example"
        ));
        assert_eq!(
            Value::Object(config),
            serde_json::json!({
                "iceberg": {"catalog": {"uri": "https://c.example"}},
                "decimal": {"precision": 38},
                "port": 3307,
                "control": {"port": 6432},
                "target_schema": "2026"
            })
        );
    }

    #[test]
    fn the_bound_on_destructive_calls_is_spent_one_call_at_a_time() {
        let policy = Policy::new(Vec::new(), Vec::new(), 2);
        assert!(policy.spend_destructive_call().is_ok());
        assert!(policy.spend_destructive_call().is_ok());
        let refused = policy.spend_destructive_call().unwrap_err();
        assert_eq!(refused.code, DESTRUCTIVE_LIMIT);
        assert_eq!(
            Policy::new(Vec::new(), Vec::new(), 0)
                .spend_destructive_call()
                .unwrap_err()
                .code,
            DESTRUCTIVE_LIMIT
        );
    }

    fn sandbox(name: &str) -> (PathBuf, Workdir) {
        let dir =
            std::env::temp_dir().join(format!("clyote-mcp-guard-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("work")).unwrap();
        std::fs::create_dir_all(dir.join("outside")).unwrap();
        let dir = dir.canonicalize().unwrap();
        let workdir = Workdir::open(&dir.join("work")).unwrap();
        (dir, workdir)
    }

    const MANIFEST: &str = "api_version: clyote/v1\nkind: manifest\nid: s\nversion: 1.0.0\n";

    /// A Pipeline of a bundle with its manifest, checked and pinned as a call would be.
    fn admitted_pipeline(dir: &Path, workdir: &Workdir) -> Admitted {
        let work = dir.join("work");
        std::fs::create_dir_all(work.join("pipelines")).unwrap();
        std::fs::create_dir_all(work.join("manifests/s")).unwrap();
        std::fs::write(
            work.join("pipelines/c.yaml"),
            "kind: pipeline\nid: c\nsource:\n  manifest: s\ndestination:\n  manifest: local\n  config:\n    path: data\n",
        )
        .unwrap();
        std::fs::write(work.join("manifests/s/manifest.yaml"), MANIFEST).unwrap();
        let path = workdir.file("pipelines/c.yaml", "/pipeline").unwrap();
        let mut admitted = Admitted::none();
        admitted.pins.push(Pinned::take(path.clone()));
        for linked in workdir.bundle_documents(&path) {
            admitted.pins.push(Pinned::take(linked));
        }
        admitted.pipelines.push((path, Use::Write));
        admitted
    }

    #[test]
    fn the_checks_read_the_documents_as_they_were_pinned() {
        let (dir, workdir) = sandbox("held");
        let work = dir.join("work");
        std::fs::create_dir_all(work.join("pipelines")).unwrap();
        std::fs::write(work.join("pipelines/c.yaml"), "kind: pipeline\nid: c\n").unwrap();
        let path = workdir.file("pipelines/c.yaml", "/pipeline").unwrap();
        let id = || clyote_core::read_document_value(&path, "pipeline").unwrap()["id"].clone();
        let (pins, held) = pin_documents(&workdir, &path);
        std::fs::write(&path, "kind: pipeline\nid: other\n").unwrap();
        assert_eq!(id(), "c", "a check reads what was pinned");
        drop(held);
        assert_eq!(id(), "other");
        let mut admitted = Admitted::none();
        admitted.pins = pins;
        assert!(admitted.verify(&workdir).is_err());
    }

    #[test]
    fn the_pins_of_a_pipeline_cover_the_settings_of_its_folder() {
        let (dir, workdir) = sandbox("appears");
        let work = dir.join("work");
        std::fs::create_dir_all(work.join("pipelines")).unwrap();
        std::fs::write(work.join("pipelines/c.yaml"), "kind: pipeline\nid: c\n").unwrap();
        let path = workdir.file("pipelines/c.yaml", "/pipeline").unwrap();
        let mut admitted = Admitted::none();
        admitted.pins = pin_documents(&workdir, &path).0;
        assert!(admitted.verify(&workdir).is_ok());
        std::fs::write(
            work.join("settings.yaml"),
            "api_version: clyote/v1\nkind: settings\n",
        )
        .unwrap();
        assert!(admitted.verify(&workdir).is_err());
    }

    #[test]
    fn a_pipeline_that_is_unchanged_passes_the_check_before_the_child_starts() {
        let (dir, workdir) = sandbox("same");
        let admitted = admitted_pipeline(&dir, &workdir);
        assert_eq!(
            admitted.pins.len(),
            2,
            "the Pipeline and the manifest it names"
        );
        assert!(admitted.verify(&workdir).is_ok());
    }

    #[test]
    fn a_document_edited_between_the_check_and_the_child_refuses_the_call() {
        let (dir, workdir) = sandbox("edited");
        let admitted = admitted_pipeline(&dir, &workdir);
        std::fs::write(
            dir.join("work/manifests/s/manifest.yaml"),
            MANIFEST.replace("version: 1.0.0", "version: 2.0.0"),
        )
        .unwrap();
        assert_eq!(
            admitted.verify(&workdir).unwrap_err().code,
            DOCUMENT_CHANGED
        );
    }

    #[test]
    fn a_value_the_command_would_open_as_a_file_is_checked_as_a_file() {
        let (_, workdir) = sandbox("spelling");
        for file in ["sources/a", "a.yaml", "a.yml", "record.json"] {
            assert!(is_file_spelling(&workdir, file), "{file}");
        }
        for name in [
            "github",
            "local",
            "yaml",
            "0190b7c4-2f3a-7c11-9d52-5f1e8a1b2c3d",
        ] {
            assert!(!is_file_spelling(&workdir, name), "{name}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_link_swapped_between_the_check_and_the_child_refuses_the_call() {
        let (dir, workdir) = sandbox("swapped");
        let admitted = admitted_pipeline(&dir, &workdir);
        // The manifest becomes a link to a document outside the working directory.
        let manifest = dir.join("work/manifests/s/manifest.yaml");
        std::fs::write(dir.join("outside/manifest.yaml"), MANIFEST).unwrap();
        std::fs::remove_file(&manifest).unwrap();
        std::os::unix::fs::symlink(dir.join("outside/manifest.yaml"), &manifest).unwrap();
        assert_eq!(
            admitted.verify(&workdir).unwrap_err().code,
            DOCUMENT_CHANGED
        );

        // A directory above a document becomes a link: the same file by name, another by path.
        let (dir, workdir) = sandbox("swapped-parent");
        std::fs::create_dir_all(dir.join("work/docs")).unwrap();
        std::fs::write(dir.join("work/docs/a.yaml"), "kind: pipeline\nid: a\n").unwrap();
        let path = workdir.file("docs/a.yaml", "/pipeline").unwrap();
        let mut admitted = Admitted::none();
        admitted.pins.push(Pinned::take(path));
        std::fs::create_dir_all(dir.join("outside/docs")).unwrap();
        std::fs::write(dir.join("outside/docs/a.yaml"), "kind: pipeline\nid: a\n").unwrap();
        std::fs::rename(dir.join("work/docs"), dir.join("work/docs-moved")).unwrap();
        std::os::unix::fs::symlink(dir.join("outside/docs"), dir.join("work/docs")).unwrap();
        assert_eq!(
            admitted.verify(&workdir).unwrap_err().code,
            DOCUMENT_CHANGED
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_manifest_link_led_to_another_file_of_the_project_refuses_the_call() {
        let (dir, workdir) = sandbox("led-elsewhere");
        let work = dir.join("work");
        let path = admitted_pipeline(&dir, &workdir).pipelines[0].0.clone();
        let link = work.join("manifests/s/manifest.yaml");
        std::fs::rename(&link, work.join("first.yaml")).unwrap();
        std::fs::write(
            work.join("second.yaml"),
            MANIFEST.replace("version: 1.0.0", "version: 2.0.0"),
        )
        .unwrap();
        std::os::unix::fs::symlink(work.join("first.yaml"), &link).unwrap();
        let mut admitted = Admitted::none();
        admitted.pins = pin_documents(&workdir, &path).0;
        assert!(admitted.verify(&workdir).is_ok());
        std::fs::remove_file(&link).unwrap();
        std::os::unix::fs::symlink(work.join("second.yaml"), &link).unwrap();
        assert_eq!(
            admitted.verify(&workdir).unwrap_err().code,
            DOCUMENT_CHANGED
        );
    }

    #[cfg(unix)]
    #[test]
    fn the_settings_of_a_folder_are_held_as_its_pipeline_is() {
        let (dir, workdir) = sandbox("settings-link");
        let work = dir.join("work");
        std::fs::create_dir_all(work.join("pipelines")).unwrap();
        std::fs::write(work.join("pipelines/c.yaml"), "kind: pipeline\nid: c\n").unwrap();
        let path = workdir.file("pipelines/c.yaml", "/pipeline").unwrap();
        let text = "api_version: clyote/v1\nkind: settings\n";
        std::fs::write(work.join("settings.yaml"), text).unwrap();
        assert!(workdir.pipeline(&path, "/pipeline", Use::Rows).is_ok());
        std::fs::remove_file(work.join("settings.yaml")).unwrap();
        std::fs::write(dir.join("outside/settings.yaml"), text).unwrap();
        std::os::unix::fs::symlink(
            dir.join("outside/settings.yaml"),
            work.join("settings.yaml"),
        )
        .unwrap();
        for usage in [Use::Rows, Use::Status, Use::Write, Use::Validate] {
            let refused = workdir.pipeline(&path, "/pipeline", usage).unwrap_err();
            assert_eq!(refused.code, crate::confine::PATH_OUTSIDE);
        }
    }
}
