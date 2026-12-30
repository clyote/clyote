//! The working directory given at start-up, and the rule that keeps the server inside it: a path
//! a tool receives, and a document a pipeline links, must lie in that directory after symbolic
//! links are followed.
use std::path::{Component, Path, PathBuf};

use clyote_core::commit::hidden_area::HIDDEN_AREA;
use clyote_core::home::Folders;
use serde_json::Value;

use crate::guard::{env_file_refused, names_env_file};

/// A call the server refuses before it runs anything: a registered code, the JSON Pointer of the
/// argument at fault, a message and, where the code's own action does not fit, what to do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Refusal {
    pub(crate) code: &'static str,
    pub(crate) path: String,
    pub(crate) message: String,
    pub(crate) hint: Option<&'static str>,
}

impl Refusal {
    pub(crate) fn new(code: &'static str, path: &str, message: impl Into<String>) -> Self {
        Self {
            code,
            path: path.to_owned(),
            message: message.into(),
            hint: None,
        }
    }

    pub(crate) fn with_hint(mut self, hint: &'static str) -> Self {
        self.hint = Some(hint);
        self
    }
}

pub(crate) const PATH_OUTSIDE: &str = "CLY-MCP-PATH-OUTSIDE-WORKDIR";
pub(crate) const ARGUMENT_INVALID: &str = "CLY-MCP-ARGUMENT-INVALID";
pub(crate) const SOURCE_TYPE_REFUSED: &str = "CLY-MCP-SOURCE-TYPE-REFUSED";
pub(crate) const DESTINATION_TYPE_REFUSED: &str = "CLY-MCP-DESTINATION-TYPE-REFUSED";

/// The source types `clyote-transform` and `clyote enrich` read in this build: a `view` of another pipeline, `files`
/// in Cloud Storage (`gs://` only, see [`Workdir::files`]), and the `derived` output of a run.
const COMPANION_SOURCES: [&str; 3] = ["view", "files", "derived"];
/// The destination types `clyote-transform` and `clyote enrich` write in this build. Iceberg is left out: its catalog is
/// a host the document names, and no tool here reaches one.
const COMPANION_DESTINATIONS: [&str; 2] = ["gcs", "local"];
/// The destination types `export` and `query` read.
const ROWS_DESTINATIONS: [&str; 6] = ["duckdb", "gcs", "local", "s3", "azure_blob", "postgres"];
/// The destination types `status`, `list_runs`, `show_state` and `show_run` read. Their command,
/// as that of `export` and `query`, is given what the stores of the call need (see
/// [`crate::stores`]). The `control` location of a `kafka`, `pubsub` or `sheets` destination is
/// left to `clyote` itself, as are the other database destinations.
const STATUS_DESTINATIONS: [&str; 7] = [
    "gcs",
    "bigquery",
    "duckdb",
    "local",
    "s3",
    "azure_blob",
    "postgres",
];

/// What a tool does with the pipeline it was given.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Use {
    /// Checks the documents offline.
    Validate,
    /// Reads from the source.
    Read,
    /// Reads from the source and writes to the destination.
    Write,
    /// Reads or checks the destination without reading from the source.
    Destination,
    /// Reads the commit pointer of a run: the destination is one of [`STATUS_DESTINATIONS`], a
    /// local one is confined as it is for a run, and no source is read.
    Status,
    /// Reads committed rows, as `query` and `export` do: the destination is one of
    /// [`ROWS_DESTINATIONS`], a local one is confined as it is for a run, and no source is read.
    /// The files that stages of the document name are read as a companion reads them.
    Rows,
    /// Runs `clyote-transform` or `clyote enrich`: reads a source of a type they read here, writes to a destination of a
    /// type they write here, and reads the local files the document names.
    Companion,
    /// Works on the sample of the Pipeline, which has a folder of its own: the files the document
    /// names are read, and neither its source nor its destination is opened.
    Sample,
}

/// The keys whose string value names a file a companion tool reads: a `path` (the list of a
/// filter, the origin directory of a view), a `file` (instructions, a taxonomy), a `prompt`, and
/// the `sql` of an output.
const FILE_KEYS: [&str; 4] = ["path", "file", "prompt", "sql"];

/// The key of a list whose strings name files a companion tool reads: the `instructions` of an
/// `clyote enrich` operation, a list of paths that `clyote enrich` joins to the pipeline's directory and reads.
const FILE_LIST_KEY: &str = "instructions";

/// Whether `document` writes a `clyote-transform` or `enrich` key with a stage.
fn holds_stages(document: &Value) -> bool {
    use clyote_core::transform::{Tool, stages};
    Tool::ALL
        .into_iter()
        .any(|tool| !stages(document, tool).is_empty())
}

/// The source type of a manifest: its `kind`, where the `view` type reads `kind: clyote-view`.
fn source_type(manifest: &Value) -> &str {
    match manifest.get("kind").and_then(Value::as_str) {
        None | Some("manifest") => "api",
        Some(clyote_core::product::document::VIEW_KIND) => "view",
        Some(kind) => kind,
    }
}

/// The type of the source of the Pipeline at `path` when it is not `api`, and whether `run` reads
/// it all the same, in place through its stages. None for a file that cannot be read.
pub(crate) fn other_source(path: &Path) -> Option<(String, bool)> {
    let document = clyote_core::read_document_value(path, "pipeline").ok()?;
    let manifest = clyote_core::resolve_pipeline_blocks(path, &document)?.source_manifest_path?;
    let manifest = clyote_core::read_document_value(&manifest, "manifest").ok()?;
    let kind = source_type(&manifest);
    let in_place = matches!(kind, "view" | "files") && holds_stages(&document);
    (kind != "api").then(|| (kind.to_owned(), in_place))
}

/// Whether `export` reads every destination of the Pipeline at `path`. `true` for a file that
/// cannot be read.
pub(crate) fn export_reads(path: &Path) -> bool {
    !names_a_destination_outside(path, &ROWS_DESTINATIONS)
}

/// Whether `status` refuses a destination of the Pipeline at `path`: one of a type that is not in
/// [`STATUS_DESTINATIONS`]. `false` for a file that cannot be read.
pub(crate) fn status_refuses(path: &Path) -> bool {
    names_a_destination_outside(path, &STATUS_DESTINATIONS)
}

/// Whether a destination of the Pipeline at `path` is of a type that is not in `types`.
fn names_a_destination_outside(path: &Path, types: &[&str]) -> bool {
    let Ok(document) = clyote_core::read_document_value(path, "pipeline") else {
        return false;
    };
    document
        .get("destination")
        .into_iter()
        .chain(stage_destinations(&document))
        .any(|block| {
            let holder = serde_json::json!({ "destination": block });
            clyote_core::resolve_pipeline_blocks(path, &holder)
                .and_then(|blocks| blocks.destination_type)
                .is_some_and(|kind| !types.contains(&kind.as_str()))
        })
}

/// The `destination` blocks the stages of `document` name.
pub(crate) fn stage_destinations(document: &Value) -> Vec<&Value> {
    use clyote_core::transform::{Tool, stages};
    Tool::ALL
        .into_iter()
        .flat_map(|tool| stages(document, tool))
        .filter_map(|entry| entry.value.get("destination"))
        .collect()
}

/// Every string under one of [`FILE_KEYS`], and every string of a [`FILE_LIST_KEY`] list, anywhere
/// in `value`.
fn file_names<'a>(value: &'a Value, names: &mut Vec<(&'a str, &'a str)>) {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                if FILE_KEYS.contains(&key.as_str())
                    && let Some(text) = child.as_str()
                {
                    names.push((key.as_str(), text));
                }
                if key.as_str() == FILE_LIST_KEY
                    && let Some(items) = child.as_array()
                {
                    names.extend(
                        items
                            .iter()
                            .filter_map(Value::as_str)
                            .map(|name| (FILE_LIST_KEY, name)),
                    );
                }
                file_names(child, names);
            }
        }
        Value::Array(items) => {
            for item in items {
                file_names(item, names);
            }
        }
        _ => {}
    }
}

/// The names of `types` in code spans, joined as alternatives: "`gcs` or `local`".
fn quoted(types: &[&str]) -> String {
    let names: Vec<String> = types.iter().map(|name| format!("`{name}`")).collect();
    names.join(" or ")
}

/// The refusal of a companion's document that this check cannot read, so that the paths it names
/// cannot be judged. The companion would read it too; a document neither can read is not run.
fn unreadable(argument: &str, what: &str) -> Refusal {
    Refusal::new(
        ARGUMENT_INVALID,
        argument,
        format!("The {what} document cannot be read, so the paths it names cannot be checked."),
    )
}

pub(crate) struct Workdir {
    root: PathBuf,
}

/// Whether `root`, a resolved directory, holds too much to serve: the root of a file system, or
/// the home directory.
pub(crate) fn too_broad(root: &Path, home: Option<&Path>) -> bool {
    root.parent().is_none()
        || home
            .and_then(|home| home.canonicalize().ok())
            .is_some_and(|home| home == root)
}

/// A path that starts with `~` is refused: write it in full.
pub(crate) fn not_from_home(text: &str, argument: &str) -> Result<(), Refusal> {
    if text.starts_with('~') {
        return Err(Refusal::new(
            ARGUMENT_INVALID,
            argument,
            "A path that starts with `~` is refused: write it in full.",
        ));
    }
    Ok(())
}

/// `refusal` of the `path` of a destination, naming that path. A secret or an address, which can
/// hold a password, is not repeated.
fn named_destination(mut refusal: Refusal, section: &str, path: &str) -> Refusal {
    if refusal.code == PATH_OUTSIDE && section == "config" && !path.contains("://") {
        refusal.message = format!(
            "`{}`, the `path` of the destination, leaves the working directory the server was started with.",
            path.escape_debug()
        );
    }
    refusal
}

/// `path` as the operating system reads it: each existing component has its symbolic links
/// followed before the next one is applied, so `link/..` is the parent of the link's target and
/// not the directory that holds the link. The components after the first one that does not exist
/// are kept by name, so the path of a file a run would create can be judged too. `None` for a
/// broken link, for `..` above the root and for `..` after a component that does not exist.
fn resolved(path: &Path) -> Option<PathBuf> {
    let mut current = PathBuf::new();
    let mut missing = false;
    for component in path.components() {
        match component {
            Component::Prefix(_) | Component::RootDir => current.push(component),
            Component::CurDir => {}
            Component::ParentDir => {
                if missing || !current.pop() {
                    return None;
                }
            }
            Component::Normal(name) => {
                current.push(name);
                if !missing {
                    if std::fs::symlink_metadata(&current).is_ok() {
                        current = current.canonicalize().ok()?;
                    } else {
                        missing = true;
                    }
                }
            }
        }
    }
    Some(current)
}

impl Workdir {
    /// `path` with every symbolic link followed, for a path that need not exist yet (the part
    /// after the first missing component is kept by name). `None` for a broken link and for `..`
    /// above the root.
    pub(crate) fn resolve(path: &Path) -> Option<PathBuf> {
        resolved(path)
    }

    /// The working directory `dir`, which must be an existing directory.
    pub(crate) fn open(dir: &Path) -> Option<Self> {
        let root = dir.canonicalize().ok()?;
        root.is_dir().then_some(Self { root })
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    /// The `settings.yaml` a command reads for `pipeline`, when its folder is in the working
    /// directory, leads to no file outside it: a link is followed by the command.
    fn settings_inside(&self, pipeline: &Path, argument: &str) -> Result<(), Refusal> {
        let Some(file) = clyote_core::settings::file_of(pipeline).filter(|file| {
            file.parent().is_some_and(|folder| {
                folder.starts_with(&self.root) || crate::location::holds(folder)
            }) && file.symlink_metadata().is_ok()
        }) else {
            return Ok(());
        };
        file.to_str()
            .and_then(|text| self.inside(&self.root, text, argument).ok())
            .map(|_| ())
            .ok_or_else(|| {
                Refusal::new(
                    PATH_OUTSIDE,
                    argument,
                    "The settings.yaml beside this Pipeline leads to a file the server does not open: it must be inside the working directory it was started with.",
                )
            })
    }

    /// The documents a Pipeline reads besides itself, resolved: the manifest its `source` block
    /// names by id, and the `settings.yaml` of its folder. Only a file inside the working
    /// directory is listed. The guard keeps these to notice a document that changes between its
    /// check and the start of the child.
    pub(crate) fn bundle_documents(&self, pipeline: &Path) -> Vec<PathBuf> {
        let Ok(document) = clyote_core::read_document_value(pipeline, "pipeline") else {
            return Vec::new();
        };
        clyote_core::resolve_pipeline_blocks(pipeline, &document)
            .and_then(|blocks| blocks.source_manifest_path)
            .into_iter()
            .chain(clyote_core::settings::file_of(pipeline))
            .filter_map(|file| {
                self.inside(&self.root, file.to_str()?, "")
                    .ok()
                    .filter(|path| path.is_file())
            })
            .collect()
    }

    /// The manifest that the `source` block of a Pipeline names, by the name a command opens it
    /// with: a link keeps its own. `None` where [`Self::bundle_documents`] lists none.
    pub(crate) fn manifest_name(&self, pipeline: &Path) -> Option<PathBuf> {
        let document = clyote_core::read_document_value(pipeline, "pipeline").ok()?;
        let file =
            clyote_core::resolve_pipeline_blocks(pipeline, &document)?.source_manifest_path?;
        let file = self.root.join(file);
        self.inside(&self.root, file.to_str()?, "")
            .is_ok_and(|path| path.is_file())
            .then_some(file)
    }

    /// `text`, read from `base` when it is relative, as a path inside the working directory.
    /// `argument` is the JSON Pointer the refusal names.
    pub(crate) fn inside(
        &self,
        base: &Path,
        text: &str,
        argument: &str,
    ) -> Result<PathBuf, Refusal> {
        let outside = || {
            Refusal::new(
                PATH_OUTSIDE,
                argument,
                "The path leaves the working directory the server was started with.",
            )
        };
        if text.is_empty() || text.contains('\0') {
            return Err(Refusal::new(
                ARGUMENT_INVALID,
                argument,
                "A path is a non-empty string.",
            ));
        }
        not_from_home(text, argument)?;
        // A storage or web address is no path of the working directory.
        if text.contains("://") {
            return Err(outside());
        }
        let path = resolved(&base.join(text)).ok_or_else(outside)?;
        // The copy of the config location a call reads is judged like the directory itself.
        if !path.starts_with(&self.root) && !crate::location::holds(&path) {
            return Err(outside());
        }
        // By the name given and by the file it leads to: a link can have another name.
        if path != self.root && (names_env_file(Path::new(text)) || names_env_file(&path)) {
            return Err(env_file_refused(argument));
        }
        Ok(path)
    }

    /// Refuse a manifest whose descriptor file is an env file: `clyote` reads the bytes of that
    /// file, named beside the manifest in `folder`.
    pub(crate) fn no_env_descriptor(
        &self,
        document: &Value,
        folder: &Path,
        argument: &str,
    ) -> Result<(), Refusal> {
        match document {
            Value::Object(map) => {
                for (key, child) in map {
                    if ["descriptor", "descriptor_file"].contains(&key.as_str())
                        && let Some(name) = child.as_str()
                        && (names_env_file(Path::new(name))
                            || resolved(&folder.join(name))
                                .is_some_and(|path| names_env_file(&path)))
                    {
                        return Err(env_file_refused(argument));
                    }
                    self.no_env_descriptor(child, folder, argument)?;
                }
            }
            Value::Array(items) => {
                for item in items {
                    self.no_env_descriptor(item, folder, argument)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// A path argument that must name an existing file inside the working directory.
    pub(crate) fn file(&self, text: &str, argument: &str) -> Result<PathBuf, Refusal> {
        let path = self.inside(&self.root, text, argument)?;
        if path.is_file() {
            Ok(path)
        } else {
            Err(Refusal::new(
                ARGUMENT_INVALID,
                argument,
                "No file with this name is in the working directory.",
            ))
        }
    }

    /// Whether the Pipeline at `pipeline` writes a stage.
    pub(crate) fn has_stages(&self, pipeline: &Path) -> bool {
        clyote_core::read_document_value(pipeline, "pipeline")
            .is_ok_and(|document| holds_stages(&document))
    }

    /// The files that stages of the document at `pipeline` name, for a sample with no Pipeline
    /// of the working directory to judge: that of a `--source`, which has no stage unless one was
    /// written into it. Its source and destination are in the sample's own folder.
    pub(crate) fn stages_of_a_source_sample(
        &self,
        pipeline: &Path,
        argument: &str,
    ) -> Result<(), Refusal> {
        let mut document = clyote_core::read_document_value(pipeline, "pipeline")
            .map_err(|_| unreadable(argument, "pipeline"))?;
        if !holds_stages(&document) {
            return Ok(());
        }
        if let Some(map) = document.as_object_mut() {
            map.remove("destination");
        }
        let directory = pipeline.parent().unwrap_or(&self.root);
        self.files(&document, directory, argument, false)
    }

    /// Follow what the Pipeline document at `pipeline` reads and refuse a path that leaves the
    /// working directory: the manifest its `source` block names, the files the blocks name, and,
    /// for a tool that writes, the `path` of the destination block. A tool that reads from the source
    /// also refuses a source type other than `api`, because the other types read a database, a
    /// spreadsheet or files the working directory does not hold.
    ///
    /// A document that does not parse is left to `clyote`, which reads it with the same parser
    /// and reports the diagnostic.
    pub(crate) fn pipeline(
        &self,
        pipeline: &Path,
        argument: &str,
        usage: Use,
    ) -> Result<(), Refusal> {
        self.settings_inside(pipeline, argument)?;
        let document = match clyote_core::read_document_value(pipeline, "pipeline") {
            Ok(document) => document,
            // A companion reads the document itself, so a document this check cannot read is refused.
            Err(_) if matches!(usage, Use::Companion | Use::Sample) => {
                return Err(unreadable(argument, "pipeline"));
            }
            Err(_) => return Ok(()),
        };
        let directory = pipeline.parent().unwrap_or(&self.root);
        // `clyote validate`, `clyote run` and `clyote status` load each stage of the document, so
        // what a stage reads is judged for them too.
        let staged = matches!(
            usage,
            Use::Validate | Use::Write | Use::Status | Use::Sample | Use::Rows
        ) && holds_stages(&document);
        let companion =
            matches!(usage, Use::Companion | Use::Sample) || (usage == Use::Rows && staged);
        if usage == Use::Companion || staged {
            let mut read = document.clone();
            // A sample writes into its own folder, to which `samples::open` holds the document,
            // and that folder is often the user's own, outside the working directory.
            if usage == Use::Sample
                && let Some(map) = read.as_object_mut()
            {
                map.remove("destination");
            }
            self.files(&read, directory, argument, false)?;
        }
        if let Some(blocks) = clyote_core::resolve_pipeline_blocks(pipeline, &document) {
            if let Some(source_block) = document.get("source").filter(|value| value.is_object()) {
                self.extra_ca_file(source_block, directory, argument)?;
                if let Some(manifest_path) = &blocks.source_manifest_path {
                    let manifest_text = manifest_path
                        .to_str()
                        .ok_or_else(|| unreadable(argument, "manifest"))?;
                    let checked = self.inside(&self.root, manifest_text, argument)?;
                    if checked.metadata().is_ok_and(|metadata| !metadata.is_file()) {
                        return Err(unreadable(argument, "manifest"));
                    }
                    if let Ok(manifest_doc) = clyote_core::read_document_value(&checked, "manifest")
                    {
                        let folder = checked.parent().unwrap_or(&self.root);
                        self.no_env_descriptor(&manifest_doc, folder, argument)?;
                        let source_type = source_type(&manifest_doc);
                        // The stages of a `view` or `files` source read it in place, without
                        // an extraction, and `run` is how they run.
                        let in_place = staged && matches!(source_type, "view" | "files");
                        match usage {
                            Use::Read | Use::Write if source_type != "api" && !in_place => {
                                return Err(Refusal::new(
                                    SOURCE_TYPE_REFUSED,
                                    argument,
                                    format!(
                                        "The source type is `{source_type}`. This server reads only from a source of type `api`."
                                    ),
                                ));
                            }
                            // A Pipeline that holds stages is read by a companion through
                            // its own committed view, at its destination: the source is not read.
                            Use::Companion
                                if !COMPANION_SOURCES.contains(&source_type)
                                    && !holds_stages(&document) =>
                            {
                                // Over such a source only a stage of the Pipeline can run, and it
                                // has none: that is the cause a person can act on.
                                return Err(Refusal::new(
                                    SOURCE_TYPE_REFUSED,
                                    argument,
                                    format!(
                                        "The Pipeline has no stage for this to run. Its source type is `{source_type}`, and without a stage only a source of type {} is taken.",
                                        quoted(&COMPANION_SOURCES)
                                    ),
                                )
                                .with_hint("Add a stage with `create_stage`, or call the tool without `stage`, `step` and `with_enrich`."));
                            }
                            _ => {}
                        }
                        if companion || in_place {
                            let manifest_base = checked.parent().unwrap_or(&self.root);
                            // Only a `files` or a `view` manifest names files a companion reads.
                            // The `path` of an `api` stream is a URL path of the API, which a
                            // Pipeline that holds stages never reads from here.
                            if COMPANION_SOURCES.contains(&source_type) {
                                self.files(
                                    &manifest_doc,
                                    manifest_base,
                                    argument,
                                    source_type == "files",
                                )?;
                            }
                            if let Some(origin) =
                                manifest_doc.pointer("/origin/path").and_then(Value::as_str)
                            {
                                let root = self.inside(&self.root, origin, argument)?;
                                self.local_store(&root, argument)?;
                            }
                        }
                    } else if companion {
                        return Err(unreadable(argument, "manifest"));
                    }
                }
            }
            if let Some(destination_block) = document
                .get("destination")
                .filter(|value| value.is_object())
            {
                let destination_type = blocks.destination_type.as_deref().unwrap_or_default();
                self.destination(
                    destination_block,
                    destination_type,
                    directory,
                    argument,
                    usage,
                )?;
            }
        }
        // A destination a stage names is written and read as the Pipeline's own is.
        for block in stage_destinations(&document) {
            let holder = serde_json::json!({ "destination": block });
            let destination_type = clyote_core::resolve_pipeline_blocks(pipeline, &holder)
                .and_then(|blocks| blocks.destination_type)
                .unwrap_or_default();
            self.destination(block, &destination_type, directory, argument, usage)?;
        }
        // A Pipeline without blocks is not a form `clyote` loads: it refuses the document with
        // its own diagnostic, so nothing of it is read or written.
        Ok(())
    }

    /// Refuse the destination block `block`, of the type `destination_type`, when a tool of `usage`
    /// does not take the type, or when a directory it names leaves the working directory.
    fn destination(
        &self,
        block: &Value,
        destination_type: &str,
        directory: &Path,
        argument: &str,
        usage: Use,
    ) -> Result<(), Refusal> {
        let allowed: Option<&[&str]> = match usage {
            Use::Companion => Some(&COMPANION_DESTINATIONS),
            Use::Status => Some(&STATUS_DESTINATIONS),
            Use::Rows => Some(&ROWS_DESTINATIONS),
            Use::Validate | Use::Read | Use::Write | Use::Destination | Use::Sample => None,
        };
        if let Some(types) = allowed
            && !types.contains(&destination_type)
        {
            return Err(Refusal::new(
                DESTINATION_TYPE_REFUSED,
                argument,
                format!(
                    "The destination type is `{destination_type}`. This tool takes only a destination of type {}.",
                    quoted(types)
                ),
            ));
        }
        if !matches!(
            usage,
            Use::Write | Use::Companion | Use::Destination | Use::Status | Use::Rows
        ) {
            return Ok(());
        }
        // Without a `path`, a local destination writes in the folder of its project, or under
        // the home folder.
        if destination_type == "local"
            && ["config", "secrets"]
                .iter()
                .all(|section| block.get(section).and_then(|map| map.get("path")).is_none())
        {
            self.derived_root(directory, argument)?;
        }
        // The folder a DuckDB destination spills to. DuckDB reads a relative one from the folder of
        // the process, which is the working directory, and not from the Pipeline's.
        if let Some(path) = block
            .pointer("/config/temp_directory")
            .and_then(Value::as_str)
        {
            self.inside(&self.root, path, argument)?;
        }
        // A `kafka`, `pubsub` or `sheets` destination may keep its control records in a local
        // directory, which a run writes.
        if let Some(control) = block.pointer("/config/control")
            && control.get("type").and_then(Value::as_str) == Some("local")
            && let Some(path) = control.get("path").and_then(Value::as_str)
        {
            for base in [directory, self.root.as_path()] {
                let root = self.inside(base, path, argument)?;
                self.local_store(&root, argument)?;
            }
        }
        for section in ["config", "secrets"] {
            if let Some(path) = block
                .get(section)
                .and_then(|map| map.get("path"))
                .and_then(Value::as_str)
            {
                // The file is named: a Pipeline inside can name a destination that is not.
                self.inside(directory, path, argument)
                    .and_then(|_| self.inside(&self.root, path, argument))
                    .map_err(|refusal| named_destination(refusal, section, path))?;
                if destination_type == "local" {
                    let root = self.inside(directory, path, argument)?;
                    self.local_store(&root, argument)?;
                    self.local_store(&self.inside(&self.root, path, argument)?, argument)?;
                }
            }
        }
        Ok(())
    }

    /// The root a local destination without a `path` keeps `_clyote/` and `data/` in, for a
    /// Pipeline document in `directory`. It is refused unless it is inside the working directory
    /// and holds no link in those folders.
    pub(crate) fn derived_root(
        &self,
        directory: &Path,
        argument: &str,
    ) -> Result<PathBuf, Refusal> {
        let outside = || {
            Refusal::new(
                PATH_OUTSIDE,
                argument,
                "The local destination names no path, and its project is not inside the working directory, so it would write outside it. Set path to a directory inside the working directory.",
            )
        };
        let root = Folders::of_process()
            .local_root(&directory.join("pipeline.yaml"))
            .and_then(|root| {
                let text = root.to_str()?;
                self.inside(&self.root, text, argument).ok()
            })
            .ok_or_else(outside)?;
        for area in ["control", "data", HIDDEN_AREA] {
            let folder = self.inside(&root, area, argument)?;
            if holds_link(&root.join(area)) || holds_link(&folder) {
                return Err(Refusal::new(
                    PATH_OUTSIDE,
                    argument,
                    format!(
                        "The {HIDDEN_AREA}/, control/ or data/ folder of the project holds a link or cannot be read."
                    ),
                ));
            }
        }
        Ok(root)
    }

    /// The store of a directory a document names is at its top, or in its hidden area.
    fn local_store(&self, root: &Path, argument: &str) -> Result<(), Refusal> {
        let hidden = root.join(HIDDEN_AREA);
        if holds_link(&hidden) {
            return Err(Refusal::new(
                PATH_OUTSIDE,
                argument,
                "A local store contains a link or an unreadable internal path.",
            ));
        }
        self.store_internals(root, argument)?;
        self.store_internals(&hidden, argument)
    }

    /// The local adapter opens these store internals underneath the directory named in a document.
    fn store_internals(&self, root: &Path, argument: &str) -> Result<(), Refusal> {
        let invalid = || {
            Refusal::new(
                PATH_OUTSIDE,
                argument,
                "A local store contains a link or an unreadable internal path.",
            )
        };
        let objects = root.join("objects");
        for (path, directory) in [
            (objects.clone(), true),
            (root.join("lock"), false),
            (root.join("generation"), false),
            (root.join(".clyote-unsynced"), false),
        ] {
            match path.symlink_metadata() {
                Ok(metadata)
                    if (directory && metadata.is_dir()) || (!directory && metadata.is_file()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                _ => return Err(invalid()),
            }
        }
        let entries = match objects.read_dir() {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(_) => return Err(invalid()),
        };
        for entry in entries {
            let entry = entry.map_err(|_| invalid())?;
            if !entry.file_type().is_ok_and(|kind| kind.is_file()) {
                return Err(invalid());
            }
        }
        Ok(())
    }

    /// The `extra_ca_file` of a Source's `network` block names a file that `clyote` reads for the
    /// trust roots of its requests. It is judged as the path of a companion's file: from the
    /// document's directory and from the working directory, which is where `clyote` runs.
    fn extra_ca_file(
        &self,
        document: &Value,
        directory: &Path,
        argument: &str,
    ) -> Result<(), Refusal> {
        if let Some(text) = document
            .pointer("/network/extra_ca_file")
            .and_then(Value::as_str)
        {
            self.inside(directory, text, argument)?;
            self.inside(&self.root, text, argument)?;
        }
        Ok(())
    }

    /// Every file a companion tool reads from `document` (see [`FILE_KEYS`]) must be inside the
    /// working directory, judged from `directory` (the directory of the document, where a
    /// companion resolves the name) and from the working directory. A `gs://` address is not a
    /// local file: the files source reads it from Cloud Storage, and any other address is refused.
    fn files(
        &self,
        document: &Value,
        directory: &Path,
        argument: &str,
        files_source: bool,
    ) -> Result<(), Refusal> {
        let mut names = Vec::new();
        file_names(document, &mut names);
        for (key, name) in names {
            if !(files_source && key == "path" && name.starts_with("gs://")) {
                self.inside(directory, name, argument)?;
                self.inside(&self.root, name, argument)?;
            }
        }
        Ok(())
    }
}

/// Refuses the rows of a sample that hold a link: a reader of them would follow it anywhere.
pub(crate) fn no_link_in(store: &Path, argument: &str) -> Result<(), Refusal> {
    if holds_link(store) {
        return Err(Refusal::new(
            PATH_OUTSIDE,
            argument,
            "The store of the sample holds a link or cannot be read.",
        ));
    }
    Ok(())
}

/// Whether `folder` is, or holds, a symbolic link, or cannot be read. A folder that is not there
/// holds none.
fn holds_link(folder: &Path) -> bool {
    let metadata = match folder.symlink_metadata() {
        Ok(metadata) => metadata,
        Err(error) => return error.kind() != std::io::ErrorKind::NotFound,
    };
    if !metadata.is_dir() {
        return metadata.is_symlink();
    }
    let Ok(entries) = folder.read_dir() else {
        return true;
    };
    entries
        .into_iter()
        .any(|entry| entry.map_or(true, |entry| holds_link(&entry.path())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static NEXT: AtomicUsize = AtomicUsize::new(0);

    /// A new directory with a `work` directory and an `outside` directory in it.
    fn sandbox(name: &str) -> (PathBuf, Workdir) {
        let dir = std::env::temp_dir().join(format!(
            "clyote-mcp-confine-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("work/nested")).unwrap();
        std::fs::create_dir_all(dir.join("outside")).unwrap();
        let dir = dir.canonicalize().unwrap();
        let workdir = Workdir::open(&dir.join("work")).unwrap();
        (dir, workdir)
    }

    fn code(result: Result<impl std::fmt::Debug, Refusal>) -> &'static str {
        result.unwrap_err().code
    }

    #[test]
    fn a_stage_written_into_a_source_sample_names_no_file_outside() {
        let (dir, workdir) = sandbox("source-sample");
        let pipeline = dir.join("work/nested/pipeline.yaml");
        let written = |sql: &str| {
            let text = format!(
                "id: a\ndestination: {{manifest: local}}\ntransform:\n  t:\n    outputs:\n      o:\n        sql: {sql}\n"
            );
            std::fs::write(&pipeline, text).unwrap();
            workdir.stages_of_a_source_sample(&pipeline, "/source")
        };
        let outside = dir.join("outside/secret.sql");
        std::fs::write(&outside, "SELECT 1").unwrap();
        assert_eq!(code(written(&outside.display().to_string())), PATH_OUTSIDE);
        std::fs::write(dir.join("work/nested/rows.sql"), "SELECT 1").unwrap();
        assert!(written("rows.sql").is_ok());
    }

    #[test]
    fn a_path_that_starts_with_a_tilde_is_refused() {
        let (_dir, workdir) = sandbox("tilde");
        for text in ["~", "~/x.duckdb", "~data.duckdb"] {
            let refusal = workdir.inside(workdir.root(), text, "/p").unwrap_err();
            assert_eq!(refusal.code, ARGUMENT_INVALID, "{text}");
            assert!(refusal.message.contains("write it in full"), "{text}");
        }
        assert!(workdir.inside(workdir.root(), "data/~x", "/p").is_ok());
    }

    #[test]
    fn a_path_inside_is_accepted_relative_or_absolute() {
        let (dir, workdir) = sandbox("inside");
        std::fs::write(dir.join("work/nested/pipeline.yaml"), "id: a\n").unwrap();
        let expected = dir.join("work/nested/pipeline.yaml");
        assert_eq!(
            workdir.file("nested/pipeline.yaml", "/p").unwrap(),
            expected
        );
        assert_eq!(
            workdir
                .file("nested/../nested/./pipeline.yaml", "/p")
                .unwrap(),
            expected
        );
        assert_eq!(
            workdir.file(expected.to_str().unwrap(), "/p").unwrap(),
            expected
        );
        assert_eq!(
            code(workdir.file("nested/missing.yaml", "/p")),
            ARGUMENT_INVALID
        );
        assert_eq!(code(workdir.file("", "/p")), ARGUMENT_INVALID);
    }

    #[test]
    fn a_path_outside_is_refused_by_name_by_parent_and_by_address() {
        let (dir, workdir) = sandbox("outside");
        std::fs::write(dir.join("outside/secret.yaml"), "id: a\n").unwrap();
        let absolute = dir.join("outside/secret.yaml");
        for text in [
            "../outside/secret.yaml",
            "nested/../../outside/secret.yaml",
            "../../../../../../../../etc/hosts",
            absolute.to_str().unwrap(),
            "gs://bucket/pipeline.yaml",
            "../outside/not-there.yaml",
        ] {
            assert_eq!(code(workdir.file(text, "/p")), PATH_OUTSIDE, "{text}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_symbolic_link_that_leaves_the_directory_is_refused() {
        let (dir, workdir) = sandbox("symlink");
        std::fs::write(dir.join("outside/secret.yaml"), "id: a\n").unwrap();
        std::os::unix::fs::symlink(dir.join("outside"), dir.join("work/door")).unwrap();
        std::os::unix::fs::symlink(dir.join("outside/secret.yaml"), dir.join("work/file.yaml"))
            .unwrap();
        assert_eq!(code(workdir.file("door/secret.yaml", "/p")), PATH_OUTSIDE);
        assert_eq!(code(workdir.file("file.yaml", "/p")), PATH_OUTSIDE);
        assert_eq!(code(workdir.file("door/new.yaml", "/p")), PATH_OUTSIDE);
        // `door/..` is the parent of the link's target, which a reading by name would miss.
        std::fs::create_dir_all(dir.join("outside/sub")).unwrap();
        std::os::unix::fs::symlink(dir.join("outside/sub"), dir.join("work/deep")).unwrap();
        assert_eq!(
            code(workdir.file("deep/../secret.yaml", "/p")),
            PATH_OUTSIDE
        );
        assert_eq!(code(workdir.file("new/../file.yaml", "/p")), PATH_OUTSIDE);
    }

    /// Writes a bundle in the working directory and returns its Pipeline: `manifest` under
    /// `manifests/m/manifest.yaml`, and `pipelines/pipeline.yaml` whose `source` block names
    /// it and holds the lines of `source`, whose `destination` block is `destination`, and which
    /// ends with `rest`.
    fn bundle(dir: &Path, rest: &str, source: &str, manifest: &str, destination: &str) -> PathBuf {
        let work = dir.join("work");
        std::fs::create_dir_all(work.join("manifests/m")).unwrap();
        std::fs::create_dir_all(work.join("pipelines")).unwrap();
        std::fs::write(work.join("manifests/m/manifest.yaml"), manifest).unwrap();
        let pipeline = work.join("pipelines/pipeline.yaml");
        std::fs::write(
            &pipeline,
            format!(
                "kind: pipeline\nsource:\n  manifest: m\n{source}destination:\n{destination}{rest}"
            ),
        )
        .unwrap();
        pipeline
    }

    /// A manifest of an `api` source.
    const API: &str = "kind: manifest\n";
    /// A manifest of a `files` source, a type `clyote-transform` and `clyote enrich` read, with no streams of its own.
    const FILES: &str = "kind: files\n";
    /// The destination block of a local directory inside the working directory.
    const LOCAL: &str = "  manifest: local\n  config:\n    path: data\n";

    fn view(origin: &Path) -> String {
        format!(
            "kind: clyote-view\norigin:\n  pipeline_id: a\n  path: {}\n  format: parquet\nstreams:\n  - name: items\n",
            origin.display()
        )
    }

    #[test]
    fn a_bundle_inside_is_accepted_for_every_use() {
        let (dir, workdir) = sandbox("bundle");
        let pipeline = bundle(&dir, "", "", API, LOCAL);
        for usage in [Use::Validate, Use::Read, Use::Write] {
            assert_eq!(workdir.pipeline(&pipeline, "/c", usage), Ok(()));
        }
    }

    #[test]
    fn a_destination_path_outside_is_refused_only_for_a_tool_that_writes() {
        let (dir, workdir) = sandbox("destination");
        let outside = format!(
            "  manifest: local\n  config:\n    path: {}\n",
            dir.join("outside/data").display()
        );
        for destination in [
            outside.as_str(),
            "  manifest: local\n  config:\n    path: ../../outside/data\n",
        ] {
            let path = bundle(&dir, "", "", API, destination);
            assert_eq!(workdir.pipeline(&path, "/c", Use::Read), Ok(()));
            assert_eq!(
                code(workdir.pipeline(&path, "/c", Use::Write)),
                PATH_OUTSIDE,
                "{destination}"
            );
        }
        let path = bundle(
            &dir,
            "",
            "",
            API,
            "  manifest: local\n  config:\n    path: ../../outside/data\n",
        );
        assert_eq!(
            workdir
                .pipeline(&path, "/c", Use::Write)
                .unwrap_err()
                .message,
            "`../../outside/data`, the `path` of the destination, leaves the working directory the server was started with."
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_local_destination_without_a_path_writes_in_the_folder_of_its_project() {
        let (dir, workdir) = sandbox("no-path");
        let no_path = "  manifest: local\n  config:\n    format: parquet\n";
        let path = bundle(&dir, "", "", API, no_path);
        for usage in [Use::Read, Use::Write, Use::Destination, Use::Status] {
            assert_eq!(workdir.pipeline(&path, "/c", usage), Ok(()));
        }
        // A link in a folder the run writes in leads elsewhere.
        std::os::unix::fs::symlink(dir.join("outside"), dir.join("work/data")).unwrap();
        for usage in [Use::Write, Use::Destination, Use::Status] {
            assert_eq!(code(workdir.pipeline(&path, "/c", usage)), PATH_OUTSIDE);
        }
    }

    #[test]
    fn a_local_destination_without_a_path_is_refused_when_its_project_is_outside() {
        let (dir, _) = sandbox("no-path-outside");
        let no_path = "  manifest: local\n  config:\n    format: parquet\n";
        bundle(&dir, "", "", API, no_path);
        // The working directory is the folder of the Pipeline file, below its project.
        let workdir = Workdir::open(&dir.join("work/pipelines")).unwrap();
        assert_eq!(
            code(workdir.derived_root(&dir.join("work/pipelines"), "/c")),
            PATH_OUTSIDE
        );
    }

    #[test]
    fn a_local_control_directory_outside_is_refused_for_a_tool_that_writes() {
        let (dir, workdir) = sandbox("control");
        let kafka = |path: String| {
            format!(
                "  manifest: kafka\n  config:\n    control:\n      type: local\n      path: {path}\n"
            )
        };
        let inside = dir.join("work/control").display().to_string();
        let path = bundle(&dir, "", "", API, &kafka(inside));
        assert_eq!(workdir.pipeline(&path, "/c", Use::Write), Ok(()));
        let outside = dir.join("outside/control").display().to_string();
        let path = bundle(&dir, "", "", API, &kafka(outside));
        assert_eq!(workdir.pipeline(&path, "/c", Use::Read), Ok(()));
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Write)),
            PATH_OUTSIDE
        );
    }

    #[test]
    fn a_spill_folder_outside_is_refused_for_a_tool_that_writes() {
        let (dir, workdir) = sandbox("spill");
        let duckdb = |folder: String| {
            format!(
                "  manifest: duckdb\n  config:\n    path: data.duckdb\n    temp_directory: {folder}\n"
            )
        };
        let inside = dir.join("work/spill").display().to_string();
        let path = bundle(&dir, "", "", API, &duckdb(inside));
        assert_eq!(workdir.pipeline(&path, "/c", Use::Write), Ok(()));
        let outside = dir.join("outside/spill").display().to_string();
        let path = bundle(&dir, "", "", API, &duckdb(outside));
        assert_eq!(workdir.pipeline(&path, "/c", Use::Read), Ok(()));
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Write)),
            PATH_OUTSIDE
        );
        // A relative folder is read from the working directory, not from the Pipeline's folder.
        let path = bundle(&dir, "", "", API, &duckdb("../spill".to_owned()));
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Write)),
            PATH_OUTSIDE
        );
    }

    #[test]
    fn a_source_of_another_type_is_validated_but_not_read() {
        let (dir, workdir) = sandbox("type");
        let path = bundle(&dir, "", "", FILES, LOCAL);
        assert_eq!(workdir.pipeline(&path, "/c", Use::Validate), Ok(()));
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Read)),
            SOURCE_TYPE_REFUSED
        );
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Write)),
            SOURCE_TYPE_REFUSED
        );
    }

    /// The end of a Pipeline document whose `enrich` stage names `skip` as the file of its skip
    /// list.
    fn enrich_skip(skip: &str) -> String {
        format!("enrich:\n  memos:\n    input: {{stream: memo}}\n    skip:\n      path: {skip}\n")
    }

    #[test]
    fn a_file_of_a_companion_document_must_be_inside_the_working_directory() {
        let (dir, workdir) = sandbox("companion-skip");
        std::fs::create_dir_all(dir.join("work/pipelines")).unwrap();
        std::fs::write(dir.join("work/pipelines/keys.csv"), "id\n1\n").unwrap();
        std::fs::write(dir.join("outside/keys.csv"), "id\n1\n").unwrap();
        let inside = bundle(&dir, &enrich_skip("keys.csv"), "", FILES, LOCAL);
        assert_eq!(workdir.pipeline(&inside, "/c", Use::Companion), Ok(()));
        let absolute = dir.join("outside/keys.csv");
        for skip in [
            "../../outside/keys.csv",
            "nested/../../../outside/keys.csv",
            absolute.to_str().unwrap(),
        ] {
            let path = bundle(&dir, &enrich_skip(skip), "", FILES, LOCAL);
            assert_eq!(
                code(workdir.pipeline(&path, "/c", Use::Companion)),
                PATH_OUTSIDE,
                "{skip}"
            );
        }
    }

    /// The end of a Pipeline document whose enrich operation names `files` as its instruction
    /// files.
    fn enrich_instructions(files: &str) -> String {
        format!(
            "enrich:\n  memos:\n    input: {{stream: memo}}\n    outputs:\n      memo:\n        operations:\n          summary:\n            instructions: [\"{files}\"]\n"
        )
    }

    #[test]
    fn an_instruction_file_of_an_enrich_operation_must_be_inside_the_working_directory() {
        let (dir, workdir) = sandbox("companion-instructions");
        std::fs::create_dir_all(dir.join("work/pipelines")).unwrap();
        std::fs::write(dir.join("work/pipelines/notes.md"), "Be brief.\n").unwrap();
        std::fs::write(dir.join("outside/secret.md"), "secret\n").unwrap();
        let inside = bundle(&dir, &enrich_instructions("notes.md"), "", FILES, LOCAL);
        assert_eq!(workdir.pipeline(&inside, "/c", Use::Companion), Ok(()));
        // `clyote enrich` reads each name from the pipeline's directory without a check of its own, so a
        // name with `..` would read a file outside the working directory if this check let it by.
        for files in [
            "../../outside/secret.md",
            "nested/../../../outside/secret.md",
        ] {
            let path = bundle(&dir, &enrich_instructions(files), "", FILES, LOCAL);
            assert_eq!(
                code(workdir.pipeline(&path, "/c", Use::Companion)),
                PATH_OUTSIDE,
                "{files}"
            );
        }
    }

    #[test]
    fn a_prompt_an_sql_file_or_a_view_origin_outside_is_refused_for_a_companion() {
        let (dir, workdir) = sandbox("companion-files");
        let origin = dir.join("outside/origin");
        std::fs::create_dir_all(&origin).unwrap();
        let outside_view = view(&origin);
        let prompt = "enrich:\n  s:\n    input: {stream: t}\n    outputs:\n      t:\n        operations:\n          a:\n            prompt: ../../outside/prompt.md\n";
        let sql = "transform:\n  s:\n    inputs: [{stream: t}]\n    outputs:\n      t:\n        sql: /etc/passwd.sql\n";
        for (rest, manifest) in [(prompt, FILES), (sql, FILES), ("", outside_view.as_str())] {
            let path = bundle(&dir, rest, "", manifest, LOCAL);
            assert_eq!(
                code(workdir.pipeline(&path, "/c", Use::Companion)),
                PATH_OUTSIDE,
                "{rest}{manifest}"
            );
        }
    }

    #[test]
    fn a_stage_file_outside_is_refused_for_the_commands_that_run_stages() {
        let (dir, workdir) = sandbox("run-stage-files");
        let api = "kind: manifest\nstreams:\n  - name: items\n    path: /items\n";
        let inside = "transform:\n  s:\n    inputs: [{stream: items}]\n    outputs:\n      t:\n        sql: t.sql\n";
        let path = bundle(&dir, inside, "", api, LOCAL);
        for usage in [Use::Validate, Use::Write] {
            assert_eq!(workdir.pipeline(&path, "/c", usage), Ok(()));
        }
        let outside = inside.replace("t.sql", "../../outside/t.sql");
        let path = bundle(&dir, &outside, "", api, LOCAL);
        for usage in [Use::Validate, Use::Write] {
            assert_eq!(code(workdir.pipeline(&path, "/c", usage)), PATH_OUTSIDE);
        }
        // A read runs no stage.
        assert_eq!(workdir.pipeline(&path, "/c", Use::Read), Ok(()));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_manifest_that_is_not_a_regular_file_is_refused() {
        let (dir, workdir) = sandbox("nonregular");
        let path = bundle(&dir, "", "", API, LOCAL);
        let manifest = dir.join("work/manifests/m/manifest.yaml");
        std::fs::remove_file(&manifest).unwrap();
        std::fs::create_dir(&manifest).unwrap();
        assert_eq!(
            code(workdir.pipeline(&path, "/pipeline", Use::Status)),
            ARGUMENT_INVALID
        );
    }

    #[test]
    fn the_origin_in_a_view_manifest_is_confined_for_a_companion_only() {
        let (dir, workdir) = sandbox("companion-manifest");
        std::fs::create_dir_all(dir.join("outside/origin")).unwrap();
        let path = bundle(&dir, "", "", &view(&dir.join("outside/origin")), LOCAL);
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Companion)),
            PATH_OUTSIDE
        );
        // Validation reads no origin, so the same documents pass it.
        assert_eq!(workdir.pipeline(&path, "/c", Use::Validate), Ok(()));
        std::fs::create_dir_all(dir.join("work/origin")).unwrap();
        let path = bundle(&dir, "", "", &view(&dir.join("work/origin")), LOCAL);
        assert_eq!(workdir.pipeline(&path, "/c", Use::Companion), Ok(()));
    }

    #[test]
    fn a_companion_refuses_a_document_it_cannot_read_and_others_pass_it() {
        let (dir, workdir) = sandbox("companion-unreadable");
        let path = bundle(&dir, "", "", FILES, LOCAL);
        std::fs::write(&path, "kind: pipeline\nsource: [\n").unwrap();
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Companion)),
            ARGUMENT_INVALID
        );
        assert_eq!(workdir.pipeline(&path, "/c", Use::Validate), Ok(()));
        let path = bundle(&dir, "", "", "kind: [\n", LOCAL);
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Companion)),
            ARGUMENT_INVALID
        );
        assert_eq!(workdir.pipeline(&path, "/c", Use::Validate), Ok(()));
    }

    #[test]
    fn a_view_origin_inside_and_a_files_address_are_accepted_for_a_companion() {
        let (dir, workdir) = sandbox("companion-ok");
        std::fs::create_dir_all(dir.join("work/origin")).unwrap();
        let inside_view = view(&dir.join("work/origin"));
        let files = "kind: files\nstreams:\n  - path: gs://bucket/prefix/\n";
        for manifest in [inside_view.as_str(), files] {
            let path = bundle(&dir, "", "", manifest, LOCAL);
            assert_eq!(
                workdir.pipeline(&path, "/c", Use::Companion),
                Ok(()),
                "{manifest}"
            );
        }
        // A tool that reads only api sources still refuses the view.
        let path = bundle(&dir, "", "", &inside_view, LOCAL);
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Read)),
            SOURCE_TYPE_REFUSED
        );
    }

    /// Only `gs://` is a files address a companion may read here. A companion child gets the Google
    /// credential settings and no AWS or Azure variable, and a files stream of `s3://` or `az://` is
    /// read through a source `config` whose `endpoint` the document chooses: neither has the
    /// guarantee that the one fixed public endpoint of Cloud Storage gives. They stay refused as
    /// addresses outside the working directory until the owner decides how a companion gets those
    /// credentials (`docs/operations/mcp.md`, "Paths stay in the working directory").
    #[test]
    fn a_files_address_other_than_gs_is_refused_for_a_companion() {
        let (dir, workdir) = sandbox("files-schemes");
        for address in [
            "s3://bucket/prefix/",
            "az://container/prefix/",
            "file:///data/prefix/",
            "https://host.example/prefix/",
        ] {
            let files = format!("kind: files\nstreams:\n  - path: {address}\n");
            let path = bundle(&dir, "", "", &files, LOCAL);
            assert_eq!(
                code(workdir.pipeline(&path, "/c", Use::Companion)),
                PATH_OUTSIDE,
                "{address}"
            );
        }
    }

    #[test]
    fn cloud_uris_are_refused_in_local_companion_file_fields() {
        let (dir, workdir) = sandbox("local-file-uri");
        let rest = "enrich:\n  s:\n    input: {stream: t}\n    outputs:\n      t:\n        operations:\n          summary:\n            instructions: [gs://example/instructions.md]\n";
        let path = bundle(&dir, rest, "", FILES, LOCAL);
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Companion)),
            PATH_OUTSIDE
        );
    }

    #[cfg(unix)]
    #[test]
    fn local_companion_stores_refuse_links_in_their_internal_layout() {
        let (dir, workdir) = sandbox("local-store-internals");
        let work = dir.join("work");
        std::fs::create_dir_all(work.join("pipelines/out")).unwrap();
        let path = bundle(
            &dir,
            "",
            "",
            FILES,
            "  manifest: local\n  config:\n    path: out\n",
        );
        let objects = work.join("pipelines/out/objects");
        std::os::unix::fs::symlink(dir.join("outside"), &objects).unwrap();
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Companion)),
            PATH_OUTSIDE
        );

        std::fs::remove_file(&objects).unwrap();
        std::fs::create_dir(&objects).unwrap();
        std::os::unix::fs::symlink(dir.join("outside"), objects.join("entry")).unwrap();
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Companion)),
            PATH_OUTSIDE
        );
    }

    #[test]
    fn a_destination_outside_is_refused_for_a_companion_that_writes() {
        let (dir, workdir) = sandbox("companion-destination");
        let path = bundle(
            &dir,
            "",
            "",
            FILES,
            "  manifest: local\n  config:\n    path: ../../outside/data\n",
        );
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Companion)),
            PATH_OUTSIDE
        );
    }

    /// The folder of a sample is often outside the working directory: the destination is the
    /// one path a sample is not judged by.
    #[test]
    fn a_sample_is_judged_by_the_files_its_stages_name_and_not_by_its_destination() {
        let (dir, workdir) = sandbox("sample");
        let api = "kind: manifest\nstreams:\n  - name: items\n    path: /items\n";
        let elsewhere = "  manifest: local\n  config:\n    path: ../../outside/data\n";
        let stage = "transform:\n  s:\n    inputs: [{stream: items}]\n    outputs:\n      t:\n        sql: t.sql\n";
        let path = bundle(&dir, stage, "", api, elsewhere);
        assert_eq!(workdir.pipeline(&path, "/c", Use::Sample), Ok(()));
        let outside = stage.replace("t.sql", "../../outside/t.sql");
        let path = bundle(&dir, &outside, "", api, elsewhere);
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Sample)),
            PATH_OUTSIDE
        );
    }

    #[test]
    fn a_stage_on_an_api_source_is_accepted_for_a_companion() {
        let (dir, workdir) = sandbox("companion-api-stage");
        let api = "kind: manifest\nstreams:\n  - name: items\n    path: /items\n";
        let stage = "transform:\n  s:\n    inputs: [{stream: items}]\n    outputs:\n      t:\n        sql: t.sql\n";
        let path = bundle(&dir, stage, "", api, LOCAL);
        assert_eq!(workdir.pipeline(&path, "/c", Use::Companion), Ok(()));
        // The same URL path is no refusal only because it is no file: the SQL still is one.
        let outside = stage.replace("t.sql", "../../outside/t.sql");
        let path = bundle(&dir, &outside, "", api, LOCAL);
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Companion)),
            PATH_OUTSIDE
        );
    }

    #[test]
    fn a_companion_reads_only_its_source_types_and_writes_only_its_destination_types() {
        let (dir, workdir) = sandbox("companion-types");
        for manifest in [API, "kind: postgres\n"] {
            let path = bundle(&dir, "", "", manifest, LOCAL);
            let refused = workdir.pipeline(&path, "/c", Use::Companion).unwrap_err();
            assert_eq!(refused.code, SOURCE_TYPE_REFUSED, "{manifest}");
            // The cause is that there is no stage, and the message starts with it.
            assert!(
                refused
                    .message
                    .starts_with("The Pipeline has no stage for this to run."),
                "{}",
                refused.message
            );
        }
        for destination in [
            "  manifest: iceberg\n  config:\n    catalog: https://catalog.example\n",
            "  manifest: bigquery\n",
        ] {
            let path = bundle(&dir, "", "", FILES, destination);
            assert_eq!(
                code(workdir.pipeline(&path, "/c", Use::Companion)),
                DESTINATION_TYPE_REFUSED,
                "{destination}"
            );
        }
        let path = bundle(
            &dir,
            "",
            "",
            FILES,
            "  manifest: gcs\n  config:\n    bucket: b\n",
        );
        assert_eq!(workdir.pipeline(&path, "/c", Use::Companion), Ok(()));
    }

    #[test]
    fn status_takes_the_destinations_the_server_reads() {
        let (dir, workdir) = sandbox("status-types");
        for destination in ["  manifest: iceberg\n", "  manifest: clickhouse\n"] {
            let path = bundle(&dir, "", "", API, destination);
            assert_eq!(
                code(workdir.pipeline(&path, "/c", Use::Status)),
                DESTINATION_TYPE_REFUSED,
                "{destination}"
            );
        }
        for destination in [
            LOCAL,
            "  manifest: gcs\n  config:\n    bucket: b\n",
            "  manifest: bigquery\n",
            "  manifest: duckdb\n  config:\n    path: data.duckdb\n",
            "  manifest: s3\n  config:\n    bucket: b\n",
            "  manifest: azure_blob\n",
            "  manifest: postgres\n",
        ] {
            let path = bundle(&dir, "", "", API, destination);
            assert_eq!(
                workdir.pipeline(&path, "/c", Use::Status),
                Ok(()),
                "{destination}"
            );
        }
    }

    #[test]
    fn a_read_of_rows_takes_stages_and_the_destinations_export_reads() {
        let (dir, workdir) = sandbox("rows-types");
        let stage = "transform:\n  clean:\n    reads: [items]\n";
        for destination in [
            LOCAL,
            "  manifest: gcs\n  config:\n    bucket: b\n",
            "  manifest: duckdb\n  config:\n    path: data.duckdb\n",
            "  manifest: s3\n  config:\n    bucket: b\n",
            "  manifest: azure_blob\n",
            "  manifest: postgres\n",
        ] {
            for stages in ["", stage] {
                let path = bundle(&dir, stages, "", API, destination);
                assert_eq!(
                    workdir.pipeline(&path, "/c", Use::Rows),
                    Ok(()),
                    "{destination}{stages}"
                );
            }
        }
        for destination in ["  manifest: bigquery\n", "  manifest: clickhouse\n"] {
            let path = bundle(&dir, "", "", API, destination);
            assert_eq!(
                code(workdir.pipeline(&path, "/c", Use::Rows)),
                DESTINATION_TYPE_REFUSED,
                "{destination}"
            );
        }
    }

    #[test]
    fn a_local_destination_outside_is_refused_for_status() {
        let (dir, workdir) = sandbox("status-local-outside");
        let absolute = format!(
            "  manifest: local\n  config:\n    path: {}\n",
            dir.join("outside/data").display()
        );
        for destination in [
            absolute.as_str(),
            "  manifest: local\n  config:\n    path: ../../outside/data\n",
        ] {
            let path = bundle(&dir, "", "", API, destination);
            assert_eq!(
                code(workdir.pipeline(&path, "/c", Use::Status)),
                PATH_OUTSIDE,
                "{destination}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_local_destination_that_links_outside_is_refused_for_status() {
        let (dir, workdir) = sandbox("status-local-link");
        let work = dir.join("work");
        std::fs::create_dir_all(work.join("pipelines")).unwrap();
        let path = bundle(&dir, "", "", API, LOCAL);
        // The destination directory itself is a link that leaves the working directory.
        let data = work.join("pipelines/data");
        std::os::unix::fs::symlink(dir.join("outside"), &data).unwrap();
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Status)),
            PATH_OUTSIDE
        );
        // The directory is inside, and a part of its store is a link that leaves.
        std::fs::remove_file(&data).unwrap();
        std::fs::create_dir(&data).unwrap();
        std::os::unix::fs::symlink(dir.join("outside"), data.join("objects")).unwrap();
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Status)),
            PATH_OUTSIDE
        );
        std::fs::remove_file(data.join("objects")).unwrap();
        assert_eq!(workdir.pipeline(&path, "/c", Use::Status), Ok(()));
    }

    #[test]
    fn an_extra_ca_file_outside_the_working_directory_is_refused_for_every_use() {
        let (dir, workdir) = sandbox("ca-file");
        std::fs::create_dir_all(dir.join("work/pipelines")).unwrap();
        std::fs::write(dir.join("outside/ca.pem"), "x").unwrap();
        std::fs::write(dir.join("work/pipelines/ca.pem"), "x").unwrap();
        let absolute = format!(
            "  network:\n    extra_ca_file: {}\n",
            dir.join("outside/ca.pem").display()
        );
        let relative = "  network:\n    extra_ca_file: ../../outside/ca.pem\n";
        for source in [absolute.as_str(), relative] {
            // A destination every use takes, so that the refusal is the certificate's.
            let path = bundle(
                &dir,
                "",
                source,
                FILES,
                "  manifest: gcs\n  config:\n    bucket: b\n",
            );
            for usage in [
                Use::Validate,
                Use::Read,
                Use::Write,
                Use::Status,
                Use::Companion,
            ] {
                assert_eq!(
                    code(workdir.pipeline(&path, "/c", usage)),
                    PATH_OUTSIDE,
                    "{source}"
                );
            }
        }
        let inside = "  network:\n    extra_ca_file: ca.pem\n";
        let path = bundle(&dir, "", inside, API, LOCAL);
        assert_eq!(workdir.pipeline(&path, "/c", Use::Validate), Ok(()));
        assert_eq!(workdir.pipeline(&path, "/c", Use::Read), Ok(()));
    }

    fn write_block_bundle(dir: &Path, pipeline_yaml: &str) -> PathBuf {
        let work = dir.join("work");
        std::fs::create_dir_all(work.join("manifests/pokeapi")).unwrap();
        std::fs::create_dir_all(work.join("pipelines/p")).unwrap();
        std::fs::write(
            work.join("manifests/pokeapi/manifest.yaml"),
            "api_version: clyote/v1\nkind: manifest\nid: pokeapi\nversion: 0.1.0\nbase_url: https://example.invalid\nstreams: []\n",
        )
        .unwrap();
        let pipeline = work.join("pipelines/p/pipeline.yaml");
        std::fs::write(&pipeline, pipeline_yaml).unwrap();
        pipeline
    }

    #[test]
    fn a_destination_of_a_stage_is_confined_as_the_pipelines_own() {
        let (dir, workdir) = sandbox("stage-destination");
        let stage = |path: &str| {
            format!(
                "transform:\n  memos:\n    inputs: [{{stream: memo}}]\n    destination:\n      manifest: local\n      config:\n        path: {path}\n"
            )
        };
        let inside = bundle(&dir, &stage("derived"), "", API, LOCAL);
        for usage in [Use::Write, Use::Destination] {
            assert_eq!(workdir.pipeline(&inside, "/c", usage), Ok(()));
        }
        let outside = bundle(&dir, &stage("../../outside/derived"), "", API, LOCAL);
        for usage in [Use::Write, Use::Destination] {
            assert_eq!(code(workdir.pipeline(&outside, "/c", usage)), PATH_OUTSIDE);
        }
    }

    #[test]
    fn a_pipeline_with_an_extract_block_is_refused_the_same_things() {
        let (dir, workdir) = sandbox("block-extract");
        let pipeline = |extraction: &str| {
            write_block_bundle(
                &dir,
                &format!("api_version: clyote/v1\nkind: pipeline\nid: p\nextract:\n{extraction}"),
            )
        };
        let source = "  source:\n    manifest: pokeapi\n";
        let inside = "  destination:\n    manifest: local\n    config:\n      path: data\n";
        let conn = pipeline(&format!("{source}{inside}"));
        assert_eq!(workdir.pipeline(&conn, "/c", Use::Write), Ok(()));
        let escapes = [
            (
                format!(
                    "{source}  destination:\n    manifest: local\n    config:\n      path: ../../../outside/escape\n"
                ),
                Use::Write,
            ),
            (
                format!(
                    "{source}  destination:\n    manifest: local\n    secrets:\n      path: ../../../outside/escape\n"
                ),
                Use::Write,
            ),
            (
                format!("  source:\n    manifest: ../../outside\n{inside}"),
                Use::Validate,
            ),
            (
                format!(
                    "{source}    network:\n      extra_ca_file: ../../../outside/ca.pem\n{inside}"
                ),
                Use::Read,
            ),
        ];
        for (extraction, usage) in escapes {
            let conn = pipeline(&extraction);
            assert_eq!(
                code(workdir.pipeline(&conn, "/c", usage)),
                PATH_OUTSIDE,
                "{extraction}"
            );
        }
    }

    #[test]
    fn block_pipeline_refuses_relative_parent_escape() {
        let (dir, workdir) = sandbox("block-relative");
        // Destination path relative `..` escape.
        let conn = write_block_bundle(
            &dir,
            "api_version: clyote/v1\nkind: pipeline\nid: p\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: local\n  config:\n    path: ../../../outside/escape\n",
        );
        assert_eq!(
            code(workdir.pipeline(&conn, "/c", Use::Write)),
            PATH_OUTSIDE
        );
        // Source manifest relative `..` escape.
        let manifest_escape = write_block_bundle(
            &dir,
            "api_version: clyote/v1\nkind: pipeline\nid: p\nsource:\n  manifest: ../../outside\ndestination:\n  manifest: local\n  config:\n    path: data\n",
        );
        assert_eq!(
            code(workdir.pipeline(&manifest_escape, "/c", Use::Validate)),
            PATH_OUTSIDE
        );
        // Source network extra_ca_file relative `..` escape.
        let ca_conn = write_block_bundle(
            &dir,
            "api_version: clyote/v1\nkind: pipeline\nid: p\nsource:\n  manifest: pokeapi\n  network:\n    extra_ca_file: ../../../outside/ca.pem\ndestination:\n  manifest: local\n  config:\n    path: data\n",
        );
        assert_eq!(
            code(workdir.pipeline(&ca_conn, "/c", Use::Read)),
            PATH_OUTSIDE
        );
        // Destination secrets path relative `..` escape.
        let secret_path_conn = write_block_bundle(
            &dir,
            "api_version: clyote/v1\nkind: pipeline\nid: p\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: local\n  secrets:\n    path: ../../../outside/escape\n",
        );
        assert_eq!(
            code(workdir.pipeline(&secret_path_conn, "/c", Use::Write)),
            PATH_OUTSIDE
        );
    }

    #[test]
    fn block_pipeline_refuses_absolute_path_escape() {
        let (dir, workdir) = sandbox("block-absolute");
        let outside = dir.join("outside/escape");
        // Destination path absolute escape (local).
        let conn = write_block_bundle(
            &dir,
            &format!(
                "api_version: clyote/v1\nkind: pipeline\nid: p\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: local\n  config:\n    path: {}\n",
                outside.display()
            ),
        );
        assert_eq!(
            code(workdir.pipeline(&conn, "/c", Use::Write)),
            PATH_OUTSIDE
        );
        // Source manifest absolute escape.
        let manifest_escape = write_block_bundle(
            &dir,
            &format!(
                "api_version: clyote/v1\nkind: pipeline\nid: p\nsource:\n  manifest: {}\ndestination:\n  manifest: local\n  config:\n    path: data\n",
                dir.join("outside").display()
            ),
        );
        assert_eq!(
            code(workdir.pipeline(&manifest_escape, "/c", Use::Validate)),
            PATH_OUTSIDE
        );
        // Destination path absolute escape (duckdb status).
        let duckdb_conn = write_block_bundle(
            &dir,
            &format!(
                "api_version: clyote/v1\nkind: pipeline\nid: p\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: duckdb\n  config:\n    path: {}\n",
                dir.join("outside/state.duckdb").display()
            ),
        );
        assert_eq!(
            code(workdir.pipeline(&duckdb_conn, "/c", Use::Status)),
            PATH_OUTSIDE
        );
    }

    #[cfg(unix)]
    #[test]
    fn block_pipeline_refuses_symbolic_link_escape() {
        let (dir, workdir) = sandbox("block-symlink");
        std::fs::write(
            dir.join("outside/manifest.yaml"),
            "api_version: clyote/v1\nkind: manifest\nid: pokeapi\nversion: 0.1.0\nbase_url: https://example.invalid\nstreams: []\n",
        )
        .unwrap();
        let conn = write_block_bundle(
            &dir,
            "api_version: clyote/v1\nkind: pipeline\nid: p\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: local\n  config:\n    path: link-out/data\n",
        );
        std::os::unix::fs::symlink(dir.join("outside"), dir.join("work/pipelines/p/link-out"))
            .unwrap();
        assert_eq!(
            code(workdir.pipeline(&conn, "/c", Use::Write)),
            PATH_OUTSIDE
        );

        let manifest_path = dir.join("work/manifests/pokeapi/manifest.yaml");
        std::fs::remove_file(&manifest_path).unwrap();
        std::os::unix::fs::symlink(dir.join("outside/manifest.yaml"), &manifest_path).unwrap();
        let safe_dest_conn = dir.join("work/pipelines/p/pipeline.yaml");
        std::fs::write(
            &safe_dest_conn,
            "api_version: clyote/v1\nkind: pipeline\nid: p\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: local\n  config:\n    path: data\n",
        )
        .unwrap();
        assert_eq!(
            code(workdir.pipeline(&safe_dest_conn, "/c", Use::Validate)),
            PATH_OUTSIDE
        );
    }
}
