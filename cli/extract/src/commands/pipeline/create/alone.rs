//! `--source` with no Pipeline: the first half of `create pipeline`, alone. It gives the files of a
//! Pipeline of that source, which are held in memory at the paths of a folder that does not exist.
//! Nothing is written to the current folder, and no `.env` gets a key.
use super::super::interactive::{Prompter, Stepping, Terminal};
use super::{
    Block, CreateArgs, Files, Prepared, Problem, ToFill, ValueDescription, install, prepare,
    product_lock,
};
use crate::commands::ask_key;
use crate::commands::samples::source::name_of;
use clyote_core::official::LOCK_FILE;
use clyote_core::secrets::EnvSecrets;
use clyote_runtime::samples::Remembered;
use serde_json::{Map, Value};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

/// Where a source read alone is looked for and held.
#[derive(Clone, Debug)]
pub(crate) struct Alone {
    /// The current folder: its manifests are looked for first and its `.env` is read.
    pub(crate) project: PathBuf,
    /// The user's cache, shaped like a project; `None` where there is no folder of the user.
    pub(crate) cache: Option<PathBuf>,
    /// A folder that never exists, at whose paths the files are held.
    pub(crate) root: PathBuf,
}

/// What `--source` and the options that go with it said.
pub(crate) struct SourceRequest<'a> {
    pub(crate) asked: &'a str,
    pub(crate) values: &'a [String],
    pub(crate) secrets: &'a [String],
    pub(crate) streams: &'a [String],
    /// Never ask.
    pub(crate) yes: bool,
}

/// A Pipeline of one source, not in any project.
pub(crate) struct SourceAlone {
    /// Where the Pipeline is held.
    pub(crate) pipeline: PathBuf,
    /// The Pipeline, as `create pipeline` would have written it for a `local` destination.
    pub(crate) document: Value,
    /// The bytes of that document.
    pub(crate) bytes: Vec<u8>,
    /// The manifests and `product.lock`, each at the path it is held at.
    pub(crate) beside: Vec<(PathBuf, Vec<u8>)>,
    /// The id of the source.
    pub(crate) id: String,
    /// The published version taken.
    pub(crate) version: Option<String>,
    /// The values given or answered, without the defaults.
    pub(crate) values: BTreeMap<String, Value>,
    /// The reference of each secret.
    pub(crate) secrets: BTreeMap<String, String>,
    pub(crate) streams: Vec<String>,
    pub(crate) warnings: Vec<String>,
}

impl CreateArgs {
    /// The options of the Pipeline of one source: held in memory with `alone`, else written as
    /// `create pipeline` with a `local` destination writes it, for `run source`.
    pub(super) fn of_source(request: &SourceRequest<'_>, alone: Option<Alone>) -> Self {
        Self {
            name: Some(name_of(request.asked)),
            source: Some(request.asked.to_owned()),
            from_openapi: None,
            url: None,
            auth: None,
            auth_header: None,
            auth_param: None,
            header: Vec::new(),
            records_path: None,
            // A `local` destination chooses the write modes; the sample replaces it.
            destination: Some("local".to_owned()),
            source_value: request.values.to_vec(),
            source_secret: request.secrets.to_vec(),
            source_secret_expires: Vec::new(),
            destination_value: if alone.is_some() {
                vec!["format=parquet".to_owned()]
            } else {
                Vec::new()
            },
            destination_secret: Vec::new(),
            destination_secret_expires: Vec::new(),
            stream: request.streams.to_vec(),
            stream_path: None,
            all: false,
            mode: None,
            cursor: Vec::new(),
            write_mode: None,
            record_as: None,
            given_dir: alone.as_ref().map(|alone| alone.project.clone()),
            dir: PathBuf::new(),
            own: false,
            // Nothing of the project is replaced, as nothing is written to it.
            force: alone.is_some(),
            interactive: false,
            yes: request.yes,
            plan: false,
            alone,
            from_sample: None,
        }
    }
}

/// The files of the source `request` names, loaded as `validate` loads them.
pub(crate) fn source_alone(
    request: &SourceRequest<'_>,
    alone: Alone,
) -> Result<SourceAlone, Vec<Problem>> {
    let terminal = crate::commands::ask_key::may_question();
    let mut at_terminal = Terminal;
    let mut stepping = Stepping::new(&mut at_terminal);
    let args = CreateArgs::of_source(request, Some(alone.clone()));
    let prepared = loop {
        let outcome = prepare(args.clone(), &mut stepping, terminal);
        if !stepping.again() {
            break outcome;
        }
    }?;
    let mut warnings = prepared.done.warnings.clone();
    if let Some(cache) = &alone.cache
        && let Err(message) = keep_in_cache(cache, &prepared)
    {
        warnings.push(format!(
            "The downloaded manifest could not be kept in {}: {message}.",
            cache.display()
        ));
    }
    warnings.extend(prepared.done.experimental.clone());
    let pipeline_relative = PathBuf::from(&prepared.done.pipeline);
    let mut files = prepared.files;
    let bytes = files.remove(&pipeline_relative).unwrap_or_default();
    let document = clyote_core::parse_config_yaml(&bytes)
        .map_err(|_| super::refused("the Pipeline of the source could not be read back"))?;
    let source = &document["extract"]["source"];
    let values = source["config"]
        .as_object()
        .map(|config| config.clone().into_iter().collect())
        .unwrap_or_default();
    let secrets = source["secrets"]
        .as_object()
        .unwrap_or(&Map::new())
        .iter()
        .filter_map(|(name, reference)| Some((name.clone(), reference.as_str()?.to_owned())))
        .collect();
    let streams = document["extract"]["streams"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|stream| {
            let name = stream["name"].as_str()?;
            Some(match stream["namespace"].as_str() {
                Some(namespace) => format!("{namespace}/{name}"),
                None => name.to_owned(),
            })
        })
        .collect();
    Ok(SourceAlone {
        pipeline: alone.root.join(&pipeline_relative),
        document,
        bytes,
        beside: files
            .into_iter()
            .map(|(relative, bytes)| (alone.root.join(relative), bytes))
            .collect(),
        id: prepared.done.source,
        version: prepared.official.map(|official| official.version),
        values,
        secrets,
        streams,
        warnings,
    })
}

/// Writes the version `prepared` downloaded into the cache, with its pins.
fn keep_in_cache(cache: &Path, prepared: &Prepared) -> Result<(), String> {
    let (Some(published), Some(official)) = (&prepared.downloaded, &prepared.official) else {
        return Ok(());
    };
    let Some(version) = prepared.manifest_relative.parent() else {
        return Ok(());
    };
    std::fs::create_dir_all(cache).map_err(|error| error.to_string())?;
    let _held = crate::commands::official::lock_project(cache);
    let mut files: Files = prepared
        .files
        .iter()
        .filter(|(relative, _)| relative.starts_with(version))
        .map(|(relative, bytes)| (relative.clone(), bytes.clone()))
        .collect();
    let (lock, _) =
        product_lock::with_manifest(cache, true, &prepared.lock_key, &prepared.manifest).map_err(
            |problems| {
                problems
                    .iter()
                    .map(Problem::text)
                    .collect::<Vec<_>>()
                    .join(" ")
            },
        )?;
    files.insert(
        PathBuf::from(LOCK_FILE),
        crate::commands::official::lock_with_pins(lock, cache, Some(official), Some(published)),
    );
    install::publish_with_version(cache, &files, Some(version))
}

/// Asks at a terminal for the value of each secret of the source `source` whose variable holds
/// none. The answer is kept in a `.env` only when the person says so.
pub(super) fn ask_secrets(source: &str, to_fill: &[ToFill], prompter: &mut dyn Prompter) {
    if !ask_key::allowed() {
        return;
    }
    let mut unset: Vec<&str> = Vec::new();
    for value in to_fill {
        if !EnvSecrets::is_set(&value.reference) && !unset.contains(&value.variable()) {
            unset.push(value.variable());
        }
    }
    for variable in unset {
        ask_key::one(source, variable, prompter);
    }
}

/// A relative database file is named from the current folder, not from the folder that does not
/// exist.
pub(super) fn from_current_folder(kind: &str, project: &Path, block: &mut Block) {
    if let Some(key) = crate::commands::source::source_type(kind).and_then(|entry| entry.local_file)
        && let Some(path) = block.config.get(key).and_then(Value::as_str)
        && !path.starts_with('~')
        && Path::new(path).is_relative()
        && let Some(absolute) = project.join(path).to_str()
    {
        let absolute = Value::from(absolute);
        block.config.insert(key.to_owned(), absolute);
    }
}

/// A sample writes the values down, so none holds a user or a password.
pub(super) fn check_addresses(block: &Block) -> Result<(), Vec<Problem>> {
    for (name, value) in &block.config {
        if holds_credential(value) {
            return Err(vec![Problem::new(
                "CLY-VALUE-INVALID",
                "pipeline",
                format!("/extract/source/config/{name}"),
                format!(
                    "The value of {name} holds a credential in an address, which a sample would write down: take it out and give it with --source-secret."
                ),
            )]);
        }
    }
    Ok(())
}

/// Whether `value`, or a text anywhere in it, is an address with a user or a password.
fn holds_credential(value: &Value) -> bool {
    match value {
        Value::String(text) => {
            text.contains("://") && clyote_core::authoring::address_holds_credential(text)
        }
        Value::Array(items) => items.iter().any(holds_credential),
        Value::Object(fields) => fields.values().any(holds_credential),
        _ => false,
    }
}

/// What a sample of the same source was given, which the questions offer as their defaults.
#[derive(Clone, Debug)]
pub(super) struct FromSample {
    /// The day the sample was read.
    pub(super) day: String,
    pub(super) given: Remembered,
}

impl FromSample {
    /// What the sample was given for `value`.
    pub(super) fn of(&self, value: &ValueDescription) -> Option<Value> {
        if value.secret {
            let reference = self.given.secrets.get(&value.name)?;
            return Some(Value::from(reference.as_str()));
        }
        let mut parts = value.name.split('.');
        let mut found = self.given.values.get(parts.next()?)?;
        for part in parts {
            found = found.get(part)?;
        }
        Some(found.clone())
    }

    /// Says where the defaults that follow come from, once.
    pub(super) fn say(&self, prompter: &mut dyn Prompter, said: &mut bool) {
        if !std::mem::replace(said, true) {
            prompter.tell(&format!("From the sample of {}:", self.day));
        }
    }

    /// Whether a person wants the streams the sample read.
    pub(super) fn streams_wanted(&self, prompter: &mut dyn Prompter, said: &mut bool) -> bool {
        self.say(prompter, said);
        let answer = prompter.ask(&format!(
            "Streams to read: {}? [Y/n]",
            self.given.streams.join(", ")
        ));
        answer.is_some_and(|answer| {
            !matches!(answer.trim().to_ascii_lowercase().as_str(), "n" | "no")
        })
    }
}

/// Adds the files below `folder` to `files`, under `relative`: what a manifest keeps beside it.
/// A link is left behind.
pub(super) fn files_beside(folder: &Path, relative: &Path, files: &mut Files) {
    let Ok(entries) = std::fs::read_dir(folder) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        let relative = relative.join(entry.file_name());
        if kind.is_dir() {
            files_beside(&entry.path(), &relative, files);
        } else if kind.is_file()
            && let Ok(bytes) = std::fs::read(entry.path())
        {
            files.entry(relative).or_insert(bytes);
        }
    }
}

/// The look at the API reads the `.env` of the project written to, never that of a scratch one.
/// A source with no Pipeline reads that of the project one is in, else of the current folder, and
/// with no project, also that of the folder of one's own.
pub(super) fn pin_dotenv(alone: bool, dir: &std::path::Path) {
    match std::env::current_dir().ok().filter(|_| alone) {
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
        None => clyote_core::secrets::dotenv::pin(dir),
    }
}
