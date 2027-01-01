//! `clyote publish config`: a project's manifests, pipelines and settings as one new version at a
//! config location, where every run reads them. And `clyote list config-versions`.
//!
//! Nothing is written when a document is invalid, when the project holds these files already, or
//! when another publication got in between.
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

use clap::Subcommand;
use clyote_core::config_versions::{ConfigStore, Files, Outcome, StoreError, Version, digest};
use clyote_core::official::{self, Official, SourceName};
use clyote_core::product::env;
use clyote_runtime::config_location::{
    self, LOCATION_INVALID, Location, Refusal, refusal_of, short,
};
use clyote_runtime::exit::{EXIT_FAILURE, EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::pipeline_arg::{PIPELINES, flat_pipelines, shell_word};
use clyote_runtime::{consent, outln, table};
use serde_json::{Value, json};

mod files;

/// A file of the project that stops the publication.
const FILE_REFUSED: &str = "CLY-CONFIG-FILE-REFUSED";
/// A project that does not validate.
const PUBLISH_INVALID: &str = "CLY-CONFIG-PUBLISH-INVALID";

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct PublishArgs {
    #[command(subcommand)]
    command: PublishCommand,
}

#[derive(Subcommand)]
enum PublishCommand {
    /// Publish a project's manifests, pipelines and settings as one new version.
    ///
    /// Every document is validated first, and nothing is written when one is invalid or when the
    /// location holds these files already. `.env`, `control/` and `data/` are never taken.
    Config(ConfigArgs),
}

#[derive(clap::Args)]
struct ConfigArgs {
    /// Where to publish: `gs://`, `s3://`, `az://` or `postgres://HOST/DATABASE`. Without it,
    /// the config location.
    #[arg(long, value_name = "LOCATION")]
    to: Option<String>,
    /// The project: the directory that holds `manifests/` and `pipelines/`.
    #[arg(long, default_value = ".", value_parser = crate::commands::project_dir::dir_parser())]
    dir: PathBuf,
    /// Make an older version the current one again, without reading the project.
    #[arg(long, value_name = "N", conflicts_with = "dir")]
    version: Option<u64>,
    /// Say what would change against the current version, and write nothing.
    #[arg(long, conflicts_with = "yes")]
    plan: bool,
    /// Publish without asking. Needed without a terminal.
    #[arg(long)]
    yes: bool,
}

/// The files that differ between two versions.
#[derive(Debug, Default, PartialEq, Eq)]
struct Changes {
    added: Vec<String>,
    changed: Vec<String>,
    removed: Vec<String>,
}

fn changes(from: &Files, to: &Files) -> Changes {
    let paths: BTreeSet<&String> = from.keys().chain(to.keys()).collect();
    let mut found = Changes::default();
    for path in paths {
        match (from.get(path), to.get(path)) {
            (None, Some(_)) => found.added.push(path.clone()),
            (Some(_), None) => found.removed.push(path.clone()),
            (Some(before), Some(after)) if before != after => found.changed.push(path.clone()),
            _ => {}
        }
    }
    found
}

/// What a publication says.
#[derive(Default)]
struct Report {
    location: String,
    /// `planned`, `published` or `unchanged`.
    status: &'static str,
    version: Option<u64>,
    /// The version that was current when the command compared; `None` when nothing was published.
    compared_with: Option<u64>,
    /// The command that runs a pipeline of what was published.
    next: String,
    digest: String,
    files: Vec<String>,
    changes: Changes,
    left_out: Vec<(String, &'static str)>,
    notes: Vec<String>,
}

impl Report {
    fn to_json(&self) -> Value {
        json!({
            "schema_version": 1,
            "location": self.location,
            "status": self.status,
            "version": self.version,
            "compared_with": self.compared_with,
            "digest": self.digest,
            "files": self.files,
            "added": self.changes.added,
            "changed": self.changes.changed,
            "removed": self.changes.removed,
            "left_out": self.left_out
                .iter()
                .map(|(path, reason)| json!({"path": path, "reason": reason}))
                .collect::<Vec<_>>(),
            "notes": self.notes,
        })
    }

    /// The files and the notes, as a person reads them before agreeing.
    fn lines(&self) -> Vec<String> {
        let mut lines = Vec::new();
        if !self.files.is_empty() {
            lines.push(format!("Files ({}):", self.files.len()));
        }
        for path in &self.files {
            let mark = if self.changes.added.contains(path) {
                "  (added)"
            } else if self.changes.changed.contains(path) {
                "  (changed)"
            } else {
                ""
            };
            lines.push(format!("  {}{mark}", table::clean(path)));
        }
        if self.files.is_empty() {
            for (title, paths) in [
                ("Added", &self.changes.added),
                ("Changed", &self.changes.changed),
            ] {
                if !paths.is_empty() {
                    lines.push(format!("{title} ({}):", paths.len()));
                    lines.extend(paths.iter().map(|path| format!("  {}", table::clean(path))));
                }
            }
        }
        if !self.changes.removed.is_empty() {
            lines.push(format!("Removed ({}):", self.changes.removed.len()));
            lines.extend(
                self.changes
                    .removed
                    .iter()
                    .map(|path| format!("  {}", table::clean(path))),
            );
        }
        if !self.left_out.is_empty() {
            lines.push(format!("Left out ({}):", self.left_out.len()));
            lines.extend(
                self.left_out
                    .iter()
                    .map(|(path, reason)| format!("  {}: {reason}", table::clean(path))),
            );
        }
        lines.extend(self.notes.iter().map(|note| format!("Note: {note}")));
        lines
    }

    /// The last line: what was done.
    fn outcome(&self) -> String {
        let location = &self.location;
        let digest = short(&self.digest);
        match (self.status, self.version) {
            ("published", Some(number)) => {
                format!("Version {number} (digest {digest}) is now current at {location}.")
            }
            ("unchanged", Some(number)) => format!(
                "Version {number} (digest {digest}) at {location} holds these files already: \
                 nothing was written."
            ),
            _ => match self.compared_with {
                Some(current) => format!(
                    "Nothing was written to {location} (--plan), compared with version {current}."
                ),
                None => format!(
                    "Nothing was written to {location} (--plan): nothing is published there yet."
                ),
            },
        }
    }

    /// What a person reads at the end: what was done, then, after a publication, the command
    /// that reads it.
    fn ending(&self) -> Vec<String> {
        let mut lines = vec![self.outcome()];
        if self.status != "planned" {
            lines.push(format!("Next: {}", self.next));
        }
        lines
    }
}

/// The command that runs a pipeline of what was published at `location`, as `location` was
/// written. `variable` is what the environment says already, which needs no option.
fn next_command(location: &str, variable: Option<&str>) -> String {
    let cli = clyote_core::product::command::CLI;
    if variable == Some(location) {
        format!("{cli} run pipeline <name>")
    } else {
        format!(
            "{cli} run pipeline <name> --config-location={}",
            shell_word(config_location::shown(location))
        )
    }
}

/// Writes the refusal of what the store answered. A publication whose outcome is unknown did
/// start.
fn store_refused(error: &StoreError, at: &Location, json: bool) -> ExitCode {
    refusal_of(error, at).say(json);
    ExitCode::from(if matches!(error, StoreError::Unknown(_)) {
        EXIT_FAILURE
    } else {
        EXIT_NOT_STARTED
    })
}

/// That no location was given, with the `options` the command takes for one.
fn no_location(options: &str) -> Refusal {
    Refusal::new(
        LOCATION_INVALID,
        format!(
            "no config location: give {options}, or set {}.",
            env::CONFIG_LOCATION
        ),
    )
}

/// A location as it was written, and its store.
struct Opened {
    text: String,
    location: Location,
    store: Box<dyn ConfigStore>,
}

/// The location `to` names, else the config location. `options` names the options the command
/// takes for it.
fn open(to: Option<&str>, options: &str) -> Result<Opened, Refusal> {
    let text = to
        .map(str::to_owned)
        .or_else(config_location::setting)
        .ok_or_else(|| no_location(options))?;
    let location =
        Location::parse(&text).map_err(|message| Refusal::new(LOCATION_INVALID, message))?;
    let store = config_location::open_store(&location)?;
    Ok(Opened {
        text,
        location,
        store,
    })
}

/// The options of `publish config` for a location.
const PUBLISH_OPTIONS: &str = "--to or --config-location";

pub(crate) fn run(args: PublishArgs, json: bool) -> ExitCode {
    let PublishCommand::Config(args) = args.command;
    let done = match args.version {
        Some(number) => roll_back(&args, number, json),
        None => publish(&args, json),
    };
    match done {
        Ok(report) => {
            if json {
                outln!("{}", report.to_json());
            } else {
                for line in report.ending() {
                    outln!("{line}");
                }
            }
            ExitCode::from(EXIT_SUCCESS)
        }
        Err(code) => code,
    }
}

/// Shows `report` to a person, then stops for `--plan` or asks. `Ok(true)` when the publication
/// goes on.
fn agreed(
    args: &ConfigArgs,
    report: &Report,
    question: &str,
    json: bool,
) -> Result<bool, ExitCode> {
    if !json {
        for line in report.lines() {
            outln!("{line}");
        }
    }
    if args.plan {
        return Ok(false);
    }
    consent::require(args.yes, question, "publish config", json).map_err(|exit| exit.0)?;
    Ok(true)
}

fn publish(args: &ConfigArgs, json: bool) -> Result<Report, ExitCode> {
    let Opened {
        text,
        location,
        mut store,
    } = open(args.to.as_deref(), PUBLISH_OPTIONS).map_err(|refusal| refusal.exit(json))?;
    let not_published = |refused: clyote_core::Diagnostic| {
        super::validate::refuse(&clyote_core::ValidationFailure(vec![refused]), json);
        Refusal::new(
            PUBLISH_INVALID,
            "a published manifest of the project cannot be published: nothing was published."
                .to_owned(),
        )
        .exit(json)
    };
    let refused_file = |message: String| Refusal::new(FILE_REFUSED, message).exit(json);
    let mut would_bring = Vec::new();
    let collected = if args.plan {
        let lacking = lacking_sources(&args.dir).map_err(not_published)?;
        let mut collected = files::collect(&args.dir).map_err(refused_file)?;
        if !lacking.is_empty() {
            collected.files = with_sources(
                &args.dir,
                &collected.files,
                &lacking,
                super::official::bring_into_copy,
            )
            .map_err(|failure| match failure {
                Unbrought::Source(refused) => not_published(*refused),
                Unbrought::File(message) => refused_file(message),
            })?;
            would_bring = lacking;
        }
        collected
    } else {
        bring_sources(&args.dir).map_err(not_published)?;
        files::collect(&args.dir).map_err(refused_file)?
    };
    validate(&collected.files, json)?;
    let current = match store.read(None) {
        Ok(publication) => Some(publication),
        Err(StoreError::NotPublished) => None,
        Err(error) => return Err(store_refused(&error, &location, json)),
    };
    let none = Files::new();
    let mut report = Report {
        location: location.to_string(),
        status: "planned",
        version: current.as_ref().map(|current| current.version.number),
        compared_with: current.as_ref().map(|current| current.version.number),
        next: next_command(&text, std::env::var(env::CONFIG_LOCATION).ok().as_deref()),
        digest: digest(&collected.files),
        files: collected.files.keys().cloned().collect(),
        changes: changes(
            current.as_ref().map_or(&none, |current| &current.files),
            &collected.files,
        ),
        left_out: collected.left_out,
        notes: local_destinations(&collected.files),
    };
    report.notes.extend(would_bring.iter().map(|official| {
        format!(
            "{} is not in the project: a publication downloads it into {}/ first.",
            official.key(),
            official.folder()
        )
    }));
    if current
        .as_ref()
        .is_some_and(|current| current.version.digest == report.digest)
    {
        report.status = "unchanged";
        return Ok(report);
    }
    report.notes.extend(first_published_source(
        &collected.files,
        current
            .as_ref()
            .map(|current| (current.version.number, &current.files)),
    ));
    report.notes.extend(
        store
            .also_named(&collected.files)
            .into_iter()
            .map(|object| {
                format!(
                    "{object} is not part of the versions: a run given its full address still \
                     reads it."
                )
            }),
    );
    let question = format!("Publish these files to {location}?");
    if !agreed(args, &report, &question, json)? {
        report.version = None;
        return Ok(report);
    }
    let expected = current.as_ref().map(|current| current.version.number);
    match store.publish(expected, &collected.files) {
        Ok(Outcome::Current(version)) => {
            report.status = "published";
            report.version = Some(version.number);
        }
        Ok(Outcome::Unchanged(version)) => {
            report.status = "unchanged";
            report.version = Some(version.number);
        }
        Err(error) => return Err(store_refused(&error, &location, json)),
    }
    Ok(report)
}

/// What the first version with a published source asks of those that read the location: a release
/// before 0.1.2 refuses the whole version, every Pipeline of it. `None` when `files` hold no
/// published source, or the current version held one already.
fn first_published_source(files: &Files, current: Option<(u64, &Files)>) -> Option<String> {
    let published = |files: &Files| files.keys().any(|path| path.starts_with(files::PUBLISHED));
    if !published(files) || current.is_some_and(|(_, before)| published(before)) {
        return None;
    }
    let back = current.map_or_else(String::new, |(number, _)| {
        format!(" `publish config --version {number}` goes back.")
    });
    Some(format!(
        "this is the first version here with a published source. A release before 0.1.2 refuses the whole version, every pipeline of it: update everything that reads this location first.{back}"
    ))
}

/// `--version N`: an older version is made current, with the rule of a publication.
fn roll_back(args: &ConfigArgs, number: u64, json: bool) -> Result<Report, ExitCode> {
    let Opened {
        text,
        location,
        mut store,
    } = open(args.to.as_deref(), PUBLISH_OPTIONS).map_err(|refusal| refusal.exit(json))?;
    let refused = |error: StoreError| store_refused(&error, &location, json);
    let versions = store.versions().map_err(refused)?;
    let wanted: &Version = versions
        .iter()
        .find(|version| version.number == number)
        .ok_or_else(|| refused(StoreError::NoSuchVersion(number)))?;
    let current = versions.iter().find(|version| version.current);
    let mut report = Report {
        location: location.to_string(),
        status: "unchanged",
        version: Some(number),
        compared_with: current.map(|version| version.number),
        next: next_command(&text, std::env::var(env::CONFIG_LOCATION).ok().as_deref()),
        digest: wanted.digest.clone(),
        ..Report::default()
    };
    if wanted.current {
        return Ok(report);
    }
    let expected = current.map(|version| version.number);
    let before = match expected {
        Some(expected) => store.read(Some(expected)).map_err(refused)?.files,
        None => Files::new(),
    };
    let after = store.read(Some(number)).map_err(refused)?.files;
    report.status = "planned";
    report.changes = changes(&before, &after);
    report.notes = local_destinations(&after);
    let question = format!("Make version {number} of {location} current?");
    if !agreed(args, &report, &question, json)? {
        return Ok(report);
    }
    report.status = match store.make_current(expected, number).map_err(refused)? {
        Outcome::Current(_) => "published",
        Outcome::Unchanged(_) => "unchanged",
    };
    Ok(report)
}

/// The published versions the Pipelines of the project at `folder` name, each once.
fn named_sources(folder: &Path) -> Vec<Official> {
    let pipelines = folder.join(PIPELINES);
    let in_folders = std::fs::read_dir(&pipelines)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.path().join("pipeline.yaml"));
    let mut found: Vec<Official> = Vec::new();
    for file in in_folders.chain(flat_pipelines(&pipelines).into_values()) {
        let Ok(mut document) = clyote_core::read_document_value(&file, "pipeline") else {
            continue;
        };
        if clyote_core::documents::lift_extract(&mut document).is_err() {
            continue;
        }
        let named = document["source"]["manifest"]
            .as_str()
            .map(official::source_name);
        if let Some(SourceName::Official(official)) = named
            && !found.contains(&official)
        {
            found.push(official);
        }
    }
    found
}

/// Every published version the pipelines of the project name, brought when it is missing and
/// checked against `product.lock`, so that what is published holds it and a run reads no other.
fn bring_sources(folder: &Path) -> Result<(), clyote_core::Diagnostic> {
    for official in named_sources(folder) {
        official::ensure(folder, &official)?;
    }
    Ok(())
}

/// The versions `--plan` finds missing; the ones the project holds are checked.
fn lacking_sources(folder: &Path) -> Result<Vec<Official>, clyote_core::Diagnostic> {
    let mut lacking = Vec::new();
    for official in named_sources(folder) {
        if official::held(folder, &official) {
            official::verify(folder, &official)?;
        } else {
            lacking.push(official);
        }
    }
    Ok(lacking)
}

/// Why `--plan` cannot say what a publication would hold.
enum Unbrought {
    Source(Box<clyote_core::Diagnostic>),
    File(String),
}

/// The files a publication of `folder` would hold once the `lacking` versions are in it. They are
/// brought into a copy of `files`, which goes with this call: `--plan` writes nothing.
fn with_sources(
    folder: &Path,
    files: &Files,
    lacking: &[Official],
    bring: impl Fn(&Path, &Official) -> Result<(), clyote_core::Diagnostic>,
) -> Result<Files, Unbrought> {
    let unwritable = |_| Unbrought::File("the plan needs a temporary folder.".to_owned());
    let copy = Scratch::with(files).map_err(unwritable)?;
    // The lock of the project holds the download to what it keeps.
    match std::fs::read(folder.join(official::LOCK_FILE)) {
        Ok(lock) => std::fs::write(copy.0.join(official::LOCK_FILE), lock).map_err(unwritable)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => {
            return Err(Unbrought::File(format!(
                "{} cannot be read.",
                official::LOCK_FILE
            )));
        }
    }
    for official in lacking {
        bring(&copy.0, official)
            .and_then(|()| official::verify(&copy.0, official))
            .map_err(|refused| Unbrought::Source(Box::new(refused)))?;
    }
    files::collect(&copy.0)
        .map(|collected| collected.files)
        .map_err(Unbrought::File)
}

/// A note for each pipeline that a run would refuse to take from a published version.
fn local_destinations(files: &Files) -> Vec<String> {
    files
        .iter()
        .filter(|(path, _)| path.starts_with("pipelines/"))
        .filter_map(|(path, bytes)| {
            let mut document = clyote_core::parse_config_yaml(bytes).ok()?;
            clyote_core::documents::lift_extract(&mut document).ok()?;
            let kind = config_location::local_destination(&document)?;
            Some(format!(
                "{path} uses `{kind}`, which writes to this machine's disk: a run that reads the \
                 published version refuses it."
            ))
        })
        .collect()
}

/// A private folder that is removed when this value goes.
struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl Scratch {
    fn with(files: &Files) -> std::io::Result<Self> {
        let name = format!(
            "{}-publish-{}",
            clyote_core::product::NAME,
            uuid::Uuid::new_v4()
        );
        let root = std::env::temp_dir().join(name);
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&root)?;
        let scratch = Self(root);
        for (path, bytes) in files {
            let path = scratch.0.join(path);
            if let Some(folder) = path.parent() {
                std::fs::create_dir_all(folder)?;
            }
            std::fs::write(path, bytes)?;
        }
        Ok(scratch)
    }
}

/// `clyote validate` over the files that would be published and nothing else, so that a file a
/// document names and the publication leaves behind is found here.
fn validate(files: &Files, json: bool) -> Result<(), ExitCode> {
    let invalid = |message: &str| Refusal::new(PUBLISH_INVALID, message.to_owned()).exit(json);
    let failed = || invalid("the project could not be validated: nothing was published.");
    let scratch = Scratch::with(files).map_err(|_| failed())?;
    if let Some(failure) = wrong_settings(&scratch.0) {
        super::validate::refuse(&failure, json);
        return Err(invalid(
            "the settings.yaml of the project is refused: nothing was published.",
        ));
    }
    let mut command = Command::new(std::env::current_exe().map_err(|_| failed())?);
    command
        .arg("validate")
        .current_dir(&scratch.0)
        .stdin(std::process::Stdio::null())
        .env_remove(env::CONFIG_LOCATION)
        .env_remove(env::CONFIG_LOCATION_OPTION)
        .env_remove(env::CONFIG_SNAPSHOT)
        // What is published is in these files: a missing one is not fetched for the check.
        .env(env::SOURCES_DOWNLOAD, "off")
        // No name is taken from the person's own configuration folder.
        .env(env::CONFIG_DIR, scratch.0.join(".none"));
    if json {
        command.arg("--json");
    }
    let output = command.output().map_err(|_| failed())?;
    if output.status.success() {
        return Ok(());
    }
    for said in [&output.stdout, &output.stderr] {
        let said = String::from_utf8_lossy(said);
        if !said.trim().is_empty() {
            eprintln!("{}", said.trim_end());
        }
    }
    Err(invalid(&format!(
        "the project does not validate: nothing was published. Run `{} validate` in it.",
        clyote_core::product::command::CLI
    )))
}

/// Why the `settings.yaml` of the project at `folder` is refused. Asked of every project: `validate`
/// reads it for what it checks, and publication does not depend on what that is.
fn wrong_settings(folder: &Path) -> Option<clyote_core::ValidationFailure> {
    clyote_core::settings::of_folder(folder).err()
}

/// `clyote list config-versions`.
pub(crate) fn list_versions(json: bool) -> ExitCode {
    let Opened {
        location,
        mut store,
        ..
    } = match open(None, "--config-location") {
        Ok(opened) => opened,
        Err(refusal) => return refusal.exit(json),
    };
    let versions = match store.versions() {
        Ok(versions) => versions,
        Err(StoreError::NotPublished) => Vec::new(),
        Err(error) => return store_refused(&error, &location, json),
    };
    if json {
        let versions: Vec<Value> = versions
            .iter()
            .map(|version| {
                json!({
                    "version": version.number,
                    "published_at": version.published_at,
                    "digest": version.digest,
                    "current": version.current,
                })
            })
            .collect();
        outln!(
            "{}",
            json!({"schema_version": 1, "location": location.to_string(), "versions": versions})
        );
        return ExitCode::from(EXIT_SUCCESS);
    }
    if versions.is_empty() {
        outln!("Nothing is published at {location}.");
        return ExitCode::from(EXIT_SUCCESS);
    }
    let rows = versions
        .iter()
        .map(|version| {
            vec![
                version.number.to_string(),
                table::clean(&version.published_at),
                short(&version.digest).to_owned(),
                if version.current { "current" } else { "-" }.to_owned(),
            ]
        })
        .collect();
    for line in table::listing(
        &["VERSION", "PUBLISHED", "DIGEST", "STATE"],
        rows,
        table::at_terminal(),
    ) {
        outln!("{line}");
    }
    ExitCode::from(EXIT_SUCCESS)
}

#[cfg(test)]
#[path = "../../tests/unit/commands/publish.rs"]
mod tests;
