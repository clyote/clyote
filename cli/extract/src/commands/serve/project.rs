//! The serve project (`kind: serve`): the Pipeline documents one `clyote serve` hosts, and the
//! limits of the whole process. The documents it lists are the one-document Pipeline form,
//! unchanged; the serve project adds no field to them.
//!
//! ```yaml
//! api_version: clyote/v1
//! kind: serve
//! limits: {max_concurrent_runs: 4, memory_bytes: 1073741824, shutdown_seconds: 9}
//! classes: {backfill: {max_concurrent_runs: 1}}
//! pipelines:
//!   - pipeline: frequent/pipeline.yaml
//!   - pipeline: frequent-derived/pipeline.yaml
//!     after: frequent
//!   - pipeline: dimensions/pipeline.yaml
//!     class: backfill
//! ```
//!
//! A listed entry with a `stage` is a `transform` stage: Clyote reads only its
//! stage id and its cadence, and each run is a `clyote-transform run --stage` child (see `clyote-transform`). An entry
//! with `after` has no timer: it runs once after each run of the named pipeline that committed a
//! new generation.
//!
//! Everything here is offline: `clyote validate project <serve project>` and the start of `clyote serve`
//! read it the same way.
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use clyote_core::calendar::{Calendar, CalendarError};
use clyote_core::{Diagnostic, ValidatedConfiguration, ValidationFailure};
use serde_json::{Map, Value};

use super::super::resources::ResourceArgs;

/// The `kind` of a serve project.
const SERVE_KIND: &str = "serve";
/// The only `api_version` a serve project may declare.
const API_VERSION: &str = clyote_core::product::document::API_VERSION;
/// The class of an entry that names none. Its cap is the process's.
pub(crate) const DEFAULT_CLASS: &str = "default";
/// How long a stopping process waits for its runs when the project does not say: Cloud Run sends
/// SIGKILL ten seconds after SIGTERM.
const DEFAULT_SHUTDOWN_SECONDS: u64 = 9;
/// The longest shutdown wait a project may ask for.
const MAX_SHUTDOWN_SECONDS: u64 = 3_600;
/// The most runs one process may hold at once.
const MAX_CONCURRENT_RUNS: u64 = 64;
/// The oldest occurrence an entry may catch up with: a week.
const MAX_CATCH_UP_SECONDS: u64 = 604_800;
/// The most pipelines one project may list.
const MAX_PIPELINES: usize = 256;
/// The largest serve project file read.
const MAX_PROJECT_BYTES: u64 = 1024 * 1024;
/// The longest class name, in bytes.
const MAX_CLASS_NAME_BYTES: usize = 64;

const TOP_LEVEL_FIELDS: [&str; 5] = ["api_version", "kind", "limits", "classes", "pipelines"];
const LIMIT_FIELDS: [&str; 3] = ["max_concurrent_runs", "memory_bytes", "shutdown_seconds"];
const CLASS_FIELDS: [&str; 1] = ["max_concurrent_runs"];
const ENTRY_FIELDS: [&str; 6] = [
    "pipeline",
    "class",
    "sha256",
    "after",
    "stage",
    "catch_up_seconds",
];
/// The most `after` links from an entry to a pipeline with its own timer.
pub(crate) const MAX_CHAIN_DEPTH: usize = 3;
/// The largest Pipeline document read to tell a `clyote-transform` pipeline from a Clyote one.
const MAX_PIPELINE_BYTES: u64 = 1024 * 1024;

const SHAPE: &str = "CLY-SERVE-PROJECT-INVALID";
const SHAPE_MESSAGE: &str = "A serve project needs api_version clyote/v1, kind serve and a non-empty pipelines list; limits and classes are optional. No other key is read.";

/// The limits of the whole process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ProcessLimits {
    pub(crate) max_concurrent_runs: u32,
    pub(crate) memory_bytes: Option<usize>,
    pub(crate) shutdown: Duration,
}

/// What runs a listed pipeline.
pub(crate) enum EntryRunner {
    /// A Clyote pipeline, loaded and validated offline. Its runs execute in this process.
    InProcess(Box<ValidatedConfiguration>),
    /// An entry with a transform stage. Each run is a `clyote-transform run --stage` child, and `clyote-transform
    /// validate` is its offline check: Clyote reads only its ID and its cadence.
    Transform(TransformEntry),
}

/// What Clyote reads of a `clyote-transform` pipeline.
pub(crate) struct TransformEntry {
    /// The Pipeline's `id`, or the stage id when the entry names a stage.
    pub(crate) pipeline_id: String,
    /// The stage the entry runs: `clyote-transform run --stage <id>`.
    pub(crate) stage: String,
    /// The SHA-256 of the document's bytes, as `clyote-transform run` computes it for a pin.
    pub(crate) pipeline_sha256: String,
}

/// When a listed pipeline runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Trigger {
    /// On its own timer, every `interval_seconds`; `phase` is where the ticks fall within it, the
    /// schedule's first firing after midnight UTC.
    Every { cadence: Duration, phase: Duration },
    /// On its own timer, where `schedule` fires in its time zone.
    Calendar(Calendar),
    /// Once after each run of the named pipeline that committed a new generation.
    After(String),
}

/// One listed pipeline, its document read and validated offline.
pub(crate) struct ProjectEntry {
    pub(crate) pipeline: PathBuf,
    pub(crate) class: String,
    pub(crate) sha256: Option<String>,
    pub(crate) runner: EntryRunner,
    pub(crate) trigger: Trigger,
    /// How old the last occurrence may be to still run when the process starts.
    pub(crate) catch_up: Option<Duration>,
}

impl ProjectEntry {
    pub(crate) fn pipeline_id(&self) -> &str {
        match &self.runner {
            EntryRunner::InProcess(loaded) => &loaded.pipeline_id,
            EntryRunner::Transform(transform) => &transform.pipeline_id,
        }
    }

    pub(crate) fn pipeline_sha256(&self) -> &str {
        match &self.runner {
            EntryRunner::InProcess(loaded) => &loaded.report.pipeline_sha256,
            EntryRunner::Transform(transform) => &transform.pipeline_sha256,
        }
    }

    /// The stage a `clyote-transform` entry runs.
    pub(crate) fn stage(&self) -> Option<&str> {
        match &self.runner {
            EntryRunner::Transform(transform) => Some(transform.stage.as_str()),
            EntryRunner::InProcess(_) => None,
        }
    }

    /// The loaded configuration of a Clyote pipeline; `None` for a `clyote-transform` one.
    pub(crate) fn loaded(&self) -> Option<&ValidatedConfiguration> {
        match &self.runner {
            EntryRunner::InProcess(loaded) => Some(loaded),
            EntryRunner::Transform(_) => None,
        }
    }

    /// The source's request budget group. A `clyote-transform` run sends no source request, so it has none.
    pub(crate) fn budget_group(&self) -> Option<&str> {
        self.loaded().and_then(|loaded| loaded.plan.budget_group())
    }

    pub(crate) fn is_transform(&self) -> bool {
        matches!(self.runner, EntryRunner::Transform(_))
    }
}

/// A serve project, read and checked.
pub(crate) struct ServeProject {
    pub(crate) limits: ProcessLimits,
    /// Each class's cap on concurrent runs, the `default` class included.
    pub(crate) classes: BTreeMap<String, u32>,
    pub(crate) entries: Vec<ProjectEntry>,
}

impl ServeProject {
    /// The stages of the Pipeline at `pipeline` that the project lists as entries of their own,
    /// which the Pipeline's own runs leave to those entries.
    pub(crate) fn listed_stages(&self, pipeline: &Path) -> Vec<String> {
        self.entries
            .iter()
            .filter(|entry| entry.pipeline == pipeline)
            .filter_map(|entry| entry.stage().map(str::to_owned))
            .collect()
    }

    /// The options of every run: the flags, with the project's `memory_bytes` in place of
    /// `--memory-limit-bytes` when it names one.
    pub(crate) fn resources(&self, flags: &ResourceArgs) -> ResourceArgs {
        match self.limits.memory_bytes {
            Some(bytes) => flags.clone().with_memory_limit_bytes(bytes),
            None => flags.clone(),
        }
    }
}

/// How a listed Pipeline document is loaded: `validate` reads it, `serve` also refuses an
/// adapter the build left out.
pub(crate) type Loader = dyn Fn(&Path) -> Result<ValidatedConfiguration, ValidationFailure>;

fn diagnostic(code: &'static str, path: String, message: &'static str) -> Diagnostic {
    Diagnostic {
        code,
        document: SERVE_KIND,
        path,
        message,
        http_error: None,
    }
}

fn shape(path: impl Into<String>) -> ValidationFailure {
    ValidationFailure(vec![diagnostic(SHAPE, path.into(), SHAPE_MESSAGE)])
}

/// The `settings.yaml` beside the serve project file `file`; `None` when there is none.
pub(crate) fn settings_beside(
    file: &Path,
) -> Result<Option<clyote_core::settings::Settings>, ValidationFailure> {
    let folder = std::path::absolute(file)
        .ok()
        .and_then(|file| file.parent().map(Path::to_path_buf));
    match folder {
        Some(folder) => clyote_core::settings::of_folder(&folder),
        None => Ok(None),
    }
}

/// Read and check the serve project at `path`, loading each listed document with `load` and
/// checking the flags' resource options against the process's split.
pub(crate) fn read(
    path: &Path,
    load: &Loader,
    flags: &ResourceArgs,
) -> Result<ServeProject, ValidationFailure> {
    let document = read_document(path)?;
    let base = path.parent().unwrap_or(Path::new("."));
    let (limits, classes, listed) = parse(&document, base)?;
    let mut errors = Vec::new();
    let mut entries = Vec::new();
    for (index, listed) in listed.into_iter().enumerate() {
        match load_entry(index, &listed.pipeline, listed.after, listed.stage, load) {
            Ok((runner, trigger)) => entries.push(ProjectEntry {
                pipeline: listed.pipeline,
                class: listed.class,
                sha256: listed.sha256,
                runner,
                trigger,
                catch_up: listed.catch_up,
            }),
            Err(mut failure) => errors.append(&mut failure.0),
        }
    }
    if !errors.is_empty() {
        return Err(ValidationFailure(errors));
    }
    let project = ServeProject {
        limits,
        classes,
        entries,
    };
    check_entries(&project, &mut errors);
    if project
        .resources(flags)
        .validate(project.limits.max_concurrent_runs)
        .is_err()
    {
        errors.push(diagnostic(
            "CLY-SERVE-LIMITS-INVALID",
            "/limits/memory_bytes".into(),
            "Each run's share of the memory (memory_bytes / max_concurrent_runs) must be at least 8 times the batch and record sizes together.",
        ));
    }
    if errors.is_empty() {
        Ok(project)
    } else {
        Err(ValidationFailure(errors))
    }
}

fn read_document(path: &Path) -> Result<Map<String, Value>, ValidationFailure> {
    use std::io::Read;
    let file = std::fs::File::open(path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            unread(path, "There is no file at")
        } else {
            unread(path, "This file could not be read:")
        }
    })?;
    let mut text = String::new();
    file.take(MAX_PROJECT_BYTES + 1)
        .read_to_string(&mut text)
        .map_err(|_| unread(path, "This file could not be read:"))?;
    if text.len() as u64 > MAX_PROJECT_BYTES {
        return Err(shape(""));
    }
    let value: Value = serde_saphyr::from_str(&text).map_err(|_| shape(""))?;
    match value {
        Value::Object(map) => Ok(map),
        _ => Err(shape("")),
    }
}

/// The refusal of a file that is not there or cannot be read, naming it.
fn unread(path: &Path, what: &str) -> ValidationFailure {
    const GENERIC: &str = "Document file could not be read.";
    let text = format!("{what} `{}`.", path.display());
    let message = if text.chars().count() > 160 {
        GENERIC
    } else {
        clyote_core::dynamic_message(text, GENERIC)
    };
    ValidationFailure(vec![diagnostic("CLY-FILE-READ", String::new(), message)])
}

/// The refusal of a document that says it is something else than a serve project.
fn other_kind(kind: &str) -> ValidationFailure {
    let message = if ["pipeline", "manifest", "source", "destination"].contains(&kind) {
        clyote_core::dynamic_message(
            format!("This file is a {kind} (kind: {kind}); a serve project has kind: serve."),
            SHAPE_MESSAGE,
        )
    } else {
        SHAPE_MESSAGE
    };
    ValidationFailure(vec![diagnostic(SHAPE, "/kind".to_owned(), message)])
}

/// Keys of `object` outside `allowed`, as a refusal at the first one.
fn only(object: &Map<String, Value>, allowed: &[&str], at: &str) -> Result<(), ValidationFailure> {
    match object.keys().find(|key| !allowed.contains(&key.as_str())) {
        Some(key) => Err(shape(format!("{at}/{key}"))),
        None => Ok(()),
    }
}

fn positive(value: Option<&Value>, at: &str, max: u64) -> Result<Option<u64>, ValidationFailure> {
    match value {
        None => Ok(None),
        Some(value) => value
            .as_u64()
            .filter(|number| (1..=max).contains(number))
            .map(Some)
            .ok_or_else(|| shape(at)),
    }
}

fn valid_class_name(name: &str) -> bool {
    name.len() <= MAX_CLASS_NAME_BYTES
        && name.bytes().next().is_some_and(|b| b.is_ascii_lowercase())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_'))
}

/// One entry of `pipelines`, before its document is read.
#[derive(Debug, PartialEq, Eq)]
struct ListedEntry {
    pipeline: PathBuf,
    class: String,
    sha256: Option<String>,
    after: Option<String>,
    /// A stage of the Pipeline to run in place of its extraction.
    stage: Option<String>,
    catch_up: Option<Duration>,
}

type Listed = Vec<ListedEntry>;

fn parse(
    document: &Map<String, Value>,
    base: &Path,
) -> Result<(ProcessLimits, BTreeMap<String, u32>, Listed), ValidationFailure> {
    // Before the keys: a Pipeline file is told what it is, not that its first key is unknown.
    let kind = document.get("kind").and_then(Value::as_str);
    if let Some(kind) = kind.filter(|kind| *kind != SERVE_KIND) {
        return Err(other_kind(kind));
    }
    only(document, &TOP_LEVEL_FIELDS, "")?;
    if document.get("api_version").and_then(Value::as_str) != Some(API_VERSION) {
        return Err(shape("/api_version"));
    }
    if document.get("kind").and_then(Value::as_str) != Some(SERVE_KIND) {
        return Err(shape("/kind"));
    }
    let none = Map::new();
    let limits = match document.get("limits") {
        Some(limits) => limits.as_object().ok_or_else(|| shape("/limits"))?,
        None => &none,
    };
    only(limits, &LIMIT_FIELDS, "/limits")?;
    let max_concurrent_runs = positive(
        limits.get("max_concurrent_runs"),
        "/limits/max_concurrent_runs",
        MAX_CONCURRENT_RUNS,
    )?
    .unwrap_or(1);
    let memory_bytes = positive(limits.get("memory_bytes"), "/limits/memory_bytes", u64::MAX)?
        .map(|bytes| usize::try_from(bytes).map_err(|_| shape("/limits/memory_bytes")))
        .transpose()?;
    let shutdown = positive(
        limits.get("shutdown_seconds"),
        "/limits/shutdown_seconds",
        MAX_SHUTDOWN_SECONDS,
    )?
    .unwrap_or(DEFAULT_SHUTDOWN_SECONDS);
    let max_concurrent_runs = u32::try_from(max_concurrent_runs).expect("at most 64");
    let limits = ProcessLimits {
        max_concurrent_runs,
        memory_bytes,
        shutdown: Duration::from_secs(shutdown),
    };
    let mut classes = BTreeMap::from([(DEFAULT_CLASS.to_owned(), max_concurrent_runs)]);
    if let Some(declared) = document.get("classes") {
        let declared = declared.as_object().ok_or_else(|| shape("/classes"))?;
        for (name, class) in declared {
            let at = format!("/classes/{name}");
            let class = class.as_object().ok_or_else(|| shape(&at))?;
            only(class, &CLASS_FIELDS, &at)?;
            let cap = positive(
                class.get("max_concurrent_runs"),
                &format!("{at}/max_concurrent_runs"),
                MAX_CONCURRENT_RUNS,
            )?
            .ok_or_else(|| shape(format!("{at}/max_concurrent_runs")))?;
            if !valid_class_name(name) || cap > u64::from(max_concurrent_runs) {
                return Err(ValidationFailure(vec![diagnostic(
                    "CLY-SERVE-CLASS-INVALID",
                    at,
                    "A class name is a lowercase letter, then lowercase letters, digits, hyphens or underscores, and its max_concurrent_runs is at most the process's.",
                )]));
            }
            classes.insert(name.clone(), u32::try_from(cap).expect("at most 64"));
        }
    }
    let pipelines = document
        .get("pipelines")
        .and_then(Value::as_array)
        .filter(|pipelines| (1..=MAX_PIPELINES).contains(&pipelines.len()))
        .ok_or_else(|| shape("/pipelines"))?;
    let mut listed = Vec::new();
    for (index, entry) in pipelines.iter().enumerate() {
        let at = format!("/pipelines/{index}");
        let entry = entry.as_object().ok_or_else(|| shape(&at))?;
        only(entry, &ENTRY_FIELDS, &at)?;
        let pipeline = entry
            .get("pipeline")
            .and_then(Value::as_str)
            .filter(|path| !path.is_empty())
            .ok_or_else(|| shape(format!("{at}/pipeline")))?;
        let class = match entry.get("class") {
            None => DEFAULT_CLASS.to_owned(),
            Some(Value::String(class)) if classes.contains_key(class) => class.clone(),
            Some(_) => {
                return Err(ValidationFailure(vec![diagnostic(
                    "CLY-SERVE-CLASS-UNKNOWN",
                    format!("{at}/class"),
                    "A pipeline's class must be declared under classes (or left out for the default class).",
                )]));
            }
        };
        let sha256 = match entry.get("sha256") {
            None => None,
            Some(Value::String(digest))
                if digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit()) =>
            {
                Some(digest.to_ascii_lowercase())
            }
            Some(_) => return Err(shape(format!("{at}/sha256"))),
        };
        let after = match entry.get("after") {
            None => None,
            Some(Value::String(after)) if !after.is_empty() => Some(after.clone()),
            Some(_) => return Err(shape(format!("{at}/after"))),
        };
        let stage = match entry.get("stage") {
            None => None,
            Some(Value::String(stage)) if clyote_core::valid_document_id(stage) => {
                Some(stage.clone())
            }
            Some(_) => return Err(shape(format!("{at}/stage"))),
        };
        let catch_up_at = format!("{at}/catch_up_seconds");
        let catch_up = positive(
            entry.get("catch_up_seconds"),
            &catch_up_at,
            MAX_CATCH_UP_SECONDS,
        )?
        .map(Duration::from_secs);
        // An entry that runs after another has no occurrence to catch up with.
        if catch_up.is_some() && after.is_some() {
            return Err(shape(catch_up_at));
        }
        listed.push(ListedEntry {
            pipeline: base.join(pipeline),
            class,
            sha256,
            after,
            stage,
            catch_up,
        });
    }
    Ok((limits, classes, listed))
}

/// Load one listed document and find when it runs. Its own diagnostics keep their document and
/// gain the entry's place in their path. An entry that names a stage is read, not loaded:
/// `clyote-transform validate` is its check.
fn load_entry(
    index: usize,
    pipeline: &Path,
    after: Option<String>,
    stage: Option<String>,
    load: &Loader,
) -> Result<(EntryRunner, Trigger), ValidationFailure> {
    let prefix = |failure: ValidationFailure| {
        ValidationFailure(
            failure
                .0
                .into_iter()
                .map(|diagnostic| Diagnostic {
                    path: format!("/pipelines/{index}{}", diagnostic.path),
                    ..diagnostic
                })
                .collect(),
        )
    };
    let (runner, document, interval) = match &stage {
        Some(wanted) => {
            let invalid = || {
                ValidationFailure(vec![diagnostic(
                    TRANSFORM_INVALID,
                    format!("/pipelines/{index}"),
                    TRANSFORM_INVALID_MESSAGE,
                )])
            };
            let (document, bytes) = read_pipeline_document(pipeline).ok_or_else(invalid)?;
            if !has_stage(&document, wanted) {
                return Err(ValidationFailure(vec![diagnostic(
                    "CLY-STAGE-NOT-FOUND",
                    format!("/pipelines/{index}/stage"),
                    "stage must name a stage of the Pipeline's transform key: a map of stage ids.",
                )]));
            }
            let transform = transform_entry(&document, &bytes, wanted).ok_or_else(invalid)?;
            let interval = clyote_core::interval::parse_interval_config(&document)
                .map_err(|diagnostic| prefix(ValidationFailure(vec![diagnostic])))?
                .map(|interval| interval.interval_seconds);
            (EntryRunner::Transform(transform), document, interval)
        }
        None => {
            let loaded = load(pipeline).map_err(prefix)?;
            let document = clyote_core::transform::pipeline_document(&loaded.pipeline_bytes)
                .unwrap_or(Value::Null);
            let interval = loaded
                .plan
                .interval_config()
                .map(|interval| interval.interval_seconds);
            (EntryRunner::InProcess(Box::new(loaded)), document, interval)
        }
    };
    if let Some(after) = after {
        return Ok((runner, Trigger::After(after)));
    }
    let trigger = timer(&document, interval)
        .map_err(|diagnostic| prefix(ValidationFailure(vec![diagnostic])))?;
    Ok((runner, trigger))
}

/// The code of a `clyote-transform` pipeline Clyote cannot name, or `clyote-transform validate` refused.
pub(crate) const TRANSFORM_INVALID: &str = "CLY-SERVE-TRANSFORM-INVALID";
pub(crate) const TRANSFORM_INVALID_MESSAGE: &str = "A serve entry with a stage names a Pipeline document that can be read and holds that stage in its transform key, and clyote validate must accept it.";

/// The Pipeline document at `path` and its bytes. An unreadable or oversize document is left
/// to the loader, whose diagnostics name it.
fn read_pipeline_document(path: &Path) -> Option<(Value, Vec<u8>)> {
    use std::io::Read;
    let file = std::fs::File::open(path).ok()?;
    let mut bytes = Vec::new();
    file.take(MAX_PIPELINE_BYTES + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() as u64 > MAX_PIPELINE_BYTES {
        return None;
    }
    let document = clyote_core::transform::pipeline_document(&bytes)?;
    Some((document, bytes))
}

/// Whether the Pipeline holds a `transform` stage named `id`.
fn has_stage(document: &Value, id: &str) -> bool {
    clyote_core::transform::stages(document, clyote_core::transform::Tool::Transform)
        .iter()
        .any(|entry| entry.id == id)
}

/// The id of the `transform` stage `stage` of the Pipeline at `path`, when it is still there.
pub(crate) fn transform_stage_id(path: &Path, stage: &str) -> Option<String> {
    let (document, _) = read_pipeline_document(path)?;
    has_stage(&document, stage).then(|| stage.to_owned())
}

/// What Clyote keeps of a `transform` stage: the stage id, when the Pipeline's `id` is valid,
/// and the digest of the document.
fn transform_entry(document: &Value, bytes: &[u8], stage: &str) -> Option<TransformEntry> {
    document
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| clyote_core::valid_document_id(id))?;
    Some(TransformEntry {
        pipeline_id: stage.to_owned(),
        stage: stage.to_owned(),
        pipeline_sha256: clyote_core::digest::sha256_hex(bytes),
    })
}

/// The timer of a listed document: every `interval` seconds when it has one, else where its
/// `schedule` fires.
fn timer(pipeline: &Value, interval: Option<u64>) -> Result<Trigger, Diagnostic> {
    let never = || {
        diagnostic(
            "CLY-SERVE-CADENCE-UNSUPPORTED",
            String::new(),
            "A served pipeline needs a schedule that fires: no day of the next eight years matches this one.",
        )
    };
    let calendar = Calendar::of_document(pipeline).map_err(CalendarError::diagnostic)?;
    if !calendar.fires() {
        return Err(never());
    }
    let Some(cadence) = interval else {
        return Ok(Trigger::Calendar(calendar));
    };
    // An interval is accepted only beside a uniform schedule in UTC.
    let (_, offset) = calendar.uniform().ok_or_else(never)?;
    Ok(Trigger::Every {
        cadence: Duration::from_secs(cadence),
        phase: Duration::from_secs(offset % cadence),
    })
}

/// The next three ticks of an interval timer strictly after `now`.
fn interval_runs(now: DateTime<Utc>, cadence: Duration, phase: Duration) -> Vec<DateTime<Utc>> {
    let seconds = |duration: Duration| i64::try_from(duration.as_secs()).unwrap_or(i64::MAX);
    let (cadence, phase) = (seconds(cadence).max(1), seconds(phase));
    let first = (now.timestamp() - phase).div_euclid(cadence) + 1;
    (first..first + 3)
        .filter_map(|tick| DateTime::from_timestamp(phase + tick * cadence, 0))
        .collect()
}

/// The checks across entries: one entry per pipeline, a pin that matches its document, one set
/// of limits per budget group, and `after` chains that name a listed pipeline, never loop and
/// stay within [`MAX_CHAIN_DEPTH`].
fn check_entries(project: &ServeProject, errors: &mut Vec<Diagnostic>) {
    let mut seen = BTreeSet::new();
    let mut groups: BTreeMap<&str, &ValidatedConfiguration> = BTreeMap::new();
    for (index, entry) in project.entries.iter().enumerate() {
        let at = format!("/pipelines/{index}");
        if !seen.insert(entry.pipeline_id()) {
            errors.push(diagnostic(
                "CLY-SERVE-PIPELINE-DUPLICATE",
                at.clone(),
                "Two entries of a serve project name one pipeline id: each pipeline is served once.",
            ));
        }
        if entry
            .sha256
            .as_deref()
            .is_some_and(|pin| !entry.pipeline_sha256().eq_ignore_ascii_case(pin))
        {
            errors.push(diagnostic(
                "CLY-SERVE-PIPELINE-PIN-MISMATCH",
                format!("{at}/sha256"),
                "The pipeline document's SHA-256 differs from the sha256 its entry pins.",
            ));
        }
        if let (Some(loaded), Some(group)) = (entry.loaded(), entry.budget_group()) {
            match groups.get(group) {
                Some(first) if !first.plan.budget_limits_match(&loaded.plan) => {
                    errors.push(diagnostic(
                        "CLY-SERVE-BUDGET-GROUP-MISMATCH",
                        at,
                        "Pipelines that share a budget_group must declare the same api_budget limits, or the later run is refused.",
                    ));
                }
                Some(_) => {}
                None => {
                    groups.insert(group, loaded);
                }
            }
        }
    }
    check_chains(project, errors);
}

/// The upstream pipeline of each entry that runs after another, by pipeline ID.
fn upstreams(project: &ServeProject) -> BTreeMap<&str, &str> {
    project
        .entries
        .iter()
        .filter_map(|entry| match &entry.trigger {
            Trigger::After(after) => Some((entry.pipeline_id(), after.as_str())),
            Trigger::Every { .. } | Trigger::Calendar(_) => None,
        })
        .collect()
}

fn check_chains(project: &ServeProject, errors: &mut Vec<Diagnostic>) {
    let upstream = upstreams(project);
    let listed: BTreeSet<&str> = project
        .entries
        .iter()
        .map(ProjectEntry::pipeline_id)
        .collect();
    for (index, entry) in project.entries.iter().enumerate() {
        let Trigger::After(after) = &entry.trigger else {
            continue;
        };
        let at = format!("/pipelines/{index}/after");
        if !listed.contains(after.as_str()) {
            errors.push(diagnostic(
                "CLY-SERVE-AFTER-UNKNOWN",
                at,
                "after must name the id of another pipeline of the serve project.",
            ));
            continue;
        }
        match chain_depth(entry.pipeline_id(), &upstream) {
            None => errors.push(diagnostic(
                "CLY-SERVE-AFTER-CYCLE",
                at,
                "The after links of a serve project must not loop: a pipeline never runs after itself, directly or through others.",
            )),
            Some(depth) if depth > MAX_CHAIN_DEPTH => errors.push(diagnostic(
                "CLY-SERVE-AFTER-DEPTH-EXCEEDED",
                at,
                "A chain of after links is at most 3 pipelines long behind the pipeline with its own timer.",
            )),
            Some(_) => {}
        }
    }
}

/// The `after` links from `start` to a pipeline that has none, or `None` when they loop. A link
/// to a pipeline that is not listed ends the chain: it is refused on its own.
fn chain_depth(start: &str, upstream: &BTreeMap<&str, &str>) -> Option<usize> {
    let mut visited = BTreeSet::from([start]);
    let mut current = start;
    let mut depth = 0;
    while let Some(next) = upstream.get(current) {
        depth += 1;
        if !visited.insert(next) {
            return None;
        }
        current = next;
    }
    Some(depth)
}

/// The `clyote validate project <serve project> --json` report of a valid project, with the runs
/// that come after `now`.
pub(crate) fn report(project: &ServeProject, now: DateTime<Utc>) -> Value {
    serde_json::json!({
        "max_concurrent_runs": project.limits.max_concurrent_runs,
        "shutdown_seconds": project.limits.shutdown.as_secs(),
        "classes": project.classes,
        "pipelines": project.entries.iter().map(|entry| {
            let (mut cadence_seconds, mut phase_seconds, mut after) = (None, None, None);
            let (mut calendar, mut next) = (None, None);
            match &entry.trigger {
                Trigger::Every { cadence, phase } => {
                    cadence_seconds = Some(cadence.as_secs());
                    phase_seconds = Some(phase.as_secs());
                    next = Some(interval_runs(now, *cadence, *phase));
                }
                Trigger::Calendar(timed) => {
                    if let Some((period, offset)) = timed.uniform() {
                        cadence_seconds = Some(period);
                        phase_seconds = Some(offset % period);
                    }
                    calendar = Some(timed);
                    next = Some(timed.upcoming(now, 3));
                }
                Trigger::After(upstream) => after = Some(upstream.as_str()),
            }
            let next_runs: Option<Vec<String>> = next.map(|runs| {
                runs.iter()
                    .map(|at| at.to_rfc3339_opts(SecondsFormat::Secs, true))
                    .collect()
            });
            serde_json::json!({
                "pipeline_id": entry.pipeline_id(),
                "runner": if entry.is_transform() { clyote_core::product::command::TRANSFORM } else { clyote_core::product::command::CLI },
                "class": entry.class,
                "cadence_seconds": cadence_seconds,
                "phase_seconds": phase_seconds,
                "schedule": calendar.map(Calendar::expression),
                "schedule_time_zone": calendar.map(Calendar::time_zone),
                "next_runs": next_runs,
                "catch_up_seconds": entry.catch_up.map(|window| window.as_secs()),
                "after": after,
                "budget_group": entry.budget_group(),
                "pipeline_sha256": entry.pipeline_sha256(),
            })
        }).collect::<Vec<_>>(),
    })
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/serve/project_tests.rs"]
mod tests;
