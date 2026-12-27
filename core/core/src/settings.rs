//! The optional `settings.yaml` of a configuration folder: beside `pipelines/` and `manifests/`,
//! the defaults its Pipelines share for `control`, `telemetry`, `notify`, the token limit of
//! enrich, the `log` and the `resources` of a process, the notice of `secrets` that expire,
//! `update_check`, which switches the daily look for a newer version off, where `sample` keeps its
//! samples and for how long, and where `serve`
//! listens. A flag wins over it, then the environment, then the Pipeline; it wins over a built-in
//! default only.
//!
//! The file holds names of secrets, never a value, and a key it does not know is refused. No
//! command creates it or asks for it. A file that is wrong stops every Pipeline of the folder, so
//! that none runs as if it were not there; its manifests are refused with it, so that a folder with
//! no Pipeline is not published with it either.
//!
//! Its `control` reaches only the destination types that keep a record of where their control
//! records are, beside the data, so that a change is refused (`CLY-CONTROL-MOVED`) and never
//! starts a Pipeline from nothing: see [`control_applies_to`].
use std::path::{Component, Path, PathBuf};
use std::sync::{PoisonError, RwLock};

use serde_json::{Map, Value};

use crate::destinations::{CONTROL_FIELD, CONTROL_SECRET_FIELD, ControlLocation};
use crate::diagnostics::{Diagnostic, ValidationFailure, diagnostic};
use crate::secrets::{EnvSyntax, SecretSyntax, names_reserved_variable};

/// The name of the file, beside `pipelines/`.
pub const FILE: &str = "settings.yaml";

/// The `kind` of the document.
pub const KIND: &str = "settings";

/// The name diagnostics give the document.
const DOCUMENT: &str = "settings";

const TOP_FIELDS: [&str; 13] = [
    "api_version",
    "kind",
    CONTROL_FIELD,
    CONTROL_SECRET_FIELD,
    "telemetry",
    crate::notify::KEY_FIELD,
    "enrich",
    "log",
    "secrets",
    "resources",
    "serve",
    UPDATE_CHECK_FIELD,
    "sample",
];
const SAMPLE_FIELDS: [&str; 2] = ["path", "keep_days"];
/// The longest a sample may be kept.
const MAX_KEEP_DAYS: u16 = 90;
const UPDATE_CHECK_FIELD: &str = "update_check";
const SERVE_FIELDS: [&str; 3] = ["bind", "port", "max_active_runs"];
const RESOURCES_FIELDS: [&str; 2] = ["instance_memory_bytes", "dedup_spill_dir"];
const SECRETS_FIELDS: [&str; 1] = ["expiry_notice_days"];
const LOG_FIELDS: [&str; 2] = ["level", "format"];
const TELEMETRY_FIELDS: [&str; 2] = ["endpoint", "headers_secret"];
const ENRICH_FIELDS: [&str; 3] = ["token_limit", "token_limit_period", "token_ledger"];

/// The settings a `control` block takes, each with what its value is. The `control` block of a
/// destination manifest lists the same ones.
pub const CONTROL_SETTINGS: [(&str, Kind); 19] = [
    ("type", Kind::Text),
    ("bucket", Kind::Text),
    ("container", Kind::Text),
    ("path", Kind::Text),
    ("prefix", Kind::Text),
    ("region", Kind::Text),
    ("endpoint", Kind::Text),
    ("account", Kind::Text),
    ("auth", Kind::Text),
    ("client_id", Kind::Text),
    ("allow_insecure_loopback", Kind::Flag),
    ("host", Kind::Text),
    ("port", Kind::Number),
    ("database", Kind::Text),
    ("username", Kind::Text),
    ("target_schema", Kind::Text),
    ("ssl_mode", Kind::Text),
    ("connect_timeout_seconds", Kind::Number),
    ("statement_timeout_seconds", Kind::Number),
];

/// The smallest and the largest memory an instance may be given, here and by its variable
/// (64 MiB to 1 TiB).
pub const MIN_INSTANCE_MEMORY_BYTES: u64 = 64 << 20;
pub const MAX_INSTANCE_MEMORY_BYTES: u64 = 1 << 40;

/// What the value of a setting of a `control` block is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Text,
    Number,
    Flag,
}

/// The `settings.yaml` of one configuration folder, checked.
#[derive(Clone, Debug, PartialEq)]
pub struct Settings {
    path: PathBuf,
    control: Option<Value>,
    control_secret: Option<String>,
    telemetry_endpoint: Option<String>,
    telemetry_headers: Option<String>,
    notify: Option<Value>,
    token_limit: Option<u64>,
    token_limit_period: Option<String>,
    token_ledger: Option<String>,
    log_level: Option<String>,
    log_format: Option<String>,
    expiry_notice_days: Option<u16>,
    instance_memory_bytes: Option<u64>,
    dedup_spill_dir: Option<PathBuf>,
    serve_bind: Option<String>,
    serve_port: Option<u16>,
    serve_max_active_runs: Option<u32>,
    update_check: Option<bool>,
    sample_path: Option<PathBuf>,
    sample_keep_days: Option<u16>,
}

/// Whether the `control` of `settings.yaml` is the default of a destination of this type: one
/// whose manifest takes a `control` block and commits through a pointer beside its data. Such a
/// type also writes there where its records are, so that a change of the place is seen and
/// refused; a type with no such record would start from nothing in silence when the file changed.
#[must_use]
pub fn control_applies_to(destination_type: &str) -> bool {
    crate::destinations::catalog_entry(destination_type).is_some_and(|entry| {
        entry
            .manifest
            .pointer("/config_schema/properties/control")
            .is_some()
            && entry
                .manifest
                .pointer("/repair/commit")
                .and_then(Value::as_str)
                == Some("pointer")
    })
}

/// Why the `control` of `settings.yaml` is not the default of a destination of this type, and what
/// to do instead.
#[must_use]
pub fn control_not_applied(destination_type: &str) -> &'static str {
    let writes_it = crate::destinations::catalog_entry(destination_type).is_some_and(|entry| {
        entry
            .manifest
            .pointer("/config_schema/properties/control")
            .is_some()
    });
    if writes_it {
        "it keeps no record of where its records are, so a change would not be seen: write the control block in the Pipeline."
    } else {
        "it takes no control block."
    }
}

/// Where the file of the Pipeline at `pipeline` would be: the folder above its `pipelines/`
/// folder. `None` for a Pipeline that is in no such folder.
#[must_use]
pub fn file_of(pipeline: &Path) -> Option<PathBuf> {
    crate::load::pipeline_document::bundle_root(pipeline).map(|root| root.join(FILE))
}

/// The settings of the folder of the Pipeline at `pipeline`; `None` when there is no file.
///
/// # Errors
/// Every diagnostic of a file that is there and cannot be used.
pub fn of_pipeline(pipeline: &Path) -> Result<Option<Settings>, ValidationFailure> {
    match file_of(pipeline) {
        Some(path) => read(path),
        None => Ok(None),
    }
}

/// The settings of the configuration folder `root`; `None` when there is no file.
///
/// # Errors
/// As [`of_pipeline`].
pub fn of_folder(root: &Path) -> Result<Option<Settings>, ValidationFailure> {
    read(root.join(FILE))
}

/// The settings of the folder of the manifest at `manifest`, the one above its `manifests/`
/// folder; `None` for a manifest that is in no such folder, or when there is no file.
///
/// # Errors
/// As [`of_pipeline`].
pub fn of_manifest(manifest: &Path) -> Result<Option<Settings>, ValidationFailure> {
    let absolute = std::path::absolute(manifest).ok();
    let root = absolute.as_deref().and_then(|manifest| {
        manifest
            .ancestors()
            .skip(1)
            .find(|folder| folder.file_name().is_some_and(|name| name == "manifests"))?
            .parent()
    });
    match root {
        Some(root) => of_folder(root),
        None => Ok(None),
    }
}

/// Whether nothing is at `path`, on disk or held in memory. A link that leads nowhere is something:
/// reading it fails, where a missing file would drop what it says.
fn is_absent(path: &Path) -> bool {
    crate::candidate::held(path).is_none()
        && std::fs::symlink_metadata(path)
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
}

fn read(path: PathBuf) -> Result<Option<Settings>, ValidationFailure> {
    if is_absent(&path) {
        return Ok(None);
    }
    let bytes = crate::document::read_config_file(&path, DOCUMENT)
        .map_err(|failure| naming_the_file(failure, &path))?;
    Settings::parse(&bytes, &path).map(Some)
}

/// `failure` with the path of the file before each message: the person who reads it named a
/// Pipeline, not this file.
fn naming_the_file(mut failure: ValidationFailure, path: &Path) -> ValidationFailure {
    for error in &mut failure.0 {
        error.message = crate::diagnostics::dynamic_message(
            format!("{}: {}", path.display(), error.message),
            error.message,
        );
    }
    failure
}

/// The Pipeline document with the defaults of the file beside it written where it says nothing.
/// A file that cannot be used changes nothing here: the load of the Pipeline refuses it.
#[must_use]
pub fn written_beside(pipeline_path: &Path, pipeline: Value) -> Value {
    match of_pipeline(pipeline_path) {
        Ok(Some(settings)) => settings.written_into(&pipeline),
        _ => pipeline,
    }
}

/// The Pipeline document with the `control` of the file beside it written where it says none,
/// without checking that this program can open the place: for a program that only compares where
/// a Pipeline writes.
///
/// # Errors
/// The diagnostics of a file that is there and does not read as a document.
pub fn control_written_beside(
    pipeline_path: &Path,
    pipeline: Value,
) -> Result<Value, ValidationFailure> {
    let Some(path) = file_of(pipeline_path) else {
        return Ok(pipeline);
    };
    if is_absent(&path) {
        return Ok(pipeline);
    }
    let bytes = crate::document::read_config_file(&path, DOCUMENT)?;
    let file = crate::document::parse_as_written(&bytes, DOCUMENT, &path)
        .map_err(|error| ValidationFailure(vec![error]))?;
    let Some(control) = file.get(CONTROL_FIELD) else {
        return Ok(pipeline);
    };
    let secret = file.get(CONTROL_SECRET_FIELD).and_then(Value::as_str);
    Ok(written_into_blocks(&pipeline, control, secret))
}

/// `control` and its secret reference in each `destination` block of `pipeline` that takes them
/// from the file and declares neither.
fn written_into_blocks(pipeline: &Value, control: &Value, secret: Option<&str>) -> Value {
    let mut document = pipeline.clone();
    let mut blocks = vec!["/destination".to_owned(), "/extract/destination".to_owned()];
    for tool in crate::transform::Tool::ALL {
        blocks.extend(
            crate::transform::stages(pipeline, tool)
                .into_iter()
                .map(|entry| {
                    let stage = crate::transform::stage_pointer(tool, entry.id);
                    format!("{stage}/destination")
                }),
        );
    }
    for pointer in blocks {
        if let Some(block) = document.pointer_mut(&pointer) {
            write_into_block(block, control, secret);
        }
    }
    document
}

/// One `destination` block as written: `manifest`, `config` and `secrets`.
fn write_into_block(block: &mut Value, control: &Value, secret: Option<&str>) {
    let Some(manifest) = block.get("manifest").and_then(Value::as_str) else {
        return;
    };
    let destination_type = crate::destinations::catalog_entry(manifest)
        .map_or_else(|| manifest.to_owned(), |entry| entry.connector);
    let declares = |part: &str| {
        block.get(part).is_some_and(|part| {
            part.get(CONTROL_FIELD).is_some() || part.get(CONTROL_SECRET_FIELD).is_some()
        })
    };
    if !control_applies_to(&destination_type) || declares("config") || declares("secrets") {
        return;
    }
    let Some(block) = block.as_object_mut() else {
        return;
    };
    let mut put = |part: &str, key: &str, value: Value| {
        let entry = block
            .entry(part)
            .or_insert_with(|| Value::Object(Map::new()));
        if let Some(entry) = entry.as_object_mut() {
            entry.insert(key.to_owned(), value);
        }
    };
    put("config", CONTROL_FIELD, control.clone());
    if let Some(reference) = secret {
        put(
            "secrets",
            CONTROL_SECRET_FIELD,
            Value::String(reference.to_owned()),
        );
    }
}

static NOTED: RwLock<Option<Settings>> = RwLock::new(None);

/// Keep the settings of the Pipeline this process works on, for what is not part of a load: the
/// telemetry of the process and the token limit of enrich. A file that cannot be used is left to
/// the load of the Pipeline to refuse.
pub fn note(pipeline: &Path) {
    if let Ok(settings) = of_pipeline(pipeline) {
        keep(settings);
    }
}

/// [`note`] for a command that is given no Pipeline: the settings of the folder `root`, unless a
/// Pipeline was loaded already.
pub fn note_folder(root: &Path) {
    if noted().is_none()
        && let Ok(settings) = of_folder(root)
    {
        keep(settings);
    }
}

pub(crate) fn keep(settings: Option<Settings>) {
    *NOTED.write().unwrap_or_else(PoisonError::into_inner) = settings;
}

/// The settings [`note`] or the last load of a Pipeline file kept.
#[must_use]
pub fn noted() -> Option<Settings> {
    NOTED.read().unwrap_or_else(PoisonError::into_inner).clone()
}

static PINNED: RwLock<Option<Option<Settings>>> = RwLock::new(None);

/// Fix the file that says what the whole process takes: a serve project takes it from beside its
/// own, whatever Pipeline is loaded later. `None` is that there is no file there.
pub fn pin_process(settings: Option<Settings>) {
    *PINNED.write().unwrap_or_else(PoisonError::into_inner) = Some(settings);
}

/// The settings [`pin_process`] fixed, else those [`noted`].
#[must_use]
pub fn of_process() -> Option<Settings> {
    let pinned = PINNED
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    pinned.unwrap_or_else(noted)
}

impl Settings {
    /// Read the document `bytes` of the file at `path`.
    ///
    /// # Errors
    /// Every diagnostic of a document that cannot be used.
    pub fn parse(bytes: &[u8], path: &Path) -> Result<Self, ValidationFailure> {
        Self::read_document(bytes, path).map_err(|failure| naming_the_file(failure, path))
    }

    fn read_document(bytes: &[u8], path: &Path) -> Result<Self, ValidationFailure> {
        let value = crate::document::parse_as_written(bytes, DOCUMENT, path)
            .map_err(|error| ValidationFailure(vec![error]))?;
        let mut errors = Vec::new();
        let Some(document) = value.as_object() else {
            return Err(ValidationFailure(vec![diagnostic(
                "CLY-DOCUMENT-KIND-INVALID",
                DOCUMENT,
                "/kind",
                "Document kind is missing, unknown, or not the expected kind.",
            )]));
        };
        if document.get("kind").and_then(Value::as_str) != Some(KIND) {
            errors.push(diagnostic(
                "CLY-DOCUMENT-KIND-INVALID",
                DOCUMENT,
                "/kind",
                "Document kind is missing, unknown, or not the expected kind.",
            ));
        }
        crate::documents::check_api_version(&value, DOCUMENT, &mut errors);
        crate::document::reject_unknown_fields(&value, DOCUMENT, "", &TOP_FIELDS, &mut errors);
        let (control, control_secret) = control_of(document, &mut errors);
        let (telemetry_endpoint, telemetry_headers) = telemetry_of(document, &mut errors);
        let notify = notify_of(&value, &mut errors);
        let (token_limit, token_limit_period, token_ledger) = enrich_of(document, &mut errors);
        let (log_level, log_format) = log_of(document, &mut errors);
        let expiry_notice_days = secrets_of(document, &mut errors);
        let (instance_memory_bytes, dedup_spill_dir) = resources_of(document, &mut errors);
        let (serve_bind, serve_port, serve_max_active_runs) = serve_of(document, &mut errors);
        let update_check = update_check_of(document, &mut errors);
        let (sample_path, sample_keep_days) = sample_of(document, &mut errors);
        if !errors.is_empty() {
            return Err(ValidationFailure(errors));
        }
        Ok(Self {
            path: path.to_path_buf(),
            control,
            control_secret,
            telemetry_endpoint,
            telemetry_headers,
            notify,
            token_limit,
            token_limit_period,
            token_ledger,
            log_level,
            log_format,
            expiry_notice_days,
            instance_memory_bytes,
            dedup_spill_dir,
            serve_bind,
            serve_port,
            serve_max_active_runs,
            update_check,
            sample_path,
            sample_keep_days,
        })
    }

    /// The file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The `control` block and its secret reference.
    #[must_use]
    pub fn control(&self) -> Option<(&Value, Option<&str>)> {
        self.control
            .as_ref()
            .map(|control| (control, self.control_secret.as_deref()))
    }

    /// The `notify` list.
    #[must_use]
    pub fn notify(&self) -> Option<&Value> {
        self.notify.as_ref()
    }

    /// The OTLP endpoint.
    #[must_use]
    pub fn telemetry_endpoint(&self) -> Option<&str> {
        self.telemetry_endpoint.as_deref()
    }

    /// The reference of the headers the endpoint takes.
    #[must_use]
    pub fn telemetry_headers_secret(&self) -> Option<&str> {
        self.telemetry_headers.as_deref()
    }

    /// What the file says for one of the variables of the installation's token limit
    /// (`CLYOTE_TOKEN_LIMIT`, `CLYOTE_TOKEN_LIMIT_PERIOD`, `CLYOTE_TOKEN_LEDGER`). The variable
    /// itself wins over it.
    #[must_use]
    pub fn token_variable(&self, name: &str) -> Option<String> {
        use crate::product::env;
        if name == env::TOKEN_LIMIT {
            self.token_limit.map(|limit| limit.to_string())
        } else if name == env::TOKEN_LIMIT_PERIOD {
            self.token_limit_period.clone()
        } else if name == env::TOKEN_LEDGER {
            self.token_ledger.clone()
        } else {
            None
        }
    }

    /// The level of the structured events: `error`, `warn`, `info` or `debug`.
    #[must_use]
    pub fn log_level(&self) -> Option<&str> {
        self.log_level.as_deref()
    }

    /// How events and errors are written: `auto`, `human` or `json`.
    #[must_use]
    pub fn log_format(&self) -> Option<&str> {
        self.log_format.as_deref()
    }

    /// How many days before the `expires_on` of a secret the notice starts.
    #[must_use]
    pub fn expiry_notice_days(&self) -> Option<u16> {
        self.expiry_notice_days
    }

    /// The most memory the process may use, in bytes.
    #[must_use]
    pub fn instance_memory_bytes(&self) -> Option<u64> {
        self.instance_memory_bytes
    }

    /// The folder of this machine that spill files go to.
    #[must_use]
    pub fn dedup_spill_dir(&self) -> Option<&Path> {
        self.dedup_spill_dir.as_deref()
    }

    /// The address `serve` listens on.
    #[must_use]
    pub fn serve_bind(&self) -> Option<&str> {
        self.serve_bind.as_deref()
    }

    /// The port `serve` listens on.
    #[must_use]
    pub fn serve_port(&self) -> Option<u16> {
        self.serve_port
    }

    /// The extraction runs `serve` executes at once.
    #[must_use]
    pub fn serve_max_active_runs(&self) -> Option<u32> {
        self.serve_max_active_runs
    }

    /// Whether the folder lets a command look for a newer version by itself; `None` when the file
    /// does not say.
    #[must_use]
    pub fn update_check(&self) -> Option<bool> {
        self.update_check
    }

    /// `sample.path`, as written: relative to the folder of the file, or absolute.
    #[must_use]
    pub fn sample_path(&self) -> Option<&Path> {
        self.sample_path.as_deref()
    }

    /// `sample.keep_days`.
    #[must_use]
    pub fn sample_keep_days(&self) -> Option<u16> {
        self.sample_keep_days
    }

    /// Give the merged values of a destination the `control` of the file, when its type takes
    /// one from it and it declares none of its own.
    pub(crate) fn apply_to_destination(&self, destination_type: &str, destination: &mut Value) {
        let Some(control) = self
            .control
            .as_ref()
            .filter(|_| control_applies_to(destination_type))
        else {
            return;
        };
        let Some(document) = destination.as_object_mut() else {
            return;
        };
        if document.contains_key(CONTROL_FIELD) || document.contains_key(CONTROL_SECRET_FIELD) {
            return;
        }
        document.insert(CONTROL_FIELD.to_owned(), control.clone());
        if let Some(reference) = &self.control_secret {
            document.insert(
                CONTROL_SECRET_FIELD.to_owned(),
                Value::String(reference.clone()),
            );
        }
    }

    /// The Pipeline document with the defaults of this file written where it says nothing: in
    /// the `destination` blocks and in `notify`. For what reads the document as written.
    #[must_use]
    pub fn written_into(&self, pipeline: &Value) -> Value {
        let mut document = match &self.control {
            Some(control) => written_into_blocks(pipeline, control, self.control_secret.as_deref()),
            None => pipeline.clone(),
        };
        if let Some(notify) = &self.notify
            && let Some(document) = document.as_object_mut()
        {
            document
                .entry(crate::notify::KEY_FIELD)
                .or_insert_with(|| notify.clone());
        }
        document
    }
}

fn invalid(path: impl Into<String>, message: &'static str) -> Diagnostic {
    diagnostic("CLY-SETTINGS-INVALID", DOCUMENT, path, message)
}

/// The reference a key holds, or what is wrong with it. No message repeats the value.
fn reference(value: &Value, path: &str, errors: &mut Vec<Diagnostic>) -> Option<String> {
    let Some(text) = value.as_str() else {
        errors.push(invalid(path, "Give a secret reference, such as env:NAME."));
        return None;
    };
    let (code, message) = if text.contains("://") || text.contains('=') {
        (
            "CLY-INLINE-SECRET",
            "A credential is never written in this file: give a secret reference, such as env:NAME.",
        )
    } else if names_reserved_variable(text) {
        (
            "CLY-SECRET-ENV-RESERVED",
            "A secret given as env: may not name a serve token variable.",
        )
    } else if text.len() > 512
        || !(EnvSyntax.parses(text) || crate::secret_paths::valid_secret_reference(text))
    {
        (
            "CLY-SECRET-REFERENCE-INVALID",
            "Not a secret reference of any backend this build supports; an environment variable is env:NAME.",
        )
    } else {
        return Some(text.to_owned());
    };
    errors.push(diagnostic(code, DOCUMENT, path, message));
    None
}

/// The mapping under `key`, `None` when the file has no such key.
fn section<'a>(
    document: &'a Map<String, Value>,
    key: &str,
    fields: &[&str],
    errors: &mut Vec<Diagnostic>,
) -> Option<&'a Value> {
    let value = document.get(key)?;
    if !value.is_object() {
        errors.push(invalid(
            format!("/{key}"),
            "This key holds a mapping of settings.",
        ));
        return None;
    }
    crate::document::reject_unknown_fields(value, DOCUMENT, &format!("/{key}"), fields, errors);
    Some(value)
}

fn control_of(
    document: &Map<String, Value>,
    errors: &mut Vec<Diagnostic>,
) -> (Option<Value>, Option<String>) {
    let secret = document
        .get(CONTROL_SECRET_FIELD)
        .and_then(|value| reference(value, "/control_secret", errors));
    let names: Vec<&str> = CONTROL_SETTINGS.iter().map(|(name, _)| *name).collect();
    let Some(control) = section(document, CONTROL_FIELD, &names, errors) else {
        if document.contains_key(CONTROL_SECRET_FIELD) && !document.contains_key(CONTROL_FIELD) {
            errors.push(invalid(
                "/control_secret",
                "control_secret is the secret of the control block: write the block, or remove the key.",
            ));
        }
        return (None, None);
    };
    let mut typed = true;
    for (name, kind) in CONTROL_SETTINGS {
        let Some(value) = control.get(name) else {
            continue;
        };
        let right = match kind {
            Kind::Text => value.as_str().is_some_and(|text| !text.is_empty()),
            Kind::Number => value.as_u64().is_some_and(|number| number >= 1),
            Kind::Flag => value.is_boolean(),
        };
        if !right {
            typed = false;
            errors.push(invalid(
                format!("/control/{name}"),
                "The value of this setting of the control block has another type.",
            ));
        }
    }
    if !typed {
        return (None, None);
    }
    check_location(control, secret.as_deref(), errors);
    (Some(control.clone()), secret)
}

/// Whether the block names a store that this build has and that a destination in the cloud may
/// keep its records in. Offline.
fn check_location(control: &Value, secret: Option<&str>, errors: &mut Vec<Diagnostic>) {
    let mut block = Map::new();
    block.insert(CONTROL_FIELD.to_owned(), control.clone());
    if let Some(reference) = secret {
        block.insert(
            CONTROL_SECRET_FIELD.to_owned(),
            Value::String(reference.to_owned()),
        );
    }
    let mut refuse = |path: &str, message: &'static str| {
        errors.push(diagnostic(
            "CLY-CONTROL-LOCATION-INVALID",
            DOCUMENT,
            path,
            message,
        ));
    };
    match ControlLocation::parse(&Value::Object(block)) {
        // A store of the catalog that this program was built without is left to the Pipelines
        // that write to it: their load refuses it.
        Ok(Some(location))
            if crate::destinations::runtime(location.destination_type()).is_none()
                && crate::destinations::catalog_entry(location.destination_type()).is_some() =>
        {
            if let Err((path, message)) = location.check_address() {
                refuse(path, message);
            }
        }
        Ok(Some(location)) => {
            if let Err((path, message)) = location.check() {
                refuse(path, message);
            } else if crate::destinations::keeps_control_on_this_machine(
                location.destination_type(),
            ) {
                refuse(
                    "/control/type",
                    "A default of every Pipeline cannot keep control records on this machine's disk: name a bucket or PostgreSQL.",
                );
            }
        }
        Ok(None) => {}
        Err(path) => refuse(path, "The control block is not usable at this setting."),
    }
}

fn telemetry_of(
    document: &Map<String, Value>,
    errors: &mut Vec<Diagnostic>,
) -> (Option<String>, Option<String>) {
    let Some(telemetry) = section(document, "telemetry", &TELEMETRY_FIELDS, errors) else {
        return (None, None);
    };
    let endpoint = telemetry.get("endpoint").and_then(|value| {
        let usable = value.as_str().filter(|text| usable_endpoint(text));
        if usable.is_none() {
            errors.push(invalid(
                "/telemetry/endpoint",
                "Give the address of an OTLP collector: http or https, with no user, password, query or fragment.",
            ));
        }
        usable.map(str::to_owned)
    });
    let headers = telemetry
        .get("headers_secret")
        .and_then(|value| reference(value, "/telemetry/headers_secret", errors));
    if telemetry.get("headers_secret").is_some() && telemetry.get("endpoint").is_none() {
        errors.push(invalid(
            "/telemetry/headers_secret",
            "The headers are sent only to the endpoint of this file: write telemetry.endpoint, or remove the key.",
        ));
    }
    (endpoint, headers)
}

/// An address that holds no credential: a credential goes into `headers_secret`.
fn usable_endpoint(text: &str) -> bool {
    let rest = text
        .strip_prefix("https://")
        .or_else(|| text.strip_prefix("http://"));
    rest.is_some_and(|rest| {
        let authority = rest.split('/').next().unwrap_or_default();
        !authority.is_empty() && !authority.contains('@')
    }) && text.len() <= 2048
        && !text.contains(['?', '#'])
        && !text
            .chars()
            .any(|character| character.is_whitespace() || character.is_control())
}

/// The `notify` of the file, checked as the key of a Pipeline is.
fn notify_of(value: &Value, errors: &mut Vec<Diagnostic>) -> Option<Value> {
    let notify = value.get(crate::notify::KEY_FIELD)?;
    let before = errors.len();
    crate::notify::validate(value, errors);
    for error in &mut errors[before..] {
        error.document = DOCUMENT;
    }
    (errors.len() == before).then(|| notify.clone())
}

/// The value of `key` of the section at `at`, when it is one of `words`.
fn word_of(
    section: &Value,
    at: &str,
    key: &str,
    words: &[&str],
    message: &'static str,
    errors: &mut Vec<Diagnostic>,
) -> Option<String> {
    let value = section.get(key)?;
    let word = value.as_str().filter(|word| words.contains(word));
    if word.is_none() {
        errors.push(invalid(format!("/{at}/{key}"), message));
    }
    word.map(str::to_owned)
}

fn log_of(
    document: &Map<String, Value>,
    errors: &mut Vec<Diagnostic>,
) -> (Option<String>, Option<String>) {
    let Some(log) = section(document, "log", &LOG_FIELDS, errors) else {
        return (None, None);
    };
    let level = word_of(
        log,
        "log",
        "level",
        &["error", "warn", "info", "debug"],
        "level is error, warn, info or debug.",
        errors,
    );
    let format = word_of(
        log,
        "log",
        "format",
        &["auto", "human", "json"],
        "format is auto, human or json.",
        errors,
    );
    (level, format)
}

fn secrets_of(document: &Map<String, Value>, errors: &mut Vec<Diagnostic>) -> Option<u16> {
    let secrets = section(document, "secrets", &SECRETS_FIELDS, errors)?;
    let value = secrets.get("expiry_notice_days")?;
    let days = value
        .as_u64()
        .and_then(|days| u16::try_from(days).ok())
        .filter(|days| *days <= 365);
    if days.is_none() {
        errors.push(invalid(
            "/secrets/expiry_notice_days",
            "expiry_notice_days is a whole number of days, from 0 to 365.",
        ));
    }
    days
}

fn resources_of(
    document: &Map<String, Value>,
    errors: &mut Vec<Diagnostic>,
) -> (Option<u64>, Option<PathBuf>) {
    let Some(resources) = section(document, "resources", &RESOURCES_FIELDS, errors) else {
        return (None, None);
    };
    let memory = resources.get("instance_memory_bytes").and_then(|value| {
        let bytes = value.as_u64().filter(|bytes| {
            (MIN_INSTANCE_MEMORY_BYTES..=MAX_INSTANCE_MEMORY_BYTES).contains(bytes)
        });
        if bytes.is_none() {
            errors.push(invalid(
                "/resources/instance_memory_bytes",
                "instance_memory_bytes is a number of bytes, from 67108864 (64 MiB) to 1099511627776 (1 TiB).",
            ));
        }
        bytes
    });
    let spill = resources.get("dedup_spill_dir").and_then(|value| {
        let folder = value
            .as_str()
            .map(Path::new)
            .filter(|path| path.is_absolute());
        if folder.is_none() {
            errors.push(invalid(
                "/resources/dedup_spill_dir",
                "dedup_spill_dir is the absolute path of a folder of this machine.",
            ));
        }
        folder.map(Path::to_path_buf)
    });
    (memory, spill)
}

fn sample_of(
    document: &Map<String, Value>,
    errors: &mut Vec<Diagnostic>,
) -> (Option<PathBuf>, Option<u16>) {
    let Some(sample) = section(document, "sample", &SAMPLE_FIELDS, errors) else {
        return (None, None);
    };
    let path = sample.get("path").and_then(|value| {
        let folder = value
            .as_str()
            .filter(|text| !text.is_empty() && !text.contains("://"))
            .map(Path::new)
            .filter(|path| {
                path.is_absolute()
                    || path
                        .components()
                        .all(|part| !matches!(part, Component::ParentDir))
            });
        if folder.is_none() {
            errors.push(invalid(
                "/sample/path",
                "path is a folder of this machine: absolute, or relative to the folder of this file without `..`.",
            ));
        }
        folder.map(Path::to_path_buf)
    });
    let keep_days = sample.get("keep_days").and_then(|value| {
        let days = value
            .as_u64()
            .and_then(|days| u16::try_from(days).ok())
            .filter(|days| (1..=MAX_KEEP_DAYS).contains(days));
        if days.is_none() {
            errors.push(invalid(
                "/sample/keep_days",
                "keep_days is a whole number of days, from 1 to 90.",
            ));
        }
        days
    });
    (path, keep_days)
}

fn update_check_of(document: &Map<String, Value>, errors: &mut Vec<Diagnostic>) -> Option<bool> {
    let value = document.get(UPDATE_CHECK_FIELD)?;
    if !value.is_boolean() {
        errors.push(invalid("/update_check", "update_check is true or false."));
    }
    value.as_bool()
}

type Listening = (Option<String>, Option<u16>, Option<u32>);

fn serve_of(document: &Map<String, Value>, errors: &mut Vec<Diagnostic>) -> Listening {
    let Some(serve) = section(document, "serve", &SERVE_FIELDS, errors) else {
        return (None, None, None);
    };
    let bind = serve.get("bind").and_then(|value| {
        let bind = value.as_str().filter(|text| {
            !text.is_empty()
                && text.len() <= 255
                && !text
                    .chars()
                    .any(|character| character.is_whitespace() || character.is_control())
        });
        if bind.is_none() {
            errors.push(invalid(
                "/serve/bind",
                "bind is an address or a host name, as --bind takes it.",
            ));
        }
        bind.map(str::to_owned)
    });
    let port = serve.get("port").and_then(|value| {
        let port = value
            .as_u64()
            .and_then(|port| u16::try_from(port).ok())
            .filter(|port| *port >= 1);
        if port.is_none() {
            errors.push(invalid("/serve/port", "port is a number from 1 to 65535."));
        }
        port
    });
    let runs = serve.get("max_active_runs").and_then(|value| {
        let runs = value
            .as_u64()
            .and_then(|runs| u32::try_from(runs).ok())
            .filter(|runs| *runs >= 1);
        if runs.is_none() {
            errors.push(invalid(
                "/serve/max_active_runs",
                "max_active_runs is a number of runs, at least 1.",
            ));
        }
        runs
    });
    (bind, port, runs)
}

type TokenLimit = (Option<u64>, Option<String>, Option<String>);

fn enrich_of(document: &Map<String, Value>, errors: &mut Vec<Diagnostic>) -> TokenLimit {
    let Some(enrich) = section(document, "enrich", &ENRICH_FIELDS, errors) else {
        return (None, None, None);
    };
    let limit = enrich.get("token_limit").and_then(|value| {
        let limit = value
            .as_u64()
            .filter(|limit| (1..=(1 << 50)).contains(limit));
        if limit.is_none() {
            errors.push(invalid(
                "/enrich/token_limit",
                "token_limit is an integer of tokens, at least 1.",
            ));
        }
        limit
    });
    let period = enrich.get("token_limit_period").and_then(|value| {
        let period = value
            .as_str()
            .filter(|period| matches!(*period, "day" | "month"));
        if period.is_none() {
            errors.push(invalid(
                "/enrich/token_limit_period",
                "token_limit_period is day or month.",
            ));
        }
        period.map(str::to_owned)
    });
    let ledger = enrich.get("token_ledger").and_then(|value| {
        // Which stores hold a ledger is the ledger's own rule, as for the variable, which also
        // drops the spaces around it.
        let ledger = value.as_str().map(str::trim).filter(|text| {
            text.split_once("://").map_or_else(
                || Path::new(text).is_absolute(),
                |(scheme, rest)| !scheme.is_empty() && !rest.is_empty() && !rest.starts_with('/'),
            )
        });
        if ledger.is_none() {
            errors.push(invalid(
                "/enrich/token_ledger",
                "token_ledger is an absolute directory, or the address of a bucket or a database.",
            ));
        }
        // A credential written here would stay in every published version. The value is not
        // repeated.
        if ledger.is_some_and(address_with_more_than_a_place) {
            errors.push(invalid(
                "/enrich/token_ledger",
                "token_ledger is an address with no user, password, query or fragment.",
            ));
            return None;
        }
        ledger.map(str::to_owned)
    });
    (limit, period, ledger)
}

/// Whether an address holds `@`, `?` or `#`, which no ledger takes. Under `gs://` only the bucket
/// is looked at: a released ledger may have them in its prefix.
fn address_with_more_than_a_place(ledger: &str) -> bool {
    ledger.split_once("://").is_some_and(|(scheme, rest)| {
        let looked_at = match scheme {
            "gs" => rest.split_once('/').map_or(rest, |(bucket, _)| bucket),
            _ => rest,
        };
        looked_at.contains(['@', '?', '#'])
    })
}

#[cfg(test)]
#[path = "../tests/unit/settings/tests.rs"]
mod tests;
