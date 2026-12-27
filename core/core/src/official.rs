//! A published source a Pipeline names as `official:<id>@<x.y.z>`: where the files of the version
//! are in a project, and that they are the published ones. Nothing here reaches a network: a
//! command that may download installs the [`Registry`] that brings a missing version.
use crate::diagnostics::{Diagnostic, diagnostic, dynamic_message};
use crate::product::command::CLI;
use serde_json::Value;
use std::path::Path;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

/// What a reference to a published source starts with.
pub const PREFIX: &str = "official:";
/// The folder of `manifests/` that holds the published versions.
pub const FOLDER: &str = "official";
/// The file beside a manifest that keeps what the index says of its id.
pub const RECORD_FILE: &str = "registry.json";
/// The file of a project that keeps the SHA-256 of each published version it took.
pub const LOCK_FILE: &str = "product.lock";

/// The code of a published file that is not the published one.
pub const EDITED: &str = "CLY-SOURCE-OFFICIAL-EDITED";
/// The code of a version the project does not hold and this command does not download.
pub const MISSING: &str = "CLY-SOURCE-OFFICIAL-MISSING";
/// The code of `official:<id>` with no version in a Pipeline.
pub const UNVERSIONED: &str = "CLY-SOURCE-OFFICIAL-UNVERSIONED";
/// The code of a `product.lock` that is there and cannot be read as one.
pub const LOCK_INVALID: &str = "CLY-SOURCE-LOCK-INVALID";

/// One version of a published source.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Official {
    pub id: String,
    /// `x.y.z`.
    pub version: String,
}

impl Official {
    /// `official:<id>@<version>`: what a Pipeline writes, and the key of `product.lock`.
    #[must_use]
    pub fn key(&self) -> String {
        format!("{PREFIX}{}@{}", self.id, self.version)
    }

    /// The folder of the version, relative to the project.
    #[must_use]
    pub fn folder(&self) -> String {
        format!("manifests/{FOLDER}/{}/{}", self.id, self.version)
    }

    /// The manifest of the version, relative to the project.
    #[must_use]
    pub fn manifest(&self) -> String {
        format!("{}/manifest.yaml", self.folder())
    }
}

/// What the text of `source.manifest` names.
#[derive(Debug, PartialEq, Eq)]
pub enum SourceName {
    /// `manifests/<id>/manifest.yaml` of the project, or a source type.
    Project(String),
    Official(Official),
    /// `official:<id>` with no version.
    Unversioned(String),
    Invalid,
}

/// Reads the text of `source.manifest`.
#[must_use]
pub fn source_name(text: &str) -> SourceName {
    let Some(reference) = text.strip_prefix(PREFIX) else {
        return if crate::sources::valid_adapter_id(text) {
            SourceName::Project(text.to_owned())
        } else {
            SourceName::Invalid
        };
    };
    let (id, version) = match reference.split_once('@') {
        Some((id, version)) => (id, Some(version)),
        None => (reference, None),
    };
    if !is_id(id) {
        return SourceName::Invalid;
    }
    match version {
        None => SourceName::Unversioned(id.to_owned()),
        Some(version) if is_version(version) => SourceName::Official(Official {
            id: id.to_owned(),
            version: version.to_owned(),
        }),
        Some(_) => SourceName::Invalid,
    }
}

/// The id a source name stands for, without `official:` and the version.
#[must_use]
pub fn id_of(text: &str) -> &str {
    let reference = text.strip_prefix(PREFIX).unwrap_or(text);
    reference.split_once('@').map_or(reference, |(id, _)| id)
}

/// An id of the registry: lower-case letters, digits, `-` and `_`, from a letter or a digit.
fn is_id(text: &str) -> bool {
    let mut bytes = text.bytes();
    bytes
        .next()
        .is_some_and(|first| first.is_ascii_lowercase() || first.is_ascii_digit())
        && text.len() <= 64
        && text
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"-_".contains(&byte))
}

/// `x.y.z`: three numbers with no sign, no leading zero and no suffix.
fn is_version(text: &str) -> bool {
    let numbers: Vec<&str> = text.split('.').collect();
    numbers.len() == 3
        && numbers.iter().all(|part| {
            !part.is_empty()
                && part.len() <= 19
                && part.bytes().all(|byte| byte.is_ascii_digit())
                && (*part == "0" || !part.starts_with('0'))
        })
}

/// The published version the file at `path` is part of:
/// `…/manifests/official/<id>/<version>/<file>`.
#[must_use]
pub fn of_file(path: &Path) -> Option<Official> {
    let name = |at: usize| {
        path.ancestors()
            .nth(at)?
            .file_name()
            .and_then(|name| name.to_str())
    };
    (name(3) == Some(FOLDER) && name(4) == Some("manifests")).then_some(())?;
    let (id, version) = (name(2)?, name(1)?);
    (is_id(id) && is_version(version)).then(|| Official {
        id: id.to_owned(),
        version: version.to_owned(),
    })
}

/// What a command that may download does for a version a project does not hold.
pub struct Registry {
    /// Writes the files of the version into the project at `bundle`, or says why it cannot.
    pub bring: fn(bundle: &Path, official: &Official) -> Result<(), Diagnostic>,
    /// The newest version of an id this program supports, when the registry can tell.
    pub newest: fn(id: &str) -> Option<String>,
}

static REGISTRY: OnceLock<Registry> = OnceLock::new();

static SERVING: AtomicBool = AtomicBool::new(false);

/// The process is a service: it downloads nothing, and tells every child it starts the same. What
/// a service reads was published with its config.
pub fn never_download() {
    SERVING.store(true, Ordering::Relaxed);
}

/// Whether [`never_download`] was called in this process.
#[must_use]
pub fn never_downloads() -> bool {
    SERVING.load(Ordering::Relaxed)
}

/// Gives the process the way to the registry. The first call stands.
pub fn install(registry: Registry) {
    let _ = REGISTRY.set(registry);
}

/// The names and digests of the files of the version, as the record `bytes` lists them; `None`
/// when it does not list the version with its manifest.
#[must_use]
pub fn record_files(bytes: &[u8], official: &Official) -> Option<Vec<(String, String)>> {
    let record: Value = serde_json::from_slice(bytes).ok()?;
    let entry = record["sources"][official.id.as_str()]["versions"]
        .as_array()?
        .iter()
        .find(|entry| entry["version"].as_str() == Some(official.version.as_str()))?;
    let files: Option<Vec<(String, String)>> = entry["files"]
        .as_array()?
        .iter()
        .map(|file| {
            let name = file["path"].as_str()?.rsplit('/').next()?;
            let plain = !name.is_empty() && !name.starts_with('.') && !name.contains('\\');
            plain.then_some((name.to_owned(), file["sha256"].as_str()?.to_owned()))
        })
        .collect();
    files.filter(|files| files.iter().any(|(name, _)| name == "manifest.yaml"))
}

/// [`record_files`] of the record beside the files of the version.
fn recorded(bundle: &Path, official: &Official) -> Option<Vec<(String, String)>> {
    let folder = bundle.join(official.folder());
    record_files(
        &crate::candidate::read(&folder.join(RECORD_FILE)).ok()?,
        official,
    )
}

/// Whether the project at `bundle` holds every file of the version.
#[must_use]
pub fn held(bundle: &Path, official: &Official) -> bool {
    let folder = bundle.join(official.folder());
    recorded(bundle, official).is_some_and(|files| {
        files
            .iter()
            .all(|(name, _)| crate::candidate::read(&folder.join(name)).is_ok())
    })
}

/// What `product.lock` of the project at `bundle` keeps; `None` when the project has none, which
/// is a first use.
///
/// # Errors
/// The file is there, and cannot be read or is not a lock.
pub fn lock(bundle: &Path) -> Result<Option<Value>, Diagnostic> {
    let path = bundle.join(LOCK_FILE);
    match crate::candidate::read(&path) {
        Ok(bytes) => serde_json::from_slice::<Value>(&bytes)
            .ok()
            .filter(is_lock)
            .map(Some)
            .ok_or_else(|| lock_invalid(&path)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(lock_invalid(&path)),
    }
}

/// `manifests` maps a name to a digest, and `files`, which an earlier form lacks, a version to the
/// digests of its files.
fn is_lock(lock: &Value) -> bool {
    let digests = |value: &Value| {
        value
            .as_object()
            .is_some_and(|map| map.values().all(Value::is_string))
    };
    digests(&lock["manifests"])
        && lock.get("files").is_none_or(|files| {
            files
                .as_object()
                .is_some_and(|map| map.values().all(digests))
        })
}

fn lock_invalid(path: &Path) -> Diagnostic {
    diagnostic(
        LOCK_INVALID,
        "pipeline",
        "/source/manifest",
        dynamic_message(
            format!(
                "{} is there but cannot be read as a lock file: restore it from version control.",
                path.display()
            ),
            "product.lock is there but cannot be read as a lock file: restore it from version control.",
        ),
    )
}

/// The SHA-256 `lock` keeps of each file of the version, by name; `None` for a lock of an earlier
/// form, which keeps the manifest alone.
fn kept_files<'a>(
    lock: &'a Value,
    official: &Official,
) -> Option<&'a serde_json::Map<String, Value>> {
    lock["files"][official.key().as_str()].as_object()
}

/// Whether `lock` keeps another digest than `digest` for the file `name` of the version, or keeps
/// the files of the version and not this one.
fn differs(lock: &Value, official: &Official, name: &str, digest: &str) -> bool {
    let other = |kept: &Value| kept.as_str() != Some(digest);
    let manifest = &lock["manifests"][official.key().as_str()];
    name == "manifest.yaml" && !manifest.is_null() && other(manifest)
        || kept_files(lock, official).is_some_and(|files| files.get(name).is_none_or(other))
}

/// Whether `product.lock` keeps another digest than `digest` for the file `name` of the version,
/// or keeps the files of the version and not this one.
///
/// # Errors
/// `product.lock` is there and cannot be read.
pub fn differs_from_lock(
    bundle: &Path,
    official: &Official,
    name: &str,
    digest: &str,
) -> Result<bool, Diagnostic> {
    Ok(lock(bundle)?.is_some_and(|lock| differs(&lock, official, name, digest)))
}

/// The SHA-256 `product.lock` keeps of the manifest of the version.
#[must_use]
pub fn locked(bundle: &Path, official: &Official) -> Option<String> {
    lock(bundle).ok()??["manifests"][official.key().as_str()]
        .as_str()
        .map(str::to_owned)
}

/// That the files of a version the project holds are the published ones: the digests of the
/// record beside them, and the ones `product.lock` keeps.
///
/// # Errors
/// A file was changed, or `product.lock` cannot be read; the message says what to do.
pub fn verify(bundle: &Path, official: &Official) -> Result<(), Diagnostic> {
    let Some(files) = recorded(bundle, official) else {
        return Err(missing(official));
    };
    let kept = lock(bundle)?.unwrap_or_default();
    let folder = official.folder();
    for (name, digest) in &files {
        let path = format!("{folder}/{name}");
        let bytes = crate::candidate::read(&bundle.join(&path)).map_err(|_| missing(official))?;
        let found = crate::digest::sha256_hex(&bytes);
        if found != *digest || differs(&kept, official, name, &found) {
            return Err(edited(official, &path));
        }
    }
    // A record that no longer lists a file the lock keeps was changed too.
    let listed = |name: &String| files.iter().any(|(known, _)| known == name);
    if kept_files(&kept, official).is_some_and(|kept| !kept.keys().all(listed)) {
        return Err(edited(official, &format!("{folder}/{RECORD_FILE}")));
    }
    Ok(())
}

/// The files of the version, brought when the project does not hold them, then verified.
///
/// # Errors
/// They cannot be had, or one was changed.
pub fn ensure(bundle: &Path, official: &Official) -> Result<(), Diagnostic> {
    // A lock that cannot be read stops before anything is downloaded.
    lock(bundle)?;
    if !held(bundle, official) {
        match REGISTRY.get() {
            Some(registry) => (registry.bring)(bundle, official)?,
            None => return Err(missing(official)),
        }
    }
    verify(bundle, official)
}

/// The refusal of `file`, which is not the published file of the version.
#[must_use]
pub fn edited(official: &Official, file: &str) -> Diagnostic {
    let (id, key, folder) = (&official.id, official.key(), official.folder());
    diagnostic(
        EDITED,
        "pipeline",
        "/source/manifest",
        dynamic_message(
            format!(
                "{file} is not the published file of {key}: its SHA-256 differs. To keep your change, run `{CLI} create manifest my-{id} --from {key}` and write `manifest: my-{id}` in the Pipeline; to undo it, delete {folder}/."
            ),
            "A file of a published manifest was changed. Make a manifest of your own with `create manifest NAME --from`, or delete its folder.",
        ),
    )
}

/// The refusal of a version the project does not hold, where nothing downloads it.
#[must_use]
pub fn missing(official: &Official) -> Diagnostic {
    let (manifest, key) = (official.manifest(), official.key());
    diagnostic(
        MISSING,
        "pipeline",
        "/source/manifest",
        dynamic_message(
            format!(
                "{manifest} of {key} is not in the project, and this command does not download: run `{CLI} validate` in the project once with a network."
            ),
            "A published manifest of the Pipeline is not in the project. Run `validate` in the project once with a network.",
        ),
    )
}

/// The refusal of `official:<id>` with no version, naming the newest one when it can be told.
#[must_use]
pub fn unversioned(id: &str) -> Diagnostic {
    let newest = REGISTRY.get().and_then(|registry| (registry.newest)(id));
    let message = match &newest {
        Some(version) => {
            format!("{PREFIX}{id} needs a version: write `manifest: {PREFIX}{id}@{version}`.")
        }
        None => format!(
            "{PREFIX}{id} needs a version: add @ and a version, for example {PREFIX}{id}@0.1.0."
        ),
    };
    diagnostic(
        UNVERSIONED,
        "pipeline",
        "/source/manifest",
        dynamic_message(
            message,
            "A published source needs a version: add @ and a version, for example @0.1.0.",
        ),
    )
}

#[cfg(test)]
#[path = "../tests/unit/official/tests.rs"]
mod tests;
