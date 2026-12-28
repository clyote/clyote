//! The published sources a command brings by itself: a version a Pipeline names and the project
//! does not hold is downloaded, checked against the SHA-256 of the index, written to
//! `manifests/official/<id>/<version>/`, and `product.lock` keeps the digest of each of its
//! files.
//!
//! What is trusted: the repository of published manifests as GitHub (or the mirror) serves it over
//! HTTPS, when a version is first taken; `product.lock` from then on. The index is not signed.
//!
//! Nothing downloads in `clyote serve`, under a config location, or with
//! `CLYOTE_SOURCES_DOWNLOAD=off`: the files are published with the config.
use super::assets;
use super::source_index::Published;
use clyote_core::digest::BodyDigest;
use clyote_core::official::{self, Official, Registry};
use clyote_core::product::env;
use clyote_core::{Diagnostic, diagnostic};
use clyote_runtime::config_location;
use serde_json::{Map, Value, json};
use std::path::Path;
use std::sync::{Mutex, PoisonError};
use std::time::SystemTime;

/// Holds the project at `bundle` while `product.lock` or a version folder is changed, so that two
/// commands do not write over each other. The lock ends when the value is dropped, or with the
/// process. A folder that cannot be opened is not held.
pub(crate) fn lock_project(bundle: &Path) -> Option<std::fs::File> {
    let folder = if bundle.as_os_str().is_empty() {
        Path::new(".")
    } else {
        bundle
    };
    let held = std::fs::File::open(folder).ok()?;
    held.lock().ok()?;
    Some(held)
}

/// A `product.lock` of this binary that keeps no manifest yet.
pub(crate) fn new_lock() -> Value {
    let mut digest = BodyDigest::new();
    for (name, bytes) in assets::SCHEMAS {
        digest.update(name.as_bytes());
        digest.update(b"\0");
        digest.update(bytes);
    }
    json!({"api_version": clyote_core::product::document::API_VERSION, "clyote_version": env!("CARGO_PKG_VERSION"), "schemas_sha256": digest.finalize_hex(), "manifests": {}})
}

/// Keeps the SHA-256 of every file of the version in `lock`: the manifest under `manifests`, where
/// every release reads it, and each file under `files`.
pub(crate) fn pin(lock: &mut Value, official: &Official, files: &[(String, String)]) {
    let key = official.key();
    if let Some((_, digest)) = files.iter().find(|(name, _)| name == "manifest.yaml") {
        lock["manifests"][&key] = json!(digest);
    }
    if !lock["files"].is_object() {
        lock["files"] = Value::Object(Map::new());
    }
    lock["files"][&key] = Value::Object(
        files
            .iter()
            .map(|(name, digest)| (name.clone(), json!(digest)))
            .collect(),
    );
}

/// The names and digests of the files of the version the project at `bundle` holds.
pub(crate) fn held_files(bundle: &Path, official: &Official) -> Option<Vec<(String, String)>> {
    let record = bundle.join(official.folder()).join(official::RECORD_FILE);
    official::record_files(&std::fs::read(record).ok()?, official)
}

/// `lock` with the files of a published source pinned: those of the download, else those the
/// project holds. The lock of a Pipeline with no published source is left as it is.
pub(crate) fn lock_with_pins(
    lock: Vec<u8>,
    bundle: &Path,
    official: Option<&Official>,
    published: Option<&Published>,
) -> Vec<u8> {
    let Some(official) = official else {
        return lock;
    };
    let files = published.map_or_else(
        || held_files(bundle, official),
        |published| Some(digests(published)),
    );
    match (serde_json::from_slice::<Value>(&lock), files) {
        (Ok(mut read), Some(files)) => {
            pin(&mut read, official, &files);
            text_of(&read).into_bytes()
        }
        _ => lock,
    }
}

/// The names and digests of the files of a download.
fn digests(published: &Published) -> Vec<(String, String)> {
    published
        .files
        .iter()
        .map(|file| (file.name.clone(), file.sha256.clone()))
        .collect()
}

/// A `product.lock` as it is written.
fn text_of(lock: &Value) -> String {
    format!(
        "{}\n",
        serde_json::to_string_pretty(lock).expect("a lock serializes")
    )
}

/// Adds the line `product.lock` lacks for a version the project at `bundle` holds and that was
/// just verified, as a download does: a lock left out of a commit, or a command that stopped
/// between the files and the lock. The answer says what was done. A published config is left as
/// it was published, and with downloads off the line is only named.
pub(crate) fn pin_held(bundle: &Path, official: &Official) -> Option<String> {
    if official::never_downloads() || published_config(bundle) {
        return None;
    }
    let _project = lock_project(bundle);
    let held = official::lock(bundle).ok()?;
    let key = official.key();
    if held
        .as_ref()
        .is_some_and(|lock| lock["files"][key.as_str()].is_object())
    {
        return None;
    }
    let file = official::LOCK_FILE;
    if switched_off() {
        return Some(format!(
            "{file} keeps no line for {key}, and nothing is written with {}=off.",
            env::SOURCES_DOWNLOAD
        ));
    }
    let files = held_files(bundle, official)?;
    let mut lock = held.unwrap_or_else(new_lock);
    pin(&mut lock, official, &files);
    let beside = bundle.join(format!(".{file}.{}", std::process::id()));
    let written = std::fs::write(&beside, text_of(&lock))
        .and_then(|()| std::fs::rename(&beside, bundle.join(file)));
    Some(if written.is_ok() {
        format!("{file} had no line for {key}: added it. Commit the file.")
    } else {
        let _ = std::fs::remove_file(&beside);
        format!("{file} keeps no line for {key} and could not be written.")
    })
}

/// Gives the loader the way to the registry. Every surface calls it once, before it loads a
/// Pipeline.
pub(crate) fn install() {
    official::install(Registry { bring, newest });
}

/// One download a command needed before it could load, for the telemetry of a command that keeps
/// its own.
#[cfg_attr(not(feature = "http"), allow(dead_code))]
pub(crate) struct Pull {
    pub(crate) started: SystemTime,
    /// The diagnostic code of a download that failed.
    pub(crate) failed: Option<&'static str>,
}

static PULLS: Mutex<Vec<Pull>> = Mutex::new(Vec::new());

pub(crate) fn take_pulls() -> Vec<Pull> {
    std::mem::take(&mut PULLS.lock().unwrap_or_else(PoisonError::into_inner))
}

pub(crate) fn switched_off() -> bool {
    official::never_downloads()
        || std::env::var_os(env::SOURCES_DOWNLOAD).is_some_and(|value| value == "off")
}

/// Whether the files of the project at `bundle` came from a config location: they are what was
/// published, and nothing is added to them.
fn published_config(bundle: &Path) -> bool {
    let canonical = |path: &Path| path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    let bundle = canonical(bundle);
    let inherited = std::env::var_os(env::CONFIG_SNAPSHOT).map(std::path::PathBuf::from);
    [config_location::loaded_root(), inherited]
        .into_iter()
        .flatten()
        .any(|root| !root.as_os_str().is_empty() && bundle.starts_with(canonical(&root)))
}

/// The newest version of `id` this program supports, when the registry can tell.
fn newest(id: &str) -> Option<String> {
    // A project read from a config location asks no registry either.
    let published = config_location::loaded_root().is_some()
        || std::env::var_os(env::CONFIG_SNAPSHOT).is_some_and(|value| !value.is_empty());
    if switched_off() || published {
        return None;
    }
    super::source::newest_published(id)
}

/// `folder` of the project at `bundle`, as a person in the current folder reads it.
fn shown(bundle: &Path, folder: &str) -> String {
    let here = std::env::current_dir().unwrap_or_default();
    let relative = bundle.strip_prefix(&here).unwrap_or(bundle);
    if relative.as_os_str().is_empty() {
        folder.to_owned()
    } else {
        relative.join(folder).display().to_string()
    }
}

fn bring(bundle: &Path, official: &Official) -> Result<(), Diagnostic> {
    if switched_off() || published_config(bundle) {
        return Err(official::missing(official));
    }
    // One download for each version: a command that loads twice asks the registry once.
    static FAILED: Mutex<Vec<(std::path::PathBuf, Official, Diagnostic)>> = Mutex::new(Vec::new());
    let mut failed = FAILED.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some((_, _, refusal)) = failed
        .iter()
        .find(|(folder, known, _)| folder == bundle && known == official)
    {
        return Err(refusal.clone());
    }
    match download::bring(bundle, official) {
        Ok(()) => {
            let mut folder = shown(bundle, &official.folder());
            if clyote_runtime::view::for_people() {
                folder = clyote_core::home::shown(Path::new(&folder));
            }
            let notice = format!("Downloaded {} into {folder}/.", official.key());
            clyote_runtime::log::emit(&serde_json::json!({
                "severity": "INFO",
                "event": clyote_core::product::event::SOURCE_DOWNLOADED,
                "message": format!("[INFO] {notice}"),
                "notice": notice,
                "source_id": official.id,
                "source_version": official.version,
            }));
            Ok(())
        }
        Err(refusal) => {
            failed.push((bundle.to_path_buf(), official.clone(), refusal.clone()));
            Err(refusal)
        }
    }
}

/// The version of `official` brought into `bundle`, a copy that is looked at and thrown away:
/// nothing is said of it.
pub(crate) fn bring_into_copy(bundle: &Path, official: &Official) -> Result<(), Diagnostic> {
    if switched_off() {
        return Err(official::missing(official));
    }
    download::bring(bundle, official)
}

/// The refusal of a download that failed: the file that is missing, and why.
fn refusal(official: &Official, code: &'static str, why: &str) -> Diagnostic {
    let (manifest, key) = (official.manifest(), official.key());
    let message = if code == "CLY-SOURCE-PULL-OFFLINE" {
        format!(
            "{manifest} of {key} is not in the project and the registry of manifests could not be reached. Run this once with a network to bring it, or set {} to a mirror.",
            env::SOURCES_URL
        )
    } else {
        format!("{manifest} of {key} is not in the project. {why}")
    };
    diagnostic(
        code,
        "pipeline",
        "/source/manifest",
        clyote_core::dynamic_message(
            message,
            "A published manifest of the Pipeline is not in the project and could not be downloaded.",
        ),
    )
}

#[cfg(not(feature = "http"))]
mod download {
    use super::{Official, Path};
    use clyote_core::Diagnostic;

    pub(super) fn bring(_bundle: &Path, official: &Official) -> Result<(), Diagnostic> {
        Err(super::refusal(
            official,
            clyote_runtime::exit::COMMAND_NOT_COMPILED,
            "Reading the registry of manifests is not compiled into this build; rebuild with `--features http`.",
        ))
    }
}

#[cfg(feature = "http")]
mod download {
    use super::{
        Official, PULLS, Path, Published, Pull, SystemTime, digests, lock_project, new_lock, pin,
        refusal, text_of,
    };
    use crate::commands::source_index::{RECORD_FILE, Refusal, Version};
    use crate::commands::{source, source_pull};
    use clyote_core::Diagnostic;
    use clyote_core::official::{self, LOCK_FILE};
    use clyote_runtime::telemetry::record_start_failure;
    use std::sync::PoisonError;

    /// The download under the span `clyote.source.pull`: a failure ends it with the code, counts
    /// a start failure and writes `clyote_source_pull_failed`.
    pub(super) fn bring(bundle: &Path, official: &Official) -> Result<(), Diagnostic> {
        let started = SystemTime::now();
        let operation = source::pull_span();
        let request = source_pull::Request {
            id: official.id.clone(),
            version: Version::parse(&official.version),
            plan: false,
            name: None,
        };
        let done = fetch(bundle, official, &request);
        let failed = match &done {
            Ok(()) => None,
            Err(Failure::Project(diagnostic)) => Some(diagnostic.code),
            Err(Failure::Refused(refusal)) => Some(refusal.code),
        };
        match &done {
            Ok(()) => operation.finish("succeeded"),
            Err(_) => operation.finish_with("failed", &[("code", failed.unwrap_or_default())]),
        }
        PULLS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Pull { started, failed });
        done.map_err(|failure| match failure {
            Failure::Project(diagnostic) => diagnostic,
            Failure::Refused(refused) => {
                clyote_runtime::log::emit(&source_pull::failure_event(Some(&request), &refused));
                record_start_failure(refused.class());
                refusal(official, refused.code, &refused.message)
            }
        })
    }

    enum Failure {
        /// The project says no: another file under the name of a published one, or a
        /// `product.lock` that cannot be read.
        Project(Diagnostic),
        Refused(Refusal),
    }

    impl From<Refusal> for Failure {
        fn from(refusal: Refusal) -> Self {
            Self::Refused(refusal)
        }
    }

    fn fetch(
        bundle: &Path,
        official: &Official,
        request: &source_pull::Request,
    ) -> Result<(), Failure> {
        let parts = [
            "manifests",
            official::FOLDER,
            &official.id,
            &official.version,
        ];
        source_pull::check_target(bundle, &parts)?;
        let published = source_pull::with_registry(|base, fetch| {
            source_pull::version(request, base, Version::running(), fetch)
        })?;
        // From here to the lock file, one command at a time.
        let _project = lock_project(bundle);
        let mut differs = false;
        for file in &published.files {
            differs |= official::differs_from_lock(bundle, official, &file.name, &file.sha256)
                .map_err(Failure::Project)?;
        }
        if differs {
            return Err(Refusal::new(
                "CLY-SOURCE-PULL-HASH-MISMATCH",
                format!(
                    "The registry gives another SHA-256 for {} than the one {LOCK_FILE} keeps, and a published version never changes. Nothing was written. Use a mirror that has not changed it.",
                    official.key()
                ),
            )
            .into());
        }
        write(bundle, official, &published)?;
        keep(bundle, official, &published)?;
        Ok(())
    }

    /// The files of `published` the project does not hold, the manifest last, with the record. A
    /// version the project has no folder of is put in place whole.
    fn write(bundle: &Path, official: &Official, published: &Published) -> Result<(), Failure> {
        let folder = official.folder();
        let mut wanted: Vec<(&str, &[u8])> = Vec::new();
        for file in published.files.iter().rev() {
            let path = format!("{folder}/{}", file.name);
            match std::fs::read(bundle.join(&path)) {
                Ok(held) if held == file.bytes => {}
                Ok(_) => return Err(Failure::Project(official::edited(official, &path))),
                Err(_) => wanted.push((&file.name, &file.bytes)),
            }
        }
        wanted.insert(0, (RECORD_FILE, &published.record));
        source_pull::install_version(&bundle.join(&folder), &wanted)?;
        Ok(())
    }

    /// Adds the digests to `product.lock`, which is made when the project has none.
    fn keep(bundle: &Path, official: &Official, published: &Published) -> Result<(), Failure> {
        let mut lock = official::lock(bundle)
            .map_err(Failure::Project)?
            .unwrap_or_else(new_lock);
        pin(&mut lock, official, &digests(published));
        source_pull::install(bundle, &[(LOCK_FILE, text_of(&lock).as_bytes())])?;
        Ok(())
    }
}
