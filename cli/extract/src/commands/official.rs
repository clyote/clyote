//! The published sources a command brings by itself: a version a Pipeline names and the project
//! does not hold is downloaded, checked against the SHA-256 of the index, written to
//! `manifests/official/<id>/<version>/`, and `product.lock` keeps the digest of its manifest.
//!
//! Nothing downloads in `clyote serve`, under a config location, or with
//! `CLYOTE_SOURCES_DOWNLOAD=off`: the files are published with the config.
use clyote_core::official::{self, Official, Registry};
use clyote_core::product::env;
use clyote_core::{Diagnostic, diagnostic};
use clyote_runtime::config_location;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::SystemTime;

static SERVING: AtomicBool = AtomicBool::new(false);

/// Gives the loader the way to the registry. Every surface calls it once, before it loads a
/// Pipeline.
pub(crate) fn install() {
    official::install(Registry { bring, newest });
}

/// The process is a service: it downloads nothing, for itself or for a child it starts.
pub(crate) fn never_download() {
    SERVING.store(true, Ordering::Relaxed);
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

fn switched_off() -> bool {
    SERVING.load(Ordering::Relaxed)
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
    if switched_off() {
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
            let folder = shown(bundle, &official.folder());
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
    use super::{Official, PULLS, Path, Pull, SystemTime, refusal};
    use crate::commands::source_index::{Published, RECORD_FILE, Refusal, Version};
    use crate::commands::source_pull;
    use clyote_core::official::{self, LOCK_FILE};
    use clyote_core::{Diagnostic, digest::sha256_hex};
    use clyote_runtime::telemetry::{Operation, record_start_failure};
    use serde_json::{Value, json};
    use std::sync::PoisonError;

    /// The download under the span `clyote.source.pull`: a failure ends it with the code, counts
    /// a start failure and writes `clyote_source_pull_failed`.
    pub(super) fn bring(bundle: &Path, official: &Official) -> Result<(), Diagnostic> {
        let started = SystemTime::now();
        let operation = Operation::start(clyote_core::product::telemetry::SOURCE_PULL, &[]);
        let request = source_pull::Request {
            id: official.id.clone(),
            version: Version::parse(&official.version),
            plan: false,
            name: None,
        };
        let done = fetch(bundle, official, &request);
        let failed = match &done {
            Ok(()) => None,
            Err(Failure::Edited(diagnostic)) => Some(diagnostic.code),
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
            Failure::Edited(diagnostic) => diagnostic,
            Failure::Refused(refused) => {
                clyote_runtime::log::emit(&source_pull::failure_event(Some(&request), &refused));
                record_start_failure(refused.class());
                refusal(official, refused.code, &refused.message)
            }
        })
    }

    enum Failure {
        /// The project holds another file under the name of a published one.
        Edited(Diagnostic),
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
        let digest = sha256_hex(published.manifest());
        if official::locked(bundle, official).is_some_and(|kept| kept != digest) {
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
        keep(bundle, official, &digest)?;
        Ok(())
    }

    /// The files of `published` the project does not hold, the manifest last, with the record.
    fn write(bundle: &Path, official: &Official, published: &Published) -> Result<(), Failure> {
        let folder = official.folder();
        let mut wanted: Vec<(&str, &[u8])> = Vec::new();
        for file in published.files.iter().rev() {
            let path = format!("{folder}/{}", file.name);
            match std::fs::read(bundle.join(&path)) {
                Ok(held) if held == file.bytes => {}
                Ok(_) => return Err(Failure::Edited(official::edited(official, &path))),
                Err(_) => wanted.push((&file.name, &file.bytes)),
            }
        }
        wanted.insert(0, (RECORD_FILE, &published.record));
        source_pull::install(&bundle.join(&folder), &wanted)?;
        Ok(())
    }

    /// Adds the digest to `product.lock`, when the project has one.
    fn keep(bundle: &Path, official: &Official, digest: &str) -> Result<(), Refusal> {
        let path = bundle.join(LOCK_FILE);
        let Ok(bytes) = std::fs::read(&path) else {
            return Ok(());
        };
        let Ok(mut lock) = serde_json::from_slice::<Value>(&bytes) else {
            return Ok(());
        };
        if !lock["manifests"].is_object() {
            return Ok(());
        }
        lock["manifests"][official.key()] = json!(digest);
        let text = format!(
            "{}\n",
            serde_json::to_string_pretty(&lock).expect("a lock serializes")
        );
        source_pull::install(bundle, &[(LOCK_FILE, text.as_bytes())])
    }
}
