//! The config location of a server: `--config-location` (else `CLYOTE_CONFIG_LOCATION`), where
//! the tools take the project from. The person who starts the server chooses it, and no argument
//! of a tool names it.
//!
//! Each call of a tool that reads reads the location once, so it sees the version that is current
//! then, and holds that copy until it answers: the guard judges it like the working directory, and
//! the command of the call is given it.
use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Mutex, PoisonError};

use clyote_runtime::config_location::{Reading, Refusal as LocationRefusal};
use clyote_runtime::pipeline_arg::{Places, config_root};

use crate::confine::Refusal;
use crate::guard::Policy;

/// The tools that read no project of the location: they need no pipeline, they write the files of
/// the working directory, or they name the location themselves.
const OF_THE_WORKDIR: [&str; 13] = [
    "explain",
    "help",
    "create_pipeline",
    "create_manifest",
    "create_stage",
    "detect_pagination",
    "infer_schema",
    "list_destinations",
    "show_destination",
    "enrich_taxonomy_propose",
    "enrich_taxonomy_approve",
    "list_config_versions",
    "publish_config",
];

thread_local! {
    /// The reading of the call this thread serves.
    static READING: RefCell<Option<Reading>> = const { RefCell::new(None) };
}

/// The temporary folder of that reading, for a server that is told to end while it serves.
static HELD: Mutex<Option<PathBuf>> = Mutex::new(None);

fn held(folder: Option<PathBuf>) {
    *HELD.lock().unwrap_or_else(PoisonError::into_inner) = folder;
}

/// The reading of one call, forgotten when this value goes.
pub(crate) struct Scope;

impl Drop for Scope {
    fn drop(&mut self) {
        READING.with(|reading| reading.borrow_mut().take());
        held(None);
    }
}

/// Reads the location for a call of `tool`, when the server has one and the tool reads it.
pub(crate) fn enter(policy: &Policy, tool: &str) -> Result<Option<Scope>, Refusal> {
    let Some(address) = &policy.location else {
        return Ok(None);
    };
    if OF_THE_WORKDIR.contains(&tool) {
        return Ok(None);
    }
    let reading = Reading::of(&address.location)
        .map_err(|refusal: LocationRefusal| Refusal::new(refusal.code, "", refusal.message))?;
    held(reading.temporary().map(Path::to_path_buf));
    READING.with(|slot| *slot.borrow_mut() = Some(reading));
    Ok(Some(Scope))
}

/// The location of the published version whose temporary copy holds `path`.
pub(crate) fn published_at(path: &Path) -> Option<String> {
    READING.with(|reading| {
        let reading = reading.borrow();
        let reading = reading.as_ref()?;
        path.starts_with(reading.temporary()?)
            .then(|| reading.stamp().map(|stamp| stamp.location.clone()))?
    })
}

/// The folder the call reads, when the server has a location.
pub(crate) fn root() -> Option<PathBuf> {
    READING.with(|reading| {
        reading
            .borrow()
            .as_ref()
            .map(|reading| reading.root().to_path_buf())
    })
}

/// Whether `path`, with its links followed, is in the folder the call reads.
pub(crate) fn holds(path: &Path) -> bool {
    root().is_some_and(|folder| path.starts_with(folder))
}

/// Where the call looks names up: the location, else the working directory `workdir` and the
/// configuration directory.
pub(crate) fn places(workdir: &Path) -> Places {
    root().map_or_else(
        || Places {
            project: workdir.to_path_buf(),
            config: config_root(),
        },
        |folder| Places {
            project: folder.clone(),
            config: folder,
        },
    )
}

/// Gives the command of the call what the server read.
pub(crate) fn pass_to(command: &mut Command) {
    READING.with(|reading| {
        if let Some(reading) = reading.borrow().as_ref() {
            reading.pass_to(command);
        }
    });
}

/// Removes the temporary copy of the call in progress: the server is ending.
pub(crate) fn discard() {
    let folder = HELD.lock().unwrap_or_else(PoisonError::into_inner).take();
    if let Some(folder) = folder {
        let _ = std::fs::remove_dir_all(folder);
    }
}
