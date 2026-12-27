//! The files of a project that a publication takes: the documents under `manifests/` and
//! `pipelines/`, the files they name (SQL, prompts, templates, label files, descriptors),
//! `settings.yaml`, and with a published source every file of its version and `product.lock`.
//!
//! Secrets, state and data stay where they are. A file that looks like a key, or a link that
//! leaves the project, stops the publication by name: leaving it out in silence would publish a
//! project that is not the one on disk.
use std::path::{Path, PathBuf};

use clyote_core::config_versions::{
    Files, MAX_FILE_BYTES, MAX_FILES, MAX_TOTAL_BYTES, is_version_path,
};
use clyote_core::official::LOCK_FILE;
use clyote_core::settings::FILE as SETTINGS_FILE;
use clyote_runtime::pipeline_arg::{MANIFESTS, PIPELINES};

/// The extensions of the files a document can name.
const TAKEN: [&str; 9] = [
    "yaml", "yml", "json", "sql", "md", "txt", "j2", "pb", "proto",
];
/// The deepest folder a publication reads.
const MAX_DEPTH: usize = 16;
/// The folder of the published versions a project holds. Every file there is taken, whatever its
/// extension: the record of the version lists it.
pub(super) const PUBLISHED: &str = "manifests/official/";
/// The folders where a local destination keeps rows and state.
const STATE_FOLDERS: [&str; 3] = [
    "control",
    "data",
    clyote_core::commit::hidden_area::HIDDEN_AREA,
];

const HIDDEN: &str = "hidden";
const STATE: &str = "data or state";
const RECORDING: &str = "a recording of responses";
const NOT_CONFIG: &str = "not a config file";

/// What a publication takes, and what it leaves.
#[derive(Debug, Default)]
pub(super) struct Collected {
    pub files: Files,
    /// Each path left out, with why. A folder ends in `/`.
    pub left_out: Vec<(String, &'static str)>,
    total: usize,
}

struct Project {
    /// With every link resolved.
    root: PathBuf,
}

/// The files of the project at `folder`.
///
/// # Errors
/// What stops the publication, naming the file: nothing is published.
pub(super) fn collect(folder: &Path) -> Result<Collected, String> {
    let project = Project {
        root: folder
            .canonicalize()
            .map_err(|_| format!("{} is not a folder.", folder.display()))?,
    };
    let mut found = Collected::default();
    let mut bundle = false;
    for name in [MANIFESTS, PIPELINES] {
        let path = project.root.join(name);
        let Ok(metadata) = path.symlink_metadata() else {
            continue;
        };
        if metadata.is_symlink() {
            project.inside(&path, name)?;
        }
        if path.is_dir() {
            bundle = true;
            project.walk(&path, name, 0, &mut found)?;
        }
    }
    if !bundle {
        return Err(format!(
            "{} holds no {PIPELINES}/ and no {MANIFESTS}/: give the folder of a project with \
             --dir.",
            folder.display()
        ));
    }
    let settings = project.root.join(SETTINGS_FILE);
    // Only a file that is not there is left out: a version without the one on disk would run with
    // other defaults than the project.
    match settings.symlink_metadata() {
        Ok(metadata) => {
            if metadata.is_symlink() {
                project.inside(&settings, SETTINGS_FILE)?;
            }
            if !settings.is_file() {
                return Err(format!("{SETTINGS_FILE} is not a file."));
            }
            found.take(&settings, SETTINGS_FILE)?;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return Err(format!("{SETTINGS_FILE} could not be read.")),
    }
    // Only beside published manifests, which it pins: a project with none publishes what an
    // earlier release reads.
    let lock = project.root.join(LOCK_FILE);
    if found.files.keys().any(|path| path.starts_with(PUBLISHED)) {
        match lock.symlink_metadata() {
            Ok(metadata) => {
                if metadata.is_symlink() {
                    project.inside(&lock, LOCK_FILE)?;
                }
                clyote_core::official::lock(&project.root)
                    .map_err(|refused| refused.message.to_owned())?;
                found.take(&lock, LOCK_FILE)?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return Err(format!("{LOCK_FILE} cannot be read.")),
        }
    }
    Ok(found)
}

impl Project {
    /// Refuses a link that leads out of the project, or into what is never published.
    fn inside(&self, link: &Path, name: &str) -> Result<(), String> {
        let target = link
            .canonicalize()
            .map_err(|_| format!("{name} is a link to nothing."))?;
        let Ok(below) = target.strip_prefix(&self.root) else {
            return Err(format!("{name} is a link that leaves the project."));
        };
        let kept_out = below.components().any(|part| {
            let part = part.as_os_str().to_string_lossy();
            part.starts_with('.') || STATE_FOLDERS.contains(&part.as_ref())
        });
        if kept_out {
            return Err(format!(
                "{name} is a link to a hidden file or to data or state, which is never published."
            ));
        }
        Ok(())
    }

    fn walk(
        &self,
        folder: &Path,
        relative: &str,
        depth: usize,
        found: &mut Collected,
    ) -> Result<(), String> {
        if depth > MAX_DEPTH {
            return Err(format!("{relative} is more than {MAX_DEPTH} folders deep."));
        }
        let unreadable = || format!("{relative} could not be read.");
        let mut entries = std::fs::read_dir(folder)
            .map_err(|_| unreadable())?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| unreadable())?;
        entries.sort_by_key(std::fs::DirEntry::file_name);
        for entry in entries {
            let file_name = entry.file_name();
            let Some(name) = file_name.to_str() else {
                return Err(format!("a name under {relative} is not UTF-8."));
            };
            let path = entry.path();
            let relative = format!("{relative}/{name}");
            if name.starts_with('.') {
                found.left_out.push((relative, HIDDEN));
                continue;
            }
            if entry.file_type().map_err(|_| unreadable())?.is_symlink() {
                self.inside(&path, &relative)?;
            }
            if path.is_dir() {
                match kept_out(&path, name) {
                    Some(why) => found.left_out.push((format!("{relative}/"), why)),
                    None => self.walk(&path, &relative, depth + 1, found)?,
                }
            } else {
                found.take(&path, &relative)?;
            }
        }
        Ok(())
    }
}

/// Why the folder at `path` is not read: it holds rows, state or recorded responses.
fn kept_out(path: &Path, name: &str) -> Option<&'static str> {
    // A pipeline may be called `data`: its folder holds its document.
    if STATE_FOLDERS.contains(&name) && !path.join("pipeline.yaml").is_file() {
        return Some(STATE);
    }
    // The store of a local destination, and a folder `--record` wrote.
    if path.join("generation").is_file() && path.join("objects").is_dir() {
        return Some(STATE);
    }
    (path.join("index.json").is_file() && path.join("0001.request.json").is_file())
        .then_some(RECORDING)
}

impl Collected {
    fn take(&mut self, path: &Path, relative: &str) -> Result<(), String> {
        let unreadable = || format!("{relative} could not be read.");
        let taken = relative.starts_with(PUBLISHED)
            || relative == LOCK_FILE
            || path
                .extension()
                .and_then(|extension| extension.to_str())
                .is_some_and(|extension| TAKEN.contains(&extension));
        let metadata = std::fs::metadata(path).map_err(|_| unreadable())?;
        if !metadata.is_file() {
            self.left_out.push((relative.to_owned(), NOT_CONFIG));
            return Ok(());
        }
        let bytes = read_at_most(path, MAX_FILE_BYTES + 1).map_err(|_| unreadable())?;
        if looks_like_a_key(relative, &bytes) {
            return Err(format!(
                "{relative} looks like a key: move it out of the project, and give it as a \
                 secret, such as env:VARIABLE."
            ));
        }
        if !taken {
            self.left_out.push((relative.to_owned(), NOT_CONFIG));
            return Ok(());
        }
        if bytes.len() > MAX_FILE_BYTES {
            return Err(format!(
                "{relative} is larger than {} MiB.",
                MAX_FILE_BYTES >> 20
            ));
        }
        if !is_version_path(relative) {
            return Err(format!(
                "{relative} is not a path a version can hold: use a shorter name without `\\` \
                 or `:`."
            ));
        }
        self.total += bytes.len();
        if self.total > MAX_TOTAL_BYTES || self.files.len() >= MAX_FILES {
            return Err(format!(
                "the project is larger than {} MiB or {MAX_FILES} files.",
                MAX_TOTAL_BYTES >> 20
            ));
        }
        self.files.insert(relative.to_owned(), bytes);
        Ok(())
    }
}

fn read_at_most(path: &Path, limit: usize) -> std::io::Result<Vec<u8>> {
    use std::io::Read;
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(limit as u64)
        .read_to_end(&mut bytes)?;
    Ok(bytes)
}

/// Whether a file is a private key or a credential file, by its name or what it holds.
fn looks_like_a_key(path: &str, bytes: &[u8]) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path);
    let by_name = matches!(name, "id_rsa" | "id_ecdsa" | "id_ed25519")
        || [".key", ".p12", ".pfx", ".jks"]
            .iter()
            .any(|extension| name.to_ascii_lowercase().ends_with(extension));
    let text = String::from_utf8_lossy(bytes);
    by_name
        || text.contains("PRIVATE KEY-----")
        || text.contains("\"private_key\"")
        || (text.contains("\"client_secret\"") && text.contains("\"refresh_token\""))
        || text.lines().any(|line| {
            line.trim_start()
                .strip_prefix("aws_secret_access_key")
                .is_some_and(|rest| rest.trim_start().starts_with('='))
        })
        || text.contains(";AccountKey=")
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/publish_files.rs"]
mod tests;
