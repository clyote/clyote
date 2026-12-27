//! Reject collisions, install the complete tree, and roll back a failed installation.
//! [`Stage`] is the scratch folder a manifest is drafted in.
use super::Files;
use serde_json::Value;
use std::{
    fs,
    path::{Component, Path, PathBuf},
};

pub(super) struct Stage(pub(super) PathBuf);
impl Stage {
    pub(super) fn new(target: &Path) -> Result<Self, String> {
        check_path(target, Path::new(""))?;
        let absolute = std::env::current_dir()
            .map_err(|_| "could not locate working directory")?
            .join(target);
        let parent = absolute
            .ancestors()
            .find(|path| path.is_dir())
            .ok_or("target has no directory ancestor")?;
        let path = parent.join(format!(".clyote-init-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&path).map_err(|_| "could not create validation directory")?;
        Ok(Self(path))
    }
}
impl Drop for Stage {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Refuse links and non-directory ancestors before any repository writes.
pub(super) fn check_path(root: &Path, relative: &Path) -> Result<(), String> {
    let mut path = root.to_path_buf();
    let parts: Vec<_> = relative.components().collect();
    for index in 0..=parts.len() {
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err("output paths must not contain symlinks".into());
            }
            Ok(metadata) if index < parts.len() && !metadata.is_dir() => {
                return Err("output parent is not a directory".into());
            }
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                return Err("output path could not be inspected".into());
            }
            _ => {}
        }
        if let Some(part) = parts.get(index) {
            path.push(part);
        }
    }
    Ok(())
}

/// Whether the folder holds anything but `.git`. Such a folder is somebody's project: it gets no
/// README.md and no .gitattributes of ours.
pub(super) fn has_files_of_its_own(root: &Path) -> bool {
    fs::read_dir(root).is_ok_and(|entries| {
        entries.filter_map(Result::ok).any(|entry| {
            let name = entry.file_name();
            // What a key typed at a question leaves before the project is written.
            let of_a_key = name == ".env"
                || (name == ".gitignore"
                    && fs::read(entry.path()).is_ok_and(|held| held.trim_ascii() == b".env"));
            name != ".git" && !of_a_key
        })
    })
}

/// `existing` with the lines of `wanted` it lacks added at its end: no byte of it is changed.
pub(super) fn with_lines(existing: &[u8], wanted: &[String]) -> Vec<u8> {
    let newline: &[u8] = if existing.windows(2).any(|pair| pair == b"\r\n") {
        b"\r\n"
    } else {
        b"\n"
    };
    let mut out = existing.to_vec();
    for line in wanted {
        let held = existing
            .split(|byte| *byte == b'\n')
            // Git reads a leading space as part of the pattern, and drops a trailing one.
            .any(|held| held.trim_ascii_end() == line.as_bytes());
        if held {
            continue;
        }
        if !out.is_empty() && !out.ends_with(b"\n") {
            out.extend_from_slice(newline);
        }
        out.extend_from_slice(line.as_bytes());
        out.extend_from_slice(newline);
    }
    out
}

/// Whether the DuckDB `path` starts at the home directory, as the adapter reads it: `~` alone or
/// before a separator. `~data` is a name in the folder, as any other.
pub(super) fn from_home(path: &str) -> bool {
    path.strip_prefix('~').is_some_and(|rest| {
        rest.is_empty() || rest.starts_with('/') || (cfg!(windows) && rest.starts_with('\\'))
    })
}

/// The `.gitignore` lines for the DuckDB database at `path` of the Pipeline `id` in the project
/// `root`, with its write-ahead log and spill folder; a relative path is beside the Pipeline. None
/// where the lines of every project cover it, or the file is outside the project.
pub(super) fn database_ignores(root: &Path, id: &str, path: &str) -> Vec<String> {
    let written = Path::new(path);
    let inside = if written.is_absolute() {
        std::path::absolute(root)
            .ok()
            .and_then(|root| written.strip_prefix(root).ok().map(Path::to_path_buf))
    } else {
        (!from_home(path)).then(|| Path::new("pipelines").join(id).join(written))
    };
    let mut parts: Vec<String> = Vec::new();
    for component in inside.iter().flat_map(|inside| inside.components()) {
        match component {
            Component::Normal(part) => parts.push(part.to_string_lossy().into_owned()),
            Component::ParentDir if parts.pop().is_none() => return Vec::new(),
            _ => {}
        }
    }
    let covered = match parts.as_slice() {
        [] => true,
        [first, _, rest @ ..] if first == "pipelines" => match rest {
            [file] => file.ends_with(".duckdb"),
            [folder, _, ..] => folder == "data",
            [] => false,
        },
        _ => false,
    };
    if covered {
        return Vec::new();
    }
    // A pattern of one part matches in every folder: the slash keeps it to the root.
    let mut pattern = if parts.len() == 1 { "/" } else { "" }.to_owned();
    for character in parts.join("/").chars() {
        if matches!(character, '\\' | '*' | '?' | '[' | ' ') {
            pattern.push('\\');
        }
        pattern.push(character);
    }
    ["", ".wal", ".tmp/"]
        .map(|end| format!("{pattern}{end}"))
        .to_vec()
}

/// The member of `product.lock` that names the release that wrote it.
pub(super) const RELEASE: &str = "clyote_version";

/// Whether the `product.lock` `existing` was written by a lower version for the same documents
/// as `lock`, the one of this binary. Its `schemas/` and its lock are then written again.
pub(super) fn from_an_earlier_release(existing: &Value, lock: &Value) -> bool {
    let release = |lock: &Value| -> Option<Vec<u64>> {
        let version = lock[RELEASE].as_str()?.split(['-', '+']).next()?;
        version.split('.').map(|part| part.parse().ok()).collect()
    };
    existing["api_version"] == lock["api_version"]
        && existing[RELEASE] != lock[RELEASE]
        && matches!((release(existing), release(lock)), (Some(old), Some(new)) if old <= new)
}

/// `ids` are the pipeline folders this run creates (the pipeline and, with `--kind transform`, its `clyote-transform` one).
/// With `upgraded`, the `schemas/` of a lower version are replaced.
pub(super) fn preflight(
    root: &Path,
    files: &Files,
    ids: &[&str],
    force: bool,
    upgraded: bool,
) -> Result<(), String> {
    for id in ids {
        let pipeline = PathBuf::from(format!("pipelines/{id}"));
        check_path(root, &pipeline)?;
        if root.join(&pipeline).exists() && !force {
            return Err(format!(
                "pipeline {id} already exists; choose another name, or add --force to write its files again, which loses the edits made to them"
            ));
        }
    }
    for (relative, bytes) in files {
        check_path(root, relative)?;
        let path = root.join(relative);
        if path.exists() {
            if !path.is_file() {
                return Err("output file is occupied by a directory".into());
            }
            let previous = fs::read(path).map_err(|_| "existing output could not be read")?;
            // `product.lock` and `.gitignore` are completed, never replaced.
            let completed = [Path::new("product.lock"), Path::new(".gitignore")];
            let generated = upgraded && relative.starts_with("schemas");
            if previous != *bytes
                && !completed.contains(&relative.as_path())
                && !generated
                && !force
            {
                return Err(format!(
                    "{} already exists with different content; add --force to write it again, which loses the edits made to it",
                    relative.display()
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn publish(root: &Path, files: &Files) -> Result<(), String> {
    let mut written: Vec<(PathBuf, Option<Vec<u8>>)> = Vec::new();
    let mut directories = Vec::new();
    let result = (|| {
        for (relative, bytes) in files {
            check_path(root, relative)?;
            let path = root.join(relative);
            let previous = if path.exists() {
                Some(fs::read(&path).map_err(|_| "could not read output before installation")?)
            } else {
                None
            };
            if previous.as_deref() == Some(bytes) {
                continue;
            }
            let mut missing: Vec<_> = path
                .parent()
                .unwrap()
                .ancestors()
                // The parent of a relative `NAME` is the empty path: the current directory.
                .take_while(|parent| !parent.as_os_str().is_empty() && !parent.exists())
                .map(Path::to_path_buf)
                .collect();
            missing.reverse();
            for directory in missing {
                fs::create_dir(&directory).map_err(|_| "could not create output directory")?;
                directories.push(directory);
            }
            // Replace by rename so an interrupted write cannot truncate the previous file.
            let temporary = path.with_file_name(format!(".clyote-write-{}", uuid::Uuid::new_v4()));
            if fs::write(&temporary, bytes)
                .and_then(|()| fs::rename(&temporary, &path))
                .is_err()
            {
                let _ = fs::remove_file(temporary);
                return Err("could not install output file".to_owned());
            }
            written.push((path, previous));
        }
        Ok(())
    })();
    if result.is_err() {
        for (path, previous) in written.into_iter().rev() {
            if let Some(bytes) = previous {
                let _ = fs::write(path, bytes);
            } else {
                let _ = fs::remove_file(path);
            }
        }
        for directory in directories.into_iter().rev() {
            let _ = fs::remove_dir(directory);
        }
    }
    result
}

/// [`publish`] for a project that takes a published version: the files under `version` are put in
/// place first and whole, as a command that downloads one by itself does, so that no project holds
/// part of a version. A failure of the rest takes a folder made here back.
pub(super) fn publish_with_version(
    root: &Path,
    files: &Files,
    version: Option<&Path>,
) -> Result<(), String> {
    #[cfg(feature = "http")]
    if let Some(version) = version {
        let mut whole: Vec<(&str, &[u8])> = Vec::new();
        let mut rest = Files::new();
        for (relative, bytes) in files {
            match relative.strip_prefix(version).ok().and_then(Path::to_str) {
                Some(name) => {
                    check_path(root, relative)?;
                    whole.push((name, bytes));
                }
                None => {
                    rest.insert(relative.clone(), bytes.clone());
                }
            }
        }
        // The manifest last, as a download writes it.
        whole.sort_by_key(|(name, _)| *name == "manifest.yaml");
        let folder = root.join(version);
        // The folder and those above it that are not there yet, the deepest first.
        let made: Vec<&Path> = folder
            .ancestors()
            .take_while(|path| {
                !path.as_os_str().is_empty() && matches!(path.try_exists(), Ok(false))
            })
            .collect();
        crate::commands::source_pull::install_version(&folder, &whole)
            .map_err(|refusal| refusal.message)?;
        return publish(root, &rest).inspect_err(|_| {
            if let Some((folder, above)) = made.split_first() {
                let _ = fs::remove_dir_all(folder);
                for parent in above {
                    let _ = fs::remove_dir(parent);
                }
            }
        });
    }
    #[cfg(not(feature = "http"))]
    let _ = version;
    publish(root, files)
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/pipeline/install/tests.rs"]
mod tests;
