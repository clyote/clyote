//! Reject collisions, install the complete tree, and roll back a failed installation.
//! [`Stage`] is the scratch folder a manifest is drafted in.
use super::Files;
use std::{
    fs,
    path::{Path, PathBuf},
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

/// Whether the folder holds anything `create pipeline` does not put there itself. Such a folder is
/// somebody's project: it gets no README.md and no .gitattributes of ours.
pub(super) fn has_files_of_its_own(root: &Path) -> bool {
    const OURS: [&str; 8] = [
        ".git",
        ".gitattributes",
        ".gitignore",
        "README.md",
        "manifests",
        "pipelines",
        "product.lock",
        "schemas",
    ];
    let Ok(entries) = fs::read_dir(root) else {
        return false;
    };
    entries.filter_map(Result::ok).any(|entry| {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        !OURS.contains(&name.as_ref()) && !name.starts_with(clyote_core::product::PROJECT_DIRECTORY)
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
            .any(|held| held.trim_ascii() == line.as_bytes());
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

/// `ids` are the pipeline folders this run creates (the pipeline and, with `--kind transform`, its `clyote-transform` one).
pub(super) fn preflight(
    root: &Path,
    files: &Files,
    ids: &[&str],
    force: bool,
) -> Result<(), String> {
    for id in ids {
        let pipeline = PathBuf::from(format!("pipelines/{id}"));
        check_path(root, &pipeline)?;
        if root.join(&pipeline).exists() && !force {
            return Err(format!(
                "pipeline {id} already exists; use --force to replace it"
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
            if previous != *bytes && !completed.contains(&relative.as_path()) && !force {
                return Err(format!(
                    "{} already exists with different content; use --force to replace it",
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
                .take_while(|parent| !parent.exists())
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

#[cfg(test)]
#[path = "../../../tests/unit/commands/pipeline/install/tests.rs"]
mod tests;
