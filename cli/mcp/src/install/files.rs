//! Reading and writing the files the installer touches: whole and atomic, and never outside the
//! project when the project is what is configured. A copy of a file is kept only while a client's
//! own command changes it.
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use clyote_core::product;

/// The most bytes of a configuration file that is edited.
const MAX_FILE_BYTES: u64 = 16 * 1024 * 1024;

/// The text of `path`, `None` when there is no file.
pub(super) fn read(path: &Path) -> Result<Option<String>, String> {
    match std::fs::metadata(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("{} cannot be read: {error}.", path.display())),
        Ok(metadata) if !metadata.is_file() || metadata.len() > MAX_FILE_BYTES => {
            return Err(format!(
                "{} is not a file of at most 16 MiB.",
                path.display()
            ));
        }
        Ok(_) => {}
    }
    std::fs::read_to_string(path)
        .map(Some)
        .map_err(|error| format!("{} cannot be read: {error}.", path.display()))
}

/// Keep `text`, which is what `path` holds, in a file of `temporary` that only its owner reads:
/// a client's file may hold secrets. It is never written inside `project`. The caller removes it.
pub(super) fn keep_copy(
    temporary: &Path,
    project: &Path,
    path: &Path,
    text: &str,
) -> Result<PathBuf, String> {
    let resolved = |path: &Path| std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let mut directory = resolved(temporary);
    if directory.starts_with(resolved(project)) {
        directory = PathBuf::from("/tmp");
    }
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let copy = directory.join(format!(
        "{}-{}-{stamp}-{}",
        product::NAME,
        std::process::id(),
        path.file_name().unwrap_or_default().to_string_lossy()
    ));
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
        .open(&copy)
        .and_then(|mut file| file.write_all(text.as_bytes()))
        .map_err(|error| format!("{} cannot be copied: {error}.", path.display()))?;
    Ok(copy)
}

/// Replace `path` with `text` in one rename, so that it holds the old text or the new one. A file
/// that exists keeps its permissions; a new one is readable by its owner only when `private`. A
/// link is followed, so the file it names is the one replaced.
pub(super) fn write(path: &Path, text: &str, private: bool) -> Result<(), String> {
    let failed = |error: std::io::Error| format!("{} cannot be written: {error}.", path.display());
    let target = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let parent = target
        .parent()
        .ok_or_else(|| format!("{} cannot be written: it has no directory.", path.display()))?;
    std::fs::create_dir_all(parent).map_err(failed)?;
    let permissions = std::fs::metadata(&target)
        .ok()
        .map(|metadata| metadata.permissions());
    let mut temporary = target.as_os_str().to_owned();
    temporary.push(format!(".{}.tmp", std::process::id()));
    let temporary = PathBuf::from(temporary);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(if private || permissions.is_some() {
            0o600
        } else {
            0o644
        });
    }
    #[cfg(not(unix))]
    let _ = private;
    let written = options.open(&temporary).and_then(|mut file| {
        file.write_all(text.as_bytes())?;
        if let Some(permissions) = permissions {
            file.set_permissions(permissions)?;
        }
        file.sync_all()?;
        std::fs::rename(&temporary, &target)
    });
    if written.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    written.map_err(failed)
}

/// Refuse a `path` of a project that leads out of it, through a link of the file or of a directory
/// on the way.
pub(super) fn inside(project: &Path, path: &Path) -> Result<(), String> {
    let refuse = || {
        format!(
            "{} leads outside the project {}. Remove the link, or run the command without --project.",
            path.display(),
            project.display()
        )
    };
    let root = std::fs::canonicalize(project).map_err(|_| refuse())?;
    let mut existing = path;
    while existing.symlink_metadata().is_err() {
        existing = existing.parent().ok_or_else(refuse)?;
    }
    match std::fs::canonicalize(existing) {
        Ok(resolved) if resolved.starts_with(&root) => Ok(()),
        _ => Err(refuse()),
    }
}

/// Remove `path`, then each directory above it that this left empty, up to `project`.
pub(super) fn remove_with_empty_directories(project: &Path, path: &Path) -> Result<(), String> {
    std::fs::remove_file(path)
        .map_err(|error| format!("{} cannot be removed: {error}.", path.display()))?;
    let mut directory = path.parent();
    while let Some(current) = directory {
        if current == project || std::fs::remove_dir(current).is_err() {
            break;
        }
        directory = current.parent();
    }
    Ok(())
}
