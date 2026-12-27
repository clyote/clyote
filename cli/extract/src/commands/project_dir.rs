//! Where a command works when `--dir` does not say: the folder one is in when it is a project,
//! else the folder of one's own, `config/` of `CLYOTE_CONFIG_DIR` or `~/.clyote`, where `run`,
//! `status` and every other lookup by name already look.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clyote_runtime::config_location;
use clyote_runtime::pipeline_arg::{MANIFESTS, project_root};

use super::source_index::MANIFEST_FILE;

/// The project found from the folder one is in, else `.`: what a command reads of a project.
pub(crate) fn here() -> PathBuf {
    project_root()
        .filter(|project| !project.as_os_str().is_empty())
        .unwrap_or_else(|| PathBuf::from("."))
}

/// The folder of one's own that holds `pipelines/` and `manifests/`; `None` without a home.
pub(crate) fn own() -> Option<PathBuf> {
    let root = clyote_core::home::config_root();
    root.is_absolute().then(|| root.join("config"))
}

/// Whether `dir` is the folder of one's own.
pub(crate) fn is_own(dir: &Path) -> bool {
    let spelled = |path: &Path| path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    let dir = if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    };
    own().is_some_and(|own| spelled(&own) == spelled(dir))
}

/// The top of the folder of one's own, where 0.1.3 wrote with `--dir ~/.clyote`, when `dir` is
/// that folder and the top holds manifests.
pub(crate) fn before(dir: &Path) -> Option<PathBuf> {
    if !is_own(dir) {
        return None;
    }
    let top = own()?.parent()?.to_path_buf();
    top.join("manifests").is_dir().then_some(top)
}

/// `--dir` as it is read: `~/.clyote` itself (or `CLYOTE_CONFIG_DIR`) is the home place, whose
/// files are in `config/` below it.
pub(crate) fn home_place(dir: PathBuf) -> PathBuf {
    let spelled = |path: &Path| path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    match own() {
        Some(own)
            if own
                .parent()
                .is_some_and(|home| spelled(home) == spelled(&dir)) =>
        {
            own
        }
        _ => dir,
    }
}

/// The parser of `--dir`, as [`home_place`] reads it.
pub(crate) fn dir_parser() -> impl clap::builder::TypedValueParser<Value = PathBuf> {
    use clap::builder::TypedValueParser as _;
    clap::builder::PathBufValueParser::new().map(home_place)
}

/// The folder of a command given no `--dir`: the project one is in or below, else the folder of
/// one's own. With a config location it is the current folder, as the commands that write a
/// project refuse one.
pub(crate) fn unsaid() -> PathBuf {
    if config_location::is_set() {
        return PathBuf::from(".");
    }
    let Some(project) = project_root() else {
        return own().unwrap_or_else(|| PathBuf::from("."));
    };
    let project = if project.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        project
    };
    // With what 0.1.3 wrote at its top, the folder of one's own looks like a project.
    let absolute = std::path::absolute(&project).unwrap_or_else(|_| project.clone());
    match own() {
        Some(own) if is_own(&project) || home_place(absolute.clone()) != absolute => own,
        _ => project,
    }
}

/// Whether a command given no `--dir` works in `dir`, so that a command printed for a person to
/// copy says none.
pub(crate) fn is_unsaid(dir: &Path) -> bool {
    let unsaid = unsaid();
    dir == unsaid || (is_own(dir) && is_own(&unsaid))
}

/// The folder a command that only reads works in: `--dir`, else the config location, else as
/// [`unsaid`] says.
pub(crate) fn read(dir: Option<PathBuf>, json: bool) -> Result<PathBuf, ExitCode> {
    if dir.is_some() || config_location::is_set() {
        return super::bundle_dir(dir, json);
    }
    Ok(unsaid())
}

/// The project a source named `asked` is read from, with no Pipeline, by a command in `here`: the
/// folder of one's own for a manifest kept there and read from no project.
pub(crate) fn of_source(asked: &str, here: PathBuf) -> PathBuf {
    let manifest = |folder: &Path| folder.join(MANIFESTS).join(asked).join(MANIFEST_FILE);
    match own() {
        Some(own)
            if super::source_index::is_id(asked)
                && !manifest(&here).is_file()
                && manifest(&own).is_file()
                && is_own(&unsaid()) =>
        {
            own
        }
        _ => here,
    }
}

/// The folder of one's own as a person reads it, from `~` when it is under the home folder.
pub(crate) fn shown(folder: &Path) -> String {
    std::env::var_os("HOME")
        .filter(|home| !home.is_empty())
        .and_then(|home| folder.strip_prefix(home).ok().map(Path::to_path_buf))
        .map_or_else(
            || folder.display().to_string(),
            |below| format!("~/{}", below.display()),
        )
}

/// Makes the folder of one's own, for its owner alone, before the first file is written there.
pub(crate) fn make_own() -> std::io::Result<()> {
    let Some(own) = own() else {
        return Ok(());
    };
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(own)
}

#[cfg(test)]
#[path = "../../tests/unit/commands/project_dir.rs"]
mod tests;
