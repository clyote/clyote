//! Where a command works when `--dir` does not say: the folder one is in when it is a project,
//! else the folder of one's own, `config/` of `CLYOTE_CONFIG_DIR` or `~/.clyote`, where `run`,
//! `status` and every other lookup by name already look.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clyote_runtime::config_location;
use clyote_runtime::pipeline_arg::{MANIFESTS, PIPELINES};

use super::source_index::MANIFEST_FILE;

/// Whether `folder` is a project: it holds what `run` reads of the folder one is in, `pipelines/`
/// or a manifest under `manifests/`.
pub(crate) fn is_project(folder: &Path) -> bool {
    let manifests = folder.join(MANIFESTS);
    folder.join(PIPELINES).is_dir()
        || manifests.join(clyote_core::official::FOLDER).is_dir()
        || std::fs::read_dir(manifests)
            .into_iter()
            .flatten()
            .flatten()
            .any(|entry| entry.path().join(MANIFEST_FILE).is_file())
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

/// The folder of a command given no `--dir`. With a config location it is the current folder, as
/// the commands that write a project refuse one.
pub(crate) fn unsaid() -> PathBuf {
    match own() {
        Some(own)
            if !config_location::is_set()
                && (!is_project(Path::new("")) || is_own(Path::new("."))) =>
        {
            own
        }
        _ => PathBuf::from("."),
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
