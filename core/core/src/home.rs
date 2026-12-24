//! Where Clyote keeps what a person tries out on their own machine: `~/.clyote`, with `config/`
//! (pipelines and manifests), `control/` and `data/`. `CLYOTE_CONFIG_DIR` names another folder and
//! wins over it.
//!
//! The folder of earlier releases, `$XDG_CONFIG_HOME/clyote` or `~/.config/clyote`, is still read
//! while the new one holds no `config/`, with one line on stderr that says how to move it. Nothing
//! is moved or deleted here, and nothing is created.

use crate::product::{CONFIG_DIRECTORY_NAME, HOME_DIRECTORY, env};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Once;

/// The folder of the configuration bundle below a root.
const CONFIG: &str = "config";
/// The folder below a root where a `local` destination without a `path` keeps its stores.
const DATA: &str = "data";

/// What the environment says about where the folders are. A variable that is empty is unset.
#[derive(Clone, Debug, Default)]
pub struct Folders {
    /// `CLYOTE_CONFIG_DIR`.
    pub config_dir: Option<OsString>,
    /// `HOME`.
    pub home: Option<OsString>,
    /// `XDG_CONFIG_HOME`.
    pub xdg_config_home: Option<OsString>,
}

/// The folder the configuration bundle and its names are read from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigRoot {
    pub path: PathBuf,
    /// The folder of an earlier release, read in place of the new one, which is named here.
    pub instead_of: Option<PathBuf>,
}

impl ConfigRoot {
    /// The one line that says an earlier folder is read and how to move it.
    #[must_use]
    pub fn notice(&self) -> Option<String> {
        let new = self.instead_of.as_ref()?;
        let former = self.path.display();
        // Into a folder that exists, only the bundle moves; else the whole folder takes its place.
        let command = if new.exists() {
            format!("mv {former}/{CONFIG} {}/", new.display())
        } else {
            format!("mv {former} {}", new.display())
        };
        Some(format!(
            "note: reading the former configuration folder {former}; to move it: {command}"
        ))
    }
}

impl Folders {
    /// The folders of this process.
    #[must_use]
    pub fn of_process() -> Self {
        let set = |name: &str| std::env::var_os(name).filter(|value| !value.is_empty());
        Self {
            config_dir: set(env::CONFIG_DIR),
            home: set("HOME"),
            xdg_config_home: set("XDG_CONFIG_HOME"),
        }
    }

    /// The folder the configuration bundle is read from.
    #[must_use]
    pub fn config_root(&self) -> ConfigRoot {
        let at = |path: PathBuf| ConfigRoot {
            path,
            instead_of: None,
        };
        if let Some(named) = &self.config_dir {
            return at(PathBuf::from(named));
        }
        let former = match (&self.xdg_config_home, &self.home) {
            (Some(xdg), _) => PathBuf::from(xdg).join(CONFIG_DIRECTORY_NAME),
            (None, home) => home
                .as_ref()
                .map(PathBuf::from)
                .unwrap_or_default()
                .join(".config")
                .join(CONFIG_DIRECTORY_NAME),
        };
        // Without a home folder there is no new place: the former rule stands.
        let Some(home) = &self.home else {
            return at(former);
        };
        let new = Path::new(home).join(HOME_DIRECTORY);
        if !new.join(CONFIG).is_dir() && former.join(CONFIG).is_dir() {
            return ConfigRoot {
                path: former,
                instead_of: Some(new),
            };
        }
        at(new)
    }

    /// The folder Clyote writes in, and the folder no symbolic link below it may leave. `None`
    /// without `CLYOTE_CONFIG_DIR` and `HOME`, or when the one that counts is not absolute.
    fn written_root(&self) -> Option<(PathBuf, PathBuf)> {
        let (root, boundary) = match (&self.config_dir, &self.home) {
            (Some(named), _) => (PathBuf::from(named), PathBuf::from(named)),
            (None, Some(home)) => (Path::new(home).join(HOME_DIRECTORY), PathBuf::from(home)),
            (None, None) => return None,
        };
        root.is_absolute().then_some((root, boundary))
    }

    /// The store of a `local` destination that names no `path`: `data/<pipeline id>` of the
    /// folder Clyote writes in. `None` when there is no such folder, or for an ID that is not one
    /// path segment.
    #[must_use]
    pub fn data_directory(&self, pipeline_id: &str) -> Option<PathBuf> {
        if !crate::commit::valid_segment(pipeline_id) {
            return None;
        }
        Some(self.written_root()?.0.join(DATA).join(pipeline_id))
    }

    /// For a path inside the folder Clyote writes in, the folder no symbolic link may leave. A
    /// folder created there is for its owner alone.
    #[must_use]
    pub fn boundary_of(&self, path: &Path) -> Option<PathBuf> {
        let (root, boundary) = self.written_root()?;
        path.starts_with(root).then_some(boundary)
    }
}

/// The configuration folder of this process. The first call that reads the folder of an earlier
/// release says so, on stderr.
#[must_use]
pub fn config_root() -> PathBuf {
    static SAID: Once = Once::new();
    let root = Folders::of_process().config_root();
    if let Some(notice) = root.notice() {
        SAID.call_once(|| eprintln!("{notice}"));
    }
    root.path
}

#[cfg(test)]
#[path = "../tests/unit/home_tests.rs"]
mod tests;
