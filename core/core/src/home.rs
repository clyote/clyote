//! Where Clyote keeps what a person tries out on their own machine: `~/.clyote`, with `config/`
//! (pipelines and manifests), `_clyote/` and `data/`. `CLYOTE_CONFIG_DIR` names another folder and
//! wins over it. A project, a folder with `pipelines/`, keeps its own `_clyote/` and `data/`.
//!
//! Without `HOME` the configuration folder is `$XDG_CONFIG_HOME/clyote`, else `.config/clyote`.
//! Nothing is created here.

use crate::product::{CONFIG_DIRECTORY_NAME, HOME_DIRECTORY, env};
use std::ffi::OsString;
use std::path::{Path, PathBuf};

/// The folder of the configuration bundle below a root.
const CONFIG: &str = "config";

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
    pub fn config_root(&self) -> PathBuf {
        match (&self.config_dir, &self.home) {
            (Some(named), _) => PathBuf::from(named),
            (None, Some(home)) => Path::new(home).join(HOME_DIRECTORY),
            (None, None) => self.xdg_root(),
        }
    }

    /// `$XDG_CONFIG_HOME/clyote`, else `~/.config/clyote`, else `.config/clyote`.
    fn xdg_root(&self) -> PathBuf {
        match (&self.xdg_config_home, &self.home) {
            (Some(xdg), _) => PathBuf::from(xdg).join(CONFIG_DIRECTORY_NAME),
            (None, home) => home
                .as_ref()
                .map(PathBuf::from)
                .unwrap_or_default()
                .join(".config")
                .join(CONFIG_DIRECTORY_NAME),
        }
    }

    /// The folder whose `.env` the bundle at `bundle` reads, when `bundle`, an absolute path, is
    /// the `config/` of the configuration folder. `None` for the bundle of a project.
    #[must_use]
    pub fn env_folder_of(&self, bundle: &Path) -> Option<PathBuf> {
        let root = self.config_root();
        std::path::absolute(root.join(CONFIG))
            .is_ok_and(|config| config == bundle)
            .then(|| std::path::absolute(&root).unwrap_or(root))
    }

    /// The folders whose `.env` a server that starts commands masks: the configuration folder
    /// and, unless `CLYOTE_CONFIG_DIR` names it, `$XDG_CONFIG_HOME/clyote` or `~/.config/clyote`,
    /// where a `.env` holds secrets all the same.
    #[must_use]
    pub fn env_folders(&self) -> Vec<PathBuf> {
        let mut folders = vec![self.config_root()];
        if self.config_dir.is_none() {
            folders.push(self.xdg_root());
        }
        folders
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

    /// The folder a `local` destination without a `path` writes `control/` and `data/` in, for
    /// the Pipeline in `document`: `CLYOTE_CONFIG_DIR` when it is set; else the folder that holds
    /// the `pipelines/` folder the document is in (above `config/` when that holds it); else
    /// `~/.clyote`. `None` when there is no such folder.
    #[must_use]
    pub fn local_root(&self, document: &Path) -> Option<PathBuf> {
        if let Some(named) = &self.config_dir {
            let named = PathBuf::from(named);
            return named.is_absolute().then_some(named);
        }
        // The folder that holds `pipelines/` is found by the path as written, as that of
        // `settings.yaml` is: a linked `pipelines/` keeps its records in the project that holds
        // the link. That folder is then taken as the file system spells it, so that one project
        // is one folder however it was named. A Pipeline checked before it is written has none.
        let Some(above) = crate::load::pipeline_document::bundle_root(document) else {
            return self.written_root().map(|(root, _)| root);
        };
        let is_config = |folder: &Path| folder.file_name().is_some_and(|name| name == CONFIG);
        if !is_config(&above) {
            let spelled = crate::candidate::resolved(&above);
            if !is_config(&spelled) {
                return Some(spelled);
            }
            return spelled.parent().map(Path::to_path_buf);
        }
        above.parent().map(crate::candidate::resolved)
    }

    /// Whether `root`, given by [`Self::local_root`], is the folder that documents of any folder
    /// share (`CLYOTE_CONFIG_DIR` or `~/.clyote`), not the project that holds one document.
    #[must_use]
    pub fn shares_local_root(&self, root: &Path) -> bool {
        self.written_root()
            .is_some_and(|(shared, _)| shared == root)
    }

    /// For a path inside the folder Clyote writes in, the folder no symbolic link may leave. A
    /// folder created there is for its owner alone.
    #[must_use]
    pub fn boundary_of(&self, path: &Path) -> Option<PathBuf> {
        let (root, boundary) = self.written_root()?;
        path.starts_with(root).then_some(boundary)
    }
}

/// The user's own folder, which holds the samples and the sources of no project:
/// `CLYOTE_OWN_FOLDER`, else `CLYOTE_CONFIG_DIR`, else `~/.clyote`. `None` when there is none.
#[must_use]
pub fn own_folder() -> Option<PathBuf> {
    match std::env::var_os(env::OWN_FOLDER).filter(|value| !value.is_empty()) {
        Some(named) => Some(PathBuf::from(named)).filter(|folder| folder.is_absolute()),
        None => Folders::of_process().written_root().map(|(root, _)| root),
    }
}

/// The configuration folder of this process.
#[must_use]
pub fn config_root() -> PathBuf {
    Folders::of_process().config_root()
}

/// `path` as a person reads it: from `~` when it is under the home folder, else whole. It is for a
/// line written for a person: JSON, events a program reads and files keep the whole path.
#[must_use]
pub fn shown(path: &Path) -> String {
    below_home(path, std::env::var_os("HOME").as_deref())
}

/// [`shown`] with `home` as the home folder. The root of the file system counts as none.
fn below_home(path: &Path, home: Option<&std::ffi::OsStr>) -> String {
    let whole = path.display().to_string();
    let Some(below) = home
        .filter(|home| {
            Path::new(home)
                .parent()
                .is_some_and(|above| !above.as_os_str().is_empty())
        })
        .and_then(|home| path.strip_prefix(home).ok())
    else {
        return whole;
    };
    let mut text = format!("~/{}", below.display());
    // The address of a folder ends in `/`, which the part below the home folder loses.
    if whole.ends_with('/') && !text.ends_with('/') {
        text.push('/');
    }
    text
}

#[cfg(test)]
#[path = "../tests/unit/home_tests.rs"]
mod tests;
