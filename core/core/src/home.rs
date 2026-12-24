//! Where Clyote keeps what a person tries out on their own machine: `~/.clyote`, with `config/`
//! (pipelines and manifests), `control/` and `data/`. `CLYOTE_CONFIG_DIR` names another folder and
//! wins over it. A project, a folder with `pipelines/`, keeps its own `control/` and `data/`.
//!
//! The folder of earlier releases, `$XDG_CONFIG_HOME/clyote` or `~/.config/clyote`, is still read
//! while the new one holds no `config/`, with one line on stderr that says how to move it. Its
//! `.env` is also read while the new folder has none. Nothing is moved or deleted here, and nothing
//! is created.

use crate::product::{CONFIG_DIRECTORY_NAME, HOME_DIRECTORY, env};
use crate::secrets::dotenv::FILE as ENV_FILE;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Once;

/// The folder of the configuration bundle below a root.
const CONFIG: &str = "config";
/// The folder of a project that holds its Pipelines.
const PIPELINES: &str = "pipelines";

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
        // Into a folder that exists, the bundle and its `.env` move; else the whole folder takes
        // its place. A `.env` already in the new folder is not replaced.
        let command = if new.exists() {
            let secrets = if self.path.join(ENV_FILE).exists() && !new.join(ENV_FILE).exists() {
                format!(" {former}/{ENV_FILE}")
            } else {
                String::new()
            };
            format!("mv {former}/{CONFIG}{secrets} {}/", new.display())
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
        let former = self.former_root();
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

    /// The folder of earlier releases.
    fn former_root(&self) -> PathBuf {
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

    /// The folder whose `.env` is that of the configuration folder: `~/.clyote` when it has one,
    /// else the former folder when that has one, else the folder the bundle is read from.
    /// `CLYOTE_CONFIG_DIR` is its own folder and no other.
    #[must_use]
    pub fn env_root(&self) -> ConfigRoot {
        let root = self.config_root();
        let (None, Some(home)) = (&self.config_dir, &self.home) else {
            return root;
        };
        let new = Path::new(home).join(HOME_DIRECTORY);
        let former = self.former_root();
        let (path, instead_of) = if new.join(ENV_FILE).exists() {
            (new, None)
        } else if former.join(ENV_FILE).exists() {
            (former, Some(new))
        } else {
            (root.path, None)
        };
        ConfigRoot { path, instead_of }
    }

    /// The folder whose `.env` the bundle at `bundle` reads, when `bundle`, an absolute path, is
    /// the `config/` of the configuration folder or of the former one. `None` for the bundle of
    /// a project.
    #[must_use]
    pub fn env_folder_of(&self, bundle: &Path) -> Option<PathBuf> {
        let holds = |root: &Path| {
            std::path::absolute(root.join(CONFIG)).is_ok_and(|config| config == bundle)
        };
        let absolute = |path: PathBuf| std::path::absolute(&path).unwrap_or(path);
        if holds(&self.config_root().path) {
            return Some(absolute(self.env_root().path));
        }
        // The former folder, named by its path after the move: it keeps its own `.env`.
        let former = self.former_root();
        (self.config_dir.is_none() && holds(&former)).then(|| absolute(former))
    }

    /// The configuration folders whose `.env` a command may read: what a server that starts
    /// commands masks.
    #[must_use]
    pub fn env_folders(&self) -> Vec<PathBuf> {
        let mut folders = vec![self.config_root().path, self.env_root().path];
        if self.config_dir.is_none() {
            folders.push(self.former_root());
        }
        folders
    }

    /// The line that says the `.env` of the former folder is read and how to move it. `None` when
    /// no former `.env` counts, and when the line about the former folder already moves it.
    #[must_use]
    pub fn env_notice(&self) -> Option<String> {
        let found = self.env_root();
        let new = found.instead_of?;
        if self.config_root().instead_of.is_some() {
            return None;
        }
        let former = found.path.display();
        let command = if new.is_dir() {
            format!("mv {former}/{ENV_FILE} {}/", new.display())
        } else {
            format!("mv {former} {}", new.display())
        };
        Some(format!(
            "note: reading the former {former}/{ENV_FILE}; to move it: {command}"
        ))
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
    /// the Pipeline in `document`: `CLYOTE_CONFIG_DIR` when it is set; else the folder above the
    /// `pipelines/` folder that holds the document (above `config/` when that holds `pipelines/`);
    /// else `~/.clyote`. `None` when there is no such folder.
    #[must_use]
    pub fn local_root(&self, document: &Path) -> Option<PathBuf> {
        if let Some(named) = &self.config_dir {
            let named = PathBuf::from(named);
            return named.is_absolute().then_some(named);
        }
        let document = std::path::absolute(document).ok()?;
        // The folder of the document as the file system spells it, so that one project is one
        // folder however it was named. A Pipeline checked before it is written has none yet.
        let folder = document.parent()?;
        let folder =
            std::fs::canonicalize(folder).unwrap_or_else(|_| crate::candidate::resolved(folder));
        let project = folder
            .ancestors()
            .find(|ancestor| ancestor.file_name().is_some_and(|name| name == PIPELINES))
            .and_then(Path::parent);
        match project {
            Some(above) if above.file_name().is_some_and(|name| name == CONFIG) => {
                above.parent().map(Path::to_path_buf)
            }
            Some(above) => Some(above.to_path_buf()),
            None => self.written_root().map(|(root, _)| root),
        }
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

/// Say, once, that the `.env` just read from `folder` is that of an earlier release.
pub(crate) fn say_former_env(folder: &Path) {
    static SAID: Once = Once::new();
    let folders = Folders::of_process();
    let found = folders.env_root();
    if found.instead_of.is_none()
        || !std::path::absolute(&found.path).is_ok_and(|former| former == folder)
    {
        return;
    }
    match folders.env_notice() {
        Some(notice) => SAID.call_once(|| eprintln!("{notice}")),
        // The line about the former folder says it.
        None => {
            // Read for the line it prints.
            let _ = config_root();
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/home_tests.rs"]
mod tests;
