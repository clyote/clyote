//! How this program was installed, told from the path of the running executable, and the command
//! that takes a newer version that way. The program never replaces itself.
use clyote_core::product::{NAME, env, release};
use std::ffi::OsString;
use std::path::{Path, PathBuf};

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Installed {
    /// By `install.sh`, into `folder`; `usual` when that is where it installs by itself.
    Script {
        folder: PathBuf,
        usual: bool,
    },
    Homebrew,
    Cargo,
    Image,
    Unknown,
}

/// Whether `exe` is the program of the published container image.
pub(super) fn is_image(exe: &Path, exists: impl Fn(&Path) -> bool) -> bool {
    exe == Path::new(release::IMAGE_PROGRAM) && exists(Path::new(release::IMAGE_NOTICES))
}

/// How the program at `exe` was installed. A sign that is not there is `Unknown`: the person reads
/// the table of the upgrading page.
pub(super) fn installed(
    exe: &Path,
    home: Option<&Path>,
    cargo_home: Option<&Path>,
    exists: impl Fn(&Path) -> bool,
) -> Installed {
    if is_image(exe, &exists) {
        return Installed::Image;
    }
    let Some(folder) = exe.parent() else {
        return Installed::Unknown;
    };
    if exists(&folder.join(release::SCRIPT_RECEIPT)) {
        return Installed::Script {
            folder: folder.to_path_buf(),
            usual: home.is_some_and(|home| folder == home.join(".local/bin")),
        };
    }
    let parts: Vec<&str> = exe
        .components()
        .filter_map(|part| part.as_os_str().to_str())
        .collect();
    if parts.windows(2).any(|pair| pair == ["Cellar", NAME]) {
        return Installed::Homebrew;
    }
    let of_cargo = cargo_home
        .map(Path::to_path_buf)
        .or_else(|| home.map(|home| home.join(".cargo")));
    if of_cargo.is_some_and(|cargo| folder == cargo.join("bin")) || folder.ends_with(".cargo/bin") {
        return Installed::Cargo;
    }
    Installed::Unknown
}

/// [`installed`] for the running program.
pub(super) fn of_process() -> Installed {
    let Ok(exe) = std::env::current_exe() else {
        return Installed::Unknown;
    };
    let exe = std::fs::canonicalize(&exe).unwrap_or(exe);
    let folder = |name: &str| {
        std::env::var_os(name)
            .filter(|value: &OsString| !value.is_empty())
            .map(PathBuf::from)
    };
    installed(
        &exe,
        folder("HOME").as_deref(),
        folder("CARGO_HOME").as_deref(),
        |path| path.exists(),
    )
}

/// `text` as one word of a shell.
fn quoted(text: &str) -> String {
    let plain = !text.is_empty()
        && text
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || "/._-".contains(character));
    if plain {
        text.to_owned()
    } else {
        format!("'{}'", text.replace('\'', "'\\''"))
    }
}

impl Installed {
    /// The word `--json` gives.
    pub(super) fn name(&self) -> &'static str {
        match self {
            Self::Script { .. } => "install.sh",
            Self::Homebrew => "homebrew",
            Self::Cargo => "cargo",
            Self::Image => "image",
            Self::Unknown => "unknown",
        }
    }

    /// The command that takes release `newest`; `None` when the way is not known.
    pub(super) fn command(&self, newest: &str) -> Option<String> {
        match self {
            Self::Script { folder, usual } => Some(if *usual {
                format!("{} | sh", release::SCRIPT_DOWNLOAD)
            } else {
                format!(
                    "{} | {}INSTALL_DIR={} sh",
                    release::SCRIPT_DOWNLOAD,
                    env::PREFIX,
                    quoted(&folder.to_string_lossy())
                )
            }),
            Self::Homebrew => Some(format!("brew upgrade {NAME}")),
            Self::Cargo => Some(format!("cargo install --locked {NAME}@{newest}")),
            Self::Image => Some(format!("deploy/resolve-image.sh {newest}")),
            Self::Unknown => None,
        }
    }
}
