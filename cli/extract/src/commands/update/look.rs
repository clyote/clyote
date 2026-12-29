//! The look for something newer: two GET requests of public files, the newest release of the
//! program and the index of the published sources, and what they said, kept in the cache folder of
//! the person. `clyote list updates` and the line at the end of a command share it. Nothing of a project
//! is sent, no name and no identifier: the request names only this program and its version.
use crate::commands::source_index::{Index, Version};
use crate::commands::source_pull::{self, FetchFault};
use clyote_core::product::{CONFIG_DIRECTORY_NAME, release};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// The most bytes read of the answer about the newest release, and of the index.
const MAX_RELEASE_BYTES: usize = 4 * 1024 * 1024;
const MAX_INDEX_BYTES: usize = 1024 * 1024;

/// The name of the file of the cache folder that keeps the last look.
const CACHE_FILE: &str = "update.json";

/// Where the two files are read.
#[derive(Clone, Debug)]
pub(super) struct Addresses {
    pub(super) release: String,
    /// The base address of the registry, which holds `index.json`.
    pub(super) registry: String,
    /// Whether a variable named the address: such a one may be this machine, without TLS.
    pub(super) own_release: bool,
    pub(super) own_registry: bool,
}

impl Addresses {
    pub(super) fn of_process() -> Self {
        let registry = std::env::var(source_pull::SOURCES_URL)
            .ok()
            .filter(|url| !url.trim().is_empty());
        let release_url = test_release_url();
        Self {
            own_release: release_url.is_some(),
            release: release_url.unwrap_or_else(|| release::LATEST_URL.to_owned()),
            own_registry: registry.is_some(),
            registry: source_pull::base_url(registry.as_deref()),
        }
    }
}

/// The address a test names for the newest release. A shipped build asks the public one only.
#[cfg(debug_assertions)]
fn test_release_url() -> Option<String> {
    std::env::var(clyote_core::product::env::TEST_RELEASE_URL)
        .ok()
        .filter(|url| !url.is_empty())
}

#[cfg(not(debug_assertions))]
fn test_release_url() -> Option<String> {
    None
}

/// Why one of the two could not be read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LookError {
    Unreachable,
    Status(u16),
    TooLarge,
    NotUnderstood,
}

impl LookError {
    pub(super) fn why(self) -> String {
        match self {
            Self::Unreachable => "the server could not be reached".to_owned(),
            Self::Status(status) => format!("the server answered {status}"),
            Self::TooLarge => "the answer is larger than expected".to_owned(),
            Self::NotUnderstood => "the answer is not what was expected".to_owned(),
        }
    }
}

impl From<FetchFault> for LookError {
    fn from(fault: FetchFault) -> Self {
        match fault {
            FetchFault::Unreachable => Self::Unreachable,
            FetchFault::Status(status) => Self::Status(status),
            FetchFault::TooLarge => Self::TooLarge,
        }
    }
}

/// What one look found.
pub(super) struct Found {
    pub(super) release: Result<Version, LookError>,
    /// The index, and the text of it.
    pub(super) index: Result<(Index, String), LookError>,
}

/// Reads one address: the address, the most bytes, and whether a variable named it.
pub(super) type Get = dyn Fn(&str, usize, bool) -> Result<Vec<u8>, FetchFault> + Sync;

/// The client of a look that gives up after `limit`.
pub(super) fn client_within(
    limit: Duration,
) -> impl Fn(&str, usize, bool) -> Result<Vec<u8>, FetchFault> + Send + Sync + 'static {
    move |url, most, own| source_pull::download_within(url, most, own, limit)
}

/// The `x.y.z` of the tag of the newest release.
fn release_of(bytes: &[u8]) -> Result<Version, LookError> {
    serde_json::from_slice::<Value>(bytes)
        .ok()
        .as_ref()
        .and_then(|answer| answer.get("tag_name"))
        .and_then(Value::as_str)
        .and_then(|tag| Version::parse(tag.strip_prefix('v').unwrap_or(tag)))
        .ok_or(LookError::NotUnderstood)
}

/// The newest release, asked for.
fn newest_release(addresses: &Addresses, get: &Get) -> Result<Version, LookError> {
    let bytes = get(&addresses.release, MAX_RELEASE_BYTES, addresses.own_release)?;
    release_of(&bytes)
}

/// The index of the published sources, asked for, with its text.
fn published_index(addresses: &Addresses, get: &Get) -> Result<(Index, String), LookError> {
    let url = format!("{}/index.json", addresses.registry);
    let bytes = get(&url, MAX_INDEX_BYTES, addresses.own_registry)?;
    let index = Index::parse(&bytes).map_err(|_| LookError::NotUnderstood)?;
    let text = String::from_utf8(bytes).map_err(|_| LookError::NotUnderstood)?;
    Ok((index, text))
}

/// Both requests, side by side.
pub(super) fn look(addresses: &Addresses, get: &Get) -> Found {
    std::thread::scope(|scope| {
        let release = scope.spawn(|| newest_release(addresses, get));
        let index = published_index(addresses, get);
        Found {
            release: release.join().unwrap_or(Err(LookError::NotUnderstood)),
            index,
        }
    })
}

/// The last look, as the file of the cache folder keeps it.
#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub(super) struct Cache {
    /// When a look was last started, in seconds since 1970.
    pub(super) looked_at: u64,
    /// When a person was last told of something newer.
    pub(super) said_at: u64,
    /// The registry the index came from, without the user and password its address may hold.
    pub(super) registry: String,
    /// The newest release, `x.y.z`.
    pub(super) release: Option<String>,
    /// `index.json` as it was read.
    pub(super) index: Option<String>,
}

impl Cache {
    /// The cache at `path`; an empty one when there is none or it cannot be read.
    pub(super) fn read(path: &Path) -> Self {
        std::fs::read(path)
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or_default()
    }

    /// Writes the cache, in one rename. `false` when it cannot be kept.
    pub(super) fn write(&self, path: &Path) -> bool {
        let Some(folder) = path.parent() else {
            return false;
        };
        let temporary = folder.join(format!(".{CACHE_FILE}.{}", std::process::id()));
        let kept = std::fs::create_dir_all(folder).is_ok()
            && serde_json::to_vec(self).is_ok_and(|bytes| {
                std::fs::write(&temporary, bytes).is_ok()
                    && std::fs::rename(&temporary, path).is_ok()
            });
        if !kept {
            let _ = std::fs::remove_file(&temporary);
        }
        kept
    }

    /// Forgets the index of another registry than `registry`.
    pub(super) fn of_registry(&mut self, registry: &str) {
        let registry = without_userinfo(registry);
        if self.registry != registry {
            self.index = None;
            self.registry = registry;
        }
    }

    /// Takes what a look found; what it did not find stays.
    pub(super) fn keep(&mut self, found: &Found, registry: &str) {
        self.of_registry(registry);
        if let Ok(release) = found.release {
            self.release = Some(release.to_string());
        }
        if let Ok((_, text)) = &found.index {
            self.index = Some(text.clone());
        }
    }

    pub(super) fn release(&self) -> Option<Version> {
        self.release.as_deref().and_then(Version::parse)
    }

    pub(super) fn index(&self) -> Option<Index> {
        Index::parse(self.index.as_deref()?.as_bytes()).ok()
    }
}

/// `address` without the `user:password@` in front of its host, which is never written down.
pub(super) fn without_userinfo(address: &str) -> String {
    let Some((scheme, rest)) = address.split_once("://") else {
        return address.to_owned();
    };
    let authority = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let host = rest[..authority].rfind('@').map_or(0, |at| at + 1);
    format!("{scheme}://{}", &rest[host..])
}

/// The file of the cache: below `XDG_CACHE_HOME` when it is an absolute folder, else below the
/// cache folder of the home folder. `None` without either.
pub(super) fn cache_file(xdg: Option<OsString>, home: Option<OsString>) -> Option<PathBuf> {
    let folder = xdg
        .map(PathBuf::from)
        .filter(|folder| folder.is_absolute())
        .or_else(|| {
            let home = PathBuf::from(home?);
            let below = if cfg!(target_os = "macos") {
                "Library/Caches"
            } else {
                ".cache"
            };
            home.is_absolute().then(|| home.join(below))
        })?;
    Some(folder.join(CONFIG_DIRECTORY_NAME).join(CACHE_FILE))
}

/// [`cache_file`] of this process.
pub(super) fn cache_of_process() -> Option<PathBuf> {
    cache_file(std::env::var_os("XDG_CACHE_HOME"), std::env::var_os("HOME"))
}
