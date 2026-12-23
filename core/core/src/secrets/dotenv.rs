//! `.env` of the project folder: where a command finds the value of an `env:NAME` reference
//! whose variable the process does not have.
//!
//! Every read of an `env:` reference passes here, so no command can forget the file. A value is
//! handed to the reference that asked for it and to nothing else: no line enters the process
//! environment, so none reaches a child, a setting of this program or another reference. A
//! variable that is set wins, even when it is empty.
//!
//! The file is read when the run's state is on this machine. With the state in a place others
//! share, a laptop's test keys would move the shared cursors, so it is read only when the person
//! asks (`--dotenv`). `clyote serve` never reads it.
//!
//! A process that `clyote mcp` starts takes only the names the server was started with
//! (`--secret-env`): an agent writes both the name and the address a key is sent to.

use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};

use serde_json::Value;

use crate::commit::hidden_area::CONFIG_DIR;
use crate::product::{CONFIG_DIRECTORY_NAME, env};

/// The file, in the project folder.
pub const FILE: &str = ".env";
const MAX_FILE_BYTES: u64 = 1 << 20;
/// The shortest value a server's child takes: a shorter one could not be masked.
pub const MIN_LISTED_BYTES: usize = 6;
/// What `CLYOTE_DOTENV` says to a process, and so to the children it starts.
const NEVER: &str = "off";
const ASKED: &str = "always";

#[derive(Default)]
struct State {
    folder: Option<PathBuf>,
    /// The folder was named by the command: a Pipeline loaded from another place keeps it.
    pinned: bool,
    /// A loaded Pipeline keeps its state outside this machine.
    shared: bool,
    asked: bool,
    forbidden: bool,
    read: Option<(PathBuf, BTreeMap<String, String>)>,
}

static STATE: LazyLock<Mutex<State>> = LazyLock::new(Mutex::default);

fn state() -> MutexGuard<'static, State> {
    STATE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The configuration directory, highest precedence first.
// When the home folder moves to `~/.clyote` (`home.rs`, branch `control-anywhere`), take the path
// from there, so that the home bundle's `.env` moves with it.
#[must_use]
pub fn config_root() -> PathBuf {
    let set = |name: &str| std::env::var_os(name).filter(|value| !value.is_empty());
    if let Some(dir) = set(env::CONFIG_DIR) {
        return PathBuf::from(dir);
    }
    if let Some(dir) = set("XDG_CONFIG_HOME") {
        return PathBuf::from(dir).join(CONFIG_DIRECTORY_NAME);
    }
    set("HOME")
        .map(PathBuf::from)
        .unwrap_or_default()
        .join(".config")
        .join(CONFIG_DIRECTORY_NAME)
}

/// Where the `.env` of the bundle at `root` is: in `root`, and for the bundle of the
/// configuration directory in that directory.
fn folder_of_bundle(root: &Path) -> PathBuf {
    let home = config_root();
    match std::path::absolute(home.join(CONFIG_DIR)) {
        Ok(bundle) if bundle == root => std::path::absolute(&home).unwrap_or(home),
        _ => root.to_path_buf(),
    }
}

/// A Pipeline of the bundle at `root` was loaded.
pub(crate) fn pipeline_of(root: Option<&Path>) {
    let folder = root.map(folder_of_bundle);
    let mut state = state();
    if !state.pinned {
        state.folder = folder;
    }
}

/// A manifest was read, with or without a Pipeline: with none yet, its bundle is the project.
pub(crate) fn manifest_at(manifest: &Path) {
    let root = std::path::absolute(manifest).ok().and_then(|path| {
        path.ancestors()
            .find(|directory| {
                directory
                    .file_name()
                    .is_some_and(|name| name == "manifests")
            })?
            .parent()
            .map(folder_of_bundle)
    });
    let mut state = state();
    if state.folder.is_none() {
        state.folder = root;
    }
}

/// The command names the project folder, whatever is loaded after.
pub fn pin(root: &Path) {
    let folder = std::path::absolute(root)
        .ok()
        .map(|root| folder_of_bundle(&root));
    let mut state = state();
    state.folder = folder;
    state.pinned = true;
}

/// Note the destination of a loaded Pipeline or stage: with its state outside this machine, the
/// file is read only when the person asked.
pub(crate) fn destination(connector: &str, control: Option<&Value>) {
    if !state_is_local(connector, control) {
        state().shared = true;
    }
}

/// Whether the cursors and receipts of this destination are kept on this machine.
fn state_is_local(connector: &str, control: Option<&Value>) -> bool {
    match control {
        Some(control) => control.get("type").and_then(Value::as_str) == Some("local"),
        None => {
            matches!(connector, "" | "local" | "devnull")
                || crate::destinations::runtime(connector)
                    .is_some_and(|runtime| runtime.state_is_a_local_file())
        }
    }
}

/// The person asked for the file (`--dotenv`).
pub fn ask() {
    state().asked = true;
}

/// This process serves requests: neither it nor a child reads the file.
pub fn forbid() {
    state().forbidden = true;
}

/// What a child process gets in `CLYOTE_DOTENV`, when this process was told something.
#[must_use]
pub fn passed_on() -> Option<&'static str> {
    let (asked, forbidden) = told(&state());
    if forbidden {
        Some(NEVER)
    } else {
        asked.then_some(ASKED)
    }
}

/// Whether the person asked for the file, and whether it is never read.
fn told(state: &State) -> (bool, bool) {
    let inherited = std::env::var(env::DOTENV).unwrap_or_default();
    (
        state.asked || inherited == ASKED,
        state.forbidden || inherited == NEVER,
    )
}

/// The value the `.env` of the project holds for `name`, when the file is read at all.
pub(super) fn value(name: &str) -> Option<String> {
    let listed = listed();
    // Before the file is opened, so that nothing tells whether it holds an unlisted name.
    if listed
        .as_deref()
        .is_some_and(|listed| !is_listed(listed, name))
    {
        return None;
    }
    let mut state = state();
    let (asked, forbidden) = told(&state);
    if forbidden || (state.shared && !asked) {
        return None;
    }
    let folder = state.folder.clone()?;
    if state.read.as_ref().is_none_or(|(read, _)| *read != folder) {
        let values = load(&folder.join(FILE));
        state.read = Some((folder, values));
    }
    let value = state.read.as_ref()?.1.get(name)?;
    (listed.is_none() || value.len() >= MIN_LISTED_BYTES).then(|| value.clone())
}

/// The names the server that started this process lets it take from the file.
fn listed() -> Option<String> {
    std::env::var_os(env::DOTENV_NAMES).map(|names| names.to_string_lossy().into_owned())
}

fn is_listed(listed: &str, name: &str) -> bool {
    listed.split(',').any(|each| each == name)
}

/// Whether a run of a Pipeline that writes to `connector` leaves the file unread.
#[must_use]
pub fn withheld_for(connector: &str) -> bool {
    !state_is_local(connector, None) && !told(&state()).0
}

/// What a message about the unset variable of `reference` adds after naming it.
#[must_use]
pub fn hint(reference: &str) -> String {
    let name = reference.strip_prefix("env:").unwrap_or(reference);
    if listed().is_some_and(|listed| !is_listed(&listed, name)) {
        return format!(
            "The MCP server takes only the names it was started with: start it with `--secret-env {name}`."
        );
    }
    let state = state();
    let (asked, forbidden) = told(&state);
    let has_file = state
        .folder
        .as_ref()
        .is_some_and(|folder| folder.join(FILE).is_file());
    if forbidden {
        "Set it, then run the command again.".to_owned()
    } else if state.shared && !asked && has_file {
        format!(
            "Set it, then run the command again. `.env` is not read while the run's state is not on this machine: pass `--dotenv`, or set {}={ASKED}, to read it.",
            env::DOTENV
        )
    } else {
        "Set it, or write it in the project's `.env`, then run the command again.".to_owned()
    }
}

/// The values `folder/.env` holds for `names`: what a server that starts commands masks in what
/// it answers. Nothing is warned.
#[must_use]
pub fn values_of(folder: &Path, names: &[&str]) -> Vec<String> {
    let Some(Ok(text)) = text_of(&folder.join(FILE)) else {
        return Vec::new();
    };
    let (mut values, _) = parse(&text);
    names
        .iter()
        .filter_map(|name| values.remove(*name))
        .collect()
}

/// The text of the file: `None` when there is none, `Err` when it cannot be read.
fn text_of(path: &Path) -> Option<Result<String, ()>> {
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return None,
        Err(_) => return Some(Err(())),
    };
    let mut text = String::new();
    let read = file.take(MAX_FILE_BYTES + 1).read_to_string(&mut text);
    Some(match read {
        Ok(_) if text.len() as u64 <= MAX_FILE_BYTES => Ok(text),
        _ => Err(()),
    })
}

/// Read the file, saying on stderr what is wrong with it: a line by its number, never its
/// content.
fn load(path: &Path) -> BTreeMap<String, String> {
    let shown = path.display();
    let text = match text_of(path) {
        Some(Ok(text)) => text,
        Some(Err(())) => {
            eprintln!("Warning: {shown} cannot be read as text of at most 1 MiB.");
            return BTreeMap::new();
        }
        None => return BTreeMap::new(),
    };
    if others_can_read(path) {
        eprintln!("Warning: other users can read {shown}; `chmod 600` closes it.");
    }
    let (values, bad) = parse(&text);
    for line in bad {
        eprintln!("Warning: line {line} of {shown} is not NAME=value and is ignored.");
    }
    values
}

#[cfg(unix)]
fn others_can_read(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path).is_ok_and(|file| file.permissions().mode() & 0o044 != 0)
}

#[cfg(not(unix))]
fn others_can_read(_path: &Path) -> bool {
    false
}

/// `NAME=value` lines: empty lines and `#` comments are skipped, a value may be in `"` or `'`,
/// and nothing is expanded or escaped. Also the numbers of the lines that are not that. The last
/// line of a name wins.
fn parse(text: &str) -> (BTreeMap<String, String>, Vec<usize>) {
    let mut values = BTreeMap::new();
    let mut bad = Vec::new();
    for (index, line) in text.trim_start_matches('\u{feff}').lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        match assignment(line) {
            Some((name, value)) => {
                values.insert(name.to_owned(), value.to_owned());
            }
            None => bad.push(index + 1),
        }
    }
    (values, bad)
}

fn assignment(line: &str) -> Option<(&str, &str)> {
    let (name, rest) = line.split_once('=')?;
    let name = name.trim_end();
    let mut bytes = name.bytes();
    let first = bytes.next()?;
    if !(first.is_ascii_alphabetic() || first == b'_')
        || !bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        return None;
    }
    let rest = rest.trim_start();
    let Some(quote) = rest.chars().next().filter(|c| matches!(c, '"' | '\'')) else {
        // A comment starts at a `#` that a space comes before; one inside a value is its own.
        let end = rest
            .match_indices('#')
            .find(|(at, _)| rest[..*at].ends_with([' ', '\t']))
            .map_or(rest.len(), |(at, _)| at);
        return Some((name, rest[..end].trim_end()));
    };
    let (value, after) = rest[1..].split_once(quote)?;
    let after = after.trim_start();
    (after.is_empty() || after.starts_with('#')).then_some((name, value))
}

#[cfg(test)]
#[path = "../../tests/unit/secrets/dotenv/tests.rs"]
mod tests;
