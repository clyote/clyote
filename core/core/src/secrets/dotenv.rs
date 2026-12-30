//! `.env` of the project folder: where a command finds the value of an `env:NAME` reference
//! whose variable the process does not have.
//!
//! It is read whatever the destination or the place of the run's state. Which names were taken is
//! kept until the surface says them in one line ([`unsaid`]), so that a `.env` in the folder of a
//! scheduled job shows in its log.
//!
//! Every read of an `env:` reference passes here, so no command can forget the file. A value is
//! handed to the reference that asked for it and to nothing else: no line enters the process
//! environment, so none reaches a child, a setting of this program or another reference. A
//! variable that is set wins, even when it is empty.
//!
//! `clyote serve` never reads it, and `CLYOTE_DOTENV=off` keeps every command from it.
//!
//! A process that `clyote mcp` starts takes only the names the server was started with
//! (`--secret-env`): an agent writes both the name and the address a key is sent to.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex, MutexGuard, Once, PoisonError};

use crate::home::Folders;
use crate::product::env;

/// The file, in the project folder.
pub const FILE: &str = ".env";
const MAX_FILE_BYTES: u64 = 1 << 20;
/// The shortest value a server's child takes: a shorter one could not be masked.
pub const MIN_LISTED_BYTES: usize = 6;
/// What `CLYOTE_DOTENV` says to a process, and so to the children it starts.
const NEVER: &str = "off";
/// The word that asked for the file where it was once left unread: accepted, and changes nothing.
const ASKED: &str = "always";
/// Other ways a person writes [`NEVER`].
const ALSO_NEVER: [&str; 4] = ["0", "false", "no", "never"];

#[derive(Default)]
struct State {
    folder: Option<PathBuf>,
    /// A second folder, for the names the first does not hold: see [`pin_for_source`].
    also: Option<PathBuf>,
    /// The folder was named by the command: a Pipeline loaded from another place keeps it.
    pinned: bool,
    forbidden: bool,
    /// What each file read holds, by its folder.
    read: BTreeMap<PathBuf, BTreeMap<String, String>>,
    /// The file each name was found in.
    found: BTreeMap<String, PathBuf>,
    /// What was taken from a file, and what of it is still to be said.
    taken: BTreeSet<(PathBuf, String)>,
    unsaid: BTreeMap<PathBuf, BTreeSet<String>>,
    /// What a person typed for a variable, kept by this process alone.
    given: BTreeMap<String, String>,
}

static STATE: LazyLock<Mutex<State>> = LazyLock::new(Mutex::default);

fn state() -> MutexGuard<'static, State> {
    STATE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The configuration directory: see [`crate::home`].
#[must_use]
pub fn config_root() -> PathBuf {
    crate::home::config_root()
}

/// The folders whose `.env` is masked as that of the configuration directory: see
/// [`Folders::env_folders`].
#[must_use]
pub fn config_env_folders() -> Vec<PathBuf> {
    Folders::of_process().env_folders()
}

/// Where the `.env` of the bundle at `root` is: in `root`, and for the bundle of the
/// configuration directory in that directory.
fn folder_of_bundle(root: &Path) -> PathBuf {
    Folders::of_process()
        .env_folder_of(root)
        .unwrap_or_else(|| root.to_path_buf())
}

/// The `.env` of the bundle at `root`.
#[must_use]
pub fn file_of(root: &Path) -> PathBuf {
    folder_of_bundle(root).join(FILE)
}

/// Forget what was read: the file may have been written since.
pub fn reread() {
    state().read.clear();
}

/// A Pipeline of the bundle at `root` was read from a file. A Pipeline that the program builds in
/// memory, such as the one of a stage's output table, never calls this: it has no folder of its own.
pub(crate) fn pipeline_of(root: Option<&Path>) {
    let folder = root.map(folder_of_bundle);
    let mut state = state();
    if !state.pinned {
        state.folder = folder;
    }
}

/// A manifest was read, with or without a Pipeline: with none yet, its bundle is the project.
pub fn manifest_at(manifest: &Path) {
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

/// A source is read with no Pipeline by a command in `here`: the `.env` is the one of `here`. With
/// `own_too`, where there is no project, the one of the configuration directory holds the names
/// that of `here` does not.
pub fn pin_for_source(here: &Path, own_too: bool) {
    let absolute = |root: &Path| std::path::absolute(root).ok();
    let folder = absolute(here).map(|root| folder_of_bundle(&root));
    let also = if own_too {
        absolute(&config_root()).filter(|also| Some(also) != folder.as_ref())
    } else {
        None
    };
    let mut state = state();
    state.folder = folder;
    state.also = also;
    state.pinned = true;
}

/// This process serves requests: neither it nor a child reads the file.
pub fn forbid() {
    state().forbidden = true;
}

/// What a child process gets in `CLYOTE_DOTENV`, when this process reads no file.
#[must_use]
pub fn passed_on() -> Option<&'static str> {
    forbidden(&state()).then_some(NEVER)
}

/// Whether the file is never read.
fn forbidden(state: &State) -> bool {
    state.forbidden || !reads(&std::env::var(env::DOTENV).unwrap_or_default())
}

/// Whether a value of `CLYOTE_DOTENV` lets the file be read. The letter case is not told apart.
/// A word that is none of those known leaves the file unread, and is said once: it may have been
/// meant as `off`.
fn reads(value: &str) -> bool {
    static SAID: Once = Once::new();
    let word = value.trim().to_ascii_lowercase();
    if word.is_empty() || word == ASKED {
        return true;
    }
    if word != NEVER && !ALSO_NEVER.contains(&word.as_str()) {
        SAID.call_once(|| {
            eprintln!(
                "Warning: {} takes `{NEVER}` or `{ASKED}`; it holds another word, so `.env` is not read.",
                env::DOTENV
            );
        });
    }
    false
}

/// The person typed `value` for `variable`: an `env:` reference finds it while this process lives.
/// Nothing is written. A child of this command gets it only by [`typed_values`].
pub fn given(variable: &str, value: &str) {
    state().given.insert(variable.to_owned(), value.to_owned());
}

/// Drop what [`given`] took: the person went back over the question.
pub fn forget(variable: &str) {
    state().given.remove(variable);
}

/// The folder whose `.env` takes a key a person wants kept: that of the folder of one's own for a
/// source read with no project, else that of the project. `None` where no file is read.
#[must_use]
pub fn writes_to() -> Option<PathBuf> {
    let state = state();
    if forbidden(&state) {
        return None;
    }
    state.also.clone().or_else(|| state.folder.clone())
}

/// What a person typed, for the children of the command that was given it: each variable and its
/// value.
#[must_use]
pub fn typed_values() -> Vec<(String, String)> {
    state()
        .given
        .iter()
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}

/// The value the `.env` of the project holds for `name`, when the file is read at all. A server's
/// child takes no value shorter than [`MIN_LISTED_BYTES`].
pub(super) fn value(name: &str) -> Option<String> {
    if let Some(value) = state().given.get(name) {
        return Some(value.clone());
    }
    held(name).filter(|value| listed().is_none() || value.len() >= MIN_LISTED_BYTES)
}

/// What the file holds for `name`, when it is read at all and the name may be taken.
fn held(name: &str) -> Option<String> {
    let listed = listed();
    // Before the file is opened, so that nothing tells whether it holds an unlisted name.
    if listed
        .as_deref()
        .is_some_and(|listed| !is_listed(listed, name))
    {
        return None;
    }
    let mut state = state();
    if forbidden(&state) {
        return None;
    }
    let folders: Vec<PathBuf> = state.folder.iter().chain(&state.also).cloned().collect();
    for folder in folders {
        let file = folder.join(FILE);
        let value = state
            .read
            .entry(folder)
            .or_insert_with(|| load(&file))
            .get(name)
            .cloned();
        if value.is_some() {
            state.found.insert(name.to_owned(), file);
            return value;
        }
    }
    None
}

/// The value of `name` was used, and the process had no such variable: where it came from a file,
/// that is said once.
pub(super) fn took(name: &str) {
    let mut state = state();
    if state.given.contains_key(name) {
        return;
    }
    let Some(file) = state.found.get(name).cloned() else {
        return;
    };
    if state.taken.insert((file.clone(), name.to_owned())) {
        state
            .unsaid
            .entry(file)
            .or_default()
            .insert(name.to_owned());
    }
}

/// The names taken from each file since the last call, for the line that says them. No value
/// leaves this function.
#[must_use]
pub fn unsaid() -> Vec<(PathBuf, Vec<String>)> {
    std::mem::take(&mut state().unsaid)
        .into_iter()
        .map(|(file, names)| (file, names.into_iter().collect()))
        .collect()
}

/// The names the server that started this process lets it take from the file.
fn listed() -> Option<String> {
    std::env::var_os(env::DOTENV_NAMES).map(|names| names.to_string_lossy().into_owned())
}

fn is_listed(listed: &str, name: &str) -> bool {
    listed.split(',').any(|each| each == name)
}

/// What a message about the unset variable of `reference` adds after naming it.
#[must_use]
pub fn hint(reference: &str) -> String {
    hint_for(&[reference])
}

/// [`hint`] for the variables of several references, said once when it is the same for all.
#[must_use]
pub fn hint_for(references: &[&str]) -> String {
    let several = references.len() > 1;
    let mut said: Vec<(&str, String)> = Vec::new();
    for reference in references {
        let name = super::named_variable(reference).unwrap_or(reference);
        let text = hint_of(name, several);
        if !said.iter().any(|(_, each)| *each == text) {
            said.push((name, text));
        }
    }
    match said.as_slice() {
        [(_, one)] => one.clone(),
        several => several
            .iter()
            .map(|(name, text)| format!("{name}: {text}"))
            .collect::<Vec<_>>()
            .join(" "),
    }
}

fn hint_of(name: &str, several: bool) -> String {
    if listed().is_some_and(|listed| !is_listed(&listed, name)) {
        return format!(
            "The MCP server takes only the names it was started with: start it with `--secret-env {name}`."
        );
    }
    let it = if several { "them" } else { "it" };
    // A variable that is set wins over `.env`, even when it is empty.
    let blank = |value: &str| value.trim().is_empty();
    if std::env::var_os(name).is_some_and(|value| blank(&value.to_string_lossy())) {
        return format!(
            "{name} is set and empty, and a variable that is set wins over `.env`: give it the value or unset it, then run the command again."
        );
    }
    // Before the lock below: this reads the file.
    let in_file = held(name);
    let empty_line = in_file.as_deref().is_some_and(blank);
    let too_short = listed().is_some()
        && in_file.is_some_and(|value| !blank(&value) && value.len() < MIN_LISTED_BYTES);
    if too_short {
        return format!(
            "`.env` holds {name} with fewer than {MIN_LISTED_BYTES} bytes, which the MCP server does not take, as it could not mask it."
        );
    }
    if forbidden(&state()) {
        format!("Set {it}, then run the command again.")
    } else if empty_line {
        format!(
            "`.env` holds {name} with no value: write the value there, then run the command again."
        )
    } else {
        format!("Set {it}, or write {it} in the project's `.env`, then run the command again.")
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

/// Why the file that is there is not read.
#[derive(Debug, PartialEq, Eq)]
enum Unread {
    /// A directory, a pipe or a device: opening a pipe would wait for a writer.
    NotAFile,
    /// It cannot be looked at, opened or read.
    Refused(std::io::ErrorKind),
    TooLarge,
    NotText,
}

/// The text of the file: `None` when there is none, `Err` when it is not read.
fn text_of(path: &Path) -> Option<Result<String, Unread>> {
    let refused = |error: std::io::Error| match error.kind() {
        std::io::ErrorKind::NotFound => None,
        kind => Some(Err(Unread::Refused(kind))),
    };
    // Looked at before it is opened.
    match std::fs::metadata(path) {
        Ok(found) if !found.is_file() => return Some(Err(Unread::NotAFile)),
        Ok(_) => {}
        Err(error) => return refused(error),
    }
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) => return refused(error),
    };
    let mut bytes = Vec::new();
    if let Err(error) = file.take(MAX_FILE_BYTES + 1).read_to_end(&mut bytes) {
        return refused(error);
    }
    if bytes.len() as u64 > MAX_FILE_BYTES {
        return Some(Err(Unread::TooLarge));
    }
    Some(String::from_utf8(bytes).map_err(|_| Unread::NotText))
}

/// Read the file, saying on stderr what is wrong with it: a line by its number, never its
/// content.
fn load(path: &Path) -> BTreeMap<String, String> {
    let shown = path.display();
    let text = match text_of(path) {
        Some(Ok(text)) => text,
        Some(Err(why)) => {
            eprintln!(
                "Warning: {shown} {}",
                match why {
                    Unread::NotAFile => "is not a regular file, so it is not read.".to_owned(),
                    Unread::Refused(std::io::ErrorKind::PermissionDenied) =>
                        "cannot be opened: permission denied. `chmod 600` lets its owner read it."
                            .to_owned(),
                    Unread::Refused(kind) => format!("cannot be read: {kind}."),
                    Unread::TooLarge => "is larger than 1 MiB, so it is not read.".to_owned(),
                    Unread::NotText => "is not UTF-8 text, so it is not read.".to_owned(),
                }
            );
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
