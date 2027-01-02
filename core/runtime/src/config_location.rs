//! The config location of this process: `--config-location`, else `CLYOTE_CONFIG_LOCATION`, else
//! the folder one is in.
//!
//! A folder is read where it is. A version in a bucket or in PostgreSQL is read once, all of it,
//! into a private temporary folder that lives as long as the process: every command of the process
//! reads that one version, and its children are given the same folder ([`pass_to`]), so that a
//! publication in the middle changes nothing for them.
//!
//! Nothing is read before a command looks a name up: a Pipeline given as a file needs no store.
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};
use std::sync::{LazyLock, Mutex, MutexGuard, OnceLock, PoisonError};

use clyote_core::config_versions::{ConfigStore, Publication, StoreError, digest, within_bounds};
use clyote_core::product::env;
use serde_json::{Value, json};

mod address;
pub use address::{
    BucketLocation, DEFAULT_SCHEMA, Location, POSTGRES_PARAMETERS, PostgresLocation,
    can_be_a_folder,
};
pub(crate) use address::{is_reference, names_a_credential};

use crate::exit::EXIT_NOT_STARTED;

pub const LOCATION_INVALID: &str = "CLY-CONFIG-LOCATION-INVALID";
pub const STORE_UNAVAILABLE: &str = "CLY-CONFIG-STORE-UNAVAILABLE";
pub const NOT_PUBLISHED: &str = "CLY-CONFIG-NOT-PUBLISHED";
pub const VERSION_MOVED: &str = "CLY-CONFIG-VERSION-MOVED";
pub const OUTCOME_UNKNOWN: &str = "CLY-CONFIG-OUTCOME-UNKNOWN";
pub const DAMAGED: &str = "CLY-CONFIG-VERSION-DAMAGED";
pub const LOCAL_DESTINATION: &str = "CLY-CONFIG-LOCAL-DESTINATION";

/// What a temporary folder of a version says of itself, for the children that are given it.
const MARKER: &str = ".config-version.json";

/// Why the config was not read or written.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub code: &'static str,
    pub message: String,
}

impl Refusal {
    #[must_use]
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    /// Writes the refusal on standard error, as one JSON object with `json`.
    pub fn say(&self, json: bool) {
        self.say_with(clyote_core::diagnostic_registry::hint(self.code), json);
    }

    /// [`Self::say`] with `action` as what to do, for a case that the action of the code does not
    /// fit.
    pub fn say_with(&self, action: Option<&str>, json: bool) {
        if json {
            let mut said = json!({"code": self.code, "message": self.message});
            if let Some(action) = action {
                said["hint"] = json!(action);
            }
            eprintln!("{said}");
            return;
        }
        let action = action
            .map(|hint| format!("\n  Action: {hint}"))
            .unwrap_or_default();
        eprintln!(
            "{}",
            crate::view::refusal(&format!("{} {}{action}", self.code, self.message))
        );
    }

    /// [`say`](Self::say), and the exit code of a command that did not start.
    #[must_use]
    pub fn exit(&self, json: bool) -> ExitCode {
        self.say(json);
        ExitCode::from(EXIT_NOT_STARTED)
    }
}

/// That `--config-location` names no folder. The text is named when it can be a path.
#[must_use]
pub fn no_folder(path: &Path) -> Refusal {
    let message = if can_be_a_folder(path) {
        format!("the config location {} is not a folder.", path.display())
    } else {
        "the config location is not a folder: an address starts with gs://, s3://, az:// or \
         postgres://."
            .to_owned()
    };
    Refusal::new(LOCATION_INVALID, message)
}

/// `text`, a location as it was written, as a command that is printed gives it: a placeholder
/// stands for one that can hold a credential.
#[must_use]
pub fn shown(text: &str) -> &str {
    if can_be_repeated(text) {
        text
    } else {
        "LOCATION"
    }
}

/// `word` of a command line, a name or an address, as a message gives it: a placeholder stands for
/// one that can hold a credential.
#[must_use]
pub fn shown_word(word: &str) -> &str {
    if names_a_credential(word) {
        "ADDRESS"
    } else {
        word
    }
}

fn can_be_repeated(text: &str) -> bool {
    Location::parse(text).is_ok_and(|location| location.can_be_repeated())
}

/// The refusal of what a store of versions answered, about the location `at`.
#[must_use]
pub fn refusal_of(error: &StoreError, at: &Location) -> Refusal {
    let at = if at.can_be_repeated() {
        at.to_string()
    } else {
        "the config location".to_owned()
    };
    let cli = clyote_core::product::command::CLI;
    match error {
        StoreError::NotPublished => Refusal::new(
            NOT_PUBLISHED,
            format!("nothing is published at {at}: publish it with `{cli} publish config`."),
        ),
        StoreError::NoSuchVersion(number) => Refusal::new(
            NOT_PUBLISHED,
            format!(
                "{at} has no version {number}: `{cli} list config-versions` shows the versions."
            ),
        ),
        StoreError::Moved { current } => Refusal::new(
            VERSION_MOVED,
            format!(
                "version {current} of {at} was made current while this publication was being \
                 prepared: nothing was changed."
            ),
        ),
        StoreError::Unavailable(message) => {
            Refusal::new(STORE_UNAVAILABLE, format!("{at}: {message}"))
        }
        StoreError::Unknown(message) => Refusal::new(OUTCOME_UNKNOWN, format!("{at}: {message}")),
        StoreError::Damaged(what) => {
            Refusal::new(DAMAGED, format!("{at}: {what}. Publish the project again."))
        }
    }
}

/// What the executable gives this module: the stores it holds, which this crate cannot name.
pub struct Hooks {
    /// Opens the store of a bucket or PostgreSQL location.
    pub open: fn(&Location) -> Result<Box<dyn ConfigStore>, Refusal>,
    /// Registers the destination types, which [`local_state_refusal`] reads.
    pub register: fn() -> Result<(), &'static str>,
}

static HOOKS: OnceLock<Hooks> = OnceLock::new();

/// Sets the stores of this executable, once; a later call changes nothing.
pub fn install(hooks: Hooks) {
    let _ = HOOKS.set(hooks);
}

/// The store of `location`.
///
/// # Errors
/// The location is a folder, the build lacks its store, or it cannot be opened.
pub fn open_store(location: &Location) -> Result<Box<dyn ConfigStore>, Refusal> {
    let hooks = HOOKS.get().ok_or_else(|| {
        Refusal::new(
            STORE_UNAVAILABLE,
            format!("this executable reads no config from {location}."),
        )
    })?;
    (hooks.open)(location)
}

/// Which version the files of a temporary folder are.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stamp {
    pub location: String,
    pub version: u64,
    pub digest: String,
}

impl Stamp {
    /// The `config` object of a report.
    #[must_use]
    pub fn to_json(&self) -> Value {
        json!({"location": self.location, "version": self.version, "digest": self.digest})
    }

    fn from_json(value: &Value) -> Option<Self> {
        Some(Self {
            location: value["location"].as_str()?.to_owned(),
            version: value["version"].as_u64()?,
            digest: value["digest"].as_str()?.to_owned(),
        })
    }
}

#[derive(Clone)]
struct Loaded {
    root: PathBuf,
    /// The version, for a temporary folder; a folder location has none.
    stamp: Option<Stamp>,
    /// Whether this process made the folder and removes it.
    owned: bool,
}

#[derive(Default)]
struct State {
    flag: Option<String>,
    ignored: bool,
    quiet: bool,
    loaded: Option<Result<Loaded, Refusal>>,
}

static STATE: LazyLock<Mutex<State>> = LazyLock::new(Mutex::default);

fn state() -> MutexGuard<'static, State> {
    STATE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What `--config-location` said.
pub fn set_flag(flag: Option<String>) {
    state().flag = flag;
}

/// Whether `--config-location` was given.
#[must_use]
pub fn has_flag() -> bool {
    state().flag.is_some()
}

/// Leaves out the line that says where the config came from: `--json` and `--quiet`.
pub fn set_quiet(quiet: bool) {
    state().quiet = quiet;
}

/// The command works on the files of the project: it writes them, so no location applies.
pub fn ignore() {
    state().ignored = true;
}

/// The location that a command suggested to a person has to give as this one did: the flag's, of
/// this process or of the one that started it. The variable needs no option: it is there for the
/// next command too.
fn to_repeat() -> Option<String> {
    let flag = state().flag.clone();
    let said = |name| std::env::var(name).ok().filter(|value| !value.is_empty());
    repeatable(
        flag,
        said(env::CONFIG_LOCATION).as_deref(),
        said(env::CONFIG_LOCATION_OPTION),
    )
}

/// [`to_repeat`] of the flag, the variable and the option of the process that started this one. A
/// command given a file never reads the location, so this is where an address is read before it is
/// printed: one that is refused, or that can hold a credential, is not repeated.
fn repeatable(
    flag: Option<String>,
    variable: Option<&str>,
    passed: Option<String>,
) -> Option<String> {
    match flag {
        Some(flag) => (variable != Some(flag.as_str())).then_some(flag),
        None => passed,
    }
    .filter(|text| can_be_repeated(text))
}

/// The `--config-location` option of a command suggested to a person, with a space before it;
/// nothing where the next command finds the location without it.
#[must_use]
pub fn repeated() -> String {
    option_of(to_repeat().as_deref())
}

fn option_of(location: Option<&str>) -> String {
    location.map_or_else(String::new, |location| {
        format!(
            " --config-location={}",
            crate::pipeline_arg::shell_word(location)
        )
    })
}

/// The location as it was written: the flag, else the variable.
#[must_use]
pub fn setting() -> Option<String> {
    let flag = state().flag.clone();
    flag.or_else(|| {
        std::env::var(env::CONFIG_LOCATION)
            .ok()
            .filter(|value| !value.is_empty())
    })
}

/// The location as it was written, read.
///
/// # Errors
/// The address is refused; the message does not repeat it.
pub fn location() -> Option<Result<Location, Refusal>> {
    setting().map(|text| {
        Location::parse(&text).map_err(|message| Refusal::new(LOCATION_INVALID, message))
    })
}

fn inherited() -> Option<PathBuf> {
    std::env::var_os(env::CONFIG_SNAPSHOT)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

/// Whether names are looked up in a config location, not in the folder one is in.
#[must_use]
pub fn is_set() -> bool {
    // Read in a statement of its own: the guard is dropped before `setting` takes it again.
    let ignored = state().ignored;
    !ignored && (inherited().is_some() || setting().is_some())
}

/// The folder names are looked up in: `None` without a location. The first call reads it.
///
/// # Errors
/// The location cannot be read. Every later call gets the same answer.
pub fn root() -> Result<Option<PathBuf>, Refusal> {
    if !is_set() {
        return Ok(None);
    }
    let held = state().loaded.clone();
    let loaded = match held {
        Some(loaded) => loaded,
        None => {
            let loaded = load();
            state().loaded = Some(loaded.clone());
            loaded
        }
    };
    loaded.map(|loaded| Some(loaded.root))
}

/// The folder of the location, when it was read already.
#[must_use]
pub fn loaded_root() -> Option<PathBuf> {
    match &state().loaded {
        Some(Ok(loaded)) => Some(loaded.root.clone()),
        _ => None,
    }
}

fn load() -> Result<Loaded, Refusal> {
    if let Some(root) = inherited() {
        let stamp = std::fs::read(root.join(MARKER))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .and_then(|value| Stamp::from_json(&value))
            .ok_or_else(|| {
                Refusal::new(
                    LOCATION_INVALID,
                    format!(
                        "{} names no folder of a config version: unset it.",
                        env::CONFIG_SNAPSHOT
                    ),
                )
            })?;
        return Ok(Loaded {
            root,
            stamp: Some(stamp),
            owned: false,
        });
    }
    let Some(location) = location() else {
        return Err(Refusal::new(LOCATION_INVALID, "no config location is set."));
    };
    let location = location?;
    let quiet = state().quiet;
    let loaded = read_location(&location)?;
    if !quiet {
        let version = loaded.stamp.as_ref().map_or_else(String::new, |stamp| {
            format!(
                " (version {}, digest {})",
                stamp.version,
                short(&stamp.digest)
            )
        });
        eprintln!("Using config from {location}{version}.");
    }
    Ok(loaded)
}

/// The folder of `location`: its own, or a temporary copy of its current version.
fn read_location(location: &Location) -> Result<Loaded, Refusal> {
    match location {
        Location::Folder(folder) => folder_at(folder),
        Location::Bucket(_) | Location::Postgres(_) => {
            let publication = open_store(location)?
                .read(None)
                .map_err(|error| refusal_of(&error, location))?;
            snapshot(location, &publication)
        }
    }
}

/// One reading of a location, apart from the one of the process: a server that answers for a long
/// time reads once for each request, and so sees each publication.
pub struct Reading {
    loaded: Loaded,
}

impl Reading {
    /// Reads `location`.
    ///
    /// # Errors
    /// The location cannot be read.
    pub fn of(location: &Location) -> Result<Self, Refusal> {
        read_location(location).map(|loaded| Self { loaded })
    }

    /// The folder that holds what was read.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.loaded.root
    }

    /// The version that was read, when the location keeps versions.
    #[must_use]
    pub fn stamp(&self) -> Option<&Stamp> {
        self.loaded.stamp.as_ref()
    }

    /// The folder this reading made and removes, when the location keeps versions.
    #[must_use]
    pub fn temporary(&self) -> Option<&Path> {
        self.loaded.owned.then_some(self.loaded.root.as_path())
    }

    /// Gives a child process what was read.
    pub fn pass_to(&self, command: &mut Command) {
        pass(&self.loaded, command);
    }
}

impl Drop for Reading {
    fn drop(&mut self) {
        remove(&self.loaded);
    }
}

fn remove(loaded: &Loaded) {
    if loaded.owned {
        let _ = std::fs::remove_dir_all(&loaded.root);
    }
}

fn pass(loaded: &Loaded, command: &mut Command) {
    if loaded.stamp.is_some() {
        command.env(env::CONFIG_SNAPSHOT, &loaded.root);
    } else {
        command.env(env::CONFIG_LOCATION, &loaded.root);
    }
}

/// The first twelve characters of a digest, as a line for people shows it.
#[must_use]
pub fn short(digest: &str) -> &str {
    digest.get(..12).unwrap_or(digest)
}

fn folder_at(folder: &Path) -> Result<Loaded, Refusal> {
    let root = folder.canonicalize().map_err(|_| no_folder(folder))?;
    if !root.is_dir() {
        return Err(no_folder(folder));
    }
    if !root.join("pipelines").is_dir() && !root.join("manifests").is_dir() {
        return Err(Refusal::new(
            LOCATION_INVALID,
            format!(
                "the config location {} holds no pipelines/ and no manifests/: give the folder of \
                 a project.",
                folder.display()
            ),
        ));
    }
    Ok(Loaded {
        root,
        stamp: None,
        owned: false,
    })
}

/// Writes the files of a version into a private temporary folder, read-only.
fn snapshot(location: &Location, publication: &Publication) -> Result<Loaded, Refusal> {
    if !within_bounds(&publication.files)
        || digest(&publication.files) != publication.version.digest
    {
        return Err(refusal_of(
            &StoreError::Damaged("the files are not the ones of the version's digest"),
            location,
        ));
    }
    let stamp = Stamp {
        location: location.to_string(),
        version: publication.version.number,
        digest: publication.version.digest.clone(),
    };
    let failed = |_| {
        Refusal::new(
            STORE_UNAVAILABLE,
            "cannot write the private temporary copy of the config.",
        )
    };
    let name = format!(
        "{}-config-{}",
        clyote_core::product::NAME,
        uuid::Uuid::new_v4()
    );
    let root = std::env::temp_dir().join(name);
    private_folder(&root).map_err(failed)?;
    // With every link resolved, so that a file of it compares as one of it.
    let root = root.canonicalize().map_err(failed)?;
    let loaded = Loaded {
        root,
        stamp: Some(stamp.clone()),
        owned: true,
    };
    let written = publication
        .files
        .iter()
        .map(|(path, bytes)| (path.as_str(), bytes.clone()))
        .chain([(MARKER, stamp.to_json().to_string().into_bytes())])
        .try_for_each(|(path, bytes)| read_only_file(&loaded.root.join(path), &bytes));
    if let Err(error) = written {
        let _ = std::fs::remove_dir_all(&loaded.root);
        return Err(failed(error));
    }
    Ok(loaded)
}

fn private_folder(path: &Path) -> std::io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(path)
}

fn read_only_file(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    if let Some(folder) = path.parent() {
        std::fs::create_dir_all(folder)?;
    }
    std::fs::write(path, bytes)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o400))?;
    }
    Ok(())
}

/// Forgets what was read and removes the temporary folder this process made. A server calls it
/// before each request, so that each reads the current version.
pub fn forget() {
    let loaded = state().loaded.take();
    if let Some(Ok(loaded)) = loaded {
        remove(&loaded);
    }
}

/// [`forget`] when the value goes: the executable holds one for as long as it runs.
#[must_use = "the temporary folder is removed when this value goes"]
#[derive(Default)]
pub struct Cleanup;

impl Drop for Cleanup {
    fn drop(&mut self) {
        forget();
    }
}

/// The version the Pipeline at `path` is of, when it is a file of a temporary folder of one.
#[must_use]
pub fn stamp_of(path: &Path) -> Option<Stamp> {
    // A child that was given the folder and the file in it has looked no name up.
    if loaded_root().is_none() && inherited().is_some_and(|root| path.starts_with(root)) {
        let _ = root();
    }
    match &state().loaded {
        Some(Ok(loaded)) if path.starts_with(&loaded.root) => loaded.stamp.clone(),
        _ => None,
    }
}

/// Gives a child of this process the config this process read: the temporary folder of its
/// version, or the folder of a folder location. The option it repeats is the one this process
/// repeats, and never one that this process was given and does not.
pub fn pass_to(command: &mut Command) {
    pass_option(to_repeat(), command);
    let loaded = match &state().loaded {
        Some(Ok(loaded)) => loaded.clone(),
        _ => return,
    };
    pass(&loaded, command);
}

fn pass_option(location: Option<String>, command: &mut Command) {
    match location {
        Some(location) => command.env(env::CONFIG_LOCATION_OPTION, location),
        None => command.env_remove(env::CONFIG_LOCATION_OPTION),
    };
}

/// The refusal of a Pipeline of a published version that writes, or keeps its records, on this
/// machine's disk: beside its file, which is a temporary copy that the process removes.
#[must_use]
pub fn local_state_refusal(pipeline: &Path) -> Option<Refusal> {
    let stamp = stamp_of(pipeline)?;
    if let Some(hooks) = HOOKS.get() {
        (hooks.register)().ok()?;
    }
    let document = clyote_core::read_document_value(pipeline, "pipeline").ok()?;
    let kind = local_destination(&document)?;
    Some(Refusal::new(
        LOCAL_DESTINATION,
        format!(
            "a pipeline read from {} cannot use `{kind}`, which writes to this machine's disk: \
             its folder is a temporary copy. Run it from the project folder.",
            stamp.location
        ),
    ))
}

/// The first destination type of `value` that writes to this machine: of a `destination` block,
/// or of its `control` block, wherever in the document it is.
#[must_use]
pub fn local_destination(value: &Value) -> Option<String> {
    use clyote_core::destinations::{CONTROL_FIELD, catalog_entry, keeps_control_on_this_machine};
    match value {
        Value::Object(map) => map.iter().find_map(|(key, child)| {
            let named = (key == "destination")
                .then(|| child["manifest"].as_str())
                .flatten()
                .and_then(catalog_entry)
                .map(|entry| entry.connector);
            let control = (key == "destination")
                .then(|| child["config"][CONTROL_FIELD]["type"].as_str())
                .flatten()
                .map(str::to_owned);
            named
                .into_iter()
                .chain(control)
                .find(|kind| keeps_control_on_this_machine(kind))
                .or_else(|| local_destination(child))
        }),
        Value::Array(items) => items.iter().find_map(local_destination),
        _ => None,
    }
}

#[cfg(test)]
#[path = "../tests/unit/config_location/tests.rs"]
mod tests;
