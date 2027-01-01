//! `clyote mcp install` and `remove`: add this server to an agent client, and write the agent
//! files that teach it the product. Experimental.
//!
//! A client that has a command for it is changed with that command, which is shown first; any
//! other file is edited in one step, with every other entry and every comment kept.
//! Nothing is written but the client's own configuration file and, with `--project`, the agent
//! files of the client.
mod clients;
mod files;
mod jsonc;
#[cfg(all(test, unix))]
mod tests;
mod toml;

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use clap::{Args, ValueEnum};
use clyote_core::product;
use clyote_runtime::config_location::{Location, can_be_a_folder, no_folder};
use clyote_runtime::exit::{EXIT_FAILURE, EXIT_NOT_STARTED, EXIT_SUCCESS};
use serde_json::{Value, json};

use crate::confine::{ARGUMENT_INVALID, Workdir, too_broad};
use crate::{
    AUDIT_LOG_EXPOSED, AUDIT_LOG_REQUIRED, NOT_A_REFERENCE, ServerOptions, WORKDIR_INVALID,
    WORKSPACE_FOLDER, guard, needs_workdir,
};
pub(crate) use clients::Client;
use clients::{Comments, Config, Entry, Scope, starts_this_server};

const CLIENT_NOT_FOUND: &str = "CLY-MCP-CLIENT-NOT-FOUND";
const CONFIG_UNEDITABLE: &str = "CLY-MCP-CLIENT-CONFIG-UNEDITABLE";
const CONFLICT: &str = "CLY-MCP-INSTALL-CONFLICT";
const COMMAND_FAILED: &str = "CLY-MCP-CLIENT-COMMAND-FAILED";
/// How long a client's own command may take.
const COMMAND_DEADLINE: Duration = Duration::from_secs(60);
/// How long the entry is waited for once the command ended: an editor may hand the writing to the
/// window that is open. A made-up client of a test writes before it ends.
const READ_BACK_WAIT: Duration = Duration::from_millis(if cfg!(test) { 200 } else { 5_000 });
/// The most of a client's standard error that is kept.
const MAX_SAID_BYTES: usize = 8 * 1024;

#[derive(Args)]
pub(crate) struct Where {
    /// The name of the entry in the client's configuration.
    #[arg(long, value_name = "NAME", default_value = product::NAME)]
    name: String,
    /// Configure the project in the current directory instead of the user.
    #[arg(long, conflicts_with = "user")]
    project: bool,
    /// Configure every project of this user. The default.
    #[arg(long)]
    user: bool,
    /// Say what would change, and write nothing.
    #[arg(long)]
    plan: bool,
    /// Replace or remove an entry or an agent file that differs from what this command writes.
    #[arg(long)]
    force: bool,
}

impl Where {
    fn scope(&self) -> Scope {
        if self.project {
            Scope::Project
        } else {
            Scope::User
        }
    }
}

#[derive(Args)]
pub(crate) struct Install {
    /// The client to configure. Without one, list the clients found on this machine.
    #[arg(value_name = "CLIENT")]
    client: Option<Client>,
    #[command(flatten)]
    at: Where,
    /// With --force: replace the entry, and keep an agent file that differs from this version.
    #[arg(long = "keep-agent-files")]
    keep_agent_files: bool,
    #[command(flatten)]
    server: ServerOptions,
}

#[derive(Args)]
pub(crate) struct Remove {
    /// The client to configure.
    #[arg(value_name = "CLIENT")]
    client: Client,
    #[command(flatten)]
    at: Where,
}

/// The machine the installer works on.
pub(crate) struct Host {
    home: Option<PathBuf>,
    cwd: PathBuf,
    /// The executable that is running.
    exe: PathBuf,
    /// Where a copy of a file is kept while a client's command changes it.
    temporary: PathBuf,
    env: BTreeMap<OsString, OsString>,
    macos: bool,
    windows: bool,
}

impl Host {
    pub(crate) fn current() -> std::io::Result<Self> {
        let env: BTreeMap<OsString, OsString> = std::env::vars_os().collect();
        let variable = |name: &str| {
            env.get(&OsString::from(name))
                .filter(|value| !value.is_empty())
                .map(PathBuf::from)
        };
        Ok(Self {
            home: variable("HOME").or_else(|| variable("USERPROFILE")),
            cwd: std::env::current_dir()?,
            exe: std::env::current_exe()?,
            temporary: std::env::temp_dir(),
            macos: cfg!(target_os = "macos"),
            windows: cfg!(windows),
            env,
        })
    }

    fn directory(&self, variable: &str) -> Option<PathBuf> {
        self.env
            .get(&OsString::from(variable))
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
    }

    /// The first executable of this name on `PATH`.
    fn which(&self, name: &str) -> Option<PathBuf> {
        let path = self.env.get(&OsString::from("PATH"))?;
        let extensions: &[&str] = if self.windows {
            &[".exe", ".cmd", ".bat"]
        } else {
            &[""]
        };
        std::env::split_paths(path)
            .filter(|directory| directory.is_absolute())
            .flat_map(|directory| {
                extensions
                    .iter()
                    .map(move |extension| directory.join(format!("{name}{extension}")))
            })
            .find(|candidate| runnable(candidate))
    }
}

fn runnable(path: &Path) -> bool {
    let Ok(metadata) = std::fs::metadata(path) else {
        return false;
    };
    #[cfg(unix)]
    let executable = {
        use std::os::unix::fs::PermissionsExt;
        metadata.permissions().mode() & 0o111 != 0
    };
    #[cfg(not(unix))]
    let executable = true;
    metadata.is_file() && executable
}

#[derive(Debug)]
pub(crate) struct Failure {
    code: &'static str,
    message: String,
    /// The configuration for the person to add by hand.
    show: Option<String>,
}

impl Failure {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            show: None,
        }
    }
}

/// What a command did: the lines for a person and the same as one object.
#[derive(Debug)]
pub(crate) struct Outcome {
    lines: Vec<String>,
    value: Value,
}

pub(crate) fn run_install(command: &Install, json: bool) -> ExitCode {
    finish(
        Host::current()
            .map_err(unknown_host)
            .and_then(|host| install(&host, command)),
        json,
    )
}

pub(crate) fn run_remove(command: &Remove, json: bool) -> ExitCode {
    finish(
        Host::current()
            .map_err(unknown_host)
            .and_then(|host| remove(&host, command)),
        json,
    )
}

fn unknown_host(error: std::io::Error) -> Failure {
    Failure::new(
        WORKDIR_INVALID,
        format!("the current directory or this executable cannot be found: {error}."),
    )
}

fn finish(result: Result<Outcome, Failure>, json: bool) -> ExitCode {
    match result {
        Ok(outcome) => {
            if json {
                clyote_runtime::outln!("{}", outcome.value);
            } else {
                clyote_runtime::outln!("{}", outcome.lines.join("\n"));
            }
            ExitCode::from(EXIT_SUCCESS)
        }
        Err(failure) => {
            if json {
                let mut value = json!({"code": failure.code, "message": failure.message});
                if let Some(show) = &failure.show {
                    value["configuration"] = Value::from(show.as_str());
                }
                eprintln!("{value}");
            } else {
                eprintln!("{}: {}", failure.code, failure.message);
                if let Some(show) = &failure.show {
                    eprintln!("{show}");
                }
            }
            ExitCode::from(if failure.code == COMMAND_FAILED {
                EXIT_FAILURE
            } else {
                EXIT_NOT_STARTED
            })
        }
    }
}

fn check_name(name: &str) -> Result<(), Failure> {
    let allowed = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '-';
    if (1..=64).contains(&name.len()) && name.chars().all(allowed) {
        return Ok(());
    }
    Err(Failure::new(
        ARGUMENT_INVALID,
        "--name takes 1 to 64 letters, digits, `-` or `_`.",
    ))
}

fn text_of(path: &Path) -> Result<String, Failure> {
    path.to_str().map(str::to_owned).ok_or_else(|| {
        Failure::new(
            ARGUMENT_INVALID,
            format!(
                "{} is not UTF-8, so it cannot be written to a file.",
                path.display()
            ),
        )
    })
}

/// The program a client starts: the name when `PATH` finds this very executable by it, its full
/// path otherwise.
fn program(host: &Host) -> Result<(String, Vec<String>), Failure> {
    let alone = host
        .exe
        .file_stem()
        .is_some_and(|stem| stem == product::binary::MCP);
    let (name, args) = if alone {
        (product::binary::MCP, Vec::new())
    } else {
        (product::binary::CLI, vec!["mcp".to_owned()])
    };
    let same =
        |found: PathBuf| std::fs::canonicalize(found).ok() == std::fs::canonicalize(&host.exe).ok();
    let command = if host.which(name).is_some_and(same) {
        name.to_owned()
    } else {
        text_of(&host.exe)?
    };
    Ok((command, args))
}

fn entry(host: &Host, client: Client, command: &Install) -> Result<Entry, Failure> {
    let options = &command.server;
    let scope = command.at.scope();
    let (program, mut args) = program(host)?;
    let mut push = |flag: &str, value: &str| {
        args.push(flag.to_owned());
        args.push(value.to_owned());
    };
    let mut workdir = None;
    if let Some(given) = &options.workdir {
        let root = Workdir::open(&host.cwd.join(given)).ok_or_else(|| {
            Failure::new(
                WORKDIR_INVALID,
                format!("--workdir {} is not a directory.", given.display()),
            )
        })?;
        if too_broad(root.root(), host.home.as_deref()) {
            return Err(Failure::new(
                WORKDIR_INVALID,
                "--workdir cannot be your home directory or `/`. Give it a project directory.",
            ));
        }
        push("--workdir", &text_of(root.root())?);
        workdir = Some(root);
    } else if !options.allow_effects && client.spec().open_folder.contains(&scope) {
        push("--workdir", WORKSPACE_FOLDER);
    }
    if options.allow_effects {
        let Some(root) = &workdir else {
            return Err(Failure::new(
                WORKDIR_INVALID,
                needs_workdir(options.audit_log.is_some()),
            ));
        };
        let Some(log) = &options.audit_log else {
            return Err(Failure::new(
                AUDIT_LOG_REQUIRED,
                "--allow-effects needs --audit-log FILE, so that every call is recorded.",
            ));
        };
        let log = Workdir::resolve(&root.root().join(log)).ok_or_else(|| {
            Failure::new(
                ARGUMENT_INVALID,
                format!("--audit-log {} cannot be resolved.", log.display()),
            )
        })?;
        if log.starts_with(root.root()) {
            return Err(Failure::new(
                AUDIT_LOG_EXPOSED,
                format!(
                    "--audit-log {} lies inside the working directory, which a tool can change. Put it elsewhere.",
                    log.display()
                ),
            ));
        }
        args.push("--allow-effects".to_owned());
        args.push("--audit-log".to_owned());
        args.push(text_of(&log)?);
    } else if let Some(log) = &options.audit_log {
        args.push("--audit-log".to_owned());
        args.push(text_of(&host.cwd.join(log))?);
    }
    for path in &options.allow_pipeline {
        args.push("--allow-pipeline".to_owned());
        args.push(text_of(path)?);
    }
    for place in &options.allow_destination_location {
        args.push("--allow-destination-location".to_owned());
        args.push(place.clone());
    }
    if options.max_destructive_calls != guard::DEFAULT_MAX_DESTRUCTIVE {
        args.push("--max-destructive-calls".to_owned());
        args.push(options.max_destructive_calls.to_string());
    }
    if let Some(location) = &options.config_location {
        args.push("--config-location".to_owned());
        // A folder is named from where the entry is written, as `--workdir` is.
        args.push(match address(host, location)? {
            Location::Folder(folder) => text_of(&host.cwd.join(folder))?,
            _ => location.clone(),
        });
    }
    if let Some(location) = &options.publish_to {
        address(host, location)?;
        args.push("--publish-to".to_owned());
        args.push(location.clone());
    }
    let mut env_names = Vec::new();
    for (flag, names) in [
        ("--secret-env", &options.secret_env),
        ("--pass-env", &options.pass_env),
    ] {
        for name in names {
            if !is_variable_name(name) {
                return Err(Failure::new(ARGUMENT_INVALID, not_a_name(flag)));
            }
            args.push(flag.to_owned());
            args.push(name.clone());
            env_names.push(name.clone());
        }
    }
    for reference in &options.secret_ref {
        if !guard::names_a_store(reference) {
            return Err(Failure::new(ARGUMENT_INVALID, NOT_A_REFERENCE.to_owned()));
        }
        args.push("--secret-ref".to_owned());
        args.push(reference.clone());
    }
    Ok(Entry {
        command: program,
        args,
        env_names,
        effects: options.allow_effects,
    })
}

/// The location `text`, which an entry holds as it is written. It is never written with a
/// password: the address is refused here as the server refuses it, and so is a text that is no
/// address and cannot be the path of a folder.
fn address(host: &Host, text: &str) -> Result<Location, Failure> {
    let refused = |message: String| Failure::new(ARGUMENT_INVALID, message);
    match Location::parse(text).map_err(|message| refused(message.to_owned()))? {
        Location::Folder(folder)
            if !can_be_a_folder(&folder) && !host.cwd.join(&folder).is_dir() =>
        {
            Err(refused(no_folder(&folder).message))
        }
        location => Ok(location),
    }
}

/// Whether `text` is written as the name of a variable. `NAME=value`, a value in the place of a
/// name, is not.
pub(crate) fn is_variable_name(text: &str) -> bool {
    text.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && text.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// What `--secret-env` and `--pass-env` say of an argument that is no name. It quotes no byte of
/// the argument, which can hold the value itself.
pub(crate) fn not_a_name(flag: &str) -> String {
    format!("{flag} takes the name of a variable, never its value.")
}

/// A command line as a person would type it.
fn shown(program: &str, args: &[String]) -> String {
    let word = |text: &str| {
        let plain = !text.is_empty()
            && text
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "-_./=:@".contains(c));
        if plain {
            text.to_owned()
        } else {
            format!("'{}'", text.replace('\'', "'\\''"))
        }
    };
    std::iter::once(program)
        .chain(args.iter().map(String::as_str))
        .map(word)
        .collect::<Vec<_>>()
        .join(" ")
}

/// The text to add to the client's file by hand.
fn snippet(client: Client, config: &Config, name: &str, entry: &Entry) -> String {
    match config.servers {
        Some(keys) => {
            let mut value = json!({ name: client.value(entry) });
            for key in keys.iter().rev() {
                value = json!({ *key: value });
            }
            serde_json::to_string_pretty(&value).unwrap_or_default()
        }
        None => {
            let lines: Vec<String> = Client::toml_values(entry)
                .into_iter()
                .map(|(key, value)| format!("{key} = {value}"))
                .collect();
            format!("[mcp_servers.{name}]\n{}", lines.join("\n"))
        }
    }
}

/// An entry as a file holds it: the program, its arguments and the variables it forwards.
type Present = (String, Vec<String>, Vec<String>);

/// The entry `name` in `text`.
fn current(config: &Config, text: Option<&str>, name: &str) -> Result<Option<Present>, Failure> {
    let Some(text) = text else {
        return Ok(None);
    };
    let read = match config.servers {
        Some(keys) => {
            let mut path = keys.to_vec();
            path.push(name);
            jsonc::get(text, &path).map(|value| value.as_ref().map(Client::read_value))
        }
        None => toml::get(text, name)
            .map(|table| table.map(|table| (table.command, table.args, table.env_vars))),
    };
    read.map_err(|why| uneditable(config, why))
}

fn uneditable(config: &Config, why: &str) -> Failure {
    Failure::new(
        CONFIG_UNEDITABLE,
        format!(
            "{} cannot be edited: {why}. Nothing was changed. Fix the file, or add the entry by hand.",
            config.file.display()
        ),
    )
}

fn read(config: &Config) -> Result<Option<String>, Failure> {
    files::read(&config.file).map_err(|message| Failure::new(CONFIG_UNEDITABLE, message))
}

fn write(path: &Path, text: &str, scope: Scope) -> Result<(), Failure> {
    files::write(path, text, scope == Scope::User)
        .map_err(|message| Failure::new(CONFIG_UNEDITABLE, message))
}

/// Run a client's own command, after showing it.
fn call(host: &Host, program: &Path, client: Client, args: &[String]) -> Result<(), Failure> {
    let line = shown(client.program(), args);
    eprintln!("Running: {line}");
    let failed = |why: String| Failure::new(COMMAND_FAILED, format!("`{line}` {why}"));
    let mut child = Command::new(program)
        .args(args)
        .current_dir(&host.cwd)
        .env_clear()
        .envs(&host.env)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| failed(format!("did not start: {error}.")))?;
    // Read while the command runs: a full pipe would stop it.
    let said = child.stderr.take().map(drain);
    let started = Instant::now();
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if started.elapsed() < COMMAND_DEADLINE => {
                std::thread::sleep(Duration::from_millis(20));
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(failed("did not finish within 60 seconds.".to_owned()));
            }
        }
    };
    if status.success() {
        return Ok(());
    }
    let said = said.map(|(kept, done)| {
        // A process the command left behind may hold the pipe open: what came is enough.
        let _ = done.recv_timeout(Duration::from_secs(1));
        kept.lock().map(|kept| kept.clone()).unwrap_or_default()
    });
    let said = String::from_utf8_lossy(said.as_deref().unwrap_or_default());
    let said: String = said.trim().chars().take(600).collect();
    Err(failed(format!("failed ({status}): {said}")))
}

/// Empty `pipe` on a thread of its own, keeping its start. The receiver hears when it ends.
fn drain(mut pipe: impl Read + Send + 'static) -> (Arc<Mutex<Vec<u8>>>, mpsc::Receiver<()>) {
    let kept = Arc::new(Mutex::new(Vec::new()));
    let (ended, done) = mpsc::channel();
    let into = Arc::clone(&kept);
    std::thread::spawn(move || {
        let mut chunk = [0; 4096];
        while let Ok(read @ 1..) = pipe.read(&mut chunk) {
            if let Ok(mut into) = into.lock() {
                let room = MAX_SAID_BYTES.saturating_sub(into.len());
                into.extend_from_slice(&chunk[..read.min(room)]);
            }
        }
        let _ = ended.send(());
    });
    (kept, done)
}

/// The file that holds `entry` under `name` once the client's command ended, read until one does
/// or the wait is over. A command can end without an error and write nothing, or write elsewhere.
fn read_back(
    host: &Host,
    client: Client,
    scope: Scope,
    name: &str,
    entry: &Entry,
) -> Option<PathBuf> {
    let started = Instant::now();
    loop {
        if let Some(config) = client.config(host, scope) {
            let other = client.other_file(&config.file).map(|file| Config {
                file,
                servers: config.servers,
            });
            let held = std::iter::once(config).chain(other).find(|config| {
                let text = files::read(&config.file).ok().flatten();
                current(config, text.as_deref(), name)
                    .ok()
                    .flatten()
                    .is_some_and(|(command, args, _)| {
                        command == entry.command && args == entry.args
                    })
            });
            if let Some(config) = held {
                return Some(config.file);
            }
        }
        if started.elapsed() >= READ_BACK_WAIT {
            return None;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// The entry `name` of a client's file, which its own command is about to change.
struct Guarded<'a> {
    config: &'a Config,
    scope: Scope,
    name: &'a str,
    /// The file as it was read before; none when there was no file.
    text: Option<&'a str>,
}

/// Run `change`, which the client's own command makes. A copy of the file is kept while it runs.
/// When it fails, the entry is put back and the copy removed; the copy is kept, and named, only
/// when the entry could not be put back.
fn guarded(
    host: &Host,
    entry: &Guarded<'_>,
    change: impl FnOnce() -> Result<(), Failure>,
) -> Result<(), Failure> {
    let file = entry.config.file.as_path();
    let copy = entry
        .text
        .map(|text| files::keep_copy(&host.temporary, &host.cwd, file, text))
        .transpose()
        .map_err(|message| Failure::new(CONFIG_UNEDITABLE, message))?;
    let discard = |copy: &Option<PathBuf>| {
        if let Some(copy) = copy {
            let _ = std::fs::remove_file(copy);
        }
    };
    let Err(mut failure) = change() else {
        discard(&copy);
        return Ok(());
    };
    let outcome = match restore(entry) {
        Ok(changed) => {
            discard(&copy);
            changed.then(|| {
                format!(
                    "The `{}` of {} is as it was before.",
                    entry.name,
                    file.display()
                )
            })
        }
        Err(()) => Some(copy.map_or_else(
            || format!("{} was changed and could not be restored.", file.display()),
            |copy| {
                format!(
                    "{} could not be restored: what it held is in {}.",
                    file.display(),
                    copy.display()
                )
            },
        )),
    };
    if let Some(outcome) = outcome {
        failure.message = format!("{} {outcome}", failure.message);
    }
    Err(failure)
}

/// Give the entry back what it held, in the file as it is now: the client may have written other
/// things meanwhile. A file that cannot be read as its format gets its whole old text. `Ok(false)`
/// when there was nothing to undo.
fn restore(entry: &Guarded<'_>) -> Result<bool, ()> {
    let &Guarded {
        config,
        scope,
        name,
        text,
    } = entry;
    let now = files::read(&config.file).map_err(drop)?;
    if now.as_deref() == text {
        return Ok(false);
    }
    let edited = match (config.servers, now.as_deref()) {
        (Some(keys), Some(now)) if !now.trim().is_empty() => {
            let mut path = keys.to_vec();
            path.push(name);
            let was = text.and_then(|text| jsonc::get(text, &path).ok().flatten());
            match jsonc::get(now, &path) {
                Ok(is) if is == was => return Ok(false),
                Ok(_) => match &was {
                    Some(value) => jsonc::set(now, &path, value).ok(),
                    None => jsonc::remove(now, &path).ok().flatten(),
                },
                Err(_) => None,
            }
        }
        (None, Some(now)) if text.is_none() => toml::remove(now, name).ok().flatten(),
        _ => None,
    };
    let edited = edited.or_else(|| text.map(str::to_owned)).ok_or(())?;
    write(&config.file, &edited, scope).map_err(drop)?;
    Ok(true)
}

fn install(host: &Host, command: &Install) -> Result<Outcome, Failure> {
    let at = &command.at;
    check_name(&at.name)?;
    let Some(client) = command.client else {
        return list(host, command);
    };
    let scope = at.scope();
    if scope == Scope::Project && too_broad(&host.cwd, host.home.as_deref()) {
        return Err(Failure::new(
            WORKDIR_INVALID,
            "--project configures the current directory, which is your home directory or `/`. Run it in a project directory.",
        ));
    }
    let mut entry = entry(host, client, command)?;
    let config = config(host, client, scope)?;
    let kept = if at.force {
        keep_names(&config, &at.name, &mut entry)
    } else {
        Vec::new()
    };
    let add = client.add_command(scope, &at.name, &entry);
    let agent_files = if scope == Scope::Project {
        client.agent_files()
    } else {
        Vec::new()
    };
    let absent = || {
        let mut failure = Failure::new(
            CLIENT_NOT_FOUND,
            format!(
                "{} was not found on this machine. Install it, or add this to {}:",
                client.title(),
                config.file.display()
            ),
        );
        failure.show = Some(snippet(client, &config, &at.name, &entry));
        failure
    };
    if at.plan {
        // A plan ends as the command would: a client that is absent is refused by both.
        if client.find(host).is_none() {
            return Err(absent());
        }
        let mut lines = vec![
            format!(
                "{} would get this in {}:",
                client.title(),
                config.file.display()
            ),
            snippet(client, &config, &at.name, &entry),
        ];
        if let Some(add) = &add {
            lines.push(format!("With: {}", shown(client.program(), add)));
        }
        for (path, _) in &agent_files {
            lines.push(format!("And the agent file {path}"));
        }
        if let Some(refusal) = unreadable_to(client, &config, read(&config)?.as_deref()) {
            lines.push(format!(
                "Without --plan this is refused: {}",
                refusal.message
            ));
        }
        lines.extend(kept_names(&kept));
        lines.push("Nothing was written.".to_owned());
        let value = json!({
            "status": "ok", "client": client.id(), "scope": scope.name(),
            "file": config.file.display().to_string(), "changed": false,
            "configuration": snippet(client, &config, &at.name, &entry),
        });
        return Ok(Outcome { lines, value });
    }
    let Some(found) = client.find(host) else {
        return Err(absent());
    };
    if scope == Scope::Project {
        for path in std::iter::once(config.file.clone())
            .chain(agent_files.iter().map(|(path, _)| host.cwd.join(path)))
        {
            files::inside(&host.cwd, &path)
                .map_err(|message| Failure::new(CONFIG_UNEDITABLE, message))?;
        }
    }
    let text = read(&config)?;
    if let Some(refusal) = unreadable_to(client, &config, text.as_deref()) {
        return Err(refusal);
    }
    let before = current(&config, text.as_deref(), &at.name).map_err(|mut failure| {
        failure.show = Some(snippet(client, &config, &at.name, &entry));
        failure
    })?;
    let same = before.as_ref().is_some_and(|(command, args, forwarded)| {
        *command == entry.command
            && *args == entry.args
            && (!client.names_variables()
                || entry.env_names.iter().all(|name| forwarded.contains(name)))
    });
    // Read before anything changes: what the entry holds that this command would not write.
    let others = set_by_others(&config, client, text.as_deref(), &at.name, &entry);
    let mut lines = Vec::new();
    let mut ran = None;
    let mut file = config.file.clone();
    if same {
        lines.push(format!(
            "{} already has `{}` in {}. Nothing to change.",
            client.title(),
            at.name,
            config.file.display()
        ));
    } else {
        if let Some((command, args, _)) = &before
            && !at.force
        {
            return Err(Failure::new(
                CONFLICT,
                format!(
                    "`{}` in {} is already `{}`, and this would write `{}`. Add --force to replace it, or choose another --name.",
                    at.name,
                    config.file.display(),
                    shown(command, args),
                    shown(&entry.command, &entry.args)
                ),
            ));
        }
        // A command that would drop the comments is not run: the file is edited here.
        if let Some(add) = add.filter(|_| command_keeps(client, text.as_deref())) {
            let remove = client
                .remove_command(scope, &at.name)
                .filter(|_| !client.add_replaces(scope) && before.is_some());
            let changing = Guarded {
                config: &config,
                scope,
                name: &at.name,
                text: text.as_deref(),
            };
            guarded(host, &changing, || {
                if let Some(remove) = &remove {
                    call(host, &found, client, remove)?;
                }
                call(host, &found, client, &add)?;
                // A command takes no variable names and no time limit: they are written after it.
                if config.servers.is_none() && (!entry.env_names.is_empty() || entry.effects) {
                    let written = read(&config)?.unwrap_or_default();
                    let edited = toml::set(&written, &at.name, &Client::toml_values(&entry))
                        .map_err(|why| uneditable(&config, why))?;
                    write(&config.file, &edited, scope)?;
                }
                file = read_back(host, client, scope, &at.name, &entry).ok_or_else(|| {
                    let mut failure = Failure::new(
                        COMMAND_FAILED,
                        format!(
                            "`{}` ended without an error, but {} holds no `{}` with this command, so it is not added.",
                            shown(client.program(), &add),
                            config.file.display(),
                            at.name
                        ),
                    );
                    failure.show = Some(snippet(client, &config, &at.name, &entry));
                    failure
                })?;
                Ok(())
            })?;
            ran = Some(shown(client.program(), &add));
        } else {
            let text = text.unwrap_or_default();
            let edited = match config.servers {
                Some(keys) => {
                    let mut path = keys.to_vec();
                    path.push(&at.name);
                    jsonc::set(&text, &path, &client.value(&entry))
                }
                None => toml::set(&text, &at.name, &Client::toml_values(&entry)),
            }
            .map_err(|why| {
                let mut failure = uneditable(&config, why);
                failure.show = Some(snippet(client, &config, &at.name, &entry));
                failure
            })?;
            write(&config.file, &edited, scope)?;
        }
        lines.push(format!(
            "{}: added `{}` to {}.",
            client.title(),
            at.name,
            file.display()
        ));
    }
    let mut written = Vec::new();
    for (path, text) in &agent_files {
        let target = host.cwd.join(path);
        let existing =
            files::read(&target).map_err(|message| Failure::new(CONFIG_UNEDITABLE, message))?;
        match existing {
            Some(existing) if existing == *text => {}
            Some(_) if command.keep_agent_files => {
                lines.push(format!("Kept {path}, which differs from this version."));
            }
            Some(_) if !at.force => {
                lines.push(format!(
                    "Kept {path}, which differs from this version. Add --force to replace it."
                ));
            }
            existing => {
                files::write(&target, text, false)
                    .map_err(|message| Failure::new(CONFIG_UNEDITABLE, message))?;
                lines.push(if existing.is_some() {
                    format!("Replaced {path}, which differed from this version.")
                } else {
                    format!("Wrote {path}.")
                });
                written.push(path.clone());
            }
        }
    }
    let mut notes = notes(client, scope, &entry, &config);
    notes.extend(kept_names(&kept));
    if !others.is_empty() {
        // Replacing an entry drops some of them: only what is still there is named.
        let now = files::read(&file).ok().flatten();
        let still = set_by_others(&config, client, now.as_deref(), &at.name, &entry);
        notes.extend(also_sets(others.intersection(&still)));
    }
    if !entry.effects {
        notes.extend(let_it_write(host, client, command, &entry));
    }
    let changed = !same || !written.is_empty();
    lines.extend(notes.iter().cloned());
    let value = json!({
        "status": "ok", "client": client.id(), "scope": scope.name(),
        "file": file.display().to_string(), "changed": changed,
        "command": ran, "agent_files": written, "notes": notes,
    });
    Ok(Outcome { lines, value })
}

/// The last lines of an entry that only reads: the command that lets the agent write and load,
/// whole, with every option of this entry kept.
fn let_it_write(host: &Host, client: Client, command: &Install, entry: &Entry) -> [String; 2] {
    let workdir = command
        .server
        .workdir
        .as_ref()
        .map(|given| host.cwd.join(given))
        .unwrap_or_else(|| host.cwd.clone());
    let workdir = workdir
        .canonicalize()
        .ok()
        .filter(|root| !too_broad(root, host.home.as_deref()));
    // The log given, unless a tool could change it where it is.
    let log = command
        .server
        .audit_log
        .as_ref()
        .zip(workdir.as_ref())
        .and_then(|(log, root)| {
            Workdir::resolve(&root.join(log)).filter(|log| !log.starts_with(root))
        })
        .or_else(|| {
            host.home
                .as_ref()
                .map(|home| home.join(format!("{}-mcp-audit.jsonl", product::binary::CLI)))
        });
    let mut args = vec![client.id().to_owned()];
    if command.at.scope() == Scope::Project {
        args.push("--project".to_owned());
    }
    if command.at.name != product::NAME {
        args.extend(["--name".to_owned(), command.at.name.clone()]);
    }
    let shown_path = |path: Option<PathBuf>, otherwise: &str| {
        path.map_or_else(|| otherwise.to_owned(), |path| path.display().to_string())
    };
    args.extend(["--workdir".to_owned(), shown_path(workdir, "DIR")]);
    args.push("--allow-effects".to_owned());
    args.extend(["--audit-log".to_owned(), shown_path(log, "FILE")]);
    let mut kept = entry.args.iter().skip_while(|arg| *arg == "mcp");
    while let Some(arg) = kept.next() {
        if matches!(arg.as_str(), "--workdir" | "--audit-log") {
            kept.next();
        } else {
            args.push(arg.clone());
        }
    }
    // The entry that is there now differs from the new one.
    args.push("--force".to_owned());
    // What a person wrote into the agent files of the project stays.
    if command.at.scope() == Scope::Project {
        args.push("--keep-agent-files".to_owned());
    }
    [
        "Your agent can read and check. To let it write and load:".to_owned(),
        format!(
            "  {} install {}",
            product::command::MCP,
            shown(&args[0], &args[1..])
        ),
    ]
}

/// The names of what the entry `name` in `text` sets that writing `entry` would not: its other
/// keys and the variables it sets or forwards. Never a value.
fn set_by_others(
    config: &Config,
    client: Client,
    text: Option<&str>,
    name: &str,
    entry: &Entry,
) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    let Some(text) = text else {
        return names;
    };
    if let Some(keys) = config.servers {
        let mut path = keys.to_vec();
        path.push(name);
        let Ok(Some(Value::Object(present))) = jsonc::get(text, &path) else {
            return names;
        };
        let written = client.value(entry);
        for (key, value) in &present {
            match (key.as_str(), value.as_object()) {
                ("command" | "args", _) => {}
                ("env", Some(env)) => names.extend(
                    env.iter()
                        .filter(|(variable, value)| written["env"].get(variable) != Some(*value))
                        .map(|(variable, _)| variable.clone()),
                ),
                (key, _) if written.get(key).is_none() => {
                    names.insert(key.to_owned());
                }
                _ => {}
            }
        }
        return names;
    }
    if let Ok(Some(table)) = toml::get(text, name) {
        let forwarded = table.env_vars.into_iter();
        names.extend(forwarded.filter(|variable| !entry.env_names.contains(variable)));
    }
    let written = Client::toml_values(entry);
    for path in toml::paths(text, name).unwrap_or_default() {
        match path.first().map(String::as_str) {
            Some("env") if path.len() > 1 => {
                names.insert(path[1].clone());
            }
            Some(key)
                if !matches!(key, "command" | "args" | "env_vars")
                    && !written.iter().any(|(own, _)| *own == key) =>
            {
                names.insert(key.to_owned());
            }
            _ => {}
        }
    }
    names
}

/// The line that names what [`set_by_others`] found. A name comes from the file, so it is escaped.
fn also_sets<'a>(names: impl Iterator<Item = &'a String>) -> Option<String> {
    let names: Vec<String> = names
        .map(|name| format!("`{}`", name.escape_debug()))
        .collect();
    (!names.is_empty()).then(|| {
        format!(
            "The entry also sets {}, which this command does not write. Read it before you approve the server.",
            names.join(", ")
        )
    })
}

/// Add to `entry` the `--secret-env`, `--pass-env` and `--secret-ref` names of the entry of this
/// server that `--force` replaces, so that adding a name drops none, and a server that reads only
/// the listed references stays one. The flags and names added.
fn keep_names(config: &Config, name: &str, entry: &mut Entry) -> Vec<(String, String)> {
    let present = files::read(&config.file)
        .ok()
        .flatten()
        .and_then(|text| current(config, Some(&text), name).ok().flatten());
    let Some((program, args, _)) = present else {
        return Vec::new();
    };
    let mut kept = Vec::new();
    if !starts_this_server(&program, &args) {
        return kept;
    }
    for pair in args.windows(2) {
        let (flag, variable) = (&pair[0], &pair[1]);
        let env = matches!(flag.as_str(), "--secret-env" | "--pass-env")
            && is_variable_name(variable)
            && !entry.env_names.contains(variable);
        let reference = flag == "--secret-ref"
            && guard::names_a_store(variable)
            && !entry.args.contains(variable);
        if env || reference {
            entry.args.extend([flag.clone(), variable.clone()]);
            // The client hands a variable to the server; a reference is only an argument.
            if env {
                entry.env_names.push(variable.clone());
            }
            kept.push((flag.clone(), variable.clone()));
        }
    }
    kept
}

/// The line that says which names [`keep_names`] kept.
fn kept_names(kept: &[(String, String)]) -> Option<String> {
    let names: Vec<String> = kept
        .iter()
        .map(|(flag, variable)| format!("`{flag} {variable}`"))
        .collect();
    (!names.is_empty()).then(|| {
        format!(
            "Kept from the entry that was there: {}. To drop a name, remove the entry, then install again.",
            names.join(", ")
        )
    })
}

/// Whether the client reads a file that holds `text`: not every one reads comments.
fn reads(client: Client, text: Option<&str>) -> bool {
    client.spec().comments != Comments::Unread || !text.is_some_and(jsonc::has_extensions)
}

/// Whether the client's own command keeps the comments of a file that holds `text`.
fn command_keeps(client: Client, text: Option<&str>) -> bool {
    client.spec().comments == Comments::Kept || !text.is_some_and(jsonc::has_extensions)
}

/// Why an entry added to the file as it is would not be seen by the client.
fn unreadable_to(client: Client, config: &Config, text: Option<&str>) -> Option<Failure> {
    (!reads(client, text)).then(|| {
        Failure::new(
            CONFIG_UNEDITABLE,
            format!(
                "{} holds comments or trailing commas, and {} reads only plain JSON: it would see no server. Nothing was changed. Remove them, then run this command again.",
                config.file.display(),
                client.title()
            ),
        )
    })
}

fn notes(client: Client, scope: Scope, entry: &Entry, config: &Config) -> Vec<String> {
    let spec = client.spec();
    let scoped = match scope {
        Scope::Project => spec.project_note,
        Scope::User => spec
            .user_note
            .filter(|_| !entry.args.iter().any(|arg| arg == "--workdir")),
    };
    let mut notes: Vec<String> = scoped.map(str::to_owned).into_iter().collect();
    if !entry.args.iter().any(|arg| arg == "--secret-env") {
        let again = match scope {
            Scope::Project => "--force and --keep-agent-files",
            Scope::User => "--force",
        };
        notes.push(format!(
            "A key, from a variable or a project's `.env`, is used only for a name listed with `--secret-env NAME`: install again with it and {again}."
        ));
    }
    if spec.variables_by_hand && !entry.env_names.is_empty() {
        notes.push(format!(
            "If the server does not receive the variables, list them under `env` in {}.",
            config.file.display()
        ));
    }
    notes
}

fn config(host: &Host, client: Client, scope: Scope) -> Result<Config, Failure> {
    client.config(host, scope).ok_or_else(|| {
        Failure::new(
            CONFIG_UNEDITABLE,
            format!(
                "the configuration of {} cannot be found: set HOME, or use --project.",
                client.title()
            ),
        )
    })
}

/// The clients of this machine and what `install` would do for each.
fn list(host: &Host, command: &Install) -> Result<Outcome, Failure> {
    let scope = command.at.scope();
    let name = &command.at.name;
    let mut lines = vec!["Clients found on this machine:".to_owned()];
    let mut missing = Vec::new();
    let mut listed = Vec::new();
    for &client in Client::value_variants() {
        let found = client.find(host).is_some();
        let entry = entry(host, client, command)?;
        let config = config(host, client, scope)?;
        let what = client.add_command(scope, name, &entry).map_or_else(
            || format!("edits {}", config.file.display()),
            |add| format!("runs {}", shown(client.program(), &add)),
        );
        let configured = read(&config)
            .and_then(|text| current(&config, text.as_deref(), name))
            .map(|entry| entry.is_some())
            .ok();
        if found {
            let state = match configured {
                Some(true) => " (configured)",
                Some(false) => "",
                None => " (its file cannot be read)",
            };
            lines.push(format!(
                "  {:<9}{}{state}: {what}",
                client.id(),
                client.title()
            ));
        } else {
            missing.push(client.id());
        }
        listed.push(json!({
            "client": client.id(), "found": found, "configured": configured,
            "file": config.file.display().to_string(),
        }));
    }
    if lines.len() == 1 {
        lines[0] = "No client was found on this machine.".to_owned();
    }
    if !missing.is_empty() {
        lines.push(format!("Not found: {}.", missing.join(", ")));
    }
    lines.push(format!(
        "Add this server with `{} install <client>`. Experimental.",
        product::command::MCP
    ));
    Ok(Outcome {
        lines,
        value: json!({"status": "ok", "scope": scope.name(), "clients": listed}),
    })
}

/// Whether the JSON document `text` holds only empty objects and lists.
fn lists_nothing(text: &str) -> bool {
    let root = jsonc::get(text, &[]).ok().flatten();
    root.as_ref()
        .and_then(Value::as_object)
        .is_some_and(|root| {
            root.values().all(|value| {
                value.as_object().is_some_and(serde_json::Map::is_empty)
                    || value.as_array().is_some_and(Vec::is_empty)
            })
        })
}

fn remove(host: &Host, command: &Remove) -> Result<Outcome, Failure> {
    let at = &command.at;
    check_name(&at.name)?;
    let (client, scope) = (command.client, at.scope());
    let config = config(host, client, scope)?;
    if scope == Scope::Project {
        files::inside(&host.cwd, &config.file)
            .map_err(|message| Failure::new(CONFIG_UNEDITABLE, message))?;
    }
    let text = read(&config)?;
    let before = current(&config, text.as_deref(), &at.name)?;
    let mut lines = Vec::new();
    let mut removed = false;
    if let Some((program, args, _)) = &before {
        if !starts_this_server(program, args) && !at.force {
            return Err(Failure::new(
                CONFLICT,
                format!(
                    "`{}` in {} is `{}`, which is not this server. Add --force to remove it anyway.",
                    at.name,
                    config.file.display(),
                    shown(program, args)
                ),
            ));
        }
        if at.plan {
            lines.push(format!(
                "Would remove `{}` from {}.",
                at.name,
                config.file.display()
            ));
        } else {
            // A file the client's command cannot keep whole is edited here, comments and all.
            let own = client
                .remove_command(scope, &at.name)
                .filter(|_| command_keeps(client, text.as_deref()))
                .zip(client.find(host));
            if let Some((remove, found)) = own {
                let changing = Guarded {
                    config: &config,
                    scope,
                    name: &at.name,
                    text: text.as_deref(),
                };
                guarded(host, &changing, || call(host, &found, client, &remove))?;
            } else {
                let text = text.unwrap_or_default();
                let edited = match config.servers {
                    Some(keys) => {
                        let mut path = keys.to_vec();
                        path.push(&at.name);
                        jsonc::remove(&text, &path)
                    }
                    None => toml::remove(&text, &at.name),
                }
                .map_err(|why| uneditable(&config, why))?;
                if let Some(edited) = edited {
                    write(&config.file, &edited, scope)?;
                }
            }
            removed = true;
            lines.push(format!(
                "{}: removed `{}` from {}.",
                client.title(),
                at.name,
                config.file.display()
            ));
        }
    } else {
        lines.push(format!(
            "{} has no `{}` in {}. Nothing to change.",
            client.title(),
            at.name,
            config.file.display()
        ));
    }
    let mut files_removed = Vec::new();
    if scope == Scope::Project {
        // A skill that another client of this project reads stays for it.
        let shared = Client::value_variants().iter().any(|&other| {
            other != client
                && other.skill_directory() == client.skill_directory()
                && other.config(host, scope).is_some_and(|config| {
                    read(&config)
                        .and_then(|text| current(&config, text.as_deref(), &at.name))
                        .is_ok_and(|entry| entry.is_some())
                })
        });
        let agent_files = if shared {
            Vec::new()
        } else {
            client.agent_files()
        };
        for (path, text) in &agent_files {
            let target = host.cwd.join(path);
            files::inside(&host.cwd, &target)
                .map_err(|message| Failure::new(CONFIG_UNEDITABLE, message))?;
            let Some(existing) =
                files::read(&target).map_err(|message| Failure::new(CONFIG_UNEDITABLE, message))?
            else {
                continue;
            };
            if existing != *text && !at.force {
                lines.push(format!(
                    "Kept {path}, which differs from this version. Add --force to remove it."
                ));
            } else if at.plan {
                lines.push(format!("Would remove {path}."));
            } else {
                files::remove_with_empty_directories(&host.cwd, &target)
                    .map_err(|message| Failure::new(CONFIG_UNEDITABLE, message))?;
                lines.push(format!("Removed {path}."));
                files_removed.push(path.clone());
            }
        }
    }
    // No record is kept of what `install` created, so a VS Code file that lists no server any
    // more stays: it may have been there before.
    if removed
        && client == Client::Vscode
        && read(&config)?.is_some_and(|text| lists_nothing(&text))
    {
        lines.push(format!(
            "{} now lists no server. It is left in place, because remove cannot know whether install created it: delete it yourself if you do not need it.",
            config.file.display()
        ));
    }
    let changed = removed || !files_removed.is_empty();
    let value = json!({
        "status": "ok", "client": client.id(), "scope": scope.name(),
        "file": config.file.display().to_string(), "changed": changed,
        "agent_files": files_removed,
    });
    Ok(Outcome { lines, value })
}
