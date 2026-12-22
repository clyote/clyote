//! `clyote mcp install` and `remove`: add this server to an agent client, and write the agent
//! files that teach it the product. Experimental.
//!
//! A client that has a command for it is changed with that command, which is shown first; any
//! other file is edited in place, with every other entry kept and a copy of the old file beside it.
//! Nothing is written but the client's own configuration file and, with `--project`, the agent
//! files of the client.
mod clients;
mod files;
mod jsonc;
#[cfg(all(test, unix))]
mod tests;
mod toml;

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use clap::{Args, ValueEnum};
use clyote_core::product;
use clyote_runtime::exit::{EXIT_FAILURE, EXIT_NOT_STARTED, EXIT_SUCCESS};
use serde_json::{Value, json};

use crate::confine::{ARGUMENT_INVALID, Workdir, too_broad};
use crate::{AUDIT_LOG_EXPOSED, AUDIT_LOG_REQUIRED, ServerOptions, WORKDIR_INVALID, guard};
pub(crate) use clients::Client;
use clients::{Config, Entry, Scope, starts_this_server};

const CLIENT_NOT_FOUND: &str = "CLY-MCP-CLIENT-NOT-FOUND";
const CONFIG_UNEDITABLE: &str = "CLY-MCP-CLIENT-CONFIG-UNEDITABLE";
const CONFLICT: &str = "CLY-MCP-INSTALL-CONFLICT";
const COMMAND_FAILED: &str = "CLY-MCP-CLIENT-COMMAND-FAILED";
/// How long a client's own command may take.
const COMMAND_DEADLINE: Duration = Duration::from_secs(60);
/// The most of a client's standard error that is kept.
const MAX_SAID_BYTES: usize = 8 * 1024;
/// What an editor replaces with the folder it has open.
const WORKSPACE_FOLDER: &str = "${workspaceFolder}";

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
                println!("{}", outcome.value);
            } else {
                println!("{}", outcome.lines.join("\n"));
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
                "--allow-effects needs --workdir DIR, so that you choose what the server may change.",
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
    let mut env_names = Vec::new();
    for (flag, names) in [
        ("--secret-env", &options.secret_env),
        ("--pass-env", &options.pass_env),
    ] {
        for name in names {
            let starts = name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_');
            if !starts || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                return Err(Failure::new(
                    ARGUMENT_INVALID,
                    format!("{flag} takes the name of a variable, never its value."),
                ));
            }
            args.push(flag.to_owned());
            args.push(name.clone());
            env_names.push(name.clone());
        }
    }
    Ok(Entry {
        command: program,
        args,
        env_names,
        effects: options.allow_effects,
    })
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

/// A client's entry that its own command replaces in two steps: remove, then add.
struct Replacement<'a> {
    config: &'a Config,
    scope: Scope,
    name: &'a str,
    /// The file as it was read before.
    text: &'a str,
    remove: &'a [String],
    add: &'a [String],
}

/// Run the two commands of `replacement`. When the add fails, the one entry that was removed is put
/// back in the file as it is now, since the client may have written it meanwhile, and the failure
/// says so.
fn replace_with_command(
    host: &Host,
    found: &Path,
    client: Client,
    replacement: &Replacement<'_>,
) -> Result<(), Failure> {
    let &Replacement {
        config,
        scope,
        name,
        text,
        remove,
        add,
    } = replacement;
    let path: Option<Vec<&str>> = config.servers.map(|keys| {
        let mut path = keys.to_vec();
        path.push(name);
        path
    });
    let previous = match &path {
        Some(path) => jsonc::get(text, path).map_err(|why| uneditable(config, why))?,
        None => None,
    };
    let copy = files::backup_of(&config.file);
    std::fs::copy(&config.file, &copy).map_err(|error| {
        Failure::new(
            CONFIG_UNEDITABLE,
            format!("{} cannot be copied: {error}.", config.file.display()),
        )
    })?;
    call(host, found, client, remove)?;
    let Err(mut failure) = call(host, found, client, add) else {
        return Ok(());
    };
    let put_back = path.zip(previous).is_some_and(|(path, previous)| {
        read(config)
            .ok()
            .and_then(|now| jsonc::set(&now.unwrap_or_default(), &path, &previous).ok())
            .is_some_and(|edited| write(&config.file, &edited, scope).is_ok())
    });
    // Writing the file copied what the command left: the copy is of the file before it.
    let _ = std::fs::write(&copy, text);
    let outcome = if put_back {
        format!(
            "The `{name}` that was there is back in {}.",
            config.file.display()
        )
    } else {
        format!(
            "The `{name}` that was there was removed and could not be put back: take it from {}.",
            copy.display()
        )
    };
    failure.message = format!("{} {outcome}", failure.message);
    Err(failure)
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
    let entry = entry(host, client, command)?;
    let config = config(host, client, scope)?;
    let add = client.add_command(scope, &at.name, &entry);
    let agent_files = if scope == Scope::Project {
        client.agent_files()
    } else {
        Vec::new()
    };
    if at.plan {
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
        lines.push("Nothing was written.".to_owned());
        let value = json!({
            "status": "ok", "client": client.id(), "scope": scope.name(),
            "file": config.file.display().to_string(), "changed": false,
            "configuration": snippet(client, &config, &at.name, &entry),
        });
        return Ok(Outcome { lines, value });
    }
    let Some(found) = client.find(host) else {
        let mut failure = Failure::new(
            CLIENT_NOT_FOUND,
            format!(
                "{} was not found on this machine. Install it, or add this to {}:",
                client.title(),
                config.file.display()
            ),
        );
        failure.show = Some(snippet(client, &config, &at.name, &entry));
        return Err(failure);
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
    let mut lines = Vec::new();
    let mut ran = None;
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
        // A file with comments is edited here: not every client's command can read one.
        if let Some(add) = add.filter(|_| command_can_edit(client, text.as_deref())) {
            let remove = client
                .remove_command(scope, &at.name)
                .filter(|_| !client.add_replaces(scope) && before.is_some());
            match remove {
                Some(remove) => replace_with_command(
                    host,
                    &found,
                    client,
                    &Replacement {
                        config: &config,
                        scope,
                        name: &at.name,
                        text: text.as_deref().unwrap_or_default(),
                        remove: &remove,
                        add: &add,
                    },
                )?,
                None => call(host, &found, client, &add)?,
            }
            ran = Some(shown(client.program(), &add));
            // A command takes no variable names and no time limit: they are written after it.
            if config.servers.is_none() && (!entry.env_names.is_empty() || entry.effects) {
                let written = read(&config)?.unwrap_or_default();
                let edited = toml::set(&written, &at.name, &Client::toml_values(&entry))
                    .map_err(|why| uneditable(&config, why))?;
                write(&config.file, &edited, scope)?;
            }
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
            config.file.display()
        ));
    }
    let mut written = Vec::new();
    for (path, text) in &agent_files {
        let target = host.cwd.join(path);
        match files::read(&target).map_err(|message| Failure::new(CONFIG_UNEDITABLE, message))? {
            Some(existing) if existing == *text => {}
            Some(_) if !at.force => {
                lines.push(format!(
                    "Kept {path}, which differs from this version. Add --force to replace it."
                ));
            }
            _ => {
                files::write(&target, text, false)
                    .map_err(|message| Failure::new(CONFIG_UNEDITABLE, message))?;
                lines.push(format!("Wrote {path}."));
                written.push(path.clone());
            }
        }
    }
    let notes = notes(client, scope, &entry, &config);
    let changed = !same || !written.is_empty();
    lines.extend(notes.iter().cloned());
    let value = json!({
        "status": "ok", "client": client.id(), "scope": scope.name(),
        "file": config.file.display().to_string(), "changed": changed,
        "command": ran, "agent_files": written, "notes": notes,
    });
    Ok(Outcome { lines, value })
}

/// Whether the client's own command can edit a file that holds `text`.
fn command_can_edit(client: Client, text: Option<&str>) -> bool {
    client.spec().command_reads_comments || !text.is_some_and(jsonc::has_extensions)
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
            let own = client
                .remove_command(scope, &at.name)
                .filter(|_| command_can_edit(client, text.as_deref()))
                .zip(client.find(host));
            if let Some((remove, found)) = own {
                call(host, &found, client, &remove)?;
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
                if existing != *text {
                    std::fs::copy(&target, files::backup_of(&target)).map_err(|error| {
                        Failure::new(
                            CONFIG_UNEDITABLE,
                            format!("{path} cannot be copied: {error}."),
                        )
                    })?;
                }
                files::remove_with_empty_directories(&host.cwd, &target)
                    .map_err(|message| Failure::new(CONFIG_UNEDITABLE, message))?;
                lines.push(format!("Removed {path}."));
                files_removed.push(path.clone());
            }
        }
    }
    let changed = removed || !files_removed.is_empty();
    let value = json!({
        "status": "ok", "client": client.id(), "scope": scope.name(),
        "file": config.file.display().to_string(), "changed": changed,
        "agent_files": files_removed,
    });
    Ok(Outcome { lines, value })
}
