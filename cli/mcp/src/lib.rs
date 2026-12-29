//! The `clyote mcp` command surface: a Model Context Protocol server over stdio that offers the read
//! and validation commands of `clyote` as tools, so an AI agent can write, validate and test a
//! pipeline. It runs `clyote` as a child process for every command and holds no extraction or
//! validation logic. The `clyote mcp` executable and `clyote mcp` both call [`run`]. See
//! docs/operations/mcp.md.
// A closed standard error is not a failure (`errln!`). Before every `mod`, so each has it.
macro_rules! eprintln {
    ($($arg:tt)*) => { clyote_core::errln!($($arg)*) };
}

mod audit;
mod child;
mod companion;
mod confine;
mod guard;
mod install;
mod location;
mod part;
mod places;
mod prompts;
mod protocol;
mod reads;
mod redact;
mod report;
mod resources;
mod start_failure;
mod stores;
mod tools;

use std::ffi::OsString;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Args, CommandFactory, Parser, Subcommand};
use clyote_core::product;
use clyote_runtime::companion::{Located, LocationSource};
use clyote_runtime::config_location::{self, Location};
use clyote_runtime::exit::{EXIT_FAILURE, EXIT_NOT_STARTED, EXIT_SUCCESS};

use audit::Audit;
use companion::{Companion, Executables};
use confine::{Workdir, too_broad};
use guard::{Address, Policy};
use redact::{MIN_SECRET_BYTES, Mask};
use tools::{CLYOTE_UNAVAILABLE, ChildEnvironment, Server};

const WORKDIR_INVALID: &str = "CLY-MCP-WORKDIR-INVALID";
/// What an editor replaces with the folder it has open.
const WORKSPACE_FOLDER: &str = "${workspaceFolder}";
const SECRET_UNMASKABLE: &str = "CLY-MCP-SECRET-UNMASKABLE";
const AUDIT_LOG_REQUIRED: &str = "CLY-MCP-AUDIT-LOG-REQUIRED";
const AUDIT_LOG_UNWRITABLE: &str = "CLY-MCP-AUDIT-LOG-UNWRITABLE";
const AUDIT_LOG_EXPOSED: &str = "CLY-MCP-AUDIT-LOG-EXPOSED";
const ALLOW_LIST_INVALID: &str = "CLY-MCP-ALLOW-LIST-INVALID";

/// The variables of this process a `clyote` child always receives: where executables, temporary
/// files, shared libraries and certificate authorities are, and the locale. Nothing else reaches
/// the child unless `--secret-env` or `--pass-env` names it, so a document cannot read a
/// credential of the person's shell through an `env:` secret.
const BASE_ENVIRONMENT: [&str; 13] = [
    "PATH",
    "TMPDIR",
    "TMP",
    "TEMP",
    "LANG",
    "LC_ALL",
    "TZ",
    "LD_LIBRARY_PATH",
    "DYLD_LIBRARY_PATH",
    "DYLD_FALLBACK_LIBRARY_PATH",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "SYSTEMROOT",
];

#[derive(Parser)]
#[command(
    name = product::command::MCP,
    version,
    disable_help_subcommand = true,
    about = "Serve Clyote commands to an AI agent, over the Model Context Protocol on stdio",
    long_about = "Serve Clyote commands to an AI agent, over the Model Context Protocol on stdio.\n\n\
A client starts this program and exchanges JSON-RPC messages with it on standard input and output. Each tool runs the \
`clyote` executable with the flags of one command and returns what the command printed. By default only tools that \
read and validate are offered; `--allow-effects` adds the tools that write, and it needs `--workdir` and `--audit-log`. A tool that \
deletes or resets also needs the typed `confirm` of its call.\n\n\
The `clyote` of each tool is CLYOTE_BIN, CLYOTE_TRANSFORM_BIN, CLYOTE_ENRICH_BIN or CLYOTE_OPS_BIN when set, else the \
commands this executable holds, else an executable beside it. All must be of the same release. PATH is never searched."
)]
struct Cli {
    /// Emit machine-readable JSON on stdout and errors on stderr.
    #[arg(long, global = true)]
    json: bool,
    #[command(flatten)]
    server: ServerOptions,
    #[command(subcommand)]
    command: Option<Command>,
}

/// What the server may reach and do: the options of `clyote mcp`, and of the entry that
/// `install` writes for a client.
#[derive(Args)]
struct ServerOptions {
    /// The working directory, by default the current one. Every path a tool receives, and every
    /// document a pipeline links, must be inside it; a path that leaves it is refused. It is never
    /// the home directory or `/`. Required with `--allow-effects`.
    #[arg(long, value_name = "DIR")]
    workdir: Option<PathBuf>,
    /// Offer tools with effects, such as creating Pipelines, running Pipelines and changing
    /// state. Without this flag those calls are refused. Requires --workdir and --audit-log.
    #[arg(long)]
    allow_effects: bool,
    /// Append one JSON line to this file for every tool call: the time, the tool, its arguments
    /// with every `--secret-env` value masked, the effect, the outcome and how long it took. A
    /// relative path is read from the working directory. Required with `--allow-effects`. The
    /// server refuses a log inside the working directory or inside a path an allow-list names,
    /// links followed, because a tool could read or change it there.
    #[arg(long, value_name = "FILE")]
    audit_log: Option<PathBuf>,
    /// Let a tool load only this Pipeline document, a path from the working directory. Repeat
    /// for several. Without one, a tool loads any Pipeline inside the working directory.
    #[arg(long, value_name = "PATH")]
    allow_pipeline: Vec<PathBuf>,
    /// Let a tool read or write only a destination at this place: a bucket, a directory, or a
    /// database host and schema (`host/schema`). A place below the one named is allowed. Repeat
    /// for several. Without one, any destination.
    #[arg(long, value_name = "TEXT")]
    allow_destination_location: Vec<String>,
    /// The calls of tools that delete or reset that this process allows. Past it, every such
    /// tool is refused until the server is started again.
    #[arg(long, value_name = "N", default_value_t = guard::DEFAULT_MAX_DESTRUCTIVE)]
    max_destructive_calls: usize,
    /// Give `clyote` this variable, or the line of this name in a project's `.env`. It holds a
    /// secret, masked in everything the server sends. Repeat for several. At least 6 bytes.
    #[arg(long, value_name = "NAME")]
    secret_env: Vec<String>,
    /// Give `clyote` this environment variable, which holds no secret. Repeat for several.
    #[arg(long, value_name = "NAME")]
    pass_env: Vec<String>,
    /// Let a document read this secret of a store: Secret Manager, `awssm:` or the local secrets
    /// file. Repeat for several. Once one is given, no other is read; with none, a document reads
    /// each secret it names that the login can read. An `env:` name takes `--secret-env`.
    #[arg(long, value_name = "REFERENCE")]
    secret_ref: Vec<String>,
    /// Take pipelines and manifests from a folder, or from the version published at a `gs://`,
    /// `s3://`, `az://` or `postgres://` address, read again at each call. Without it,
    /// `CLYOTE_CONFIG_LOCATION`. No tool argument names it. Experimental.
    #[arg(long, value_name = "LOCATION")]
    config_location: Option<String>,
    /// Offer `publish_config`, which publishes the project of the working directory to this
    /// address. Needs --allow-effects, and is not taken with an allow-list: a publication holds
    /// every pipeline of the project.
    #[arg(long, value_name = "LOCATION")]
    publish_to: Option<String>,
}

impl Default for ServerOptions {
    fn default() -> Self {
        Self {
            workdir: None,
            allow_effects: false,
            audit_log: None,
            allow_pipeline: Vec::new(),
            allow_destination_location: Vec::new(),
            max_destructive_calls: guard::DEFAULT_MAX_DESTRUCTIVE,
            secret_env: Vec::new(),
            pass_env: Vec::new(),
            secret_ref: Vec::new(),
            config_location: None,
            publish_to: None,
        }
    }
}

impl ServerOptions {
    /// Whether no option was given.
    fn is_default(&self) -> bool {
        self.workdir.is_none()
            && !self.allow_effects
            && self.audit_log.is_none()
            && self.allow_pipeline.is_empty()
            && self.allow_destination_location.is_empty()
            && self.max_destructive_calls == guard::DEFAULT_MAX_DESTRUCTIVE
            && self.secret_env.is_empty()
            && self.pass_env.is_empty()
            && self.secret_ref.is_empty()
            && self.config_location.is_none()
            && self.publish_to.is_none()
    }
}

#[derive(Subcommand)]
enum Command {
    /// Print help for a command, or emit the command tree as JSON.
    // `clyote` lists `help` once: this one runs and is not listed.
    #[command(hide = true)]
    Help {
        /// Command path to describe.
        #[arg(value_name = "COMMAND")]
        path: Vec<String>,
    },
    /// Experimental: add this server to an agent client, or list the clients found.
    Install(Box<install::Install>),
    /// Experimental: remove this server from an agent client.
    Remove(install::Remove),
}

/// Effect and document annotations for `clyote mcp`.
const COMMAND_ANNOTATIONS: &[clyote_runtime::help::CommandAnnotation] = {
    use clyote_runtime::help::{CommandAnnotation as Ann, Effect};
    &[
        Ann {
            path: &[],
            takes_documents: &[],
            effect: Effect::None,
            effect_flags: &[("--allow-effects", Effect::WritesDestination)],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["install"],
            takes_documents: &[],
            effect: Effect::WritesFiles,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["remove"],
            takes_documents: &[],
            effect: Effect::WritesFiles,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
    ]
};

/// A refusal at start-up: the line for standard error.
fn refusal(code: &str, message: &str) -> String {
    format!("{code}: {message}")
}

/// What `--secret-ref` says of an argument that is no reference. It quotes no byte of it, which
/// can hold the value itself.
pub(crate) const NOT_A_REFERENCE: &str = "--secret-ref takes a reference of a secret store, such as \
    projects/P/secrets/S/versions/latest or awssm:REGION/NAME, never its value; the name of an \
    `env:` reference takes --secret-env.";

/// The variables of the installation's token limit, passed to every child that has them.
const TOKEN_ENVIRONMENT: [&str; 7] = [
    clyote_core::product::env::TOKEN_LIMIT,
    clyote_core::product::env::TOKEN_LIMIT_PERIOD,
    clyote_core::product::env::TOKEN_LEDGER,
    clyote_core::product::env::TOKEN_LEDGER_USERNAME,
    clyote_core::product::env::TOKEN_LEDGER_SECRET,
    clyote_core::product::env::TOKEN_LEDGER_SCHEMA,
    clyote_core::product::env::TOKEN_LEDGER_SSL_MODE,
];

/// The environment of a `clyote` child and the mask over the secret values in it.
fn environment(cli: &Cli) -> Result<(Vec<(OsString, OsString)>, Mask), String> {
    let mut variables = Vec::new();
    let mut secrets = Vec::new();
    for name in BASE_ENVIRONMENT.into_iter().chain([
        clyote_core::product::env::CONFIG_DIR,
        // A mirror of the published manifests is where the server's commands read them too,
        // and a server told not to download holds them to it.
        clyote_core::product::env::SOURCES_URL,
        clyote_core::product::env::SOURCES_DOWNLOAD,
    ]) {
        if let Some(value) = std::env::var_os(name) {
            variables.push((OsString::from(name), value));
        }
    }
    // A child gets no HOME, which would open the way to cloud logins, and still keeps the samples
    // and the cache where a person's commands keep them.
    if let Some(own) = clyote_core::home::own_folder() {
        variables.push((OsString::from(product::env::OWN_FOLDER), own.into()));
    }
    // The installation's token limit is the operator's, set where the server runs, and every
    // `clyote enrich` the server starts must keep it.
    for name in TOKEN_ENVIRONMENT {
        if let Some(value) = std::env::var_os(name) {
            variables.push((OsString::from(name), value));
        }
    }
    // Before any name is printed.
    for (flag, names) in [
        ("--secret-env", &cli.server.secret_env),
        ("--pass-env", &cli.server.pass_env),
    ] {
        if !names.iter().all(|name| install::is_variable_name(name)) {
            return Err(refusal(
                confine::ARGUMENT_INVALID,
                &install::not_a_name(flag),
            ));
        }
    }
    if !cli
        .server
        .secret_ref
        .iter()
        .all(|reference| guard::names_a_store(reference))
    {
        return Err(refusal(confine::ARGUMENT_INVALID, NOT_A_REFERENCE));
    }
    for name in &cli.server.pass_env {
        match std::env::var_os(name) {
            Some(value) => variables.push((OsString::from(name), value)),
            None => eprintln!("clyote mcp: --pass-env {name}: the variable is not set"),
        }
    }
    for name in &cli.server.secret_env {
        let Some(value) = std::env::var_os(name).filter(|value| !unresolved(name, value)) else {
            eprintln!(
                "clyote mcp: --secret-env {name}: the variable is not set; a line of a project's `.env` can give it"
            );
            continue;
        };
        match value.to_str() {
            Some(text) if text.len() >= MIN_SECRET_BYTES => secrets.push(text.to_owned()),
            _ => {
                return Err(refusal(
                    SECRET_UNMASKABLE,
                    &format!(
                        "the value of {name} is shorter than {MIN_SECRET_BYTES} bytes or is not UTF-8, so it cannot be masked. Give a longer value."
                    ),
                ));
            }
        }
        variables.push((OsString::from(name), value));
    }
    // Only with `--secret-ref` is a store held to a list, and the list is what a document may
    // name. A command reads the operator's own passwords beside it. After everything passed on,
    // so that it wins.
    if !cli.server.secret_ref.is_empty() {
        variables.push((
            OsString::from(product::env::SECRET_REFS),
            OsString::from(cli.server.secret_ref.join("\n")),
        ));
    }
    // A command that loads a Pipeline writes a missing published manifest into the project, which
    // is an effect: without them it says which file is missing.
    if !cli.server.allow_effects {
        variables.push((
            OsString::from(product::env::SOURCES_DOWNLOAD),
            OsString::from("off"),
        ));
    }
    // A name of a project's `.env` is taken only when it is listed, as a variable is. Last, so
    // that it wins over anything passed on.
    let listed = cli.server.secret_env.clone();
    variables.push((
        OsString::from(clyote_core::product::env::DOTENV_NAMES),
        OsString::from(listed.join(",")),
    ));
    Ok((variables, Mask::new(&secrets).listing(listed)))
}

/// Whether `value` gives `name` no value: it is empty, or it is the reference that `mcp install`
/// writes in a client's entry, which the client passed on without resolving it. The name is then
/// looked for where an unset one is.
fn unresolved(name: &str, value: &std::ffi::OsStr) -> bool {
    value.to_str().is_some_and(|value| {
        value.is_empty()
            || value == format!("${name}")
            || value == format!("${{{name}}}")
            || value == format!("${{env:{name}}}")
    })
}

/// Verify installed executables under a smaller deadline than tool requests.
fn probe(server: &Server, program: &Located, args: &[&str]) -> child::Ended {
    let mut command = tools::command_for(server, program, ChildEnvironment::Probe);
    command.args(args);
    server.running.run_with_timeout(
        &serde_json::Value::Null,
        command,
        std::time::Duration::from_secs(10),
    )
}

/// The audit log, opened for append. `--allow-effects` without one is refused: a call that
/// changes something is always recorded.
fn open_audit_log(cli: &Cli, workdir: &Workdir, policy: &Policy) -> Result<Option<Audit>, String> {
    let Some(path) = &cli.server.audit_log else {
        return if cli.server.allow_effects {
            Err(refusal(
                AUDIT_LOG_REQUIRED,
                "--allow-effects needs --audit-log FILE, so that every call is recorded.",
            ))
        } else {
            Ok(None)
        };
    };
    let absolute = if path.is_absolute() {
        path.clone()
    } else {
        workdir.root().join(path)
    };
    let target = Workdir::resolve(&absolute).ok_or_else(|| {
        refusal(
            AUDIT_LOG_UNWRITABLE,
            &format!("{} cannot be resolved.", path.display()),
        )
    })?;
    // The log is for the operator. A path a tool can name, or a document a call can link, must
    // not lead to it: the working directory and every path an allow-list names are out.
    // A location is a bucket or a path; a bucket name read as a path from the working directory
    // lies inside it, which is the first entry already, and an absolute path is taken as it is.
    let places = policy.pipelines.iter().cloned().chain(
        cli.server
            .allow_destination_location
            .iter()
            .filter_map(|place| Workdir::resolve(&workdir.root().join(place))),
    );
    let inside = std::iter::once(workdir.root().to_path_buf())
        .chain(places)
        .find(|place| target.starts_with(place));
    if let Some(place) = inside {
        return Err(refusal(
            AUDIT_LOG_EXPOSED,
            &format!(
                "{} lies inside {}, which a tool can read or change. Put the audit log in a directory only the operator can change.",
                target.display(),
                place.display()
            ),
        ));
    }
    Audit::open(&target).map(Some).map_err(|error| {
        refusal(
            AUDIT_LOG_UNWRITABLE,
            &format!(
                "{} cannot be opened for append: {}.",
                target.display(),
                error.kind()
            ),
        )
    })
}

/// The lists and the bound of the server. A Pipeline on the list is a path in the working
/// directory, read from its root, as the path of a tool argument is.
fn policy(cli: &Cli, workdir: &Workdir) -> Result<Policy, String> {
    let mut pipelines = Vec::new();
    for path in &cli.server.allow_pipeline {
        let resolved = path
            .to_str()
            .and_then(|text| workdir.inside(workdir.root(), text, "/allow-pipeline").ok())
            .ok_or_else(|| {
                refusal(
                    ALLOW_LIST_INVALID,
                    &format!(
                        "--allow-pipeline {} is not a path inside the working directory.",
                        path.display()
                    ),
                )
            })?;
        pipelines.push(resolved);
    }
    if cli
        .server
        .allow_destination_location
        .iter()
        .any(String::is_empty)
    {
        return Err(refusal(
            ALLOW_LIST_INVALID,
            "--allow-destination-location needs a bucket, a directory or a host and schema.",
        ));
    }
    let mut policy = Policy::new(
        pipelines,
        cli.server.allow_destination_location.clone(),
        cli.server.max_destructive_calls,
    );
    policy.location = cli
        .server
        .config_location
        .clone()
        .or_else(|| {
            std::env::var(product::env::CONFIG_LOCATION)
                .ok()
                .filter(|value| !value.is_empty())
        })
        .map(address)
        .transpose()?;
    if let Some(text) = &cli.server.publish_to {
        if !cli.server.allow_effects {
            return Err(refusal(
                confine::ARGUMENT_INVALID,
                "--publish-to needs --allow-effects, since publishing writes.",
            ));
        }
        if !policy.pipelines.is_empty() || !policy.locations.is_empty() {
            return Err(refusal(
                ALLOW_LIST_INVALID,
                "--publish-to publishes every pipeline of the project, which no allow-list can \
                 bound: leave out --allow-pipeline and --allow-destination-location.",
            ));
        }
        let address = address(text.clone())?;
        if matches!(address.location, Location::Folder(_)) {
            return Err(refusal(
                config_location::LOCATION_INVALID,
                "--publish-to takes a gs://, s3://, az:// or postgres:// address, not a folder.",
            ));
        }
        policy.publish_to = Some(address);
    }
    Ok(policy)
}

/// A config location of the server, read without connecting to it.
fn address(text: String) -> Result<Address, String> {
    let location = Location::parse(&text)
        .map_err(|message| refusal(config_location::LOCATION_INVALID, message))?;
    Ok(Address { text, location })
}

/// What `--allow-effects` without `--workdir` is told: with no audit log either, both are named
/// at once.
fn needs_workdir(has_audit_log: bool) -> &'static str {
    if has_audit_log {
        "--allow-effects needs --workdir DIR, so that you choose what the server may change."
    } else {
        "--allow-effects needs --workdir DIR, so that you choose what the server may change, and --audit-log FILE outside DIR, so that every call is recorded."
    }
}

/// The working directory: `--workdir`, or the current directory for a server that only reads.
fn open_workdir(cli: &Cli) -> Result<Workdir, String> {
    // Cursor's command-line agent starts the server in the project and leaves the name as it is.
    let given = cli.server.workdir.as_ref().filter(|path| {
        cli.server.allow_effects || path.as_path() != std::path::Path::new(WORKSPACE_FOLDER)
    });
    let (path, named) = match given {
        Some(path) => (path.clone(), "--workdir"),
        None if cli.server.allow_effects => {
            return Err(refusal(
                WORKDIR_INVALID,
                needs_workdir(cli.server.audit_log.is_some()),
            ));
        }
        None => (
            std::env::current_dir().map_err(|error| {
                refusal(
                    WORKDIR_INVALID,
                    &format!(
                        "the current directory cannot be read: {}. Give --workdir DIR.",
                        error.kind()
                    ),
                )
            })?,
            "the current directory",
        ),
    };
    let workdir = Workdir::open(&path).ok_or_else(|| {
        refusal(
            WORKDIR_INVALID,
            &format!("{} is not a directory.", path.display()),
        )
    })?;
    let home = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from);
    if too_broad(workdir.root(), home.as_deref()) {
        return Err(refusal(
            WORKDIR_INVALID,
            &format!(
                "{named} is {}, your home directory or `/`, where a tool could read every file. Give --workdir a project directory.",
                workdir.root().display()
            ),
        ));
    }
    Ok(workdir)
}

fn start(cli: &Cli) -> Result<Server, String> {
    let workdir = open_workdir(cli)?;
    let policy = policy(cli, &workdir)?;
    let audit = open_audit_log(cli, &workdir, &policy)?;
    let (environment, mask) = environment(cli)?;
    let unavailable = |reason: String| {
        refusal(
            CLYOTE_UNAVAILABLE,
            &format!(
                "{reason} Unset CLYOTE_BIN or set it to clyote {}; a separate clyote mcp needs clyote beside it.",
                env!("CARGO_PKG_VERSION")
            ),
        )
    };
    let clyote = clyote_runtime::companion::installed(&clyote_runtime::companion::CLYOTE)
        .map_err(|reason| unavailable(reason.lines().collect::<Vec<_>>().join(" ")))?;
    let mut server = Server {
        workdir,
        allow_effects: cli.server.allow_effects,
        clyote,
        environment,
        mask,
        running: Arc::default(),
        companions: Executables::default(),
        feature_commands: Default::default(),
        policy,
        audit,
    };
    // The same check `clyote` makes of its companions: the product and the version, before any
    // document is handed over.
    let expected = format!("clyote {}", env!("CARGO_PKG_VERSION"));
    let program = server.clyote.path.display();
    match probe(&server, &server.clyote, &["--version"]) {
        child::Ended::Finished(output)
            if output.exit_code == Some(0)
                && !output.stdout_cut
                && String::from_utf8_lossy(&output.stdout).trim() == expected => {}
        child::Ended::NotStarted(error) => {
            return Err(unavailable(format!(
                "{program} did not start: {}.",
                error.kind()
            )));
        }
        _ => {
            return Err(unavailable(format!(
                "{program} did not report `{expected}`."
            )));
        }
    }
    for companion in Companion::ALL {
        let Some(located) = companion::locate(companion)? else {
            continue;
        };
        verify_companion(&server, companion, &located)?;
        server.companions.set(companion, located);
    }
    for &(name, path, companion, _) in tools::FEATURE_COMMANDS {
        let program = match companion {
            Some(companion) => server.companions.get(companion),
            None => Some(&server.clyote),
        };
        let Some(program) = program else { continue };
        // The help lists the command with the kind of the name after its words.
        let is_the_command = |said: &serde_json::Value| {
            path.iter()
                .enumerate()
                .all(|(at, word)| said[at].as_str() == Some(*word))
        };
        let args: Vec<&str> = ["help", "--json"]
            .into_iter()
            .chain(path.iter().copied())
            .collect();
        if let child::Ended::Finished(output) = probe(&server, program, &args)
            && output.exit_code == Some(0)
            && !output.stdout_cut
            && let Ok(help) = serde_json::from_slice::<serde_json::Value>(&output.stdout)
            && is_the_command(&help["commands"][0]["path"])
            && help["commands"][0]["available"] != false
        {
            server.feature_commands.insert(name);
        }
    }
    Ok(server)
}

/// The companion at `located` must report this companion's product and this version.
fn verify_companion(
    server: &Server,
    companion: Companion,
    located: &Located,
) -> Result<(), String> {
    let flags: &[&str] = if companion == Companion::Ops {
        &["--version"]
    } else {
        &["--version", "--json"]
    };
    let matches_identity = |bytes: &[u8]| {
        if companion == Companion::Ops {
            String::from_utf8_lossy(bytes).trim()
                == concat!("clyote ops ", env!("CARGO_PKG_VERSION"))
        } else {
            companion::reports_this_release(companion, bytes)
        }
    };
    let path = &located.path;
    match probe(server, located, flags) {
        child::Ended::Finished(output)
            if output.exit_code == Some(0)
                && !output.stdout_cut
                && matches_identity(&output.stdout) =>
        {
            Ok(())
        }
        child::Ended::NotStarted(error) => Err(companion::refusal(
            companion,
            &format!("{} did not start: {}.", path.display(), error.kind()),
        )),
        _ => Err(companion::refusal(
            companion,
            &format!(
                "{} did not report `{} {}`.",
                path.display(),
                companion.command(),
                env!("CARGO_PKG_VERSION")
            ),
        )),
    }
}

/// Run `clyote mcp` with `args`, the program name first. It is the whole of a process: it installs
/// the panic hook and starts the telemetry, each of which a process has once, and a termination
/// signal ends the process from here.
pub fn run(args: Vec<OsString>) -> ExitCode {
    clyote_runtime::panic_hook::install();
    let args = clyote_runtime::cli::named(args, product::command::MCP);
    let cli = match clyote_runtime::exit::parse_cli_from_with_help::<Cli>(&args) {
        Ok(cli) => cli,
        Err(code) => return code,
    };
    match &cli.command {
        Some(Command::Help { path }) => {
            return clyote_runtime::help::run_help_command(
                &Cli::command(),
                COMMAND_ANNOTATIONS,
                path,
                cli.json,
            );
        }
        // An option before the subcommand would be read and dropped.
        Some(Command::Install(_) | Command::Remove(_)) if !cli.server.is_default() => {
            eprintln!(
                "{}: put the options of the server after `install <client>`.",
                confine::ARGUMENT_INVALID
            );
            return ExitCode::from(EXIT_NOT_STARTED);
        }
        Some(Command::Install(command)) => return install::run_install(command, cli.json),
        Some(Command::Remove(command)) => return install::run_remove(command, cli.json),
        None => {}
    }
    // Started before `start`, so a refusal to start is counted by its class and exported.
    let _telemetry = clyote_runtime::telemetry::ProcessTelemetry::from_environment(
        product::binary::MCP,
        env!("CARGO_PKG_VERSION"),
    );
    let server = match start(&cli) {
        Ok(server) => server,
        Err(message) => {
            eprintln!("{message}");
            clyote_runtime::telemetry::record_start_failure(start_failure::class_of(&message));
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    let line = |located: &Located| match located.source {
        LocationSource::Own(_) => "built in".to_owned(),
        LocationSource::Env | LocationSource::Beside => located.path.display().to_string(),
    };
    let companion_line = |companion: Companion| {
        server
            .companions
            .get(companion)
            .map_or_else(|| "not found".to_owned(), line)
    };
    eprintln!(
        "{}",
        server.mask.text(&format!(
            "clyote mcp {}: working directory {}; clyote {}; transform stage {}; clyote enrich {}; clyote ops {}; tools that write: {}; audit log: {}",
            env!("CARGO_PKG_VERSION"),
            server.workdir.root().display(),
            line(&server.clyote),
            companion_line(Companion::Transform),
            companion_line(Companion::Enrich),
            companion_line(Companion::Ops),
            if server.allow_effects { "on" } else { "off" },
            if server.audit.is_some() { "on" } else { "off" }
        ))
    );
    // A termination signal ends the child of the request being served, flushes the telemetry
    // produced so far within its bound, and exits; the default action would skip both.
    let running = std::sync::Arc::clone(&server.running);
    let _ = clyote_runtime::cancellation::on_termination(move || {
        running.terminate_current();
        location::discard();
        clyote_runtime::telemetry::shutdown();
        std::process::exit(i32::from(EXIT_SUCCESS));
    });
    let input = std::io::BufReader::new(std::io::stdin());
    match protocol::serve(&server, input, &mut std::io::stdout().lock()) {
        Ok(()) => ExitCode::from(EXIT_SUCCESS),
        // The client closed standard output: there is no one left to answer.
        Err(_) => ExitCode::from(EXIT_FAILURE),
    }
}

#[cfg(test)]
#[path = "../tests/unit/golden_paths.rs"]
mod golden_paths_tests;

#[cfg(test)]
mod locate_tests {
    use super::*;

    #[test]
    fn clyote_mcp_help_tree_has_no_drift() {
        clyote_runtime::help::verify_tree(&Cli::command(), COMMAND_ANNOTATIONS)
            .unwrap_or_else(|errors| panic!("clyote mcp help drifted:\n{}", errors.join("\n")));
    }

    /// The audit log is the operator's: inside the working directory, or through a link into it,
    /// it is refused at start-up.
    #[cfg(unix)]
    #[test]
    fn an_audit_log_a_tool_can_reach_is_refused() {
        let dir = std::env::temp_dir().join(format!("clyote-mcp-audit-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("work")).unwrap();
        std::fs::create_dir_all(dir.join("outside")).unwrap();
        std::os::unix::fs::symlink(dir.join("work"), dir.join("outside/link")).unwrap();
        let workdir = Workdir::open(&dir.join("work")).unwrap();
        for log in ["audit.jsonl", "../outside/link/audit.jsonl"] {
            let cli = Cli::try_parse_from([product::binary::MCP, "--audit-log", log]).unwrap();
            let Err(message) = open_audit_log(&cli, &workdir, &guard::Policy::open()) else {
                panic!("{log} was opened");
            };
            assert!(message.starts_with(AUDIT_LOG_EXPOSED), "{message}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
