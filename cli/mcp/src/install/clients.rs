//! The clients the installer knows: how each is found, where it keeps its servers, what an entry
//! looks like there, the command it has for adding one, and the agent files it reads.
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use clap::ValueEnum;
use clyote_core::product;
use serde_json::{Map, Value, json};

use super::Host;

/// The skill that teaches an agent the path from API documentation to data.
pub(super) const SKILL: &str = include_str!(concat!("../../agent/", clyote_core::skill_path!()));
/// The Claude Code subagent that follows the skill.
pub(super) const SUBAGENT: &str =
    include_str!(concat!("../../agent/", clyote_core::subagent_path!()));

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(crate) enum Client {
    Claude,
    Codex,
    Agy,
    Opencode,
    Vscode,
    Copilot,
    Cursor,
    Gemini,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Scope {
    User,
    Project,
}

impl Scope {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Project => "project",
        }
    }
}

/// The entry to write: the program and its arguments, and the variables a client has to forward.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Entry {
    pub(super) command: String,
    pub(super) args: Vec<String>,
    pub(super) env_names: Vec<String>,
    /// Tools with effects are offered, so a call may run for as long as the server allows.
    pub(super) effects: bool,
}

/// Where a client keeps its servers, for one scope.
pub(super) struct Config {
    pub(super) file: PathBuf,
    /// The keys that lead to the object of servers in a JSON file; none for TOML.
    pub(super) servers: Option<&'static [&'static str]>,
}

/// What the path of a user's file starts from.
enum Base {
    /// The directory `variable` names, else `below` under the home directory.
    Home {
        variable: Option<&'static str>,
        below: &'static str,
    },
    /// The directory of the user settings of a desktop editor.
    Editor,
}

/// How a JSON file holds one entry.
struct Shape {
    /// The value of `type`, when the client writes one.
    kind: Option<&'static str>,
    /// The program and its arguments are one list under `command`.
    one_list: bool,
    /// An empty `env` object is part of the entry.
    empty_env: bool,
    /// The list of tools the entry allows is part of it: all of them.
    all_tools: bool,
}

const PLAIN: Shape = Shape {
    kind: None,
    one_list: false,
    empty_env: false,
    all_tools: false,
};

/// How a client gives a server the variables of its own environment.
enum Forward {
    /// The server gets them without being told.
    Inherited,
    /// The entry refers to each, with the text before and after its name.
    Reference(&'static str, &'static str),
    /// The entry refers to each as a shell variable.
    Variable,
    /// The entry lists their names.
    Listed,
}

/// The client's own command. `{scope}` and `{name}` in its words are filled in.
struct Cli {
    add: Add,
    remove: Option<&'static [&'static str]>,
    /// Adding a name that exists replaces it; otherwise it is removed first.
    replaces: bool,
}

enum Add {
    /// These words, then the program and its arguments.
    Words(&'static [&'static str]),
    /// This option, then the entry as one JSON object that holds its name.
    Json(&'static str),
}

/// What a client does with a file that holds comments or trailing commas.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Comments {
    /// It reads them, and its command, when it has one, keeps them.
    Kept,
    /// It reads them, and its command writes the file without them.
    DroppedByCommand,
    /// It cannot read the file.
    Unread,
}

/// What one client is and where it keeps things. A client is one of these rows and nothing else.
pub(super) struct Spec {
    id: &'static str,
    title: &'static str,
    /// The programs that mean the client is installed, the first being the one a person types.
    programs: &'static [&'static str],
    /// A program that resolves to a file with this in its path is a placeholder for the client.
    placeholder: Option<&'static str>,
    /// A directory under the home that also means the client is installed.
    home_marker: Option<&'static str>,
    project_file: &'static str,
    user_file: (Base, &'static str),
    /// The file may also have the extension `.jsonc`.
    or_jsonc: bool,
    servers: Option<&'static [&'static str]>,
    shape: Shape,
    env: Forward,
    user_cli: Option<Cli>,
    project_cli: Option<Cli>,
    pub(super) comments: Comments,
    /// The directory of a project that holds the client's skills.
    skills: &'static str,
    /// The client also reads a subagent file.
    subagent: bool,
    /// The scopes where the entry names the folder the editor has open as the working directory.
    pub(super) open_folder: &'static [Scope],
    /// Said after adding it to a project.
    pub(super) project_note: Option<&'static str>,
    /// Said after adding it for the user without a working directory.
    pub(super) user_note: Option<&'static str>,
    /// The client may need the variables written into its file by hand.
    pub(super) variables_by_hand: bool,
}

/// A client with a configuration file and nothing else; each row says where it differs.
const FILE_ONLY: Spec = Spec {
    id: "",
    title: "",
    programs: &[],
    placeholder: None,
    home_marker: None,
    project_file: "",
    user_file: (
        Base::Home {
            variable: None,
            below: "",
        },
        "",
    ),
    or_jsonc: false,
    servers: Some(&["mcpServers"]),
    shape: PLAIN,
    env: Forward::Inherited,
    user_cli: None,
    project_cli: None,
    comments: Comments::Kept,
    skills: ".agents",
    subagent: false,
    open_folder: &[],
    project_note: None,
    user_note: None,
    variables_by_hand: false,
};

const CLAUDE_CLI: Cli = Cli {
    add: Add::Words(&["mcp", "add", "--scope", "{scope}", "{name}", "--"]),
    remove: Some(&["mcp", "remove", "--scope", "{scope}", "{name}"]),
    replaces: false,
};

const CLAUDE: Spec = Spec {
    id: "claude",
    title: "Claude Code",
    programs: &["claude"],
    project_file: ".mcp.json",
    user_file: (
        Base::Home {
            variable: Some("CLAUDE_CONFIG_DIR"),
            below: "",
        },
        ".claude.json",
    ),
    shape: Shape {
        kind: Some("stdio"),
        empty_env: true,
        ..PLAIN
    },
    user_cli: Some(CLAUDE_CLI),
    project_cli: Some(CLAUDE_CLI),
    comments: Comments::Unread,
    skills: ".claude",
    subagent: true,
    project_note: Some(
        "Claude Code asks you to approve a server of .mcp.json before it starts it.",
    ),
    ..FILE_ONLY
};

/// `mcp add <name> -- <program>` and `mcp remove <name>`, for the user only.
const ADD_AND_REMOVE: Cli = Cli {
    add: Add::Words(&["mcp", "add", "{name}", "--"]),
    remove: Some(&["mcp", "remove", "{name}"]),
    replaces: true,
};

const CODEX: Spec = Spec {
    id: "codex",
    title: "Codex",
    programs: &["codex"],
    project_file: ".codex/config.toml",
    user_file: (
        Base::Home {
            variable: Some("CODEX_HOME"),
            below: ".codex",
        },
        "config.toml",
    ),
    servers: None,
    env: Forward::Listed,
    user_cli: Some(ADD_AND_REMOVE),
    project_note: Some("Codex reads the .codex/config.toml of a project you trust."),
    ..FILE_ONLY
};

const AGY: Spec = Spec {
    id: "agy",
    title: "Antigravity CLI",
    programs: &["agy"],
    project_file: ".agents/mcp_config.json",
    user_file: (
        Base::Home {
            variable: None,
            below: ".gemini/config",
        },
        "mcp_config.json",
    ),
    user_cli: Some(ADD_AND_REMOVE),
    comments: Comments::Unread,
    ..FILE_ONLY
};

const OPENCODE: Spec = Spec {
    id: "opencode",
    title: "OpenCode",
    programs: &["opencode"],
    project_file: "opencode.json",
    user_file: (
        Base::Home {
            variable: Some("XDG_CONFIG_HOME"),
            below: ".config",
        },
        "opencode/opencode.json",
    ),
    or_jsonc: true,
    servers: Some(&["mcp", "servers"]),
    shape: Shape {
        kind: Some("local"),
        one_list: true,
        ..PLAIN
    },
    user_cli: Some(Cli {
        add: Add::Words(&["mcp", "add", "{name}", "--global", "--"]),
        remove: None,
        replaces: true,
    }),
    project_cli: Some(Cli {
        add: Add::Words(&["mcp", "add", "{name}", "--"]),
        remove: None,
        replaces: true,
    }),
    ..FILE_ONLY
};

const VSCODE: Spec = Spec {
    id: "vscode",
    title: "VS Code",
    programs: &["code"],
    project_file: ".vscode/mcp.json",
    user_file: (Base::Editor, "Code/User/mcp.json"),
    servers: Some(&["servers"]),
    shape: Shape {
        kind: Some("stdio"),
        ..PLAIN
    },
    comments: Comments::DroppedByCommand,
    env: Forward::Reference("${env:", "}"),
    user_cli: Some(Cli {
        add: Add::Json("--add-mcp"),
        remove: None,
        replaces: true,
    }),
    skills: ".github",
    open_folder: &[Scope::User, Scope::Project],
    ..FILE_ONLY
};

const COPILOT: Spec = Spec {
    id: "copilot",
    title: "GitHub Copilot CLI",
    programs: &["copilot"],
    // VS Code ships a `copilot` that only says the CLI is not installed.
    placeholder: Some("copilot-shim"),
    project_file: ".github/mcp.json",
    user_file: (
        Base::Home {
            variable: Some("COPILOT_HOME"),
            below: ".copilot",
        },
        "mcp-config.json",
    ),
    shape: Shape {
        kind: Some("local"),
        all_tools: true,
        ..PLAIN
    },
    skills: ".github",
    variables_by_hand: true,
    ..FILE_ONLY
};

const CURSOR: Spec = Spec {
    id: "cursor",
    title: "Cursor",
    programs: &["cursor", "cursor-agent"],
    home_marker: Some(".cursor"),
    project_file: ".cursor/mcp.json",
    user_file: (
        Base::Home {
            variable: None,
            below: ".cursor",
        },
        "mcp.json",
    ),
    shape: Shape {
        kind: Some("stdio"),
        ..PLAIN
    },
    env: Forward::Reference("${env:", "}"),
    open_folder: &[Scope::Project],
    user_note: Some(
        "If Cursor starts the server outside your project, it refuses to run: use --project or --workdir.",
    ),
    ..FILE_ONLY
};

const GEMINI: Spec = Spec {
    id: "gemini",
    title: "Gemini CLI",
    programs: &["gemini"],
    project_file: ".gemini/settings.json",
    user_file: (
        Base::Home {
            variable: Some("GEMINI_CLI_HOME"),
            below: "",
        },
        ".gemini/settings.json",
    ),
    env: Forward::Variable,
    ..FILE_ONLY
};

impl Client {
    /// The row of this client: everything the installer does differently for it.
    pub(super) fn spec(self) -> &'static Spec {
        match self {
            Self::Claude => &CLAUDE,
            Self::Codex => &CODEX,
            Self::Agy => &AGY,
            Self::Opencode => &OPENCODE,
            Self::Vscode => &VSCODE,
            Self::Copilot => &COPILOT,
            Self::Cursor => &CURSOR,
            Self::Gemini => &GEMINI,
        }
    }

    pub(super) fn id(self) -> &'static str {
        self.spec().id
    }

    pub(super) fn title(self) -> &'static str {
        self.spec().title
    }

    /// The program of the client as a person types it.
    pub(super) fn program(self) -> &'static str {
        self.spec().programs.first().copied().unwrap_or(self.id())
    }

    /// The program of the client, when it is on this machine.
    pub(super) fn find(self, host: &Host) -> Option<PathBuf> {
        let spec = self.spec();
        spec.programs
            .iter()
            .filter_map(|program| host.which(program))
            .find(|path| !spec.placeholder.is_some_and(|part| links_to(path, part)))
            .or_else(|| {
                let marker = spec.home_marker?;
                host.home
                    .as_ref()
                    .map(|home| home.join(marker))
                    .filter(|directory| directory.is_dir())
            })
    }

    /// The configuration file of `scope`; `None` when the home directory it needs is unknown.
    pub(super) fn config(self, host: &Host, scope: Scope) -> Option<Config> {
        let spec = self.spec();
        let file = match scope {
            Scope::Project => host.cwd.join(spec.project_file),
            Scope::User => {
                let (base, file) = &spec.user_file;
                let directory = match base {
                    Base::Home { variable, below } => variable
                        .and_then(|variable| host.directory(variable))
                        .or_else(|| host.home.as_ref().map(|home| home.join(below))),
                    Base::Editor => editor_user_directory(host),
                }?;
                directory.join(file)
            }
        };
        let commented = file.with_extension("jsonc");
        let file = if spec.or_jsonc && !file.exists() && commented.exists() {
            commented
        } else {
            file
        };
        Some(Config {
            file,
            servers: spec.servers,
        })
    }

    /// The second name the client's file may have, for one that reads `.json` and `.jsonc`.
    pub(super) fn other_file(self, file: &Path) -> Option<PathBuf> {
        let commented = file.extension().is_some_and(|name| name == "jsonc");
        self.spec()
            .or_jsonc
            .then(|| file.with_extension(if commented { "json" } else { "jsonc" }))
    }

    fn cli(self, scope: Scope) -> Option<&'static Cli> {
        let spec = self.spec();
        match scope {
            Scope::User => spec.user_cli.as_ref(),
            Scope::Project => spec.project_cli.as_ref(),
        }
    }

    /// The arguments of the client's own command that adds `entry`, when it has one for `scope`.
    pub(super) fn add_command(
        self,
        scope: Scope,
        name: &str,
        entry: &Entry,
    ) -> Option<Vec<String>> {
        match &self.cli(scope)?.add {
            Add::Words(words) => {
                let mut words = filled(words, scope, name);
                words.push(entry.command.clone());
                words.extend(entry.args.iter().cloned());
                Some(words)
            }
            Add::Json(option) => {
                let mut value = self.value(entry);
                value["name"] = Value::from(name);
                Some(vec![(*option).to_owned(), value.to_string()])
            }
        }
    }

    /// The arguments of the client's own command that removes the entry, when it has one.
    pub(super) fn remove_command(self, scope: Scope, name: &str) -> Option<Vec<String>> {
        self.cli(scope)?
            .remove
            .map(|words| filled(words, scope, name))
    }

    /// Whether the client's own command replaces an entry of the same name.
    pub(super) fn add_replaces(self, scope: Scope) -> bool {
        self.cli(scope).is_some_and(|cli| cli.replaces)
    }

    /// The entry as the client's JSON file holds it.
    pub(super) fn value(self, entry: &Entry) -> Value {
        let spec = self.spec();
        let (command, args) = (&entry.command, &entry.args);
        let mut value = if spec.shape.one_list {
            let words: Vec<&String> = std::iter::once(command).chain(args).collect();
            json!({"command": words})
        } else {
            json!({"command": command, "args": args})
        };
        if let Some(kind) = spec.shape.kind {
            value["type"] = Value::from(kind);
        }
        if spec.shape.all_tools {
            value["tools"] = json!(["*"]);
        }
        if spec.shape.empty_env {
            value["env"] = json!({});
        }
        let reference = |name: &str| match spec.env {
            Forward::Reference(before, after) => Some(format!("{before}{name}{after}")),
            Forward::Variable => Some(format!("${name}")),
            Forward::Inherited | Forward::Listed => None,
        };
        let forwarded: Map<String, Value> = entry
            .env_names
            .iter()
            .filter_map(|name| Some((name.clone(), Value::from(reference(name)?))))
            .collect();
        if !forwarded.is_empty() {
            value["env"] = Value::Object(forwarded);
        }
        value
    }

    /// The keys of the TOML table of `entry`, each with its value as written.
    pub(super) fn toml_values(entry: &Entry) -> Vec<(&'static str, String)> {
        // A JSON string or list of strings is the same value in TOML.
        let mut values = vec![
            ("command", json!(entry.command).to_string()),
            ("args", json!(entry.args).to_string()),
        ];
        if !entry.env_names.is_empty() {
            values.push(("env_vars", json!(entry.env_names).to_string()));
        }
        if entry.effects {
            // The client gives a call 60 seconds by default; the server gives a command 900.
            values.push(("tool_timeout_sec", "900".to_owned()));
        }
        values
    }

    /// The program, the arguments and the forwarded variables of a JSON entry.
    pub(super) fn read_value(value: &Value) -> (String, Vec<String>, Vec<String>) {
        let texts = |value: &Value| -> Vec<String> {
            value
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|item| item.as_str().map(str::to_owned))
                .collect()
        };
        let forwarded = value["env"]
            .as_object()
            .map(|env| env.keys().cloned().collect())
            .unwrap_or_default();
        if value["command"].is_array() {
            let mut words = texts(&value["command"]).into_iter();
            let command = words.next().unwrap_or_default();
            return (command, words.collect(), forwarded);
        }
        let command = value["command"].as_str().unwrap_or_default().to_owned();
        (command, texts(&value["args"]), forwarded)
    }

    /// Whether this client has to name each variable it forwards to a server.
    pub(super) fn names_variables(self) -> bool {
        !matches!(self.spec().env, Forward::Inherited)
    }

    /// The directory of a project that holds this client's skills.
    pub(super) fn skill_directory(self) -> &'static str {
        self.spec().skills
    }

    /// The agent files of a project: each path below the project and its text.
    pub(super) fn agent_files(self) -> Vec<(String, &'static str)> {
        let directory = self.skill_directory();
        let mut files = vec![(format!("{directory}/{}", clyote_core::skill_path!()), SKILL)];
        if self.spec().subagent {
            files.push((
                format!("{directory}/{}", clyote_core::subagent_path!()),
                SUBAGENT,
            ));
        }
        files
    }
}

/// `words` with the scope and the name of the entry filled in.
fn filled(words: &[&str], scope: Scope, name: &str) -> Vec<String> {
    words
        .iter()
        .map(|word| match *word {
            "{scope}" => scope.name().to_owned(),
            "{name}" => name.to_owned(),
            other => other.to_owned(),
        })
        .collect()
}

/// Whether `command` with `args` starts this server: the executable of the product with `mcp`
/// first, or the server's own executable.
pub(super) fn starts_this_server(command: &str, args: &[String]) -> bool {
    let stem = Path::new(command)
        .file_stem()
        .map(OsString::from)
        .unwrap_or_default();
    stem == product::binary::MCP
        || (stem == product::binary::CLI && args.first().is_some_and(|word| word == "mcp"))
}

fn links_to(path: &Path, part: &str) -> bool {
    std::fs::canonicalize(path)
        .unwrap_or_else(|_| path.to_path_buf())
        .to_string_lossy()
        .contains(part)
}

/// The directory that holds the user settings of a desktop editor.
fn editor_user_directory(host: &Host) -> Option<PathBuf> {
    if host.windows {
        return host.directory("APPDATA");
    }
    let home = host.home.as_ref()?;
    if host.macos {
        return Some(home.join("Library/Application Support"));
    }
    Some(
        host.directory("XDG_CONFIG_HOME")
            .unwrap_or_else(|| home.join(".config")),
    )
}
