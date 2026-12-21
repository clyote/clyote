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

impl Client {
    pub(super) fn id(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::Agy => "agy",
            Self::Opencode => "opencode",
            Self::Vscode => "vscode",
            Self::Copilot => "copilot",
            Self::Cursor => "cursor",
            Self::Gemini => "gemini",
        }
    }

    pub(super) fn title(self) -> &'static str {
        match self {
            Self::Claude => "Claude Code",
            Self::Codex => "Codex",
            Self::Agy => "Antigravity CLI",
            Self::Opencode => "OpenCode",
            Self::Vscode => "VS Code",
            Self::Copilot => "GitHub Copilot CLI",
            Self::Cursor => "Cursor",
            Self::Gemini => "Gemini CLI",
        }
    }

    /// The program of the client, when it is on this machine.
    pub(super) fn find(self, host: &Host) -> Option<PathBuf> {
        match self {
            Self::Vscode => host.which("code"),
            // VS Code ships a `copilot` that only says the CLI is not installed.
            Self::Copilot => host
                .which("copilot")
                .filter(|path| !links_to(path, "copilot-shim")),
            Self::Cursor => host
                .which("cursor")
                .or_else(|| host.which("cursor-agent"))
                .or_else(|| {
                    host.home
                        .as_ref()
                        .map(|home| home.join(".cursor"))
                        .filter(|directory| directory.is_dir())
                }),
            _ => host.which(self.id()),
        }
    }

    /// The configuration file of `scope`; `None` when the home directory it needs is unknown.
    pub(super) fn config(self, host: &Host, scope: Scope) -> Option<Config> {
        let project = |path: &str| Some(host.cwd.join(path));
        let under = |variable: &str, default: &str| {
            host.directory(variable)
                .or_else(|| host.home.as_ref().map(|home| home.join(default)))
        };
        let file =
            match (self, scope) {
                (Self::Claude, Scope::Project) => project(".mcp.json"),
                (Self::Claude, Scope::User) => host
                    .directory("CLAUDE_CONFIG_DIR")
                    .or_else(|| host.home.clone())
                    .map(|directory| directory.join(".claude.json")),
                (Self::Codex, Scope::Project) => project(".codex/config.toml"),
                (Self::Codex, Scope::User) => {
                    under("CODEX_HOME", ".codex").map(|directory| directory.join("config.toml"))
                }
                (Self::Agy, Scope::Project) => project(".agents/mcp_config.json"),
                (Self::Agy, Scope::User) => host
                    .home
                    .as_ref()
                    .map(|home| home.join(".gemini/config/mcp_config.json")),
                (Self::Opencode, Scope::Project) => Some(json_or_jsonc(&host.cwd, "opencode")),
                (Self::Opencode, Scope::User) => under("XDG_CONFIG_HOME", ".config")
                    .map(|directory| json_or_jsonc(&directory.join("opencode"), "opencode")),
                (Self::Vscode, Scope::Project) => project(".vscode/mcp.json"),
                (Self::Vscode, Scope::User) => editor_user_directory(host)
                    .map(|directory| directory.join("Code/User/mcp.json")),
                (Self::Copilot, Scope::Project) => project(".github/mcp.json"),
                (Self::Copilot, Scope::User) => under("COPILOT_HOME", ".copilot")
                    .map(|directory| directory.join("mcp-config.json")),
                (Self::Cursor, Scope::Project) => project(".cursor/mcp.json"),
                (Self::Cursor, Scope::User) => {
                    host.home.as_ref().map(|home| home.join(".cursor/mcp.json"))
                }
                (Self::Gemini, Scope::Project) => project(".gemini/settings.json"),
                (Self::Gemini, Scope::User) => host
                    .directory("GEMINI_CLI_HOME")
                    .or_else(|| host.home.clone())
                    .map(|directory| directory.join(".gemini/settings.json")),
            }?;
        let servers: Option<&'static [&'static str]> = match self {
            Self::Codex => None,
            Self::Opencode => Some(&["mcp", "servers"]),
            Self::Vscode => Some(&["servers"]),
            _ => Some(&["mcpServers"]),
        };
        Some(Config { file, servers })
    }

    /// The arguments of the client's own command that adds `entry`, when it has one for `scope`.
    pub(super) fn add_command(
        self,
        scope: Scope,
        name: &str,
        entry: &Entry,
    ) -> Option<Vec<String>> {
        let user = scope == Scope::User;
        let mut words: Vec<&str> = match self {
            Self::Claude => vec!["mcp", "add", "--scope", scope.name(), name, "--"],
            Self::Codex | Self::Agy if user => vec!["mcp", "add", name, "--"],
            Self::Opencode if user => vec!["mcp", "add", name, "--global", "--"],
            Self::Opencode => vec!["mcp", "add", name, "--"],
            Self::Vscode if user => {
                let mut value = self.value(entry);
                value["name"] = Value::from(name);
                if let Some(object) = value.as_object_mut() {
                    object.remove("type");
                }
                return Some(vec!["--add-mcp".to_owned(), value.to_string()]);
            }
            _ => return None,
        };
        words.push(&entry.command);
        words.extend(entry.args.iter().map(String::as_str));
        Some(words.into_iter().map(str::to_owned).collect())
    }

    /// The arguments of the client's own command that removes the entry, when it has one.
    pub(super) fn remove_command(self, scope: Scope, name: &str) -> Option<Vec<String>> {
        let words: Vec<&str> = match self {
            Self::Claude => vec!["mcp", "remove", "--scope", scope.name(), name],
            Self::Codex | Self::Agy if scope == Scope::User => vec!["mcp", "remove", name],
            _ => return None,
        };
        Some(words.into_iter().map(str::to_owned).collect())
    }

    /// The entry as the client's JSON file holds it.
    pub(super) fn value(self, entry: &Entry) -> Value {
        let (command, args) = (&entry.command, &entry.args);
        let mut value = match self {
            Self::Claude => json!({"type": "stdio", "command": command, "args": args, "env": {}}),
            Self::Opencode => {
                let words: Vec<&String> = std::iter::once(command).chain(args).collect();
                json!({"type": "local", "command": words})
            }
            Self::Vscode | Self::Cursor => {
                json!({"type": "stdio", "command": command, "args": args})
            }
            Self::Copilot => {
                json!({"type": "local", "command": command, "args": args, "tools": ["*"]})
            }
            Self::Agy | Self::Gemini | Self::Codex => json!({"command": command, "args": args}),
        };
        let reference = |name: &String| match self {
            Self::Vscode | Self::Cursor => Some(format!("${{env:{name}}}")),
            Self::Gemini => Some(format!("${name}")),
            _ => None,
        };
        let forwarded: Map<String, Value> = entry
            .env_names
            .iter()
            .filter_map(|name| reference(name).map(|text| (name.clone(), Value::from(text))))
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
        matches!(
            self,
            Self::Codex | Self::Vscode | Self::Cursor | Self::Gemini
        )
    }

    /// The directory of a project that holds this client's skills.
    pub(super) fn skill_directory(self) -> &'static str {
        match self {
            Self::Claude => ".claude",
            Self::Vscode | Self::Copilot => ".github",
            _ => ".agents",
        }
    }

    /// The agent files of a project: each path below the project and its text.
    pub(super) fn agent_files(self) -> Vec<(String, &'static str)> {
        let directory = self.skill_directory();
        let mut files = vec![(format!("{directory}/{}", clyote_core::skill_path!()), SKILL)];
        if self == Self::Claude {
            files.push((
                format!("{directory}/{}", clyote_core::subagent_path!()),
                SUBAGENT,
            ));
        }
        files
    }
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

/// `<name>.jsonc` in `directory` when it is the one that exists, `<name>.json` otherwise.
fn json_or_jsonc(directory: &Path, name: &str) -> PathBuf {
    let plain = directory.join(format!("{name}.json"));
    let commented = directory.join(format!("{name}.jsonc"));
    if !plain.exists() && commented.exists() {
        commented
    } else {
        plain
    }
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
