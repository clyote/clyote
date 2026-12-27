# Connect an AI client

`clyote mcp install <client>` adds [the MCP server](mcp.md) to an AI client. It is experimental.

```sh
clyote mcp install                      # the clients found on this machine
clyote mcp install claude --project     # this project: the server and the agent files
clyote mcp install claude --project --secret-env ORDERS_API_API_TOKEN   # and one key it may use
clyote mcp install codex                # every project of this user
clyote mcp install cursor --plan        # show the configuration, write nothing
clyote mcp remove claude --project
```

| Client | `<client>` | User scope (default) | `--project` |
|---|---|---|---|
| Claude Code | `claude` | `claude mcp add --scope user` | `claude mcp add --scope project` (`.mcp.json`), with a skill and a subagent in `.claude/` |
| Codex | `codex` | `codex mcp add` | edits `.codex/config.toml` |
| Antigravity CLI | `agy` | `agy mcp add` | edits `.agents/mcp_config.json` |
| OpenCode | `opencode` | edits `~/.config/opencode/opencode.json` | edits `opencode.json` |
| VS Code | `vscode` | `code --add-mcp` | edits `.vscode/mcp.json` |
| GitHub Copilot CLI | `copilot` | edits `~/.copilot/mcp-config.json` | edits `.github/mcp.json` |
| Cursor | `cursor` | edits `~/.cursor/mcp.json` | edits `.cursor/mcp.json` |
| Gemini CLI | `gemini` | edits `~/.gemini/settings.json` | edits `.gemini/settings.json` |

With `--project`, every client also gets the skill that teaches an agent the path from API documentation to data: in `.claude/skills/` for Claude Code, `.github/skills/` for VS Code and Copilot CLI, and `.agents/skills/` for the others.

- A command of the client is shown before it runs. A file the installer edits is replaced in one step and keeps its other entries and comments.
- While a command of the client changes its file, a copy that only you can read is kept in the temporary directory, then deleted. If the command fails, the entry is put back; the message names the copy only when that was not possible.
- Claude Code and Antigravity CLI read plain JSON only: the installer does not add to their file while it holds comments or trailing commas. `code --add-mcp` drops comments, so the installer edits a commented VS Code file itself.
- Running it again changes nothing. An entry or an agent file that differs is kept unless you add `--force`, which keeps no copy of what it replaces; `--force --keep-agent-files` replaces the entry and leaves the agent files you edited, and it is what the printed command that lets the agent write uses in a project. The `--secret-env`, `--pass-env` and `--secret-ref` names the entry already lists stay in the new one.
- An entry that is already there can set more than this command writes, such as a variable in its `env` or a `cwd`. The command names each, never its value, and keeps them: read them before you approve the server.
- The entry starts `clyote mcp`, or the full path of the running executable when `PATH` does not find it.
- The server only reads unless you add `--allow-effects`, which needs `--workdir` and `--audit-log`; `--allow-pipeline`, `--allow-destination-location`, `--secret-env`, `--pass-env` and `--secret-ref` are written into the entry too ([Start-up options](mcp.md#start-up-options)). An entry that only reads ends with the whole command that lets the agent write and load, with a path for the audit log in your home directory.
- A secret is named, never written. The server takes a key, from your environment or from the project's `.env`, only for a name given with `--secret-env`. Codex does not forward your environment, so the installer lists the names in `env_vars`. The entry of VS Code, Cursor and Gemini CLI refers to your variable; when you set none, the client gives the server nothing or the reference itself, and the server reads the name from `.env`.
- When the client is not installed, the command prints the configuration to copy and exits with an error.
- `remove` takes out the entry and keeps the file. A VS Code file that then lists no server is named, so you can delete it if `install` created it.

To use the plugin in Claude Code instead, which holds the same skill, subagent and server:

```sh
claude plugin marketplace add clyote/clyote
claude plugin install clyote@clyote
```

## What was run

All on Linux `arm64`.

### The installer, without a login

On 2026-12-22, `clyote mcp install` ran with each client in a temporary home, with no login and no model call, from two builds of `clyote`, one after the other. The server only read.

| Client and version | Written and removed, user and `--project` | Did the client reach the server? |
|---|---|---|
| Claude Code 2.1.354 | yes | yes: `claude mcp list` says connected; a project entry only after approval |
| Codex 0.179.0 | yes | yes: through `codex app-server`, the tools were listed and called |
| OpenCode 2.4.4 | yes | yes: `opencode mcp list` says connected, a few seconds after the install |
| Antigravity CLI 1.6.1 | yes | not proven, configuration only: `agy mcp list` starts no server, and no way to connect without a login was found |
| VS Code 1.146.0 | yes; the files have the `servers` format VS Code documents | not proven: it needs the window |

- A second run changed nothing and no copy of a file was left behind.
- `remove` gave each file back as it was, byte for byte, with these exceptions: `claude` may rewrite the layout of its project file; `agy` rewrites a file written by hand in its own layout (an empty `args` goes, a final newline comes); and where there was no file before, one stays, empty of servers.
- With the first of the two builds: an entry that differed was kept until `--force`; a variable named with `--secret-env` reached the server with Claude Code, Codex and OpenCode (with Antigravity CLI and VS Code only the written entry was checked); and without `code` on `PATH`, `install vscode` printed the entry and wrote nothing.
- The Claude Code plugin, added from a copy of the repository, passed `claude plugin validate --strict` with no warning, installed, connected and uninstalled. It was not added from GitHub.

On 2026-12-26, the clients below ran the same way with `clyote` 0.1.0, in a folder they trust:

| Client and version | Written and removed, user and `--project` | Did the client reach the server? |
|---|---|---|
| Gemini CLI 0.74.1 | yes | yes, both: `gemini mcp list` says connected |
| Cursor CLI 2026.12.23 | yes | yes: `cursor-agent mcp list` says ready and `list-tools` shows the tools. With `--project`, 0.1.0 did not start, because this client leaves `${workspaceFolder}` as it is; the server now reads it as the folder it is started in |
| GitHub Copilot CLI 1.0.129 | yes | not proven: `copilot mcp list` shows the entry as enabled and starts no server |
| OpenCode 1.19.6 | no: its `mcp add` does not take the words 0.1.0 used, so the installer now edits the file | yes, both, with the entry written into the file |
| OpenCode 2.6.7 | yes | yes, both, with the entry written into the file |

### The tools, with a scripted client

With the second of those builds and no model:

- One public API, from its OpenAPI document (a downloaded file, with `url`, `stream`, `records_path` and `primary_key`) and from its address, to exported rows with no correction by hand. Pagination was detected, the schema inferred, a `transform` stage run and its status read. The export of a Pipeline with two streams named the one it did not reach.
- An `enrich` stage with a stand-in model and source on loopback: the plan, the typed confirmation, rows with their answers, a second run that called no model, a proposed and approved taxonomy, and the labels applied. The run needs the digest the operator approves (`--pass-env CLYOTE_ENRICH_MCP_PIPELINE_SHA256`). The key was in no answer, log or document.

### Sessions with a model, registered by hand

On 2026-12-21, with `clyote mcp` written into each client by hand.

| Client and version | Connected, listed and called `explain` | Prompts and resources | Environment and directory |
|---|---|---|---|
| Claude Code 2.1.354 | yes, one non-interactive session | both listed; a prompt is a slash command, so the model did not see it | the shell's variables reached the server; it started in the project |
| Codex 0.179.0 | yes, `codex exec` | neither asked for | only `HOME`, `LANG`, `LOGNAME`, `PATH`, `PWD`, `SHELL` and `USER` reached the server, and a variable listed in `env_vars` |
| Antigravity CLI 1.6.1 | yes, `agy -p` with `.agents/mcp_config.json` | resources listed, prompts not | variables reached the server; it started in the project |
| OpenCode 2.4.4 | yes, `opencode run --standalone` | prompts listed, resources not | variables reached the server; it started in the project |

### Not proven

- A model using the tools through an entry the installer wrote.
- VS Code with the server: nothing but its files and its add command was run.
- Antigravity CLI connecting to the server, its project file and its variables.
- An `enrich` run started by one of these clients, or with a real model provider.
- GitHub Copilot CLI starting the server.
- The Cursor editor with the server: only its command-line agent was run.
- How long each client waits for a tool was not measured.

### What the clients do

- `claude mcp add` refuses a name that exists; `codex mcp add`, `agy mcp add` and `code --add-mcp` replace it.
- Claude Code and Antigravity CLI refuse a configuration file that has comments, and `code --add-mcp` writes one without them.
- Claude Code, Codex, Antigravity CLI and OpenCode each send a `server/discover` request first; the server refuses it and the client goes on with `initialize`.
