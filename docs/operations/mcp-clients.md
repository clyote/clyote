# Connect an AI client

`clyote mcp install <client>` adds [the MCP server](mcp.md) to an AI client. It is experimental.

```sh
clyote mcp install                      # the clients found on this machine
clyote mcp install claude --project     # this project: the server and the agent files
clyote mcp install codex                # every project of this user
clyote mcp install cursor --plan        # show the configuration, write nothing
clyote mcp remove claude --project
```

| Client | `<client>` | User scope (default) | `--project` |
|---|---|---|---|
| Claude Code | `claude` | `claude mcp add --scope user` | `claude mcp add --scope project` (`.mcp.json`), with a skill and a subagent in `.claude/` |
| Codex | `codex` | `codex mcp add` | edits `.codex/config.toml` |
| Antigravity CLI | `agy` | `agy mcp add` | edits `.agents/mcp_config.json` |
| OpenCode | `opencode` | `opencode mcp add --global` | `opencode mcp add` (`opencode.json`) |
| VS Code | `vscode` | `code --add-mcp` | edits `.vscode/mcp.json` |
| GitHub Copilot CLI | `copilot` | edits `~/.copilot/mcp-config.json` | edits `.github/mcp.json` |
| Cursor | `cursor` | edits `~/.cursor/mcp.json` | edits `.cursor/mcp.json` |
| Gemini CLI | `gemini` | edits `~/.gemini/settings.json` | edits `.gemini/settings.json` |

With `--project`, every client also gets the skill that teaches an agent the path from API documentation to data: in `.claude/skills/` for Claude Code, `.github/skills/` for VS Code and Copilot CLI, and `.agents/skills/` for the others.

- A command of the client is shown before it runs. A file the installer edits is replaced in one step and keeps its other entries and comments.
- While a command of the client changes its file, a copy that only you can read is kept in the temporary directory, then deleted. If the command fails, the entry is put back; the message names the copy only when that was not possible.
- Claude Code and Antigravity CLI read plain JSON only: the installer does not add to their file while it holds comments or trailing commas. `code --add-mcp` drops comments, so the installer edits a commented VS Code file itself.
- Running it again changes nothing. An entry or an agent file that differs is kept unless you add `--force`, which keeps no copy of what it replaces.
- The entry starts `clyote mcp`, or the full path of the running executable when `PATH` does not find it.
- The server only reads unless you add `--allow-effects`, which needs `--workdir` and `--audit-log`; `--allow-pipeline`, `--allow-destination-location`, `--secret-env` and `--pass-env` are written into the entry too ([Start-up options](mcp.md#start-up-options)).
- A secret is named, never written. Codex does not forward your environment, so the installer lists the names in `env_vars`.
- When the client is not installed, the command prints the configuration to copy and exits with an error.

To use the plugin in Claude Code instead, which holds the same skill, subagent and server:

```sh
claude plugin marketplace add clyote/clyote-cli
claude plugin install clyote@clyote
```

## What was run

On 2026-12-21, on Linux `arm64`, each client was pointed at the server of release 0.2.0, registered by hand, read-only. `clyote mcp install` itself has not been run against any of these clients yet.

| Client and version | Connected, listed and called `explain` | Prompts and resources | Environment and directory |
|---|---|---|---|
| Claude Code 2.1.354 | yes, one non-interactive session | both listed; a prompt is a slash command, so the model did not see it | the shell's variables reached the server; it started in the project |
| Codex 0.179.0 | yes, `codex exec` | neither asked for | only `HOME`, `LANG`, `LOGNAME`, `PATH`, `PWD`, `SHELL` and `USER` reached the server |
| Antigravity CLI 1.6.1 | yes, `agy -p` with `.agents/mcp_config.json` | resources listed, prompts not | variables reached the server; it started in the project |
| OpenCode 2.4.4 | yes, `opencode run --standalone` | prompts listed, resources not | variables reached the server; it started in the project |
| VS Code 1.146.0 | not tested: only `code --add-mcp` was run, which wrote `User/mcp.json` | not tested | not tested |

On 2026-12-22 the files in the shapes `clyote mcp install` writes were written by hand and read back, with the same server:

| Client | Read back with | Not checked this way |
|---|---|---|
| Claude Code 2.1.354 | `claude mcp get`: the user file, and `.mcp.json` (waiting for approval) | |
| Codex 0.179.0 | `codex mcp get`: `env_vars` and `tool_timeout_sec`; a session then started the server with the listed variable | `.codex/config.toml` of a project |
| Antigravity CLI 1.6.1 | `agy mcp list`: the user file | `agy mcp list` does not show a project file; a session read it, above |

- `claude mcp add` refuses a name that exists; `codex mcp add`, `agy mcp add`, `opencode mcp add` and `code --add-mcp` replace it.
- `agy mcp add` stops on a configuration file that has comments, so the installer edits such a file itself.
- Claude Code, Codex, Antigravity CLI and OpenCode each send a `server/discover` request first; the server refuses it and the client goes on with `initialize`.
- GitHub Copilot CLI, Cursor and Gemini CLI were not installed, so nothing was run with them. Their places come from their documentation.
- How long each client waits for a tool was not measured.
