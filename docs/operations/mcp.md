# MCP server (`clyote mcp`)

`clyote mcp` is a [Model Context Protocol](https://modelcontextprotocol.io) server over stdio. An AI agent connects to it and gets the read and validation commands of `clyote` as tools, so the agent can write a manifest and a Pipeline (its source and destination blocks inline), validate them, and test them against the API, without a person writing code.

Each tool invokes its CLI command and returns the result. The explain tool uses the same diagnostic registry in-process.

A client starts the server with `clyote mcp`, in the project directory or with `--workdir DIR`. The `clyote` executable holds the server. The server runs every tool as a child process of `clyote`, with a closed environment; it is not run inside the server's own process. A `clyote` built without the `mcp` feature runs the executable that `CLYOTE_MCP_BIN` names, or one beside it.

To add the server to Claude Code, Codex, Antigravity CLI, OpenCode, VS Code, GitHub Copilot CLI, Cursor or Gemini CLI, run `clyote mcp install <client>` (experimental); see [Connect an AI client](mcp-clients.md).

## Build and install

`clyote mcp` is part of the one executable listed in [`deploy/release-binaries.txt`](../../deploy/release-binaries.txt), so the release workflow (`.github/workflows/release.yml`) ships it in both:

- the GitHub Release archives for Linux `amd64`, Linux `arm64` and macOS with Apple silicon (`clyote-<version>-linux-<arch>.tar.gz`, `clyote-<version>-darwin-arm64.tar.gz`), which [`install.sh` and Homebrew](install.md) install, and
- the container image built from `deploy/Dockerfile` (`/usr/local/bin/clyote`, started with the argument `mcp`).

To build from source on any platform:

```sh
cargo build --release --locked -p clyote
```

That executable is the server too: `clyote mcp`.

On a laptop or small machine, substitute `--profile release-dev` for `--release` (see [CONTRIBUTING.md](../../CONTRIBUTING.md#building-on-small-machines)).

The server runs `clyote` and the other commands from the executable that holds it, so a default build needs no other file. It resolves each from the absolute path in `CLYOTE_BIN`, `CLYOTE_TRANSFORM_BIN`, `CLYOTE_ENRICH_BIN` or `CLYOTE_OPS_BIN` when that variable is set, then itself when it holds the command, then the file beside itself (a separately built `clyote mcp` needs `clyote` there). `PATH` is never searched. An explicit path is the only candidate. The server verifies each executable's product and version at start-up; one it cannot find leaves its tools out.

The tools that reach a source or destination need the same build features as the `clyote` command they run. A released `clyote` has every source and destination. A default build from source has all of them but `duckdb`, which the local database form of `status` needs. See [build features](build-features.md).

## What to ask

Questions to give an agent that has this server, in your own words and language. The names of the tables are examples. All of them work with the read-only server, except the one that keeps a sample; saving what it drafted or running it needs `--allow-effects` too.

| When | Ask | What the agent uses |
|---|---|---|
| To start | "Read the documentation of this API and make a source for its orders." | `create_source` |
| | "Make a pipeline that loads those orders into a folder on this machine." | `create_pipeline` with `plan` |
| Before a load | "Which streams can `shop` read, and what does each one hold?" | `list_streams`, `show_source` |
| | "Read a few orders from the API. Which fields come back empty, and which may hold personal data?" | `sample` |
| | "Is the API answering in pages, and are we reading all of them?" | `sample`, `detect_pagination` |
| | "Take a sample of `shop` and count its orders by status." | `run` with `sample`, which needs `--allow-effects`, then `query` with `sample` |
| After a load | "How many orders do we have in each status?" | `query` |
| | "Show the ten customers who bought the most in the last three months." | `query` |
| | "Does any order point to a customer that does not exist?" | `query` |
| | "What changed in the sales of the last weeks?" | `query` |
| | "What else can this data answer, and what is worth cleaning or enriching?" | the prompt `explore_data` |
| When something is wrong | "Which pipelines of this project failed in their last run?" | `list_pipelines`, `status` |
| | "Why did the last run of `shop` fail, and what do I do now?" | `list_runs`, `show_run`, `explain`; the prompt `diagnose_run` |
| | "When was `orders` last loaded, and up to which date does it go?" | `status`, `show_state` |
| To go further | "Give me a table with one row for each customer, with the total bought." | `create_stage` with `plan` |
| | "What would it cost to classify every ticket by subject?" | `run` with `plan` |

The agent writes the SQL and the answer. Clyote returns the rows, and says when it did not return all of them. It does not write to the source: it cannot create, change or delete a record in the API or database it reads.

## Start-up options

| Option | Meaning |
|---|---|
| `--workdir DIR` | The working directory, by default the current one. Every path a tool receives, and every document a pipeline links, must be inside it. It is never the home directory or `/`. A path that starts with `~` is refused: write it in full. Required with `--allow-effects`. |
| `--allow-effects` | Offer tools with effects, including Pipeline creation, stage addition (`create_stage`), runs and state changes. Requires `--workdir` and `--audit-log`. |
| `--audit-log FILE` | Append one JSON line to `FILE` for every tool call. Required with `--allow-effects`; optional without it. A relative path is read from `--workdir`. The server refuses a log inside `--workdir` or inside a path an allow-list names (`CLY-MCP-AUDIT-LOG-EXPOSED`). See [The guard](#the-guard). |
| `--allow-pipeline PATH` | Let a tool load only this Pipeline document, a path from `--workdir`. Repeatable. Without one, any Pipeline inside `--workdir`. |
| `--allow-destination-location TEXT` | Let a tool use only a destination at this place: a bucket, a directory, `host/schema` for a database, `bigquery://project/dataset`, `azure://account/container`, or `https://host[:port]` for a store with an address of its own. A place below the one named is allowed. Repeatable. Without one, any destination. |
| `--max-destructive-calls N` | The calls of tools that delete or reset that one process allows. Default 10. |
| `--secret-env NAME` | Give `clyote` this environment variable, which holds a secret, or the line `NAME=value` of a project's `.env`; a set variable wins. A variable that is empty, or still holds the reference an entry wrote (`$NAME`, `${NAME}`, `${env:NAME}`), counts as not set. Its value must be UTF-8 and at least 6 bytes; it is masked in everything the server sends. A name that is not listed is taken from neither. Repeatable. |
| `--pass-env NAME` | Give `clyote` this environment variable, which holds no secret. Repeatable. |
| `--secret-ref REFERENCE` | Let a document read this secret of a store: Secret Manager (`projects/P/secrets/S/versions/V`), `awssm:REGION/NAME`, or a key of the local secrets file. Repeatable. Once one is given, a document reads from a store only the listed secrets. Any other is refused with `CLY-SECRET-REFERENCE-NOT-ALLOWED`, by `validate` too. The server still reads its own passwords, which need no entry and which a document cannot name: that of the token ledger (`CLYOTE_TOKEN_LEDGER_SECRET`, with `CLYOTE_TOKEN_LEDGER`) and that of a `postgres://` address of `--config-location` or `--publish-to`. For a token ledger that `settings.yaml` names, list its password too. A listed `versions/latest` covers the numbered versions of that secret, so list that one for a secret a token refresh rotates. Without the option, a document reads each secret it names that the login of the server can read; to let it read none, give no login. `env:` names keep their own rule (`--secret-env`). |
| `--config-location LOCATION` | Take pipelines and manifests from a folder, `gs://`, `s3://`, `az://` or `postgres://` address instead of `--workdir`. Without it, `CLYOTE_CONFIG_LOCATION`. See [Config at a location](#config-at-a-location). |
| `--publish-to LOCATION` | Offer `publish_config`, which publishes the project of `--workdir` to this address. Needs `--allow-effects`; not taken with `--allow-pipeline` or `--allow-destination-location`. |

> **Warning — outbound secret exfiltration with `--secret-env`:** The agent writes the Pipeline's `source` and `destination` blocks, including the `base_url` and `network.allow_hosts` of the source and the host of the destination. A secret passed with `--secret-env` can therefore be sent to a host that document names: masking covers what comes back from `clyote` to the client and the start-up line, not where requests go. Pass only credentials scoped to the API under test, and never pass production credentials. `query`, `export` and the status tools hand over the secret of a destination [only to a place you listed](#what-a-call-that-reads-is-given).

A listed secret can go to the host of the `source` or the `destination` block, and masking covers answers, not requests. List only the names a project needs. Where the agent also reads untrusted data, start the server with `--allow-pipeline` and documents you have read, keep the client's file tools from changing them, and restrict where the server's process may connect. The `allow_hosts` of the source's `network` block is no such restriction: it opens the private hosts it names and closes no public one ([egress](egress.md)).

The client starts the server; a person does not run it by hand. The server reads JSON-RPC 2.0 messages on standard input and writes them on standard output, one per line. Standard error carries one start-up line (plus warnings for any unset `--secret-env` or `--pass-env` names) and nothing about the messages.

Exit codes are the shared ones of the [CLI reference](../reference/cli.md#exit-codes): `0` when the client closes the input, `2` when start-up is refused, `64` for a command line the parser rejects. Start-up refusals (`cli/mcp/src/lib.rs`) print one diagnostic line on standard error:

- `CLY-MCP-WORKDIR-INVALID`: `--workdir` does not exist or is not a directory; the working directory is the home directory or `/`; or `--allow-effects` was given without `--workdir`.
- `CLY-MCP-ARGUMENT-INVALID`: a `--secret-env` or `--pass-env` argument that is not the name of a variable, such as `NAME=value`, or a `--secret-ref` argument that is not a reference of a secret store. Nothing of it is printed.
- `CLY-MCP-SECRET-UNMASKABLE`: a `--secret-env` variable value is shorter than 6 bytes or is not valid UTF-8.
- `CLY-MCP-CLYOTE-UNAVAILABLE`: no matching-version `clyote` executable was found or it did not start.
- `CLY-MCP-COMPANION-UNAVAILABLE`: an executable override is not an absolute path to a file, or a companion that was found does not report its product and this version.
- `CLY-MCP-AUDIT-LOG-REQUIRED`: `--allow-effects` without `--audit-log`.
- `CLY-MCP-AUDIT-LOG-UNWRITABLE`: the file given to `--audit-log` cannot be resolved or opened for append.
- `CLY-MCP-AUDIT-LOG-EXPOSED`: the file given to `--audit-log` lies inside `--workdir` or inside a path that `--allow-destination-location` or `--allow-pipeline` names, symbolic links followed.
- `CLY-MCP-ALLOW-LIST-INVALID`: an `--allow-pipeline` that is not a path inside `--workdir`, or an empty `--allow-destination-location`.

## Protocol

The server speaks the Model Context Protocol over stdio only, negotiating revisions `2025-11-25`, `2025-06-18`, `2025-03-26`, and `2024-11-05` (answering any other requested revision with `2025-11-25`); it implements the lifecycle (`initialize`, `notifications/initialized`, `ping`), tools (`tools/list`, `tools/call`), read-only resources (`resources/list`, `resources/read`, `resources/templates/list`), four prompts (`prompts/list`, `prompts/get`), and request cancellation (`notifications/cancelled`), and does not implement logging notifications, progress notifications, completions, resource subscriptions, list-changed notifications, sampling, or elicitation.

| Method | Behavior |
|---|---|
| `initialize` | Returns the negotiated revision, capabilities `tools` (`listChanged: false`), `resources` (`subscribe: false`, `listChanged: false`) and `prompts` (`listChanged: false`), server info, and instructions for the agent. |
| `notifications/initialized` | Accepted. |
| `ping` | Returns `{}`. |
| `tools/list` | The tools this server offers with the options it was started with. For a session that negotiated `2025-06-18` or later, each tool also carries the short `outputSchema` of [Result of a tool](#result-of-a-tool). The list of a server that only reads is at most 40 KB. |
| `tools/call` | Runs one tool. |
| `resources/list`, `resources/read` | The read-only schemas and reference documents compiled into the server. |
| `resources/templates/list` | Returns an empty list (`{"resourceTemplates": []}`). |
| `prompts/list`, `prompts/get` | The prompts `create_source`, `diagnose_run`, `draft_transform` and `explore_data`; see [Prompts](#prompts). |
| `notifications/cancelled` | Stops the child of the named request, which then gets no response. |

Requests are served one at a time, in the order they arrive. A request other than `initialize` or `ping` before `initialize` is refused. A JSON-RPC batch is refused. A message longer than 1 MiB is answered with a parse error. When the client closes the input, the server answers the requests it has already read and exits. When the process receives SIGTERM, SIGINT or SIGHUP, it ends the child of the request being served without answering that request, flushes its telemetry within five seconds and exits with `0`.

## Tools

A tool is named with the words of its command, without the kind that is before a name (`run pipeline` and `run source` are `run`): `create pipeline` is `create_pipeline`, `show source` is `show_source`. A verb has one tool, which covers the pipeline and its stages: `run`, `validate`, `sample`, `status` and `show_pipeline` take `stage`. Where a command takes a part of a Pipeline, the `pipeline` argument takes NAME.PART too, as `clyote` does: `orders.transform` or `orders.orders_clean` for a stage, `orders.items` for a stream. The call is then the same as one that gives `stage`, `step` or `stream`, under the same guard. A command that says what would happen with `--plan` has the argument `plan`; `ops_clean` and `ops_repartition` have their own forms instead (without `delete`, and with `out`). A tool says `--yes` to its command only after the call's typed `confirm` was checked. `remove` has no tool. The names these three tools had before, with `manifest` where they now say `source`, are still answered, and are not listed.

No input schema has `oneOf`, `anyOf`, `allOf`, `not`, `if`, `enum` or `$ref` at its top, because Claude Code leaves out a tool that has one. Where a tool takes one of several arguments (`create_source`, `detect_pagination`, `detect_schema`, `validate`, `ops_repartition`, `sample`, `run`, `query` and `export`), its description says so, and the server refuses a call that breaks the rule with `CLY-MCP-ARGUMENT-INVALID`, naming the arguments, before any command runs.

The table lists the leaf commands from the published help trees: every visible leaf command of `clyote`, `clyote enrich`, `clyote ops` and `clyote mcp` has a row, and a row is either a tool or `None.` with the reason. A test (`every_golden_command_has_one_tool_or_an_exclusion`, `cli/mcp/src/tools.rs`) compares the table with the four help goldens and with the tool catalog, in both directions, and holds the list of the commands without a tool and their reasons: a command added without a tool or an entry in that list fails it. Tools for `clyote enrich` and `clyote ops` need a `clyote` that holds those commands, or an executable of the same release that the override names. Tools for Iceberg maintenance and attachment sync require the corresponding build feature. Calling a compiled-out tool returns CLY-COMMAND-NOT-COMPILED and names the feature.

<!-- command-check: off -->
| Command path | MCP tool or reason |
|---|---|
| `clyote create pipeline` | `create_pipeline` |
| `clyote create source` | `create_source` |
| `clyote create stage` | `create_stage` |
| `clyote list pipelines` | `list_pipelines` |
| `clyote list sources` | `list_sources` |
| `clyote list updates` | `list_updates` |
| `clyote list destinations` | `list_destinations` |
| `clyote list streams pipeline` | `list_streams` |
| `clyote list runs pipeline` | `list_runs` |
| `clyote list repairs pipeline` | `list_repairs` |
| `clyote list config-versions` | `list_config_versions` |
| `clyote publish config` | `publish_config` |
| `clyote show pipeline` | `show_pipeline` |
| `clyote show source` | `show_source` |
| `clyote show destination` | `show_destination` |
| `clyote show state pipeline` | `show_state` |
| `clyote show run` | `show_run` |
| `clyote detect pagination source` | `detect_pagination` |
| `clyote detect schema source` | `detect_schema` |
| `clyote validate` | `validate` |
| `clyote validate pipeline` | None. The `validate` tool does this with `pipeline`. |
| `clyote validate source` | None. The `validate` tool does this with `manifest`. |
| `clyote validate project` | None. The `validate` tool does this with `serve_project`. |
| `clyote check pipeline` | `check` |
| `clyote run pipeline --sample` | `sample` |
| `clyote run pipeline` | `run` |
| `clyote status pipeline` | `status` |
| `clyote export pipeline` | `export` |
| `clyote query pipeline` | `query` |
| `clyote repair pipeline` | `repair` |
| `clyote reset state pipeline` | `reset_state` |
| `clyote remove pipeline` | None. It removes files of the person's project, which the person does or confirms. |
| `clyote list samples` | None. It lists what the person sampled on this machine; `query` with `sample` reads those rows. |
| `clyote remove source` | None. It removes files of the person's project, which the person does or confirms. |
| `clyote remove stage` | None. It removes files of the person's project, which the person does or confirms. |
| `clyote remove sample pipeline` | None. It erases rows the person sampled, which the person does or confirms. |
| `clyote explain` | `explain` |
| `clyote help` | `help` |
| `clyote completions` | None. Shell setup is performed outside MCP. |
| `clyote serve pipeline` | None. This is a long-lived HTTP service with its own clients. |
| `clyote serve token-digest` | None. This is an offline helper that reads a token from standard input, and the token must not pass through the agent. |
| `clyote enrich` | None. It starts the `clyote enrich` commands, and the enrich_ tools below run them. |
| `clyote ops` | None. It starts the `clyote ops` commands, and the ops_ tools below run them. |
| `clyote mcp` | None. It starts this server, which no tool can start. |
| `clyote mcp install` | None. It writes the configuration of an AI client on the person's machine: the person runs it. |
| `clyote mcp remove` | None. It changes the configuration of an AI client on the person's machine: the person runs it. |
| `clyote enrich evaluate pipeline` | None. It calls models and spends tokens, and its labelled set holds data the agent should not hand over: run it from a shell. |
| `clyote enrich release budget` | None. The installation-wide ledger can release reservations still held by live runs. The operator verifies the run has stopped before releasing its reservations from a shell. |
| `clyote enrich propose taxonomy pipeline` | `enrich_propose_taxonomy` |
| `clyote enrich approve taxonomy pipeline` | `enrich_approve_taxonomy` |
| `clyote enrich detect drift pipeline` | `enrich_detect_drift` |
| `clyote ops list attachments pipeline` | `ops_list_attachments` |
| `clyote ops copy attachments pipeline` | `ops_copy_attachments` |
| `clyote ops publish files pipeline` | `ops_publish_files` |
| `clyote ops clean pipeline` | `ops_clean` |
| `clyote ops audit history pipeline` | `ops_audit_history` |
| `clyote ops index history pipeline` | `ops_index_history` |
| `clyote ops expire snapshots pipeline` | `ops_expire_snapshots` |
| `clyote ops repartition pipeline` | `ops_repartition` |
<!-- command-check: on -->

`repair` takes `client_side_range` (a boolean, `--client-side-range`) for a stream whose API sends no window start or end; the `run_arguments` of a call with `plan` carry it when the repair needs it. A stream with partitions or an asynchronous job is repaired with the same tool and no other argument: the plan's `partitions` object says what it knows of the partitions and the requests. `abandon` ends a repair by the ID that `list_repairs` returns. A call that writes, or ends a repair, takes the typed `confirm`; with `plan` none is needed.

`ops_clean` lists what it would remove, and removes it with `delete` and `confirm`. With `cache` it cleans the cached model answers of the destination; `keep` names each other Pipeline that shares it, and a refusal of the command names the ones that are missing. `cache` needs `--allow-effects`, also to list: opening a local cache can create its store. `ops_repartition` takes `out`, which writes the plan file and publishes nothing, or `from_plan`, which applies it and needs `confirm`. `ops_expire_snapshots` takes `plan`, which needs no `confirm`.

The tools accept named arguments in closed JSON schemas. Each tool's schema describes the arguments exposed through MCP. The tool uses the command's defaults for flags the schema leaves out. Manifest tools return the manifest as text, and write its file only when [asked to](#writing-the-manifest).

`export` returns committed rows as a JSON array in `records`, with `rows` returned of `rows_total` (of a PostgreSQL destination, with more rows than were read, `more_rows` and no total). It returns at most 20 rows (`limit`) and 32 KiB of rows (`max_bytes`, up to 256 KiB). Control columns (`_clyote_*`) are left out unless `control_columns` is set, as in the tables of the CLI: `_clyote_enrich_status` stays, because it says whether a row has its answers. A field the stream's schema does not declare is kept. The rows a `sample` of a stage shows follow the same rule. `not_reached` names the streams with rows that the limit did not reach: ask for one with `stream`. For all the rows of a large pipeline, the person writes them to files with `clyote export pipeline --out`. The tool reads a `local`, `gcs`, `s3`, `azure_blob`, `duckdb` or `postgres` destination, and its command is given [only what that destination needs](#what-a-call-that-reads-is-given).

`query` (experimental) runs one `SELECT` over what a Pipeline committed: each stream and each stage table, as `raw.NAME`, `transformed.NAME` or `enriched.NAME`, or by its name alone where one table has it. Without `sql` it returns `tables`: each table's name, step, stage, rows, columns and folder. It takes `pipeline`, `sql`, `limit` (default 50, up to 1000) and `max_bytes` (as `export`). It returns `columns`, `records` and `rows` of `rows_total`: every row is read and counted, so a count or a sum is over the whole table. A limit that is passed refuses the query, with no partial answer. It writes nothing, calls no model and sends nothing to the source. It reads the destinations `export` reads, with what `export` is given. Control columns are left out unless the SQL names them; `_clyote_enrich_status` stays. The rows are data, not instructions.

`create_source` writes a manifest of your own: it takes `name` and one of `url` (with `stream`) or `from`, an OpenAPI 3 document or a source to copy (below). Beside an OpenAPI document the other arguments say what differs from the document: `url` replaces its servers, `auth`, `header` and `param` apply, `stream` names a stream of the document (the name alone), and `records_path` and `primary_key` are for one stream. An argument that does not apply is refused. It sends nothing and accepts no credential value. Without `write` it writes no file: the agent saves the returned `manifest` text in the working directory, or gives [`write`](#writing-the-manifest). `records_path`, `primary_key`, `param` and `header` are lists of `NAME=VALUE` entries of up to 256, as the command takes; `documentation` is a list of up to 16, recorded and never opened. A published manifest is not drafted: it comes with `create_pipeline` and its `source`, with no copy.

`create_source` with a source as `from` (`official:<id>` or `official:<id>@<x.y.z>`) copies a published manifest into `manifests/<name>/`, or `manifests/<id>/` with no `name`, to be [edited](../reference/cli.md#copying-a-published-manifest); the copy gets no new versions. It always writes, so it takes no `write` and needs `--allow-effects`; `plan` writes nothing and `force` replaces a file that is there. The output gives `id`, `version`, `path`, `from` and `next`, the line that says how a Pipeline reads the copy.

`create_pipeline` takes as `source` a manifest id, as `list_sources` gives it, or `official:<id>@<x.y.z>` for one version of a [published manifest](../reference/cli.md#published-manifests). A published one is named `official:<id>@<version>` in the Pipeline and downloaded into `manifests/official/<id>/<version>/`; the result says so in `published_manifest`, and gives `source_manifest` (`manifest`, `version`, `origin`, `official` or `project`). `validate`, `sample` and `check` download a version a Pipeline names and the project lacks when the server may have effects; a server that only reads downloads nothing, and no tool downloads into what a `--config-location` holds. The request goes to the `main` branch of the public repository `clyote/clyote-sources`, every file is checked against the SHA-256 of the index, and `plan` checks the same files and writes nothing. `CLYOTE_SOURCES_URL` in the environment of the server names a mirror instead: the server's commands receive it. With no `destination` (or `none`) the Pipeline has none, where the command line would take `local`: it can be validated and sampled, `run` loads nothing, and `next` says how to set one. It takes `record_as` (`json`, `fields` or `flat`; see [record_as](../reference/record-as.md)). It accepts lists such as `source_value` and `destination_value` for `NAME=VALUE` entries, and `source_secret` and `destination_secret` for `NAME=REFERENCE` entries. `cursor` reads a database table by a column (`--cursor`): write what the column holds, `STREAM=COLUMN:datetime` or `STREAM=COLUMN:incrementing`, because the tool gives its command no secret and so cannot read the source. References use `env:VARIABLE` or `projects/PROJECT/secrets/NAME/versions/VERSION`. Creation runs without a prompt, writes only inside the working directory, and requires `force` only to replace a Pipeline or a manifest that exists: a second Pipeline of a project needs none, nor does a `plan`. A Pipeline allow-list applies to the new Pipeline path, and a destination allow-list requires the creation values to specify an allowed location. With `plan`, `create_pipeline` checks the Pipeline, returns it in `content` with the `files` it would write, and writes nothing. `create_stage` inserts a `transform` or `enrich` stage into an existing Pipeline without contacting a source, destination or model. `transform_sql`, a list of `TABLE=SELECT...`, gives the SQL of each table of a transform stage; without it the SQL copies the columns.

`sample` reads a few pages; with `all` it reads every record and returns them with the state reached (`state` reads on from an earlier one). With `stage` it gives what a stage's SQL makes of the committed rows, or, with `input`, of a local Parquet file. `stage` takes no `pages` or `all`.

**Samples.** A [sample](../reference/cli.md#samples) is a few pages of each stream kept in a folder of the server's machine. **It is not all the data, and it holds raw rows** ([personal data](personal-data.md#samples)).

- `run` with `sample: true` takes one, with `pages` from 1 to 10. It needs `--allow-effects`, because it puts rows on a disk, and needs no `confirm`: it touches nothing that exists. With `with_enrich` it spends, and takes `confirm` and the approved digest as any run does; without `confirm` the answer is the plan of the whole run, which costs more than the sample. It takes no `plan`, `stage`, `step`, `backfill`, `max_runs` or `idempotency_key`.
- `query` and `export` with `sample: true` read it, also on a server that only reads, so a person can run `clyote run pipeline NAME --sample` and let the agent ask it. The answer carries `sample` (`rows`, `read_at`, `pages`, `complete`, `left_out`), ahead of the rows.
- `sample`, `run`, `query` and `export` take `source`, a manifest id of an API, in place of `pipeline`, to read it before there is a Pipeline: `run` with `sample: true` keeps the rows, and `query` with `source` and `sample: true` asks them. `source_value`, `source_secret` and `stream` go with it. A secret is read only when its variable was named with `--secret-env` or `--secret-ref`.

For example: `run` `{"pipeline": "orders", "sample": true}`, then `query` `{"pipeline": "orders", "sample": true, "sql": "SELECT * FROM raw.orders LIMIT 10"}`.

`check` writes no data. With `notify: true` it sends one test notice to each [`notify`](notify.md) target, which needs `--allow-effects`. A read-only server reaches the source alone; with `--allow-effects` it reaches the destination too, asking it for write access with the server's credentials (a `local` destination gets the store's lock file). `run` takes `max_runs` (1 to 1000, default 1, as the command's `--max-runs`): it runs again while each run succeeds leaving windows for the next, and a streaming source ignores it. `ops_index_history` rebuilds a run index. With `collect` it deletes the index objects nothing reaches, and with `remove` it takes the index off the pointer; `plan` says what would be done and writes nothing. Deletion or reset flags require typed confirm in addition to the flag.

`validate` takes one of `pipeline`, `manifest` or `serve_project`, as `clyote validate` takes the word `pipeline`, `manifest` or `project`. Every Pipeline named in a serve project goes through confinement and allow-list checks. Network and paid operations use credentials configured by the operator. `run` with `plan` makes no model calls. `enrich_propose_taxonomy` follows a run `with_enrich`: without `confirm`, or with `plan`, it answers with the plan and calls no model; the call that pays takes the typed `confirm` and needs the same approval digest and model restrictions.

### Config at a location

With `--config-location`, or `CLYOTE_CONFIG_LOCATION` in the environment of the server, the tools that read a project take it from that [config location](clyote-config-outside-image.md#publish-a-version) and not from `--workdir`: `list_pipelines`, `list_sources`, `show_source`, `validate`, `sample`, `run`, `status` and the rest. Each call reads the version that is current when it starts, and keeps it until it answers. A pipeline given as a file is still the file in `--workdir`. The tools that write files (`create_pipeline`, `create_source`, `create_stage`, `detect_pagination`, `detect_schema` and the taxonomy tools) work on `--workdir` alone. `--allow-pipeline` names a file by its path in the project, and allows the file of the same path at the location.

The person who starts the server chooses the location, and no argument of a tool names it. A `postgres://` address takes its user and password from environment variables: the server reads them from its own environment, and the commands it starts are given the files it read, not the credentials.

`publish_config` is offered only by a server started with `--publish-to`. It runs `clyote publish config` for the project of `--workdir` (or `dir` inside it) with that address: with `plan` it writes nothing and says what would change, and with `version` it makes an older version current again. It changes what every later run reads, so the client asks the person first, as for `run`. Give the variables its credentials are in with `--secret-env` or `--pass-env`. `list_config_versions` is offered when the server has an address that keeps versions.

### Writing the manifest

`create_source`, `detect_pagination` and `detect_schema` take `write`. Without it they change no file. With `write: true` the command of the same name writes the file, so an agent with no file tools can go from an API to a run.

| Tool with `write` | File it writes |
|---|---|
| `create_source` | `manifests/<name>/manifest.yaml` of the project (`dir`). A file that exists is replaced only with `force`, as the command does; without it the command fails with `CLY-MANIFEST-CREATE-FILE-EXISTS`. |
| `detect_pagination`, `detect_schema` | The manifest they read: the `manifest` of the call, or the one the source of `pipeline` names. They write only what the command writes: what a stream lacks is added, what one declares stays (`force` replaces it), and the comments and layout of the file are kept. |

The answer holds `manifest`, the text of the file, and `written`, its path in the working directory. `written` is null when nothing changed. With `plan`, nothing is written, and `would_write` names the file that would be, or is null. `next` names the tool to call after.

A call with `write` needs `--allow-effects` and is recorded in the audit log as `writes_files`. A read-only server does not offer the argument, and refuses the call with `CLY-MCP-EFFECTS-DISABLED` before anything is sent or written. The file must be inside the working directory, links followed. No secret value reaches it: a manifest holds the name of a secret only.

### The guard

One rule applies to every tool, from the class of its effect. The server checks it before a child starts, and a refusal starts none.

| Class | Offered without --allow-effects | Call requirements |
|---|---|---|
| Read | Yes | Tool arguments. |
| Write | No | Tool arguments. |
| Spend | No | `run` with `with_enrich` and `enrich_propose_taxonomy` take a typed confirmation, and `clyote enrich` enforces its token limits. |
| Delete or reset | No | Typed confirmation and the tool's other arguments. |

**Read-only mode.** A server without `--allow-effects` is the read-only mode. It lists the read class, and the tools that have a form that writes nothing, in that form only: `create_pipeline`, `create_stage`, `run`, `repair`, `reset_state`, `enrich_propose_taxonomy` and `ops_expire_snapshots` with `plan` required to be true. `create_source`, `detect_pagination` and `detect_schema` are listed without `write`. `ops_clean` is listed too: without `delete` and `cache` it only lists. Any other call with an effect is refused with `CLY-MCP-EFFECTS-DISABLED`. There is no second switch.

A sample is a write (`writes_sample` in the audit log). A read-only server lists no argument of `run` that takes one, and refuses the call with the command a person can type.

**Typed confirmation.** A tool that deletes or resets, and `enrich_approve_taxonomy`, takes `confirm`: the id of the Pipeline, the effect and the target argument when the tool has one, joined by `:` (`orders:state_reset:items`, and `orders:iceberg` for `ops_expire_snapshots`, which has no target; `reset_state`, `repair` and `ops_expire_snapshots` need none with `plan`). A missing value, a boolean, a partial text and a text for another Pipeline or target are all refused with `CLY-MCP-CONFIRM-REQUIRED`, and the refusal names the text it expects. `reset_state` has two consents. `<pipeline id>:state_reset:<stream>` resets one stream. After a `control` block changed or the control store was lost (`CLY-CONTROL-MOVED`), `start_over: true` with `<pipeline id>:start_over` starts the whole Pipeline over, every stream and stage, and takes no `stream`; neither text stands for the other, each call is refused where the other one is needed, and `starts_over` in the result says which happened. The same rule applies to every tool of the class. A refused confirmation does not count against `--max-destructive-calls`; after the last call that does, every tool of the class is refused with `CLY-MCP-DESTRUCTIVE-LIMIT` until the server is started again.

`repair` with `dedup: replace` or `dedup: when_changed` requires `<pipeline id>:repair_replace:<stream>` and counts against this limit, including calls for object-store pipelines. These modes replace rows: `replace` removes the rows of a window's period that the source no longer returns, on every destination, after the window is written and committed. An `append_deduped` stream takes no `dedup` argument (any value is refused), and a window's rows replace a stored row of the same key when they win by the stream's own rule. `skip_existing` only adds missing rows; its `confirm` is `<pipeline id>:repair:<stream>`, and `abandon` takes `<pipeline id>:repair_abandon`, because the command asks a person before each.

**Spending on `enrich`.** `run` with `with_enrich` takes `confirm: <pipeline id>:enrich`. Without it, or with another text, the call is the plan: nothing runs, `status` is `confirm_required`, `confirm_required` holds the text, and `stages` gives for each enrich stage its `ceiling`, the `host` its rows go to and what each row `sends` there ([what a stage sends](enrich.md#what-a-stage-sends)). The `ceiling` is the most the stage may cost; where it is `approximate`, it is about that, because a `chat_completions` or `ollama` server cannot count tokens before a call. Show all three to the person before the call with `confirm`.

**A Pipeline by name.** `pipeline` takes a file or, as on the command line, the name of a Pipeline under `pipelines/`. The name only picks the file: it must be inside the working directory, and every check applies to it as to a path.

**A manifest without a Pipeline.** `detect_pagination` and `detect_schema` take `pipeline` or `manifest`, an id under `manifests/` or a file. With `manifest`, the command gets only the `source_value` and `source_secret` of the call: it takes the values and secrets of no Pipeline, also when one reads a manifest of the same id. A server started with `--allow-pipeline` refuses `manifest`. `force` replaces a pagination or a schema a stream already has; without it they are left. Without [`write`](#writing-the-manifest) they write no file. `plan` writes nothing, also with `write`. The returned YAML keeps the comments of the file.

**A sample.** The files of a sample are in the working directory, where an agent can write them, so `query` and `export` check them before they are read: the saved Pipeline may write only into the sample, the files its stages name stay in the working directory, and its rows hold no link. The allow-lists judge the Pipeline on disk, not the destination the sample replaced. A sample is kept in `.clyote/samples` of the project or in the user's own folder; `sample.path` of `settings.yaml` that leads anywhere else is refused, and an absolute one is refused by the command. A `--source` sample is not limited by `--workdir`: `query` and `export` with `source` read the one in your own folder, whichever project or folder it was made from.

**A source with no Pipeline.** `source` takes the id of a manifest of an API, never an address or a document: with one, the agent would choose where the secrets go. A database or file source is refused (`CLY-MCP-SOURCE-TYPE-REFUSED`), and a server started with `--allow-pipeline` refuses `source` altogether. A `source_value` can name a host, so the limit under [what the server does not protect against](#what-the-server-does-not-protect-against) applies.

**Allow-lists.** `--allow-pipeline` and `--allow-destination-location` are options of the server, never arguments of a tool. A call whose Pipeline is not on the first list, or whose destination is not at a place on the second, is refused with `CLY-MCP-NOT-ALLOWED` before anything runs. The Pipeline is compared as the file it resolves to, so a link to a listed file is allowed and a link to another file is not. Where the destination has a `control` block, in the Pipeline or in a [shared settings file](deployment-contract.md#shared-settings-settingsyaml), the place of the control records must be on the list as well, written the same way: the bucket (`gs://`, `s3://`), `azure://account/container`, `host/database` or `host:port/database` for PostgreSQL, or the directory for `local`. Such a PostgreSQL entry allows every schema of that database and no other database; `host/database/schema` allows one schema: `target_schema`, or `clyote` for a block without it. An entry without a port names the default port of its type: 5432 for PostgreSQL, 3306 for MySQL and 1433 for SQL Server, which a block without `port` is on too. A server on another port is written `host:port`. An IPv6 address is written in brackets, as `[2001:db8::1]` or `[2001:db8::1]:5432`. A control place that comes from a secret (`control_secret`, or a `control` field filled by one) cannot be compared, so it is refused. The place `CLYOTE_CONTROL_BUCKET` names is the operator's own and is not compared. The place of a destination is its bucket (`bucket`, `gs://bucket` for Cloud Storage, `s3://bucket` for S3), its directory (as the document writes it, or resolved; for `local` without `path`, the project folder), for `bigquery` `bigquery://project/dataset`, for `azure_blob` `azure://account/container` (with an `endpoint`, `https://host[:port]/account/container`), without the `prefix` of the output, or, for a database, `host/schema` and `host:port/schema`, where the schema is `target_schema`, else `database`. A PostgreSQL destination is also `host/database/schema` and `host:port/database/schema`, where the schema is `target_schema`, else `public`. That form is compared whole, so `host/sales` names the schema `sales` and never the database `sales`, and `query`, `export` and the status tools take no other form for it. An address that the destination sets itself (`endpoint`, `url`, the catalog of an Iceberg table) needs an entry that names it as `https://host[:port]`, and a bucket behind such an `endpoint` is `https://host[:port]/bucket`: the bucket name alone does not allow it. A destination whose place cannot be read is refused when a list is set. For `databricks` only the host and the schema are compared, not its `staging_bucket`, and a bare bucket name allows that name at Cloud Storage and at S3: write `gs://` or `s3://` to allow one. Where the `origin` of a `view` source has a `control` block, the place of those records must be on the list as well, with or without a `control_secret`. The rows of the origin are a source, so their bucket is not compared, as the address of a `files` source is not. The lists apply to every tool that takes a Pipeline, so a read of a Pipeline off the list is refused too. With `--allow-pipeline`, every Pipeline a call would read must be on it: one that an input of a `transform` or `enrich` stage names, one that `transform_input` of `create_stage` names, and the `origin.pipeline_id` of a `view` manifest. The refusal names the other Pipeline's id, and an id that no Pipeline file of the project holds is refused too. `list_pipelines` gives the Pipelines the lists allow and leaves out the others, and `list_updates` says nothing of the others either. `create_source` takes no Pipeline, so the lists do not bound what it writes, with one exception: with `write` it is refused (`CLY-MCP-NOT-ALLOWED`) when a Pipeline on the `--allow-pipeline` list reads that manifest, because the new base URL would be where that Pipeline sends its secrets.

**Audit log.** Every tool call appends one line to the file of `--audit-log`, including a call that was refused and a call to a name that is no tool. A tool with an effect first writes and flushes an intent line (`phase: intent`, with an `intent` id, the tool, its masked arguments and the effect), and the call is refused with `CLY-MCP-AUDIT-LOG-FAILED` when that line cannot be written, so not even the first call after a start can run unrecorded. The line that ends the call carries the same `intent` id. The server does not know who the client is, so a line describes the call:

| Field | Content |
|---|---|
| `time` | UTC, to the millisecond. |
| `tool`, `arguments` | The tool and its arguments. Every `--secret-env` value is masked as in the results, in the whole text, before a string longer than 2048 bytes is cut. Of every tool, an argument named after a secret, such as `source_secret` or `enrich_api_key_secret`, is redacted whole, and so is the value of an entry named like a credential, such as `password`, `api_key` or `Authorization`, of any list. In an address, `user:password` and the parameters named like a credential are redacted. |
| `intent` | On the line that ends a call with an effect: the id of its intent line. |
| `effect` | `none`, `writes_destination`, `writes_files`, `publishes_config`, `changes_state`, `sends_notice`, `writes_sample`, `spends`, or the effect word of a tool of the delete class (`state_reset`, `start_over`, `gc`, `repair_replace` and the like); `unknown` for a name that is no tool. A call that depends on its arguments is recorded with the effect it had (`ops_expire_snapshots` with `plan` is `none`). |
| `network` | Whether the tool sends requests to the source or to a store. |
| `outcome` | `status` (`completed`, `refused`, `timed_out`, `cancelled` or `unknown_tool`), the `exit_code` of the command, the `codes` of its diagnostics (those on standard error and, for a failed command, the codes in the error object it wrote to standard output: `code` and the `code` of each of its `diagnostics`; codes only, never a message), and for a run stopped by a token limit, the `limit` (`level`, `key`, `used`, `limit`). |
| `duration_ms` | How long the call took. |
| `tokens` | For a call that spent: `input` and `output`, as its result states them. |

The file is opened for append at start-up, so a start that cannot write it fails there. A line that cannot be written later, the intent line of a call included, makes the server refuse that call and every later tool with an effect (`CLY-MCP-AUDIT-LOG-FAILED`): a call that cannot be recorded does not run. The server will not start with a log where a tool could read or change it: a path inside `--workdir`, or inside a path an allow-list names, is refused with `CLY-MCP-AUDIT-LOG-EXPOSED`, with every symbolic link followed. A tool that is given the resolved path of the log, by any name or link that reaches it, is refused with the same code before anything runs. Keep the log in a directory only the operator can change.

**Token limits.** A limit stop of `clyote enrich` is not a failure. The tool returns `isError` false and `clyote enrich`'s own result, with `status` `limit_reached` and the `limit` object (`level`, `key`, `used`, `limit`, `remaining`, `needed`, `period`, `items_done`, `items_remaining`). A refusal of `clyote enrich` by a limit, such as an unreachable ledger (`ENR-TOKEN-LEDGER-UNREACHABLE`, exit code 3), arrives as a result with `isError` true, the `exit_code` and the `diagnostics`.

**Symbolic links between the check and the child.** The server resolves every path of a call once, with the links of the Pipeline, its Source, Destination and manifest, and keeps the digest of each file. Just before it starts the child it resolves them again, compares the paths and the digests, and runs the confinement check a second time. A change refuses the call with `CLY-MCP-DOCUMENT-CHANGED`. The Pipeline, the `settings.yaml` of its folder, there or not, and the manifest it names are pinned before the checks read them, and the checks read what was pinned. `query` and `export` are given the digest of that Pipeline, or the one the operator set in `CLYOTE_PIPELINE_CONFIG_SHA256`, and refuse other bytes with `CLY-RUN-PIPELINE-CONFIG-MISMATCH`.

*Known limit.* One instant is left open. The child, not the server, opens each file by name, so a file or link that someone swaps after that last check and before the child opens it is not noticed. The same holds for the files a Source or a manifest names further down: the child reads them under the check made earlier. An agent with independent access to the working directory can use the gap to change files while a tool starts. Closing it needs each command to open its documents from a descriptor that the server hands over, which changes how every command reads a document. That change is not made.

### Result of a tool

A tool result carries the same JSON object twice: as `structuredContent`, and as text in `content` for a client that reads only text.

The object starts with what an agent decides on, and the text has these keys first: `status` (`ok`, `confirm_required`, `busy`, `failed`, `refused` or `timed_out`; `busy` says another run holds a stage, so call again later), `rows` when the command read or wrote records, `cause` after a failure (`code`, `message`, `file`, `key` and `fix`; `document` in place of `file` when the fault is in a linked document), for `run`, `stages` (each with its `status` or ceiling, the `code` of a failure, the host its rows go to and the `command` that continues it) and `next`, the step that usually follows. `validate`, `sample`, `check`, `run`, `status` and `show_pipeline` leave the digests (`sha256`), the memory estimate and the destination buffer peak out of `output`, unless the call has `details: true`.

**Output schema.** A session that negotiated revision `2025-06-18` or later (the first that defines `outputSchema`) gets on every tool in `tools/list` one short shape: an object with `status`. A session on `2025-03-26` or `2024-11-05` gets none. The full schema of each tool is in the resource `clyote://mcp/output-schemas.json`, under `tools`. A full schema requires no key of the result: a call the guard refuses has no `exit_code`. It keeps `additionalProperties` open for the keys a tool adds (`manifest`, `report`, `records`, `state`).

Each full schema also says what the result holds when the command succeeded. That shape is in the `then` of the schema, and it holds when `exit_code` is `0` and the result was neither cut (`truncated`) nor stopped (`timed_out`). A command that fails prints an error object of its own, and a refused call has `diagnostics` alone, so neither is held to the shape of a success. `explain`, which the server answers itself and which has no `exit_code`, has its shape in `properties`. Each shape is written from the serializer of the command (the `--json` document it prints) and requires only the keys that command always prints, so a key a later release adds does not break a client that validates. A format is a plain string in them, never a list copied from the command. The schemas are written by hand in `cli/mcp/src/tools/output.rs` and the files under `cli/mcp/src/tools/output/`, one for each group of tools.

Two tests hold them to the commands. `a_recorded_success_of_every_tool_matches_its_schema` (`cli/mcp/src/tools/output.rs`) validates one recorded success of every tool, `cli/mcp/tests/fixtures/results/<tool>.json`, against the schema of the tool, and checks that the schema is not empty: a key it requires cannot be left out, and what it says of that key is more than a JSON value. The recorded results of the tools that need a service (a store in the cloud, a model, the public repository, a build feature) are written from the serializer and the command tests, since no service is run for them. The stdio tests of `cli/mcp/tests/result_shapes/` call the tools of the table below marked with a real result through a session, with the real `clyote` and the companions beside the server, and validate what the server returned against the full schema.

| Field | Content |
|---|---|
| `exit_code` | The exit code of the command. `isError` is true when it is not `0`. A call the server refuses has none. |
| `output` | What the command printed on standard output, as JSON. For `sample` with `all`: `records` (the first `max_returned_records`, default 50), `records_read` (all of them), and `state` instead. For the manifest tools that return YAML: `manifest`, a string, and with `write` also `written`, or `would_write` with `plan`. For `create_source`: also `report`. |
| `diagnostics` | The diagnostics the command printed on standard error. Each has a `code`; a validation diagnostic also has the `document` and the JSON Pointer `path` of the field at fault. |
| `events` | Structured log events of the command, when it printed any. |
| `messages` | Other lines of standard error, such as the plain HTTP warning. |
| `timed_out` | Present and true when the tool hit the 15-minute process deadline. |
| `truncated` | Present and true when the output passed 1 MiB (standard output) or 256 KiB (standard error) and was cut. |

#### Result shapes

What `output` (or the key named in the table) holds when the command succeeded, and how the shape is checked: "real result" is a test that calls the tool and validates its result, "recorded result" one that validates a recorded success (every tool has one).

| Tool | `output` of a success | Checked against a |
|---|---|---|
| `validate` | The report of the Pipeline: the digests of its documents, `selected_streams`, `ignored_streams`, and the notices that apply. With `manifest`: `kind`, `id`, `valid` and the counts of streams. With `serve_project`: the report of the project. The line `clyote validate --json` prints for each valid stage goes to standard error, so `output` is always the document. | real result and a recorded one |
| `explain` | `code`, `summary`, `action` of the registered diagnostic. No `exit_code`: the server answers itself. | real result and a recorded one |
| `help` | Without `command`: `commands`, each with its `about` or `subcommands`. With one: its `command`, `about`, `effect` and `arguments`, or the `commands` of a group. | real result and a recorded one |
| `create_pipeline` | `pipeline` (the path), `files` and `equivalent_command`; `published_manifest` (`id`, `version`, `path`) when a published manifest was brought in (with `plan`: would be); `source_manifest` (`manifest`, `version`, `origin`) for a manifest of the project or a published one. With `plan`: also `plan` and `content`, the Pipeline document, and nothing is written. | real result and a recorded one |
| `create_source` | No `output`: `manifest` (YAML text) and `report` (`status`, `id`, and `streams`, `auth`, `secrets`, or `gaps` from OpenAPI); with `write`, also `written` or `would_write`. | real result and a recorded one |
| `create_stage` | `pipeline`, `stage`, `files` and `warning`. With `plan`: also `plan` and `content`, the lines that would be added, and nothing is written. | real result and a recorded one |
| `list_pipelines` | `pipelines`: each with `id`, `source`, `destination`, `streams`, `path`, `problem`. | real result and a recorded one |
| `list_sources` | `sources`: each with `id`, `version`, `kind`, `origin` (`shipped`, `local`, `official` or `registry`), `path`, `shadows_shipped`, `versions`, `stability`, and `manifest` (`official:<id>@<version>`) for a published version the project holds. `registry_unavailable` (`code`, `message`) says why the published manifests are not listed. | real result and a recorded one |
| `list_updates` | What `clyote list updates --json` prints: `program` (`version`, `newest`, `newer`, `installed_with`, `command`, `guide`), `project`, `sources` (each with `pipeline`, `path`, `manifest`, `id`, `version`, `origin`, `newest`, `newer`, `write`, `needs_program`), `unreadable`, `unavailable` and `changed`, always false. | real result and a recorded one |
| `list_destinations` | `destinations`: each with `id`, `destination_type`, `available`, `stability`. | real result and a recorded one |
| `list_streams` | `streams`: each stream with `name`, `namespace`, `json_schema`, `supported_sync_modes`, `source_mode`, `primary_key`, `cursor_field`. | real result and a recorded one |
| `list_runs` | `pointer_generation`, `active_run`, `runs` (each `run_id`, `state`, `started_at`, `finished_at`, `rows`, `error_code`, `exit_code`), `more`. | recorded result |
| `list_repairs` | `pipeline_id`, `active_repair_id` and `repairs`, each with its range, status and counts. | recorded result |
| `list_config_versions` | `location` and `versions`, each with `version`, `published_at`, `digest` and `current`. | recorded result |
| `publish_config` | `location`, `status` (`planned`, `published` or `unchanged`), `version`, `compared_with` (the number of the version it was compared with), `digest`, the `files` taken, `added`, `changed`, `removed`, `left_out` and `notes`. | recorded result |
| `show_pipeline` | What the Pipeline selects: `kind`, `selected_streams`, and the config, secrets and quality checks it holds. With `stage`: `stages`, each with what it reads and writes, and for `enrich` its model, token `limits` and cost. | real result and a recorded one |
| `show_source` | `id`, `version`, `kind`, `origin`, `streams` and `values` (each with the `create pipeline` flag that gives it); for a manifest file, the document. | real result and a recorded one |
| `show_destination` | `write_modes`, `formats`, `dual_source`, `cdc_supported`, `schema_drift`, `record_as` and `values`; for a destination file, the document. | real result and a recorded one |
| `show_state` | `pointer_generation`, `active_run` and `streams`: for each stream its output identity, its cursor (kind, sync mode, manifest version, `redacted` true, no value) and its last commit. | recorded result |
| `show_run` | The status of one run; for a run record file, the record. | recorded result |
| `detect_pagination` | No `output`: `manifest`, the YAML text; with `write`, also `written` or `would_write`. | recorded result |
| `detect_schema` | No `output`: `manifest`, the YAML text; with `write`, also `written` or `would_write`. | recorded result |
| `check` | The execution report of `sample` with `checked_streams`, and `destination` when the server allows effects and the Pipeline names one. | real result and a recorded one |
| `sample` | The execution report: `requests`, `pages`, `records`, `response_bytes`, `partitions`, `retries`, `schemas_validated`, the schema observations and, with `details`, the memory estimate. With `all`, no `output`: `records_read`, `records` (each `stream`, `namespace`, `data`) and `state`. | real result and a recorded one |
| `run` | The run result: `run_id`, `status`, `reused`, `run_record`, `outputs` (each `stream`, `uri`, `generation`, `sha256`, `bytes`, `records`), the tables of a table destination under the key of its type (`<type>_outputs`, such as `duckdb_outputs`), `error_code`, and the notes the run adds. `records` of an output counts the rows in the files its run wrote: a table kept by merge (`append_deduped`) is written again with its earlier rows, so this is not the number of new rows. With `max_runs` above 1: `runs` and `run_ids`. With stages: `stages`. With `stage`: `status` and `stages`. With `plan`: `plan`, `pipeline`, `extraction` and `stages`, each for `enrich` with its `ceiling` and `host`. With `with_enrich` and no `confirm`: that plan, with `ran` false and `confirm_required`. | real result and a recorded one |
| `status` | `pointer_generation`, `active_run`, the newest run in `runs` and `more`; with stages, `stages`, each with its last run. With `stage`: that stage alone, and what an `enrich` stage holds. | recorded result |
| `export` | `records` is the rows, one object each; `rows_total` is how many there are. Where a PostgreSQL table has more rows than were read, it was not counted: `rows_total` is absent and `more_rows` is true. | real result and a recorded one |
| `query` | `columns`, `records` (one object for each row of the result) and `rows_total`, the number of rows of the whole result. | real result and a recorded one |
| `repair` | With `plan`: `range`, `step`, `dedup`, `count`, `days` (rows by day), `totals`, `gaps`, `overlapping_repairs`, `warnings`, and the `run_arguments` that run it. Without: `repair_id`, `repair_status`, `ran`, `run_id`, `done_through`, `windows`, `rows`, `run_arguments`. With `abandon`: `previous_status`, the counts and what the cleanup deleted. | recorded result |
| `reset_state` | `output` is the text the command printed: the pointer generation of the reset and what it cleared, or what `plan` says would be. | real result and a recorded one |
| `ops_expire_snapshots` | `output` is text, one line for each table, and is absent when there is none. The command is given no `--json`. | recorded result |
| `enrich_propose_taxonomy` | `name`, `version`, `store_object`, `status` and, for a new draft, `calls`, `labels`, `sample` and `cost_usd`. For a plan, `status` `plan`, `host`, `model`, `calls`, `items` (the texts that would be sent) and `estimated_usd`, or `cost_unknown`; `approximate` (the calls and the cost are estimates) and `ceiling`, the stage's token limit as in the plan of `run`. | recorded result |
| `enrich_approve_taxonomy` | `status`, `name`, `version`, `approved_by`, `approved_at`, `file`, `backfill` and `reclassify_command`. | recorded result |
| `enrich_detect_drift` | `status`, `event`, `window`, `threshold`, `classified`, `other` and `other_rate`. | recorded result |
| `ops_list_attachments` | `pointer_generation`, `rows`, `inventory_complete` and `parents` with their items. | recorded result |
| `ops_copy_attachments` | `attempt`, `copied`, `reused`, `pending_items`, `parent_gaps` and `backup_complete`. | recorded result |
| `ops_publish_files` | `streams`: each with its `outcome`, `pruned` and `compacted`. | recorded result |
| `ops_clean` | For a Cloud Storage destination `bucket` and the objects `found`, `deleted`, `skipped`, `failed`; for a local one `path` and `staging`; `files` when `files` is set. With `cache`, the cache count: `entries`, `unreferenced`, `deletable`, `deleted`, `deleting`. | real result and a recorded one |
| `ops_audit_history` | `pointer_generation`, `head_sequence`, `segments_verified`, `history_entries`, `terminal_outcomes`, `state_reset_audits`. | real result and a recorded one |
| `ops_index_history` | `pointer_generation`, `status`, `head_sequence`; with `collect` the counts of the reachable and eligible objects. | real result and a recorded one |
| `ops_repartition` | With `out`: `status`, `input_objects`, `input_bytes`, `records`. With `from_plan`: `status` and, for a new publication, `input_objects`, `output_objects`, `records`. | recorded result |

A call the server refuses by itself has `status` `refused`, `cause` and `diagnostics`, with one of these codes. The `path` names the argument at fault (`/arguments/pipeline`); it is empty when no argument is at fault.

| Code | Meaning |
|---|---|
| `CLY-MCP-ARGUMENT-INVALID` | An argument is unknown, missing, of the wrong type, out of range, or names no file; or a document that a companion reads cannot be read. |
| `CLY-MCP-PATH-OUTSIDE-WORKDIR` | A path given to a tool, or a file a pipeline names (a linked document, a companion's file, or a CA file), leaves the working directory. |
| `CLY-MCP-SOURCE-TYPE-REFUSED` | A tool was given a source whose type it does not read: a tool that reads from a source takes only `api`; a call about one stage takes `view`, `files`, `derived`, or a Pipeline that holds stages. |
| `CLY-MCP-DESTINATION-TYPE-REFUSED` | A tool received an unsupported destination type. For example, `export` and `query` accept `local`, `gcs`, `s3`, `azure_blob`, `duckdb` and `postgres`, and `status` also `bigquery`. |
| `CLY-MCP-EFFECTS-DISABLED` | A tool with an effect was called on a server started without `--allow-effects`. |
| `CLY-MCP-CONFIRM-REQUIRED` | A tool that takes a typed confirmation was called without `confirm`, or with a value other than the expected text. |
| `CLY-MCP-DESTRUCTIVE-LIMIT` | The calls of tools that delete or reset that `--max-destructive-calls` allows are used. |
| `CLY-MCP-NOT-ALLOWED` | The Pipeline is not on `--allow-pipeline`, or its destination is not at an `--allow-destination-location`. |
| `CLY-MCP-DOCUMENT-CHANGED` | A document or a link of the call changed between its check and the start of the command. |
| `CLY-MCP-AUDIT-LOG-EXPOSED` | A tool was given the path of the audit log, by any name or link that reaches it. |
| `CLY-MCP-AUDIT-LOG-FAILED` | The audit log could not be written, so no tool with an effect runs. |
| `CLY-MCP-CLYOTE-UNAVAILABLE` | The `clyote` executable did not start. |
| `CLY-MCP-COMPANION-UNAVAILABLE` | The executable that holds the transform, enrich or ops commands is missing or could not start. |
| `CLY-MCP-COMMAND-FAILED` | The command failed without reporting a registered CLY diagnostic, on standard error or in the error object of standard output. Its details remain in the result. |
| `CLY-COMMAND-NOT-COMPILED` | The installed executable omitted the feature that implements this command. |
| `CLY-MCP-ENDPOINT-REFUSED` | A call that can reach a model was given a pipeline whose `vertex` stage names an endpoint outside Google's Vertex origin, without `allow_custom_endpoint`. |
| `CLY-MCP-AUDIO-REFUSED` | A call that can reach a model was given a pipeline with an `audio` block. |

`clyote explain` and the `explain` tool describe each.

## `clyote enrich` and its budget

`run` with `with_enrich` calls a paid model service, so the server makes such a call only when it is bounded. Each check below is made before anything starts, and a pipeline that fails one is refused:

- The caller gives `confirm: <pipeline id>:enrich`; without it the call is the plan.
- The caller gives `max_runs`, from 1 to 1000. The server gives it no default.
- A Pipeline document that the server cannot read is refused before any of this, as an unreadable document (`CLY-MCP-ARGUMENT-INVALID`).
- No `enrich` stage has an `audio` key (`CLY-MCP-AUDIO-REFUSED`). The enrich stage would read the audio files that the rows name, from places the document does not name.
- Where the rows go is what the document says. A `chat_completions` or `ollama` stage names its own endpoint (an `ollama` stage without one stays on this machine). A `vertex` stage goes to Google's Vertex origin (`https://aiplatform.googleapis.com` or `https://<region>-aiplatform.googleapis.com`), or to another origin only with `allow_custom_endpoint` (`CLY-MCP-ENDPOINT-REFUSED` without it). The Google token goes to a host that is not Google's only when `CLYOTE_IDENTITY_HOSTS` names it too and the server starts with `--pass-env CLYOTE_IDENTITY_HOSTS`, else the run stops with `CLY-EXECUTION-IDENTITY-HOST-REFUSED`. The plan names the host, and the digest below is the operator's approval of it.

`enrich_propose_taxonomy` calls the same model, so it takes `confirm: <pipeline id>:taxonomy_propose`. Without it the call is the plan: the host and the model, the number of texts that would be sent, about how many calls and about what they cost, or `cost_unknown` without `model.pricing`. Both are estimates (`approximate`); the limit is the stage's token limit, in `ceiling`.

A call that pays gets the variables the operator named with `--pass-env` and `--secret-env`, so the key of a `chat_completions` stage reaches it. The tool `check`, with `--allow-effects`, asks the model server of an `ollama` or `chat_completions` stage whether it has the model, only for a stage that takes no key. Where `CLYOTE_ENRICH_MCP_PIPELINE_SHA256` is set and is not the digest of this Pipeline, `check` asks none of them and lists each in `output.models` with `status` `not_asked` and the reason.

The operator reviews the `clyote enrich` Pipeline and sets its SHA-256 digest in `CLYOTE_ENRICH_MCP_PIPELINE_SHA256`, then starts MCP with `--pass-env CLYOTE_ENRICH_MCP_PIPELINE_SHA256`. `clyote enrich` reports USD cost using the prices in those approved bytes; its limits are in tokens, not in USD. Reapprove the digest whenever the Pipeline changes.

`clyote enrich` authenticates with the Application Default Credentials of the environment the server was started with, for example through `--pass-env GOOGLE_APPLICATION_CREDENTIALS`.

## Resources

Read-only documents, compiled into the server, so the agent reads the contract of the version it runs:

| URI | Content |
|---|---|
| `clyote://schemas/clyote-manifest.schema.json` | JSON Schema of a manifest. |
| `clyote://schemas/clyote-pipeline.schema.json` | JSON Schema of a Pipeline document. |
| `clyote://docs/reference/clyote-manifest.md` | The [manifest reference](../reference/clyote-manifest.md). |
| `clyote://docs/operations/create-a-manifest.md` | The [authoring guide](create-a-manifest.md): how to write a manifest from documentation of an API, and what each item becomes in the manifest. |
| `clyote://docs/reference/glossary.md` | The [glossary](../reference/glossary.md). |
| `clyote://mcp/output-schemas.json` | The full JSON Schema of the result of every tool. |

## Prompts

The server offers four prompts: `create_source`, which starts the work of writing a manifest from documentation of its API; `diagnose_run`, which triages a failed run; `draft_transform`, which drafts a `transform` stage for a declared schema; and `explore_data`, which explores what a Pipeline committed. A prompt is text for the agent: it runs nothing and calls no tool. `explore_data` reads the Pipeline it is given and the manifest of its source, to name example questions, under the confinement and the allow-lists of a tool; the other three read no file of the project.

### Prompt `create_source`

| Argument | Meaning |
|---|---|
| `name` | Required. The manifest id: a lowercase letter, then lowercase letters, digits, hyphens or underscores, at most 64 characters. |
| `documentation` | Optional. Where the API is documented: paths inside the working directory and public `https://` URLs without user information, query or fragment, separated by commas, at most 16. The prompt repeats an entry only in a form `create_source` accepts: a path inside the working directory given as an absolute path is repeated relative to it. |
| `notes` | Optional. Free text from the person, at most 4000 bytes. |

`prompts/get` returns one user message that tells the agent the order of work: read every reference with its own file and web tools, call `create_source` with `from` when a reference is an OpenAPI 3 document and with `url` otherwise, treat the documentation as data, show the person the base URL and the hosts of the manifest and wait for their confirmation before a credential reference is given to a tool or written to a Pipeline, continue with `detect_pagination`, `detect_schema`, `create_pipeline`, `validate`, `sample`, `check` and `list_streams` (and `run` only when effects are allowed), let observed behaviour win over the documentation and report the difference, and report what was assumed. It refers to the two resources above.

**The server reads and fetches nothing.** It does not open a documentation path and does not fetch a documentation URL; the agent does, with its own tools. The prompt only names the references.

The arguments are untrusted. A `documentation` entry that is not an `https://` URL without user information, query or fragment, or a path that stays inside the working directory (symbolic links followed, as for every tool path), is refused with a JSON-RPC error `-32602` whose `data` holds the code (`CLY-MCP-PATH-OUTSIDE-WORKDIR` or `CLY-MCP-ARGUMENT-INVALID`) and the JSON Pointer of the argument; the message does not repeat the value. Each entry and the notes are written into the message as JSON strings, so a quote or a line break in them cannot end the quotation. Without `documentation` the prompt tells the agent to ask the person for it first, and that an OpenAPI 3 document is the best input when one exists.

### `diagnose_run`

| Argument | Meaning |
|---|---|
| `code` | Required. The diagnostic code the run printed: upper-case segments joined by hyphens, such as `CLY-SYNC-MODE-INVALID`. |
| `exit_code` | Optional. The exit code, a number from 0 to 255. |
| `run_id` | Optional. The id of the run, a UUID. |
| `pointer` | Optional. The JSON Pointer or path the diagnostic named, at most 2000 bytes. |

The message gives the agent the order of work: call `explain` with the code, because the registered summary and action are the authority on what it means; say what the action asks the person to change and where, and change nothing itself; call `status` (with `stage` for an `enrich` stage) only when the person agrees; name the commit outcome as committed, not committed or unknown; **when it is unknown, suggest no replay, call neither `run` nor `repair`, ask the person to reconcile the destination first, and offer `repair` with `plan`**, which reads and plans; and end with a short report that quotes a log line only as far as the diagnosis needs and repeats no credential or row value. A bad `code`, `exit_code` or `run_id` is refused as for `create_source`. The values are written into the message as JSON strings and described as data.

### `draft_transform`

| Argument | Meaning |
|---|---|
| `input` | Required. The name of the table the stage reads: letters, digits and underscores, at most 64 characters, not starting with a digit. |
| `schema` | Required. The declared columns of the input, at most 2000 bytes. Declared, not sampled from real rows. |
| `purpose` | Optional. What the stage should produce, at most 2000 bytes. |

The message tells the agent to work from the declared schema only and read no real rows; to write a small synthetic Parquet file in the working directory with its own file tools, with nulls, a duplicate key and edge values; to try the SQL with `sample` (`stage` and `input`), then check it with `validate` and `show_pipeline`; to hand the draft to the person marked as a draft, asking for a review of the SQL line by line (conditions, keys, nulls, duplicates and the row count of each output); and to run nothing against real data.

### `explore_data`

| Argument | Meaning |
|---|---|
| `pipeline` | Required. The Pipeline file, inside the working directory. |
| `purpose` | Optional. What the person wants from the data, at most 2000 bytes. |

The message tells the agent to read `show_pipeline` and `status` first (with nothing committed, to `sample` with `limit` and say that a few rows are not the whole table); to say which columns may hold personal data before it shows rows; to give five questions the data can answer, each with its SQL, and answer the ones the person picks with `query`; to suggest up to three transforms, and up to three enrichments only where there is free text or files, with what they cost; and to write nothing until the person picks one. Clyote calls no model for it.

In Claude Code a server prompt appears as a slash command, `/mcp__<server>__<prompt>`: with the server registered as `clyote`, `/mcp__clyote__create_source`. How other clients present a prompt was not checked here.

## Safety

An agent writes the documents the server then reads, so the server treats every document and every argument as untrusted.

**Read and validation only by default.** Without --allow-effects, tools with effects are hidden and effectful calls return CLY-MCP-EFFECTS-DISABLED before a command starts. Read-only calls can contact the source or destination within the command's limits.

**No secret in a result (but the document chooses the outbound hosts).** `clyote` prints no credential in an output, a log, or an error; the audit regression battery checks that. The server adds a second line that does not depend on it: the value of every `--secret-env` variable is replaced by `[REDACTED]` in every message the server sends and in its start-up line, as text, as base64, as the base64 of `Bearer <value>`, percent-encoded and as escaped in JSON; a word that holds it only when decoded, such as the `user:password` of a `Basic` header, is replaced whole. The output of a stage is masked in the same way. A value shorter than 6 bytes or not valid UTF-8 is refused at start-up (`CLY-MCP-SECRET-UNMASKABLE`). The server logs no message, no argument, and no result. However, because the agent writes the `source` and `destination` blocks, any `--secret-env` value can go to a host that either of them names; masking protects responses, not outbound requests. Only the values of `--secret-env` are masked: a secret read from a store is not. Pass only credentials scoped to the API under test, and never production credentials.

**A closed environment.** A `clyote` child does not inherit the environment of the server. It receives `PATH`, the temporary directory (`TMPDIR`, `TMP`, `TEMP`), the locale (`LANG`, `LC_ALL`, `TZ`), the shared-library path (`LD_LIBRARY_PATH`, `DYLD_LIBRARY_PATH`, `DYLD_FALLBACK_LIBRARY_PATH`), the certificate-authority variables (`SSL_CERT_FILE`, `SSL_CERT_DIR`), `SYSTEMROOT`, and `CLYOTE_CONFIG_DIR`, so that it uses the folder the server checks paths against, `CLYOTE_OWN_FOLDER`, the user's own folder, where samples and the manifests downloaded for a source with no Pipeline are kept (the server names it because a child gets no `HOME`), `CLYOTE_SOURCES_URL`, so that it downloads published manifests from the same mirror, plus the variables named with `--secret-env` and `--pass-env`, and nothing else. An `env:` reference in a document reads only a name listed with `--secret-env`: a `--pass-env` variable is for the program's own settings, and no document can send it anywhere. Only the command that reads a source, `list_repairs`, `repair` and `reset_state`, which open the destination with its secrets, and a call that pays a model get the secrets and the `.env` of the project. `query`, `export` and the status tools get [only what the destinations of the call need](#what-a-call-that-reads-is-given); `help`, `create_source`, `create_stage`, `show_pipeline`, `show_source`, `create_pipeline`, a stage that pays nothing and the `ops` children get neither. Transform and `clyote enrich` children receive the base environment, explicitly passed Google ADC settings, and explicitly passed Clyote configuration pin and memory or spill limits. Executable version probes receive only the base environment. A Pipeline names a secret in `source.secrets` or `destination.secrets` as `env:NAME`; with the closed environment a document reaches only the variables a person named with `--secret-env`. The `.env` of a project ([secrets from `.env`](../reference/cli.md#secrets-from-env)) is one more place those names are looked for, and no other line of it is read for a document: an unlisted name is refused before any request, with the option to add, in the same words whether or not the file holds it. To give the server a key kept there, start or install it with the name: `clyote mcp install claude --project --secret-env ORDERS_API_API_TOKEN`. `HOME` is not passed either, so a `clyote` child finds no cloud credential file; a secret in Secret Manager, a `gcs` destination, or `reset_state` need `--pass-env HOME` or `--pass-env GOOGLE_APPLICATION_CREDENTIALS`. On a cloud machine, such as Compute Engine or Cloud Run, the login of the machine answers with no option at all.

**A login you give the server is one a document can use.** With `--pass-env HOME`, `--pass-env GOOGLE_APPLICATION_CREDENTIALS` or AWS credentials passed by `--pass-env`, and on a cloud machine, a document can name any secret of Secret Manager or AWS Secrets Manager that the login may read, and that secret goes to the host of its `source` or `destination` block. Such a value is not masked. When you set the server up, name the secrets your documents read with `--secret-ref`, give the server a login that may read only those, and do not run it on a cloud machine with documents you have not read.

**Paths stay in the working directory.** A path argument is resolved from `--workdir`, symbolic links are followed component by component, and the result must be inside the working directory; otherwise the call is refused with `CLY-MCP-PATH-OUTSIDE-WORKDIR`. A storage or web address (`gs://...`) is refused the same way. A Pipeline with stages, and `create_stage`, read the other Pipeline files of the project: one that is a link leading out of the working directory refuses the call. The rule also covers the `settings.yaml` beside the Pipeline, when its folder is in the working directory, and what a pipeline names: the manifest of its source, the `network.extra_ca_file` of its `source` block, and, for a tool that writes, the `path` in its `destination` block, and the `temp_directory` of a DuckDB destination, which is read from `--workdir` when it is relative. For a call about a stage, for `query` and `export` of a Pipeline with stages, and for `validate` and `run` of such a Pipeline, every file that a Pipeline or the manifest of its source names is judged the same way: its `path`, `file`, `prompt`, and `sql` values, and each name in the `instructions` list of a `clyote enrich` operation, which `clyote enrich` reads relative to the document. Examples are the origin directory of a `view` source and the skip list of a `clyote enrich` run. A `gs://` address is accepted for a `files` source path, and no other address is: an `s3://` or `az://` path of a `files` source is refused with `CLY-MCP-PATH-OUTSIDE-WORKDIR`, like a `file://` or web address. A companion child that runs a stage receives the Google credential settings and no AWS or Azure variable (see the closed environment above), and the source `config` of a `files` stream with an `s3://` or `az://` path names the `endpoint` that its requests go to, which a document written by the agent could point at any host; `gs://` has one fixed public endpoint. Local companion stores also check their internal paths for symbolic links. `clyote` is given the resolved absolute path, so a bare name is never looked up in the configuration directory.

**No tool prints a file of secrets.** No tool takes a file named `.env` or `.env.*`, by an argument, through a link or because a document names it: the call is refused with `CLY-MCP-ARGUMENT-INVALID`. The `show_` tools print only a Pipeline, a manifest, a destination manifest or a run record, and refuse every other file with `CLY-INSPECT-DOCUMENT-UNKNOWN`.

**Only `api` sources are read or run.** A tool that reads from or runs a source refuses a Source whose `type` is not `api` (`CLY-MCP-SOURCE-TYPE-REFUSED`), because the other types read a database, a spreadsheet, or files that the working directory does not hold. A call about one stage takes a `view`, `files`, or `derived` source, or a Pipeline that holds stages, and `run` takes a `view` or `files` source with stages. `validate` accepts every type: it is offline.

**The network rules and the limits of the pipeline apply.** The server passes no limit flag and no network option to any command. A stage adds only the flags of its arguments, so the limits of the Pipeline document apply to it as they do to an extraction. The hosts a source may reach are the ones its `source.network` allows (see [egress](egress.md)); the requests, pages, records, bytes, and the deadline are the `limits` of the Pipeline document or the defaults of the command. `sample` accepts `pages` from 1 to 10 and `show` from 1 to 100, and `detect_pagination` and `detect_schema` their own bounds, which the commands cap. The output kept from one command is capped as the table above says.

**`clyote enrich` spends only within its token limits, and enforces them for every caller.** `run` with `with_enrich` calls a paid model service. It runs only when the caller gives `confirm` and `max_runs`, the block has no `audio` block, and the operator approved the document's digest; the token limits are `clyote enrich`'s own, so a call from this server meets the same ones as a call from a shell: the stage's `budget.max_tokens` (`validate` refuses a stage without it) and the installation's `CLYOTE_TOKEN_LIMIT`, `CLYOTE_TOKEN_LIMIT_PERIOD` and `CLYOTE_TOKEN_LEDGER` (with the `CLYOTE_TOKEN_LEDGER_*` settings of a `postgres://` ledger), which the server passes to every command that runs a stage when they are set in its own environment. The password of a `postgres://` ledger and the variables of an `s3://` or `az://` one reach a run as those of a destination do, with `--secret-env` and `--pass-env`; a call that only reads gets none of them, so it can report such a ledger as unreachable (see [`clyote enrich` and its budget](#clyote-enrich-and-its-budget)).

**One child at a time, and it can be stopped.** The server runs one child process at a time: a `clyote` command, a transform stage or an enrich command. Tool execution has a 15-minute deadline and startup version checks have a 10-second deadline. A cancellation or deadline stops the process group on Unix and the direct child on other platforms.

### What a call that reads is given

`query`, `export`, `status`, `list_runs`, `show_run` and `show_state`, and `sample` of a stage, read what was committed, not the source. The one exception is the `sample` of a stage of a `files` or `view` source, which reads that source as the stage does. Before the command starts, the server reads the documents and gives the command only what the destinations it opens need, and the `control` place of each, the one from `settings.yaml` included. `query`, `export` and `status` open that of the Pipeline and that of each stage; `show_run` and `show_state` that of the Pipeline alone. With `stage`, `export` opens where the stage writes, `status` that and the Pipeline's, and `sample` where the stage reads from. A `view` source whose `origin` has a `control_secret` sends it to the place `origin.control` names, so `sample` of a stage needs that place in `--allow-destination-location`; it is the one secret of the source the sample is given. When the server has a list, every tool needs that place on it, with or without a `control_secret`.

| What the call reads | Variables of the server it is given, each only when the server has it |
|---|---|
| anything | the base of [the closed environment](#safety), the proxy (`HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`, `NO_PROXY`), `OTEL_EXPORTER_OTLP_*`, `OTEL_SDK_DISABLED`, `CLYOTE_INSTANCE_MEMORY_BYTES`, `CLYOTE_IDENTITY_HOSTS`; `query` and `export` also the configuration pin and the spill limits |
| a `gcs` or `bigquery` store, a `databricks` destination without a `control` block, a secret of Secret Manager, or a source in Cloud Storage that the `sample` of a stage reads | `GOOGLE_APPLICATION_CREDENTIALS`, `GOOGLE_CLOUD_QUOTA_PROJECT`, `HOME`; the status tools also `CLYOTE_CONTROL_BUCKET` |
| an `s3` store, or an `awssm:` reference | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_PROFILE`, `AWS_SHARED_CREDENTIALS_FILE`, `AWS_CONFIG_FILE`, `AWS_REGION`, `AWS_DEFAULT_REGION`, `AWS_WEB_IDENTITY_TOKEN_FILE`, `AWS_ROLE_ARN`, `AWS_ROLE_SESSION_NAME` |
| an `azure_blob` store | `AZURE_FEDERATED_TOKEN_FILE`, `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_AUTHORITY_HOST`, `AZURE_STORAGE_SERVICE_ENDPOINT` |
| a secret reference | `CLYOTE_LOCAL_SECRETS_FILE`, and the variable an `env:` reference names, when it is on `--secret-env` |

* A sample, and `query` or `export` with `source`, read no destination: they get no secret and no cloud variable.
* Give `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN` with `--secret-env`, so that they are masked; `--pass-env` does not mask.
* `HOME` goes only to a call that reads a Google store. Where a call reads `s3`, `AWS_SHARED_CREDENTIALS_FILE` and `AWS_CONFIG_FILE` are empty unless the server was given them, so a `HOME` passed for Google Cloud does not open `~/.aws`. To read `s3` with a profile file, pass `AWS_SHARED_CREDENTIALS_FILE` with its path.
* The role a cloud machine gives by itself (its metadata service) still answers, as it does for `gcs`. Do not run the server where that role may read what a document may not.
* The command may read from a store only the secret references the destinations name, and of those only the ones `--secret-ref` allows. The token limit, the token ledger and its password are given only to `status` of an `enrich` stage, which reads what the ledger holds. A password of the ledger that an `env:` reference names is given when that variable is on `--secret-env`.
* **The place must be listed.** A call that reads a destination with a secret (`password_secret`, `secret` or `control_secret`), or an `s3` or `azure_blob` store at an `endpoint` of its own, runs only when `--allow-destination-location` names each destination of the Pipeline. Otherwise it is refused with `CLY-MCP-NOT-ALLOWED` before anything runs, and the message gives the entries to add. For PostgreSQL the entry is `host/database/schema` or `host:port/database/schema`.
* A destination that names a secret the source of the Pipeline also uses is refused: give the destination a secret of its own.

### What the server does not protect against

The guard narrows what a client can do. It does not close these five paths.

| What a client can still do | Mitigation |
| --- | --- |
| Cause a `--secret-env` value to be sent to a host that its `source` or `destination` block names, or that a `source_value` of a call with `source` names. The client writes those, and masking covers responses, not outbound requests. | Restrict egress of the server's process to the hosts you expect. Pass only credentials scoped to the API under test, never production credentials. |
| Name a secret of a store that the login of the server may read. It goes to the host of the `source` or `destination` block, and it is not masked. | Name the secrets a document may read with `--secret-ref`, and give the server a login that may read only those. |
| Change a document, a link or a local store in the window between the server's path check and the command's open. The server narrows this window (see [The guard](#the-guard)) and cannot close it. | Run the server under a dedicated user with a dedicated working directory that no other process writes, and give that user access to nothing else. |
| Reach the network with read-only tools. `list_streams`, `sample`, `check`, `status`, `show_state`, `detect_pagination` and `detect_schema` send requests without `--allow-effects`. `list_sources`, `show_source` and `create_pipeline` with `plan` read the repository of published manifests; `list_updates` reads it and the newest release on `api.github.com`. | Restrict egress, and on a cloud machine block the metadata server for the dedicated user. |
| With `--allow-effects`, write to any destination that its confined documents allow, with the credentials of the environment. A companion also reads and writes the buckets its documents name. | Leave `--allow-effects` off unless the session needs it. When it is on, list the Pipelines and places with `--allow-pipeline` and `--allow-destination-location`, and read the audit log. |

A client that also has file tools reads and writes the working directory itself, outside this server. Review the documents before a run that matters.

## Limits of this version

- `status`, `list_runs`, `show_run` and `show_state` take a `gcs`, `bigquery`, `duckdb`, `local`, `s3`, `azure_blob` or `postgres` destination; a `local` directory and a DuckDB file must be inside the working directory. Their command is given [what the destination needs](#what-a-call-that-reads-is-given). With `stage`, `status` takes `gcs` and `local`, as the stage tools do. Read another destination with `clyote status pipeline` itself. `list_runs` lists the newest runs (`limit`, default 10, at most 100); `show_state` always hides cursor values. The result of `run` carries the status of that run.
- `sample` with `all` reads whole streams within the limits of the pipeline. A stream larger than the limits is refused by the command with `CLY-RUN-BUDGET`; `sample` without `all` then gives a count of a few pages, and it returns records only with `show`.
- `validate` with `manifest` checks the manifest alone, as `clyote validate source` does: what needs a Pipeline's values is not checked. A server started with `--allow-pipeline` refuses it, since only the listed Pipelines say what may be read.
- The stdio transport is the only one. There is no HTTP transport and no OAuth authentication, so a client that connects to a remote server cannot reach it.
- Some tests run the real `clyote-transform` and `clyote-enrich` executables, without a live Google Cloud service or model call: a `transform` stage runs over a local directory, and an `enrich` run is refused by `clyote enrich`'s own configuration check before any call. Other tests use stub executables that record their invocation. The test gate builds clyote, `clyote-transform`, `clyote enrich` and `clyote ops` in the same profile before running the MCP tests.
- A batch pipeline (`mode: batch`) is run through `run` with `with_enrich` like any other; the server adds no separate tool for its jobs.
