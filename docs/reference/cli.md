# Clyote CLI reference

`clyote` is one executable that holds extract and load, the transform stages, `clyote enrich`, the operator commands
and the MCP server. Transform stages run under `clyote run pipeline`; the other three are `clyote enrich ...`, `clyote ops ...` and
`clyote mcp ...`. See [Commands of the other surfaces](#commands-of-the-other-surfaces).

## Exit codes

`clyote`, its transform stages, `clyote enrich` and `clyote ops` use the same process exit codes.

| Code | Meaning |
|---|---|
| 0 | Command succeeded. |
| 1 | A non-run operation was unsuccessful or returned a negative result, such as an operator lookup that found nothing or a failed sample of a stage. |
| 2 | Invalid configuration or a command refused before it could start. |
| 3 | A run or run-like operation started and failed. It also covers a run whose outcome is unknown (`commit_outcome_unknown`): the exit code does not tell the two apart, so read `status` in the `--json` result. It also covers `clyote run pipeline` when the extraction committed and a stage failed (`CLY-RUN-STAGE-FAILED`): the `status` of the result is then still `succeeded`, because the rows of the extraction are committed, so read `code` and the status of each stage. The same key runs only what did not finish. A failed run needs a new idempotency key; an unknown outcome needs the same key again, after `clyote status pipeline` shows what the commit did. A failed `clyote run pipeline --json` says in `retryable` and `retry_class` whether running it again can end differently ([Can this failure be retried](../operations/run-status-and-logs.md#can-this-failure-be-retried)); the code is the same either way. |
| 4 | A run was cancelled. |
| 64 | The argument parser rejected the command line. |
| 75 | A run was refused because another run holds the pipeline (`pipeline_active`): nothing started, so retry later with the same idempotency key. |
| 101 | An uncaught panic on the main thread. It writes `clyote_panic` on standard error and stores no outcome; the run's lease expires and a later run recovers it. |

A reader that closes the pipe, as `| head` does, is not a failure of the commands that print rows or lists
(`export`, `query`, `run --sample`, `run`, `status` and the `list` and `show` commands): they print no more and end
with the exit code of what they did. What a run commits does not depend on who reads its output.

## The commands

A command is `clyote <verb> <kind> <name> [options]`: one verb for each action. **A name always has its kind
in front of it**: `pipeline`, `source`, `project` (a serve project) or `destination`. `run pipeline orders` runs
your pipeline, `run source pokeapi` loads a source. No kind is guessed. An option says how, never what. Every
command takes the global `--json`.

The forms written before the kind was part of a command still work until 1.0, on the pipeline, with the same
output and exit codes; at a terminal one dim line after the result gives the full form
([which they are](../operations/upgrading.md#from-014-to-015)). `manifest` is taken where a command says `source`.

| Command | What it does | Writes |
|---|---|---|
| `clyote create pipeline [pipeline]` | Connects a source to a destination ([below](#clyote-create-pipeline)). Offline for a manifest of the project and for a source type; a [published manifest](#published-manifests) the project lacks is downloaded; an OpenAPI document or a URL after `--source` writes the manifest first and reads the API. | `pipelines/<id>/pipeline.yaml`, `manifests/<id>/manifest.yaml` or `manifests/official/<id>/<version>/`, `product.lock` |
| `clyote create source [name] --from <source>` | [Copies](#copying-a-published-manifest) a manifest of the project, or a [published manifest](#published-manifests), into a manifest of your own, to be edited; it is never needed to use a source. `<source>` is what `--source` takes. `name` names the copy, else it keeps the id. | `manifests/<name>/` |
| `clyote create source <name> --url URL --stream NAME=PATH` | Writes a source manifest of your own from flags and reads the API to complete it; `--from FILE\|URL` derives it from an OpenAPI 3 document instead. [`--offline`](#manifest-helpers) contacts no API. With `--json`, standard output is one document with `status`, `id`, `content` (the manifest as YAML, written or planned), `plan` with `--plan`, and what the report says of streams, authentication and gaps. | `manifests/<name>/manifest.yaml`, or `--out` |
| `clyote create stage [stage] --pipeline P --kind transform\|enrich` | Adds one stage to a Pipeline; `--plan` writes nothing. | the Pipeline, and a transform's SQL files |
| `clyote remove pipeline <name>` | Removes the pipeline's file. It asks at a terminal and needs `--yes` elsewhere; `--plan` writes nothing. Data and state at the destination stay. | the pipeline |
| `clyote remove source <name>` | Removes a manifest under `manifests/` that no pipeline uses, the same way. `official:<id>@<version>` removes a published version the project holds. | the files of the manifest and its pin in `product.lock` |
| `clyote remove stage <name> --pipeline P` | Removes one stage from a pipeline without reformatting the rest, the same way. SQL and taxonomy files stay. | the pipeline |
| `clyote remove sample pipeline <name>\|source <id>\|--all` | Deletes a [sample](#samples), the same way. | the sample folders |
| `clyote list samples` | The [samples](#samples) kept on this machine. | nothing |
| `clyote list pipelines [--dir DIR]` | The Pipeline files under `pipelines/` of the project, in folders or written as one file: `id`, `source`, `destination`, the selected streams and `path`. It reads files only; a file that does not parse is listed with its diagnostic. | nothing |
| `clyote list sources [--dir DIR]` | Every source manifest: the source types of this build, the ones under `manifests/` of the project and the published ones, read from the [registry](#published-manifests). Columns `id`, `version`, `kind`, `origin` (`shipped` for a source type, `local` for a file of the project, `official` for a published version the project holds, with `manifest` in `--json` as a Pipeline writes it, `registry` for a published one the project lacks), `path` for a local one, `available`, the published versions of the id (`-` for a manifest that is not published), and `stability`, `stable` or `experimental`. For a published one the project lacks, `version` is the newest this binary supports. With `--json` each source has `versions`: a list of `version`, `min_clyote`, `date` and `supported` (whether this binary meets `min_clyote`), and `stability`. A source type has no `stability` (`-`, `null` with `--json`), and nor does a local manifest that has the bytes of no published version the binary knows of, with one exception: a manifest whose `id` is experimental and whose `version` is later than every one it knows of keeps `experimental`. When the registry cannot be read, the command still lists the rest and exits 0: a note on standard error says so, and `--json` has `registry_unavailable` with `code` and `message`. The source types are one for each database, file and spreadsheet source the binary reads (`bigquery`, `duckdb`, `files`, `mssql`, `mysql`, `postgres`, `sheets`, those of its build). A local manifest under the id of a source type is yours to edit, and is marked as shadowing the shipped one only when its `kind` differs. | nothing |
| `clyote list destinations` | Every destination of the compiled catalog: `id`, `destination_type`, `available`, `stability` (`stable` or `experimental`), and the Cargo feature that provides one this build leaves out. | nothing |
| `clyote list streams pipeline [name]\|source <id>` | The streams the source of a pipeline, or a source, offers, with their schemas and sync modes: a table at a terminal, and one line of JSON elsewhere or with `--json`. It reads the source. | nothing |
| `clyote list runs pipeline [name] [--limit N]` | The newest runs of a pipeline. | nothing |
| `clyote list repairs pipeline [name]` | The open and complete repairs of a pipeline ([repair](repair.md)). | nothing |
| `clyote list config-versions` | The versions published at the [config location](#config-location): number, time, digest and which one is current. | nothing |
| `clyote show pipeline [name]` | The selected streams, the configuration with secret values hidden, the names of the secrets of the source and of the destination, and the checks. At a terminal also the source, destination, write mode and stages, with the settings and checks as `name: value` lines and settings named like a secret left out. `--json` has the names of the `source`, `streams`, `stages` and `destination`. Offline; a file path works too. | nothing |
| `clyote show source <name> [--dir DIR]` | The manifest's `stability`, when it has one, its streams (name, namespace, sync modes, primary key, cursor field, whether it declares a schema) and every value its `config_schema` asks for, each with the `create pipeline` flag that gives it. A file path works too, and so does `official:<id>` or `official:<id>@<version>`. A manifest that `validate` refuses is refused, not described. Offline for a file, a manifest of the project and a source type; the [published manifest](#published-manifests) of a name the project lacks is downloaded, and not written. | nothing |
| `clyote show destination <name>` | The destination's write modes, formats, `dual_source`, `cdc_supported`, the `schema_drift` support (with `--json`), whether it is available, and every value its `config_schema` asks for. | nothing |
| `clyote show state pipeline [name]` | The committed state of each stream. | nothing |
| `clyote show run <run-id> [--pipeline P]` | One run; the file of a run record works too. | nothing |
| `clyote detect pagination source <name> [--stream S]` | Probes how the API of a manifest pages and writes what it finds; `--plan` writes nothing. | the manifest |
| `clyote detect schema source <name>` | Infers each stream's schema from a sample of the API of a manifest; `--plan` writes nothing. | the manifest |
| `clyote validate` | Checks everything in the project, offline: every pipeline with what it names and every manifest ([below](#clyote-validate)). | nothing |
| `clyote validate pipeline [name]` | One pipeline, with its source, destination and stages; `pipeline.stage` checks one stage. | nothing |
| `clyote validate source [name]` | One manifest alone. | nothing |
| `clyote validate project <file>` | One serve project and every pipeline it lists. | nothing |
| `clyote check pipeline [name] [--only source\|destination] [--notify] [--keyless-models] [--timeout-seconds N]` | Reaches the source and the destination of a pipeline. Each side is checked on its own, so one that fails does not hide the other. The source side reads a stream the pipeline selects, the manifest's check stream when it is selected and the first selected one otherwise, and names it. For an `enrich` stage with an [`ollama` or `chat_completions` model](../operations/enrich.md#enrich-with-a-local-model-experimental) it also asks the server whether it has the model, without a generation; `--only` leaves that out, and `--keyless-models` asks only a server that takes no key. `--notify` also sends one test to each target of [`notify`](../operations/notify.md). The `local`, `gcs`, `s3`, `azure_blob`, `bigquery` and `databricks` destinations have an access check. For a `duckdb` file or a database destination, `check` opens it, read only and with a short limit of time, and writes nothing. When it cannot be reached, the message names the path or `host:port` and the reason, and `check` exits 2. A `duckdb` file that can be read and not written fails too: the message says that it can be read, and that a run could not load into it. `--only source` leaves the destination out. For `clickhouse`, `check` asks only whether the server answers at its address. For any other type `check` says that the destination was not checked (`destination.status` is `not_checked` with `--json`), succeeds when the rest passed, and the first run proves the access. | nothing |
| `clyote check source <id>` | Reaches a source with no pipeline, with the values it asks for (`--source-value`, `--source-secret`), and says when the key works. | nothing |
| `clyote run pipeline [name] --sample` | Reads a few pages and checks them against the schema, going on past empty date windows to the first records and saying which dates it read. It shows the rows, [keeps them](#samples) on this machine, says until when and how to delete them, and prints the `query` line; `--no-keep` keeps nothing. `--all-records` reads every record and prints it; a stream as `name.STREAM` is read alone; neither keeps rows. Those options go with `--sample`. | a sample folder |
| `clyote run source <id> --sample` | The same for a [source with no Pipeline](#a-source-with-no-pipeline). | a sample folder |
| `clyote run pipeline [name]` | Runs a pipeline, a [part](#naming-a-pipeline-and-a-part) of one, or several. With `--sample`, takes a [sample](#samples) instead. | the destination; a sample folder |
| `clyote run source <id>` | Makes the pipeline named like the source, writing to `local`, when there is none, and runs it ([below](#clyote-run-source)). With `--sample`, takes a sample and makes no pipeline. | the pipeline, the destination |
| `clyote serve pipeline` | Who starts the runs depends on the form. `serve pipeline NAME` answers requests and starts no run on a timer: a scheduler or an orchestrator outside calls `POST /run`, and with `interval_seconds` a request with the header `x-cloudscheduler: true` repeats runs within its schedule period. `serve project FILE` keeps the `schedule` (in its `schedule_time_zone`) or `interval_seconds` of each pipeline the file lists and starts the runs itself ([schedules and time zones](../operations/cloud-run-scheduling.md#schedules-and-time-zones)). `serve pipeline NAME --rules FILE` runs a `transform` stage when an upstream pipeline commits. `--bind`, `--port` and `--max-active-runs` may come from `serve` of [`settings.yaml`](../operations/deployment-contract.md#shared-settings-settingsyaml). | the destination |
| `clyote publish config [--to LOCATION] [--dir DIR] [--version N] [--plan] [--yes]` | Publishes the project as one new version, after validating every document; `--version N` makes an older version current again ([Publish a version](../operations/clyote-config-outside-image.md#publish-a-version), experimental). It asks at a terminal and needs `--yes` elsewhere; `--plan` writes nothing, also not a published manifest the project lacks: it names the version a publication would download. The last line of a publication is the command that runs it. With `--json`, `version` is the number published and `compared_with` the number of the version compared with. | the config location |
| `clyote status pipeline [name]` | The last run of a pipeline. | nothing |
| `clyote export pipeline [name] --jsonl\|--out DIR` | Committed records, printed or written to files ([below](#clyote-export-pipeline)); with `--sample`, those of a [sample](#samples). | `--out` |
| `clyote export source <id> --sample --jsonl\|--out DIR` | The rows of the [sample](#samples) of a source. | `--out` |
| `clyote query pipeline NAME ["SELECT ..."]` | One SELECT over the committed tables, or with no SQL their list ([below](#clyote-query-pipeline), experimental); with `--sample`, over a [sample](#samples). | nothing |
| `clyote query source <id> --sample "SELECT ..."` | The same over the [sample](#samples) of a source. | nothing |
| `clyote repair pipeline <pipeline>.<stream> --from A --to B` | Extracts a past period again; `--plan` says what it would do, `--abandon ID` ends one repair. | the destination |
| `clyote reset state pipeline <pipeline>.<stream>` | Releases the committed state of one stream. It asks at a terminal and needs `--yes` elsewhere; `--plan` writes nothing. `clyote reset state pipeline <pipeline> --start-over` starts the whole Pipeline over after its control records moved or were lost. | the state |
| `clyote list updates [--dir DIR]` | Only looks for newer versions, of the program and of the published sources the project names ([below](#clyote-list-updates)). | nothing but `update.json` in your cache folder ([the daily line](../operations/upgrading.md#the-daily-line)) |

The project is the directory `--dir` names, with `manifests/` and `pipelines/` as its children. Without
`--dir` it is the project you are in, else your own folder ([where `create` writes](#where-create-writes)).

A command that loads a Pipeline naming a [published manifest](#published-manifests) the project
lacks (`validate`, `check`, `run --sample`, `run`, `show pipeline` and the others) downloads it first into
`manifests/official/<id>/<version>/` and keeps the digests of its files in `product.lock`. "Offline"
and "nothing" above are of a project that holds its sources.

## Config location

Without a config location, a command reads the project you are in: the folder you are in, or the nearest one above it that holds a Pipeline or a manifest. `--config-location LOCATION`, or `CLYOTE_CONFIG_LOCATION`, names another place: a project folder, or the version published at a `gs://`, `s3://`, `az://` or `postgres://` address. The option wins over the variable, and the variable over the folder you are in. A command says once, on standard error, where the config came from; `--json` and `--quiet` leave the line out. An address never holds a password. See [Publish a version](../operations/clyote-config-outside-image.md#publish-a-version) for the forms of an address, what is published and the rights each side needs.

```sh
clyote publish config --to=gs://<bucket>/<folder>
clyote run pipeline orders --config-location=gs://<bucket>/<folder>
```

## Naming a pipeline and a part

A command that works on a pipeline takes its name after the word `pipeline`:

```sh
clyote run pipeline orders
```

`show run`, `create stage`, `remove stage`, `detect pagination source` and `detect schema source` take a run, a
stage or a source as their argument, so they name the pipeline with `--pipeline`, and as a whole:
`clyote remove stage clean --pipeline orders`.

A value that is an existing file, has a path separator or ends in `.yaml`, `.yml` or `.json` is a file.
Anything else is a name. It is looked up at the [config location](#config-location) when one is set, and there only;
else in the current directory and then under the configuration directory (`$CLYOTE_CONFIG_DIR`, else `~/.clyote`, in its `config/` folder;
see [Clyote on your machine](../operations/clyote-config-outside-image.md#clyote-on-your-machine)). A name no pipeline has lists the names that exist and exits 64.

When that name is a source's, the refusal says so and prints the commands to type: the one that
[tries the source](#a-source-with-no-pipeline) and the two that load it. The same answer comes
when the name is typed as a command of its own, or after `manifest`. `--sample` changes nothing here: a name is never taken for a source.
When the list of published sources cannot be read within 3 seconds, the commands are printed under
`If <name> is a source:`. Over MCP the refusal names the tools.

The name is that of `pipelines/<name>/pipeline.yaml`, or of `pipelines/<name>.yaml` (`.yml`, `.json`), a Pipeline written as
one file. The folder wins over the file of its name. A file there that is not a Pipeline (`kind: pipeline`) has no name;
under the configuration directory every `.yaml`, `.yml` and `.json` file has one.

With no name and exactly one pipeline, the command uses it and says which; `query` always takes the name.
With no argument, one place is looked at: the project you are in, or, outside one, the configuration directory.

### Parts of a pipeline

A part is written after the name and a dot:

| Written | The part |
|---|---|
| `orders.extract` | The extraction. |
| `orders.transform`, `orders.enrich` | Every stage of that tool. |
| `orders.orders-transform` | The stage `orders-transform`. |
| `orders.items` | The stream `items`, also as `orders.sales/items` with its namespace. |

```sh
clyote run pipeline orders.orders-transform
clyote run pipeline orders.orders-transform --sample
clyote repair pipeline orders.items --from 2026-01-01 --plan
clyote export pipeline orders.items --jsonl
```

A file takes a part too: `pipelines/orders/pipeline.yaml.extract`. A pipeline name, a stage or a stream may
hold a dot: the longest pipeline name the value starts with is the pipeline, and the rest is the part. A word
that names both a stage and a stream is refused; write `orders.transform.<word>` for the stage and
`orders.extract.<word>` for the stream.

A command takes only the parts it works on, and says so for any other: `run pipeline` takes `extract`, `transform`,
`enrich` and stages, and cannot run one stream alone yet (`run pipeline orders.items --sample` reads one); `run --sample`, `status`, `show pipeline` and
`validate pipeline` take a stage; `repair`, `reset state` and `ops repartition` take a stream; `export` takes a
stage or a stream. An enrich part calls a model, so `run` needs `--with-enrich` with it.

`run` takes several names, and naming a pipeline twice runs it once. Most commands work on one pipeline, and
refuse more.

### Running several pipelines

```sh
clyote run pipeline orders customers
clyote run pipeline orders.extract customers
clyote run pipeline --all --yes
```

`run` runs them one after the other, in the order written, each with its own run ID, report and exit status.
It stops at the first that does not succeed, exits with that run's code and names the pipelines that did not
run. `--all` runs every pipeline of one place: the project you are in, or, outside one, the configuration
directory. It says which on standard error. It asks at a terminal and needs `--yes` elsewhere, because it writes; `--plan` asks nothing. `--idempotency-key` names one run and is
refused with several pipelines.

With `--json`, standard output holds the report of each pipeline that ran, in order, each as a run of one
pipeline prints it, then one line for each that did not run:

```json
{"pipeline": "customers", "status": "not_run"}
```

## `clyote validate`

The word after `validate` says what is checked. A value that is a file is checked as that kind.

| Command | What is checked |
|---|---|
| `clyote validate pipeline [name]` | The Pipeline with the source, destination and stages it names. With no name, the only pipeline. |
| `clyote validate source [name]` | The manifest alone, by its id under `manifests/` or its file. With no name, the only manifest. What needs a pipeline's values, such as templates that read `config`, and requests to the source are not checked, and the output says so. |
| `clyote validate project <file>` | The serve project and every Pipeline it lists. |
| `clyote validate` | Every pipeline and every manifest of the project you are in, or, outside one, of the configuration directory. A serve project is checked by its file only. |

For a Pipeline with [`record_as`](record-as.md) `json` or `flat`, `validate pipeline` adds one line for each stream, such as `orders: record as flat, 5 columns, 2 objects opened`, and `--json` has `record_as`. `show destination <name> --json` shows the values of `record_as` the destination takes.

`clyote validate` alone exits with `0` when all is valid and `2` when anything is not. A folder with no
pipeline and no manifest is refused with `CLY-VALIDATE-BUNDLE-EMPTY`.

- With one pipeline whose manifest is the only manifest, or no manifest, it prints what
  `validate pipeline` prints, and with `--json` the same one document. With one manifest and no
  pipeline, the same for `validate source`.
- Otherwise it prints one line for each. A pipeline with notes says which command shows them. The
  diagnostics go to standard error.
- With `--json`, standard output is then one list, with one object for each:

```json
[
  {"kind": "pipeline", "name": "orders", "path": "pipelines/orders/pipeline.yaml", "valid": true, "report": {}},
  {"kind": "manifest", "name": "customers", "path": "manifests/customers/manifest.yaml", "valid": false, "diagnostics": []}
]
```

`report` is the document the command with the word prints. `diagnostics` is there for one that does not
load, and `failed_stage` names a stage its tool refused.

## Commands of the other surfaces

| Command | Feature | Override variable |
|---|---|---|
| (none: a `transform` stage runs it) | `transform` | `CLYOTE_TRANSFORM_BIN` |
| `clyote enrich <args>` | `enrich` | `CLYOTE_ENRICH_BIN` |
| `clyote ops <args>` | `ops` | `CLYOTE_OPS_BIN` |
| `clyote mcp <args>` | `mcp` | `CLYOTE_MCP_BIN` |

The word after `clyote` selects the surface; the process then is that command, with its own help, exit
codes and telemetry service name. The default build holds all four ([build features](../operations/build-features.md#one-binary-and-its-command-surfaces)).
An option written before the word (`clyote --json ops ...`) is read by `clyote`, not passed on, and exits 64.

`clyote` alone prints the three commands to start with and exits 64. `clyote --help` lists the commands under Describe, Check, Run, Share, Data, Tools and Help. `clyote help --json`
lists every command the executable runs, a surface's commands under its word (`enrich evaluate`), and marks
with `experimental` a command that may change or go away. The `enrich` commands, `publish config`, `list config-versions`, `query` (`query pipeline`, `query source`), `mcp install` and `mcp remove` are experimental.
A surface's command names in `refused_global_arguments` the global options of `clyote` that it does not take.
`clyote help ops clean` prints what `clyote ops clean --help` prints, and so for every command of a surface.

`clyote help pipeline`, `help source`, `help stage` and `help destination` list every command that
works on that kind, one line each, ready to copy. With `--json` they give the command tree with those
commands alone. A command starts with what to do, so `pipeline run orders` typed after `clyote` exits
64 and says to write `clyote run pipeline orders`.

A surface is looked for in this order:

1. The executable the override variable names (an absolute path to an executable file, and the only candidate when set).
2. This executable, when it holds the surface.
3. The file of that name in the directory of the running executable, in a build that leaves the surface out.

`PATH` is never searched. When the surface is not the running executable's own, `clyote` checks that the file reports the expected
product and the same version, and replaces itself with it, giving it the arguments after the word, the same standard streams and the
same environment (on Windows it starts the file, waits and returns its exit code; not exercised by the test suite). Failures exit 2
before the file runs: `CLY-COMPANION-NOT-FOUND` (nothing found; the message names the places searched and the variable to set),
`CLY-COMPANION-INCOMPATIBLE` (it reports another product or release) and `CLY-COMPANION-START-FAILED` (it was verified and the system
refused to start it).

Commands that run another surface as a child process (`serve` for transform, `create stage` for the check of a new enrich stage,
and every tool of the MCP server) resolve it in the same order, so in the default build they run the same file and need no link.

## clyote explain

`clyote explain <code>` prints what a diagnostic code means and what to do about it: the code, its
meaning, and `Action:` with the next step. It works offline and takes every code that
[diagnostics](diagnostics.md) lists, whichever command printed it. With `--json` it prints one object
with `code`, `meaning` and `action`. A code that is not registered exits 2 with `Unknown diagnostic code`.

A text error on standard error names the command. Under each code it shows `Action:` with the same next
step, and its last line is ``Run `clyote explain <code>` for what this code means.`` (with a placeholder
when the error holds more than one code). A code that is not registered gets neither line. The JSON forms
do not carry these lines: a JSON error keeps its fields, and its `hint` is the same next step. At a
terminal, where a failure already says `What to do`, the line about `explain` is left out.

`clyote show` prints what a file holds, offline: `show source <path>` a manifest that `validate`
accepts, `show pipeline <path>` a Pipeline, `show destination <path>` a destination manifest and
`show run <path>` a run record. `show source` takes the manifest of a source type too. Each document is
recognised by its whole shape. Any other file, such as `.env` or a key file, is refused with
`CLY-INSPECT-DOCUMENT-UNKNOWN`, and nothing of it is printed. For a
Pipeline it prints the number of selected streams, the config as the source manifest's
`config_normalization` leaves it (the normalized form that the checks and the run read, with every
value that the manifest's `config_schema` marks secret shown as `[redacted]`) and the names of the
secrets of its source and of its destination; with `--json` these are the `config` and `secrets` fields. A secret
reference itself is never printed.

With an OpenTelemetry endpoint set, every command above except `help`, `completions`, `explain` and the four of the other surfaces (each of those reports for itself) is one span
`clyote.<command path>` (`clyote.check`, `clyote.show.state`), one `clyote.commands` count with its `operation`,
`outcome` and, for a failure, `code`, and one `clyote_command_finished` event; `run`, `serve` and the download of a published manifest
keep their own, and `export` reports as `clyote ops`. `check` and `list streams` also export the `clyote.http.*` request metrics of the requests they send to a source. A sample written `run ... --sample` sends no telemetry; the former `sample` command still sends the `clyote.sample` span. See [observability](../operations/observability.md#clyote-commands). Without an endpoint nothing starts.

## Where create writes

`create pipeline` and `create source` write a project:

1. The one `--dir` names.
2. Without `--dir`, the project one is in: the current directory when it holds `pipelines/`, or a Clyote
   manifest under `manifests/` (an empty `manifests/` does not make a project); else the nearest directory above it that holds a Pipeline or a manifest. The search
   stops before the home directory. `run`, `query`, `status` and every other command find the project by
   the same rule, and a command that writes into a directory above says which.
3. Without `--dir` and outside a project, your own folder: `config/` of `~/.clyote`, or of `CLYOTE_CONFIG_DIR`.
   `run`, `status` and every other command that takes a name look there from any directory, so
   `clyote run pipeline orders` then works where you are. The data goes to `~/.clyote/data`, and a key the command asks
   for goes to `~/.clyote/.env`. No `README.md`, `.gitattributes` or `.gitignore` is written there. The command
   says so first: `Created in ~/.clyote (no project here). For a project in this folder, add --dir .`

`--dir ~/.clyote` (or the folder `CLYOTE_CONFIG_DIR` names) is that place too, whatever folder you are in:
the files are in its `config/`.

To start a project in an empty directory, give `--dir .`. `list`, `show`, `remove`, `detect pagination` and
`detect schema` choose the folder by the same rule. `create stage` writes beside the Pipeline it changes.
With a [config location](#config-location), `create` is refused as before.

## clyote create pipeline

A Pipeline connects a source to a destination. At a terminal, this is the whole path:

```sh
clyote create pipeline orders
```

It asks for what the flags do not give: the source (a manifest the project or the binary has, an OpenAPI
document, or the URL of one list of an API), the values its manifest requires, and the destination.
For a stream of an API that can be read either way it asks whether each run reads everything again, the
default, or only what is new (`--sync-mode incremental` without a prompt).
For a document or a URL it writes the manifest first: it reads one page, finds where the records are,
looks for the pagination and the schema of up to three streams, says what it tried and found, and
shows the count and the field names of a sample (the values only if you ask, as they can hold personal
data). It writes the files only at the end, so a failure or an interrupt leaves none behind, and it says
which file is the source and which one connects it.

An API that takes a key is read with it in the same run. When the variable that holds the key is not set,
the command asks for the key as [any command does](#a-key-that-is-missing): it is not shown, and it is
written to `.env`, which Git ignores, only when you say so. A key saved this way stays in `.env` if a later
step fails. Enter goes on without it: the manifest is written and the API is not read. On Windows nothing
is asked: set the variable first. Without a terminal, with `--yes` or with `--plan`, nothing is asked and
the API is not read.

At a terminal a question shows the values a setting allows and, in brackets, the one the destination
suggests, which Enter takes. Without a terminal, or with `--yes`, a required value of the destination
that has a suggestion takes it, and the output says so. For `local` that is `format: parquet`. No
`path` is written: the Pipeline then keeps its store and its tables in the project
([where the files are](destinations/local.md#where-the-files-are)). The commands below that name `shop` read the manifest of an
example shop, at `manifests/shop/manifest.yaml` ([one to copy](../examples/shop-transform/manifests/shop/manifest.yaml),
whose address `https://api.example.com/v1/` is an example). With it in the project, this is a whole command:

```sh
clyote create pipeline orders --source shop --destination local
```

A database is read the same way. Name each table with `--stream SCHEMA.TABLE`; at a terminal the command
lists the tables of the database and asks which, and then whether to read whole tables, only new or
updated rows, or changes from the log. For new or updated rows it asks the column of each table and offers
the ones with a fitting type; `--cursor NAME=COLUMN` gives the same answer without a prompt:

```sh
clyote create pipeline shop --source mysql \
  --source-value host=db.example.com --source-value database=shop --source-value username=reader \
  --source-secret password=env:SHOP_DB_PASSWORD --stream shop.orders \
  --cursor shop.orders=updated_at --write-mode append_deduped --destination local --yes
```

`append_deduped` needs the primary key of the table, which is read from the database: the host must
answer and `SHOP_DB_PASSWORD` be set, or the command exits `2` and writes nothing. A DuckDB source also
ranks the rows of one key by the cursor column, so a Pipeline of it that keeps one row for each key
declares that column in `output.schema` beside the key.

With `replication_method=cdc` the Pipeline is `sync_mode: incremental` and `write_mode: append`, so each
change is a row:

```sh
clyote create pipeline shop --source mysql \
  --source-value host=db.example.com --source-value database=shop --source-value username=reader \
  --source-secret password=env:SHOP_DB_PASSWORD --stream shop.orders \
  --source-value replication_method=cdc --destination local --yes
```

Every question has a flag, so the same runs without a terminal. Over a manifest that exists it is
entirely offline:

```sh
clyote show source shop
clyote show destination local
clyote create pipeline orders --source shop \
  --destination local --destination-value path=/var/lib/clyote/orders \
  --destination-value format=parquet --dir ./pipelines-repo --yes
clyote create pipeline orders-gcs --source shop \
  --destination gcs --destination-value bucket=example-bucket \
  --destination-value format=parquet --dir ./pipelines-repo --yes
```

From the URL of one list, or from an OpenAPI document:

```sh
clyote create pipeline orders --source https://api.example.com/v1/orders --stream orders \
  --auth bearer --source-secret api_token=env:ORDERS_API_TOKEN \
  --destination local --destination-value path=/var/lib/clyote/orders \
  --destination-value format=parquet --yes
clyote create pipeline billing --source ./openapi.yaml --stream invoices --yes
```

| Flag | Contract |
|---|---|
| `NAME` | The Pipeline's `id` and folder name. It names the state, so it is chosen, never derived. |
| `--source <source>` | What to read: an OpenAPI 3 document or the URL of an API (the two rows below), or else an id `list sources` shows. A manifest the project already has under that id is used, and a source type is written from the one inside the program. Otherwise the [published manifest](#published-manifests) is taken: the Pipeline names it as `official:<id>@<version>`, its files are in `manifests/official/<id>/<version>/`, `product.lock` pins it, and one line says what was downloaded. With `--json`: `published_manifest` (`id`, `version`, `path`) for a download, and `source_manifest` (`manifest`, `version`, `origin`, `official` or `project`). `official:<id>` and `<id>@<version>` also take the published one. |
| `--source <OpenAPI document>` | An OpenAPI 3 document, a file or its URL. Its manifest is written under the Pipeline's name, and its streams are named after their paths. Where it names no `https` server, `--url` gives the base URL of the API; at a terminal the command asks for it. |
| `--source <URL>` | The URL of one list of an API, whose last path part names the stream unless `--stream NAME` does; or its base URL, with `--stream NAME=PATH`. Its manifest is written under the Pipeline's name. |
| `--url URL` | The base URL of the API of an OpenAPI document given to `--source`, for one that names no `https` server. The address of one list goes to `--source`. |
| `--auth`, `--auth-header`, `--auth-param`, `--header NAME=VALUE` | With a URL as `--source`: as for `create source`. |
| `--records-path FIELD[.FIELD]` | With a URL as `--source`: where the records are in a response, when it is not found. |
| `--destination <id>` | An id `list destinations` shows as available. Without it, where nothing is asked (no terminal, or `--yes`), it is `local`, and the output says so. `none` writes a Pipeline with no destination: it is read, checked and sampled, and cannot `run`. |
| `--source-value NAME=VALUE`, `--destination-value NAME=VALUE` | A non-secret value. `NAME` is the property name, dotted for a nested property. The text is read as the schema's `type` says, so numbers and booleans keep their type. Repeatable. |
| `--source-secret NAME=REFERENCE`, `--destination-secret NAME=REFERENCE` | A secret, given only as a reference: `env:NAME` or `projects/<p>/secrets/<s>/versions/<v>`. Repeatable. |
| `--source-secret-expires NAME=YYYY-MM-DD`, `--destination-secret-expires NAME=YYYY-MM-DD` | The day that secret expires: it is written as a block of `from` and `expires_on`, and commands warn from 14 days before, or from `secrets.expiry_notice_days` of `settings.yaml`. See [when a key expires](../operations/pipeline-keys.md#when-a-key-expires). Repeatable. |
| `--stream NAME[:MODE]` | Select a stream; repeat for several. Use `NAMESPACE/NAME` to tell apart streams of one name. Without it every static stream is selected. |
| `--sync-mode full_refresh\|incremental` | The sync mode of a selected stream that names none. Default `full_refresh`; `incremental` with `replication_method=cdc` and for a `files` source. |
| `--cursor NAME=COLUMN[:datetime\|:incrementing]` | Read the database table of the selected stream `NAME` incrementally by `COLUMN`: only new or updated rows. Writes `sync_mode: incremental`, `cursor_field` and, for a date or time column, `cursor_kind: datetime`. The kind is read from the table, as are the `primary_key` and the columns of `output.schema` that `append_deduped` needs; where the table cannot be read, as without a secret, write the kind after the column. Repeatable. See [database cursor columns](sources/README.md#cursor-columns-of-database-sources). |
| `--write-mode append\|overwrite\|append_deduped\|overwrite_deduped` | `output.write_mode`, checked against the destination manifest's `write_modes`. Default: an incremental stream with a primary key is `append_deduped`, one row for each key, where the destination has it (beside other streams it says so on its own item of `streams` for `local`, `gcs`, `s3` and `azure_blob`; a database or DuckDB takes one write mode, so there every selected stream must be one); `overwrite` when every stream is a full refresh and the destination has it; else `append`. With `--sync-mode incremental`, or `new` at the question, a stream that can only be read in full is not appended: it is written `overwrite` where each stream has its own write mode, and else is left out of the Pipeline, with the command that makes a Pipeline of those left out. The output says which, and warns when a stream with a key is appended. When that `append` comes with streams read in full, whose rows every run would add again, a warning names them and says what to change; with `--json` and over MCP it is in `warnings`. |
| `--record-as json\|fields\|flat` | [`destination.record_as`](record-as.md): the columns of the table. Default `fields`, which writes no key. It needs `--destination`. At a terminal it is asked after the destination question, or with `--interactive`, for a destination that offers more than one value. `json` writes no schema for a manifest source. |
| `--dir PATH` | The project directory ([where `create` writes](#where-create-writes) without it). No git command is run. |
| `--force` | Replace generated files that already exist. A path that holds a link is always refused. |
| `--interactive` | Ask for every value the flags did not give, optional ones too. Needs a terminal on stdin. Excludes `--yes`. |
| `--yes` | Never ask. A missing required value is an error. |
| `--plan` | Check everything, print the files that would be written and the Pipeline, and write nothing. |

Without a terminal, or with `--yes`, one of
them and the name are required. A manifest that already has the Pipeline's name is not written over
without `--force`: at a terminal the command asks to use it. When the sample cannot be read, the command
asks before it writes without one; without a terminal it exits 2 with `CLY-PIPELINE-SAMPLE-FAILED` and
writes nothing. A URL that holds a credential (user information, or a key, token or signature in its
query) is refused before any request and is not printed; a credential goes through `--auth`.

What the command checks, before any file is written:

- **Values come from the manifests.** `show source <id>` and `show destination <id>` list every
  value with its flag. A value the schema does not declare, one of the wrong type, one outside its bounds
  or one that breaks its `format` exits 2 with the diagnostic of that rule, and a value given twice exits 2
  with `CLY-VALUE-INVALID`.
- **Every missing required value is named.** Without a terminal, or with `--yes`, each one is reported as
  `CLY-VALUE-REQUIRED` with the flag that gives it. With `--json` each diagnostic carries a `value` object
  in the shape of the `values` of `show source --json`.
- **A required secret nobody gave is not missing.** The Pipeline gets `env:<MANIFEST>_<FIELD>` in capitals, such as
  `env:STRIPE_API_KEY`, and the last lines say which variables to set. `--json` and MCP list them as
  `references_to_fill`, each with `role`, `name` and `reference`. A reference given with a flag stays as given.
  With a URL or an OpenAPI document as `--source`, the API is not read while one of those variables has no value.
- **A secret is never raw on the command line.** `--source-value` or `--destination-value` naming a
  property the schema marks `secret: true` exits 2 with `CLY-INLINE-SECRET` and names the `--...-secret`
  flag to use. A `--...-secret` whose text is not a reference exits 2 with `CLY-SECRET-REFERENCE-INVALID`. Neither message repeats the
  text that was given, and the command reads no secret value.
- **Ids resolve.** An unknown source or destination id exits 2 with `CLY-MANIFEST-NOT-FOUND`. A local
  manifest under the id of a source type, with another `kind`, exits 2 with `CLY-MANIFEST-ID-AMBIGUOUS`.
  A published manifest that cannot be had exits 2 with the `CLY-SOURCE-PULL-*` diagnostic that says why,
  without a network `CLY-SOURCE-PULL-OFFLINE`. A source type or destination this build does not compile
  is refused with `CLY-TYPE-NOT-COMPILED`, which names the Cargo feature that provides it.
- **An experimental source is named.** When the source is a published version of an experimental
  manifest, or a later version of one than the binary knows, the command prints `Notice: source <id> is experimental:` and what is not proven of it,
  and `--json` adds `experimental_source` with `source_id`, `stability` and `notice`.
- **Streams resolve.** A `--stream` that names no stream, a sync mode the stream does not offer, or the
  same stream twice exits 2 with `CLY-PIPELINE-STREAM-INVALID`. A manifest that declares
  `dynamic_streams` is refused, because its streams are known only by reading the API.
- **The result loads.** The files are staged in a scratch directory and the Pipeline is loaded there
  with the same offline loader as `clyote validate`. Only then are the files installed.

The generated tree contains `product.lock`, `.gitattributes`, `.gitignore`, a short `README.md`
(`README.md` and `.gitattributes` only in a folder that did not exist or held nothing but `.git`; a
`.gitignore` that is there only gains lines), `schemas/*.schema.json`, `manifests/<source>/manifest.yaml` and
`pipelines/<id>/pipeline.yaml`. The Pipeline starts with an editor schema modeline,
`api_version: clyote/v1` and `kind: pipeline`, and holds a `source` block and a `destination` block:
each names its manifest by id and repeats only the values the flags gave, so a default of the schema is
not written. Schemas and the manifest are exact byte copies from the binary or from the project. The
Pipeline of an HTTP manifest declares no output schema: each stream is written with the schema its manifest declares (a
stream the manifest gives none is written as an open object, which its item of `streams` says). A destination that takes one schema for every stream (Kafka and Pub/Sub among them) is given `output.schema` when the chosen streams do not declare the same one: the columns of all of them, a column required only where every stream requires it, and a column a stream does not have left null. It stays as written when the manifest changes. Two types besides `null` under one column name, other than `integer` with `number`, are refused with `CLY-DESTINATION-SCHEMA-INCOMPATIBLE`; choose the streams with `--stream`. The streams of a built-in source kind are the ones named with `--stream`, chosen at a terminal from the tables of the database, or those its manifest declares (`files` and `sheets`, whose shipped streams are an example to replace), and the Pipeline says once, in `output.schema`, that they are open objects.

`product.lock` is JSON. It records the binary version, API version, schema digest and a map from each
vendored manifest path (for a published one, `official:<id>@<version>`) to its SHA-256, under `manifests`; for a published one, `files` keeps the SHA-256 of each file of the version too. The schema digest hashes the sorted schema file names, each
followed by a NUL byte and that file's bytes. The same flags with the same binary produce the same file
bytes, for a manifest that exists.

An existing Pipeline requires `--force`, even when its files would be identical; without it the
command exits 2 with `CLY-PIPELINE-WRITE-REFUSED` and changes nothing. A new Pipeline reuses
identical shared files and adds its manifest pin to the lock without changing other Pipelines.

With `--json`, a successful run prints one object: `schema_version`, `pipeline` (the path of the
Pipeline, relative to the project), `files` (the files this run wrote or changed) and
`equivalent_command` (see below, `null` when nothing was asked), and `warnings` when there are any. A refusal prints its diagnostics as one
JSON array on standard error.

### Questions on a terminal

With a terminal on stdin and without `--yes`, the command asks for each required value no flag gave.
With `--interactive` it also asks for the optional values that have no default. A secret is asked as a
reference, never as the secret itself: the name of an environment variable alone, such as
`STRIPE_API_KEY`, is written as `env:STRIPE_API_KEY`. What the manifest says of a value is shown before
its question, a list is typed with commas, and a database file is offered under the name of the
Pipeline (`orders.duckdb`). At every question `?` explains it and `<` goes back to the one before. An
invalid answer is explained, with the name it looks like, and asked again, at most three times; then the
command exits 2. When the questions end early, the command with the answers so far is printed. Questions
go to standard error and the answers are read from standard
input. After a run that asked, the command prints the equivalent flags command, which ends in `--yes`, so
the run can be repeated without a terminal.

Without a terminal the command never asks. `--interactive` without a terminal exits 2 with
`CLY-PIPELINE-INTERACTIVE-REFUSED`.

Validate the result and commit the generated files:

```sh
clyote validate pipeline ./pipelines-repo/pipelines/orders/pipeline.yaml
```

## Published manifests

The manifests of APIs are not inside the program: they are published in
[clyote-sources](https://github.com/clyote/clyote-sources), in versions that never change, and the version
of a manifest moves independently of the version of Clyote. A Pipeline names one version of a published
manifest:

```yaml
source:
  manifest: official:github@0.1.0
```

The files of that version are in the project, at `manifests/official/github/0.1.0/`, and `product.lock`
keeps the SHA-256 of each of them. `manifest: my-api` is a manifest of the project,
`manifests/my-api/manifest.yaml`.

```sh
clyote create pipeline issues --source github \
  --source-value owner=rust-lang --source-value 'repositories=["log"]' --yes   # the newest version this binary supports
clyote create pipeline pokemon --source pokeapi@0.1.0 --yes                    # one version
```

- **Creating.** `create pipeline --source <id>` takes the manifest of the project when it has one under
  that id. Otherwise it takes the newest published version this binary supports and writes it in full,
  `official:<id>@<version>`. `official:<id>`, and `<id>@<version>`, take the published one in every case.
  When the project has a manifest under a published id, a terminal is asked which one is meant; without
  one the project's is used, and one line says so. In the YAML the version is always written:
  `official:<id>` alone is refused, and the message names the newest version.
- **Changing the version** is changing the line. The next `validate`, `run --sample`, `check`, `run` or
  `publish config` brings that version, checked by size and SHA-256, and says it in one line. The cursors
  of the Pipeline are kept. Nothing takes a newer version by itself. Two Pipelines of a project may use
  two versions.
- **Editing.** A published manifest is not edited: a changed file is refused by its SHA-256
  (`CLY-SOURCE-OFFICIAL-EDITED`). To change one, [copy it](#copying-a-published-manifest) into a
  manifest of your own.

- **Services.** `clyote serve pipeline` and a run whose config is read from a [config location](../operations/clyote-config-outside-image.md)
  never download, and with `CLYOTE_SOURCES_DOWNLOAD=off` no Pipeline causes a download: the manifest is
  published with the config (`CLY-SOURCE-OFFICIAL-MISSING` when it is not there). With the variable, a
  command that names a published source itself (`create pipeline --source`, `create source --from`,
  `show source`, `list sources`) still reads the registry.

`clyote list sources` lists what is published and what the project holds, and `clyote show source <id>`
reads one without writing anything, for a look first. When the project holds a version and no manifest
of its own under the id, `show source <id>` and `validate source <id>` read that version, the newest
when it holds several; `official:<id>@<version>` names one. `clyote create source` also writes a manifest of
your own from an API ([manifest helpers](#manifest-helpers)), also under the name of a published one.
`official` is not a name for a manifest.

- **Where it reads.** The index `index.json` and the files come from the `main` branch of the public
  repository `clyote/clyote-sources` over HTTPS (`raw.githubusercontent.com/clyote/clyote-sources/main`), not from
  the running binary's release: a manifest version is published on its own, with no Clyote release. That is safe because an
  entry of the index never changes once published and every file is checked against its SHA-256.
  `CLYOTE_SOURCES_URL` points these commands at a mirror of that repository instead: a base URL under
  which `index.json` and `<id>/<version>/<file>` are served. Plain `http://` is accepted only for
  a mirror on this machine (`localhost`, `127.0.0.1`, `[::1]`), for tests. Redirects and proxies are never
  followed, and an answer is read up to 1 MiB (the index) or 4 MiB (a file).
- **What it checks.** For each version the index lists `version`, `min_clyote` (the oldest Clyote that
  supports it), `date` and `files`: every file of the version as `path` and its own `sha256`
  (`manifest.yaml`, and for `gtfs-realtime` its `gtfs-realtime.pb` descriptor). The SHA-256 of each
  downloaded file must equal the index's. All files are downloaded and verified before any is written, so
  one that does not verify writes none. The manifest must then load in this binary, the step every
  pipeline takes first: a version this Clyote cannot read is refused with `CLY-SOURCE-PULL-MANIFEST-INVALID`,
  which names the code and the location of the first finding, and the manifest already in the project is left
  as it was. The files are written and synced in a folder beside their place, which is then renamed to
  it: a version is in the project whole or not at all. A folder that is there with a file missing gets
  that file alone, by rename.
- **What is trusted.** The first time a version is taken, the repository `clyote/clyote-sources` on
  GitHub (or your mirror), read over HTTPS: the index is not signed, so whoever can change that
  repository decides what a version not yet taken holds. After that, `product.lock`: it keeps the
  digest of every file, and neither the index nor the project's own copy is believed against it.
  Commit it. A project with no `product.lock` gets one with its first published source. One that is
  there and cannot be read as a lock file stops what reads it (`CLY-SOURCE-LOCK-INVALID`), and nothing is
  written: restore it from version control. A version the project holds with no line in the lock gets
  one from the next `validate`, which says so; with `CLYOTE_SOURCES_DOWNLOAD=off` it only names it.
- **What is kept beside it.** `registry.json`, in the folder of the version, holds what the index said of
  that id: the digests of the files, and whether the source is experimental. Commit the whole folder and
  `product.lock`. A digest of a version never changes: an index that gives another one for a version
  `product.lock` keeps is refused.
- **Projects of 0.1.0 and 0.1.1** name a plain id and hold `manifests/<id>/manifest.yaml`. They run as
  before, and nothing is moved. A Clyote older than this form refuses a Pipeline that names
  `official:`.
- **Without a network** a command that needs a manifest the project lacks exits 2 and says which file is
  missing and that one run with a network brings it, or set `CLYOTE_SOURCES_URL` to a mirror
  (`CLY-SOURCE-PULL-OFFLINE`).
- **Which version.** `<id>` alone, at creation, takes the newest version whose `min_clyote` this binary
  meets. `<id>@<version>` takes that version, and refuses one this binary does not support
  (`CLY-SOURCE-PULL-VERSION-UNSUPPORTED`, which names the Clyote it needs).
- **A plan.** `create pipeline --plan` downloads and checks the same files, says what it would write and
  writes nothing.

### Copying a published manifest

Using a published source needs no copy. Copy one when you want to change it:

```sh
clyote create source --from github                            # manifests/github/
clyote create source my-github --from official:github@0.1.0   # manifests/my-github/, id my-github
```

`--from` takes what `--source` takes: a plain id means `manifests/<id>/` of the project when it
holds one, else the published manifest; `<id>@<version>` and `official:<id>` mean the published one.
A copy of a manifest of the project needs a name of its own.

The copy is yours: it gets no new versions. A Pipeline reads it with `manifest: <name>`; the Pipelines
that name `official:<id>@<version>` do not change. Without a version it takes the version the registry
lists as the newest this binary supports. A version the project holds is copied from the project,
with no network. The `registry.json` written beside the copy says where it came from (`copied_from`)
and its licence, and keeps an experimental source experimental. A file that is there is not written
over (`CLY-SOURCE-PULL-REPLACE-REQUIRED`): choose another name, or pass `--force`. `--plan` says what
would be written and writes nothing. `--from-registry` of 0.1.0 and 0.1.1,
`create source <id> --from-registry`, is the same as `--from official:<id>`.

## clyote list updates

`clyote list updates` only looks. It changes no file of the project and never replaces the program: it says what is newer and what to run or write.

```sh
clyote list updates
```

```text
Clyote 0.1.4 is out (this is 0.1.3).
Update: brew upgrade clyote

Published sources of the project (.):
  crm: official:hubspot@0.3.0, the newest
  pay: official:stripe@0.1.0, newer: 0.2.0
    write `manifest: official:stripe@0.2.0` in pipelines/pay/pipeline.yaml

`clyote list updates` only looks: nothing was changed.
```

- **The program.** The version you run and the newest release. The command to update is the one of the way the program was installed, told from where its file is: `install.sh`, Homebrew, `cargo` or the container image. When that cannot be told, it names the [table of the upgrading page](../operations/upgrading.md#upgrade).
- **The published sources.** Each Pipeline that names `official:<id>@<version>`, with the newest version this program supports and the line to write. A newer version that needs a newer program says so. A project of 0.1.0 or 0.1.1 whose `manifests/<id>/` is an unchanged published manifest is listed too, with the line that follows the published source. A manifest you wrote, changed or copied is yours and is not listed.

The project is `--dir`, else the [config location](#config-location), else the project you are in, else the configuration folder.

The exit code is 0, also when something newer exists. It is 1 when the newest release, or the published sources a Pipeline needs, could not be read; the rest is still printed. `--json` prints one document with `program`, `project`, `sources`, `unreadable`, `unavailable` and `changed`, which is always false. The MCP tool `list_updates` returns the same.

**What is sent.** Two `GET` requests of public files: the newest release from `https://api.github.com/repos/clyote/clyote/releases/latest`, and `index.json` of [clyote/clyote-sources](https://github.com/clyote/clyote-sources), or of the mirror `CLYOTE_SOURCES_URL` names. The only thing they say about you is what any request says, such as your network address. They carry no identifier and no name of anything in your project, and their `User-Agent` is `clyote/<version>`. No proxy is used and no redirect is followed.

The same look also tells you once a day, after another command, when something newer exists ([the daily line](../operations/upgrading.md#the-daily-line), with how to turn it off).

## Manifest helpers

- `clyote create source NAME --url https://<host>/ --stream NAME=PATH` writes a native manifest
  to `manifests/NAME/manifest.yaml` of the project (`--dir`; [without it](#where-create-writes), as `create pipeline`), and reads
  the API to complete it, as said below. `--stream` is repeatable. Without it, `--url` is the address of
  one list: `--url https://<host>/v1/orders` writes the stream `orders` over the base URL `https://<host>/v1`,
  and says so. A URL with no path is refused then. With neither `--url` nor `--from` the command
  writes nothing and says so; for the name of a published manifest it names `create pipeline --source NAME`. `--records-path NAME=FIELD.FIELD` (with one stream, `FIELD` alone) and `--primary-key NAME=FIELD[,FIELD]` (repeatable) set what each
  named stream holds. A stream path may end in a query (`orders=orders?status=open`);
  `--param KEY=VALUE` adds a query parameter to every stream and `--header NAME=VALUE` a header to every
  request, each sent as written. A name that carries a credential is refused: use `--auth`.
  `detect pagination` moves a parameter its pagination sends (a page size, a first cursor) into
  `pagination`. `--auth` is `none` (the default), `bearer`, `api_key` or `basic`; `api_key` takes
  `--auth-header HEADER` or `--auth-param PARAMETER`. Every credential becomes a `config_schema` entry
  with `secret: true`, which `clyote create pipeline` takes as a reference: no flag takes a credential
  value. `--documentation <reference>` (an `https://` URL without user information, query or fragment,
  or a relative path, repeatable; a signed link carries its credential in the query, so it is refused)
  is recorded in the manifest's `description` as a `Documentation:` line and never opened or fetched.
  Before the API is read, the manifest has no pagination and a schema of `{type: object}`, and with
  `--offline` it stays so. The base URL must be `https://`, without user information, query or
  fragment. `--out FILE` writes another file instead; `--plan` reads the API too, prints the YAML
  and writes nothing. An
  existing file is replaced only with `--force` (otherwise `CLY-MANIFEST-CREATE-FILE-EXISTS`, also when
  another process creates the file while the manifest is being written: the file appears complete or not
  at all). The name of a source type this binary ships is refused with `CLY-MANIFEST-ID-AMBIGUOUS`, also
  with `--force`. `--json` prints a JSON report on standard output; a refusal is a JSON array of
  diagnostics on standard error, each with `code`, `document`, `path` (a JSON Pointer into the manifest)
  and `message`, and the command exits 2 without writing. The codes
  are `CLY-MANIFEST-CREATE-ID-INVALID`, `-BASE-URL-INVALID`, `-STREAM-INVALID`, `-REQUEST-INVALID`,
  `-AUTH-INVALID` and `-DOCUMENTATION-INVALID`. To start a connector from documentation, see
  [Create a manifest from documentation](../operations/create-a-manifest.md).
- `clyote create source [NAME] --from SOURCE` starts from a manifest of the project or a
  [published manifest](#copying-a-published-manifest) instead, and reads no API.
- `clyote create source NAME --from FILE|URL` derives a draft manifest from the GET
  operations of an OpenAPI 3 document, a file or an `https://` address. What the draft could not carry
  over goes to stderr, one `openapi gap:` line each. A relative `servers[0].url` of a document read from
  an address is resolved against that address. It is written where the other form writes, under the
  same `--dir`, `--out`, `--plan` and `--force`, and ends by naming the next command. An address that
  holds a credential is not requested: download the document and give the file. A stream is named after
  the last part of its path (`orders` for `/v1/orders`), and by its `operationId` where two paths end
  alike or `--stream` asks for that name. The other flags say
  what the document gets wrong or leaves out, under the rules they have with `--url`: `--url` is the
  base URL and replaces `servers`; `--auth` with `--auth-header` or `--auth-param` replaces the
  authentication the document declares; `--header`, `--param` and `--documentation` are added.
  `--stream NAME` writes only that stream of the document. `--records-path` and `--primary-key` are for
  one stream, the only one written or the one `--stream` selects. A records path wins over the
  document, and the stream's schema follows it: the fields found at that place, or the document's
  record fields with none required, or else any object. It also reads an operation whose response
  shows no single list of records.
- **What `create source` reads.** From a URL or a document, it reads the API before it writes: one
  page of each stream to find the records, then what `detect pagination` and `detect schema` do. One
  command gives the manifest the three give in a row. It adds only what the flags and the document
  leave out, reads at most three streams, and names the commands for the rest. The requests go to
  the hosts the manifest declares, under the network rules of those two commands: public HTTPS only.
  - A manifest with a secret is read only when the call gives its reference,
    `--source-secret NAME=REFERENCE`, and `--source-value NAME=VALUE` for the other values it
    requires. Nothing is asked for.
  - Without them, when a read fails, and when several lists could hold the records, the file is still
    written, as a draft. Standard error says what was not found and why, the last line says what
    finishes it, and the exit code is 0.
  - The file is written once. A target that exists without `--force` is refused before any request,
    and an interrupted read leaves no file in the project.
  - `--quiet` leaves out the steps, not what failed or the last line. The `--json` report has
    `looked_at`: for each stream read, `stream`, `records_path`, `pagination` (its type), `schema`
    (its number of properties) and `problems`. What was not found is `null`, and the list is empty
    when nothing was read.
  - A response that is an HTML page, not JSON, is a web page to read whole: the stream is written
    with [`decoder: text`](clyote-manifest.md#the-text-decoder) and the column `text`, and standard
    error says so. `looked_at` then has `"decoder": "text"` for the stream. `create pipeline NAME
    --source ADDRESS` of one stream and `detect schema source NAME` write the same. With
    `--offline`, and over the MCP server, whose `create_source` sends nothing, `detect schema source
    NAME` is what finds it.
  - `--offline` contacts no API and writes only what the flags or the document say. It is not taken
    with the address of a document, which would have to be fetched.
- `clyote detect schema source NAME` reads a bounded sample from the API of a manifest, infers each stream's
  JSON Schema and writes it to the manifest. `NAME` is its id under `manifests/`, or its file; `--plan`
  prints the manifest and writes nothing, and `--out` writes another file. A stream is keyed by namespace
  and name: `--stream` takes `NAME` or `NAMESPACE/NAME` (here and in every command that names a stream, `NAME` alone is enough when one stream has it), and streams of one name in different namespaces
  each get the schema of their own records. Each stream is sampled on its own: `--pages` bounds its
  pages, and `--max-records` is shared among the streams. A sample that reaches a bound uses what it
  read and says that the source may have more. A stream that already declares a schema (a file, a
  `$ref` or named properties) is left as it is and not read; a schema without properties gets them
  and keeps the rest of what it says. A column that is null in every row of the sample is written as
  string or null, and is named in the output and in a comment of the manifest: change it where the
  API documents another type. A `format` is written on a column when every sampled value has it, and
  never inside an object or an array. In a later run, a value that an optional column cannot hold is
  [written as null and counted](../operations/run-status-and-logs.md#schema-validation-of-a-run); a
  value inside an object or an array that is not of the declared type fails the run.
- `clyote detect pagination source NAME` uses bounded HTTP GET probes to find the pagination of
  `--stream <name>`, or of every stream, and writes it to the manifest, with the same `--plan` and
  `--out`. It reads the `Link` header and the objects of the response outside the records: the next
  page's address or token, and the parameters the answer repeats (`skip`/`limit`, `start`/`count`,
  `page`/`per_page` and the like). A paginator that needs a parameter is written when the second page
  it asks for holds other records. Records are told apart by the stream's `primary_key`, else by an
  `id`, `_id`, `uuid` or `guid` field, else by the fields that do not change between two requests;
  when that proves nothing, or no request is left, no paginator is written and the command says why.
  `page_size` is written only when the request sends it or the
  response repeats it: without it the read ends at the first empty page. When the response says there is more and no paginator is
  confirmed, it says what it saw and what to write by hand. A stream that already declares
  `pagination` is left as it is and not probed. A query
  parameter that the pagination sends moves into it (`page: "0"` becomes `start_page: 0`); when the
  pagination cannot express its value, such as `offset: "100"`, the stream is left as it was. When no
  stream changes, the file is not written. When streams of several namespaces share the name,
  `--stream` must be `NAMESPACE/NAME`; a bare name exits 2 with `CLY-MANIFEST-STREAM-AMBIGUOUS` before
  any request.

For a stream without `records_path`, both commands look for the list of records in the first
response, such as `{"total": 2, "products": [...]}`, write `records_path` and say so. When several
lists could be the records, they name them and write none.

Both commands complete a manifest and replace nothing: `--stream` on a stream that already declares
what the command writes exits 2 with `CLY-MANIFEST-STREAM-DECLARED`, and `--force` replaces it. The
added lines go into the file where they belong, so its comments and layout stay. With `--plan` and nothing
to add, no manifest is printed, unless `--print-unchanged` asks for it. A file that cannot
be edited that way, such as one in flow style, is written whole when it has no comment; with comments
the command exits 2 with `CLY-MANIFEST-EDIT-REFUSED`, and `--out FILE` writes a rewritten copy.

Both commands need no Pipeline. What the manifest's `config_schema` requires comes from
`--source-value NAME=VALUE` and `--source-secret NAME=REFERENCE`. Without those flags, when one
Pipeline of the project (`--dir`) reads that manifest file, its values, secrets and network settings
are used, and the command says so. Another file with the same `id` gets none of them. On these two commands `--pipeline` takes a Pipeline, by name or file, not the manifest, and then the manifest
is the one it reads; `detect schema` then samples the streams it selects.

`clyote create stage [STAGE] --pipeline <name|file> --kind transform|enrich` adds one stage to a Pipeline
file, inserting its lines without changing the rest; `--stream` names a stream the stage reads, and
`--plan` shows the lines and writes nothing. A transform stage takes `--stream` several times, as
`STREAM`, `STAGE:TABLE` for a table another stage of this file writes, or `PIPELINE:STREAM` for
another Pipeline of the project, with `=AS` to name the relation, and reads every selected stream
without it. Its default table takes the stage's name, with `_` for `-` (`<stage>_<stream>` for each stream when it reads several), and gets `_2`, `_3` when the file already writes that name; `--transform-table TABLE=RELATION` gives another. An enrich stage reads one stream, or one `STAGE:TABLE`, and names its table the same way.
A transform stage gets `output.write_mode: overwrite`, and the command says that its tables are
replaced in each run, when [that is accepted](../operations/transform.md#replacing-the-tables-of-a-stage).
`--transform-sql TABLE=SELECT...`, once for each output table, writes that SQL to `sql/<table>.sql` in place of the
starter, which copies the columns; a table it names needs no `--transform-table` when the stage has one input, and
the key of a table that gets one is a column of its result (`--transform-key TABLE=COLUMN`).
A stage of a Pipeline that extracts needs a `local` or `gcs` destination: for another one the command
says so before it reads any option of the stage.

## Samples

A sample is a few pages of each stream, taken through the whole Pipeline into a folder of this machine. You ask
it as you ask loaded data.

A Pipeline that has no destination yet is sampled too.

**A sample is not all the data.** A count or a sum over it is of the sample only. **It holds raw rows** in the
folder named below, so read [personal data](../operations/personal-data.md#samples) before you sample such data.

```sh
clyote run pipeline orders --sample
clyote query pipeline orders --sample "SELECT * FROM raw.orders LIMIT 10"
clyote export pipeline orders --sample --jsonl
clyote remove sample pipeline orders
```

`--no-keep`, `--limit`, `--pages`, `--all-records`, `--state`, `--record`, `--replay` and `--input`
go with `--sample`: without it they are refused. With `--json`, `--limit N` adds the first `N` rows, of all
streams together, as `shown_records`. `--stream` names the streams of a source; of a Pipeline, one
stream is written `PIPELINE.STREAM`. `run pipeline --sample` runs the Pipeline as it is written,
with its transform stages and `protect`, except:

- **The destination is not opened.** A table is asked by the name of its stream (`orders`), also where the
  database destination would name it `clyote_orders`.
- **Cursors, state and history are not read or written.** An incremental stream is read from its start. Change
  capture reads the table as it is: no slot is created or moved.
- **It reads `--pages N` pages of each stream, default 1.** A page is what one request or one read gives: often
  100 rows of an API; 512 rows of a database, of files, of another Pipeline's view or of a spreadsheet. Of files
  and views it reads at most 64 stored files for each page, so a place of many small ones is not read whole. The rows
  of a parent stream that give a child its partitions are read apart, as many pages again, and a child of a parent
  that was not read to its end is not complete.
- A streaming or webhook source gives one bounded batch, and no port is opened.
- `notify` sends nothing, and no telemetry is sent. Each log event has `sample: true`, so an alert on the runs of
  the Pipeline can leave it out. A refresh token that changes at each use is written back, as in any run.
- [`quality`](quality-checks.md) checks are evaluated and reported, and never stop a sample.
- `enrich` stages run only with `--with-enrich`, which spends real money. The rows paid for in a sample are paid
  for again by the run.
- Some stages are left out, and the output names them: an `enrich` stage without `--with-enrich` or in batch
  mode, a stage that reads another Pipeline, and each stage that reads one of these.

A Pipeline over a `view` or `files` source that has a stage cannot be sampled (`CLY-SAMPLE-IN-PLACE`): the stage
reads its whole source itself. `clyote run pipeline PIPELINE.STAGE --sample` shows what the stage gives.

`--sample` takes no `--plan`, `--idempotency-key`, `--backfill` or `--max-runs` above 1. With a stage, as
`PIPELINE.STAGE`, it shows what the stage gives and keeps nothing. A stage that fails makes the sample fail, and a
sample made before stays.

### Reading a sample

`query pipeline --sample` and `export pipeline --sample` answer from the sample only, never from what a run committed. A person
reads one line with the rows, on standard error for `export`:

```
Sample, not all the data: 100 rows of orders, 12 of customers, read 2026-12-27 14:03 (1 page of each).
```

A program reads the key `sample` in the JSON of `run`, `query` and `export`:

```json
"sample": {"rows": 112, "read_at": "2026-12-27T14:03:11Z", "pages": 1, "complete": false,
  "streams": [{"name": "orders", "rows": 100, "complete": false}, {"name": "customers", "rows": 12, "complete": true}],
  "left_out": [], "pipeline_changed": false}
```

`rows` are the rows read from the source. `complete` is true only when the source had no more to give.
`pipeline_changed` says that the Pipeline file, a file of one of its stages or its source manifest was
edited since: take the sample again. With no sample, or one
that is too old, the command exits 2 with `CLY-SAMPLE-NOT-FOUND` and names the `run` command to type.

### Where a sample is kept

- A Pipeline of a project: `<project>/.clyote/samples/`.
- With no project folder, for a source with no Pipeline and for a Pipeline read from a bucket or PostgreSQL: `samples/` in
  `~/.clyote`, or in `CLYOTE_CONFIG_DIR`.

A sample is laid out as a destination is: its records in `_clyote/`, its rows in `data/raw/<source>/<table>/`, and the tables of its stages in `data/transformed/` and `data/enriched/`. The folders are for your account alone, and hold a `.gitignore` of `*`. There is one sample for each Pipeline
and for each source (two addresses that differ only in their query are two sources), and a new one replaces it. After 7 days it is not read any more, but **it stays on disk until a `run` deletes
it**: any `run` of the project, or, in your own folder, the next `run pipeline --sample` that keeps a sample there.
`query` and `export` delete nothing. [`sample` of `settings.yaml`](../operations/deployment-contract.md#shared-settings-settingsyaml)
changes the folder and the days. `clyote remove pipeline` deletes the sample of the Pipeline too.

`clyote remove sample pipeline NAME`, `remove sample source ID` or `remove sample --all` deletes samples now. It asks at a terminal and needs
`--yes` elsewhere; `--plan` writes nothing. `NAME` is looked up as `run pipeline` looks it up, in a config
location too. The sample of a first run that was killed goes as any other. `--all` covers your own folder
and the project of `--dir`, not other projects. A sample that a command is making or reading is not
deleted: the command says that it is in use, and you run it again when that one has ended.

### A source with no Pipeline

You can see and ask the rows of a source before there is a Pipeline:

```sh
clyote run source github --sample --source-value owner=rust-lang --source-value 'repositories=["log"]' --stream issues --limit 5
clyote query source github --sample "SELECT title FROM raw.issues LIMIT 10"
clyote run source github --source-value owner=rust-lang --source-value 'repositories=["log"]' --stream issues
```

- `ID` is what `create pipeline --source` takes: a manifest id, `official:id@x.y.z`, an OpenAPI document, or
  the URL of one list of an API. A plain id is the manifest of the project when it has one, else the published
  one.
- `--source-value NAME=VALUE` and `--source-secret NAME=env:VARIABLE` give what the source needs. A secret not
  given is taken from the variable the manifest suggests, in the environment or a
  [`.env`](#secrets-from-env), else [asked for](#a-key-that-is-missing). `--yes` never asks.
- `--stream NAME` names a stream to read, and is needed for a database. `run source` takes it several times.
- `run source ID --sample` shows the rows and keeps them on this machine; `--no-keep` keeps nothing.
  `query source ID --sample` and `export source ID --sample` read them without the
  source. No Pipeline or manifest is written; a downloaded manifest is kept in `cache/` of `~/.clyote`.
- `check source ID` reaches the source and says when the key works. It writes nothing.
- `query source` or `export source` without `--sample` exit 2 with `CLY-SOURCE-NEEDS-PIPELINE`, which prints
  the command that fits.
- The sample keeps what you gave: the values and the references of the secrets, never a secret. At a terminal,
  `create pipeline --source` offers them again. A URL that holds a password or a key is refused.

### clyote run source

`clyote run source ID` is `create pipeline ID --source ID --destination local` followed by `run pipeline ID`,
in one command.

- It says which pipeline it made, and where its file and the data are.
- A pipeline of that name that loads that source is run as it is, and is never written again. A pipeline of
  that name that reads something else is refused: make yours under another name with `create pipeline`.
- It reads every stream the source selects by default, all of it. A database needs `--stream`.
- A value the source asks for is asked at a terminal and refused elsewhere; `--yes` never asks.
- A source named like a word of the commands, or an address that gives no name, is refused with the
  `create pipeline` line to type.
- `--sample` takes a sample instead and makes no pipeline. `--all`, `--stage` and `--with-enrich` are for
  `run pipeline`.

## clyote run pipeline --sample --all-records

Read every record from the source of a Pipeline without writing to any destination, taking any lease,
or storing any state:

```sh
clyote run pipeline <file> --sample --all-records [--state <file>]
```

| Flag | Contract |
|---|---|
| `<file>` (argument) | Pipeline document (`kind: pipeline`), by name or path. |
| `--state <file>` | State JSON from an earlier `run pipeline --sample --all-records` of this Pipeline. |

The output is JSON Lines on stdout (`{"record":{"stream":...,"namespace":...,"data":...}}` followed by
`{"state":{"streams":...}}`); schema observations, warnings and diagnostics go to stderr. Outbound
requests use the same egress allow-list and hardened HTTP client as `clyote run pipeline`.

## What a person at a terminal reads

There are two views for a person. Both need standard error to be a terminal.

A command, with no level named, prints steps and no JSON events. One finished step is one line: a
mark, a short label, the value, and details.

`create`, `detect pagination`, `detect schema`, `validate`, `check`, `run --sample` and `run` report steps.
A run also prints the progress of each stream. A warning is one line. An error starts with
`✗ error:`, then says the cause with its file and key, what to do, and the code. Some
commands, such as `export`, `serve` and `explain`, print lines of their own. `serve` writes its events
as log lines. A failed run adds, dim, the step it stopped in and its outcome code. A stage that calls a
model says every few seconds how many rows are done and, when `rate.requests_per_minute` or
`rate.tokens_per_minute` holds it, which.

With `--log-level` or `CLYOTE_LOG_LEVEL` named, or with `--log-format human`, the events are log
lines, one for each event:

```
14:02:11 [INFO] run_lifecycle   outcome=succeeded pipeline_id=orders
```

The levels are `[ERROR]`, `[WARN]`, `[INFO]` and `[DEBUG]`. A log line holds what the JSON event
holds and nothing more, after the same redaction. Without `--verbose` it leaves out the `clyote_`
prefix of the event name and the trace IDs, and shows the first eight characters of each hash.

Anywhere else, such as a pipe, a scheduler, with `--json` or with `--log-format json`, standard error
carries the JSON lines, and the output its plain text.

At a terminal the answers are for reading too: `run --sample` shows the first 10 rows of each stream as a
table (`--limit N` chooses how many) and `export` without `--jsonl` or `--out` prints one; both leave
out the `_clyote_*` control columns, but for `_clyote_enrich_status`. Also, `status`, `list` and
`show pipeline` print tables and short lines, with times to the second.

- `--log-format auto|human|json` chooses. `auto` is the default. `human` without a terminal, or with
  `--json`, writes the short lines for people without colour.
- `log.format` and `log.level` of [`settings.yaml`](../operations/deployment-contract.md#shared-settings-settingsyaml)
  give the defaults to `run`, its stages included, and to `serve`.
- `--verbose` adds the hashes and memory estimates, which a program always gets, except the memory
  estimate of a run and the `Source schema observations` line: those need `--verbose` there too.
- Colour only repeats a word or a mark: violet for a finished step and `[INFO]`, red for an error,
  dim for details and `[DEBUG]`, bold for `Warning`. `NO_COLOR`, `TERM=dumb` and a pipe turn it off.
  Without a UTF-8 locale the mark `✓` is written `ok` and `✗` is left out.

## Secrets from `.env`

An `env:NAME` reference takes the variable `NAME` of the process. When the process has none, a command
takes `NAME` from the `.env` of the project: the folder that holds `pipelines/`, or the configuration
directory for a Pipeline kept there, such as `~/.clyote/.env`.

- One `NAME=value` a line. A value may be in `"` or `'`; a line or what follows a space and `#` is a comment.
  Nothing is expanded. A line of another shape is ignored, with a warning that gives its number.
- Only the names the Pipeline references are taken. Nothing enters the environment, and a variable that is
  set wins, even when it is empty. A value of only spaces or line breaks counts as missing.
- The file is read whatever the destination and wherever the run's state is kept. A source tried with no
  Pipeline (`--source`) takes the `.env` of the project you are in, else of the current folder and, outside a project, the one of
  the configuration directory for the names the first does not hold.
- When a value was taken from the file, one line on standard error names the variables and the file, never a
  value: `From .env: STRIPE_API_KEY (/srv/shop/.env)`. With `--json` or JSON logs it is the
  `clyote_dotenv_used` event. `--quiet` leaves it out. A `.env` that a scheduled job or a container finds in its
  folder shows in its log this way.
- `serve` never reads it. `CLYOTE_DOTENV` set to `off` keeps every command from reading it; `0`, `false`, `no`
  and `never` mean the same, in any letter case. `CLYOTE_DOTENV=always` is accepted and changes
  nothing. Any other word is warned about, and the file is not read.
- Only a regular file of text, at most 1 MiB, is read; a pipe, a directory or a file the command cannot
  open is warned about. A file that other users can read is warned about too.
- A command started by `clyote mcp` takes only the names the server was given with `--secret-env`, from `.env` as from the environment.

### A key that is missing

At a terminal, `run`, `run --sample`, `check` and the other commands that open a source ask for a variable that
has no value:

```text
stripe needs a key: STRIPE_API_KEY
Paste it here (it is not shown):
Save it in /srv/shop/.env for next time? [y/N]
```

- `y` adds the line to that `.env`, the project's, or `~/.clyote/.env` for a source read with no project.
  A new file has mode 600, no line that is there changes, and the project's `.gitignore` gets `.env`. A link
  is never written through. Any other answer keeps the key for this command alone. No key is printed, logged
  or put in an argument.
- Nothing is asked, and the command names the variable as before, where standard input or standard error is
  not a terminal, with `--yes`, `--json`, `--quiet`, a named log level or JSON logs, where the variable `CI`
  is set, under `clyote mcp` and `serve`, and on Windows.
- A variable that is set and empty is not asked for: it wins over every `.env`.

When a source answers 401 or 403, the message names the secrets the source used and their references,
never a value. For a manifest that sends no credential, it says that none is registered and how to add one.
On a 401, a secret whose `expires_on` has come is said to have probably expired.

## Run output

`clyote run pipeline` prints `Run <id>: <status>`, then `Idempotency key: <key>`: the one you gave, or outside a terminal the one Clyote made.
Outside a terminal it then prints `Stream <name>: <n> records` for each stream. Where the run read fewer records than the stream now holds, the line says both: `Stream <name>: <r> records read, <n> in the table` for a deduped table, `in the files written` for objects. At a terminal the same two numbers are said of rows. For a `gcs` destination, `Run record: <URI>` and one
`Committed output: <URI>` line per object follow; with `--json` the same URI is the `run_record` field. A `local` destination keeps its
objects under names of its own, so the line is `Stored in:` with the directory, and `clyote export pipeline` writes the rows out as files.

At a terminal the answer is shorter: the first block of the run ID, the rows of each stream, the time,
the destination and the next command. The key, the run record, the object paths and the schema
counters are printed with `--verbose`; records that did not match their stream's schema are always
said, and a run that did not succeed keeps its whole ID and its key.

A Pipeline with stages runs its `transform` stages after the extraction, and its `enrich` stages with
`--with-enrich`. `clyote run pipeline orders.extract`, `orders.transform` or `orders.enrich` runs one of the three alone. See
[`clyote run pipeline` runs the stages](../operations/transform.md#clyote-run-pipeline-runs-the-stages). The run record is the JSON
record of the run, written in the destination's control area at
`[<prefix>/]_clyote/control/runs/<pipeline>/<run>.json`.

A stream that sets [`conditional_get`](clyote-manifest.md#conditional-requests) and whose server
answered `304 Not Modified` is named in the result: `--json` adds `not_modified`, a list of stream
names, and the text output prints `Not modified at the source: <stream>` after the result. Only a
succeeded run reports it, and a run that read nothing else is idle (`idle: true`).

An `append_deduped` run into files that merged a table one committed file at a time, because the whole
table did not fit the run's limits, says so: `orders: 10,000,000 rows in 640 files were read; 3 files were
replaced, 637 were kept, 1 new file was written.` `--json` adds `merged_by_file`, one object for each such
table with `stream`, `rows_read`, `files_read`, `files_replaced`, `files_kept` and `files_written`. A replaced
file was written again without the rows the run changed, or together with other small files. The run also
writes the event `clyote_run_merged_by_file` (see
[observability](../operations/observability.md#a-table-merged-one-file-at-a-time)). An output of a
`transform` or `enrich` stage says the same; when `clyote run pipeline` runs the stage, `merged_by_file` is in the
stage's entry of `stages`.

A run that succeeded but wrote no record and advanced the cursor of none of its incremental streams
says so, and stays a success (exit code 0). `--json` adds `progress: false` and `progress_streams`, one
line for each incremental stream with `stream`, `progress: false`, `cursor_advanced: false`, `reason` and
a `hint`. The `reason` is `caught_up` (the source had nothing new: the ordinary idle run, which is not a
warning), `stepped_window` (the stream's `incremental.step` leaves a window to read, yet the run read
none to its end: shorten the `step` or raise `limits.deadline_seconds`) or `parent_window` (the stream reads a
parent with a stepped cursor whose window did not close: do the same for the parent). For the last two the
result also carries `warning` with the code `CLY-RUN-NO-PROGRESS`, its `hint` and the `streams`; the text
output prints the warning on stderr; the run writes the WARNING event `clyote_run_no_progress` for each
such stream, counts them in `clyote.run.no_progress` and marks its span `clyote.run.progress=false`
(see [observability](../operations/observability.md#a-run-that-moved-nothing)). A run with progress adds
nothing. A full-refresh stream that read no row is not a run without progress: when the run wrote no record
at all, `--json` lists such streams in `empty_streams` and the text output prints
`Empty at the source: <stream>`. A run that commits also stores the assessment in its run record as
`run_progress` (`progress`, `streams` and `empty_streams`, the same fields). `clyote show run <run
record>` shows it, `clyote show run <run-id>` adds the same `progress` fields to its result, and a stored
outcome returned for the same idempotency key reports it. The progress of a record without `run_progress` is
unknown: nothing is reported, never `progress: false`. A run that stores no record (an idle run, by
design: see [the idle run](../architecture/idle-run-note.md)) leaves nothing to read later, so the
result, the event and the counter of the run itself are the only places its signal appears. Only the
object-store destinations store it so far: a destination that keeps a record of its own (a table, a
topic or a sheet) does not, and `clyote run pipeline` still reports it for the run itself. A merge or compaction rewrite
of an `append_deduped` view reads no new row, so it is not progress either.

An incremental run says where each stream began to read: the text output adds it to the stream's count (`earthquakes: 89 rows read since 2026-12-19, 485 in the table`), and `--json` lists it under `read_since`. For a time it is the committed cursor less the `lookback` of the manifest, the earliest of them for a stream read by parts; for another cursor, the committed value. A stream read from its start, as on a first run, and a cursor that is a token or several values are not listed.

A run that has used `limits.soft_stop` of its deadline, requests, pages or records (0.8 unless the
Pipeline sets it, from 0.1 to 1; 1 turns it off) opens no new request window of an incremental stream that reads datetime windows. It keeps the
windows it read in full, ends that stream at the end of the last of them and succeeds with
`windows_remaining: true` (exit code 0), instead of failing at its deadline with nothing committed.
`--max-runs` on `clyote run pipeline` then runs again from there. A stream always reads at least one window, and
the window being read when the soft stop is passed is read to its end, except in a stream marked
`oldest_first`, which may end between two pages ([When a run commits](delivery-guarantees.md#when-a-run-commits)). A child stream of an incremental
parent stops between two partitions of a parent window, commits the ones it read and reads the rest on the
next run. A database stream read by its cursor ends between two values of the cursor, at
that share of the deadline or when it has used its records, pages or bytes, so `--max-runs` loads a
table larger than one run may read ([database cursor columns](sources/README.md#cursor-columns-of-database-sources)).
See [delivery guarantees](delivery-guarantees.md#exit-codes-and-windows_remaining).

Over an API, every run of a chain reads the `full_refresh` streams of the Pipeline again from the start, and
with `append` adds all of their rows once more ([Work left after a run](../operations/orchestrators.md#work-left-after-a-run)).

With `--max-runs` above 1 and `--json`, one object is printed for the whole chain: the result of the
last run, with `runs` (how many ran) and `run_ids` (the id of each, in order). Over a database, a stream
that one run read to its end is left out of the runs after it, so the last result counts and lists
only the streams that its run still read. (With a Databricks destination, each run of the chain reads every
stream.) The run record names such streams in `ended_streams`, so the
same command with the same `--idempotency-key` goes on with a chain that was interrupted. The runs it
made count, so a chain that used all of its `--max-runs` needs a larger number to go on with that key.
After an interruption, such as a process that was killed, keep the number, or give a higher one, with the
key until the command ends well: with a smaller one the command can end with exit code 0 at the runs
already made, and leave the interrupted run as it is. A run whose failure or cancellation is recorded is
not interrupted: a number that reaches it gives the stored result again (`reused: true`, exit code 3 or 4),
however high it is. Remove the cause and use a new key. A ClickHouse destination records only the runs that ended
well, so there the same key runs a failed run again.
Over a Databricks destination each run reads every stream. A chain that fails
prints the error object of the failing run with the same `run_ids`, so the runs before it are named.

`--idempotency-key <key>` names a run: a run started again with the same key returns the outcome of
the first instead of running twice. The key has 1 to 128 ASCII letters, digits, `.`, `_`, `:` or `-`.

`clyote validate pipeline` first says what it checked, as in
`Pipeline orders is valid. Source orders and destination local are valid too.`, then
`<n> stream(s) selected.`, `Source type: <type>` and, through a pipe
or with `--verbose`, the digests of the Pipeline, its source and its destination. When the destination type is
declared `experimental` in its manifest, it then prints one line that starts with `Notice:` and names
the destination page, and `--json` adds an `experimental_destination` block with the same sentence.
A source that is a published version of an experimental manifest, or a later version of one, has a
`Notice:` line of its own,
and `--json` adds an `experimental_source` block. A notice does not change the exit status: a
Pipeline that is valid stays valid.

For a Pipeline with a `schedule`, it prints the next three runs in the schedule's time zone, as
`Next runs: 2026-12-28 09:00 (America/Sao_Paulo), ...`, and `--json` adds a `schedule` block with
`expression`, `time_zone` and `next_runs` in UTC. Under them it says that these start only while
`clyote serve project serve.yaml` runs. A schedule that never fires has a `Warning:` line
in place of the next runs.

Text output and command arguments name a stream by its name, or by `namespace/name` when it has a
namespace. JSON output and the control records keep the stream key as it is stored.

### Parallel requests and writes

```yaml
extract:
  parallel: 4
```

`extract.parallel`, or `clyote run pipeline --parallel N` in its place, is a whole number from 1 to 32. The run makes up to that
many requests to the source at once, and uploads up to that many files at once. 1 does one at a time. Without either, a
run reads as the manifest's `concurrency` says and writes one file at a time.

- **It is a total.** The run reads that many streams at once, or that many time windows, partitions or file downloads of
  one stream, never one number times another. The pages of one list follow each other and are read in turn.
- **The limits of the source hold.** `api_budget`, rate policies and `Retry-After` are shared by all the requests, and the
  number never passes the maximum the manifest declares.
- **The result is the same.** Records, their order, the cursor and the one commit at the end do not depend on it.
- **What cannot go at once goes in turn, and is said** in one notice of `validate`, `run pipeline --plan` and `run`: a stream that
  reads a parent stream first, a schema resolved at run time, a login by session, a refresh token that rotates,
  a database source, a streaming source or webhook, a SQL destination and a deduplicated write.
- **Writes.** Files are uploaded at once to `gcs`, `s3` and `azure_blob`, as many as the buffer of the run holds. A `local`
  directory writes one file at a time, so expect no gain there.

The number of model calls that an enrich stage makes at once is its own `rate.max_concurrency`.

## Status and state, read-only

These commands read what a pipeline has committed, for every control store `clyote status pipeline` supports:
`local`, `gcs`, `s3`, `azure_blob`, `bigquery`, `duckdb`, `postgres`, `mysql`, `mssql`, `databricks`,
`snowflake` and `redshift`, and the `control` location of a `sheets`, `pubsub` or `kafka` destination. None of them takes the pipeline's lease, writes, or reads
the pipeline's data.

- `clyote list runs pipeline <file> [--limit <n>] [--json]` lists the newest runs of the
  pipeline, newest first; `--limit` sets how many (1 to 100, default 10). `clyote status pipeline <file>` gives
  the same answer for the last run alone, and `clyote show run <run-id> --pipeline <file>` shows one run.
  Each run of the list carries its `run_id`,
  `attempt_id`, `state` (`succeeded`, `failed` or `cancelled`), `started_at`, `finished_at`, `rows`
  (the records the run committed), `error_code` for a run that did not succeed, and `exit_code`
  (the exit code `clyote run pipeline` returned for that outcome: 0, 3 or 4). `more` is true when older runs
  exist, and `active_run` names a run that holds the lease now. `streams` lists each stream with `last_progress_run_id` and `last_progress_at`: the newest run
  whose commit wrote the stream (records, a cursor that moved, or its first view) and when it finished. A run that
  found nothing new commits nothing, so it never moves this time; a time that stays old while runs succeed is a
  stream that moves nothing. `last_progress_at` is null when that run's record is no longer readable, and both are
  null for a stream no run has committed. The text output prints one `Last progress:` line for each stream. A run that found nothing new
  stores no record and is not listed. A Pipeline with stages also lists the last run of each, in the order they run: `stages` in `--json` (`stage`, `tool` and `last_run`, null for a stage that has stored no run) and one line each in the text.
- `clyote show state pipeline <file> [--redact-cursors] [--json]` prints the committed state of
  each stream: the last committed run (`run_id`, `attempt_id`, write and source mode), the output
  schema and format digests (the schema version of what the stream wrote), and the cursor (kind,
  sync mode, the manifest version it was saved under, its definition digest prefix, and its value),
  and, after a change of the cursor made the stream continue or restart, the previous cursor the
  change replaced (kind, manifest version, definition, value). `--redact-cursors` removes the
  cursor values, the previous one included, which can be business data; the MCP tool
  `show_state` always does.

Both exit 0 on success, 2 when the pipeline has no commit pointer under its destination
(`pipeline_not_found`) or the control store cannot be read (`CLY-STATUS-UNAVAILABLE`), and 64 for
arguments the parser refuses.

## State

- `clyote reset state pipeline <pipeline.yaml>.<stream> --yes`
  clears the state of one stream. `<stream>` is the stream's name, or `namespace/name`. A stream that
  the Pipeline does not select and holds no state for is refused
  (`CLY-STATE-RESET-STREAM-UNKNOWN`), and nothing is written. `--plan` reads the state and refuses
  what the reset would refuse. With `--json` the answer is one object on standard output
  (`pipeline_id`, `stream`, `reset`, `starts_over`, and after a reset `pointer_generation`, `reset_id`
  and `cleared`), and a refusal is one object on standard error (`code`, `message`).
- `clyote reset state pipeline <pipeline.yaml> --start-over --yes` starts the whole Pipeline over, every
  stream and stage, when its [control records are in another place](destinations/README.md#do-not-move-the-records-of-a-pipeline-that-has-run)
  or [are gone](destinations/README.md#if-the-control-store-is-lost) (`CLY-CONTROL-MOVED`). It takes the Pipeline alone: a stream beside `--start-over` is refused
  with exit 64. At a terminal it asks for the Pipeline's name. It is refused when nothing moved or was lost,
  and a reset of one stream is refused when something moved. The answer then has `pipeline_id`,
  `reset`, `starts_over: true`, `recorded_place`, the place left behind or lost from, and `warning`; `stages`
  lists the stages that start over when the Pipeline's own records stay as they were.

## clyote repair pipeline

`clyote repair pipeline` extracts a missing period of one stream again and adds it to the place the stream already writes
to. The [repair reference](repair.md) describes the model, the arguments and the output. Each operation has one
form:

| Command | What it does |
| --- | --- |
| `clyote repair pipeline <file>.<name> --plan [--from] [--to] [--dedup] [--step] [--client-side-range] [--count] [--low-ratio] [--json]` | Resolves the defaults, prints the repair and its `run` arguments, and writes nothing. The only command that resolves a default. |
| `clyote repair pipeline <file>.<name> --from <instant> --to <instant> --step <duration> [--dedup <value>] [--client-side-range] [--max-runs <n>] [--yes] [--json]` | Reads the range one window at a time (for a stream with partitions, one partition after the other), commits each window with its progress, and leaves the live cursor alone. `--from`, `--to` and `--step` are required. Without `--dedup`, a stream with a primary key takes `skip_existing` and any other `replace`; an `append_deduped` stream takes no value. |
| `clyote list repairs pipeline <file> [--json]` | Lists the repairs of the pipeline with their progress. |
| `clyote repair pipeline <file> --abandon <id> [--plan] [--yes] [--json]` | Ends a repair and keeps the windows it committed. |

The limits of a repair are the ones of the Pipeline's `limits` block; `--memory-limit-bytes` is the only one with
an option. A refusal exits 2 and names a `CLY-REPAIR-*` code. A repair exits 3 when its run failed, 4 when it was
cancelled and 75 when another run of the pipeline is active.

A repair and `--abandon` ask before they write. Without a terminal they need `--yes`, and `--plan` says what
would happen and writes nothing.

`clyote repair pipeline` works for every incremental stream with a datetime cursor: a child, a stream with a partition router, a stream whose partitions share one cursor and an asynchronous job stream included (see [Streams with partitions](repair.md#streams-with-partitions)). `--client-side-range` is for an API that takes no window start or end: each partition is read to the present in one window and only the rows of the range are kept. Incrementing and sync-token cursors, full refresh, `files` blocks and sources that are not APIs are refused with `CLY-REPAIR-CURSOR-UNSUPPORTED` or `CLY-REPAIR-STREAM-UNSUPPORTED`.

`--dedup` takes `replace`, `skip_existing` or `when_changed` on a stream with `write_mode: append`, and defaults to `skip_existing` with a primary key and `replace` without. On a stream with `write_mode: append_deduped` it takes no value: the stream's own rule decides which rows win, `plan` reports `merge` and leaves `--dedup` out of `run_arguments`, and any value is refused with `CLY-REPAIR-DEDUP-NOT-APPLICABLE`. See [Replacing the period](repair.md#replacing-the-period).

## Record and replay a source's HTTP exchanges

`clyote run pipeline --sample` and `clyote check pipeline` take two flags that keep a source's HTTP exchanges as files, so a manifest can be tested again with no network and no credential. They are experimental.

- `--record <folder>` runs the command against the live source as usual and, when it succeeds, writes the folder: `index.json`, one `NNNN.request.json` and `NNNN.response.json` per exchange, and a copy of the pipeline document as `pipeline.yaml`. The folder must not exist. The last line of the command says that it holds the records the source returned. The index holds the SHA-256 digest of every file, and a replay refuses a file that does not match. `--record` writes files, so it is an effect of the command, and `clyote mcp` does not pass it.
- `--replay <folder>` runs the same command against the recording: nothing leaves the machine, and secrets are answered with a placeholder. The run fails with `CLY-RECORDING-UNMATCHED` when it sends a request the recording does not hold, and with `CLY-RECORDING-UNUSED` when it leaves an exchange unasked for. A request matches on method, URL and body; the order of the query parameters and a fragment decide nothing, and headers are not compared. Each exchange answers once. A sample that went past empty date windows while it was recorded is replayed past as many (`passed_windows` of `index.json`); a recording without that key ends at its first window. A token request recorded by 0.1.1 with one `scopes` field for each scope matches the `scope` field sent now.
- The two flags cannot be used together.
- `--record` is refused for a Pipeline with [`protect`](../operations/personal-data.md#protect-a-field-before-it-is-written) (`CLY-PROTECT-RECORDING`): a recording keeps what the source sent.

**A recording holds the records of the source as they came, personal data included.** Record against test data, or read the files before you commit them. The credentials are removed by construction, not by review. Only the `accept` and `content-type` request headers are kept, response headers that set cookies or carry credentials are dropped, and every value of every secret the run read, and every token the run obtained with one (a login, an OAuth grant, a signed assertion), is replaced by `redacted` in URLs and bodies, in its raw, percent-encoded, JSON-escaped and Base64 spellings. A secret or a token shorter than 8 bytes cannot be removed safely, and the recording is refused. So is a recording of a source whose answer echoes a credential, a run that sends more than 64 requests, a body over 256 KiB or a recording over 2 MiB. Nothing is written when a recording is refused. The codes are `CLY-RECORDING-REFUSED`, `CLY-RECORDING-INVALID`, `CLY-RECORDING-IO`, `CLY-RECORDING-UNMATCHED` and `CLY-RECORDING-UNUSED`; see the [diagnostic codes](diagnostics.md).

Limits. Only HTTP sources can be recorded: a source that reads over gRPC, a WebSocket or a client identity, or a database, a file or a Google API, is refused or out of scope. A request URL or body that depends on the clock (a date range that ends today, a timestamp) never matches a later replay. A credential in a URL that no secret reference covers cannot be detected: read the files before committing them. A recording written by hand is marked with a `note` in its index and is unverified until a live run has recorded it.

## Transform and Enrich commands

The verbs cover the `transform` and `enrich` stages of a Pipeline, and `pipeline.stage` narrows each to one stage:

| Command | What it does with stages |
|---|---|
| `clyote run pipeline` | Runs the `transform` stages after the extraction, and the `enrich` stages with `--with-enrich`. `run pipeline orders.extract`, `orders.transform` or `orders.enrich` runs one step alone, for [three separate jobs](../operations/transform.md#one-job-or-three). `run pipeline orders.<stage>` runs one stage over what is committed. |
| `clyote run pipeline --plan` | Says what would run and the most the `enrich` stages may cost. Nothing is written and no model is called. Without `--json`, for an `append_deduped` stream of the extraction into files, it also says that each run reads the whole table. |
| `clyote validate pipeline` | Checks the stages offline. |
| `clyote run pipeline <pipeline>.<stage> --sample` | Runs a `transform` stage and prints the result, writing nothing; `--input FILE` reads a local Parquet file. |
| `clyote show pipeline <pipeline>.<stage>` | Shows the stage, the columns it writes and, for an `enrich` stage, [what it sends to the model](../operations/enrich.md#what-a-stage-sends). |
| `clyote status pipeline` | Lists each stage's last run; with `pipeline.stage`, the state of that stage. |
| `clyote serve pipeline --rules FILE` | Runs a `transform` stage when an upstream pipeline commits. |

`clyote enrich` holds what exists nowhere else: `evaluate pipeline`, `propose taxonomy pipeline`, `approve taxonomy pipeline`, `detect drift pipeline` and `release budget`. `clyote help --json` lists them.

## Operator commands

`clyote ops` provides `clean`, `audit history`, `index history`, `repartition`, `expire snapshots`, `list attachments`,
`copy attachments` and `publish files`, each followed by `pipeline` and its name. A command that deletes or rewrites asks first at a terminal and needs `--yes`
elsewhere.

With an OpenTelemetry endpoint set, every command of `clyote ops`, of the transform stages and of `clyote enrich` except `help` and
`completions` is one span, one count and one `clyote_command_finished` event, once: a command that failed carries its exit code by
name as `code`. See [observability](../operations/observability.md#companion-commands) for each span name.

### clyote export pipeline

Read-only export of the committed parts or decoded records that a pipeline's commit pointer
references. It takes no lease, lists no staging prefixes, and writes nothing to the destination store.
Supported destination types are `local`, `gcs`, `s3`, `azure_blob`, `duckdb` and `postgres` (when compiled with their features). A bucket or a container is read with the same credentials and `control` place as a run uses. A `duckdb` file is opened read only, and a `postgres` database is read over a read-only connection with [these rights](destinations/postgres.md#reading-with-query-and-export). For both, `--out` writes the rows of each stream to one file, `<DIR>/<stream>/part-00000000.parquet`, and a stream is also named by its table. When the reader
of `--jsonl` or of the table closes the pipe, as `| head` does, the export stops and exits 0.

```sh
# Print at most five committed rows as JSON Lines on standard output
clyote export pipeline pipeline.yaml --jsonl --limit 5

# Export committed Parquet, Avro, CSV, ORC or JSON Lines parts as plain files, grouped in one folder per stream
clyote export pipeline pipeline.yaml --out ./exported

# Print the tables of the transform stages, or one table of them
clyote export pipeline orders.transformed --jsonl
clyote export pipeline orders.transformed.orders_transform --out ./exported

# Print what one stage wrote
clyote export pipeline orders.tag --jsonl
```

| Flag | Contract |
|---|---|
| `PIPELINE[.PART]` | The Pipeline's name or the path to its document. `.raw`, `.transformed` and `.enriched` name the tables the extraction, the transform stages and the enrich stages wrote, and `.transformed.TABLE` one of them. Without a part the raw records are exported, and one line names the tables left out and the command that adds them (`left_out` with `--json`). `.stream` limits the export to one committed stream (its name, `namespace/name`, or raw stream key); an unknown stream exits 64 and lists the streams that exist. `.stage` exports the tables a transform or enrich stage wrote instead of the Pipeline's own streams. |
| `--out DIR` | Write each committed part as a plain `.parquet`, `.avro`, `.csv`, `.orc` or `.jsonl` file under `<DIR>/<stream>/part-NNNNNNNN.<ext>` and print a summary (streams, parts, bytes, and committed records; add `--json` for JSON summary output). Refuses to overwrite an existing file (exits 2). Mutually exclusive with `--jsonl`. |
| `--jsonl` | Decode committed records and print them as JSON Lines on standard output in a stable order (streams sorted by label, parts in committed view order, rows in file order). Nothing else is written to standard output in this mode. Mutually exclusive with `--out`. A terminal without `--jsonl` or `--out` gets the rows as a table without the control columns; a pipe or a file needs one of the two. |
| `--limit N` | Print at most `N` records (default: `100`; `0` exits 64). With `--jsonl`, `N` counts all streams together, and standard error names the streams that were not reached. In the table, `N` is per stream (default: `10`), and each table says how many of its rows it shows. When rows are left, standard error says how many of how many were printed and how to get all. |

A pipeline with no commit yet exits 1 (`pipeline_not_found`). Both modes verify each
part they read against its committed generation, byte size, and SHA-256 digest before
writing its contents. A failed integrity check exits 1 (`export_object_corrupt`).
For `--jsonl`, any rows already printed belong to earlier verified parts. Keep the
output directory outside the local store.

### clyote query pipeline

Experimental. One `SELECT` over the tables a Pipeline has committed: each selected stream as `raw.NAME`, and each table a
`transform` or `enrich` stage writes as `transformed.NAME` or `enriched.NAME`. A name alone works where one table has it.
Without SQL the tables are listed. For a `duckdb` destination the name of the table in the database
works too (`clyote_pokemon` beside `pokemon`); when two tables fit one name, the exact name wins. It reads every row, so a count or a sum is over the whole table.
It writes nothing, takes no lease, moves no cursor, calls no model and sends nothing to the source.

```sh
clyote query pipeline orders
clyote query pipeline orders "SELECT status, count(*) AS n FROM raw.orders GROUP BY status ORDER BY n DESC"
clyote query pipeline orders --file question.sql
```

| Argument | Contract |
|---|---|
| `PIPELINE` | Required. The pipeline's name, or the path to its document. |
| `SQL` | One `SELECT`, under the SQL rules of a [transform stage](../operations/transform.md): no DDL, no file or network access. Without it and without `--file`, the tables are listed: each with its rows, columns, step and folder, or the command that commits it, then one command that asks. In a pipe or with `--json` the list is `{"tables": [...]}`. |
| `--file FILE` | Read the `SELECT` from a file of at most 1 MiB, in place of `SQL`. |
| `--limit N` | The most rows to print (default `50`). Every row is still read and counted. |

At a terminal the result is a table. In a pipe, or with `--json`, it is one line of JSON:
`{"columns": [...], "rows": N, "records": [...], "truncated": false}`, where `rows` is the count of every row of the result.
The control columns (`_clyote_*`) are left out of the table unless the SQL names them; `_clyote_enrich_status` stays. In
JSON, a control column that two joined tables both have is left out.

A Pipeline with a database source (PostgreSQL, MySQL, SQL Server, BigQuery) is queried as one with an `api` source is.

Only the tables the SQL names are read, each from the destination it was committed to, which must be `local`, `gcs`, `s3`, `azure_blob`, `duckdb` or `postgres`. A bucket
or a container is read with the same credentials and `control` place as a run uses. A `duckdb`
file is opened read only, and a `postgres` database [read only](destinations/postgres.md#reading-with-query-and-export); the SQL runs in the same engine as for `local`, never in DuckDB or PostgreSQL.
A table name is lower-case letters, digits and `_`; a stream with another name is read by a transform stage under one
with `as`. The deadline and the memory are those of the Pipeline and of a transform stage. A query that passes a limit
is refused and gives no rows.

Exit code `0` gives the result. `2` is a refusal before any table is read: `CLY-QUERY-TABLE-UNKNOWN`,
`CLY-QUERY-TABLE-AMBIGUOUS` (two tables share the name), `CLY-QUERY-TABLE-NOT-COMMITTED` (the message names the command
that commits it), `CLY-STAGE-DESTINATION-UNSUPPORTED`, a destination that holds data of another output contract, a `--file`
that cannot be read, or SQL that is not one `SELECT` (`CLY-QUERY-SQL-INVALID`). `3` is a refusal of the SQL by the
engine, or of the read:
`CLY-QUERY-SQL-INVALID`, `CLY-QUERY-LIMIT-EXCEEDED`, `CLY-QUERY-TIMEOUT` or `CLY-QUERY-READ-FAILED`. See the
[diagnostic codes](diagnostics.md).

## Serve authentication variables

`clyote serve pipeline` and `clyote serve pipeline --rules` read these variables. They are read at start-up and never from a document.

| Variable | Meaning |
| --- | --- |
| `CLYOTE_SERVE_AUTH_TOKEN`, `CLYOTE_SERVE_AUTH_PREVIOUS_TOKEN` | The current and the previous token, each at least 32 bytes. |
| `CLYOTE_SERVE_AUTH_TOKEN_SHA256`, `CLYOTE_SERVE_AUTH_PREVIOUS_TOKEN_SHA256` | The current and the previous token as `sha256:` and 64 lowercase hex digits, from `clyote serve token-digest`, in place of the token of the same slot. |
| `CLYOTE_SERVE_AUTH_HEADER` | The header that carries the raw token. Default `X-Clyote-Token`. |

A request passes when `Authorization: Bearer <token>` or the token header holds a current or previous token. A slot takes the token or its digest, not both (`CLY-SERVE-AUTH-TOKEN-AND-DIGEST`), and a digest that is not `sha256:` and 64 lowercase hex digits stops the start with `CLY-SERVE-AUTH-DIGEST-MALFORMED` (exit code 2). With a digest the service never holds the plaintext token: it hashes the presented token and compares digests in constant time, and the digest string itself is not accepted as a token. The digest is SHA-256 of a high-entropy token (32 or more random bytes); it is not a password hash and is not meant for human-chosen passwords. A token under 32 bytes stops the start with `CLY-SERVE-AUTH-TOKEN-TOO-SHORT`, and one with a space, newline or control byte with `CLY-SERVE-AUTH-TOKEN-MALFORMED` (both exit code 2); generate it with `openssl rand -base64 32 | tr -d '\n'`. The header name may not be `Authorization`, `Host`, `Content-Length`, `Transfer-Encoding`, `Connection`, `Cookie`, `Proxy-Authorization` or `X-Serverless-Authorization`. A refused request logs at most 5 warnings per second, with a `suppressed` count on the next line. A document cannot read the four token and digest variables through a secret given as `env:`: a Pipeline's `secrets` map and an Iceberg catalog `credentials_ref` are refused with `CLY-SECRET-ENV-RESERVED`, and any other place that resolves a reference fails as a secret error. `clyote serve pipeline` and the companion launchers start their children without the serve token and header variables. See [Cloud Run scheduling](../operations/cloud-run-scheduling.md#who-sends-what).

### `clyote serve token-digest`

```sh
clyote serve token-digest < token-file    # prints sha256:<64 lowercase hex digits>
```

Prints the digest of a serve token for `CLYOTE_SERVE_AUTH_TOKEN_SHA256` and its three siblings. It works offline, reads the token on standard input only, and drops one trailing newline. It refuses a token under 32 bytes (`CLY-SERVE-AUTH-TOKEN-TOO-SHORT`) or with a space, control byte or non-ASCII character (`CLY-SERVE-AUTH-TOKEN-MALFORMED`) with exit code 2, and a token given as an argument or typed at a terminal with exit code 64. It never prints the token. The digest is the SHA-256 of a high-entropy token, not a password hash.

## MCP server

`clyote mcp` serves `validate`, `explain`, `list streams`, `sample`, `check`, the
manifest helpers and the status of runs to an AI agent as Model Context Protocol tools over stdio. It
offers `run`, `reset state` and the other commands that change something only as `plan` unless it is
started with `--allow-effects`. It runs `clyote` for each command. See [MCP server](../operations/mcp.md).
