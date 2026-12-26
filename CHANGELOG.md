# Changelog

All notable changes to this project are documented in this file.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and [Which number comes next](docs/operations/release.md#which-number-comes-next) says what each part of a version means.

Releases are cut by `.github/workflows/release.yml`: before tagging `vX.Y.Z` (or `vX.Y.Z-rc.N`), move `## [Unreleased]` to `## [X.Y.Z] - YYYY-MM-DD` (or `## [X.Y.Z-rc.N] - YYYY-MM-DD`) and leave a new `## [Unreleased]` heading above it.

## [Unreleased]

The manifests of APIs are no longer part of the program. They are published in [clyote/clyote-sources](https://github.com/clyote/clyote-sources), and a project holds the ones it uses.

### Added

- A datetime cursor takes RFC 2822 times, `%a, %d %b %Y %H:%M:%S %z`.
- `schema` of a transform output is optional: left out, the table has the columns its SQL gives.

### Changed

- `clyote validate` compares the columns a transform's SQL gives with the columns of its `schema` and names the ones that differ; such a stage, which `run` refused, is no longer reported as valid.
- `clyote create pipeline <name> --source <id>` brings the published manifest into `manifests/<id>/` when the project lacks it, checked against the SHA-256 of the repository's index, and says so. `--source <id>@<version>` picks a version. The guided question and the MCP tool `create_pipeline` do the same, and report it as `published_manifest`.
- `clyote create manifest` writes a manifest of your own. With a name and neither `--url` nor `--from-openapi` it writes nothing and says what to do. `create manifest <id> --from-registry` of 0.1.0 and 0.1.1, and `from_registry` of the MCP tool `create_manifest`, still work.
- `list manifests` and `show manifest <id>` read the published manifests without writing. They and `create pipeline` need the network for a manifest the project lacks; `CLYOTE_SOURCES_URL` names a mirror. Running a project needs none: its manifests are files of it.
- A downloaded manifest is recorded in `manifests/<id>/registry.json`, which says whether it is experimental. Commit it with the manifest.
- MCP: `list_manifests` gives the `origin` `registry` for a manifest the project does not hold, and `registry_unavailable` when the index cannot be read.

### Fixed

- A `cursor_path` or `next_url_path` that meets a list reads the item at the position it names (`[data, boards, "0", items_page, cursor]`), as `records_path` does; before, every read ended after its first page without a word. A path that asks a list for a name now stops the run with `CLY-EXECUTION-CURSOR-PATH-LIST`.
- OAuth `scopes` are sent as one field, `scope`, with the values separated by spaces, as RFC 6749 says; before, one `scopes=` was sent for each, which a strict server ignores or refuses. A `scope` in `refresh_request_body` is sent instead of the list.
- A transform whose SQL and `schema` differ names the columns when `run` refuses it.
- `clyote sample` of a stream read in date windows goes on past the empty ones to its first records (at most 24 of them for each stream), says which dates it read, and reports `windows_remaining` when others are left. `--json` names those dates in `dates_read`.
- A template run for each record no longer converts the whole response unless it reads `response`: with a retry rule that has a `predicate`, a computed `add_fields` value made a page of 4,000 rows take 30 seconds instead of under one.
- A source that answers 401 or 403 with a JSON message of more than one word is quoted: its first 200 characters, on one line, with secrets masked. A 403 to a key names the stream it may not read.
- A refused OAuth token request or session login shows the `error_message` the manifest has for its status, and without one what the endpoint answered; before, only the code and `http=401`.
- `CLY-EXECUTION-NEXT-PAGE-URL-REJECTED` names the parameter the next-page URL changed, and `explain` lists that cause.
- A record filter that reads a `config` key the Pipeline does not set is refused with the key and `config.get('key')`, not as an unsupported template.
- `validate manifest` refuses `split_window` with a granularity of no fixed length (`PT0S`, `P1M`), which failed at the first split.
- `clyote validate` says under `Next runs` that they start only while `clyote serve --serve-project serve.yaml` runs, and a serve project may leave out `limits` (one run at a time).
- A YAML mistake of indentation or a tab says so beside the line and column.
- A mistyped stream or stream key is one error, with the name it likely meant; before, a second error of the same mistake came with it.
- At a terminal, a failure that says `What to do` no longer ends with the line about `clyote explain`, which only said it again.
- A refusal of the command line or of a missing secret no longer says `In the pipeline file.`, and the advice for a missing pipeline name no longer names `clyote run`.
- At a terminal, a failed request says `The source answered HTTP 404 (1 attempt).`; the line of fields (`status=404 category=...`) is shown with `--verbose`.
- Without `--verbose`, `run` and `check` no longer print `Peak memory estimate` and `Source schema observations` on standard output of a pipe or a scheduler; the JSON events on standard error are unchanged. A script that reads those lines adds `--verbose`.
- At a terminal `serve` writes log lines, not JSON; `--log-format json` keeps JSON.
- A pipeline name that is not found says which folders were searched and to run the command in the project's folder: a cron line started elsewhere. The guide of a local run shows the cron line.
- `validate manifest` refuses an `add_fields` or record filter template the run would refuse (the `format` filter, a method or test Clyote does not have), and names the stream. `{{ x if record.a is defined else none }}` in `add_fields` now runs.
- `CLY-EXECUTION-PAGINATION-RESET-NO-PROGRESS` says why the read stopped and what to change, and the manifest reference says what `pagination.reset.after_records` can do: it starts over at the first page, so it works only above the records of one window.
- A secret that is in `.env` and not read, because the destination keeps the state elsewhere, says so with the command that reads it (`Run: clyote run NAME --dotenv`), and `create pipeline` prints its next commands with `--dotenv`. What is read does not change.

### Removed

- The API manifests compiled into the binaries and the copy of them in the images (`/usr/share/clyote/manifests`). A project made by 0.1.0 or 0.1.1 holds its manifests and keeps running.

## [0.1.1] - 2026-12-26

Three fixes for the MCP server and its installer. Nothing else changes.

### Fixed

- `clyote mcp install opencode` works with OpenCode 1.x too: it edits the configuration file, which 1.x and 2.x both read, instead of running `opencode mcp add`.
- `clyote mcp install cursor --project` works with Cursor's command-line agent, which does not fill in `${workspaceFolder}`: a server that only reads then takes the directory it is started in.
- MCP: an argument sent as `false` counts as not given, so a client that fills in every default can call `create_manifest` with `from_registry: false`.

## [0.1.0] - 2026-12-26

The first release. Clyote is a command-line tool, written in Rust, that loads data from APIs, databases and files into storage you own. You describe the source in YAML, `clyote run` loads it and exits, and any scheduler can call it. One executable, with no server and no database of its own.

### Sources

- HTTP APIs, described by a manifest: authentication, pagination, partitions, retries and rate limits. `clyote create manifest` writes a first one from a URL or an OpenAPI document.
- Ready manifests for GitHub, Google Ads, Google Analytics, HubSpot, Jira, Meta Ads, Notion, PokéAPI, Salesforce, Shopify, Slack, Stripe and Zendesk. All but PokéAPI are experimental.
- PostgreSQL, MySQL, DuckDB and files in a local directory, GCS, S3 or Azure Blob Storage. SQL Server, BigQuery, Google Sheets and GTFS Realtime feeds (experimental).
- Change capture from PostgreSQL, MySQL, SQL Server and BigQuery (experimental).

### Destinations

- Local directory, GCS, S3, Azure Blob Storage, BigQuery, PostgreSQL, MySQL, SQL Server and DuckDB, as typed columns beside the whole record as JSON. The columns and what they mean are written down as [output contract version 3](docs/reference/output-contract.md).
- ClickHouse, Databricks, Snowflake, Redshift, Google Sheets, Pub/Sub, Kafka and Iceberg tables on object storage (experimental).

### Incremental loads and commits during a run

- Full refresh or incremental by cursor, written as append, overwrite or their deduplicating forms.
- Data and state commit together, at least once. A long run commits at safe points, and a run that stops resumes from the last one.
- `repair` reloads a period of the history. The `quality` checks of a pipeline test the rows of a run (experimental).

### Schedules

- `clyote run` in cron, Kubernetes, Cloud Run or an orchestrator, or `clyote serve`, which keeps each `schedule` of a project in its `schedule_time_zone`.
- A webhook tells you when a run fails, works again or meets a changed schema.

### Transform and enrich

- `transform` stages write new tables with SQL over what a run committed.
- `enrich` stages ask a model to classify, extract or summarize rows, within a token budget (experimental).

### Privacy

- `protect` removes a field, or replaces its value with a keyed hash, before anything is written.
- Secrets are named, never written in a file: environment variables, Secret Manager or AWS Secrets Manager.
- The project receives no data and no telemetry from your runs.

### MCP

- `clyote mcp` lets an AI agent write a manifest, run it and query the rows. It only reads until it is started with `--allow-effects` (experimental).

### Telemetry

- OpenTelemetry traces, metrics and logs, a record of every run and views of the runs in PostgreSQL.
- Every failure has a code, which `clyote explain` describes offline.

### Install

- `install.sh` for Linux (glibc 2.34 or later) and macOS with Apple silicon, Homebrew, a signed container image, or `cargo install --locked clyote` (without DuckDB).
