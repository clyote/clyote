# Changelog

All notable changes to this project are documented in this file.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and [Which number comes next](docs/operations/release.md#which-number-comes-next) says what each part of a version means.

Releases are cut by `.github/workflows/release.yml`: before tagging `vX.Y.Z` (or `vX.Y.Z-rc.N`), move `## [Unreleased]` to `## [X.Y.Z] - YYYY-MM-DD` (or `## [X.Y.Z-rc.N] - YYYY-MM-DD`) and leave a new `## [Unreleased]` heading above it.

## [Unreleased]

The manifests of APIs are no longer part of the program. They are published in [clyote/clyote-sources](https://github.com/clyote/clyote-sources), and a project holds the ones it uses.

### Changed

- DuckDB, PostgreSQL, MySQL, SQL Server, Redshift, Snowflake, ClickHouse, BigQuery and Databricks write each stream's table with its own columns, and Google Sheets each tab with its own header: the ones the manifest declares, or the `schema` of the stream's item of `streams`. A source whose streams differ no longer needs one Pipeline per stream. A Pipeline with `output.schema` works as before, and a table that exists keeps its columns. A Sheets tab that holds only the payload and control columns, because its streams had unlike schemas and no `output.schema`, goes on taking appends as it was; an overwrite gives it its columns. Redshift tables made that way hold only those columns too, and they go on being written so, also by an overwrite: Redshift takes no column into the middle of a table and this destination drops none.
- An empty stream is refused only when there are rows to protect. A table, view or tab that does not exist or has no row is written empty. A Sheets tab with a value anywhere below its first row has rows, and so has a BigQuery table with rows in its streaming buffer. A refusal names the stream and ends with `empty_overwrite_rejected` at every destination (DuckDB gave `execution_failed`, Databricks `empty_overwrite`). The exit code stays 3.
- A Pipeline names a published source as `manifest: official:<id>@<x.y.z>`, and the files of that version are in the project, at `manifests/official/<id>/<x.y.z>/`, pinned by SHA-256 in `product.lock`. `clyote create pipeline <name> --source <id>` takes the newest supported version and writes the line in full; `--source official:<id>@<version>` picks one. The guided question and the MCP tool `create_pipeline` do the same, and report `published_manifest` and `source_manifest`.
- Changing the version is changing the line: the next `validate`, `sample`, `check`, `run` or `publish config` downloads it, says so in one line, and keeps the cursors. `clyote serve`, a run whose config is remote, and `CLYOTE_SOURCES_DOWNLOAD=off` never download.
- A published manifest is not edited: a changed file is refused by its SHA-256. To change one, `clyote create manifest [name] --from official:<id>[@<version>]` (MCP: `from` of `create_manifest`) copies it into a manifest of your own, which gets no new versions. No source needs a copy.
- `validate manifest <id>` and `show manifest <id>` read the published version the project holds when it has no manifest of its own under the id.
- `clyote publish config` carries the manifest files, so a service needs no access to GitHub. A Clyote older than this release refuses a Pipeline that names `official:`.
- `clyote create manifest` writes a manifest of your own. With a name and neither `--url`, `--from-openapi` nor `--from` it writes nothing and says what to do. `create manifest <id> --from-registry` of 0.1.0 and 0.1.1, and `from_registry` of the MCP tool `create_manifest`, still work. `official` is no longer a name for a new manifest.
- `list manifests` and `show manifest <id>` read the published manifests without writing. They, and a command that needs a version the project lacks, need the network; `CLYOTE_SOURCES_URL` names a mirror.
- A downloaded manifest is recorded in `registry.json` beside it, which says whether it is experimental. Commit the folder.
- MCP: `list_manifests` gives the `origin` `registry` for a manifest the project does not hold and `official` for a published version it holds, and `registry_unavailable` when the index cannot be read. A server that only reads downloads nothing into a project.

### Removed

- The API manifests compiled into the binaries and the copy of them in the images (`/usr/share/clyote/manifests`). A project made by 0.1.0 or 0.1.1 holds its manifests and keeps running as before.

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
