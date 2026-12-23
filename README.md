<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/clyote-logo-dark.svg">
    <img src="docs/assets/clyote-logo-light.svg" alt="Clyote" width="300">
  </picture>
</h1>

<p align="center"><strong>Describe the API. Load the data.</strong></p>

<p align="center">
  <a href="https://github.com/clyote/clyote/actions/workflows/gate.yml"><img src="https://github.com/clyote/clyote/actions/workflows/gate.yml/badge.svg?branch=main" alt="Gate workflow status"></a>
  <a href="https://github.com/clyote/clyote/releases/latest"><img src="https://img.shields.io/github/v/release/clyote/clyote?label=release&color=6b46f0" alt="Latest release"></a>
  <a href="https://crates.io/crates/clyote"><img src="https://img.shields.io/crates/v/clyote?color=6b46f0" alt="Version on crates.io"></a>
  <a href="docs/operations/mcp.md"><img src="https://img.shields.io/badge/MCP-server-6b46f0" alt="Has an MCP server"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue.svg" alt="License: Apache-2.0"></a>
</p>

Clyote is an open source command-line tool that loads data from APIs, databases and files into storage you own. You describe an API in a YAML manifest: how to log in, how to page, where the records are. From a database it reads whole tables, new rows, or [every change](#read-a-database-or-only-its-changes) from the change log. `clyote run` does the rest and exits, so it runs in cron, Kubernetes, Cloud Run or any scheduler you already have.

<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="docs/assets/readme-run-phone-dark.svg">
  <source media="(max-width: 600px)" srcset="docs/assets/readme-run-phone-light.svg">
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/readme-run-dark.svg">
  <img src="docs/assets/readme-run-light.svg" alt="A YAML manifest that describes the PokeAPI, a line labelled clyote run, and the first eight of the 1351 rows it wrote, with the columns name, _clyote_raw_id and _clyote_loaded_at." width="880">
</picture>

*Part of the bundled [PokeAPI manifest](sources/pokeapi/0.1.1/manifest.yaml), and the first rows a run wrote. The ids are shortened.*

- **The integration is a file.** Keep it in Git; a change to it is a pull request.
- **One executable, nothing to host.** No server and no database of its own. State and run history live in storage you own.
- **It says why it stopped.** A failed command prints a diagnostic code that `clyote explain` describes offline. Each run leaves a run record, and [OpenTelemetry](#see-every-run) carries its traces, metrics and logs.
- **An agent can write the manifest and question the data.** `clyote mcp` is a [Model Context Protocol](docs/operations/mcp.md) server that drafts and tests manifests, and answers questions about the rows with SQL. It starts in read-only mode.

## Install

On Linux (glibc 2.34 or later) and macOS with Apple silicon:

```sh
curl -fsSL https://github.com/clyote/clyote/releases/latest/download/install.sh | sh
```

The script checks the download against its SHA-256, puts one executable in `~/.local/bin`, with a small record of what it installed (`.clyote-install`), and changes nothing else. With Homebrew: `brew install clyote/tap/clyote`.

<details>
<summary>Other ways: archive, container image, from source</summary>

- **Archive.** Take the one for your platform from a [release](https://github.com/clyote/clyote/releases), check it with its `.sha256` file and unpack it.
- **Container image.** `ghcr.io/clyote/clyote:X.Y.Z`, signed; there is no `latest` tag. [Verify it](docs/operations/release.md#verify-a-published-image) before you pin it.
- **From source,** with Rust (`rust-toolchain.toml` pins 1.98.1): `cargo install --locked clyote`, from [crates.io](https://crates.io/crates/clyote). It compiles everything, which took 48 minutes on a machine with 2 cores. This is also how you [add features](docs/operations/build-features.md).

</details>

## Quickstart

Load the public PokeAPI list of Pokémon. You need no credentials or cloud account.

```sh
mkdir -p target/quickstart && cd target/quickstart

# 1. Create a pipeline from the bundled PokeAPI manifest.
clyote create pipeline pokeapi-local --source pokeapi \
  --destination local --destination-value path=data --destination-value format=parquet \
  --write-mode overwrite --yes

# 2. Read one page. Nothing is written.
clyote sample pokeapi-local

# 3. Load the list.
clyote run pokeapi-local
```

Step 2 shows the first rows and step 3 what it loaded:

```text
Read 200 records from 1 page of stream `pokemon`. All match the schema.
Nothing was written. The destination was not checked.
```

```text
Run 7737f327: succeeded
  pokemon: 1351 rows
Finished in 0.3 s. Destination: local pipelines/pokeapi-local/data.
Next: clyote export pokeapi-local --max-records 10
```

The rows are in `pipelines/pokeapi-local/data`, a [local store](docs/operations/run-locally.md) that also keeps the state and the run history. Read them with `clyote query` or `clyote export`; `export --out DIR` writes plain Parquet files. When a command stops, it says why and what to do next, and `clyote explain <code>` says more.

For your own API, run `clyote create pipeline <name>` with no options: it asks where the API is and where the data goes.

## One file, from the API to the table

A pipeline has one block for each step: `extract`, `transform` and `enrich`. The source lands as it came, and each stage reads tables that are already there and writes new ones beside them:

```text
PokeAPI ──> pokeapi-raw ──> pokeapi-transform ──> pokeapi-enrich
            pokemon         pokemon_clean         pokemon_enriched
            as it came      SQL                   a model's answers
```

```yaml
api_version: clyote/v1
kind: pipeline
id: pokeapi-raw

extract:
  source:
    manifest: pokeapi                # which API: the name of its manifest
  destination:                       # which type of storage, and its settings
    manifest: local                  # or gcs; `clyote list destinations` shows the types
    config:
      format: parquet
      path: data
  streams:
    - name: pokemon
      sync_mode: full_refresh
  output:
    write_mode: overwrite

transform:
  pokeapi-transform:
    inputs:
      - stream: pokemon              # the rows as they came
    outputs:
      pokemon_clean:
        sql: sql/pokemon_clean.sql   # SELECT name, url FROM pokemon LIMIT 40
        primary_key:
          - name
        schema:
          type: object
          required:
            - name
          properties:
            name:
              type: string
            url:
              type: string
    output:
      write_mode: overwrite          # each run replaces the tables

enrich:
  pokeapi-enrich:
    input:                           # or `stream: pokemon`, for the rows as they came
      stage: pokeapi-transform
      table: pokemon_clean
    model:
      provider: vertex               # signs in with your Google credentials
      project: example-project
      location: us-central1
      name: gemini-2.5-flash
    budget:
      max_tokens: 2000000            # the stage stops here
    outputs:
      pokemon_enriched:
        primary_key:
          - name
        operations:
          summary:
            kind: summary
            from: input.name
```

Every table goes to the destination of `extract`, unless a stage names a `destination` of its own, for example another bucket. `clyote export --out DIR` writes the extracted ones as plain files, one folder for each table, and `--stage pokeapi-transform` or `--stage pokeapi-enrich` those of a stage. Stages run on a `local` or `gcs` destination; other destinations take the extraction alone.

| Command | What it does with that file |
|---|---|
| `clyote validate` | Checks it offline |
| `clyote run` | Loads the source, then runs the [`transform`](docs/operations/transform.md) stages over what it committed |
| `clyote run --with-enrich` | Also runs the [`enrich`](docs/operations/enrich.md) stages: each row goes to a model, which costs money. `clyote run --plan` says the most it can cost first. Experimental |
| `clyote run --step transform` | Runs one step alone: `extract`, `transform` or `enrich` |
| `clyote serve` | Keeps running and starts the pipeline when a request asks. With a [serve project](docs/operations/cloud-run-scheduling.md#several-pipelines-in-one-service), starts each pipeline on its `schedule` |
| `clyote status` | Shows the last runs, stage by stage |

One command runs the steps in turn, in one job. To give each step a job of its own, for example three Cloud Run Jobs, start the same file three times, one after the other:

```sh
clyote run pokeapi-raw --step extract
clyote run pokeapi-raw --step transform
clyote run pokeapi-raw --step enrich --with-enrich
```

Separate jobs share no disk, so their destination is a bucket. [One job or three](docs/operations/transform.md#one-job-or-three) has the files for Cloud Run, and [Orchestrators](docs/operations/orchestrators.md#one-task-for-each-step) has the same as a DAG for Airflow, Dagster, Prefect, Argo, Kestra and Google Workflows. If your team models data with dbt, run `dbt build` [after the load](docs/operations/dbt.md).

`parallel: 4` under `extract`, or `clyote run --parallel 4`, sends up to four requests to the API at once and uploads up to four files at once to a bucket. The rate limits of the source still hold, and one commit publishes everything.

## Secrets stay out of the file

PokeAPI needs no key. When a source or a destination does, the pipeline names the variable that holds it, never the value:

```yaml
extract:
  source:
    manifest: orders   # an API that asks for a bearer token
    secrets:
      api_token: env:ORDERS_API_TOKEN
  destination:
    manifest: postgres
    config:
      host: db.example.com
      database: lake
      username: clyote
    secrets:
      password_secret: env:LAKE_PASSWORD
```

Keep the values in a `.env` file, add that file to `.gitignore`, and load it before the run. Clyote reads the environment, not the file:

```sh
# .env holds ORDERS_API_TOKEN=... and LAKE_PASSWORD=...
set -a; . ./.env; set +a
clyote run orders
```

- **A variable that is missing** stops the run before it reads or writes anything.
- **[Secret Manager](docs/operations/deployment-contract.md#secret-references)** works in the same place, as `projects/<project>/secrets/<name>/versions/<version>`.
- **Google Cloud** (`vertex`, `gcs`, `bigquery`) takes no key in the file. It uses your Application Default Credentials: `gcloud auth application-default login` on your machine, or the service account of the job.

## Write a manifest

The manifest describes the API. There are three ways to get one, and none starts from an empty file:

- **The API has an OpenAPI document:** `clyote create manifest shop --from-openapi openapi.yaml`.
- **You have a URL:** `clyote create manifest shop --url …`. Clyote calls the API and writes down where the records are, how it pages and what a record holds. `clyote detect pagination shop` and `clyote infer schema shop` serve a manifest you already have.
- **You work with an AI agent:** `clyote mcp install claude` gives it the same commands. See [below](#use-it-from-an-ai-agent).

`clyote create pipeline` asks where the API is, does the first two for you and connects the result to a destination. The [authoring guide](docs/operations/create-a-manifest.md) covers the rest.

## Read a database, or only its changes

PostgreSQL, MySQL, SQL Server and BigQuery need no manifest of your own. `clyote create pipeline shop-orders --source mysql` asks for the connection, lists the tables and writes this file:

```yaml
api_version: clyote/v1
kind: pipeline
id: shop-orders

extract:
  source:
    manifest: mysql                  # or postgres, mssql, bigquery
    config:
      host: db.example.com
      database: shop
      username: clyote
      replication_method: cdc        # reads the change log; `standard` queries the tables
    secrets:
      password: env:SHOP_DB_PASSWORD
  destination:
    manifest: local
    config:
      format: parquet
      path: data
  streams:
    - name: orders
      sync_mode: incremental
  output:
    schema:
      type: object
    write_mode: append               # each change is a row
```

The first run copies the table. Each later run adds what changed since: an insert, an update or a delete is one row, and `_clyote_cdc_op` says which. The position in the log is committed with the data, so a run that stops starts again from the last committed position. It can deliver a change twice.

The rows keep each record as JSON. For a column of its own for each field, list the fields under `output.schema.properties`.

[Change capture](docs/reference/change-capture.md) says what each database needs switched on. Experimental. Without it, `replication_method: standard` reads whole tables, or only the rows past the last value of a cursor column.

## Read less, and protect what you read

Two keys of a stream decide what leaves the source and what is written:

```yaml
  streams:
    - name: customers
      sync_mode: full_refresh
      where: country = 'BR'          # databases only: the other rows are not read
      protect:
        email: hash                  # the same person gives the same value, so joins work
        address.street: drop         # removed before anything is written
  output:
    protect_key: env:CUSTOMERS_HASH_KEY
```

The original value of a protected field reaches no table, file, log or state. A hash is pseudonymization: whoever has the key can test guesses. See [`where`](docs/reference/sources/README.md#read-only-some-rows) and [`protect`](docs/operations/personal-data.md#protect-a-field-before-it-is-written).

## Use it from an AI agent

```sh
clyote mcp install claude     # or codex, agy, opencode, vscode, copilot, cursor, gemini
```

The agent can read an API’s documentation, write the manifest, check it and sample it. The [server](docs/operations/mcp.md) is read-only unless you start it with `--allow-effects`. Experimental.

It can also answer questions about the data, with rows and not from memory:

- **Before a load,** the tool `sample` reads a few rows from the API: what does it send?
- **After a load,** the tool `query` runs one `SELECT` over everything that was committed, raw rows included. The prompt `explore_data` proposes questions, transforms and enrichments for that data, with what they cost, and writes nothing until you choose.

The rows it returns go to the model of the agent you use, so mind personal data. The same question works without an agent:

```sh
clyote query pokeapi-local "SELECT substr(name, 1, 1) AS letter, count(*) AS n FROM pokemon GROUP BY 1 ORDER BY 2 DESC LIMIT 5"
```

`query` reads a `local` or `gcs` destination and refuses rather than answer from part of the rows.

## See every run

One variable sends traces, metrics and logs to any OpenTelemetry collector. The executable has the exporter in it: no agent and no vendor library.

```sh
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318 clyote run pokeapi-local
```

- **One trace for the run,** with its requests, writes and commit. The transform and enrich stages join it, and so does a run that an agent starts through MCP.
- **Enrich counts its calls, tokens and cost in USD.**
- **Rows, prompts and model answers stay out of it,** and nothing is added to the requests sent to the API. Without the variable nothing is sent.

[Observability](docs/operations/observability.md) lists every span, metric and event.

To hear of a failure without watching, give the Pipeline a webhook:

```yaml
notify:
  - url: env:ALERT_WEBHOOK_URL
    on:
      - failure
      - recovery
```

`clyote check --notify` sends a test. The message holds no row and no value: [what it says](docs/operations/notify.md#what-the-message-holds).

## How it works

<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="docs/assets/run-flow-phone-dark.svg">
  <source media="(max-width: 600px)" srcset="docs/assets/run-flow-phone-light.svg">
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/run-flow-dark.svg">
  <img src="docs/assets/run-flow-light.svg" alt="Source, extract, stage, check, commit, destination. Records are staged where no reader sees them, and one write commits data and state together. A run that stops before the commit leaves the previous commit in place." width="880">
</picture>

For [local directories and GCS](docs/reference/delivery-guarantees.md#what-a-commit-makes-visible), one write to a commit pointer publishes the data and its state together. If an incremental job stops before that write, readers following the pointer still see the previous commit, and the next run resumes from the last committed cursor. Other destinations commit in their own way; the same page says how.

- **[Delivery is at-least-once](docs/reference/delivery-guarantees.md#delivery-is-at-least-once).** With `append`, a replay can leave duplicate rows. The `*_deduped` write modes keep one row for each key.
- **An unknown outcome is reported as unknown.** If Clyote loses the acknowledgement and cannot confirm the write, it reports [`commit_outcome_unknown`](docs/reference/delivery-guarantees.md#a-commit-whose-outcome-is-unknown). Check `clyote status` before retrying.
- **Every row keeps its record.** The [output contract](docs/reference/output-contract.md) gives every table and file row its record as JSON in `_clyote_record_json`, after the `transformations` of the manifest, alongside the `_clyote_*` control columns.

## What is supported

<a id="sources"></a>

**The default build**, which the archives and the image hold, reads HTTP APIs, files and the databases marked below, and writes to every stable destination but DuckDB. The rest are [Cargo features](docs/operations/build-features.md) you add when you build from source.

| | Default build | With a feature |
|---|---|---|
| **[Destinations](docs/reference/destinations/README.md)**, stable | Local directory, GCS, S3, Azure Blob Storage, BigQuery, PostgreSQL, MySQL, SQL Server; `devnull`, which discards records | DuckDB |
| **Destinations**, experimental | none | ClickHouse, Databricks, Snowflake, Redshift, Google Sheets, Pub/Sub, Kafka; Iceberg tables on object storage |
| **[Sources](docs/reference/sources/README.md)** | HTTP APIs; [files](docs/reference/sources/files.md) in a local directory, GCS, S3 or Azure; PostgreSQL, MySQL, SQL Server, BigQuery. SQL Server and BigQuery are experimental | DuckDB; Google Sheets, experimental |

`clyote list destinations` shows what your build holds. The index pages state two separate facts for each type:

- **Evidence** is what the tests ran against. **Tested** means the real engine or service. **Emulator-tested** means local emulators only, as for S3 and Azure Blob Storage. **Stand-ins only** means recording transports or loopback fakes, as for every experimental destination in the table except Iceberg.
- **Stability** says whether it may change. **Experimental** features may. `clyote validate` prints a notice for a Pipeline with an experimental destination.

Check the [delivery guarantees and known gaps](docs/reference/delivery-guarantees.md) for your destination.

## What Clyote does not do

- **It is not a streaming platform.** It works in runs, change capture included, and a run may be short and frequent.
- **It is not a hosted service or a graphical tool.** It is a command and a set of files you version.
- **SQL and models never change the rows you load.** A `transform` or `enrich` stage writes new tables beside them. Only the `transformations` of a manifest, which you write, act on a record before it lands.
- **It does not make you compliant with a privacy law.** It runs where you run it and sends the project nothing. [Personal data](docs/operations/personal-data.md) says where the data goes and what erasing one person takes today.
- **It does not ship a binary for Windows or for Macs with Intel processors.** Build from source there.

## Documentation and feedback

[Browse the documentation](docs/README.md), read the [changelog](CHANGELOG.md) or [upgrade from an earlier release](docs/operations/upgrading.md).

- **Questions and bugs:** open an [issue](https://github.com/clyote/clyote/issues). Choose the template that fits.
- **Contributions:** [CONTRIBUTING.md](CONTRIBUTING.md) explains how to build, test and open a pull request. Commits carry a `Signed-off-by` line under the [Developer Certificate of Origin](https://developercertificate.org/); there is no CLA.
- **Security:** [report vulnerabilities privately](SECURITY.md); do not open an issue.
- **How the project is run:** [GOVERNANCE.md](GOVERNANCE.md) and the [Code of Conduct](CODE_OF_CONDUCT.md).

## History

The first release under the name Clyote is `v0.2.0`. Earlier versions had another name and a separate repository, kept only as history. Clyote does not read data they wrote; [Upgrading](docs/operations/upgrading.md) says what happens when it meets some.

The history of this repository begins at the 0.1.3 release. Earlier history was kept private because it included internal planning notes and imported third-party connector manifests whose licences do not all allow redistribution. I directed and reviewed extensive work by AI coding agents and checked the results with the test suites, emulator runs and database runs listed in the [changelog](CHANGELOG.md).

[Apache-2.0](LICENSE) · [Third-party notices](docs/compatibility/THIRD_PARTY_NOTICES.md)
