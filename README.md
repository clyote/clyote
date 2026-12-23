<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/clyote-logo-dark.svg">
    <img src="docs/assets/clyote-logo-light.svg" alt="Clyote" width="300">
  </picture>
</h1>

<p align="center"><strong>Describe the API. Load the data.</strong></p>

<p align="center">
  <a href="https://github.com/clyote/clyote/actions/workflows/gate.yml"><img src="https://img.shields.io/github/actions/workflow/status/clyote/clyote/gate.yml?branch=main&label=tests" alt="Tests on main"></a>
  <a href="https://github.com/clyote/clyote/releases/latest"><img src="https://img.shields.io/github/v/release/clyote/clyote?color=6b46f0" alt="Latest release"></a>
  <a href="https://crates.io/crates/clyote"><img src="https://img.shields.io/crates/v/clyote?color=6b46f0" alt="Version on crates.io"></a>
  <a href="rust-toolchain.toml"><img src="https://img.shields.io/crates/msrv/clyote?label=rust&logo=rust&color=6b46f0" alt="Written in Rust: the version it needs"></a>
  <a href="docs/operations/mcp.md"><img src="https://img.shields.io/badge/MCP-server-6b46f0" alt="Has an MCP server"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue.svg" alt="License: Apache-2.0"></a>
</p>

<p align="center">
  <a href="#install">Install</a> ·
  <a href="#quickstart">Quickstart</a> ·
  <a href="docs/README.md">Documentation</a> ·
  <a href="docs/reference/sources/README.md">Sources</a> ·
  <a href="docs/reference/destinations/README.md">Destinations</a> ·
  <a href="CHANGELOG.md">Changelog</a>
</p>

Clyote is a command-line tool, written in Rust, that loads data from APIs, databases and files into storage you own. You describe the source in YAML. `clyote run` does the rest and exits, so it runs in cron, Kubernetes, Cloud Run or any scheduler you already have.

<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="docs/assets/readme-run-phone-dark.svg">
  <source media="(max-width: 600px)" srcset="docs/assets/readme-run-phone-light.svg">
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/readme-run-dark.svg">
  <img src="docs/assets/readme-run-light.svg" alt="A YAML manifest that describes the PokeAPI, a line labelled clyote run, and the first eight of the 1351 rows it wrote, with the columns name, _clyote_raw_id and _clyote_loaded_at." width="880">
</picture>

*Part of the bundled [PokeAPI manifest](sources/pokeapi/0.1.1/manifest.yaml), and the first rows a run wrote. The ids are shortened.*

## Highlights

- **The integration is a file.** Keep it in Git; a change to it is a pull request.
- **One executable, nothing to host.** No server and no database of its own. State and run history live in storage you own.
- **Extract, transform and enrich in one pipeline.** Rows land as they came. SQL and models write new tables beside them.
- **Databases too, or only their changes.** Whole tables, new rows, or every insert, update and delete by [change capture](docs/reference/change-capture.md) (experimental).
- **Made for AI agents.** An [MCP server](#use-it-from-an-ai-agent) lets an agent write the manifest and answer questions with your rows. It is read-only until you say otherwise.
- **It says why it stopped.** Every failure has a code that `clyote explain` describes offline, and [OpenTelemetry](docs/operations/observability.md) carries traces, metrics and logs.

## Install

On Linux (glibc 2.34 or later) and macOS with Apple silicon:

```sh
curl -fsSL https://github.com/clyote/clyote/releases/latest/download/install.sh | sh
```

Or with Homebrew: `brew install clyote/tap/clyote`. The script checks the SHA-256, puts one executable in `~/.local/bin` and [changes nothing else](docs/operations/install.md).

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

A pipeline has one block for each step. This one lands the rows, cleans them with SQL and asks a model about each:

```yaml
api_version: clyote/v1
kind: pipeline
id: tickets

extract:
  source:
    manifest: support
    secrets:
      api_token: env:SUPPORT_API_TOKEN   # the name of a variable, never the value
  destination:
    manifest: gcs
    config:
      bucket: example-bucket
      format: parquet
  streams:
    - name: tickets
      sync_mode: incremental
  output:
    write_mode: append_deduped

transform:
  tickets-transform:
    inputs:
      - stream: tickets
    outputs:
      tickets_clean:
        sql: sql/tickets_clean.sql       # SELECT id, body FROM tickets WHERE …
        primary_key:
          - id
        schema:
          type: object
          properties:
            id:
              type: integer
            body:
              type: string

enrich:
  tickets-enrich:
    input:
      stage: tickets-transform
      table: tickets_clean
    model:
      provider: vertex
      project: example-project
      location: us-central1
      name: gemini-2.5-flash
    budget:
      max_tokens: 2000000                # the stage stops here
    outputs:
      tickets_enriched:
        primary_key:
          - id
        operations:
          summary:
            kind: summary
            from: input.body
```

| Command | What it does with that file |
|---|---|
| `clyote validate pipeline tickets` | Checks it offline |
| `clyote sample tickets` | Reads one page and writes nothing |
| `clyote run tickets` | Loads the source, then runs the [`transform`](docs/operations/transform.md) stages |
| `clyote run tickets --with-enrich` | Also runs the [`enrich`](docs/operations/enrich.md) stages, which call a model. Experimental |
| `clyote run -s tickets.transform` | Runs one part alone, for [a job of its own](docs/operations/orchestrators.md#one-task-for-each-step) in Airflow, Dagster, Prefect or Argo |
| `clyote query tickets "SELECT …"` | Answers a question from the committed rows |
| `clyote status` | Shows the last runs |

The manifest that describes the API writes itself from a URL: `clyote create manifest support --url https://api.example.com/v1/tickets` finds the records, the pagination and the fields. The [authoring guide](docs/operations/create-a-manifest.md) covers the rest.

## Use it from an AI agent

```sh
clyote mcp install claude     # or codex, agy, opencode, vscode, copilot, cursor, gemini
```

The agent can read an API's documentation, write and test the manifest, and answer questions with SQL over the rows. The [server](docs/operations/mcp.md) only reads until you start it with `--allow-effects`. The rows it returns go to your agent's model, so mind personal data. Experimental.

## What is supported

The release archives, Homebrew and the container image hold every source and destination below, so using one takes no build.

| | Stable | Experimental |
|---|---|---|
| **[Sources](docs/reference/sources/README.md)** | HTTP APIs; [files](docs/reference/sources/files.md) in a local directory, GCS, S3 or Azure; PostgreSQL, MySQL, DuckDB | SQL Server, BigQuery, Google Sheets, GTFS Realtime |
| **[Destinations](docs/reference/destinations/README.md)** | Local directory, GCS, S3, Azure Blob Storage, BigQuery, PostgreSQL, MySQL, SQL Server, DuckDB | ClickHouse, Databricks, Snowflake, Redshift, Google Sheets, Pub/Sub, Kafka; Iceberg tables on object storage |

The two index pages also say what the tests ran against:

- **Tested**: the real engine or service.
- **Emulator-tested**: local emulators only, as for S3 and Azure Blob Storage.
- **Stand-ins only**: recording transports or loopback fakes.

[Delivery is at-least-once](docs/reference/delivery-guarantees.md): data and state are committed together, a run that stops resumes from the last commit, and the `*_deduped` write modes keep one row for each key. Clyote works in runs: it is not a streaming platform, a hosted service or a graphical tool.

## Documentation

| To | Read |
|---|---|
| Give a pipeline its keys | [Secret references](docs/operations/deployment-contract.md#secret-references) |
| Leave personal data out, or hash it | [Personal data](docs/operations/personal-data.md) |
| Schedule it | [Cloud Run](docs/operations/cloud-run-scheduling.md), [Kubernetes](docs/operations/kubernetes.md), [Docker Compose](docs/operations/docker-compose.md), [orchestrators](docs/operations/orchestrators.md), [dbt](docs/operations/dbt.md) |
| Watch it, and hear of a failure | [Observability](docs/operations/observability.md), [notifications](docs/operations/notify.md) |
| Look something up | [Commands](docs/reference/cli.md), [manifest](docs/reference/clyote-manifest.md), [all pages](docs/README.md) |
| Move from an earlier version | [Upgrading](docs/operations/upgrading.md), [changelog](CHANGELOG.md) |

## Contributing

Bugs, questions and ideas are welcome as [issues](https://github.com/clyote/clyote/issues); [CONTRIBUTING.md](CONTRIBUTING.md) explains how to build, test and open a pull request. Report a vulnerability [in private](SECURITY.md). The project is run as [GOVERNANCE.md](GOVERNANCE.md) says, under a [Code of Conduct](CODE_OF_CONDUCT.md).

Thank you to everyone who has contributed:

<a href="https://github.com/clyote/clyote/graphs/contributors">
  <img src="https://contrib.rocks/image?repo=clyote/clyote" alt="The people who contributed to Clyote">
</a>

## License

[Apache-2.0](LICENSE), with [third-party notices](docs/compatibility/THIRD_PARTY_NOTICES.md). Much of the code was written by AI coding agents, directed and reviewed by the maintainer: [how the project began](GOVERNANCE.md#history).
