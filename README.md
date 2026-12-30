<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/clyote/clyote/main/docs/assets/clyote-logo-dark.svg">
    <img src="https://raw.githubusercontent.com/clyote/clyote/main/docs/assets/clyote-logo-light.svg" alt="Clyote" width="300">
  </picture>
</h1>

<p align="center"><strong>Describe the source. Load the data.</strong></p>

<p align="center">
  <a href="https://github.com/clyote/clyote/actions/workflows/gate.yml"><img src="https://img.shields.io/github/actions/workflow/status/clyote/clyote/gate.yml?branch=main&label=tests" alt="Tests on main"></a>
  <a href="https://github.com/clyote/clyote/releases/latest"><img src="https://img.shields.io/github/v/release/clyote/clyote?color=6b46f0" alt="Latest release"></a>
  <a href="https://crates.io/crates/clyote"><img src="https://img.shields.io/crates/v/clyote?color=6b46f0" alt="Version on crates.io"></a>
  <a href="https://github.com/clyote/clyote/blob/main/rust-toolchain.toml"><img src="https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2Fclyote%2Fclyote%2Fmain%2FCargo.toml&query=%24.workspace.package.rust-version&label=rust&logo=rust&color=6b46f0" alt="Written in Rust: the version it needs"></a>
  <a href="https://github.com/clyote/clyote/blob/main/docs/operations/mcp.md"><img src="https://img.shields.io/badge/MCP-server-6b46f0" alt="Has an MCP server"></a>
  <a href="https://scorecard.dev/viewer/?uri=github.com/clyote/clyote"><img src="https://api.scorecard.dev/projects/github.com/clyote/clyote/badge" alt="OpenSSF Scorecard"></a>
  <a href="https://www.bestpractices.dev/projects/18802"><img src="https://www.bestpractices.dev/projects/18802/badge" alt="OpenSSF Best Practices"></a>
  <a href="https://github.com/clyote/clyote/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue.svg" alt="License: Apache-2.0"></a>
</p>

<p align="center">
  <a href="#install">Install</a> ·
  <a href="#quickstart">Quickstart</a> ·
  <a href="https://github.com/clyote/clyote/blob/main/docs/README.md">Documentation</a> ·
  <a href="https://github.com/clyote/clyote/blob/main/docs/reference/sources/README.md">Sources</a> ·
  <a href="https://github.com/clyote/clyote/blob/main/docs/reference/destinations/README.md">Destinations</a> ·
  <a href="https://github.com/clyote/clyote/blob/main/CHANGELOG.md">Changelog</a>
</p>

Clyote is a command-line tool, written in Rust, that loads data from APIs, databases and files into storage you own, and follows the inserts, updates and deletes of a database (CDC, experimental). Then `transform` makes new tables with SQL, and `enrich` classifies, summarises or transcribes rows with a model (experimental). One YAML file describes it all; one command runs it and exits, in cron, Kubernetes, Cloud Run or any scheduler you already have. An AI agent can write the source and the pipeline, and answer your questions about the data (experimental).

<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/clyote/clyote/main/docs/assets/readme-run-phone-dark.svg">
  <source media="(max-width: 600px)" srcset="https://raw.githubusercontent.com/clyote/clyote/main/docs/assets/readme-run-phone-light.svg">
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/clyote/clyote/main/docs/assets/readme-run-dark.svg">
  <img src="https://raw.githubusercontent.com/clyote/clyote/main/docs/assets/readme-run-light.svg" alt="A YAML pipeline that reads the issues of the GitHub repository rust-lang/log, a line labelled clyote run pipeline, and eight of the 755 rows it loaded, with the columns number, state and title." width="880">
</picture>

*The pipeline of the [quickstart](#quickstart) and some of the rows it loaded on 2026-12-23.*

## Highlights

- **Made for AI agents.** Through its [MCP server](#use-it-from-an-ai-agent) an agent writes the source, writes the pipeline and answers your questions about the data, from a sample first and from the loaded tables later. It is read-only until you say otherwise. Experimental.
- **Extract, transform and enrich in one pipeline.** Rows land as they came. SQL and models (experimental) write new tables beside them.
- **Web pages, ready for search (RAG).** Read a page whole, turn its HTML into Markdown and split it into chunks, in the same SQL as your other tables: [how to](https://github.com/clyote/clyote/blob/main/docs/operations/rag-web-pages.md). Experimental.
- **Databases too, or only their changes.** Whole tables, new rows, or every insert, update and delete by [change capture](https://github.com/clyote/clyote/blob/main/docs/reference/change-capture.md) (experimental).
- **The integration is a file.** Keep it in Git; a change to it is a pull request.
- **One executable, nothing to host.** No server and no database of its own. State and run history live in storage you own.
- **One place for your jobs, when you want it.** A bucket or PostgreSQL can hold the [project you publish](https://github.com/clyote/clyote/blob/main/docs/operations/clyote-config-outside-image.md#publish-a-version) and the [control records](https://github.com/clyote/clyote/blob/main/docs/reference/destinations/README.md#control-records-in-another-place) of your runs (experimental).
- **It says why it stopped.** Every failure has a code that `clyote explain` describes offline, and [OpenTelemetry](https://github.com/clyote/clyote/blob/main/docs/operations/observability.md) carries traces, metrics and logs.

## Install

On Linux (glibc 2.34 or later) and macOS with Apple silicon:

```sh
curl -fsSL https://clyote.com/install.sh | sh
```

Or with Homebrew: `brew install clyote/tap/clyote`. The script checks the SHA-256, puts one executable in `~/.local/bin` and [changes nothing else](https://github.com/clyote/clyote/blob/main/docs/operations/install.md).

<details>
<summary>Other ways: archive, container image, from source</summary>

- **Archive.** Take the one for your platform from a [release](https://github.com/clyote/clyote/releases), check it with its `.sha256` file and unpack it.
- **Container image.** `ghcr.io/clyote/clyote:X.Y.Z`, signed; there is no `latest` tag. [Verify it](https://github.com/clyote/clyote/blob/main/docs/operations/release.md#verify-a-published-image) before you pin it.
- **From source,** with Rust (`rust-toolchain.toml` pins 1.98.1): `cargo install --locked clyote`, from [crates.io](https://crates.io/crates/clyote). It compiles every source and destination but DuckDB, which needs its C++ library, and takes a long time: a smaller build took 48 minutes on a machine with 2 cores. This is also how you [add features](https://github.com/clyote/clyote/blob/main/docs/operations/build-features.md).

</details>

## Quickstart

Load the issues and pull requests of a GitHub repository. Public ones need no account and no token.

```sh
mkdir -p target/quickstart && cd target/quickstart

# 1. Create a pipeline in this folder. The published GitHub manifest is downloaded into it.
clyote create pipeline github-issues --source github \
  --source-value owner=rust-lang --source-value 'repositories=["log"]' \
  --stream issues:incremental --write-mode append_deduped \
  --destination local --destination-value format=parquet --dir . --yes

# 2. Read one page and see the rows. The destination is not touched.
clyote run pipeline github-issues --sample

# 3. Load them all.
clyote run pipeline github-issues
```

Step 2 shows the first rows and keeps them on this machine, to query before you load anything (`--no-keep` keeps nothing). Step 3 says what it loaded:

```text
  issues: 756 records, 8 pages, 10 s
Run f5b3f319: succeeded
  ✓ issues       756 rows
  ✓ Finished     in 10.4 s. Destination: local data/raw/github

  Next: clyote query pipeline github-issues
```

Run step 3 again and it asks GitHub only for what changed since: here it read one row, and the table still holds one row for each issue. Then ask the rows a question:

```sh
clyote query pipeline github-issues "SELECT number, title FROM raw.issues
  WHERE state = 'open' AND NOT is_pull_request
  ORDER BY comments DESC LIMIT 5"
```

Each row also keeps its whole record as JSON. The rows are plain Parquet files in `data/raw/github/issues/` (a folder for each source), which [any tool reads](https://github.com/clyote/clyote/blob/main/docs/reference/destinations/local.md#where-the-files-are); the state and the run history are in `_clyote/control/github-issues/`, and `clyote export pipeline github-issues --out DIR` writes the rows anywhere else. Without a token GitHub answers 60 requests an hour, and this load takes 8. When a command stops, it says why and what to do next, and `clyote explain <code>` says more.

Clyote reads eight kinds of sources: HTTP APIs, PostgreSQL, MySQL, SQL Server, BigQuery, DuckDB, files and Google Sheets. For many APIs there is a manifest ready to use by its name after `--source`, such as `github`, `stripe` or `salesforce`: [ready sources](https://clyote.com/docs/reference/ready-sources/) says what each one reads, and `clyote list sources` prints them. These manifests are not inside the program: they are published in [clyote-sources](https://github.com/clyote/clyote-sources), and `clyote create pipeline <name> --source <id>` brings the one you name into your project, checked by size and SHA-256. Most are experimental, which means not proven against the live service, above all the signing in: for `github`, what is not proven is reading with a token. For your own API, run `clyote create pipeline <name>` with no options: it asks where the API is and where the data goes. A source that asks for no value loads in one command, `clyote run source pokeapi`.

## One file, from the API to the table

A pipeline has one block for each step. This one loads the issues into a bucket, cleans them with SQL and asks a model what each is about:

```yaml
api_version: clyote/v1
kind: pipeline
id: github-issues

extract:
  source:
    manifest: official:github@0.1.0
    config:
      owner: rust-lang
      repositories:
        - log
      auth_mode: token
    secrets:
      token: env:GITHUB_TOKEN            # the name of a variable, never the value
  destination:
    manifest: gcs
    config:
      bucket: example-bucket
      format: parquet
  streams:
    - name: issues
      sync_mode: incremental
  output:
    write_mode: append_deduped

transform:
  issues-transform:
    inputs:
      - stream: issues
    outputs:
      issues_clean:
        sql: sql/issues_clean.sql        # SELECT id, title FROM issues WHERE NOT is_pull_request
        primary_key:
          - id
        schema:
          type: object
          properties:
            id:
              type: integer
            title:
              type: string

enrich:
  issues-enrich:
    input:
      stage: issues-transform
      table: issues_clean
    model:
      provider: vertex
      project: example-project
      location: global
      name: gemini-3.5-flash-lite
    budget:
      max_tokens: 2000000                # the stage stops here
    outputs:
      issues_enriched:
        primary_key:
          - id
        operations:
          kind:
            kind: classification
            from: input.title
            taxonomy:
              name: issue_kind
              version: 1
            labels:
              - id: bug
                description: Something does not work.
              - id: feature
                description: A request for something new.
              - id: question
                description: Someone asks how to do something.
```

| Command | What it does with that file |
|---|---|
| `clyote validate pipeline github-issues` | Checks it offline |
| `clyote run pipeline github-issues --sample` | Reads one page and keeps it on this machine to query. The destination is not touched |
| `clyote run pipeline github-issues` | Loads the source, then runs the [`transform`](https://github.com/clyote/clyote/blob/main/docs/operations/transform.md) stages |
| `clyote run pipeline github-issues --with-enrich` | Also runs the [`enrich`](https://github.com/clyote/clyote/blob/main/docs/operations/enrich.md) stages, which call a model. Experimental |
| `clyote run pipeline github-issues.transform` | Runs one part alone, for [a job of its own](https://github.com/clyote/clyote/blob/main/docs/operations/orchestrators.md#one-task-for-each-step) in Airflow, Dagster, Prefect or Argo |
| `clyote query pipeline github-issues` | Lists the tables: `raw.`, `transformed.` and `enriched.` |
| `clyote query pipeline github-issues "SELECT …"` | Answers a question from the committed rows |
| `clyote status pipeline github-issues` | Shows the last run |

The manifest that describes an API writes itself from a URL: `clyote create source shop --url https://api.example.com/v1/orders` finds the records, the pagination and the fields. The [authoring guide](https://github.com/clyote/clyote/blob/main/docs/operations/create-a-manifest.md) covers the rest.

## Use it from an AI agent

```sh
clyote mcp install claude     # or codex, agy, opencode, vscode, copilot, cursor, gemini
```

Then ask in your own words, one step after the other:

| Step | What you ask | What the agent does |
|---|---|---|
| Write the source | "Read the documentation of this API and make a source for its orders." | Drafts the file that describes the API, with `create_source` |
| Write the pipeline | "Load those orders into a folder on this machine." | Connects the source to a destination, with `create_pipeline` |
| Try it on a sample | "Read a few orders. Which fields come back empty?" | Reads a few pages with `sample`, and writes nothing to the destination |
| Load it | "Load all of them." | Runs the pipeline with `run` |
| Ask the data | "How many orders do we have in each status?" | Runs SQL with `query` over the loaded tables |

The [server](https://github.com/clyote/clyote/blob/main/docs/operations/mcp.md) only reads until you start it with `--allow-effects`: it drafts and plans, reads samples and answers from what is loaded, and saving through its tools and loading need the option. `query` reads what was loaded into a local folder, Cloud Storage, S3, Azure Blob Storage, a DuckDB file or PostgreSQL, and, with `sample`, a kept sample. The rows it returns go to your agent's model, so mind personal data. Experimental.

## What is supported

The release archives, Homebrew and the container image hold every source and destination below, so using one takes no build.

| | Stable | Experimental |
|---|---|---|
| **[Sources](https://github.com/clyote/clyote/blob/main/docs/reference/sources/README.md)** | HTTP APIs; [files](https://github.com/clyote/clyote/blob/main/docs/reference/sources/files.md) in a local directory, GCS, S3 or Azure; PostgreSQL, MySQL, DuckDB | SQL Server, BigQuery, Google Sheets, GTFS Realtime |
| **[Destinations](https://github.com/clyote/clyote/blob/main/docs/reference/destinations/README.md)** | Local directory, GCS, S3, Azure Blob Storage, BigQuery, PostgreSQL, MySQL, SQL Server, DuckDB | ClickHouse, Databricks, Snowflake, Redshift, Google Sheets, Pub/Sub, Kafka; Iceberg tables on object storage |

The two index pages also say what the tests ran against:

- **Tested**: the real engine or service.
- **Emulator-tested**: local emulators only, as for S3 and Azure Blob Storage.
- **Stand-ins only**: recording transports or loopback fakes.

[Delivery is at-least-once](https://github.com/clyote/clyote/blob/main/docs/reference/delivery-guarantees.md): data and state are committed together, a run that stops resumes from the last commit, and the `*_deduped` write modes keep one row for each key. Clyote works in runs: it is not a streaming platform, a hosted service or a graphical tool.

## Documentation

| To | Read |
|---|---|
| Give a pipeline its keys | [`.env`, secret stores and expiry dates](https://github.com/clyote/clyote/blob/main/docs/operations/pipeline-keys.md) |
| Leave personal data out, or hash it | [Personal data](https://github.com/clyote/clyote/blob/main/docs/operations/personal-data.md) |
| Schedule it | [Cloud Run](https://github.com/clyote/clyote/blob/main/docs/operations/cloud-run-scheduling.md), [Kubernetes](https://github.com/clyote/clyote/blob/main/docs/operations/kubernetes.md), [Docker Compose](https://github.com/clyote/clyote/blob/main/docs/operations/docker-compose.md), [orchestrators](https://github.com/clyote/clyote/blob/main/docs/operations/orchestrators.md), [dbt](https://github.com/clyote/clyote/blob/main/docs/operations/dbt.md) |
| Watch it, and hear of a failure | [Observability](https://github.com/clyote/clyote/blob/main/docs/operations/observability.md), [notifications](https://github.com/clyote/clyote/blob/main/docs/operations/notify.md) |
| Look something up | [Commands](https://github.com/clyote/clyote/blob/main/docs/reference/cli.md), [manifest](https://github.com/clyote/clyote/blob/main/docs/reference/clyote-manifest.md), [all pages](https://github.com/clyote/clyote/blob/main/docs/README.md) |
| Move to a newer version | [Upgrading](https://github.com/clyote/clyote/blob/main/docs/operations/upgrading.md), [changelog](https://github.com/clyote/clyote/blob/main/CHANGELOG.md) |

## Contributing

Ask a question or share an idea in [Discussions](https://github.com/clyote/clyote/discussions), and report a bug as an [issue](https://github.com/clyote/clyote/issues/new/choose); [CONTRIBUTING.md](https://github.com/clyote/clyote/blob/main/CONTRIBUTING.md) explains how to build, test and open a pull request. Report a vulnerability [in private](https://github.com/clyote/clyote/blob/main/SECURITY.md). The project is run as [GOVERNANCE.md](https://github.com/clyote/clyote/blob/main/GOVERNANCE.md) says, under a [Code of Conduct](https://github.com/clyote/clyote/blob/main/CODE_OF_CONDUCT.md).

Thank you to everyone who has contributed:

<a href="https://github.com/clyote/clyote/graphs/contributors">
  <img src="https://contrib.rocks/image?repo=clyote/clyote" alt="The people who contributed to Clyote">
</a>

## License

[Apache-2.0](https://github.com/clyote/clyote/blob/main/LICENSE), with [third-party notices](https://github.com/clyote/clyote/blob/main/docs/compatibility/THIRD_PARTY_NOTICES.md). Much of the code was written by AI coding agents, directed and reviewed by the maintainer: [how the project began](https://github.com/clyote/clyote/blob/main/GOVERNANCE.md#history).
