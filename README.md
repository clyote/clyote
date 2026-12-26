<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/clyote-logo-dark.svg">
    <img src="docs/assets/clyote-logo-light.svg" alt="Clyote" width="300">
  </picture>
</h1>

<p align="center"><strong>Describe the source. Load the data.</strong></p>

<p align="center">
  <a href="https://github.com/clyote/clyote/actions/workflows/gate.yml"><img src="https://img.shields.io/github/actions/workflow/status/clyote/clyote/gate.yml?branch=main&label=tests" alt="Tests on main"></a>
  <a href="https://github.com/clyote/clyote/releases/latest"><img src="https://img.shields.io/github/v/release/clyote/clyote?color=6b46f0" alt="Latest release"></a>
  <a href="https://crates.io/crates/clyote"><img src="https://img.shields.io/crates/v/clyote?color=6b46f0" alt="Version on crates.io"></a>
  <a href="rust-toolchain.toml"><img src="https://img.shields.io/crates/msrv/clyote?label=rust&logo=rust&color=6b46f0" alt="Written in Rust: the version it needs"></a>
  <a href="docs/operations/mcp.md"><img src="https://img.shields.io/badge/MCP-server-6b46f0" alt="Has an MCP server"></a>
  <a href="https://scorecard.dev/viewer/?uri=github.com/clyote/clyote"><img src="https://api.scorecard.dev/projects/github.com/clyote/clyote/badge" alt="OpenSSF Scorecard"></a>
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
  <img src="docs/assets/readme-run-light.svg" alt="A YAML pipeline that reads the issues of the GitHub repository rust-lang/log, a line labelled clyote run, and eight of the 755 rows it loaded, with the columns number, state and title." width="880">
</picture>

*The pipeline of the [quickstart](#quickstart) and some of the rows it loaded on 2026-12-23.*

## Highlights

- **The integration is a file.** Keep it in Git; a change to it is a pull request.
- **One executable, nothing to host.** No server and no database of its own. State and run history live in storage you own.
- **One place for your jobs, when you want it.** A bucket or PostgreSQL can hold the [project you publish](docs/operations/clyote-config-outside-image.md#publish-a-version) and the [control records](docs/reference/destinations/README.md#control-records-in-another-place) of your runs (experimental).
- **Extract, transform and enrich in one pipeline.** Rows land as they came. SQL and models write new tables beside them.
- **Databases too, or only their changes.** Whole tables, new rows, or every insert, update and delete by [change capture](docs/reference/change-capture.md) (experimental).
- **Made for AI agents.** An [MCP server](#use-it-from-an-ai-agent) lets an agent write the manifest and answer questions with your rows. It is read-only until you say otherwise.
- **It says why it stopped.** Every failure has a code that `clyote explain` describes offline, and [OpenTelemetry](docs/operations/observability.md) carries traces, metrics and logs.

## Install

On Linux (glibc 2.34 or later) and macOS with Apple silicon:

```sh
curl -fsSL https://clyote.com/install.sh | sh
```

Or with Homebrew: `brew install clyote/tap/clyote`. The script checks the SHA-256, puts one executable in `~/.local/bin` and [changes nothing else](docs/operations/install.md).

<details>
<summary>Other ways: archive, container image, from source</summary>

- **Archive.** Take the one for your platform from a [release](https://github.com/clyote/clyote/releases), check it with its `.sha256` file and unpack it.
- **Container image.** `ghcr.io/clyote/clyote:X.Y.Z`, signed; there is no `latest` tag. [Verify it](docs/operations/release.md#verify-a-published-image) before you pin it.
- **From source,** with Rust (`rust-toolchain.toml` pins 1.98.1): `cargo install --locked clyote`, from [crates.io](https://crates.io/crates/clyote). It compiles every source and destination but DuckDB, which needs its C++ library, and takes a long time: a smaller build took 48 minutes on a machine with 2 cores. This is also how you [add features](docs/operations/build-features.md).

</details>

## Quickstart

Load the issues and pull requests of a GitHub repository. Public ones need no account and no token.

```sh
mkdir -p target/quickstart && cd target/quickstart

# 1. Create a pipeline. The published GitHub manifest is downloaded into the project.
clyote create pipeline github-issues --source github \
  --source-value owner=rust-lang --source-value 'repositories=["log"]' \
  --stream issues:incremental --write-mode append_deduped \
  --destination local --destination-value format=parquet --yes

# 2. Read one page. Nothing is written.
clyote sample github-issues

# 3. Load them all.
clyote run github-issues
```

Step 2 shows the first rows and step 3 what it loaded:

```text
  issues: 755 records, 8 pages, 7 s
Run 5a24622a: succeeded
  ✓ issues       755 rows
  ✓ Finished     in 7.6 s. Destination: local data/github-issues

  Next: clyote export github-issues --max-records 10
```

Run step 3 again and it asks GitHub only for what changed since: here one row in 0.6 seconds, and still one row for each issue. Then ask the rows a question:

```sh
clyote query github-issues "SELECT number, title FROM issues
  WHERE state = 'open' AND NOT is_pull_request
  ORDER BY comments DESC LIMIT 5"
```

Each row also keeps its whole record as JSON. The rows are plain Parquet files in `data/github-issues/issues/`, which [any tool reads](docs/reference/destinations/local.md#where-the-files-are); the state and the run history are in `control/github-issues/`, and `clyote export --out DIR` writes the rows anywhere else. Without a token GitHub answers 60 requests an hour, and this load takes 8. When a command stops, it says why and what to do next, and `clyote explain <code>` says more.

These APIs are ready to use, by their name after `--source`:

| Source | Reads | Stability |
|---|---|---|
| [`github`](https://github.com/clyote/clyote-sources/tree/main/github) | Repositories, and the issues, pull requests, commits and releases of those you name | Experimental |
| [`google-ads`](https://github.com/clyote/clyote-sources/tree/main/google-ads) | The account, campaigns, ad groups and ads of one Google Ads account, and daily numbers, with a service account | Experimental |
| [`google-analytics`](https://github.com/clyote/clyote-sources/tree/main/google-analytics) | Six daily reports of one Google Analytics 4 property, with a service account | Experimental |
| [`hubspot`](https://github.com/clyote/clyote-sources/tree/main/hubspot) | Contacts, companies, deals and owners | Experimental |
| [`jira`](https://github.com/clyote/clyote-sources/tree/main/jira) | Issues, projects, users, fields and statuses of a Jira Cloud site | Experimental |
| [`meta-ads`](https://github.com/clyote/clyote-sources/tree/main/meta-ads) | Campaigns, ad sets, ads, creatives and daily insights by ad of one Meta ad account | Experimental |
| [`notion`](https://github.com/clyote/clyote-sources/tree/main/notion) | Data source rows, pages, data sources and users of a Notion workspace | Experimental |
| [`pokeapi`](https://github.com/clyote/clyote-sources/tree/main/pokeapi) | The public list of Pokémon, with no account | Stable |
| [`salesforce`](https://github.com/clyote/clyote-sources/tree/main/salesforce) | Accounts, contacts, leads, opportunities, cases and users | Experimental |
| [`shopify`](https://github.com/clyote/clyote-sources/tree/main/shopify) | Orders, customers, products, variants, inventory items and locations of your store | Experimental |
| [`slack`](https://github.com/clyote/clyote-sources/tree/main/slack) | Channels, users and channel messages of a workspace | Experimental |
| [`stripe`](https://github.com/clyote/clyote-sources/tree/main/stripe) | Customers, charges, invoices, subscriptions and refunds | Experimental |
| [`zendesk`](https://github.com/clyote/clyote-sources/tree/main/zendesk) | Tickets, users, organizations, ticket metrics and satisfaction ratings | Experimental |

Experimental means not proven against the live service, above all the signing in: for `github`, what is not proven is reading with a token. Their manifests are not inside the program: they are published in [clyote-sources](https://github.com/clyote/clyote-sources), and `--source <name>` or `clyote create manifest <name>` downloads the one you name into your project, checked by size and SHA-256. `clyote list manifests` prints every published API. For your own API, run `clyote create pipeline <name>` with no options: it asks where the API is and where the data goes.

## One file, from the API to the table

A pipeline has one block for each step. This one loads the issues into a bucket, cleans them with SQL and asks a model what each is about:

```yaml
api_version: clyote/v1
kind: pipeline
id: github-issues

extract:
  source:
    manifest: github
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
      location: us-central1
      name: gemini-2.5-flash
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
| `clyote sample github-issues` | Reads one page and writes nothing |
| `clyote run github-issues` | Loads the source, then runs the [`transform`](docs/operations/transform.md) stages |
| `clyote run github-issues --with-enrich` | Also runs the [`enrich`](docs/operations/enrich.md) stages, which call a model. Experimental |
| `clyote run -s github-issues.transform` | Runs one part alone, for [a job of its own](docs/operations/orchestrators.md#one-task-for-each-step) in Airflow, Dagster, Prefect or Argo |
| `clyote query github-issues "SELECT …"` | Answers a question from the committed rows |
| `clyote status` | Shows the last run |

The manifest that describes an API writes itself from a URL: `clyote create manifest shop --url https://api.example.com/v1/orders` finds the records, the pagination and the fields. The [authoring guide](docs/operations/create-a-manifest.md) covers the rest.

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
| Give a pipeline its keys | [`.env`, secret stores and expiry dates](docs/operations/pipeline-keys.md) |
| Leave personal data out, or hash it | [Personal data](docs/operations/personal-data.md) |
| Schedule it | [Cloud Run](docs/operations/cloud-run-scheduling.md), [Kubernetes](docs/operations/kubernetes.md), [Docker Compose](docs/operations/docker-compose.md), [orchestrators](docs/operations/orchestrators.md), [dbt](docs/operations/dbt.md) |
| Watch it, and hear of a failure | [Observability](docs/operations/observability.md), [notifications](docs/operations/notify.md) |
| Look something up | [Commands](docs/reference/cli.md), [manifest](docs/reference/clyote-manifest.md), [all pages](docs/README.md) |
| Move to a newer version | [Upgrading](docs/operations/upgrading.md), [changelog](CHANGELOG.md) |

## Contributing

Ask a question or share an idea in [Discussions](https://github.com/clyote/clyote/discussions), and report a bug as an [issue](https://github.com/clyote/clyote/issues/new/choose); [CONTRIBUTING.md](CONTRIBUTING.md) explains how to build, test and open a pull request. Report a vulnerability [in private](SECURITY.md). The project is run as [GOVERNANCE.md](GOVERNANCE.md) says, under a [Code of Conduct](CODE_OF_CONDUCT.md).

Thank you to everyone who has contributed:

<a href="https://github.com/clyote/clyote/graphs/contributors">
  <img src="https://contrib.rocks/image?repo=clyote/clyote" alt="The people who contributed to Clyote">
</a>

## License

[Apache-2.0](LICENSE), with [third-party notices](docs/compatibility/THIRD_PARTY_NOTICES.md). Much of the code was written by AI coding agents, directed and reviewed by the maintainer: [how the project began](GOVERNANCE.md#history).
