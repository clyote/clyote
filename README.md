<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/clyote-logo-dark.svg">
    <img src="docs/assets/clyote-logo-light.svg" alt="Clyote" width="300">
  </picture>
</h1>

**Describe the API. Load the data.**

[![Gate workflow status](https://github.com/clyote/clyote-cli/actions/workflows/gate.yml/badge.svg?branch=main)](https://github.com/clyote/clyote-cli/actions/workflows/gate.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

Clyote is an open source command-line tool that loads data from APIs into storage you own. You describe the API in a YAML manifest: how to log in, how to page, where the records are. `clyote run` does the rest and exits, so it runs in cron, Kubernetes, Cloud Run or any scheduler you already have. It also reads databases and files.

<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="docs/assets/readme-run-phone-dark.svg">
  <source media="(max-width: 600px)" srcset="docs/assets/readme-run-phone-light.svg">
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/readme-run-dark.svg">
  <img src="docs/assets/readme-run-light.svg" alt="A YAML manifest that describes the PokeAPI, a line labelled clyote run, and the first eight of the 1351 rows it wrote, with the columns name, _clyote_raw_id and _clyote_loaded_at." width="880">
</picture>

*Part of the bundled [PokeAPI manifest](sources/pokeapi/0.1.0/manifest.yaml), and the first rows a run of Clyote 0.2.0 wrote. The ids are shortened.*

- **The integration is a file.** Keep it in Git; a change to it is a pull request.
- **One executable, nothing to host.** No server and no database of its own. State and run history live in storage you own.
- **It says why it stopped.** A failed command prints a diagnostic code that `clyote explain` describes offline. Each run leaves a run record, and telemetry goes out over OpenTelemetry.
- **An agent can write the manifest.** `clyote mcp` is a [Model Context Protocol](docs/operations/mcp.md) server that drafts, validates and tests manifests. It starts in read-only mode.

## Quickstart

Load the public PokeAPI list of Pokémon, then read back one record. You need no credentials or cloud account.

### Install

On Linux, take the tarball of a [release](https://github.com/clyote/clyote-cli/releases). It holds one executable, `clyote`.

```bash
VERSION=0.3.0   # the version of the release you chose
ARCH=amd64      # or arm64
file="clyote-$VERSION-linux-$ARCH.tar.gz"
curl -fsSLO "https://github.com/clyote/clyote-cli/releases/download/v$VERSION/$file"
curl -fsSLO "https://github.com/clyote/clyote-cli/releases/download/v$VERSION/$file.sha256"
sha256sum -c "$file.sha256" && tar -xzf "$file"
export PATH="$PWD:$PATH"
```

On another platform, or to add [features](docs/operations/build-features.md), build it from source with Rust (`rust-toolchain.toml` pins 1.98.1).

```sh
git clone https://github.com/clyote/clyote-cli.git
cd clyote-cli
cargo build --release --locked -p clyote
export PATH="$PWD/target/release:$PATH"
```

There is also a signed container image, `ghcr.io/clyote/clyote`. The tag `X.Y.Z` starts `clyote` and `X.Y.Z-ops` starts `clyote-ops`; both hold every command, and there is no `latest` tag. [Verify the image](docs/operations/release.md#verify-a-published-image) before you pin it.

### Run it

Steps 1 and 2 work offline. Steps 3 and 4 contact `pokeapi.co`. Each run replaces the full list.

```sh
mkdir -p target/quickstart && cd target/quickstart

# 1. Create a pipeline from the bundled PokeAPI manifest.
clyote pipeline create --pipeline pokeapi-local --source pokeapi \
  --destination local --destination-value path=data --destination-value format=parquet \
  --write-mode overwrite --yes

# 2. Validate the pipeline offline.
clyote validate --pipeline pipelines/pokeapi-local/pipeline.yaml

# 3. Read a sample page and discard it.
clyote dry-run --pipeline pipelines/pokeapi-local/pipeline.yaml

# 4. Load the list.
clyote run --pipeline pipelines/pokeapi-local/pipeline.yaml
```

Look for `Pipeline is valid (1 selected stream(s)).` in step 2 and `Run <id>: succeeded` in step 4. When a command stops with a diagnostic code, standard error shows the next step under it, and `clyote explain <code>` says more.

The [local store](docs/operations/run-locally.md) at `pipelines/pokeapi-local/data` holds Parquet objects, state and run history. Read the committed data with `clyote ops export`:

```sh
clyote ops export --pipeline pipelines/pokeapi-local/pipeline.yaml --jsonl --max-records 1
```

For [Bulbasaur](https://pokeapi.co/api/v2/pokemon?limit=1), look for this record in the `_clyote_record_json` field.

```json
{"name":"bulbasaur","url":"https://pokeapi.co/api/v2/pokemon/1/"}
```

Next: [write a manifest from an API’s documentation](docs/operations/connector-from-documentation.md) or [schedule a job](docs/operations/orchestrators.md).

## How it works

<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="docs/assets/run-flow-phone-dark.svg">
  <source media="(max-width: 600px)" srcset="docs/assets/run-flow-phone-light.svg">
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/run-flow-dark.svg">
  <img src="docs/assets/run-flow-light.svg" alt="Source, extract, stage, check, commit, destination. Records are staged where no reader sees them, and one write commits data and state together. A run that stops before the commit leaves the previous commit in place." width="880">
</picture>

For [local directories and GCS](docs/reference/delivery-guarantees.md#what-a-commit-makes-visible), one write to a commit pointer publishes the data and its state together. If an incremental job stops before that write, readers following the pointer still see the previous commit, and the next run resumes from the last committed cursor. Other destinations commit in their own way; the same page says how.

- **[Delivery is at-least-once](docs/reference/delivery-guarantees.md#delivery-is-at-least-once).** With `append`, a replay can leave duplicate rows. The `*_deduped` write modes remove them by key.
- **An unknown outcome is reported as unknown.** If Clyote loses the acknowledgement and cannot confirm the write, it reports [`commit_outcome_unknown`](docs/reference/delivery-guarantees.md#a-commit-whose-outcome-is-unknown). Check `clyote status` before retrying.
- **Every row keeps its record.** The [output contract](docs/reference/output-contract.md) gives every table and file row the full record in `_clyote_record_json` alongside the `_clyote_*` control columns.

## What is supported

<a id="sources"></a>

**The default build**, which the tarballs and images hold, reads HTTP APIs and writes to GCS, a local directory or `devnull`, which discards records. Everything else is a [Cargo feature](docs/operations/build-features.md) you add when you build from source.

| | Default build | With a feature |
|---|---|---|
| **[Destinations](docs/reference/destinations/README.md)**, stable | GCS, local directory, `devnull` | S3, Azure Blob Storage, BigQuery, DuckDB, PostgreSQL, MySQL, SQL Server |
| **Destinations**, experimental | none | ClickHouse, Databricks, Snowflake, Redshift, Google Sheets, Pub/Sub, Kafka; Iceberg tables on object storage |
| **[Sources](docs/reference/sources/README.md)** | HTTP APIs, and [files](docs/reference/sources/files.md) in a local directory or GCS | PostgreSQL, MySQL, SQL Server, BigQuery, DuckDB, Google Sheets; files in S3 and Azure. The index marks the experimental ones |

`clyote destination list` shows what your build holds. The index pages state two separate facts for each type:

- **Evidence** is what the tests ran against. **Tested** means the real engine or service. **Emulator-tested** means local emulators only, as for S3 and Azure Blob Storage. **Stand-ins only** means recording transports or loopback fakes, as for every experimental destination in the table except Iceberg.
- **Stability** says whether it may change. **Experimental** features may, and `clyote validate` prints a notice for a Pipeline that uses one.

Check the [delivery guarantees and known gaps](docs/reference/delivery-guarantees.md) for your destination.

## What Clyote does not do

- **It is not a scheduler.** A run reads, commits and exits. `clyote serve` answers authenticated on-demand run requests for a Cloud Run Service; it does not keep a schedule.
- **It is not a streaming platform.** It works in runs, and a run may be short and frequent.
- **It is not a hosted service or a graphical tool.** It is a command and a set of files you version.
- **It does not transform while it loads.** `clyote run` lands the source’s records as they came. Shaping them is a separate, optional step.
- **It does not ship binaries for macOS or Windows.** Releases carry Linux `amd64` and `arm64`. Build from source for another platform.

## Optional tools

`clyote run` alone is a complete load. The same executable holds four more tools that work on what it committed:

| Command | What it does |
|---|---|
| [`clyote transform`](docs/operations/transform.md) | Transforms committed rows with SQL |
| [`clyote enrich`](docs/operations/enrich.md) | Enriches rows with billed Vertex AI calls (experimental) |
| [`clyote ops`](docs/reference/cli.md) | Exports data and maintains the store |
| [`clyote mcp`](docs/operations/mcp.md) | Serves Clyote to an AI agent, read-only unless you start it with `--allow-effects` |

The names `clyote-transform`, `clyote-enrich`, `clyote-ops` and `clyote-mcp` are links to the same file, and a build can leave any of the four out ([how](docs/reference/cli.md#commands-of-the-other-surfaces)).

## Documentation and feedback

[Browse the documentation](docs/README.md), read the [changelog](CHANGELOG.md) or [upgrade from an earlier release](docs/operations/upgrading.md).

- **Questions and bugs:** open an [issue](https://github.com/clyote/clyote-cli/issues). Choose the template that fits.
- **Contributions:** [CONTRIBUTING.md](CONTRIBUTING.md) explains how to build, test and open a pull request. Commits carry a `Signed-off-by` line under the [Developer Certificate of Origin](https://developercertificate.org/); there is no CLA.
- **Security:** [report vulnerabilities privately](SECURITY.md); do not open an issue.
- **How the project is run:** [GOVERNANCE.md](GOVERNANCE.md) and the [Code of Conduct](CODE_OF_CONDUCT.md).

## History

The first release under the name Clyote is `v0.2.0`. Earlier versions had another name and a separate repository, kept only as history. Clyote does not read data they wrote; [Upgrading](docs/operations/upgrading.md) says what happens when it meets some.

The history of this repository begins at the 0.1.3 release. Earlier history was kept private because it included internal planning notes and imported third-party connector manifests whose licences do not all allow redistribution. I directed and reviewed extensive work by AI coding agents and checked the results with the test suites, emulator runs and database runs listed in the [changelog](CHANGELOG.md).

[Apache-2.0](LICENSE) · [Third-party notices](docs/compatibility/THIRD_PARTY_NOTICES.md)
