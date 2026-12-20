<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/clyote-banner-dark.svg">
    <img src="docs/assets/clyote-banner-light.svg" alt="Clyote" width="640">
  </picture>
</h1>

<p align="center">
  <a href="https://github.com/clyote/clyote-cli/actions/workflows/gate.yml"><img src="https://github.com/clyote/clyote-cli/actions/workflows/gate.yml/badge.svg?branch=main" alt="Gate workflow status"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue.svg" alt="License: Apache-2.0"></a>
</p>

Clyote is a Rust command-line tool for extract and load (EL) jobs. You describe an HTTP API’s authentication and pagination in a YAML manifest, then your own scheduler runs `clyote` to load the data into a local directory, Google Cloud Storage (GCS) or another [destination](docs/reference/destinations/README.md). It also reads databases and files. Clyote is open source under the [Apache-2.0](LICENSE) licence.

## Who it is for

Clyote is for people who move data out of APIs and into storage they own, and who want that job to be small, cheap and reviewable:

- **Data and platform engineers** who run integrations as a Kubernetes Job, on a VM or on Cloud Run, on machines with little memory and CPU, and who schedule them with the tool they already use.
- **Teams that keep integrations in Git.** The manifest is the integration, and a change to it is a pull request.
- **People who build with AI agents.** `clyote mcp` is a [Model Context Protocol](docs/operations/mcp.md) server that lets an agent write, validate and test a manifest. It starts in read-only mode.

A failed command prints a diagnostic code that `clyote explain` describes offline, each run leaves a run record in the destination, and telemetry goes out over OpenTelemetry, so a job that fails at night says why.

## Quickstart

Load the public PokeAPI list of Pokémon, then read back one record. You need no credentials or cloud account.

**Install.** The first release of this repository is `v0.2.0`. Each [release](https://github.com/clyote/clyote-cli/releases) ([changelog](CHANGELOG.md)) carries Linux binaries for `amd64` and `arm64`: one `.tar.gz` per command with its `.sha256` file. It also carries a signed container image, `ghcr.io/clyote/clyote`, with the tags `X.Y.Z` (starts `clyote`) and `X.Y.Z-ops` (starts `clyote-ops`); both hold every command, and there is no `latest` tag. [Verify the image](docs/operations/release.md#verify-a-published-image) before you pin it. A version with a `-rc.N` suffix is a pre-release. The tarballs and the images are the default build. Install `clyote` and `clyote-ops` from the tarballs of a release:

```bash
VERSION=0.2.0   # the version of the release you chose
ARCH=amd64      # or arm64
for tool in clyote clyote-ops; do
  file="$tool-$VERSION-linux-$ARCH.tar.gz"
  curl -fsSLO "https://github.com/clyote/clyote-cli/releases/download/v$VERSION/$file"
  curl -fsSLO "https://github.com/clyote/clyote-cli/releases/download/v$VERSION/$file.sha256"
  sha256sum -c "$file.sha256" && tar -xzf "$file"
done
export PATH="$PWD:$PATH"
```

Versions before 0.2.0 were published under a former product name, from a separate repository that is kept only as history. A release of that line is not an upgrade path: Clyote is a hard cut, and [Upgrading](docs/operations/upgrading.md) says what changed and what happens when Clyote meets data an earlier version wrote.

On another platform, or to add [features](docs/operations/build-features.md), build both commands from source with Rust (`rust-toolchain.toml` pins 1.98.1).

```sh
git clone https://github.com/clyote/clyote-cli.git
cd clyote-cli
cargo build --release --locked -p clyote
cargo build --release --locked -p clyote-ops
export PATH="$PWD/target/release:$PATH"
```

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

Look for `Pipeline is valid (1 selected stream(s)).` in step 2 and `Run <id>: succeeded` in step 4.

When a command stops with a diagnostic code, the text on standard error shows the next step under the code and ends with `Run clyote explain <code> for what this code means.` `clyote explain <code>` works offline and prints what the code means and what to do about it.

The [local store](docs/operations/run-locally.md) at `pipelines/pokeapi-local/data` holds Parquet objects, state and run history. Use `clyote-ops` to read the committed data.

```sh
clyote-ops export --pipeline pipelines/pokeapi-local/pipeline.yaml --jsonl --max-records 1
```

For [Bulbasaur](https://pokeapi.co/api/v2/pokemon?limit=1), look for this record in the `_clyote_record_json` field.

```json
{"name":"bulbasaur","url":"https://pokeapi.co/api/v2/pokemon/1/"}
```

## One channel; the rest is optional

![A spring feeds a channel that runs to a lake with a sign. A gate stands on a branch of the channel, a second gate sits by a sign with sound waves, and a blue bird holds a fish on a stone by a pool.](docs/assets/clyote-scene.svg)

`clyote` alone is a complete load: it extracts from the source and lands the data in the destination, as the quickstart above does. [`clyote-transform` and `clyote-enrich`](#companion-tools) are optional companions that read what `clyote` committed. `clyote-transform` transforms the committed rows with SQL, and `clyote-enrich` enriches them, or the rows `clyote-transform` wrote, with billed Vertex AI calls (experimental). Use neither, one or both.

## How it works

The [PokeAPI manifest](sources/pokeapi/0.1.0/manifest.yaml) tells Clyote to take rows from `results` and advance the offset on each page. Here’s the relevant part of the `pokemon` stream.

```yaml
records_path: [results]
pagination:
  type: offset
  page_size: "{{ config.page_size }}"
  offset_param: offset
  limit_param: limit
```

![Clyote extracts records, stages them, checks them and publishes the local result.](docs/assets/run-flow.png)

*A local run with optional quality checks.*

For [local directories and GCS](docs/reference/delivery-guarantees.md#what-a-commit-makes-visible), one write to a commit pointer publishes the data and its state together. If an incremental job stops before that write, readers following the pointer still see the previous commit. The next run resumes from the last committed cursor.

On these destinations, if Clyote loses the acknowledgement and cannot confirm the write, it reports [`commit_outcome_unknown`](docs/reference/delivery-guarantees.md#a-commit-whose-outcome-is-unknown). Check `clyote status` before retrying. [Delivery is at-least-once](docs/reference/delivery-guarantees.md#delivery-is-at-least-once). With `append`, a replay can leave duplicate rows.

## What is supported

<a id="sources"></a>

The default build reads native Clyote manifests only. It includes HTTP, local storage and GCS. Most SQL adapters require [optional features](docs/operations/build-features.md). Build with the `files` feature to read [files](docs/reference/sources/files.md) (Parquet, CSV, JSON, JSONL, Avro, ORC and Excel under a local directory, `gs://`, and with the `s3` or `azure` feature `s3://` and `az://`); `clyote-transform` reads them too.

The tree holds eighteen destination types: GCS, local directory, S3, Azure Blob Storage, BigQuery, DuckDB, Iceberg (an option of GCS), PostgreSQL, MySQL, SQL Server, Databricks, ClickHouse, Snowflake, Redshift, Google Sheets, Pub/Sub, Kafka and `devnull`. The default build (features `http`, `gcs`, `localfs`, `secrets` and `otel-otlp`) carries a subset of them: GCS, local directory and `devnull`. Each of the others is a Cargo feature you add when you build, so a default build does not write to S3 until you build with the `s3` feature. The [destinations page](docs/reference/destinations/README.md) lists every type with its status and feature name, and [build features](docs/operations/build-features.md) says how to select them.

The [output contract](docs/reference/output-contract.md) gives every table and file row the full record in `_clyote_record_json` alongside `_clyote_*` control columns. [Pub/Sub](docs/reference/destinations/pubsub.md) carries JSON in the message body and control values in attributes. `devnull` discards records.

Compare [sources](docs/reference/sources/README.md) and [destinations](docs/reference/destinations/README.md) by feature, evidence and stability. The evidence is what the tests ran against. **Tested** means tests ran against the real engine or service. **Emulator-tested** means tests ran only against local emulators, as for S3 and Azure Blob Storage. **Stand-ins only** means the tests ran only against recording transports or loopback fakes, as for ClickHouse, Databricks, Redshift, Snowflake, Google Sheets, Pub/Sub and Kafka. The stability is a separate fact: **Experimental** features may change, and a destination with no run against a real service or an emulator in this repository's tests is experimental. `clyote destination list` shows the stability of each destination, and `clyote validate` prints a notice, not a failure, for a Pipeline that uses an experimental one. No experimental destination is in the default build. Check the [delivery guarantees and known gaps](docs/reference/delivery-guarantees.md) for your destination.

## What Clyote does not do

- **It is not a scheduler.** A run reads, commits and exits. Start it from cron, Kubernetes, Cloud Run, an [orchestrator](docs/operations/orchestrators.md) or any scheduler you have. `clyote serve` answers authenticated on-demand run requests for a Cloud Run Service; it does not keep a schedule.
- **It is not a streaming platform.** It works in runs, and a run may be short and frequent. Delivery is at-least-once, so with `append` a replay can leave duplicate rows; the `*_deduped` write modes remove them by key.
- **It does not transform in the core.** `clyote` lands the source’s records and their `_clyote_record_json`. Shaping them is the job of the optional `clyote-transform`.
- **It ships few destinations in the default build.** The default build writes GCS, a local directory and `devnull`. Every other destination is a Cargo feature you build in, and several are experimental.
- **It ships Linux binaries only.** Releases carry Linux `amd64` and `arm64` tarballs and images. Build from source for another platform.
- **It is not a hosted service or a graphical tool.** It is a command and a set of files you version.
- **It does not read data an earlier product name wrote.** See [Upgrading](docs/operations/upgrading.md).

## Companion tools

The small channel (Clyote) carries raw data, `clyote-transform` is the floodgate that shapes the flow, and `clyote-enrich` is the blue dipper that picks things out of the stream.

- [`clyote-transform`](docs/operations/transform.md) transforms committed rows with SQL.
- [`clyote-enrich`](docs/operations/enrich.md) enriches rows with billed Vertex AI calls (experimental).
- [`clyote-ops`](docs/reference/cli.md) exports data and maintains the store.
- [`clyote-mcp`](docs/operations/mcp.md) serves Clyote to an AI agent over MCP, in read-only mode unless you start it with `--allow-effects`. `clyote mcp` starts it.

Each companion is its own executable, released at the same version as `clyote`. `clyote transform`, `clyote enrich`, `clyote ops` and `clyote mcp` start the one beside `clyote`.

Start any of them from `clyote`: `clyote transform ...`, `clyote enrich ...`, `clyote ops ...` and `clyote mcp ...` run the executable of that name beside `clyote` with the arguments that follow ([how](docs/reference/cli.md#commands-that-start-another-executable)). The names `clyote-transform`, `clyote-enrich`, `clyote-ops` and `clyote-mcp` stay valid.

## Documentation and feedback

[Write a manifest from an API’s documentation](docs/operations/connector-from-documentation.md), [schedule a job](docs/operations/orchestrators.md), [upgrade from an earlier release](docs/operations/upgrading.md) or [browse the documentation](docs/README.md).

- **Questions and bugs:** open an [issue](https://github.com/clyote/clyote-cli/issues). Choose the template that fits.
- **Contributions:** [CONTRIBUTING.md](CONTRIBUTING.md) explains how to build, test and open a pull request. Commits carry a `Signed-off-by` line under the [Developer Certificate of Origin](https://developercertificate.org/); there is no CLA.
- **Security:** [report vulnerabilities privately](SECURITY.md); do not open an issue.
- **How the project is run:** [GOVERNANCE.md](GOVERNANCE.md) and the [Code of Conduct](CODE_OF_CONDUCT.md).

The history of this repository begins at the 0.1.3 release. Earlier history was kept private because it included internal planning notes and imported third-party connector manifests whose licences do not all allow redistribution. I directed and reviewed extensive work by AI coding agents and checked the results with the test suites, emulator runs and database runs listed in the [changelog](CHANGELOG.md).

[Apache-2.0](LICENSE) · [Third-party notices](docs/compatibility/THIRD_PARTY_NOTICES.md)
