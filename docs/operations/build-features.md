# Build features: build only the adapters a deployment uses

The `clyote` binary puts each optional adapter behind a Cargo feature. The release archives, the Homebrew
formula and the container image hold every source and destination: the default features of the package and
`duckdb` ([DuckDB in the release](#duckdb-in-the-release)). Nobody has to compile Clyote to use a connector.
A default build from source (`cargo build -p clyote`, `cargo install clyote`) holds the same features but
`duckdb`, which needs the DuckDB C++ library.

A deployment that uses only some adapters can build its own binary without the rest. That gives a
smaller image, less to load at Cloud Run cold start, quicker builds, and no linked
dependencies (or their vulnerabilities) that the deployment never runs.

The other command surfaces are features of the same package
([One binary and its command surfaces](#one-binary-and-its-command-surfaces)). The default build holds
all of them and includes `otel-otlp`. The release archives and container images are that build with `duckdb`.
When an image build supplies a replacement feature list, include `otel-otlp` to retain
the exporter. `--no-default-features` without `otel` and `otel-otlp` compiles the
telemetry hooks to no-ops.

## One binary and its command surfaces

The package `clyote` (`cli/clyote`) builds the one executable that ships. It holds extract and load
and, by default, every other command surface, each behind a feature:

| Feature | Holds | Left out when off |
|---|---|---|
| `transform` | The transform stages | The transform stages and their SQL engine |
| `enrich` | `clyote enrich` | `clyote enrich` and its model adapter |
| `ops` | `clyote ops` | The operator commands |
| `mcp` | `clyote mcp` | The MCP server |
| `full` (default) | All four | |
| `ops-http` | `ops`, with the HTTPS fetch of `clyote ops attachments sync` | That fetch: `ops` and `full` alone leave it out |

A slim build leaves `full` out
(`--no-default-features --features http,gcs,localfs,secrets,otel-otlp`). A word whose surface is left
out runs the executable that `CLYOTE_<TOOL>_BIN` names, or one beside `clyote`
([how](../reference/cli.md#commands-of-the-other-surfaces)). Every feature of the next section is given
to each surface in the build that has it, and Cargo unifies features across them: extract and load in
the full binary also read the `view` and `files` sources that transform and enrich need.

Each surface is also a package of its own (`clyote-transform-cli`, `clyote-enrich-cli`, `clyote-ops`,
`clyote-mcp`, and `clyote-extract` for extract and load alone), which builds and tests by itself.

## Features

| Feature    | Adds                                                                    | Leaves out when off                                    |
| ---------- | ----------------------------------------------------------------------- | ------------------------------------------------------ |
| `gcp` | `secrets` and `cloud-control`: Secret Manager and the GCS control store | Bucket-based cloud inspection/mutation |
| `secrets` | `clyote-secret-manager`: Secret Manager resolution and the cloud secret backend | `sm:` references fail at validation; only `env:` and local-file references resolve |
| `aws-secrets` | `clyote-aws-secrets`: AWS Secrets Manager references (`awssm:`), read with one signed `GetSecretValue` call and the standard AWS credential chain, through `clyote-http` and the S3 client's signer (no AWS SDK); read-only: rotation of a refresh token still needs `secrets`; see [AWS Secrets Manager references](deployment-contract.md#aws-secrets-manager-references) | `awssm:` references fail at validation |
| `cloud-control` | `clyote-gcs` with `clyote-gcs-client`: the GCS control store that `status`, `state` and `serve` read | Bucket-based inspection and mutation fail closed |
| `local` | HTTP, DuckDB and the local directory destination, without GCP when defaults are disabled | Cloud destinations/control and managed secret rotation |
| `http`     | `clyote-http`, the HTTPS client for declarative API sources              | Declarative API sources fail validation |
| `protobuf` | The `protobuf` response decoder of an HTTP stream: `prost-reflect` in `clyote-core` converts one protobuf message to JSON from a descriptor beside the manifest (enables `http`); no gRPC transport; see [the manifest reference](../reference/clyote-manifest.md#6-decoders-and-typed-bodies) | A stream with `decoder: {type: protobuf}` loads and validates, and a run fails with `CLY-EXECUTION-UNSUPPORTED` |
| `grpc` | The experimental gRPC form of streaming reads: `tonic` in `clyote-http`, and the conversion of `protobuf` (enables `http` and `protobuf`); see [gRPC streaming source](../reference/streaming-grpc.md) | A `streaming.form: grpc` stream loads and validates, and a run fails with `CLY-EXECUTION-UNSUPPORTED` |
| `gcs`      | The GCS destination writer: `clyote-gcs`, `clyote-gcs-client` and `clyote-formats` (Avro and Parquet); it adds cloud control | `type: gcs` destinations |
| `localfs`  | `clyote-local` and `clyote-formats`: the local directory destination, the commit protocol over a directory with no cloud account; see [Run locally](run-locally.md) | `type: local` destinations |
| `bigquery` | `clyote-bigquery`: the BigQuery REST client, planner (`providers/gcp/bigquery/src/bigquery_planner/`), publication, and control records, and the `bigquery` source family (`replication_method: cdc` reads `CHANGES()`) | `type: bigquery` destinations and the `bigquery` source family |
| `duckdb` | `clyote-duckdb`, the local DuckDB destination (native libduckdb 1.5.6), and the `duckdb` source family | `type: duckdb` destinations and the `duckdb` source family |
| `postgres-destination` | `clyote-postgres/destination`, the PostgreSQL destination; separate from `postgres` so that reading from a database does not link a writer; see [PostgreSQL destination](../reference/destinations/postgres.md) | `type: postgres` destinations |
| `azure` | `clyote-azure-blob` and `clyote-azure-blob-client`: the Azure Blob Storage destination, the `az://` Pipeline bundle (experimental) and their REST client over `clyote-http` (no Azure SDK), with the object run path of `clyote-runtime` (enables `http`); see [Azure Blob Storage destination](../reference/destinations/azure_blob.md) | `type: azure_blob` destinations and `az://` Pipeline addresses |
| `s3` | `clyote-s3` and `clyote-s3-client`: the Amazon S3 destination, the `s3://` Pipeline bundle (experimental) and their client over `clyote-http`, with AWS Signature Version 4 and the standard credential chain (no AWS SDK), and the object run path of `clyote-runtime` (enables `http`); see [Delivery guarantees](../reference/delivery-guarantees.md#amazon-s3-destination) | `type: s3` destinations and `s3://` Pipeline addresses |
| `mysql` | `clyote-mysql`: the MySQL 8.4 destination over the MySQL wire protocol, and the `mysql` source family (`replication_method: cdc` reads the binlog); see [MySQL destination](../reference/destinations/mysql.md) | `type: mysql` destinations and the `mysql` source family |
| `mssql` | `clyote-mssql`: the SQL Server destination over TDS, and the `mssql` source family (`replication_method: cdc` reads Change Tracking); see [SQL Server destination](../reference/destinations/mssql.md) | `type: mssql` destinations and the `mssql` source family |
| `databricks` | `clyote-databricks`: the Unity Catalog destination through a SQL warehouse (enables `gcp`); not yet run against a workspace, see [Databricks](../reference/destinations/databricks.md) | `type: databricks` destinations |
| `redshift` | `clyote-redshift`: the Amazon Redshift Data API client, the cursor and receipt control table, and the overwrite and append publication, with requests signed by the S3 client's signer (enables `s3`). Not run against the live service, see [Amazon Redshift](../reference/destinations/redshift.md) | `type: redshift` destinations |
| `snowflake` | `clyote-snowflake`: the Snowflake SQL API v2 client, planner, and the commit control store of the shared protocol. Not run against an account, see [Snowflake](../reference/destinations/snowflake.md) | `type: snowflake` destinations |
| `clickhouse` | `clyote-clickhouse`: the ClickHouse HTTP client, statement generation, and the JSONEachRow record sink, which writes the current output contract (version 3) and records no version: the column names a table holds are its version, see [Output contract](../reference/output-contract.md#migrating-a-destination). Its write modes ran against a ClickHouse 25.8 server, see [ClickHouse](../reference/destinations/clickhouse.md) | `type: clickhouse` destinations |
| `pubsub` | `clyote-pubsub`: the Pub/Sub publisher (`topics:publish`) behind the `pubsub` destination (`type: pubsub`, at-least-once; incremental with a declared `control` location); enables the cloud secret backend `secrets`. Not run against the live service, see [Pub/Sub destination](../reference/destinations/pubsub.md) | `type: pubsub` destinations |
| `kafka` | `clyote-kafka`: the Kafka-compatible topic producer (the pure-Rust `rskafka` client, with TLS, SASL and gzip and snappy compression) behind the `kafka` destination (`type: kafka`, at-least-once; incremental with a declared `control` location). Its full refresh ran against a Redpanda broker, see [Kafka-compatible topic destination](../reference/destinations/kafka.md) | `type: kafka` destinations |
| `files` | `clyote-files`: the `files` source family, which reads Parquet, CSV, JSON, JSONL, Avro, ORC and Excel (`.xlsx`) objects from `file:///` directories, and from `gs://` prefixes when `gcs` is enabled, `s3://` prefixes when `s3` is enabled and `az://` prefixes when `azure` is enabled; a build without the feature of a store refuses its scheme with `CLY-FILES-SCHEME-UNSUPPORTED` | Projects selecting the `files` source family |
| `postgres` | `clyote-postgres`, the native PostgreSQL source adapter; its TLS is rustls, so no OpenSSL is linked | Projects selecting the `postgres` source family |
| `postgres-iam` | Adds Google Cloud IAM database authentication to the `postgres` source through Application Default Credentials (`auth: gcp_iam`); a feature of its own, so that a build with `postgres` alone stays free of cloud credential crates | PostgreSQL users that authenticate with a short-lived IAM token |
| `iceberg-rest` | `clyote-iceberg/publish`, `rest` and `sigv4`: publishes a committed run's snapshot to an Iceberg table on a generic REST catalog (Polaris, Unity Catalog, AWS Glue, Nessie, Lakekeeper and the like), signed or with a bearer or OAuth2 token. It compiles no Google Cloud crate: with `s3` it is the build for a catalog of Amazon, and with `azure` for one of Azure. Experimental for every catalog but the ones [the catalog page](../compatibility/iceberg-destination.md) lists as run against a real service | Iceberg publication after an `s3` or `azure` run with `table: iceberg`, or after a GCS run to a non-BigLake catalog |
| `biglake` | `clyote-iceberg/biglake` on top of `iceberg-rest` (enables `gcs`): the BigLake REST catalog of Google Cloud, with Google's application default credentials as the bearer and Cloud Storage for the table's metadata objects. The Google Cloud code is compiled | Iceberg publication to a BigLake catalog |
| `iceberg` | `iceberg-rest` and `biglake`: every Iceberg catalog. The union is what the `iceberg` feature meant before the split, so an existing build line keeps working | Iceberg publication to any catalog |
| `sheets` | `clyote-sheets`: the read-only Google Sheets source and the `sheets` destination (`type: sheets`; incremental append with a declared `control` location), with the ADC token provider `clyote-gcp-auth` and the cloud secret backend `secrets`; it does **not** add the GCS destination | Projects selecting the Google Sheets source family or the `sheets` destination |
| `view` | `clyote-view`, the source family that reads another pipeline's committed view, in a GCS bucket (`gcs`) or a local directory (`localfs`), and emits the objects its cursor has not consumed; see [clyote-view source](../reference/sources/view.md) | Projects selecting the `view` source family |
| `crash-points` | Test builds only: `clyote-core/crash-points`, the named crash points the emulator proofs of `clyote repair` use (`CLYOTE_TEST_ABORT_AT=repair_before_delete`); never part of a shipped build | Nothing: a shipped build reads no such variable |
| `events` | The Pipeline's `output.events` block: one Pub/Sub event per row a committed GCS run wrote, after the commit (enables `gcs`, `clyote-pubsub` and the core `events` feature); see [destination events](../destination-events.md) | Projects that publish domain events after a run |
| `otel` | OpenTelemetry instrumentation and context propagation | OpenTelemetry instrumentation |
| `otel-otlp` (default) | Enables `otel` and adds OTLP/HTTP export for traces, metrics and logs when a base or signal endpoint is configured. See [observability](observability.md). | The exporter |

To link the DuckDB tests, install the pinned library with
`dev/scripts/install-libduckdb.sh`. It downloads the v1.5.6 release for the
host (Linux/macOS/Windows, amd64/arm64), verifies GitHub's SHA-256, extracts
it under `target/libduckdb` and prints the `LIBRARY_PATH` and
`LD_LIBRARY_PATH` exports to use for the build and test run.

The default features of the `clyote` package (`cli/clyote/Cargo.toml`) are every command surface and every
adapter but DuckDB:

| Kind | Features in `default` |
|---|---|
| Command surfaces and telemetry | `full`, `otel-otlp` |
| Destinations | `gcs`, `localfs`, `s3`, `azure`, `bigquery`, `postgres-destination`, `mysql`, `mssql`, `databricks`, `snowflake`, `redshift`, `clickhouse`, `sheets`, `pubsub`, `kafka` |
| Sources and their decoders | `http`, `postgres`, `postgres-iam`, `view`, `files`, `protobuf`, `grpc` (the `mysql`, `mssql`, `bigquery` and `sheets` sources come with the destination feature of the same name) |
| After a commit, secrets and operator commands | `iceberg`, `iceberg-rest`, `biglake`, `events`, `secrets`, `aws-secrets`, `ops-http` |

Four features are not in it. `duckdb`, and `local`, which holds it, need a DuckDB library to link.
`crash-points` is for tests and must never ship. `cloud-control` and `gcp` come with other features. An
experimental source or destination stays marked `experimental` in the builds that hold it.

The `clyote-extract` library keeps the smaller default of `http`, `gcs`, `localfs`, `secrets` and `otel-otlp`. For a build without
Secret Manager, use `--no-default-features` and omit `secrets` and the features that enable it, among them
`gcp`, `bigquery`, `pubsub`, `sheets`, `databricks` and `snowflake`. Clyote ships no manifest overlays, and
neither `clyote` nor `clyote ops` registers any.

## DuckDB in the release

The release archives and the container image have DuckDB inside the executable, so nothing is installed
beside it. `deploy/build-duckdb.sh <directory>` compiles DuckDB 1.5.6 from the pinned commit of its source
into one static library, with the extensions `core_functions`, `parquet`, `json`, `icu` and `autocomplete`.
On Linux the library holds the C++ standard library (`libstdc++`, linked statically), so the executable asks
the system for no `libstdc++.so`. On macOS it links the system's `libc++`. To make the same build:

```sh
deploy/build-duckdb.sh "$PWD/target/duckdb"
DUCKDB_LIB_DIR="$PWD/target/duckdb" deploy/build-binaries.sh target/binaries
```

The script needs git, CMake, a C++ compiler and the network. The `deploy/Dockerfile` runs it itself. A
feature list without `duckdb` compiles no DuckDB.

The `bundled` feature of the `duckdb` crate is not used: the sources it carries have no `icu` extension, which
a query that needs a time zone, such as `now() - INTERVAL '1 day'`, runs on.

DuckDB neither downloads nor loads an extension by itself, in the release and in a build with another
libduckdb: Clyote turns both off on every connection, and the release library is compiled with both off. A
statement that needs an extension that is not listed above fails, also one of a view in a database file.

Tests and development builds still link the prebuilt shared library that `DUCKDB_LIB_DIR` names, which takes
no compile time.

## Dedup spill and templates

The dedup spill of `append_deduped` and `overwrite_deduped` is not a Cargo feature: every
build with `gcs` carries it. It uses the system's temporary directory unless the runtime variable
`CLYOTE_DEDUP_SPILL_DIR` names another (see [Dedup spill](memory-sizing.md#resource-controls)
and the [deployment contract](deployment-contract.md#environment-variables)).

The template engine (MiniJinja, behind `clyote-core`'s `template_engine` module) is part of every build,
not a feature: the native grammar alone refuses many templates that the engine reads. A
template outside the engine's supported set is refused at validation with `CLY-TEMPLATE-UNSUPPORTED`.

## Tested profiles

Four feature sets have a name, an exact command and a place in the repository's checks. Use one of them
when you have no reason to pick features one by one.

| Profile | For | Command |
|---|---|---|
| `small` | A small host: extract and load alone, the HTTP source and the local directory destination, no Google Cloud crate, no DuckDB | `cargo build --locked -p clyote --no-default-features --features http,localfs` |
| `default` | What `cargo install` builds: every command surface and every adapter but DuckDB | `cargo build --locked -p clyote` |
| `sql` | One SQL destination, PostgreSQL, with the HTTP source | `cargo build --locked -p clyote --no-default-features --features http,postgres-destination` |
| `everything` | Every feature of the package, the experimental destinations included; needs libduckdb 1.5.6 | `cargo build --locked -p clyote --all-features` |

`dev/scripts/check-features.sh` builds, tests and lints the `small`, `default` and `everything` profiles, and
only type-checks and lints the `sql` profile (its feature set is in the matrix; its tests are gated on
`postgres-destination` and run in `everything`, see [What the matrix proves](#what-the-matrix-proves)). To run
`fmt`, `clippy` and the tests of one profile and nothing else, give the local gate its name:

```sh
dev/scripts/gate.sh --profile small
dev/scripts/gate.sh --profile sql clippy
```

`--profile` comes first. Without a step name it runs `fmt`, `clippy` and `test`; with step names it runs
only those, and only those three steps take a profile. `test` runs on the `clyote-extract` package and
`clippy` on it and on `clyote`, with the features of the profile, not on the whole workspace. Without `--profile` the gate runs as it always did,
and CI never passes the flag. The `everything` profile links DuckDB, so `DUCKDB_LIB_DIR` and the loader path
must name libduckdb 1.5.6; the other three do not link it.

Unverified: the `small` and `default` profiles were added to `check-features.sh` and the gate script
without a run, and no result for either is recorded yet. Run `dev/scripts/gate.sh --profile small` and
`dev/scripts/gate.sh --profile default` before relying on them.

The profiles say nothing about the stability of a destination. `clyote list destinations` shows it for
each destination of a build, and the [destination index](../reference/destinations/README.md) shows it next
to the evidence. The `default` profile compiles the experimental destinations too, and they keep their mark.

## Transform stages

`clyote run` runs a Pipeline's `transform` stages as children of the transform surface (see
[`clyote run` runs the stages](transform.md#clyote-run-runs-the-stages)). A `clyote` built without `transform`, with no
`clyote-transform` to find, refuses such a Pipeline in `validate` and `run`, before any request or store access
(`CLY-COMPANION-NOT-FOUND`). `clyote run PIPELINE.STAGE` runs one stage alone.
`dev/scripts/check-transform-tree.sh` proves that neither `clyote-extract` nor a `clyote` built without
`transform` lists `clyote-transform`, `clyote-transform-cli` or `datafusion`.

## Source concurrency is not a Cargo feature

`ConcurrencyLevel` is implemented in `clyote-core` and is available in every
build that includes the declarative HTTP source. Its value controls how many
independent selected streams may run at once; the Clyote hard cap is 32. A
config-derived default must declare `max_concurrency`, and the resolved value
must fit under that maximum. Workers share run limits and buffer output so
records and cursor candidates retain manifest order and one publication
boundary.

Streams are read at once only when they are independent. A stream that reads a parent
stream first, or resolves its schema or properties at run time, makes the selected streams
run one after another, whatever the level. A Pipeline sets the level with
[`extract.parallel`](../reference/cli.md#parallel-requests-and-writes), never above the
maximum the manifest declares. `stream_groups` and their
`BlockParallelRuns` are rejected during manifest validation with
`CLY-MANIFEST-COMPONENT-UNSUPPORTED`; they are not silently run without their
mutual-exclusion semantics. There is no separate Cargo feature to enable or
disable these rules.

Every build contains `clyote-core`: validation, interpretation and the commit
protocol. The `gcp` feature enables both `secrets` and `cloud-control`.
`bigquery` enables `gcp`, while `gcs` enables `cloud-control`. The default build
includes both cloud capabilities through `gcs` and `secrets`.
Google Cloud service crates are selected by features, sometimes through `clyote-runtime` or another feature. [One crate per Google Cloud service](#one-crate-per-google-cloud-service) lists them.
The explicit local profile is:

```sh
DUCKDB_LIB_DIR=/opt/homebrew/lib DYLD_LIBRARY_PATH=/opt/homebrew/lib \
cargo build --locked -p clyote --no-default-features --features local
cargo tree --locked -p clyote-extract --no-default-features --features local
```

That tree contains no Google Cloud crate (`clyote-gcs`, `clyote-gcs-client`, `clyote-gcp-auth`, `clyote-secret-manager`, `clyote-pubsub`, `clyote-bigquery`, `clyote-sheets`) and no Google Cloud SDK. `local` is an additive
Cargo feature: enabling it together with default features still includes cloud
adapters. Add `postgres` explicitly for the native source family. DuckDB stores
data, cursor state, run receipts and history in its existing database transaction;
there is no generic filesystem replacement for cloud transactions. `status`,
`reset state`, `serve` and `clyote ops history` open the commit
control store through the destination contract for every adapter compiled into
the binary (so a cloud-free `--features local` build runs them against `local`
and `duckdb` pipelines without `cloud-control` or `gcs`).

### Local secret policy

A no-GCP build has no secret backend unless `CLYOTE_LOCAL_SECRETS_FILE` explicitly
selects a local JSON file. Unauthenticated fixtures need no secret file. A build
with `secrets` retains Secret Manager by default; an explicit local file selects only
the local store and never falls back to Secret Manager on an error. The file is
read-only, accepts regular files only, and uses existing reference keys and concrete numeric version pins:

```json
{
  "projects/local/secrets/api-token/versions/latest": {
    "version": "projects/local/secrets/api-token/versions/1",
    "value": "fixture-placeholder"
  }
}
```

Pipeline `secrets` retain their existing syntax. Both the configured
alias and the concrete pin resolve from the same in-memory snapshot, so retries
retain their pin. The file is limited to 1 MiB and 256 entries, with nonempty
UTF-8 values of at most 64 KiB; mismatched/conflicting pins and duplicate JSON keys fail closed. Keep real
secret files outside the repository and restrict their filesystem permissions.
Errors contain no file contents, paths or secret values. Local rotation is
unsupported: the port exposes no writer, and `run` reports
`CLY-SECRET-WRITER-UNAVAILABLE` before destination or source effects. This does not supply AWS managed
secrets, nor an alternative cloud credential mechanism. An `awssm:` reference is refused in every
build without `aws-secrets`. A run missing its local
references reports `CLY-SECRET-BACKEND-UNAVAILABLE` before opening DuckDB;
source operations also return safe secret errors through their existing ports.

### Environment secret references

A reference of the form `env:NAME` reads the process environment variable `NAME`
in every build. `NAME` starts with a letter or underscore and has at most 128
characters, all letters, digits or underscores. The variable must hold a nonempty
value of at most 65,536 bytes; a run whose `env:` reference names no such value
fails preflight with `CLY-SECRET-BACKEND-UNAVAILABLE`.

Each read reports the fixed version `env:NAME@1`, because environment values carry
no version. A change to the variable during one run is not detected, and no
rotation applies to these references. Restart the process with the new value to
rotate it.

On your machine Clyote also looks for the names a Pipeline references in the `.env` of the project, the
folder that holds `pipelines/`. A variable that is set wins. `clyote serve` never reads the file, and
`CLYOTE_DOTENV=off` turns it off. The rules are in
[secrets from `.env`](../reference/cli.md#secrets-from-env).

## Picking features

Choose `http` plus the destination your pipeline uses:

```sh
# GCS destination only (no BigQuery client or planner)
cargo build --locked --release -p clyote --no-default-features --features http,gcs

# BigQuery destination only (no Avro or Parquet writers)
cargo build --locked --release -p clyote --no-default-features --features http,bigquery

# Default: every command surface and every adapter but DuckDB
cargo build --locked --release -p clyote

# HTTP, GCS, BigQuery, the PostgreSQL source and Iceberg
cargo build --locked --release -p clyote --no-default-features --features http,gcs,bigquery,postgres,iceberg
```

The `http,gcs` examples omit Secret Manager; add `secrets` if the configuration uses `sm:` references.

A build without `http` rejects declarative API sources. The native PostgreSQL
source requires `postgres` independently, and the PostgreSQL destination requires `postgres-destination`. `status` remains available with DuckDB Connections; bucket-based operations require `cloud-control`. A build without a destination feature rejects
extraction configurations at destination validation.

A list given with `--no-default-features` holds only the surfaces it names: add `full`, or a surface, to
keep it.

Without the `CLYOTE_FEATURES` build argument, `deploy/Dockerfile` builds the release: the Cargo defaults and
`duckdb`, after it compiled DuckDB. With the argument, the image builds with
`--no-default-features --features "$CLYOTE_FEATURES"`:

```sh
docker build -f deploy/Dockerfile --build-arg CLYOTE_FEATURES=full,http,gcs -t clyote:gcs .
docker build -f deploy/Dockerfile --build-arg CLYOTE_FEATURES=full,http,bigquery -t clyote:bigquery .
docker build -f deploy/Dockerfile --build-arg CLYOTE_FEATURES=http,gcs,postgres -t clyote:postgres-source .
docker build -f deploy/Dockerfile --build-arg CLYOTE_FEATURES=http,postgres-destination -t clyote:postgres-destination .
docker build -f deploy/Dockerfile --build-arg CLYOTE_FEATURES=full,http,gcs,bigquery,postgres,iceberg -t clyote:all .
docker build -f deploy/Dockerfile -t clyote .   # the release: every adapter
```

The third and fourth lines build the slim binary: extract and load alone.

## What happens when an adapter is missing

A configuration that selects an adapter the build left out fails before any effect,
with the stable code `CLY-TYPE-NOT-COMPILED`. The message names the missing
feature. It is never a panic and never a silent skip.

- A destination left out (`azure_blob`, `bigquery`, `gcs`, `duckdb`, `mssql`, `mysql`, `postgres-destination`, or `s3`) fails validation, in `validate` and
  in every command that loads configuration (`run` reports it under
  `configuration_invalid`, with the diagnostic). The Pipeline reports one
  diagnostic, which names the missing feature.
  Fields that only the missing adapter allows are not reported as unknown.

  ```text
  CLY-TYPE-NOT-COMPILED [destination] Destination type bigquery is not compiled into this build; rebuild with the Cargo feature `bigquery`. at /type
  ```

- `clyote show destination <id>` answers for a destination type the build left out, reports it
  as not available and names the Cargo feature that compiles it; it prints no `specification`. An
  id the catalog does not hold is refused with `CLY-MANIFEST-NOT-FOUND`.

- Without `http`, every declarative source fails validation the same way, in
  `validate`, `sample`, `check`, `run`, and `serve`, before any request,
  secret access, or control-store write:

  ```text
  CLY-TYPE-NOT-COMPILED [source] The api source type is not compiled into this build; rebuild with the Cargo feature `http`.
  ```

- `serve` refuses to start. It prints `clyote serve configuration is invalid`
  first, then the diagnostics.
- `run` also checks again, before its first lifecycle log, that the loaded
  configuration's source and destination adapters are compiled in.
- `status` and `reset state` on a run whose control state belongs to a destination
  the build left out (by destination type, or by its terminal-record prefix such
  as `bigquery-commits/`) fail with `CLY-TYPE-NOT-COMPILED` and the same message
  naming the feature, instead of an opaque `CLY-STATUS-UNAVAILABLE`.

The unsupported-destination message (`CLY-DESTINATION-UNSUPPORTED`) lists only the
destinations the build compiles, for example `Destination type must be gcs.` in a
`http,gcs` build. The diagnostic lists only the registered adapters, including DuckDB when enabled.

Only compiled adapters are registered with the core (`register_destinations` in
`cli/extract/src/lib.rs`). An adapter left out is declared to the core as
not compiled, with its feature: a destination through
`clyote_core::destinations::register_not_compiled` (which also takes its
terminal-record prefix), and the declarative source adapter through
`clyote_core::adapters::register_source_not_compiled`. Registering a destination
that was declared not compiled is rejected. The code and message are built in
`clyote_core::adapters`.

## clyote ops features

`clyote ops` holds the operator commands `attachments`, `clean`, `export`, `flat-parts`, `history`, `migrate` and `repartition`. They are a package of their own, so a `clyote` without `ops` compiles none of them. Its features select the pieces it needs, and the `clyote` package gives it those of its own list:

- `gcs` (default): the GCS staging collector, the GCS control store, the attachment inventory and the repartition writers. Commands that require this feature report `CLY-COMMAND-NOT-COMPILED` when it is unavailable.
- `local` (default): local directory cleanup through `ops clean --files`.
- `http` (with `gcs`, on Unix): the HTTPS source fetch that `attachments sync` needs.
- `duckdb`: the local DuckDB control store that `ops history audit` reads and `ops history index` writes for DuckDB Pipelines. A build without this feature refuses a DuckDB Pipeline with `CLY-TYPE-NOT-COMPILED`.
- `postgres`: the PostgreSQL source, so a Pipeline that reads one loads. `clyote-transform` and `clyote enrich` take the same feature, for their stages and `query`.
- `s3`, `azure`, `bigquery`, `databricks`, `postgres-destination`, `mysql`, `mssql`, `clickhouse`, `snowflake`, `redshift`, `sheets`, `pubsub` and `kafka`: the destination of that type, so `history` reads its control store and `migrate` moves it to the current output contract version. `clyote ops` loads the Pipeline through the same registry as `clyote`, so a destination type whose feature is left out is refused with `CLY-TYPE-NOT-COMPILED`. The release has all of them. A list of your own names the types you run, for example `CLYOTE_FEATURES=full,http,gcs,localfs,secrets,otel-otlp,bigquery,snowflake`.

```sh
cargo build --locked --release -p clyote
docker build -f deploy/Dockerfile --build-arg CLYOTE_FEATURES=ops-http,full,http,gcs,localfs,secrets,otel-otlp,duckdb -t clyote:all .
docker build -f deploy/Dockerfile -t clyote .   # the release
```

There is one image: its entrypoint is `clyote`, and an operator command is run with `ops` as the first argument. `CLYOTE_FEATURES` selects the features of the build, and a list names `full`, `ops` or `ops-http` to keep the operator commands.

## Binary size

### Hosted release binaries

Every release measures its own files and publishes the numbers beside them, so they are not copied to this page. On the [releases page](https://github.com/clyote/clyote/releases), the assets `release-numbers-<tag>.md`, `binary-size-amd64.txt` and `binary-size-arm64.txt` state the sizes ([Release procedure](release.md)).

The sections below were measured on a different machine, each on the source it names, and are not updated.

### Measured builds and crate counts (2026-11-19 loading audit)

Measured with `cargo build --release --locked -p clyote --no-default-features --features ...` on commit `784cc2cc` (`aarch64-apple-darwin`, stripped copy):

| Build (`--no-default-features --features ...`) | Stripped bytes | Delta vs `http,gcs` | Crates |
| --- | ---: | ---: | ---: |
| `none` | 14,933,960 | -23,892,952 | 174 |
| `gcs` | 38,607,904 | -219,008 | 345 |
| **`http,gcs` (audit baseline)** | **38,826,912** | **0** | **346** |
| `http,gcs,bigquery` | 39,973,288 | +1,146,376 | 346 |
| `http,gcs,events,iceberg,sheets` | 39,361,400 | +534,488 | 346 |
| `http,gcs,bigquery,sheets,iceberg,events,postgres,view` | 41,643,704 | +2,816,792 | 372 |
| `clyote-transform-cli` (separate transform binary) | 84,020,736 | +45,193,824 | 416 |

Key takeaways from that audit:

- The no-feature core base is `14,933,960` bytes (`174` crates); enabling `http` adds `clyote-http` (`1` crate, `219,008` bytes).
- Enabling `gcs` adds the Google Cloud SDK and Arrow/Parquet/Avro writers (`+171` crates).
- Leaving `bigquery` out of the audit baseline saves `1,146,376` bytes (`3.0%`).
- Subsequent binary-diet changes (`lto = "fat"`, trimmed `parquet`/`zip`/`clap` default features, and Zstd level 1 default Parquet compression) landed on `main` after `784cc2cc`.

### Historical measurements (before cloud-free composition)

Historical measurements, before cloud-free composition. These do not measure the new local profile. Measured with the release profile (`cargo build --locked --release -p clyote ...`).
The release profile now sets `lto = "fat"`, `codegen-units = 1` and `strip = "symbols"`
(workspace `Cargo.toml`), so these rows do not describe the release profile. The release image and the release archives hold one `clyote` that includes the transform surface, so `deploy/build-binaries.sh` builds it with `lto = "thin"` and `codegen-units = 16` (the values of `release-dev`); a feature list with neither `full` nor `transform` keeps the release profile.
These are the file sizes as built at that time, without a separate `strip`. Measured
on aarch64-apple-darwin with Rust 1.98.1:

| Build                                   | Features            | Binary size                  |
| --------------------------------------- | ------------------- | ---------------------------- |
| Before feature split (`68f81cd`, default) | (none existed)      | 38,291,520 bytes (36.5 MiB)  |
| Default / all features                  | `http,gcs,bigquery` | 38,291,216 bytes (36.5 MiB)  |
| GCS deployment                          | `http,gcs`          | 37,365,168 bytes (35.6 MiB)  |
| BigQuery deployment                     | `http,bigquery`     | 23,793,904 bytes (22.7 MiB)  |
| Minimal (no adapter feature)            | none                | 20,059,952 bytes (19.1 MiB)  |

The default build is the same size as before, within a few hundred bytes. Most of the size difference is
the Avro and Parquet writers (`gcs`): a BigQuery-only build is about 38% smaller
than the full build. Leaving out BigQuery saves less, because the GCS control store
already links the Google Cloud HTTP and auth stack. Sizes on the Linux container
target differ in absolute terms. Re-measure there before sizing an image.

## One crate per Google Cloud service

The Google Cloud service adapters are separate crates, and features can enable several of them together.
`clyote-gcs` does not depend on `clyote-bigquery`, `clyote-pubsub` or `clyote-sheets`.
The shared `clyote-runtime` crate composes destination and service adapters for the binaries.

| Crate | Path | Holds | Features that compile it |
|---|---|---|---|
| `clyote-gcp-auth` | `providers/gcp/gcp-auth` | The ADC token provider and its port, the lazily built blocking runtime, the loopback endpoint check | Cloud features that use ADC, including `secrets`, `cloud-control`, `gcs`, `bigquery`, `sheets` and `postgres-iam` |
| `clyote-gcs-client` | `providers/gcp/gcs-client` | The Cloud Storage client port and its Google SDK implementation | `cloud-control`, `gcs` |
| `clyote-secret-manager` | `providers/gcp/secret-manager` | Secret Manager access with version pins, the reference syntax, the credential rotation guard | `secrets` |
| `clyote-aws-secrets` | `providers/aws/secrets` | AWS Secrets Manager reads with version pins and the `awssm:` reference syntax | `aws-secrets` |
| `clyote-pubsub` | `providers/gcp/pubsub` | The domain-event publisher | `events` |
| `clyote-gcs` | `providers/gcp/gcs` | The GCS destination contract, object store, control store, binary transfer and attachment backup | `cloud-control`, `gcs` |
| `clyote-bigquery` | `providers/gcp/bigquery` | The BigQuery REST client, planner, publication and control records | `bigquery` |
| `clyote-sheets` | `adapters/sheets` | The Google Sheets source | `sheets` |
| `clyote-iceberg` (`rest`, `publish` and `sigv4` features) | `adapters/iceberg` | The REST catalog client, the snapshot publication and the SigV4 signer, with no Google Cloud crate | `iceberg-rest` |
| `clyote-iceberg` (`biglake` feature) | `adapters/iceberg` | The BigLake catalog client, with the ADC token and the GCS object store | `biglake` |

The package `clyote-gcp` no longer exists. The events check of a GCS destination's `events` block needs the Pub/Sub topic
rules, which `clyote-gcs` cannot link, so a build with `events` installs them with
`clyote_runtime::events::register_validation()`; a build without `events` refuses the block with
`CLY-DESTINATION-EVENTS-NOT-COMPILED`.

## clyote-transform-cli and clyote-runtime features

`clyote-runtime` holds the CLI plumbing and post-commit publication shared by extract and load and by transform:

- `secrets`: Cloud Secret Manager composition (`dep:clyote-secret-manager`). `gcp` is a
  compatibility alias of it.
- `gcp`: compatibility alias of `secrets`.
- `aws-secrets`: AWS Secrets Manager composition (`dep:clyote-aws-secrets`): `awssm:` references. It adds no Google Cloud crate and no rotation.
- `gcs`: GCS client and dedup staging helpers (`dep:clyote-formats`, `dep:clyote-gcs`, `dep:clyote-gcs-client`, `dep:clyote-gcp-auth`).
- `iceberg-rest`: Iceberg pre-run field IDs and snapshot publication through a REST catalog (`object`, `clyote-iceberg/publish`, `clyote-iceberg/rest`, `clyote-iceberg/sigv4`). No Google Cloud crate.
- `biglake`: the BigLake catalog on top of `iceberg-rest` (`gcs`, `clyote-iceberg/biglake`).
- `iceberg`: `iceberg-rest` and `biglake`.
- `events`: Post-commit domain event publication to Pub/Sub (`gcs`, `dep:clyote-pubsub`, `clyote-core/events`).

`clyote-transform-cli` has an empty default feature list and always enables `gcs`, `localfs`, `derived` and `secrets` in `clyote-runtime`. Post-commit output publication uses the opt-in `events`, `iceberg-rest`, `biglake` and `iceberg` features (the tool always links `gcs`, so `iceberg-rest` alone does not take the Google Cloud crates out of this binary):

```sh
cargo build --locked --release -p clyote
cargo build --locked --release -p clyote --features events,iceberg
```

One `clyote` is one build graph, and Cargo unifies features across the packages in it: `iceberg-rest`,
`iceberg` or `events` turns the feature on in `clyote-runtime` for extract, load and transform alike.
Runtime refusal decisions and feature-dependent tests therefore read `clyote_runtime::EVENTS_COMPILED`
and `clyote_runtime::ICEBERG_COMPILED` (on with `iceberg-rest`) rather than the dependent crate's own
`cfg!(feature = ...)`.

An Iceberg publication to a catalog of Amazon or Azure needs no Google Cloud code. `iceberg-rest` is
the feature for it, and `biglake` (or `iceberg`, which is both) adds the Google Cloud crates only when
a BigLake catalog is wanted:

```sh
cargo build --locked --release -p clyote --no-default-features --features s3,iceberg-rest
cargo build --locked --release -p clyote --no-default-features --features azure,iceberg-rest
```

The dependency-tree proof of the first line is written in `dev/scripts/check-features.sh`; it has not
been run yet. A build that names `biglake` or `iceberg` refuses nothing it did before the split.

## Checking supported feature combinations

`dev/scripts/check-features.sh` covers every combination of `http`, `gcs`, and `bigquery`, plus a
PostgreSQL-only build and a combined `http,gcs,bigquery,postgres,iceberg` build. It also checks the cloud-free
`local` profile and rejects GCP dependencies in its
tree. Explicit cloud-control, HTTP + GCP + DuckDB,
DuckDB-only, HTTP + DuckDB, PostgreSQL + DuckDB and HTTP + GCS + BigQuery + PostgreSQL + DuckDB
profiles cover additive composition. Together with each Google Cloud crate, `clyote-iceberg` with and without `biglake`, the `s3` build with `iceberg-rest`, `clyote-duckdb` and
`clyote-core`, this is a supported matrix rather than every possible feature set. Most feature sets are type-checked
and linted only; a few are built, tested and linted (see [What the matrix proves](#what-the-matrix-proves)). The script also proves, from
`cargo tree`, that each build lists only the Google Cloud crates it names: the default build lists
`clyote-gcs` and no `clyote-bigquery`, `clyote-pubsub` or `clyote-sheets`; with `events` it lists `clyote-pubsub`
and still no `clyote-bigquery`; with `s3,iceberg-rest` it lists `clyote-s3` and `clyote-iceberg` and no Google Cloud crate. `dev/scripts/check-transform-tree.sh` proves the same for `clyote-ops`,
`clyote-runtime` and `clyote-transform-cli`.

[CI](../../.github/workflows/gate.yml) calls the script and separately runs
workspace tests/Clippy with DuckDB, the five immutable external manifests and a
reviewed strict smoke baseline. `dev/scripts/install-ci-duckdb.sh` pins the Linux
library archive by version and SHA-256. Local macOS installations can set
`DUCKDB_LIB_DIR=/opt/homebrew/lib` and `DYLD_LIBRARY_PATH=/opt/homebrew/lib` when
that directory contains the matching library. Run the same matrix before merging:

```sh
dev/scripts/check-features.sh
```

The script is split into named groups, and CI runs each group as its own job (see
[Feature groups](#feature-groups)). Without an argument, or with `all`, it runs every group in one
process, which takes hours on a small machine; name the group your change touches instead, for
example `dev/scripts/check-features.sh databases`. `dev/scripts/check-features.sh list` prints the
group names. An unknown name, or a second argument, stops the script with status 2 before any
cargo call.

The script runs every check of the selected groups and does not stop at the first failure. It records each failed
build, test run, lint and tree proof, and ends with a summary that lists them; the exit status is
non-zero when the list is not empty. A failed build of a full profile skips the test run and lint of the same
combination. Two proofs run before any build and stop the script when they fail: every shipped
binary that links rustls prefers the post-quantum group, and the `local` tree names no Google Cloud
crate.

### What the matrix proves

The script makes two kinds of check, and each feature set gets one of them.

- **Type-checked and linted.** `cargo clippy --locked -p <package> --all-targets <features> -- -D warnings`.
  It type-checks every library, binary and test target with those features and denies warnings. It links
  nothing and writes metadata only, so it costs less than a build and a test run (a test run of `clyote` links up
  to 87 test executables). It proves that the code and the tests compile and lint cleanly with that feature
  set. It runs no test.
- **Built, tested and linted (a full profile).** `cargo build`, then `cargo test --no-fail-fast`, then the
  same `clippy` call. A failed build skips the other two steps. A full profile also proves that the package
  builds on its own, without the feature unification of its test and development dependencies.

The full profiles are chosen so that every test that a feature gate turns on or off runs at least once:

| Package | Full profiles | Why |
|---|---|---|
| `clyote` | `--no-default-features --features http,localfs` (the `small` profile); the default features (the `default` profile); `--all-features` (`everything`); `--no-default-features --features gcs`; `--no-default-features --features http,otel` | `--all-features` runs every test gated on a feature being on. The `small` and `default` profiles run the tests that need a destination or a feature to be off (`gcs`, `bigquery`, `postgres-destination`, `mysql`, `s3`, `iceberg-rest`, `otel`, `otel-otlp`). `gcs` alone is the only set with `gcs` and without `http`, so it runs the tests of a build without `http`. `http,otel` is the only set with `otel` and without `otel-otlp`. |
| `clyote-runtime` | `--no-default-features`; `--all-features` | The tests that need `secrets` to be off run with no features; the tests gated on `gcs` and `events` run with all of them. |
| `clyote-core` | no features; `--all-features` | The tests that need `protobuf` to be off run with no features; the `protobuf` targets and the `fuzzing` tests run with all of them. |
| `clyote-transform-cli` | the default features; `--all-features` | The tests that need `events` or `iceberg-rest` to be off run with the defaults; the destination and publication tests run with all features. |
| `clyote-enrich-cli` | the default features; `--all-features` | `drift_events` needs `events`; the destination tests need their features. |
| `clyote-iceberg` | the default features; `--all-features` | `rest_catalog`, `rest_live`, `bearer_hardening` and `iceberg_live` each need `rest`, `publish`, `sigv4` or `biglake`. |
| `clyote-postgres` | the default features; `--all-features` | `destination_db` needs the `destination` feature. |
| `clyote-pubsub` | the default features; `--all-features` | It has no test gated on its `otel` feature; its all-features run builds it with `otel`. |
| The Google Cloud crates, `clyote-sheets`, `clyote-transform`, `clyote-enrich-engine` | once | They have no feature that gates a test. |

Every other feature set of the matrix (about 51 of about 74, by reading the script) is type-checked and linted
only. That includes the `local` and `sql` profiles, every other combination of `http`, `gcs` and `bigquery`, the
single adapters and the database and DuckDB sets of `clyote`, `clyote-transform-cli` with `events`,
`iceberg-rest` and `iceberg`, and `clyote-runtime` with `gcs`, `localfs` and `iceberg-rest`. A test that no gate
selects runs in the full profiles of its package with the same result it had in these sets; the matrix does not
run it a second time for each set.

Not proved by the matrix: the packages that the script does not name (for example `clyote-ops`, `clyote-formats`,
`clyote-http` and the destination crates other than those above) are tested with `--all-features` by the manual
workflow `full-sweep.yml` and, with the workspace feature set, by the gate job. Their tests that need a feature to
be off (`clyote ops`: `gc_bounds`, `attachments_exit_codes`, `help` and `repartition_feature_off`) run in
neither. This was already so before the matrix changed.

No feature of a package in the matrix excludes another: no `compile_error!` is in the workspace, and `clyote`
and `clyote-runtime` already ran with `--all-features` in this script. `dev/scripts/sweep-package-tests.sh` (the
manual workflow `full-sweep.yml`) runs `cargo test -p <package> --all-features` for every workspace package. The
`--all-features` runs of `clyote-core`, `clyote-transform-cli`, `clyote-enrich-cli`, `clyote-iceberg`,
`clyote-postgres`, `clyote-gcs`, `clyote-bigquery`, `clyote-pubsub`, `clyote-duckdb` and `clyote-mysql` are new in
this script, and no result of them on the current tree is recorded here (unverified).

**Numbers, estimates from reading the script, not measured.** Before: about 74 feature-set checks (44 on `clyote`),
each a build, a test run and a lint, so about 222 cargo calls (74 builds, 74 test runs, 74 lints). After: 33 full
profiles (33 builds, 33 test runs, 33 lints) and 51 type-checks (51 lints), so about 150 cargo calls (33, 33, 84).
Of the 44 `clyote` sets, 5 are built and tested and 39 are type-checked. The groups `profiles`, `databases`,
`adapters` and `single-adapters` run mostly `clyote` and lose most of their build and test time; `every-feature`
is unchanged; the transform, enrich, runtime and core groups gain `--all-features` full runs of packages that
link DuckDB and the destination crates. No run of the changed script has been timed.

### Feature groups

| Group | Checks |
|---|---|
| `profiles` | The cloud-free `local` profile, then every combination of `http`, `gcs` and `bigquery`. Full: `gcs`; the rest type-checked. |
| `tested-profiles` | The tested profiles `small` (`http,localfs`) and `default` of [Tested profiles](#tested-profiles), both full. |
| `cloud-crates` | The `view`, `events`, telemetry, Sheets and `protobuf` builds of `clyote`; each Google Cloud crate and `clyote-iceberg`; the `s3` build with `iceberg-rest`; the dependency-tree proofs that a build lists only the Google Cloud crates it names, among them that `s3` with `iceberg-rest` lists none. Full: `http,otel` of `clyote`, the crates (default and, for those with features, all features); the other `clyote` sets are type-checked. |
| `databases` | The PostgreSQL and MySQL builds of `clyote` (source, IAM, destination); `clyote-postgres`; `clyote-mysql`. Full: `clyote-postgres` and `clyote-mysql` (default and all features); the `clyote` sets are type-checked. |
| `adapters` | The all-adapters build, the `gcp` and DuckDB builds of `clyote`, and `clyote-duckdb`. Full: `clyote-duckdb` (default and all features); the `clyote` sets are type-checked. |
| `every-feature` | `clyote --all-features` (full). |
| `single-adapters` | One build each of `clickhouse`, `snowflake`, `redshift`, `pubsub`, `kafka`, `sheets`, `files`, `mssql`, `s3` and `azure`, alone. All type-checked: the group has no full profile and stays so that its name and the workflow stay as they are. |
| `transform` | `clyote-transform`, `clyote-transform-cli` with the defaults (both full) and `dev/scripts/check-transform-tree.sh`. |
| `transform-features` | `clyote-transform-cli` with `events`, `iceberg-rest`, `iceberg`, and `events` with `iceberg` (type-checked), and with all features (full). |
| `enrich` | `clyote-enrich-engine` and `clyote-enrich-cli` (also with `events`). Full: the defaults and all features. |
| `runtime-core` | `clyote-runtime` and `clyote-core` (also with `protobuf`). Full: each with its defaults and with all features; the sets in between are type-checked. |
| `product-binary` | The `clyote` executable with every surface and the slim build without them (full), each surface alone and every feature at once (type-checked). |
| `ops` | `clyote-ops` with its defaults (full): the refusals of the adapters it was built without, which a workspace test run does not compile. |

Every group first states the two proofs that stop the script (the post-quantum preference of each
shipped binary and the cloud-free `local` tree), so a group job does not depend on another. A test of
the repository (`the_groups_together_run_exactly_the_checks_of_the_whole_matrix` in
`dev/tools/clyote-ci/tests/script_safety.rs`) runs every group and `all` against a fake cargo and
fails when a check is left out or runs in two groups.

In CI (`.github/workflows/gate.yml`) the job `feature-group` runs one group per matrix entry, in
parallel, with 60 minutes each and `fail-fast: false`, so one failed group does not hide the others.
The job `feature-matrix` needs `feature-group` and fails unless every group passed, also when a group
failed, was cancelled or did not run. It exists under that exact name because the branch rule of the
public repository requires a check named `feature-matrix`; no other job may take that name.

**Timing, measured and not measured.** One hosted run of the unsplit matrix took about three hours.
Its log gives the start of each section up to `clyote --all-features`, which started 78 minutes after
the run began. From those sections the measured work is: `profiles` about 25 minutes (the cold
`local` build alone took 7), `cloud-crates` about 20, the `clyote` builds of `databases` about 12 and
those of `adapters` about 21. The log used for this page ends at `--all-features`, so there is no
measurement of `every-feature`, `single-adapters`, the transform and enrich groups, nor of the
crates `clyote-postgres`, `clyote-mysql` and `clyote-duckdb`; the remaining time of the run was about
100 minutes for all of them together. The 60-minute limit is an estimate from that total and from
the fact that each group job starts with an empty build cache and so pays the cold build once. It has
not been observed on a split run. After the first split run, read the duration of each group job and
re-split any group that is near the limit.

The split run of 2026-12-21 (Gate run 50887952264) took 36 minutes for the `transform` group, 26 for
`profiles` and 26 for the group of enrich, runtime and core, so each of the three is now two groups.

Tests that need an adapter compile only with its feature. The missing-feature tests
(`cli/extract/tests/features.rs` and the `cfg(not(feature = ...))` tests in
`cli/extract/tests/unit/commands/tests.rs`) compile only into builds that leave the
feature out, and check the diagnostic above. A workspace test run compiles few of them, because the default
features of `clyote` turn the adapters of the other packages on. The full profiles of `clyote` run all of them
(the `small` profile leaves out the most, `gcs` alone is the build without `http`, and `http,otel` is the build
with `otel` and no exporter). A feature set that is only type-checked compiles these tests and does not run them.
