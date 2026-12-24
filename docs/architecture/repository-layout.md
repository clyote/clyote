# Repository layout

Clyote extracts and loads, a `transform` stage transforms, and `clyote enrich` is planned for enrichment. Each command has its directory in `cli/`, the transform and enrichment libraries are in `engine/`, and the core and the shared libraries are in `core/`. Source and destination adapters belong in `adapters/`, cloud providers in `providers/`, and each source and destination type has one YAML reference in `sources/` or `destinations/`. This page records where each part of the repository lives and where parts moved from.

## Dependency rule

A product does not depend on another product: extract-and-load, transform and enrich meet only in the shared crates of `core/` and in `sources/` and `destinations/`. The architecture test in `cli/extract/tests/architecture.rs` enforces the crate-level rules listed below, and the directory names do not change them.

## Naming rules

1. Use a plural name for a directory that holds one subdirectory per item of the same kind: `sources`, `destinations`, `examples`, `schemas`, `docs`.
2. Use a singular name for one thing: `cli`, `core`, `engine`, `deploy`, `dev`.

Name items in kebab-case.

## Top-level directories

| Directory | Contents |
|---|---|
| `cli/` | `clyote` (package `clyote`, the one executable that ships: it chooses the command surface and holds no logic) and one directory per surface: `extract` (extract and load, package `clyote-extract`), `ops` (`clyote ops`), `mcp` (`clyote mcp`), `transform` (the transform stages, package `clyote-transform-cli`) and `enrich` (`clyote enrich`, package `clyote-enrich-cli`, with a complete example project in `enrich/examples/`). Each surface is a library with a thin executable of its own, for development and tests. |
| `engine/` | The libraries of the two stages: `transform` (the SQL transform library `clyote-transform`) and `enrich` (the contract library of `clyote enrich`, package `clyote-enrich-engine`: the `enrich` and taxonomy parsers, column naming, digests). |
| `core/` | The core and the code the commands share: `core` (package `clyote-core`), `runtime` (the shared CLI run plumbing and post-commit publication, package `clyote-runtime`), `destinations` (the one registration of every destination, package `clyote-destinations`), `http` (the hardened HTTP client), `formats` (Avro, Parquet, dedup and Iceberg encoding) and `object-store` (the commit protocol's object store over a storage client). A `core/` crate never depends on an `adapters/`, `providers/`, `destinations/` or `sources/` directory; `runtime` and `destinations` alone wire adapters. |
| `sources/` | One YAML reference per source type: `api`, `view`, `sheets`, `postgres`, `files` and `derived`. The reusable API manifest `pokeapi` sits beside them. The adapters that read them live in `adapters/`. See [Adapters, providers and references](#adapters-providers-and-references). |
| `destinations/` | One YAML reference per destination type, each a `destination_manifest`. A type whose Cargo feature the build leaves out fails validation with `CLY-TYPE-NOT-COMPILED`. The writers live in `adapters/` and `providers/`. See [Adapters, providers and references](#adapters-providers-and-references). |
| `adapters/` | One directory per adapter: the source families and destination runtimes that read or write records, such as `postgres`, `mssql`, `clyote-view` and `snowflake`. |
| `providers/` | The cloud-account crates, `aws/`, `azure/` and `gcp/`: credentials, secret resolution and storage clients. They carry no records. Some destination crates still sit here; see [the pending move](#adapters-providers-and-references). |
| `docs/examples/` | Examples under `docs/` (there is no top-level `examples/` directory): one manifest for each streaming form, `streaming-source/`, `streaming-webhook/` and `streaming-grpc/`. They carry placeholder values and are documentation, not runtime configuration. Crate examples live in `core/core/examples/` and `cli/enrich/examples/`. |
| `schemas/` | The JSON Schemas of the document kinds. |
| `deploy/` | The `Dockerfile`, the release build script, the provenance records and deployment examples: Cloud Run and Kubernetes manifests, systemd units, orchestrator examples, templates for a separate pipelines repository and one Terraform example module (`deploy/terraform/multi-pipeline/`). The image carries no pipeline configuration; a deployment supplies it at runtime. The examples name no real project or account; the infrastructure of a real deployment lives outside this repository. |
| `docs/` | Operations guides, architecture records, compatibility records and references. |
| `dev/` | Development tooling: `benchmarks/`, `fuzz/`, `tools/` (Rust tooling such as `clyote-ci`) and `scripts/` (shell entry points for CI, image builds and measurements). |

Planning records, dated audits, planning tooling and spikes are kept outside the product repository, as recorded in [D13](product-layout-decisions-2026-11-26.md#d13-planning-records-stay-outside-the-product). The root also holds `Cargo.toml`, `Cargo.lock`, the toolchain pin, `deny.toml`, `.cargo/`, `.github/` and the license and policy files.

Cargo manifests keep their package names. The workspace members and the crate dependency paths point to the locations below.

## Adapters, providers and references

- **Adapter rule.** An adapter reads or writes records. A source family or a destination runtime is an adapter, and each one lives in `adapters/`.
- **Provider rule.** A provider supplies what a cloud account gives, such as credentials, secret resolution or a storage client. It carries no records, and it lives in `providers/`.
- **One-YAML rule.** Every source type and every destination type has exactly one YAML reference, `sources/<type>/manifest.yaml` or `destinations/<type>/manifest.yaml`, database types included. A destination reference is a `destination_manifest`. A source reference is a native manifest (`kind: manifest`) or the document or config its adapter reads. A native manifest for one API, such as `sources/pokeapi/0.1.0/manifest.yaml`, is an instance of the `api` type and needs no type name. A versioned manifest (`api`, `pokeapi`, `gtfs-realtime`) lives in one folder per published version, `sources/<id>/<x.y.z>/manifest.yaml` (with its sidecar files, for `gtfs-realtime` the descriptor), listed with the digest of every file in `sources/index.json`; the rule then holds for the newest version ([versions](../reference/sources/README.md#versions-of-the-official-manifests)). `core/core/tests/shipped_sources.rs` and `cli/extract/tests/destination_contracts.rs` fail when a registered type has no reference, or when a reference names a type the registry lacks.
- **Pending move.** `providers/aws/s3`, `providers/azure/blob`, `providers/gcp/bigquery` and `providers/gcp/gcs` write records, so under the adapter rule they belong in `adapters/`. They stay in `providers/` until after the release candidate.

## Crate categories

Every workspace member, including every tool and benchmark under `dev/`, belongs to one category. The architecture test in `cli/extract/tests/architecture.rs` lists the members of each category and fails when a new member is not classified, so a new crate is classified in the same change that adds it.

The core, `clyote-core`, is provider-agnostic. It must not depend on an adapter or on a cloud or file-format SDK. The adapters implement external effects, such as the HTTP, cloud storage, Parquet, DuckDB, local directory, files and PostgreSQL adapters. They depend on the core and not on each other, except for the edges recorded with a reason in the test. Two rules keep the Google Cloud crates apart: `clyote-gcs` never depends on `clyote-bigquery`, `clyote-pubsub` or `clyote-sheets`, so a GCS-only build contains none of them, and a `core/` crate (except `clyote-runtime` and `clyote-destinations`) never depends on an adapter, provider, `destinations/` or `sources/` crate. The shared runtime crate, `clyote-runtime` (`core/runtime`), holds the common CLI run plumbing (logging, limits, resources, secrets/GCS composition, invocation keys, run IDs, result formatting, exit codes, cancellation) and post-commit publication helpers (`events`, Iceberg snapshots, GCS staging/object execution) used by both `clyote` and `clyote-transform-cli`; core and adapters never depend on `clyote-runtime`, and `clyote-runtime` keeps its own `gcp`, `gcs`, `events`, and `iceberg` feature gates so default `clyote` builds never pull Pub/Sub or Iceberg. The composition roots are the packages `clyote` (the executable that ships), `clyote-extract`, `clyote-transform-cli`, `clyote-enrich-cli`, `clyote-ops` and `clyote-mcp`, the maintainer tools, and the benchmarks. They wire the adapters together, and nothing depends on them.

The transform crates hold the conversion from raw batches to derived batches. Today the only one is `clyote-transform` (`engine/transform`). A transform crate depends on third-party crates only, never on a workspace crate, so it has no route to the core or to an adapter. Core and adapters never depend on a transform crate. The one composition root that depends on one is `clyote-transform-cli`: `clyote run` reads what Clyote committed, runs the SQL with Clyote Transform, writes the output tables through the core's commit protocol, and publishes any declared Iceberg snapshots (`iceberg` feature) and domain events (`events` feature); `clyote sample PIPELINE.STAGE --input FILE` runs the SQL of a stage over a local file. Neither `clyote-transform-cli` nor `clyote-runtime` ever depends on the `clyote` package (and `clyote-runtime` never depends on `clyote-transform`, `clyote-transform-cli` or DataFusion), and both reach `clyote-http` only behind the opt-in `events` (Pub/Sub) or `iceberg` (Iceberg REST/BigLake) features. The packages `clyote-extract` and `clyote-ops` never depend on `clyote-transform`, `clyote-transform-cli` or DataFusion, under any feature set, and `clyote-extract` has no `transform` feature. See [Clyote Transform](../operations/transform.md).

`clyote enrich` follows the same pattern. `clyote-enrich-engine` (`engine/enrich`, the library of `clyote enrich`) is classified with the transform crates for every edge rule: it depends on third-party crates only, core, adapters and the shared runtime never depend on it, and only `clyote-enrich-cli` does. `clyote-enrich-cli` is a composition root. It never depends on the `clyote` package, `clyote-ops`, `clyote-transform`, `clyote-transform-cli` or DataFusion, and none of those depends on an enrich crate. Its workspace dependencies are a recorded list in `cli/extract/tests/architecture.rs`; the edge to `clyote-core` is a recorded exception that the core split removes. The Pipeline document gains an `enrich` key, a map of stages whose own keys the core keeps opaque. `clyote run` runs an enrich stage only with `--with-enrich`, as a `clyote enrich` child; `clyote validate` checks it offline. The `ENR-*` diagnostic codes are registered in `engine/enrich/registry/diagnostics.tsv`.

## Where a project, its configuration and its records live

A project is a folder with `pipelines/` and `manifests/`. These are the places around it, with the file that decides each one.

| What | Where it is kept | Decided by |
|---|---|---|
| The name of a Pipeline | `pipelines/<name>/pipeline.yaml` or `pipelines/<name>.yaml`, of the project or of `config/` of the home folder | `core/runtime/src/pipeline_arg.rs` |
| Control records | By default beside the data: `[<prefix>/]_clyote/control/` in a bucket or directory, tables of the database of a database destination. With a `control` block, the same object names in another bucket, or rows of `clyote_control_objects` in PostgreSQL, schema `clyote` unless another is named | `core/core/src/destinations/control_place.rs` (which store), `external_control.rs` (the block), `adapters/postgres/src/destination/block_control.rs` |
| Where records moved to | `[<prefix>/]_clyote/location/<pipeline id>/place.json`, beside the data | `core/object-store/src/store/location.rs` |
| Config location | A project folder; in a bucket `[<folder>/]_clyote/config/published/`; in PostgreSQL the tables `config_versions` and `config_files`, schema `clyote` unless another is named | `core/runtime/src/config_location.rs` (`address.rs` for the forms), `core/destinations/src/config_store.rs`, `adapters/postgres/src/destination/config_store.rs` |
| Shared settings | `settings.yaml` beside `pipelines/` and `manifests/` | `core/core/src/settings.rs` |
| Home folder | `~/.clyote`, with `config/`, `control/` and `data/`; `CLYOTE_CONFIG_DIR` names another | `core/core/src/home.rs` |

## Where the names are defined

Every name that carries the product's name is defined once, and the code reads it by path. Two files of `clyote-core` hold them: `core/core/src/product.rs` and `core/core/src/product/env.rs`. `clyote-core` is the lowest crate that every product crate reaches, so a name defined there needs no copy.

| Name | Defined in |
|---|---|
| The product name, its display name, the directory names of the user configuration and of a project | `product::NAME`, `product::DISPLAY_NAME`, `product::CONFIG_DIRECTORY_NAME`, `product::PROJECT_DIRECTORY` |
| The executables (`clyote`, `clyote-ops`, `clyote-mcp`, `clyote-transform`, `clyote-enrich`) | `product::binary` |
| The environment variable prefix and each variable the product code reads | `product::env` (`PREFIX`, one constant per variable, and `ALL`) |
| The prefix of the diagnostic codes | `product::diagnostic` (a code itself stays a literal: the registry files name it) |
| The telemetry namespace and the service names | `product::telemetry`, `product::binary` (an instrument, span or attribute stays a literal: the guard `core/core/tests/telemetry_docs.rs` reads it) |
| The document identifiers `api_version` and the view kind | `product::document` |
| The names of the HTTP headers the product sets and reads | `product::header` |
| The name, title and resource URI scheme of the MCP server | `product::mcp` and the macro `resource_uri!` |

Stored names stay out of these files. A `_clyote_*` column, the `_clyote` hidden area, a `clyote_*` control table, an ownership marker or a hashed identity string sits in users' data and keeps its own definition beside the code that reads it. A crate without a dependency on `clyote-core` (`clyote-gcp-auth`, `clyote-transform`, `clyote-enrich-engine` and the tools of `dev/`) keeps the few names it needs as its own constants.

To add a name, add it to one of the two files and use it by path. `product_names_are_defined_once` in `cli/extract/tests/architecture.rs` counts the literals that still spell these names in product source, in nine categories, and fails when a count rises above its ceiling or falls below it. A ceiling only goes down: replace a literal by its constant, then lower the ceiling to the number the test prints.

## Unit tests

A unit test of a private item stays compiled inside its crate as a `#[cfg(test)]` module, but its file lives under the crate's `tests/unit/` directory, at the path of the source file it tests. A test for `src/a/b.rs` is `tests/unit/a/b/tests.rs`. The source file declares it with `#[path]`, relative to its own directory:

```rust
#[cfg(test)]
#[path = "../../tests/unit/a/b/tests.rs"]
mod tests;
```

- A file loaded through `#[path]` is treated as a `mod.rs` file. A `mod x;` inside a moved test file therefore needs its own `#[path]`. Its file moves with the test, to the same place relative to it: a child of `tests/unit/a/b/tests.rs` lives in `tests/unit/a/b/tests/x.rs` and is declared with `#[path = "tests/x.rs"]`.
- `include_str!`, `include_bytes!` and fixture paths resolve from the file that contains them. Fixtures under the test's directory move with it.
- An inline `#[cfg(test)] mod tests { ... }` keeps its body in `src/`. When its children are unit-test files, one `#[path]` on the inline module names their directory, for example `#[path = "../tests/unit/tests"]`.
- `src/` holds no `tests.rs`, no `*_tests.rs` file and no `tests/` directory. Integration tests stay in each crate's `tests/` directory.

## Moves

The directories of 0.3.0. Package names did not change. `dev/tools/layout-clyote/` holds the script that made the move.

| Previous path | Current path |
|---|---|
| `clyote/core` | `core/core` |
| `clyote/cli` | `cli/extract` |
| `clyote/ops` | `cli/ops` |
| `clyote/mcp` | `cli/mcp` |
| `transform/cli` | `cli/transform` |
| `transform/engine` | `engine/transform` |
| `enrich/cli` | `cli/enrich` |
| `enrich/engine` | `engine/enrich` |
| `enrich/examples` | `cli/enrich/examples` |
| `common/runtime` | `core/runtime` |
| `common/destinations` | `core/destinations` |
| `common/http` | `core/http` |
| `common/formats` | `core/formats` |
| `common/object-store` | `core/object-store` |

## Product layout moves

| Previous path | Current path |
|---|---|
| `crates/clyote-core` | `core/core` |
| `crates/clyote-cli` | `cli/extract` |
| `crates/clyote-ops` | `cli/ops` |
| `crates/clyote-transform` | `engine/transform` |
| `crates/clyote-transform-cli` | `cli/transform` |
| (new) `clyote-enrich-engine` | `engine/enrich` |
| (new) `clyote-enrich-cli` | `cli/enrich` |
| `crates/clyote-http` | `core/http` |
| `crates/clyote-formats` | `core/formats` |
| `crates/clyote-runtime` | `core/runtime` |
| `crates/clyote-gcp` | `destinations/gcp`, then split (below) |
| `destinations/gcp` (package `clyote-gcp`, removed) | `providers/gcp/gcs` (package `clyote-gcs`): the GCS destination, object store, control store, binary transfer and attachment backup |
| the ADC token provider, lazy runtime and loopback endpoint check of `clyote-gcp` | `providers/gcp/gcp-auth` (package `clyote-gcp-auth`) |
| the Cloud Storage client port and its SDK implementation of `clyote-gcp` | `providers/gcp/gcs-client` (package `clyote-gcs-client`) |
| Secret Manager and its reference syntax in `clyote-gcp` | `providers/gcp/secret-manager` (package `clyote-secret-manager`) |
| the Pub/Sub publisher in `clyote-gcp` | `providers/gcp/pubsub` (package `clyote-pubsub`) |
| the BigQuery modules of `clyote-gcp` | `providers/gcp/bigquery` (package `clyote-bigquery`) |
| the Sheets source in `clyote-gcp` | `adapters/sheets` (package `clyote-sheets`) |
| the BigLake catalog client in `clyote-gcp` | `adapters/iceberg`, module `biglake` behind the `biglake` feature |
| `crates/clyote-duckdb` | `adapters/duckdb` |
| `crates/clyote-iceberg` | `adapters/iceberg` |
| `crates/clyote-local` | `adapters/local` |
| `crates/clyote-postgres` | `adapters/postgres` |
| `crates/clyote-view` | `adapters/clyote-view` |
| `crates/clyote-files` | `adapters/files` |
| `benchmarks/` | `dev/benchmarks/` |
| `fuzz/` | `dev/fuzz/` |
| `tools/` | `dev/tools/` |
| `scripts/` | `dev/scripts/` |
| `clyote.yaml` | Removed. |
| `data/` | Removed; the DuckDB example uses `target/pokeapi.duckdb`. |

There was no root `tests/` directory in the starting tree. Dated architecture records retain the paths they used when written.

## Earlier moves

These moves happened before the product layout.

| Old | New |
|---|---|
| `Dockerfile` | `deploy/Dockerfile` (the build context stays the repository root: `docker build --file deploy/Dockerfile .`) |
| `clyote.postgres.example.yaml` | `examples/postgres/{source,destination,pipeline}.yaml` |
| `pipelines/postgres.example.yaml` | `examples/postgres/pipeline.yaml` |
| `postman/simulations/` | Formerly moved to `sources/fleetio/simulations/`. The simulations have since been removed. |
| `destinations/postgres/destination.yaml` | `examples/postgres/destination.yaml` |
| `clyote.bigquery.example.yaml` | `examples/bigquery/{pipeline,destination}.yaml` |
| `destinations/bigquery/destination.example.yaml` | `examples/bigquery/destination.yaml` |
| (new) | `examples/pokeapi/{source,destination,pipeline}.yaml` |
| (new) | `deploy/example/README.md` |
| `infrastructure/terraform/**` | `clyote-deploy/gcp/**`, in the deployment repository that sits next to this one |
| `pipelines/pokeapi.yaml` | `examples/pokeapi/pipeline.yaml` (single-file fixture under `core/core/tests/fixtures/kindless-pokeapi/`) |
| `destinations/gcs/destination.yaml` | `examples/pokeapi/destination.yaml` |
| `destinations/duckdb/pokeapi.yaml` | `examples/pokeapi/destination-duckdb.yaml` |
| The Fleetio example pipelines and destinations, in the two top-level folders | Deleted with their tests. Fleetio is a source, so its example documents are not kept. |
| `sources/fleetio/extraction-plan.json` | Deleted with the Fleetio example documents it described. |
| `.postman/logs/postman-cli.log` | Deleted. `.postman/` is now ignored. |
| Planning records and `reviews/**` | Moved out of the product repository. Reviews and dated audits are kept outside it. |
| `crates/clyote-core/src/parent_batch.rs` and `parent_batch/inventory.rs` | Deleted. No `mod` declaration reached them, so they were never compiled. |

The Fleetio example pipelines and destinations were removed with their tests.
The converted Fleetio source manifest was removed on 2026-12-05 with the rest of the
converted corpus.
