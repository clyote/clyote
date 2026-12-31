# Contributing to Clyote

Thank you for helping. Clyote is a personal open-source project with a single maintainer (see [GOVERNANCE.md](GOVERNANCE.md)), and pull requests from outside are welcome. Product code and tests are Rust. An API is a manifest (`kind: manifest`), written as YAML, so adding an API needs no Rust.
A question or a loose idea goes to [Discussions](https://github.com/clyote/clyote/discussions); a bug or a request with a clear shape is an [issue](https://github.com/clyote/clyote/issues/new/choose).

Read the [README](README.md), the [glossary](docs/reference/glossary.md) and the [build features guide](docs/operations/build-features.md) first. Take part under the [Code of Conduct](CODE_OF_CONDUCT.md). Report a security problem privately, never in an issue or a pull request: see [SECURITY.md](SECURITY.md).

## How a change gets merged

1. **Open an issue first for anything large** (a new source or destination type, a change to a document format or an output column). A bug fix or a documentation fix needs no issue.
2. **Fork the repository and branch from `main`.** Build and test on your own machine: the checks below run locally, and nothing stops you from compiling.
3. **Commit with a sign-off** (see [Sign your commits](#sign-your-commits)).
4. **Open a pull request against `main`** and fill in the template. The hosted CI is the gate: the [Gate workflow](.github/workflows/gate.yml) runs the same script as your local run, plus the database and emulator jobs that need containers. The first run of a new contributor may wait for a maintainer to approve it.
5. **Review.** Expect questions about compatibility (see the checklist in the template). Push fixes as new commits; do not force-push over a review in progress.
6. **Squash merge.** `main` accepts pull requests only, and only by squash merge, so each pull request becomes one commit on `main`. The title of the pull request becomes the title of that commit: write it as a short imperative sentence in the style of `git log` (for example `Refuse a pipeline whose stream names repeat`), and put the why in the description. The maintainer keeps the `Signed-off-by` lines of the pull request in the merged commit.

A release tag is cut only from a commit of `main` on which the required checks succeeded; contributors never tag. See [Release](docs/operations/release.md).

## Sign your commits

Clyote takes contributions under the [Developer Certificate of Origin](https://developercertificate.org/), version 1.1 (the DCO). There is no contributor licence agreement (CLA) and no copyright assignment: you keep the copyright of your work.

By signing off you certify, in short, that:

- you wrote the contribution, or you have the right to submit it under the project's open-source licence (Apache-2.0); or
- it builds on earlier work that is under a suitable open-source licence and you have the right to submit your changes to it under that licence; or
- someone else gave it to you with those same certifications and you have not changed it; and
- you understand that the contribution and the sign-off, with the name and email address in it, are public and kept for as long as the project's history is.

That is a summary, not the text: the certificate itself is at [developercertificate.org](https://developercertificate.org/), and it is what you agree to.

Every commit of a pull request carries a line like this, with your real name and an email address you can be reached at:

```text
Signed-off-by: Jane Doe <jane@example.com>
```

Git adds it for you:

```sh
git commit -s -m "Refuse a pipeline whose stream names repeat"
```

`-s` takes the name and address from `git config user.name` and `git config user.email`. GitHub's no-reply address from your email settings works. To sign commits you already made, run `git commit --amend -s --no-edit` for the last one, or `git rebase --signoff main` for all the commits of your branch, then push again. The maintainer checks for the line before a merge and may ask you to add it.

## Toolchain

- `rust-toolchain.toml` pins the Rust toolchain. `rustup` installs it on first use.
- Pass `--locked` to every Cargo command.
- Commit `Cargo.lock` changes together with the dependency change that causes them.

**Rust versions.** `rust-version` in `Cargo.toml` is the minimum supported version. `rust-toolchain.toml`, the `deploy/Dockerfile` and `dev/scripts/memory-cgroup-gate.sh` use the pinned toolchain.
The minimum may be older than the pinned toolchain, never newer. Today the two are equal, so the gate already builds with the minimum and no separate workflow does.
`cargo test -p clyote-extract --test integration toolchain_agreement::` checks these rules, and fails when the two differ and no job builds with the minimum.

## DuckDB needs a native library

The `duckdb` crate links a system libduckdb 1.5.6. It does not bundle one.
Set `DUCKDB_LIB_DIR` to an absolute path of a directory that holds the matching library.

- Linux: `dev/scripts/install-ci-duckdb.sh <dir>` downloads the pinned archive and checks its SHA-256.
  Then set `DUCKDB_LIB_DIR` and `LD_LIBRARY_PATH` to `<dir>`.
- macOS with Homebrew: set `DUCKDB_LIB_DIR=/opt/homebrew/lib` and `DYLD_LIBRARY_PATH=/opt/homebrew/lib`,
  only when that directory holds libduckdb 1.5.6.

The release does not link that library: `deploy/build-duckdb.sh <dir>` compiles DuckDB from its source into one
static library, which `deploy/build-binaries.sh` links when `DUCKDB_LIB_DIR` names `<dir>`. It takes a C++
compiler, CMake and several minutes, and development builds do not need it. A change of the `duckdb` crate
changes the version and the commit in that script in the same commit; a test checks that they agree.

## Checks before a pull request

Run the gate from the repository root. `.github/workflows/gate.yml` calls the same script, step by step.

```sh
dev/scripts/gate.sh
```

It runs these steps in order. Name one or more to run only those, for example `dev/scripts/gate.sh fmt clippy`.

| Step | What it runs | What it needs |
|---|---|---|
| `fmt` | `cargo fmt --all -- --check` | nothing |
| `clippy` | Clippy on the workspace and all targets, with warnings denied | libduckdb |
| `test` | `cargo test --workspace` | libduckdb |
| `deny` | `cargo deny check licenses bans sources advisories` | `cargo-deny` 0.20.2 |

To check one feature profile only, pass its name first: `dev/scripts/gate.sh --profile small` runs `fmt`, `clippy` and `test` of the `clyote-extract` package (and `clippy` of `clyote`) with the features of that profile. The profiles (`small`, `default`, `sql`, `everything`) and their commands are in [build features](docs/operations/build-features.md#tested-profiles). Only `fmt`, `clippy` and `test` take a profile, and CI does not use the flag.

While you work, run only what you touch. The whole `gate.sh test` step takes a long time, and the hosted Gate runs it for your pull request in any case. The shortest commands:

| To | Run | Needs libduckdb |
|---|---|---|
| Test one package | `cargo test --locked -p clyote-core` | no |
| Test one file | `cargo test --locked -p clyote-extract --test architecture` | no |
| Test one file of the `integration` target, where most files are merged | `cargo test --locked -p clyote-extract --test integration toolchain_agreement::` | no |
| Run one test | the command of its file with the test's name after it; for the `integration` target, after the `::` (`toolchain_agreement::NAME`) | no |
| Build the binary for a trial, at `target/debug/clyote` | `cargo build --locked -p clyote` | no |
| Run the full gate | `dev/scripts/gate.sh` | yes (and `cargo-deny`) |

The `clippy` and `test` steps use the features `clyote-extract/duckdb,clyote-extract/bigquery,clyote-extract/postgres,clyote-extract/iceberg`. The script holds that list in one place.

The `test` step includes `repository_hygiene`, which fails on a tracked file that names
a real account, a project number, a home directory or a private address. See [Placeholders](#placeholders).
It also includes `workflow_policy`, which fails when a workflow names a path filter, a package or a script that does not exist.

The `test` step also runs the fast profile of the audit regression battery (`cli/extract/tests/audit_regression.rs`): the `clyote` binary against a loopback source and a fake Cloud Storage, with no network. The scenarios that wait for a 90 s lease to expire are the full profile, about four minutes, and run only when named; so do the two streaming tests that kill a run between staging and commit (`streaming_source_run`, `-- --ignored full_a_kill`). The `full-profile` job of the release sweep runs both:

```sh
dev/scripts/gate.sh battery
```

A test of that file named `open_*` reproduces an open defect and is ignored with the finding's id. The change that fixes the defect removes the attribute.

Run these when your change touches them:

- `dev/scripts/check-host.sh`: tests for the `clyote-ci` tooling with its fixtures. It needs no Docker.
- `dev/scripts/check-features.sh <group>`: the feature matrix, one named group at a time
  (`dev/scripts/check-features.sh list` prints them). Run the group your change touches before
  merging changes to adapters, feature gates or the composition root. Without an argument it runs
  every group in one process, which takes hours on a small machine. CI runs each group as its own job.
  See [build features](docs/operations/build-features.md#feature-groups).
- `cargo audit`, with `cargo-audit` 0.23.0: see [supply-chain checks](docs/operations/supply-chain.md).

The PostgreSQL, MySQL and SQL Server container gates and the Linux memory gate run only in
GitHub Actions, in `.github/workflows/gate.yml` and `memory-gate.yml`. Each container job runs the
destination suite of its server through `dev/scripts/test-{postgres,mysql,mssql}-local.sh --external` and
then its repair proof, and fails unless the number of tests it ran is the number written in the workflow
(`dev/scripts/count-executed-tests.sh`).
The Gate workflow reports the checks `gate`, `feature-matrix` (one check that joins the parallel
`feature-group` jobs), `postgres`, `mysql`, `mssql` and `repair-emulators` (the last two run the
SQL Server suite and its repair proof, and the repair proof of the object stores, see
[repair](docs/reference/repair.md#evidence-per-destination)). The check `gcs-emulator` (the Cloud Storage client, the commit path
and the write-mode suite against the floci-gcp emulator) fails the workflow run when it fails; whether it blocks a merge is the
ruleset's decision, and a release tag does not read it. A release
tag is accepted only when those six checks succeeded for the tagged commit, see
[Release](docs/operations/release.md).
The release sweep (every package with all features, the database and emulator suites, the memory gate)
is the workflow `.github/workflows/full-sweep.yml`, started by hand from the Actions tab. See
[Release sweep](docs/operations/release-sweep.md).
`.github/workflows/ci-platforms.yml` builds the shipped binaries and runs the library tests on
Linux x86_64, Linux arm64 and macOS arm64, the platforms Clyote is distributed for.

## Building on small machines

The workspace `[profile.release]` uses fat LTO (`lto = "fat"`) with a single codegen unit (`codegen-units = 1`). That combination is slow and memory-hungry: a single `cargo build --release -p clyote-transform-cli` took 1,185.7 s wall clock (1,388 s user) on a 10-core, 16 GiB machine with `CARGO_BUILD_JOBS=2`. Heavy local Cargo builds also need disk space: use `CARGO_BUILD_JOBS=2`, `--locked`, one target directory for each worktree, debug info disabled (`CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0`), incremental compilation off (`CARGO_INCREMENTAL=0`), and at least 15 GiB of free disk space before starting.

When building on a laptop or constrained host:

- **Never put `CARGO_TARGET_DIR` on a RAM-backed filesystem** (such as a `tmpfs` `/tmp`), because intermediate artifacts compete directly with the compiler and linker for memory.
- **Limit compiler parallelism** with `CARGO_BUILD_JOBS=2` (or `1` on very tight RAM), and scope commands with `-p <crate>` instead of building the entire workspace at once.
- **Use the `release-dev` profile** for local optimized builds (`cargo build --locked --profile release-dev -p clyote`). It inherits `release` and sets `lto = "thin"` and `codegen-units = 16`. Release images and published artifacts keep `--release`; `deploy/build-binaries.sh` builds a `clyote` that holds Clyote Transform with the `release-dev` values for LTO and codegen units.

## Worktrees and live-driver tests

- **Worktree target directories:** Keep the default, one `target/` directory for each `git worktree`, and do not point two worktrees at one `CARGO_TARGET_DIR`. Cargo gives a workspace crate the same artifact name in both and judges it fresh by file times, so a worktree can silently reuse a crate built from the other one's sources, or fail on an item its own sources do have. Each directory can take tens of gigabytes: run `cargo clean` before you remove a worktree.
- **Live-driver tests:** Default `cargo test` runs strictly offline using in-memory or fake ports. Tests that hit real cloud services, PostgreSQL instances, or live HTTP drivers are marked `#[ignore]` and run only opt-in with explicit credentials or project environment variables.

## Architecture rules

- Core crates stay provider-agnostic. `clyote-core` must not depend on an adapter crate or an IO SDK,
  and its source must not name a destination provider such as BigQuery.
  Adapters register with the core through the destination contract.
  `cli/extract/tests/architecture.rs` enforces these rules, and `cargo test --workspace` runs it.
- Transform crates, such as `engine/transform`, depend on third-party crates only. Core and adapters never
  depend on one. The `clyote-transform-cli` package (`cli/transform`) is the one command surface that depends on
  `clyote-transform`, and it never depends on `clyote-http` or `clyote-extract`. `clyote-extract` and
  `clyote-ops` never depend on `clyote-transform`, `clyote-transform-cli` or DataFusion, under any feature set; the
  `clyote` package (`cli/clyote`) reaches them only through `clyote-transform-cli`, behind its `transform` feature.
  Dev-dependencies count too: `architecture.rs` reads them for these rules, and
  `dev/scripts/check-transform-tree.sh` proves them on the resolved dependency trees.
- A name that carries the product's name (an executable, an environment variable, the diagnostic prefix,
  a header, a document identifier, the MCP server name) is defined once, in `core/core/src/product.rs` or
  `core/core/src/product/env.rs`, and used by path. `product_names_are_defined_once` in
  `architecture.rs` counts the literals that still spell one, and its ceilings only go down. See
  [Where the names are defined](docs/architecture/repository-layout.md#where-the-names-are-defined).
- An API is a manifest, with `api_version: clyote/v1` and `kind: manifest`. Add an API as YAML, not as
  Rust, in [clyote-sources](https://github.com/clyote/clyote-sources), which publishes it: this
  repository holds no manifest of a real API outside `tests/` and the documentation, and
  `cli/extract/tests/repository_hygiene.rs` fails when one appears. A test that needs a manifest of an
  API reads the shared test data (`core/core/tests/fixtures/<id>/manifests/<id>/manifest.yaml`), and
  takes a made-up API at `example.com` where that says as much. No test reads the public registry:
  `cli/extract/tests/support/registry.rs` serves one on the machine.
- `sources/` holds one document for each source type the program reads by itself, such as
  `sources/postgres/manifest.yaml`, the `kind: postgres` document of the built-in `postgres` source
  type (see [PostgreSQL source](docs/reference/sources/postgres.md)).
  `core/core/tests/shipped_sources.rs` fails when a directory of `sources/` holds anything else.
- The manifest format is a contract: a change to a schema or to the loader never turns a manifest
  that loaded into one that is refused. Three test files guard it.
  `core/core/tests/manifest_goldens.rs` pins what the loader makes of the manifests of the shared test
  data (cursor meaning, primary key, schema and definition digests) in
  `core/core/tests/golden/lowered-manifests/`.
  `core/core/tests/unit/manifest/corpus.rs` loads every manifest the repository keeps (examples,
  fixtures, documentation blocks). `core/core/tests/schema_snapshot.rs` compares every
  schema of `schemas/` with the snapshot of the last release in
  `core/core/tests/golden/schema-snapshot/`, and each snapshot with the one before it, and fails on a
  breaking difference (a removed property or enum value, a new required property, a narrowed type or
  bound, a changed default) unless the owner accepted it in the test's `ALLOWED_BREAKING` list. A new
  optional property, a new enum value or a new alternative at the end of a `oneOf` is additive and passes.
  After a release, snapshot its schemas with the `git show` commands of
  [Snapshot the schemas of the release](docs/operations/release.md#snapshot-the-schemas-of-the-release);
  no build is needed.

## Vocabulary

The [glossary](docs/reference/glossary.md) is a review rule. A change to a schema, a command, a flag, a diagnostic, a file name or a document uses the term the glossary gives for a concept, and none of the terms its last column lists. A reviewer refuses a change that brings one back.

Two tests of the `test` step hold part of the rule:

- `cli/extract/tests/vocabulary.rs` reads the help of every `clyote` command, the schemas and the registered diagnostics; the `vocabulary` test of `cli/transform`, `cli/enrich` and `cli/ops` reads the help of its own binary. It fails on a term the glossary bans, and on the name of another tool's manifest format. Clyote is never described as a version, variant, derivative or alternative of another product.
- `cli/extract/tests/readme_default_quickstart.rs` runs the commands of the README's quickstart as they are written. `cli/extract/tests/readme_quickstart.rs` does the same for the DuckDB quickstart of [Run locally](docs/operations/run-locally.md), and `cli/extract/tests/run_locally_guide.rs` and `cli/ops/tests/run_locally_guide.rs` for its local directory sections. Change a quickstart and its test together.

[Names in the code](docs/architecture/names.md) says the word for each idea and the verb for each act in Rust code. Two tests of `architecture.rs` refuse the verbs and the short names it replaces.

## Unit tests

Put the file of a new unit test under the crate's `tests/unit/`, at the path of the source file it tests: a test of `src/a/b.rs` goes in `tests/unit/a/b/tests.rs`. Declare it in `src/a/b.rs` with `#[cfg(test)]`, then `#[path = "../../tests/unit/a/b/tests.rs"]`, then `mod tests;`, where the path is relative to the directory of `src/a/b.rs`. A nested `mod` line in the test file needs its own `#[path]`, and its files and fixtures go beside it in the same layout. Do not add a `tests.rs`, a `*_tests.rs` file or a `tests/` directory under `src/`. See [repository layout](docs/architecture/repository-layout.md#unit-tests).

## Pull requests

Before you open one:

- Run the [checks](#checks-before-a-pull-request) that your change touches.
- Add tests with the change: new behaviour comes with tests that cover it, and a fix comes with a test that fails without it. They run in the hosted Gate.
- Add a line under `## [Unreleased]` in [CHANGELOG.md](CHANGELOG.md) for each user-visible change.
- Keep a change to one purpose. A mechanical change (a rename, a reformat) goes in its own pull request.
- Never commit credentials, tokens or customer data, including in test fixtures.
- Describe behaviour in your own words. The repository does not name other products that an idea came from or that Clyote is compared with, and an API's specifics belong in its manifest, never in neutral code or tests.

The pull request template carries the compatibility checklist. These contracts are why it exists:

- **The manifest contract.** A manifest that loaded keeps loading, in every published version of every published source. A change to a schema or to the loader that refuses a document that was accepted is a breaking change.
- **The output contract.** The columns, control names, stored state and commit layout that a release writes stay readable by the next one. A change ships a supported migration, or stays compatible: nothing already extracted may be lost.
- **The diagnostics registry.** Every failure path has a diagnostic code with a hint of at most 160 characters. A new code is a row in a TSV of `core/core/registry/` (or `engine/enrich/registry/`) and in [docs/reference/diagnostics.md](docs/reference/diagnostics.md), which a test generates and counts.
- **Generated and golden files.** `dev/scripts/regenerate.sh` rewrites them in one go: the pages made from code, the golden files and the help trees. The script names the two that stay by hand. It compiles the workspace. Read its diff before you commit it: a golden file is what the product promises.
- **Files compiled into a crate.** A published crate holds only its own directory, so the destination manifests, the schemas, the source type manifests, three documentation pages and the Enrich diagnostics registry are copied to the `packaged/` directory of the crate that compiles them in. Edit the original, then run `dev/scripts/sync-packaged-files.py`; a test fails on a copy that differs.
- **The documentation.** A change to a command, a flag, a document field, a code or a name updates the page that states it, in the same pull request.

## Placeholders

This repository holds the product only. Real accounts, projects, buckets, machine paths and
contacts stay out of tracked files. Use these placeholders in code, fixtures and docs:

| What | Placeholder |
|---|---|
| GCP project ID | `example-project` |
| GCP project number in prose or docs | `PROJECT_NUMBER` |
| GCP project number in a parsed fixture or test | `12345`, never a twelve-digit number |
| Secret Manager reference | `projects/example-project/secrets/<name>/versions/latest`, or `projects/12345/...` where a number is needed |
| Cloud Storage bucket | `example-bucket` |
| Home directory in a command | `$HOME` |
| Maintainer name or email | leave it out |

Email addresses are allowed only on reserved example domains (`example.com`, `example.net`,
`example.org`) and reserved top-level domains (`.invalid`, `.test`). The hygiene test
`cli/extract/tests/repository_hygiene.rs` enforces these rules, and its allowlist gives a
reason per entry.

## License and contribution terms

Clyote is open source under the Apache License, Version 2.0 ([LICENSE](LICENSE)). The copyright is held by the author named in [NOTICE](NOTICE); contributors keep the copyright of their own contributions.

Unless you explicitly state otherwise, any contribution you intentionally submit for inclusion in Clyote, as defined in the Apache-2.0 license, is licensed under the Apache License, Version 2.0, without any additional terms or conditions. Inbound licence equals outbound licence.

The sign-off described in [Sign your commits](#sign-your-commits) is how you certify the right to submit a change. Third-party material keeps its own license; see [third-party notices](docs/compatibility/THIRD_PARTY_NOTICES.md).
