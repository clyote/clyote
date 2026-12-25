# Fuzz harness

Coverage-guided fuzz targets for the template, strict JSON, document and manifest parsers in `clyote-core`.
The harness compiles on stable. Coverage-guided runs with sanitizer instrumentation use nightly.
This package is outside the workspace: the workspace build, test run and `Cargo.lock` never see it.

## Targets

| Target        | Entry point                                | Feature set                  |
|---------------|--------------------------------------------|------------------------------|
| `strict_json` | `clyote_core::fuzz_api::strict_json`        | `fuzzing`                    |
| `template`    | `clyote_core::fuzz_api::template`           | `fuzzing`                    |
| `document`    | `clyote_core::fuzz_api::document`           | `fuzzing`                    |
| `manifest`    | `clyote_core::fuzz_api::manifest`           | `fuzzing`                    |

`dev/fuzz/Cargo.toml` enables `fuzzing` on `clyote-core`. The `fuzzing` feature is never set by a product build.

## Install

```sh
cargo install cargo-fuzz
rustup toolchain install nightly
```

## Run

From the root of the repository:

```sh
cargo +nightly fuzz run --fuzz-dir dev/fuzz template -- -max_total_time=600
```

Replace `template` with `strict_json`, `document` or `manifest` for the other targets.
The manifest target uses a dedicated corpus to reach reference expansion and parameter
binding. For a bounded smoke run without modifying the checked-in corpus:

```sh
corpus=$(mktemp -d)
cp dev/fuzz/corpus/manifest/* "$corpus/"
cargo +nightly fuzz run --fuzz-dir dev/fuzz manifest "$corpus" -- -runs=1000
```

## Crashes

A crash writes its input to `dev/fuzz/artifacts/<target>/`. To turn it into a regression test:

1. Copy the input bytes into a test in `core/core`.
2. Call the same `clyote_core::fuzz_api` function from a `#[cfg(feature = "fuzzing")]` test, or call the parser directly.
3. Run `cargo test -p clyote-core --features fuzzing --lib fuzz_api`.

## Corpus

Seed inputs in `dev/fuzz/corpus/<target>/` are committed. Newly discovered inputs stay local: keep them out of git, or minimize them with `cargo +nightly fuzz cmin --fuzz-dir dev/fuzz <target>` before committing.

## In CI

The job `fuzz` of `.github/workflows/supply-chain.yml` runs each target for five minutes with its committed corpus, on the weekly run and on a run by hand, never on a pull request or a push. A crash fails the job, and its input is kept as the artifact `fuzz-crashes`. The workflow pins `cargo-fuzz` by version and the nightly toolchain by date. Name a new target in that job; `workflow_policy.rs` fails until you do.
