# Supply-chain checks

CI has to check dependency vulnerabilities and licenses, update dependencies automatically, and keep workflows safe. This page covers the first and third parts. No CI job checks the minimum supported Rust version yet; `rust-version` in `Cargo.toml` declares it (see [CONTRIBUTING.md](../../CONTRIBUTING.md#toolchain)).

## What runs

| Check | Where | What it enforces |
|---|---|---|
| `cargo deny check licenses bans sources advisories` | job `deny` in `.github/workflows/supply-chain.yml`, through `dev/scripts/gate.sh deny` | License allow-list, banned crates, wildcard version requirements, crate sources, RustSec advisories and yanked crates in `Cargo.lock` |
| `cargo audit` | job `deny`, later step | RustSec advisories. Unmaintained, unsound and notice advisories are warnings, and warnings fail the job |
| CodeQL, query suite `security-extended` | `.github/workflows/codeql.yml` | Static analysis of the workflows, the Python scripts and the Rust code |
| Workflow policy | `cli/extract/tests/workflow_policy.rs`, run by `cargo test` | Every workflow in `.github/workflows/` |
| zizmor 1.33.1 | job `zizmor` | Weaknesses of severity high and above in the workflows and in the Dependabot configuration |
| grype 0.124.0, through [`dev/scripts/scan-image.sh`](../../dev/scripts/scan-image.sh) | job `grype`, and `.github/workflows/compose.yml` | Vulnerabilities of the image of severity high and above that have a fix |
| OpenSSF Scorecard 2.6.0 | `.github/workflows/scorecard.yml`, on push to `main` and every Monday | Nothing: it publishes a [score from 0 to 10](https://scorecard.dev/viewer/?uri=github.com/clyote/clyote) |
| CodeRabbit | the GitHub app, on each pull request, with `.coderabbit.yaml` | Nothing: a second reader whose comments the maintainer weighs |
| `cargo fuzz`, the targets of [`dev/fuzz`](../../dev/fuzz/README.md) | job `fuzz`, on the weekly run and on demand only | Five minutes for each parser; a crash fails the job and its input is kept |
| Audit record | this page, section of 2026-11-26 | The advisories found, fixed and accepted, with the follow-up that removes each acceptance |

The job `deny` runs the first two tools: they read the same advisory database and the same `Cargo.lock`. The `cargo audit` steps run even when `cargo deny` fails, so one run reports both. The workflow runs on pull requests that change `Cargo.lock`, a `Cargo.toml`, `deny.toml`, `.cargo/audit.toml`, `dev/scripts/gate.sh`, `dev/scripts/scan-image.sh`, `deploy/Dockerfile`, `.github/dependabot.yml` or a workflow. It also runs on push to `main`, every Monday at 04:23 UTC and on demand. The weekly run finds advisories that appear without a code change.

The configuration files are `deny.toml` and `.cargo/audit.toml`; `osv-scanner.toml` holds the same exceptions for the Scorecard. The workflow installs `cargo-deny` 0.20.2, `cargo-audit` 0.23.0 and `cargo-fuzz` 0.13.2 with `cargo install --locked`, and fuzzes with the toolchain `nightly-2026-12-10`. Change a tool version in the workflow and in this page together. zizmor and grype run from their images, pinned by version and digest, in the workflow and in `scan-image.sh`.

## CodeQL

`codeql.yml` reads three languages, each without a build (`build-mode: none`): `actions` reads the workflows, `python` the Python files, and `rust` the Rust files of every package. Files of tests are left out (`paths-ignore`): the keys and addresses in them are test data. For Rust, CodeQL still runs the build scripts and macros of the dependencies, to read what they generate. It runs on every pull request, on push to `main`, every Monday at 04:41 UTC and on demand, and its results are in the code scanning alerts of the repository. The default setup of code scanning must be off in the settings of the repository: it does not take Rust, and while it is on GitHub refuses the results of this workflow.

## Scorecard

Some of its checks cannot pass here: `Code-Review` counts approvals of a second person and `Contributors` counts companies, and the project has one maintainer. `Maintained` is 0 until the repository is 90 days old. Read the reason of a check before acting on its number.

## The image

The job `grype` builds the `rootfs` stage of `deploy/Dockerfile`: every OS package of the release image, without compiling Clyote, so it takes minutes. `compose.yml` scans the whole image of the commit. The scan fails only for a vulnerability that has a fix (`--only-fixed`), because one that has none cannot be acted on here; to list all of them, run grype without that option. When the job fails, update the digests of the base images ([base images](release.md#update-a-base-image)); a new release is what gives users the fix.

grype reads the OS packages from the package database of the image. It does not read what is compiled into `clyote`: the crates are checked in `Cargo.lock` by the job `deny`, and DuckDB as said below.

## Workflow policy

The test holds every workflow to these rules:

- Top-level `permissions` is a mapping. A `write` grant is refused unless `WRITE_ALLOWED` names the file, job and permission. Only `id-token`, `packages`, `contents`, `attestations` and `security-events` may ever be `write`. `write-all` is refused.
- No workflow triggers on `pull_request_target`.
- Every `uses:` is a local reusable workflow (`./.github/workflows/...`) or an action pinned to a 40-character commit SHA. Keep the version in a trailing comment, such as `# v4`.
- Every job that runs steps has `timeout-minutes`. A job that calls a reusable workflow has neither a runner nor a timeout; the called file is checked on its own.
- `runs-on` is `ubuntu-24.04`, `ubuntu-24.04-arm` or `macos-15`. `-latest` aliases are refused.
- No `run:` script interpolates `github.event`, `github.head_ref`, `github.ref_name` or an input (`inputs.`), and none pipes `curl` or `wget` into `sh`, `bash` or `sudo`. A script takes such a value from `env`.
- The image of every service container is named by digest, after its tag: `name:tag@sha256:<digest>`. Dependabot does not move these.
- Every `actions/checkout` step says `persist-credentials: false`, so the token does not stay in the git configuration for later steps. A job that runs `git fetch` afterwards needs no token: the repository is public.

Existing violations are listed in `KNOWN_GAPS` in the test, with a reason. The test fails on any violation not in that list and on any listed gap that no longer occurs, so a fixed gap must be removed from the list. Do not add a gap to hide a new violation. Fix the workflow, or get an owner decision recorded in the change.

## License allow-list

`deny.toml` lists the SPDX identifiers that the current dependency graph uses. A dual-licensed expression such as `MIT OR Apache-2.0` passes when one alternative is allowed. `LGPL-2.1-or-later` is not listed because it appears only as an alternative of such an expression. `Apache-2.0 WITH LLVM-exception` is listed as a whole, because cargo-deny matches license exceptions that way.

A license outside the list fails the check. Add one only in a reviewed change that states the reason and the crates that need it.

## Adding an exception

Every exception needs four things: the advisory ID or license, the crate, a reason, and a review date 30 days later. Name an owner by GitHub login in the reason. Remove the entry when the cause is gone.

- Advisory, in `deny.toml`, under `[advisories]`:

  ```toml
  ignore = [
      { id = "RUSTSEC-YYYY-NNNN", reason = "crate foo, found on 2026-11-12, review by 2026-12-12, owner: github-login" },
  ]
  ```

- Advisory, in `.cargo/audit.toml`, under `[advisories]`. `cargo-audit` takes plain IDs, so put the reason in a comment above the entry:

  ```toml
  # RUSTSEC-YYYY-NNNN: crate foo, found on 2026-11-12, review by 2026-12-12, owner: github-login
  ignore = ["RUSTSEC-YYYY-NNNN"]
  ```

- Advisory, in `osv-scanner.toml`, which the OpenSSF Scorecard reads. An advisory of a crate that `dev/fuzz/Cargo.lock` holds goes in `dev/fuzz/osv-scanner.toml` too. After `effectiveUntil` the advisory counts again:

  ```toml
  [[IgnoredVulns]]
  id = "RUSTSEC-YYYY-NNNN"
  effectiveUntil = 2026-12-12
  reason = "crate foo, found on 2026-11-12, owner: github-login"
  ```

  Keep the three files in step. An advisory ignored in only one of `deny.toml` and `.cargo/audit.toml` fails one of the two checks. Remove an entry from all of them when the crate leaves `Cargo.lock`: `cargo deny` warns `advisory-not-detected` for an entry that matches nothing.

- License, in `deny.toml`: add the SPDX identifier to `allow` with a comment that names the crate and the reason.
- Ban or source: change `[bans]` or `[sources]` in `deny.toml`. Name the reason in the entry.

Raise a new advisory with the maintainers before changing a dependency to satisfy it. The maintainers decide between an upgrade and a reviewed exception.

## Dependency updates

Dependabot opens pull requests against `main` ([configuration](../../.github/dependabot.yml)):

- Security updates, when an advisory names a fixed version.
- Each week, one pull request for all of it together (a multi-ecosystem group): `Cargo.lock` inside the version requirements the manifests already state (`versioning-strategy: lockfile-only`), the pinned GitHub Actions, and the digests and patch tags of the base images of `deploy/Dockerfile`.

The weekly pull request takes a release only once it is 7 days old (`cooldown`), so that a release that is withdrawn or found malicious in its first days is not proposed. Security updates do not wait.

A change of a version requirement in a `Cargo.toml` (a new minor of a `0.x` crate, a new major), a new Rust toolchain and a new Debian release are done by hand, in batches. Every change reaches `main` through a pull request that passes the required checks. A change to `Cargo.lock` is committed with the dependency change that causes it.


## Audit record of 2026-11-26

Run locally with `cargo-audit 0.23.0` and `cargo-deny 0.20.2`, the versions the
workflow installs, against `Cargo.lock` at this date.

The first run exposed two configuration defects that would have failed the
workflow before it checked anything:

- `.cargo/audit.toml` was missing the `quiet` key that cargo-audit 0.23
  requires in `[output]`.
- `cargo deny check bans` treated every path dependency as a wildcard because
  the workspace crates were publishable. The 22 member crates without
  `publish = false` now carry it; `deny.toml` keeps `allow-wildcard-paths`.
  The crates of the `clyote` command have since become publishable: their
  dependencies on each other name the exact version, so they are no wildcard.

The run then found 32 advisories. These were fixed by compatible lock-file
updates and one API migration:

| Crate | Change | Advisories removed |
|---|---|---|
| `ctutils` | 0.4.2 to 0.4.8 | RUSTSEC-2026-0385 |
| `url` | 2.5.8 to 2.5.9 | RUSTSEC-2026-0592 |
| `rustls`, `rustls-webpki` | 0.23.45 to 0.23.46, 0.103.15 to 0.103.17 | RUSTSEC-2026-0346, -0347, -0348, -0349, -0382 |
| `webpki-roots`, `webpki-root-certs` | 1.0.9 to 1.0.12 | RUSTSEC-2026-0381, -0383 |
| `quinn-proto`, `quinn-udp` | 0.11.18 to 0.11.19, 0.5.15 to 0.5.16 | RUSTSEC-2026-0523, -0524, -0538 |
| `zstd`, `zstd-safe`, `zstd-sys` | 0.13.3 to 0.13.6, 7.3.0 to 7.4.2, 2.1.0 to 2.2.0 | RUSTSEC-2026-0391, -0398, -0403, -0410 |
| `rustix` | 1.1.5 to 1.1.6 | RUSTSEC-2026-0486 |
| `arrow-data` (DuckDB's Arrow 58) | 58.4.0 to 58.4.1 | RUSTSEC-2026-0442 |
| `yoke`, `yoke-derive` | 0.8.3 to 0.8.4 | yanked crate warning |
| `quick-xml` | 0.38.4 to 0.41.0, with `XmlVersion::Implicit1_0` passed to `xml_content` and the attribute read moved to `decoded_and_normalized_value` | RUSTSEC-2026-0194, -0195 |
| `zip` (runtime decoder) | 4.6.1 to 9.8.2 | RUSTSEC-2026-0367, -0368, -0369, -0429, -0545, -0547, -0548 |

**DuckDB** reaches the release as C++ source, which `cargo deny` and `cargo audit` do not read.
`deploy/build-duckdb.sh` fetches the release tag from `github.com/duckdb/duckdb` and stops unless it is the pinned
commit. An advisory against DuckDB or the code its source carries has to be watched at the DuckDB project. The
license files of that source are in `THIRD_PARTY_NOTICES` of each archive and image.

What remains is recorded with a reason and a review date in `deny.toml` and
`.cargo/audit.toml`:

- **`zip` 6.0.0 (seven advisories, including the critical RUSTSEC-2026-0369)**.
  It is the build-dependency of `libduckdb-sys` that unpacks the static
  library; the runtime decoder is 9.8.2, and the affected extract/AES/stream
  APIs are unused. The build-dependency upgrade is tracked separately.
- **`chrono`, `chrono-tz`, `humantime`, `paste`**: unmaintained, no fixed
  release upstream (RUSTSEC-2026-0542, -0543, -0555, -2024-0436).

Result: `cargo audit` exits 0 and `cargo deny check` reports advisories, bans,
licenses and sources all ok. Reviewed again on 2026-12-31 (`cargo tree --invert` for each crate): none of the four has a fixed release.

- `chrono` and `chrono-tz`: Arrow, DataFusion and `orc-rust` depend on both, so neither can leave the tree. Our own crates use `chrono`, and `clyote-core` uses `chrono-tz`.
- `humantime`: only `object_store` 0.13.2 brings it in. `object_store` 0.14.3 no longer uses it, and DataFusion 56 takes that line, so the upgrade to DataFusion 56 removes it.
- `paste`: only `datafusion-functions-json` brings it in. Its latest release, 0.56.0, still uses it; its repository has dropped it since, in no release yet.

Next review by 2027-01-30.

Update of 2026-11-29: `zip` 6.0.0 is no longer in `Cargo.lock` (only 9.8.2 is), so its seven
entries matched nothing and `cargo deny` warned `advisory-not-detected` for each. They were
removed from `deny.toml` and `.cargo/audit.toml`. Four entries remain in each file.
