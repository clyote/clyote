# Release

This page holds the release rules of the production image: the procedure, what the workflow proves, how to verify a published image, and the base-image pins.

The workflow is `.github/workflows/release.yml`. Its header records that it has run on GitHub as a dry run and as a tag push (the release candidates, `v0.1.0` and `v0.1.1` were published with it), and version tags exist in git through `v0.1.8`. This page does not say which of them the workflow published: the Actions page of the repository does. Every statement below about what a tag push does describes the workflow text and the Rust tests that hold it (`cli/extract/tests/release_workflow.rs`); a signed image is one that `cosign verify` accepts, as below.

## Which number comes next

Versions go up one at a time: 0.4.1, 0.4.2, 0.4.3. What a release asks of the person who upgrades decides which part goes up.

| Goes up | When | What the person does |
|---|---|---|
| `0.4.x` | Fixes and additions. Pipelines, manifests, stored state and commands keep working; an old form of a command may print one line with the new one | Upgrades |
| `0.x.0` | A command, a document or a default changes or goes away, or data, configuration or state move to another place | Reads the changelog, then upgrades |
| `1.0.0` | The commands, the documents and the output columns are declared stable | |

A security fix or a wrong result may have to refuse something that worked, even in `0.4.x`. The changelog then says so under `Changed` or `Fixed`.

## Release procedure

1. Move `## [Unreleased]` in `CHANGELOG.md` to `## [X.Y.Z] - YYYY-MM-DD` and leave a new empty `## [Unreleased]` above it. The section must not be empty.
2. Set `version = "X.Y.Z"` (or `"X.Y.Z-rc.N"` for a candidate) in the `[workspace.package]` table of `Cargo.toml`, put the same number in every `version = "=X.Y.Z"` of a dependency between the crates (`git ls-files '*Cargo.toml' | xargs sed -i 's/version = "=OLD"/version = "=X.Y.Z"/g'`; `packaging.rs` fails when one differs), put it in `cli/mcp/agent/.claude-plugin/plugin.json` too (a test of `clyote-mcp` fails when it differs) and in the image of the `clyote` service of `deploy/compose/compose.yaml` (`release_image.rs` fails when it differs), and let `Cargo.lock` follow. A candidate's section in `CHANGELOG.md` is then `## [X.Y.Z-rc.N]`.
3. Run the toolchain and pin tests: `cargo test -p clyote-extract --test integration -- toolchain_agreement:: dockerfile_pins:: workflow_policy:: packaging:: release_image::` and `cargo test -p clyote-extract --test release_workflow`.
4. Optionally run the [release sweep](release-sweep.md) by hand on the commit to tag. The tag workflow does not call it.
5. Start the workflow by hand first (Actions, Release, Run workflow). A manual run is always a dry run, see [Dry run](#dry-run). Then push `vX.Y.Z-rc.1` when you want a candidate first. That run publishes a GitHub pre-release and a signed image tagged `X.Y.Z-rc.1`, and nothing under a floating tag. Before the tag, take the executable of the dry run, add it with `clyote mcp install` to a real Claude Code and a real Codex in an empty home directory, and compare the tools each one shows with what the server lists, with and without `--allow-effects`. A client can leave a tool out without an error: 0.3.0 to 0.3.2 were released with four tools that Claude Code did not show.
6. Push `vX.Y.Z` from the commit that passed the dry run (and the Gate). The tag then publishes the files of that dry run and builds nothing, see [Promoting a dry run](#promoting-a-dry-run).
7. [Snapshot the schemas of the release](#snapshot-the-schemas-of-the-release) in the first commit after the tag. No build is needed.

A tag is only accepted for a commit on which the Gate workflow already succeeded: the `require-gate` job reads the checks of the tagged commit and fails with a message that names the missing or failed check. Push the tag after the Gate run of that commit on `main` has finished.

A tag that is not `vX.Y.Z` or `vX.Y.Z-rc.N` does not start the workflow. The two tag filters are glob patterns, not regular expressions: `+` repeats the character class before it and `.` is literal. `v0.1.0-rc.1` matches the second filter only. A release candidate is created as a pre-release and is never marked as the latest release.

## Publish the crates

`cargo install clyote` needs `clyote` and every crate it is made of on crates.io: 39 of them, which the `Packages` workflow packages on every change of a manifest. The release workflow publishes none of them. The first publication of a crate is made by hand with a token of its owner (`cargo login`); trusted publishing from a workflow can be set up only for a crate that exists. From the tagged commit, with a clean tree:

```bash
dev/scripts/publish-crates.py             # what would be published, and how long it takes
dev/scripts/publish-crates.py --execute   # publish, each crate after the ones it depends on
```

`--execute` stops unless `HEAD` is the commit of the tag `v<version>` and the tree is clean, untracked files included. Before it skips a version that is on the registry, and when the registry says a crate already exists, the script reads the owners of that crate and of `clyote` from crates.io, without a login and one request a second. They have to be the same: a name held by anybody else stops the run.

The registry accepts 5 new crates at once and then 1 every 10 minutes, so the first publication takes close to six hours; new versions go 30 at once and then 1 a minute. The script waits when the registry refuses, and a run that stops can be started again: it skips what is already there. Do not publish an empty crate to keep a name; the registry's policy forbids it. A published version cannot be replaced, only yanked.

## Snapshot the schemas of the release

The schemas of `schemas/` are a contract, and `core/core/tests/schema_snapshot.rs` compares the working tree with the newest snapshot of a release, and each snapshot with the one before it. A snapshot is a folder `core/core/tests/golden/schema-snapshot/X.Y.Z/` that holds every `schemas/*.schema.json` exactly as the tag `vX.Y.Z` published it. It is taken with `git show`, so it needs no build and no test run. After the tag is pushed, in the first commit of the next version:

```bash
rel=X.Y.Z
rev=v$rel   # the tag; before it exists, the release commit on main
dir=core/core/tests/golden/schema-snapshot/$rel
mkdir "$dir"
for f in $(git ls-tree --name-only "$rev" schemas/ | grep '\.schema\.json$'); do
  git show "$rev:$f" > "$dir/$(basename "$f")"
done
(cd "$dir" && sha256sum *.schema.json > SHA256SUMS)
printf 'release: %s\ncommit: %s\n' "$rel" "$(git rev-parse "$rev^{commit}")" > "$dir/SOURCE.txt"
```

Then:

- Add a third line to `SOURCE.txt` when the tag did not exist yet (for example `The tag did not exist when this was taken: this is the release commit on main`), and keep the command text of the older folders as the model.
- Move every `UNRELEASED` entry of `ALLOWED_BREAKING` in `schema_snapshot.rs` to `release: "X.Y.Z"`: the break shipped with that release. The list is otherwise left alone.
- Never edit a snapshot folder afterwards: `a_snapshot_is_the_files_its_digests_name` fails when a file is not the one its digest names. A tool that rewrites files across the repository (a rename, a formatter) must skip `core/core/tests/golden/schema-snapshot/`.
- A manifest in `sources/index.json` whose `min_clyote` is `X.Y.Z` is checked against `X.Y.Z/clyote-manifest.schema.json` from then on (see [the sources index](../reference/sources/README.md)).

## Dry run

A manual start (`workflow_dispatch`) takes no input and never publishes. It runs `verify` (with the tag the workspace version would get), `require-gate` (which passes without a query, because there is no tag to publish), and then, at the same time, the memory gate, the `build` job on both Linux architectures and the `macos` job. `assemble` waits for them, pushes the images to a registry it starts on the runner (the same script a tag runs), lists every file with its sha256 and attests that list and the archives. The registry login, the push to GitHub Container Registry, the signature and the GitHub release are skipped: the `publish` and `release` jobs run only for a pushed tag. The files stay as workflow artifacts (`release-packages-<arch>`, `release-images-<arch>`, `binary-size-<arch>`, `memory-gate`, `release-manifest-<tag>`).

A dry run proves the build, the packaging and the publication steps against a local registry. It does not prove the GitHub Container Registry permissions, the image signature or the release step, which only a tag push exercises.

## Promoting a dry run

For a pushed tag the `promote` job looks for a successful manual run of this workflow on the tagged commit that still holds every artifact, including `release-manifest-<tag>`. When it finds one, `memory-gate`, `build`, `macos` and `assemble` are skipped. `publish` downloads that run's artifacts, checks with `gh attestation verify` that the digest list was attested by this workflow for this commit, and checks every file against the list. A failed check stops the release; it does not fall back to a build. Without such a run the tag runs all four jobs itself. A candidate tag `vX.Y.Z-rc.N` cannot take the files of a run named `vX.Y.Z`, because the version is inside them. Workflow artifacts expire (90 days unless the repository says otherwise). No build of this workflow restores a cache.

## What each job proves

| Job | Proves |
|---|---|
| `verify` | The tag (the pushed tag, or for a manual run the tag the workspace version would get) equals the workspace `version`, or the tag without its `-rc.N` suffix does. `CHANGELOG.md` has a non-empty section named after the tag (`## [X.Y.Z-rc.N]`) or after the tag without the suffix (`## [X.Y.Z]`); an `-rc` tag may use `## [Unreleased]` instead. `Cargo.lock` resolves with `--locked`. The section becomes the release notes. |
| `require-gate` | For a tag push, the checks `gate`, `feature-matrix`, `postgres`, `mysql`, `mssql` and `repair-emulators` of the Gate workflow (`gate.yml`) concluded `success` on the tagged commit. The job reads them with the workflow token (`checks: read`) and names each check that is missing, still running or not successful. `gcs-emulator` has no `continue-on-error` and fails the Gate workflow when it fails, but it is not in this list and is not read here. A manual dry run passes without a query. |
| `promote` | For a tag push, names a successful dry run of the same commit that still holds every artifact, or none. See [Promoting a dry run](#promoting-a-dry-run). |
| `memory-gate` | The hosted cgroup gate at 512 MiB and 1 GiB passes, the same workflow as `.github/workflows/memory-gate.yml` (NFR-9). It runs beside the builds, and nothing is published before it passes. |
| `build` | On native amd64 and arm64 runners: the runtime image of `deploy/Dockerfile`, checked in the local image store (the image as shipped runs a Pipeline, with no network) and written as an OCI archive with an SBOM and provenance; the Linux archive; the binary size. Fails when the executable needs a glibc above 2.34. Publishes nothing. |
| `macos` | On the macOS runner: the `darwin-arm64` archive, built with `deploy/build-binaries.sh`, installed with `install.sh` and with the Homebrew formula from a loopback server. Records what macOS does with a downloaded executable. |
| `assemble` | Rehearses the publication against a local registry, writes the sha256 list of every artifact and attests it and the archives (`id-token: write`, `attestations: write`). |
| `publish` | In the environment `release`. Checks the attestation and every digest, pushes the two images of the OCI archives and joins them into one image index `<image>:<version>`. The index digest is signed keylessly with cosign, and the job fails unless `cosign verify` accepts the signature for this workflow and the GitHub OIDC issuer. The SBOM is extracted and must be non-empty JSON. |
| `release` | In the environment `release`. The GitHub release carries the changelog section, the image digest, the release numbers rendered by `clyote-ci memory-report` (cgroup peaks and binary sizes), the SBOM, the size files, the Linux and macOS archives and their checksums, `install.sh` with this version written in it, the Homebrew formula `clyote.rb`, `LICENSE`, `NOTICE`, `THIRD_PARTY_NOTICES` and the JSON schemas under `schemas/`. An `-rc` tag creates a pre-release. |

`clyote-ci memory-report` measures a file with `fs::metadata`. The `build` job keeps only the byte count, so the `release` job creates an empty file of exactly that size to stand in for the binary. The page shows the real size, and no instruction here relies on that file's content.

The release job's notes are the changelog text. They do not claim anything about the gate beyond the numbers page that is appended to them.

## Verify a published image

The image is `ghcr.io/clyote/clyote` in lower case. The release asset `image-digest.txt` names the exact reference with its digest.

```
cosign verify ghcr.io/clyote/clyote@sha256:<digest> \
  --certificate-identity-regexp '^https://github.com/clyote/clyote/.github/workflows/release.yml@refs/tags/v' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

The command needs cosign v2 and no key or secret: the signature is keyless, bound to the workflow identity above. Use the digest, never a tag, when you deploy. [`deploy/resolve-image.sh`](../../deploy/resolve-image.sh) reads the digest of a release tag, runs this check with the same identity and prints the verified reference.

The SBOM of each platform is in the release asset `sbom-<version>.spdx.json`. To read it from the registry instead:

```
docker buildx imagetools inspect ghcr.io/clyote/clyote@sha256:<digest> --format '{{ json .SBOM }}'
```

The provenance attestation is read the same way with `--format '{{ json .Provenance }}'`. BuildKit provenance describes how the image was built. This page makes no claim about a SLSA level.

## Decisions

- **Registry.** The workflow pushes to GitHub Container Registry, `ghcr.io/clyote/clyote`, with the job's `GITHUB_TOKEN` (`packages: write`). The maintainers chose this registry and image name. To change it, edit the `REGISTRY` and `IMAGE_REPOSITORY` values in `release.yml` and the login step that uses them; the image name is pinned there and does not follow the name of the repository, which is `clyote/clyote`.
- **No floating tags.** The workflow never pushes `latest` or any other moving tag. Each image is tagged `<version>` (the index) and `<version>-amd64`, `<version>-arm64`, and is deployed by digest. `release_workflow.rs` fails when the workflow contains the text `:latest`, or a push or an index creation without a version tag.
- **Attestation of the files.** `assemble` uses `actions/attest-build-provenance`, pinned by commit, and `publish` checks it with `gh attestation verify`. For a public repository the attestation is also recorded in the public Sigstore transparency log, dry runs included.
- **Cosign.** The workflow installs cosign with `go install github.com/sigstore/cosign/v2/cmd/cosign@v2.6.5` (released 2026-08-06), so no third-party action is trusted. The Go module proxy and the checksum database pin the code. Move to a newer v2 release by editing `COSIGN_VERSION`, after the release is at least 14 days old.
- **One image.** The `runtime` target of `deploy/Dockerfile` is released; `clyote ops` runs in it.

## Maintainer actions the workflow cannot do

The repository holds no secret for any step below.

1. Confirm the contact in `SECURITY.md`. The repository has no `.github/CODEOWNERS` yet; add one when there is a team to review.
2. After the first push to GHCR, set the package visibility (public or private) and link the package to the repository in the GitHub package settings. A private package needs a pull credential for every consumer.
3. Run the memory gate once on a hosted runner and read its result, so a failing gate does not first appear on a release tag.
4. Confirm that both base-image digests name image indexes with `linux/amd64` and `linux/arm64` (see the check below). A single-platform digest fails one of the two native builds.
5. In a fork or a new repository that adopts the workflow, run `vX.Y.Z-rc.1` there first: the registry, the package visibility, the environment `release` and the OIDC permission are settings of each repository, and a dry run cannot prove them (see [Dry run](#dry-run)).
6. Create the environment `release` (Settings, Environments) and, when a human should approve a release, add a required reviewer to it. The `publish` and `release` jobs name this environment and wait for that approval. No job before them writes to the registry.
7. Once: create the public repository `clyote/homebrew-tap` and copy [`deploy/homebrew/update-formula.yml`](../../deploy/homebrew/update-formula.yml) to its `.github/workflows/`. It copies `clyote.rb` of the latest release into `Formula/` daily with the tap's own token; after a release, `gh workflow run update-formula.yml --repo clyote/homebrew-tap` does it at once.
8. Decide the version policy text (semantic versioning); this page does not state one.

## Build images

The `build` job pulls two images that never become part of a release image: BuildKit (`moby/buildkit`), which runs the build, and the SBOM generator (`docker/buildkit-syft-scanner`). `release.yml` names both as `name:tag@sha256:<digest>`, each an image index with `linux/amd64` and `linux/arm64`, and `release_workflow.rs` refuses a builder or a generator without a digest. Dependabot does not read them. To move one, read the digest of the new tag with `docker buildx imagetools inspect <image>:<tag> --format '{{json .Manifest.Digest}}'`, change the tag and the digest together, and check the change with a [dry run](#dry-run).

## Base images

NFR-10 requires each release's base images to be pinned by digest. The production `deploy/Dockerfile` has three external base images. Each `FROM` line names the readable tag, then the digest, in the form `name:tag@sha256:<digest>`. Docker builds from the digest; the tag stays readable for people and for Dependabot.

| Stage | Reference | Digest read |
|---|---|---|
| `builder` (the toolchain image, default of `GATE_TOOLCHAIN_IMAGE`) | `rust:1.98.1-slim-bookworm@sha256:ff521445a372125ed4f76e1453a1f8098f2d05332d1601d30db1c1f62757e730` | 2026-11-12 |
| `system` (default of `GATE_RUNTIME_IMAGE`): where `libgcc_s` and `tini` come from | `debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979` | 2026-12-25 |
| `rootfs`: the runtime | `gcr.io/distroless/base-nossl-debian13:nonroot@sha256:a6d287ece9070d33e24682f426e24c95f3ee30ca5a5ffc0826d6be87aba0441b` | 2026-12-25 |

The runtime has no shell, so the memory gate measures the executables in the Debian image of the same release, with the same glibc. `system` and `rootfs` must name the same Debian release.

The `builder` digest was read from the local image store, which records the digest a tag resolved to when the image was pulled, and later from the registry; the other two were read from their registries. Each is an image index that lists `linux/amd64` and `linux/arm64`, so the check below passes for all three. Repeat it whenever a digest changes.

### Update a base image

1. Read the new digest with `docker buildx imagetools inspect <tag> --format '{{json .Manifest.Digest}}'`.
2. Edit the `FROM` line in `deploy/Dockerfile` and the digest date in this table. For `builder` and `system`, edit the matching default in `dev/scripts/memory-cgroup-gate.sh` too.
3. Run `cargo test -p clyote-extract --test integration dockerfile_pins::`. The test fails when a `FROM` names an external image without a digest, when a digest is not 64 lowercase hex digits, when the gate defaults differ from the Dockerfile's references, or when `rootfs` is not the distroless image of the Debian release of `system`.
4. When a tag is raised, change the digest with it; a tag change that keeps the old digest pins the old image.

The test checks the shape of the digest, not its value. It cannot tell whether a digest is correct or still exists in the registry.

### Maintainer check: both architectures

Each digest must name an image index that lists `linux/amd64` and `linux/arm64`. A digest that names a single platform breaks the build for the other architecture. A maintainer checks this before the first release:

```
docker buildx imagetools inspect rust:1.98.1-slim-bookworm
docker buildx imagetools inspect debian:trixie-slim
docker buildx imagetools inspect gcr.io/distroless/base-nossl-debian13:nonroot
```

Inspect the pinned digest itself, for example `docker buildx imagetools inspect rust@sha256:<digest>`, to check the exact artifact rather than whatever the tag points to today. `crane manifest` gives the same answer. The repository's tests do not run this check.

### Known gaps

- The `system` stage installs `tini` with `apt-get` without a version pin. A digest fixes the base image only, so two builds from the same digest can install different versions of it. `libgcc_s` comes with the pinned image.
- `dev/scripts/memory-cgroup-gate.sh` uses the references of `builder` and `system` by default, so the gate measures what the product ships on the Debian release it ships. Setting `GATE_TOOLCHAIN_IMAGE` or `GATE_RUNTIME_IMAGE` overrides them for that run only. Only `memory-cgroup-gate.sh pull` pulls an image, and the workflow calls it before the cgroup-version check; `run` refuses when the runtime image is missing. The cgroup-version check starts a container from the pinned gate image.
