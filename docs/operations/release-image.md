# Release image and release binaries

The [release workflow](../../.github/workflows/release.yml) builds the [product Dockerfile](../../deploy/Dockerfile) on native Linux amd64 and arm64 runners. The default target, `runtime`, starts `clyote` under `tini`. The `ops` target starts `clyote-ops` under the same supervisor. Both images hold the same files: one `clyote` executable and the links to it, so a job that runs `clyote-transform`, `clyote-enrich` or `clyote-mcp` replaces the entrypoint (see [scheduled transform and enrich jobs](deployment-contract.md#scheduled-transform-and-enrich-jobs)).

## Image contents

The [binary list](../../deploy/release-binaries.txt) names the package, its executable and the further names that link to it. The builder installs `clyote` in `/usr/local/bin/` with the links `clyote-ops`, `clyote-transform`, `clyote-enrich` and `clyote-mcp`. Both images use the pinned Debian base and run as `clyote` (UID and GID 65532). The executable holds Clyote Transform, so the builder compiles it with thin LTO and 16 codegen units rather than the fat LTO and one codegen unit of the `release` profile: fat LTO over the DataFusion SQL engine ran out of memory on a 16 GB builder. The exception is in [`deploy/build-binaries.sh`](../../deploy/build-binaries.sh).

The release images and tarballs are the default build. To build another feature list, pass it with `--build-arg CLYOTE_FEATURES` to the Dockerfile, or use [`dev/scripts/cloud-build-release-image/`](../../dev/scripts/cloud-build-release-image/cloudbuild.yaml), which builds the release image and its binaries in Cloud Build into your own Artifact Registry and bucket (`_FEATURES` takes the same list).

The release image is published at `ghcr.io/clyote/clyote`. [`deploy/resolve-image.sh`](../../deploy/resolve-image.sh) resolves a release tag to its digest, verifies the signature and can copy the image to a registry of your own; see [the deployment contract](deployment-contract.md#resolve-a-release-image).

The builder checks each manifest against the [SHA-256 allowlist](../../sources/image-manifest-allowlist.sha256) before installing it under `/usr/share/clyote/manifests/<name>.yaml`. `clyote pipeline create --source <name>` copies a shipped manifest into `manifests/<name>/` of the bundle, where a Pipeline that names the manifest by id finds it. Supply other manifests through the [deployment configuration](clyote-config-outside-image.md).

## Release assets

Each release has one `clyote-<version>-linux-<arch>.tar.gz` per architecture. It contains the executable extracted from the runtime image, the links to it, `LICENSE`, `NOTICE` and `THIRD_PARTY_NOTICES`. The release includes a SHA-256 checksum for each archive. The same documents are available as release assets and under `/usr/share/doc/clyote/` in the image. Clyote is licensed under Apache-2.0.

See the [release procedure](release.md) for tagging, signatures, digests, SBOMs and provenance.
