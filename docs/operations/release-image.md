# Release image and release binaries

The [release workflow](../../.github/workflows/release.yml) builds the [product Dockerfile](../../deploy/Dockerfile) on native Linux amd64 and arm64 runners. It publishes one image, which starts `clyote` under `tini`. The first argument is the command: `run` for a load, its transform and enrich stages included (`clyote run -s PIPELINE.transform`, `clyote run --with-enrich`), `ops` for an operator command and `mcp` for the MCP server (see [scheduled transform and enrich jobs](deployment-contract.md#scheduled-transform-and-enrich-jobs)).

## Image contents

The [binary list](../../deploy/release-binaries.txt) names the package and its executable. The builder installs `clyote` in `/usr/local/bin/`. The executable holds the transform stages, so the builder compiles it with thin LTO and 16 codegen units rather than the fat LTO and one codegen unit of the `release` profile: fat LTO over the DataFusion SQL engine ran out of memory on a 16 GB builder. The exception is in [`deploy/build-binaries.sh`](../../deploy/build-binaries.sh).

The release images and tarballs are the default features of the package and `duckdb`, with DuckDB compiled from source and linked statically ([DuckDB in the release](build-features.md#duckdb-in-the-release)). To build another feature list, pass it with `--build-arg CLYOTE_FEATURES` to the Dockerfile, or use [`dev/scripts/cloud-build-release-image/`](../../dev/scripts/cloud-build-release-image/cloudbuild.yaml), which builds the release image and its binaries in Cloud Build into your own Artifact Registry and bucket (`_FEATURES` takes the same list).

The release image is published at `ghcr.io/clyote/clyote`. [`deploy/resolve-image.sh`](../../deploy/resolve-image.sh) resolves a release tag to its digest, verifies the signature and can copy the image to a registry of your own; see [the deployment contract](deployment-contract.md#resolve-a-release-image).

The builder checks each manifest against the [SHA-256 allowlist](../../sources/image-manifest-allowlist.sha256) before installing it under `/usr/share/clyote/manifests/<name>.yaml`. `clyote create pipeline --source <name>` copies a shipped manifest into `manifests/<name>/` of the project, where a Pipeline that names the manifest by id finds it. Supply other manifests through the [deployment configuration](clyote-config-outside-image.md).

The runtime is a distroless Debian 13 base, pinned by digest: glibc, the certificate authorities and time zones, with `libgcc_s` and `tini` from the Debian image of the same release, pinned too. It has no shell and no package manager; to trust an authority of your own, see [a private certificate authority](egress.md#a-private-certificate-authority). It runs as `clyote` (UID and GID 65532), in the directory `/home/clyote`, which is its `HOME`.

So `command` and a health check take the program and its arguments as a list: `run`, `serve` and `ops` work as before, and a line for `/bin/sh -c` does not. `docker exec` runs only what the image has, such as `docker exec <container> clyote --version`.

## A shell on top of the image

If a job needs a shell, for example a wrapper script, build an image of your own on top of the release image. This one adds BusyBox:

```dockerfile
FROM ghcr.io/clyote/clyote:<version>
USER root
COPY --from=busybox:1.37.0-musl@sha256:ab3c17bffe320906cb217e1ef8d840a2c188a4a133b53216f6f10acb6360981d /bin/busybox /bin/busybox
RUN ["/bin/busybox", "--install", "-s", "/bin"]
USER clyote
```

Pin the release image by digest too ([resolve a release image](deployment-contract.md#resolve-a-release-image)), and keep your image current: a new release of Clyote does not change it. A script then runs with `--entrypoint /bin/sh`, or with `/bin/sh` as the `command` of a Kubernetes container.

## Release assets

Each release has one `clyote-<version>-linux-<arch>.tar.gz` per Linux architecture, with the executable extracted from the runtime image, one `clyote-<version>-darwin-arm64.tar.gz` for macOS with Apple silicon, and [`install.sh`](install.md). Each archive also contains `LICENSE`, `NOTICE` and `THIRD_PARTY_NOTICES`. The release includes a SHA-256 checksum for each archive. The same documents are available as release assets and under `/usr/share/doc/clyote/` in the image. Clyote is licensed under Apache-2.0.

See the [release procedure](release.md) for tagging, signatures, digests, SBOMs and provenance.
