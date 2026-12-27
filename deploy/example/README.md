# Minimal deployment example

This example builds the Clyote image, creates a pipeline for GitHub issues and validates it. It needs no cloud access and no credentials. Creating the pipeline downloads the published GitHub manifest, so that step needs the network; the validation is offline.

Build the image from the repository root, which stays the build context:

```sh
docker build --file deploy/Dockerfile --tag clyote:local .
```

Generate a pipelines repository with one pipeline, which reads the issues of the public repository rust-lang/log, in a scratch directory, then validate it inside the image. `clyote create pipeline` writes the Pipeline document, and downloads the [GitHub manifest](https://github.com/clyote/clyote-sources/tree/main/github) into `manifests/official/github/<version>/` beside it; the Pipeline names it as `official:github@<version>`.

The image runs as UID and GID 65532 (`deploy/Dockerfile`), and `mktemp -d` makes a directory that only its owner can write, so the container needs your user to write into the scratch directory: run it with `--user "$(id -u):$(id -g)"`. Without it, the first command is expected to fail with a permission error on `/work`.

```sh
work="$(mktemp -d)"
user="$(id -u):$(id -g)"
docker run --rm --user "$user" --volume "$work:/work" clyote:local create pipeline github-issues --source github --source-value owner=rust-lang --source-value 'repositories=["log"]' --stream issues:incremental --write-mode append_deduped --destination gcs --destination-value bucket=example-bucket --destination-value format=parquet --dir /work/pipelines-repo --yes
docker run --rm --user "$user" --volume "$work:/work:ro" clyote:local validate pipeline /work/pipelines-repo/pipelines/github-issues/pipeline.yaml
```

**Example only, not run.** No run of either Docker command is recorded. The `--user` flag follows from the file modes above. That a UID with no entry in the image's `/etc/passwd` can run the two commands is expected, because they write only under `/work`, and unverified. The same two commands without a container are the native equivalent:

```sh
work="$(mktemp -d)"
cargo run --locked -p clyote -- create pipeline github-issues --source github --source-value owner=rust-lang --source-value 'repositories=["log"]' --stream issues:incremental --write-mode append_deduped --destination gcs --destination-value bucket=example-bucket --destination-value format=parquet --dir "$work/pipelines-repo" --yes
cargo run --locked -p clyote -- validate pipeline "$work/pipelines-repo/pipelines/github-issues/pipeline.yaml"
```

The generated Pipeline holds a source block and a destination block. The destination block holds the placeholder bucket `example-bucket`. Replace it before any real run. See [`clyote create pipeline`](../../docs/reference/cli.md#clyote-create-pipeline) for every flag.

Cloud infrastructure, identities and schedules are not part of this repository. The [deployment contract](../../docs/operations/deployment-contract.md) states what a deployment must set and what the runtime reads.
