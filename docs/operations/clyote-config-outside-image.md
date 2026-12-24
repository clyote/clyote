# Supplying Clyote configuration outside the image

The release image contains the binaries and the official manifests. A Pipeline names its
manifest by id, and `clyote create pipeline --source github` copies the shipped manifest into
`manifests/github/` of the bundle and pins it in `product.lock`. Publish a Pipeline
outside the image and deploy a service with this command (all names are placeholders):

```sh
clyote serve gs://<bucket>/_clyote/config/pipelines/<name>.yaml --port 8080
```

The runtime service account needs permission to read the configuration objects. Each service
reads its configuration at startup and keeps a private temporary snapshot for its run children;
a bucket change takes effect when a new instance starts. A Pipeline holds its source and
destination as blocks that name a manifest by id. The service fetches the Pipeline at
`_clyote/config/pipelines/<name>.yaml` and its source manifest at
`_clyote/config/manifests/<id>/manifest.yaml`, the `manifests/<id>/manifest.yaml` of the bundle whose
`pipelines/` folder holds the Pipeline. A destination is compiled into the binary, so nothing is
fetched for it. A
Pipeline in the retired form, which linked Source and Destination documents, is refused. A link
cannot select another bucket or escape the expected prefix. Each fetched object is limited to 16 MiB.

## A bundle in Cloud Storage, Amazon S3 or Azure Blob Storage

The same object names work in three kinds of bucket, with `run` and with `serve`:

```sh
clyote run gs://<bucket>/_clyote/config/pipelines/<name>.yaml
clyote run s3://<bucket>/_clyote/config/pipelines/<name>.yaml
clyote serve az://<container>/_clyote/config/pipelines/<name>.yaml --port 8080
```

`s3://` and `az://` bundles are experimental: they were tried only against emulators.

The address names the bucket and the object, and nothing else. `?` and `#` are refused in an
`s3://` or `az://` address, so that no signature or token is written in one. Everything else comes
from the environment:

| Address | Build feature | What the environment gives |
|---|---|---|
| `gs://` | `gcp` | Application default credentials. |
| `s3://` | `s3` | The region from `AWS_REGION` or `AWS_DEFAULT_REGION` (else `us-east-1`) and the credential chain of the `s3` destination. Another endpoint: `AWS_ENDPOINT_URL_S3`, else `AWS_ENDPOINT_URL`. |
| `az://` | `azure` | The storage account from `AZURE_STORAGE_ACCOUNT`, required. The authorization is the first one set: `AZURE_STORAGE_KEY`, `AZURE_STORAGE_SAS_TOKEN`, a workload identity (`AZURE_FEDERATED_TOKEN_FILE`), else the managed identity (`AZURE_CLIENT_ID` picks one). Another endpoint: `AZURE_STORAGE_SERVICE_ENDPOINT`. |

A custom endpoint is `https`, or plain `http` on a loopback address. A build without the feature
refuses the address and names the feature.

These variables are read for the bundle only. The `source` and `destination` blocks of the Pipeline
keep their own settings, such as `region`, `endpoint` and `account`.

A Pipeline read from a bucket can name a destination whose run state Clyote can open: `gcs`, `s3`,
`azure_blob`, `bigquery`, `databricks`, `postgres`, `mysql`, `mssql`, `snowflake` and `redshift`.
`bigquery` and `databricks` still need `CLYOTE_CONTROL_BUCKET`. It can name `pubsub`, `sheets` or
`kafka` with a `control` block that is not `local`. It cannot name `local` or `duckdb`, which write
to the disk of the machine that runs. `devnull` and `clickhouse` are refused too.

One path of the machine is still read: `network.extra_ca_file` of the `source` block. It is never
fetched from the bucket, and startup is refused when no file is there.

Whoever can write `_clyote/config/` decides what a run reads, where it sends it and which secrets of
the environment it names. Give write access to it only to who may run the service.

## Other places

A source manifest, shipped or new, is an object of the bundle: upload it under
`_clyote/config/manifests/<id>/manifest.yaml` (or `<root>/config/manifests/<id>/manifest.yaml` locally).
`clyote create pipeline --source <id>` copies a shipped manifest into the bundle for you.

The same bundle can live outside a bucket, in the `config/` folder of `~/.clyote` or of
`CLYOTE_CONFIG_DIR` ([Clyote on your machine](#clyote-on-your-machine)).

A `clyote create pipeline` repository is the `config/` bundle: place it at `<root>/config/` locally, or
upload its contents to `_clyote/config/` in a bucket.

A Pipeline document holds its source and destination blocks, the stream selection,
limits, and output settings:

```sh
clyote run <pipeline-document>
```

A selector with a path (an absolute or relative path, or a `gs://`, `s3://` or `az://` address) is
used as written.

Set `CLYOTE_PIPELINE_CONFIG_SHA256` to the hexadecimal SHA-256 of the exact Pipeline bytes.
Set `CLYOTE_MANIFEST_SHA256` to the hexadecimal SHA-256 of the exact bytes of the source manifest.
Either pin may be omitted; an invalid or mismatching pin stops startup. A multi-pipeline `--serve-project` refuses this single global manifest pin; it does not support per-entry manifest pins yet. The
pipeline pin covers the Pipeline bytes, including its `source` and `destination` blocks, and not the manifest file;
pin that with `CLYOTE_MANIFEST_SHA256`. Pin a Secret Manager version
in the `secrets` of the `source` block rather than putting secret values in a Pipeline.

To publish without a build, create the Pipeline and its manifest locally, upload them under
`_clyote/config/pipelines/` and `_clyote/config/manifests/<id>/`, compute their SHA-256, and deploy a new Cloud Run revision with its URI and
pin. Keep each prior pipeline object under a distinct name
and rollback by deploying a revision that points to that previous URI and its matching pin. Use a
new manifest id and pin for changes to a manifest. Do not overwrite a
published object that another revision may need to fetch during a restart.

The Pipeline `limits` block selects execution limits, and its `resources` block can set
`batch_records`, `batch_bytes`, `record_bytes` and `parent_cache_bytes` (process memory is set with `--memory-limit-bytes`);
explicit run or serve flags take precedence. When a destination supports window commits, a
pipeline with one eligible incremental stream in `append` defaults to
`commit_granularity: window`. It commits the output and cursor after each completed datetime
window. Set `commit_granularity: run` to publish once after a successful run. Full refresh,
overwrite, deduplicating writes, and pipelines with multiple streams default to run-level
commits. `files.reuse_existing` is also a Pipeline setting. Log level remains a process setting via `--log-level` or
`CLYOTE_LOG_LEVEL`, and `--log-format json` writes structured logs as JSON lines. To read a past period again, use
[`clyote repair`](../reference/repair.md) with `--from` and `--to`.

For the Herbarium example, upload your reviewed manifest under `_clyote/config/manifests/<id>/manifest.yaml` and name `<id>` in the `source` block of the Pipeline.

Current command-only operational settings include `--max-active-runs`,
`--max-runs`, `--bind`, `--port`, `--idempotency-key` and `--json`. They are not yet Pipeline
fields. These include process, listener and per-invocation settings as well as the run-chain cap.
`--log-format` chooses the form of the log: `auto`, `human` or `json`.

## Clyote on your machine

The same bundle can live outside a bucket. `CLYOTE_CONFIG_DIR` names the local root, the analog of
`_clyote/`; without it the root is `~/.clyote`:

| Folder | What it holds |
|---|---|
| `config/` | The bundle: `pipelines/` and `manifests/`. A bare name resolves here. |
| `control/` | The control area of the root, with the child names of `_clyote/control/`, and the store of each `local` destination that names no `path`, in `control/<pipeline id>/`. |
| `data/` | The tables of those destinations, `data/<pipeline id>/<table>/`, as files any tool reads. |

```sh
clyote run orders         # ~/.clyote/config/pipelines/orders.yaml
```

A name is looked up in `pipelines/` of the current directory first, then in the root.

- Clyote creates a folder of the root only when a run writes there. `validate`, `sample` and `--plan` create nothing.
- A folder it creates there is for its owner alone (mode 0700).
- A symbolic link that takes a store out of the home folder, or out of `CLYOTE_CONFIG_DIR`, is refused.
- A `local` destination without `path` writes `control/<pipeline id>/` and `data/<pipeline id>/` of the root. A Pipeline in a `pipelines/` folder of a project uses the project as its root instead; see [Where the files are](../reference/destinations/local.md#where-the-files-are). In a container the folders are lost when the container ends, so name a `path` on a volume, or use a bucket or a database.
- A run whose destination is a bucket or a database keeps its control records there, also when it starts on your machine. Clyote never moves them to a local store.
- A Pipeline read from a bucket cannot name a `local` destination, with or without `path`.
- A tool of `clyote mcp` that writes takes a `local` destination without `path` only when its root is inside `--workdir`.
- A Pipeline that is in no project needs `HOME` or `CLYOTE_CONFIG_DIR` when it leaves `path` out; without them it is refused (`CLY-DESTINATION-PATH-REQUIRED`).

Earlier releases used `$XDG_CONFIG_HOME/clyote`, then `~/.config/clyote`. While `~/.clyote` has no
`config/`, Clyote still reads `config/` of that former folder and says so on stderr, with the
command that moves it. It moves and deletes nothing by itself.

The [`.env`](../reference/cli.md#secrets-from-env) of the folder is `~/.clyote/.env`. While there is
none, the `.env` of the former folder is still read, also with a line on stderr.

## GCS control objects

The hidden area of a destination has four reserved directories and nothing else at its root.
The configured destination prefix, when present, precedes `_clyote/`:

| Folder under `_clyote/` | Content |
|---|---|
| `config/` | The operator-published bundle: `pipelines/` and `manifests/` |
| `control/` | Mutable run state: `pipelines/` (commit pointers, cursors), `runs/`, `commits/`, `outcomes/`, `maintenance/`, `owners/` (raw-folder ownership) and `enrich/` |
| `staging/` | Staged output, `staging/<pipeline>/<run>/<attempt>/...` |
| `location/` | Where the control records of a Pipeline are when a `control` block names another place, `location/<pipeline id>/place.json` (see [Control records in another place](../reference/destinations/README.md#control-records-in-another-place)) |

One layout applies to every process that shares a control root: Clyote, the transform stages, `clyote enrich` and
`clyote ops`. Grant those processes object access on `_clyote/control/`, read access on
`_clyote/location/` (object access when a `control` block is used), read access on
`_clyote/config/` where they read configuration from the bucket, and the staging grants the run
needs. Staged and published data keep their paths; only control records moved under `control/`.
