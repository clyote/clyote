# Supplying Clyote configuration outside the image

The release image contains the binaries and no manifest of an API. A Pipeline names a published
source as `official:github@0.1.0`, and the project holds its manifest in
`manifests/official/github/0.1.0/`, pinned in `product.lock`: `clyote create pipeline --source github`
downloads it, and so does the first `validate`, `run` or `publish config` after the version in the
line changes. A service never downloads: what it reads is published. Publish the project with
`clyote publish config` ([Publish a version](#publish-a-version)), or upload a Pipeline and its
manifest yourself and deploy a service with this command (all names are placeholders):

```sh
clyote serve pipeline gs://<bucket>/_clyote/config/pipelines/<name>.yaml --port 8080
```

The runtime service account needs permission to read the configuration objects. Each service
reads its configuration at startup and keeps a private temporary snapshot for its run children;
a bucket change takes effect when a new instance starts. A Pipeline holds its source and
destination as blocks that name a manifest by id. The service fetches the Pipeline at
`_clyote/config/pipelines/<name>.yaml` and its source manifest at
`_clyote/config/manifests/<id>/manifest.yaml`, the `manifests/<id>/manifest.yaml` of the project whose
`pipelines/` folder holds the Pipeline. For a published source, the service fetches
`_clyote/config/manifests/official/<id>/<version>/registry.json`, every file it lists (the manifest,
and for some sources a second file such as a `.pb`), and `_clyote/config/product.lock` when it is
there. It downloads nothing from the registry: a file that is not in the bucket stops it.
A destination is compiled into the binary, so nothing is fetched for it. A
manifest id cannot select another bucket or escape the expected prefix. Each fetched object is limited to 16 MiB.

## Publish a version

`clyote publish config` publishes the `manifests/`, `pipelines/` and `settings.yaml` of a project, and its `product.lock` when it holds a published source, as one numbered version at a config location. The commands that look a pipeline up by name read it from there. Experimental.

```sh
clyote publish config --to=gs://<bucket>/<folder>
clyote run pipeline orders --config-location=gs://<bucket>/<folder>
```

Set `CLYOTE_CONFIG_LOCATION` once instead of writing `--config-location` on each command. `run`, `serve`, `validate`, `list`, `show`, `status`, the other commands that take a pipeline by name and the [MCP server](mcp.md#config-at-a-location) use it.

| Location | What it is |
|---|---|
| A folder | A project folder with `pipelines/` or `manifests/`. It is read where it is, and keeps no versions. |
| `gs://<bucket>/<folder>`, `s3://<bucket>/<folder>`, `az://<container>/<folder>` | Versions under `<folder>/_clyote/config/published/`. The folder is optional. Credentials, region and endpoint come from the environment, as [below](#a-bundle-in-cloud-storage-amazon-s3-or-azure-blob-storage). |
| `postgres://<host>:<port>/<database>?username=<name>&password_secret=env:<VARIABLE>` | Two tables, `config_versions` and `config_files`, in the schema `clyote`, or in the one `target_schema` names. |

- `--config-location` wins over `CLYOTE_CONFIG_LOCATION`, which wins over the project folder you are in.
- A command that `run`, `status` or another command suggests repeats the `--config-location` you gave, so it works from the same folder when you paste it. An address that can hold a credential, such as one with a password or a signature in it, is never repeated: the suggested command comes without the option.
- With a location, a name is looked up there only: the folder you are in and `~/.clyote` are not read. A pipeline given as a file is still that file.
- A command says once, on standard error, where the config came from, with the version and its digest.
- `create`, `remove` and `detect` write the files of a project: they refuse `--config-location` and take no notice of the variable. So do `clyote enrich propose taxonomy pipeline` and `approve`. `remove sample` writes no file of a project, so it looks a name up as `run` does.

### A PostgreSQL address

The address takes `username`, `password_secret`, `target_schema`, `ssl_mode`, `connect_timeout_seconds` and `statement_timeout_seconds`, with the rules of the [`control` block of `type: postgres`](../reference/destinations/pubsub.md#a-control-location-in-postgresql). `username` and `password_secret` are both required, and `username` may be a reference such as `env:PGUSER`. The password is always a reference, read from the environment of the process; a `.env` file is not read for it. An address with a password in it, or with a parameter that carries one, is refused before anything connects, and the message does not repeat it.

`ssl_mode` is `verify-full`: TLS is required and the certificate and host name of the server are checked against the trust store of the machine. `ssl_mode=disable` is accepted only for a server on this machine.

```sh
export CLYOTE_CONFIG_LOCATION='postgres://db.example.com:5432/warehouse?username=clyote&password_secret=env:CLYOTE_PG_PASSWORD'
clyote publish config
clyote run pipeline orders
```

### What is published

- The files under `manifests/` and `pipelines/` that end in `.yaml`, `.yml`, `.json`, `.sql`, `.md`, `.txt`, `.j2`, `.pb` or `.proto`, and `settings.yaml`. The command lists them, and lists what it left out with the reason.
- Never `.env`, `control/`, `data/`, a hidden file, the store of a `local` destination, a recording, a file outside the project or a symbolic link that leaves it.
- A file that looks like a key, such as a service account or a private key, stops the publication with its name.
- A version holds up to 1000 files, 4 MiB each and 16 MiB in all.

Every document is validated first, over the files that would be published and no others, and nothing is written when one is invalid. A version is written whole or not at all, and never changes. Publishing what is already current writes nothing and says so.

At a terminal the command asks before it writes; elsewhere it needs `--yes`. `--plan` says what would change against the current version and writes nothing.

When two people publish at once, the second is refused with `CLY-CONFIG-VERSION-MOVED` and the number that got in between; nothing is merged. When a connection breaks after the publication was sent, the command reads the location again and says whether the version was written. If the location does not answer, it says `CLY-CONFIG-OUTCOME-UNKNOWN`: run `clyote list config-versions`.

```sh
clyote list config-versions
clyote publish config --version 3
```

`--version N` makes an older version the current one again. Old versions are kept: Clyote removes none.

**Before the first version with a published source** (`manifest: official:...`), update everything that reads the location: every `serve` process, job and image. A Clyote before 0.1.2 refuses such a version whole (`CLY-CONFIG-VERSION-DAMAGED`), so every Pipeline of it stops, also those that name no published source. To go back, make the version before it current with `publish config --version N`. `publish config` says so in a note, also with `--plan`.

### What a run reads

A run reads one version, all of it, when it starts, and keeps it to the end: a publication in the middle changes nothing for it. Its `--json` result has `config`, with the `location`, the `version` and the `digest`. `serve` reads the version that is current when it starts; restart it to take another. The MCP server reads for each call.

The version is kept in a temporary folder of the process, readable by its user alone, which is removed at the end. So a pipeline read from a version cannot name a destination, or a `control` block, that writes to this machine's disk, such as `local` or `duckdb`: it is refused with `CLY-CONFIG-LOCAL-DESTINATION`. `publish config` says which pipelines that applies to.

### Rights

A run needs read rights only, on the config. In Amazon S3 give `s3:ListBucket` on the bucket too, to a reader and to a publisher: without it S3 answers a missing object as a refused one, and the first publication is refused.

In a bucket, a reader reads the objects under `<folder>/_clyote/config/`. A publisher also creates objects there and replaces `published/current.json`; on Cloud Storage, replacing an object needs `storage.objects.delete`. Whoever can write there decides what a run reads, where it sends it and which secrets of the environment it names.

In PostgreSQL, for a reader:

```sql
GRANT USAGE ON SCHEMA clyote TO clyote_reader;
GRANT SELECT ON clyote.config_versions, clyote.config_files TO clyote_reader;
```

For a publisher:

```sql
GRANT USAGE ON SCHEMA clyote TO clyote_publisher;
GRANT SELECT, INSERT ON clyote.config_versions, clyote.config_files TO clyote_publisher;
GRANT UPDATE (is_current) ON clyote.config_versions TO clyote_publisher;
```

The first publication creates the schema and the two tables, so its role also needs `CREATE` on the database, or on a schema made for it beforehand. Run the grants above after it.

### Published versions and the objects you upload yourself

In a bucket, a run can also be given the full address of one Pipeline object that you uploaded, as the rest of this page describes. `publish config` never writes or changes those objects: its versions are under `_clyote/config/published/`. To move to versions, publish the project once and replace the full address by the name and the location: `clyote run pipeline <name> --config-location=gs://<bucket>`. A version adds what the objects lack: validation before anything is written, one change for all files, a number and a digest in each report, and a way back. When the bucket root still holds an uploaded object for a pipeline you publish, the command names it.

## A bundle in Cloud Storage, Amazon S3 or Azure Blob Storage

The same object names work in three kinds of bucket, with `run` and with `serve`:

```sh
clyote run pipeline gs://<bucket>/_clyote/config/pipelines/<name>.yaml
clyote run pipeline s3://<bucket>/_clyote/config/pipelines/<name>.yaml
clyote serve pipeline az://<container>/_clyote/config/pipelines/<name>.yaml --port 8080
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

A source manifest, published or your own, is an object of the bundle, at the same path as in the
project: `_clyote/config/manifests/<id>/manifest.yaml` for your own, or
`_clyote/config/manifests/official/<id>/<version>/` (every file of that folder) with
`_clyote/config/product.lock` for a published one (or below `<root>/config/` locally).
`clyote publish config` carries all of them.

The same files can live outside a bucket, in the `config/` folder of `~/.clyote` or of
`CLYOTE_CONFIG_DIR` ([Clyote on your machine](#clyote-on-your-machine)).

A `clyote create pipeline` repository is what `config/` holds: place it at `<root>/config/` locally, or
upload its contents to `_clyote/config/` in a bucket.

A Pipeline document holds its source and destination blocks, the stream selection,
limits, and output settings:

```sh
clyote run pipeline <pipeline-document>
```

A selector with a path (an absolute or relative path, or a `gs://`, `s3://` or `az://` address) is
used as written.

Set `CLYOTE_PIPELINE_CONFIG_SHA256` to the hexadecimal SHA-256 of the exact Pipeline bytes.
Set `CLYOTE_MANIFEST_SHA256` to the hexadecimal SHA-256 of the exact bytes of the source manifest.
Either pin may be omitted; an invalid or mismatching pin stops startup. A multi-pipeline `serve project` refuses this single global manifest pin; it does not support per-entry manifest pins yet. The
pipeline pin covers the Pipeline bytes, including its `source` and `destination` blocks, and not the manifest file;
pin that with `CLYOTE_MANIFEST_SHA256`. Pin a Secret Manager version
in the `secrets` of the `source` block rather than putting secret values in a Pipeline.

For a bundle you upload yourself, without building an image: create the Pipeline and its manifest locally, upload them under
`_clyote/config/pipelines/` and `_clyote/config/manifests/<id>/`, compute their SHA-256, and deploy a new Cloud Run revision with its URI and
pin. Keep each prior pipeline object under a distinct name
and rollback by deploying a revision that points to that previous URI and its matching pin. Use a
new manifest id and pin for changes to a manifest. Do not overwrite a
published object that another revision may need to fetch during a restart.

The Pipeline `limits` block selects execution limits, and its `resources` block can set
`batch_records`, `batch_bytes`, `record_bytes` and `parent_cache_bytes` (process memory is set with `--memory-limit-bytes`);
explicit run or serve flags take precedence. When a destination supports window commits, a
pipeline with one eligible incremental stream in `append` (or `append_deduped` into DuckDB,
PostgreSQL, MySQL or SQL Server) commits while it reads, the output and cursor together, when a
commit is due ([When a run commits](../reference/delivery-guarantees.md#when-a-run-commits));
[with quality checks](../reference/delivery-guarantees.md#several-streams-with-window-commits) some
of these keep one commit per run. Set `commit_granularity: window` to commit after each completed
datetime window, or `run` to publish once after a successful run. Full refresh,
overwrite, `overwrite_deduped`, and pipelines with multiple streams default to run-level
commits. `files.reuse_existing` is also a Pipeline setting. Log level remains a process setting via `--log-level` or
`CLYOTE_LOG_LEVEL`, and `--log-format json` writes structured logs as JSON lines. To read a past period again, use
[`clyote repair pipeline`](../reference/repair.md) with `--from` and `--to`.

To use a manifest of your own, upload the reviewed file under `_clyote/config/manifests/<id>/manifest.yaml` and name `<id>` in the `source` block of the Pipeline.

Current command-only operational settings include `--max-active-runs`,
`--max-runs`, `--bind`, `--port`, `--idempotency-key` and `--json`. They are not yet Pipeline
fields. These include process, listener and per-invocation settings as well as the run-chain cap.
`--log-format` chooses the form of the log: `auto`, `human` or `json`.

## Clyote on your machine

The same files can live outside a bucket. `CLYOTE_CONFIG_DIR` names the local root, the analog of
`_clyote/`; without it the root is `~/.clyote`:

| Folder | What it holds |
|---|---|
| `config/` | The project: `pipelines/` and `manifests/`. A bare name resolves here. |
| `control/` | The control area of the root, with the child names of `_clyote/control/`, and the store of each `local` destination that names no `path`, in `control/<pipeline id>/`. |
| `data/` | The tables of those destinations, `data/raw/<source>/<table>/`, as files any tool reads. |

```sh
clyote run pipeline orders         # ~/.clyote/config/pipelines/orders.yaml
```

A name is looked up in `pipelines/` of the current directory first, then in the root.

- Clyote creates a folder of the root only when a run writes there. `validate`, `run --sample` and `--plan` create nothing.
- A folder it creates there is for its owner alone (mode 0700).
- A symbolic link that takes a store out of the home folder, or out of `CLYOTE_CONFIG_DIR`, is refused.
- For a Pipeline of `config/pipelines/` here, a `local` destination without `path` writes `_clyote/control/<pipeline id>/` (`control/<pipeline id>/` where an earlier release made it) and `data/raw/<source>/` of the root. A Pipeline in a `pipelines/` folder of a project uses the project as its root instead, unless `CLYOTE_CONFIG_DIR` is set; see [Where the files are](../reference/destinations/local.md#where-the-files-are). In a container the folders are lost when the container ends, so name a `path` on a volume, or use a bucket or a database.
- A run whose destination is a bucket or a database keeps its control records there, also when it starts on your machine. Clyote never moves them to a local store.
- A Pipeline read from a bucket cannot name a `local` destination, with or without `path`.
- A tool of `clyote mcp` that writes takes a `local` destination without `path` only when its root is inside `--workdir`.

The [`.env`](../reference/cli.md#secrets-from-env) of the folder is `~/.clyote/.env`.

## GCS control objects

The hidden area of a destination has four reserved directories and nothing else at its root.
The configured destination prefix, when present, precedes `_clyote/`:

| Folder under `_clyote/` | Content |
|---|---|
| `config/` | The published project: `pipelines/` and `manifests/` |
| `control/` | Mutable run state: `pipelines/` (commit pointers, cursors), `runs/`, `commits/`, `outcomes/`, `maintenance/`, `owners/` (raw-folder ownership) and `enrich/` |
| `staging/` | Staged output, `staging/<pipeline>/<run>/<attempt>/...` |
| `location/` | Where the control records of a Pipeline are when a `control` block names another place, `location/<pipeline id>/place.json` (see [Control records in another place](../reference/destinations/README.md#control-records-in-another-place)) |

One layout applies to every process that shares a control root: Clyote, the transform stages, `clyote enrich` and
`clyote ops`. Grant those processes object access on `_clyote/control/`, read access on
`_clyote/location/` (object access when a `control` block is used), read access on
`_clyote/config/` where they read configuration from the bucket, and the staging grants the run
needs. Staged and published data are not under `control/`.
