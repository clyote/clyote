# Run locally without a cloud account

A `type: local` destination writes on your machine, in your project: the rows of each table as files in
`data/raw/<source>/<table>/`, which any tool reads, and its own store (the commit pointer, the lease,
the run records, the history and the committed objects) in `_clyote/control/<pipeline id>/` (a project of an earlier release keeps its `control/`). The commit protocol
is the one a GCS destination uses, so a laptop or a CI job gets the same guarantees with no
bucket, no credentials and no network beyond the source API. A `transform` stage of the same Pipeline reads
what is committed and writes its own output tables to the same destination ([Derived](#derived-a-transform-stage-reads-that-directory-and-writes-more-tables)).

The default `clyote` build includes the `localfs` feature, and the transform stages always have it. A build made
with `--no-default-features` adds it with `--features localfs` (the `local` profile includes it), see
[build features](build-features.md).

## The destination block

A Pipeline holds its destination as a block: `manifest` names the destination type and `config` holds its settings. There is no separate destination document. `clyote create pipeline` writes the block from flags, so the commands below produce the document shown after them. Run them in any directory, with `clyote` on the `PATH` ([Install](install.md)). The project is the folder that holds `manifests/` and `pipelines/`; `--dir .` makes one here ([where `create` writes](../reference/cli.md#where-create-writes)). The Export and Derived sections below use `clyote export pipeline` and a `transform` stage, which the same `clyote` holds. The examples load the issues and pull requests of the public repository [rust-lang/log](https://github.com/rust-lang/log), which needs no account and no token.

```sh
# 1. A project for this guide, and one Pipeline that reads the published GitHub manifest,
#    downloaded into the project.
mkdir -p target/local-guide && cd target/local-guide
clyote create pipeline github-issues --source github \
  --source-value owner=rust-lang --source-value 'repositories=["log"]' \
  --stream issues:incremental --write-mode append_deduped \
  --destination local --destination-value format=parquet --dir . --yes

# 2. Validate offline: no network, nothing written.
clyote validate pipeline github-issues
```

Step 2 says that the Pipeline `github-issues` is valid, and so are its source and destination, then `1 stream selected.` and `Source type: api`; through a pipe, or with `--verbose`, the digests of the documents follow. The file the first command wrote is `pipelines/github-issues/pipeline.yaml`:

```yaml
# yaml-language-server: $schema=../../schemas/clyote-pipeline.schema.json
api_version: clyote/v1
kind: pipeline
id: github-issues

extract:
  source:
    manifest: official:github@0.1.0
    config:
      owner: rust-lang
      repositories:
        - log
  destination:
    manifest: local
    config:
      format: parquet
  streams:
    - name: issues
      sync_mode: incremental
  output:
    write_mode: append_deduped
```

The command also downloaded the published manifest of GitHub to `manifests/official/github/0.1.0/` and pinned it in `product.lock`; the number after `@` is its version, and changing it is how you take another one. The write mode and an optional `prefix` belong to the Pipeline's `output` block, as for every destination.

The destination has no `path`, so the store and the tables are in the two folders above. The command also
added `/control/` and `/data/` to `.gitignore`. They are created at the first run, for their owner alone.
To keep the store somewhere else, on a volume for example, write a `path`, absolute or relative to the
folder of the Pipeline file; `..` is refused. [Where the files are](../reference/destinations/local.md#where-the-files-are)
says what each form writes.

`clyote validate pipeline` checks a `path` offline without creating the store:

| Code | When |
|---|---|
| `CLY-DESTINATION-PATH-REQUIRED` | `path` is missing and there is no folder to derive one from, as when `CLYOTE_CONFIG_DIR` is a relative path. At `/extract/destination/config/path` |
| `CLY-DESTINATION-PATH-INVALID` | a path with a parent, empty or dot segment, a trailing slash, a backslash or a control character; a leading `./` is allowed |

A local destination has no `bucket` and no `table: iceberg`, and its Pipeline has no `output.events` block; each is refused as an unknown field. The control records are in the store, so `CLYOTE_CONTROL_BUCKET` does not apply. A run record URI is a `file://` URI that names an object of the store.

## See rows before you load: a sample

`--sample` runs a Pipeline over one page of each stream and keeps the rows in a private folder, without
opening the destination. For a Pipeline `orders`:

```sh
clyote run pipeline orders --sample
clyote query pipeline orders --sample "SELECT * FROM raw.orders LIMIT 10"
```

A sample is not all the data, and the folder holds raw rows. [Samples](../reference/cli.md#samples) says what
it does, where it lies and how to delete it.

## Raw: Clyote writes a directory

The Pipeline above is the whole configuration of the raw run. Any manifest works in its place. The stream `issues` has a cursor, so step 1 selected it as `incremental` with `--stream issues:incremental`. The stream is written with the schema its manifest declares. This command contacts `api.github.com`, which without a token answers 60 requests an hour; this load takes 8:

```sh
# 3. Read the issues of rust-lang/log and commit them: the files are in data/raw/github/issues/.
clyote run pipeline github-issues --idempotency-key github-issues-1
```

A rerun with the same `--idempotency-key` returns the stored outcome (`"reused": true` with `--json`) and reads nothing. A run with a new key asks GitHub only for what changed since the cursor the previous run committed, and `append_deduped` keeps one row for each issue.

## Export committed data

The files under `data/` are the committed rows: read them with any tool. `clyote export pipeline` prints rows, or writes a copy of one committed state to a folder of its own, and does not change the store. Do not read `control/` with other tools: it keeps objects under hashed names with a 20-byte header. Run it from the same project:

```sh
# Decode and print up to 5 committed rows as JSON Lines (default limit: 100)
clyote export pipeline github-issues --jsonl --limit 5

# Copy each committed part as a plain Parquet, Avro, CSV, ORC or JSON Lines file, one folder per stream
clyote export pipeline github-issues --out ./exported
```

A stream in the name, as in `clyote export pipeline github-issues.issues`, limits either mode to that committed stream (an unknown one exits 64 and lists the streams that exist). `--out` verifies each part's generation, size, and SHA-256 digest, strips the store header, refuses to overwrite an existing file, and prints a summary of streams, parts, bytes, and committed records. Use an output directory outside the store. `--jsonl` writes only JSON Lines to standard output in a stable order. A pipeline with no commit yet exits 1 (`pipeline_not_found`), which is what both commands print before step 3 has run.

## Derived: a transform stage reads that directory and writes more tables

A `transform` stage is held by the same Pipeline, under its `transform` key. `clyote run pipeline` extracts and then runs it, and `clyote run pipeline PIPELINE.STAGE` runs it alone. It reads what was committed and writes its output tables through the same commit protocol to the same destination. `clyote create stage` writes the stage and one starter SQL file for each table.

```sh
# 4. Add a transform stage to the Pipeline. The default is one output table for the one selected stream.
clyote create stage --pipeline github-issues --kind transform
```

These are the first lines it adds to `pipeline.yaml`. The table has the name of the stage, with `_` for `-`, and the columns the SQL gives, so editing the query is enough:

```yaml
transform:
  github-issues-transform:
    # What the SQL reads: the rows committed for each stream.
    inputs:
      - stream: issues
    # The tables the stage writes. Edit the SQL file of each.
    outputs:
      github_issues_transform:
        sql: sql/github_issues_transform.sql
        primary_key:
          - id
```

and `pipelines/github-issues/sql/github_issues_transform.sql` holds a query to edit: rename, cast and filter the columns of the relation `issues`, which is the raw rows.

```sql
-- Starter SQL of a transform stage for stream `issues`. Edit freely: rename, cast and filter columns.
-- `issues` is the raw relation: the rows the raw pipeline committed.
-- `assignees`, `labels`, `milestone`, `pull_request`, `user`: arrays, objects and mixed types arrive as JSON text.
SELECT
  "assignees",
  "author_association",
  "author_login",
  "body",
  "closed_at",
  "comments",
  "created_at",
  "html_url",
  "id",
  "is_pull_request",
  "labels",
  "locked",
  "milestone",
  "number",
  "pull_request",
  "repository",
  "state",
  "state_reason",
  "title",
  "updated_at",
  "user"
FROM issues
```

```sh
# 5. After step 3 has committed, transform what it committed.
clyote run pipeline github-issues.transform --idempotency-key github-issues-transform-1
```

The default build of `clyote` holds the transform stage ([transform stages](transform.md#stages-in-the-pipeline) describes them, `run pipeline PIPELINE.STAGE` and the stage's output pipeline). Each run of the stage reads only the committed objects its cursor has not consumed, deduplicates by the output's `primary_key` and commits. A rerun with nothing new in raw is idle: it releases the lease and leaves the output's commit pointer as it was, except for its fencing epoch. A raw rewrite is read again in full, and the deduplication absorbs it, as for GCS.

## Quickstart into a DuckDB file

The DuckDB destination keeps the rows in one file that the DuckDB command-line client can query. A released `clyote` has DuckDB inside it: with one, skip step 1. A build from source needs the `duckdb` feature and the pinned DuckDB library 1.5.6. On macOS, `brew install duckdb` installs it when Homebrew's version is 1.5.6. Otherwise, and on Linux, `dev/scripts/install-libduckdb.sh` installs the library under `target/libduckdb` and prints the exports to run.

From the repository root:

```sh
# macOS with Homebrew (uncomment on macOS). On Linux, run the exports that install-libduckdb.sh printed instead.
# export DUCKDB_LIB_DIR="$(brew --prefix)/lib"   # directory that holds libduckdb

# 1. Build the cloud-free binary (features: http, duckdb, localfs).
cargo build --release --locked -p clyote --no-default-features --features local

# 2. Make the project, which brings the published GitHub manifest, and a Pipeline into DuckDB.
./target/release/clyote create pipeline github-issues-duckdb --source github --stream issues:incremental \
  --destination duckdb --yes \
  --source-value owner=rust-lang --source-value 'repositories=["log"]' --dir target/quickstart

# 3. Validate the Pipeline and the manifest offline.
./target/release/clyote validate pipeline target/quickstart/pipelines/github-issues-duckdb/pipeline.yaml

# 4. Read a few sample pages and check them against the schema. The destination is not written to.
./target/release/clyote run pipeline target/quickstart/pipelines/github-issues-duckdb/pipeline.yaml --sample

# 5. Load the issues of rust-lang/log into github-issues-duckdb.duckdb, beside the Pipeline.
./target/release/clyote run pipeline target/quickstart/pipelines/github-issues-duckdb/pipeline.yaml
```

Step 5 prints `Run <id>: succeeded` and `Committed DuckDB table: clyote_issues`. GitHub answers 60 requests an hour without a token, and this load takes 8. A second run reads only what changed and keeps one row for each issue. The table `clyote_issues` has the typed columns of the stream, such as `number`, `state` and `title`, the whole record as JSON in `_clyote_record_json`, and the control columns of the [output contract](../reference/output-contract.md). A released `clyote` counts the rows with [`clyote query pipeline`](../reference/cli.md#clyote-query-pipeline), and the build of step 1 does too once `transform` is added to its `--features`:

```sh
clyote query pipeline target/quickstart/pipelines/github-issues-duckdb/pipeline.yaml "SELECT count(*) AS n FROM raw.issues"
```

`source.manifest: official:github@0.1.0` is one version of the published manifest, at `manifests/official/github/0.1.0/manifest.yaml` inside the project (the folder above `pipelines/`); a plain id, as `my-api`, is `manifests/my-api/manifest.yaml`. A relative DuckDB `path` is read from the folder of the Pipeline file, whatever directory you run `clyote` from. `clyote show source github` prints the manifest's settings, limits and streams; [the file](https://github.com/clyote/clyote-sources/tree/main/github) is published in `clyote/clyote-sources` and written from GitHub's public documentation.

## Schedule it with cron

A pipeline name is looked up in the folder the command starts in, and cron starts in your home folder: go to the project first, or give the path of the file. `command -v clyote` prints the path of the program, which cron may not find by its name.

```
# Every day at 06:00
0 6 * * * cd "$HOME/loads" && /usr/local/bin/clyote run pipeline sales >> clyote.log 2>&1
```

Cron passes almost no environment, so a secret set only in your shell is not there. Put it in the project's `.env`: the command reads it and says so in its log.

## Guarantees

The store gives the commit protocol what it needs from Cloud Storage, and the same
[store contract suite](../../core/core/src/commit/store_contract.rs) holds it and an in-memory store to it:

- **One winner.** A create-only write and a compare-and-swap are made under an exclusive lock on the store's
  lock file, so of any number of writers, in any number of processes, that expect the same generation, one wins and
  the others see a conflict. Two runs racing for a pipeline's lease have one winner, and a run whose lease
  expired is fenced out by the epoch, as on GCS.
- **No lost update, no reused generation.** Each write takes a new generation number from a counter that only
  grows and is made durable before the number is used. A stale generation never matches a later incarnation, even one
  with identical bytes, and not after a delete and a re-create.
- **Whole objects only.** An object is installed by renaming a fully written and synced temporary file over the old
  one, so a reader sees the old object or the new one and never a part of it. Reads take no lock.
- **Durable before acknowledged.** The file, the counter and the directory entries (including directories the store
  created) are synced before a write returns. On macOS this uses a full flush of the drive cache.
- **Crashes.** The operating system drops the lock when its holder dies, so a crashed run never leaves a stale
  lock. A temporary file a crash left behind is never read and is removed by the next write or the next open. A
  crash can skip a generation number but never reuse one.
- **Exact reads.** A committed output is read and verified by its exact generation, size and SHA-256, as on GCS.
  An object whose size disagrees with its header is refused as damaged.

The argument is written out in the [crate documentation](../../adapters/local/src/lib.rs).

## Limits

- **One machine, a local file system.** The lock is an advisory `flock`. Do not put the store on NFS, SMB, a
  FUSE mount, or a folder a sync client shares (Dropbox, iCloud Drive, a network home): the lock may not exclude
  writers there, and a sync client can copy a store in a state no writer left. Unix only.
- **Cooperating processes.** The lock protects against other Clyote processes. A process, or a person,
  that edits or deletes files in the store is outside the guarantee. The store refuses a counter file that is
  missing or behind its objects, and a damaged object file, instead of guessing.
- **A store, not a tree.** Objects of the store are kept under hashed file names so that any object name is a safe
  file name on every file system. The `file://` URIs name objects; they are not paths to open in other tools. Read
  the data in `data/`, with `clyote export pipeline` or with a `transform` stage.
- **Throughput.** Each write syncs the file and the directory, so a local run is bound by the speed of `fsync`, not
  of the network.
- **Not supported for a local destination:** Iceberg tables, domain events and `clyote ops repartition pipeline`. `clyote status pipeline`,
  `clyote reset state pipeline` and `clyote ops clean pipeline` work on it; the [destination page](../reference/destinations/local.md) lists
  the operations. Staged objects of an interrupted run stay in the store until `clyote ops clean pipeline` removes them.
