# Transform stages: transform Parquet in object storage

One executable, `clyote`, extracts, loads and transforms. `clyote run pipeline` extracts and loads: it reads a source and
commits what it read to a destination. A transform stage transforms: it reads Parquet from GCS, or what Clyote committed to GCS or a local
directory, and writes output tables to GCS or a local directory through the commit protocol. Its input is one of two sources: a [`files` source](../reference/sources/files.md),
any Parquet under a storage prefix, written by anything, so a transform stage runs alone; or a
[`view` source](../reference/sources/view.md), the committed view of a Clyote pipeline, with the commit
guarantees that come with it. The default build of `clyote` holds the transform stage;
the extract and load code has no dependency on `clyote-transform` or DataFusion in any build: `clyote run pipeline` runs the `transform` stages of a Pipeline as
child processes (see [`clyote run pipeline` runs the stages](#clyote-run-pipeline-runs-the-stages)), and so does a serve
project (see [transform stages in a serve project](#transform-stages-in-a-serve-project)).

The `clyote-transform-cli` package (`cli/transform`) holds the stage: `clyote run pipeline`, `clyote validate`, `clyote run pipeline PIPELINE.STAGE --sample` and
`clyote serve pipeline --rules` run it, each in a child process. It depends on the
[`clyote-transform` library](../../engine/transform/README.md) (named Arrow batches and one SQL query per output table in, Arrow
batches out; DataFusion 55.3.0 on Arrow 59.3.3), on `clyote-core`, `clyote-runtime`, `clyote-formats`, `clyote-iceberg`,
`clyote-view`, `clyote-files`, `clyote-gcs`, `clyote-gcs-client` and `clyote-secret-manager` (GCS and Secret Manager). It never depends on the `clyote` or `clyote-extract` package,
so it carries no manifest engine; it pulls `clyote-http` only behind the opt-in `events` (Pub/Sub) and
`iceberg` (REST/BigLake) publication features. `dev/scripts/check-transform-tree.sh` and
`cli/extract/tests/architecture.rs` prove both directions.

```sh
cargo build -p clyote --release   # target/release/clyote, the default features, Pub/Sub events and Iceberg among them
```

## Transform alone: a `files` source

A transform pipeline with a `files` source reads the Parquet objects under each stream's prefix that it has
not consumed yet, runs one SQL file per output table over them, and commits each output table. Nothing else has
to run first. A complete project is a manifest for the files source and a Pipeline that holds the destination and one stage under `transform`, side by side:

```text
manifests/raw-orders/manifest.yaml
pipelines/orders-derived/pipeline.yaml
pipelines/orders-derived/sql/orders_clean.sql
```

```yaml
# manifests/raw-orders/manifest.yaml: the document of the files source
api_version: clyote/v1
kind: files
format: parquet
streams:
  - name: orders
    path: gs://raw-bucket/exports/orders/
    primary_key:
      - order_id
    columns:                      # the columns the SQL reads, as a projection; `clyote validate` plans the SQL against them
      - name: order_id
        type: integer
        nullable: false
      - name: customer
        type: string
      - name: amount
        type: number
      - name: updated_at
        type: timestamp
```

```yaml
# pipelines/orders-derived/pipeline.yaml
api_version: clyote/v1
kind: pipeline
id: orders-derived

extract:
  source:
    manifest: raw-orders            # manifests/raw-orders/manifest.yaml
  destination:
    manifest: gcs
    config:
      bucket: derived-bucket
      format: parquet
  streams:
    - name: orders
      sync_mode: incremental

transform:
  orders-derived:                 # the stage id: over a files or view source it may be the Pipeline's own id
    inputs:  # the streams the stage reads, each a relation of the same name
      - stream: orders
    outputs:
      orders_clean:
        sql: sql/orders_clean.sql
        primary_key:
          - order_id
        order_by: updated_at      # optional: the greatest value of a key wins
        schema:                   # the table's own schema; its rows are written to match it
          type: object
          properties:
            order_id:
              type: integer
            customer:
              type: string
            amount:
              type: number
            updated_at:
              type: string
              format: date-time
          required:
            - order_id
    output:
      prefix: derived/            # where the stage writes its tables
```

```sql
-- pipelines/orders-derived/sql/orders_clean.sql
SELECT
  order_id,
  lower(trim(customer)) AS customer,
  CAST(amount AS DOUBLE) AS amount,
  arrow_cast(updated_at, 'Timestamp(Microsecond, Some("UTC"))') AS updated_at
FROM orders
WHERE order_id IS NOT NULL
```

```sh
clyote run pipeline pipelines/orders-derived/pipeline.yaml --idempotency-key "orders-derived-${RUN_DATE}" --json
```

The SQL reads each stream as a relation with the columns the stream declares (`columns`), or the Parquet file's own
columns when it declares none; no `_clyote_*` column is needed or added on the input. Each run reads only new objects and objects rewritten under their name (a new generation);
a run with nothing new is `idle`. The output tables carry Clyote's control columns as every output does. The
[files source](../reference/sources/files.md) document covers the document, the order objects are read in, the column
rules, the per-object budget, the cursor and its bound, and the refusals.

## Which source to use

| | `files` | `view` |
| --- | --- | --- |
| Who wrote the data | Anything that writes Parquet to an object store the build reads (GCS; Amazon S3 and Azure Blob Storage in a build with the `s3` or `azure` feature): no Clyote commit needed | A Clyote pipeline, through its commit protocol |
| Incremental unit | An object (name and generation) not yet consumed, in `(update time, name, generation)` order | A committed view object the cursor has not consumed |
| Rewritten objects | Read again in full; outputs (`append_deduped`) converge by key | A rewritten view is read again in full; outputs converge by key |
| Deleted objects | Not detected: rows read earlier stay in the outputs | The origin's view is the authority: only committed objects are read |
| Half-finished loads | A run reads what is listed; a dataset written as several objects can be split across two runs | Never seen: only a committed view is read, each object checked against its pointer (digest, size, rows) |
| Input control columns | None: the Parquet file's own columns | The origin's `_clyote_*` columns |
| Output row identity | `_clyote_raw_id` from the row's content: stable across reruns | `_clyote_raw_id` from the output run's window and row position |

Use `files` when the transform is the only tool, or the data comes from elsewhere. Use `view` after a Clyote
pipeline: it never reads a half-finished load, and an origin object that does not match its commit stops the
run.

## The Clyote-then-Transform chain: a `view` source

A transform has two pipelines. The *origin pipeline* is a plain Clyote pipeline: a source, a GCS
destination, no `transform` stage. The *transform pipeline* has a `view` source, whose manifest
(`kind: clyote-view`) names the origin pipeline (its ID, its bucket and its format), a GCS destination, and a
`transform` stage. The orchestrator runs
them in order, and the second reads the committed view of the first:

```sh
# 1. Extract and load the origin pipeline.
clyote run pipeline pipelines/orders/pipeline.yaml --idempotency-key "orders-${RUN_DATE}"
# 2. Transform what step 1 committed.
clyote run pipeline pipelines/orders-view/pipeline.yaml --idempotency-key "orders-view-${RUN_DATE}"
```

When one Pipeline holds both the extraction and its stages, `clyote run pipeline` does both: see
[Stages in the Pipeline](#stages-in-the-pipeline). The two files above are for reading a Pipeline that is not yours to
edit. In one long-lived process, a serve project runs the second right after each commit of the first, with
`after`: see [transform stages in a serve project](#transform-stages-in-a-serve-project).

The two commands share nothing but the GCS buckets. Each takes its own idempotency key, and a retry of either step
under its key returns that step's stored outcome (`reused`). If step 1 runs again, step 2 reads whatever is new in
the origin view; with nothing new it commits nothing and the run is `idle` (a stage with
`output.write_mode: overwrite` still writes its tables again, from the whole view). See
[Orchestrators](orchestrators.md#keys-and-retries) for how an orchestrator keys and retries runs, and
[the clyote-view source](../reference/sources/view.md) for the origin side.

### Pointing a transform stage at a deployed Clyote pipeline

A deployed origin pipeline often writes with an output `prefix`, `layout: flat_parts`, a `raw_path` and
streams published under a `raw_name`.
Its bucket then holds two areas under the prefix:

```text
<prefix>/_clyote/control/pipelines/<pipeline_id>/commit-pointer.json   the commit pointer and the other control records
<prefix>/_clyote/staging/<pipeline_id>/<run>/<attempt>/...        the committed objects the pointer names
<prefix>/data/raw/<source>/<raw_name>/dt=YYYY-MM-DD/*.parquet          the published copies
```

**Through a `view` source** (the committed view, with the commit guarantees). Copy `bucket` and `prefix` from the
origin Pipeline's `destination.config`, and name each stream by the origin manifest's stream name, which is also the
relation the SQL reads. `layout`, `raw_path` and `raw_name` play no part: the view reads the objects the pointer
names, never the published copies.

```yaml
# manifests/herbarium-view/manifest.yaml, over a pipeline that writes with output.prefix: herbarium
api_version: clyote/v1
kind: clyote-view
origin:
  pipeline_id: herbarium-memos
  bucket: example-bucket
  prefix: herbarium            # the origin pipeline's output.prefix; leave it out when it has none
  format: parquet
streams:
  - name: survey_details_query   # the manifest's name, not the raw_name `surveys`
```

Without `prefix`, the run looks for the pointer under the bucket's own `_clyote/`, finds none, and is idle: it
commits nothing and fails nothing. A run that is idle while the origin is busy usually names the wrong prefix.
The origin's committed schema is checked for the `_clyote_*` control columns through the wrappers its
destination adds (date partitioning, and the write mode of a stream that sets its own).

**Through `files`** (any Parquet under a prefix, here the published copies). Point the stream's `path` at the published
folder of one stream, give it the name the SQL reads, and a primary key, which a deduplicating destination
requires: the raw-id column the origin wrote is the natural one.

```yaml
# manifests/herbarium-files/manifest.yaml
api_version: clyote/v1
kind: files
format: parquet
streams:
  - name: survey_details_query   # the relation the example SQL reads
    path: gs://example-bucket/herbarium/data/herbarium/surveys/
    primary_key:
      - _clyote_raw_id
```

The listing takes every object under the folder, so all the `dt=` folders are read; the `dt` value is a folder
name, not a column (the rows carry `_clyote_partition_date`). The rows keep the origin's `_clyote_*` columns as
plain columns. Only objects already published are read: a commit whose publication has not run yet is read by a
later run.

`clyote create pipeline` writes the raw Pipeline only. Write the Pipeline with its `transform` stage
by hand, next to the raw one, with `source.manifest` naming the view or files manifest above, and check it with
`clyote validate`.

## Stages in the Pipeline

A Pipeline that extracts may hold its transform work itself, as named stages under `transform`. The key is a map from a
stage id to a stage, so one file says what is extracted and what is made of it:

```yaml
# pipelines/tickets-raw/pipeline.yaml, after the `extract` block
transform:
  tickets-raw-transform:
    inputs:
      - stream: tickets
    outputs:
      tickets:
        sql: sql/tickets.sql          # relative to the Pipeline file; reads the relation `tickets`
        primary_key:
          - id
        schema:
          type: object
          required:
            - id
          properties:
            id:
              type: string
            subject:
              type:
                - string
                - "null"
```

- **What a stage reads.** `inputs` lists the streams, and is always written: it is never filled from `streams`. Each
  input is a stream of this Pipeline (`stream: tickets`), or a stream of another Pipeline of the same project that
  writes to the same destination store and prefix (`pipeline: customers-raw`, `stream: customers` and `as: crm_customers`).
  `stage: tickets-mask` with `table: tickets_masked` reads a table that another stage of the same file wrote. Each input is a relation named by `as`,
  else by its stream. An input that is not in the project, does not select the stream, or is written elsewhere is refused
  with `CLY-STAGE-INPUT-ELSEWHERE`.
- **Where it reads.** A stage reads the committed view of its Pipeline: the Pipeline's own `id`, its destination's
  store, its `output.prefix` and its format. The Pipeline must have committed first. The destination is `gcs` or
  `local` (`CLY-STAGE-DESTINATION-UNSUPPORTED` otherwise).
- **What it writes.** Each output is a table of its own, written by the output pipeline `<stage>--<table>` with
  `append_deduped`, or replaced whole each run with `output.write_mode: overwrite`
  ([Replacing the tables of a stage](#replacing-the-tables-of-a-stage)). `outputs.<table>.schema` is the table's JSON schema. The stage's `output` holds placement
  (`prefix`, `table_prefix`, `raw_path`, `date_partitioning`, `events`) and the `schema_drift` policy of its tables (see
  [schema drift](../reference/schema-drift.md)); the Pipeline's own `output` applies to the extraction. `limits` is the stage's own.
  The files of a table are in `data/transformed/<source>/<table>/`, apart from the tables of the Pipeline
  (see [Where the files are](../reference/destinations/local.md#where-the-files-are)).
- **The stage id names the state.** The pointer is `pipelines/<stage id>/commit-pointer.json`, in the control store
  of the destination. A stage id may not be the id of a Pipeline, of another stage or of an output of the project
  (`CLY-STAGE-ID-TAKEN`). Editing a stage does not change what identifies the extraction.

`clyote run pipeline`, `clyote validate pipeline`, `clyote run pipeline --sample`, `clyote status pipeline`, `clyote show pipeline` and `clyote serve pipeline --rules` take one
stage as `PIPELINE.STAGE`, which narrows them to one stage. A name that is no stage is refused (`CLY-STAGE-NOT-FOUND`). `clyote validate`
checks every stage, with the tool's own offline check as a child for each when the tool is installed.
`clyote create stage --pipeline FILE --kind transform` adds a stage to a Pipeline file that exists: it inserts the
stage's lines, keeps every other byte, writes one starter SQL file for each table, and writes nothing when a check
fails. The table of a stage has the stage's name with `_` where it has `-`, and `_<stream>` after it when the stage reads several streams, unless `--transform-table` names it. A column of an output table is a boolean, an integer, a number or a string (with `date`, `time`, `date-time`
or `decimal` formats): a stream's arrays and objects reach the SQL as JSON text. The stage is written without
`schema`, so its tables have the columns the SQL gives; `schema` is written where those cannot be planned before a
run (an input that is a table of a stage or another Pipeline's stream, a `view` or `files` source, an Iceberg
destination). `clyote validate` refuses any other type with `CLY-TRANSFORM-COLUMN-TYPE-UNSUPPORTED`, naming the column. In a serve project, an entry with `stage: <stage id>` runs that stage.

A Pipeline whose source is a `view` or a `files` source (the sections above) holds its stage the same way; the stage
then reads the source as it is, and its id may be the Pipeline's `id`. Its `inputs` name streams of that source, which
the Pipeline selects in `streams`, and may not name another Pipeline. The schema of an input stream is optional: a stream
item of `streams` may carry a `schema`, which `clyote validate` plans the SQL against when it is complete.
Inside one project, a `view` Pipeline with a stage whose origin is another Pipeline of the project on the same store is
refused with `CLY-STAGE-BELONGS-IN-ORIGIN`: the stage is written in the Pipeline it reads.

### `clyote run pipeline` runs the stages

`clyote run pipeline` extracts and then runs the `transform` stages of the same document, each in a child process:

- **Order.** A stage runs after every stage whose output it reads. Stages that read each other in a circle are refused
  in `validate` (`CLY-STAGE-CYCLE`).
- **Checked first.** Before the first request, each stage that will run is checked with the tool's own offline
  `validate`. A build without the transform surface and with no transform executable to find refuses the Pipeline there.
- **Keys.** A stage's idempotency key is `<run key>:<stage>` (a key derived from both when that is not a valid key), so
  a run started again with the same key returns what finished and runs only what did not.
- **Idle.** A run that extracts nothing new still runs a stage that has not read the last commit. A stage with nothing
  new is idle.
- **A failed stage.** The extraction is not undone. The run exits `3` (`CLY-RUN-STAGE-FAILED` in `--json`), names the
  stage and the command that runs it again alone, does not run the stages that read it, and runs the others. A
  cancelled run exits `4`.
- **`clyote serve pipeline`.** A served Pipeline runs its transform stages after each commit, and its enrich stages that say
  `serve: true`. At its start the service checks each of those as a run does, and refuses to start when one is not
  valid; it says once which enrich stages it will not run (`clyote_serve_stage_not_run`).
- **A busy stage.** A stage that another run holds is `busy`: the two starts give one commit. `clyote run pipeline` exits `75`
  (`pipeline_active` in `--json`). A run of `clyote serve pipeline` succeeds all the same, with the stage listed as `busy`: the
  run that holds it, or the next one, does its work.
- **Enrich stages** call a model, which costs money, so they run only with `--with-enrich`. Without it the run ends by
  naming them and the `clyote run pipeline PIPELINE.STAGE --plan` command that counts their calls.
- **One step alone** is `run pipeline PIPELINE.extract`, `PIPELINE.transform` or `PIPELINE.enrich`. See
  [One job or three](#one-job-or-three). A `view` or `files` source has no extraction: `clyote run pipeline` runs its stages over
  the source as it is, and `run pipeline PIPELINE.extract` is refused (`CLY-RUN-NO-EXTRACTION`).
- **`--json`** prints one object: the extraction's fields, unchanged, and `stages`, one entry for each stage with
  `stage`, `tool` and `status` (`succeeded`, `failed`, `cancelled`, `busy`, `skipped` for a stage whose input stage did not
  finish, `pending` for an enrich stage that was not run, `waiting` for a stage that reads one
  whose taxonomy is not approved yet or that never wrote a table), the stage's `run_id` and, when it did not finish, the
  `command` for it. A failed stage run also says `retryable` and `retry_class`: `retryable` is `false` when a repeat
  cannot succeed, as for a row that does not fit its table (`ENR-OUTPUT-INVALID`). A stage that a check refused says its
  `code`, and `limit` when it passed one, such as `CLY-TRANSFORM-LIMIT-EXCEEDED` with `max_memory_bytes`.

### Replacing the tables of a stage

A stage merges its rows into its tables, so a row that the source no longer has stays in them. With
`output.write_mode: overwrite`, a transform stage replaces its tables in each run with what the SQL gives:

```yaml
transform:
  orders-transform:
    output:
      write_mode: overwrite
```

- **When it is accepted.** Every input is a stream of this Pipeline's own extraction, and that stream is written with
  `overwrite` or `overwrite_deduped`. Anything else is refused (`CLY-STAGE-OUTPUT-INVALID`). `clyote create stage` writes
  the key when this holds.
- **What a run does.** It reads every input whole and writes every table again, also when nothing changed.
- **When it changes nothing.** An input with no committed rows stops the run before any table changes
  (`CLY-TRANSFORM-REPLACE-INCOMPLETE`), and so does an output with no row. For a table that may rightly be empty, set
  `reject_empty_overwrite: false` on the destination. That also applies to the extraction, unless the stage has a
  `destination` of its own.
- **Several tables.** They are replaced one after another. If one fails, those before it are already new, and the next run
  replaces them all.

An enrich stage always merges. `validate` and `run pipeline --plan` name the stages whose tables keep such rows
(`kept_rows_notice` with `--json`).

### Where each stage writes

A stage writes to the destination of `extract` unless it names its own, so raw, transformed and enriched tables can live in
three places:

```yaml
extract:
  destination:
    manifest: gcs
    config:
      bucket: example-raw
      format: parquet
  # source, streams and output

transform:
  orders-clean:
    destination:
      manifest: gcs
      config:
        bucket: example-clean
        format: parquet
    # inputs and outputs

enrich:
  orders-enrich:
    destination:
      manifest: gcs
      config:
        bucket: example-enriched
        format: parquet
    # input, model, budget and outputs
```

One bucket can hold the three under paths of their own, with `path` in each destination:

```yaml
extract:
  destination:
    manifest: gcs
    config:
      bucket: example-lake
      path: first/shop
      format: parquet
  # source, streams and output

transform:
  orders-clean:
    destination:
      manifest: gcs
      config:
        bucket: example-lake
        path: second/shop
        format: parquet
    # inputs and outputs

enrich:
  orders-enrich:
    destination:
      manifest: gcs
      config:
        bucket: example-lake
        path: third/shop
        format: parquet
    # input, model, budget and outputs
```

The tables are then `first/shop/orders/`, `second/shop/orders_clean/` and `third/shop/orders_enriched/`, with one
`_clyote/` at the root of the bucket. A stage that names no destination of its own takes the one of `extract`, and
its tables go to `<path>/transformed/<table>/` or `<path>/enriched/<table>/`.

- **Types.** `gcs` and `local`, the ones that stages write to. The block has the form and the checks of `extract.destination`.
- **Reading.** Each input is read from the place it was written to; the stage does not name it again. All the inputs of one
  stage must be in one store and under one `output.prefix` (`CLY-STAGE-INPUT-ELSEWHERE` names the two that differ).
- **Changing it later starts the stage again.** A stage keeps its state where it writes. With a new destination it reads its
  input from the start there, an enrich stage calls the model again and pays again, and the old tables stay where they are.
- **Cleaning.** `ops clean` removes what the extraction left staged. It does not clean what the stages left, and it names
  the stage destinations it did not reach. `ops clean pipeline --cache` covers the model answers of every enrich stage.

### One job or three

One command runs the three steps in turn:

```sh
clyote run pipeline orders --with-enrich
```

The same Pipeline file also runs as three commands, for example as three Cloud Run Jobs, so each step has its own
memory, time limit and service account:

```sh
clyote run pipeline orders.extract
clyote run pipeline orders.transform
clyote run pipeline orders.enrich --with-enrich
```

- **Order is yours.** A step reads what is committed when it starts, so start it after the one before it succeeded.
- **One key.** Give the three the same `--idempotency-key`: the runs then have the keys that one whole run gives them.
- **A shared store.** Three jobs have no disk in common. The destination of each step must be a store that the next one
  reaches, such as a bucket. Local folders work only when the commands run on the same machine.
- **Paying is still asked for.** `run pipeline PIPELINE.enrich` without `--with-enrich` is refused (`CLY-RUN-ENRICH-NOT-ALLOWED`).

Ready files, not run: [the three Cloud Run Jobs](../../deploy/gcp/cloud-run-job-stages.yaml) and
[a Google Workflows definition](../../deploy/orchestrators/google-workflows/clyote-steps.yaml) that starts them in order.

## Running one stage

```sh
clyote run pipeline orders-view.orders-view --idempotency-key "orders-view-${RUN_DATE}" --json
```

`run pipeline PIPELINE.STAGE` runs one stage over what is committed, without extracting. It takes the same document as `clyote run pipeline`: a Pipeline whose `source` and `destination` blocks name
their manifests in the project. The Pipeline must hold a
`transform` stage. A stage of a Pipeline that extracts writes to a `gcs` or `local` destination; a stage over a `files`
or `view` source also writes to the other destinations [A transform stage](#a-transform-stage) lists, DuckDB among them.

| Flag | Meaning |
| --- | --- |
| `NAME` (argument) | The Pipeline, by name or file, as for `clyote run pipeline`. |
| `--idempotency-key` | Names the run: a run started again with the same key returns the outcome of the first. Without it a key is generated and printed. The logical run ID is the UUID v5 of the pipeline and the key, the same derivation as `clyote run pipeline`. |
| `--json` | Print the result, or the failure, as one JSON object. |
| `--memory-limit-bytes` | The memory budget of the process, as for `clyote run pipeline`. Run limits (`limits.*`) and batching resources (`resources.batch_records`, `resources.batch_bytes`, `resources.record_bytes`, `resources.parent_cache_bytes`) live in the Pipeline document (a transform stage defaults `limits.max_records` to 1000000 and `limits.max_total_bytes` to 256 MiB). |
| `--max-runs` | Run again, up to this many runs in all (1 to 1000, default 1), while each succeeds leaving windows for the next (`windows_remaining`): a backlog continues in this process. The first run has the ID of the key, the next ones IDs derived from it, so the same key retried later finds every run of the chain; the `--json` result of a chain adds `runs`. |
| `--log-level` | `error`, `warn`, `info` (default) or `debug`; overrides `CLYOTE_TRANSFORM_LOG_LEVEL`. |

It refuses, with exit code 2 and a registered code before any effect: a pipeline without a `transform` stage
(`CLY-TRANSFORM-STAGE-REQUIRED`, which names `clyote run pipeline`), or a destination type that has no writer for
stage outputs yet (`CLY-DESTINATION-OPERATION-UNSUPPORTED`).

The exit codes are `clyote run pipeline`'s. The JSON result has `status` and `stages`: one entry for each stage, with `stage`, `tool`, `status`,
what the stage's run reported (`run_id`, `reused`, `idle`, `error_code`, `code`) and, when it wrote tables,
`outputs` (the `stream` and `records` of each). The stage's own run commits no row: each output table is committed by
its own run of the pipeline `<stage>--<table>`, reported on standard error as
`transform output <table>: committed by run <id>`. A failed
run also prints where it stopped, in text and JSON modes, as `Failure: <component> step=<step> code=<code>`: the
component is the source type (`view`, `files`) or the `derived` stage, the step a closed label (for
example `origin_schema`, `object_read`, `query`, `output_run`) and the code the error's (`CLY-EXECUTION-SINK`), never
a value; a failure no component noted prints `Failure: run step=unrecorded code=<outcome code>`. Exit codes:
`0` for a succeeded, idle or reused-succeeded run, `2` for a run that could not start (the failure is printed first),
`3` for a failed run, `4` for a cancelled one, `75` when another run holds the pipeline. SIGINT and SIGTERM cancel the run, as for `clyote run pipeline`: the commit
protocol stops at its next check and the run is `cancelled`. The environment is `clyote run pipeline`'s too:
`CLYOTE_PIPELINE_CONFIG_SHA256` (a configuration pin), `CLYOTE_LOCAL_SECRETS_FILE`, `CLYOTE_INSTANCE_MEMORY_BYTES`,
`CLYOTE_DEDUP_SPILL_DIR` and `CLYOTE_DEDUP_SPILL_MAX_BYTES` (where the run spools its rows and spills the dedup merge of
each output, and how many bytes those files may hold; unset, the system's temporary directory and 1 GiB),
and `CLYOTE_TRANSFORM_LOG_LEVEL`. The structured events on standard error have `clyote`'s names (`clyote_run_lifecycle`,
`clyote_run_progress`, `clyote_events_publication`, `clyote_panic`), so one log monitor covers the extraction and the stages.

## Where the stage runs from

The `clyote` executable of a default build holds the transform stage.

```sh
clyote run pipeline orders --json                  # extraction, then stages
clyote validate pipeline orders --json   # offline, stages included
```

The extract and load code (`clyote-extract`) has no dependency on `clyote-transform`, `clyote-transform-cli` or DataFusion;
a `clyote` built without the `transform` feature has none of them.

Where such a build looks for a `clyote-transform` executable to run a stage, in this order:

1. The `CLYOTE_TRANSFORM_BIN` environment variable, when it is set and not empty. It must be an absolute path to an
   executable file. A value that is relative or is not an executable file is an error: it is never skipped for another
   location.
2. The running executable, when it holds the transform stages.
3. A file named `clyote-transform` in the directory of the running `clyote` executable, in a build without the feature.

`PATH` is not searched. Before it starts an executable, `clyote` runs `--version --json` on it and requires the same product and
version as its own: another release exits `2` with `CLY-COMPANION-INCOMPATIBLE`, and the executable does not run. When none is found,
the command exits `2` with `CLY-COMPANION-NOT-FOUND`, names the places it searched and what to do:
"Use a `clyote` built with the feature `transform`, which the default build holds, and unset CLYOTE_TRANSFORM_BIN if it is set."
(`core/runtime/src/companion.rs`). The release image holds the transform stages.

## Transform stages in a serve project

A serve project (`clyote serve project`, see
[several pipelines in one service](cloud-run-scheduling.md#several-pipelines-in-one-service)) may list a
Pipeline document with a `transform` stage (the Pipeline holds its own source and destination blocks). A Pipeline that
extracts runs its stages after each commit, with the rules of [`clyote run pipeline`](#clyote-run-pipeline-runs-the-stages). The rest of
this section is about an entry that only transforms: each run of it is a child of the serve process:
the transform executable found as above (by default the same executable as `serve`), with the document, the run's invocation
key and `--json`. The stage takes the run's lease and commits as it does from the command line, and its exit code is the
run's outcome: `0` succeeded, idle or reused, `3` failed, `4` cancelled, `2` refused. Add `after` to run it right
after the raw pipeline it reads:

```yaml
api_version: clyote/v1
kind: serve
limits:
  max_concurrent_runs: 3
  memory_bytes: 1073741824
  shutdown_seconds: 9
pipelines:
  - pipeline: herbarium-memos/pipeline.yaml                # raw, every 60 s
  - pipeline: herbarium-memos-derived/pipeline.yaml         # derived, run in a child process
    after: herbarium-memos
```

- **`after: <pipeline_id>`.** The entry has no timer of its own. It runs once after each run of the named
  pipeline that committed a new generation: a Clyote run that wrote rows, to any destination, or a transform run that is not idle; never
  a run that read nothing new, an idle run or a reused one. Its idempotency key is `after:<run ID of that run>`, so two
  processes that saw one commit derive one run ID, and the lease refuses the second.
  A Clyote run that committed rows while it read and then failed starts it too, once, under
  `after:<run ID of that run>:failed`: a later attempt of the same run ID that succeeds is followed under the key above.
  A failed run that committed no row starts none. The record of the follow-up has no field for its trigger: the key
  is what names the run it follows, and the follow-up's own run ID is derived from the key.
- **One at a time, coalesced.** A follow-up that finds the pipeline running, or no slot free, is held: one per
  pipeline, the latest commit's (`coalesced` in the counts, `clyote_serve_after_coalesced` in the log). It starts
  as soon as a run of the process ends, so many commits during one derived run give one follow-up run, which reads
  everything they committed.
- **Failure isolation.** The raw run's outcome is settled before its follow-up starts: a failed or panicking derived
  run is counted for the derived pipeline only. Each follow-up logs `clyote_serve_after_finished` with its outcome
  and `since_commit_ms`, the time from the commit that asked for it to its end.
- **Bounded chains.** `after` must name another pipeline of the project (`CLY-SERVE-AFTER-UNKNOWN`), the links
  must not loop (`CLY-SERVE-AFTER-CYCLE`), and a chain is at most 3 links long behind the pipeline with its own
  timer (`CLY-SERVE-AFTER-DEPTH-EXCEEDED`), all refused offline. A transform pipeline without `after` runs on its own
  `interval_seconds` or `schedule`, as any served pipeline does.
- **Memory and slots.** A transform run is admitted like any run: it holds one of `max_concurrent_runs` and one slot of
  its class, so it counts against the process cap and is never started twice. Its memory is one run's share of the
  process, `memory_bytes / max_concurrent_runs` (else the instance memory split the same way): the share is its
  `--memory-limit-bytes` (the input run's envelope) and its `CLYOTE_INSTANCE_MEMORY_BYTES`, so each of its three stage
  buffers is a quarter of the share (see [how a run applies a stage](#how-a-run-applies-a-stage)). These are
  estimates of retained heap, as for every run; the child also has its own process overhead (the transform executable, its
  allocator and DataFusion), outside the estimate, which a `clyote run pipeline` child pays too and an in-process run does not.
  Size the instance for it, or lower `max_concurrent_runs`.
- **No request budget.** A transform run sends no source request, so no `budget_group` applies to it, and its runs never
  appear in the group counts of `clyote_serve_summary`.
- **Logs.** The child's structured events (`clyote_run_lifecycle`, `clyote_run_progress`, `clyote_events_publication`,
  `clyote_panic`, ...) reach the serve process's log through the path of a `clyote run pipeline` child, with the same fields
  kept; its free text is dropped. Each child that ends logs `clyote_serve_transform_exited` with its `exit_code` (`null`
  when a signal ended it) and `elapsed_ms`.
- **Stop.** SIGTERM reaches every child: the child records its run cancelled at its next commit check and exits `4`,
  and the process waits for it within `shutdown_seconds`, as for an in-process run.
- **Readiness and status.** `GET /readyz` checks that the document still names the pipeline with its `transform`
  block and that the transform executable is found; the stage reaches its own secrets and control store when it runs.
  `GET /status` answers `501 status_unavailable` for a transform pipeline. `POST /run?pipeline=<id>` runs it now,
  under the same admission.
- **Validation.** `clyote validate project serve.yaml` checks each such pipeline with the stage's own check in a child, offline. A refusal is `CLY-SERVE-TRANSFORM-INVALID` for the entry, followed by
  the stage's own diagnostics with the entry's place in their path. Without a transform executable the check is skipped
  with the warning `CLY-SERVE-TRANSFORM-MISSING` (exit `0`); `clyote serve pipeline` refuses to start instead, and runs the same
  check before it listens.

### Timing: from a raw commit to the end of the derived run

Measured on 2026-11-21 on macOS arm64 (10 CPUs, 16 GiB) with `clyote` and `clyote-transform` built in release without LTO, by
an ignored test that is not in the repository, so the figures cannot be reproduced from this tree.

The serve project holds a raw Pipeline (one incremental stream over a fake API on loopback) and a
derived Pipeline (its transform stage, its SQL and its table schema), after it, both on local
destinations. Each of 20 iterations adds one
nested record and asks for one raw run; the time is
`since_commit_ms` of `clyote_serve_after_finished`, from the end of the committed raw run to the end of the derived run.

| Run | Median, commit to end of derived | Max | Median of the stage's child process alone |
| --- | --- | --- | --- |
| 1 | 0.185 s | 0.303 s | 0.185 s |
| 2 | 0.184 s | 0.265 s | 0.183 s |
| 3 | 0.190 s | 0.268 s | 0.190 s |

The chain adds about 1 ms: almost all of the time is the child itself (process start, the input run over the origin
view, the SQL, the output run and the input commit). A debug build measured 0.295 s. These figures are for small
increments on a local disk; on GCS each commit adds its object store round trips, and an `append_deduped` output
with `incremental_merge: false` (the default) rewrites the whole merged view. Setting `incremental_merge: true` in `destination.config`, for an
unpartitioned `append_deduped` output, merges only objects
touched by incoming keys, keeps untouched objects by reference, releases idle when nothing changed, and publishes diff
snapshots (`append` on new keys only, `overwrite` rewriting only affected manifests on replacements) when targeting
Iceberg.

## `clyote serve pipeline --rules`

Run a transform stage in response to upstream commits:

```sh
clyote serve pipeline pipelines/derived/pipeline.yaml --rules downstream.json
```

The rules file is a JSON array. Each rule names an upstream pipeline, its
required committed streams, and the configured transform pipeline:

```json
[
  {
    "source_pipeline": "raw",
    "required_streams": ["surveys"],
    "target_pipeline": "derived"
  }
]
```

Set `commit_notifications: true` in the upstream GCS destination's
[`events` block](../destination-events.md). Deliver binary CloudEvents or
wrapped Pub/Sub push requests to `POST /commit`. The service acknowledges unrelated
events and commits that match no rule with HTTP 204. A matching commit runs
the transform with a deterministic idempotency key, so redelivery uses the
existing run outcome when one was recorded. A terminal outcome is returned
as JSON with HTTP 200. A request that could not reach a terminal outcome
returns HTTP 503 for retry.

The default socket is `127.0.0.1:8080`. Set `CLYOTE_SERVE_AUTH_TOKEN` to require a token, or
`CLYOTE_SERVE_AUTH_TOKEN_SHA256` (from `clyote serve token-digest`) to keep only its SHA-256 digest in the
process. The token or its digest is required for non-loopback binds. The listener takes it as `clyote serve pipeline`
does, in `X-Clyote-Token` or `Authorization: Bearer`, with the same
[serve authentication variables](../reference/cli.md#serve-authentication-variables).
Use an authenticated HTTPS ingress for external delivery.

One run goes at a time, and a commit that arrives meanwhile waits for it. The service takes 64
connections at once and answers `503` to one more. A body may have 1 MiB (`413`) and must arrive
within 30 seconds (`408`). A request without the token is answered `401` and closed before its body
is read. Where the service has no token, a request that carries an `Origin` header is answered `403`
(`origin_refused`): a page open in a browser on the same machine reaches the port, and its browser adds
that header.

## Checking a stage

```sh
clyote validate pipeline pipelines/orders-derived/pipeline.yaml
clyote validate pipeline pipelines/orders-derived/pipeline.yaml.orders-derived --json
```

`clyote validate` is the check for a CI job that must reject a bad pipeline or SQL before a deploy. It takes the
pipeline argument of `clyote run pipeline` and `--json`. It works
offline: it opens no store, sends no request and takes no lease, so it needs no bucket, no credential and no origin. It
exits with `0` when the documents are valid and `2` when they are not, and prints nothing
on standard output for a failure.

It checks, in order:

1. The Pipeline and the manifest of its source load exactly as `clyote run pipeline` loads them at its start, with the
   same diagnostics: the document rules, the Iceberg table rules and the `events` declaration of the destination
   (`CLY-DESTINATION-ICEBERG-NOT-COMPILED` and `CLY-DESTINATION-EVENTS-NOT-COMPILED` in a build without those features).
2. The pipeline has a `transform` stage (`CLY-TRANSFORM-STAGE-REQUIRED`, which names `clyote run pipeline`), its
   destination is GCS or local, and the stage reads: its SQL files, its table schemas and its `order_by` columns.
3. Every output's SQL, by the `clyote-transform` library (`CLY-TRANSFORM-SQL-SYNTAX` for SQL that does not parse as one `SELECT`,
   `CLY-TRANSFORM-INPUT-INVALID` for a table that is not an input stream, `CLY-TRANSFORM-SQL-PLAN` for an unknown
   column or function or a type error), and then each output's columns: every `primary_key` column is a column of the
   SQL result (`CLY-TRANSFORM-PRIMARY-KEY-NOT-IN-OUTPUT`), and the `order_by` column is one too
   (`CLY-TRANSFORM-ORDER-NOT-IN-OUTPUT`) and is an integer or a timestamp (`CLY-TRANSFORM-ORDER-TYPE-INVALID`).

Every failing output is reported, not only the first. A failure of an output's SQL or columns has a `detail` field that
names the output and carries the engine's message (the parser's or the planner's, printable, at most 512 bytes, with
no value, because no row is read). The diagnostics are an array on standard error:

```json
[{"code":"CLY-TRANSFORM-SQL-PLAN","detail":"output `orders_clean`: Schema error: No field named custmer. Valid fields are orders.amount, orders.customer, orders.order_id, orders.updated_at.","document":"pipeline","message":"The SQL of an output parses but does not plan over the input columns: an unknown column or function, or a type error.","path":"/transform/orders-derived/outputs/orders_clean/sql"}]
```

Without `--json` the same failure prints as `<code> [pipeline] <message> at <path>`, then the detail line.

A valid pipeline prints the report of `clyote validate`, with its `transform` stage: for each output, `sql_check`
(`plan` or `syntax`) and, for a planned SQL, its `columns`. `warnings` lists what could not be checked.

### What the SQL is planned against

The planner builds the query over empty tables, so an unknown column fails here and not in a run. It needs the input
columns. A `view` source has none in its documents: it reads the origin pipeline's committed schema, control
columns included, which a run learns when it reads. A `files` source has them when its stream declares `columns`.

- **`files` stream with `columns`.** The relation is exactly the declared columns, in order, with the declared types
  (`string` Utf8, `integer` Int64, `number` Float64, `boolean`, `timestamp` UTC microsecond, `date` Date32, `binary`) and
  nullability. Each SQL is planned over empty tables of them, so an unknown column (a column the objects hold but the
  document does not declare is unknown too), a type error and a function error fail here with
  `CLY-TRANSFORM-SQL-PLAN`; the planned result must hold the `primary_key` columns (`CLY-TRANSFORM-PRIMARY-KEY-NOT-IN-OUTPUT`)
  and the `order_by` column (`CLY-TRANSFORM-ORDER-NOT-IN-OUTPUT`), and `order_by` must be an integer or a timestamp
  (`CLY-TRANSFORM-ORDER-TYPE-INVALID`). The report lists the planned columns. The declared columns take precedence over
  anything the stream's item of `streams` declares. A `columns` declaration that is not valid is refused offline
  with its own code (`CLY-FILES-COLUMN-DUPLICATE` and the others in the [files source](../reference/sources/files.md)).
- **`files` stream without `columns`.** The one typed declaration of the input offline is the JSON schema of the
  stream's own item of `streams` (`schema`). A stage's output table named like the input stream has its own `schema`, which
  is never the input's. `clyote validate` trusts it as the whole input only when it says so: `properties` with
  `additionalProperties: false`, every column a scalar. Then each SQL is planned over empty tables with those columns and
  their types and nullability, and the planned result must hold the key and order columns. A schema that is a sample of the
  columns (no `additionalProperties: false`), or that has an object or array column, is not trusted: `validate` falls back
  to the next case.
- **`view` source.** The origin's columns are not declared in the transform pipeline's documents, so the SQL is
  not planned.
- **No complete declaration.** The SQL is checked for syntax and for the relations it reads only, and the report has a
  warning `CLY-TRANSFORM-INPUT-SCHEMA-UNDECLARED` for each output whose `detail` says why (exit code `0`). The SQL is planned
  only when every input stream has columns; a stream without any makes all outputs syntax-only. An unknown column, a type
  error and the key and order columns are then checked at run time.

A planned SQL is checked against the types the declaration gives (`integer` is Int64, `number` is Float64, a `date-time`
string or a `timestamp` column is a UTC microsecond timestamp). A Parquet file whose columns differ from a complete
declaration, or that lacks a declared column or holds it with an incompatible type, is the files source's own refusal at
run time (`CLY-FILES-SCHEMA-MISMATCH`), not a validation failure.

`clyote validate` does not compare the planned columns with the destination table's types or nullability (that is
`CLY-TRANSFORM-SCHEMA-MISMATCH` at run time), and it does not check secrets, the configuration pin
(`CLYOTE_PIPELINE_CONFIG_SHA256`) or anything that needs the cloud.

## Two outputs from two inputs

A project can write two
independent derived outputs, each from one input: for example `memos` from a raw stream that lands files (with
the `_clyote_file_*` columns, whose audio path is kept only for `stored` and `reused` rows) and
`visits` from another raw stream.
A transform sees only the rows each input consumed in the current run, so the project should not
join the two inside a transform stage: a record and the files that belong to it usually arrive in different runs.
Join the two derived tables on their shared key in a view of the warehouse.

Run `clyote validate pipeline <pipeline document>` in the project to plan it offline. Append
deduplication keeps the newest row per key and does not retract rows.

## Post-commit publications and build features

In a build with the `events` and `iceberg` features, which the defaults hold, `clyote run pipeline` publishes Iceberg table snapshots (for a transform with one
output) and domain events (`events` in the stage's `output`) after each output run commits:

- **Iceberg tables (`iceberg` feature):** Catalogs and credentials are checked before the input run starts. Each output
  writes Parquet with the table's pre-run Iceberg field IDs and commits its snapshot after the GCS commit succeeds. If
  the catalog commit fails, the snapshot stays pending for the next run (including an idle run) and blocks domain events
  for that run.
- **Domain events (`events` feature):** The event baseline is recorded before commit, and events publish only for rows
  new to the deduplicated table, after any Iceberg snapshot covering the run is durable. A publisher failure leaves
  the events pending for the next run (including an idle run), reporting what was published in the idle `--json` result
  and `clyote_run_lifecycle`.

`clyote run pipeline` emits OpenTelemetry signals for its stages as for the extraction, in one trace
([Observability](observability.md)).

## Trying a stage on a local file

`clyote run pipeline PIPELINE.STAGE --sample` runs one stage's SQL and prints the result. Nothing is written. With `--input` it reads a local
Parquet file (every common codec, brotli included) in place of the committed input, and touches no cloud storage.

```sh
clyote run pipeline pipelines/orders-derived/pipeline.yaml.orders-derived --sample
clyote run pipeline pipelines/orders-derived/pipeline.yaml.orders-derived --sample --input raw.parquet
```

To try the stages before anything is committed, take a [sample](../reference/cli.md#samples) of the whole
Pipeline. The stages run over a few pages of the source and write to the sample folder, not the destination:

```sh
clyote run pipeline orders --sample
clyote query pipeline orders --sample "SELECT * FROM raw.orders LIMIT 10"
```

A sample is not all the data, so a count or a sum of a stage over it is of the sample only. A Pipeline over a
`view` or `files` source cannot be sampled: use `clyote run pipeline PIPELINE.STAGE --sample`.

## A transform stage

The core always parses a stage, so every product that reads a Pipeline document checks it the same way. The
stage names one or more output tables (1 to 16), each with a `sql` file relative to the document, a
`primary_key`, the columns that a retry deduplicates the output on, and an optional `order_by`: one column the
output's stream schema types as an `integer` or a `date-time` string. With `order_by`, the row with the greatest
value of a key wins, in the run and against the rows already committed; without it, a row of the run wins over
a committed one, and within the run the row the SQL gives last (`CLY-TRANSFORM-ORDER-INVALID` for a column of
another type). Changing an output's `order_by` changes its definition, and so its output run keys. The inputs are the streams the stage names in `inputs`, each
read as a relation named by the stream (or by `as`). The core checks the stage offline, with transform diagnostic codes listed
in the diagnostic reference. `clyote run pipeline` runs the SQL through the
[`clyote-transform` library](../../engine/transform/README.md), which reads no file and opens no connection, and checks every
output against the `schema` of its table: names, types and nullability. Outputs may carry the known `_clyote_file_*` reference columns for downstream audio processing and the `_clyote_enrich_*` row columns of an enriched view; other `_clyote_*` output columns remain reserved for the writer.
Either every output passes or none does, so a failure leaves nothing for a commit.

What `clyote run pipeline` accepts:

- **Source.** A `files` source (Parquet under a GCS prefix) or a `view` source (the committed view of
  another pipeline, in GCS or a local directory).
- **Destination.** An object store (GCS, Amazon S3, Azure Blob Storage or a local directory, see [Run locally](run-locally.md)) or a database (DuckDB, PostgreSQL or MySQL), in a build that compiles it in. On a database each output is a table of its own, written by the destination as it writes any run, and the stream the stage reads gets no table. SQL Server, BigQuery and Databricks refuse the stage with `CLY-DESTINATION-OPERATION-UNSUPPORTED` until they have a writer for stage outputs. The origin a stage reads is always in an object store.
  An Iceberg table (`--features iceberg`) writes each output to its own Iceberg table named for the output;
  domain events (`--features events`) publish after commit and snapshot publication.
- **Outputs.** One to 16 output tables. Every output names a non-empty `primary_key` of distinct columns, each
  a property of the output's `schema` when that schema declares properties. A missing or
  empty key refuses the stage with `CLY-TRANSFORM-PRIMARY-KEY-REQUIRED`. A key column that is not distinct, or not
  in the declared schema, refuses it with `CLY-TRANSFORM-PRIMARY-KEY-INVALID`. An output may declare its table in
  `schema`: the SQL result must then have those columns and types, which `clyote validate` compares and names.
  The `sql` file must be readable and at most 1 MiB (`CLY-TRANSFORM-SQL-UNREADABLE`). The input stream is never
  written, so a stage needs no schema for it.
- **Without `schema`.** The table has the columns the SQL gives, planned over the columns of the inputs: change the
  SQL and the table follows. This needs columns that are known before a run, as those of a stream of the Pipeline
  or of a `files` source that declares `columns` are (`CLY-TRANSFORM-TARGET-MISSING` otherwise). A column is
  `BOOLEAN`, `BIGINT`, `DOUBLE`, `VARCHAR`, `DECIMAL`, `DATE`, `TIME` or a UTC timestamp; any other type is
  refused with the `CAST` to write. The primary key and `order_by` columns hold a value in every row. An
  Iceberg table needs a `schema`, which gives each column its field ID.
- **Run.** `clyote run pipeline` applies the stage. A pipeline without a `transform` stage is refused with
  `CLY-TRANSFORM-STAGE-REQUIRED`, which names `clyote run pipeline`.


`dev/scripts/check-transform-tree.sh` proves the dependency rules: `clyote-extract`, `clyote-ops` and the slim build of `clyote` never list `clyote-transform`,
`clyote-transform-cli` or `datafusion`, default `clyote-transform-cli` and `clyote-runtime --features gcs` never list `clyote-http`, and
with `--all-features` neither lists `clyote` (`clyote-runtime` also never lists `clyote-transform`, `clyote-transform-cli` or `datafusion`).
The engine and the stage were run against real GCS with PokeAPI data on 2026-11-18, and every output was compared
with an independent oracle in Python and with the same queries in DuckDB: no output differed.

### How a run applies a stage

The run is the *input run*: it reads its source as any run of that source does, and its sink keeps every page
instead of writing it. A `files` source hands the sink Arrow batches decoded from the Parquet objects (typed pages,
`RecordSink::typed_page`), which it keeps as they are, so the SQL reads the files' own columns, or only the stream's declared `columns`, cast to their declared types. A `clyote-view`
source hands it rows, which the sink types with the origin stream's own schema, announced by the source
(`RecordSink::origin_schema`), so the SQL reads the origin's columns, `_clyote_record_json` and `_clyote_*` columns
included. Neither needs the stage to declare an input schema. The window digest is over the rows in the order the
source read them. The SQL sees the rows the source cursor has not consumed
yet, not the whole view. A run with no new rows in any stream runs no SQL. A stream with no new rows in a run that
has rows in another is an empty relation with the stream's origin schema, so SQL that names it plans and runs, and
a join against it gives no row, which is what "no new data" means. A stream whose origin has never committed has no
schema to type an empty relation with, so SQL that names it fails with `CLY-TRANSFORM-INPUT-INVALID`; for a
`files` source, the empty relation has the stream's declared `columns`, or else the columns its last consuming run read,
and a stream that declares none and never consumed an object has none.

A join sees only the unconsumed increment of each side, never earlier rows of either. A new `orders` row does not
find its `customers` row from an earlier run, and a new `customers` row does not find earlier `orders` rows. That is by design
for an incremental derived table: the window is what the run commits and replays by key. A join against a slowly
changing dimension is therefore not modelled as an incremental stream of the same pipeline. Model it as a separate
pipeline that reads the dimension in full (a full-refresh view of the origin), and join in a later stage.

When the source has read everything, the sink's finish runs the stage. Nothing has committed during it, so every
failure the stage can find is found here, before the first output commits, and each one stops the run with a
registered code and a pointer that names the output (and column):

- Each output's SQL runs on its own, and its result is checked against the table's declared schema: names and types,
  and no null in a column the schema requires (`CLY-TRANSFORM-SCHEMA-MISMATCH`). The values are what count, not what
  the query could return: a line on standard error names the output, the column and the number of rows that
  hold a null, and gives the SQL that finds them. It holds no value of a row. A SQL error is `CLY-TRANSFORM-SQL-INVALID`, followed on standard error by a line with the
  engine's planning message (columns, functions and SQL fragments; printable, at most 512 bytes), or, when the error was
  raised while the query ran over the input, only its class (`cast error`, `parse error`, ...): the engine's own text can
  quote a cell, so no value of the input reaches the diagnostic, standard error, the structured log or the run outcome.
- A primary key column holds no NULL (`CLY-TRANSFORM-PRIMARY-KEY-NULL`), and no float column holds NaN or an
  infinity, which the row conversion would write as NULL (`CLY-TRANSFORM-NON-FINITE-NUMBER`).
- An output has at most `limits.max_records` new rows (`CLY-TRANSFORM-LIMIT-EXCEEDED`). An unnest can make an output
  larger than its input. The rows the table already holds do not count: a table in a directory or a bucket that does
  not fit a run is merged one file at a time (see
  [Large deduplicated tables](../reference/delivery-guarantees.md#large-deduplicated-tables)). A date partitioned
  table is merged whole, so there the new rows and the committed ones together fit `limits.max_records`, and the
  committed files fit the dedup budget.
- The pipeline ID of each output run is this transform's (see below), and the key of each output run is free or
  already succeeded.

Then each output table is written, in table order, by a nested run of its
own. The nested run is a normal run of a synthetic pipeline `<stage>--<table>` (checked against the
pipeline ID pattern, `CLY-TRANSFORM-OUTPUT-PIPELINE-INVALID`): one stream named for the table, from a
source family that reads the table's rows from the run's spool a page at a time, written with `append_deduped`
(`overwrite_deduped` for a stage with `output.write_mode: overwrite`) on the output's `primary_key`, to the pipeline's own
destination and control store, with the output's `schema` as its schema. The input run commits
last, with no object of its own, and its commit advances the source cursor (the origin cursor of a `clyote-view`
source, the consumed objects of a `files` source).

The hashing functions `md5`, `sha224`, `sha256`, `sha384`, `sha512` and `digest` are available; they add the
crates `blake2`, `blake3`, `arrayvec` and `constant_time_eq` to the `clyote-transform` build, and about 117 KB to the binary.
`html_to_markdown(text)` and `chunk_text(text, size, overlap)`, both experimental, prepare web pages and other long texts
for search: see [Prepare web pages for search](rag-web-pages.md#the-two-sql-functions).
A bare decimal literal such as `1.5` is binary64 (FLOAT64), as in BigQuery, not an exact decimal as in DuckDB or
PostgreSQL: for a value that needs its exact digits, cast a string, `CAST('123456789012345.123456' AS DECIMAL(38, 6))`.
The SQL types are DataFusion's, and a declared column takes them exactly, except that string and binary views and large
variants come back as plain `Utf8` and `Binary`, so `substr`, `trim`, `lower` and a CASE over strings fit a declared
`string` column without a cast. `CAST(x AS VARCHAR)` gives text. A sum of
a decimal widens its precision, so write `CAST(SUM(price) AS DECIMAL(10, 2))`. A bare `CAST(x AS TIMESTAMP)` is
nanoseconds without a zone, so write `arrow_cast(x, 'Timestamp(Microsecond, Some("UTC"))')` for a timestamp column.

- Outputs commit one by one and are not atomic across outputs. A commit failure on the second output leaves the
  first committed and the source cursor where it was, so the next run reads the same increment again, or a larger
  one when the origin view grew or new objects arrived.
- A replay after such a failure must not duplicate rows. The deduplicating mode keeps one row per key, so a retry
  over a larger window writes the same keys again and the destination keeps one row for each. The proof is a test
  in the run path (`cli/transform/tests/transform_run.rs`), including the same retry with `append`, which does
  duplicate rows. Iceberg's `AlreadyPublished` is only an optimization.
- Each output run has a key `H(window, table, definition, n)`. The window is a SHA-256 over the canonical input
  records of the run. The definition is a SHA-256 over the output's SQL text, its declared table schema and its
  primary key, so an edited SQL is not skipped as already written. `n` starts at 0 and increases for each earlier
  run of that window, table and definition that ended in a terminal failure, which the operations guide already
  requires: a terminal failure is final for its key, so a retry after one starts a new run with a new key
  ([Orchestrators](orchestrators.md#keys-and-retries)). A succeeded output is not run again under its key: the
  run finds it and moves on, so it is not committed twice while the window and definition are unchanged. A run
  whose instance was killed keeps its key, as for any run.
- The output pipeline ID `<stage>--<table>` belongs to the transform. Before anything commits, the input run
  marks each ID in the control store (`derived-outputs/<id>.json`, which names the input pipeline). An ID whose
  pointer exists with no mark, because a plain pipeline already has that name, or that another transform marked,
  is refused with `CLY-TRANSFORM-OUTPUT-PIPELINE-IN-USE`.
- Two outputs never publish into one folder. The first output that publishes into a folder
  owns it (a marker under `_clyote/owners/` names its output pipeline ID), and an output that finds it owned takes the
  folder of its stage, `data/transformed/<source>/<stage id>/<table>/`.
- A new pipeline ID over an older pipeline's published `raw_path` is refused, not merged. When the stage writes
  `output.raw_path`, each output publishes into `data/<raw_path>/<table>/`. A new pipeline ID gives every output a new ID, so its output run finds the folder owned by the old ID and
  stops before it writes, and the input run fails in its deduplicating finish with
  `CLY-TRANSFORM-OUTPUT-RAW-FOLDER-OWNED` (failure kind `configuration`). The marker is not relaxed, because two
  pipelines publishing into one folder would mix their parts. Set a `raw_path` of its own in the new destination, or
  keep the old pipeline ID.
- The input run's lease is renewed before each query, before each output's conversion and before each output run.
  Each query runs for at most the time its lease leaves, less a sixth of the lease; a query that passes it stops the
  stage with `CLY-TRANSFORM-STAGE-TIMEOUT` before any commit, so a window cannot fail forever as a lost lease. A
  CPU-bound query cannot be cancelled, so its thread is left to end with the process, which stops soon after. An
  output run that outlasts the lease fails the input run's commit after the outputs committed; the cursor stays
  and the retry replays them by key. The run deadline is shared by the outputs, not granted to each one: an output
  run is handed the time the invocation has left, less the input run's commit tail, so the outputs end inside the
  run deadline. Before the first output commits, the stage checks that the time left covers every output that still
  has to run, at 20 seconds each, the shortest run deadline the core accepts. If it does not, the run stops with
  `CLY-TRANSFORM-DEADLINE-EXCEEDED` and commits no output. An output that the time left cannot cover stops the run
  the same way, after the earlier outputs committed, and the retry replays them by key. A transform whose clock or
  cancellation signal has no worker view is refused with `CLY-TRANSFORM-WORKER-UNAVAILABLE` before any commit,
  because its output runs could then be neither bounded nor cancelled. The key probe of each output leaves a run that
  another instance holds alone until its lease expires past the tolerated clock skew, as the core does for its own
  runs, so an instance whose clock runs slightly ahead cannot take a live output run over.
- Rows move in batches from the origin to the destination, so the memory of `clyote run pipeline` does not grow with the
  rows it reads. The origin's Parquet objects are decoded straight into Arrow batches of 2,048 rows, with no JSON
  row in between. The input run writes those batches to spool files (compressed Arrow IPC), because the digest of
  the rows names the run's window before any output can commit and every output's query reads the rows again. Each
  query reads the spool batch by batch and its result goes to the spool batch by batch, checked as it arrives, so
  that a refusal still commits nothing. Each output run then reads its table back a page of 1,000 rows at a time.
- The spool files live in a subdirectory of `CLYOTE_DEDUP_SPILL_DIR`, or of the system's temporary directory when the
  variable is unset, created `0700` with files `0600`, and are removed when the run ends: after success, failure
  or cancellation. They hold row data. Their bytes are held to `CLYOTE_DEDUP_SPILL_MAX_BYTES` (1 GiB, or a quarter of
  a known instance's memory), and a run that passes it stops with `CLY-TRANSFORM-LIMIT-EXCEEDED` and a line on
  standard error with the bytes spooled and the limit. On Cloud Run the local filesystem is memory unless a volume
  is mounted, so the spool counts against the instance there: mount a volume and name it in the variable. A run
  with no directory it can write holds the input and the outputs in memory instead, against the memory budget
  below, and says so on standard error.
- The memory budget of the stage is a quarter of the instance memory that `core/runtime/src/resources.rs` reads
  (`CLYOTE_INSTANCE_MEMORY_BYTES` or the cgroup limit), or 1 GiB without a known instance. It is the working memory of
  one query (`max_memory_bytes`): the groups of an aggregation, the build side of a join.
- The SQL engine has its own limits, in rows and bytes of input tables, and holds neither the input nor a result: a
  query pulls the batches of the relations it reads while it runs and hands over each result batch as it is made
  (`clyote_transform::run_streaming`). The limits are `max_input_rows` (10,000,000 rows over all input streams),
  `max_input_bytes` (1 GiB of Arrow bytes over the input streams) and `max_memory_bytes` (the stage budget above).
  A query that passes one stops the run with `CLY-TRANSFORM-LIMIT-EXCEEDED`, and the line on standard error names
  the limit, its value and what the run had reached: `transform input: limit max_input_rows is 10000000 input
  rows, and the run reached 10000250`.
- The deduplicating merge of each output run spills to local files by default, in the same directory and under the
  same byte limit as the spool, with its own subdirectory. It sorts the table's committed rows and the run's rows
  through those files in buffers of a quarter of its 64 MiB buffer (an eighth of a known instance's memory, 16 to
  256 MiB) and writes the winners as they come, so it holds no table. The rows are kept there as JSON, twice while
  they are sorted: 1.5 KiB of spill for each output row of about 700 bytes. A merge that passes the byte limit stops
  its output run with `CLY-EXECUTION-DEDUP-SPILL-CAP-EXCEEDED`, and the `clyote_run_dedup_refused` event names
  `CLYOTE_DEDUP_SPILL_MAX_BYTES` as the setting to raise. With no directory it can write, the merge is in memory and a
  table that does not fit its buffer stops the output run with `CLY-EXECUTION-DEDUP-BUFFER-EXCEEDED`. A table in a
  directory or a bucket that is not date partitioned does not stop for either reason: it is then merged one committed
  file at a time, and only the run's own rows are sorted and held
  ([Large deduplicated tables](../reference/delivery-guarantees.md#large-deduplicated-tables)).
- Measured on a workload of rows of 365 bytes (one projection that keeps every row and one aggregation into
  50 groups, both `append_deduped` to a local directory), with `clyote run pipeline NAME` and no other flag or
  variable, on macOS: the peak resident memory is 127 MiB at 100 thousand rows and 128 to 138 MiB at 400 thousand,
  and the peak heap stays between 30 and 40 MiB from 20 to 400 thousand rows (`cli/transform/tests/memory.rs`; in the debug build of that test on Linux it moves between 30 and 52 MiB from 35 to 280 thousand rows, with the size of the input and not with its growth, and the test holds the highest peak of the larger runs to 1.25 times the highest of the smaller ones). One
  million rows need about 1.5 GiB of spill, so they stop at the default limit and pass with
  `CLYOTE_DEDUP_SPILL_MAX_BYTES=4294967296`, at 128 MiB. The new rows of one output in one run are still at most
  1,000,000, the most `limits.max_records` accepts.
- A `.sql` file is read from inside the pipeline directory: a link whose real path leaves it is refused with
  `CLY-TRANSFORM-SQL-UNREADABLE`. `clyote run pipeline`, `clyote validate` and `clyote run pipeline --sample` read the SQL files.
- After each output commits, `clyote run pipeline` publishes any declared Iceberg snapshot (`iceberg` feature) first and then
  any new-key domain events (`events` feature), while the input run commits only the source cursor (or releases idle
  when no new rows arrived, retrying any pending output snapshot or events).
