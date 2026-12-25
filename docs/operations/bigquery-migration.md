# BigQuery migration guide

The BigQuery destination is configured through Clyote-owned YAML. A source is
a Clyote `kind: manifest` document. This adapter implements
Clyote's table write behavior. Provider conformance is still
pending, so the compatibility matrix remains provisional and this guide is
not a production-support claim.

## Configure a project

The example reads the orders of an example shop, with the manifest `shop` at
`manifests/shop/manifest.yaml` ([one to copy](../examples/shop-transform/manifests/shop/manifest.yaml), whose
address `https://api.example.com/v1/` is an example). Start from `clyote create pipeline orders-bigquery --source shop
--destination bigquery` with `--destination-value` for `project_id`, `dataset_id` and `location`
(see [`clyote create pipeline`](../reference/cli.md#clyote-create-pipeline)), then set the write
mode and `output.table_prefix` in the generated `pipeline.yaml` to the intended BigQuery resources.
The Pipeline below holds the same values.

```yaml
# pipelines/orders-bigquery/pipeline.yaml
api_version: clyote/v1
kind: pipeline
id: orders-bigquery

extract:
  source:
    manifest: shop
  destination:
    manifest: bigquery
    config:
      project_id: replace-with-your-gcp-project
      dataset_id: clyote
      location: US
  streams:
    - name: orders
      sync_mode: full_refresh
  output:
    write_mode: overwrite
    table_prefix: clyote
```

The stream is written with the schema its manifest declares; add
`output.schema` only to write something else.

Configure the
separate GCS control bucket with `CLYOTE_CONTROL_BUCKET` for `run` and `serve`;
BigQuery table transactions do not include Clyote's cursor state in GCS.

BigQuery requests use Google Application Default Credentials. Validate the
project manifest locally before running it. The runtime must be able to create
and inspect the selected dataset tables, write attempt staging rows, submit
and poll query jobs, and use the configured GCS control bucket.

## Choose a mode

Set the source sync mode under `streams` and the destination write mode in
`output.write_mode` in the Pipeline document. Only these pairs are supported by the adapter:

| Source mode | Destination `write_mode` | Result |
|---|---|---|
| Full refresh | `overwrite` | Replace the table contents transactionally. |
| Full refresh | `append` | Add the selected run's rows. |
| Full refresh | `overwrite_deduped` | Replace rows after choosing one deterministic winner per key. |
| Incremental | `append` | Add rows and publish the cursor after query success. |
| Incremental | `append_deduped` | Rank the committed rows of the keys this run staged together with the staged rows, replace only those keys, and publish the cursor after query success; rows of other keys are not rewritten. |

Incremental overwrite modes and full-refresh append-deduped are rejected.
Deduplicated streams need simple top-level primary-key columns that are
required and non-nullable. The table is clustered by the partition timestamp and
the first three key columns, the four that BigQuery allows; a longer key still
decides which rows are the same.

## Schema and control columns

The Pipeline document’s `output.schema` defines the output record fields.
Nested objects and arrays map to native BigQuery `JSON`; strings, integers,
booleans, dates, times, datetimes, and timestamps map to their corresponding
BigQuery types. JSON numbers map to `NUMERIC`, their fraction rounded half away
from zero to 9 digits as `CAST(.. AS NUMERIC)` rounds it; a value beyond 29
integer digits does not fit and is written as null with a meta change (a key
column fails the run instead). Incompatible
type unions, external references, and cyclic schemas fail closed.

Every table also carries the control columns `_clyote_raw_id`,
`_clyote_generation_id`, `_clyote_extracted_at` and `_clyote_metadata_json`.

An append may add optional properties to `schema`. The core proves the change
additive from the schema documents the runs recorded, and the run then appends
the new columns to the existing table with one `tables.patch` before it loads
any rows. Only a property that is not `required`, that the table lacks, and
that sorts after every column the table has is added: BigQuery appends columns
and Clyote orders them by name. With the default `direct` layout the table has
`_clyote_record_json`, so a new `note` column sorts before it and is refused with
`TableSchemaMismatch`, with no patch. Type changes, removed or reordered
columns, new `required` properties and changed nested records stay refused. A
run that fails after the patch leaves the new columns in the table: a later run
under the new schema finds them and proceeds, and a later run under the old
schema is refused because the table has columns it lacks. A pointer written
before this rule has no recorded schema document, so its changes stay refused.
The runtime identity needs `bigquery.tables.update` on the target dataset for
the patch (see the deployment contract).

## Table ownership

Target table names derive from the control bucket, pipeline ID, and stream
key: `<table_prefix>_<32 hex characters>`. `output.table_prefix` is optional and
defaults to `clyote`. Deployments that share a dataset
and `table_prefix` but use separate control buckets therefore write different
tables, even when they reuse a pipeline ID. Clyote labels every table it
creates with `clyote-pipeline=<hex digest of the control bucket and
pipeline ID>`. The control bucket is the `CLYOTE_CONTROL_BUCKET` selected for
the run. Clyote refuses an existing table that lacks this deployment's label, reporting
`CLY-BIGQUERY-TABLE-NOT-OWNED` before staging rows or running any DML. Every
publication query also asserts the label before it changes data. Before a new
publication provisions tables or stages records, Clyote sends a BigQuery
`jobs.query` dry-run over the planned dataset's
`INFORMATION_SCHEMA.TABLE_OPTIONS`; this checks query-job creation and metadata
access without executing the query. A 403 returns
`CLY-BIGQUERY-TABLE-METADATA-PERMISSION-DENIED` before those provider effects.

The runtime identity needs `bigquery.jobs.create` on the job project and
`bigquery.tables.get`, `bigquery.tables.list`, `bigquery.routines.get`, and
`bigquery.routines.list` on the destination dataset. The predefined roles
`roles/bigquery.jobUser` (project) and `roles/bigquery.metadataViewer`
(dataset) provide those permissions. The Terraform deployment grants them when
`bigquery_dataset_id` is set; the optional `bigquery_project_id` selects a
destination project different from the deployment project. The runtime still
needs its separately provisioned table-write permissions.

If a stream's committed table differs in any way (project, dataset, or table
name) from its deployment-and-pipeline-scoped target, the run fails before
any provider effect with `CLY-BIGQUERY-TABLE-ADOPTION-REQUIRED`. This covers a table
written under an earlier naming scheme and a changed `project_id`,
`dataset_id`, or `table_prefix`. Clyote never renames, migrates, or silently
re-points such a stream: keeping its cursor would move it onto an empty table
and lose history. The only adoption step is `clyote reset state` for the
stream. It clears the cursor and the committed table reference together, and
the next run re-syncs into the deployment-and-pipeline-scoped table. The old
table is left untouched.

## Recovery and cleanup

The adapter writes an immutable GCS query intent before submitting the stable
BigQuery job. Once that intent exists, a retry reconciles its recorded job,
streams, and cursor candidates without remapping or restaging caller-supplied
rows. Clyote publishes table references and cursor state only after confirmed
query success. This is a recovery guarantee across two systems, not a claim of
cross-service atomicity.

If recovery finds no BigQuery job for a recorded intent, it first submits the
fixed placeholder query `SELECT 1 AS clyote_job_id_claim` under the same job
ID. Only after that claim succeeds does it record the attempt as failed.
BigQuery then rejects a delayed submission of the real query as a duplicate.
If the claim reports that a job already exists, recovery reconciles that job
instead: it publishes on success, records failure on terminal failure, and
keeps the pipeline active while the job is still running.

Attempt staging tables are assigned a seven-day expiration from the durable
run claim, in addition to best-effort deletion after terminal handling.

Rows reach a stream's staging table by streaming inserts (`insertAll`) by
default. `staging_method: load_job` stages them with one load job per stream
instead: the run writes the stream's rows as newline-delimited JSON to
`_clyote/staging/<pipeline_id>/<run>/<attempt>/bigquery/<staging table>.ndjson` in the
control bucket and loads that object (`WRITE_APPEND`, no bad records allowed),
so there is no streaming-insert cost or quota, and the job ID (derived from the
run, attempt and staging table) makes a retry find the job it already submitted
instead of loading twice. The runtime needs to read that object, which a
deployment's `_clyote/staging/` grant already allows. BigQuery allows 1,500 load jobs per
table per day; a run uses one per stream. The objects are not referenced after
the load: a lifecycle rule may delete `_clyote/staging/*/*/*/bigquery/` objects after a
few days (not other `_clyote/staging/` objects, which committed GCS views reference).
Permanent target tables do not receive an adapter-imposed expiration.

## Acceptance status

Offline tests cover configuration, schema/value mapping, generated query plans,
the five mode pairs, multi-stream publication, retries, cancellation, and
failure boundaries through injected ports. A disposable BigQuery run is still
required to verify real table schemas, transactions, duplicate-key outcomes,
native values, and streaming-buffer behavior. Do not promote BigQuery cells in
the compatibility matrix until that evidence is recorded.
