# Destination types

One page per destination type. Each page opens with the same fact table. The legend is the one of the [README](../../../README.md#what-is-supported): **Evidence** says what the tests ran against, and **Stability** says whether the destination may change. They are two facts. A destination with no run against a real service or an emulator in this repository's tests is **Experimental**, and `clyote validate` prints a notice, not a failure, for a Pipeline that uses one. `clyote validate` refuses any pair of sync mode and write mode that a destination does not list, with `CLY-SYNC-DESTINATION-INCOMPATIBLE`; a write mode that a type does not declare at all is refused by that type's own check with the code the [write mode matrix](../delivery-guarantees.md#the-matrix) lists. What each write mode promises on any destination, and where a type does less, is stated once in [Write modes: one contract](../delivery-guarantees.md#write-modes-one-contract). A test compares the mode columns below with the manifest and the declared pairs of each type. Table and file destinations write the typed fields of each stream, the whole record as JSON and the control columns of the [output contract](../output-contract.md); Sheets, Pub/Sub and `devnull` store them differently.

The release archives and images hold every feature of the last column. A default build from source (`cargo install clyote`) holds all of them but `duckdb` ([build features](../../operations/build-features.md)).

| Type | Kind | Full refresh modes | Incremental modes | Deduplication | Formats | Evidence | Stability | Feature |
|---|---|---|---|---|---|---|---|---|
| [`gcs`](gcs.md) | Object store | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes | `parquet`, `avro`, `csv`, `orc`, `jsonl` | Tested | Stable | `gcs` |
| [`local`](local.md) | Directory | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes | `parquet`, `avro`, `csv`, `orc`, `jsonl` | Tested | Stable | `localfs` |
| [`s3`](s3.md) | Object store | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes | `avro`, `parquet`, `jsonl` | Emulator-tested | Stable | `s3` |
| [`azure_blob`](azure_blob.md) | Object store | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes | `avro`, `parquet`, `jsonl` | Emulator-tested | Stable | `azure` |
| [`bigquery`](bigquery.md) | Warehouse | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the warehouse | none | Tested | Stable | `bigquery` |
| [`duckdb`](duckdb.md) | Database file | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the database | none | Tested | Stable | `duckdb` |
| [`iceberg`](iceberg.md) | Table format (option of `gcs`, `s3` or `azure_blob`) | as the destination | as the destination | As the destination | `parquet` | Live runs recorded | Experimental | `iceberg-rest`, `biglake` or `iceberg`, with a `gcs`, `s3` or `azure_blob` destination that sets `table: iceberg` |
| [`devnull`](devnull.md) | Discard | `append`, `overwrite`, `overwrite_deduped` | none | Accepted, nothing stored | none | Tested | Stable | Always compiled |
| [`postgres`](postgres.md) | Database | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the database | none | Tested against PostgreSQL 17 | Stable | `postgres-destination` |
| [`mysql`](mysql.md) | Database | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the database | none | Tested against MySQL 8.4 | Stable | `mysql` |
| [`mssql`](mssql.md) | Database | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the database | none | Tested against SQL Server 2022 | Stable | `mssql` |
| [`databricks`](databricks.md) | Warehouse | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the warehouse | none | Stand-ins only; never run against a workspace | Experimental | `databricks` |
| [`clickhouse`](clickhouse.md) | Database | `append`, `overwrite`, `overwrite_deduped` | `append` | `overwrite_deduped` only | none | Write modes against a ClickHouse 25.8 server; the rest against stand-ins | Experimental | `clickhouse` |
| [`snowflake`](snowflake.md) | Warehouse | `append`, `overwrite` | `append` | No | none | Stand-ins only; never run against an account | Experimental | `snowflake` |
| [`redshift`](redshift.md) | Warehouse | `append`, `overwrite` | `append` | No | none | Stand-ins only; never run against a cluster | Experimental | `redshift` |
| [`sheets`](sheets.md) | Spreadsheet | `append`, `overwrite` | `append` (needs a `control` location) | No | none | Stand-ins only; not run against the live service | Experimental | `sheets` |
| [`pubsub`](pubsub.md) | Message topic | `append` | `append` (needs a `control` location) | No | none | Stand-ins only; not run against the live service | Experimental | `pubsub` |
| [`kafka`](kafka.md) | Message topic | `append` | `append` (needs a `control` location) | No | none | Full refresh against a Redpanda broker; the rest against stand-ins | Experimental | `kafka` |

## Control records in another place

A run keeps control records: the commit pointer with the cursors, the run lease, run records and the rest of the history. By default they are where they have always been. `gcs`, `s3` and `azure_blob` keep them in the destination bucket, under `[<prefix>/]_clyote/control/`. `bigquery` and `databricks` keep them in the bucket `CLYOTE_CONTROL_BUCKET` names.

A `control` block in the destination names another place for them: a bucket of `gcs`, `s3` or `azure_blob`, or `postgres`. It takes `type` and `prefix` (optional); `bucket` for `gcs` and `s3`; `container` for `azure_blob`; `region` and `endpoint` for `s3`; `account`, `endpoint`, `auth` and `client_id` for `azure_blob`. The settings of `postgres` are those of the [control location in PostgreSQL](pubsub.md#a-control-location-in-postgresql) on the Pub/Sub page; without `target_schema` the records are in the schema `clyote`. `control_secret` goes under `secrets` when the store needs a credential. A directory on this machine is refused.

```yaml
destination:
  manifest: gcs
  config:
    bucket: acme-data
    format: parquet
    control:
      type: gcs
      bucket: acme-control
```

**Experimental.** It has been tried with `gcs` against a stand-in server, and with `s3` and `azure_blob` against emulators. `bigquery` and `databricks` have not been run with a `control` block, and these five types have not been run with `type: postgres`.

- **What stays with the data.** Staged and published objects. The batch files of an `enrich` stage also stay in the destination bucket, under `[<prefix>/]_clyote/control/enrich/<stage>/batch/`, because the model provider reads them there. So do the other records that are `enrich`'s own, under the names they have without a `control` block: the cache of model answers, the spend and stats records, the taxonomy files and the state of batch jobs.
- **Which types take the block.** The five above, and `pubsub`, `sheets` and `kafka`, which need it for an incremental stream. `postgres`, `mysql`, `mssql`, `duckdb`, `snowflake` and `redshift` refuse it (`CLY-CONTROL-DESTINATION-UNSUPPORTED`): their rows and the commit pointer change in one transaction. `local`, `clickhouse` and `devnull` do not know the setting.
- **The variable.** For `bigquery` and `databricks`, a `control` block and a `CLYOTE_CONTROL_BUCKET` that name two places are refused (`CLY-CONTROL-CONFLICT`). `staging_method: load_job` reads from the control bucket, so it needs a `gcs` bucket with no prefix.

### Do not move the records of a Pipeline that has run

No command moves control records. A run that would start from nothing because they are elsewhere is refused before the source is read (`CLY-CONTROL-MOVED`).

- **Adding a block** to a `gcs`, `s3` or `azure_blob` Pipeline that has records beside its data: remove the block to go on.
- **Removing or changing a block.** Before the first commit pointer of a Pipeline goes to another place, the run writes `[<prefix>/]_clyote/location/<pipeline id>/place.json` beside the data. It names the place: type, bucket or container, storage account and prefix, or server, port, database and schema. It holds no credential and no user name. When no commit pointer is found where the document points and the record names another place, runs, `ops clean` and the other commands that look for the Pipeline are refused, and they name that place. Write the block as it was to go on. A record that cannot be read or understood refuses too.
- **Starting over on purpose.** `clyote reset state <pipeline> --start-over` changes the record to the place the document names now, for the Pipeline and its stages, and the next run starts from the beginning. It takes the Pipeline alone and is its own consent: a reset of one stream is refused where the records have moved (`CLY-STATE-RESET-START-OVER-REQUIRED`), and a start over where they have not (`CLY-STATE-RESET-START-OVER-NOT-NEEDED`). **`clyote ops clean` then removes the data that only the records left behind name**, once a run has committed. A stage with a destination of its own is reached too, in its bucket. With `layout: flat_parts`, move the published folders away before the next run: a folder that still holds parts is not published into.
- **Going back to a place a Pipeline has left.** Such a start over also notes the old place in the record, as left. A document that names a left place again is refused with `CLY-CONTROL-MOVED`, though its old records are still there: a run would go on from stale state, and `ops clean` would delete files that only the newer records name. `reset state` is refused there too while the place holds a commit pointer. To go on, write the block of the place the refusal names. To come back, name a place the Pipeline has not been (another `prefix` in the block), or delete the Pipeline's records in the old place by hand; then run `reset state <pipeline> --start-over`. A left place with no commit pointer starts from the beginning after such a `reset state` and leaves the list. A record lists at most 32 left places; a move that would add one more is refused.
- **What is not noticed.** A database server that has a new name, or records copied to it with the database's own tools, is taken as it is: the record compares names, so a left server reached under another name is not refused. After you give a database server a new name, or copy the records to another one, stop the old server, or take the right to write from its user, before the first run on the new one: a job left pointing at the old one is accepted, loads rows again, and its `ops clean` can delete newer files. A run that had already started when `reset state` moved the Pipeline goes on to its end.
- **Permissions.** The identity of a run needs to read `[<prefix>/]_clyote/location/<pipeline id>/` on every run, with or without a `control` block (usually the answer is that there is no such object), and to write there when a `control` block is used. An identity limited to some folders of the bucket needs that folder added, for the Pipeline, each stage and each stage output: without it the run is refused.
- BigQuery and Databricks keep no such record, so a removed or changed block is not detected there.
