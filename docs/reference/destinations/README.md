# Destination types

One page per destination type. Each page opens with the same fact table. The legend is the one of the [README](../../../README.md#what-is-supported): **Evidence** says what the tests ran against, and **Stability** says whether the destination may change. They are two facts. A destination with no run against a real service or an emulator in this repository's tests is **Experimental**, and `clyote validate` prints a notice, not a failure, for a Pipeline that uses one. `clyote validate` refuses any pair of sync mode and write mode that a destination does not list, with `CLY-SYNC-DESTINATION-INCOMPATIBLE`; a write mode that a type does not declare at all is refused by that type's own check with the code the [write mode matrix](../delivery-guarantees.md#the-matrix) lists. What each write mode promises on any destination, and where a type does less, is stated once in [Write modes: one contract](../delivery-guarantees.md#write-modes-one-contract). A test compares the mode columns below with the manifest and the declared pairs of each type. Table and file destinations write the typed fields of each stream, the whole record as JSON and the control columns of the [output contract](../output-contract.md); Sheets, Pub/Sub and `devnull` store them differently.

| Type | Kind | Full refresh modes | Incremental modes | Deduplication | Formats | Evidence | Stability | Feature |
|---|---|---|---|---|---|---|---|---|
| [`gcs`](gcs.md) | Object store | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes | `parquet`, `avro`, `csv`, `orc`, `jsonl` | Tested | Stable | `gcs` (default build) |
| [`local`](local.md) | Directory | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes | `parquet`, `avro`, `csv`, `orc`, `jsonl` | Tested | Stable | `localfs` (default build) |
| [`s3`](s3.md) | Object store | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes | `avro`, `parquet`, `jsonl` | Emulator-tested | Stable | `s3` (default build) |
| [`azure_blob`](azure_blob.md) | Object store | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes | `avro`, `parquet`, `jsonl` | Emulator-tested | Stable | `azure` (default build) |
| [`bigquery`](bigquery.md) | Warehouse | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the warehouse | none | Tested | Stable | `bigquery` (default build) |
| [`duckdb`](duckdb.md) | Database file | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the database | none | Tested | Stable | `duckdb` |
| [`iceberg`](iceberg.md) | Table format (option of `gcs`, `s3` or `azure_blob`) | as the destination | as the destination | As the destination | `parquet` | Live runs recorded | Experimental | `iceberg-rest`, `biglake` or `iceberg`, with a `gcs`, `s3` or `azure_blob` destination that sets `table: iceberg` |
| [`devnull`](devnull.md) | Discard | `append`, `overwrite`, `overwrite_deduped` | none | Accepted, nothing stored | none | Tested | Stable | Always compiled |
| [`postgres`](postgres.md) | Database | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the database | none | Tested against PostgreSQL 17 | Stable | `postgres-destination` (default build) |
| [`mysql`](mysql.md) | Database | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the database | none | Tested against MySQL 8.4 | Stable | `mysql` (default build) |
| [`mssql`](mssql.md) | Database | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the database | none | Tested against SQL Server 2022 | Stable | `mssql` (default build) |
| [`databricks`](databricks.md) | Warehouse | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the warehouse | none | Stand-ins only; never run against a workspace | Experimental | `databricks` |
| [`clickhouse`](clickhouse.md) | Database | `append`, `overwrite`, `overwrite_deduped` | `append` | `overwrite_deduped` only | none | Write modes against a ClickHouse 25.8 server; the rest against stand-ins | Experimental | `clickhouse` |
| [`snowflake`](snowflake.md) | Warehouse | `append`, `overwrite` | `append` | No | none | Stand-ins only; never run against an account | Experimental | `snowflake` |
| [`redshift`](redshift.md) | Warehouse | `append`, `overwrite` | `append` | No | none | Stand-ins only; never run against a cluster | Experimental | `redshift` |
| [`sheets`](sheets.md) | Spreadsheet | `append`, `overwrite` | `append` (needs a `control` location) | No | none | Stand-ins only; not run against the live service | Experimental | `sheets` |
| [`pubsub`](pubsub.md) | Message topic | `append` | `append` (needs a `control` location) | No | none | Stand-ins only; not run against the live service | Experimental | `pubsub` |
| [`kafka`](kafka.md) | Message topic | `append` | `append` (needs a `control` location) | No | none | Full refresh against a Redpanda broker; the rest against stand-ins | Experimental | `kafka` |

## Control records in another place

A run keeps control records: the commit pointer with the cursors, the run lease, run records and the rest of the history. By default they are where they have always been. `gcs`, `s3` and `azure_blob` keep them in the destination bucket, under `[<prefix>/]_clyote/control/`. `bigquery` and `databricks` keep them in the bucket `CLYOTE_CONTROL_BUCKET` names.

A `control` block in the destination names another place for them: a bucket of `gcs`, `s3` or `azure_blob`, or `postgres`. It takes `type` and `prefix` (optional); `bucket` for `gcs` and `s3`; `container` for `azure_blob`; `region` and `endpoint` for `s3`; `account`, `endpoint`, `auth` and `client_id` for `azure_blob`. The settings of `postgres` are those of the control location in PostgreSQL on the Pub/Sub page. `control_secret` goes under `secrets` when the store needs a credential. A directory on this machine is refused.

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

- **What stays with the data.** Staged and published objects. The batch files of an `enrich` stage also stay in the destination bucket, under `[<prefix>/]_clyote/control/enrich/<stage>/batch/`, because the model provider reads them there.
- **Which types take the block.** The five above, and `pubsub`, `sheets` and `kafka`, which need it for an incremental stream. `postgres`, `mysql`, `mssql`, `duckdb`, `snowflake` and `redshift` refuse it (`CLY-CONTROL-DESTINATION-UNSUPPORTED`): their rows and the commit pointer change in one transaction. `local`, `clickhouse` and `devnull` do not know the setting.
- **The variable.** For `bigquery` and `databricks`, a `control` block and a `CLYOTE_CONTROL_BUCKET` that name two places are refused (`CLY-CONTROL-CONFLICT`). `staging_method: load_job` reads from the control bucket, so it needs a `gcs` bucket with no prefix.

### Do not move the records of a Pipeline that has run

No command moves control records.

- A `gcs`, `s3` or `azure_blob` Pipeline that has records beside its data and gets a `control` block is refused before the source is read (`CLY-CONTROL-MOVED`). Remove the block to go on. A new pipeline `id` starts from the beginning in the new place.
- **Not detected:** removing the block, or changing it from one place to another. The next run starts from the beginning. In that state `clyote ops clean` sees no record of the data committed before and can delete objects the old records still name. Do not remove or change a `control` block once a Pipeline has run with it.
- For `bigquery` and `databricks` nothing detects a change of place.
