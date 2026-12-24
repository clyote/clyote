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

A `control` block in the destination names another place for them: a bucket of `gcs`, `s3` or `azure_blob`, or `postgres`. It takes `type` and `prefix` (optional); `bucket` for `gcs` and `s3`; `container` for `azure_blob`; `region` and `endpoint` for `s3`; `account`, `endpoint`, `auth` and `client_id` for `azure_blob`. The settings of `postgres` are those of the control location in PostgreSQL on the Pub/Sub page. `control_secret` goes under `secrets` when the store needs a credential. A directory on this machine is refused.

> **0.3.3 and earlier do not look there.** A release before 0.4.0 refuses a `control` block of these object and warehouse destinations in a Pipeline file, but it does not read `settings.yaml`: with the block only there, it finds no records and starts from the beginning. Read [Going back to 0.3.3](../../operations/upgrading.md#going-back-to-033) before an older release runs on the same bucket.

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

No command moves control records. A run that would start from nothing because they are elsewhere or [gone](#if-the-control-store-is-lost), or that would go on from records of other data, is refused before the source is read (`CLY-CONTROL-MOVED`).

- **Adding a block** to a `gcs`, `s3` or `azure_blob` Pipeline that has records beside its data: remove the block to go on.
- **Removing or changing a block.** Before the first commit pointer of a Pipeline goes to another place, the run writes `[<prefix>/]_clyote/location/<pipeline id>/place.json` beside the data. It names the place: type, bucket or container, storage account and prefix, or server, port, database and schema. It holds no credential and no user name. When no commit pointer is found where the document points and the record names another place, runs, `ops clean` and the other commands that look for the Pipeline are refused, and they name that place. Write the block as it was to go on. A record that cannot be read or understood refuses too.
- **Starting over on purpose.** `clyote reset state <pipeline>.<stream> --start-over` changes the record to the place the document names now, for the Pipeline and its stages, and the next run starts from the beginning. It resets more than the stream it names, so it is its own consent: without `--start-over` the command is refused (`CLY-STATE-RESET-START-OVER-REQUIRED`), and with it where the records have not moved too (`CLY-STATE-RESET-START-OVER-NOT-NEEDED`). **`clyote ops clean` then removes the data that only the records left behind name**, once a run has committed. A stage with a destination of its own in another bucket is not reached: delete the record the refusal names.
- **Going back to a place a Pipeline has left.** Such a start over also notes the old place in the record, as left. A document that names a left place again is refused with `CLY-CONTROL-MOVED`, though its old records are still there: a run would go on from stale state, and `ops clean` would delete files that only the newer records name. `reset state` is refused there too while the place holds a commit pointer. To go on, write the block of the place the refusal names. To come back, name a place the Pipeline has not been (another `prefix` in the block), or delete the Pipeline's records in the old place by hand; then run `reset state <pipeline>.<stream> --start-over`. A left place with no commit pointer starts from the beginning after such a `reset state` and leaves the list. A record lists at most 32 left places; a move that would add one more is refused.
- **Records that are not of this data.** A commit pointer in a control place is taken only when `place.json` is beside the data: every run writes that record before its first pointer. Found without it, the pointer is of other data, and runs, `reset state` (also with `--start-over`), `ops clean` and the readers of the Pipeline are refused. The usual causes are two copies of a project, such as dev and prod, that use the same pipeline id and `control`, or a `bucket` or `prefix` that changed. **Give each copy its own `prefix` in the block, or its own pipeline id.** For a changed `bucket` or `prefix`, write the former one. A `view` needs the `origin.bucket` and `origin.prefix` of its origin exactly.
- **Keep expiry rules off `_clyote/`.** The record is seldom written, so a lifecycle rule that deletes old objects would remove it, and every run would then be refused. Put it back from a former version of the object, or write it again with the place the block names, such as `{"version":1,"control":{"type":"gcs","bucket":"acme-control"}}`. Do that only when the records there are of this data.
- **What is not noticed.** A database server that has a new name, or records copied to it with the database's own tools, is taken as it is: the record compares names, so a left server reached under another name is not refused. The same rule takes a Pipeline that has a record and whose block is changed to a place where another copy keeps a pointer of the same id: it goes on from that pointer. Two copies whose very first runs overlap both write their record and share the records from then on. A run that had already started when `reset state` moved the Pipeline goes on to its end. The refusals are a guard against a mistake, not a way to share a place.
- **Permissions.** The identity of a run needs to read `[<prefix>/]_clyote/location/<pipeline id>/` on every run, with or without a `control` block (usually the answer is that there is no such object), and to create and overwrite there when a `control` block is used. An identity limited to some folders of the bucket needs that folder added, for the Pipeline, each stage and each stage output: without it the run is refused.
- **`bigquery` and `databricks`** keep no such record. Databricks compares the control row of the warehouse with the control records before it touches a target table, and refuses (`CLY-CONTROL-MOVED`) a row of a committed run over an empty store, and a store that has appended to a table that has no committed run in the warehouse. BigQuery names its tables after the control settings, so changed settings fill a new table and nothing is refused: the run says `a new table starts for stream ...`.
- **`pubsub`, `sheets` and `kafka`** keep no such record either, and nothing ties their records to what was written. Two copies of a project with one `control` and one pipeline id share one cursor: with one target, each copy misses what the other sent, and with two targets the run fails after it has published. **Give each copy its own `prefix`, `target_schema` or pipeline id.**

### If the control store is lost

Back up the control store: it holds the cursors, and the data beside it does not replace them. For an object destination, `place.json` also says that a commit pointer was written in the recorded place. When the place is there and the pointer is not (a database restored empty, a bucket made again, records deleted by hand), runs, `status`, `query`, `serve`, `ops clean` and the other readers of the Pipeline are refused with `CLY-CONTROL-MOVED`, and nothing is read from the source or deleted. A store that does not answer, or denies access, is an ordinary error and not a loss. Then either:

- **Restore the store**, and run again.
- **Start over**, with `clyote reset state <pipeline>.<stream> --start-over`. Every stream and stage that lost its records reads from the beginning. The files of the lost runs stay until `clyote ops clean`, which removes them once a new run has committed, so a reader of the files may see rows twice until then. Do not restore the former store over the new records.

The mark is set just after the first pointer is written. If a run stops between the two, the next run sets it. `bigquery` keeps no record: a run after a loss starts again and loads into the same tables, so restore the store first. `databricks` refuses, because the control row in the warehouse names a committed run. `pubsub`, `sheets` and `kafka` keep no record: they start again and send or write everything again.
