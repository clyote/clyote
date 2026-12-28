# Google Cloud Storage destination

Writes committed objects to a Cloud Storage bucket and records the commit in a pointer object in the same bucket. This page is the fact table; the settings are in the [destination manifest](../../../destinations/gcs/manifest.yaml) and in `clyote show destination gcs --json`.

## At a glance

| Fact | gcs |
|---|---|
| Evidence | Tested. A live proof ran through an operator-run smoke script; the repository tests use an emulator. |
| Stability | Stable |
| Cargo feature | `gcs` (default build) |
| Full refresh write modes | `append`, `overwrite`, `overwrite_deduped` |
| Incremental write modes | `append`, `append_deduped` |
| Deduplication | Yes. By the primary key of the stream, one record per key in the committed view. The Clyote process reduces the rows; a record without a key value fails the run with `CLY-DEDUP-PRIMARY-KEY-MISSING`. |
| Formats | `parquet`, `avro`, `csv`, `orc`, `jsonl` |
| How a commit becomes visible | Pointer. One conditional write of the commit pointer makes the verified objects and the cursor visible together. |
| Schema drift | typed columns: yes; additive: `apply`, `refuse`; removal: `keep`, `refuse`; widening: `refuse`, `apply`. See [schema drift](../schema-drift.md). |
| `clyote repair pipeline` | Yes, through the commit pointer. `--dedup` values: `replace`, `skip_existing`, `when_changed`. Proven end to end in the `repair-emulators` job of the Gate, against the floci-gcp emulator (the `staging` layout in full, the `flat_parts` layout for the cases the evidence table lists). See [repair](../repair.md#evidence-per-destination). |
| Quality-check results stored | Yes. Results are stored with the commit. |
| Operations | `status`: yes. `reset state`: yes. `ops clean`: yes. `repartition` (`clyote ops repartition pipeline`): yes, Avro or Parquet, one stream in the same namespace. |
| Required settings | `bucket`, `format` |
| Against a live service | A live proof ran through an operator-run smoke script. No scheduled live test runs in this repository. |

## Tables as plain files

After each commit the committed rows are also written to `[<prefix>/]data/raw/<source>/<table>/`, one folder per table, which any tool can read. `<source>` is the name of the source, or `source.alias`. The tables of a `transform` stage go to `data/transformed/<source>/<table>/`, of an `enrich` stage to `data/enriched/<source>/<table>/`. A file is named `<UTC start of the run>-<run id, eight characters>-<number>.<ext>`. The identity that runs the Pipeline reads what it staged; reads, writes, lists and deletes under `data/`; lists under `raw/`; and reads and creates under `_clyote/owners/`. The store keeps its own copy of the rows under `_clyote/` for now.

## Size of a deduplicated table

`limits.max_records` and `limits.max_total_bytes` bound what one run with `append_deduped` brings, not the table. A table that does not fit them together with the run's rows is merged one committed file at a time: files that hold a changed key are written again, and the others stay. Each such run reads the whole table, so its time grows with the table. A run that merges refuses such a table with `CLY-RUN-BUDGET` when it holds a key more than once, as after a load with `append`; a run between two compactions (`compact_every_runs` above 1) only adds its rows. A table with `date_partitioning` is still bound by those limits. See [Large deduplicated tables](../delivery-guarantees.md#large-deduplicated-tables).

## Empty overwrite

`reject_empty_overwrite` is a boolean setting of the destination. The default is `true`. With the write mode `overwrite` or `overwrite_deduped`, a run in which a full-refresh stream returns no rows, and whose current view has rows, is refused: the run fails with `empty_overwrite_rejected`, nothing of it is published, and the data of the previous run stays. The append modes are unchanged. Set it to `false` for full-refresh streams that are sometimes empty, knowing that an empty stream then replaces the previous data with nothing. A stream that has no data yet is never refused.

## Access and credentials

A run uses Google Application Default Credentials: the service account attached to the Cloud Run job, the GKE workload or the VM, or the file that `GOOGLE_APPLICATION_CREDENTIALS` names. Nothing in a pipeline document carries a Cloud Storage credential.

The identity needs four object permissions on the destination bucket: `storage.objects.create`, `storage.objects.delete`, `storage.objects.get` and `storage.objects.list`. The role `roles/storage.objectAdmin` holds them. `delete` is needed because every commit replaces the commit pointer object, and Cloud Storage requires it, besides `create`, to replace an object: an identity that may only create objects completes the first run and is refused at the second commit. `clyote check pipeline <file>` asks the service for these four permissions on the bucket and fails with `CLY-DESTINATION-CHECK-FAILED` when any is missing; like every diagnostic of a store, it prints no provider text. The question is asked of the bucket. Whether a grant limited to managed folders or conditioned on object names, as in the [deployment contract](../../operations/deployment-contract.md), is reported as held has not been tried against a real bucket.

No request sets an object ACL, so a bucket with uniform bucket-level access is not refused for that reason; this has not been tried against a real bucket. The control records and the staged objects lie in the destination bucket under `[<prefix>/]_clyote/`. The Cloud Storage client library repeats a read, and a write that carries a generation precondition, that Cloud Storage answers with 408, 429 or a 5xx status, with an exponential backoff; each call is cut off at the timeout of its step, so a repeat never runs past the run's deadline. A raw-file landing failure also names the class of the answer (`storage_class`, see [observability](../../operations/observability.md)).

`CLYOTE_GCS_LOOPBACK_ENDPOINT` points a run and `clyote check pipeline` at an `http://` loopback endpoint with anonymous credentials. It is for tests ([deployment contract](../../operations/deployment-contract.md)); there is no setting for another endpoint.

A `control` block can keep the control records in another place: see [Control records in another place](README.md#control-records-in-another-place).

## Proof

The `gcs-emulator` job of the Gate runs the Cloud Storage client, the commit path with racing writers and a lease, a schema change and the [write-mode suite](../delivery-guarantees.md#cross-destination-conformance-suite) against the floci-gcp emulator, through the shipped `clyote` binary. The suite runs the five sync-mode pairs, `first_run` to `empty_run`, for each of `parquet`, `avro`, `csv`, `orc` and `jsonl`, and a run killed after its first staged upload resumes once its lease has expired. The `repair-emulators` job runs the repair cells. The emulator is a third-party server: these jobs show that the protocol works against an implementation Clyote did not write, and nothing about Google's service. No test runs `clyote check pipeline` against the emulator. The permissions, retries and quotas of Cloud Storage itself are exercised by no test in this repository.

## See also

- [Delivery guarantees](../delivery-guarantees.md)
- [Output contract](../output-contract.md)
- [Iceberg](iceberg.md) (`table: iceberg` on this destination)
- [Repair](../repair.md)
- [Read the published tables with BigQuery](../../operations/bigquery-external-table.md) (under `data/raw/<source>/<table>/`)

## A path of your own for the tables

With `path` in the destination, the tables go to `<bucket>/<path>/<table>/`, exactly as written: no `data/` is added. Landed files go to `<path>/_files/<table>/`. Control records and staged objects stay where they are. `path` wins over `source.alias`, and is refused together with `prefix` or `raw_path`. A table already published keeps its folder.

The tables of the stages go to `<path>/transformed/<table>/` and `<path>/enriched/<table>/`. The identity that runs the Pipeline needs on `<path>/` the access it needs under `data/`: read, write, list and delete.

```yaml
destination:
  manifest: gcs
  config:
    bucket: my-bucket
    path: warehouse/shop
    format: parquet
```
