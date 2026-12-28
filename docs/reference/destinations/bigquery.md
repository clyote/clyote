# BigQuery destination

Loads staged files into BigQuery tables with load jobs and one transaction script per run.

## At a glance

| Fact | bigquery |
|---|---|
| Evidence | Tested. A live proof ran through an operator-run smoke script. |
| Stability | Stable |
| Cargo feature | `bigquery` (in the `clyote` executable by default) |
| Full refresh write modes | `append`, `overwrite`, `overwrite_deduped` |
| Incremental write modes | `append`, `append_deduped` |
| Deduplication | Yes. By the primary key, in BigQuery, in one transaction script. An incremental run replaces only the rows of the keys it read, so the table holds one row per key only if it already did. |
| Formats | none |
| How a commit becomes visible | Transaction. One transaction script applies the table changes. Clyote saves the job intent first and publishes its own control state in a separate step after the job succeeds. |
| Schema drift | typed columns: yes; additive: `apply`, `refuse`; removal: `refuse`; widening: `refuse`. See [schema drift](../schema-drift.md). |
| `clyote repair pipeline` | No. `clyote repair pipeline` is refused with `CLY-REPAIR-DESTINATION-UNSUPPORTED`. |
| Quality-check results stored | No. Checks run, and a result is not stored. |
| Operations | `status`: yes. `reset state`: yes, through the control store. `ops clean`: no. `repartition`: no. |
| Required settings | `project`, `dataset`, `location` |
| Against a live service | A live proof ran through an operator-run smoke script. No scheduled live test runs in this repository. |

## Tables

Each stream has a table of its own with its own columns: the ones its manifest declares, or the `schema` of its item of `streams`. A Pipeline with `output.schema` writes every stream with it (except a stream with a `schema` of its own), as before. A table that exists keeps its columns.

An overwrite with a stream that has no rows is refused with `empty_overwrite_rejected` while its table has rows, also rows that are still only in the streaming buffer.

## Where the control records are

Only rows go to BigQuery. The control records (cursors, commit pointer, run records) are kept in a bucket (`gcs`, `s3` or `azure_blob`) or in PostgreSQL. Name the place in a `control` block of the destination, or name a Cloud Storage bucket in `CLYOTE_CONTROL_BUCKET`. Without either, a run is refused with `CLY-CONTROL-PLACE-REQUIRED`.

```yaml
destination:
  manifest: bigquery
  config:
    project: my-project
    dataset: analytics
    location: US
    control:
      type: gcs
      bucket: acme-control
```

For `postgres`, write `type: postgres` with the settings of a [control location in PostgreSQL](pubsub.md#a-control-location-in-postgresql). See [Control records in another place](README.md#control-records-in-another-place). BigQuery keeps no record of the place beside the data and names its tables after it, so changed control settings fill a new table and nothing is refused: the run says `a new table starts for stream ...`, and the rows loaded before stay in the former table. A lost control store is not detected either: the run loads again into the same tables, so [restore the store first](README.md#if-the-control-store-is-lost).

## See also

- [BigQuery setup](../../operations/bigquery-setup.md)
- [Delivery guarantees](../delivery-guarantees.md)
