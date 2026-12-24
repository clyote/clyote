# Local directory destination

Writes the same objects and commit pointer as `gcs` to a directory on the machine that runs Clyote. The quickstart uses it.

## At a glance

| Fact | local |
|---|---|
| Evidence | Tested. |
| Stability | Stable |
| Cargo feature | `localfs` (default build) |
| Full refresh write modes | `append`, `overwrite`, `overwrite_deduped` |
| Incremental write modes | `append`, `append_deduped` |
| Deduplication | Yes. Same as `gcs`: by the primary key of the stream, in the Clyote process. |
| Formats | `parquet`, `avro`, `csv`, `orc`, `jsonl` |
| How a commit becomes visible | Pointer. Same protocol as `gcs` on a directory: one conditional write of the commit pointer makes the objects and the cursor visible together. |
| Schema drift | typed columns: yes; additive: `apply`, `refuse`; removal: `keep`, `refuse`; widening: `refuse`, `apply`. See [schema drift](../schema-drift.md). |
| `clyote repair` | Yes, through the commit pointer. `--dedup` values: `replace`, `skip_existing`, `when_changed`. Proven end to end in the `repair-emulators` job of the Gate, against a directory. See [repair](../repair.md#evidence-per-destination). |
| Quality-check results stored | Yes. Results are stored with the commit. |
| Operations | `status`: yes. `reset state`: yes. `ops clean`: yes. `repartition` (`clyote ops repartition`): no. |
| Required settings | `path`, `format`. A Pipeline that leaves `path` out writes to `~/.clyote/data/<pipeline id>` ([Clyote on your machine](../../operations/clyote-config-outside-image.md#clyote-on-your-machine)). |
| Against a live service | Runs on the local file system only. No cloud account is involved. |

## Size of a deduplicated table

A run with `append_deduped` reads the rows the table already holds, and they count in `limits.max_records`. A table with more rows than that limit (100,000 by default, at most 1,000,000) takes no further run: it ends with `CLY-RUN-BUDGET` and changes nothing. Raise the limit before the table reaches it, or write a larger table to PostgreSQL, MySQL, SQL Server or BigQuery.

## Empty overwrite

`reject_empty_overwrite` is a boolean setting of the destination. The default is `true`. With the write mode `overwrite` or `overwrite_deduped`, a run in which a full-refresh stream returns no rows is refused: the run fails with `empty_overwrite_rejected`, nothing of it is published, and the data of the previous run stays. The append modes are unchanged. Set it to `false` for full-refresh streams that are sometimes empty, knowing that an empty stream then replaces the previous data with nothing.

## See also

- [Run locally](../../operations/run-locally.md)
- [Delivery guarantees](../delivery-guarantees.md)
- [Output contract](../output-contract.md)
