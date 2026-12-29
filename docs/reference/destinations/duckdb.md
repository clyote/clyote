# DuckDB destination

Writes tables into one DuckDB database file. The release archives and images have DuckDB inside `clyote`; a build of your own needs the pinned DuckDB library, see [build features](../../operations/build-features.md#duckdb-in-the-release). DuckDB neither downloads nor loads an extension here: what needs one that the library does not hold fails.

## At a glance

| Fact | duckdb |
|---|---|
| Evidence | Tested. |
| Stability | Stable |
| Cargo feature | `duckdb` (in the release archives and images; not in a default build from source) |
| Full refresh write modes | `append`, `overwrite`, `overwrite_deduped` |
| Incremental write modes | `append`, `append_deduped` |
| Deduplication | Yes. By the primary key, in the DuckDB transaction; a unique index lets a deduplicating run touch only its own keys. |
| Formats | none |
| How a commit becomes visible | Transaction. One DuckDB transaction writes the rows, the state and the run record; the run record is added to the commit pointer in a separate step afterwards. |
| Schema drift | typed columns: yes; additive: `apply`, `refuse`; removal: `keep`, `refuse`; widening: `refuse`, `apply`. See [schema drift](../schema-drift.md). |
| `clyote repair pipeline` | Yes, through one transaction per window. `--dedup` values: `replace`, `skip_existing`, `when_changed`. Proven end to end in the `gate-test` job, against a DuckDB file. See [repair](../repair.md#evidence-per-destination). |
| Quality-check results stored | No. Checks run, and a result is not stored. |
| Operations | `status`: yes. `reset state`: yes, through the control table. `ops clean`: no. `repartition`: no. |
| Required settings | `path` |
| Against a live service | Runs against a DuckDB file with the pinned library. No service is involved. |

## The database file

`destination.config.path` names the file. A relative path is read from the folder of the Pipeline file, as the
directory of a [`local` destination](../../operations/run-locally.md) is, so a command writes the same database from
whatever folder it runs. An absolute path is used as written. `~` alone or before `/` (`\` on Windows) is the home
directory; `~data.duckdb` is a file of that name in the Pipeline's folder. A run makes the folder the file is in when it is missing.

When no file is at the path beside the Pipeline and
one is at the same path of the current folder, every command that loads the Pipeline stops with
`CLY-DUCKDB-PATH-ELSEWHERE` before it sends a request or writes, and names both places. Move the database file (and its
`.wal` file, if there is one) to the Pipeline's folder, or write its absolute path. The committed state is inside the
file, so it moves with it.

## A new file

A missing folder of the file is made. A run that makes the database file says `(new file)` after its path
(`new_database_file` with `--json`): the committed state is inside the file, so a new one starts from the beginning.
When a file from an earlier run was expected, look at the path, and at the disk it is on, before you go on.

## Reading the rows

After a load, `clyote run pipeline` prints the full path of the file and the command that shows the rows:

```sh
clyote query pipeline pokemon "select * from raw.pokemon limit 10"
clyote export pipeline pokemon --jsonl --limit 5
```

[`query`](../cli.md#clyote-query-pipeline) and [`export`](../cli.md#clyote-export-pipeline) open the file read only and read what the
Pipeline committed, under the limits they have for a `local` destination. A table is named by its stream (`pokemon`) or
by its name in the database (`clyote_pokemon`). DuckDB opens a file for one writer at a time: while another program
holds it, the command says so. `NaN` and infinity, which JSON cannot hold, are read as null. A `transform` stage of a Pipeline that extracts does not write to `duckdb`; use a `local`
or `gcs` destination for that.

## Size of a deduplicated table

`limits.max_records` and `limits.max_total_bytes` bound what one run brings, not what the table holds. The merge runs inside DuckDB, so a table with more rows than these limits takes the next run of `append_deduped`. After the merge, the destination counts the rows of the run, one for each key, and the bytes of their records; a run over a limit changes nothing. With `overwrite_deduped` those rows are the whole new table, so the limits bound it too.

The unique index on the key lives in the database file, and DuckDB needs memory for it as the table grows. No size of table has been measured.

## Columns and empty streams

Each stream has a table of its own with its own columns: the ones its manifest declares, or the `schema` of its item of `streams`. A Pipeline with `output.schema` writes every stream with it (except a stream with a `schema` of its own), as before. A table that exists keeps its columns.

With `write_mode` `overwrite` or `overwrite_deduped` and `reject_empty_overwrite` not `false` (the default): A stream with no record is refused with `empty_overwrite_rejected` only when its table has rows, and the refusal names the stream; a table that does not exist or has no row is written empty.

## Schema widening

With `schema_drift: {widening: apply}` the destination changes a column to the wider type inside the run's transaction (`ALTER TABLE ... ALTER COLUMN ... SET DATA TYPE ... USING CAST(...)`), after it drops the unique key index of a deduplicating table, which the same run builds again. It applies the pairs listed in [Schema drift](../schema-drift.md#mysql-and-duckdb): an integer to a double, a wider decimal or text, a decimal to a wider decimal, a date to a local timestamp or to text. Any other pair the drift check approves, such as a decimal to text, fails the run with `schema_type_conflict` and leaves the table as it was. The DuckDB widening tests have not been run (unverified).

## When a run fails

A run that fails prints one line beside its outcome, `Failure: duckdb step=<step> code=<diagnostic>`, and carries the same pair, as `component`, `step` and `diagnostic`, in its terminal event. The step is a closed label: `database_read_failed`, `database_write_failed`, `database_schema_failed`, `database_lock_failed`, `database_commit_failed`, `database_transaction_failed`, a control-state step such as `pointer_conflict` or `run_receipt_invalid`, or a setting step such as `destination_invalid`. No statement, table, path, value or engine message is in it.

| Diagnostic | Meaning |
| --- | --- |
| `CLY-DUCKDB-DESTINATION-DATABASE-FAILED` | DuckDB refused a statement, or its database file could not be used; the step names which. |
| `CLY-DUCKDB-DESTINATION-CONTROL-STATE-INVALID` | The control tables, the commit pointer or the run record do not match this run; the step names which. |
| `CLY-DUCKDB-DESTINATION-INVALID` | The `destination` block or its schema is invalid, or a stream does not fit it. |

A failure to publish after the extraction is durable releases the run for the next run to retry; that release is not a loop inside the run, so no retry counter moves. The adapter ignores no error after its work: a rollback and the end record of a failed run return their error.

## Repair

`clyote repair pipeline` works on the stream's table of this destination when its `write_mode` is `append` (with `--dedup replace`,
`skip_existing` or `when_changed`) or `append_deduped` (without `--dedup`: each window is merged by the stream's key);
`overwrite` and `overwrite_deduped` are refused with `CLY-REPAIR-WRITE-MODE-UNSUPPORTED`. A window is one DuckDB
transaction that replaces or adds the window's rows and records the repair's progress in the `clyote_control_objects`
row of the pipeline. See [Repair on table destinations](../repair.md#repair-on-table-destinations) for what each `--dedup`
does and what a failure leaves behind. Repair ran end to end against a DuckDB file in this repository's tests (a window,
repetition, each `--dedup`, a resume after a kill, a failure at the source, `repair pipeline --abandon`, a lost commit
acknowledgement, a rolled-back commit, a bound a `DATE` column cannot hold, the quality checks of a window, and a plan of a table whose cursor column is text). The
`gate-test` job runs these cases on every pull request ([evidence](../repair.md#evidence-per-destination)).

## See also

- [Run locally](../../operations/run-locally.md)
- [Delivery guarantees](../delivery-guarantees.md)
