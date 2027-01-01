# BigQuery source

The `bigquery` source type reads tables of a BigQuery dataset. A stream with a `cursor_field` can run `incremental`; with `replication_method: cdc` it reads `CHANGES()` intervals. How the cursor column is read: [database cursor columns](README.md#cursor-columns-of-database-sources).

- [Change capture](../change-capture.md): the table option and the time-travel window BigQuery needs.
- [BigQuery destination](../destinations/bigquery.md).
- [Source types](../../compatibility/native-source-families.md): the support boundary and the evidence.

## At a glance

| Fact | bigquery |
|---|---|
| Status | Experimental. |
| Cargo feature | `bigquery` (in the `clyote` executable by default) |
| Sync modes | `full_refresh`; `incremental` when the stream declares a `cursor_field` (or uses change capture). |
| Change capture | Yes. `replication_method: cdc`, by `CHANGES()` (table option `enable_change_history`). Experimental. |
| What a stream is | One table. |
| Required settings | `project`, `dataset`. |
| Against a real server | Tested against stand-ins. Not run against the live service in this repository's tests. |

## Another API root

`config.endpoint` names another root for the BigQuery REST API (HTTPS, or loopback for tests). Without `secrets.access_token`, the run sends the Application Default Credentials, and they go only to `https` hosts of `googleapis.com`, to loopback, and to a host named in [`CLYOTE_IDENTITY_HOSTS`](../../operations/deployment-contract.md#environment-variables). Any other root stops the run with `CLY-EXECUTION-IDENTITY-HOST-REFUSED`.

## Values

- **`NUMERIC` and `BIGNUMERIC`** are numbers with every digit the service sends.
- **`TIMESTAMP`** keeps microseconds.
- **An update in change capture** is one `u` row with the new values. `CHANGES()` reports it as a delete and an insert, and Clyote joins the two. When the update changes the primary key, nothing says that the old key is gone.

`clyote run pipeline --sample` limits the rows that a query returns, not the bytes the service reads and bills.

The same holds for each part of a [table larger than one run may read](README.md#cursor-columns-of-database-sources): a run asks one query for the rows, and the service bills the bytes of the columns it scans, not the rows it returns. A cursor column that is not `REQUIRED` adds one query to each run, which counts its NULL values and scans that column. So for one table a `--max-runs` chain of ten runs is ten queries, or twenty with such a column. A stream with a `where` also adds one dry run to each run, which checks the condition: it is a request, and no query job runs. Each further table of the Pipeline adds its own queries to every run that reads it. A run that [reads one large value again](README.md#cursor-columns-of-database-sources) asks for the answers of its query again, which takes requests (`limits.max_requests`) and no second query. Partition or cluster the table by the cursor column, so that a query scans only what comes after the committed value, or raise the limits so that the load takes fewer runs.

## Column selection

A stream of the Pipeline can list the columns to read with `columns: [...]`. The list is checked
against the declared schema (`CLY-COLUMNS-UNKNOWN`, `CLY-COLUMNS-KEY-OMITTED`,
`CLY-COLUMNS-INVALID`), the output carries only the listed columns, and the output contract is
unchanged. See [Column selection](postgres.md#column-selection) for the rules and for what the
destination does with a column that is no longer listed.
