# ClickHouse destination

## At a glance

| Fact | clickhouse |
|---|---|
| Evidence | The write modes, a run with date columns and a chain of `clyote run pipeline` with a cursor run against ClickHouse servers; the rest against stand-ins. |
| Stability | Experimental |
| Cargo feature | `clickhouse` (in the `clyote` executable by default) |
| Full refresh write modes | `append`, `overwrite`, `overwrite_deduped` |
| Incremental write modes | `append` |
| Sources | All but a [`files` source](../sources/files.md) and a stream of an API that starts an [asynchronous job](../clyote-manifest.md#4-asynchronous-jobs). See [Limits](#limits). |
| Deduplication | Only for `overwrite_deduped`: a `ReplacingMergeTree` table ordered by the primary key. Until background merges complete, a reader can see two rows for a key. `append_deduped` is not accepted. |
| Formats | none |
| How a commit becomes visible | Per-table swap. Each overwritten table is replaced by one `EXCHANGE TABLES`; nothing is atomic across the streams of a run. Publication markers are rows of `<table_prefix>_control`. |
| Schema drift | typed columns: yes; additive: refused; removal: refused; widening: refused. See [schema drift](../schema-drift.md). |
| `clyote repair pipeline` | No. `clyote repair pipeline` is refused with `CLY-REPAIR-DESTINATION-UNSUPPORTED`. |
| Quality-check results stored | No. Checks run, and a result is not stored. |
| Operations | `status`: reads the control table. `reset state`: not verified for this destination. `ops clean`: no. `repartition`: no. |
| Required settings | `url`, `database`, `user_secret`, `password_secret` |
| Against a live service | The three write modes, a repeated run and one interrupted publication ran against ClickHouse 25.8 in a container, in the [full sweep](../../operations/release-sweep.md). The sweep also runs one whole run of the destination, in `append`, with `date` and `date-time` columns, and one load by `clyote run pipeline --max-runs` with a cursor, stopped in the middle and gone on with its key, both against 25.8 and 26.8. ClickHouse Cloud did not run. See [What was run](#what-was-run). |


> [!WARNING]
> **Experimental.** The ClickHouse destination is experimental: its write modes and the load of a table by its cursor are proven against ClickHouse servers, and the rest against stand-ins only; behaviour and settings may change in a later release.
>
> The adapter's tests check the exact statements it sends and their order against a transport fake.
> Four more tests write to a disposable ClickHouse server and read the tables back. They run in the
> full sweep before a release, not on every pull request.

`type: clickhouse` writes extracted streams into ClickHouse over the HTTP interface using `clyote-http` (rustls).

## Configuration

- `url`: ClickHouse HTTP endpoint (`https://` required by default; `http://` is permitted only for loopback hosts when `allow_insecure_loopback: true`), such as `https://clickhouse.example:8443`, or `http://127.0.0.1:8123` or `http://[::1]:8123` on this machine.
- `database`: Target database name. It must use the `Atomic` database engine, because both overwrite modes publish with `EXCHANGE TABLES`.
- `table_prefix`: Prefix for target, staging, and control tables (default: `clyote`).
- `write_mode`: `overwrite`, `append`, or `overwrite_deduped` (default: `overwrite`). An incremental stream takes `append` only.
- `user_secret` / `password_secret`: Secret references resolved through Clyote's secret port.
- `use_json_type`: Map object/array fields to `JSON` (ClickHouse >= 24.8) instead of `String` (default: `false`).
- `allow_insecure_loopback`: Allow plain HTTP only to `127.0.0.1`, `::1`, or `localhost` (default: `false`). It is for the host and port of `url` alone, whatever the source is: a request of the source keeps the rules of its own [`network`](../../operations/egress.md) block, and a redirect is never followed.
- `reject_empty_overwrite`: Accepted only as `true`, which is also the default. An overwrite of a table with rows by a stream with none is always refused.
- `require_strict_lease`: Refused (`true` is unsupported). A fenced lease needs a conditional write, which ClickHouse does not have; the run lease described below is best effort.

Cluster deployments (`ON CLUSTER`, replicated tables) are out of scope for this version.

## Columns

Each stream has a table of its own with its own columns: the ones its manifest declares, or the `schema` of its item of `streams`. A Pipeline with `output.schema` writes every stream with it (except a stream with a `schema` of its own), as before. A table that exists keeps its columns.

## Table names

The table of a stream is named `<table_prefix>_["<namespace>","<stream>"]`: the prefix, an underscore, and the namespace and the name of the stream as a JSON list. The brackets, the quotes and the comma are part of the name. A stream without a namespace, as an API source has, shows `null` in its place.

| Stream | Table, with the default `table_prefix` |
|---|---|
| `orders` of the schema `main` of a database source | `clyote_["main","orders"]` |
| `orders` of an API source | `clyote_[null,"orders"]` |

Write such a name between backticks in SQL, and quote the whole command for a shell:

```sql
SELECT count() FROM analytics.`clyote_["main","orders"]`;
```

To list the tables of a prefix, in the database of the destination:

```sql
SELECT name, total_rows FROM system.tables
WHERE database = 'analytics' AND startsWith(name, 'clyote_');
```

The list also shows `clyote_control` and `clyote_lease_log`, which are Clyote's own, and for a moment a `clyote_stg_…` table of a run. The result of a run names the table of each stream, in `clickhouse_outputs`. For a name that is easier to type, make a view:

```sql
CREATE VIEW analytics.orders AS SELECT * FROM analytics.`clyote_["main","orders"]`;
```

A view of a table that `overwrite` or `overwrite_deduped` exchanges reads the new one, because it refers to it by name. Other destinations name this table `<table_prefix>_main_orders`. The ClickHouse name stays as it is, so that a table that exists goes on receiving its rows.

## Sync modes

Full refresh selections take `append`, `overwrite` or `overwrite_deduped`. Incremental selections take `write_mode: append`: a replacement would drop the rows an earlier run kept. An incremental selection with another write mode is refused before the run starts with `CLY-SYNC-DESTINATION-INCOMPATIBLE`, and the message names `write_mode append`. `write_mode: append_deduped` needs a merge this destination does not implement and is refused with the configuration.

### The committed cursor of an incremental stream

The server offers no conditional write, so the cursor is not kept in a store of its own. It is a field of the publication marker the destination already writes for the rows it covers (see the markers below):

- The cursor the source proposes for a stream is written with the `publishing` marker of the stream, before the visibility statement. It counts as committed only when a `published` marker carries it. There is no other place a cursor is kept, so it cannot advance without the publication it belongs to. It can stay behind a publication the server confirmed: the `published` marker is written after the visibility statement, and if that write fails the cursor does not move. A retry of the same run then confirms the rows from the target and writes the marker (next item), so the rows stay once. A new run reads the older cursor and appends the range again, so the delivery is at-least-once.
- A run reads the committed cursor before it reads the source: the cursor of the `published` marker with the highest generation among the other runs of the pipeline, which is the generation the run's stream took from the control table. The ordering is by that generation and never by the clocks of the machines that wrote the markers.
- A retry of a run leaves its own markers out, so it reads the range its first attempt read. When the first attempt's rows landed and its `published` marker did not, the retry confirms those rows from the target (the reconciliation below) and writes the `published` marker with the cursor of the first attempt's intent. The rows are not appended a second time.
- A cursor recorded for another cursor field or kind is refused with `cursor_identity_mismatch`, because reading with it would skip or repeat a range.
- A marker without a cursor never replaces the committed one: the committed cursor is read only from markers that carry one. An append without rows writes one `published` marker with zero rows, and with the cursor that the source proposes, if any.

## Write modes and reader visibility

Every stream is validated before the first data statement of any stream is sent.

- **`overwrite`**: Loads every row into a staging `MergeTree` table created for this attempt, counts the staged rows, and only then swaps it with the target using `EXCHANGE TABLES <target> AND <staging>`. The previous table stays in place until the replacement is complete. A stream with no rows whose table has rows is refused with `empty_overwrite_rejected` and nothing is changed; a table that does not exist or has no row is written empty.
- **`overwrite_deduped`**: The same staged replacement, with a `ReplacingMergeTree(_clyote_version)` table ordered by the primary key. A key that is no longer in the origin is not in the new table. Until background merges complete, readers may observe two rows of one key that the same run delivered twice and should query with `SELECT ... FROM <target> FINAL`.
- **`append`**: If the target exists, its column names, types and order are read from `system.columns` and compared with the layout of this run; a difference is refused with `append_layout_mismatch` before anything is written. The rows are staged, counted, and added with `INSERT INTO <target> SELECT ... FROM <staging>`.

## Guarantees and limits

- **No multi-statement transactions**: Data visibility and control-table recording happen in separate statements. The order of the statements is what protects the data.
- **Staging per attempt**: The staging table name is a digest of the pipeline, the run, the attempt and the stream. Two attempts of one run never share a staging table, and a staging table is created without `IF NOT EXISTS`.
- **Publication markers**: Before the visibility statement of a stream the control table `<table_prefix>_control` receives a `publishing` row that names the staging table, and after the server confirmed the statement a `published` row. A later attempt of the same run reads them first. A stream that is `published` is not published again. A stream that is only `publishing` is reconciled: for an overwrite the table under the recorded staging name is dropped and a new complete replacement is staged and exchanged; for an append the rows of the run in the target are counted.
- **Append is at-least-once at one point**: An `INSERT ... SELECT` larger than one insert block is not atomic. When an interrupted append left only part of its rows, the retry stops with `append_publication_incomplete` instead of adding the landed part a second time; the rows of that run must be removed by hand before the run is repeated.
- **Finish an interrupted run with its key**: Only an attempt of the same run looks for the rows that an interrupted append left. Start the command again with the same `--idempotency-key`, and with the same `--max-runs` or a higher one, until it ends well. After a new key, or a smaller `--max-runs`, which can end with exit code 0 before it comes to that run, the next run can append the same rows again.
- **A slow append is found, not guessed**: The append statement of a run and stream carries the same `query_id` in every attempt. Before a retry counts the rows of the run, it asks `system.processes` for that id. While the server still runs the statement, the retry stops with `append_in_flight` and counts and adds nothing; run it again after the statement has ended. The server also refuses a second statement of the same id while the first runs.
- **Attempts that read different row counts**: Every attempt reads the source again. After a count of the run's rows in the target, the append counts as landed for the latest attempt whose recorded row count equals it. A count that matches no attempt is refused with `append_publication_incomplete`.
- **A finished run is not repeated**: A retry of a run whose success was recorded reads no source and writes nothing. Its manifest takes the rows and the target table of each stream from the `published` markers in `<table_prefix>_control`, and from the `succeeded` row whether work remains (`windows_remaining`) and which streams were read to their end (`ended_streams`), so a `--max-runs` chain that was interrupted goes on with its key. A retry that finds a stream published by an earlier attempt says of it what that attempt left. The rows such a retry read itself are in no table, so it confirms no batch of a streaming source: a webhook sender gets the retry status and sends the request again.
- **Run lease**: Each run claims the pipeline in the insert-only log `<table_prefix>_lease_log` before it reads the control table, renews the claim before each stream becomes visible, and withdraws it when the run ends. The server's clock sets the start and the end of a claim, and the end is the run deadline plus 60 seconds. ClickHouse has no conditional write, so the claim is checked by a read that follows the writer's own insert: a writer that then finds a live claim of another run withdraws its claim and fails with `lease_held`. Two runs that start together can both fail; they cannot both proceed. A renewal that finds another live claim fails the run with `lease_lost` before anything becomes visible.
- **Limits of the lease**: It assumes one server, where a finished insert is visible to the next read (no replicated tables, no `ON CLUSTER`). It is not fenced: a run that stalls for longer than its claim lasts can overlap a later run. A run that ends on a transport failure keeps its claim until the claim ends, because its last statement may still be running; a new run is refused with `lease_held` until then. The log is never pruned.

## Date and time values

Every `DateTime64(6, 'UTC')` value, of a control column or of a `date-time` column of the schema, is sent in UTC as `YYYY-MM-DD hh:mm:ss.ffffff`, which a server reads under its default settings before and after 26.5. A text with an offset is converted to UTC, one without an offset is read as UTC, and a text that is not a date and time goes as it is. `_clyote_record_json` keeps what the source sent.

## Dates outside 1900 to 2299

A `date` column of the schema is a `Date32` column and a `date-time` column a `DateTime64(6, 'UTC')` column. A server before 26.8 (`Date32`) or 26.7 (`DateTime64`) holds only the years 1900 to 2299 in them, and puts another year at the nearest end without an error: `9999-12-31` becomes `2299-12-31`. When a row holds such a year, the run asks the server what it does with one, and a later server keeps the value. On an earlier server:

- in an optional column that is not the primary key or the cursor, the value is written as null, and the row lists it in `field_changes` of `_clyote_metadata_json` (`nulled`, `type_mismatch`);
- in a required column, the primary key or the cursor, the value goes as it is and the server stores its nearest date. The row says nothing of it. Servers 26.5 and 26.6 refuse a date-time before 1900 there, and the run fails.

The run warns, in `publication_warnings` of its result and in the log, with the number of such values of each column of a table. `_clyote_record_json` keeps what the source sent.

## Schema drift

ClickHouse takes no `schema_drift` value: `clyote validate` refuses the key. An `append` into a table whose columns differ from the declared ones, a new column included, is refused with `append_layout_mismatch` before any row is written; the refusal has run against a server. An overwrite replaces the table, so it takes the new columns. See [Schema drift](../schema-drift.md).


## Control column values

`_clyote_generation_id` is read from the control table `<table_prefix>_control` before the source is read: it is one more than the number of other runs of the pipeline that have a `published` marker for the stream, so the first publication of a stream is generation 1 and each later run is the next. A retry of the same run leaves its own markers out and takes the same generation. `_clyote_loaded_at` is the reading of the run's clock when the load begins, after the control table was read and before the first record is encoded; it is never earlier than `_clyote_extracted_at`, which is the reading at the start of the run, and a retry takes a new one. The position of a row in the extraction seeds `_clyote_raw_id`, so a retry writes the same ids. The attempt is the real attempt identifier of the invocation. The run lease keeps two runs of one pipeline from reading the same count while both are inside their claim; it does not fence a run that outlives its claim (see the limits above). The rule is in the [output contract](../output-contract.md#destinations-without-a-commit-pointer).

## Pipeline settings

Nothing beyond the common rules.

## What is atomic

One `EXCHANGE TABLES` statement: a reader sees the previous table or the complete replacement.
Nothing else. The control rows are separate statements.

## When a run fails

A run that fails prints one line beside its outcome, `Failure: clickhouse step=<step> code=<diagnostic>`, and carries the same pair, as `component`, `step` and `diagnostic`, in its terminal event. The step is one of a closed list: `invalid_url`, `secret_resolution_failed`, `http_transport_failed` (the call was lost or timed out), `clickhouse_http_error` (the server answered an error, or a redirect), `clickhouse_response_invalid`, `json_serialize_failed`, `destination_invalid`, `control_state_invalid`, `lease_held` (another run holds the claim), `lease_lost`, `staging_incomplete`, `append_layout_mismatch`, `append_in_flight`, `append_publication_incomplete`. No statement, table, value or server message is in it.

| Diagnostic | Meaning |
| --- | --- |
| `CLY-CLICKHOUSE-DESTINATION-DATABASE-FAILED` | ClickHouse refused or lost a statement, or answered something unreadable; the step names which. |
| `CLY-CLICKHOUSE-DESTINATION-CONTROL-STATE-INVALID` | The control table, the claim or a publication marker does not match this run; the step names which. |
| `CLY-CLICKHOUSE-DESTINATION-INVALID` | The `destination` block or its schema is invalid. |

The adapter has no retry loop of its own: a failed statement fails the run, and the next run reconciles what an unconfirmed attempt left behind (see [What is atomic](#what-is-atomic)). The claim of a run is released after the run. If that release fails, the run keeps its outcome and the log gets one `clyote_destination_cleanup_failed` warning with `component=clickhouse`, `step=release_lease` and a `reason` of `transport`, `rejected`, `response_invalid`, `precondition` or `other`; the claim then ends at its own deadline. A staging table that cannot be dropped after its stream is published does not fail the run either: the rows are there, the run warns with the name of the table (`publication_warnings` in the result), and the log gets the same warning event with `step=drop_staging`. Drop the table by hand; no later run uses its name. See [Destination failure steps](../../operations/observability.md#destination-failure-steps).

## Limits

The rows of a run are held in memory until they are staged, and each stream is sent to its staging
table in one insert request.

The control table keeps no record that a source makes of its own. So a Pipeline to this destination is
refused with `CLY-SOURCE-DESTINATION-INCOMPATIBLE`, in `clyote validate pipeline` too and before a
request to the source or the server, for:

- each stream of a [`files` source](../sources/files.md), which records the files it has read;
- each stream of an API that starts an [asynchronous job](../clyote-manifest.md#4-asynchronous-jobs),
  which records the job, and each stream that reads such a stream as its parent.

This holds for `full_refresh` and for `incremental`. Load these streams into another destination. The
other streams of the same API are loaded as usual.

## What was run

Against ClickHouse 25.8 in a container, with a table of one `Int64` and one `String` column
(`integration_write_modes_and_recovery_against_clickhouse` in
`adapters/clickhouse/tests/clickhouse_tests.rs`):

- `overwrite` replaces the table with `EXCHANGE TABLES`, and an empty answer leaves the previous rows.
- An `overwrite` that stopped after the exchange and before its `published` marker: the retry ends
  with exactly the rows of the retry and leaves no staging table behind.
- `overwrite_deduped` drops a key that is no longer in the origin, read with `FINAL`.
- `append` adds the rows of a new run, adds nothing when a published run is repeated, and refuses a
  table with another layout with `append_layout_mismatch`, before any row is written.

Against 25.8 and 26.8, one whole run of the destination (the run claim, the control table, staging
and an `append`, not `clyote run pipeline`) with `date` and `date-time` columns, optional and required
(`dates_far_from_today_are_kept_or_named` in the same file): instants read back as sent, and dates
outside 1900 to 2299 are handled as [above](#dates-outside-1900-to-2299).

Against 25.8 and 26.8, `clyote run pipeline` from a DuckDB table of 20,000 rows, read by its cursor with
`max_records: 1000` and `--max-runs 60`, over plain HTTP on the same machine
(`a_chain_that_was_killed_goes_on_with_its_key_and_loads_every_row_once` in
`cli/clyote/tests/clickhouse_chain.rs`):

- The process is killed after a few runs of the chain. Every row that is there by then is there once.
- The same command with the same `--idempotency-key` waits out the claim of the killed run
  (`lease_held`) and then goes on: each run reads the cursor from the markers, and the table ends with
  every row once.
- The same command a third time adds nothing. Beside the table of the stream, only the control table
  and the lease log are left.

One run with `record_as: json` and one with `record_as: flat` ran against 25.8
(`record_as_json_and_flat_are_written_into_clickhouse` in the same file as the write modes).

## What was not verified

The following rests on the vendor's description and on stand-ins, and has not been observed on a
server:

- **`EXCHANGE TABLES`** needs an `Atomic` database. The server of the test uses that engine; no
  other was tried.
- **The type names of `system.columns`** are compared as text with the names this adapter writes.
  `Int64` and `String` were read back from a server; `Nullable(String)`, `DateTime64(6, 'UTC')` and
  `Decimal(18, 4)` were not. A server that prints a type differently would refuse an append into a
  table this adapter created.
- **The count that reconciles an append** reads the run from the metadata column with
  `JSONExtractString(toString(_clyote_metadata_json), 'run_id')`, for both the `String` and the
  `JSON` column type.
- **`insert_deduplication_token`** on the append statement removes a repeated insert only while
  the table keeps a deduplication window; a plain `MergeTree` table keeps none unless
  `non_replicated_deduplication_window` is set above zero. The markers, not the token, are what
  the adapter relies on.
- **Two writers.** The lease is built from an insert-only log and a read after the insert. The
  argument that two runs cannot both proceed holds when a finished insert is visible to the next
  read on the same server. A writer that stalls past the end of its claim is not stopped.
- **A cursor of a time, and a chain from another source.** The chain above has an integer cursor and
  a DuckDB source. The other cursors and sources are proven against a stand-in that answers from the
  markers.
- **`query_id` of the append.** A statement sent with a `query_id` is listed under that id in
  `system.processes` while it runs, and the server refuses a second statement of the same id from the
  same user meanwhile. A retry relies on both. A user setting that replaces a running query of the same
  id would let the second statement cancel the first.
