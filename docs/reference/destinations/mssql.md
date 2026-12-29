# SQL Server destination

## At a glance

| Fact | mssql |
|---|---|
| Evidence | Tested against SQL Server 2022, on every pull request. |
| Stability | Stable |
| Cargo feature | `mssql` (in the `clyote` executable by default) |
| Full refresh write modes | `append`, `overwrite`, `overwrite_deduped` |
| Incremental write modes | `append`, `append_deduped` |
| Deduplication | Yes. By the primary key, in the database, with a `MERGE` under `HOLDLOCK` and `TABLOCKX`. A larger typed cursor wins when one is declared. |
| Formats | none |
| How a commit becomes visible | Transaction. One transaction commits the rows, the cursor state, the run record and the fenced pointer. Table creation and added columns run inside it. |
| Schema drift | typed columns: yes; additive: `apply`, `refuse`; removal: `refuse`; widening: `refuse`. See [schema drift](../schema-drift.md). |
| `clyote repair pipeline` | Yes, through one transaction per window. `--dedup` values: `replace`, `skip_existing`, `when_changed`. Proven end to end in the `mssql` job of the Gate, against a SQL Server 2022 container. See [repair](../repair.md#evidence-per-destination). |
| Quality-check results stored | No. Checks run, and a result is not stored. |
| Operations | `status`: yes. `reset state`: yes, through the control table. `ops clean`: no. `repartition`: no. |
| Required settings | `host`, `database` |
| Against a live service | Run against SQL Server 2022 in a container, and earlier against Azure SQL Edge (the 2019 engine). Not run against Azure SQL. |


The `clyote` executable holds the `mssql` Cargo feature by default. Use a SQL
Server database with compatibility level 130 or later for `OPENJSON`.

**Status.** The destination is tested in this repository against a disposable SQL Server 2022
container, in the `mssql` job of the Gate, over a plain loopback connection with SQL
authentication. It was written against Azure SQL Edge, which has the 2019 engine.
[What was run](#what-was-run) lists the tests and [What was not run](#what-was-not-run) lists what
stays unproved, among them Azure SQL and TLS to a real server.

```yaml
api_version: clyote/v1
kind: pipeline
id: entries-sql

extract:
  source:
    manifest: entries-api
  destination:
    manifest: mssql
    config:
      host: sql.example.invalid
      port: 1433
      database: entries
      target_schema: dbo
      username: writer
    secrets:
      password_secret: env:MSSQL_PASSWORD
  streams:
    - name: entries
      sync_mode: full_refresh
  output:
    write_mode: append
```

TLS is required by default and the driver verifies the server certificate.
The explicit `ssl_mode: disable` setting accepts loopback connections for
SQL authentication. For Microsoft Entra ID, supply `access_token_secret` in
place of `username` and `password_secret`. Provide a valid token for the
database server and arrange its refresh in the secret backend.

Set the output `schema`, `table_prefix` (default `clyote`) and `write_mode`
(default `overwrite`) in the Pipeline document. Clyote creates its control
tables under `target_schema` (default `dbo`) and records ownership of the
stream tables there. The database user needs permission to create tables,
alter its stream tables, and read and write the target and control tables.
Creating a missing target schema requires permission to create a schema.

Append inserts from staging. Overwrite deletes and inserts in one transaction
to preserve the table and its permissions. Both deduplicating modes require a
primary key. They merge the staged winner per key with `HOLDLOCK` and
`TABLOCKX` to protect the match and insert against concurrent writers.
A larger typed cursor wins when one is declared, and later extraction order
breaks ties within a run. Overwrite-deduped clears the previous contents before
merging the new run. Empty overwrites require `reject_empty_overwrite: false`.

Clyote stores declared columns, the whole record as JSON text in `_clyote_record_json`, the control
columns of the [output contract](../output-contract.md) (`_clyote_raw_id`, `_clyote_extracted_at`,
`_clyote_loaded_at`, `_clyote_generation_id` and `_clyote_metadata_json`). The final table holds
no other column: the deduplicating modes match on the typed key columns. A primary-key path must
be one declared top-level scalar field (a nested path or a JSON-typed field is refused with
`CLY-PRIMARY-KEY-SCHEMA-MISMATCH`). Text keys match exactly, by binary collation and length, so
`A`, `a` and `a ` are three keys. Nested values use `nvarchar(max)` with an
`ISJSON` check. Integers use `bigint`, decimals use `decimal(38,9)` by
default, date-times use `datetimeoffset(6)`, local date-times use
`datetime2(6)`, dates use `date`, booleans use `bit`, and base64 binary
values use `varbinary(max)`. Decimal fields accept `x-clyote-precision` and `x-clyote-scale`
in their schema, and values beyond that precision or scale are refused.
Existing tables accept additive nullable columns. Removing or changing a
physical column type requires a new table.

The publication unit is the run. SQL Server stages data in temporary tables
and uses the shared fenced run protocol. Standalone CLI status has no SQL
Server control reader. See [delivery guarantees](../delivery-guarantees.md#sql-server).

## Pipeline settings

| Field | Required | Meaning |
| --- | --- | --- |
| `host`, `database` | yes | The server and the database. |
| `port` | no | Default 1433. |
| `username`, `password_secret` | yes, unless `access_token_secret` is set | SQL authentication. The password is a secret reference, never a literal. |
| `access_token_secret` | no | A Microsoft Entra ID token in place of the two fields above. |
| `target_schema` | no | The schema of the stream tables and the control tables. Default `dbo`. |
| `ssl_mode` | no | TLS with certificate verification by default. `disable` is accepted for a loopback host only. |
| `reject_empty_overwrite` | no | `true` makes an `overwrite` or `overwrite_deduped` run fail with `empty_overwrite_rejected` when a selected stream produced no records and its table has rows. A table that does not exist or has no row is written empty. Nothing of a refused run is written. Default `true`. Set `false` to allow an empty replacement. |

## Columns

Each stream has a table of its own with its own columns: the ones its manifest declares, or the `schema` of its item of `streams`. A Pipeline with `output.schema` writes every stream with it (except a stream with a `schema` of its own), as before. A table that exists keeps its columns.

## Control tables

The names follow the other SQL destinations: `clyote_control_objects` holds the commit
pointer, the lease and the run records, and `clyote_table_owners` names the pipeline and stream
that created each table. Both live in `target_schema`. Where PostgreSQL and MySQL key
`clyote_control_objects` by the text of an object path, SQL Server keys it by the SHA-256 of the
path (`binary(32)`), because an index key is limited to 900 bytes. A table's owner is also kept as
an extended property, `clyote_owner_v1`. A stream table that has the name of either control table
is refused.

## Write modes

`append`, `overwrite`, `append_deduped` and `overwrite_deduped`, as described above. A
deduplicating mode refuses a record whose key is null or missing, and the run fails with
`CLY-MSSQL-DESTINATION-VALUE-REFUSED` or the mapping diagnostic that names the field.

## What is atomic

A run that commits once is one transaction. Table creation and added columns are DDL, and SQL Server
runs DDL inside a transaction, so a run cut before `COMMIT` leaves neither rows nor a created table,
and the cursor state does not move. The commit pointer, the run record and the cursor state are
written in the same transaction. If the connection is lost after `COMMIT` was sent, the next attempt
reads the run record by the run key and either finds the run committed or runs it again.

An incremental `append` or `append_deduped` stream with a stepped datetime cursor, or with
`incremental.oldest_first`, commits while it
reads, each time in one transaction with its rows, the cursor and the pointer: by default for a
Pipeline with one selected stream and no quality checks, when
[a commit is due](../delivery-guarantees.md#when-a-run-commits), and after every window with
`commit_granularity: window`, which needs `incremental.step`. A run that stops part way keeps its earlier commits, and one that
reaches a limit after a commit empties the staging and succeeds, with windows remaining. When the answer to such a commit is lost, the destination reads
the pointer back and compares the bytes it wrote. When they are there, the commit landed and the
run stops at it, because the staging went with the connection: it asks the source for nothing more,
and the next run goes on from the pointer. When another holder wrote the pointer, the run ends as
one that lost its lease. When the pointer cannot be read, it ends with `commit_outcome_unknown`.
`commit_granularity: run` publishes once, at the end.

A reader sees the old state or the new one when it uses snapshot isolation (the database has
`ALLOW_SNAPSHOT_ISOLATION ON` and the reader runs `SET TRANSACTION ISOLATION LEVEL SNAPSHOT`).
A reader at the default `READ COMMITTED` level blocks until the run commits, because the writer
holds an exclusive table lock. A reader at `READ UNCOMMITTED`, or one that uses `NOLOCK`, can see
uncommitted rows; no test covers that case.

## Repair

`clyote repair pipeline` works on the stream's table of this destination when its `write_mode` is `append` (with `--dedup replace`,
`skip_existing` or `when_changed`) or `append_deduped` (without `--dedup`: each window is merged by the stream's key);
`overwrite` and `overwrite_deduped` are refused with `CLY-REPAIR-WRITE-MODE-UNSUPPORTED`. A window is
one SQL Server transaction that replaces or adds the window's rows and records the repair's progress in the
`clyote_control_objects` row of the pipeline. See [Repair on table destinations](../repair.md#repair-on-table-destinations)
for what each `--dedup` does and what a failure leaves behind. The account needs `DELETE` on the stream's table besides
the privileges above. Repair ran end to end against a disposable SQL Server 2022 container (a window, repetition, each `--dedup`, a resume after a kill, a failure at the source, `repair pipeline --abandon`, a lost connection and a killed process while a window waits on a lock, a bound a `DATE` column cannot hold (`CLY-REPAIR-BOUND-UNREPRESENTABLE`), the quality checks of a window, and a plan of a table whose cursor column is text); it was not run against a managed service. The Gate runs these cases on every pull request (the `mssql` job; [evidence](../repair.md#evidence-per-destination)).

## Schema drift

`schema_drift` accepts `additive: apply | refuse`, `removal: refuse` and `widening: refuse`. The layout check treats a removed column as a type conflict, so a removal is refused, and a type change is never applied. See [Schema drift](../schema-drift.md).


## Refusals

A refused run publishes nothing and carries one of the ten `CLY-MSSQL-DESTINATION-*` diagnostics
in [Diagnostics](../diagnostics.md): an invalid document or schema, a table name that is unsafe or
conflicts with a control table, a table the pipeline does not own, a changed key policy, a
column whose type changed, a value that does not fit its column, a damaged control table, and a
database error with the step that failed.

For `CLY-MSSQL-DESTINATION-DATABASE-FAILED` the failure also carries a closed `reason`, the class of the answer: `connection`, `authorization`, `integrity`, `data`, `transaction`, `resource`, `operator`, `statement`, `server_internal`, `timeout`, `other` or `unknown` (no answer was seen). SQL Server sends an error number rather than a SQLSTATE, so the class is read from the numbers it documents for a login or permission refusal, a constraint violation, a deadlock or lock timeout, a value that does not fit, a statement that does not parse, and a full log or file; any other number is `other`. The server's message, statement, table and values are never in it. See [Destination failure steps](../../operations/observability.md#destination-failure-steps).

## Limits

- Table and column names are checked and quoted. A name longer than 128 characters is refused.
- The destination never drops a table and never changes the type of a column.
- The run record in the database is the source of truth, and `clyote status pipeline` reads it.
- A parallel plan of a move statement can deadlock with itself, so every move statement runs
  with `OPTION (MAXDOP 1)`.

## What was run

On every pull request against SQL Server 2022, and before that against Azure SQL Edge, with the tests in
`adapters/mssql/tests/destination.rs` and `cli/extract/tests/mssql_destination.rs`:

- 24 destination tests: thirty concurrent runs produce a single commit; two racing runs have one
  committer in each of thirty rounds; two connections of one database do not block each other;
  a connection killed before `COMMIT`, after `COMMIT` was sent, and with the server left unreachable,
  for append and for overwrite, recovered by the run key; a snapshot reader of an overwrite sees the
  old state or the new one; the four write modes; null and missing keys; every column type with nulls
  and undeclared fields; a decimal that does not fit; hostile names; a column named like a control
  column; an overlong name; an added column; a changed type; a table of another owner;
  `reject_empty_overwrite`; the run manifest.
- Two tests of the `clyote` binary: it writes a loopback source into SQL Server twice, and it names the
  refusal of a table it does not own with exit code 3.
- Component tests of the control tables and the unit tests of the statements.

## What was not run

- Azure SQL Database. The code avoids forms that only the 2022 engine has (the two-argument `ISJSON`).
- TLS and Microsoft Entra ID tokens against a real server.
- A lease that expires during a long publication, and large volumes.
- A reader at `READ UNCOMMITTED`.
