# Change capture

**Experimental.** Change capture (`replication_method: cdc`) is implemented for PostgreSQL, MySQL, SQL Server and BigQuery. It is tested against stand-ins, and for PostgreSQL, MySQL and SQL Server the CI tests run the `clyote` executable against a real server: the first snapshot, then an update, a delete and an insert, then a run with nothing new. No CI test runs BigQuery capture against the service. Behaviour and settings may change in a later release. Delivery is at-least-once.

A source that sets `replication_method: cdc` reads the change log of the database instead of querying the tables. Each record carries `_clyote_cdc_op`, `_clyote_cdc_cursor` and `_clyote_cdc_deleted_at`; the [output contract](output-contract.md#change-capture-fields) defines them.

## A Pipeline that captures changes

```yaml
api_version: clyote/v1
kind: pipeline
id: shop
extract:
  source:
    manifest: mysql
    config:
      host: db.example.com
      database: shop
      username: clyote
      replication_method: cdc
    secrets:
      password: env:SHOP_DB_PASSWORD
  destination:
    manifest: local
    config:
      format: parquet
  streams:
    - name: orders
      sync_mode: incremental
  output:
    schema:
      type: object
    write_mode: append
```

`replication_method: cdc` reads the change log, and each stream is then `sync_mode: incremental` with `write_mode: append`: a row of the result is one change, not the current state of a row of the table. `clyote create pipeline shop --source mysql` with `--source-value replication_method=cdc` writes these lines.

Say `orders` has the rows 1, 2 and 3. The first run reads them as a snapshot. Then row 1 is updated, row 2 is deleted and row 4 is inserted, and the next run adds those three changes:

| Run | `_clyote_cdc_op` | `id` | `status` |
| --- | --- | --- | --- |
| first | `r` | 1 | `new` |
| first | `r` | 2 | `new` |
| first | `r` | 3 | `new` |
| second | `u` | 1 | `shipped` |
| second | `d` | 2 | `new` |
| second | `c` | 4 | `new` |

MySQL sends the whole row of a delete. SQL Server, and PostgreSQL with the default replica identity, send only the primary key, so the other columns of a `d` row are empty there.

## What each database needs

| Source | Needs | Limit |
| --- | --- | --- |
| PostgreSQL | Logical replication. [PostgreSQL source](sources/postgres.md#change-capture) describes the slot, the snapshot and the refusal of a lost slot. Each stream names an ordinary table: a partitioned table, a parent of other tables, a view, a foreign table and an unlogged table are refused with `CLY-POSTGRES-CDC-RELATION-UNSUPPORTED`. | The first snapshot can wait up to 60 seconds for transactions that were open when it began. A `TRUNCATE` of a captured table is emitted as a marker row with `_clyote_cdc_op` set to `t`; schema changes are not emitted. |
| MySQL | `binlog_format` set to `ROW`, full row images (`binlog_row_image` set to `FULL`), and at the global level the `RELOAD` privilege (or `FLUSH_TABLES` on 8.0 and later), `REPLICATION SLAVE` and `REPLICATION CLIENT`. | The snapshot and the binlog position describe the same point. `check` and `run` refuse the settings with `CLY-MYSQL-CDC-SETTINGS`, naming them; `check` refuses a missing privilege with `CLY-MYSQL-CDC-PRIVILEGE`. A table the server does not have is refused with `CLY-MYSQL-CDC-TABLE-MISSING`, a view with `CLY-MYSQL-CDC-RELATION-UNSUPPORTED`, and a column in a [character set](sources/mysql.md#values) that is not read with `CLY-MYSQL-CDC-CHARSET`. After an `ALTER TABLE`, see [When the table changes](sources/mysql.md#when-the-table-changes). A `TRUNCATE` of a captured table is emitted as a marker row with `_clyote_cdc_op` set to `t`. A change that cannot be read, or that the binlog does not hold as rows, refuses the run with `CLY-SOURCE-CDC-LOG-UNREADABLE`: see [A change the run cannot take](sources/mysql.md#a-change-the-run-cannot-take). |
| SQL Server | Change Tracking on the tables, and `ALLOW_SNAPSHOT_ISOLATION` on in the database. | The read runs in one snapshot-isolation transaction. Capture is refused without it. |
| BigQuery | The table option `enable_change_history`, and a committed position inside the time travel window. | The first snapshot is read as of ten minutes before the run. Later reads use `CHANGES()` in intervals of at most one day that end ten minutes before the current time. An update is one `u` row with the new values. A change committed exactly at an interval boundary can be delivered again. |

## Limits

Read these before you build a copy of a table from its changes.

- **A new primary key is one update.** `UPDATE orders SET id = 5 WHERE id = 1` gives one `u` row with `id` 5 in PostgreSQL, MySQL and BigQuery, and nothing says that 1 is gone. Whoever keeps the last row of each key keeps 1 for ever. SQL Server gives a `d` for the old key and a `c` for the new one.
- **SQL Server gives the net change.** Change Tracking says which rows changed since the last run, not how often: a row that was updated three times is one `u` with its last values, and a row inserted and deleted between two runs is not there. MySQL and PostgreSQL give each change.
- **PostgreSQL leaves out a large value that did not change.** The server does not send a value stored outside the row (a text of a few KB, for example) when an update touches other columns, so the column is empty in that `u` row, as if it were null. `check` names the columns where this can happen, and `run` says how many changes arrived without a value. `ALTER TABLE orders REPLICA IDENTITY FULL` makes the server send it, and gives every column of a deleted row.
- **More changes than the limits of a run.** MySQL, SQL Server and BigQuery capture end with a budget error and keep the old position when the changes since the last run pass a limit of the Pipeline, so the next run meets the same changes and more. Raise `extract.limits` (`max_records` up to 1,000,000, `max_pages`, `max_total_bytes`, `deadline_seconds`), and run often enough that a run never has more than that. PostgreSQL stops at a whole transaction and goes on in the next run. The first snapshot of a table has the same limits in all four: a table of more than 1,000,000 rows cannot start a capture.
- **MySQL: one server.** The position is a file and an offset of the log of one server. After a failover to another server, or a reset of its log, the same position can name another place, and Clyote cannot tell. Reset the state of the streams (`clyote reset state pipeline NAME.STREAM`), and the next run starts with a new snapshot.
- **PostgreSQL: some types change their form.** An array is a JSON array in the snapshot and the text of the server (`{1,2}`) in a change. Composite types and `bit` differ in the same way.
- **A source restored from a backup.** After you restore a source database from a backup, reset the state of its pipelines. Clyote stops when it sees that the source is behind the saved position, with `CLY-EXECUTION-SOURCE-CURSOR-INVALID` in PostgreSQL and SQL Server. It cannot see a restore when the source has already passed that position again.
- **BigQuery: tables that Clyote writes.** The service refuses the change history of a table that a transaction of several statements wrote in the period, and the BigQuery destination of Clyote publishes with one. Capture a table that something else writes.

## In a sample

[`run pipeline --sample`](cli.md#samples) of a Pipeline that captures changes reads each table as it is now, a few pages of
it. It creates, reads and moves no slot and no saved position, and the changes are left for the next run.

## Related

- [Delivery guarantees](delivery-guarantees.md) says what a commit makes visible and where duplicates can appear.
- [SQL Server destination](destinations/mssql.md) and [MySQL destination](destinations/mysql.md) describe the destinations that take change records.
