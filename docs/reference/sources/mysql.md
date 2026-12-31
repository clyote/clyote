# MySQL source

The `mysql` source type reads tables of a MySQL database. A stream with a `cursor_field` can run `incremental`; with `replication_method: cdc` it reads the binlog instead. How the cursor column is read: [database cursor columns](README.md#cursor-columns-of-database-sources).

- [Change capture](../change-capture.md): what MySQL needs for the binlog and what it refuses.
- [MySQL destination](../destinations/mysql.md): the destination that takes change records.
- [Source types](../../compatibility/native-source-families.md): the support boundary and the evidence.

## At a glance

| Fact | mysql |
|---|---|
| Status | Tested. Change capture is Experimental. |
| Cargo feature | `mysql` (in the `clyote` executable by default) |
| Sync modes | `full_refresh`; `incremental` when the stream declares a `cursor_field` (or uses change capture). |
| Change capture | Yes. `replication_method: cdc`, by the binlog (`binlog_format=ROW`, `binlog_row_image=FULL`). Experimental. |
| What a stream is | One table. |
| Required settings | `host`, `database`, `username`. |
| Against a real server | The CI tests run the `clyote` executable against a MySQL 8.4 server: whole tables, a `cursor_field` stream and change capture. Not run against a managed service. |

## Values

- **`decimal`** is a number with every digit the server sends, the zeros of its scale included (`19.50`).
- **`datetime`, `timestamp` and `date`** with a month or a day of zero (`0000-00-00`, `2026-05-00`), or a day that its month does not have, are null in the result, because no destination takes them. The run counts them by column and warns.
- **Text in change capture** is read in the character set of its column: `utf8mb4`, `utf8mb3` (`utf8`), `ascii` and `latin1`. A column in another one is refused with `CLY-MYSQL-CDC-CHARSET`, by `check` and by `run`: convert the column, or leave it out with [`columns`](#column-selection). A read of the table without change capture takes every character set, because the server converts the text.
- **`json` in change capture** is the document as a read of the table gives it. A decimal, a date or a time inside it keeps its form.
- **Invisible columns** are read by change capture, in the first copy and in the changes.

## When the table changes

This is about change capture. The binlog holds the values of a row by position, as the table was
when the row was written, so an `ALTER TABLE` between two runs can leave a value without a certain
column. Clyote never writes a value under another column: it refuses the run with
`CLY-SOURCE-CDC-COLUMNS-CHANGED`, which names the table and the columns, and keeps the position.

What the server writes beside each row decides what passes. `binlog_row_metadata` is `MINIMAL` by
default; `FULL` adds the column names, and it applies to rows written after it is set.

| Change since the last run, for a row written before it | `MINIMAL` | `FULL` |
|---|---|---|
| Columns added after the last column | Passes; the row has null in them. | Passes; the row has null in them. |
| A column added before the last column | Refused. | Passes; the row has null in it. |
| A column dropped | Refused. | Passes; its value is left out. |
| A column renamed, or one dropped and another added | Refused. | Refused. |
| Columns in another order | Refused. | Passes. |
| Labels added at the end of an `enum` or a `set` | Passes. | Passes. |
| `enum` or `set` labels removed or moved, or a column changed to or from `tinyint(1)`, `decimal`, `timestamp`, `date`, `year`, `bit`, a binary or a geometry type | Refused. | Refused. |

A refusal comes with the first row of the table that cannot be placed; a run that reads no row of
the table passes. A change made while a run reads the log also ends the run without a new position.

To go on after a refusal, run `clyote reset state pipeline <pipeline>.<stream>`: the next run takes
a new snapshot. It sends no delete for the rows deleted in between: see
[what a reset does not send](#what-a-reset-does-not-send).

One limit: with `MINIMAL` the columns are compared at two runs. A change that was made and undone between
them, and that keeps the number of values in a row (two columns swapped and swapped back), is not seen.

## A change the run cannot take

This is about change capture. The position a run saves is the end of the last complete transaction
it read, and it never passes a change that was not delivered. A `TRUNCATE TABLE` of the table is
delivered as a marker row with `_clyote_cdc_op` set to `t`, as PostgreSQL does. A run stops with
`CLY-SOURCE-CDC-LOG-UNREADABLE`, and keeps the position, when:

- an event of the binlog cannot be decoded, or is of a type this version does not read and the
  server does not mark as ignorable;
- a row event has no table map, so its table is unknown;
- a compressed transaction (`binlog_transaction_compression=ON`, a setting each session can turn
  on) does not unpack;
- a statement may have changed the table with no row event. That is an `INSERT`, `UPDATE`,
  `DELETE`, `REPLACE` or `LOAD DATA` of a session with `binlog_format=STATEMENT` or `MIXED`; a
  `DROP TABLE`, `DROP DATABASE` or `RENAME TABLE`; an `ALTER TABLE` that renames the table, drops,
  truncates or exchanges a partition, or discards or imports a tablespace; and a stored function
  logged as a `SELECT` in the database of the table;
- the server cannot send its binlog from the saved position (error 1236): the file was purged or
  the log was reset.

To go on, run `clyote reset state pipeline <pipeline>.<stream>`: the next run takes a new snapshot.
It sends no delete for the rows deleted in between: see [what a reset does not send](#what-a-reset-does-not-send).

A compressed transaction that unpacks to more than 512 MiB, or than `limits.max_total_bytes` where that is more,
stops the run with `CLY-RUN-BUDGET` and keeps the position. The message gives its size: raise the limit above it and run
again. No reset is needed. The limit takes 16 GiB at most: to go past a larger transaction, reset the stream as above.
All the changes of the transaction count, those of other tables too. The MySQL driver unpacks a transaction before
Clyote can read its size, so the machine needs the memory for the largest one.

The server also answers 1236 when a second reader connects with the same `server_id`, 1001 unless set. Give each capture
pipeline its own, and then run again: no reset is needed.

Statements are told apart by their first words and the names they hold, so a statement that only
may concern the table is refused too. Four changes are not seen:

- a change a session with statement logging makes through a view, or a trigger of another table;
- rows that a foreign key changes by `ON DELETE CASCADE`, `ON UPDATE CASCADE` or `SET NULL`: the
  server does not write them to the binlog;
- changes the server leaves out of the binlog: `sql_log_bin=0`, `binlog-do-db` and
  `binlog-ignore-db`;
- after `RESET BINARY LOGS AND GTIDS`, or a move to another server, a saved position can name a
  point of another log. Reset the stream then.

The rows of an XA transaction are delivered when it is prepared, also when it is rolled back later.

### What a reset does not send

The snapshot that follows a reset holds the rows that exist when it is taken. The changes between the saved position
and the snapshot are not read, so a row deleted in that span gets no row with `_clyote_cdc_op` set to `d`, and what the
destination has of it stays as it was. After the run that follows a reset, compare the keys of the table with the
keys whose newest row in the destination is not a `d`, and handle there the ones the table no longer has. An `append`
table keeps the older rows of a key, so its newest row says whether the key is still there.

## Column selection

A stream of the Pipeline can list the columns to read with `columns: [...]`. The list is checked
against the declared schema (`CLY-COLUMNS-UNKNOWN`, `CLY-COLUMNS-KEY-OMITTED`,
`CLY-COLUMNS-INVALID`), the output carries only the listed columns, and the output contract is
unchanged. See [Column selection](postgres.md#column-selection) for the rules and for what the
destination does with a column that is no longer listed.
