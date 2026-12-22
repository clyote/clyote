# MySQL source

The `mysql` source type reads tables of a MySQL database. A stream with a `cursor_field` can run `incremental`; with `replication_method: cdc` it reads the binlog instead. How the cursor column is read: [database cursor columns](README.md#cursor-columns-of-database-sources).

- [Change capture](../change-capture.md): what MySQL needs for the binlog and what it refuses.
- [MySQL destination](../destinations/mysql.md): the destination that takes change records.
- [Source types](../../compatibility/native-source-families.md): the support boundary and the evidence.

## At a glance

| Fact | mysql |
|---|---|
| Status | Tested. Change capture is Experimental. |
| Cargo feature | `mysql` |
| Sync modes | `full_refresh`; `incremental` when the stream declares a `cursor_field` (or uses change capture). |
| Change capture | Yes. `replication_method: cdc`, by the binlog (`binlog_format=ROW`, `binlog_row_image=FULL`). Experimental. |
| What a stream is | One table. |
| Required settings | `host`, `database`, `username`. |
| Against a real server | The CI tests run the `clyote` executable against a MySQL 8.4 server: whole tables, a `cursor_field` stream and change capture. Not run against a managed service. |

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

To go on after a refusal, run `clyote reset state <pipeline> --stream <stream>`: the next run takes
a new snapshot.

Two limits:

- With `MINIMAL` the columns are compared at two runs. A change that was made and undone between
  them, and that keeps the number of values in a row (two columns swapped and swapped back), is not
  seen.
- A position written by an earlier version does not hold the columns. On the first run after an
  upgrade the types are not compared, and with `MINIMAL` only the number of values of a row is
  checked against the number of columns. Make no change to the table between the last run of the
  earlier version and that run.

## Column selection

A stream of the Pipeline can list the columns to read with `columns: [...]`. The list is checked
against the declared schema (`CLY-COLUMNS-UNKNOWN`, `CLY-COLUMNS-KEY-OMITTED`,
`CLY-COLUMNS-INVALID`), the output carries only the listed columns, and the output contract is
unchanged. See [Column selection](postgres.md#column-selection) for the rules and for what the
destination does with a column that is no longer listed.
