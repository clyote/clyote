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

## Column selection

A stream of the Pipeline can list the columns to read with `columns: [...]`. The list is checked
against the declared schema (`CLY-COLUMNS-UNKNOWN`, `CLY-COLUMNS-KEY-OMITTED`,
`CLY-COLUMNS-INVALID`), the output carries only the listed columns, and the output contract is
unchanged. See [Column selection](postgres.md#column-selection) for the rules and for what the
destination does with a column that is no longer listed.
