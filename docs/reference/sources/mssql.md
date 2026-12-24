# SQL Server source

The `mssql` source type reads tables of a SQL Server database. A stream with a `cursor_field` can run `incremental`; with `replication_method: cdc` it reads Change Tracking. How the cursor column is read: [database cursor columns](README.md#cursor-columns-of-database-sources).

- [Change capture](../change-capture.md): what SQL Server needs for Change Tracking.
- [SQL Server destination](../destinations/mssql.md).
- [Source types](../../compatibility/native-source-families.md): the support boundary and the evidence.

## At a glance

| Fact | mssql |
|---|---|
| Status | Experimental. |
| Cargo feature | `mssql` (in the `clyote` executable by default) |
| Sync modes | `full_refresh`; `incremental` when the stream declares a `cursor_field` (or uses change capture). |
| Change capture | Yes. `replication_method: cdc`, by Change Tracking (with `ALLOW_SNAPSHOT_ISOLATION` on). Experimental. |
| What a stream is | One table. |
| Required settings | `host`, `database`. |
| Against a real server | The CI tests run the `clyote` executable against a SQL Server 2022 server: whole tables, a `cursor_field` stream and Change Tracking capture. Not run against a managed service. |

## Values

- **`decimal` and `numeric`** are numbers with every digit the server sends, the zeros of the scale included. `money` and `smallmoney` are decimals with four places, and exact.
- **`datetime`** counts in steps of 1/300 of a second, and is written as the server shows it, rounded to .000, .003 or .007.

This holds for a read of the table and for change capture.

## Column selection

A stream of the Pipeline can list the columns to read with `columns: [...]`. The list is checked
against the declared schema (`CLY-COLUMNS-UNKNOWN`, `CLY-COLUMNS-KEY-OMITTED`,
`CLY-COLUMNS-INVALID`), the output carries only the listed columns, and the output contract is
unchanged. See [Column selection](postgres.md#column-selection) for the rules and for what the
destination does with a column that is no longer listed.
