# DuckDB source

The `duckdb` source type reads tables of a DuckDB database file. DuckDB neither downloads nor loads an extension: a view that needs one that the library does not hold, such as `httpfs` or `spatial`, fails. A stream with a `cursor_field` can run `incremental`. The cursor column holds integers; `cursor_kind: datetime` is refused with `CLY-DUCKDB-CURSOR-KIND-INVALID` ([database cursor columns](README.md#cursor-columns-of-database-sources)).

- [DuckDB destination](../destinations/duckdb.md).
- [Source types](../../compatibility/native-source-families.md): the support boundary and the evidence.
- [Build features](../../operations/build-features.md#duckdb-in-the-release): DuckDB in the release, and the library a build of your own links.

## At a glance

| Fact | duckdb |
|---|---|
| Status | Tested. |
| Cargo feature | `duckdb` (in the release archives and images; not in a default build from source) |
| Sync modes | `full_refresh`; `incremental` when the stream declares a `cursor_field`. |
| Change capture | No. |
| What a stream is | One table of a DuckDB file. |
| Required settings | `path`. |
| Against a real server | Runs against a DuckDB file with the pinned library. No service is involved. |

## The database file

`source.config.path` names the file. A relative path is read from the folder of the Pipeline file, as the
[destination's](../destinations/duckdb.md#the-database-file) is, so a command reads the same database from whatever
folder it runs. When no file is at the path beside the Pipeline and one is at the same path of the current folder,
where releases before 0.3.2 looked, the command stops with `CLY-DUCKDB-PATH-ELSEWHERE` and names both places.

## Values

A `DECIMAL` is a number with every digit of the column, up to 38.

## Column selection

A stream of the Pipeline can list the columns to read with `columns: [...]`. The list is checked
against the declared schema (`CLY-COLUMNS-UNKNOWN`, `CLY-COLUMNS-KEY-OMITTED`,
`CLY-COLUMNS-INVALID`), the output carries only the listed columns, and the output contract is
unchanged. See [Column selection](postgres.md#column-selection) for the rules and for what the
destination does with a column that is no longer listed.
