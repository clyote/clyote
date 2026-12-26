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
the command stops with `CLY-DUCKDB-PATH-ELSEWHERE` and names both places.

The source reads this file, its write-ahead log and the folder `<file>.tmp` for what does not fit in memory,
and nothing else. A view that reads another file, for example with `read_parquet`, `read_csv` or `read_text`, is
refused with `CLY-DUCKDB-SOURCE-EXTERNAL-FILE`, also in a file from somebody else that was made to copy files of
this machine to the destination. The `http_proxy` settings of the database are emptied too, so that no view copies
the proxy of this machine, and its password, into the rows.

To read views over Parquet or CSV files, set `external_files: true`. The database can then read every file the
account of the run can read, so set it only for a file you trust:

```yaml
extract:
  source:
    manifest: warehouse
    config:
      path: warehouse.duckdb
      external_files: true
```

## Values

| Type in DuckDB | In the record |
|---|---|
| `BOOLEAN`, integers up to `UBIGINT`, `FLOAT`, `DOUBLE` | Boolean or number. |
| `HUGEINT`, `UHUGEINT` | A number while it fits 64 bits with a sign, otherwise its digits as text. |
| `DECIMAL` | A number with every digit of the column, up to 38. |
| `DATE`, `TIME`, `TIMESTAMP` | Text. A timestamp is written in UTC and keeps microseconds: the rest of a `TIMESTAMP_NS` is cut. Read a view with `CAST(… AS VARCHAR)` to keep it. |
| `INTERVAL` | ISO 8601 text such as `P1M2DT3.004S`. Each part has its own sign, and zero is `PT0S`. |
| `VARCHAR`, `UUID`, `JSON` | Text. |
| `ENUM` | Its label. |
| `LIST`, `ARRAY`, `STRUCT`, `MAP`, `UNION` | JSON as text. A map is an object when its keys are text, otherwise a list of `{"key": …, "value": …}`; an empty map is `{}`. A union is the value it holds. |
| `BLOB`, `GEOMETRY` | Base64. |
| `BIT`, `BIGNUM` | Base64 of the bytes DuckDB stores. Cast them in a view to read them as text. |

A number or a date that JSON cannot hold, such as `NaN` or an infinite date, is null and counted.

A selected column of the type `TIME WITH TIME ZONE` or `TIME_NS`, or with a `UHUGEINT` inside another type, stops the
run with `CLY-DUCKDB-COLUMN-TYPE-UNSUPPORTED`. Leave it out with `columns`, or read a view with `CAST(… AS VARCHAR)`.

## Column selection

A stream of the Pipeline can list the columns to read with `columns: [...]`. The list is checked
against the declared schema (`CLY-COLUMNS-UNKNOWN`, `CLY-COLUMNS-KEY-OMITTED`,
`CLY-COLUMNS-INVALID`), the output carries only the listed columns, and the output contract is
unchanged. See [Column selection](postgres.md#column-selection) for the rules and for what the
destination does with a column that is no longer listed. A listed column the table does not
have is named when the read starts (`CLY-COLUMNS-UNKNOWN`). Any other read DuckDB refuses is
`CLY-DUCKDB-SOURCE-QUERY-FAILED`, without its message, which may hold data.
