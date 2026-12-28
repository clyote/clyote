# How a record becomes columns

`record_as`, in the `destination` block of a Pipeline, says which columns the table of each stream has. It takes `json`, `fields` or `flat`. Without the key it is `fields`.

```yaml
extract:
  destination:
    manifest: postgres
    record_as: flat        # json | fields | flat. Without the key: fields
    config: {host: db.example.com, database: sales, username: loader}
    secrets: {password_secret: env:DB_PASSWORD}
```

It stands beside `config` and `secrets`, not inside them. One value serves every stream of the Pipeline.

## The three values

The API sends this record. The stream `orders` has the primary key `id` and the cursor `updated_at`.

```json
{"id": 7, "updated_at": "2026-01-01T00:00:00Z", "customer": {"name": "Ana", "address": {"city": "Recife"}}, "items": [1, 2]}
```

| `record_as` | Columns of the table `orders` | Choose it when |
| --- | --- | --- |
| `json` | `id`, `updated_at` | You read the record as JSON and want a table whose columns never change with the source. |
| `fields` (default) | `id`, `updated_at`, `customer`, `items` | You want one column for each field. |
| `flat` | `id`, `updated_at`, `customer_name`, `customer_address_city`, `items` | You want to query what is inside an object as a column. |

Beside these, every table has the five control columns and `_clyote_record_json` of the [output contract](output-contract.md), which holds the whole record. What each value writes for this record:

| Column | `json` | `fields` | `flat` |
| --- | --- | --- | --- |
| `id` | `7` | `7` | `7` |
| `updated_at` | `2026-01-01T00:00:00Z` | `2026-01-01T00:00:00Z` | `2026-01-01T00:00:00Z` |
| `customer` | no column | `{"name": "Ana", "address": {"city": "Recife"}}` as JSON | no column |
| `customer_name` | no column | no column | `Ana` |
| `customer_address_city` | no column | no column | `Recife` |
| `items` | no column | `[1, 2]` as JSON | `[1, 2]` as JSON |
| `_clyote_record_json` | the whole record | the whole record | the whole record |

`_clyote_record_json` and the row id are byte for byte the same with the three values.

## Keys and cursors are always columns

The top-level fields that the primary key and the cursor name are columns with every value, as they are with `fields`. `json` keeps them and `flat` never opens them: a key such as `["customer", "id"]` keeps `customer` as one JSON column. Deduplication and [repair](repair.md) need those columns, and a table does not change its columns when you change its write mode. A stream with neither has, with `json`, only the control columns and `_clyote_record_json`.

With `json`, the columns of the keys and cursors come from the schema, and a stream does not need one for its other fields. A key or cursor that no schema declares has no column, and `clyote validate` warns: `append` and `overwrite` run, but the deduplicating write modes and [repair](repair.md) need that column. Declare it in the schema of the stream.

## What `flat` opens

The columns come from the schema of the stream, not from the records.

- **An object with declared `properties` is opened**, also when it can be `null` or is written with a local `$ref`. Each field inside it becomes a column named by the parts joined with `_`: `customer_address_city`.
- **These stay one JSON column:** a list; an object with no declared `properties`; a value that can be an object or something else; an `allOf`; an object with a field that says no type or several (opening it could make a run fail that `fields` accepts); and what lies below the fifth level (in `a.b.c.d.e`, an object `e` stays JSON).
- **An inner field the schema does not declare** is in `_clyote_record_json` only, as for a top-level field.
- **An object that is `null`, missing or a text in one record** gives `null` in its columns of that row. The value is in `_clyote_record_json`.
- **An opened column is never required**, whatever the object says.
- **Types.** A column has the type its schema gives the field. A date inside an object is text unless its schema says `format: date-time` or `format: date`: `clyote detect schema source` writes no date format inside an object.
- **Nothing to open.** With no declared object, `flat` gives the table of `fields`, and `clyote validate` says so.

[`protect`](../operations/personal-data.md#protect-a-field-before-it-is-written) applies before the columns are chosen: `customer.email: hash` gives `customer_email` with the hash, and `drop` gives no column. [Data-quality checks](quality-checks.md) read a field by its path in the record or by its column name. For [`schema_drift.undeclared`](schema-drift.md#undeclared-fields), an opened object counts as declared.

### Names

A name is never shortened and never changed. `clyote validate` refuses two fields that give one column name, such as `customer.id` and `customer_id`, also when only upper case differs, and names both. It also refuses a name longer than the destination takes, and an opened column whose name starts with `_clyote_`, which Clyote keeps for its own columns. Leave one of the fields out of the schema of the stream, or use `record_as: fields`. A field left out of the schema is still in `_clyote_record_json`.

| Destination | Longest opened column name, in bytes |
| --- | --- |
| `postgres` | 63 |
| `mysql` | 64 |
| `redshift` | 127 |
| `mssql` | 128 |
| `local`, `gcs`, `s3`, `azure_blob`, `duckdb`, `snowflake`, `databricks`, `clickhouse` | 255 |
| `bigquery` | 300 |
| `sheets` | no limit declared |

`clyote show destination <name> --json` shows the values and the limit of a destination, under `record_as`.

## What `validate` refuses

| Case | Code |
| --- | --- |
| A value other than `json`, `fields` and `flat` | `CLY-RECORD-AS-INVALID` |
| `json` or `flat` with `kafka`, `pubsub` or `devnull`: a message holds the whole record | `CLY-RECORD-AS-UNSUPPORTED` |
| `json` or `flat` with a `view` source: the table it reads has its columns already. Set `record_as` in the Pipeline that writes it | `CLY-RECORD-AS-UNSUPPORTED` |
| `flat` with a `files`, `duckdb` or `mssql` source: it gives an object as text, so there is nothing to open. `fields` and `json` work | `CLY-RECORD-AS-UNSUPPORTED` |
| Two fields that give one column name, or an opened field that gives a `_clyote_` name | `CLY-RECORD-AS-NAME-TAKEN` |
| A column name longer than the destination takes | `CLY-RECORD-AS-NAME-TOO-LONG` |
| `json` when the streams of a destination with one schema give a key column types that one column cannot hold | `CLY-DESTINATION-SCHEMA-INCOMPATIBLE` |
| `json` with `schema_drift.undeclared: warn` or `refuse`: only the keys have columns | `CLY-SCHEMA-DRIFT-POLICY-UNSUPPORTED` |

`record_as` is also refused inside `destination.config` or `destination.secrets`, and in the `destination` of a [transform](../operations/transform.md) or [enrich](../operations/enrich.md) stage, whose tables declare their own columns.

## Change the value on a table with data

The cursor and `_clyote_record_json` do not change. The columns do, and the next run treats that as a change of the schema, which the [`schema_drift` policy](schema-drift.md) of the stream judges. With the default policy:

| Change | What the run sees | Result |
| --- | --- | --- |
| `fields` to `json` | columns removed | `local`, `gcs`, `s3`, `azure_blob`, `postgres`, `mysql`, `duckdb`, `snowflake` and `databricks`: the old columns stay and are `null` in new rows. `mssql`, `bigquery`, `redshift`, `clickhouse`, `sheets` and Iceberg: the run is refused. |
| `json` to `fields` or `flat` | columns added | The columns are added and are `null` in old rows. Refused on `redshift`, `clickhouse` and `sheets`, and where a new column is required. |
| `fields` to `flat` | `customer` removed, `customer_*` added | Both rows above. |
| Any change with `overwrite` on an object store | not compared | The run writes the new table. |

Old rows are not rewritten. You can fill their new columns from `_clyote_record_json` with SQL. For one table with only the new columns, write to a new one: give `output` another `table_prefix` (databases and warehouses) or another `prefix` (object stores), and read the stream again with `clyote reset state pipeline <pipeline>.<stream> --yes`.

With `json` or `flat` on an object store, `clyote repair pipeline --dedup when_changed` compares `_clyote_record_json` instead of the columns, so a change in a field that has no column, or an opened one, is seen. A database or warehouse destination compares it whatever `record_as` says. So after a change to `json` or `flat`, and after any change on a database, `when_changed` writes nothing for a record that did not change and fills no column: use `--dedup replace`. The record is compared as text: the same instant written another way counts as a change.

## `record_as`, `flatten` and `flatten_object`

[`flatten` and `flatten_object`](native-manifest-coverage.md), under `transformations` of a manifest, belong to the source and change the record itself, so `_clyote_record_json` changes too. `flatten` joins names with `.` and opens lists by position, and the author writes the flat schema by hand. `record_as` belongs to the destination, follows the schema and leaves the record as it is.

To choose the columns of your table, use `record_as`. Use `flatten` or `flatten_object` only when the source must give another record to everyone, for example when a key is inside an object.

## Commands

- `clyote create pipeline` takes `--record-as json|fields|flat`. At a terminal it asks after the destination question, and writes no key for `fields`.
- `clyote validate` adds one line for each stream with `json` or `flat`, such as `orders: record as flat, 5 columns, 2 objects opened`. `--json` has the same under `record_as`.
- The MCP tool `create_pipeline` takes `record_as`.
- A run sets `clyote.destination.record_as` on its [trace span](../operations/observability.md#traces).
- [Transform and enrich stages](../operations/transform.md) read the columns that were written: after `flat`, a SQL file selects `customer_name`; after `json`, it reads `_clyote_record_json` and the keys.

## What was tried

Runs that read the tables back cover a local directory, a DuckDB file, servers of PostgreSQL, MySQL, SQL Server and ClickHouse, and emulators of Cloud Storage, S3 and Azure Blob Storage. `json` and `flat` have not been run against the live object stores, BigQuery, Snowflake, Redshift, Databricks or Sheets.
