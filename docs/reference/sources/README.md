# Source types

One page per source type. Each page opens with the same fact table. The legend is the one of the [README](../../../README.md#what-is-supported): **Evidence** says what the tests ran against (**Tested**: the real engine or service; **Emulator-tested**: a local emulator only; **Stand-ins only**: recording transports or loopback fakes), and **Stability** says whether the source may change (**Stable** or **Experimental**).

Incremental reads need a cursor: a stream declares a `cursor_field` ([database cursor columns](#cursor-columns-of-database-sources)), or a database source reads its change log with `replication_method: cdc` ([change capture](../change-capture.md)).

| Type | Reads | Sync modes | Change capture | Status | Feature |
|---|---|---|---|---|---|
| [`api`](api.md) | An HTTP API described by a manifest | `full_refresh`, `incremental` (cursor) | none | Tested | `http` |
| [`gtfs-realtime`](gtfs-realtime.md) | GTFS Realtime feeds (vehicle positions, trip updates, alerts); an `api` manifest, not shipped: `clyote create manifest gtfs-realtime --from-registry` | `full_refresh`, `incremental` (header time) | none | Experimental | `protobuf` |
| [`postgres`](postgres.md) | Tables | `full_refresh`, `incremental` (cursor) | logical replication: Experimental | Tested | `postgres` |
| [`mysql`](mysql.md) | Tables | `full_refresh`, `incremental` (cursor) | binlog: Experimental | Tested | `mysql` |
| [`mssql`](mssql.md) | Tables | `full_refresh`, `incremental` (cursor) | Change Tracking: Experimental | Experimental | `mssql` |
| [`bigquery`](bigquery.md) | Tables | `full_refresh`, `incremental` (cursor) | `CHANGES()`: Experimental | Experimental | `bigquery` |
| [`duckdb`](duckdb.md) | Tables of a DuckDB file | `full_refresh`, `incremental` (cursor) | none | Tested | `duckdb` |
| [`sheets`](sheets.md) | One spreadsheet, one stream per tab, read-only | `full_refresh` | none | Experimental | `sheets` |
| [`files`](files.md) | Parquet, CSV, JSON, JSONL, Avro, ORC and Excel objects under a local directory, `gs://`, `s3://` or `az://` prefix | `full_refresh`, `incremental` | none | Tested (a local directory, `gs://`); `s3://` and `az://` against emulators only | `files`, with `gcs`, `s3` or `azure` for a store |
| [`view`](view.md) | Another pipeline's committed view; read by a transform stage | `incremental` | none | Tested | `view` |

**What a build reads.** The release archives and images read every type on this page. A default build from source reads all of them but `duckdb`, which is a Cargo feature of its own, and a build without a feature refuses a Pipeline that uses the type with `CLY-TYPE-NOT-COMPILED` ([build features](../../operations/build-features.md)). A slim build without the transform and enrich stages also leaves out `files` and `view`. `view` is read only by the stages that `clyote run` runs.

## Cursor columns of database sources

A database stream that reads only new or updated rows names a column of its table:

```yaml
streams:
  - name: orders
    namespace: public
    sync_mode: incremental
    cursor_field: updated_at
    cursor_kind: datetime      # leave the line out when the column holds integers
    primary_key:
      - id
```

`clyote create pipeline --cursor orders=updated_at` writes these lines ([CLI reference](../cli.md#clyote-create-pipeline)). It takes the kind and the key from the table when it can read it. A manifest that declares its own `streams` says `cursor_field` and `cursor_kind` there instead.

| Source | Integer cursor | Date cursor (`cursor_kind: datetime`) |
|---|---|---|
| `postgres` | `int2`, `int4`, `int8` | `date`, `timestamp`, `timestamptz` |
| `mysql` | `tinyint` to `bigint`, `year` | `date`, `datetime`, `timestamp` |
| `mssql` | `tinyint`, `smallint`, `int`, `bigint` | `date`, `datetime`, `smalldatetime`, `datetime2`, `datetimeoffset` |
| `bigquery` | `INTEGER` | `DATE`, `DATETIME`, `TIMESTAMP` |
| `duckdb` | integers | not supported |

The kind is written because Clyote compares the saved state with the Pipeline before it connects. A kind that does not fit the column is refused by `check`, and by a run before it reads a row, with `CLY-SOURCE-CURSOR-NEEDS-DATETIME` or `CLY-SOURCE-CURSOR-NEEDS-INCREMENTING`, which name the line to add or remove.

**Integer cursors** read `cursor > committed`. A row that arrives later with a value at or below the committed one is never read, so the column must grow with every change.

**Date cursors** read `cursor >= committed`: a row written later with the same date as the last one read is not lost. The rows the last run delivered at that instant are read again and left out. They are recognised by their whole content, so a row that changed twice within one tick of the column (a MySQL `DATETIME` holds whole seconds) is delivered again. Up to 256 different rows of one instant are remembered; when more rows share it, the next run delivers all of them again. An updated row is delivered as a new version: `append` keeps every version, and `append_deduped` keeps one row for each key, the one read last. Deleted rows are not seen.

`append_deduped` needs `primary_key` on the stream, and the key columns declared in `output.schema`, because the write finds a key among typed columns only. `create pipeline --write-mode append_deduped` writes both:

```yaml
output:
  write_mode: append_deduped
  schema:
    type: object
    properties:
      id:
        type:
          - integer
          - "null"
```

**Time zones and precision.** A value without a time zone (`timestamp`, `datetime`, `datetime2`, BigQuery `DATETIME`) is taken as it is written and saved as if it were UTC; it is compared with the column in the same way, so the zone of the server does not move rows. A value with a zone is saved in UTC, and the MySQL session runs in UTC. State keeps microseconds: a `datetime2(7)` value is read again from its microsecond, and the rows already delivered are left out.

**NULL.** A comparison never matches NULL, so a cursor would silently leave such rows out. Every incremental run counts them first and refuses with `CLY-SOURCE-CURSOR-NULL` and the number of rows. Read the table whole, read a view that fills the column (`COALESCE(updated_at, created_at) AS updated_at`), or fill the column in the database. The count reads the table unless the column is `NOT NULL`, or the database can answer it from an index.

**A limit of every cursor.** A transaction that commits after a run, with a date (or number) older than the committed one, is not seen by any later run. This happens with long transactions and with a column filled by the application. When that matters, use [change capture](../change-capture.md), which follows the order of commits, or read the table whole.

**SQL Server without row versioning.** When `READ_COMMITTED_SNAPSHOT` is off, which is the default of an installed server, a read sees each row at its own moment. A row that another transaction updates while the read goes on can be missed, and the cursor can pass it. Turn the option on for the database (`ALTER DATABASE shop SET READ_COMMITTED_SNAPSHOT ON`), or read when nothing writes.

**Memory.** PostgreSQL tables are read a row at a time. MySQL and SQL Server hold the rows that a run asks for in memory before they are written, and so does the first snapshot of change capture in all three, so a large table needs memory for all of them. Select fewer columns, or read views that each hold a part of the table.

Put an index on the cursor column of a large table: the bound is sent with the type of the column, so the database can use it.

## Read only some rows

`where` on a stream reads only the rows of a table that one condition keeps. PostgreSQL, MySQL, SQL Server, BigQuery and DuckDB take it, with `replication_method: standard`:

```yaml
extract:
  streams:
    - name: orders
      sync_mode: incremental
      where: status <> 'draft' AND country IN ('BR', 'PT')
```

The database runs the condition, in every read of the stream, so the other rows never leave it. `clyote check` tries the condition without reading rows, and finds a column that does not exist (`CLY-WHERE-REFUSED-BY-SOURCE`).

**What you can write.** One condition in the SQL of the source: column names, values, comparisons, `AND`, `OR`, `NOT`, `IN`, `BETWEEN`, `LIKE`, `IS NULL`, `CASE`, `CAST` and a short list of plain functions, such as `lower`, `coalesce` and `now`. Text goes in single quotes. A subquery, a second statement, a comment, a placeholder, a backslash and a `table.column` name are refused with `CLY-WHERE-INVALID`, and the message names the rule. For more than that, read from a view.

**With a cursor.** An incremental stream does not go back. A row that starts to match after the cursor passed it is not read, so if the condition is on a column that changes, use a cursor that moves with it, such as `updated_at`. After you change `where`, reset the state of the stream to read the older rows: `clyote reset state orders.orders`. A run that resumes a cursor under a `where` prints this as a warning.

**Rows already written.** A row that stops matching is not read again, and is not removed from the destination: only a write that replaces the table (`write_mode: overwrite`) leaves it out.

**Where it does not apply.** Change capture refuses `where`, because a row that stops matching would look unchanged. An API and files refuse it too (`CLY-WHERE-UNSUPPORTED`): use the parameters of the manifest, or a `transform` stage.

`clyote show pipeline` and `clyote run --plan` print the condition. Logs, run records and the data do not hold it. With PostgreSQL and MySQL, a run with a `where` also reads in a session that cannot write.

## Samples of a table

`clyote sample` reads `--pages` pages of 512 rows of each stream of a database source, and asks the database for no more than that. It ends with success. With `--json`, `incomplete_sampling` says that a table holds more rows. `sample --all` reads every row, under the limits of the Pipeline.

## Ready-made APIs

These APIs come with the binary, and `clyote create pipeline <name> --source <id>` starts from their manifest. They are all of the `api` type. **Experimental** means not proven against the live service, above all the signing in with a real account; `clyote show manifest <id>` says what a manifest reads and what it asks for.

| Id | Reads | Sign-in | Stability |
|---|---|---|---|
| [`github`](../../../sources/github/README.md) | Repositories, issues, pull requests, commits, releases | none, or a token | Experimental |
| [`google-ads`](../../../sources/google-ads/README.md) | Account, campaigns, ad groups, ads, daily numbers by campaign and ad group | service account key | Experimental |
| [`google-analytics`](../../../sources/google-analytics/README.md) | Six daily reports of one Google Analytics 4 property | service account key | Experimental |
| [`hubspot`](../../../sources/hubspot/README.md) | Contacts, companies, deals, owners | service key | Experimental |
| [`jira`](../../../sources/jira/README.md) | Issues, projects, users, fields, statuses (Jira Cloud) | e-mail and API token | Experimental |
| [`meta-ads`](../../../sources/meta-ads/README.md) | Campaigns, ad sets, ads, ad creatives, daily insights by ad | system user access token | Experimental |
| [`notion`](../../../sources/notion/README.md) | Data source rows, pages, data sources, users | connection token | Experimental |
| [`pokeapi`](../../../sources/pokeapi/README.md) | The public list of Pokémon | none | Stable |
| [`salesforce`](../../../sources/salesforce/README.md) | Accounts, contacts, leads, opportunities, cases, users | OAuth client credentials | Experimental |
| [`shopify`](../../../sources/shopify/README.md) | Orders, customers, products, variants, inventory items, locations | OAuth client credentials, or an access token | Experimental |
| [`slack`](../../../sources/slack/README.md) | Channels, users, channel messages | bot token | Experimental |
| [`stripe`](../../../sources/stripe/README.md) | Customers, charges, invoices, subscriptions, refunds | secret API key | Experimental |
| [`zendesk`](../../../sources/zendesk/README.md) | Tickets, users, organizations, ticket metrics, satisfaction ratings | OAuth client credentials | Experimental |

## Versions of the official manifests

An official manifest (`kind: manifest`) is published in versions, and each published version is immutable. The version of a manifest moves independently of the version of Clyote: a new Clyote release does not change a manifest, and a new manifest version needs no release.

The published versions are served by the public repository `clyote/clyote-sources`, which holds `index.json` and `<id>/<version>/` at its root; its `CONTRIBUTING.md` says how to add an API. The `sources/` folder of the Clyote repository holds the versions of its own official manifests, byte for byte the same: the binary and its tests read them.

```text
sources/
  index.json                    every published version of every versioned id
  <id>/
    README.md                   the versions and what changed in each
    <x.y.z>/manifest.yaml       one published version; never edited after it is published
    <x.y.z>/<sidecar>           the other files of that version, if the manifest needs any
```

`sources/index.json` lists, for each id, its versions with `version`, `min_clyote` (the oldest Clyote that supports it), `date` and `files`: every file of the version as `path` (`<id>/<version>/<name>`, relative to `sources/`) and its own `sha256` (of the bytes of the file). `manifest.yaml` is always one of them. The Gate fails when the index and the files disagree, when a version is listed twice, when a version is not `x.y.z`, when a version folder holds a file the index does not list (or the index lists one that is missing), or when a version published on the base branch was changed or removed. To change a manifest, add a new version folder and a new entry; do not edit a published file. Put the same files and the same entry in `clyote/clyote-sources`.

`min_clyote` is set by whoever publishes the version, to the first Clyote release whose manifest schema accepts every field the manifest uses, and it is checked: `core/core/tests/schema_snapshot.rs` validates the manifest of each entry against `clyote-manifest.schema.json` as that release published it (the snapshots live in `core/core/tests/golden/schema-snapshot/<release>/`, see [release](../../operations/release.md#snapshot-the-schemas-of-the-release)) and fails when the schema refuses it, when the release has no snapshot and is older than the first one, or when the release does not exist yet. A manifest that adds a field in the working tree must name the release that adds it, or one after it. The check reads the schema only: a value the schema accepts and an older loader refused is not seen, so read the CHANGELOG of the releases between the old and the new `min_clyote`.

What a published version means is pinned too: `core/core/tests/golden/shipped-sources/<id>/<version>.json` holds, for each version of the index, its streams with their sync modes, primary key, cursor field and cursor meaning, the digest of each stream's schema and of its resolved definition, and the digest of the document the loader builds from the file. `core/core/tests/shipped_source_goldens.rs` compares them with what the loader makes of the file, so a Clyote change that reads an old version differently fails the Gate and prints the value. A new version adds its file the same way: the first run of the test prints it.

The versioned ids today are `api` (the reference example of the type), `github`, `google-ads`, `google-analytics`, `hubspot`, `jira`, `meta-ads`, `notion`, `pokeapi`, `salesforce`, `shopify`, `slack`, `stripe`, `zendesk` and `gtfs-realtime`, which is an `api` source whose version holds two files: `manifest.yaml` and its `gtfs-realtime.pb` descriptor. The other folders of `sources/` are the manifests of the other source types (postgres, files and so on), which have no version of their own and are not in the index. The binary ships those of the types it reads: `list manifests` shows them (except `view`) and `create pipeline --source TYPE` copies one into the project.

`clyote list manifests` shows the versions the binary knows (`available`, and `versions` with `--json`) without a network. `clyote create manifest <id>[@<version>] --from-registry` downloads every file of one version into the project from the `main` branch of the public repository `clyote/clyote-sources` (so a new version reaches a running binary without a Clyote release; the version a binary takes by default is the newest whose `min_clyote` it meets), checks each file's SHA-256 against the index before writing any, and refuses to replace a file of the project without `--force`; see the [CLI reference](../cli.md#clyote-create-manifest---from-registry). The binary ships the newest version of each id it embeds (`sources/image-manifest-allowlist.sha256`), so a project made by `create pipeline` starts from that version.
