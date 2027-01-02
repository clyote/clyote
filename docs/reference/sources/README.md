# Source types

One page per source type. Each page opens with the same fact table. The legend is the one of the [README](../../../README.md#what-is-supported): **Evidence** says what the tests ran against (**Tested**: the real engine or service; **Emulator-tested**: a local emulator only; **Stand-ins only**: recording transports or loopback fakes), and **Stability** says whether the source may change (**Stable** or **Experimental**).

Incremental reads need a cursor: a stream declares a `cursor_field` ([database cursor columns](#cursor-columns-of-database-sources)), or a database source reads its change log with `replication_method: cdc` ([change capture](../change-capture.md)).

| Type | Reads | Sync modes | Change capture | Status | Feature |
|---|---|---|---|---|---|
| [`api`](api.md) | An HTTP API described by a manifest | `full_refresh`, `incremental` (cursor) | none | Tested | `http` |
| [`gtfs-realtime`](gtfs-realtime.md) | GTFS Realtime feeds (vehicle positions, trip updates, alerts); an `api` manifest, published: `clyote create pipeline <name> --source gtfs-realtime` | `full_refresh`, `incremental` (header time) | none | Experimental | `protobuf` |
| [`postgres`](postgres.md) | Tables | `full_refresh`, `incremental` (cursor) | logical replication: Experimental | Tested | `postgres` |
| [`mysql`](mysql.md) | Tables | `full_refresh`, `incremental` (cursor) | binlog: Experimental | Tested | `mysql` |
| [`mssql`](mssql.md) | Tables | `full_refresh`, `incremental` (cursor) | Change Tracking: Experimental | Experimental | `mssql` |
| [`bigquery`](bigquery.md) | Tables | `full_refresh`, `incremental` (cursor) | `CHANGES()`: Experimental | Experimental | `bigquery` |
| [`duckdb`](duckdb.md) | Tables of a DuckDB file | `full_refresh`, `incremental` (cursor) | none | Tested | `duckdb` |
| [`sheets`](sheets.md) | One spreadsheet, one stream per tab, read-only | `full_refresh` | none | Experimental | `sheets` |
| [`files`](files.md) | Parquet, CSV, JSON, JSONL, Avro, ORC and Excel objects under a local directory, `gs://`, `s3://` or `az://` prefix | `full_refresh`, `incremental` | none | Tested (a local directory, `gs://`); `s3://` and `az://` against emulators only | `files`, with `gcs`, `s3` or `azure` for a store |
| [`view`](view.md) | Another pipeline's committed view; read by a transform stage | `incremental` | none | Tested | `view` |

**What a build reads.** The release archives and images read every type on this page. A default build from source reads all of them but `duckdb`, which is a Cargo feature of its own, and a build without a feature refuses a Pipeline that uses the type with `CLY-TYPE-NOT-COMPILED` ([build features](../../operations/build-features.md)). A slim build without the transform and enrich stages also leaves out `files` and `view`. `view` is read only by the stages that `clyote run pipeline` runs.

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

**A table larger than one run may read.** A stream read by its cursor loads in parts. A run that reaches a limit of the Pipeline (`limits.max_records`, `max_pages`, `max_total_bytes`, or `max_requests` for BigQuery) commits the rows it read and succeeds with `windows_remaining: true`, and the next run goes on from there. `clyote run pipeline orders --max-runs 20` runs until nothing is left, up to 20 runs. A run also ends a part at the `limits.soft_stop` share of its deadline (0.8 by default). With the default limits a part of a PostgreSQL, MySQL, SQL Server or DuckDB table has at most 51,200 rows, because `max_pages` is 100 and a page of these holds at most 512 rows, so raising `max_records` alone changes nothing: raise `max_pages`, and `max_records` too for more than 100,000 rows. On BigQuery a page is one answer of the service, of `max_results_per_page` rows (1,000 by default), and each answer is a request: `max_requests` is 100 too.

A part ends only between two values of the cursor. The rows come in the order of the cursor, so the first row of a greater value shows that all the rows of the value before it were read; the rows of a value that is not complete are left for the next run. The next part starts at the first value that was not read, so the parts of a load leave no row out and write none twice, whatever number of rows share a value. After the last part, a date cursor is at the last value of the table, and the limit of 256 remembered rows holds as for any run: when more rows share that value, the next run delivers them again, and `append` keeps both (see "Date cursors" above).

- **One value with more rows than a run may read** cannot be cut, and no row is skipped: the run fails with `CLY-SOURCE-CURSOR-VALUE-OVER-LIMIT`, which names the table, the column, the limit and its setting. The parts before that value stay committed. Raise the limit, or use a cursor with more different values.
- **A value whose later rows are much larger than its first ones** can be refused in the same way although it fits in a run of its own. A run guesses the size of the rows to come, and the time for them, from the rows it read, and leaves as much room again. When they need more than that room, the run fails instead of ending before the value, and so does the next one. Raise the limit that the message names.
- **Rows written between two parts** are read when their value is one the load has not passed. A lower value is not read, as in every read by a cursor (see "A limit of every cursor" below).
- **A value with many rows, after others.** A run that has read other values waits with the first 8,192 rows of a value, in memory, before it writes them. When more rows come, a run that knows how many are left, which it does not for PostgreSQL, writes them as they come if they fit by a clear margin. Any other run counts the rest of the value and then reads it again: it runs the query a second time, or on BigQuery asks for the same answers again. That takes time and, on BigQuery, requests. A run that has not enough of them left ends before the value, with `windows_remaining: true`, and the next run starts with it. A value that comes first is written as it is read, unless a stream before it in the same run already read rows by its cursor.
- **A stream read whole (`full_refresh`) has no parts.** One that does not fit in the limits fails with `CLY-SOURCE-READ-OVER-LIMIT` and commits nothing.
- **Several streams in one Pipeline** share the limits of a run: first the ones read whole, then the ones read by a cursor. Of these, the run begins with the one that waited the longest. A stream waits when a run leaves work and has not come to it. Streams that waited as long as each other, or not at all, keep the order of the file. So commands that you start one by one, each with a new key, serve every stream in turn, also when one of them always fills the run, and so do commands with `--max-runs`: of *n* streams read by a cursor, each one with new rows loads some of them within *n* commands that succeed. After a run that fails, the next one begins one stream further, so a stream with a value larger than a run may read, which fails each run that begins with it, does not stop the others: with one such stream the others load within 2 × (*n* − 1) commands, the failed ones counted, and with *k* of them within (*k* + 1) × (*n* − *k*). These numbers hold while that is the only reason why runs fail, and for chains that are not very long ([when a stream still waits](#when-a-stream-still-waits)). A stream that fails a run wherever it is read, such as one with a NULL in its cursor column or without its table, still stops them all. A run that begins with another stream than the first of the file says which and why in its log ([`clyote_stream_turn`](../../operations/observability.md#the-stream-a-run-began-with)).
- **A chain over several streams.** A `--max-runs` chain keeps the order of its first run and reads each stream to its end once: a stream that one run read to its end, whole or by its cursor, is left out of the later runs of the chain. The run record names it in `ended_streams`, so a chain that was interrupted goes on where it was when you run it again with the same `--idempotency-key` (and a larger `--max-runs`, when it had used all of them). With a Databricks destination the record has no such field, and each run of a chain reads every stream: give a table read whole a Pipeline of its own there. Each run that you start yourself reads the whole tables again, which `write_mode: append` adds again: use `--max-runs`, or give a large table a Pipeline of its own.

**The order of a cursor.** The database orders the rows, and Clyote compares the values, so a cursor takes only types that both order alike: whole numbers, dates and times. Text, decimal and floating-point columns are refused with `CLY-SOURCE-CURSOR-TYPE-UNSUPPORTED`. Times that differ by less than a microsecond count as one value.

**A limit of every cursor.** A transaction that commits after a run, with a date (or number) older than the committed one, is not seen by any later run. This happens with long transactions and with a column filled by the application. When that matters, use [change capture](../change-capture.md), which follows the order of commits, or read the table whole.

**SQL Server without row versioning.** When `READ_COMMITTED_SNAPSHOT` is off, which is the default of an installed server, a read sees each row at its own moment. A row that another transaction updates while the read goes on can be missed, and the cursor can pass it. Turn the option on for the database (`ALTER DATABASE shop SET READ_COMMITTED_SNAPSHOT ON`), or read when nothing writes.

**Memory.** PostgreSQL tables are read a row at a time. MySQL and SQL Server hold the rows that a run asks for in memory before they are written, and so does the first snapshot of change capture in all three. A stream read by its cursor asks for no more than `limits.max_records` rows and one, and with a date cursor also for the rows it delivered at the last value (up to 256), so a lower limit with `--max-runs` takes less memory. A table read whole needs memory for all of it: select fewer columns, or read views that each hold a part of the table.

Put an index on the cursor column of a large table: the bound is sent with the type of the column, so the database can use it.

### When a stream still waits

Two schedules can leave a stream with new rows waiting for longer than the numbers above, without an end:

- **Every second run fails for a reason that is not the value of a stream**, such as a signal that stops it or a lost connection, or more of them do. Each failure moves the start by one stream, so the failures can fall on the turns of the same stream again and again. The same key again does not help: a run that was stopped by a signal gives its stored result (with ClickHouse it runs again, one stream further), and one that was killed also begins one stream further. Two things help. Run a second command right after one that ended well with `windows_remaining: true`: it begins with the stream that waited the longest. Or give `--max-runs` a number high enough that the command ends without `windows_remaining`: it then read every stream.
- **Long chains, or chains over many streams.** To tell which stream waited the longest, a command looks back over (*n* − 2) × *M* + 1 runs, where *M* is the runs that each command makes. It looks at 64 runs at most, and only at those that the commit pointer still holds, which is at least the last 256 / *n* (fewer when the pointer is large). With ClickHouse it looks at the last 256. It also stops after 10 seconds (30 with Snowflake and Redshift). So every stream is sure of its turn with chains of up to 63 runs for three streams, 16 for five and 3 for ten, and with ClickHouse of 255, 85 and 31. Past that, streams can look alike, and then the order of the file decides. Use a lower `--max-runs`, higher `limits`, or a Pipeline for each large table.

## Read only some rows

`where` on a stream reads only the rows of a table that one condition keeps. PostgreSQL, MySQL, SQL Server, BigQuery and DuckDB take it, with `replication_method: standard`:

```yaml
extract:
  streams:
    - name: orders
      sync_mode: incremental
      where: status <> 'draft' AND country IN ('BR', 'PT')
```

The database runs the condition, in every read of the stream, so the other rows never leave it. `clyote check pipeline` tries the condition without reading rows, and finds a column that does not exist (`CLY-WHERE-REFUSED-BY-SOURCE`).

**What you can write.** One condition in the SQL of the source: column names, values, comparisons, `AND`, `OR`, `NOT`, `IN`, `BETWEEN`, `LIKE`, `IS NULL`, `CASE`, `CAST` and a short list of plain functions, such as `lower`, `coalesce` and `now`. Text goes in single quotes. A subquery, a second statement, a comment, a placeholder, a backslash and a `table.column` name are refused with `CLY-WHERE-INVALID`, and the message names the rule. For more than that, read from a view.

**With a cursor.** An incremental stream does not go back. A row that starts to match after the cursor passed it is not read, so if the condition is on a column that changes, use a cursor that moves with it, such as `updated_at`. After you change `where`, reset the state of the stream to read the older rows: `clyote reset state pipeline orders.orders`. A run that resumes a cursor under a `where` prints this as a warning.

**Rows already written.** A row that stops matching is not read again, and is not removed from the destination: only a write that replaces the table (`write_mode: overwrite`) leaves it out.

**Where it does not apply.** Change capture refuses `where`, because a row that stops matching would look unchanged. An API and files refuse it too (`CLY-WHERE-UNSUPPORTED`): use the parameters of the manifest, or a `transform` stage.

`clyote show pipeline` and `clyote run pipeline --plan` print the condition. Logs, run records and the data do not hold it. With PostgreSQL and MySQL, a run with a `where` also reads in a session that cannot write.

## Samples of a table

`clyote run pipeline --sample` reads `--pages` pages of 512 rows of each stream of a database source, and asks the database for no more than that. It ends with success. With `--json`, `incomplete_sampling` says that a table holds more rows. `run pipeline --sample --all-records` reads every row, under the limits of the Pipeline.

## Ready-made APIs

The manifests of APIs are not inside the program: they are published in [clyote-sources](https://github.com/clyote/clyote-sources), and `clyote create pipeline <name> --source <id>` brings the one you name into your project ([versions](#versions-of-the-published-manifests)). `clyote list sources` prints every one that is published; these are the first of them. They are all of the `api` type. **Experimental** means not proven against the live service, above all the signing in with a real account; `clyote show source <id>` says what a manifest reads and what it asks for.

| Id | Reads | Sign-in | Stability |
|---|---|---|---|
| [`github`](https://github.com/clyote/clyote-sources/tree/main/github) | Repositories, issues, pull requests, commits, releases | none, or a token | Experimental |
| [`google-ads`](https://github.com/clyote/clyote-sources/tree/main/google-ads) | Account, campaigns, ad groups, ads, daily numbers by campaign and ad group | service account key | Experimental |
| [`google-analytics`](https://github.com/clyote/clyote-sources/tree/main/google-analytics) | Six daily reports of one Google Analytics 4 property | service account key | Experimental |
| [`hubspot`](https://github.com/clyote/clyote-sources/tree/main/hubspot) | Contacts, companies, deals, owners | service key | Experimental |
| [`jira`](https://github.com/clyote/clyote-sources/tree/main/jira) | Issues, projects, users, fields, statuses (Jira Cloud) | e-mail and API token | Experimental |
| [`meta-ads`](https://github.com/clyote/clyote-sources/tree/main/meta-ads) | Campaigns, ad sets, ads, ad creatives, daily insights by ad | system user access token | Experimental |
| [`notion`](https://github.com/clyote/clyote-sources/tree/main/notion) | Data source rows, pages, data sources, users | connection token | Experimental |
| [`pokeapi`](https://github.com/clyote/clyote-sources/tree/main/pokeapi) | The public list of Pokémon | none | Stable |
| [`salesforce`](https://github.com/clyote/clyote-sources/tree/main/salesforce) | Accounts, contacts, leads, opportunities, cases, users | OAuth client credentials | Experimental |
| [`shopify`](https://github.com/clyote/clyote-sources/tree/main/shopify) | Orders, customers, products, variants, inventory items, locations | OAuth client credentials, or an access token | Experimental |
| [`slack`](https://github.com/clyote/clyote-sources/tree/main/slack) | Channels, users, channel messages | bot token | Experimental |
| [`stripe`](https://github.com/clyote/clyote-sources/tree/main/stripe) | Customers, charges, invoices, subscriptions, refunds | secret API key | Experimental |
| [`zendesk`](https://github.com/clyote/clyote-sources/tree/main/zendesk) | Tickets, users, organizations, ticket metrics, satisfaction ratings | OAuth client credentials | Experimental |

## Versions of the published manifests

A published manifest (`kind: manifest`) has versions, and a published version never changes. The version of a manifest moves independently of the version of Clyote: a new Clyote release does not change a manifest, and a new manifest version needs no release.

The public repository [clyote-sources](https://github.com/clyote/clyote-sources) serves them: `index.json` and `<id>/<version>/<file>` at its root. Its `CONTRIBUTING.md` says how to add an API. The index lists, for each id, its versions with `version`, `min_clyote` (the oldest Clyote that supports it), `date` and `files`: every file of the version as `path` and its own `sha256`. `manifest.yaml` is always one of them; a `gtfs-realtime` version also holds its `gtfs-realtime.pb` descriptor. An experimental id has `stability` and `experimental_reason`.

**Downloading.** A Pipeline names one version, `manifest: official:<id>@<x.y.z>`, and the files of that version are in the project at `manifests/official/<id>/<x.y.z>/`. `clyote create pipeline <name> --source <id>` takes the newest version whose `min_clyote` the running Clyote meets and writes that line; `--source official:<id>@<version>` takes that one. A version the project lacks is brought by `create pipeline`, `validate`, `sample`, `check`, `run` and `publish config`, from the `main` branch of `clyote/clyote-sources`, or from the mirror `CLYOTE_SOURCES_URL` names. The size and the SHA-256 of each file are checked against the index before any is written, and `product.lock` keeps the digest of the manifest; see the [CLI reference](../cli.md#published-manifests).

**What the project keeps.** Beside the files, `registry.json` holds what the index said of that id. Commit the folder and `product.lock`: from `registry.json` `create pipeline`, `validate` and `show source` say that a source is experimental, without the network. A published manifest is not edited; `clyote create source [name] --from official:<id>[@<version>]` [copies it](../cli.md#copying-a-published-manifest) into a manifest of your own, which no source needs. A project made by Clyote 0.1.0 or 0.1.1 holds a manifest that release shipped, at `manifests/<id>/`, and no `registry.json`; it runs as before, and what that release knew of it still applies.

**Offline.** A project that has its manifests needs no network to validate or to run. Bringing one in, reading one the project lacks with `show source` and listing what is published do: with no network, `list sources` lists what the project and the program have and says so, and the others stop and say what to do.

`list sources` shows the published versions of an id in `available` (`versions` with `--json`). The other source types (postgres, files and so on) have their manifest inside the program and no version of their own: `list sources` shows them (except `view`) and `create pipeline --source TYPE` writes one into the project.
