# Read the runs with SQL

**Experimental.** The tests of the views use a disposable PostgreSQL server. They have not been tried against a managed server or behind a connection pooler.

When the control records of a pipeline are in PostgreSQL, the database answers how the runs went, without Clyote. That is the case for a [`postgres` destination](../reference/destinations/postgres.md) and for a [`control` block of `type: postgres`](../reference/destinations/pubsub.md#a-control-location-in-postgresql). Six read-only views stand beside the table `clyote_control_objects`, in its schema.

| Where the records are | The schema of the views |
| --- | --- |
| A `control` block of `type: postgres` | `target_schema` of the block, `clyote` when it names none |
| A `postgres` destination | `target_schema` of the destination, `public` when it names none |

The examples below use `clyote`. MySQL, SQL Server, DuckDB, Snowflake and Redshift destinations keep their records in their own database and have no such views.

## How the views are made

The first run that opens the store to write makes them, and says once, on standard error, in which database and schema they are. Nothing is set and nothing is run by hand. They show the history from before the views existed, because they read the records that are already there, and a run writes nothing more because of them.

- The role of the run needs `CREATE` on the schema. A role without it runs as before and prints one line with the code `CLY-POSTGRES-RUN-VIEWS-NOT-CREATED` and the `GRANT` to give:

  ```sql
  GRANT CREATE ON SCHEMA clyote TO clyote_run;
  ```

- The role that made a view owns it. A later release that adds a column must run once with that role.
- The four functions the views call are written again whenever a view is made or replaced, and writing one needs to own it. So make a dropped view again with the role that made the views.
- Give Clyote a schema in which only its role can create objects. See [Tables](../reference/destinations/postgres.md#tables) for the `public` schema of an older database.
- `clyote_control_runs`, `clyote_control_run_streams`, `clyote_control_cursors`, `clyote_control_checks`, `clyote_control_running` and `clyote_control_model_spend` are names Clyote takes in that schema, with the functions `clyote_json`, `clyote_time`, `clyote_count` and `clyote_stream`. Each view is named after the table it reads.
- A table or a view of yours that already has one of the view names is left as it is: that view is not made, and the line that says where the views are says which.
- No stream table takes a view name, as none takes the name of the control table. With the default `table_prefix` that is a stream called `control_runs`, `control_run_streams`, `control_cursors`, `control_checks`, `control_running` or `control_model_spend`: it is refused with `CLY-POSTGRES-DESTINATION-TABLE-NAME-CONFLICT`. A table an earlier release wrote under such a name is not changed; give the destination another `table_prefix` to go on writing.
- The views depend on the control table: `DROP TABLE clyote.clyote_control_objects` now needs `CASCADE`, which drops the views too.

## Give a role read access

A reader needs the views and not the table under them:

```sql
GRANT USAGE ON SCHEMA clyote TO reporting;
GRANT SELECT ON
  clyote.clyote_control_runs,
  clyote.clyote_control_run_streams,
  clyote.clyote_control_cursors,
  clyote.clyote_control_checks,
  clyote.clyote_control_running,
  clyote.clyote_control_model_spend
TO reporting;
```

Do not use `GRANT SELECT ON ALL TABLES IN SCHEMA`: it includes the control table. PostgreSQL lets every role execute a new function. A database that revokes that needs `GRANT EXECUTE` on the four functions too.

No view holds a row of your source, a password, a token of your configuration or the text of an error. One thing in them is data of the source: the **cursor value**, in `clyote_control_cursors.value` and `clyote_control_run_streams.cursor_after`. It is what the source gave for the field the stream reads by, such as a date, a number or a sync token. It was already in the control records, and whoever can read these two views can read it. Leave them out of the `GRANT` for a role that must not.

## What a view shows

Every view has `control_prefix`: the `prefix` of the `control` block whose records the row comes from, and empty for a `postgres` destination or a block with no prefix. Two locations can share a schema, and this tells their rows apart. Times are `timestamptz`. A value the record does not keep is `NULL`, and so is every value of a record that cannot be read.

A run that finds nothing new on an object destination keeps no record ([Runs with nothing new](run-status-and-logs.md#runs-with-nothing-new)), so it is in no view. A pipeline that is quiet is not a pipeline that failed.

### `clyote_control_runs`

One row for each attempt of a run that ended, stages included. A stage is a pipeline of its own here.

| Column | Type | Meaning |
| --- | --- | --- |
| `control_prefix` | text | See above. |
| `pipeline_id` | text | The pipeline. |
| `run_id` | text | The run. |
| `attempt_id` | text | The attempt. A run that ran again after its lease expired has one row for each. |
| `kind` | text | `run`, `repair` (`clyote repair`) or `maintenance`. |
| `state` | text | `succeeded`, `failed` or `cancelled`. |
| `started_at` | timestamptz | When the attempt claimed the run. |
| `finished_at` | timestamptz | When it ended. |
| `seconds` | numeric | The time between the two. |
| `records` | bigint | The records the attempt committed. `NULL` when it did not succeed. |
| `tables_written` | bigint | The tables, or topics, a table destination published. `NULL` for an object destination. |
| `objects_written` | bigint | The files an object destination wrote. `NULL` for a table destination. |
| `error_code` | text | The code of a failed attempt, as the run record keeps it. |
| `failed_step` | text | The step that failed, when the record names one. |
| `failure_kind` | text | The kind of failure of that step, when the record names one. |
| `http_status` | bigint | The status the source answered, for a failed request. |
| `ended_by_expiry` | boolean | The attempt stopped without an end of its own, and a later one ended it when its lease ran out. |
| `destination_type` | text | The `manifest` of the destination. |
| `pipeline_sha256` | text | The digest of the pipeline document the attempt read. |
| `source_sha256` | text | The digest of the source document. |
| `recorded_at` | timestamptz | When the record was written to the table, by the clock of the server. |

### `clyote_control_run_streams`

One row for each stream of a succeeded attempt: `control_prefix`, `pipeline_id`, `run_id`, `attempt_id`, then:

| Column | Type | Meaning |
| --- | --- | --- |
| `stream` | text | The name, or `namespace/name`. |
| `write_mode` | text | `append`, `overwrite`, `append_deduped` or `overwrite_deduped`. |
| `records` | bigint | On an object destination, the records in the files the run wrote: a merge by key rewrites rows and counts them. |
| `table_name` | text | The table or topic of a table destination. `NULL` for an object destination. |
| `cursor_after` | jsonb | The cursor after the run, when the record of the run keeps it, as a `postgres` destination does. `NULL` otherwise. |
| `finished_at` | timestamptz | When the attempt ended. |
| `recorded_at` | timestamptz | As in `clyote_control_runs`. |

A repartition of an object destination writes no stream row.

### `clyote_control_cursors`

One row for each stream that has a cursor now.

| Column | Type | Meaning |
| --- | --- | --- |
| `control_prefix`, `pipeline_id`, `stream` | text | Which cursor. |
| `mode` | text | `incremental` or `full_refresh`. |
| `kind` | text | `datetime`, `incrementing` or `sync_token`. |
| `value` | jsonb | The value the next run starts from. |
| `run_id`, `attempt_id` | text | The last committed run of the stream. A repair does not move the cursor and is not counted. |
| `committed_at` | timestamptz | When that attempt ended. |

`value #>> '{}'` gives a text value without its JSON quotes.

### `clyote_control_checks`

One row for each [quality check](../reference/quality-checks.md) of each commit unit that the records keep.

| Column | Type | Meaning |
| --- | --- | --- |
| `control_prefix`, `pipeline_id`, `run_id`, `attempt_id` | text | Which attempt. |
| `stream` | text | The stream. |
| `check_name` | text | `min_records`, `not_null`, `freshness` or `valid_records`. |
| `unit` | bigint | The commit unit, from 1. |
| `status` | text | `pass`, `warn` or `fail`. |
| `on_fail` | text | `warn` or `fail`. |
| `code` | text | The code of a check that did not pass. |
| `records` | bigint | The records the check judged. |
| `invalid_records` | bigint | For `valid_records`. |
| `observed` | jsonb | What the check counted. It holds no value of the source: the `newest` time of a freshness check is left out, its `age_seconds` stays. |
| `expected` | jsonb | What the check asked for. |
| `outcome` | text | `committed`, or `stopped` when a failed check stopped the commit. |
| `recorded_at` | timestamptz | As in `clyote_control_runs`. |

**What is kept differs by destination.** An object destination keeps the results of every run that evaluated checks. The `postgres`, BigQuery, Databricks, Pub/Sub, Google Sheets and Kafka destinations keep them only when a check stopped the run: the results of a run that committed are in the run's output and its events, and not in the database.

### `clyote_control_running`

The runs that hold a lease now: `control_prefix`, `pipeline_id`, `run_id`, `attempt_id`, `started_at`, `lease_until`, `destination_type`, `pipeline_sha256`, `source_sha256`. A run renews its lease while it works. A process that died holds it until `lease_until`, and then the row leaves the view.

### `clyote_control_model_spend`

One row for each operation of each table of an [`enrich`](enrich.md) run that committed.

| Column | Type | Meaning |
| --- | --- | --- |
| `control_prefix`, `pipeline_id`, `run_id` | text | Which run. |
| `table_name`, `operation` | text | Which table and operation. |
| `day` | date | The day of the run, in UTC. |
| `made_at` | timestamptz | When the figures were written. |
| `provider_calls`, `cache_hits` | bigint | Calls to the model, and results taken from the cache. |
| `input_tokens`, `output_tokens` | bigint | What the run paid for. |
| `cost_usd` | numeric | The estimate the run used. |
| `items` | bigint | Rows that got a result. |
| `recorded_at` | timestamptz | As in `clyote_control_runs`. |
| `model` | text | The model the operation asked, as the document names it. `NULL` for a run of a release before 0.4.2. |

With a `control` block, the runs of 0.4.2 and later are here: what an earlier release recorded of them is beside the data, not in the database. What a failed run paid is not here: [the spend records](enrich.md) count it, without the run.

## Six questions

The runs that failed in the last day:

```sql
SELECT pipeline_id, run_id, attempt_id, state, finished_at, error_code, failed_step, http_status
FROM clyote.clyote_control_runs
WHERE recorded_at > now() - interval '1 day'
  AND state <> 'succeeded'
ORDER BY finished_at DESC;
```

How long each pipeline takes, over a week:

```sql
SELECT pipeline_id,
       count(*) AS runs,
       round(avg(seconds), 1) AS average_seconds,
       max(seconds) AS longest_seconds
FROM clyote.clyote_control_runs
WHERE recorded_at > now() - interval '7 days'
  AND state = 'succeeded'
GROUP BY pipeline_id
ORDER BY average_seconds DESC;
```

Rows for each table and day:

```sql
SELECT pipeline_id, stream, table_name, finished_at::date AS day, sum(records) AS records
FROM clyote.clyote_control_run_streams
WHERE recorded_at > now() - interval '30 days'
GROUP BY pipeline_id, stream, table_name, day
ORDER BY day DESC, pipeline_id, stream;
```

Pipelines with no success in 24 hours:

```sql
SELECT pipeline_id,
       max(finished_at) FILTER (WHERE state = 'succeeded') AS last_success
FROM clyote.clyote_control_runs
GROUP BY pipeline_id
HAVING coalesce(max(finished_at) FILTER (WHERE state = 'succeeded'), '-infinity')
       < now() - interval '24 hours'
ORDER BY last_success NULLS FIRST;
```

Where each cursor is:

```sql
SELECT pipeline_id, stream, mode, value #>> '{}' AS value, run_id, committed_at
FROM clyote.clyote_control_cursors
ORDER BY pipeline_id, stream;
```

Tokens for each week:

```sql
SELECT date_trunc('week', day::timestamp)::date AS week,
       pipeline_id,
       sum(input_tokens) AS input_tokens,
       sum(output_tokens) AS output_tokens,
       round(sum(cost_usd), 2) AS usd
FROM clyote.clyote_control_model_spend
GROUP BY week, pipeline_id
ORDER BY week DESC, pipeline_id;
```

## Speed

A view reads and parses the records each time it is queried, so a question over the whole history takes longer as the history grows. The tests read 50,000 attempts. Filter on `recorded_at` to parse only recent records, as the examples do. When a report asks the same question many times a day, keep its result in a table of your own.

## What a later release may change

A later release may add a column at the end of a view, or add a view. It never renames, removes or moves a column. The version of a view is its comment, `clyote:run-view:v2`, and a release that finds a higher version leaves the views as they are, so an older release can run beside a newer one.
