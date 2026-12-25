# Upgrading

## From 0.4.5 to 0.4.6

Your data, state and documents stay where they are.

- **PostgreSQL, MySQL and SQL Server commit during the run.** An incremental `append` or `append_deduped` stream with a stepped datetime cursor commits while it reads: its rows, the cursor and the pointer in one transaction. It is the default for a Pipeline with one selected stream and no quality checks, and `commit_granularity: window` now does the same where it used to publish the windows with the run. A short run looks the same. A long one shows its rows earlier, and a run that fails keeps the windows it committed. The history of runs has no new entries.
- **The cursor of such a stream ends at the last window read,** not at the greatest record. Use a lookback for a source that indexes records late.
- **DuckDB commits an `append_deduped` stream during the run by default too,** as it did for `append`.
- **A Pipeline with quality checks keeps what it did:** one commit per run into PostgreSQL, MySQL and SQL Server and for `append_deduped`, one per window where that was the default already. A Pipeline that writes `commit_granularity: window` judges each window, and into the three databases now keeps the windows before a failed one.
- **The run record of a failed run lists what it committed** into a database: `checkpoint_outputs` with `stream`, `records` and `cursor`, and no `uri`.
- **To keep one commit at the end,** write `commit_granularity: run`.
- **Without `commit_granularity`, a window is no longer committed on its own.** A single incremental stream commits when a commit is due ([When a run commits](../reference/delivery-guarantees.md#when-a-run-commits)), so a short run commits once. Set `commit_granularity: window` to keep a commit after every window. A Pipeline with quality checks keeps it without the key.
- **A run also stops early for requests, pages and records,** as it did for its deadline: from `limits.soft_stop` of the limit it ends with `windows_remaining: true`. Set `soft_stop: 1` to read to the limit.
- **A window too large for the run is read again in shorter ones** than the manifest's `step`, down
  to one day, and the step grows back where windows use little. It costs some requests and lets a long
  backfill commit.
- **A serve project starts the pipelines `after:` a run that committed rows and then failed.** Before, they waited for the next run that wrote a row. The follow-up's key is `after:<run ID>:failed` ([Transform stages in a serve project](transform.md#transform-stages-in-a-serve-project)). A failed run that committed no row starts none, as before.
- **A run that reaches a limit after a commit, or after finished windows with no rows, succeeds,** with `windows_remaining: true` and exit code 0, where it failed. An alert on the failure no longer sees it: watch `windows_remaining`, or run with `--max-runs`.
- **New, both optional:** `commit_granularity: often` of a Pipeline and `incremental.oldest_first` of a manifest.

### Going back to 0.4.5

- **Take `commit_granularity: often` out of every Pipeline and `oldest_first` out of every manifest first.** 0.4.5 refuses both.
- **Tables, cursors and the pointer are as before.** 0.4.5 goes on from the last commit.

## From 0.4.4 to 0.4.5

Your data, state and documents stay where they are.

- **Look for a full refresh that was cut short.** Until 0.4.4 a `full_refresh` of a stream read in datetime windows ended as a success at 80 % of its deadline, with `windows_remaining: true` in its record, and an `overwrite` put that part over the whole table. 0.4.5 reads it whole or fails. Run such a Pipeline once more, with a `limits.deadline_seconds` it fits in.
- **A serve project keeps every `schedule`.** One that does not fire at a constant interval, such as `0 9 * * 1-5`, was refused with `CLY-SERVE-CADENCE-UNSUPPORTED`. That code is now for a schedule that never fires. A schedule that fires at a constant interval, read in UTC, ticks as before, with the same idempotency keys.
- **A tick of an entry timed by `schedule` alone is held, not skipped,** when no slot is free or its previous run goes. This is so for every such entry, the one with no `schedule` (`*/15 * * * *`) too. It counts as `held` and logs `clyote_serve_tick_held`, and no longer as `skipped_busy` or `skipped_running` with `clyote_serve_interval_skipped`. An alert on skipped ticks now sees entries with `interval_seconds` only: add one on `clyote_serve_tick_held` at `WARNING`, a tick that never ran ([A due run waits](cloud-run-scheduling.md#a-due-run-waits)).
- **`N/S` in a `schedule` means from `N` on, every `S`.** `0/15 * * * *` fired once an hour and now fires four times. Write `0 * * * *` to keep one run an hour. `validate pipeline` prints the next runs.
- **`clyote validate` says the next runs.** `validate pipeline` prints a `Next runs:` line for a Pipeline with a `schedule`, and `--json` has `schedule`. In `validate project --json`, `cadence_seconds` and `phase_seconds` are `null` for an entry whose schedule does not fire at a constant interval in UTC.
- **`limits.max_records` and `limits.max_total_bytes` no longer hold back the size of a DuckDB table.** An `append_deduped` run was refused when the table had more rows than the limit after the merge. They count what the run brings. If you relied on that as a cap, count the rows of the table after the run.
- **A listed column that a PostgreSQL table does not have is `CLY-COLUMNS-UNKNOWN`.** It was `CLY-EXECUTION-CONFIGURATION`, or `CLY-SOURCE-HTTP` in the snapshot of change capture. Change an alert or a script that matches the old code.
- **New keys, both optional:** `schedule_time_zone` of a Pipeline and `catch_up_seconds` of a serve project entry ([Schedules and time zones](cloud-run-scheduling.md#schedules-and-time-zones)).
- **`limits.max_records` and `limits.max_total_bytes` no longer cap an `append_deduped` table in a directory or a bucket.** They bound what one run brings. A table that does not fit them is merged one file at a time, with no setting. If you used one of them as a ceiling for the table, there is none now: watch the size of the table where you read it.
- **A table that had grown too large for a run takes its next run** with nothing done by hand. That run reads the table twice, once to check that each key has one row. A table that holds a key more than once, or has `date_partitioning`, is still refused ([Large deduplicated tables](../reference/delivery-guarantees.md#large-deduplicated-tables)).
- **The same holds for the outputs of `transform` and `enrich`:** `limits.max_records` bounds the new rows of an output, no longer its table. A table that still cannot be merged is refused in its own turn, with `CLY-RUN-BUDGET`, after the outputs before it were written; it was refused before the first, with `CLY-TRANSFORM-LIMIT-EXCEEDED`. A retry over the same input skips the outputs that are done.
- **Such a run reads the whole table,** so its time grows with the table. Raise `limits.deadline_seconds` when a run stops with `CLY-EXECUTION-DEADLINE`.
- **Four names are taken: `google-ads`, `meta-ads`, `notion` and `zendesk`.** These sources now come with the binary. `create manifest <name>`, and `create pipeline <name>` with `--url` or `--from-openapi`, refuse a new draft of one of these names (`CLY-MANIFEST-ID-AMBIGUOUS`): a script that does this needs another name. A manifest your project already has under one of them is still used. If its `version` is later than the packaged one, it is shown as `experimental`, as the packaged source is.

### Going back to 0.4.4

- **Take `schedule_time_zone` out of every Pipeline first.** 0.4.4 refuses a Pipeline with the key (`CLY-DOCUMENT-UNKNOWN-FIELD`).
- **Take `catch_up_seconds` out of the serve project** (`CLY-SERVE-PROJECT-INVALID`).
- **A serve project with a schedule that does not fire at a constant interval is refused** (`CLY-SERVE-CADENCE-UNSUPPORTED`). Remove the entry and start its runs with a scheduler outside.
- **The tables stay readable.** 0.4.4 merges a table that fits its limits, and refuses a larger one with `CLY-RUN-BUDGET` before it writes anything. After 0.4.4 has written to a large table, the next run of 0.4.5 checks its keys again.

## From 0.4.3 to 0.4.4

Your data, state and documents stay where they are.

- **Seven names are taken: `google-analytics`, `hubspot`, `jira`, `salesforce`, `shopify`, `slack` and `stripe`.** These sources now come with the binary. `create manifest <name>`, and `create pipeline <name>` with `--url` or `--from-openapi`, refuse a new draft of one of these names (`CLY-MANIFEST-ID-AMBIGUOUS`): a script that does this needs another name. A manifest your project already has under one of them is still used. If its `version` is later than the packaged one, it is shown as `experimental`, as the packaged source is.
- **A manifest of your project wins over the packaged one of its id.** `create pipeline --source <id>` uses `manifests/<id>/manifest.yaml` of the project when there is one, and says so, where it refused before. In a project with a `stripe` manifest of your own, that command writes a Pipeline of yours, not of the packaged source. For the packaged one, give yours another id.
- **`list manifests` has a new last column, `STABILITY`,** and `--json` a `stability` field. A script that takes the last column of the table reads another one now: read `--json`. `create pipeline` and `validate` also print a notice for an experimental source, `github` and `gtfs-realtime` among them.
- **The `error_message` of a manifest you already have is now shown,** under the error on a line `Source message:` and in `source_message` with `--json`. With `protect`, one that reads the response is not ([The message of a rule](../reference/clyote-manifest.md#the-message-of-a-rule)).
- **Some failures have another code.** Change an alert or a script that matches the old one. A listed column that the table of a DuckDB, MySQL, SQL Server or BigQuery source does not have is `CLY-COLUMNS-UNKNOWN`, and another read that DuckDB refuses is `CLY-DUCKDB-SOURCE-QUERY-FAILED`: both were `CLY-SOURCE-HTTP`. A run into files that `protect` stops gives the `CLY-PROTECT-` code and not `commit_failed`. A value that only the selected sign-in reads, missing at `create pipeline`, is `CLY-VALUE-REQUIRED` and not `CLY-MANIFEST-COMPONENT-UNSUPPORTED`.

### Going back to 0.4.3

- **Take `record_as` out of every Pipeline first.** 0.4.3 refuses a Pipeline with the key (`CLY-DOCUMENT-UNKNOWN-FIELD`).
- **A table written with `json` or `flat` changes its columns at the first run of 0.4.3,** which writes it as `fields`. With the default `schema_drift` policy, the columns that are new to the table are added and are null in the old rows. `redshift`, `clickhouse` and `sheets` refuse that, as does any destination for a new column that is required. After `flat`, the opened columns, such as `customer_name`, are also gone from the schema: `mssql`, `bigquery`, `redshift`, `clickhouse`, `sheets` and Iceberg refuse the run, and the others keep them, null in new rows. Where a run is refused, write to a new table with another `table_prefix` or `prefix` under `output`, and read the stream again with `clyote reset state`. See [Change the value on a table with data](../reference/record-as.md#change-the-value-on-a-table-with-data).
- **In a bucket or a directory, `repair --dedup when_changed` writes again the rows that were written with `json` or `flat`,** changed or not, because without `record_as` it compares the columns.
- **A manifest with `auth.type: oauth2_jwt_bearer` is refused** (`CLY-MANIFEST-CLYOTE-TOO-OLD`), and with it every Pipeline that reads it. The packaged Google Analytics source is one.

## From 0.4.2 to 0.4.3

Your data, state and documents stay where they are.

- **CSV files of a `files` source are checked row by row.** A row with more cells than the header, a quote that is never closed and a column name that appears twice stop the run, and nothing is committed. Put quotes around a cell that holds the delimiter. If every row ends with one more delimiter than the header, add a name for that column. For a repeated name, in a CSV file or an Excel worksheet, rename one, or declare `columns` without it. Rows that an earlier release read this way are already in your table: correct the file and it is read again, because a changed file counts as a new one.
- **Parquet and ORC columns of a `files` stream without `columns`.** In a bucket or a directory, a column the output schema declares as a plain `integer` or `number` now holds the file's numbers; before, an integer of less than 64 bits, a 32-bit float or a decimal was null there. Rows loaded with a null stay null until the stream is reset with `clyote reset state` and loaded again, with an `append` table emptied first. Every other column keeps the text it had, so no table changes its type. A long id in a `number` column is null as before: declare it `integer` or `string`. A list, a struct or a map is JSON text from now on: rows written before keep the old text. A row with a large nested value takes more room: on Redshift, from about 25 KB of nested text, the run can stop with `CLY-REDSHIFT-DESTINATION-ROW-TOO-LARGE` before anything is published, and a Kafka message near `max_message_bytes` or a Google Sheets cell near its limit can be refused too. In a bucket or a directory `_clyote_record_json` holds the same new forms, `42` where it held `"42"`. A `primary_key` column, a column `protect` names and a column declared with a constraint keep the old text. See [Without `columns`](../reference/sources/files.md#without-columns).
- **Avro decimals, times and durations of a `files` source** are now text such as `123.45`. The column was text before, so the table does not change. Rows already loaded keep the old text: run `clyote reset state` for the stream and load again. With `append`, empty the table first, or the rows are there twice. A decimal of more than 38 digits or a time outside the day now stops the run.
- **Excel dates of a workbook that counts from 1904** were read 1,462 days early and are now right. Rows already loaded keep the earlier days until the stream is reset with `clyote reset state` and loaded again.
- **A date needs a year of four digits.** A source that writes `25-12-24` in a column of type `date`, or in a timestamp without a zone, had these days stored in the year 25. They are now treated as any other text that is not a date: null and counted, or a stopped run where the column is required, where the table cannot take it, or where a `files` stream declares it. To keep the text, declare the column as a string. Rows already loaded keep the day of the year 25.
- **DuckDB source: `ENUM`, lists, `STRUCT`, `MAP`, `UNION`, `INTERVAL`, `UHUGEINT` and `GEOMETRY` columns are read as their values.** They were stored as an internal text, and rows already loaded keep it: load the table again, with `full_refresh`, or empty the table and run `clyote reset state` for the stream. A schema inferred by an earlier release may call a list or a struct an integer: make it a string.
- **The MCP server holds `temp_directory` of a DuckDB destination to `--workdir`.** A tool that writes now refuses a folder outside it with `CLY-MCP-PATH-OUTSIDE-WORKDIR`. Put the folder under `--workdir`, or run that Pipeline outside MCP.
- **An incremental stream of a DuckDB source stops when its cursor column holds a NULL**, with `CLY-SOURCE-CURSOR-NULL`, as the other database sources do. Such rows were never read, so they are not in your table. Fill the column, read a view that fills it with `COALESCE`, or use `full_refresh`.
- **DuckDB source: some types are now refused.** A selected column of the type `TIME WITH TIME ZONE` or `TIME_NS`, or with a `UHUGEINT` inside another type, stops the run with `CLY-DUCKDB-COLUMN-TYPE-UNSUPPORTED`. A time with a zone was read without its offset. Leave the column out with `columns`, or read a view with `CAST(<column> AS VARCHAR)`.
- **SQL Server and PostgreSQL change capture stop when the source is behind the saved position,** with `CLY-EXECUTION-SOURCE-CURSOR-INVALID`, after a restore of the database for example. Such a run went on and could leave changes out. Reset the state of the stream with `clyote reset state` to take a new snapshot.
- **A retry of a run whose download of an export job failed asks the provider for the address again.** After the job's time limit such a retry fails with `CLY-EXECUTION-SOURCE-JOB-CONTROL`: start a new run, which creates the job again.
- **A CSV answer that starts with a byte order mark no longer has the mark in the first column's name.** A schema that declares the name with the mark must drop it. Rows already loaded keep the value in `_clyote_record_json` under the marked name.
- **Google Sheets source: blank rows no longer end the read.** A blank row at the end of a batch of rows left out every row after it. Run a sheet with blank rows between its data again.
- **`repair --dedup replace` on an object store finds the rows of the period** of a `date-time` cursor whose format in the source has no zone, such as `%Y-%m-%dT%H:%M:%S`. Such a repair added the period again and kept the earlier rows. Repair the period again with a range that differs a little, because the same range answers that it is complete: it removes both copies.
- **`repair --dedup replace` on a stream partitioned by its cursor reads every folder of its view where a row can lie under another day:** with `fallback_invalid: true` and a cursor the partitioning cannot read, such as a date-time without a zone or epoch seconds, or with an `add_fields` that writes the cursor's field, with or without `fallback_invalid`. With such an `add_fields`, `replace` also needs `transform_before_filtering: true`, and without it is refused with `CLY-REPAIR-REPLACE-ADDED-CURSOR` ([what the setting changes](../reference/repair.md#replacing-the-period)). A repair could leave such a row beside the row it wrote in its place. Repair such a period again with a range that differs a little: it removes both copies. A repair of a large view takes longer, inside the run's deadline, and stops on an object above 256 MiB that it did not read before.
- **A repair of a stream with a cursor for each partition and no granularity** (`PT0S`) reads the rows on a partition's cursor. If you repaired such a stream with `--dedup replace`, rows dated at a partition's cursor can be missing until a run reads the partition again. Repair again with a range that differs a little: the same range answers that it is complete.
- **A repair of a child stream (`incremental_dependency`) lists parents changed outside the range.** If you repaired such a stream, or a stream whose parent stream has a `start` or an `end`, with `--dedup replace`, rows of the range can be missing. Repair again with a range that differs a little: the same range answers that it is complete. A repair now lists the parents up to the present with every `--dedup` value, so a repair of an old period may need a higher `limits.max_partitions` (at most 10,000). The refusal gives the number.
- **`repair --dedup replace` is refused where it could not read every partition again.** A stream with more partitions than its saved position holds (`clyote_partition_states_evicted` in the log) stops with `CLY-REPAIR-PARTITION-STATE-FULL`, and a partition or parent that answers with an ignored error other than 404 or 410 stops with `CLY-REPAIR-REPLACE-IGNORED`: a stream with `partitions.resolve.scope: stream`, or a child of a parent stream that has partitions, can meet it. Use `--dedup skip_existing` or `when_changed`, which need a primary key.
- **`serve` without a token reads a `GET` only under `localhost` or an IP address.** A `GET /status` or `GET /webhooks` sent to another name of the machine is answered `403` (`host_refused`). Set [a token](deployment-contract.md) to call it by that name. `POST` requests and the health probes are not affected.
- **An `enrich` stage with an operation of `kind: analysis` that has a `metadata` template asks the model once more for the rows it reads again,** and pays for them, because its answers are now kept per `metadata`. Other stages, and an analysis without `metadata`, keep their answers. It concerns rows that are read again: a backfill, a new version of a row, `clyote reset state`, or a window that ended at a limit on 0.4.2. New rows cost what they did. `clyote run --plan` gives the calls and the tokens before you pay. `budget.max_tokens` holds during that run as in any other: the run stops before the call that would pass it, with the status `limit_reached`, and what was paid is kept for the next run. With `mode: batch`, let the open jobs finish on 0.4.2 first, or their calls are paid twice.
- **ClickHouse: a date outside 1900 to 2299 is null in an optional column** on a server before 26.7 (`date-time`) or 26.8 (`date`). It was stored as the nearest end of the range, so a query that expects `2299-12-31` for a `9999-12-31` of the source no longer finds it in the rows of a new run. Read `_clyote_record_json`, or make the column required in the destination's `schema`, where the value goes as before. Rows already loaded do not change.

### Going back to 0.4.2

- **Take `log`, `secrets`, `resources` and `serve` out of `settings.yaml` first.** 0.4.2 refuses a file with a key it does not know, and with it every Pipeline of the folder.
- **Let 0.4.3 finish a run it left unfinished.** The receipt of a Databricks run holds a field 0.4.2 does not write.

## From 0.4.0 to 0.4.2

This is for a Pipeline with an `enrich` stage and a `control` block, in its own file or from `settings.yaml`. Others have nothing to do.

- **What `enrich` keeps moves to the control place:** the cache of model answers, the spend and stats records, the taxonomy files and locks and the state of batch jobs. What 0.4.0 wrote beside the data is still read, so nothing is paid again and no limit starts again from zero. There is nothing to copy by hand. See [What `enrich` keeps](../reference/destinations/README.md#what-enrich-keeps).
- **The identity of the control place writes more.** It creates, reads, lists and deletes under `_clyote/control/enrich/` there, or writes rows of `clyote_control_objects`. Grant that before the first run, and keep the rights on the destination bucket: the former records are read there, and batch files stay there.
- **Upgrade every process of the Pipeline together.** After the first run of 0.4.2, 0.4.0 is refused for that stage (`CLY-CONTROL-MOVED`), also `status` and `query`. Let a run of the earlier release finish before the first run of 0.4.2: what it pays for meanwhile may be paid again, and counted late.
- **There is no way back.** An earlier release does not see the records of the control place. Do not edit `place.json` to make it run again: it would pay for the same answers a second time.

## From 0.3.3 to 0.4.0

Your data, state and documents stay where they are, and your pipelines and manifests are not changed. The first `clyote create pipeline` writes `product.lock` and the files of `schemas/` again for the new release: commit them. Do the first point before you upgrade.

- **A run of `gcs`, `s3` or `azure_blob` needs one more folder.** Every run now reads `[<prefix>/]_clyote/location/<pipeline id>/`, also without a `control` block, and is refused without that right. An identity limited to some folders of the bucket stops working with nothing changed in its YAML. Give it read access to that folder for each Pipeline, stage and stage output, and write access when you add a `control` block. See [Permissions](../reference/destinations/README.md#control-records-in-another-place).
- **`layout: flat_parts` publishes new streams under `data/`,** not `raw/`: `<prefix>/data/<pipeline id>/<table>/` in a `gcs` bucket. A new external table or job reads `data/`, and the grants of its readers and of the run include that folder. A stream that an earlier release published stays in `<prefix>/raw/`.
- **A Pipeline written as one file now has a name.** `run --all`, `validate` and `publish config` include each `pipelines/<name>.yaml` (`.yml`, `.json`) of a project, not only the folders. Before an unattended `run --all`, check that every such file is one you want to run. See [Naming a pipeline and a part](../reference/cli.md#naming-a-pipeline-and-a-part).
- **`settings.yaml` beside `pipelines/` is now read.** If another tool keeps a file of that name in your project, the pipelines of the project are refused until you move or rename it. See [Shared settings](deployment-contract.md#shared-settings-settingsyaml).
- **The folder of Clyote on your machine is `~/.clyote`.** While it has no `config/`, the former `~/.config/clyote` (or `$XDG_CONFIG_HOME/clyote`) is still read, with a line on standard error that says how to move it. Nothing is moved or deleted. See [Clyote on your machine](clyote-config-outside-image.md#clyote-on-your-machine).
- **Keep `path` in a Pipeline that has run.** A `local` destination may now be written without `path`, and its store is then `control/<pipeline id>/`, another folder. If you remove `path`, the next run starts from the beginning, and warns when `data/` or `data/raw/` beside the Pipeline file holds its state.
- **Databricks refuses control records that are not of its tables** (`CLY-CONTROL-MOVED`): a control row of a committed run over an empty control store, for example after `CLYOTE_CONTROL_BUCKET` changed. Before, the run appended every row again. To start over on purpose, give the Pipeline another id, or drop the control table and the target tables first.

### Going back to 0.3.3

0.3.3 does not read `settings.yaml`, and it does not look for control records in another place. **First remove the control place, or keep 0.3.x from running on that bucket.** This is also true while two releases run side by side: a rolling deploy, one job on the old image, a laptop with the old binary.

- A `control` block written in a Pipeline file of a `gcs`, `s3`, `azure_blob`, `bigquery` or `databricks` destination is refused by 0.3.3, so nothing happens.
- A `control` that a Pipeline takes from `settings.yaml` is not seen. 0.3.3 finds no records beside the data and starts from the beginning: with `append` that is a second copy of every row, and its `ops clean` can delete files that only the records of 0.4.0 name.
- Removing `control` brings no records back. Remove it only while no Pipeline has run with it. After one has, keep 0.3.x away from its bucket, or write the same block in its Pipeline file, which 0.3.3 refuses.

## From 0.3.2 or earlier to 0.3.3

If an agent uses Clyote over MCP, restart its client after you upgrade: Claude Code then shows the four tools it left out. The entry that `clyote mcp install` wrote stays as it is.

There is nothing to do in a project. The first `clyote create pipeline` writes `product.lock` and the files of `schemas/` again for the new release: commit them. Your pipelines and manifests are not changed. A project that a newer release wrote is refused as before: upgrade `clyote`, or add `--force` to replace the generated files.

## From 0.3.1 to 0.3.2

Your data, state and documents stay as they are, and the commands you use still run. A former spelling prints one line on standard error with the new one: `clyote validate NAME` is `clyote validate pipeline NAME`, and `--stage`, `--step` and `--stream` are now part of the name, as in `orders.transform`. Thirteen things behave differently:

- **An enrich stage that got no answer fails.** A model that does not exist, a request it refuses, a wrong key, or a run in which every row asked failed fails the run and commits nothing. Before, it could end as succeeded with empty rows.
- **A command on your machine reads the `.env` of the project** for the names the Pipeline references. A variable that is set wins, and `serve` never reads the file. `CLYOTE_DOTENV=off` turns it off.
- **Under `clyote mcp`, an `env:` reference reads only the names listed with `--secret-env`,** from the environment and from the `.env` file. A key you gave with `--pass-env` has to be listed with `--secret-env` now.
- **`clyote mcp --allow-pipeline` covers what a Pipeline reads too.** A listed Pipeline whose stage takes rows of another one is refused with `CLY-MCP-NOT-ALLOWED` until the other is on the list as well: add an `--allow-pipeline` for it. A stage that reads a Pipeline of another project cannot be allowed: leave the list out, or put both in one project.
- **A relative DuckDB `path` is read from the folder of the Pipeline file,** not from the folder you run the command in. When the database is only in the current folder, the command stops with `CLY-DUCKDB-PATH-ELSEWHERE`: move the file beside the Pipeline, or write its absolute path.
- **`clyote show` prints only a Pipeline, a manifest, a destination manifest or a run record.** Before, it printed any YAML or JSON file, also one that holds secrets, and so did the `show_*` tools over MCP. Replace a key an agent may have read.
- **A `basic` password that the manifest declares needs its secret.** Before, the request went out with an empty password. In a manifest for an API with no password, leave `password` out.
- **`clyote create manifest --json` prints one JSON document on standard output,** with the manifest under `content`. A refused argument, such as an unknown name in `remove pipeline` or `reset state` without `--yes`, exits with 64, not 2.
- **Redshift connects directly.** A proxy set in `HTTPS_PROXY` no longer applies to it, as to the other destinations: the job needs a route to the Redshift Data API, such as a VPC endpoint. The errors of Redshift and Snowflake give the status and not the text of the service, which can hold values of your rows: read that text in the query history of the service.
- **DuckDB neither downloads nor loads an extension by itself.** A view in a DuckDB file that needs `httpfs` or `fts` fails now.
- **The executable is larger and takes more memory to start,** because it holds every source and destination. Compared with 0.3.1, a load uses about 10 to 16 MiB more resident memory: check a job that runs close to its limit.
- **What a person reads at a terminal is new.** Without a terminal, with `--json` or with `--log-format json`, the events are as before. In plain text through a pipe, the line of a stream can now read `1 record read, 755 in the table`: take the numbers from `--json`.
- **A Pipeline that uses a new form** (a secret written as `from` and `expires_on`, `provider: ollama`, `allow_private_http`, `limits.deadline_seconds`) is refused by 0.3.1. Write the former one before you go back.

## From 0.3.0 to 0.3.1

Your data, state and documents stay as they are. Five things behave differently:

- **PostgreSQL change capture with `columns:`** stops with `CLY-POSTGRES-CDC-COLUMNS-CHANGED` after a listed column is renamed. Before, its values were left out. [Column selection](../reference/sources/postgres.md#column-selection) says how to go on.
- **MySQL change capture** reads invisible columns in the first copy too. A table that was already copied keeps its older rows without them until you reset the state of the stream.
- **The counts of values written as null** leave out what was already null in the source, and take in values that were not counted before. An alert on `rows_with_nulled_values` can change its number. The `valid_records` check gives the same verdicts.
- **`clyote mcp install`** says "added" only after it finds the entry in the client's configuration. A script that ignored a client that writes nothing now sees `CLY-MCP-CLIENT-COMMAND-FAILED`.
- **A Pipeline or a manifest that uses a new key** (`protect`, `notify`, `where`, `questions`, `min_clyote`) is refused by 0.3.0 as an unknown field. Remove those keys before you go back.

## From 0.2.0 to 0.3.0

Your data and state stay as they are, and your documents are still read: the output contract version is still 3 and `api_version` is still `clyote/v1`. What changes is what you type, what a schedule does, how a new Pipeline is laid out, and [a few runs that behave differently](#runs-that-behave-differently).

### Check your schedules first

1. **`run` and `serve` now run the `transform:` stages.** Remove a job that starts `transform run` after them, or run `PIPELINE.extract` to keep the two apart. While both exist, a stage started twice at once commits once; the other start exits 75 (`pipeline_active`).
2. **Enrich stages still wait for you.** `run` starts them only with `--with-enrich`, and `serve` only when the stage says `serve: true`.
3. **Add `--yes` to jobs that delete or rewrite committed data:** `repair` (also with `--abandon`), `reset state`, `ops clean`, `ops iceberg`, `ops migrate`, `ops repartition --from-plan`, `ops history index --collect`, `enrich ledger release`, and `ops flat-parts` with `--prune` or `--compact`. They ask first; without a terminal they stop with exit 64 and change nothing.
4. **`ops clean` deletes.** `ops gc` only listed unless you gave `--delete`. Write `ops clean --plan` for the list, and `ops clean --yes` to delete in a job.
5. **Start `clyote` and nothing else.** The archives and the image hold one executable. A job that started another file starts `clyote` with the word as its first argument, such as `clyote ops history`. The image has no `-ops` tag: pass `ops` as the first argument.

### Move the extraction under `extract`

A Pipeline now has one block for each step: `extract`, `transform` and `enrich`. The keys of the extraction move under `extract`, indented by two spaces:

```yaml
api_version: clyote/v1
kind: pipeline
id: orders
schedule: "0 6 * * *"

extract:
  source:
    manifest: orders
  destination:
    manifest: local
    config:
      format: parquet
      path: data
  streams:
    - name: orders
      sync_mode: full_refresh
  output:
    write_mode: overwrite
```

- **What moves:** `source`, `destination`, `streams`, `output`, `limits`, `resources`, `commit_granularity`, `async_download_origins` and `source_identity`.
- **What stays at the top:** `api_version`, `kind`, `id`, `schedule`, `interval_seconds`, `maintenance`, `transform` and `enrich`.
- **A stage that reads another stage** names it in its input: `stage: orders-clean` and `table: orders`, in place of `pipeline: orders-clean--orders` and `stream: orders`. The old form still runs.
- **A file with those keys at the top still runs,** and `validate` reminds you to move them. A file with both is refused.
- **State does not move.** The Pipeline keeps its `id`, so the next run goes on from the last commit. If you pin the file with `CLYOTE_PIPELINE_CONFIG_SHA256`, set the new digest.

### Runs that behave differently

A Pipeline that ran in 0.2.0 can do something else in 0.3.0 with the same file. Look for these before you upgrade:

- **`retry.handlers` of a manifest:** the first rule that matches decides, and the wait follows the `backoff` of that handler alone. In 0.2.0 a later handler could take over, and the backoffs were added together. Put the most specific rule first.
- **An incremental API stream reads the time of the last run again.** The saved cursor stops at the start of the run, so a record dated while a run was reading comes back in the next one. `append` writes it twice; `append_deduped` keeps one.
- **`step` in a manifest without the end of the window** is refused. Add `incremental.end_param`, or remove `step`.
- **Cursor values in a form the stream does not read** stop the run, when a page or the whole read holds none that can be read, with `CLY-EXECUTION-CURSOR-UNREADABLE`. Add the form the source sends to `incremental.read_formats`.
- **Decimals and times of a database** can have another text: `19.50` where 0.2.0 wrote `19.5`, and all digits of a long one. SQL Server `datetime` and BigQuery `TIMESTAMP` have the digits the server shows. In the first run after the upgrade, `append` can write once more the rows that share the last cursor value.
- **A cursor column with NULL in a database source** refuses the run with `CLY-SOURCE-CURSOR-NULL` and says how many rows have it. 0.2.0 left those rows out and said nothing.
- **Change capture refuses what it cannot deliver whole:** a table whose columns changed in a way it cannot place (`CLY-SOURCE-CDC-COLUMNS-CHANGED`), a MySQL server whose settings do not allow capture (`CLY-MYSQL-CDC-SETTINGS`), a log it cannot read (`CLY-SOURCE-CDC-LOG-UNREADABLE`), a MySQL column in a character set it does not know (`CLY-MYSQL-CDC-CHARSET`), a PostgreSQL relation whose changes the log does not name (`CLY-POSTGRES-CDC-RELATION-UNSUPPORTED`), and a SQL Server table without Change Tracking.
- **Change capture writes some values in another form,** the one a read of the table gives: `enum`, `set`, `timestamp`, `year`, `bit`, `binary` and geometry in MySQL, and arrays, timestamps and quoted column names in PostgreSQL. A `TRUNCATE` in MySQL is a marker row, and an update in BigQuery is one `u` row in place of a `d` and a `u`.
- **A CSV column that would lose part of a value as a number is text:** cells such as `00123` or `+5`, and integers or decimals too long for a number. A table that already has the column as a number needs it declared in `columns`.
- **A date or time that cannot be read** becomes null in a file destination, counted and warned about. It ended the run before. In a key, a cursor or a required column it still ends the run, and names the field.
- **`add_fields` without `value_type`** keeps a text such as `123` or `true` as text when the column takes text.
- **`serve` without a token** answers `403` to a request with an `Origin` header, which a browser adds. A page of yours that calls it needs [a token](deployment-contract.md).
- **`run` outside a terminal** prints `Stream <name>: <n> records` for each stream. For a `local` destination it no longer prints `file://` addresses, which named no file. Read `run --json` in a script.

### Going back to 0.2.0

The state works in both directions: 0.2.0 goes on from what 0.3.0 committed. Keep your old Pipeline files, because 0.2.0 does not read the `extract` block, and keep the 0.2.0 archive or the digest of its image.

### Old and new names

An old command does not run. It prints the new one and exits 64. The one exception is `--pipeline PATH`: it still works, hidden from the help, until a later release removes it. Write the name instead: `clyote run orders`.

<!-- command-check: off -->
| 0.2.0 | 0.3.0 |
|---|---|
| `pipeline create --pipeline NAME` | `create pipeline NAME` |
| `pipeline add` | `create stage NAME --pipeline P`; its `--transform-input` is `--stream` |
| `manifest create` | `create manifest NAME`, which reads the API unless `--offline` |
| `manifest import` | `create manifest NAME --from-openapi FILE` |
| `source pull` | `create manifest NAME --from-registry` |
| `manifest detect-pagination` | `detect pagination NAME` |
| `manifest infer-schema` | `infer schema NAME` |
| `pipeline list`, `source list`, `destination list` | `list pipelines`, `list manifests`, `list destinations` |
| `discover` | `list streams` |
| `inspect`, `source describe`, `destination describe` | `show pipeline`, `show manifest`, `show destination` |
| `destination check` | `check` |
| `dry-run` | `sample` |
| `read` | `sample --all` |
| `transform run`, `enrich run` | `run PIPELINE.STAGE`, and with `--with-enrich` for an enrich stage. Without a stage, `run` also extracts and loads |
| `transform validate`, `enrich validate` | `validate` |
| `transform describe`, `enrich describe` | `show pipeline PIPELINE.STAGE` |
| `transform develop`, `transform sample` | `sample PIPELINE.STAGE` |
| `transform serve` | `serve --rules` |
| `enrich plan` | `run --plan` |
| `enrich status` | `status PIPELINE.STAGE` |
| `ops gc`, `ops gc --delete` | `ops clean --plan`, `ops clean` |
| `enrich cache prune` | `ops clean --cache` |
| `repair plan`, `repair run` | `repair --plan`, `repair` |
| `repair list`, `repair abandon` | `list repairs`, `repair --abandon ID` |
| `state show` | `show state` |
| `state reset --stream-key S --confirm S` | `reset state PIPELINE.S`, with `--yes` in a job |
| `ops export` | `export` |
| `ops repartition plan`, `ops repartition apply` | `ops repartition --plan --out FILE`, `ops repartition --from-plan FILE` |
| `ops migrate --dry-run` | `ops migrate --plan` |
| `serve-token-digest` | `serve token-digest` |
| `status --run-id ID` | `show run ID --pipeline NAME` |
| `status --limit N` | `list runs NAME --limit N` |
| `validate --serve-project FILE` | `validate FILE` |
| `check --sample-pages N` | removed; `sample NAME` reads a page and shows its rows |
| `enrich describe --with-usage` | removed; `status PIPELINE.STAGE` says what the stage has spent |
<!-- command-check: on -->

### Scripts that read output or write files

- `create manifest`, `detect pagination` and `infer schema` write the manifest. Pass `--plan` to print it, as 0.2.0 did.
- `create manifest` reads the API to complete the manifest, with `--url` and with `--from-openapi`. Pass `--offline` where a job must send nothing, as 0.2.0 did.
- The span `clyote-ops.gc` is `clyote-ops.clean`.
- A Pipeline gives its secrets only to the manifest file it reads. A second file with the same `id` needs its own values.

### The repository address

The repository moved from `clyote/clyote-cli` to `clyote/clyote`. GitHub redirects links, downloads and `git` to the new address, and the image keeps its name, `ghcr.io/clyote/clyote`. The image of 0.2.0 carries the old name in its signature: set `CLYOTE_SOURCE_REPOSITORY=clyote/clyote-cli` when you check it with `deploy/resolve-image.sh`.

### Enrich stages that waited for labels

Rows that 0.2 wrote with an empty classification are not picked up by themselves. After you approve the taxonomy, run this once:

```sh
clyote run <pipeline>.<stage> --with-enrich --backfill <operation>
```

It writes the rows of the stage again and pays only for results that are not cached. From 0.3.0 on, the first run after the approval classifies the rows that waited.

### AI clients

Restart the client so that it reads the new tool list, and change the approvals you saved: `ops_gc` and `enrich_cache_prune` are `ops_clean`, every repair that writes needs `confirm`, and the prompt `create_connector` is `create_manifest`.

<!-- command-check: off -->
## Coming from Runnel 0.1.x

> **This section is new in Clyote 0.2.0.** Everything below the rule that closes this section is the upgrade history of the releases 0.1.0 to 0.1.11, kept as it was written, under the product's former name (Runnel). Read it only if you run one of those releases.

Clyote is the new name of Runnel, and the change is a **hard cut**. There are no aliases, no fallback reads of an old name and no migration of data: a name that changed is changed everywhere, and Clyote does not accept the old spelling. The first release under the new name is 0.2.0, from the repository `clyote/clyote-cli`, which is `clyote/clyote` since 0.3.0. The 0.1.x releases stay available where they were published, as history.

What this means for you: install Clyote beside the old binaries, rename what the table lists in your own files, and give Clyote a destination of its own.

### What changed, old to new

| What | Runnel 0.1.x | Clyote 0.2.0 |
|---|---|---|
| Executables | `runnel`, `runnel-ops`, `runnel-transform`, `runnel-enrich`, `runnel-mcp` | `clyote`, `clyote-ops`, `clyote-transform`, `clyote-enrich`, `clyote-mcp` |
| Environment variables | prefix `RUNNEL_` (for example `RUNNEL_LOG_LEVEL`, `RUNNEL_BIN`) | prefix `CLYOTE_` (`CLYOTE_LOG_LEVEL`, `CLYOTE_BIN`); the rest of each name is unchanged |
| Diagnostic codes | prefix `RNL-` (for example `RNL-CONTRACT-VERSION-NEWER`) | prefix `CLY-` (`CLY-CONTRACT-VERSION-NEWER`). Codes without a prefix, such as `commit_failed`, keep their name. A monitor that matches the old prefix matches nothing now |
| Document `api_version` | `runnel/v1` | `clyote/v1`. A manifest, Pipeline or other document that declares the old value is refused |
| Telemetry names | instruments and spans `runnel.*` (for example `runnel.commands`), events `runnel_*` (for example `runnel_command_finished`) | `clyote.*` and `clyote_*`; `service.name` is the executable's name, so it changes with it. Dashboards and alerts need the new names |
| Container image | `ghcr.io/juniorverli/runnel` | `ghcr.io/clyote/clyote`, tags `X.Y.Z` and `X.Y.Z-ops` |
| Request headers | `X-Runnel-Token` and the other `X-Runnel-*` headers | `X-Clyote-Token` and the other `X-Clyote-*` headers |
| Schema files and index fields | `schemas/runnel-*.schema.json`, `min_runnel` in `sources/index.json` | `schemas/clyote-*.schema.json`, `min_clyote` |
| Paths of a deployment | `/etc/runnel/...` and the other paths that carry the name | `/etc/clyote/...` and the like |
| Control columns of a stored table or file | prefix `_runnel_` (for example `_runnel_record_json`) | prefix `_clyote_` (`_clyote_record_json`) |
| Control area of a destination | the hidden folder `_runnel/` | `_clyote/` |

Any other name that carried the old word changed the same way, one for one.

One command line is new rather than renamed: `clyote transform ...`, `clyote enrich ...`, `clyote ops ...` and `clyote mcp ...` run the command of that name ([commands of the other surfaces](../reference/cli.md#commands-of-the-other-surfaces)). `runnel` 0.1.x refused `transform` and `enrich`. In 0.2.0 the names `clyote-transform`, `clyote-enrich`, `clyote-ops` and `clyote-mcp` work too; [0.3.0](#from-020-to-030) has `clyote` alone, and no `transform` word.

### Convert your own files

Documents, scripts and deployments you wrote are yours to change; Clyote does not convert them. Advice, not a tested procedure:

- In every manifest and Pipeline, set `api_version: clyote/v1`. A secret reference that reads an environment variable by its old name (`env:RUNNEL_...`) names the new variable now: set the new variable, and change the reference.
- Rename the environment variables of your jobs and services, the binaries and the image in your scheduler, and the paths in your units and manifests.
- Change every query, view and downstream job that selects a `_runnel_*` column to select the `_clyote_*` column of the same name.
- Change the monitors and dashboards of the diagnostic codes and telemetry names above.

### A destination written by Runnel

Clyote does not read, write or migrate a destination that Runnel wrote: not its hidden `_runnel/` area, not its `_runnel_*` columns, not its state. When a destination holds the control state that Runnel kept for a pipeline, and none that Clyote wrote, a run, a repair, a `clyote transform` or `clyote enrich` run, a view read and `clyote ops migrate` refuse it with `CLY-CONTRACT-FORMER-NAME-STORE` and write nothing there. Its hint, which `clyote explain CLY-CONTRACT-FORMER-NAME-STORE` prints offline, reads:

> Written by a 0.1.x release under the former name. Clyote does not read or migrate it: use a 0.1.x binary to read it, or write to a new location.

The first half says why the destination is refused: its data is as Runnel left it, and no Clyote command converts it, `clyote ops migrate` included. The second half is the choice you have, spelled out below. What the check looks for in each destination type is in the [output contract](../reference/output-contract.md#existing-data).

**A local directory destination is not checked.** It keeps its records under the same names in both releases, so nothing tells the two apart and Clyote does not refuse it. Point the Clyote Pipeline at a new directory; do not let it write into one that Runnel wrote.

Pick one of these:

1. **Keep using a 0.1.x binary for that destination.** Its last release reads and writes what it wrote. This is the way to finish a pipeline, to export its data, or to roll back.
2. **Write somewhere else.** Point the Clyote Pipeline at a new directory, bucket prefix, dataset or table prefix. No state carries over, so an incremental stream starts again from its configured start and reads the source from there; plan for that load, and for the quota of the source.
3. **Move the data yourself, if you need it in the new place.** Export it with a 0.1.x `runnel-ops export` and load it with your own means. Clyote provides no tool for it.

Do not rename the hidden folder or the columns by hand: the state, the commit pointer and the contract version in the folder were written for the old names, and a store edited that way is not one either version supports.

---

*The rest of this page is the upgrade history of 0.1.0 to 0.1.11, under the former name.*

This page is the operator's path from one release to the next, from 0.1.0 to 0.1.11. It lists what a release asks of you. It does not repeat every change: each release has its section in the [changelog](../../CHANGELOG.md), and a version that is not in the table below asks nothing of you beyond the rules that follow.

Every statement here is taken from the changelog, from the [output contract](../reference/output-contract.md#existing-data) or from the code at the commit that wrote this page. Where a statement is advice that follows from those facts and not a fact itself, it says so. The maintainers' own checklist for releases, dependency moves and fork dry runs is the [release and upgrades runbook](release-and-upgrades-runbook.md), not this page.

<!-- command-check: on -->
## Rules for every upgrade

- **Move all the binaries together.** `runnel`, `runnel-ops`, `runnel-transform`, `runnel-enrich` and `runnel-mcp` are released together and the images hold all five at one version ([release image](release-image.md)). `runnel` probes a companion it starts and refuses one whose version is not exactly its own (`RNL-COMPANION-INCOMPATIBLE`, exit code 2; [CLI reference](../reference/cli.md)). Upgrading by image digest does this for you; with tarballs, replace every binary you use.
- **Pin by digest.** `deploy/resolve-image.sh <version>` prints the digest of a release after `cosign verify` accepted its signature ([resolve a release image](deployment-contract.md#resolve-a-release-image)). Keep the digest you ran before: it is how you go back (see [Rolling back](#rolling-back)).
- **Do not skip a version that has a step.** The steps are in the table. Two are not optional: every pipeline must run once on 0.1.6 before it moves to 0.1.7 or later (see [Coming from 0.1.5 or earlier](#coming-from-015-or-earlier)), and a destination written before 0.1.8 must be migrated before the first run of 0.1.8 or later ([the contract migration](#the-contract-version-3-migration-of-018)).
- **A newer release reads only the forms it writes.** From 0.1.7 on, a release carries no reader for state, records or documents that an earlier release wrote in another form. That is why the table names a step where a form changed.
- **A newer state is refused, not guessed.** An older binary refuses a commit pointer of a version it does not know, and does not change it ([commit pointer archive, Rollback](commit-pointer-archive.md#rollback)).

## Version by version

| Version | What you must do | What you may notice |
|---|---|---|
| 0.1.11 | Nothing. The release changes no output column, stored state, Pipeline document or schema of `schemas/`. | `runnel destination check` of a `gcs` destination now asks the bucket for four permissions (`storage.objects.create`, `delete`, `get` and `list`) and fails with `RNL-DESTINATION-CHECK-FAILED` when the identity lacks one; before, it asked only for `create`, and a run on such an identity failed at its second commit, which replaces the commit pointer. Grant the permissions the check names, or a run fails there too. |
| 0.1.10 | Nothing. The release changes no output column, stored state or Pipeline document, and a schema of `schemas/` changes only by an added value (`jsonl`). | `format: jsonl` is a new output format of the object destinations (a JSON Lines file for each part, no compression); an existing destination keeps its format. A destination written by a newer output contract version is refused with `RNL-CONTRACT-VERSION-NEWER` and no longer with `control_state_invalid` (a monitor that matches that code for this case matches the new one; the refusal still writes nothing). A text error on standard error shows the action of its code and a line that names `runnel explain`; standard output and `--json` are unchanged, so a script that matched the old text of standard error must be read again. `runnel validate --json` of a Pipeline with stages prints the lines `Stage <id> (<key>): valid.` on standard error, so standard output is one JSON document. |
| 0.1.9 | Nothing. | A `files` source reads `s3://` and `az://` prefixes (an additive scheme; a build without the `s3` or `azure` feature refuses it with `RNL-FILES-SCHEME-UNSUPPORTED`). The xml decoder takes `namespaces`, and the default `refuse` behaves as before. Every `runnel` command that had no telemetry now writes one span, one `runnel.commands` count and one `runnel_command_finished` event, so a dashboard that counts commands sees more of them. |
| 0.1.8 | **Migrate every destination with `runnel-ops migrate`, before the first run** ([below](#the-contract-version-3-migration-of-018)), and change every query that selects `_runnel_data_json` to `_runnel_record_json`. | A run on a destination recorded as version 2 stops before it writes, with `RNL-CONTRACT-MIGRATION-REQUIRED`. Official source manifests moved into versioned folders (`sources/<id>/<x.y.z>/`); a bundle, a Pipeline or a state is unaffected because they name a manifest by id, and `runnel source pull <id>[@<version>]` fetches a newer version. A child stream of an incremental parent now soft stops (set `limits.soft_stop` to `1` for the old behaviour). `partitions.concurrency` now applies to a stream with a step cursor or a `files` block, and a memory limit that cannot hold the downloads is refused before the first request with `RNL-FILES-POOL-MEMORY`. A run that moved nothing carries `progress: false` in its `--json` result, with exit code 0. |
| 0.1.7 | See [Coming from 0.1.5 or earlier](#coming-from-015-or-earlier) if any pipeline has not run on 0.1.6. Also: a `transform` or `enrich` key of a Pipeline must be a map of stages (`<tool>: {<stage-id>: {...}}`), or the file is refused with `RNL-STAGE-ID-INVALID`; `runnel repair --dedup none` is now `--dedup replace`, with no alias, and replaces the period instead of only adding; a saved `runnel repartition` plan of version 1 is refused, so plan again; the `runnel.service` unit runs `/etc/runnel/pipelines/example-pipeline/pipeline.yaml` (the bundle layout). | A PostgreSQL or MySQL table that lacks a column of the output contract is no longer extended in place: the run stops with `schema_type_conflict`. A DuckDB table written before the output contract (a `data` column, no raw id) is no longer detected: drop it or use a new table prefix. A flat-parts record of the earlier numbering is not read, and the stream's publication stays pending until that record is removed. The refusal of a Pipeline that holds no transform stage is `RNL-TRANSFORM-STAGE-REQUIRED`; the code of the same name with `BLOCK` in place of `STAGE` no longer exists. Output contract version 1 is no longer recognised. |
| 0.1.6 | **Run every pipeline once on 0.1.6.** It accepts the state that 0.1.5 and earlier wrote, once; 0.1.7 does not. A stream that was also edited before that first run cannot be matched and is refused: reset its state. | A datetime cursor stops at a ceiling (`incremental.beyond: clamp` by default); a stream that relied on a cursor ahead of the run's clock sets `beyond: allow`. `schema_normalization: default` no longer rewrites `_runnel_record_json`: the raw payload keeps the record as the source sent it. `retry.max_attempts` above 6 is refused by `runnel validate`. An incremental `append` stream over an `incrementing_count` cursor skips the rows it already published at the committed value. With `--max-runs` and `--json`, the result adds `run_ids`. |
| 0.1.5 | Nothing. | Telemetry additions and two fixes. |
| 0.1.4 | Nothing. | Changes to tests and repository checks only. |
| 0.1.3 | Nothing. | Documentation and naming only; no behaviour change. |
| 0.1.2 | Stop using `runnel state import` and the MCP tool `state_import`: the importer is removed (`runnel manifest import --from openapi` stays). A script that read the `enrich: ...` text on standard error of `runnel-enrich` reads the structured events now (`runnel_enrich_stopped`, `runnel_enrich_warning`, `runnel_enrich_ledger_entry`; match the code, `reason` or `ledger_entry`). | Request, file and feature metrics carry `pipeline_id` (a dashboard that groups them gains a series for each pipeline). A run that ended `unknown` logs at ERROR. The `401` event of `runnel-transform serve` is `runnel_transform_serve_unauthorized`. The upload of a raw file is repeated after a transient failure of the store. |
| 0.1.1 | A monitor that matches `commit_failed` must also match `commit_concurrent_modification`, `commit_cursor_state_too_large` and `commit_pointer_too_large`, which three causes now report under their own code. A replay of the key and `runnel status` still say `commit_failed`. | One lifecycle event for each stream. |
| 0.1.0 | The first release. Nothing to migrate from it. | |

**From a release candidate.** `0.1.0-rc.2` renamed the connection to the pipeline everywhere (the document `kind`, the commands and flags, the environment variables, the diagnostic codes, the control records and the object paths of a store) with no alias and no fallback read: a document, a folder or a store written by `0.1.0-rc.1` is not read by `0.1.0-rc.2` or later, and no migration is shipped. `0.1.0-rc.3` made three breaking changes that `0.1.0` keeps: a run refused because another run holds the pipeline exits `75` and not `3`; a failed `run --json` writes its error object to standard output; and `GET /status` without a `run_id` answers with the list of the newest runs. Start from a new destination or from a copy you migrate yourself.

## Coming from 0.1.5 or earlier

0.1.6 accepts, once, the state and the output identity that 0.1.5 and earlier wrote; 0.1.7 has no reader for them. The way through is the release between:

1. Upgrade to 0.1.6 (all binaries), and run every pipeline once, so that each stream commits and writes its identity in the current form. A stream whose runs stay idle keeps the old form until a run commits records, and repeats the event `runnel_state_identity_migrated` until it does.
2. Then upgrade to 0.1.7 or later.

If a pipeline went straight from 0.1.5 or earlier to 0.1.7 or later, nothing is lost or touched, and these are what you see:

- A stream's cursor is not matched against the old names. The first run goes through the cursor-change rule: it continues from the stored value when that value reads under the current cursor, and starts the stream again from its configured start when it does not, with a warning and the event `runnel_stream_definition_changed` (`changed_continued` or `changed_restarted`).
- An append to a partitioned stream's view written by 0.1.5 or earlier is refused with `RNL-COMMIT-APPEND-IDENTITY-MISMATCH`. Run it once on 0.1.6, or reset the stream's state with `runnel state reset`.
- A repair left open by 0.1.5 is not matched: a repair of an overlapping range is refused as overlapping until that entry is abandoned, and a repair on a stream whose cursor is still in the old form is refused as an identity mismatch until a normal run has rewritten it.

## The contract version 3 migration of 0.1.8

Output contract version 3 renamed one column. `_runnel_data_json`, the whole record as lossless JSON, is `_runnel_record_json`, with the same value and the same place in the order. Nothing else changed, so a destination of version 2 holds the same values under one old name. A run, a repair, `runnel-enrich` and `runnel-transform` against a destination that holds version 2 data stop before they write anything, with `RNL-CONTRACT-MIGRATION-REQUIRED`, and Runnel never writes version 3 rows into a version 2 folder or table. A destination that holds nothing and records no version is new, and is created as version 3 ([Existing data](../reference/output-contract.md#existing-data)).

`runnel-ops migrate --pipeline <file> [--dry-run] [--json]` moves a destination to the current version in place ([CLI reference](../reference/cli.md#clyote-ops-migrate)). It is stepwise (version 2 to 3 is the only step today, and a later version adds one), idempotent and resumable.

### What it needs

- **A `runnel-ops` that can open the destination.** The `ops` image of a release is built with the default features of `runnel-ops`, `gcs`, `local` and `otel-otlp`. A destination of another type needs a `runnel-ops` built with its feature: without it the Pipeline is refused with `RNL-TYPE-NOT-COMPILED` ([build features](build-features.md#clyote-ops-features)). The features that exist are `s3`, `azure`, `duckdb`, `bigquery`, `databricks`, `postgres-destination`, `mysql` and `mssql` (`runnel/ops/Cargo.toml`); build the image with `--target ops --build-arg RUNNEL_OPS_FEATURES=<list>`. That file declares no feature for ClickHouse, Snowflake, Redshift, Google Sheets, Pub/Sub or Kafka, so a `runnel-ops` built from it has no way to open those types; I read this from the manifest and did not run it, so check it with a dry run before you plan a window around such a destination.
- **The Pipeline file.** The one you run with. A file that declares `transform` or `enrich` stages migrates their pipelines too ([stage outputs](#stage-outputs)): give the command the file that declares the stage.
- **The pipeline lease.** The command takes the pipeline's lease and refuses while a run holds it (`pipeline_active`, exit code 2, nothing changed). A pipeline that never ran holds no state (`pipeline_not_found`, exit code 2): there is nothing to migrate, and its first run creates it as version 3.

### Order of operations for a fleet

This order is advice that follows from the facts above, not a rule the code enforces.

1. **List the files.** One file for each pipeline that writes a destination, plus the file that declares each Runnel Transform or Runnel Enrich stage. Run the command once for each file. A stage over a pipeline's view is migrated by the file that declares the stage; the origin is migrated by its own file.
2. **Plan one window for the destination and its readers.** Change every view, query, dbt model and dashboard that selects `_runnel_data_json` to select `_runnel_record_json`. On a table destination do it in the same window as the migration, because the rename is immediate. Kafka messages and Pub/Sub attributes already sent keep the old field name, and a consumer reads `_runnel_record_json` from the first message after the upgrade.
3. **Stop the writers.** Pause the schedulers, the `interval_seconds` loops and `runnel serve` timers, the orchestrator tasks, and the `after:` triggers and scheduled jobs of the stages. The lease already makes a run that starts during the migration refuse with `pipeline_active`; stopping them keeps those refusals out of your alerts.
4. **Upgrade the binaries** to the release you are moving to, all of them ([rules](#rules-for-every-upgrade)). The first run on the new binaries refuses until its destination is migrated, and writes nothing.
5. **Dry run each file.** `runnel-ops migrate --pipeline <file> --dry-run` opens the destination for reading, reports what each stream would get (`status` `planned`, the streams, `steps_remaining`) and writes no part, no pointer, no version record and no rename. Read the report for a refusal before you start: an Iceberg-published destination (`RNL-CONTRACT-MIGRATION-UNSUPPORTED`), a Databricks table without column mapping, a table that holds both names, and a column something else depends on all stop here with nothing changed (see [limits](#limits)).
6. **Copy what you could not rebuild.** If you may need to go back, copy the destination now: there is no command that moves a destination back ([Rolling back](#rolling-back)).
7. **Migrate each file.** `runnel-ops migrate --pipeline <file>` (add `--json` for one report object). Exit code 0 with `status` `migrated`, or `current` for a destination that was already at the version. Run the files one after the other.
8. **Resume the writers,** and read `runnel status` after the first run of each pipeline.

The command in a container is the `ops` image with the arguments of the command (its entrypoint is `runnel-ops`); a Cloud Run Job or a CronJob with `args: [migrate, --pipeline, <path>, --dry-run]` is the same call. [Cloud Run scheduling](cloud-run-scheduling.md) and [Kubernetes deployment](kubernetes.md) show where the Pipeline file comes from.

### What it does

- **Object stores** (local, GCS, S3, Azure Blob; Parquet, Avro, CSV and ORC). Each committed part is read, written again with the column renamed (the same rows in the same order, the same compression, and the version in the file's metadata where the format has one) under a new name, `contract-3-...`, and read back and checked before anything names it. The commit pointer is then published once, atomically, with the new parts; the version is recorded; and the old parts are deleted last. A part that cannot be read, or whose row count differs after the rewrite, stops the command before it publishes anything. The history entries of a migrated view name the new parts.
- **Tables** (DuckDB, PostgreSQL, MySQL, SQL Server, BigQuery, Snowflake, Redshift, ClickHouse, Databricks) get `ALTER TABLE ... RENAME COLUMN` for their dialect, in one transaction where the destination has transactional DDL (DuckDB, PostgreSQL, SQL Server and Redshift), and the version is recorded after the renames. ClickHouse keeps no commit control store and records no version: a run refuses a table that still has the old column. The renames of BigQuery, Snowflake and Redshift tables have no test against a service and are experimental.
- **Google Sheets, Kafka, Pub/Sub and devnull.** A Sheets tab gets its header cell renamed; Kafka, Pub/Sub and devnull hold no column, and the command records the version in the destination's `control` location when it has one.

### A stopped migration, and how to resume

A migration that stops leaves a destination that the next run of the command finishes. Nothing already extracted is lost: the old parts are deleted only after the new pointer is published, and a table is changed with the destination's own rename in one transaction where it has one.

- **How it shows.** The command exits `1` with `migrate_failed`, the closed `stage` it stopped at (`open`, `recover`, `version`, `identity`, `rewrite`, `objects`, `tables`, `external` or `record`) and the `cause`; with `--json` that is the failure object. It writes one `runnel_migrate_failed` event (ERROR, with the `stage` and the `code`) and counts `runnel.migrate.failures{stage}` ([observability](observability.md)). A refusal that changed nothing exits `2`.
- **What a run does meanwhile.** Until the version is recorded the destination reads as version 2 and a run refuses with `RNL-CONTRACT-MIGRATION-REQUIRED`. After the version is recorded but before the old parts are deleted, the destination is current and runs go on; the next call of the command deletes the parts that remain and says how many in `parts_settled`.
- **To resume,** run the same command again with the same Pipeline file. It finds the parts it wrote, finishes the pointer, the record and the deletion, and repeats nothing. A stage or output that was already moved is found current. With several pipelines in one file the command stops at the first one it cannot migrate and names it (`pipeline_id` in the failure); what it moved before stays moved.
- **Use the same build to resume.** A migration stopped under one build and resumed under another that writes Parquet or ORC with another library version is refused on the part the first build stored, because the footer of the file names the library. Finish a migration with the build that started it. If you cannot, delete the `contract-3-*` parts that the stopped attempt stored and run the command again; the old parts are still there until the deletion step. (An Avro part is the same bytes whenever it is rewritten, so this concerns Parquet and ORC; a test holds that Parquet, Avro, CSV and ORC give the same bytes for the same part under one build.)
- **A refusal with its own instruction.** `databricks_column_mapping_required` names the `ALTER TABLE ... SET TBLPROPERTIES` statement to run once you have checked that every reader of the table supports reader version 2. `migrate_columns_conflict` means a table holds both names: merge the columns or drop the one you do not need. `migrate_column_dependency` means something that Runnel does not make again depends on the column (a view, function or procedure that reads it, a computed column or filtered index over it, or a check that is not its own JSON check, in SQL Server; an index that names it, in DuckDB): drop that object, run the command, create it again over `_runnel_record_json`.

### The moved-part records

For each part it replaces, the migration writes one small immutable record, `pipelines/<id>/contract-moved-v<N>/<sha256 of the old path>.json`. It names the old part (path, generation, digest, size, rows), the part that took its place, the stream and the output identity before and after. It is written before the pointer is published and is kept for good ([Existing data](../reference/output-contract.md#existing-data)).

The records exist because everything written before the migration still names the old parts: each run's commit record and manifest, the entries archived out of the pointer, a repartition's record, and the cursor that another pipeline keeps over the view. A reader that meets a part that is gone asks there before it concludes the part was lost. Do not delete these objects and do not let a retention or lifecycle rule remove them; that follows from the readers the output contract names, and the commit-pointer page gives the same rule for the objects under `pointer-archive/`, `view-segments/` and `run-index/` ([retention](commit-pointer-archive.md#retention)). Garbage collection (`runnel-ops gc`) collects a migrated part like any other part, only after the migration is recorded as complete and once nothing names it.

### Limits

Written in the changelog of 0.1.8 and the output contract page, as they stand:

- **Iceberg-published destinations are not migrated** in place: the command refuses with `RNL-CONTRACT-MIGRATION-UNSUPPORTED` and the output says why. The manifests of an Iceberg table name the data files and Runnel reads them by column name, so publish the stream to a new table (a new pipeline id or table name) and drop the old table once its readers use `_runnel_record_json`.
- **A cursor over a part with no record** (a destination migrated by an unreleased build, not by 0.1.8) reads the view again. A migration of 0.1.8 writes a record for every part.
- **A tool of your own** that reads an archived history entry and then reads the bytes of the part it names finds the part gone: resolve it through the moved-part record or through the current view.
- **A deletion record too large for one record, or a store that cannot delete objects:** the superseded parts stay and the report says so. Running the command again deletes what an earlier attempt left.
- **State under a stage id that the file no longer declares is not found.** Put the stage back in the file, run the command, and remove it afterwards.
- **Not covered by an end-to-end test** in 0.1.8: a repartition before the migration followed by a run, a stage over a migrated origin, overwrite and deduplicating runs after the migration, and garbage collection after a full refresh. Each has a unit test only. A destination of those shapes is migrated like the others; watch its first runs.
- **SQL Server** makes the check on the column again after the rename and validates it against the rows, which reads the table once and holds its lock meanwhile; plan a window for a large table. **DuckDB** drops the indexes of the tables it renames and makes them again in a second transaction; a failure of that one leaves the names as they were and makes the indexes again.
- **Databricks** renames a column only on a Delta table with column mapping. Runnel does not change the table protocol itself.

### Stage outputs

A Runnel Transform or Runnel Enrich stage keeps its state in a pipeline named by the stage id, and writes each output table through the pipeline `<stage>--<table>`. 0.1.7 left each of them in the destination like any other pipeline, so all of them read as version 2 and are refused after the upgrade. `runnel-ops migrate --pipeline <file>`, given the document that declares the stage, moves them in the same command and the same way as the Pipeline's own destination: the parts of an output are rewritten (a table is renamed), and the stage's own pipeline, which holds no rows, has its version recorded. There is no flag for a stage; the document names every id, and the `--json` report lists each pipeline under `stages` (`tool`, `stage`, `table`, `pipeline_id`). A stage or output that never ran is `new` and is not created. A stage whose destination type no stage writes to is `skipped`.

`runnel-transform run` and `runnel-enrich run` check the contract version of the stage and of every output pipeline before they read the origin, run a query or call a model, and refuse with `RNL-CONTRACT-MIGRATION-REQUIRED` while any of them holds version 2 data, so no output commits and no model call is paid for first. A stage that reads another pipeline's view (`runnel-view`) of a version 2 origin refuses the same way: migrate the origin's own file first. One stage case is not covered: ClickHouse keeps no commit control store, so a ClickHouse output table is refused by the nested run, after the producer ran.

### From an MCP client

`runnel-mcp` has the tool `ops_migrate` (0.1.8 and later), which runs `runnel-ops migrate` ([MCP server](mcp.md)). It takes the Pipeline document, `dry_run` and `timeout_seconds`. A call with `dry_run` true is a read: it needs no `confirm` and does not count against `--max-destructive-calls`. A call that migrates rewrites committed data, so it is of the delete class and takes the typed `confirm` `<pipeline id>:migrate`. The server stops any tool after 900 seconds, while the command's own limit is longer; a migration that stopped halfway is finished by calling the tool again. For a large destination, run the command from a shell or a job instead of a tool call.

## Rolling back

What a rollback can and cannot do, from the facts above:

- **Before you migrate** (new binaries, destinations still at version 2): a run, repair or stage run that is refused with `RNL-CONTRACT-MIGRATION-REQUIRED` has written nothing, so you can put the previous digest back. Do not let the old binaries and the new ones write to the same destination at the same time.
- **After you migrate, there is no command that goes back.** The migration has one direction (each step moves a version to the next, and the code holds no step the other way), the old parts are deleted, and a table's column is renamed. The way back is a copy you took before step 6, restored as a whole: the data and the control state under the destination's `_runnel/control/pipelines/<id>/`, or the control table of a database destination, together. Restoring only one of them is not a rollback this page can describe. A copy is your own measure; Runnel does not make one.
- **Binaries up to 0.1.7 must not write to a migrated destination.** They do not read the contract version record (the refusal starts in 0.1.8), so nothing in them stops at the version. What they would do is not guarded, and the rest of this item is inferred from the 0.1.8 text, not run: on an object store the commit protocol compares the identity of the output, which includes the control column names, so an append under the old names should be refused with `RNL-COMMIT-APPEND-IDENTITY-MISMATCH`; ClickHouse, Kafka, Pub/Sub and devnull record no version, so an older binary would be expected to write the old column or field name beside the new one and split the stream. The same holds for a destination that 0.1.8 or later created as version 3.
- **A migration that stopped is not a rollback point.** Finish it ([above](#a-stopped-migration-and-how-to-resume)) before you run any binary against the destination.
- **The commit pointer has its own limits.** A binary built before view segments, the archive, the run index or maintenance refuses a pointer of a later version, which is an outage for that pipeline until a binary with that support is redeployed. [Commit pointer archive, Rollback](commit-pointer-archive.md#rollback) says which command lowers the pointer (`runnel-ops history index --remove`) and what it cannot lower.
- **Queries and dashboards** that you changed to `_runnel_record_json` change back with the destination, not before.
