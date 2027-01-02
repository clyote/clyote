# Upgrading

How to move a deployment to a newer Clyote and how to go back.

## From 0.1.9 to 0.1.10

Your Pipelines, documents, stored state and tables keep working, and no Pipeline starts over.

What you can meet:

- **A schedule that ended with exit code 0 can now fail with `CLY-SOURCE-CURSOR-VALUE-OVER-LIMIT`.** You meet it with a database source, two or more streams with a `cursor_field`, and one value of a cursor, such as a day, with more rows than a run may read. In 0.1.9 the streams before it could fill every run, so the schedule ended well and never came to that value. Each stream now gets its turn, so a run comes to it and says so. No row is lost. The other streams go on loading, but about every second run fails until you act: raise the limit that the message names, such as `limits.max_records` or `limits.max_pages`, or use a cursor with more different values.
- **A run no longer always begins with the first stream of the file.** With two or more streams with a `cursor_field` over a database source, it begins with the one that the runs before left waiting the longest, and after a failed run one stream further ([several streams in one Pipeline](../reference/sources/README.md#cursor-columns-of-database-sources)). The log says it with the event `clyote_stream_turn`. Nothing changes for a Pipeline with one such stream, or while no run fails and every run reads all its streams to their end. After a failed run the start stays moved until a run commits something. With a destination in object storage, a run that finds nothing new commits nothing, so the event comes back in each of these.
- **When every second run is stopped or fails for another reason, one stream can go on waiting.** Each stream gets its turn within a fixed number of runs only while the runs that fail do so because of a value that fits in no run. With a strict alternation of runs that end well and runs that are stopped, or lose their connection, a stream that loaded in 0.1.9 can stop loading, with exit code 0 and `windows_remaining: true` in the runs that end well. Starting the stopped run again with its key does not change that. Run a second command right after one that ended well, or give `--max-runs` a number high enough that the command reads every stream to its end ([when a stream still waits](../reference/sources/README.md#when-a-stream-still-waits)).
- **Such a run reads the record of the last run first, and of more runs while streams wait.** With *n* streams that always have more rows than a command may read, and `--max-runs` *M*, the first run of each command reads (*n* − 2) × *M* + 1 records: 2 for three streams and single runs, 5 with `--max-runs 4`, and 9 for four streams with it. The other runs of the command read none. It reads 64 at most, and can come to that in every command while two or more streams have a value that fits in no run. It also stops after 10 seconds in all (30 with Snowflake and Redshift). A record is an object of a directory or bucket, or a row of the control table. On Snowflake and Redshift each is one more statement on the connection of the run. None is read where the commit pointer already shows that no stream waits. ClickHouse needs no statement more: the one it sends looks back over 256 runs at most.
- **A refusal of a source keeps its code with a ClickHouse destination too.** A run that a database source refused ended with `source_execution_failed` there. It now ends with the code of the refusal, such as `CLY-SOURCE-CURSOR-VALUE-OVER-LIMIT`. Change a rule that waits for the old code.
- **A ClickHouse address that redirects is an error.** When something in front of the server answers a request with a redirect, the run now fails with `clickhouse_http_error`. 0.1.9 took that answer for a statement that ran. Put the address the redirect names in `url`.
- **A source that needs records its destination does not keep is refused.** These Pipelines never loaded a row: a run with a file to read or a job to start failed with `source_execution_failed`. `clyote validate pipeline` now refuses them with `CLY-SOURCE-DESTINATION-INCOMPATIBLE`, and so do a run, `--plan`, `check`, and `--sample` with `--no-keep` or `--all-records`. `clyote run pipeline NAME --sample` alone works, because it keeps its rows on this machine and does not use the destination. A run with nothing to do ended with exit code 0 before, and is refused too: one that found no file, or that started no job because the parent had no rows or the start of the stream is in the future. They are:
  - A `files` source with a ClickHouse destination. Load the files into [another destination](../reference/destinations/README.md).
  - A stream of an API that starts an [asynchronous job](../reference/clyote-manifest.md#4-asynchronous-jobs), or has such a stream as its parent, with a ClickHouse or `devnull` destination. Load it into another destination.
  - The same stream with a Kafka, Pub/Sub or Google Sheets destination that has no `control` location. Set [`control`](../reference/destinations/pubsub.md#incremental-streams-and-the-control-location) in the destination.
- **The answer of the service says that work is left.** `POST /run` and `POST /pubsub` of `clyote serve` now answer with `windows_remaining: true` after a run that read a part and left the rest. 0.1.9 left the field out. The next request goes on from there.
- **A copy of an orchestrator example keeps what it does.** One made before 0.1.10 shows a run with work left (`windows_remaining: true`) as finished. [Work left after a run](orchestrators.md#work-left-after-a-run) says what to add to it.

## From 0.1.8 to 0.1.9

Your Pipelines, documents, stored state and tables keep working, and no Pipeline starts over.

**To do, for a scheduler that runs a Pipeline with a database source and a `cursor_field`:**

- **One run a day may no longer load a large table that shares its Pipeline** (fixed in 0.1.10, where each stream gets its turn). You can meet it when a stream before that table has new rows in every run, and one new value of the table's cursor, such as a day, has more than 8,192 rows and does not clearly fit in the run (see "one part behind" below). Each run then ends before that value with exit code 0 and `windows_remaining: true`, and the next one starts with the other stream again, so the table can wait for ever. 0.1.8 loaded it. Add `--max-runs 2` or more to the command, or give the table a Pipeline of its own.
- **A run that used to fail can now end well with work remaining.** In 0.1.8 a stream with more new rows than a limit of the Pipeline (`max_records`, `max_pages`, `max_total_bytes`) failed with exit code 3 and committed nothing. In 0.1.9 it commits the part it read and ends with exit code 0 and `windows_remaining: true`. The streams of a Pipeline share the limits, and a table read whole comes first: when it leaves no room for the next one, the run still fails and commits nothing. Raise the limit, or give that table a Pipeline of its own. Exit code 0 alone no longer says that the whole table is loaded. Check `windows_remaining` in the `--json` result or in the run record, and run again while it is `true`, with a new `--idempotency-key` each time: the key of a finished run returns its stored result and reads nothing. Or add `--max-runs N` to the command, which runs up to N times with one key. With the default limits a part of a PostgreSQL, MySQL, SQL Server or DuckDB table has at most 51,200 rows, because `max_pages` bounds it too ([how many rows a part has](../reference/sources/README.md#cursor-columns-of-database-sources)). A step that needs the whole table waits until `windows_remaining` is absent.

What you can meet:

- **A slow read of a database ends a part before its deadline.** From the `limits.soft_stop` share of the deadline (0.8 by default) the stream commits what it read, between two values of the cursor. To read up to the deadline, set `limits.soft_stop: 1`.
- **A table over a limit has a code of its own.** A `full_refresh` that does not fit fails with `CLY-SOURCE-READ-OVER-LIMIT` instead of `execution_failed`, commits nothing as before, and `retryable` is now `false`: the next attempt meets the same limit. One cursor value with more rows than a run may read fails with `CLY-SOURCE-CURSOR-VALUE-OVER-LIMIT`. An alert that matches `execution_failed` needs the two codes.
- **More refusals of a source keep their code.** With a DuckDB, PostgreSQL or BigQuery destination, a run that a database source refused (a NULL in the cursor column, a column that is not there) ended with `execution_failed`. It now ends with the code of the refusal, such as `CLY-SOURCE-CURSOR-NULL`, as with the other destinations. The run record keeps `execution_failed`, which older releases read.
- **A Pipeline that reads one table whole and another by a cursor.** When the second does not fit in one run, each run you start yourself reads the whole table again, which `write_mode: append` adds again. A `--max-runs` chain reads it once: a database stream that one run read to its end is left out of the later runs, and out of their results. A Databricks destination is the exception: each run of a chain reads every stream there. Finish a chain that was stopped with the release that began it: 0.1.8 does not know which streams to leave out, and fails with the same key. After such a try 0.1.9 fails with that key too: use another key, which reads the whole tables once more.
- **A database is asked for a limited number of rows.** An incremental statement has a `LIMIT` (`TOP` in SQL Server) of what the run may still read, and one table can show two queries in a run, when the run [reads a large value again](../reference/sources/README.md#cursor-columns-of-database-sources).
- **A load that 0.1.8 finished in one run can be one part behind.** You meet it when one value of the cursor, such as a day, has more than 8,192 rows and comes after other values, and one of these is so: reading the table up to the end of that value takes more than about a quarter of `limits.deadline_seconds`; or the source is BigQuery, the load needs more than about half of `limits.max_total_bytes`, and the run has not the requests left to ask for the value twice. The run then ends before that value, with `windows_remaining: true`, and no row is lost or repeated. The next run starts with that value, unless a stream before it in the Pipeline has new rows again: then the value can wait for ever (fixed in 0.1.10). Add `--max-runs 2` or more to load it in the same command, or raise the limit that is near: `limits.deadline_seconds`, or for BigQuery `limits.max_total_bytes` or `limits.max_requests`.
- **The end of a page may be missing from rows 0.1.8 derived.** `html_to_markdown` dropped what follows a `<template>` with a `<table>` that has no end tag in it, which a browser shows. 0.1.9 keeps it, in the rows it derives from now on. A `full_refresh` stream is read again whole, so its pages have the text after the next run. For an incremental stream with `append_deduped`, run `clyote reset state pipeline NAME.STREAM` and then the Pipeline: the pages are read again, and each replaces its row unless its cursor is lower than the stored one. With `append`, a reset adds every page a second time, after the old rows.

## From 0.1.7 to 0.1.8

Your Pipelines, documents, stored state and tables keep working, and no Pipeline starts over.

**To do, for an MCP server started with `--allow-destination-location`:**

- **An entry without a port names the default port of its type**: 3306 for MySQL and 1433 for SQL Server, as 5432 for PostgreSQL. Where a MySQL or SQL Server destination is on another port, write the port in the entry: `host:port/schema`. The refusal prints the entry. An entry for the default port keeps working, with the port written or not.
- **The records of a `view` source's origin are a place of the list.** Where the `origin` of a view has a `control` block, add an entry for that place, also when it has no `control_secret`: `s3://bucket`, `gs://bucket`, `azure://account/container`, `host/database` or `host:port/database`. The refusal prints the entry.

What you can meet:

- **A very large compressed transaction stops a MySQL change capture.** One that unpacks to more than 512 MiB, or than `limits.max_total_bytes` where that is more, ends the run with `CLY-RUN-BUDGET`. The message gives its size: raise `max_total_bytes` above it (16 GiB at most) and run again. The position is kept, and no reset is needed.
- **The text of an open dialog may be missing from rows 0.1.7 derived.** `html_to_markdown` of 0.1.7 dropped a `<dialog open popover>`, which a browser shows. 0.1.8 keeps it, in the rows it derives from now on. A `full_refresh` stream is read again whole, so its pages have the text after the next run. For an incremental stream with `append_deduped`, run `clyote reset state pipeline NAME.STREAM` and then the Pipeline: the pages are read again, and each replaces its row unless its cursor is lower than the stored one. With `append`, a reset adds every page a second time, after the old rows.

## From 0.1.6 to 0.1.7

Your Pipelines, documents, stored state and tables keep working, and no Pipeline starts over.

What you can meet:

- **A MySQL `json` column may hold a neighbouring number.** Up to 0.1.6, a whole number past 64 bits inside a JSON array or object, written with all its digits, could be stored as another double: 10^30 as `9.999999999999999e29`. It is stored as `1e30` now. A row already written keeps the old number until it is written again, from a source that still returns it: a `full_refresh` stream with `overwrite` or `overwrite_deduped` does that at its next run. For an incremental stream with `append_deduped`, run `clyote reset state pipeline NAME.STREAM` and then the Pipeline: a row is replaced unless the source now gives it a lower cursor than the stored one ([write modes](../reference/destinations/mysql.md#write-modes)). With `append`, the rows are added a second time, after the old ones. MySQL itself reads some numbers one step off, such as `0.38595771669529844`, and writing the row again does not change that.
- **An `enrich` stage with a very short time limit is refused before its first model call.** A `limits.deadline_seconds` of 30 or less with one output table, or 50 or less with two, left a run that had both to write no time to commit: it paid for its calls and failed. `validate pipeline` now warns of it and says the least value that works. The default, 600, is not affected.

## From 0.1.5 to 0.1.6

Your Pipelines, documents, stored state and tables keep working, and no Pipeline starts over.

**Two things to do, for an MCP server:**

- Over MCP, a destination read with a secret (`password_secret`, `secret` or `control_secret`), or at an `s3` or `azure_blob` `endpoint` of its own, needs `--allow-destination-location`; the refusal gives the entries to add. Pass an AWS key with `--secret-env`.
- **An entry without a port names PostgreSQL port 5432 alone.** Where a destination or a `control` place is PostgreSQL on another port, and an entry without a port allowed it (`host/schema` for a destination, `host/database` for control records), the call is now refused, `run` and the other tools that write included. Write the port: `host:port/schema` or `host:port/database/schema` for a destination, `host:port/database` or `host:port/database/schema` for control records. The refusal prints the entry. An entry for port 5432 keeps working, with the port written or not. An IPv6 address is written in brackets, with a port or without: `[2001:db8::1]:5432/shop/public`.

What you can meet:

- **`data/` of an `s3` destination may be behind.** In 0.1.4 and 0.1.5 (earlier releases with `layout: flat_parts`) a later run could leave its files out of `data/`, or with `overwrite` leave an earlier list there, and only warn (`superseded_publication`). No row was lost: `query` and `export` answered right. The next run, with new rows or with none, writes what `data/` lacks. That warning is no longer written.
- **A key that every retry refuses** (`CLY-COMMIT-INVALID-PREPARED-OUTPUT`), left by a run of 0.1.0 to 0.1.5 that was killed while it recorded its first rows, stays refused: run with a new `--idempotency-key`, or with none. The killed run published nothing.
- **`query` and `export` hold to `CLYOTE_PIPELINE_CONFIG_SHA256`**, as `run` does. Where the variable is set for one Pipeline and another is queried or exported, the command is refused (`CLY-RUN-PIPELINE-CONFIG-MISMATCH`): run it without the variable, or set it to the digest of that file. An MCP server started with the variable in its environment now refuses `query` and `export` of every other Pipeline: take the variable out of the server's environment, or serve the pinned Pipeline with a server of its own (`--allow-pipeline`).
- **An `enrich` run may spend up to its token limit.** A stage with several calls at once no longer ends `limit_reached` far below it, so one run can cost more than before, within `budget.max_tokens` and the limit of the installation.
- **A call that reads over MCP is given only the variables its destinations need** ([which ones](mcp.md#what-a-call-that-reads-is-given)). Where `query` or `export` reads `s3` with a profile file, pass `AWS_SHARED_CREDENTIALS_FILE` with its path.
- **`query` and `export` read `s3`, `azure_blob` and `postgres` destinations.** A run that wrote to one ends with the `query` line. For PostgreSQL the role that reads needs `USAGE` on the schema and `SELECT` on `clyote_control_objects` and on the tables ([what the role needs](../reference/destinations/postgres.md)).
- **A PostgreSQL run that changes the columns of a table waits** for a read of that table to end (a new column, another type, or one that may now be empty), for as long as the run has time left (`limits.deadline_seconds`, 600 by default), and then fails. `statement_timeout_seconds` does not shorten that wait.
- **The hash of a very large double changes once.** A whole number above 2^53 that came as a double and whose shortest spelling hides digits, such as `1e23`, is now read as the digits the double holds (`99999999999999991611392`), from DuckDB, files, MySQL, SQL Server, PostgreSQL CDC and BigQuery CDC. Where `protect` hashes such a field, a row read again gets another hash than the one 0.1.5 wrote: to join the two, load the stream again whole. Every other value keeps its hash.
- **`create source NAME --url ADDRESS` of an HTML page writes `decoder: text`** ([web pages](rag-web-pages.md)).
- **The MCP prompt `create_manifest` is `create_source`** now, as the tool is. The former name is still answered; in Claude Code the slash command is `/mcp__clyote__create_source`.
- **`run … --sample` shows the rows first**, then what the run did, without the lines about the files of the sample. A script reads `--json`, which is as it was.
- **Going back to 0.1.5**: 0.1.5 refuses a source with `decoder: text`, SQL that calls `html_to_markdown` or `chunk_text`, and an `enrich` stage over a table of a `transform` stage where neither has a `schema`: write that of the `enrich` table, which `clyote show pipeline NAME.STAGE` prints.

## From 0.1.4 to 0.1.5

Your Pipelines, documents, stored state and tables keep working, and no Pipeline starts over. What changes is how a
command is written: verb, kind, name, with one word for each action and one option for each meaning. The kind is
`pipeline`, `source` or `project`.

**A scheduled job needs no change to move to 0.1.5.** The former forms still work until 1.0, on the pipeline, with the
same output and exit codes. At a terminal one dim line after the result gives the standard form; a job does not get it.
Write the new form in each job before you move to 1.0.

<!-- command-check: off -->

| 0.1.4 | 0.1.5 |
|---|---|
| `clyote run NAME` | `clyote run pipeline NAME` |
| `clyote run --all`, `clyote run -s A B` | `clyote run pipeline --all`, `clyote run pipeline A B` |
| `clyote run --source ID --sample` | `clyote run source ID --sample` |
| `clyote sample NAME` | `clyote run pipeline NAME --sample --no-keep` |
| `clyote sample --source ID` | `clyote run source ID --sample --no-keep` |
| `clyote check NAME` | `clyote check pipeline NAME` |
| `clyote validate NAME` | `clyote validate pipeline NAME` (`clyote validate` alone still checks the project) |
| `clyote status NAME` | `clyote status pipeline NAME` |
| `clyote serve`, `clyote serve NAME` | `clyote serve pipeline`, `clyote serve pipeline NAME` |
| `clyote serve --serve-project FILE` | `clyote serve project FILE` |
| `clyote query NAME "SQL"` | `clyote query pipeline NAME "SQL"` |
| `clyote query --source ID --sample "SQL"` | `clyote query source ID --sample "SQL"` |
| `clyote export NAME --jsonl` | `clyote export pipeline NAME --jsonl` |
| `clyote export --source ID --sample --jsonl` | `clyote export source ID --sample --jsonl` |
| `clyote repair NAME.STREAM ...` | `clyote repair pipeline NAME.STREAM ...` |
| `clyote reset state NAME` | `clyote reset state pipeline NAME` |
| `clyote list streams NAME` (also `list runs`, `list repairs`, `show state`) | `clyote list streams pipeline NAME` (the same for the others) |
| `clyote remove sample NAME`, `clyote remove sample --source ID` | `clyote remove sample pipeline NAME`, `clyote remove sample source ID` |
| `clyote detect pagination ID` | `clyote detect pagination source ID` |
| `clyote infer schema ID` | `clyote detect schema source ID` |
| `clyote update` | `clyote list updates` |
| `clyote create manifest`, `list manifests`, `show manifest ID`, `remove manifest ID` | `clyote create source`, `list sources`, `show source ID`, `remove source ID` |
| `clyote ops history audit NAME` | `clyote ops audit history pipeline NAME` |
| `clyote ops history index NAME` | `clyote ops index history pipeline NAME` |
| `clyote ops attachments inventory NAME` | `clyote ops list attachments pipeline NAME` |
| `clyote ops attachments sync NAME` | `clyote ops copy attachments pipeline NAME` |
| `clyote ops iceberg NAME` | `clyote ops expire snapshots pipeline NAME` |
| `clyote ops flat-parts NAME` | `clyote ops publish files pipeline NAME` |
| `clyote ops clean NAME`, `clyote ops repartition NAME` | `clyote ops clean pipeline NAME`, `clyote ops repartition pipeline NAME` |
| `clyote enrich eval NAME` | `clyote enrich evaluate pipeline NAME` |
| `clyote enrich ledger release` | `clyote enrich release budget` |
| `clyote enrich taxonomy propose NAME` | `clyote enrich propose taxonomy pipeline NAME` |
| `clyote enrich taxonomy approve NAME` | `clyote enrich approve taxonomy pipeline NAME` |
| `clyote enrich taxonomy drift NAME` | `clyote enrich detect drift pipeline NAME` |
| `--select NAME`, `-s NAME` | the name after the kind; `--pipeline NAME` on `create stage`, `remove stage`, `show run`, `detect pagination` and `detect schema` |
| `--show N` of `sample` and `query`, `--max-records N` of `export` | `--limit N` |
| `--all` of `sample` | `--all-records` |
| `--stream STREAM` beside the name of a pipeline, on `export` and `sample` | `NAME.STREAM` |
| `--max-pages N` of `infer schema` | `--pages N` |
| `--max-rows N` of `ops attachments` | `--max-records N` |
| `--mode` of `create pipeline` | `--sync-mode` |
| `--from-openapi DOCUMENT` of `create pipeline` | `--source DOCUMENT` |
| `--url URL` of `create pipeline`, for one list of an API | `--source URL`. `--url` stays for the base URL of an OpenAPI document |
| `--from-openapi DOCUMENT` of `create source` | `--from DOCUMENT` |
| `--all` of `create pipeline`, `--dotenv` | leave it out: it changes nothing |

What to look at before you move:

- **A sample is `run ... --sample`.** It keeps the rows on the machine, for 7 days
  ([samples](../reference/cli.md#samples)); a job that only checks a source adds `--no-keep`. It sends no telemetry,
  so an alert on the `clyote.sample` span of a job hears nothing from it; the former `clyote sample` still sends it.
- **A script that reads the lines a person reads** may find other text: the home folder is written as `~`, and a stage
  says which folder it wrote. Read `--json`, whose paths are whole.
- **Two stages of one kind that write one table are refused** (`CLY-STAGE-TABLE-TAKEN`). Run `clyote validate` with the
  new version before the jobs take it, and give one table another name.
- **A new stage names its table after the stage**, not `<stream>_clean`. Stages you have keep their tables. A script
  that runs `create stage` and then reads the table by name gives it with `--transform-table`.
- **A new Pipeline or source cannot be named** `source`, `pipeline`, `stage`, `project`, `destination` or `manifest`.
  One you have keeps working.
- **MCP tool names changed**: `list_manifests`, `show_manifest` and `create_manifest` are `list_sources`, `show_source`
  and `create_source`; `infer_schema` is `detect_schema`; `update` is `list_updates`; and the `ops_*` and `enrich_*`
  tools follow the words of their commands, as `ops_expire_snapshots` and `enrich_propose_taxonomy`. So do the
  arguments `from` (was `from_openapi`), `sync_mode` (was `mode`), `limit` (was `max_records` of `query` and `export`)
  and `pages` (was `max_pages`). The server still answers the former names and no longer lists them, so a client that
  allows tools by name asks again. In a project, `clyote mcp install <client> --project --force` replaces the skill
  file that teaches the commands; give it the options you gave before.
- **A landed file of a `local` destination** that an earlier release wrote is downloaded once more, for its content type.
- **Going back to 0.1.4**: write the commands of the jobs the former way first. 0.1.4 does not know the new ones.

<!-- command-check: on -->

## From 0.1.3 to 0.1.4

Your Pipelines keep their state and their cursors, and no Pipeline starts over. What changes is where the rows can
be read:

- **The committed tables are plain files without being asked**, in `gcs`, `local`, `s3` and `azure_blob`
  destinations. The first run after the upgrade writes what is committed to `data/`. `layout` can be removed from a
  document: `flat_parts` says what now happens anyway, and `staging` is read and changes nothing. `table: iceberg`
  is not published twice.
- **The store keeps its own copy of the rows** under `_clyote/` (or `control/` for `local`) for now, so the bucket
  holds them twice.
- **A new table goes to `data/raw/<source>/<table>/`**, or `data/raw/<source.alias>/<table>/`, the tables of stages to `data/transformed/<source>/<table>/` and `data/enriched/<source>/<table>/`,
  and the landed files of new tables to `data/raw/<source>/_files/<table>/`. Tables already published
  stay where they are. A Pipeline that has committed and finds the folder taken takes `data/raw/<pipeline id>/`,
  or `data/raw/<source>_<pipeline id>/` when that is taken too, and says so. A new Pipeline is refused before it reads the source: give one of the two a `source.alias`.
- **A new local store lies in `_clyote/`**, beside `data/`: `_clyote/control/<pipeline id>/` in a project, `<path>/_clyote/`
  for a `path`. A project or a directory you already have keeps its `control/` folder, or the store at the top of its
  `path`, and goes on from its cursor. 0.1.3 does not read a store that 0.1.4 made.
- **Records stay out of version control.** A `_clyote/` made by 0.1.4 holds a `.gitignore` with `*`, and so does a
  `data/` that 0.1.4 makes on this machine. Nothing you have is edited.
- **A table folder never lies inside another table's folder.** A new Pipeline, or a new table, whose `path` or
  `raw_path` would bring that about is refused. Streams published before that differ only in letter case keep their
  folders in a bucket.
- **The first run asks the bucket whose each folder is.** It is several requests for each table, once: later runs
  read what was decided.
- **Landed files of a Pipeline that has committed stay where they are.**
- **What is not detected.** A Pipeline reads no marker outside its own `prefix`. A `path` that spells out another
  Pipeline's prefix and its `data/<step>/` folders shares that Pipeline's markers and is refused; one that spells out
  a prefix and other folders is not, and neither is a table folder nested across two prefixes. Give such Pipelines
  paths that do not overlap.
- **New files are named after their run**: `<UTC start>-<run id, eight characters>-<number>.<ext>`. Old `part-`
  files keep their names. A reader that matches `part-*` finds none of the new ones: match by extension.
- **Domain events** of a Pipeline that writes `layout: flat_parts` still go out after its rows are in `data/`.
  Without the key they go out as before, and the run warns when the tables wait.
- **`s3` and `azure_blob` need more access**: read what was staged; read, write, list and delete under `data/`; list
  under `raw/`; read and create under `_clyote/owners/`.
- **A `gcs` identity limited to folders needs more of them** (`<source>` or the `source.alias`): `data/raw/<source>/`,
  `<prefix>/_clyote/owners/data/raw/<source>/` and `_clyote/control/owners/raw/<source>/`; the same three with
  `transformed` or `enriched` for a Pipeline with such stages; and with `<pipeline id>` for `<source>` when it takes
  that folder. Without them a new Pipeline is refused (`raw_folder_claim_unavailable`), and one that has committed
  keeps its publication pending and says so.
- **The publication of `gcs` copies over gRPC** (`RewriteObject`). Where only HTTP/1.1 reaches Cloud Storage, a run
  still commits, waits for the publication up to its time limit and reports it as pending.
- **Copies cost requests and storage.** The first run copies every committed object of each table once.
  `table: iceberg` is the only way not to publish.
- **Who may claim.** The identity reads and creates the markers under `_clyote/owners/` of the delivery bucket. A
  marker left by a Pipeline that is gone is deleted by hand: the refusal names it.
- 0.1.3 and older refuse a Pipeline that writes `source.alias`.
- **There is no way back for the data folder.** After the first run of 0.1.4, 0.1.3 refuses the record of a table
  that holds new names, and on `s3` and `azure_blob` does not write `data/` at all. To go back with `gcs`, delete
  the table's folder under `data/` and its record `_clyote/control/pipelines/<id>/flat-parts/<table>.json`; 0.1.3
  with `layout: flat_parts` then publishes it again. A `local` store names its records by digests, so none can be
  picked out to delete: there, stay on 0.1.4.
- **A Pipeline that 0.1.3 wrote with `--dir ~/.clyote` stays where it is**, in `~/.clyote/pipelines/`. It is still
  found by name and listed; one of the same name in `~/.clyote/config/pipelines/` comes first. New files go to
  `config/`.
- **A script that creates a project in an empty directory adds `--dir .`.** Without it, outside a project,
  `create pipeline` and `create manifest` now write into your own folder, `~/.clyote`
  ([where `create` writes](../reference/cli.md#where-create-writes)). In a project nothing changes.
- **A script that relies on `run --all`, `validate` or a command with no name also reaching the Pipelines of
  `~/.clyote`** names them: inside a project, these now look at that project alone.
- **A script that wants a Pipeline with no destination adds `--destination none`.** With `--yes` alone,
  `create pipeline` now writes to `local`.
- **A command run in a folder below a project works in that project**, where 0.1.3 read the current folder.
- **A `.env` in the project is now read also when the destination is remote.** A test key left there is used by a
  run that writes to a shared destination and moves its cursors, where 0.1.3 stopped and asked for `--dotenv`.
  Look at the `.env` of each folder that runs jobs, and of each image built with `COPY .`. The log of a run that
  takes a value from the file has the line `From .env: NAME (file)`, or the `clyote_dotenv_used` event. A variable
  that is set still wins, and `CLYOTE_DOTENV=off` keeps a job from reading the file.

## From 0.1.2 to 0.1.3

Your Pipelines, manifests, stored state and tables keep working. What a load does is the same: what is new takes
a new option, a new key or a new argument. It is the [sample](../reference/cli.md#samples): a few rows to look at,
before or without a load.

```sh
clyote run orders --sample
clyote query orders --sample "SELECT * FROM orders LIMIT 10"
```

To know:

- **A sample puts raw rows on your disk**, in `.clyote/samples` of the project. A backup of the project or an
  image built with `COPY .` takes them along: [leave the folder out](personal-data.md#samples).
- **A `settings.yaml` with a `sample` block is refused by 0.1.2 and older.** Update every install that reads
  the folder, or the config location, before you write the block.
- **`clyote sample` over files, a view or a spreadsheet reads less.** It stops after 512 rows a page, and over
  files and views after 64 stored files a page, where 0.1.2 read everything. Ask for more with `--pages`. A stream
  whose parent stream is selected too now gets rows.
- `clyote run --stream` is still refused for a Pipeline. Its message now names `run --source ID --sample`.
- `clyote query NAME` that finds nothing committed may add that there is a sample. The code and the exit code
  are the same.
- In the MCP tool list, `run`, `sample`, `query` and `export` take `pipeline` or `source`, so their schemas no
  longer mark `pipeline` as required. A server without `--allow-effects` still requires it for `run`.

## From 0.1.1 to 0.1.2

Your Pipelines, your own manifests, the stored state and the tables keep working. Tables keep their columns; the exception is a kind of Google Sheets tab, under **Before the next run**. These are the changes you can meet without having changed anything.

**New Pipelines get another default. Pipelines that exist do not change.**

- A script that runs `create pipeline` with `--mode incremental` or `--stream NAME:incremental`, and no `--write-mode`, now writes `append_deduped` (one row for each key) for a stream that has a primary key, and with `--force` it rewrites a Pipeline that way. `--write-mode append` gives the old result.
- With `--cursor NAME=COLUMN:datetime` or `:incrementing`, `create pipeline` now reads the database to learn the primary keys. When the database does not answer, the Pipeline says `append`, with a warning.
- A manifest newly written from an OpenAPI document names a stream `orders`, not `listorders`. A script that then names it, as in `create pipeline --source shop --stream listorders`, writes `orders`.

**Before the next run**

- **A Google Sheets tab that holds only the payload and control columns gets the columns of its stream at its next overwrite,** which moves the control columns. Appends go on as before. Check what reads the tab by column letter.
- **A `duckdb` destination now makes a missing folder and a new database.** A run that says `(new file)` where you have data wrote to another place, such as the folder of a disk that is not mounted.
- **A source that pages through a list may have rows missing.** If the `cursor_path` of a manifest of yours goes through a list by position (`[data, boards, "0", items_page, cursor]`), 0.1.1 read only the first page of each date window and still moved the cursor. 0.1.2 reads every page from there on, so the earlier gap stays. [`repair`](../reference/cli.md#clyote-repair-pipeline) the dates of those streams, or load them again from the start.
- **A `cursor_path` or `next_url_path` that asks a list for a name stops the run** with `CLY-EXECUTION-CURSOR-PATH-LIST`. Put the position of the item after the list, `"0"` for the first.
- **OAuth `scopes` are now sent as one field, `scope`.** A server that ignored the old form reads the list now, and may answer `invalid_scope` when the list holds more than you were granted. Correct the list, or take `scopes` out of the manifest.

**A published project, read by more than one install**

- **Update everything that reads a config location before you publish a published source to it.** A Clyote 0.1.1 refuses a whole version that holds one (`CLY-CONFIG-VERSION-DAMAGED`), so every Pipeline of it stops, not only those that name `official:`. `publish config --version N` makes the version before current again.

**Commands that can now fail**

- `clyote check` opens a DuckDB file or a database destination and exits 2 when it cannot be reached, or when a DuckDB file cannot be written. `--only source` leaves the destination out.
- `clyote validate` and the start of `clyote serve` refuse a `transform` stage whose `schema` names other columns than its SQL gives. `run` refused it already.
- `validate manifest` refuses an `add_fields` or record filter template that the run would refuse, and `split_window` with a granularity of no fixed length (`PT0S`, `P1M`).
- `official` is no longer a name for a new manifest.
- A `duckdb` file whose `clyote_control_objects` is a view, not a table, is refused.
- `validate` refuses a Pipeline of a DuckDB source that keeps one row for each key and does not declare its cursor column in `output.schema` as an integer, date or timestamp, and `serve` does not start while its project holds one. Such a run failed before, except into SQL Server: declare the column there.
- With `record_as: json` on `local`, `gcs`, `s3` or Azure Blob Storage, an appending Pipeline whose source has two streams of one name with different keys can be refused at its next run, before a row is written, as each stream now has a schema of its own. Give the Pipeline a new destination path, where it reads from the start.

**What reads differently**

- Without `--verbose`, `run` and `check` print no `Peak memory estimate` and no `Source schema observations`. A script that reads them adds `--verbose`.
- At a terminal, `serve` writes log lines, not JSON. `--log-format json` keeps JSON.
- `clyote help --json` may list `registry` in `reaches`: the command reads the public index of published sources. A script that takes only the values it knows adds it.
- `product.lock` holds every file of a published source, and the first download may create it. Commit it with the manifests.
- A refused empty overwrite ends with `empty_overwrite_rejected` everywhere. DuckDB gave `execution_failed` and Databricks `empty_overwrite`.
- A first load of a stream with no record writes an empty table and succeeds; before, it was refused.
- With `record_as: json`, two streams of one name in two namespaces no longer hold each other's key columns.
- At a terminal, `export` shows 10 rows of a stream without `--max-records`; it showed 100 of one stream. `--jsonl` keeps 100.
- `sample` of a stream read in date windows goes on past empty ones, with up to 24 requests more for each stream.

**The network**

- No API manifest comes with the program any more. A project keeps the ones it has. `list manifests`, `show manifest` of a published source and `create pipeline` for a new one need the network.
- `create manifest <name>` with nothing to write from reads the public index to say whether the name is a published source; `--offline` leaves that out.
- At a terminal, a command may look for a newer release once a day ([below](#the-daily-line)). `CLYOTE_SOURCES_DOWNLOAD=off` does not stop it; `CLYOTE_NO_UPDATE_CHECK=1` does.

## See what is newer

[`clyote list updates`](../reference/cli.md#clyote-list-updates) says the newest release, the command that takes it the way you installed Clyote, and the newer versions of the published sources your Pipelines name. It only looks: you decide what to change.

### The daily line

At a terminal, a command may end with one line on standard error, at most once a day:

```text
Clyote 0.1.4 is out (this is 0.1.3): clyote list updates
```

or `2 sources of this project have a newer version: clyote list updates`.

It is for a person only. It never appears when standard error is not a terminal (a scheduled run, a pipe, a container without one), with `--json`, `--quiet` or `--log-format json`, with `CI` set, after `serve`, `mcp`, `update` or `completions`, or in the published container image. It never changes standard output, an exit code or what a command does.

What it costs and sends: after at most 24 hours a command looks again, with the two `GET` requests of public files that [`clyote list updates`](../reference/cli.md#clyote-list-updates) sends, with no identifier and no name of anything in your project. The answer is kept in your cache folder (`$XDG_CACHE_HOME/clyote/update.json`, else `~/.cache/clyote/`, or `~/Library/Caches/clyote/` on macOS). A command waits for the answer one second at most, counted from its start; a failure says nothing.

To turn it off, for yourself or for a project:

```sh
export CLYOTE_NO_UPDATE_CHECK=1
```

or a [`settings.yaml`](deployment-contract.md#shared-settings-settingsyaml) beside `pipelines/` that holds these three lines; with `update_check: false` alone, every command refuses the file:

```yaml
api_version: clyote/v1
kind: settings
update_check: false
```

Both stop the looking and the line. `clyote list updates` still works when you run it.

## Upgrade

1. Read the section of the [changelog](../../CHANGELOG.md) of every version after the one you run, up to the one you move to. What a release asks of you is written there.
2. Take the new version the way you installed Clyote:

   | Installed with | New version |
   |---|---|
   | `install.sh` | Run it again. `CLYOTE_VERSION=X.Y.Z` picks a version ([install](install.md)) |
   | Homebrew | `brew upgrade clyote` |
   | Container image | Deploy the digest of the new release: `deploy/resolve-image.sh X.Y.Z` prints it after `cosign verify` accepted its signature ([resolve a release image](deployment-contract.md#resolve-a-release-image)) |
   | `cargo` | `cargo install --locked clyote@X.Y.Z` |

3. Move every job that writes to a destination to the same version: schedulers, `serve` processes, orchestrator tasks and stage jobs.
4. Keep the version or the digest you ran before. It is how you go back.

## Go back

Install the version you ran before, the same way: `CLYOTE_VERSION` for `install.sh`, the previous digest for the image, `clyote@X.Y.Z` for `cargo`.

A version that added something may have left it behind. Before you go back:

- **Take new keys out of your documents.** A Clyote refuses a key of a Pipeline that it does not know (`CLY-DOCUMENT-UNKNOWN-FIELD`), and it refuses a manifest whose `min_clyote` is above its own version.
- **A published source named `official:<id>@<version>` is new after 0.1.1.** An older Clyote refuses that text. To go back, copy `manifests/official/<id>/<version>/manifest.yaml` (and its `.pb` file, when it has one) to `manifests/<id>/` and write `manifest: <id>` in the Pipeline.
- **Columns for each stream are new after 0.1.1.** 0.1.1 refuses a Pipeline whose streams have unlike columns and no `output.schema`: split it into one Pipeline for each stream.
- **A published config version that holds a published source** is refused whole by 0.1.1 readers. Make an older version current with `publish config --version N`.
- **`update_check` of `settings.yaml` is new after 0.1.1.** An older Clyote refuses a settings file with it: take the key out.
- **A recording made by 0.1.2 whose `sample` went past empty date windows** is replayed by 0.1.2 and later only. Record it again with the older version.
- **State of a newer form is refused, not guessed.** A Clyote that meets a commit pointer of a version it does not know stops and changes nothing ([commit pointer archive, Rollback](commit-pointer-archive.md#rollback)).

## What a version number promises

Versions go up one at a time: 0.1.1, 0.1.2, 0.1.3. What a release asks of the person who upgrades decides which part goes up.

| Goes up | When | What you do |
|---|---|---|
| `0.1.x` | Fixes and additions. Pipelines, manifests, stored state and commands keep working; an old form of a command may print one line with the new one | Upgrade |
| `0.x.0` | A command, a document or a default changes or goes away, or data, configuration or state move to another place | Read the changelog, then upgrade |
| `1.0.0` | The commands, the documents and the output columns are declared stable | |

A security fix or a wrong result may have to refuse something that worked, even in `0.1.x`. The changelog then says so under `Changed` or `Fixed`.
