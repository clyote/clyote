# Changelog

All notable changes to this project are documented in this file.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and [Which number comes next](docs/operations/release.md#which-number-comes-next) says what each part of a version means.

Releases are cut by `.github/workflows/release.yml`: before tagging `vX.Y.Z` (or `vX.Y.Z-rc.N`), move `## [Unreleased]` to `## [X.Y.Z] - YYYY-MM-DD` (or `## [X.Y.Z-rc.N] - YYYY-MM-DD`) and leave a new `## [Unreleased]` heading above it.

## [Unreleased]

## [0.1.10] - 2027-01-02

Coming from 0.1.9? Read [what you can meet](https://github.com/clyote/clyote/blob/main/docs/operations/upgrading.md#from-019-to-0110) first.

### Changed

- A run over a database source that begins with another stream than the first of the file says which and why: the event `clyote_stream_turn`, and a line at a terminal ([observability](docs/operations/observability.md#the-stream-a-run-began-with)).

### Documentation

- The [ClickHouse page](docs/reference/destinations/clickhouse.md) says how a table is named and how to query it (`` `clyote_["main","orders"]` ``), and that a load by a cursor with `clyote run pipeline --max-runs`, stopped and gone on with its key, ran against servers 25.8 and 26.8.

### Fixed

- Runs that are started one by one, and the chains of `--max-runs`, serve every stream of a Pipeline in turn. With a PostgreSQL, MySQL, SQL Server, BigQuery or DuckDB source and two or more streams with a `cursor_field`, a run begins with the stream that the runs before it left waiting the longest. Before, each run began with the same stream, so one that always filled the run kept the next ones waiting for ever, with exit code 0. A failed run moves the start to the next stream, so a stream with a value that fits no run does not stop the others. Such a value is now reached and refused with `CLY-SOURCE-CURSOR-VALUE-OVER-LIMIT`, where such a schedule used to end well ([upgrading](docs/operations/upgrading.md#from-019-to-0110), [sources](docs/reference/sources/README.md#cursor-columns-of-database-sources)). When every second run is stopped or fails for another reason, one stream can still go on waiting ([when a stream still waits](docs/reference/sources/README.md#when-a-stream-still-waits)).
- A run into ClickHouse that a database source refused ends with the code of the refusal, such as `CLY-SOURCE-CURSOR-VALUE-OVER-LIMIT` or `CLY-SOURCE-CURSOR-NULL`, as with the other destinations. Before, it ended with `source_execution_failed`, which does not say what to do.
- With a ClickHouse destination, `allow_insecure_loopback: true` lets a run write over `http://` to a server on this machine, whatever its source is. With a database source the run failed with `http_transport_failed`. It also takes the address `http://[::1]:8123`, which it refused.
- A ClickHouse destination takes a redirect for an error (`clickhouse_http_error`). It took the answer of a proxy that sends requests elsewhere for a statement that ran.
- A Pipeline whose source needs records that its destination does not keep is refused by `validate pipeline`, and before a run reads anything (`CLY-SOURCE-DESTINATION-INCOMPATIBLE`). No such run loaded a row: it failed with `source_execution_failed` when there was a file to read or a job to start. It is a `files` source with a ClickHouse destination, and a stream of an API that [starts an asynchronous job](docs/reference/clyote-manifest.md#4-asynchronous-jobs), or has such a parent, with a ClickHouse or `devnull` destination, or with Kafka, Pub/Sub or Google Sheets without a `control` location. With `control`, these three load it. What else it changes is in [upgrading](docs/operations/upgrading.md#from-019-to-0110).
- `run pipeline --plan` of an `enrich` stage with `--backfill` counts the output tables that the backfill has to write, as its run does, where it warns of the time limit. It counted every table, also one that is committed for the same rows and did not change.
- A corrected command has a placeholder (`ADDRESS`) for more words that can hold a credential: an address written without its scheme, as `USER:VALUE@HOST` or `USER@HOST/PATH`, and a connection string that sets a password, after any option or as a name. `clyote run pipeline` with several names puts it where it says which one runs, which one failed and which did not run, also with `--json`.
- The answer of `clyote serve` to `POST /run` and `POST /pubsub` says `windows_remaining: true` when the run read a part and left the rest, also when it is a stored result, and so does each run that `interval_seconds` starts within a request. The field was left out, so a caller took such a load for a finished one.
- The orchestrator examples no longer take a load with work left for a finished one: those that see only an exit code pass `--max-runs 4`, and the others show `windows_remaining` ([work left after a run](docs/operations/orchestrators.md#work-left-after-a-run)).

## [0.1.9] - 2027-01-01

Coming from 0.1.8? Read [what you can meet](https://github.com/clyote/clyote/blob/main/docs/operations/upgrading.md#from-018-to-019) first.

### Changed

- A PostgreSQL, MySQL, SQL Server, BigQuery or DuckDB stream with a `cursor_field` loads a table larger than the limits of a run in parts. A run that reaches `limits.max_records`, `max_pages` or `max_total_bytes`, or the `soft_stop` share of its deadline, commits the cursor values it read in full and succeeds with `windows_remaining: true`; `clyote run pipeline NAME --max-runs N` goes on to the end. Before, such a run failed with exit code 3 and committed nothing. A `full_refresh` that does not fit still fails and commits nothing ([sources](docs/reference/sources/README.md#cursor-columns-of-database-sources)).
- A `--max-runs` chain over a database source reads each stream to its end once: a stream that one run read to its end is left out of the later runs of the chain, and out of their results. The run record names those streams (`ended_streams`), so a chain that was stopped goes on with its key. A Databricks destination does not record them, so there each run reads every stream. A `full_refresh` stream beside a large incremental one is so written once, not once for each run.
- A database read that a limit stops is not marked `retryable`, prints `clyote_run_budget_refused` with the limit and the setting (with a directory or bucket destination), and has a code: `CLY-SOURCE-READ-OVER-LIMIT` for a table or a row, and `CLY-SOURCE-CURSOR-VALUE-OVER-LIMIT` for one cursor value of more rows than a run may read.

### Fixed

- A `--max-runs` chain over a database source counted the time of all its runs against the deadline of each, so a chain longer than `limits.deadline_seconds` failed. Each run now has the whole deadline.
- With a DuckDB, PostgreSQL or BigQuery destination, a run that a source refused reports the code of the refusal, such as `CLY-SOURCE-CURSOR-NULL`, instead of `execution_failed`. Asking for that run again with the same `--idempotency-key` keeps its `retryable: false`.
- With a ClickHouse destination, a stored run that is asked for again with its `--idempotency-key` says that work remains (`windows_remaining: true`) when it left some, so a `--max-runs` chain goes on. Before, the chain ended there with exit code 0. A run that appended no row to one of its streams no longer fails with `control_state_invalid` when it is asked for again.
- With a ClickHouse destination, a retry that finds a stream published by an earlier attempt of its run no longer confirms the batch it read itself from a streaming source, such as a webhook: the sender gets the retry status and sends it again.
- A run stopped by a signal just as it claimed its Pipeline, or an output table of a `transform` or `enrich` stage, left its lease behind: the next run was refused (`lease`) until it expired, about 90 s later. The run now ends itself as cancelled and gives the lease back, whatever moment the signal comes at. A process that is killed outright is protected by its lease as before.
- `run pipeline --plan` of an `enrich` stage counts the output tables that are still to write, as the run does, where it warns of the time limit (`limits.deadline_seconds`). After a run that ended between two tables it counted every table, and warned of a limit that the next run commits within. `validate pipeline` reads no stored state: its warning now says that it is about a run with every output table to write.
- `html_to_markdown` keeps the text after a `<template>` whose `<table>` has no end tag, as a browser shows it. The table no longer keeps the `</template>` from ending the template ([upgrading](docs/operations/upgrading.md)).
- A command that Clyote suggests works when it is pasted: it repeats the `--config-location` you gave, and names a transform or enrich stage that shares its name with a stream by its step (`clyote run pipeline NAME.transform.STAGE`). Before, it was answered with `no pipeline named NAME`, or acted on the stream. The commands in `--json` output change in the same way.
- A message or a suggested command never repeats a `--config-location` that can hold a credential, and `clyote mcp install` writes none with a password in it: a password goes in as a reference, `password_secret=env:NAME`. A corrected command has a placeholder in its place, such as `--config-location=LOCATION`, and so for the value of `--header`, `--source-value` and the like.

## [0.1.8] - 2026-12-31

Coming from 0.1.7? Read [what you can meet](https://github.com/clyote/clyote/blob/main/docs/operations/upgrading.md#from-017-to-018) first.

### Changed

- Over MCP, an `--allow-destination-location` entry without a port names the default port of its type: 3306 for MySQL and 1433 for SQL Server, as 5432 for PostgreSQL. A MySQL or SQL Server destination on another port needs its port in the entry, as `host:port/schema`; the refusal prints the entry.
- Over MCP, a server with an `--allow-destination-location` list holds the `control` place of a `view` source's `origin` to it, with or without a `control_secret`. The refusal prints the entry to add.
- A MySQL change capture reads a compressed transaction that unpacks to at most 512 MiB, or to `limits.max_total_bytes` where that is more. A larger one stops the run with `CLY-RUN-BUDGET`, which gives its size, and the position is kept.
- Every connection to a DuckDB destination file, one that only reads its control records too, reaches no other file and no host, as `query`, `export` and the DuckDB source do. Where two Pipelines of one process write the same file at once, both spill in the `temp_directory` of the first.
- The reader of Avro `zstandard` blocks uses the `zstd` crate 0.14, the version the Avro writer already used. The compression library, zstd 1.6.0, is the same, and files written by 0.1.7 are read.

### Fixed

- An `enrich` run counted its calls before the first of them, for the `Notice` about its time limit, by reading the result cache one entry after another. Over a large window, or a slow store, that alone could use up the time limit. The count now takes a twentieth of the limit at most and ends at a cancel; the run then goes on without the notice.
- A small number inside a JSON array or object, such as `1e-65`, was refused by a MySQL destination (`CLY-MYSQL-DESTINATION-VALUE-REFUSED`), as was one written with the exact digits of a double. A number there is now refused only when it is neither the shortest nor the exact spelling of a double.
- An `enrich` run after one that ended between two output commits was refused, or warned, for the time of every output table (`limits.deadline_seconds`), and said "Nothing was committed" where a table had been. It now counts only the tables still to write, and says that the run committed nothing.
- `html_to_markdown` keeps the text of a `<dialog open popover>`, which a browser shows. 0.1.7 dropped it ([upgrading](docs/operations/upgrading.md)).
- What `run pipeline --plan`, the `Notice` of `run pipeline --with-enrich` and the MCP `run` plan say about the time of an `enrich` stage's calls is worded as the estimate it is, and a question that several rows or tables ask alike counts once in it. Before, a run whose rows share answers could be told that it would commit nothing when it would have.
- `html_to_markdown` keeps a hidden element hidden past 256 open elements where an end tag of another part of the table, such as `</td>` in a caption, stands inside it.
- Over MCP, `create_pipeline` for a PostgreSQL destination with a `port`, or with a `control.port`, was refused whatever `--allow-destination-location` listed. The port is now compared with the entries, as in a Pipeline file.
- `run --sample` of a Pipeline it cannot take a sample of (`CLY-SAMPLE-UNSAFE`) says to correct the Pipeline, for every such refusal, not to change the folder of samples.
- `run pipeline --yes` of a Pipeline or a stage with an `enrich` stage to run names `--with-enrich`, with the command. `--yes` alone never ran it ([#45](https://github.com/clyote/clyote/issues/45)).
- The documentation said that `clyote enrich` writes to a GCS or local destination only (a Pipeline with a `view` or `files` source reaches [more](docs/operations/enrich.md)), left the `text` decoder out of the list of [response decoders](docs/reference/native-manifest-coverage.md), and said that no release numbers [had been published](docs/operations/release-numbers.md).

## [0.1.7] - 2026-12-30

Coming from 0.1.6? Read [what you can meet](https://github.com/clyote/clyote/blob/main/docs/operations/upgrading.md#from-016-to-017) first.

### Fixed

- An `enrich` stage whose `limits.deadline_seconds` is at or under what a run holds back to end (10 s and 20 s for each output table: 30 s with one) paid for its model calls and then failed, since it could not commit. A run with rows to ask about is now refused before the first call (`ENR-FIELD-INVALID`), and `validate pipeline` and `run pipeline --plan` warn of it. The schema still takes 20.
- An `enrich` stage whose calls take longer at `rate.requests_per_minute` than its time limit (`limits.deadline_seconds`, 600 by default) leaves for them says so: `run pipeline --plan` names a limit to set, on the line after the least time and as `over_deadline` with `--json`, and `run pipeline --with-enrich` says it as a `Notice` before the first call. Before, the plan gave only the least time, and the run ended at its limit. The least time now counts the requests that count tokens first (`budget.max_input_tokens_per_item`), and no more calls than `limits.max_calls_per_run`.
- A MySQL destination could store a neighbouring double for a long whole number inside a JSON array or object, since 0.1.0: one past 64 bits written with all its digits, such as 10^30, stored as `9.999999999999999e29` (one step off; other numbers tried on MySQL 8.4 were up to six steps off). A large double such as `1e65`, written so or with all its digits, was refused. A number there that is kept as a double is now sent in its shortest spelling: `1e65` is written, and 10^30 is stored as `1e30`. MySQL itself still reads some numbers one step off, such as `0.38595771669529844`. Rows already written keep their number until they are written again ([upgrading](docs/operations/upgrading.md)).
- `query` and `export` of a `postgres` destination received the rest of a large page only to ask for it again, where rows were much wider than those before. A page is now fetched in steps of at most 256 rows.
- `query` and `export` of a `postgres` destination waited past their own time limit for a control record that another session held locked.
- A `decoder: text` page whose `<meta http-equiv>` tag writes its charset in quotes with spaces inside them is read in that charset.
- `html_to_markdown` drops an element with `popover`, as a browser hides it, and keeps a hidden element hidden past 256 open elements where a stray end tag stands in a table or a template inside it.
- `html_to_markdown` ends a table where a `<table>` starts directly in it, outside its cells and its caption, as a browser does: the text after a hidden element that holds two such tags and one `</table>` is kept.
- A full refresh that was resuming and was killed as it saved that fact read the source from its first page again. It now continues after the last page it saved.
- `run --sample` of a Pipeline with a key it does not know (`CLY-SAMPLE-UNSAFE`) says to correct the key, not to change the folder of samples.
- `query` of a `postgres` destination warned of rounded numbers in columns its SQL does not read. The warning is now about the columns the query reads; SQL that calls a function such as `now()` or `random()` is still warned about every column.

## [0.1.6] - 2026-12-30

Coming from 0.1.5? Read [what you can meet](https://github.com/clyote/clyote/blob/main/docs/operations/upgrading.md#from-015-to-016) first.

### Added

- `clyote query pipeline` and `clyote export pipeline` read an `s3` and an `azure_blob` destination, with the credentials and the `control` place a run uses. A run that wrote to one ends with the `query` line, as with `local`.
- `clyote query pipeline` and `clyote export pipeline` read a `postgres` destination, over a read-only connection and one snapshot. The role needs `USAGE` on the schema and `SELECT` on `clyote_control_objects` and on the tables. The SQL never reaches the server, so whole tables are transferred; a `number` without a precision is read as a double. A run that changes the columns of a table (a new column, another type, one that may now be empty) waits for a read of it to end, for as long as the run has time left (`limits.deadline_seconds`, 600 by default), and then fails. A run that wrote there ends with the `query` line.
- The MCP `query`, `export`, `status`, `list_runs`, `show_run` and `show_state` tools read an `s3`, an `azure_blob` and a `postgres` destination, and `query` and `export` read a `duckdb` Pipeline with stages. Their command is given only what the destinations of the call need ([what that is](docs/operations/mcp.md#what-a-call-that-reads-is-given)).
- Web pages for search and retrieval (RAG), experimental: a stream with `decoder: text` reads a page whole, and the SQL of a stage and of `query pipeline` has `html_to_markdown(text)` and `chunk_text(text, size, overlap)`. `create source NAME --url ADDRESS` of an HTML page writes `decoder: text`. A page is read in the charset of `Content-Type`, else of its `<meta>` tag; SQL that calls either function reads its tables a few rows at a time. See [Prepare web pages for search](docs/operations/rag-web-pages.md).

### Changed

- Over MCP, a destination read with a secret (`password_secret`, `secret` or `control_secret`), or at an `s3` or `azure_blob` `endpoint` of its own, needs `--allow-destination-location`; the refusal gives the entries to add. Pass an AWS key with `--secret-env`.
- Over MCP, an `--allow-destination-location` entry without a port names PostgreSQL port 5432 alone, for `run` and the other tools that write as for the calls that read. A destination or a `control` place on another port that such an entry allowed is refused: write the port in the entry, as `host:port/schema` or `host:port/database/schema` for a destination, `host:port/database` or `host:port/database/schema` for control records. The refusal prints the entry.
- Over MCP, an `--allow-destination-location` entry writes an IPv6 address in brackets, as `[2001:db8::1]:5432/shop/public`. Without them the last group could be read as a port, so such an entry no longer names a server.
- `query` and `export` hold to `CLYOTE_PIPELINE_CONFIG_SHA256`, as `run` does: where it is set, a Pipeline whose file has another digest is refused (`CLY-RUN-PIPELINE-CONFIG-MISMATCH`).
- `run … --sample` shows the rows first, then what the run did, and says nothing of the files of the sample. `--json` is as it was.
- An `enrich` stage over the table of a `transform` stage needs no `schema` where the SQL gives the type of its key.
- After `create stage --transform-sql` the `Next:` line no longer asks to edit the SQL it was given.
- The MCP prompt `create_manifest` is now `create_source`, as the tool is. The former name is still answered and no longer listed.

### Fixed

- An `enrich` stage that was cancelled, reached its deadline or lost its lease while a call waited to be retried still sent that call. No call is made after any of the three.
- An `enrich` stage with several calls at once ended `limit_reached` far below its token limit, because each call reserves the most it may cost. A call now waits for the calls in flight to give back what they did not use, and the run ends only when it does not fit with none in flight.
- With an `s3` destination, `data/` could lack the files of later runs, or keep an earlier list with `overwrite`, because a later commit could be taken for an older one (0.1.4 and 0.1.5; earlier releases with `layout: flat_parts`). No row was lost, and `query` and `export` answered right. The next run, with new rows or with none, writes what `data/` lacks.
- Over MCP, `query` answered a table that was never committed with a command that named the file of the Pipeline. It now names the `run` call, with the Pipeline as the call named it.
- An `s3` sign-in by the role of the machine or of a Kubernetes service account ended the program with a panic while it read the answer. It is read now.
- A double whose shortest spelling hides digits of a whole number, such as `1e23`, was refused by a destination as a value that does not fit its column when it came from a DuckDB `DOUBLE`, from a file, or from a MySQL, SQL Server, PostgreSQL CDC or BigQuery CDC column. It is written now, with the digits the double holds, so a field that `protect` hashes gets another hash for such a value ([which values](docs/operations/upgrading.md#from-015-to-016)).
- `transform` and `enrich` stages of a Pipeline whose control records are in PostgreSQL with a `control_secret`, and views with an `origin.control_secret`, were refused with `CLY-INLINE-SECRET`, in 0.1.0 to 0.1.5.
- A run killed while it recorded its first rows could leave its `--idempotency-key` refused on every retry (`CLY-COMMIT-INVALID-PREPARED-OUTPUT`), on a stream loaded before (0.1.0 to 0.1.5). No data was lost, and a run with another key, or with none, worked. The same key now runs again.

## [0.1.5] - 2026-12-29

Coming from 0.1.4? Read [what you can meet](https://github.com/clyote/clyote/blob/main/docs/operations/upgrading.md#from-014-to-015) first.

### Added

- `clyote run source NAME` loads a source into this machine: it makes the pipeline of that name when there is none, writing to `local`, and runs it.
- A sample is `clyote run source NAME --sample` or `clyote run pipeline NAME --sample`: it shows rows and keeps them on this machine, says until when and the command that deletes them, and prints the `clyote query` line. `--no-keep` keeps nothing, and `--limit`, `--all-records`, `--record`, `--replay`, `--state` and `--input` go with `--sample` too. The MCP `sample` tool keeps nothing.
- `clyote check source NAME` reaches a source with no pipeline, and `clyote list samples` lists the samples kept on this machine.
- SQL names tables as `raw.NAME`, `transformed.NAME` and `enriched.NAME`; a name alone works where one table has it. `clyote query pipeline NAME` with no SQL lists the tables with their rows, columns, step and folder, and the MCP `query` tool does the same with no `sql`.
- `clyote export pipeline NAME.raw`, `NAME.transformed` and `NAME.enriched` export those tables, whole or one (`NAME.transformed.TABLE`). An export of `NAME` alone names the tables it left out.
- `clyote create stage --kind transform --transform-sql TABLE=SELECT...` writes that SQL in place of the starter, and so does `transform_sql` of MCP's `create_stage`, so an agent with only the MCP can write a transform. The stage is planned before anything is written. Tables a `--transform-table` gives in the wrong order are refused with the right one.

### Changed

- Commands read verb, kind, name: a name always has its kind in front of it (`run pipeline orders`, `show source mysql`, `ops clean pipeline orders`). The former forms (`run orders`, `sample --source pokeapi`, `serve --serve-project FILE`) do what they did, on the pipeline, with the same output and exit codes; at a terminal one dim line gives the full form. They go at 1.0.
- One verb for each action, also inside `ops` and `enrich`: `detect schema source` (was `infer schema`), `list updates` (was `update`), `ops audit history`, `ops index history`, `ops list attachments`, `ops copy attachments`, `ops expire snapshots` (was `ops iceberg`), `ops publish files` (was `ops flat-parts`), `enrich evaluate`, `enrich release budget`, `enrich propose taxonomy`, `enrich approve taxonomy` and `enrich detect drift`. The MCP tools follow, such as `detect_schema` and `list_updates`; the former names are answered.
- One option for each meaning: `--limit` is the most rows printed (was `--show`, and `--max-records` of `export`), `--sync-mode` (was `--mode`), `--from` of `create source` takes an OpenAPI document too (was `--from-openapi`), `--max-records` of `ops` (was `--max-rows`), and one stream of a pipeline is written `NAME.STREAM` (was `--stream`). `create pipeline --source` takes a document or the address of a list, and its `--url` is the base URL of an OpenAPI document. `--help` no longer lists `--select`, `--dotenv` and `create pipeline --all`. What 0.1.4 accepts still works, and [the upgrade notes](https://github.com/clyote/clyote/blob/main/docs/operations/upgrading.md#from-014-to-015) list each former form.
- `source` is the word for what `manifest` was in commands: `create source`, `list sources`, `show source`, `validate source`, `remove source`. `manifest` is still taken. The MCP tools `list_manifests`, `show_manifest` and `create_manifest` are `list_sources`, `show_source` and `create_source`; the former names are answered.
- `create stage` names the default table after the stage, with `_` for `-`, not `<stream>_clean`. `validate` refuses two stages of one kind that write one table (`CLY-STAGE-TABLE-TAKEN`).
- `clyote run pipeline NAME.raw` (or `.transformed`, `.enriched`) is refused with the step to run.
- A new pipeline or source cannot be named `source`, `pipeline`, `stage`, `project`, `destination` or `manifest`. One that is there keeps working.
- The lines a person reads write the home folder as `~`, as `create pipeline` does. JSON, JSON logs, the commands to copy and refusals keep the whole path.
- A run that publishes files reads each object it staged back once, before it makes it visible, and not again for the run record. A replayed run, and a recovery that has to rebuild the run record, still verify.
- A run that reads pages by number or offset asks for the next page before it writes the last batch of the one it has, so the two waits overlap. The rows, the requests and the saved state are the same; a run whose write fails may have sent one request whose answer it never reads, and it waits at most about a second for that answer. A token or next-page address the source gives is followed after the write, as before.
- A stage says where it wrote: `Stage orders-transform (transform): succeeded, 468 row(s) written to data/transformed/shop/.` Its `run --json` result lists `table_folders`. A destination without data folders says what it said before.
- `create source NAME --from` takes what `--source` takes: a manifest of the project first, then a published one (`ID`, `ID@VERSION` or `official:ID`); it asked for `official:ID`. So does `from` of MCP's `create_source`. A copy of a manifest of the project needs a name of its own.
- The documentation, the examples, the deploy and orchestrator files and the agent's skill file write every command in the new form. The Compose service runs `serve project`.
- The examples, the documents and the line `create stage` suggests name the model `gemini-3.5-flash-lite` with `location: global`: `gemini-2.5-flash` is not offered to a new project.

### Fixed

- The documentation and the Pipeline schema say where the tables of `extract` and of the stages lie, with and without `raw_path` or `path`.
- A sample finished a moment before is no longer refused as replaced while another process of the same command still holds its lock.
- A `local` destination keeps the content type and SHA-256 of a landed file, so a `reused` file is still read by an `enrich` stage. A file an earlier release landed is downloaded once more for its type. A row that fails with `input_missing` names the column that has no value.
- A stop signal while files land ends the program at the next block of the upload, without waiting for the rest of the file or for a retry.

## [0.1.4] - 2026-12-28

Coming from 0.1.3? Read [what you can meet](https://github.com/clyote/clyote/blob/main/docs/operations/upgrading.md#from-013-to-014) first.

### Added

- An `s3` or `azure_blob` destination writes its committed tables as plain files under `<prefix>/data/raw/<source>/<table>/`, as `gcs` does. The identity that runs it needs to read what it staged and to write under `data/`.
- A command given the name of a source where it takes a Pipeline says that it is a source and prints the commands to type, also `clyote <source>` and `clyote manifest <source>`. `--source` without `--sample` prints the same two ways, once. The MCP refusal of such a name says which tools to call.
- `clyote sample` in a place with no pipeline says how to sample a source.
- `clyote query NAME` with no `SELECT` names the tables there are and gives an example.
- `create pipeline` with no `--destination` prints the command that gives the Pipeline one.
- `clyote list sources` lists what `clyote list manifests` lists.
- At a terminal, `run`, `sample`, `check` and the other commands that open a source ask for a missing key, without showing it, and offer to save it in the `.env` ([a key that is missing](docs/reference/cli.md#a-key-that-is-missing)). Scripts, jobs and MCP get the error with the variable's name, as before.
- A command that takes a value from a `.env` says so in one line on standard error, with the names and the file and never a value; with `--json` or JSON logs it is the `clyote_dotenv_used` event. `--quiet` leaves it out.

### Changed

- A run of a `gcs`, `s3` or `azure_blob` destination names the address of each table folder it wrote, as a `local` one names the directory.
- A table published for the first time goes to `data/raw/<source>/<table>/`, such as `data/raw/stripe/charges/`, and no longer to `data/<pipeline>/<table>/`; the tables of `transform` stages to `data/transformed/<source>/<table>/`, of `enrich` stages to `data/enriched/<source>/<table>/`, and landed files of new tables to `data/raw/<source>/_files/<table>/`. `source.alias` names another folder. Tables already published stay where they are, and a Pipeline with `raw_path` is not affected. Two Pipelines that would deliver the same table to one folder: the second is refused before it reads the source, unless it has committed before, when it keeps its own folder and says so.
- One published object keeps one name, however often its publication is cut and resumed, and the progress of a publication is saved as it goes. A run publishes within its own deadline; the next run finishes what is left.
- Two Pipelines can no longer write one data folder: the folder is claimed beside the tables before the source is read, also when their control records are far apart.
- A table folder never lies inside another table's folder: a `path` or a `raw_path` that would bring that about is refused, within one Pipeline when it is validated and between Pipelines when the folder is claimed. A marker is named after the folder in the bucket, however the folder was chosen.
- The folder of a Pipeline's tables is decided once and recorded; the publication and `ops clean --files` read the record. Landed files of a Pipeline that had committed stay where they are.
- A new `_clyote/` holds a `.gitignore` with `*`, and so does a `data/` made on this machine. No file of yours is edited.
- A project above the current folder is taken only when the folder is your own, nobody else may write to it, and it is on the same file system.
- `path` in a `gcs`, `s3` or `azure_blob` destination puts the tables in `<bucket>/<path>/<table>/`.
- `run --json` names the folder of each table in `table_folders`.
- Domain events wait for the tables only where the document writes `layout: flat_parts`.
- What Clyote keeps for itself lies in `_clyote/` and the rows in `data/`, also on this machine: a new `local` store is `_clyote/control/<pipeline id>/` in a project and `<path>/_clyote/` for a `path`, and a sample holds `_clyote/` and `data/`. A store already made stays where it is, and a sample of 0.1.3 is read until it expires.
- A `gcs` or `local` destination writes its committed tables as plain files in data folders without being asked: `layout` can be left out, and `staging` is read and no longer changes anything. A table with `table: iceberg` is not published twice. The store keeps its own copy of the rows under `_clyote/` for now.
- A published file is named after the run that wrote its rows: `<UTC start of the run>-<first eight characters of the run id>-<number>.<ext>`, such as `20261227T130050Z-1d290a32-0000.parquet`. Files already published under `part-` names keep them.
- `create pipeline` and `create manifest` without `--dir`, outside a project, write into your own folder, `~/.clyote` (or `CLYOTE_CONFIG_DIR`), and say so. They wrote into the current directory before. In a project, and with `--dir`, nothing changes. To start a project in an empty directory, give `--dir .` ([where `create` writes](docs/reference/cli.md#where-create-writes)).
- `create pipeline --yes` with no `--destination` writes to `local` and says so; it wrote a Pipeline with no destination, which `run` and most commands refuse. `--destination none` writes one without. The MCP tool `create_pipeline` is as before: with no `destination` it writes none, and its reply says how to set `local`.
- The key asked for while `create pipeline` drafts a source is asked as every other: it is saved in `.env` only on a yes; it was written there without being asked.
- `--dir ~/.clyote` is your own folder, as saying nothing outside a project: the files are in its `config/`. A Pipeline that 0.1.3 wrote in `~/.clyote/pipelines/` is still found by name and listed; one of the same name in `config/` comes first.
- `run` with no name, `validate` and every command that takes the only Pipeline look at one place, as `run --all` does.
- The `.env` of the project is always read, whatever the destination and wherever the run's state is kept; it was read only with `--dotenv` when the state was not on this machine. `--dotenv` and `CLYOTE_DOTENV=always` are accepted and change nothing. `serve` still never reads it, and `CLYOTE_DOTENV=off` still keeps every command from it ([secrets from `.env`](docs/reference/cli.md#secrets-from-env)).

### Fixed

- A copy inside an `azure_blob` container with `auth: sas` carries the signature on the source too. This was checked by a unit test, not against the service.
- An `s3` destination puts an object key in the URL encoded as it signs it. A key with `%`, `#`, `?` or `\` was refused, so a stream with a dot or a space in its name (written `%2E`, `%20`) could not be written. A key of letters, digits, `-`, `_`, `.`, `~`, `/` and `=` names the same object as before, and so does one with spaces or accented letters. A `+` is sent as `%2B`. On a service that does not check signatures, an earlier version stored a key with `%` and two hex digits under the decoded name, and cut one at `#` or `?`: those objects are no longer found under the name asked for. This was checked by unit tests, not against a service.
- An `s3` listing has one time limit over all its pages, and a listed key that holds `&lt;` or a character reference is read as it is stored.
- An `azure_blob` copy that fails or is aborted no longer leaves an empty blob that holds the name for good: it is removed, or removed by the next publication that meets it. A request the service did not answer while a copy was checked is tried again, and no longer reported as an invalid output. Checking a published blob no longer holds it in memory. This was checked by unit tests, not against the service.
- `run NAME --sample` of a Pipeline with no destination takes the sample; it was refused for a write mode nobody was asked for.
- `show pipeline` shows a Pipeline with no destination, as `destination: none yet`; it was refused.
- The commands printed in messages work when pasted: the one for a Pipeline with no destination, the one that lists more runs, the hint of a run ID that is no run ID, and the one after a table that is not there. A tip no longer names an option the help does not show, nor `--record` for a word that was not it. "Already exists" says that `--force` loses the edits made to the files, and `show destination parquet` says that `parquet` is a file format.
- A command run in a folder below a project finds the project; `create` there writes into it, and no second project is made inside it.
- `run --all` inside a project runs the pipelines of that project alone, and outside one those of your own folder; it ran both. It and `list pipelines` say which place.
- The record of a publication keeps a label only for the runs it still copies, so a long history does not outgrow it.
- A `local` run that is refused a table folder writes no claim, and a claim left by a Pipeline that committed nothing is taken over.
- When a `local` store is found both in `_clyote/` and where an earlier release put it, the one in `_clyote/` is used and both are named.
- A claim is taken over only when the run that made it is over, so that two Pipelines that start at once do not both take a folder. A `path` that spells out another Pipeline's prefix and folders is refused too.
- A landed file is named on a `path` of one folder; every file of such a stream was skipped.
- Nothing is asked when `CI` is set, with `--json` or `--quiet`, or when standard error is not a terminal; `run --all --yes` asks nothing in any pipeline.
- A key is written to `.env` only once only its owner can read the file, and never through a link.
- `list`, `show` and `remove` of manifests reach those 0.1.3 wrote at the top of `~/.clyote`.
- A folder is a project by its `manifests/` only when one of them is a Clyote manifest. `remove`, `reset state`, `repair` and `ops clean` name the project when it is not the current folder.
- A file of a project can be named from a folder below it.


## [0.1.3] - 2026-12-27

Coming from 0.1.2? Read [what you can meet](https://github.com/clyote/clyote/blob/main/docs/operations/upgrading.md#from-012-to-013) first.

### Added

- `clyote run NAME --sample` takes a few pages of each stream (`--pages N`, default 1) through the whole Pipeline, its transform stages too, into a private folder of this machine. The destination, the cursors and the history are not touched. A sample is not all the data ([samples](docs/reference/cli.md#samples)).
- `clyote query` and `clyote export` take `--sample`. Each answer says that it is a sample, of how many rows, read when.
- `clyote sample`, `run --sample`, `query --sample` and `export --sample` take `--source ID`: rows of a source before there is a Pipeline, with nothing written in your folder. `create pipeline` then offers what you gave.
- The MCP tools `sample`, `run`, `query` and `export` do the same. `run` with `sample` needs `--allow-effects`.
- `settings.yaml` takes `sample.path` and `sample.keep_days` (default 7).
- `clyote remove sample NAME`, `--source ID` or `--all` deletes samples now; `remove pipeline` deletes the sample of its Pipeline.

### Changed

- `clyote sample` over files, a view or a spreadsheet stops after 512 rows a page, and over files and views after 64 stored files a page; it read everything before.

### Fixed

- `clyote sample` of a stream whose parent stream is selected too reads rows of it; it brought none before.

## [0.1.2] - 2026-12-27

Coming from 0.1.1? Read [what you can meet](https://github.com/clyote/clyote/blob/main/docs/operations/upgrading.md#from-011-to-012) first.

The manifests of APIs are no longer part of the program. They are published in [clyote/clyote-sources](https://github.com/clyote/clyote-sources), and a project holds the ones it uses.

### Added

- `clyote query` and `clyote export` read a `duckdb` destination: the file is opened read only, with the limits and the output of a `local` one. A table is named by its stream (`pokemon`) or as in the database (`clyote_pokemon`), and the MCP tools `query` and `export` do the same.
- After a load into DuckDB, `run` prints the full path of the file and the `clyote query` command that shows the rows. `create pipeline` prints the path too (`database` with `--json`).
- A datetime cursor takes RFC 2822 times, `%a, %d %b %Y %H:%M:%S %z`.
- `schema` of a transform output is optional: left out, the table has the columns its SQL gives.
- The guided questions of `create pipeline` ask, for a stream that can read either way, `Each run: everything again, or only what is new?`; everything again stays the default.
- `create pipeline` of your own API that takes a key does it in one run at a terminal: it asks for the key without showing it and writes it to `.env` (added to `.gitignore`), or waits while you put it there, and then reads the API. A `.env` or `.gitignore` that is a link or cannot be read gets no key, and a `.env` that others could read is closed to them (mode 600). A variable you name instead of the one offered, at the question or with `--source-secret`, is asked for in the same way.
- `create pipeline --from-openapi` of a document that names no `https` server asks for the base URL of the API, or takes it from `--url`, where it wrote a placeholder before.
- `create pipeline --source` takes the file of an OpenAPI document or the URL of an API, as its question does; it answered that no manifest had that id. The MCP tool `create_pipeline` takes an id only.
- `create manifest --url http://...` says that the address starts with `http://`, and how to allow one host.
- `clyote` alone prints the three commands to start with and where the documentation is, in place of the whole list; the exit code is still 64. `--help` of a command lists the options every command takes under `Global options`, and `create pipeline --help` ends with two examples.
- A word that names no command and that people reach for (`load`, `init`, `sources`, `list sources`) is answered with the command it means.
- `clyote validate NAME` is `clyote validate pipeline NAME`; it was refused as an unknown subcommand.
- The MCP tool `create_pipeline` names its arguments (`destination_value: ["path=VALUE"]`) where it named the options of the command line, and a destination `path` refused as outside the working directory is named.
- After `create pipeline`, the commands to run next stand under `Next:`, one line names the other files written (`README.md`, `product.lock`, `.gitignore`), and after the guided questions the command that says the same is introduced by `The same without questions:`; for a source written from a URL or a document it names that URL or document, not an id.
- The guided question of the source lists the ids in columns, with `*` for an experimental one, and a part of a name lists the ids that hold it.
- At a terminal, the table of `clyote export` shows 10 rows of a stream without `--max-records`, one stream or several, and says how to see the rest; it showed 100 of one stream. `--jsonl` keeps 100. The line of `status` that says older runs exist names the Pipeline in `list runs NAME --limit N`.
- `clyote mcp install` of an entry that only reads ends with the whole command that lets the agent write and load, and `--allow-effects` without `--workdir` and `--audit-log` names both at once.
- `clyote sample NAME --stream S` reads one stream of the Pipeline. `run --stream` says that `run` cannot run one stream yet, and what reads one.
- `create manifest --records-path FIELD` takes the field alone where one stream is written.
- At every guided question of `create pipeline`, `?` explains it and `<` goes back to the one before; a wrong answer is offered the name it looks like, and when the questions end early the command with the answers so far is printed.
- The guided questions show what the manifest says of a value, take a list with commas and the name of an environment variable alone for a secret (`STRIPE_KEY` is `env:STRIPE_KEY`), and offer a database file named after the Pipeline.
- The report of `run` says where each incremental stream began to read (`89 rows read since 2026-12-19`), and `--json` and the MCP tool `run` list it under `read_since`.
- `clyote update` says what is newer: the newest release with the command that takes it the way the program was installed, and each published source the Pipelines of the project name with the newest version this program supports and the line to write. It only looks: it changes nothing. The MCP tool `update` returns the same.
- At a terminal, a command may end with one line on standard error, at most once a day, when a newer release or a newer version of a source of the project exists. It never appears with `--json`, `--quiet`, `CI`, `serve`, `mcp`, without a terminal or in the container image, and never changes an exit code or standard output. The look is two `GET` requests of public files with no identifier and nothing of the project. `CLYOTE_NO_UPDATE_CHECK=1` or `update_check: false` in `settings.yaml` turns it off ([the daily line](docs/operations/upgrading.md#the-daily-line)).

### Changed

- A manifest written from an OpenAPI document names each stream after its path (`orders`, not the `operationId` `listorders`); `--stream listorders` still selects it under that name, and manifests already written keep theirs.
- `clyote create pipeline` writes an incremental stream that has a primary key with `write_mode: append_deduped`, one row for each key, where the destination has it; before, it wrote `append`, and every record read again added a row. `--write-mode append` asks for the old behaviour. A warning names a stream that has a key and is appended all the same. A run stopped by a record without a key or cursor names `write_mode: append` as the way to load it. Pipelines that exist do not change.
- DuckDB, PostgreSQL, MySQL, SQL Server, Redshift, Snowflake, ClickHouse, BigQuery and Databricks write each stream's table with its own columns, and Google Sheets each tab with its own header: the ones the manifest declares, or the `schema` of the stream's item of `streams`. A source whose streams differ no longer needs one Pipeline per stream. A Pipeline with `output.schema` works as before, and a table that exists keeps its columns. A Sheets tab that holds only the payload and control columns, because its streams had unlike schemas and no `output.schema`, goes on taking appends as it was; an overwrite gives it its columns. Redshift tables made that way hold only those columns too, and they go on being written so, also by an overwrite: Redshift takes no column into the middle of a table and this destination drops none.
- An empty stream, or an empty output of a `transform` stage, is refused only when there are rows to protect. A table, view or tab that does not exist or has no row is written empty. A Sheets tab with a value anywhere below its first row has rows, and so has a BigQuery table with rows in its streaming buffer. A refusal names the stream and ends with `empty_overwrite_rejected` at every destination (DuckDB gave `execution_failed`, Databricks `empty_overwrite`). The exit code stays 3.
- A Pipeline names a published source as `manifest: official:<id>@<x.y.z>`, and the files of that version are in the project, at `manifests/official/<id>/<x.y.z>/`, every file pinned by SHA-256 in `product.lock`. A `product.lock` that is there and cannot be read stops with one sentence; a project with none gets one, and `validate` adds the line of a version that is in the project without one. What is trusted is the repository on GitHub over HTTPS when a version is first taken, and the lock afterwards. `clyote create pipeline <name> --source <id>` takes the newest supported version and writes the line in full; `--source official:<id>@<version>` picks one. The guided question and the MCP tool `create_pipeline` do the same, and report `published_manifest` and `source_manifest`.
- Changing the version is changing the line: the next `validate`, `sample`, `check`, `run` or `publish config` downloads it, says so in one line, and keeps the cursors. `clyote serve` and a run whose config is remote never download, and with `CLYOTE_SOURCES_DOWNLOAD=off` no Pipeline causes a download.
- A published manifest is not edited: a changed file is refused by its SHA-256. To change one, `clyote create manifest [name] --from official:<id>[@<version>]` (MCP: `from` of `create_manifest`) copies it into a manifest of your own, which gets no new versions. No source needs a copy.
- `clyote publish config` carries the manifest files, so a service needs no access to GitHub. A Clyote older than this release refuses a Pipeline that names `official:`, and refuses whole a published config version that holds a published source: update everything that reads the location before the first such publication (`publish config` says so, also with `--plan`; `--version N` goes back).
- `clyote create manifest` writes a manifest of your own. With a name and neither `--url`, `--from-openapi` nor `--from` it writes nothing and says what to do; to say whether the name is a published source it reads the public index, unless `--offline`. `create manifest <id> --from-registry` of 0.1.0 and 0.1.1, and `from_registry` of the MCP tool `create_manifest`, still work. `official` is no longer a name for a new manifest.
- `list manifests` and `show manifest <id>` read the published manifests without writing. They, and a command that needs a version the project lacks, need the network; `CLYOTE_SOURCES_URL` names a mirror. With no manifest of your own under an id, `validate manifest <id>` and `show manifest <id>` read the published version the project holds.
- A downloaded manifest is recorded in `registry.json` beside it, which says whether it is experimental. Commit the folder.
- MCP: `list_manifests` gives the `origin` `registry` for a manifest the project does not hold and `official` for a published version it holds, and `registry_unavailable` when the index cannot be read. A server that only reads downloads nothing into a project.
- `clyote check` opens a `duckdb` file or a database destination, read only, and exits 2 when it cannot be reached; before, it said `not_checked` and exited 0. A `duckdb` file that can be read and not written fails it too, since a run could not load into it. `check --only source` leaves the destination out, as before.
- `create stage` and the guided questions say at once that a transform stage needs a `local` or `gcs` destination.
- `clyote validate` compares the columns a transform's SQL gives with the columns of its `schema` and names the ones that differ; such a stage, which `run` refused, is no longer reported as valid.
- MCP (experimental): `mcp install --keep-agent-files` replaces the entry with `--force` and keeps the agent files you edited; the printed command that lets the agent write uses it in a project.
- `help --json` lists `registry` in the `reaches` of the commands that can read the published sources; their help and the MCP hints of `validate` and `show_pipeline` say so, and the instructions of the MCP server and the agent skill say to use a published source before writing a manifest.

### Fixed

- A destination id typed wrong names the id it is near.
- A load of a Pipeline without a destination names the whole command that gives it one.
- `create pipeline` says what to set before running above the commands that come next.
- A source whose limit of requests is used up says so, with the time of the next try when the source gives it and the choice that signs in when the manifest has one. It no longer asks about a key or a secret.
- A Pipeline that names a published source by its bare id is told the `official:<id>@<version>` to write, when the project holds it.
- A wrong `write_mode` of a DuckDB or PostgreSQL destination names the values it takes, a refused `ssl_mode: disable` says why, and a misspelled stream is one error, not two.
- `create pipeline` ends with "Set before running" for a variable you named too, while it is not set, not only for the name it suggests.
- `create pipeline --yes` (and `create_pipeline` over MCP) takes what the questions offer for the DuckDB file (`<pipeline>.duckdb`) and for the format of `gcs`, `s3` and `azure_blob` (`parquet`), in place of refusing.
- `create stage --kind transform` writes no `schema` where the columns of the SQL are known before a run, so the first edit of the columns no longer fails with `CLY-TRANSFORM-SCHEMA-MISMATCH`.
- `run` and `check`: a folder of a `local` destination that cannot be written, such as the one of a table below `data/`, is named, with the reason, in place of advice to check that the destination is reachable (`check` said that it was).
- `create pipeline`: "only what is new" (`--mode incremental`) no longer appends a stream that can only be read in full, which added its rows again on every run. Its rows are replaced, or, where the destination has one write mode for a whole Pipeline, the stream is left out and the command for a Pipeline of it is printed.
- Hardens the question for the header of a key.
- `create pipeline`: a space around a number in `--source-value` or `--destination-value` (`min_magnitude= -1`, `source_value` over MCP) is taken away, in place of a refusal.
- MCP: `create_manifest` without `write: true` says first that nothing was written and names the argument, in place of `Save manifest as ...`, after which an agent could use a manifest that was not there.
- An id that no published manifest has is answered with the ids near it (`Did you mean `usgs-earthquakes`?`) and with `list manifests`, in place of the address of a web page. Over MCP the cause of the failure is that sentence, not a line of the log, and it names the tool `list_manifests`.
- `create pipeline` writes the `.gitignore` lines of a DuckDB file under a folder whose name starts with `~`, such as `~data/`, and prints its full path: only `~` alone or before `/` is the home directory.
- The commands `create pipeline` prints never repeat a secret written as a value in `--source-secret` or `--destination-secret`: `REFERENCE` stands in its place.
- A `cursor_path` or `next_url_path` that meets a list reads the item at the position it names (`[data, boards, "0", items_page, cursor]`), as `records_path` does; before, every read ended after its first page without a word. A path that asks a list for a name now stops the run with `CLY-EXECUTION-CURSOR-PATH-LIST`. **Rows of earlier runs may be missing:** [`repair`](docs/reference/cli.md#clyote-repair-pipeline) the dates of those streams, or load them again from the start.
- A Pipeline of a DuckDB source that keeps one row for each key (a key your manifest declares) needs the cursor column in `output.schema`: `validate` refuses one that lacks it (`CLY-DEDUP-CURSOR-UNTYPED`); before, `validate` passed and the run failed, except into SQL Server, which ran it. With Databricks as the destination the run still is what says it (`CLY-DATABRICKS-CURSOR-COLUMN`).
- With `record_as: json`, two streams of one name in two namespaces that are written apart each take their own key and cursor columns, so their key types may differ.
- The table `clyote_control_objects` of a `duckdb` file has to be a table: a view under its name is refused.
- A `duckdb` `path` that starts with `~/` is the same file for every command: `status`, `list runs`, `show`, `repair`, `reset` and `check` looked for a file literally named so and found no earlier run.
- A `duckdb` destination makes the missing folder of its file. A run that makes the database file says `(new file)` (`new_database_file` with `--json`), so that the folder of a disk that is not mounted is seen: the state of earlier runs is in the file that is not there.
- MCP: a path that starts with `~` is refused, write it in full.
- The command `remove pipeline` suggests for its manifest is one that works: `remove manifest official:<id>@<version>` removes a published version no Pipeline uses, with its files and its entries in `product.lock`. `remove manifest` of a copy made with `create manifest <name> --from` takes the files the copy brought.
- When a destination cannot be opened or written, the error names the path or `host:port` and the reason of the system: a missing folder, a file open in another program, no permission, nothing answers, a host name not found, a refused password. The password is never shown.
- `clyote explain` knows every code the program prints.
- OAuth `scopes` are sent as one field, `scope`, with the values separated by spaces, as RFC 6749 says; before, one `scopes=` was sent for each, which a strict server ignores or refuses. A `scope` in `refresh_request_body` is sent instead of the list.
- `clyote sample` of a stream read in date windows goes on past the empty ones to its first records (at most 24 of them for each stream, and only while half of its time limit is left), says which dates it read, and reports `windows_remaining` when others are left. `--json` names those dates in `dates_read`.
- Two streams of one name in different namespaces each keep their own `schema`, `schema_drift` and protected fields; before, what the Pipeline said of one could be used for the other.
- `repair` of a stream with a `schema` of its own, read from a database, checks and counts the table by that schema at every destination; before, it read the one `schema` of the Pipeline and refused a repair that could be made, or allowed windows its cursor column cannot hold.
- DuckDB refuses two streams that would share one table (`Orders` and `orders`) before the first row; before, a run that commits each window could write rows of both into one table and fail at the end.
- A recording of 0.1.1 replays as before: a replayed sample ends where the recording ends, and a token request recorded with `scopes=` still matches. A recording made now whose sample went past empty windows says so in its `index.json` (`passed_windows`), and only this release and later read it.
- A template run for each record no longer converts the whole response unless it reads `response`: with a retry rule that has a `predicate`, a computed `add_fields` value made a page of 4,000 rows take 30 seconds instead of under one.
- A source that answers 401 or 403 with a JSON message of more than one word is quoted: its first 200 characters, on one line, with secrets masked. A 403 to a key names the stream it may not read.
- A secret is masked also in the Base64 form of the URL alphabet, and what any header of authentication sent is masked in a quoted message. Beside a JSON secret with a field of fewer than 8 characters, or a number, no answer is quoted.
- A refused OAuth token request or session login shows the `error_message` the manifest has for its status, and without one what the endpoint answered; before, only the code and `http=401`.
- `CLY-EXECUTION-NEXT-PAGE-URL-REJECTED` names the parameter the next-page URL changed, and `explain` lists that cause.
- A record filter that reads a `config` key the Pipeline does not set is refused with the key and `config.get('key')`, not as an unsupported template.
- `clyote validate` says under `Next runs` that they start only while `clyote serve --serve-project serve.yaml` runs, and a serve project may leave out `limits` (one run at a time).
- A YAML mistake of indentation or a tab says so beside the line and column.
- A mistyped stream or stream key is one error, with the name it likely meant; before, a second error of the same mistake came with it.
- At a terminal, a failure that says `What to do` no longer ends with the line about `clyote explain`, which only said it again.
- A refusal of the command line or of a missing secret no longer says `In the pipeline file.`, and the advice for a missing pipeline name no longer names `clyote run`.
- At a terminal, a failed request says `The source answered HTTP 404 (1 attempt).`; the line of fields (`status=404 category=...`) is shown with `--verbose`.
- Without `--verbose`, `run` and `check` no longer print `Peak memory estimate` and `Source schema observations` on standard output of a pipe or a scheduler; the JSON events on standard error are unchanged. A script that reads those lines adds `--verbose`.
- At a terminal `serve` writes log lines, not JSON; `--log-format json` keeps JSON.
- A pipeline name that is not found says which folders were searched and to run the command in the project's folder: a cron line started elsewhere. The guide of a local run shows the cron line.
- `CLY-EXECUTION-PAGINATION-RESET-NO-PROGRESS` says why the read stopped and what to change, and the manifest reference says what `pagination.reset.after_records` can do: it starts over at the first page, so it works only above the records of one window.
- A secret that is in `.env` and not read, because the destination keeps the state elsewhere, says so with the command that reads it (`Run: clyote run NAME --dotenv`), and `create pipeline` prints its next commands with `--dotenv`. What is read does not change.
- `validate manifest` refuses what the run would refuse, and names the stream: an `add_fields` or record filter template (the `format` filter, a method or test Clyote does not have), and `split_window` with a granularity of no fixed length (`PT0S`, `P1M`). `{{ x if record.a is defined else none }}` in `add_fields` now runs.

### Removed

- The API manifests compiled into the binaries and the copy of them in the images (`/usr/share/clyote/manifests`). A project made by 0.1.0 or 0.1.1 holds its manifests and keeps running as before.

## [0.1.1] - 2026-12-26

Three fixes for the MCP server and its installer. Nothing else changes.

### Fixed

- `clyote mcp install opencode` works with OpenCode 1.x too: it edits the configuration file, which 1.x and 2.x both read, instead of running `opencode mcp add`.
- `clyote mcp install cursor --project` works with Cursor's command-line agent, which does not fill in `${workspaceFolder}`: a server that only reads then takes the directory it is started in.
- MCP: an argument sent as `false` counts as not given, so a client that fills in every default can call `create_manifest` with `from_registry: false`.

## [0.1.0] - 2026-12-26

The first release. Clyote is a command-line tool, written in Rust, that loads data from APIs, databases and files into storage you own. You describe the source in YAML, `clyote run` loads it and exits, and any scheduler can call it. One executable, with no server and no database of its own.

### Sources

- HTTP APIs, described by a manifest: authentication, pagination, partitions, retries and rate limits. `clyote create manifest` writes a first one from a URL or an OpenAPI document.
- Ready manifests for GitHub, Google Ads, Google Analytics, HubSpot, Jira, Meta Ads, Notion, PokéAPI, Salesforce, Shopify, Slack, Stripe and Zendesk. All but PokéAPI are experimental.
- PostgreSQL, MySQL, DuckDB and files in a local directory, GCS, S3 or Azure Blob Storage. SQL Server, BigQuery, Google Sheets and GTFS Realtime feeds (experimental).
- Change capture from PostgreSQL, MySQL, SQL Server and BigQuery (experimental).

### Destinations

- Local directory, GCS, S3, Azure Blob Storage, BigQuery, PostgreSQL, MySQL, SQL Server and DuckDB, as typed columns beside the whole record as JSON. The columns and what they mean are written down as [output contract version 3](docs/reference/output-contract.md).
- ClickHouse, Databricks, Snowflake, Redshift, Google Sheets, Pub/Sub, Kafka and Iceberg tables on object storage (experimental).

### Incremental loads and commits during a run

- Full refresh or incremental by cursor, written as append, overwrite or their deduplicating forms.
- Data and state commit together, at least once. A long run commits at safe points, and a run that stops resumes from the last one.
- `repair` reloads a period of the history. The `quality` checks of a pipeline test the rows of a run (experimental).

### Schedules

- `clyote run` in cron, Kubernetes, Cloud Run or an orchestrator, or `clyote serve`, which keeps each `schedule` of a project in its `schedule_time_zone`.
- A webhook tells you when a run fails, works again or meets a changed schema.

### Transform and enrich

- `transform` stages write new tables with SQL over what a run committed.
- `enrich` stages ask a model to classify, extract or summarize rows, within a token budget (experimental).

### Privacy

- `protect` removes a field, or replaces its value with a keyed hash, before anything is written.
- Secrets are named, never written in a file: environment variables, Secret Manager or AWS Secrets Manager.
- The project receives no data and no telemetry from your runs.

### MCP

- `clyote mcp` lets an AI agent write a manifest, run it and query the rows. It only reads until it is started with `--allow-effects` (experimental).

### Telemetry

- OpenTelemetry traces, metrics and logs, a record of every run and views of the runs in PostgreSQL.
- Every failure has a code, which `clyote explain` describes offline.

### Install

- `install.sh` for Linux (glibc 2.34 or later) and macOS with Apple silicon, Homebrew, a signed container image, or `cargo install --locked clyote` (without DuckDB).
