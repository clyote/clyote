# Repair a stream's history (`clyote repair pipeline`)

> **Status:** `clyote repair pipeline` is stable on `gcs` (`staging` and `flat_parts`), `s3`, `azure_blob`, `local`, `duckdb`,
> `postgres`, `mysql` and `mssql`: each has an end-to-end proof, listed in [Evidence per destination](#evidence-per-destination),
> that the Gate runs on every pull request against a real server or an official emulator (never against a managed
> cloud service). It is **experimental** on `snowflake` and `redshift`, which only in-repository fakes have
> exercised, and on `table: iceberg`, which no repair test uses. `bigquery`, `databricks`, `clickhouse`, `kafka`,
> `pubsub`, `sheets` and `devnull` refuse it with `CLY-REPAIR-DESTINATION-UNSUPPORTED`. The table in
> [Support by destination and operation](#support-by-destination-and-operation) lists all of it, and a test keeps it equal to what the
> destination manifests declare.

Status: `plan` (`--count metadata|data|source`), `run` (`--dedup replace|skip_existing|when_changed` for `write_mode: append`; none for `write_mode: append_deduped`, which merges by the stream's own rule), `list`, `abandon`, and their MCP tools (`repair`, with `plan` or `abandon`, and `list_repairs`) are implemented for object-store destinations and for the table destinations listed in [Repair on table destinations](#repair-on-table-destinations), with the limits in [Limits of this release](#limits-of-this-release). The state the commands keep is specified in [Repair state contract](repair-state.md), and the design and its reasons in [the repair design note](../architecture/repair-design-2026-12-05.md).

A repair extracts a named period of one stream again and adds what is missing to the place the stream already
writes to. Readers then see one stream: the same folder, the same file names and numbering, the same schema and
the same commit history. Other tools call this a window backfill.

Use a repair when a period of a stream is missing or incomplete and the live pipeline has already moved past
it:

- the start date was moved earlier, and the period before the old start date was never extracted;
- the API had an outage, and some days came back empty;
- a run failed and the next run did not read its period again;
- a manifest error lost pages or rows, and the corrected manifest writes the same columns;
- rows arrived late, after the live cursor had passed their period.

A repair never resets the live cursor, never runs the pipeline from zero, and never changes a document.

## Support by destination and operation

This page calls the four things a repair does `plan`, `run`, `list` and `abandon`. They are
`clyote repair pipeline --plan`, `clyote repair pipeline`, `clyote list repairs pipeline` and `clyote repair pipeline --abandon ID` (over MCP, the
tools `repair`, with `plan` or `abandon`, and `list_repairs`). A repair that stopped is resumed by running the
same `run` again, which continues at the first window that is not committed; there is no separate command. A destination declares its repair
once, in the `repair` block of its manifest and in its runtime, so every command takes part together or is refused
together: no destination plans a repair that it cannot run.

| Destination | plan | run | resume | list | abandon | Proof job |
| --- | --- | --- | --- | --- | --- | --- |
| `local` | supported | supported | supported | supported | supported | `repair-emulators` |
| `gcs` | supported | supported | supported | supported | supported | `repair-emulators` |
| `s3` | supported | supported | supported | supported | supported | `repair-emulators` |
| `azure_blob` | supported | supported | supported | supported | supported | `repair-emulators` |
| `duckdb` | supported | supported | supported | supported | supported | `gate-test` |
| `postgres` | supported | supported | supported | supported | supported | `postgres` |
| `mysql` | supported | supported | supported | supported | supported | `mysql` |
| `mssql` | supported | supported | supported | supported | supported | `mssql` |
| `snowflake` | experimental (unproven) | experimental (unproven) | experimental (unproven) | experimental (unproven) | experimental (unproven) | none |
| `redshift` | experimental (unproven) | experimental (unproven) | experimental (unproven) | experimental (unproven) | experimental (unproven) | none |
| `iceberg` (`table: iceberg` on `gcs`, `s3` or `azure_blob`) | experimental (unproven) | experimental (unproven) | experimental (unproven) | experimental (unproven) | experimental (unproven) | none |
| `bigquery` | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | none |
| `databricks` | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | none |
| `clickhouse` | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | none |
| `kafka` | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | none |
| `pubsub` | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | none |
| `sheets` | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | none |
| `devnull` | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | refused (CLY-REPAIR-DESTINATION-UNSUPPORTED) | none |

- **supported**: the destination's manifest declares a repair, its stability is `stable`, and a test that runs the
  repair end to end through the `clyote` binary runs in the Gate job of the last column on every pull request
  ([the cases](#evidence-per-destination)). The proof ran against a directory, an official emulator or a
  disposable server; no managed cloud service has run it.
- **experimental (unproven)**: the repair is declared or reachable, and nothing has run it against a service or an
  emulator. `snowflake` and `redshift` have unit tests of the statements they send and of the type and unit of the
  cursor column (`adapters/snowflake/src/repair.rs`, `adapters/redshift/src/repair.rs`, run by `gate-test`), a
  manifest-level test that they declare a repair, and run-level tests against an in-repository stand-in for the
  service's API (`adapters/snowflake/tests/integration.rs`, `adapters/redshift/tests/runs.rs`, run by `gate-test`): the
  statements of each window of a `replace`, `skip_existing` and `when_changed` repair in the order the adapter sends
  them, the pointer fence, a lost answer that landed and one that did not (the re-run reaches the same table), the
  counts of the plan, and the refusal of an unrepresentable bound. The stand-in keeps the tables in memory and
  interprets only the statements the adapter builds: it shows which statements run and with which values, and
  nothing about how the service answers them. There is no run through the `clyote` binary, no resume, `abandon` or
  telemetry test on these two destinations, and no service has checked the SQL. `table: iceberg` takes the repair of the object
  store it sits on: the repair code does not look at the table format and no repair test uses it. By the code a
  repair's run is followed by the destination's Iceberg publication of the whole committed view, and a snapshot
  published before a `replace` keeps listing the data files the repair deletes; none of this is tested. The
  repair of an Iceberg table cannot be more stable than the Iceberg destination, which is experimental.
- **refused (code)**: the command ends before any read or write with that diagnostic and names the destination
  type. `bigquery` and `databricks` publish a run by load jobs or staged files and a statement per stream, and have no
  repair window for that path; `clickhouse` keeps no commit pointer to record a repair's progress in; `kafka`,
  `pubsub`, `sheets` and `devnull` keep no table of rows that a range could be replaced in. `devnull` is also
  refused end to end through the binary (`cli/extract/tests/audit_regression/repair.rs`).
- On `gcs`, the `staging` layout has every case of the proof and the `flat_parts` layout has cases 1, 5, 8 and 9 (the
  rest share the commit path). On `duckdb`, `postgres`, `mysql` and `mssql`, four more scenarios run beside the eight
  cases: abandon and a lost connection or a killed process around a window, a bound a `DATE` column cannot hold, the
  quality checks of a window, and a plan of a table whose cursor column is text.

## Terms

- **Live cursor.** The committed cursor of a stream. Each `clyote run pipeline` reads from it and moves it forward.
- **Catch-up.** The live cursor advancing from the start date to the present, over one or several runs
  (`clyote run pipeline --max-runs`). It is part of the ordinary run.
- **Repair.** A named range `[from, to)` of one stream that lies behind the live cursor, extracted with its own
  state. It never moves the live cursor.
- **Range.** The period of a repair. `from` is included and `to` is excluded. Both are instants on the stream's
  cursor field.
- **Window.** One piece of a range, `--step` long. A repair commits each window on its own.

## First example: the start date moved earlier

The fictional API of this example lists items, each with an `id` and an `updated_at` timestamp. Its manifest
declares `primary_key: [id]` and an incremental cursor on `updated_at` whose start is
`{{ config.start_date }}`. The pipeline `example-items` has run since `2026-01-01`, and its output is
date-partitioned on `updated_at` in a GCS destination with `layout: flat_parts`.

The owner of the data now wants everything since `2025-10-01`. Edit `start_date` in the Source configuration of
the pipeline, then ask for a plan. A repair never edits the document; it reads the start date from it.

```sh
clyote repair pipeline example-items.items --plan
```

```text
Repair plan: example-items, stream items
Range: 2025-10-01T00:00:00Z to 2026-11-28T06:14:09Z
  from: the stream's start date (config start_date, read by incremental.start)
  to: the live cursor
Windows: 424 windows of P1D (the manifest's step), on cursor field updated_at
Deduplication: skip_existing, on primary key [id]
Counted from: the commit pointer (no data file and no API request read)
  Days are the partition days (dt) of updated_at, which is the cursor field.

Start date 2025-10-01. First day with rows 2026-01-01: 92 days without rows before it.
Days without rows inside the range: 2026-03-14.
Days with few rows (below half of the median, 1180): 2026-03-13 (212), 2026-03-15 (397).
Gaps: 2025-10-01T00:00:00Z to 2026-01-01T00:00:00Z; 2026-03-13T00:00:00Z to 2026-03-16T00:00:00Z.

Run this repair with:
  clyote repair pipeline example-items.items \
    --from 2025-10-01T00:00:00Z --to 2026-11-28T06:14:09Z --dedup skip_existing --step P1D
```

The plan resolved every default and printed the explicit command. The range covers every day since the start
date, so the repair asks the API again for 424 days. To spend fewer requests, plan each gap on its own and run
those:

```sh
clyote repair pipeline example-items.items --plan \
  --from 2025-10-01T00:00:00Z --to 2026-01-01T00:00:00Z
clyote repair pipeline example-items.items \
  --from 2025-10-01T00:00:00Z --to 2026-01-01T00:00:00Z --dedup skip_existing --step P1D
```

The run commits one window per day. If it stops (deadline, limit, failure or a live run asking for the
pipeline), run the same command again: it continues after the last committed window. When every window is
committed, the same command answers that the repair is complete and makes no request.

If the start date moves later instead, nothing is deleted. The plan reports the rows earlier than the start
date (`rows_before_start_date`), and they stay where they are.

## How a repair works

1. `repair pipeline --plan` resolves the range and reads what the destination already holds. It writes nothing.
2. `repair` takes the pipeline's lease, the same lease every run takes. A live run and a repair of one
   pipeline never write at the same time.
3. Each window is read from the source with the window's own start and end, filtered to the range, compared
   with the rows already there (`--dedup`), staged, verified and committed. The commit appends the window's
   files to the stream's committed view and records the repair's progress, in one write of the commit pointer.
4. After each commit, the files are copied to the stream's folder under `data/` under the next
   numbers of their `dt=` folders, as a live run's files are.
5. The run ends at the end of the range, at its deadline or limits, or when a live run asked for the pipeline.
   It then releases the lease.

## Commands

All four commands take the pipeline as `clyote run pipeline` does (by name or file, right after the command) and print text, or one JSON
document with `--json`. Text and arguments name a stream by its name, or `namespace/name`. Exit codes are those
of [the CLI reference](cli.md#exit-codes).

### `clyote repair pipeline --plan`

```text
clyote repair pipeline <file>.<name> --plan
    [--from <instant>] [--to <instant>] [--dedup replace|skip_existing|when_changed]
    [--step <duration>] [--allow-before-start-date] [--client-side-range]
    [--count metadata|data|source] [--low-ratio <number>] [--json]
    [--memory-limit-bytes <n>]
```

Plan reads and prints. It never writes, and it never claims the lease. It is the only command that resolves
defaults:

| Argument | Without it |
| --- | --- |
| `--from` | The stream's start date: the cursor's `start` bound as the manifest resolves it from the configuration, usually `config.start_date`. |
| `--to` | The live cursor's committed value. A stream with no committed cursor is refused with `CLY-REPAIR-NO-LIVE-CURSOR`: run the pipeline first. |
| `--dedup` | For an `append` stream: `skip_existing` when the stream declares a primary key, `replace` when it does not. The same default applies to `run`, so a flag left out names the same repair in both. For an `append_deduped` stream the flag does not exist: the plan reports `merge`. |
| `--step` | The manifest's `incremental.step`, or `P1D` when the manifest has none. |
| `--count` | `metadata`. |
| `--low-ratio` | `0.5`. |

- An instant is RFC 3339 (`2026-03-01T00:00:00Z`) or a date (`2026-03-01`, meaning midnight UTC). The plan
  prints every instant as RFC 3339 in UTC.
- `--from` earlier than the start date is refused with `CLY-REPAIR-BEFORE-START-DATE` unless
  `--allow-before-start-date` is given. `--to` later than the live cursor is refused with
  `CLY-REPAIR-TO-AHEAD-OF-CURSOR`: a repair never extracts what the live run will extract.
- `--count` chooses where the counts per day come from:
  - `metadata` reads the commit pointer only. For a date-partitioned stream it gives the objects and rows of
    each `dt=` day. For a stream without date partitioning it gives totals only, and says so.
  - `data` also reads the cursor column of every committed object of the stream, by projection, and counts
    rows per UTC day of the cursor. It costs storage reads, not API requests.
  - `source` also reads the range from the source, with the same requests a run makes, counts the rows per day
    and, with `skip_existing` or `when_changed`, how many would be written and skipped. It writes nothing. It
    is the only plan that spends the API's quota, and the Pipeline's `limits` bound it.
- A day is flagged `empty` when it has no rows, and `low` when it has fewer rows than `--low-ratio` times the
  median of the days in the range that have rows.
- A gap is a run of consecutive `empty` or `low` days. The plan lists each gap as a range, ready to plan on its
  own.

Plan refuses, with the same diagnostics as `run`, everything `run` would refuse before its first request.
It exits 0 when it printed a plan and 2 when it refused. A refusal prints `CODE: detail` on standard error, or
`{"code", "message"}` with `--json`.

`plan` prints the range, the step, the windows, the deduplication, the counts per day, the overlapping repairs, the warnings and `run_arguments`. With `--count metadata` (the default), it reads only the commit pointer and the stream's view segments, makes no source request and reads no data file. With `--count data`, it decodes the committed objects' cursor column to count rows per UTC day of the cursor even on unpartitioned streams, with no source request. With `--count source`, it reads the range from the source without claiming a lease or writing anything, and under `skip_existing` or `when_changed` reports `source_rows`, `would_write` and `would_skip` per day (stopping with `partial: true` and `counted_through` if a pipeline limit is reached).

How `--count metadata` reads the view:

- A day comes from the one `partition_date=YYYY-MM-DD` segment in the path of each committed object. For a stream whose
  date partitioning reads its day from another field than the cursor, the days are partition days, and the plan says so
  with `count.partition_is_cursor: false` and the warning `partition_day_is_not_cursor_day`. With
  `fallback_invalid: true`, a row whose value cannot be read as a date is counted on the day it was extracted;
  `--count data` counts it on the day of its cursor.
- A stream that is not date-partitioned has no day in its paths. `days` still lists the days of the range, each with
  `null` objects, rows and flag, `totals` holds the whole stream's committed objects and rows, `median_rows`, `gaps` and
  the three fields about the first day and the start date are `null` or empty, and the warning `not_date_partitioned`
  says why.
- The median is of the rows of the days in the range that have rows, rounded down; a day is `low` under `--low-ratio`
  times it. A negative or non-finite `--low-ratio` is refused (`low_ratio_invalid`, exit 2).
- A gap is clipped to the range, so its `from` and `to` can be given to `plan` or `run` as they are.
- The rows counted include the rows of earlier repairs. A view too large to list is refused with
  `view_materialization_limit_exceeded`.

### `clyote repair pipeline`

```text
clyote repair pipeline <file>.<name>
    --from <instant> --to <instant> [--dedup replace|skip_existing|when_changed] --step <duration>
    [--allow-before-start-date] [--client-side-range] [--max-runs <n>] [--yes] [--json]
    [--memory-limit-bytes <n>]
```

At a terminal the command asks before it writes. Anywhere else, such as a scheduler, it needs `--yes`; without it
the command is refused with exit 64 and nothing is read or written.

Run extracts and commits. `--from`, `--to` and `--step` are required, and so is `--dedup` for an `append` stream whose
default you do not want: copy the arguments from the plan's `run_arguments`, which lists `--dedup` for an `append`
stream and leaves it out for an `append_deduped` one. The same pipeline, stream, `--from`, `--to` and
`--dedup` name the same repair, so the same command continues it. A different range or deduplication is a different
repair. `--step` may change
between runs of one repair; the next window starts at the last committed boundary.

- The Pipeline's `limits` (`limits.max_requests`, `limits.max_pages`, `limits.max_records`,
  `limits.max_partitions`, `limits.deadline_seconds` and the others), its `resources` block, and
  `--memory-limit-bytes` mean what they mean for `clyote run pipeline`. A run reads at most
  `limits.max_partitions` windows. Its deadline bounds how long it holds the pipeline's lease.
- `--max-runs <n>` (1 to 1000, default 1) runs again, each run with its own deadline, while each run succeeds
  and windows remain. After a run that stopped for a live run, the next waits until the live run has run, or one
  deadline at most (the wait looks every 2 seconds). A run that stops by `deadline` or `window_limit` ends cleanly between two windows; the next run
  continues after the last committed one.
- A limit reached inside a window (`limits.max_requests`, `limits.max_pages`, `limits.max_records` of the Pipeline) fails the run. The window was
  not committed, and the next run reads it again from its start. Raise the limit or give a shorter `--step`.
- A repair whose definition changed since it was created (another cursor or output identity) is a new key, and
  the old open repair overlaps it: abandon the old one first.
- A complete repair answers `complete` and makes no request. To repeat a complete range, abandon the complete
  repair, then run the command again.

Exit codes: 0 when the run succeeded or the repair was already complete; 2 when it was refused before the
claim; 3 when the run started and failed, or found the pipeline active; 4 when it was cancelled.

### `clyote list repairs pipeline`

```text
clyote list repairs pipeline <file> [--json]
```

Lists the open and complete repairs of the pipeline, with their progress, and the repair that holds the lease
now, if any. Abandoned repairs are not listed; their runs stay in the history (`clyote show run <run-id>`).
Exit 0, or 2 when the pipeline has no commit pointer (`pipeline_not_found`).

### `clyote repair pipeline --abandon`

```text
clyote repair pipeline <file> --abandon <id> [--plan] [--yes] [--json]
```

It asks first; without a terminal it needs `--yes`. `--plan` says which repair would end, and writes nothing.

Ends a repair. Its committed windows stay committed: abandon removes no row of the view and no committed file. It does delete what the repair left that no view holds: the objects a replacing window superseded and had not yet deleted (see [Replacing the period](#replacing-the-period)), and the staged parts of windows that failed or were cut off before their commit (for a repair of an `append_deduped` stream `abandon` leaves the staged parts, because its merged views leave earlier parts out of the view while the history names them; [`clyote ops clean pipeline`](../operations/commit-pointer-archive.md) removes those that no view and no history names). The cleanup is best effort for the staged parts: what it could not delete is counted in `cleanup_failed` and stays in the store until it is removed. Its range no longer
blocks an overlapping repair, and the same `run` command starts a new repair. Abandon is one conditional write of
the commit pointer. It starts no run and writes no run record, and it needs an idle pipeline.

- An open repair: it will not be continued.
- A complete repair: its range is released, so it can be repaired again.
- A repair whose run holds the lease now is refused with `CLY-REPAIR-RUNNING`. Cancel that run or wait for it.

Exit 0 when abandoned; 1 when no repair has that ID (`CLY-REPAIR-NOT-FOUND`); 3 when the pipeline was active.

After a killed repair (a `SIGKILL`, a lost machine), the dead run still holds the pipeline's lease. A new repair
(exit 75) and `--abandon` (exit 3) are refused with `pipeline_active` until that lease expires. On a table
destination the lease is the run's deadline (`limits.deadline_seconds`) plus 60 seconds, so with the default limits
the wait is long. The windows that committed stay committed, and a window that did not commit left the table as it
was. Run the command again after the lease has expired; `abandon` is for dropping the repair's range, not for
getting past the lease.

## `--dedup`

`--dedup` decides which rows of a window are written. It compares rows by the stream's primary key, as the
manifest declares it, in the same folder of the destination.

| Value | A row of the window is written when | Needs a primary key |
| --- | --- | --- |
| `replace` | always: the window replaces what the destination held for its period (see [Replacing the period](#replacing-the-period)). | No. |
| `skip_existing` | its key is not already in the folder. | Yes. |
| `when_changed` | no row with the same key and the same content is in the folder. | Yes. |

- The content is the row's own columns. With [`record_as`](record-as.md) `json` or `flat` on an object store,
  `_clyote_record_json` is compared instead of the columns, as databases do. Two things follow. A change to
  one of these values leaves the record as it was, so `when_changed` writes nothing for it and fills no column:
  use `replace`. And the text of the record is compared as it is, without the normalisation described below: the same
  instant written another way, or a `null` sent for a field that was left out, counts as a change.
- "In the folder" counts the rows committed before the window and the rows the repair wrote earlier, so a key
  that the source returns twice is written once.
- The folder is the `dt=` day the row is written to, for a date-partitioned stream, or the whole stream
  otherwise. A key that exists only in another day is not found, and the row is written. This happens when the
  partition column is not the cursor field and its value changed, or when the row has no partition value and
  falls back to the day of the repair's own extraction. With `fallback_invalid: true`, a row whose value cannot be
  read as a date (null, a date-time without a zone, epoch seconds) lies in the folder of the day it was extracted.
  `skip_existing` and `when_changed` look only in the folder of the day they write to, so they do not find a row an
  earlier day left, and write it again.
  The same happens to a stream partitioned by `_clyote_scope_interval_start` or `_clyote_scope_interval_end`: its
  folder is the day of the window, and the windows of a repair do not start where those of the live run did. Use
  `--dedup replace` there: it reads every folder.
- Content, for `when_changed`, is a SHA-256 over the stream's own columns. Clyote's columns (`_clyote_…`) are
  left out, because they differ between any two extractions. A changed row is written as a second version of its
  key. A reader that wants one row per key ranks the versions, for example by the cursor field, and by
  `_clyote_extracted_at` when the pipeline writes record metadata.
- A row of the window without a value for every key path fails the window with
  `CLY-DEDUP-PRIMARY-KEY-MISSING`, as a deduplicating write mode does. An existing row without a key cannot match
  and is counted as `existing_rows_without_key`.
- The keys are held in memory, at about 48 bytes for each existing row of the folders a window touches, inside
  the run's `--memory-limit-bytes`. A folder whose keys do not fit fails the window with
  `CLY-REPAIR-DEDUP-MEMORY`, which names the folder. Raise `--memory-limit-bytes`, or use `--dedup replace` for that
  range on purpose. A repair never switches to `replace` by itself.
- Keys and content are compared after the incoming rows and the committed rows pass through one normalisation that
  follows what storage returns: a `date-time` value is an instant in UTC at microsecond precision, a `time` value
  has microsecond precision, and an optional column the source left out is the null that storage holds for it. The
  same instant written with another offset is the same key, and a row that omits an optional column has the content
  of a row that stored it as null.
- A view can hold objects written under an earlier schema and objects written under the one it adopted by adding
  optional columns. `--count data` and the committed-row reads of `skip_existing` and `when_changed` decode each
  Parquet object under its own columns and read a column an older object lacks as null. An object whose columns
  differ in another way (a column removed, retyped or reordered) is still refused with
  `CLY-EXECUTION-UNSUPPORTED`. A CSV, ORC or JSON Lines object is read through the view's columns by the same rule: a
  column an older object lacks reads as null when it is the only difference. An Avro view is read under one schema
  only.
- In this release `skip_existing` and `when_changed` read Parquet output only: an Avro, CSV or ORC stream is refused
  with `CLY-REPAIR-DEDUP-FORMAT-UNSUPPORTED` before any request and needs `--dedup replace`. `--dedup replace`, and the
  merge of an `append_deduped` stream, work on all four formats. An Avro object is read under the schema it was
  written with, which must equal the stream's current schema: an Avro view that adopted added columns is not
  replaced (`CLY-EXECUTION-UNSUPPORTED`).

## Replacing the period

`--dedup replace` makes a window the truth about its period: once the window is committed, the destination holds
for `[begin, end)` of the cursor only the rows the source returned for it. A row the destination held for the period
that the source no longer returns is removed. A repair never leaves a duplicate on its own account, on any
destination, and the destination decides how it removes the rows that the window replaces.

On an object store (`gcs` in both layouts, `local`, `s3`, `azure_blob`) the order is fixed, and nothing is deleted
before what replaces it is committed:

1. **Write.** The window's rows are written as new parts. The objects of the view that hold rows of the period are
   read. An object that holds only rows of the period is superseded. An object that also holds rows of other
   periods is rewritten, under the schema it was written with, without the period's rows, and the original is
   superseded. A `dt=` folder of the stream's date partitioning is read only when it can hold rows of the period:
   a folder outside the range is not read when the partition day is the cursor's day.
2. **Record.** The objects the commit will remove from the view are written to the repair's record,
   `pipelines/<pipeline id>/repair-superseded.json` in the destination's control location, before the commit.
3. **Commit.** One write of the commit pointer swaps the view: it gains the window's parts and the rewrites, and it
   loses the superseded objects. Readers see the old view or the new one, never a mix.
4. **Delete.** Only after the commit is published are the superseded objects deleted, and the record is emptied.
   The history of the repair keeps naming them, so the delete is explicit.

What a failure leaves behind:

| When the run stops | The destination holds | A re-run |
| --- | --- | --- |
| Before the commit (the source failed, a read failed, memory ran out, the process was stopped) | The view as it was. At most a few unreferenced new parts. | Reads the window again and commits it. |
| After the commit and before the delete | The new view. The superseded objects still exist, and the record names them. They are not in the view. | The next `repair` of the pipeline deletes them at its start; so does `repair pipeline --abandon`. |
| A delete that fails (storage error, no work time left) | The new view. The objects stay in the record. | The same: a later run or `abandon` deletes them. |

- A delete that fails never fails the run: the window is committed. The run writes the warning event
  `clyote_repair_replace_deferred` and the record keeps the objects.
- A repair that is already complete is answered without a run, so a process that died after the last window's
  commit leaves its record until `repair pipeline --abandon` of that repair or the next run of the pipeline settles it.
- The delete removes an object only when the view does not hold it and only at the generation the record names.
- The record holds at most 20,000 objects. A window that would supersede more fails before its commit.
- The window's objects are read into memory to be rewritten, inside `--memory-limit-bytes`. A window whose mixed
  objects do not fit fails before the commit with `CLY-REPAIR-REPLACE-MEMORY`, and an object that cannot be read
  fails it with `CLY-REPAIR-REPLACE-READ`. Nothing was committed or deleted. Raise `--memory-limit-bytes` or use a
  shorter `--step`.
- **A window that read no rows replaces nothing.** When the source answers a window with success and no rows, the
  period is kept as it is and nothing is deleted: a repair never empties a period because the source returned
  nothing. The run writes the warning event `clyote_repair_replace_kept` and adds one to the counter
  `clyote.repair.replace.kept`. This holds on table destinations too. If the period must be emptied, remove its
  rows in the destination by another means.
- A row of the period the destination holds without a cursor value is kept: it cannot be told to belong to the
  period.
- A stream whose `dt=` folders come from another field than the cursor prunes no folder: every object of the view
  is read. So does a stream whose `add_fields` writes the cursor's field, with or without `fallback_invalid`: the
  partitioning reads the row before the transformations, so a row can lie in another day than its cursor's.
- With `fallback_invalid: true`, a row whose value the date partitioning cannot read lies in the folder of the day
  it was extracted. So every object is read when the partitioning cannot read one of the forms of the cursor
  (`incremental.format` and each of `read_formats`), such as a date-time without a zone, epoch seconds or
  milliseconds, or a date alone under `source_type: date-time`. A row with no value, or with one that is no date,
  is kept wherever it lies, as above.
- Two kinds of row can still lie in a folder a repair does not read, with `fallback_invalid: true`, and are then
  kept beside the row written in their place: one whose date is spelled more loosely than the cursor's format writes
  it (`2026-2-3T7:05:00Z`, or a space before the offset), and one loaded while the source sent another format than
  the manifest reads now.
- A repair that reads every object of the view takes longer the larger the view, inside the run's deadline, and an
  object above 256 MiB stops it.
- A `replace` of a date partitioned stream whose `add_fields` writes the cursor's field is refused with
  `CLY-REPAIR-REPLACE-ADDED-CURSOR`, before anything is read or removed, unless the stream sets
  `transform_before_filtering: true`. Without that setting a record of the source that has the cursor field is
  judged by the value it was sent with, and a row of the destination by the one `add_fields` wrote. Repair such a
  stream with `skip_existing` or `when_changed`, which need a primary key.
- Turning `transform_before_filtering` on for a date partitioned stream changes the identity of its output: the
  next run is then refused with `CLY-COMMIT-APPEND-IDENTITY-MISMATCH`, and a repair with
  `CLY-REPAIR-IDENTITY-MISMATCH`. Set it in a Pipeline with a new id and a destination of its own, which loads the
  stream again. `clyote reset state pipeline` releases the identity too, but the next run then reads the stream from its
  start and appends those rows beside the ones there.
- A stream without date partitioning, a table included, is not refused. `plan` warns `add_fields_writes_cursor`
  and `run` says the same once: `replace` can keep a row twice or remove one. `transform_before_filtering: true`
  prevents it, and does not change the identity of such a stream. Where the source sends no cursor field of its
  own, each row is judged by the value `add_fields` wrote, as the destination holds it, so `replace` is right
  there despite the warning.
- The rows a `replace` window removed are counted in `rows.removed` of `repair pipeline --json`, in the text line `Rows this run` and, as `rows_removed`, in the repair's totals (`list repairs`).
- `plan` warns `period_replaced` for a `replace` repair: the rows the source returns for each window replace what the
  destination holds for that period, so a row it no longer returns is removed.
- On a table destination the rows of the period are deleted and the window's rows inserted in one transaction. The
  whole window is read and staged before that transaction begins, so a failed read deletes nothing. See
  [Repair on table destinations](#repair-on-table-destinations).

## A repair of an `append_deduped` stream

A stream whose destination writes with `write_mode: append_deduped` keeps one row per primary key. A repair of
it uses the same rule as a normal run of that stream, and it needs the stream's primary key.

- **The rule.** For each key, the row with the greatest cursor value wins. On a tie, the row extracted last wins
  (`_clyote_extracted_at`, and the later row of the window when both come from it). A stored row with a newer
  cursor than the window's row stays. A key the destination does not hold yet is added. A key the window does not
  hold is not touched, so a row the source no longer returns for the period stays. The repair never removes a key.
- **`--dedup`.** The stream's own rule decides which rows are written, so there is no row filter to choose: the
  stream takes no `--dedup`: any value is refused with `CLY-REPAIR-DEDUP-NOT-APPLICABLE` before anything is read. `plan`
  reports `merge` (`dedup.basis` is `write_mode_append_deduped`) and its `run_arguments` leave `--dedup` out. A repair
  of an `append_deduped` stream does not delete the period first, as `--dedup replace` does on an `append` stream.
- **Same repair.** The live cursor stays as it was. The repair is resumable window by window, takes the same
  lease, and has the same history, `list`, `abandon` and telemetry. A killed repair continues at the first window
  it did not commit, and a window that did commit is not read again.
- **Object stores** (`gcs`, `local`, `s3`, `azure_blob`). A window's rows are held in memory, merged with the
  committed view by the code of a normal `append_deduped` run, and written as the stream's new view. The merge
  reads the whole committed view of the stream into memory, as a normal run does, and every window with rows
  writes the view again; a view that does not fit the dedup buffer fails the window
  with a memory-budget diagnostic (for example `CLY-EXECUTION-DEDUP-BUFFER-EXCEEDED`) and commits nothing. A repair
  does not spill to disk, so `CLYOTE_DEDUP_SPILL_DIR` does not help it; raise `--memory-limit-bytes`. The repair deletes
  no object: what a normal run keeps of superseded objects and raw files, a repair keeps, and the raw folder of
  `flat_parts` trails the pointer as it does for every run.
- **Table destinations** (`duckdb`, `postgres`, `mysql`, `mssql`). The window's rows are merged into the table by the
  statement a normal run uses for the mode (an upsert or a merge), inside the window's transaction that also
  records the window in the commit pointer. Every key path must be a top-level column of the destination's schema
  (`CLY-REPAIR-KEY-COLUMN` otherwise); the cursor column need not be a date or a timestamp.
- `rows.written` counts the rows the window handed to the merge, not the rows that changed.
- **Not repaired.** `snowflake` and `redshift` do not list `append_deduped` among their write modes, so their
  repair stays `append` only. `bigquery`, `databricks`, `clickhouse` and the other destinations that take no part in
  a repair refuse with `CLY-REPAIR-DESTINATION-UNSUPPORTED`.

## Streams with partitions

A child of a parent stream, a stream with a partition router (a list, a range or a parent's records) and a stream
whose partitions share one cursor are repaired through the partitions the live run would read.

- **The window is the unit.** A repair reads one window at a time. For each window it reads every partition the
  live run would read, one after the other in the order of their keys (the digest the live cursor state already
  uses for each partition, so two runs agree on the order whatever order the parents return their records in),
  stages the rows of all of them, and commits them as one window, with the repair's progress, in one swap.
- **Parents.** A repair lists every parent stream again, up to the present, whatever its cursor's `end` says: a
  parent changed after the range still holds rows of it. A start date that reads the clock is read as at `--from`,
  so that the list still holds the parents of rows loaded then. A parent that the child reads incrementally
  (`incremental_dependency`) is listed from its own start date with `--dedup replace`, and from `--from` with the
  other values. A source that adds children without changing their parent therefore needs `--dedup replace`: the
  other values do not list a parent last changed before `--from`. With `partitions.resolve.scope: stream` this reads the children of parents that a fixed `end`
  leaves out of a live run. This is so for every `--dedup` value, so a repair of an old period can list more
  parents, or more windows of a parent, than a live run does and need a higher `limits.max_partitions`. The refusal
  gives the number.
- **One cursor for each partition.** A partition is read only as far as its own live cursor, one granularity on:
  the live run reads everything after that, and a repair that read it too would write those rows twice. The
  rows dated at the cursor itself are read again, so that a window that replaces its period replaces them with the
  rest. A stream whose granularity is zero (`PT0S`) is read one unit of the cursor's format past the cursor: a
  second for `%Y-%m-%dT%H:%M:%SZ`, a millisecond for `%Y-%m-%dT%H:%M:%S.%_msZ`, a day for `%Y-%m-%d`. The live
  cursor of the stream, for `--to` and for `CLY-REPAIR-TO-AHEAD-OF-CURSOR`, is the greatest of the partitions'
  cursors. A partition the live run has not read yet (it has no cursor) is left to the live run, and the plan
  counts it as skipped.
- **One cursor for all of them** (`partitions.resolve.scope: stream`, `global_substream_cursor`). The one cursor
  bounds every partition, and each partition is read through every window of the range.
- **Resume.** The entry holds one position, `done_through`, as for any stream: the end of the last committed window.
  A run that is lost inside a window commits nothing of it, and the next run reads that window again through every
  partition. A partition that appears between two runs (the live run read it meanwhile, or a parent gained a
  record) is read in every later window, and its rows of the earlier windows are the live run's.
- **`replace`.** A window replaces its period once, after the rows of every partition of it are staged and
  committed, on object stores and tables alike. The period is the same for every partition, so the rows a stream's
  partitions hold in it are replaced together. A parent or partition that is no longer listed loses its rows of the
  period, as any row the source no longer gives. A listed partition with no saved position is not read: the next
  run reads it, and rows of the period that a run loaded for it are deleted. The repair warns of both, with the
  numbers, before the first window.
- **Ignored answers.** With `replace`, a partition or parent that answers with an error the manifest ignores, other
  than a 404 or a 410, stops the window with `CLY-REPAIR-REPLACE-IGNORED`, and nothing of it is committed or
  deleted. A 404 or a 410 says there is no data, and the window goes on. A stream with
  `partitions.resolve.scope: stream` can meet this, and so can a child of a parent stream that has partitions
  itself; with a saved position for each partition, one that never answered has none and is not read. Run the repair
  again when the source answers. If it never does, leave the partition or parent out of the stream's list, knowing
  that `replace` then deletes its rows of the period, or use `--dedup skip_existing` or `when_changed`.
- **Full saved position.** The saved position of a stream with a cursor for each partition holds up to 64 KiB, and
  drops partitions beyond that (`clyote_partition_states_evicted` in the log). `replace` on such a stream is refused
  with `CLY-REPAIR-PARTITION-STATE-FULL`, because it would delete the rows of a partition it does not know to read.
  A position that was full and has shrunk since is not recognised, as with `partition_retry`: if the log ever
  showed `clyote_partition_states_evicted` for the stream, do not use `replace`.
  `skip_existing` and `when_changed` delete nothing and run; they need a primary key and, on an object store,
  Parquet output. A stream without these cannot be repaired while its saved position is full. If a replacing repair
  of the stream is open, abandon it first (`clyote repair pipeline --abandon`).
- **Live cursors.** A repair never writes one: every partition's cursor, and the one of a stream with a shared
  cursor, is what the live run left.
- **Limits.** The limits of a window (`limits.max_requests`, `limits.max_pages`, `limits.max_records` of the Pipeline) count the window's
  requests, pages and rows over all of its partitions: a window of many partitions needs a shorter `--step`.
  A window that exceeds one fails and commits nothing.
- **The plan.** It prints the partitions it knows before any request (the lists of the manifest), the parents
  the others come from, whether each partition has its own cursor, the windows, and the fewest requests the
  repair takes (`partitions.requests_at_least`). It cannot bound the pages a window pages through, nor the
  requests that read the parents, so `partitions.requests_bounded` is `false`.

## Asynchronous job streams

A stream read by creating a job, polling it and downloading its report is repaired window by window: each window
creates one job with the window's own start and end, and the job's rows are filtered to the window like any
other. The request that creates the job must send the window, through `stream_interval.start_time` and
`stream_interval.end_time` in its URL, query, headers or body. The window options of the cursor belong to no
request of the job, so a stream whose creation request sends no bound is refused as one that sends no window
bound.

A job that fails, expires or is skipped fails or skips its window as it does in a live run: a window that fails
commits nothing and the next run reads it again. For a stream with partitions the plan counts at least three
requests for each window of a partition (the creation, one poll and the download); the plan of a job stream without
partitions counts windows only.

## Streams with no window bound

An API that takes no start, no end or neither cannot be asked for a window. Without a choice the repair is refused
(`CLY-REPAIR-NO-START-BOUND` or `CLY-REPAIR-NO-END-BOUND`). The choice is `--client-side-range`, on `plan` and on
`run`:

- each partition is read to the present in one window, as a live run of that stream does, and only the rows whose
  cursor lies in `[--from, --to)` are kept; the rest are counted as `rows_outside_range` and dropped;
- `--step` has no effect, and the plan reports one window for each partition;
- the number of requests of a read to the present cannot be bounded before it, so the plan says so
  (`whole_range: true`), and the Pipeline's `limits` bound the run;
- a window of this kind is as resumable as any other: it is committed whole or not at all.

The plan prints `--client-side-range` in the `run` arguments it gives, so the same command continues the repair.

## Which streams can be repaired

A repair is checked before its first request. A stream that does not qualify is refused with a diagnostic, and
nothing is read or written.

| The stream | Repair |
| --- | --- |
| Incremental, with a datetime cursor, sending both window bounds to the API (`incremental.start_param` and `incremental.end_param`, or request templates that read `stream_interval.start_time` and `stream_interval.end_time`) | Allowed. |
| Its request reads a configuration key that the cursor's start or end also reads (for example `{{ config.start_date }}` in a request parameter) | Refused: `CLY-REPAIR-BOUND-FROM-CONFIG`. The request would carry the configured date, not the window's. |
| The API takes a start but no end, an end but no start, or neither | Refused: `CLY-REPAIR-NO-END-BOUND` or `CLY-REPAIR-NO-START-BOUND`, because a window cannot bound what the API returns. With `--client-side-range` the stream is read to the present in one window (for each partition) and keeps the rows of the range, see [Streams with no window bound](#streams-with-no-window-bound). |
| A child of a parent stream, a stream with a partition router, or a stream whose partitions share one cursor (`global_substream_cursor`) | Allowed: each partition is repaired through the range, see [Streams with partitions](#streams-with-partitions). |
| An asynchronous job stream whose request that creates the job sends the window (`stream_interval.start_time` and `stream_interval.end_time`) | Allowed: each window is one job, see [Asynchronous job streams](#asynchronous-job-streams). |
| An incrementing or sync-token cursor, or full refresh | Refused: `CLY-REPAIR-CURSOR-UNSUPPORTED`. They have no datetime range. A stream without a cursor (a child that lists a parent's records every run) is refused the same way. |
| A stream with a `files` block, a stream that switches between a full and an incremental branch, or a stream of a source that is not an API | Refused in this release: `CLY-REPAIR-STREAM-UNSUPPORTED`. A file's rows have no cursor window to read again, a switching stream has no one cursor, and a source that is not an API has no request to repeat. |
| `write_mode: append` | Allowed, with every `--dedup` value; the default is `skip_existing` with a primary key and `replace` without. |
| `write_mode: append_deduped` | Allowed on the destinations that repair `append`, with a primary key and no `--dedup`: each window is merged by the stream's own rule, see [A repair of an `append_deduped` stream](#a-repair-of-an-append_deduped-stream). Without a primary key: `CLY-REPAIR-DEDUP-REQUIRES-KEY`. With any `--dedup` value: `CLY-REPAIR-DEDUP-NOT-APPLICABLE`. |
| `write_mode: overwrite` or `overwrite_deduped` | Refused: `CLY-REPAIR-WRITE-MODE-UNSUPPORTED`. The folder holds one complete view, and a repair would add rows to a view that the next run replaces. Run the pipeline instead. |
| A destination that names no repair in its manifest | Refused at preflight: `CLY-REPAIR-DESTINATION-UNSUPPORTED`, naming the destination type and why. The object stores (`gcs` in both `staging` and `flat_parts` layouts, `local`, `s3`, `azure_blob`) repair through the commit pointer; `duckdb`, `postgres`, `mysql`, `mssql`, `snowflake` and `redshift` repair in their tables, see [Repair on table destinations](#repair-on-table-destinations). `bigquery`, `databricks`, `clickhouse`, `sheets`, `pubsub`, `kafka` and `devnull` are refused before any read or write. |
| A table destination whose `write_mode` is not `append` or `append_deduped` | Refused at preflight: `CLY-REPAIR-WRITE-MODE-UNSUPPORTED`, naming the destination type. A repair changes rows of a table that a live run only appends to or merges by key. |
| The pipeline's documents give another output identity than the committed view (a manifest change that changed the columns or the transformations) | Refused: `CLY-REPAIR-IDENTITY-MISMATCH`. A repair writes into the same folder only under the same identity. |

A window keeps the rows whose cursor value lies in the window. A row the source returns for it that lies in
another window of the range is left to that window and is not counted: an API whose end bound is inclusive returns the
next window's first row. A row outside the whole range is dropped and counted (`rows_outside_range`). A row without a
cursor value, or with one the cursor's date format cannot read, fails the window with `CLY-REPAIR-CURSOR-MISSING`.

Some streams have a cursor that the source does not send: a transformation writes it, as `add_fields` does from a
nested field. Such a row is judged after the transformations, by the value the destination gets, and the
`record_filter` of the stream runs before that. A row the source sends with the cursor field is judged by the value
it was sent with, unless the stream sets `transform_before_filtering: true`.

`from` and `to` must be exact in the cursor's format: a cursor written as a date cannot start a range at noon.
Such a range is refused with `CLY-REPAIR-WINDOW-UNALIGNED`, which names the nearest exact instants. `--step` must
be at most the manifest's step and a whole number of the cursor's granularity (`CLY-REPAIR-STEP-INVALID`).

A window's request ends one granularity before the window's end, written in the cursor's format. When a stream can
read its cursor in a finer format than the one it writes (a cursor written as dates that also reads timestamps with
seconds, say), a record between the end the request sent and the window's end is a record nobody requested, and the
repair would mark it done. Such a stream is refused with `CLY-REPAIR-CURSOR-FORMAT-COARSER`, which names the request
format and the finer format. A repair does not send an upper bound that overlaps the next window instead: whether an
API accepts one, and what it returns for it, is not in the manifest. Write the cursor in the finest format the stream
reads, or drop the finer format from `incremental.read_formats`.

## Repair on table destinations

> **Evidence:** `duckdb`, `postgres`, `mysql` and `mssql` run the repair end to end, through the `clyote` binary,
> against a DuckDB file and disposable PostgreSQL 17, MySQL 8.4 and SQL Server 2022 servers, in
> `cli/extract/tests/table_repair.rs`; see [Evidence per destination](#evidence-per-destination). `snowflake` and
> `redshift` take part too and stay **experimental**: they were exercised only against fakes inside this
> repository, which test the statements they send and the way a window is composed; no repair was run against a
> Snowflake account or a Redshift cluster, and neither service has checked the SQL. `bigquery`, `databricks` and
> `clickhouse` refuse a repair. No other destination has a repair.

`duckdb`, `postgres`, `mysql`, `mssql`, `snowflake` and `redshift` take part in a repair. The commands, flags and JSON are the ones above:
one range `[from, to)` of one stream, behind the live cursor, in windows of `--step`, and a repair never moves
the live cursor.

| Destination | Repair | A window commits | State |
| --- | --- | --- | --- |
| `gcs`, `local`, `s3`, `azure_blob` | Yes, all `--dedup` values | One write of the commit pointer that adds the window's files | The commit pointer in the destination's control location |
| `duckdb` | Yes, all `--dedup` values | One DuckDB transaction: the window's rows and the pointer row | `clyote_control_objects` in the database file |
| `postgres` | Yes, all `--dedup` values | One PostgreSQL transaction: the window's rows and the pointer row | `clyote_control_objects` in `target_schema` |
| `mysql` | Yes, all `--dedup` values | One InnoDB transaction: the window's rows and the pointer row | `clyote_control_objects` in the database |
| `mssql` | Yes, all `--dedup` values | One SQL Server transaction: the window's rows and the pointer row | `clyote_control_objects` in `target_schema` |
| `snowflake` (experimental, in-repository fakes only) | Yes, all `--dedup` values | One Snowflake transaction in one SQL API request: the pointer row, the window's rows and the staging table's emptying | `clyote_control_objects` in `target_schema` |
| `redshift` (experimental, in-repository fakes only) | Yes, all `--dedup` values | One Data API batch, which the service runs as one transaction: the same | `_clyote_control_objects` in `target_schema` |
| `bigquery` | No: `CLY-REPAIR-DESTINATION-UNSUPPORTED` | | |
| `databricks` | No: `CLY-REPAIR-DESTINATION-UNSUPPORTED` | | |
| `clickhouse` | No: `CLY-REPAIR-DESTINATION-UNSUPPORTED`; it keeps no commit pointer to record a repair's progress in | | |
| `sheets`, `pubsub`, `kafka`, `devnull` | No: they keep no table of rows that a range could be replaced in | | |

The destination's manifest declares what its repair accepts (`repair.dedup` and `repair.commit`), and the repair
commands refuse what it does not declare before they read anything. A table destination repairs a stream whose
`write_mode` is `append` or `append_deduped` (`duckdb`, `postgres`, `mysql` and `mssql`; `snowflake` and `redshift` only
`append`); the other write modes are refused with `CLY-REPAIR-WRITE-MODE-UNSUPPORTED`.

What a window does to the table, in the transaction that also records the window in the commit pointer:

| `--dedup` | The rows of the window are written as follows | The table needs |
| --- | --- | --- |
| `replace` | The rows of the table whose cursor lies in `[begin, end)` are deleted, then the window's rows are inserted: the window replaces what the table held for that period. The whole window is read and staged before the transaction that deletes. | A cursor column of a date or a timestamp type (`CLY-REPAIR-CURSOR-COLUMN-TYPE` otherwise), and a column that holds every bound of the range (`CLY-REPAIR-BOUND-UNREPRESENTABLE` otherwise). |
| `skip_existing` | A row of the window whose primary key the table does not hold is inserted. Nothing is deleted or changed. A key the window holds twice is written once, from the row read last. | Every key path a top-level column of the destination's schema (`CLY-REPAIR-KEY-COLUMN` otherwise). |
| `when_changed` | A row of the table whose key the window repeats with another payload (`_clyote_record_json`) is deleted, then a row of the window whose key the table no longer holds is inserted. | The same as `skip_existing`. |
| none (an `append_deduped` stream takes no `--dedup`) | The rows of the window are merged into the table by key, as a normal run of the stream merges them. Nothing is deleted by period. | The same as `skip_existing`. |

- A column compares with the window's bounds as the column stores them. A `DATE` column holds midnights only, and a
  timestamp column holds the precision of its type, so a bound the column cannot hold would cut the delete at
  another instant than the window's and remove rows from the neighbouring period. `--dedup replace` therefore checks
  the range's first bound and every window's end against the cursor column's type, in `plan` and in `run`, before a
  lease is claimed, a request is sent or a statement is run. A bound the column cannot hold is refused with
  `CLY-REPAIR-BOUND-UNREPRESENTABLE`, which names the cursor field, the column type and the bound. Nothing of the
  table changes. Use a range whose bounds fall on the column's unit, or `--dedup skip_existing` or `when_changed`,
  which compare keys and delete nothing by period. The check runs on `duckdb`, `postgres`, `mysql`, `mssql`,
  `snowflake` and `redshift`; the proof through the binary covers the first four, and on `snowflake` and `redshift`
  the type and unit of the column and the refusal run against the in-repository stand-in of the service's API
  (not through the binary).
- The quality checks of the pipeline's stream run on a window's rows before its transaction begins, as they do
  on the object stores. A window that fails a check ends the run with `CLY-QUALITY-CHECK-FAILED`, commits nothing
  and leaves the table and the repair's progress as they were.
- `rows.removed` of `repair pipeline --json` counts the rows a `--dedup replace` window removed from an object store. A
  table destination deletes the period's rows inside the window's transaction and does not count them: its
  `rows.removed` is 0, and `rows.written` counts the rows inserted.
- A window for which the source returned no rows leaves the table as it is. A repair replaces a period with what
  the source returns for it; it does not empty a period because the source returned nothing.
- A row of the window without a value for every key path fails the window with
  `CLY-DEDUP-PRIMARY-KEY-MISSING`, as for the object stores, before the window's transaction begins.
- The rows a repair writes carry the four metadata columns of the output contract. Each window gets its own
  `_clyote_raw_id` and `_clyote_loaded_at` series, so they stay unique across windows and runs.
- `skip_existing` and `when_changed` compare the keys in SQL, inside the window's transaction. They do not read
  the destination's rows into memory, so `CLY-REPAIR-DEDUP-MEMORY` and `CLY-REPAIR-DEDUP-READ` do not apply.
- With `skip_existing` or `when_changed` the plan needs only the table's total: the keys decide, not the cursor
  column. When the cursor column is neither a date nor a timestamp, `plan` still prints a plan: `totals.rows` holds
  the table's rows, the rows of every day are `null`, and the warning `table_daily_counts_unavailable` says that
  the daily counts could not be taken. `--dedup replace` still needs the cursor column's type
  (`CLY-REPAIR-CURSOR-COLUMN-TYPE`).
- `plan --count metadata` and `plan --count data` count the same thing for a table: a grouped count of the
  stream's table by the UTC day of its cursor column, over the range. `objects` is `null` for a table, and the
  plan prints `rows in table`. `plan --count source` works with `--dedup replace`; with `skip_existing` or
  `when_changed` it is refused with `CLY-REPAIR-COUNT-UNSUPPORTED`, because the plan cannot tell which source rows
  the table holds without reading them into the plan.
- A live run that starts while a repair holds the pipeline fails with `pipeline_active`, as for the object
  stores, and changes nothing. A table destination has no yield request: the repair ends at its range, at its
  limits, or when it fails. A repair that finds a live run holding the pipeline fails with `pipeline_active`.

### What a failure leaves behind

Each window is one transaction on the four table destinations, so the rows of a window and the repair's progress
for it become visible together or not at all. Every statement of a window is written so that running the window
again reaches the same table.

| When the run stops | The table holds | The repair's progress | A re-run |
| --- | --- | --- | --- |
| Before a window's transaction begins (the source failed, the process was stopped) | Every earlier window, nothing of this one. | Up to the last committed window. | Starts at the first window that is not committed. |
| Inside a window's transaction, at any statement, or when the answer to its `COMMIT` is lost and the transaction did not commit | The table as it was before the window: the transaction is rolled back, including the delete of `replace`. | Unchanged. | Reads the window again and commits it. |
| After a window's `COMMIT` and before the next window | The window's rows. | Advanced past the window. | Starts at the next window. |
| The answer to a window's `COMMIT` is lost and the transaction committed | The window's rows. | Advanced past the window. | The pointer shows the window as done; the run reports a failure and the re-run starts at the next window. |
| Another run changed the pipeline's pointer while the window was open | The table as it was before the window. | Unchanged. | The window's transaction finds the pointer moved, rolls back, and the run ends as fenced. |

`snowflake` and `redshift` follow the same table, with two differences that come from how the service answers:

- The rows of a window are first staged in a table of the run, with the position of each row in the extraction.
  The window's transaction reads them from there and empties the table when it commits. A run that stops before
  the transaction leaves only the staging table, which the next run of the repair replaces.
- The answer to the window's request can be lost while the service goes on running it. The run then looks at the
  pointer row: when it holds the next generation the window is committed, and when it does not, the run reports
  `commit_outcome_unknown` and ends without marking the window done. The transaction is guarded by the pointer
  row's generation, so a window that lands after the pointer moved changes nothing. A re-run reads the pointer,
  starts at the first window that is not recorded, and replaces that window again, which reaches the same table.

The DDL that makes a stream table (`CREATE TABLE`, `ADD COLUMN` on Snowflake) is not part of the transaction on
either service: it commits at once and removes no data.

A repair that is repeated over a range it already completed finds the repair complete and reads nothing. A new
repair of the same range under `--dedup replace` replaces the period again with what the source returns, and the
table ends in the same state; with `skip_existing` or `when_changed` the second repair finds the keys present.

## A repair and the live run

- One pipeline has one lease. A repair run and a live run never hold it together, and two repairs of one
  pipeline run one after the other.
- A repair holds the lease at most its `limits.deadline_seconds`.
- A live run that finds a repair holding the lease fails with `pipeline_active`, as it does for any holder,
  and leaves a request for the pipeline. The repair finishes the window it is reading, commits it, and ends
  its run. With `--max-runs`, it waits for the live run before it claims again. The live run gets the lease at
  its next start, after at most one window of the repair.
- A repair that finds a live run holding the lease fails with `pipeline_active`. Run it again later.
- Two open repairs of one stream may not overlap (`CLY-REPAIR-OVERLAP`).
- `clyote serve pipeline` does not start repairs. Start them from a shell or a job.

## What readers see

- **Through the commit pointer** (`clyote-view`, transform, enrich): a repair window's files appear with the commit
  that adds them, after every file committed before. A `clyote-view` cursor reads them as new objects of a view
  that only grew, so the derived tables receive the repaired rows on their next run.
- **The raw folder** (`data/raw/<source>/<table>/[dt=D/]<UTC start>-<run id>-<n>.parquet`, or the folder the table already has): the files arrive after the commit,
  under the next free numbers of their days. A reader that lists the folder during the copy can see some of a
  window's files and not the rest. A file never replaces another, and a name never changes its bytes.
- **An external table over the raw folder**: the repaired rows appear in their days when the copy completes. A
  table that caches its file list shows them after its next refresh.
- **Compaction**: `clyote ops publish files pipeline --compact` merges a closed day's files, the repair's files included,
  into one file. During the merge, a reader that lists the folder can count the merged rows twice, never fewer.
- **Events**: a repair commit announces its rows like any commit. Each written row has an event, and a skipped
  row has none. With `commit_notifications`, the `run.committed` event names the repair in its `repair` field.
  There is no switch to keep a repair silent.

## Files produced elsewhere

A repair reads the source again. There is no command that adds a Parquet file made outside Clyote to a stream. Do not
put one in the raw folder: `clyote ops publish files pipeline --prune` and the hourly maintenance delete a file under a `part-…`
name that is not in the stream's list.

## What is guaranteed

- A repair never writes the live cursor, and the live run continues from the cursor it had.
- With `--dedup replace`, the period of a window holds only what the source returned for it once the window is committed, on every destination. On an object store the new view is committed before any superseded object is deleted; with `skip_existing`, `when_changed` and for an `append_deduped` stream a repair never replaces, renames or deletes a committed file there. On a table destination, `--dedup replace` deletes the rows of a window's period and writes the window's rows in their place, and `--dedup when_changed` replaces the rows whose content changed.
- Nothing is deleted before what replaces it is written and committed. A window that fails before its commit leaves the view as it was.
- A window's rows and the repair's progress become visible together. A run that stops at any point leaves each
  window either committed with its progress or not committed at all.
- The next run of the same repair starts after the last committed window, so a window is never committed twice
  by one repair.
- With `skip_existing`, a key already committed in a row's folder before the window is not written again by the
  repair.
- The repair writes under the stream's live output identity, so its files have the live schema.

## What is not guaranteed

- A repair is at-least-once like every run: rows the source returns twice across two different repairs with
  `--dedup skip_existing` or `when_changed` and no key shared are written twice.
- `skip_existing` compares within one folder. A key that exists in another day is written again.
- With `skip_existing` and `when_changed` on an object store, a repair of an `append` stream adds rows and never updates or removes one. `--dedup replace` removes rows of its period that the source no longer returns, and a window the source returned no rows for replaces nothing. On a table destination, only `--dedup replace` and `--dedup when_changed` replace rows, and only for the keys or the period the window returned rows for. A repair of an `append_deduped` stream replaces a key's row only when the window's row wins by the stream's rule.
- A repair depends on the source honouring the window's bounds. Rows outside the range are dropped, but a row the
  source leaves out of a window cannot be repaired.
- The raw folder trails the commit pointer, as for every run.

## Evidence per destination

A destination repairs as stable only with a proof that runs against a real server or an official emulator in the
Gate, on every pull request. The proof has one test for each of eight cases (and a ninth on the object stores), run through the `clyote` binary
against a loopback source whose rows the test changes between runs:

1. `replace`: a period with a repeated row and a row the source no longer returns ends with exactly the source's rows
   for the period, and the rows outside the period are untouched.
2. `skip_existing` and `when_changed`: the written and skipped counts and the resulting rows.
3. `append_deduped`: one row per key, the newest cursor wins, a tie goes to the later extraction, and `--dedup` is
   refused.
4. Resume: a repair killed after its first committed window is run again, goes on at the next window and never reads a
   committed window again.
5. Safety: a source that fails at a window leaves the destination as it was (the period is not emptied), and while a
   window waits at the source nothing of its period has been removed.
6. `plan`, `list` and `abandon`, and the live cursor unchanged after the repair.
7. Telemetry: the window span and the counters of windows and rows reach an OpenTelemetry receiver. On an object
   store the replace span, the counters `clyote.repair.rows_removed`, `clyote.repair.objects_deleted` and
   `clyote.repair.replace.kept`, and the events `clyote_repair_replace_settled` and `clyote_repair_replace_kept` are
   asserted too (see [Repair replace](../operations/observability.md#repair-replace)).
8. A stream with two partitions: a window with one partition down commits nothing and leaves the rows of both
   partitions as they were; when the source answers, one window replaces the period of both partitions, once each.
9. Object stores only: a process killed after the commit that replaced a period and before the delete leaves the
   superseded objects in the record, out of the view, and the next run of the pipeline deletes them without a
   duplicate. The test stops the process through a test-only hook, named in one helper of the test file
   (`crash_before_delete`).

| Destination | Run against | Tests | Gate job | Label |
| --- | --- | --- | --- | --- |
| `gcs`, `staging` layout | the floci-gcp 0.14.0 emulator | `cli/extract/tests/emulator_repair.rs`, `gcs_emulator_repair_proof::cell_1` to `cell_8`, and `gcs_emulator_repair_replace_crash_before_delete` | `repair-emulators` | stable |
| `gcs`, `flat_parts` layout | the floci-gcp 0.14.0 emulator | the same file, `gcs_emulator_repair_flat_parts_proof`: cells 1, 5, 8 and 9, and the raw parts after a replace | `repair-emulators` | stable |
| `s3` | the floci 2.6.0 emulator | the same file, `s3_emulator_repair_proof::cell_1` to `cell_8`, and `s3_emulator_repair_replace_crash_before_delete` | `repair-emulators` | stable |
| `azure_blob` | the floci-az 0.18.0 emulator | the same file, `azure_blob_emulator_repair_proof::cell_1` to `cell_8`, and `azure_blob_emulator_repair_replace_crash_before_delete` | `repair-emulators` | stable |
| `local` | a directory | the same file, `local_repair_proof::cell_1` to `cell_9` (ignored in `gate-test`, run with `--include-ignored` by the job); `cli/extract/tests/audit_regression/repair.rs` also repairs a directory, in `gate-test` | `repair-emulators` | stable |
| `duckdb` | a DuckDB file | `cli/extract/tests/table_repair.rs`, `duckdb_repair_proof::cell_1` to `cell_8` | `gate-test` | stable |
| `postgres` | a PostgreSQL 17 container | the same file, `postgres_repair_proof::cell_1` to `cell_8` | `postgres` | stable |
| `mysql` | a MySQL 8.4 container | the same file, `mysql_repair_proof::cell_1` to `cell_8` | `mysql` | stable |
| `mssql` | a SQL Server 2022 container | the same file, `mssql_repair_proof::cell_1` to `cell_8` | `mssql` | stable |
| `snowflake` | an in-repository stand-in for the SQL API | the unit tests of `adapters/snowflake/src/repair.rs` (statements, the composition of a window and the unit of the cursor column) and the run-level repair tests of `adapters/snowflake/tests/integration.rs`; no run through the binary, no resume, `abandon` or telemetry test | `gate-test` | experimental |
| `redshift` | an in-repository stand-in for the Data API | the unit tests of `adapters/redshift/src/repair.rs` and the run-level repair tests of `adapters/redshift/tests/runs.rs` (the same) | `gate-test` | experimental |

Beside the eight cases, the Gate runs these proofs, through the `clyote` binary against a loopback source (job `gate-test`):

- **A child of parent records and `--client-side-range`**, on `local` and `duckdb`
  (`cli/extract/tests/repair_stream_shapes.rs`): a child read once for each record of its parent
  (`incremental_dependency`) is replaced window by window for every partition, a partition that is down commits nothing
  of its window, a re-run reads no committed window again and no live cursor moves; a stream whose API sends no end
  bound is refused with `CLY-REPAIR-NO-END-BOUND` before any request, and with `--client-side-range` each partition is
  read once, the rows outside the range are counted and the period is replaced.
- **An asynchronous job stream**, on `local` and `duckdb` (`cli/extract/tests/repair_async_job.rs`): one job for each
  window, created with the window's own start and end; a job that fails commits nothing and the same command resumes
  at its window; a creation request that sends no window is refused before any job is created.
- **Avro, CSV and ORC views**, on `local` (`cli/extract/tests/audit_regression/repair.rs`): `--dedup replace` replaces
  the period of each of the three, `skip_existing` and `when_changed` are refused for each with
  `CLY-REPAIR-DEDUP-FORMAT-UNSUPPORTED`, and an Avro `append_deduped` stream is merged by key. `duckdb` writes no file
  format. The `gcs`, `s3` and `azure_blob` stores have no repair test with another format than Parquet.

The emulators are third-party implementations: a pass shows that the repair works over each store's protocol against a
server Clyote did not write, and says nothing about the cloud services. The `flat_parts` layout shares the commit path
of the `staging` layout, so the cases it does not repeat (2, 3, 4, 6 and 7) are proven on `staging`. The Gate jobs are
defined in `.github/workflows/gate.yml`.

## Limits of this release

- One stream per command.
- Supported destinations: object-store destinations that commit through a commit pointer (`gcs` in both `staging` and `flat_parts` layouts, `local`, `s3`, and `azure_blob`), the table destinations `duckdb`, `postgres`, `mysql` and `mssql`, and, experimental, `snowflake` and `redshift`; `table: iceberg` on an object store is experimental too (no repair test uses it). Every other destination refuses at preflight with `CLY-REPAIR-DESTINATION-UNSUPPORTED` naming its destination type; the [support table](#support-by-destination-and-operation) lists them.
- `write_mode: append`, and `append_deduped` on the destinations that repair `append` and list it as a write mode, with no `--dedup` (`overwrite` and `overwrite_deduped` are not repaired in this release).
- Datetime cursors only. The API takes both window bounds, or `--client-side-range` reads each partition to the present.
- A stream with partitions: the partitions the live run has read, in the order of their keys, through every window; the limits of a window count all of its partitions.
- Asynchronous job streams whose creation request sends the window.
- `skip_existing` and `when_changed` on Parquet output only (an object store); a table destination takes them whatever its columns, with a primary key of top-level columns.
- Windows are read one after the other, never in parallel.
- `run.committed` event `repair` metadata and `clyote serve pipeline`-scheduled repairs are not in this release.
- At most 64 open or complete repairs per pipeline.

## JSON output

Field names are stable. A field that has no value is `null`, never left out.

### `repair pipeline --plan --json`

| Field | Type | Meaning |
| --- | --- | --- |
| `pipeline_id` | string | The pipeline. |
| `stream` | string | The stream label: its name, or `namespace/name`. |
| `range` | object | `from` and `to` (RFC 3339, UTC), `from_basis` (`argument` or `start_date`) and `to_basis` (`argument` or `live_cursor`). |
| `start_date` | string or null | The stream's start date as RFC 3339, or `null` when the cursor has no resolvable start. |
| `live_cursor` | string | The live cursor's committed value, as stored. |
| `cursor_field` | string | The stream's cursor field. |
| `step` | object | `value` (ISO 8601) and `basis` (`argument`, `manifest` or `default`). |
| `windows` | integer | The windows of the range at that step. |
| `dedup` | object | `value`, `basis` (`argument`, `primary_key`, `no_primary_key` or `write_mode_append_deduped`) and `primary_key` (a list of paths, or `null`). |
| `count` | object | `basis` (`metadata`, `data` or `source`), `partition_column` (the `dt` source path, or `null` when the stream is not date-partitioned), `partition_is_cursor` (boolean), `partial` (boolean: a limit stopped a `source` count) and `counted_through` (RFC 3339, or `null`). |
| `days` | array | One object per UTC day of the range, oldest first: `day` (`YYYY-MM-DD`), `objects` (committed objects of that day, or `null`), `rows` (committed rows, or `null` when the basis cannot give them), `source_rows`, `would_write`, `would_skip` (integers for a `source` count, otherwise `null`) and `flag` (`empty`, `low` or `null`). |
| `median_rows` | integer or null | The median of `rows` over the days that have rows. |
| `first_day_with_rows` | string or null | The earliest day of the stream with rows, from the same basis. |
| `days_missing_before_first` | integer or null | Days from the start date to `first_day_with_rows`. |
| `rows_before_start_date` | integer or null | Committed rows on days before the start date. |
| `totals` | object | `objects` and `rows` committed in the range, when the basis gives them. |
| `gaps` | array | Each `{ "from": …, "to": …, "days": n }`: a run of consecutive `empty` or `low` days, as a range. |
| `overlapping_repairs` | array | Each `{ "id", "status", "from", "to" }` of the stream's repairs whose range overlaps. |
| `warnings` | array | Each `{ "code", "message" }`, for example `period_replaced` when `dedup` is `replace`. |
| `repair_id` | string or null | The ID of the repair these arguments continue, or `null` when `run` would start a new one. |
| `run_arguments` | object | The exact arguments of `repair`: `pipeline`, `stream`, `from`, `to`, `dedup` (left out for an `append_deduped` stream), `step`, `allow_before_start_date`, and `client_side_range` when the repair needs it. |
| `partitions` | object | Only for a stream with partitions: `known` (the count the manifest's lists give, or `null`), `parents`, `cursor_per_partition`, `asynchronous_job`, `windows_per_partition`, `requests_at_least` (or `null`) and `requests_bounded` (always `false`). |
| `whole_range` | boolean | Only with `--client-side-range`: `true`. |

### `repair pipeline --json`

| Field | Type | Meaning |
| --- | --- | --- |
| `repair_id` | string | The repair. |
| `repair_status` | string | `open` or `complete`, after the run. |
| `ran` | boolean | `false` when the repair was already complete and nothing ran. |
| `run_id` | string or null | The run, or `null` when `ran` is `false`. |
| `run_state` | string or null | `succeeded`, `failed`, `cancelled` or `unknown`, as `clyote run pipeline` reports it. |
| `error_code` | string or null | The run's error code. |
| `stopped_by` | string or null | `range_end`, `deadline`, `window_limit`, `yield`, `failure` or `cancelled`. A limit reached inside a window is a `failure`. |
| `range` | object | `from` and `to`. |
| `dedup` | string | The deduplication: `replace`, `skip_existing`, `when_changed` or `merge`. |
| `step` | string | The step of this run. |
| `done_through` | string | Every window ending at or before this instant is committed. |
| `windows` | object | `committed_this_run`, `committed_total`, `total` and `remaining`. |
| `rows` | object | This run's `written`, `skipped_existing`, `skipped_unchanged`, `outside_range`, `existing_without_key` and `removed` (the rows of a replaced period that the source no longer returned and the window's commit removed from the view; `0` unless `dedup` is `replace`). |
| `checkpoint_outputs` | array | What this run committed window by window, as `clyote run pipeline --json` lists it: objects, or for a database table that a failed run wrote, the rows of each stream. |
| `run_record` | string or null | The URI of the run record. |
| `publication_warnings` | array | As for `clyote run pipeline --json`. |
| `warnings` | array | What the runs warned about, such as partitions a `replace` does not read again. Absent when there is nothing to say. |
| `run_arguments` | object or null | The same arguments again, when windows remain; `null` when the repair is complete. |
| `runs` | integer | With `--max-runs`, the runs this invocation made. |

### `list repairs pipeline --json`

`{ "pipeline_id": …, "active_repair_id": … or null, "repairs": [ … ] }`. Each item of `repairs` has the fields
of a repair entry in [the state contract](repair-state.md#a-repair-entry), except `key` and
`live_cursor_at_creation`, plus `windows_total` (at the latest step) and `active` (whether its run holds the
lease now). `stream` is the stream label.

### `repair pipeline --abandon --json`

`{ "repair_id", "previous_status", "done_through", "windows_committed", "rows_written", "superseded_deleted", "orphan_parts_deleted", "cleanup_failed", "run_id" }`. `superseded_deleted` counts the recorded superseded objects deleted, `orphan_parts_deleted` the staged parts of unfinished windows, and `cleanup_failed` what could not be cleaned up. `run_id` is
always `null`: an abandon is not a run.

## MCP tools

`clyote mcp` offers two tools, with the command's arguments as the tools' arguments:

| Tool | Command | Kind | Needs `--allow-effects` |
| --- | --- | --- | --- |
| `repair` with `plan` | `clyote repair pipeline … --plan --json` | Read-only; Network with `count: source` | No |
| `repair` | `clyote repair pipeline … --json` | Write | Yes |
| `list_repairs` | `clyote list repairs pipeline … --json` | Read-only | No |
| `repair` with `abandon` | `clyote repair pipeline … --abandon ID --json` | Write | Yes |

The command asks a person before every repair that writes or is ended, so `repair` without `plan` requires the MCP confirmation and uses one destructive call: `<pipeline id>:repair_replace:<stream>` for `dedup: replace`, `when_changed` or none, `<pipeline id>:repair:<stream>` for `skip_existing`, and `<pipeline id>:repair_abandon` with `abandon`. See [the MCP guard](../operations/mcp.md#the-guard).

## Diagnostics

| Code | When | What to do |
| --- | --- | --- |
| `CLY-REPAIR-WINDOW-INVALID` | `from` or `to` does not parse, or `from` is not before `to`. | Give two instants, `from` first. |
| `CLY-REPAIR-WINDOW-UNALIGNED` | `from` or `to` cannot be written exactly in the cursor's format. | Use the instants the message names. |
| `CLY-REPAIR-BEFORE-START-DATE` | `from` is before the stream's start date. | Move the start date earlier, or add `--allow-before-start-date`. |
| `CLY-REPAIR-NO-LIVE-CURSOR` | The stream has no committed cursor. | Run the pipeline with `clyote run pipeline`; a repair only fills behind the live cursor. |
| `CLY-REPAIR-TO-AHEAD-OF-CURSOR` | `to` is after the live cursor, or the live cursor moved back (a state reset) below an open repair's `to`. | Use the live cursor as `to`, or abandon the repair. |
| `CLY-REPAIR-STEP-INVALID` | `--step` does not parse, is not positive, is longer than the manifest's step, is not a whole number of the cursor's granularity, would begin a window at an instant the cursor's format cannot write, or cuts more than 100000 windows. | Use the manifest's step or a divisor of it, or a shorter range. |
| `CLY-REPAIR-CURSOR-FORMAT-COARSER` | The cursor's request format is coarser than a format the stream can read, so the end the request sends leaves a tail no request asks for. | Write the cursor in the finest format the stream reads, or drop the finer one. |
| `CLY-REPAIR-BOUND-UNREPRESENTABLE` | `--dedup replace` on a table destination whose cursor column cannot hold a bound of the range or of a window (a `DATE` column and a bound that is not a midnight; a timestamp column narrower than the bound). The message names the column type and the bound. | Use bounds the column holds, or `--dedup skip_existing` or `when_changed`. |
| `CLY-REPAIR-STREAM-NOT-SELECTED` | The pipeline does not select the stream. | Name a stream the pipeline selects. |
| `CLY-REPAIR-CURSOR-UNSUPPORTED` | The stream has no datetime cursor. | Run the pipeline; this stream has no range to repair. |
| `CLY-REPAIR-NO-END-BOUND` | The stream sends no window end to the API (for an asynchronous job, its creation request sends none). | Declare `incremental.end_param` if the API takes one, or add `--client-side-range`. |
| `CLY-REPAIR-NO-START-BOUND` | The stream sends no window start to the API, so every window would read the same data. | Declare the start option (`incremental.start_param` or a request template reading `stream_interval.start_time`), or add `--client-side-range`. |
| `CLY-REPAIR-BOUND-FROM-CONFIG` | A request template reads a configuration key that the cursor's start or end reads. | Send the window through `incremental.start_param` and `end_param`, or `stream_interval`. |
| `CLY-REPAIR-STREAM-UNSUPPORTED` | The stream has a `files` block, switches between a full and an incremental branch, or belongs to a source that is not an API. | Not in this release. |
| `CLY-REPAIR-WRITE-MODE-UNSUPPORTED` | The stream's write mode is not `append` or `append_deduped`. | Run the pipeline. |
| `CLY-REPAIR-DEDUP-REQUIRED` | A repair of an `append` stream names no `--dedup` value where none can be defaulted. | Use `--dedup replace`, `skip_existing` or `when_changed`; `repair pipeline --plan` prints the value to use. |
| `CLY-REPAIR-DEDUP-NOT-APPLICABLE` | Any `--dedup` value on an `append_deduped` stream, whose own rule decides which rows are written. | Leave `--dedup` out. |
| `CLY-REPAIR-DESTINATION-UNSUPPORTED` | The destination cannot take part in a repair: this release repairs `gcs`, `local`, `s3`, `azure_blob`, `duckdb`, `postgres`, `mysql` and `mssql`, and, experimental, `snowflake` and `redshift`. The message names the destination type. | Run the pipeline; this destination is not repaired in this release. |
| `CLY-REPAIR-CURSOR-COLUMN-TYPE` | `--dedup replace` on a table destination whose cursor column is not a date or a timestamp. | Use `--dedup skip_existing` or `--dedup when_changed` on a stream with a primary key, or declare the cursor column as a date or a timestamp. |
| `CLY-REPAIR-KEY-COLUMN` | `--dedup skip_existing` or `when_changed` on a table destination where a primary key path is not a top-level column of the destination's schema. | Use `--dedup replace`, or declare each key path as a top-level column. |
| `CLY-REPAIR-COUNT-UNSUPPORTED` | `plan --count source` with `skip_existing` or `when_changed` on a table destination. | Use `--count metadata` or `--count data`, or `--dedup replace`. |
| `CLY-REPAIR-DEDUP-REQUIRES-KEY` | `skip_existing` or `when_changed`, or a repair of an `append_deduped` stream, on a stream without a primary key. | Use `--dedup replace`, or declare the key in the manifest. |
| `CLY-REPAIR-DEDUP-FORMAT-UNSUPPORTED` | `skip_existing` or `when_changed` on non-Parquet output. | Use `--dedup replace`. |
| `CLY-REPAIR-IDENTITY-MISMATCH` | The documents give another output identity than the committed view, or an open repair's. | Restore the documents the view was written with, or abandon the repair. |
| `CLY-REPAIR-OVERLAP` | The range overlaps an open repair of the same stream. | Continue that repair, or abandon it. |
| `CLY-REPAIR-LIMIT` | The pipeline has 64 open or complete repairs. | Abandon complete repairs. |
| `CLY-REPAIR-DEDUP-MEMORY` | The keys of a folder do not fit in the memory budget. The message names the folder. | Raise `--memory-limit-bytes`, or repair that folder's range with `--dedup replace`. |
| `CLY-REPAIR-DEDUP-READ` | The committed rows of a folder could not be read for deduplication, so nothing of the window was committed. | Run the repair again once storage is readable. |
| `CLY-REPAIR-REPLACE-MEMORY` | `--dedup replace` on an object store: the objects that hold rows of a window's period do not fit the memory budget to be rewritten without them. Nothing was committed or deleted. | Raise `--memory-limit-bytes`, or use a shorter `--step`. |
| `CLY-REPAIR-PARTITION-STATE-FULL` | `--dedup replace` on a stream with a cursor for each partition whose saved position is full, so it may have dropped partitions. | Use `--dedup skip_existing` or `when_changed`, with a primary key. Abandon an open replacing repair first. |
| `CLY-REPAIR-REPLACE-ADDED-CURSOR` | `--dedup replace` on a date partitioned stream whose `add_fields` writes the cursor, without `transform_before_filtering: true`. | Use `--dedup skip_existing` or `when_changed`, with a primary key. The setting allows `replace`, but changes the output identity: set it in a Pipeline with a new id and destination. |
| `CLY-REPAIR-REPLACE-IGNORED` | `--dedup replace`: a partition or parent answered with an ignored error that is not a 404 or a 410. Nothing of the window was committed or deleted. | Run the repair again when the source answers, or use `--dedup skip_existing` or `when_changed`. If a partition or parent never answers, leave it out of the stream's list: `replace` then deletes its rows of the period. |
| `CLY-REPAIR-REPLACE-READ` | `--dedup replace` on an object store: the objects that hold rows of a window's period could not be read. Nothing was committed or deleted. | Run the repair again once storage is readable. |
| `CLY-REPAIR-CURSOR-MISSING` | A row of the window has no cursor value. | Fix the manifest's cursor field; nothing of the window was committed. |
| `CLY-REPAIR-NOT-FOUND` | `abandon` names no repair of the pipeline. | Check the ID with `clyote list repairs pipeline`. |
| `CLY-REPAIR-RUNNING` | `abandon` names a repair whose run holds the lease. | Cancel the run, or wait for it. |

Run outcome codes (`pipeline_active`, `commit_outcome_unknown`, `lease_lost` and the others) keep their meaning.
See [Delivery guarantees](delivery-guarantees.md).
