# Data-quality checks

> [!NOTE]
> **Experimental.** The four quality checks, the `quality` block and the result fields may change in a later release. They are tested against the local directory and the Cloud Storage emulator of the regression battery, and against the core's unit tests. Other destinations see the same core code path and have no check-specific test of their own.

A stream can declare checks on what a run is about to commit. Clyote evaluates them in the core, before it publishes, so they behave the same for every destination. A check that fails either stops the commit or is recorded and lets the commit go on.

## Declare the checks

A stream selection of a Pipeline takes a `quality` block:

```yaml
extract:
  streams:
    - name: orders
      sync_mode: incremental
      quality:
        min_records:
          count: 100
          on_fail: warn
        not_null:
          fields:
            - id
            - /customer/email
        freshness:
          field: updated_at
          max_age: PT6H
        valid_records:
          max_invalid_ratio: 0.01
```

A manifest stream takes the same block as a default for every Pipeline that selects it. A check that the Pipeline declares replaces the manifest's check of the same name, as a whole: `on_fail` is not merged. The two schemas, `schemas/clyote-pipeline.schema.json` and `schemas/clyote-manifest.schema.json`, describe the block. A malformed block is refused by `clyote validate` with `CLY-QUALITY-CONFIG-INVALID`, and its path names the field.

| Check | Settings | Passes when |
| --- | --- | --- |
| `min_records` | `count`: a whole number from 1 to 1000000000000 | The commit unit holds at least `count` records. |
| `not_null` | `fields`: 1 to 32 field paths, each listed once | No record leaves any listed field null or absent. |
| `freshness` | `field`: one field path. `max_age`: an ISO 8601 duration from `PT1S` to `P3660D`, with no months or years | The newest value of `field` in the commit unit is at most `max_age` older than the start of the run. A value more than 5 minutes after the start of the run is not counted (see below). |
| `valid_records` | `max_invalid_ratio`: a number from 0 to 1, `0` unless given. `valid_records: {}` is the short form | At most `max_invalid_ratio` of the records of the commit unit are invalid (see [Valid records](#valid-records)). |

Every check also takes `on_fail`:

- `fail` (the default) stops the commit. The previous committed result and the cursor stay as they were. The run reports and records `CLY-QUALITY-CHECK-FAILED`.
- `warn` records the failure in the results and lets the commit go on.

A block declares at least one check and no other key.

### Valid records

`valid_records` judges the records against the stream's declared `schema`, the validation a run counts in the [schema validation](../operations/run-status-and-logs.md#schema-validation-of-a-run) of the stream. A record is invalid when it does not match the declared schema (the source observation) or when the mapper wrote a value of it as null because its column cannot hold it (another JSON type, or a text that is not the date or time the column declares). A value of another JSON type is one the schema rejects, so such a record is normally counted by both; the check takes the larger of the two counts as the invalid records, so it never counts one record twice. The ratio is the invalid records over the records the unit was judged on: those the destination received, or those the schema examined when more (a pipeline filter drops records after they are examined).

```yaml
extract:
  streams:
    - name: orders
      quality:
        valid_records: {}                # no record may be invalid
    - name: events
      quality:
        valid_records:
          max_invalid_ratio: 0.01        # up to 1 % of the unit's records
          on_fail: warn
```

Without the check a run that finds a type that changed (a number sent as text, for example) still succeeds and writes a null in the typed column, and only the counts of the run's result, the `clyote_schema_validation` event and the metrics show it. With the check a unit above the ratio stops before its commit, with `CLY-QUALITY-VALID-RECORDS-FAILED`, and the cursor stays. The check reads counters the run keeps, so it adds no per-record work. A stream with no declared schema has nothing to match: its records never mismatch, and only the values the mapper wrote as null count: those that are not of the declared type or not a date, and those already null in the source. A value written as null for [another reason](../operations/run-status-and-logs.md#which-values-became-null-and-why) is reported and does not make a record invalid. A run resumed from a continuation carries the source observations of the earlier attempt but not its values written as null.

### Native sources refuse a quality block

The native sources, the registered source families with their own document format and no manifest (`kind: files` is one), do not take quality checks. A `quality` block on a stream of one of them is refused with `CLY-QUALITY-SOURCE-UNSUPPORTED`, at validation. Those sources build their plan outside the loader step that binds a check to a stream, so a block there would never run, and refusing it is plainer than ignoring it. Declare checks on streams of a manifest source (`kind: manifest`).

### Field paths

A field path is a column name (`id`) or a JSON Pointer that starts with `/` (`/customer/id`, with `~1` for a slash and `~0` for a tilde in a name). A path has at most 256 bytes and 8 segments. The first segment names a column of the record as the source hands it over, before Clyote adds the [metadata columns](output-contract.md). Later segments descend into an object, and into the JSON text of a column that holds an object as text. When no column answers the path, Clyote looks in the record's `_clyote_record_json` payload, where the fields that the stream's schema does not declare are kept. A field that no step finds counts as null.

`freshness` reads RFC 3339 text, a date and time with no offset (read as UTC), or a date alone (read as the start of that day in UTC). A value in another form is unreadable: it is counted in `unreadable_values` of the result and is never the newest. A value more than 5 minutes after the start of the run is taken for a clock error: it is counted in `future_values` of the result and is never the newest, so one such value neither passes stale data nor hides it. The 5 minutes are the allowance for the skew between the clock of the source and the clock of the run. A unit with no readable value, or only values later than the allowance, fails the check.

## What a check judges: the commit unit

The checks judge the records of one commit unit:

- A run that commits once has one unit: all the records of the run.
- With `commit_granularity: often`, a unit can also end between two pages of a stream marked `oldest_first`. Where such a source proves not to be, the run puts the cursor back without judging: a database takes the rows it holds with it, and they are judged in the next unit ([When a run commits](delivery-guarantees.md#when-a-run-commits)).
- With `commit_granularity: window` (micro-batches or windows), each checkpoint ends a unit, and the records read after the last checkpoint are one more. Every unit is checked on its own: `min_records.count` is the least records of each window, not of the run, and the result names the unit (`unit`, from 1). A failed unit stops before its own checkpoint. Checkpoints that earlier units of the run already committed stay committed, as the [delivery guarantees](delivery-guarantees.md) describe. On a destination that commits windows only with the run, such as BigQuery, nothing of the run commits. A Pipeline with checks that does not write `commit_granularity` commits once, at the end, into PostgreSQL, MySQL and SQL Server, and for `append_deduped`.
- A run that reads no new record has zero records in its unit. An incremental stream with `min_records` or `freshness` that fail on zero records therefore fails a run that finds nothing new. Use `on_fail: warn` for a check that should not stop a quiet period.
- A full refresh with `overwrite` that reads zero records fails `min_records` with `CLY-QUALITY-MIN-RECORDS-FAILED` and ends with `CLY-QUALITY-CHECK-FAILED`. It does so before the destination's own refusal of an empty overwrite (`reject_empty_overwrite`, `CLY-EXECUTION-EMPTY-OVERWRITE-REJECTED`), so the quality code is the one the run reports.

A stream read as a stream (a `streaming` block, see [Streaming HTTP sources](../streaming-sources.md)) is checked per micro-batch. Each micro-batch is committed as one normal run, so it is one commit unit: `min_records.count` is the least records of each batch, and a batch that fails stops before it commits, with the position of the last committed batch left as it was. Batches committed earlier stay committed. A run that finds no new event, such as the one that follows the last batch of a stream that has ended, has zero records and does not pass `min_records` or `freshness`; use `on_fail: warn` where a quiet stream is normal. Each micro-batch writes its own `clyote_quality_checks` event. A [webhook stream](streaming-webhooks.md) commits its micro-batches the same way, so a batch that fails a check is a batch that did not commit, and its senders get the retryable answer and post again. The end-to-end tests cover a failed and a warned micro-batch of a streaming HTTP source on the local destination; the webhook form has no test of its own for this.

Only a committed extraction runs under the checks. The commands that read without committing (`clyote run pipeline --sample --all-records`, `clyote list streams pipeline`, `clyote run pipeline --sample` and `clyote check pipeline`) do not evaluate them.

A [sample](cli.md#samples) (`run pipeline --sample`) evaluates them and reports the results, and a failed check never stops
it: a few pages of old rows fail `min_records` and `freshness` by nature.

## Memory

A check keeps counters, never records. Per checked stream the state is a record count, one null count per `not_null` field, the newest timestamp and a count of unreadable values: its size does not depend on the number of records. A page is counted and passed on unchanged. A source that offers columnar pages to the destination is asked to send records for a checked stream, so that every row is counted; the rows are the same. The results of a run are capped at 200 entries: past that, passing results are counted in `truncated`, and every warning and failure is kept.

## Results

Each check of each unit gives one result:

| Field | Meaning |
| --- | --- |
| `stream` | The stream key. |
| `check` | `min_records`, `not_null`, `freshness` or `valid_records`. |
| `unit` | The commit unit of the stream in this run, from 1. |
| `status` | `pass`, `warn` or `fail`. |
| `on_fail` | The setting of the check. |
| `code` | For a result that is not `pass`: `CLY-QUALITY-MIN-RECORDS-FAILED`, `CLY-QUALITY-NOT-NULL-FAILED`, `CLY-QUALITY-FRESHNESS-FAILED` or `CLY-QUALITY-VALID-RECORDS-FAILED`. |
| `observed` | What the unit held: the count, the null count of each field, or the newest value and its age in seconds, with the counts of unreadable values and of values later than the allowance, or for `valid_records` the records examined, those that did not match, the rows with a value written as null, the invalid records and their ratio. |
| `expected` | The setting the check judged against. |

They appear in four places:

- **The run result.** `clyote run pipeline --json` carries them as `quality` for a run that committed, a warning included. The text output prints one line per result that did not pass and the count of those that passed.
- **The event.** Every run that evaluated checks writes one `clyote_quality_checks` event with the same results, at severity `ERROR` for a failure, `WARNING` for a warning and `INFO` otherwise. It is the place to read the results of a run that a check stopped. The event holds counts, field paths and timestamps, never a record or a value of a record.
- **The control store.** A run records `CLY-QUALITY-CHECK-FAILED` as its terminal error code when a check stops publication. The object-store commit path stores the check results next to the run record at `quality/<pipeline>/<run>/<attempt>.json` with outcome `committed` or `stopped`. The shared table execution path also attempts to store a `stopped` report. The result write is best effort. Where a destination cannot store the report, read the run result and the `clyote_quality_checks` event.
- **`clyote show run`.** The status of one run adds a `quality` object: `configured`, the checks of the Pipeline as they are now, and `result`, the record the run kept.

`clyote show pipeline <pipeline>` lists the configured checks of each stream, with the manifest defaults applied, as `quality` in `--json` and under `quality <stream>:` in text (one line for each stream through a pipe).

## Diagnostics

The family is `CLY-QUALITY-*`. The [diagnostic reference](diagnostics.md#quality) lists each code with its meaning and its action.

| Code | When |
| --- | --- |
| `CLY-QUALITY-CONFIG-INVALID` | The `quality` block is malformed. Found by `clyote validate` and at load. |
| `CLY-QUALITY-CHECK-FAILED` | A check with `on_fail: fail` did not pass, so the run did not commit. The run's diagnostics name the failed checks. |
| `CLY-QUALITY-MIN-RECORDS-FAILED` | A unit held fewer records than `min_records.count`. |
| `CLY-QUALITY-NOT-NULL-FAILED` | A record left a `not_null` field null or absent. |
| `CLY-QUALITY-SOURCE-UNSUPPORTED` | A stream of a source with its own document format declares a `quality` block. |
| `CLY-QUALITY-FRESHNESS-FAILED` | The newest value is older than `max_age`, or the unit has no readable timestamp. |
| `CLY-QUALITY-VALID-RECORDS-FAILED` | The invalid records of a unit are above `max_invalid_ratio` of the records it was judged on. |

A run that a check stopped exits with code 3. The run reports and records `CLY-QUALITY-CHECK-FAILED`. The specific failed checks appear in the error output and in the `clyote_quality_checks` event.

## Limits

- Checks read records, not the destination: they do not compare the destination's rows with the source, and they do not see rows that a destination changes after it receives them (for example a deduplicated view).
