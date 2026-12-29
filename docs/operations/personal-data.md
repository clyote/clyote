# Personal data

What Clyote does with personal data that passes through it, and what is left to you. Laws such as the GDPR (European Union), the LGPD (Brazil) and the CCPA (California) ask you to collect less, to know where the data is and to erase it. This page says what Clyote gives you for each. No tool makes an organization compliant, and this is not legal advice: why you hold the data, for how long, and how you answer the people it is about are yours to decide.

## Who sees the data

Clyote runs on your machine or in your cloud account. The project receives no data, rows or telemetry from it. Data goes to:

| Where | What |
|---|---|
| Your destination | The rows, the raw files, the state and the run records |
| A sample folder of this machine | Raw rows, only when you take a [sample](#samples) |
| The API or database you read | The requests of the manifest |
| A model provider | Only with an `enrich` stage: the text of `from` and every column that `metadata` or a prompt template names. [`allow_input`](enrich.md#sending-less-to-the-model-allow_input) narrows them |
| The model of an AI agent | Only with `clyote mcp`: the rows that `sample`, `query` and `export` return to it |
| Your OpenTelemetry collector | Only when you set one: counts, times, names and codes, with no rows, prompts or model answers. One name is yours: `file_key` is what `files.filename` renders, so build it from an id and not from a person's name |

`location` of a `vertex` model and the region of your bucket or database say where that data is processed.

## Collect less

- **Do not read it.** Leave a stream out of the Pipeline. For a database source, `columns` lists the columns to read.
- **Do not write it.** For an API, `transformations.remove_fields` in the [manifest](../reference/clyote-manifest.md) takes a field out of the record before anything is written, `_clyote_record_json` included.
- **Do not send it to a model.** Use `allow_input`, or a transform stage that [masks the text first](enrich.md#sending-less-to-the-model-allow_input).
- **Limit who reads it.** Access is that of your bucket, directory or database. Encryption at rest is theirs too. In a local directory, Clyote creates files with the permissions your `umask` gives: `umask 077` keeps them from the other accounts of the machine.

Every other field stays in the raw table, because `_clyote_record_json` holds the whole record. A transform
stage reads rows that are already written. To keep a value out of them, use
[`protect`](#protect-a-field-before-it-is-written).

## Samples

`clyote run pipeline --sample` keeps raw rows on the machine that runs it, in `.clyote/samples/` of the project, or
`samples/` of `~/.clyote` ([where](../reference/cli.md#where-a-sample-is-kept)). `protect` applies to them.

- The folders are for your account alone. Other programs that run as you can read them, and an AI agent with
  `clyote mcp` can ask them with `query`.
- After 7 days (`sample.keep_days`) a sample is not read any more. **It stays on disk until a later `run`
  deletes it** ([which run](../reference/cli.md#where-a-sample-is-kept)); nothing runs in the background.
  `clyote remove sample pipeline` deletes it now.
- A backup of the project takes the folder along, and so does an image built with `COPY .`. Leave
  `.clyote/samples` out of both, for example with a line in `.dockerignore`. The folder's own `.gitignore`
  keeps it out of git.

## Protect a field before it is written

`protect` on a stream removes a field, or replaces its value with a keyed hash, as each record is read. The original value then reaches no table, file, raw copy, `_clyote_record_json`, sample, export, log or state. An answer that refuses a request may quote such a value, so with `protect` the [`error_message`](../reference/clyote-manifest.md#the-message-of-a-rule) of a manifest's retry rule is not shown when it reads the response; one that is constant text is.

```yaml
api_version: clyote/v1
kind: pipeline
id: customers

extract:
  source:
    manifest: crm
    secrets:
      token: env:CRM_TOKEN
  destination:
    manifest: local
    config:
      format: parquet
  streams:
    - name: customers
      sync_mode: full_refresh
      protect:
        email: hash
        address.street: drop
  output:
    write_mode: overwrite
    protect_key: env:CUSTOMERS_HASH_KEY
```

- A path is names joined by dots, as the source sends them. An array on the way applies to each element. A `files` source writes a nested value as one text column, so protect the whole column. A column whose name holds a dot must be declared in the source's `columns`.
- A DuckDB or SQL Server source also gives an object as text, even where the stream's schema says `object`: protect the whole column. A path with a dot that is not a column's whole name draws `CLY-PROTECT-FIELD-IN-TEXT` from `validate`, `run pipeline --plan` and `sample`, and the first value of such a column that is not null stops a run.
- `drop` removes the field. A field of the primary key cannot be dropped.
- `hash` writes HMAC-SHA-256 of the value as 64 hexadecimal digits. `output.protect_key` is a secret reference, never the key itself. The key holds at least 32 bytes: `openssl rand -base64 32` makes one.

`clyote validate`, `clyote run pipeline --plan`, `clyote show pipeline` and `clyote run pipeline --sample` print a `Protected:` line for each stream. Before the first run, check it and read a sample: `clyote run pipeline --sample` shows rows as a run writes them, and needs the key.

### What a hash does not hide

A keyed hash is pseudonymization. Equal values give equal hashes, in every stream and Pipeline that uses the key, so joins still work and rows about one person still link. **Whoever has the key can test guesses:** hash a known email address and look for it. Keep the key away from the people who read the data.

The same hash needs the same text. Upper and lower case differ. A number is hashed as its plain decimal spelling, so the number `10.50` and the text `"10.5"` give one hash, and the text `"10.50"` another. A date or a binary value is hashed as the source writes it. In a CSV or JSON file a hashed column is hashed as the file writes it, so `+5511999990000` keeps its `+` and a long identifier keeps every digit. Excel keeps 15 digits of a number: store identifiers as text there.

### Change `protect` later

`protect` changes nothing already written. Old rows, old versions of a table and the run history keep what they held.

A change to `protect` on a stream with written rows is refused with `CLY-PROTECT-CHANGED`, except in these two cases:

- A run with `write_mode: overwrite` or `overwrite_deduped` into files replaces the rows. Earlier versions of the table keep the original values.
- After `clyote reset state pipeline <pipeline>.<stream>`, a run into files takes the change in any write mode. The rows written before keep the original values.

A run that changed `protect` may have written rows before it failed. Until a run commits, the stream takes only the same `protect`, an overwrite into files, or a change made after another reset.

Know these before you rely on the refusal:

- **A table destination is not checked after a reset.** The run goes on without a warning, and the old originals stay beside the new rows. Empty the table first.
- **A reset with `append_deduped` can double rows.** If the primary key is newly hashed, or hashed under another key, the new rows do not match the old ones and both stay.
- **ClickHouse, Kafka, Pub/Sub and Google Sheets destinations keep no record of `protect`.** A later change is not detected there. `clyote validate` says so.
- **A new key** hashes the same value differently, so old and new rows no longer join. The first run warns with `CLY-PROTECT-KEY-CHANGED`. It is refused where rows are matched on a hashed primary key. In `append` mode, a database stream with a date cursor writes the rows at the last cursor instant once more.

### What `protect` refuses and does not cover

`clyote validate` refuses a protected field that something else reads or keeps, such as a cursor, date partitioning, a filter, an added field, the paginator or a quality check, and names that use. A view and a `transform` or `enrich` stage cannot protect: add `protect` to the Pipeline that writes the rows. Streams that share one `output.schema` must not lose or retype a column another one keeps. `clyote run pipeline --sample --record` and `clyote check pipeline --record` refuse a Pipeline with `protect`, because a recording keeps what the source sent.

A child stream keeps a digest of each partition value in its state, and `partition_retry` keeps the value itself. `clyote validate` refuses a protected field with the name of the partition field or of the parent key. It cannot tell when a record holds the same value under another name, so do not protect a field that partitions its stream.

With change capture on PostgreSQL, a change logged before a column was dropped still holds the column, and a protected stream stops. List the columns to read with the stream's [`columns`](../reference/sources/postgres.md#column-selection), or reset the stream.

A protected field that is not there does not always stop a run:

- For a database table, a column that is missing or renamed stops the run.
- For an API or a file, a run where no record had the field warns with `CLY-PROTECT-FIELD-UNSEEN`. Check the spelling: if the source renamed the field, its value is not protected.

Not covered:

- What is inside a file that a run lands as it is.
- `clyote create source`, `clyote detect pagination source` and `clyote detect schema source`, which read an API with no Pipeline. What they write keeps field names and types, not values.

## Erase it

**In a database or warehouse destination**, delete the person's rows with SQL in every table that holds them, the tables of the stages included. Delete them at the source first, or the next full load brings them back.

**In files** (local directory, GCS, S3, Azure), Clyote has no command that erases one person's rows. A run with `write_mode: overwrite` leaves them out of what readers see, but the earlier version of the table stays in the storage, because the run history refers to it, and `clyote ops clean pipeline` keeps it. Do not delete those objects by hand: the history would refer to files that are gone. To erase them, give the Pipeline a new, empty location, load it again from a source that no longer holds the person, and delete the whole old location, with its object versions and soft-deleted objects. The tables under `data/` of a `gcs`, `local`, `s3` or `azure_blob` destination are a second copy of the rows: they go with the location.

Also look at:

| Where | What it holds | How it goes |
|---|---|---|
| Files of `clyote export pipeline --out` | Rows | Delete the files |
| The folder of `run pipeline --sample --record` or `check pipeline --record` | The records the source returned | Delete the folder, and its copies in git |
| The sample folders of `run pipeline --sample` | Rows | `clyote remove sample pipeline NAME`, `source ID` or `--all`, on each machine that took one |
| Raw files a `files` stream landed | The files | `clyote ops clean pipeline --files`, once no committed row names them |
| Cached model answers | What the model wrote about a row, such as a summary | Delete `_clyote/control/enrich/shared/cache/` in the destination, or the `.enrich-paid-*` folder beside a local one. With a `control` block, delete it in the place the block names (in PostgreSQL, the rows of `clyote_control_objects` whose `path` holds `enrich/shared/cache/`), and in the destination too, for the answers stored there before the Pipeline took the block. The next run pays for those answers again. `clyote ops clean pipeline --cache` is not enough: it removes only the answers of `analysis` fields that no Pipeline you name uses, stored more than 30 days ago (`--retention-days`). Transcripts, summaries, sentiment, labels, structured answers and the fields in use stay |
| Requests of an enrich stage with `mode: batch` | The whole text sent to the model, and the answers | Delete `_clyote/control/enrich/<pipeline>/batch/input/` and `output/` when no job is open. Clyote never removes them |
| Taxonomy drafts | Short texts copied from real rows as examples | Read a draft before you commit it, and take the examples out |
| Objects of a BigQuery load with `staging_method: load_job` | Rows | A lifecycle rule on the bucket: see [the BigQuery setup page](bigquery-setup.md) |
| Staging tables that a crash left in a database | Rows | Drop them: each destination page names its own |
| The audit log of `clyote mcp` | No rows, but the text of each `query`, with the values typed in it | Delete the file |
| Row events, Iceberg snapshots, the tables under `data/` | Keys or rows | By the rules of the topic, `clyote ops expire snapshots pipeline`, and, on `gcs` only, `clyote ops publish files pipeline --prune` |
| The temporary folder of a run that was killed | Rows, readable only by the account that ran it | Delete the `clyote-spool-*` and `clyote-dedup-*` folders in the temporary directory |

Logs and backups of the systems around Clyote are yours to follow.

## Records of processing

`clyote status pipeline` and `clyote list runs pipeline` say what ran, when, from which Pipeline and how many rows. The Pipeline files say which fields are read and where they go. Keep both, with the audit log of `clyote mcp --audit-log` when an agent is in use.
