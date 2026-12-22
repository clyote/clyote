# Personal data

What Clyote does with personal data that passes through it, and what is left to you. Laws such as the GDPR (European Union), the LGPD (Brazil) and the CCPA (California) ask you to collect less, to know where the data is and to erase it. This page says what Clyote gives you for each. No tool makes an organization compliant, and this is not legal advice: why you hold the data, for how long, and how you answer the people it is about are yours to decide.

## Who sees the data

Clyote runs on your machine or in your cloud account. The project receives no data, rows or telemetry from it. Data goes to:

| Where | What |
|---|---|
| Your destination | The rows, the raw files, the state and the run records |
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

Every other field stays in the raw table, because `_clyote_record_json` holds the whole record. Mask it in a transform stage, and restrict who can read the raw tables.

## Erase it

**In a database or warehouse destination**, delete the person's rows with SQL in every table that holds them, the tables of the stages included. Delete them at the source first, or the next full load brings them back.

**In files** (local directory, GCS, S3, Azure), Clyote has no command that erases one person's rows. A run with `write_mode: overwrite` leaves them out of what readers see, but the earlier version of the table stays in the storage, because the run history refers to it, and `clyote ops clean` keeps it. Do not delete those objects by hand: the history would refer to files that are gone. To erase them, give the Pipeline a new, empty location, load it again from a source that no longer holds the person, and delete the whole old location, with its object versions and soft-deleted objects.

Also look at:

| Where | What it holds | How it goes |
|---|---|---|
| Files of `clyote export --out` | Rows | Delete the files |
| Recordings of `sample --record` and `check --record` | The records the source returned | Delete the folder, and its copies in git |
| Raw files a `files` stream landed | The files | `clyote ops clean --files`, once no committed row names them |
| Cached model answers | What the model wrote about a row, such as a summary | Delete `_clyote/control/enrich/shared/cache/` in the destination, or the `.enrich-paid-*` folder beside a local one. The next run pays for those answers again. `clyote ops clean --cache` is not enough: it removes only the answers of `analysis` fields that no Pipeline you name uses, stored more than 30 days ago (`--retention-days`). Transcripts, summaries, sentiment, labels, structured answers and the fields in use stay |
| Requests of an enrich stage with `mode: batch` | The whole text sent to the model, and the answers | Delete `_clyote/control/enrich/<pipeline>/batch/input/` and `output/` when no job is open. Clyote never removes them |
| Taxonomy drafts | Short texts copied from real rows as examples | Read a draft before you commit it, and take the examples out |
| Objects of a BigQuery load with `staging_method: load_job` | Rows | A lifecycle rule on the bucket: see [the BigQuery migration page](bigquery-migration.md) |
| Staging tables that a crash left in a database | Rows | Drop them: each destination page names its own |
| The audit log of `clyote mcp` | No rows, but the text of each `query`, with the values typed in it | Delete the file |
| Row events, Iceberg snapshots, flat parts | Keys or rows | By the rules of the topic, `clyote ops iceberg`, and `clyote ops flat-parts --prune` |
| The temporary folder of a run that was killed | Rows, readable only by the account that ran it | Delete the `clyote-spool-*` and `clyote-dedup-*` folders in the temporary directory |

Logs and backups of the systems around Clyote are yours to follow.

## Records of processing

`clyote status` and `clyote list runs` say what ran, when, from which Pipeline and how many rows. The Pipeline files say which fields are read and where they go. Keep both, with the audit log of `clyote mcp --audit-log` when an agent is in use.
