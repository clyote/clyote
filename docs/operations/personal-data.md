# Personal data

What Clyote does with personal data that passes through it, and what is left to you. It helps with rules such as the GDPR (European Union), the LGPD (Brazil) and the state privacy laws of the United States, among them the CCPA of California. No tool makes an organization compliant, and this page is not legal advice: why you hold the data, for how long, and how you answer the people it is about are yours to decide.

## Who sees the data

Clyote runs on your machine or in your cloud account. The project receives no data, rows or telemetry from it. Data goes to:

| Where | What |
|---|---|
| Your destination | The rows, the raw files, the state and the run records |
| The API or database you read | The requests of the manifest |
| A model provider | Only with an `enrich` stage: the fields of its input. [`allow_input`](enrich.md#sending-less-to-the-model-allow_input) narrows them |
| The model of an AI agent | Only with `clyote mcp`: the rows that `sample`, `query` and `export` return to it |
| Your OpenTelemetry collector | Only when you set one: counts, times, names and codes, with no rows, prompts or model answers |

`location` of a `vertex` model and the region of your bucket or database say where that data is processed.

## Collect less

- **Do not read it.** Leave a stream out of the Pipeline. For a database source, `columns` lists the columns to read.
- **Do not send it to a model.** Use `allow_input`, or a transform stage that [masks the text first](enrich.md#sending-less-to-the-model-allow_input).
- **Limit who reads it.** Access is that of your bucket, directory or database. Encryption at rest is theirs too.

A field of an API record cannot be left out before it is written: `_clyote_record_json` holds the whole record. Mask it in a transform stage, and restrict who can read the raw tables.

## Erase it

**In a database destination** (PostgreSQL, MySQL, SQL Server, BigQuery), delete the person's rows with SQL in every table that holds them, the tables of the stages included. Delete them at the source first, or the next full load brings them back.

**In files** (local directory, GCS, S3, Azure), Clyote has no command that erases one person's rows. A run with `write_mode: overwrite` leaves them out of what readers see, but the earlier version of the table stays in the storage, because the run history refers to it, and `clyote ops clean` keeps it. Do not delete those objects by hand: the history would refer to files that are gone. To erase them, give the Pipeline a new, empty location, load it again from a source that no longer holds the person, and delete the whole old location, with its object versions and soft-deleted objects.

Also look at:

- the plain files that `clyote export --out` wrote, and the answers that `clyote sample --record` kept;
- the cached model answers: `clyote ops clean --cache`;
- the logs and backups of the systems around Clyote.

## Records of processing

`clyote status` and `clyote list runs` say what ran, when, from which Pipeline and how many rows. The Pipeline files say which fields are read and where they go. Keep both, with the audit log of `clyote mcp --audit-log` when an agent is in use.
