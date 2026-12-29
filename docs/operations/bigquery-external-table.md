# Read the tables of a `gcs` destination with BigQuery

A `gcs` destination writes each committed table to a stable prefix, `<prefix>/data/raw/<source>/<table>/`, so a BigQuery external table can read it without Iceberg. This page records the setup. The design and the live proof of 2026-11-20 are in the [architecture note](../architecture/bigquery-readable-raw-layout-2026-11-20.md).

## What a reader gets

- After the commit pointer moves, Clyote copies the committed objects to `<prefix>/data/<raw_path>/<raw_name>/<UTC start of the run>-<run id>-<number>.<ext>`. With `date_partitioning` the files sit under `dt=YYYY-MM-DD/`.
- Without `raw_path`, a field of the Pipeline's `output`, the folder is `<prefix>/data/raw/<source>/<raw_name>/`, with `source.alias` or the name of the source for `<source>`; a table published before 0.1.4 keeps the pipeline ID. `raw_name` is a field of the stream entry and defaults to the stream name.
- The table of a `transform` stage is in `<prefix>/data/transformed/<source>/<table>/`, of an `enrich` stage in `<prefix>/data/enriched/<source>/<table>/`; [Where the files are](../reference/destinations/local.md#where-the-files-are) says when it is in `<stage id>/` below it.
- With `empty_part: true` and `format: parquet`, a stream that commits an empty view still has one zero-row Parquet part, so an external table always matches a file.
- A destination with `table: iceberg` writes no such files; see the [Iceberg destination](../compatibility/iceberg-destination.md).

## The table

A plain table over every part of one stream:

```sql
CREATE OR REPLACE EXTERNAL TABLE `PROJECT.DATASET.TABLE`
OPTIONS (format = 'PARQUET',
         uris = ['gs://BUCKET/PREFIX/data/RAW_PATH/RAW_NAME/*']);
```

With `date_partitioning`, a Hive-partitioned table that prunes by day:

```sql
CREATE OR REPLACE EXTERNAL TABLE `PROJECT.DATASET.TABLE_BY_DAY`
WITH PARTITION COLUMNS (dt DATE)
OPTIONS (format = 'PARQUET',
         uris = ['gs://BUCKET/PREFIX/data/RAW_PATH/RAW_NAME/*'],
         hive_partition_uri_prefix = 'gs://BUCKET/PREFIX/data/RAW_PATH/RAW_NAME',
         require_hive_partition_filter = true);
```

Parquet carries its own schema, and BigQuery reads the schema of one file. After an additive schema change of the stream, recreate the table or declare the schema.

## Read the committed view

The files under `data/` are the committed view, but the commit pointer, not the prefix, is the authority.

- A reader that globs `data/` during publication can see a partial copy.
- During an `overwrite`, Clyote copies the new parts before it removes the superseded ones, so a reader can see both generations until the removal completes. A stopped copy leaves that state until a later successful run publishes the view again.
- A table whose publication record is gone (after `reset state pipeline --start-over`, or records deleted by hand) is not published into a folder that still holds parts: the run reports `published_name_taken` and replaces nothing there. Move the folder away; the next run publishes the whole table.
- The `data/` prefix trails the pointer. A run that succeeded can have a copy pending: the run logs `clyote_flat_parts_publication_pending` and adds an entry to `publication_warnings` in its result.
- The control columns `_clyote_extracted_at`, `_clyote_generation_id` and `_clyote_raw_id` are in the files. To read one version of each record, order by the cursor field first, then `_clyote_extracted_at`.

A table that must never show a partial view is an [Iceberg table](../compatibility/iceberg-destination.md): the snapshot is the commit.
