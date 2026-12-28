# Local directory destination

Writes the same objects and commit pointer as `gcs` to a directory on the machine that runs Clyote. The quickstart uses it.

## At a glance

| Fact | local |
|---|---|
| Evidence | Tested. |
| Stability | Stable |
| Cargo feature | `localfs` (default build) |
| Full refresh write modes | `append`, `overwrite`, `overwrite_deduped` |
| Incremental write modes | `append`, `append_deduped` |
| Deduplication | Yes. Same as `gcs`: by the primary key of the stream, in the Clyote process. |
| Formats | `parquet`, `avro`, `csv`, `orc`, `jsonl` |
| How a commit becomes visible | Pointer. Same protocol as `gcs` on a directory: one conditional write of the commit pointer makes the objects and the cursor visible together. |
| Schema drift | typed columns: yes; additive: `apply`, `refuse`; removal: `keep`, `refuse`; widening: `refuse`, `apply`. See [schema drift](../schema-drift.md). |
| `clyote repair pipeline` | Yes, through the commit pointer. `--dedup` values: `replace`, `skip_existing`, `when_changed`. Proven end to end in the `repair-emulators` job of the Gate, against a directory. See [repair](../repair.md#evidence-per-destination). |
| Quality-check results stored | Yes. Results are stored with the commit. |
| Operations | `status`: yes. `reset state`: yes. `ops clean`: yes. `repartition` (`clyote ops repartition pipeline`): no. |
| Required settings | `format`. `path` is optional: see [Where the files are](#where-the-files-are). |
| Against a live service | Runs on the local file system only. No cloud account is involved. |

## Where the files are

A destination needs no `path`:

```yaml
destination:
  manifest: local
  config:
    format: parquet
```

Clyote then writes two folders in your project, the folder above `pipelines/`:

```text
_clyote/control/orders/                        Clyote's own store: commit pointer, cursor, run records, committed objects
data/raw/shop-api/orders/20261227T130050Z-1d290a32-0000.parquet   the rows, for you and for other tools
data/raw/shop-api/order_lines/dt=2026-12-23/20261227T130050Z-1d290a32-0000.parquet
```

The layout is the same everywhere, in a bucket, a project, the `path` of a `local` destination or the folder of a sample: what is Clyote's own lies in `_clyote/`, and the rows lie in `data/`:

```text
_clyote/                                      state, history, committed objects, claims
data/raw/<source or alias>/<table>/           the streams
data/raw/<source or alias>/_files/<table>/    landed files
data/transformed/<source or alias>/<table>/   tables of transform stages
data/enriched/<source or alias>/<table>/      tables of enrich stages
```

A project or a directory you already have keeps its store where it is (`control/<pipeline id>/`, or the top of its `path`), and a table already published stays where it is (`data/<pipeline id>/<table>/`, `raw/...` in a bucket). The folder of your own, `~/.clyote`, is as a project: `config/` holds your pipelines and manifests, beside `_clyote/` and `data/`.

When `pipelines/` is a symbolic link, the folders stay in the project that holds the link, beside its `settings.yaml`. `CLYOTE_CONFIG_DIR`, when set, is used instead of the project. A Pipeline of your home config folder (`~/.clyote/config/pipelines/`) uses `~/.clyote`. `create pipeline` writes no `path` and adds `/_clyote/` and `/data/` to `.gitignore`.

Outside a project, the Pipeline files of any folder reach the same `_clyote/control/<pipeline id>/`. The first run keeps the folder of its Pipeline file there, and a Pipeline of the same id in another folder is refused (`CLY-DESTINATION-STORE-SHARED`): write `path` in it, with a directory of its own. A renamed or moved folder gets the same refusal; the message names the file to delete to go on with the same state.

| What you write | Control state | Readable files |
|---|---|---|
| No `path` | `_clyote/control/<pipeline id>/` | `data/raw/<source>/<table>/` |
| `path: data` | `<path>/_clyote/` | `<path>/data/raw/<source>/<table>/` |

`<source>` is the name of the source, without `official:` and the version, so a new version of it stays in the folder. `source.alias` in the Pipeline names another one, and it changes only where the files are:

```yaml
source:
  manifest: official:stripe@0.1.0
  alias: stripe_eu          # data/raw/stripe_eu/charges/
```

A table published before 0.1.4 stays in `data/<pipeline id>/<table>/`. Two Pipelines cannot deliver one table to one folder: the second is refused before it reads the source (`raw_folder_owned`), unless it had already committed, when it takes `data/raw/<pipeline id>/`, or `data/raw/<source>_<pipeline id>/`, and says so. No table folder lies inside the folder of another table.

With a `path`, on a volume for example, and the readable folders:

```yaml
destination:
  manifest: local
  config:
    format: parquet
    path: /var/lib/clyote/orders
```

About the readable folders:

- `<table>` is the stream name, or its `raw_name`. With `raw_path` in the Pipeline's `output`, the folder is `data/<raw_path>/<table>/`.
- A file is named `<UTC start of the run that wrote the rows>-<first eight characters of its run id>-<number>.<ext>`. Files published before keep their `part-` names.
- The table of a `transform` stage lies in `data/transformed/<source>/<table>/`, of an `enrich` stage in `data/enriched/<source>/<table>/`. When a stream of the Pipeline or a table of another stage has that name, it lies in the folder of its stage below that, `data/<step>/<source>/<stage id>/<table>/`. The first publication of the table decides, and the table stays there. A stage that writes `output.raw_path` publishes its tables there. The same holds in a bucket.
- Files appear after each commit. `append` adds files. `overwrite` writes the new files and then removes the ones they replace, so a reader can see both for a moment. A file is complete once it has its name.
- The commit pointer is what counts, not the folder. A run that stops after its commit leaves the folder behind, and the next run brings it up to date. A run says what it did: `table <folder>: files added 2, removed 1`.
- To start a table over, use [`clyote reset state pipeline`](../cli.md). If you delete `_clyote/control/<pipeline id>/` (or the `control/<pipeline id>/` of an earlier release) by hand and keep its folder of `data/`, Clyote publishes nothing into a folder that still holds its parts, and replaces no file there: the run says `published_name_taken`; move the folder away and run again, and the whole table is published.
- Clyote removes only files it wrote there. A file you add stays. With `append`, a file you delete does not come back; [`clyote export pipeline --out DIR`](../cli.md) writes every row. With `overwrite`, it is written again when the table changes.
- A name with characters other than letters, digits, `_`, `-`, `.` and `%` is written with `~XX` in their place, so that no name leaves its folder. Two tables whose folders differ only in letter case are refused, because macOS and Windows hold them as one folder.
- Landed files of a new table lie in `data/raw/<source>/_files/<table>/`. Those of a table published before are not moved: `data/<pipeline id>/_files/<table>/` without `path`, `<path>/raw/<pipeline id>/_files/<table>/` with it.
- What a file system does not keep about a landed file, its SHA-256 and its content type, Clyote writes under `_clyote/files/`, so a later run reports a `reused` file with both. A file that 0.1.4 or earlier landed has no such record: the next run that meets it downloads it once more, records the type and leaves the file as it is. When the source then sends other bytes, the file stays without a type, and a stage that needs it says which column has no value: delete the file and run again to land it anew.
- In a container the folders are lost when the container ends: write a `path` on a volume, or use a bucket or a database.

**Keep `path` in a Pipeline that has run.** Without it the store is another directory, and the next run starts from the beginning.


## Size of a deduplicated table

`limits.max_records` and `limits.max_total_bytes` bound what one run with `append_deduped` brings, not the table. A table that does not fit them together with the run's rows is merged one committed file at a time: files that hold a changed key are written again, and the others stay. Each such run reads the whole table, so its time grows with the table. A run that merges refuses such a table with `CLY-RUN-BUDGET` when it holds a key more than once, as after a load with `append`; a run between two compactions (`compact_every_runs` above 1) only adds its rows. A table with `date_partitioning` is still bound by those limits. See [Large deduplicated tables](../delivery-guarantees.md#large-deduplicated-tables).

## Empty overwrite

`reject_empty_overwrite` is a boolean setting of the destination. The default is `true`. With the write mode `overwrite` or `overwrite_deduped`, a run in which a full-refresh stream returns no rows, and whose current view has rows, is refused: the run fails with `empty_overwrite_rejected`, nothing of it is published, and the data of the previous run stays. The append modes are unchanged. Set it to `false` for full-refresh streams that are sometimes empty, knowing that an empty stream then replaces the previous data with nothing. A stream that has no data yet is never refused.

## See also

- [Run locally](../../operations/run-locally.md)
- [Delivery guarantees](../delivery-guarantees.md)
- [Output contract](../output-contract.md)

`clyote ops publish files pipeline` does not handle this destination: a run finishes a publication that is pending.
