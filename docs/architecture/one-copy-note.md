# One copy of each committed row

Status: approved on 2026-12-31, not started. No release has it. Nothing is freed before the races of [section 11](#11-tests) pass against a real store.

Written on 2026-12-31 against commit `f229eac6` (0.1.7). Line numbers are of that commit. No product code
exists for this note. Marks: **measured** is a number the released 0.1.7 binary gave, **read** is a fact
of the code or of a store's documentation, **estimated** is arithmetic on the two.

The note was checked by reading, and its protocol with a [model](#what-a-model-has-checked): the first release has to prove the races with the tests of [section 11](#11-tests) before anything is freed.

Reader: someone who knows the [output contract](../reference/output-contract.md) and will implement this, or
has to say yes or no to it. The decisions taken are in [section 13](#13-decisions).

## 1. The proposal in short

A `gcs`, `s3`, `azure_blob` or `local` destination keeps each committed row twice: as a **staged part**
under `_clyote/staging/`, which the commit pointer names, and as a **published file** under `data/`, which any
tool reads. Each earlier version of a table that a run replaced stays as staged parts too, for ever.

Proposed: keep the published file. After a commit, copy the part to `data/` as today, record where it is,
prove the file, then delete the staged part. The commit pointer does not change and stays the truth.

- An append table takes 50% less space. A table replaced on every run stops growing with the number of runs:
  83% less after six runs in the measurement, more after sixty.
- Each run that writes rows makes a quarter to a third more requests.
- `data/` (or the destination's own `path`, here and in the rest of the note) is no longer a copy that can be thrown away. A file deleted there is a lost part, and commands
  stop and name it.
- A person chooses it for each Pipeline, with a command. Clyote up to 0.1.7 refuses such a Pipeline from then on, and there is
  no way back to two copies.
- A bucket that keeps deleted objects (soft delete, object versions) saves less, or nothing, until it lets
  them go. See [section 7](#7-earlier-versions-of-a-table).

## 2. Today

### 2.1 Order of a run

1. Parts go to `[<prefix>/]_clyote/staging/<pipeline>/<run>/<attempt>/<stream>/[partition_date=D/]part-NNNNN.<ext>`.
2. Each new part is verified (`core/core/src/commit/publish.rs:240`), then one compare-and-swap of the commit pointer makes
   them visible (`:498`).
3. The **publication** copies each part to `data/<folder>/<table>/[dt=D/]<UTC start>-<run>-<number>.<ext>`
   (`publish_flat_parts`, `core/object-store/src/flat_parts.rs:783`). Numbers are reserved in the publication
   record `pipelines/<pipeline>/flat-parts/<table>.json` before the first copy, and `verified` is saved at
   the end of the copy (`:1330`). Names of a replaced list are deleted after that (`:1340-1345`).
4. An Iceberg snapshot, when the destination has `table: iceberg`; such a table has no folder in `data/` and is
   stored once already. Then events, on `gcs` (`core/runtime/src/object.rs:668-690`).

A list that is replaced, by any write mode, is numbered and copied again as a whole, kept parts included
(`flat_parts.rs:1130-1174`).

### 2.2 Who writes and who reads the staged parts

All reads take the staged path from the pointer and prove generation, size and SHA-256.

| Who | Where | Function |
|---|---|---|
| Write: every run, stage, repair, repartition | `core/formats/src/parts.rs:275` | `part_path` |
| Verify before the commit | `core/core/src/commit/publish.rs:240` | `verify_staged_output` |
| `clyote query pipeline` | `cli/transform/src/query.rs:201` | `batches` |
| `clyote export pipeline` | `cli/ops/src/commands/export.rs:1009` | `read_verified_part` |
| `view` source | `adapters/clyote-view/src/lib.rs:1057`, `:1087` | `read_origin_rows`, `read_origin_batches` |
| Inputs of `transform` and `enrich` stages | the same crate, through `core/runtime/src/derived/shared.rs:111`; a backfill through `cli/enrich/src/run/backfill.rs:165` | `read_output` |
| Deduplicating run, whole table or file by file | `core/core/src/execution/execute_commit.rs:754` | `execute_and_commit_unsettled` |
| View, checkpoints, resumed runs | `commit/view.rs:72`, `commit/checkpoint.rs:91`, `commit/continuation.rs:674` | `resolve_stream_view_inner`, `swap_active_run`, `decide` |
| Repair | `core/core/src/execution/runner/repair_dedup.rs:543`, `runner/repair/replace.rs:192`, `runner/repair.rs:817`, `execution/repair_range.rs:495` | `read_folder`, `plan_replacement`, `read_merge_view`, `count_view_by_data` |
| Repartition | `cli/ops/src/commands/repartition.rs:983`; proofs in `commit/repartition/provenance.rs:162`, `:591` and `commit/continuation/maintenance.rs:179`, `:398`, `:568` | `rewrite_resumable`, `prove_maintenance_batch`, `verify_producer_batch` |
| `ops clean pipeline --files`, attachments copy | `commit/gc.rs:292`, `cli/ops/src/commands/attachments.rs:831` | `strike_file_references`, `inventory_pass` |
| Run record of an earlier run | `commit/run_manifest.rs:278`, `:396`, `:427` | `checked_run_manifest` |
| Events: the unsent runs **and the table before them** | `core/core/src/events/publish.rs:829`, `:855` | `read_object_bytes`, `previous_table` |
| Date partitions of a view | `core/formats/src/visible_date.rs:167` | `scan_visible_dates` |
| Not through the store: the publication's own copy | `core/object-store/src/flat_parts.rs:604` | `copy_create_only` |
| Not through the store: Iceberg, whose snapshots **name staged paths** | `core/runtime/src/iceberg_publication/publish.rs:437` | `publish_stream` |

`commit/` is `core/core/src/commit/`. The store functions behind most rows are `verify_output`, `verify_outputs` and
`read_output` in `core/object-store/src/store.rs:738-790` and `adapters/local/src/lib.rs:588`, `:938`, `:948`.

### 2.3 Who writes, reads and deletes in `data/`

| Who | Where | Does |
|---|---|---|
| The end of a run | `core/runtime/src/flat_parts.rs:671`, `publish_after_run_with_budget` | copies, retires |
| A checkpoint inside a run | `core/runtime/src/flat_parts.rs:542`, `checkpoint_publication` | copies |
| `clyote ops publish files pipeline` (`gcs` only) | `cli/ops/src/commands/flat_parts.rs:283`, `backend` | copies, retires; `--prune` and `--compact` delete |
| `serve` maintenance (`gcs` only) | `providers/gcp/gcs/src/maintenance.rs:734`, `collect_flat_parts` | copies, retires, prunes |
| Prune | `core/object-store/src/flat_parts/prune.rs:46`, `prune_flat_parts_counted` | deletes names outside the current list |
| Compaction | `core/object-store/src/flat_parts/compaction.rs:350-450`, `compact_day` | merges the files of a closed day, deletes them |
| The loser of a race | `core/object-store/src/flat_parts/sweep.rs:81`, `remove_if_superseded` | deletes the copies it made |
| External tables, DuckDB, pandas, dbt over the folder | outside Clyote | read by listing, with no order and no proof |

None of the four publishers holds the run lease; the compare-and-swap of the publication record orders them.

Deleters of staged parts: `clyote ops clean pipeline` (`gcs` and `local`; `cli/ops/src/commands/gc.rs:197`, `gc/local.rs:95`),
the staging collector of `serve` maintenance, `repair pipeline --dedup replace` and `repair pipeline --abandon` (`commit/repair_replace.rs:176`, `:272`). `ops clean`
keeps whatever the view, a resumed run, a maintenance record **or the history** names (`commit/gc.rs:103-185`).

The dbt example reads the output of `clyote export pipeline` and not `data/` ([dbt](../operations/dbt.md)). The orchestrator
examples start commands and read neither place.

### 2.4 Measured

Released 0.1.7 for macOS on Apple silicon (SHA-256 checked), a `local` destination, Parquet, one stream of about
230 bytes a row that hardly compresses. The first run loads 30,000 rows; five more runs follow. `append` adds 3,000
rows a run. `append_deduped` brings 3,000 rows a run, half of them updates. The two overwriting loads read the
whole table each time. Bytes are payload, without the store's own header.

| After 6 runs | Rows' size once | Staged | `data/` | Total | Times |
|---|---:|---:|---:|---:|---:|
| `append` | 10.3 MB | 10.3 MB | 10.3 MB | 20.6 MB | 2.0 |
| `overwrite` | 10.3 MB | 51.5 MB | 10.3 MB | 61.8 MB | 6.0 |
| `append_deduped` | 8.7 MB | 46.9 MB | 8.7 MB | 55.6 MB | 6.4 |
| `overwrite_deduped` | 8.7 MB | 46.8 MB | 8.7 MB | 55.5 MB | 6.4 |

Control records took 39 to 43 kB. With every object made ten days old, `clyote ops clean pipeline` listed the
13 staged parts of the `overwrite` table, found 0 unreferenced and deleted 0: the history names them all.

So "each row is stored twice" is true of `append` only. The larger cost is the earlier versions, and it grows
with every run that replaces the table. An `append_deduped` run of the `files` source that read **0 rows** also
wrote the whole table again, in these runs.

A local destination has no requests, so requests were counted by running the same loads against a throwaway server
on the loopback address that speaks the S3 protocol. Steady state, one stream:

| Run | Requests | Of these, publication |
|---|---:|---:|
| `append`, nothing new | 42 | 13 |
| `append`, 1 part | 55 | 20 |
| `overwrite`, 3 parts | 68 | 35 |
| `append_deduped`, 2 parts | 72 | 31 |
| `overwrite_deduped`, 2 parts | 62 | 31 |

One part costs a `PUT` and a `GET` for the commit, then a `HEAD` and a server-side copy; each replaced file costs a
`HEAD` and a `DELETE`. On `local` the same runs made 11 to 13 synced writes. Other sources, formats and part sizes
move the numbers; the shape follows from the code.

## 3. What must stay true

1. **Only committed rows.** A file appears under `data/` after the pointer names its part. A reader through Clyote
   sees one committed state.
2. **A killed run can be repeated.** At every point each row of the current view has at least one proven copy that a
   control record leads to.
3. **A name is never used again**, for any other bytes: the counters of the publication record only grow.
4. **The commit pointer is the truth.** `data/` follows it. No listing of a folder decides what is committed.
5. **A part's identity is its staged path, generation, size and SHA-256**, also when no object is at that path. History,
   run records and cursors of stages stay valid.
6. **The history promises what happened, not the rows.** An entry keeps the run, its counts and the digests of its
   parts. Only events that are not sent yet read an earlier version of a table today, and nothing else will after this.
7. **An outside reader of `data/` is no worse off.** It can see a partial copy while files are copied, and the old and the
   new files together while a list is replaced, as [documented](../operations/bigquery-external-table.md#read-the-committed-view).
8. **No resident process and no new service.** Every step runs inside a command that exists.

## 4. Options

| | A. Copy, record, free | B. Write to `data/` before the commit | C. Only Clyote's own area | D. Keep both, collect earlier versions |
|---|---|---|---|---|
| What it is | As today, then the staged part is deleted | The run writes its parts straight to `data/`; the pointer names them there | No `data/` | The current table twice; `ops clean` removes parts that only the history names |
| Outside reader sees | Same as today | **Rows that are not committed**, half a run, and the files of killed runs | Nothing: the external tables and folder readers stop working | Same as today |
| When it sees a commit | Shortly after it | Before it | Never | Shortly after it |
| Killed before the commit | Unnamed staged parts, collected later | Unnamed files among the good ones, until a cleaner runs | Unnamed staged parts | As today |
| Killed after the commit | Some parts twice; repeated ([5.4](#54-what-a-crash-leaves)) | Old files beside new ones | Nothing to finish | As today |
| Two runs at once | The lease lets one commit; publishers are ordered by the record | Both put files in one folder and one of them loses: its rows are visible | One commits | As today |
| `append` | One copy | One copy | One copy | **Two copies** |
| `overwrite`, `overwrite_deduped`, `append_deduped` | One copy of the current table | One, but readers see both tables for the whole length of the run | One, if earlier versions are collected | Two of the current table |
| Space against today, after the six measured runs (estimated) | append -50%, overwrite -83%, deduplicating -84% | As A, when nothing fails | append -50%; overwrite -17%, or -83% if earlier versions go | append 0%; overwrite -67%, deduplicating -69% |
| Requests a run (estimated) | +27% to +34% | about the same | -36% to -51% | none more; the collection lists and deletes |
| Older binary | Refused | Refused | Keeps working on what is there, and publishes `data/` again | Keeps working |
| Breaks | Nothing of section 3 | 1, 2 and 7 | The reason `data/` exists | Nothing |

**Why not B.** It is the fewest bytes and requests, and the only option in which a tool that lists the folder reads rows
no commit ever named. A list of good files beside the data would help Clyote's readers and no one else's.

**Why not C.** `data/` is what the other tools read. The local store cannot take its place: its objects lie under hashed
names behind a header of 20 bytes and the name.

**Why not D.** It is small, can be undone, and gives a table that is replaced on every run most of the saving, but `append`
gets nothing. It stays the fallback.

**Moving instead of copying (E)** is A with one step fewer and not a design of its own, because only one of the four stores has it:

| Store | Create only if absent | Delete one exact object | Move in one atomic step |
|---|---|---|---|
| `local` | Yes: a synced temporary file and a hard link | Not in `data/`: `delete_published` ignores the generation and compares nothing (`adapters/local/src/published.rs:233`) | A rename is atomic, but a store object has a header, so the bytes differ and it cannot become the published file |
| Google Cloud Storage | Yes, `ifGenerationMatch=0` | Yes, by generation | [Yes, `objects.move`](https://docs.cloud.google.com/storage/docs/json_api/v1/objects/move), within one bucket, with preconditions |
| Amazon S3 | Yes, `If-None-Match: *` on [writes and copies](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) | Yes, [`If-Match` on delete](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-deletes.html) | No in general purpose buckets; [`RenameObject`](https://docs.aws.amazon.com/AmazonS3/latest/API/API_RenameObject.html) is for directory buckets |
| Azure Blob Storage | Yes, [Copy Blob](https://learn.microsoft.com/en-us/rest/api/storageservices/copy-blob) with `If-None-Match: *` | Yes, by ETag | Only a [rename](https://learn.microsoft.com/en-us/rest/api/storageservices/datalakestoragegen2/path/create) in an account with a hierarchical namespace |

No store changes two objects in one step, so "the copy exists and the original is gone" is never atomic with a control
record. The protocol below must therefore survive a cut between any two requests; a move would only remove one of the
cuts, on one store. It can be added later inside that store's client.

A store that only speaks one of these protocols may ignore the conditions, as the [S3 page](../reference/destinations/s3.md) warns. Today the staged
part survives what goes wrong in `data/`. With one copy, two publishers could reserve one number, and the second file would replace the only copy of the
first. Such a store keeps two copies: see [5.8](#58-the-condition-test). The S3 client reads the object before a conditional write or delete (`providers/aws/s3-client/src/client.rs:792`, `:982`), so ordinary use does not show the fault.

## 5. Option A in detail

This section is for `clyote-core` and the shared store crate and names no provider.

### 5.1 The places record

The pointer, its segments and `ObjectRef` do not change. A new control record says where the parts of a list are:

`pipelines/<pipeline>/places/<stream>/<table>/<base>/<position / 400>.json`

```json
{
  "schema_version": 1,
  "places": [
    {
      "position": 3,
      "part": "_clyote/staging/orders/<run>/<attempt>/stream-00000/part-00000.parquet",
      "name": "data/raw/shop/orders/20261231T060000Z-1d290a32-0007.parquet",
      "number": 7,
      "generation": 1735624800000000
    }
  ]
}
```

- `<stream>` is the stream's key, encoded as the default folder name is. `<table>` is the name of the publication record. `<base>` is the
  identity of a list, which that record holds and which changes each time the list is replaced (`flat_parts.rs:320`). `position` is the
  part's position in the list, which is its position in the view.
- `name` is the whole object name in a bucket. For `local` it is relative to the destination's base folder, so that a
  project can be moved.
- 400 entries of two names of at most 1,024 bytes stay under the 1 MiB limit of a control record, as long as JSON escapes no character of them. Usual entries are about 400 bytes. Only `prefix` and `raw_path` can bring such a character (`"`, `\`, a control character).
  A Pipeline that has one there keeps two copies: its publications write no places and work as today, and `--one-copy` refuses it. A run of a one-copy Pipeline whose document gets one is refused before it starts.
- An append rewrites the last record of the list. A replaced list starts new records under its own `<base>`.
- Every write of a places record is a compare-and-swap that keeps the entries already there: a window has 1,000 parts, so two publishers can meet in one record.

A second record says which lists count, `pipelines/<pipeline>/places/<stream>.json`:

```json
{
  "schema_version": 1,
  "current": { "table": "orders", "base": 12 },
  "former": [{ "table": "orders", "base": 8 }]
}
```

`former` is needed because a new list can hold parts whose only copy is a file of the list before it: a merge file by file keeps most parts,
and a changed `raw_name` starts a new table from the files of the old one. A reader needs neither the name of the table nor the destination document, which a `view` source does not have.

- **Every publication, also one that continues a list, first makes `current` name its own table and base**, by a compare-and-swap, and moves a different `current` to `former`. A list that is replaced does so
  **before** the publication record gets the new `base`. A crash between the two repeats the same change, because the new `base` is worked out from the record that was not written.
- **With `v4.json`, a list continues only when `current` already names it.** Otherwise it starts as a replaced one, with new numbers, and copies its files from the list that `current` or `former` names, or from staged parts, by the rule of 5.2. This happens when `raw_name` goes from A to B and back to A,
  whose record is still there but whose places went when B was complete.
- Every publication reads the list record first, then the publication record, then the pointer. If the list record has to change, that is the first write, compared with the list record read at the start. A publication that loses this write or the write of its list in the publication record stops, and the next one begins again.
- An entry leaves `former` in step 4, so a replaced list and the first list of a table set `retire` when `former` is not empty. Without `v4.json` nothing reads places, and a list that continues drops the entries of `former` and their places at once. It does not set `retire` for that: step 4 would delete the merged files of
  a compacted table, whose sources are gone. A publication record with the one-copy version counts as `v4.json`, also for a publication that looked for `v4.json` before it was written.
- Steps 4 and 6 read the list record again before they delete, and delete nothing unless `current` is the list of the publication record. Prune does the same for a record with the one-copy version.

Keyed by list and not by run: a table of 1,000 runs with one part each is read with 4 more requests, not 1,000.

**Base folder of a local store.** Every opener must know it: `core/destinations/src/local.rs:31`, `:118`; `core/runtime/src/flat_parts.rs:466`;
`cli/ops/src/commands/gc/local.rs:77`; `adapters/local/src/local_destination.rs:232`; `cli/extract/src/commands/serve/readiness.rs:284`; and
a `view` source, whose `origin.path` names the store alone. The store therefore keeps `published-base.json` at its root: the relative path from the store to
the base folder, written when the first place is written. With a `control` block the base is the destination's own folder.

### 5.2 Reading

Reads use places only when `output-contract/v4.json` exists ([section 9](#9-older-binaries)). Otherwise every part is read at its staged path, as today.

- **Two ways, one proof.** A part can be read at its place or at its staged path. Either is good only when size and SHA-256 match the
  pointer's reference. The generation in the place is a shortcut, not a condition: a file that was restored with the right bytes is accepted.
- **To read** a part of the view: the place first, then the staged path. **To verify** a part a run has just written: the staged path first.
- The places of a stream are loaded once for each open store: the record of its lists, then `ceil(parts / 400)` records for each list. A part is looked for in `current`, then in `former`.
- The stores answer "absent", "another generation" and "other bytes" with one error, `InvalidPreparedOutput`, and the shared store contract
  demands that (`commit/store_contract.rs:330`). This design keeps it. `StoreFailure`, an unknown answer, ends the read and never leads to the other way.
- When neither way is good, look for `v4.json` again if it was absent, read the list record and the places again, and try once more. Do this at least once, and again as long as the list record is not the one of the load before. Then read the pointer:
  - the view no longer names the part: **the table was replaced while it was read**. `query` starts again once with the new pointer. Every other reader
    stops with `CLY-TABLE-REPLACED-WHILE-READ` and "run the command again". `export pipeline --out` removes the files it made, a stage has committed nothing, and `export` to
    standard output may have printed rows already: its exit code says that they are not the whole table.
  - the view still names it: the file is missing or changed, [section 8](#8-a-file-that-is-missing-or-changed).

The publication takes the source of a copy the same way, so a kept part of a replaced list is copied from its old published file. It loads the places again once, does not look for `v4.json` again, and stops when the part still has no source.

### 5.3 Writing

```
commit
0  make `current` name the list, then write a new or longer list in the publication record
for each window of 1,000 parts
  1  copy to data/, create only
  2  write the places of what was copied
  3  save `verified` in the publication record
4  take the replaced lists out of `former`, delete their places, then their files
5  events
6  free: delete the staged parts
```

- **Places are written before every save of `verified`**, those inside a window included (after 30 seconds, `flat_parts.rs:1312`). So `verified` means "copied, and its place is
  written", except for what 0.1.7 published. The labels that names are made from are dropped after each window (`:1277`), so a name could not be worked out later.
- **A publisher that loses a save, or that stops because a part has no source,** reads the winner's record. If the winner has another `base`, it then reads the list record and the places of `current` and of every `former` list, and deletes, at their exact generation, the files it created that no place
  names. If the base is the same, or one of these reads fails, it deletes nothing. Today it asks no place (`sweep.rs:81`), but another publisher of its list may have placed such a file and freed the staged part. That publisher wrote the place and saved `verified` before the winner's record, so the loser sees it.
  A file that a failed read or a killed loser leaves stays until `--prune` or the next replaced list, as today.
- **Step 4 is guarded** for a record with the one-copy version, and so are prune and the deletion of `at_risk` numbers. Each position of the current list must have a place under the current `<base>`. If one has none, nothing is deleted and the
  stream stays pending. The zero-row file of `empty_part` stands for no part and needs no place. Any other record is not guarded: each of its parts still has its staged copy, and the lists of 0.1.7 have no places. The folder of a former `raw_name` is left as it is, as today.
- With `v4.json`, step 4 also deletes staged parts of the replaced list that were never freed, but only those the new list does not keep, and only when conditions 3 to 5 below allow it. Kept parts are freed by step 6 alone. A list that was replaced before its places were written has none for those parts, so their staged copies wait for `ops clean`.
- Step 4 works in this order: read the list record, the places of every list in `former`, and the pointer; delete the staged parts that may go; take the entries out of `former` by a compare-and-swap; delete those places records, each at the generation that was read; and only then list the folder and delete the files of the replaced list and the merged files. A loser that writes its place later finds no entry and deletes its file. One that wrote it earlier has created its file before the folder is listed.
- With `v4.json`, the pointer is read after those places. If it is not the one this publication used, step 4 deletes and changes nothing: the stream stays pending, and the publication of the newer commit does it.
- **Step 6, for each part in order**, after `confirm_place` (every operation that deletes asks it just before, `commit/port.rs`):
  1. read its place again;
  2. prove the published file. In a bucket: it still has the generation that our own copy, or a full read, gave it. On `local`, where every published
     file has generation 1: size and SHA-256;
  3. delete the staged part at its exact generation. Already gone counts as done.

  A new field of the publication record, `freed`, counts how far it got, and is saved every 1,000 parts or 30 seconds. It is a resume point only: parts past it may be gone already, so **no rule asks `freed` whether a table has freed parts**.
- Step 6 is a call of its own, after the events, with what is left of the time after the run. The next publication does what did not fit. It is not an error and does not change the exit code of a run.
- An idle run returns early when nothing is pending (`core/runtime/src/flat_parts.rs:704`). For a record with the one-copy version, `freed` behind `count`, a `current` that names another list, and a compaction record with `outputs` or `pending` now count as pending too, so a quiet Pipeline finishes. This is for the early return alone:
  `complete()`, which prune and compaction also ask, does not change. A new list starts with `freed` = 0.

A stream's parts are freed only when **all** of these hold. They are checked inside the publication, so that all four publishers obey:

1. `v4.json` exists and the publication record has the one-copy version ([section 9](#9-older-binaries)).
2. The compaction record of the table has no `outputs` and no `pending`. Order matters: the one-copy version is saved first, then the compaction record is read.
   Compaction checks **the version**, at its start and again just before it deletes, where it compares only `base` today (`compaction.rs:413`). It writes `pending` before its output, so one of the two always sees the other.
   A compaction that was cut, or that passed its last check first, leaves `pending` or `outputs` beside a one-copy record that does not owe step 4. When step 6 meets that, the publication runs again and starts the list as a replaced one. Its step 4 removes the merged file and the sources. Nothing else could, because `--compact` is refused by then. Step 6 reads the compaction record also when `freed` equals `count`.
3. No table format ever named the parts. A new record of the Pipeline, `pipelines/<pipeline>/table-format.json`, is written before its first Iceberg snapshot. Today nothing in the control records says that a snapshot was made.
   The order is the same: step 6 reads it after the version is saved, and the Iceberg publication reads the version after it has written the record, and stops at a one-copy table. A run with `table: iceberg` over such a table is refused before it starts.
   `ops clean` and step 7 of a conversion read `table-format.json` after the pointer, just before they delete. The Iceberg publication reads the pointer that it makes the snapshot from after it has written that record.
4. No event needs them ([decision 1](#13-decisions)). This is asked of `event-cursor.json`, also when the configuration has no events now, because a block that is put back sends from the old cursor. A cursor behind the newest run holds the parts. With any cursor, the parts of a stream configured as
   `append_deduped` are held: its next events are told from the table before them (`core/core/src/events/publish.rs:855`), whose files step 4 deletes first. A person who gave the events up for good deletes the cursor.
5. Nothing the pointer holds as open names them: the active run, a live resumed run, a repair or a repartition that has not ended. A maintenance record that has ended protects nothing, and the archive is not read. These are fewer
   references than `commit/gc.rs` collects, which would keep the output of every repartition for ever.

### 5.4 What a crash leaves

| Killed after | On the store | An outside reader sees | The next publication |
|---|---|---|---|
| parts staged, no commit | unnamed staged parts | the former table | nothing to do; `ops clean` collects them |
| the commit, part of 0, or part of 1 | staged parts, some files; kept parts at their former places | the former table and some new files | goes on at `verified`; a file already there is proven and kept |
| 2 | both copies of the window | the same | finds the files and places, saves `verified` |
| 3, last window | both copies | the new files, and the replaced ones | step 4 |
| part of 4 | both copies of the new list | the new files, and some or all of the replaced ones | step 4 again |
| 5 | both copies | the new table | step 6 |
| part of 6 | some parts once, some twice | the new table | goes on at `freed` |

In every line each row of the view can be read, and no byte is deleted before another proven copy is recorded.

### 5.5 Each write mode

| Mode | List | Extra work | Most space during a run |
|---|---|---|---|
| `append` | grows; positions and names stay | the last places record is written again; the new parts are freed | the table and twice the new rows |
| `overwrite`, `overwrite_deduped` | replaced | all new; the old files are deleted in step 4 | three times the table: old files, staged parts, new files |
| `append_deduped`, whole table | replaced | the run first reads the table at its places | three times the table |
| `append_deduped`, file by file | replaced; kept parts have no staged copy | kept parts are copied inside `data/` under new numbers, as today | the table twice, and twice what was written again |

**Two runs at once.** The lease and the pointer decide who commits, as today. Two publishers of one list reserve the same names, so one copy wins and the other proves it. If the
list is replaced meanwhile, the older publisher loses its next save, removes the files that no place names, and stops.

**A long read during an overwrite** always finishes today, because the old parts stay. With one copy it can stop with `CLY-TABLE-REPLACED-WHILE-READ`. A stage that reads the table of a
Pipeline on another schedule can meet this; its next run succeeds.

### 5.6 Requests

Estimated from the measured runs and the steps above, for a young Pipeline with one stream and no events:

| Run | Today (measured) | With one copy |
|---|---:|---:|
| `append`, nothing new | 42 | 44 |
| `append`, 1 part | 55 | about 70 (+27%) |
| `overwrite`, 3 parts | 68 | about 91 (+34%) |
| `append_deduped`, 2 parts | 72 | about 94 (+31%) |
| `overwrite_deduped`, 2 parts | 62 | about 82 (+32%) |

About 12 to 16 control requests a table and run, and three for each part: look at the file, look at the staged part, delete it. Copies are not fewer: each part is still
written once by the run and copied once by the store.

A Pipeline with two copies pays one more read for the contract check (43 instead of 42 when idle), and with the places and their check 6 to 12 more requests in a run that writes, 11% to 18%. A table that waits, for its events for example, costs an idle run the
few reads of the five conditions. Not counted: `former` lists, kept parts, the first write of a list record.

### 5.7 Permissions

An identity that only reads (`query`, `export`, a `view` source, a stage with its own identity) needs to read **and list** `data/`, or the `path` of the destination, besides `_clyote/`. Without the right to list, a store may answer "forbidden" (403) and not "absent" (404) for an object that is
gone. That is an unknown answer, so the read ends as a store failure and never as "replaced while it was read". Runs have both rights already.

### 5.8 The condition test

Before a Pipeline becomes one-copy, the command writes two small objects with random names under `_clyote/` in the bucket of the data, and in the control place too when that is another object store, and expects a refusal of each of these: a second create-only write, a create-only copy of one over the other, a write
with a former generation, a delete with a former one. Then it deletes the objects.

The test sends each conditional request itself, with an ETag or generation the object no longer has and with other bytes than it holds. It does not use the store's `delete_generation` and `compare_exchange_control`: a client may read the object first and answer without sending the request, and the test would then pass on a store that ignores conditions. Only the answer "condition not met" is a refusal; any other error ends the command and changes nothing.

If a request is carried out, the Pipeline keeps two copies: the command exits 1 with `CLY-STORE-CONDITIONS-IGNORED` and names the condition. `local` keeps its conditions under its own lock and is not tested; its
`delete_published` must compare size and SHA-256 before it deletes. The test cannot show that a store keeps a condition when two writers meet.

## 6. What each command does

| Command | On a one-copy table |
|---|---|
| `run`, stages included | As today, then step 6. The line `Committed output:` and `outputs[].uri` as printed name the published file when it has a place. The **stored** run record keeps the staged path, because a replay must give the same bytes. **Refused before the run**, and before a cursor is made: events turned on, with no `event-cursor.json`, for a table whose record has the one-copy version; and, in a Pipeline with a cursor, a stream of such a table that changes to `append_deduped`. The publication record keeps the configured write mode for this, saved before step 6 frees anything |
| `run` again with an old idempotency key | An output that cannot be read and that the current view does not name counts as replaced, and the stored outcome is returned |
| `query`, `export`, `view`, stages | Read by [5.2](#52-reading) |
| `status` | Reads no part. Adds for each table `copies: 1` or `2`, and the reason for 2: `not chosen`, `events pending`, `compacted`, `table format`, `left at conversion`, `freeing pending` |
| `repair` | Reads by 5.2, commits as today; a replaced part has one copy to delete, in step 4. `--abandon` is unchanged: a staged part that is gone counts as deleted |
| `ops repartition` | Reads by 5.2, writes and commits new parts. The old ones go in step 4, once the repartition has ended |
| `ops clean`, and the staging collector of `serve` | The history stops protecting parts only when `v4.json` exists, `table-format.json` does not, and the destination is not `table: iceberg`; when that record is read is in 5.3, condition 3. Then these still do: the view, what the pointer holds as open (5.3, condition 5), the unsent runs, and the table before the first of them. In every other Pipeline: as today. Never deletes under `data/`. Works for `s3` and `azure_blob` too, which refuse it today |
| `ops clean pipeline --files` | Reads the parts by 5.2; one part it cannot read stops it before it deletes a landed file, as today. Staged objects that nothing names are collected before that |
| `ops publish files` | Works for all four types, not `gcs` alone: finishes a pending publication, step 6 included, and lists the folder to name missing files |
| `ops publish files pipeline --check` | New, with one copy or two: reads each published file in full through its place, as a query of a one-copy table does, writes places that are missing and names each file that is wrong, but not the sources of a compaction. Deletes nothing |
| `ops publish files pipeline --prune` | Unchanged; guarded as step 4 for a record with the one-copy version |
| `ops publish files pipeline --compact` | Refused for a table whose publication record has the one-copy version, `CLY-COMPACTION-ONE-COPY`, whatever `freed` says |
| `ops publish files pipeline --one-copy` | New: makes a Pipeline one-copy, [section 10](#10-choosing-one-copy) |
| `serve` maintenance | As `ops publish files pipeline --prune`. It gets the contract check that it lacks today |
| Landed files and their copy | Files a run lands as they are have one copy already and are not part of this |
| `reset state` of one stream | Clears the cursor only |
| `reset state pipeline --start-over` | See below |

### `reset state pipeline --start-over`

It makes a new, empty control place current. What it leaves:

- **In the former place:** the pointer, publication records, places, compaction records, `table-format.json` and `v4.json`. They are control records, so
  they stay behind together, or are lost together.
- **Beside the data:** `place.json`, now naming the new place, the owner records, every file in `data/`, and the staged parts that were not freed.

Then, in this order:

1. The next run finds no contract record, so the Pipeline is new and has two copies, until a person chooses one again. It commits.
2. The publication finds files in the folder and no record: `published_name_taken`, as today. Nothing is copied, and the staged parts are the good copy. `query` and `export` are right.
3. A person moves the folder away. The next run publishes the whole table. `--one-copy` is refused before that.
4. `ops clean` removes staged parts that only the former records named. It never touches the files in `data/`.

A run that had started before the start-over is stopped by `confirm_place` before it deletes anything.

What is new: **the former folder in `data/` may be the only copy of the earlier rows.** The warning of the command becomes: "Before that run, move the published folder of each stream away (`data/...`, or below the destination's `path`), and
keep it until the new load is complete: the rows in it have no other copy." 0.1.7 does not know that warning: [section 9](#9-older-binaries). Bringing back an older backup of the control records does not bring back a table that was replaced since: its files are gone, and reads name them as missing.

## 7. Earlier versions of a table

| | Today | One copy |
|---|---|---|
| After a run that replaces the table | The old staged parts stay for ever; the old files in `data/` go | Both go, in step 4 of the same run |
| When the publication is cut | Old files stay until the next one | The same |
| Table of size S after N such runs | `N x S`, and S in `data/` | S |
| Erasing a person's rows | Only in a new location | An `overwrite` removes them from the store, subject to the bucket's own retention. A table that keeps two copies ([decision 1](#13-decisions)) also needs `ops clean` |
| Getting yesterday's table back | By hand, from staged parts that no command reads | Not possible. Copy the folder, or `export`, before a run |

**What the bucket itself keeps.** This decides the real saving, and Clyote cannot change it:

- Cloud Storage turns on [soft delete](https://docs.cloud.google.com/storage/docs/soft-delete) for new buckets, 7 days by default, and bills deleted objects until then. One overwrite deletes the old file and
  the staged part, so R overwrites a day hold about `S x (1 + 14 x R)`, constant. Today it is `S x (N + 1 + 7 x R)`, and grows. For a daily overwrite the two meet after 7 runs, and one copy wins from the eighth.
  With soft delete off it is S; with its shortest time, 3 days, `S x (1 + 6 x R)`. An append table holds its rows once, and the last 7 days twice.
- An S3 bucket with versioning keeps a [noncurrent version](https://docs.aws.amazon.com/AmazonS3/latest/userguide/DeletingObjectVersions.html) of everything deleted: nothing is saved until a lifecycle rule expires noncurrent versions.
- Azure blob soft delete and versions act alike.
- Storage classes with a shortest billed time charge for a staged part that is deleted early.
- A bucket with a retention policy refuses the deletion. Step 6 then stops, `status` says `freeing pending`, and the run succeeds.

The documentation must say this before it names a percentage.

## 8. A file that is missing or changed

With one copy this is a lost part. A **deleted** file and a **changed** one are treated alike: the command that needs it stops and names it.

The refusal: `CLY-PUBLISHED-FILE-MISSING` or `CLY-PUBLISHED-FILE-CHANGED`, the table, the first file, and how many of the parts looked at are affected. "Changed" means that a file is at the place and its size or SHA-256 is not that of the commit.

| Command | Missing | Changed |
|---|---|---|
| `query`, `export`, `view`, stages, attachments copy | Refused with a failure code; nothing is committed. `export` to standard output may have printed rows before it | The same |
| `run`, `append` | Goes on: it does not read old parts. It does not notice | The same |
| `run`, `overwrite` or `overwrite_deduped` | Goes on; the new table heals it | Goes on; the changed file is deleted with the old list |
| `run`, `append_deduped` | Refused before the commit: it must read the table | The same |
| `repair`, `ops repartition` | Refused before the commit when they read the part | The same |
| `ops clean` | Goes on: it compares names | The same |
| `ops clean pipeline --files` | Stops before it deletes a landed file | The same |
| `ops publish files` | Lists the folder, names the missing files, exits 1 | Notices only a changed size or generation; exits 1 |
| Publication that must copy the part again | Stays pending with the code; nothing is freed or deleted | The same |
| `status`, `reset state` | Do not look | Do not look |
| A tool that lists the folder | Fewer rows, no error, as today | The changed rows, as today |

- **Before the staged part is freed** a missing or changed file does no harm: reads use the staged part, and step 6 does not free a part whose file it cannot prove.
- **Ways out**, which the message names: put the file back from a backup, an object version or soft delete, and any copy with the right bytes is accepted; or load the stream again in full with `overwrite`.
- There is no command that gives the lost rows up and goes on. It would be a commit that drops rows, and needs its own design.
- A file added by hand is read by no command. Outside tools see it, as today.
- **Expiry rules on `data/` become dangerous.** Today such a rule empties a copy. After this it deletes the table.

## 9. Older binaries

Two locks, because no single one stops every command.

1. **`output-contract/v4.json`**, written by `--one-copy` before anything is deleted, and always after `v3.json`. Readers and runs look one version above their own (`commit/contract_version.rs:78`).
2. **The version of each publication record.** Today 2 to 5 (`flat_parts.rs:70-79`). New: 6 for a table under `raw/`, 7 for one under `data/`, both one-copy. The new build reads 2 to 7. With `v4.json` the first list of a table and each replaced one get 6 or 7, and a list that continues keeps its version. The two places that set it (`:1117`, `:1171`) must never lower it. For a one-copy table it stops
   the paths that make no contract check: an old `serve`'s publication, prune and compaction.

The new build separates two questions that are one today: it **may read** versions 3 and 4, and **may write** both, each in its own form. It looks at version 5 first, which costs one read more on a Pipeline that was not converted. `CONTRACT_VERSION`, which is written into each Parquet file, stays 3: the rows do not change.

**Measured with 0.1.7**, with the records written by hand on the loopback server:

| Lock | Command | Result |
|---|---|---|
| `v4.json` | `run` | exit 3, `CLY-CONTRACT-VERSION-NEWER`, no write |
| `v4.json` | `query`, `export` | exit 2, the same code, no write |
| `v4.json` | `status` | works |
| Record version 7 only | `run`, `append` | commits its rows; the publication is left pending with a warning (`control_state_invalid`); no write under `data/` |

**Two commands of 0.1.7 look at neither lock** (read in the code). `repair pipeline --abandon` deletes only staged parts outside the view, which is harmless. `reset state pipeline --start-over` starts the Pipeline over in another control place, does not say that the former folder may hold the only copy, and 0.1.7
can write there again. The release warning names it.

An old run that started before the conversion can fail when it reads a freed part. It commits nothing then. Old `serve` processes would fill their logs with refusals. Stop them first: one that is publishing or compacting during the conversion can leave a file in `data/`, and `--prune` does not remove a merged one.

**Two kinds of outside program break on purpose.** One uses the publication record as a boundary, as the output contract says: the fields stay, the version changes, and a program that checks it must learn 6 and 7. The other opens the staged paths of `outputs[].uri` in a stored run record: with one copy
nothing is there.

## 10. Choosing one copy

**No Pipeline becomes one-copy by upgrading.** Every one goes on with two copies, and 0.1.7 can still be put back; it ignores the places records. What does change is the number of requests: from the first release, a run that writes makes an estimated 11% to 18% more, for the places ([5.6](#56-requests)). A person chooses one copy, for an existing Pipeline or for one that has not run yet:

<!-- command-check: off -->
```sh
clyote ops publish files pipeline orders --one-copy --plan   # each published folder, what it would free, what it cannot; changes nothing
clyote ops publish files pipeline orders --one-copy          # asks; --yes without a terminal
```
<!-- command-check: on -->

A Pipeline is **new** when it has no `v3.json` and no pointer. For a new one the command makes steps 1 and 2 and writes the records a first run writes, `v3.json` and then `v4.json`. A crash between the two leaves a Pipeline with two copies, and the command is run again. `v4.json` never exists alone.

The command covers the Pipeline and its stages. A stage has a Pipeline id and records of its own. One that is added later has no contract record: before its first run it reads the `v4.json` of its Pipeline, where it already reads the pointer of its input, and takes the same form, after the condition test when its destination is another
one. For each id of an existing Pipeline:

1. Refuse while a run holds the lease. Refuse `table: iceberg`, and a Pipeline with `table-format.json`. Ask the person to confirm that the tables were never published as Iceberg, because older releases kept no record of it.
2. Make the [condition test](#58-the-condition-test).
3. Publish. This finishes a pending publication, makes `current` name each list, also of the tables that keep two copies, and empties `former`. With events on and no `event-cursor.json`, stop: the Pipeline must run once first.
4. Fill in the places that are missing: list each table's folder once, at most 1,000,000 files, match files to the list by number, read each such file in full, prove it, and write its place. Places that our own copy wrote need only the same generation; on `local` every file is read.
5. Write `v4.json`. Then raise the version of each publication record, by a compare-and-swap on the record whose `base`, `count` and `verified` step 4 proved: no lease is held, and if the record moved, the table goes back to step 3. A table that is left with two copies (below) keeps its version. Its next
   replaced list gets the one-copy version, and only then is the compaction record read, as condition 2 asks.
6. Free the staged parts of the current list by [5.3](#53-writing).
7. Remove the staged parts of earlier versions, by the rule of `ops clean` without its waiting time for parts the history names. When `table-format.json` is read is in 5.3, condition 3.

| Interrupted in | State | Again |
|---|---|---|
| 1 to 4 | Two copies; the old binary still works; no read uses the places | Starts over, and keeps the places that still match |
| 5 | No older binary from here on. Both copies are there | Goes on |
| 6, 7 | Some parts once | Goes on at `freed`. An ordinary run goes on with 6 as well |

- **Extra space meanwhile: none for rows.** Nothing is copied when the publication is up to date; places take about 0.4 kB a part. A pending publication needs its own copies first, at most the size of the table.
- **Time:** one full read of the files that have no place yet. In a bucket that is billed traffic when the command runs outside the region.
- **What it saves**, on the measured `overwrite` table: 17% from step 6 alone, 83% with step 7.
- **Left with two copies, and said so by name:** tables with a compaction record, tables over 1,000,000 files, and tables with a missing or changed file, where the staged part is the good copy and stays. An append to one of them goes on as today. A table that waits for events gets the one-copy version and keeps its staged parts until condition 4 allows.
- After this every later list is freed by the run that writes it, as far as the five conditions of 5.3 allow.

## 11. Tests

In the gate, on `local` and on an in-memory store with stop points; the object stores on their emulators, where those jobs run.

1. **Crash after each request** of steps 0 to 6 and of each step of section 10, then a run, `query` and a listing: every row once, no lost part, counters not lowered. By name: between the list record and the publication record, between `v3.json` and `v4.json`, and in step 6 followed by idle runs only, which must finish it. With two copies, idle runs publish nothing.
2. **Races**, both orders. Two publishers of one list. **Three publishers:** one creates a file and stalls, the second places and frees it, a third starts a list that keeps the part, the first wakes and loses its save. The same with two copies, where the first creates its file only after the replacing publication is complete: the file must go. A list replaced between the copy and the places. A read of kept parts while their list is replaced. A start-over against step 6. A conversion against a run. A read against a replaced list, with the
   one retry of `query`.
3. **Late `freed`:** a part is freed and `freed` still says 0; then compaction of the new build, and a run with `table: iceberg`. Both are refused and delete nothing. Compaction with `pending` written before the version is raised; the same killed between `pending` and its last check, and the same with its sources deleted: the next publication leaves each row once in the folder.
4. **The shared store contract**, for each store: place only, staged only, both, wrong bytes in either, unknown failure in either (it must end the read), and a 403 for a missing file.
5. **A store that takes the conditions and ignores them**, one condition at a time, with the real client of each store: the Pipeline keeps two copies.
6. **Every row of the table in section 8**, by command and exit code, on `local`.
7. **Every write mode**, with checkpoints, a resumed full refresh, date partitions, a merge file by file, an empty table with `empty_part`, `repair` with each `--dedup`, `repartition`. `raw_name` from A to B, and back to A, with a run between and without one, A being one-copy, compacted, or published before the conversion. An append table that is converted and never replaced. An append to a compacted table in a one-copy Pipeline: nothing is copied again.
8. **After a repartition has ended:** its parts are freed, and `ops clean` collects what it replaced. The same with a long archive, counting requests: freeing reads no archive segment.
9. **Events:** the service down for three runs, then up, in each write mode, with `ops clean` meanwhile; events turned on for a table that was freed, a stream changed to `append_deduped`, and the block removed for some runs and put back. Prune works on a table that waits for its events.
10. **Iceberg:** `ops clean` with a snapshot pending and with older snapshots kept, with one copy chosen for another Pipeline of the bucket; files to Iceberg and back, in each order.
11. **Older binaries:** 0.1.0, 0.1.4 and 0.1.7 against a one-copy store, each command of section 6, `repair pipeline --abandon`, `reset state pipeline --start-over`, and `serve` maintenance: no change to any object but what section 9 names. The new build on stores written by them: a list that 0.1.7 replaced and left with its old files, and prune on a table it published. First release, 0.1.7, first release, then the conversion; the same with a compacted table, whose merged files must stay.
12. **The first release on a store the second one wrote**, then the second again: each write mode, no lost part, nothing freed by the first.
13. **Limits:** 400 places with the longest names; a `prefix` and a `raw_path` with a character that JSON escapes, with two copies and with one; 4,096 days in one run; 100,000 parts.
14. **Space and requests:** the loads of 2.4 again, in the pull request that turns the feature on, with the table of 5.6 replaced by measured numbers.
15. **Start-over**, on `local` and with a `control` block, following the four steps of section 6.
16. **A model of the protocol**, as a Rust test that the first release carries. It holds the store as single requests, tries every order of them, and checks after each one that every committed part can be read, and at the end that the folder holds each row once and nothing is pending for ever. Bounds: one stream, two or three commits, lists of one to three parts, up to three processes at once besides the one that commits, one crash.
    It covers step 6 and the conversion too, before a release has them. Each rule it covers is also left out once, and the model must then find the fault.
17. **The races of the model, provoked against a real store in the emulators**, with stop points. By name, the shortest sequence of each: a stale publication against a newer list; a loser that writes its place during step 4; `raw_name` from A to B and back to A, with a newer part placed in A, and with a list that comes back while step 4 deletes its places; a publication that looked for `v4.json` before the conversion;
    a compaction cut by the conversion; `query` during a conversion, and during two replacements; the first Iceberg snapshot against `ops clean`; a publisher that finds no source.

Not provable there: conditional deletes of the real services, buckets with versions, soft delete or retention, and very large tables. The release notes say so.

### What a model has checked

A model like that of test 16 was run on the rules of sections 5 and 10, within the same bounds. It tried every order of the requests of publications, steps 4 and 6, the conversion, compaction, prune, `ops clean`, `query`, events, the first Iceberg snapshot and processes of 0.1.7: 54 configurations, 58.7 million states, all searched to the end. No committed part was lost or unreadable,
and no row stayed twice in the folder, except where 0.1.7 alone does the same (a process that was killed, or a part copied again beside the merged file that holds it) and what [section 9](#9-older-binaries) says of a conversion beside 0.1.7. The order of the reads and writes in section 5 comes from it: with any one of nine rules left out, a fault came back.

It left out errors and unknown answers of the store, stores that ignore conditions, leases, `repair`, `repartition`, start-over, `empty_part`, stages, wrong bytes, and larger bounds: more commits, parts, processes, crashes or streams. Two of the nine faults appeared only in the larger searches, so a larger bound can still show another. A model says nothing about code that does not exist yet.

## 12. Rollout

| Piece | Size | Holds | Release |
|---|---|---|---|
| P1 | L | Places and list records, two-way reading in all stores, the base folder, the split contract check | First |
| P2 | L | Places in every publication, and their check; source of a copy; the list record; what a loser deletes; guarded step 4 | First |
| P3 | M | Refusals, retry of `query`, run records, printed names, `status`, `table-format.json`, the version check in compaction and Iceberg, `ops publish files` for all four types, `--check` | First |
| P4 | L | Step 6 and its place after the events, the condition test, `--one-copy`, the new rule of `ops clean` and its use on all four types | Second |
| P5 | S | One copy as the default of new Pipelines | A later one |

Each release brings the tests, pages and release notes of its pieces. Tests 1 to 4, 7, 13, 16 and 17 start in the first; where a race needs a freed part or a conversion, the test makes that change in the store itself. The second release needs the whole list.

**Two releases.** The first **writes and checks places in every publication and frees nothing**. The check asks for the size and generation of each file it placed; `--check` reads them in full. So places are tried on real stores while the second copy is still there. It never makes a one-copy Pipeline, but it reads and writes one correctly and leaves its new
lists with two copies. The second release holds P4 and nothing else. It is a `0.x.0`, because data moves to another place ([release numbers](../operations/release.md#which-number-comes-next)). One copy becomes the default for new Pipelines one release after that at the earliest.

**The way back.** A Pipeline without `v4.json` can go back to 0.1.7 from either release. A one-copy Pipeline, converted or new, can go back from the second release to the first, and no further.

Order for a user: upgrade every machine and `serve`; run `--check`; look at `--plan`; remove expiry rules from every folder it lists; decide on soft delete and versions; convert one Pipeline; compare counts; convert the rest.

### The warning

First lines of the release notes and of the upgrade page:

<!-- command-check: off -->

> **In a Pipeline you make one-copy, the published files are the only copy of your rows.** They are under `data/`, or under the `path` of the destination where it has one, and `--one-copy --plan` prints each folder. Do not delete, move or edit files there, and remove every expiry or lifecycle rule that covers one of these folders: a rule that was harmless before now
> deletes the table. Clyote 0.1.7 and earlier refuse such a Pipeline, and it cannot be converted back. Upgrade every machine and every `clyote serve pipeline` first, and do not use `clyote reset state pipeline NAME --start-over` of an older version on it. Earlier versions of its tables are no longer kept, and
> `clyote ops publish files pipeline NAME --compact` no longer works for it. Until you run `clyote ops publish files pipeline NAME --one-copy`, a Pipeline keeps two copies, and its runs that write make about 11% to 18% more requests than with 0.1.7.

<!-- command-check: on -->

What the command asks before it converts:

> This frees 41.2 GB of 82.4 GB for Pipeline `orders` and its 2 stages. Afterwards the files in `data/raw/shop/orders/` and 4 more folders (`--plan` lists them) are the only copy of the rows, Clyote 0.1.7 and earlier can no longer read or write this Pipeline, and this cannot be undone. Earlier versions of 3 tables are removed. If any
> of these tables was ever published as Iceberg by an earlier release, stop here: its snapshots name the files this removes. Type the name of the Pipeline to go on:

### What cannot be undone

- The choice of one copy. The ways back are a new location with a full load, or the bucket's own versions. There is no command that makes a second copy again.
- Freed staged parts and earlier versions of tables.
- A table published as Iceberg by an older release and converted after a wrong answer: its snapshots lose their files.

### Pages of this repository that change

`docs/operations/`: `personal-data.md` (erasing rows), `upgrading.md`, `run-locally.md`, `bigquery-external-table.md`, `automatic-maintenance.md`, `commit-pointer-archive.md`, `repartition.md`, `dbt.md`. `docs/reference/`: `output-contract.md` (layout, boundary, version 4), `delivery-guarantees.md`, `repair.md`, `cli.md`,
`diagnostics.md`, `destinations/` (`README.md`, `gcs.md`, `s3.md`, `azure_blob.md`, `local.md`, `iceberg.md`), `sources/view.md`. `cli/mcp/src/tools/output/ops.rs` describes the output of these commands. Also `docs/destination-events.md`, `deploy/orchestrators/dbt/README.md`, `README.md` and `CHANGELOG.md`.

## 13. Decisions

Accepted in principle before: one copy that older versions cannot read, with no way back, and the warning first in the release notes. The approval of the design as a whole is the status line.

| # | Question | Decided | Reason |
|---|---|---|---|
| 0 | Which option? | A, as section 5 describes it | It is the only one that saves space in every write mode and keeps `data/` as committed rows for other tools |
| 1 | Events are not sent for a long time (`gcs`) | Do not free. The unsent runs and the table before the first of them keep their staged parts, and `status` says why. An `append_deduped` table with events therefore always keeps two copies. Turning events on for a table with the one-copy version is refused: load it in full in a new location | Losing events, or showing old and new rows together in the folder, is worse than a second copy |
| 2 | Compacted tables (`gcs`) | One copy or compacted, not both. The refusal looks at the version of the publication record, again just before compaction deletes. A compacted table keeps two copies until its list is replaced | A merged file cannot be the place of its parts, because the proof is the size and SHA-256 of each part |
| 3 | Earlier versions of tables | A conversion removes them. `ops clean` does so only with `v4.json`, and never where Iceberg is or was used | They are most of the space (83% against 17%), the conversion asks first, and the staged parts of an Iceberg table are the table |
| 4 | A file changed by hand | The command stops and names it, as for a deleted one | Its rows were never committed |
| 5 | Existing Pipelines | Change only by a command | An upgrade can then be undone, and nobody loses the second copy without a question |
| 6 | Releases | Two. The first also writes and checks places, and frees nothing | Places are proved on real stores while the second copy exists, and the release to go back to has used them |
| 7 | New Pipelines | One copy is an explicit choice first, and the default one release later at the earliest | From birth it would take away the way back to 0.1.7 with no question |

A store that ignores conditional requests keeps two copies ([5.8](#58-the-condition-test)), because the single copy depends on them.

## 14. Not covered, not verified

- No code was written. The races and crashes were followed in the code and searched in the [model](#what-a-model-has-checked), not provoked on a store. The numbers of A to D are estimates; only section 2.4 and the table of section 9 are measurements, of one shape of data on one machine.
- The loopback server is not Amazon S3. Its counts are requests the binary sent, not latency, cost or proof of the service's behaviour. The other two object stores were not counted; their clients make the same steps with other calls.
- What the services do atomically comes from their documentation, read on 2026-12-31. That a rename on Azure is atomic for one blob was not found stated on the page cited, and nothing here depends on it.
- Today a marker that claims a folder is written before the publication record. The model leaves it out. Whoever implements 5.1 has to say on which side of the list record it goes, and add it to the model of test 16.
- Whether old Iceberg snapshots exist cannot be known from the control records; the conversion can only ask.
- Of the older releases, only the contract check was read (0.1.0, 0.1.2 and 0.1.5 look one version ahead, as 0.1.7 does). None but 0.1.7 was run. Test 11 covers them.
