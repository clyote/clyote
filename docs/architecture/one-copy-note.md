# One copy of each committed row

Status: proposed, not approved. Only the owner changes this line.

Written on 2026-12-31 against commit `f229eac6` (0.1.7). Line numbers are of that commit. No product code
exists for this note. Marks: **measured** is a number the released 0.1.7 binary gave, **read** is a fact
of the code or of a store's documentation, **estimated** is arithmetic on the two.

Reader: someone who knows the [output contract](../reference/output-contract.md) and will implement this, or
has to say yes or no to it. The decisions left to the owner are in [section 13](#13-decisions-for-the-owner).

## 1. The proposal in short

A `gcs`, `s3`, `azure_blob` or `local` destination keeps each committed row twice: as a **staged part**
under `_clyote/staging/`, which the commit pointer names, and as a **published file** under `data/`, which any
tool reads. Each earlier version of a table that a run replaced stays as staged parts too, for ever.

Proposed: keep the published file. After a commit, copy the part to `data/` as today, record where it is,
prove the file, then delete the staged part. The commit pointer does not change and stays the truth.

- An append table takes 50% less space. A table replaced on every run stops growing with the number of runs:
  83% less after six runs in the measurement, more after sixty.
- Each run that writes rows makes a fifth to three tenths more requests.
- `data/` is no longer a copy that can be thrown away. A file deleted there is a lost part, and commands
  stop and name it.
- Clyote up to 0.1.7 refuses a converted Pipeline, and there is no way back.
- A bucket that keeps deleted objects (soft delete, object versions) saves less, or nothing, until it lets
  them go. See [section 7](#7-earlier-versions-of-a-table).

## 2. Today

### 2.1 Order of a run

1. Parts go to `[<prefix>/]_clyote/staging/<pipeline>/<run>/<attempt>/<stream>/[partition_date=D/]part-NNNNN.<ext>`.
2. Each new part is verified, then one compare-and-swap of the commit pointer makes them visible
   (`core/core/src/commit/publish.rs:240`).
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
| `clyote query` | `cli/transform/src/query.rs:201` | `batches` |
| `clyote export` | `cli/ops/src/commands/export.rs:1009` | `read_verified_part` |
| `view` source | `adapters/clyote-view/src/lib.rs:1057`, `:1087` | `read_origin_rows`, `read_origin_batches` |
| Inputs of `transform` and `enrich` stages | the same crate, through `core/runtime/src/derived/shared.rs:111`; a backfill through `cli/enrich/src/run/backfill.rs:165` | `read_output` |
| Deduplicating run, whole table or file by file | `core/core/src/execution/execute_commit.rs:754` | `execute_and_commit_unsettled` |
| View, checkpoints, resumed runs | `commit/view.rs:72`, `commit/checkpoint.rs:91`, `commit/continuation.rs:674` | `resolve_stream_view_inner`, `swap_active_run`, `decide` |
| Repair | `core/core/src/execution/runner/repair_dedup.rs:543`, `runner/repair/replace.rs:192`, `runner/repair.rs:817`, `execution/repair_range.rs:495` | `read_folder`, `plan_replacement`, `read_merge_view`, `count_view_by_data` |
| Repartition | `cli/ops/src/commands/repartition.rs:983`; proofs in `commit/repartition/provenance.rs:162`, `:591` and `commit/continuation/maintenance.rs:179`, `:398`, `:568` | `rewrite_resumable`, `prove_maintenance_batch`, `verify_producer_batch` |
| `ops clean --files`, attachments copy | `commit/gc.rs:292`, `cli/ops/src/commands/attachments.rs:831` | `strike_file_references`, `inventory_pass` |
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
| `clyote ops publish files` (`gcs` only) | `cli/ops/src/commands/flat_parts.rs:283`, `backend` | copies, retires; `--prune` and `--compact` delete |
| `serve` maintenance (`gcs` only) | `providers/gcp/gcs/src/maintenance.rs:734`, `collect_flat_parts` | copies, retires, prunes |
| Prune | `core/object-store/src/flat_parts/prune.rs:46`, `prune_flat_parts_counted` | deletes names outside the current list |
| Compaction | `core/object-store/src/flat_parts/compaction.rs:350-450`, `compact_day` | merges the files of a closed day, deletes them |
| The loser of a race | `core/object-store/src/flat_parts/sweep.rs:81`, `remove_if_superseded` | deletes the copies it made |
| External tables, DuckDB, pandas, dbt over the folder | outside Clyote | read by listing, with no order and no proof |

None of the four publishers holds the run lease; the compare-and-swap of the publication record orders them.

Deleters of staged parts: `clyote ops clean pipeline` (`gcs` and `local`; `cli/ops/src/commands/gc.rs:197`, `gc/local.rs:95`),
the staging collector of `serve` maintenance, `repair --dedup replace` and `repair --abandon` (`commit/repair_replace.rs:176`, `:272`). `ops clean`
keeps whatever the view, a resumed run, a maintenance record **or the history** names (`commit/gc.rs:103-185`).

The dbt example reads the output of `clyote export` and not `data/` ([dbt](../operations/dbt.md)). The orchestrator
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
   parts. No command reads an earlier version of a table today, and none will after this.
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
| Requests a run (estimated) | +22% to +29% | about the same | -36% to -51% | none more; the collection lists and deletes |
| Older binary | Refused | Refused | Keeps working on what is there, and publishes `data/` again | Keeps working |
| Breaks | Nothing of section 3 | 1, 2 and 7 | The reason `data/` exists | Nothing |

**Why not B.** It is the fewest bytes and requests, and the only option in which a tool that lists the folder reads rows
no commit ever named. A list of good files beside the data would help Clyote's readers and no one else's.

**Why not C.** `data/` is what the other tools read. The local store cannot take its place: its objects lie under hashed
names behind a header of 20 bytes and the name.

**D is the fallback.** It is small, reversible, needs no new record version, and gives a table that is
replaced on every run most of the saving. If the owner says no to A, build D. A contains it: see decision 3.

**Moving instead of copying (E)** is A with one step fewer and not a design of its own, because only one of the four stores has it:

| Store | Create only if absent | Delete one exact object | Move in one atomic step |
|---|---|---|---|
| `local` | Yes: a synced temporary file and a hard link | No generation in `data/`: size and SHA-256 are compared before the delete, not in one step with it | A rename is atomic, but a store object has a header, so the bytes differ and it cannot become the published file |
| Google Cloud Storage | Yes, `ifGenerationMatch=0` | Yes, by generation | [Yes, `objects.move`](https://docs.cloud.google.com/storage/docs/json_api/v1/objects/move), within one bucket, with preconditions |
| Amazon S3 | Yes, `If-None-Match: *` on [writes and copies](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) | Yes, [`If-Match` on delete](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-deletes.html) | No in general purpose buckets; [`RenameObject`](https://docs.aws.amazon.com/AmazonS3/latest/API/API_RenameObject.html) is for directory buckets |
| Azure Blob Storage | Yes, [Copy Blob](https://learn.microsoft.com/en-us/rest/api/storageservices/copy-blob) with `If-None-Match: *` | Yes, by ETag | Only a [rename](https://learn.microsoft.com/en-us/rest/api/storageservices/datalakestoragegen2/path/create) in an account with a hierarchical namespace |

No store changes two objects in one step, so "the copy exists and the original is gone" is never atomic with a control
record. The protocol below must therefore survive a cut between any two requests; a move would only remove one of the
cuts, on one store. It can be added later inside that store's client.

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
  part's position in the list, so the entries are in the order of the view.
- `name` is the whole object name in a bucket. For `local` it is relative to the destination's base folder, so that a
  project can be moved.
- 400 entries of two names of at most 1,024 bytes stay under the 1 MiB limit of a control record. Usual entries are about 400 bytes.
- An append rewrites the last record of the list. A replaced list starts new records under its own `<base>`.

A second record says which lists count, `pipelines/<pipeline>/places/<stream>.json`:

```json
{
  "schema_version": 1,
  "current": { "table": "orders", "base": 12 },
  "former": [{ "table": "orders", "base": 8 }]
}
```

`former` is needed because a new list can hold parts whose only copy is a file of the list before it: a merge file by file keeps most parts,
and a changed `raw_name` starts a new table from the files of the old one. The list being replaced moves to `former` before the first copy
of the new one. An entry leaves `former` in step 4, or at once when the view names none of its parts. A reader needs neither the name of the
table nor the destination document, which a `view` source does not have.

Keyed by list and not by run: a table of 1,000 runs with one part each is read with 4 more requests, not 1,000.

**Base folder of a local store.** Every opener must know it: `core/destinations/src/local.rs:31`, `:118`; `core/runtime/src/flat_parts.rs:466`;
`cli/ops/src/commands/gc/local.rs:77`; `adapters/local/src/local_destination.rs:232`; `cli/extract/src/commands/serve/readiness.rs:284`; and
a `view` source, whose `origin.path` names the store alone. The store therefore keeps `published-base.json` at its root: the relative path from the store to
the base folder, written when the first place is written. With a `control` block the base is the destination's own folder.

### 5.2 Reading

A Pipeline has places only when `output-contract/v4.json` exists ([section 9](#9-older-binaries)). Otherwise nothing below applies and no request is added.

- **Two ways, one proof.** A part can be read at its place or at its staged path. Either is good only when size and SHA-256 match the
  pointer's reference. The generation in the place is a shortcut, not a condition: a file that was restored with the right bytes is accepted.
- **To read** a part of the view: the place first, then the staged path. **To verify** a part a run has just written: the staged path first.
- The places of a stream are loaded once for each open store: the record of its lists, then `ceil(parts / 400)` records for each list. A part is looked for in `current`, then in `former`.
- The stores answer "absent", "another generation" and "other bytes" with one error, `InvalidPreparedOutput`, and the shared store contract
  demands that (`commit/store_contract.rs:330`). This design keeps it. `StoreFailure`, an unknown answer, ends the read and never leads to the other way.
- When neither way is good, read the places again and try once more, since the list may have moved. Then read the pointer:
  - the view no longer names the part: **the table was replaced while it was read**. `query` starts again once with the new pointer. Every other reader
    stops with `CLY-TABLE-REPLACED-WHILE-READ` and "run the command again". Nothing was written by it.
  - the view still names it: the file is missing or changed, [section 8](#8-a-file-that-is-missing-or-changed).

The publication takes the source of a copy by the same rule, so a kept part of a replaced list is copied from its old published file.

### 5.3 Writing

```
commit
0  a replaced list: put the list before it in `former`
for each window of 1,000 parts
  1  copy to data/, create only
  2  write the places of the window
  3  save `verified` in the publication record
4  delete the files of the replaced list, its places and its entry in `former`
5  events
6  free: delete the staged parts
```

- **Places come before `verified`**, so `verified` means "copied, and its place is written". The labels that names are made from are dropped after each
  window (`flat_parts.rs:1277`), so a name could not be worked out later.
- **A publisher that loses a save** deletes only copies it created in the current window, before step 2, whose names are outside the winner's list. A file with a
  place is never taken back: the winner may have freed the staged part already.
- **Step 4 is guarded.** It first checks that each position of the current list has a place under the current `<base>`. If one has none, nothing is deleted and the
  stream stays pending. The zero-row file of `empty_part` stands for no part and needs no place. The folder of a former `raw_name` is left as it is, as today.
  It also deletes the staged parts of the replaced list that were never freed, when conditions 3 to 5 below allow it. A list that was replaced before any publication saw it
  has no places, so its staged parts wait for `ops clean`.
- **Step 6, for each part in order**, after `confirm_place` (every operation that deletes asks it just before, `commit/port.rs`):
  1. read its place again;
  2. prove the published file. In a bucket: it still has the generation that our own copy, or a full read, gave it. On `local`, where every published
     file has generation 1: size and SHA-256;
  3. delete the staged part at its exact generation. Already gone counts as done.

  A new field of the publication record, `freed`, counts how far it got, and is saved every 1,000 parts or 30 seconds, as `verified` is.
- The step uses the publication's time budget. What does not fit is done by the next publication. A stream whose `freed` is behind is not an error and
  does not change the exit code of a run.

A stream's parts are freed only when **all** of these hold. They are checked inside the publication, so that all four publishers obey:

1. `v4.json` exists and the publication record has the one-copy version ([section 9](#9-older-binaries)).
2. The compaction record of the table has no `outputs` and no `pending`. Order matters: the one-copy version is saved first, then the compaction record is read.
   Compaction writes `pending` before its output and reads the publication record again before it deletes, so one of the two always sees the other.
3. No table format ever named the parts. A new record, `pipelines/<pipeline>/table-format.json`, is written before the first Iceberg snapshot of a stream.
   Today nothing in the control records says that a snapshot was made. `table: iceberg` on a table whose parts were freed is refused before the run.
4. No unsent event needs them ([decision 1](#13-decisions-for-the-owner)).
5. Nothing else in the pointer names them: an active run, a resumed run, a repair or a repartition that has not ended. The reference sets are those of `commit/gc.rs`.

### 5.4 What a crash leaves

| Killed after | On the store | An outside reader sees | The next publication |
|---|---|---|---|
| parts staged, no commit | unnamed staged parts | the former table | nothing to do; `ops clean` collects them |
| the commit, 0, or part of 1 | staged parts, some files; kept parts at their former places | the former table and some new files | goes on at `verified`; a file already there is proven and kept |
| 2 | both copies of the window | the same | finds the files and places, saves `verified` |
| 3, last window | both copies | the new files, and the replaced ones | step 4 |
| part of 4 | both copies of the new list | the new files and some replaced ones | step 4 again |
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
list is replaced meanwhile, the older publisher loses its next save and stops.

**A long read during an overwrite** always finishes today, because the old parts stay. With one copy it can stop with `CLY-TABLE-REPLACED-WHILE-READ`. A stage that reads the table of a
Pipeline on another schedule can meet this; its next run succeeds.

### 5.6 Requests

Estimated from the measured runs and the steps above, for one stream:

| Run | Today (measured) | With one copy |
|---|---:|---:|
| `append`, nothing new | 42 | 42 |
| `append`, 1 part | 55 | about 67 (+22%) |
| `overwrite`, 3 parts | 68 | about 88 (+29%) |
| `append_deduped`, 2 parts | 72 | about 91 (+26%) |
| `overwrite_deduped`, 2 parts | 62 | about 79 (+27%) |

About 9 to 13 control requests a table and run, and three for each part: look at the file, look at the staged part, delete it. Copies are not fewer: each part is still
written once by the run and copied once by the store.

### 5.7 Permissions

An identity that only reads (`query`, `export`, a `view` source, a stage with its own identity) needs `get` on `data/`, or on the `path` of the destination, besides `_clyote/`. Runs already have it.

## 6. What each command does

| Command | On a one-copy table |
|---|---|
| `run`, stages included | As today, then step 6. The line `Committed output:` and `outputs[].uri` as printed name the published file when it has a place. The **stored** run record keeps the staged path, because a replay must give the same bytes |
| `run` again with an old idempotency key | An output that cannot be read and that the current view does not name counts as replaced, and the stored outcome is returned |
| `query`, `export`, `view`, stages | Read by [5.2](#52-reading) |
| `status` | Reads no part. Adds for each table `copies: 1` or `2`, and the reason for 2: `not converted`, `events pending`, `compacted`, `table format`, `freeing pending` |
| `repair` | Reads by 5.2, commits as today; a replaced part has one copy to delete, in step 4. `--abandon` is unchanged: a staged part that is gone counts as deleted |
| `ops repartition` | Reads by 5.2, writes and commits new parts. The old ones go in step 4, once the repartition has ended |
| `ops clean` | Lists staging as today. The history no longer protects a part (decision 3); unsent events and all other references do. Never deletes under `data/`. Works for `s3` and `azure_blob` too, which refuse it today |
| `ops clean --files` | Reads the parts by 5.2; one part it cannot read stops it before any deletion, as today |
| `ops publish files` | Works for all four types, not `gcs` alone: finishes a pending publication, step 6 included, and lists the folder to name missing files |
| `ops publish files --prune` | Unchanged; guarded as step 4 |
| `ops publish files --compact` | Refused for a table with a freed part, `CLY-COMPACTION-ONE-COPY` (decision 2) |
| `ops publish files --one-copy` | New: converts, [section 10](#10-existing-data) |
| `serve` maintenance | As `ops publish files --prune`. It gets the contract check that it lacks today |
| Landed files and their copy | Files a run lands as they are have one copy already and are not part of this |
| `reset state` of one stream | Clears the cursor only |
| `reset state --start-over` | See below |

### `reset state --start-over`

It makes a new, empty control place current. What it leaves:

- **In the former place:** the pointer, publication records, places, compaction records, `table-format.json` and `v4.json`. They are control records, so
  they stay behind together, or are lost together.
- **Beside the data:** `place.json`, now naming the new place, the owner records, every file in `data/`, and the staged parts that were not freed.

Then, in this order:

1. The next run finds no contract record, so the Pipeline is new and is one-copy from its first run. It commits.
2. The publication finds files in the folder and no record: `published_name_taken`, as today. Nothing is copied, so nothing is freed, and the staged parts are the good copy. `query` and `export` are right.
3. A person moves the folder away. The next run publishes the whole table and frees it.
4. `ops clean` removes staged parts that only the former records named. It never touches the files in `data/`.

A run that had started before the start-over is stopped by `confirm_place` before it deletes anything.

What is new: **the former folder in `data/` may be the only copy of the earlier rows.** The warning of the command becomes: "Before that run, move the published folder of each stream away, and
keep it until the new load is complete: the rows in it have no other copy." Bringing back an older backup of the control records does not bring back a table that was replaced since: its files are gone, and reads name them as missing.

## 7. Earlier versions of a table

| | Today | One copy |
|---|---|---|
| After a run that replaces the table | The old staged parts stay for ever; the old files in `data/` go | Both go, in step 4 of the same run |
| When the publication is cut | Old files stay until the next one | The same |
| Table of size S after N such runs | `N x S`, and S in `data/` | S |
| Erasing a person's rows | Only in a new location | An `overwrite` removes them from the store, subject to the bucket's own retention |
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

With one copy this is a lost part. The owner decided that a **deleted** file stops the command and is named. A **changed** file is
[decision 4](#13-decisions-for-the-owner); the table shows the recommendation, which is the same treatment.

The refusal: `CLY-PUBLISHED-FILE-MISSING` or `CLY-PUBLISHED-FILE-CHANGED`, the table, the first file, and how many of the parts looked at are affected. "Changed" means that a file is at the place and its size or SHA-256 is not that of the commit.

| Command | Missing | Changed |
|---|---|---|
| `query`, `export`, `view`, stages, attachments copy | Refused; nothing is printed as complete, nothing is committed | The same |
| `run`, `append` | Goes on: it does not read old parts. It does not notice | The same |
| `run`, `overwrite` or `overwrite_deduped` | Goes on; the new table heals it | Goes on; the changed file is deleted with the old list |
| `run`, `append_deduped` | Refused before the commit: it must read the table | The same |
| `repair`, `ops repartition` | Refused before the commit when they read the part | The same |
| `ops clean` | Goes on: it compares names | The same |
| `ops clean --files` | Stops before any deletion | The same |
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

1. **`output-contract/v4.json`**, written before the first staged part of a new Pipeline or before the first deletion of a conversion. Readers and runs look one version above their own (`commit/contract_version.rs:78`).
2. **The version of each publication record.** Today 2 to 5 (`flat_parts.rs:70-79`). New: 6 for a table under `raw/`, 7 for one under `data/`, both one-copy. The new build reads 2 to 7. The two places that set the version (`:1117`, `:1171`) must never lower it. It stops
   the paths that make no contract check: an old `serve`'s publication, prune and compaction.

The new build separates two questions that are one today: it **may read** versions 3 and 4, and **may write** both, each in its own form. It looks at version 5 first, which costs one read more on a Pipeline that was not converted. `CONTRACT_VERSION`, which is written into each Parquet file, stays 3: the rows do not change.

**Measured with 0.1.7**, with the records written by hand on the loopback server:

| Lock | Command | Result |
|---|---|---|
| `v4.json` | `run` | exit 3, `CLY-CONTRACT-VERSION-NEWER`, no write |
| `v4.json` | `query`, `export` | exit 2, the same code, no write |
| `v4.json` | `status` | works |
| Record version 7 only | `run`, `append` | commits its rows; the publication is left pending with a warning (`control_state_invalid`); no write under `data/` |

An old run that started before the conversion can fail when it reads a freed part. It commits nothing then. Old `serve` processes should be stopped first all the same: their logs would fill with refusals.

**One reader breaks on purpose.** The output contract tells outside programs to use the publication record as a boundary. Its fields stay, its version changes, and a program that checks the version must learn 6 and 7.

## 10. Existing data

**Nothing changes by upgrading.** An existing Pipeline has `v3.json` and no `v4.json`. The new build goes on with two copies, and 0.1.7 can still be put back. A Pipeline that is new to the new build is one-copy from its first run; a stage takes the form of its Pipeline.

An existing Pipeline is converted by a person:

```sh
clyote ops publish files pipeline orders --one-copy --plan   # what it would free, what it cannot; changes nothing
clyote ops publish files pipeline orders --one-copy          # asks; --yes without a terminal
```

It covers the Pipeline and its stages. For each of them:

1. Refuse while a run holds the lease. Refuse `table: iceberg`. Ask the person to confirm that the tables were never published as Iceberg, because older releases kept no record of it.
2. Finish a pending publication.
3. List each table's folder once, at most 1,000,000 files, and match files to the list by number. Read each file once in full, prove it, and write its place.
4. Write `v4.json`, then raise the version of each publication record.
5. Free the staged parts of the current list by [5.3](#53-writing).
6. Remove the staged parts of earlier versions, when decision 3 is yes.

| Interrupted in | State | Again |
|---|---|---|
| 1 to 3 | Two copies; the old binary still works; places are read by nobody | Starts over. A part whose place still matches its number and generation is not read again |
| 4 | No older binary from here on. Both copies are there | Goes on |
| 5, 6 | Some parts once | Goes on at `freed`. An ordinary run goes on with 5 as well |

- **Extra space meanwhile: none for rows.** Nothing is copied when the publication is up to date; places take about 0.4 kB a part. A pending publication needs its own copies first, at most the size of the table.
- **Time:** one full read of the published table. In a bucket that is billed traffic when the command runs outside the region.
- **What it saves**, on the measured `overwrite` table: 17% from step 5 alone, 83% with step 6.
- **Not converted, and said so by name:** tables with a compaction record, tables over 1,000,000 files, tables that keep two copies because of events, and tables with a missing or changed file, where the staged part is the good copy and stays.
- After the conversion every later list is freed by the run that writes it.

## 11. Tests

In the gate, on `local` and on an in-memory store with stop points; the object stores on their emulators, where those jobs run.

1. **Crash after each request** of steps 1 to 6 and of each step of the conversion, then a run, `query` and a listing: every row once, no lost part, counters not lowered.
2. **Races**, both orders: two publishers of one list; a list replaced between the copy and the places; a read of kept parts while their list is replaced; the loser of a save after the winner freed; compaction against step 6; a start-over against step 6; a read against a replaced list, with the one retry of `query`.
3. **The shared store contract**, for each store: place only, staged only, both, wrong bytes in either, unknown failure in either (it must end the read).
4. **Every row of the table in section 8**, by command and exit code, on `local`.
5. **Every write mode**, with checkpoints, a resumed full refresh, date partitions, a merge file by file, an empty table with `empty_part`, a changed `raw_name`, `repair` with each `--dedup`, `repartition`.
6. **Events:** the service down for three runs, then up, in each write mode; events turned on for a table that was freed.
7. **Iceberg:** files to Iceberg and back, in each order; the refusal of 5.3.
8. **Older binaries:** 0.1.0, 0.1.4 and 0.1.7 against a converted store, each command of section 6, and `serve` maintenance: no change to any object. The new build on stores written by them, converted and not.
9. **Limits:** 400 places with the longest names; 4,096 days in one run; 100,000 parts.
10. **Space and requests:** the loads of 2.4 again, in the pull request that turns the feature on, with the table of 5.6 replaced by measured numbers.
11. **Start-over**, on `local` and with a `control` block, following the four steps of section 6.

Not provable there: conditional deletes of the real services, buckets with versions, soft delete or retention, and very large tables. The release notes say so.

## 12. Rollout

| Piece | Holds | Deletes anything new |
|---|---|---|
| P1 | Places record, two-way reading in all stores, the base folder, the split contract check | No |
| P2 | Places in the publication, source of a copy, no take-back, guarded step 4 | No |
| P3 | Refusals, retry of `query`, run records, printed names, `status`, `table-format.json`, `ops publish files` for all four types | No |
| P4 | Step 6, one-copy from birth, `--one-copy`, `ops clean` for earlier versions and for all four types | **Yes** |
| P5 | Tests 8 to 11, documentation, release notes | No |

Recommended: **two releases.** The first has P1 to P3: it reads and writes a one-copy store correctly, never makes one, and starts `table-format.json`. The second has P4 and nothing else. A person who converts can then go back one release, and fleets
can upgrade every machine before the first conversion. The second release is a `0.x.0`, because data moves to another place ([release numbers](../operations/release.md#which-number-comes-next)).

Order for a user: upgrade every machine and `serve`; look at `--plan`; remove expiry rules from `data/`; decide on soft delete and versions; convert one Pipeline; compare counts; convert the rest.

### The warning

First lines of the release notes and of the upgrade page:

> **`data/` is now the only copy of your rows, for every new Pipeline and for each one you convert.** Do not delete, move or edit files in `data/`, and remove every expiry or lifecycle rule that covers it: a rule that was harmless before now
> deletes the table. Clyote 0.1.7 and earlier refuse such a Pipeline, and it cannot be converted back. Upgrade every machine and every `clyote serve` first. Pipelines you already have stay as they are until you run
> `clyote ops publish files pipeline NAME --one-copy`. Earlier versions of a table are no longer kept.

What the command asks before it converts:

> This frees 41.2 GB of 82.4 GB for Pipeline `orders` and its 2 stages. Afterwards the files in `data/` are the only copy of the rows, Clyote 0.1.7 and earlier can no longer read or write this Pipeline, and this cannot be undone. Earlier versions of 3 tables are removed. If any
> of these tables was ever published as Iceberg by an earlier release, stop here: its snapshots name the files this removes. Type the name of the Pipeline to go on:

### What cannot be undone

- A converted Pipeline. The ways back are a new location with a full load, or the bucket's own versions. There is no command that makes a second copy again.
- Freed staged parts and earlier versions of tables.
- A table published as Iceberg by an older release and converted after a wrong answer: its snapshots lose their files.

### Pages of this repository that change

`docs/operations/`: `personal-data.md` (erasing rows), `upgrading.md`, `run-locally.md`, `bigquery-external-table.md`, `automatic-maintenance.md`, `commit-pointer-archive.md`, `repartition.md`, `dbt.md`. `docs/reference/`: `output-contract.md` (layout, boundary, version 4), `delivery-guarantees.md`, `repair.md`, `cli.md`,
`diagnostics.md`, `destinations/` (`README.md`, `gcs.md`, `s3.md`, `azure_blob.md`, `local.md`, `iceberg.md`), `sources/view.md`. Also `docs/destination-events.md`, `deploy/orchestrators/dbt/README.md`, `README.md` and `CHANGELOG.md`.

## 13. Decisions for the owner

Already decided: one copy that older versions cannot read, with no way back, is accepted in principle, with the warning first in the release notes; a file deleted by hand stops the command and is named.

| # | Question | Recommendation | Otherwise |
|---|---|---|---|
| 0 | Approve option A? | Yes | Build D: no saving for `append`, two thirds for tables that are replaced, nothing to undo |
| 1 | Events are not sent for a long time (`gcs`). Deleting the parts loses events; holding the old files in `data/` shows rows twice | **Do not free yet.** The table keeps two copies, `status` says why, no event is lost and the folder stays right. An `append_deduped` table with events always keeps two, because the next run's events need the table before it. Turning events on for a freed table is refused, with the way out: load it in full | Delete, and warn that events were lost |
| 2 | Tables already compacted (`gcs`), and compaction later | **A table is one-copy or compacted, not both.** A compacted table keeps two copies until its list is replaced; a freed table refuses `--compact`. A merged file cannot be the place of its parts, because the proof is the size and SHA-256 of each part. Compaction as a commit of its own would lift this, later | Free only the days that were never merged: a state for each day in every later change |
| 3 | Remove earlier versions of tables, in a conversion and in `ops clean`? | **Yes.** It is most of the saving (17% against 83%), and new runs keep none anyway | Keep them until the location is deleted |
| 4 | A file changed by hand | **Stop and name it**, as for a deleted one. Its rows were never committed | Read it with a warning: Clyote then returns rows no run wrote |
| 5 | Convert existing Pipelines by a command, or by the first run after an upgrade? | **By a command.** An upgrade then stays reversible, and nobody loses the second copy without a question | By the first run: no step to forget, and no way back from an upgrade |
| 6 | One release or two? | **Two**, the first only able to read one-copy stores | One: simpler, and no release to go back to |
| 7 | New Pipelines one-copy from birth? | **Yes**, in the second release | A setting, which is one more thing to explain |

## 14. Not covered, not verified

- No code was written, so the numbers of A to D are estimates; only section 2.4 and the table of section 9 are measurements, of one shape of data on one machine.
- The loopback server is not Amazon S3. Its counts are requests the binary sent, not latency, cost or proof of the service's behaviour. The other two object stores were not counted; their clients make the same steps with other calls.
- What the services do atomically comes from their documentation, read on 2026-12-31. That a rename on Azure is atomic for one blob was not found stated on the page cited, and nothing here depends on it.
- Whether old Iceberg snapshots exist cannot be known from the control records; the conversion can only ask.
- Of the older releases, only the contract check was read (0.1.0, 0.1.2 and 0.1.5 look one version ahead, as 0.1.7 does). None but 0.1.7 was run. Test 8 covers them.
