# `clyote enrich`: enrich what Clyote committed

`clyote enrich` is the enrichment tool. It reads the committed rows of a Clyote pipeline (a `view` source) or
Parquet under a storage prefix (a `files` source), calls a model for each row, and writes each output table to a
destination. In a Pipeline whose source is a `view` or a `files` source it is that Pipeline's destination: a bucket or a
directory (`gcs`, `s3`, `azure_blob`, `local`) or a table of `duckdb`, `postgres`, `mysql`, `snowflake` or `redshift`,
in a build that holds the destination type. `clyote validate` refuses any other type
(`CLY-DESTINATION-OPERATION-UNSUPPORTED`). A stage of a Pipeline that extracts, and a stage that names a `destination`
of its own, write to `gcs` or `local` only (`CLY-STAGE-DESTINATION-UNSUPPORTED`), and so does
[batch mode](#batch-mode-mode-batch). The `enrich` stages of a Pipeline document say what runs and which columns come
out; see `cli/enrich/examples/herbarium-memos` for a complete project and `clyote validate` for the offline check.

## Commands

| Command | What it does |
| --- | --- |
| `clyote validate` | Checks the documents, the `enrich` stages, the prompt and taxonomy files and the output table schemas. Exit code 0 or 2. |
| `clyote run pipeline --plan` | Prints what the next run would call and cost: items, model calls, results already in the cache, input tokens, the host the rows go to, an upper bound in tokens ("about" for a `chat_completions` or `ollama` model) and the USD figure of the price list, and for each operation the model it calls and its cost line (see [The model](#the-model)). The figures add up every output table of the stage; a call that two tables share is counted in each, and the run pays it once. Nothing is paid and nothing is written. |
| `clyote run pipeline --with-enrich` | Runs the stage after the extraction, if the source has one, and commits each output table as the pipeline `<pipeline>--<table>`. `clyote run pipeline PIPELINE.STAGE` runs one stage alone; with it, `--backfill <field>[,<field>]` fills named analysis fields for the rows that lack them, from the start of the input. |
| `clyote status pipeline PIPELINE.STAGE` | Read only. Lists the batch jobs of a stage and their phase, the holds of the installation ledger (one for each open batch job and one for each running invocation) and the tokens used in the period at each level. No model is called and nothing is written or released. See [Token limits](#token-limits). |
| `clyote enrich evaluate pipeline` | Runs one operation over a small labelled set for two or more models and prints each model's agreement with the labels and its cost. It calls the models. Unverified: see [Evaluating models on a labelled set](#evaluating-models-on-a-labelled-set). |
| `clyote ops clean pipeline <pipeline> --cache` | Removes the analysis field entries that no pipeline references and that are older than `--retention-days` (30); `--plan` lists them. See [Analysis](#analysis-fields-cached-one-by-one). |
| `clyote enrich release budget` | Takes back the reservations of a `clyote run pipeline --with-enrich` that died, by the ledger entry it printed (`--entry ID`). See [Token limits](#token-limits). |
| `clyote enrich propose taxonomy pipeline` | Drafts a taxonomy for a smart classification from a sample of the texts it reads. See below. |
| `clyote enrich approve taxonomy pipeline` | Checks an edited draft, stamps it approved and writes the approved taxonomy file. See below. |
| `clyote enrich detect drift pipeline` | Sums the stats of the committed runs over a window and drafts the next taxonomy version when the share of `other` passes the threshold. See below. |

A run takes the flags of `clyote run pipeline` and has its exit codes. The result of the stage adds `provider_calls`, `cache_hits`,
`cost_usd`, `skipped`, `items`, `input_tokens` and `output_tokens`. The default build of `clyote` holds the stage; a build
without the `enrich` feature runs a `clyote-enrich` executable found [as the one of a transform stage is](transform.md#where-the-stage-runs-from):
a missing one exits 2 with `CLY-COMPANION-NOT-FOUND`, one of another release with `CLY-COMPANION-INCOMPATIBLE`.

## Stages in the Pipeline

A Pipeline holds its `clyote enrich` work as named stages under `enrich`, a map from a stage id to a stage.
A stage names what it reads in `input`, `stream: <name>` for the rows `extract` committed, and holds the keys described below.
`outputs.<table>.schema` is optional. Without it the table has the columns `clyote show pipeline PIPELINE.STAGE` prints, with the key
columns typed from the input stream. For a table of a `transform` stage that declares no `schema`, they are typed from its
SQL, where its inputs declare their columns; else write the `schema` of the `enrich` table. Nothing else is checked
against that SQL. A declared schema is compared with those columns by `validate`, by `run pipeline --plan` and at
the start of `run`, before any model call: a column with another type (`ENR-STREAM-SCHEMA-TYPE-MISMATCH`), a required
column that can be null (`ENR-STREAM-SCHEMA-REQUIRED-NULLABLE`) and a column the stage does not write
(`ENR-STREAM-SCHEMA-PROPERTY-UNKNOWN`) are refused.

```yaml
enrich:
  tickets-raw-enrich:
    input:
      stream: tickets
    model:
      provider: vertex
      project: example-project
      location: global
      name: gemini-3.5-flash-lite
    budget:
      max_tokens: 50000000
      period: month
    outputs:
      tickets_enriched:
        primary_key:
          - id
        operations:
          topic:
            kind: classification
            from: input.body
            taxonomy:
              file: taxonomies/tickets-raw-enrich-topic.yaml
            propose:
              sample_size: 300
              max_labels: 20
              seed: 0
```

`clyote run pipeline` leaves enrich stages out unless it is given `--with-enrich`, because they call a model: see
[`clyote run pipeline` runs the stages](transform.md#clyote-run-pipeline-runs-the-stages). `clyote serve pipeline` runs an enrich stage of a
served Pipeline after each commit only when the stage says `serve: true`.

The stage reads the committed view of its Pipeline (its own `id`, destination store, `output.prefix` and format), so
`clyote run pipeline` must have committed first; `input` may also name a stream of another Pipeline of the project in the same
store and prefix (`pipeline: <id>` and `stream: <name>`). It writes its own tables through the output pipelines
`<stage>--<table>`, never the table of the stream it reads. Their files are in
`data/enriched/<source>/<table>/` (see [Where the files are](../reference/destinations/local.md#where-the-files-are)). The stage id names its state, its spend records and its
token limit, so each stage has a limit of its own, and editing a stage does not change what identifies the extraction.
The rules of stage ids, inputs and placement are the ones of [transform stages](transform.md#stages-in-the-pipeline).

A stage can read the table a `transform` stage of the same file wrote: name the stage and the table.

```yaml
input:
  stage: tickets-mask
  table: tickets_masked
```

The check of the project accepts that input when the transform stage writes to this Pipeline's store and prefix, and refuses an output no stage
writes or a stream that is not the output's table with `CLY-STAGE-INPUT-ELSEWHERE`; the
test `an_output_of_a_stage_is_an_input_by_its_output_id` in `core/core/tests/unit/transform/stage/tests.rs` covers it.
The tests in `cli/clyote/tests/stages.rs` run `clyote run pipeline --with-enrich` over such a Pipeline with a fake model.

`clyote run pipeline --with-enrich`, `clyote validate pipeline`, `clyote run pipeline --plan`, `clyote enrich propose taxonomy pipeline`, `approve taxonomy pipeline` and `detect drift pipeline` take one stage as `PIPELINE.STAGE`, needed where the
Pipeline holds more than one `clyote enrich` stage (`CLY-STAGE-REQUIRED`) and refused when it names none
(`CLY-STAGE-NOT-FOUND`). `clyote create stage --pipeline FILE --kind enrich` adds a stage from flags: the stream,
what the model reads (`--enrich-input text:COLUMN`, `file` or `files:CONTENT_TYPE_PREFIX`), the taxonomy or the default
one to propose and approve, the model and `--enrich-max-tokens`. The model is `--enrich-model PROJECT/LOCATION/NAME` for
`vertex`; for a [local model](#enrich-with-a-local-model-experimental) it is `--enrich-provider ollama --enrich-model NAME`; for a
[chat-completions endpoint](#chat-completions-endpoints-experimental) it is `--enrich-provider chat_completions
--enrich-endpoint URL --enrich-model NAME`, with `--enrich-api-key-secret REF` when it takes a key. For a stage that
reads a `view` or `files` source, `clyote enrich approve taxonomy pipeline` can also write its backfill as
a Pipeline beside this one, described below.

## What a run commits, and what stops it

The input run reads the origin rows and writes nothing. When it has read them, each output table is enriched and
written by a nested run of the pipeline `<pipeline>--<table>`, deduplicated on the table's primary key (the
greatest `order_by` wins; `_clyote_enrich_enriched_at` by default). The origin cursor moves only after every table has committed.

- Rows whose audio status (`audio.status`, `_clyote_file_status` by default) is not in `audio.status_in` are skipped
  and counted. A stream without that column has no status gate.
- A record that lands several files (`_clyote_files_json`, a JSON array as text) is read with `audio.list: _clyote_files_json` and
  `audio.pick.content_type_prefix`, for example `audio/`. The first element whose `content_type` starts with the
  prefix and whose `status` is in `audio.status_in` is the audio of the row. A row with no such element is skipped and
  counted as `no_file`. `list` and `pick` go together, and with them the single-file columns (`path`, `sha256`,
  `content_type`, `size`, `status`) are not named. The cache key and the operation digest do not change: they come
  from the model and the operation, and the audio is keyed by its own SHA-256.
- A row that fails, when others of the window were answered, is committed with `_clyote_enrich_status` `failed` or
  `partial` and the error in `_clyote_enrich_errors_json`, and the run says how many (`rows_failed`). That holds for an error a repeat cannot fix (a blocked answer, an unsupported file), and
  also for one it could (a model that is overloaded) when other rows of the window succeeded: the cursor moves on, so
  the next run does not ask for that row again. Look at `_clyote_enrich_status` after a run, and use `--backfill` to ask
  again.
- Every column `clyote enrich` adds to a row starts with `_clyote_enrich_`. An operation name starts with a lower-case letter, so no
  operation can take the name of a row column.
- The run fails with exit code 3, commits nothing and leaves the cursor where it was when `enrich.<stage>.limits.max_calls_per_run`
  would be passed (`ENR-BUDGET-EXHAUSTED`), when 20 calls in a row fail (`ENR-CIRCUIT-OPEN`), when every row of the
  window failed on a retryable error, or when the installation's token ledger cannot be read or written
  (`ENR-TOKEN-LEDGER-UNREACHABLE`). Every paid result is already in the cache, so the next run, under a new
  idempotency key, makes only the calls that are missing.
- It ends the same way, at once, on an answer that every row would get: the server has no model of that name (404,
  `ENR-MODEL-NOT-FOUND`), it refuses the key (401 or 403, `ENR-MODEL-AUTH-FAILED`), or it refuses the model or a
  field every request holds (400, `ENR-MODEL-REQUEST-REFUSED`). A 400 about one text, such as one that is too long,
  fails that row only.
- When nothing answers at the model's address, the run says so (`ENR-MODEL-UNREACHABLE`) and ends the same way: nothing
  is committed. It applies to `chat_completions` and `ollama`.
- A run in which no row was answered is not a success either: every row that was asked failed, whatever the reason
  (`ENR-ROWS-ALL-FAILED`). The tables stay as they were, also with `write_mode: overwrite`. In batch mode the
  recorded failures are forgotten, so the next run submits those calls again.
- A token limit (below) is not a failure. The run stops before the call that would pass it, publishes nothing, leaves
  the cursor where it was and ends with exit code 0, the status `limit_reached` and a `limit` object.
- A SIGTERM stops the claiming of rows, lets the calls in flight finish and cache their results, and ends the run
  cancelled.
- The lease of the run is renewed every 50 ms while the calls run, so a window that takes longer than the lease time
  to live does not lose it.

## Operations that wait for a taxonomy

A smart classification with no approved taxonomy cannot run. A run says so with the status `waiting_for_taxonomy`,
exit code 0, `waiting_operations`, `rows_waiting` and the commands that give the labels.

- When no operation of the stage can run (each one waits, or reads the result of one that does), the input is not
  read, nothing is written and the cursor does not move. The first run after the approval reads everything that
  accumulated.
- When some can run, their columns are written, the waiting columns are empty and the cursor moves. The stage records
  in its destination, or in the place its `control` block names (`_clyote/control/enrich/<stage>/waiting.json`), which operations wait and where its input stood. The
  first run that finds one approved reads the input from there again: the rows are written over by key, results that
  are cached are not paid for, and the run is under the usual budget and limits. A run that stops at a limit leaves
  the record, and the next run goes on.

In both cases that first run reads every waiting row at once. Over `enrich.<stage>.limits.max_items_per_run` it
refuses (`ENR-ITEM-LIMIT`), and the waiting run says so beforehand, with the number to set. `run pipeline --plan` counts the
calls of that run.

## Run size

`enrich.<stage>.limits.max_items_per_run` caps the captured rows of the stage's input stream before guards, cache checks, or provider calls. The
default is one row per 64 KiB of instance memory (4,096 rows for a 256 MiB instance), rounded down. The
runtime takes the instance limit from `CLYOTE_INSTANCE_MEMORY_BYTES` or Linux cgroups and assumes 256 MiB
when it has neither. The limit counts each input row once, even when it feeds multiple output tables.
An oversized window fails with `ENR-ITEM-LIMIT` (exit code 3) before advancing the cursor. Use a smaller
origin window or set the cap explicitly for the instance. `clyote run pipeline --plan` shows the effective cap and whether
the window would exceed it. This cap is independent of `enrich.<stage>.limits.max_calls_per_run`.

Online runs decode and enrich up to 128 input rows at a time per table. The executor carries its rate
limits, budgets and breaker across batches, and releases the working rows after converting each batch
to Arrow. The destination publishes the output through the existing window commit. Local output
parts hold up to 512 rows.

## Run time

A run of the stage lasts 600 seconds unless `enrich.<stage>.limits.deadline_seconds` (20 to 86400) says otherwise.
Of those, a run holds back 10 seconds to commit and 20 for each output table it has to write. A limit at or under that
cannot commit anything, so the least that works is 31 for one table and 51 for two, plus the time of the reading and the
calls: `validate pipeline` and `run pipeline --plan` warn of it, and a run with rows to ask about is refused before the first call
(`ENR-FIELD-INVALID`).

A run again after one that ended between two tables holds back only the time of the tables still to write, and `--plan`
counts those tables too, also with `--backfill`: a table that is committed for these rows and did not change is not
counted. `validate pipeline` reads no stored state, so its warning is about a run that has every output table to write,
and says so.

Online calls are made at `rate.requests_per_minute` (60) at most, a minute's calls at once and then the rest at that
rate, so 1,351 calls take at least 21 minutes. With `budget.max_input_tokens_per_item` each call is two requests, as
its tokens are counted first. The end of the limit is not for calls, but for what is held back.

Where the least time and what is held back are over the limit, `run pipeline --plan` says so on the line after the least
time, and `run pipeline --with-enrich` says it as a `Notice` before the first call. The run is not stopped then: it may
stop at the limit and commit nothing. The answers it received are in the result cache, so running again goes on from
there. The line names a `deadline_seconds` with room for the run; where none up to 86400 has it, raise
`rate.requests_per_minute` as far as your provider allows, or run it more than once.

It is an estimate. The count is of the calls the cache does not hold, up to `limits.max_calls_per_run`, and a question
that several rows or tables ask alike counts once. The run can still make fewer calls, as where an answer leaves the next
operation nothing to read, and a slow model takes longer than the rate alone. The count before a run takes a twentieth
of the time limit at most (30 seconds of 600); where the cache is too slow for that, the run starts without the notice.

With `--json` the plan of the stage has `over_deadline`, only when it applies: `least_seconds`, `held_back_seconds`,
`deadline_seconds`, `suggested_deadline_seconds` (`null` when none fits) and `message`. A `mode: batch` stage is sent as jobs, which this rate does not hold.

## What a sample costs

[`clyote run pipeline NAME --sample`](../reference/cli.md#samples) leaves the `enrich` stages out. With `--with-enrich` it
runs them over the sampled rows, and it spends real money: the calls count in the token ledger and under the
limits of the stage. The sample has a result cache of its own, so **the rows paid for in a sample are paid for
again** by the run. Batch stages are left out of a sample.

## The result cache

Paid results are kept create-only (at most 1 MiB each). On GCS they live at
`[<prefix>/]_clyote/control/enrich/shared/cache/<operation>/<result_id>.json`. A local destination groups
concurrent answers and their billed usage in durable checkpoints under its hidden `.enrich-paid-*`
directory. A worker waits for its answer to be checkpointed before making it available to dependent work.
A retry can recover a checkpoint whose index was only partly published. The `result_id` is the SHA-256 of
the audio's own SHA-256 (or the input text), the operation's name and its digest, so a rerun, a relanded or
moved audio file, and a new pipeline over the same input reuse paid results. A change of model, prompt,
taxonomy or chat-completions `endpoint` changes the digest. `clyote run pipeline --plan` shows the effect before a run. The version lock of a taxonomy is written to
`[<prefix>/]_clyote/control/enrich/<pipeline>/taxonomies/<name>/v<N>.lock.json` before the run, and a version whose labels
changed is refused with `ENR-TAXONOMY-EDITED-WITHOUT-VERSION` (exit code 2).

With a `control` block, the answers, the locks and the other records of this page are in the place it names, not
beside the data, and the Pipelines whose block names the same place share the cache. See
[What `enrich` keeps](../reference/destinations/README.md#what-enrich-keeps).

## Batch mode: `mode: batch`

With `mode: batch` the model is asked in Vertex batch prediction jobs (`batchPredictionJobs`, REST, the same
Application Default Credentials and hardened client as `generateContent`): cheaper, and the answers come later. The
contract does not change. Rows, columns, events and what a `transform` stage reads are the same as in online mode, because the
result cache sits between the jobs and the rows. A window commits only when every call of it is answered, and the
rows are built from the cache exactly as an online run builds them. Only `_clyote_enrich_mode` (`batch`), the price and the
latency differ.

```yaml
enrich:
  tickets-enrich:
    # input, model and outputs as above
    mode: batch
    batch:
      submit_interval_seconds: 300   # how often uncached calls are gathered and submitted (at least 60)
      poll_interval_seconds: 60      # how often open jobs are asked for their state (at least 10)
      min_items: 1                   # submit only when this many different calls wait ...
      max_wait_seconds: 3600         # ... or when the oldest has waited this long
      max_open_jobs: 2               # the most jobs in flight
```

A run does what is due, in this order:

1. **Recover.** A job record whose job may not exist (a crash between writing the record and creating the job, or a
   create whose answer was lost) is completed: the job is looked up by its fixed name and created only when the
   provider has none.
2. **Collect.** When `poll_interval_seconds` have passed since the last poll, each open job is asked for its state. A
   succeeded job's output is read, and each line is matched to its call by the call key (the label `enrich_call` of the
   request, which the output echoes), never by its place. The answer is written to the result cache under the key an
   online call would use (the SHA-256 of what was asked, plus the operation digest). A line with an error status, or
   a call the job left out, is recorded as a failed call: its row is committed with `_clyote_enrich_status` `failed` and the
   error code, and the call is never asked online. A job that failed, was cancelled or expired is recorded and its
   calls are submitted once more; a second failure fails the window with `ENR-BATCH-JOB-FAILED` (exit code 3),
   committing nothing. A later run starts over with a first attempt.
3. **Submit.** The calls the cache cannot answer, and that no open job holds, go in one job when
   `submit_interval_seconds` have passed since the last submission, fewer than `max_open_jobs` jobs are open, and at
   least `min_items` calls wait or the oldest has waited `max_wait_seconds`. Rows that ask the same (the same model,
   prompt, input and settings) make one call: it is sent once, and every such row gets its answer. `min_items`,
   `queued_calls` and `max_calls_per_run` count these different calls, not rows, so a small window with many repeats
   may wait until `max_wait_seconds`. At most 50,000 calls and 64 MiB of requests go in one job (a larger request goes
   alone), and no more than its record holds: each different response schema is kept there once, up to 900 KiB in all,
   and a single schema over that stops the run with `ENR-BATCH-SCHEMA-TOO-LARGE`. The rest wait for the next
   submission. A call that reads the answer of another (a summary of a transcript) has no text to send before that
   answer arrives, so it goes in a later job: a window with such operations takes one submit interval per step.
4. **Commit.** A window with nothing left to ask is built and committed by the normal run. The executor finds every
   answer in the cache and makes no model call.

An output file of the provider is read whole, up to 256 MiB or half of the instance's memory, whichever is more.
A larger one stops the run with `ENR-RESULT-CACHE-FAILED` and a message that names the file and the memory it needs;
the job stays open, so a run with that much memory collects it.

A run that is still waiting ends with status `waiting_for_batch` and exit code 0, commits nothing and leaves the input
cursor where it was, so the next run reads the same window. It skips the calls an open job holds, so nothing is sent
twice. The JSON result adds `batch` with `open_jobs`, `queued_calls` and `submitted_job` (the job this run submitted,
or null).

**Prices and caps.** Set `enrich.<stage>.model.pricing` to the batch prices for a batch pipeline. Each
answer is priced from it, and `_clyote_enrich_input_tokens`, `_clyote_enrich_output_tokens` (thoughts included), `_clyote_enrich_cost_usd` and
`_clyote_enrich_model_version` are per row as online. The spend of the jobs a run collected is counted as that run's spend: in
its `provider_calls`, `cost_usd` and token totals, in its OpenTelemetry totals and in its stats objects. The daily
caps also count billed usage as soon as a job is collected, even while the window is waiting for other jobs.
A submission checks the stage total against that spend, the estimated cost of jobs in flight, and the new job's
estimate, and then the installation total against the ledger. A limit stops the submission with the `limit`
object of [Token limits](#token-limits). The cost of a job is added to the ledger when its results are collected.
Each job uses one model and can submit at most `enrich.<stage>.limits.max_calls_per_run` generation requests when that cap is set.

**State.** Everything lives in the destination's control area, under
`[<prefix>/]_clyote/control/enrich/<pipeline>/batch/`, so a restart, or another process, keeps the cadence. With a
`control` block it is in the place the block names, except `input/` and `output/`, which stay in the destination
bucket because the provider reads and writes them there:

| Object | Holds |
| --- | --- |
| `state.json` | last submit time, last poll time, and since when calls have waited |
| `jobs/<id>.json` | one job: its fixed name (`enrich-<pipeline>-<id>`), attempt, phase (`created`, `open`, `succeeded`, `failed`), the provider's job name, the response schemas its answers are checked against, the spend of its answers |
| `keys/<id>.json` | every call of the job: call key, operation and result id. Written, with the record, before the job is created |
| `input/<id>.jsonl` | the requests, one `{"request": ...}` line each |
| `output/<id>/` | the folder the provider writes its `predictions*.jsonl` in |
| `failures/<call_key>.json` | a call that failed in a job, with its error code |

A GCS destination keeps the input and the output as objects of its bucket, and the job reads and writes them by
`gs://` URI: the Vertex AI service agent of the project needs read and write access to the bucket. A local
destination keeps them as plain files, which only a loopback fake server reads (`file://`); a real endpoint refuses a
`file://` URI. A failure recorded for a call is final for that exact request; change the prompt, the model or the
taxonomy (the digest), or delete `failures/<call_key>.json`, to ask again.

**Clyote never deletes `input/<id>.jsonl` and `output/<id>/`.** The input holds the text of the rows as it was sent to
the model, personal data included, and the output holds the answers. Once a job is collected its answers are in the
cache, so you can delete both folders for it. [Personal data](personal-data.md) lists every place a row stays.

The GCS path is covered offline: `cli/enrich/tests/batch_gcs.rs` runs a batch against the fake Vertex and the fake Cloud
Storage of the `clyote-gcs-client` tests (`providers/gcp/gcs-client/tests/support/fake_gcs.rs`, a loopback bucket that keeps
many objects, lists and reads exact generations). It checks the create-only input upload, the output the provider
writes back, a failed upload, a missing output object, a partial output line and that no request leaves loopback.
A job that succeeded without an output object fails (`output_missing`) and its calls are submitted once more; a cut or
non-JSON output line leaves that call unanswered, recorded as `invalid_output`.

## The model

A stage names its model provider in `enrich.<stage>.model.provider`:

| Provider | Where rows go | Key | Price | Audio, batch, thinking |
| --- | --- | --- | --- | --- |
| `vertex` | Vertex AI in your project | Application Default Credentials | `model.pricing` | yes |
| [`ollama`](#enrich-with-a-local-model-experimental) (experimental) | your Ollama server, on this machine by default | none | zero, unless `model.pricing` says otherwise | no |
| [`chat_completions`](#chat-completions-endpoints-experimental) (experimental) | the endpoint you name | `model.api_key_secret`, or none | `model.pricing` | no |

With `vertex`, `clyote enrich` calls Vertex AI with the caller's Application Default Credentials: on your own
machine, what `gcloud auth application-default login` writes; in a job, its service account, or the file
`GOOGLE_APPLICATION_CREDENTIALS` names. The Pipeline holds no key for it. Each operation's `model` overrides
`enrich.<stage>.model.name` for generation, token counting, and batch submission. If you include `_clyote_enrich_model` in the
output schema, it contains the distinct model names that produced the row's results, including cache hits.
Multiple names appear in alphabetical order separated by commas. The column is null when no operation produced
a result. `_clyote_enrich_model_version` holds the first reported version in operation order.

By default, an HTTPS `enrich.<stage>.model.endpoint` must use `aiplatform.googleapis.com` or
`<region>-aiplatform.googleapis.com` on port 443. To send the Google bearer token to a trusted HTTPS proxy, set
`enrich.<stage>.model.allow_custom_endpoint: true` and name the host of the proxy in `CLYOTE_IDENTITY_HOSTS` where
`clyote` runs (`CLYOTE_IDENTITY_HOSTS=proxy.example`, or `proxy.example:8443` for another port). The document alone
does not send it: a run then stops with `CLY-EXECUTION-IDENTITY-HOST-REFUSED` and calls no model. A host of
`googleapis.com` and this machine need no name. A loopback HTTP endpoint with an explicit port receives a
placeholder token. `clyote enrich` sends a `file://` audio path inline only to a loopback endpoint or with
`allow_inline_audio: true`. The path of the audio must come from the `files` of a stream. Do not take it from a field of
the source: the file or object that the field names is then read and sent to the model.

The price list in `enrich.<stage>.model.pricing` applies to all models in the stage. It feeds the USD figures of reports and
plans only: no limit is stated in USD. `clyote enrich` warns with `ENR-PRICING-MISSING` and reports zero USD when prices are
absent.
Both `clyote run pipeline --plan` and `clyote show pipeline PIPELINE.STAGE` name the host the rows go to, as text and as `host` in `--json`:
the host of `model.endpoint` when it is set, else the Vertex host of `model.location`.

**Cost per operation.** `clyote run pipeline --plan` and `clyote show pipeline PIPELINE.STAGE` print, for every operation, the model it will
call and its cost line, and `--json` carries the same as `model` and `cost` (`model`, `model_overridden`, `mode`,
`online`, `batch`, `price_source`). The only price data is `enrich.<stage>.model.pricing`: no price is stored anywhere else and
none is invented. The list belongs to the mode of the stage, so an online stage has an online rate and a batch stage has a
batch rate, and the rate of the other mode reads `no price declared`. A stage without a list reads `<model>, online price unknown;
batch no price declared`. An operation with a `model` of its own is marked as overridden, because the stage's list is then
applied to a model it may not have been written for. For example:
`gemini-3.5-flash-lite, online USD 0.3 text in, 0.3 audio in, 2.5 out per million tokens; batch no price declared`.

Online request and token rate buckets are local to each output-table execution in the `clyote enrich` process.
Separate invocations have independent buckets. `enrich.<stage>.limits.max_calls_per_run` counts generation attempts
across all tables, including retries. Cache hits and token-counting requests use no generation slots.

A Gemini 3 model takes a thinking level. `thinking_budget: 0` sends `thinkingLevel: MINIMAL`, and a budget above
zero is refused. Set `enrich.<stage>.model.location: global` for a model that requires the global endpoint.

### Enrich with a local model (experimental)

`provider: ollama` sends the rows to an [Ollama](https://ollama.com) server you run. Install Ollama, pull a model with
`ollama pull qwen2.5:7b`, and name it:

```yaml
    model:
      provider: ollama
      name: qwen2.5:7b                          # the name `ollama list` shows
    rate:
      max_concurrency: 1                        # one request at a time on a slow machine
    limits:
      deadline_seconds: 3600                    # 600 when left out
```

The address is `http://127.0.0.1:11434/v1` unless `endpoint` says otherwise, an address written without a path gets
`/v1`, there is no key, and the price is zero. It is the same client as
[`chat_completions`](#chat-completions-endpoints-experimental), so what is said there about cached answers, estimated
token counts and what a stage cannot do holds here too.

- `clyote check pipeline orders` asks the server whether it has the model, without a generation. A model it does not have fails
  the check, and a run stops with `ENR-MODEL-NOT-FOUND` and commits nothing: pull it, then run again. A server that
  does not run is `ENR-MODEL-UNREACHABLE`: start it with `ollama serve` or open its app.
- **What stays on the machine.** With a loopback address, Clyote sends the rows to your Ollama server and nowhere else,
  and the plan says `local, no cost`. A model whose name ends in `:cloud` or `-cloud` is not local: your server passes
  its rows to Ollama's cloud, and the plan does not call it local.
- **A local model is slow**, and how slow depends on your hardware. In one trial on a CPU, 18 calls to
  `qwen2.5:1.5b` took 33 seconds. A server that answers one request at a time makes the others wait, and the wait counts
  against `rate.request_timeout_seconds` (300): on a slow machine set `rate.max_concurrency: 1`.
- **Time limit.** A run of the stage lasts 600 seconds unless `enrich.<stage>.limits.deadline_seconds` (20 to 86400,
  and more than what a run [holds back](#run-time)) says otherwise; the Pipeline's own `limits` bound the extraction, not the stage. A run that reaches it stops with
  `CLY-EXECUTION-DEADLINE` and commits nothing. The answers it received are in the result cache, so the next run asks
  only for the rest. It waits for the requests already sent, so it can end some time after the limit.
- **Quality is the model's.** The JSON Schema makes an answer well formed, not right: in the same trial the small model
  invented the title of a film. Read the answers before you rely on them, and compare models with
  [`clyote enrich evaluate pipeline`](#evaluating-models-on-a-labelled-set).
- **Context.** Ollama loads a model with a context that is often 4,096 tokens, and many of its models answer about a
  longer prompt after cutting it, without saying so. Clyote refuses such an answer: the row fails with
  `context_exceeded` when the answer counts about half the loaded context as its prompt, for a text of many more bytes.
  Give the model a larger context with `OLLAMA_CONTEXT_LENGTH` for the server, or with `PARAMETER num_ctx` in a
  Modelfile ([Ollama's context length](https://docs.ollama.com/context-length)). The check reads what Ollama does
  today and is not a guarantee: text that is mostly digits or codes can be cut unnoticed, as can a model whose
  `num_keep` is above 64. Keep rows well inside the context.

#### Another host on a private network

Plain HTTP is accepted on loopback only. For a server at another name, such as an Ollama service in Docker Compose, say
so in the block:

```yaml
    model:
      provider: ollama
      name: qwen2.5:7b
      endpoint: http://ollama:11434
      allow_private_http: true
```

The rows then cross that network unencrypted. Every address the host resolves to must be private (`10.0.0.0/8`,
`172.16.0.0/12`, `192.168.0.0/16`, `fc00::/7`) or loopback at the moment Clyote connects, or nothing is sent. A block
with `allow_private_http: true` takes no `api_key_secret`: a key never travels over plain HTTP. The key works for
`chat_completions` too. The [Compose example](docker-compose.md) has an optional Ollama service.

### Chat-completions endpoints (experimental)

`provider: chat_completions` sends each call to `POST <endpoint>/chat/completions`, the request many hosted services and
local model servers accept, with the answer's JSON Schema as `response_format`. Tested against a fake server, and in one
trial by hand with a local Ollama server; no hosted service has been run.

```yaml
    model:
      provider: chat_completions
      endpoint: http://127.0.0.1:8080/v1        # HTTPS, or HTTP on loopback (see allow_private_http)
      name: local-model                         # the name the endpoint takes
      # api_key_secret: env:MODEL_API_KEY       # a secret reference, never the key itself
      pricing:
        input_text: 0
        input_audio: 0
        output: 0
```

- The key is sent as `Authorization: Bearer` to that endpoint only. Redirects are not followed. A run or a proposal
  whose key has no value stops before it calls anything (`CLY-SECRET-BACKEND-UNAVAILABLE`), and a key written in the
  Pipeline itself is refused (`CLY-INLINE-SECRET`).
  Without `api_key_secret` the request carries no `Authorization`. A Pipeline names where its data and this secret go, so
  review a document you did not write before running it.
- The address is part of what identifies a cached answer, because two servers may serve different models under one
  name. Change `endpoint` to another host, port or path and the inputs are evaluated again and paid for again, as after
  a change of model name. A change of the host's case, the default port or a trailing slash changes nothing. A `vertex`
  stage keeps no address in its identity.
- Text goes in and JSON comes out. A stage that reads audio, sets `mode: batch` or sets `thinking_budget` is refused with
  `ENR-PROVIDER-UNSUPPORTED`, which names the providers that can.
- Token counts before a call are estimated from the length of the request. So a plan says "about", and one request may
  take a token limit a little past its value before the limit stops the next one.
- An answer without `usage`, as many local servers send, is used and charged as the estimated input plus the whole output
  the request allows (`budget.max_output_tokens_per_item`). Budgets, the token ledger and the usage totals count that
  figure, and no field marks it as estimated: with such an endpoint, read the token counts and the cost as an upper
  estimate, not as a bill.
- The MCP server runs these stages under the same conditions as `vertex` ones: `run` with `with_enrich`, after the person
  confirms, against the Pipeline digest the operator approved ([MCP server](mcp.md)). The endpoint's key reaches them only
  when the operator starts the server with `--secret-env` for that variable.

### One model per task

A stage names one model in `enrich.<stage>.model.name`. An operation that sets `model:` uses that name instead, for generation, token counting and batch submission; an operation that sets none uses the stage's. The name follows the rule of `model.name` for the stage's provider: with `vertex`, up to 128 letters, digits, `.`, `-` and `_`; with `ollama` or `chat_completions`, the name the endpoint takes, such as `qwen2.5:14b`, up to 128 characters without spaces. The project, location, endpoint and credentials stay those of the stage, so every model of a stage must be served there. A single explicit model remains the right default for a small job: add an override only when two tasks of one stage justify two models.

The names below are examples of operator-chosen pins, not a statement about the quality or the price of any model. Check that each is offered in your project and location before a run. This recipe has not been run.

```yaml
enrich:
  tickets-enrich:
    input:
      stream: tickets
    model:
      provider: vertex
      project: example-project
      location: global
      name: gemini-3.5-flash-lite   # used by every operation that sets no model
      thinking_budget: 0
      pricing:                      # one list for the whole stage: with two models, put the higher rates (see below)
        input_text: 0.30
        input_audio: 0.30
        output: 2.50
    budget:
      max_tokens: 50000000
      period: day
    outputs:
      tickets_enriched:
        primary_key:
          - id
        operations:
          topic:
            kind: classification
            from: input.body
            taxonomy:
              name: ticket-topic
              version: 1
            labels:
              - id: billing
                description: Charges, invoices and refunds.
              - id: access
                description: Sign-in, permissions and account recovery.
            on_version_change: new_items_only
          summary:
            kind: summary
            from: input.body
            model: gemini-3.5-flash         # the task that writes free text
```

Pick the model for each task from your own labelled sample, not from its name. A reasonable order of work is: a classification must meet the recall you need on the rare labels of a sample you labelled; a summary must pass a person's check that it states nothing the text does not. Choose the cheapest pin that passes each check. `clyote enrich` does not choose or switch models on its own: the model of an operation changes only when the document changes.

**What changes when an override changes.** The model is part of the operation's digest ([The result cache](#the-result-cache)), so editing one operation's `model:` makes new calls for that operation, and for any operation that reads its answer. The results of an operation that does not read it stay cached. Run `clyote run pipeline tickets.tickets-enrich --plan` before the run to see the calls and the cache hits per operation. In batch mode each job uses one model, so operations with different models are submitted in separate jobs.

**Which model each operation uses.** `clyote show pipeline <name>.tickets-enrich --json` names the model each operation resolves to, in `stages[].outputs[].operations`. An operation that sets no `model` shows the stage's:

```json
{
  "kind": "classification",
  "model": "gemini-3.5-flash-lite",
  "name": "topic",
  "reads": "input.body"
}
```

**What `run pipeline --plan` prints.** It prints the stage's totals, then for each operation its calls and, under them, the model it will call and its cost line, in the format of `cli/enrich/src/plan.rs` (no golden file holds a plan, so the numbers below are placeholders, not results):

```text
Plan for <pipeline id>:
  <items> item(s) to enrich, <skipped> skipped.
  <calls> model call(s), <hits> result(s) already in the cache.
  <input tokens> input token(s), at most <output tokens> output token(s).
  Estimated cost: at most $<usd>.
  tickets_enriched.topic: <calls> call(s), <hits> cache hit(s), $<usd>
    model and cost: gemini-3.5-flash-lite, online <rates>; batch no price declared
  tickets_enriched.summary: <calls> call(s), <hits> cache hit(s), $<usd>
    model and cost: gemini-3.5-flash, online <rates>; batch no price declared; the operation's own model, priced by the stage's list
```

`run pipeline --plan --json` carries the same per operation as `model`, `cost`, `calls`, `cache_hits`, `input_tokens`, `audio_tokens`, `max_output_tokens` and `usd`, under `tables[].operations[]`.

**Prices with two models.** `enrich.<stage>.model.pricing` is one list for the whole stage ([above](#the-model)), so the USD figures of `plan` and of the reports price every operation with the same three rates, whichever model it ran. With two models they are therefore not the cost of either. The token counts are what the model reported and are not affected. To keep the dollar figure an upper bound, put in `pricing` the highest of the rates of the models you use for each of the three prices, and take the real bill from your provider's invoice. A separate price per model is not yet a feature.

The column `_clyote_enrich_model` of each row lists the distinct model names that produced its results, in alphabetical order separated by commas (here `gemini-3.5-flash,gemini-3.5-flash-lite`); `_clyote_enrich_model_version` holds only the first reported version.

## What a stage sends

`clyote show pipeline <file>.<stage>` and `clyote run pipeline --plan` list what of each row goes to the model, and to which host;
with `--json` the list is `sends`. It holds the names of columns, `the audio file` for an operation that reads audio, or
`every column` when a template takes the row as a whole (`{{ input }}`, a loop over it, `input['body']`, `set row = input`
or `debug()`). With `allow_input` it names only what that list lets through. A template is given the columns it names and
no other, so what reaches the model is on the list. Read it before the first run over rows that hold personal data.

A prompt or `metadata` template has limits in each render: 256 KiB of template, 10000000 steps of the engine and
64 MiB of text. A template that passes one, such as a loop inside a loop with no end in practice, fails that operation
on that row with `ENR-PROMPT-LIMIT` in `_clyote_enrich_errors_json`.

**Text of the source can steer its own answer.** The model is given the instructions of an operation (the built-in ones,
`prompt:`, the `instructions` of a field) apart from the input of the row: what `from` reads, and `metadata`. A text in
that input can still argue for a label or a score among the allowed ones, and put what it likes in a free text column, so
check an answer that decides something before you act on it. In that case, do not put a field of the source in `prompt:`
either (`{{ input.name }}`, `{{ text }}`, `{{ metadata }}`), because its text is then part of your instructions: give the
model the row through `from` and `metadata`.

## Sending less to the model: `allow_input`

By default the `metadata` template and the instruction of an operation can name any column of the input row.
`enrich.<stage>.allow_input` is a list that narrows that to what the model needs:

```yaml
enrich:
  tickets-raw-enrich:
    input:
      stream: tickets
    allow_input:
      - body
      - payload.customer.note
      - channel
```

An entry is an input column (`body`) or a path of names joined by dots into a JSON column
(`payload.customer.note`, at most 8 names; a path reaches objects, not array elements). At most 64 entries. The list is applied where a
prompt is rendered, before anything is counted, hashed, cached, batched or sent: the row the instruction and the
`metadata` template see holds the allowed fields and nothing else, so a template that names another column fails that
operation on that row. Without `allow_input` any column can be named.

- `clyote validate` refuses an entry whose first name is not an input column (`ENR-ALLOW-PATH-UNKNOWN`), and an operation that reads a
  whole column with `from: input.<column>` that the list does not name (`ENR-INPUT-NOT-ALLOWED`).
  When the input rows are read, an entry that names a column the rows do not have is refused the same way.
- A path that one row lacks is absent from that row's input; it is not an error.
- An entry that names a column allows the whole column, nested paths included. List a path to allow part of a JSON column.

**Masking before enrich.** `allow_input` removes fields; it does not rewrite values. To mask the text itself (an email address,
a number, a name) before it leaves, add a [`transform` stage](transform.md#stages-in-the-pipeline) that reads the table and writes
the masked table, and point the `clyote enrich` stage at that output, in a Pipeline that extracts (a stage over a `files` or
`view` source reads no other stage's table):

```yaml
transform:
  tickets-mask:
    inputs:
      - stream: tickets
    outputs:
      tickets_masked:
        sql: sql/tickets_masked.sql
        primary_key:
          - id
        schema:
          type: object
          required:
            - id
          properties:
            id:
              type: string
            body:
              type:
                - string
                - "null"
enrich:
  tickets-enrich:
    input:
      stage: tickets-mask
      table: tickets_masked
    allow_input:
      - body
    # model, budget and outputs
```

```sql
-- sql/tickets_masked.sql: keep the key, mask the text, drop the rest
SELECT
  id,
  regexp_replace(
    regexp_replace(body, '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+', '[email]', 'g'),
    '[0-9]{6,}', '[number]', 'g') AS body
FROM tickets
```

The masking is the SQL's, and a pattern misses what it does not describe: review the output table before a run, and keep
`allow_input` to the columns the masked table holds. The two stages are separate commits, so the `clyote enrich` stage reads only
what the `transform` stage committed. This recipe is documentation: no test runs it. That a
`clyote enrich` stage reads the rows a `transform` stage committed is tested in `cli/clyote/tests/stages.rs` (see
[Stages in the Pipeline](#stages-in-the-pipeline)).

## Evaluating models on a labelled set

`clyote enrich evaluate pipeline FILE[.STAGE] --operation NAME --set FILE --models A,B[,C...] [--table T] [--column C] [--json]`
runs one operation of a stage over a small labelled set once for each model and prints, for each model, how many items it
answered and agreed with the labels, how many failed, the agreement, the calls and tokens, and the cost at the stage's price list
(`unknown`, never zero, without one). It makes no judgement between models; it prints the figures.

The set is a JSON Lines file, at most 10 000 lines and 16 MiB. Each line has exactly these keys:

```json
{"id": "t-001", "input": {"body": "The invoice total is wrong."}, "label": "billing"}
```

- `id`: a unique text, at most 128 bytes.
- `input`: an object, the input row's columns as the operation reads them (`from: input.<column>` and `metadata`).
- `label`: the answer a person judged right, any JSON value but `null`, compared with the operation's column by JSON equality: for a
  classification the label id, for a sentiment its `sentiment` text.

The stage is used as it is; only the model changes. Each model replaces the model of the operation and of the operations
it reads, and runs with an empty cache of its own, so each is really asked. Every call counts against the three token limits and
its usage joins the stage's spend records, as a run's does, and `allow_input` applies to the set's input. A stage in `mode: batch`
is evaluated with online calls, under the same token and call limits. Nothing is committed and no
output table is written. An operation that reads audio is refused. Exit codes: `0` a report, `2` it could not start (`ENR-EVAL-SET-INVALID`,
`ENR-EVAL-SELECTION-INVALID`), `3` stopped by a limit or a failure (`ENR-EVAL-STOPPED`).

Agreement is a count over a small set: it says nothing about items outside it, and a set that a person labelled once carries that person's
view. **Unverified.** The command calls a model; it has not been run against one.

## Analysis: fields cached one by one

`kind: analysis` answers a set of fields in one call per row. The fields are the built-in `summary` and `sentiment`
(`automatic:`), and manual JSON-schema properties (`fields:`). `groups:` lists fields that are asked and cached
together. The full design is `docs/architecture/enrich-analysis-operation-2026-11-21.md`; the example is
`cli/enrich/examples/herbarium-memos/pipelines/growth-cause-analysis.yaml` (31 fields in six groups).

```yaml
cx:
  kind: analysis
  from: audio
  automatic:
    - summary
  fields:
    tone:
      type: string
      enum:
        - calm
        - upset
      instructions:  # or inline text
        file: ../prompts/tone.md
    had_survey:
      type: boolean
  groups:
    survey:
      - had_survey
      - tone
```

- Each field is cached on its own under its digest (name, properties, required flags, instruction text, model,
  generation and group) and the input (the audio's SHA-256 or the input text's, with the text of `metadata` for that
  row when the operation has it). A row asks one call for the fields
  its cache lacks; a row with nothing missing makes no call.
- Adding a field asks it for the rows the run visits from then on. Old rows keep their values, and their new field
  stays null until a backfill.
- Changing a field's instructions or schema asks that field again. A group is asked as a unit.
- Removing a field keeps its cache entries. `clyote ops clean pipeline <pipeline> --cache --plan` reports the entries no
  named pipeline references; name every other pipeline of the destination with `--keep`, because the entries of a
  pipeline that is not named count as unreferenced and would be paid for again. The command refuses, `--yes`
  included, when a pipeline of the project has an enrich stage on the same destination, or with a `control` block that names the same
  place, and is not named, or cannot be read. A plan creates and writes nothing. Without `--plan` it asks, or takes `--yes`, and removes the
  unreferenced entries stored more than `--retention-days` (30) days ago.
  On a local destination, pruning removes the cache entry from the index. A checkpoint can still hold
  its bytes while the checkpoint is referenced by other results or billed usage.
- `clyote run pipeline PIPELINE.STAGE --with-enrich --backfill tone` fills a field for the rows that lack it: one call per such row, with only the missing
  named fields. It reads the input from its start and does not move the pipeline's cursor. It writes the rows again;
  a row whose results are all cached costs no call, so a backfill that stopped at a token limit leaves no row without
  the field after the next one. A row is left as it is when writing it would empty another analysis field, whose
  result is no longer cached. `clyote run pipeline PIPELINE.STAGE --plan --backfill tone` gives the rows affected, the calls, the input
  tokens and an upper bound in USD before any spend; the token limits stop a backfill like a run, and the next
  backfill resumes from the cache.
- `clyote run pipeline PIPELINE.STAGE --with-enrich --backfill topic`, naming a classification whose taxonomy is approved, writes
  every row of the input again: a result that is cached is not paid for, and a row with none is classified.
  `--backfill` refuses a name it can fill nothing for (`ENR-BACKFILL-NAME`).
- `clyote run pipeline --plan` prints, for each analysis operation, each field's rows cached and rows missing.
- Columns are `<op>_<property>`; arrays and objects are JSON text in `<op>_<property>_json`.

The other kinds (`transcription`, `summary`, `sentiment`, `classification`, `structured`) cache one result for each
operation.

## Taxonomies: propose and approve

A smart classification (a `taxonomy` with a `file`) has no labels until a person approves a taxonomy.
`clyote validate` warns `ENR-TAXONOMY-NOT-APPROVED-YET` while the file is missing, and refuses a file that is still a
draft (`ENR-TAXONOMY-DRAFT`). Both commands load the pipeline offline like `clyote validate`, take `--operation` when
the pipeline has several smart classifications, and exit with `0` done, `2` refused before anything changed (invalid
documents, an invalid draft, nothing to sample, a version that is not newer) and `3` failed after the work began (the
model or a store). `--json` prints the result as JSON; a refusal prints its diagnostics as `clyote validate` does.

**What a classification answers.** A label of the taxonomy, or `other` when none fits. With `multi_label: true` it gives
every label that applies, each once, and `other` only alone. An answer that names a label twice, `other` beside a label, or
a label the taxonomy does not have is `invalid_output` for that row. A classification with `prompt:` sends the text of the
template in place of the built-in instruction and the list of labels. The template reads, beside `input`, `text` and
`metadata`: `labels` (each with `id`, `description` and `examples`), `taxonomy_name`, `taxonomy_version`, `multi_label`
and `other_label`.

### `clyote enrich propose taxonomy pipeline`

```sh
clyote enrich propose taxonomy pipeline cli/enrich/examples/herbarium-memos/pipelines/herbarium-memos-enriched.yaml \
  --seed 7 --sample-size 300 --out /tmp/drafts
```

1. The pipeline's input is read from the start (the pipeline's cursor neither limits nor moves). For each row the
   text is what the classification reads: an input column (`from: input.<column>`) or the result of the operation
   before it, taken from the result cache. A result that is not cached is not there, and proposing makes no call
   to produce one, so run the pipeline first, with the taxonomy still missing, to fill the cache.
2. The sample is deterministic: the texts whose row key ranks lowest under the SHA-256 of the seed and the key, at
   most `--sample-size` of them. The same seed over the same cache gives the same sample whatever the order of the
   rows. The defaults come from the `propose:` block (`sample_size`, `max_labels`, `seed`), and the flags override
   them. Without a block: 300 texts, 20 labels, seed 0.
3. The sample is split into chunks of at most `--chunk-tokens` input tokens (default 30000, at least 500). Chunks are
   packed by an estimate and each is measured with `countTokens`; one over the limit is split, and one text alone
   over it is cut. Each chunk is mapped to candidate labels by one `generateContent` call, and one reduce call merges
   the candidates of all chunks. A sample that fits one chunk needs no reduce call. A text is cut to 8000
   characters. The model is the one of the enrich stage (or the operation's own).
4. The draft is made valid before it is written: label ids are normalized to lower-case identifiers, made unique,
   `other` is dropped, texts are cut to their schema limits, and the result is parsed as a taxonomy.
5. The draft is written create-only to
   `[<prefix>/]_clyote/control/enrich/<pipeline>/taxonomies/<name>/v<N>.draft.yaml` in the destination's store, as
   `status: draft` with `proposed: {reason: initial, model, sample_digest, cost_usd, at}` and `parent_version` when an
   approved file exists. With a `control` block it is written in the place the block names. It is also written as a file to edit, beside the taxonomy file as
   `<file name>.v<N>.draft.yaml`, or in `--out` as `v<N>.draft.yaml`; a file that is there is kept. The command
   ends with the `approve` command for that file.

`<name>` is `--name`, else the name in the approved file, else the file's name; `<N>` is `--version`, else the approved
file's version plus one, else 1.

With `--plan` nothing is called and nothing is written. The command reads the input and takes the sample, and says
the host, the model, the number of texts, about how many calls and about what they cost by `model.pricing`
(`cost_unknown` without a price list). The calls and the cost are estimates, marked `approximate` in `--json`. The
limit is the stage's `budget.max_tokens`, which counts the proposal with the runs of the stage: the plan says it apart,
as `ceiling`.

The draft's name is create-only: a second `propose` for the same version reads the
draft, makes no model call and changes nothing (`"status": "exists"`). `propose` writes `reason: initial`; the drift
check writes `reason: drift`.

### `clyote enrich approve taxonomy pipeline`

```sh
clyote enrich approve taxonomy pipeline cli/enrich/examples/herbarium-memos/pipelines/herbarium-memos-enriched.yaml \
  --draft /tmp/drafts/v1.draft.yaml --by owner
```

The draft is the file a person edited. `approve` refuses it, with the diagnostics of `clyote validate`, when it does not
parse as a taxonomy (label rules, `ENR-LABEL-INVALID`), when it is already approved
(`ENR-TAXONOMY-ALREADY-APPROVED`) or when `--by` is blank. The file it writes is `--out`, by default the taxonomy
file the pipeline names (relative to the pipeline document). If that file exists it must be the same taxonomy,
under an older version (`ENR-TAXONOMY-NAME-MISMATCH`, `ENR-TAXONOMY-VERSION-NOT-NEWER`), so a version is approved
once and an approve repeated for it changes nothing. The approved file has `status: approved` and
`approved: {by, at}`, keeps the labels and the provenance, and is written atomically. Comments of the draft are not
kept. Review of the file is a pull request in the configuration repository.

When the classification has `on_version_change: reclassify` (or `{reclassify: since, ...}`), the rows already written
still have to be classified again. How that is done depends on what the stage reads.

**A stage that reads the rows its own Pipeline committed** gets no backfill Pipeline: one that read those rows through
a view would give the stage a second place to be written (`CLY-STAGE-BELONGS-IN-ORIGIN`). `approve` writes the approved
file, prints the command that classifies the rows again (`reclassify_command` in the `--json` result) and you run it:

```bash
clyote run pipeline PIPELINE.STAGE --with-enrich --backfill <operation>
```

It reads the input from its start, does not move the cursor and writes every row of the stage's tables again, the main
table included: a result that is cached is not paid for, and a row with none is classified. In `batch` mode, run it
again until it commits. It reads every row in one run, so above `enrich.<stage>.limits.max_items_per_run` it refuses
(`ENR-ITEM-LIMIT`).

**A stage that reads a `view` or `files` source** also gets the backfill Pipeline stub, written beside the pipeline
document, create-only (a file that is there is kept): `<stage>-reclassify-<operation>-v<N>.yaml`. The stub reads the
same `source` and runs that classification over it, together with the operations it reads its text from, so
`from: input.<column>`, `from: audio` and `from: <operation>` read what they read in the stage. It keeps every setting
of the stage that changes what is sent or what it costs: `model`, `audio`, `mode`, `batch`, `rate`, `budget`, `limits`,
`allow_input`, `skip`, `only`, `recency`, and `prompt`, `metadata` and `model` of each operation. A transcript or
summary that is already in the cache is not paid again. It writes the table `<operation>_v<N>`, keyed by the input's
primary key, with `<operation>_taxonomy_version` beside the labels; the main table is never rewritten and the other
operations' texts are not stored again. A `since:` date is recorded as a comment: the enrich stage has no row filter
yet. Run it once, with its own idempotency key:
`clyote run pipeline <stage>-reclassify-<operation>-v<N>.yaml --with-enrich --idempotency-key <key>`.

## Token limits

`clyote enrich` bounds what it spends in tokens, input plus output, the unit the provider bills. Three limits apply, and
a call is checked against them in this order before it is made: the call, the stage, the installation. Before a call
`clyote enrich` reserves its worst case (the input it will send plus `max_output_tokens`), and after the call it settles the
reservation against what the call cost. A call that a total has no room for waits while other calls of the run are in
flight, which give back what they did not use; the run stops before the call that does not fit with none in flight. A call that
ends with no usage from the provider, for example after a timeout, counts as zero, although the provider may bill it.

| Limit | Where it is set | What it bounds |
| --- | --- | --- |
| Per call | `budget.max_input_tokens_per_item`, `budget.max_output_tokens_per_item` | One item's input and the output it may return. An item over it is skipped as `too_large`, and the skip names the key. |
| Per stage | `budget.max_tokens`, with an optional `period: day` or `month` (UTC) | Everything the stage spends. Without a `period` the total never restarts. `clyote validate` refuses a stage without `max_tokens` (`ENR-TOKEN-LIMIT-REQUIRED`). |
| Per installation | `CLYOTE_TOKEN_LIMIT`, `CLYOTE_TOKEN_LIMIT_PERIOD`, `CLYOTE_TOKEN_LEDGER` | Everything every Pipeline of the installation spends. Optional. |

There is no per-run token cap and no USD cap, because one run is not a bound and a price list is
not a unit of account. `enrich.<stage>.limits.max_calls_per_run` and `enrich.<stage>.limits.max_items_per_run` bound one
run, and stop it.

**What a stop does.** When the stage or the installation total would be passed, the window publishes nothing, the input
cursor stays, results already paid for stay in the cache and are not paid again, and the run ends with exit code 0,
the status `limit_reached` and a `limit` object: `level` (`pipeline` or `global`), `key` (the key to change,
`enrich.<stage>.budget.max_tokens` or `CLYOTE_TOKEN_LIMIT`), `used`, `limit`, `needed`, `remaining`, `period`, `reached`,
`items_done` and `items_remaining`. The message says that nothing of the window is published yet, how many items
are done and cached, and how many remain. Raise the limit, or wait for the period to restart, and run again: a window
larger than one period's total completes over several periods and publishes once.

**The cache a stop leaves.** A paid answer is kept, create-only, at
`[<prefix>/]_clyote/control/enrich/shared/cache/<operation>/<result id>.json` in the destination; for a local
destination the same entries live in the checkpoint directory `.enrich-paid-<digest>` beside it, and with a
`control` block they are in the place it names. Nothing expires
them: only `clyote ops clean pipeline --cache` removes entries, and only the analysis-field entries that no named pipeline
references any more and that were stored more than `--retention-days` (30) days ago; an entry of any other operation stays until
someone deletes it. A cached answer costs no tokens against any of the three limits when a later run reuses it:
its tokens were counted once, when it was paid. If an entry is lost between runs (deleted, or the store was
replaced), the next run pays that answer again, one call for each lost entry, and counts its tokens again against
the totals, because the spend record of the first payment stays.

**The installation total.** `CLYOTE_TOKEN_LIMIT` is the total, in tokens, of every Pipeline that shares the
ledger. `CLYOTE_TOKEN_LIMIT_PERIOD` (`day` or `month`, UTC) restarts it; without it the total never restarts.
`CLYOTE_TOKEN_LEDGER`, required with the limit, names where the total lives (see
[Where the ledger lives](#where-the-ledger-lives)), the same place for every Pipeline that shares the limit. Each `clyote run pipeline --with-enrich` process writes one record,
`enrich/shared/tokens/<period>/<entry>.json` in the ledger's control area, with the tokens it has reserved and the
tokens it has used; it writes the entry on standard error when it starts, as the `ledger_entry` field of the
`clyote_enrich_ledger_entry` line (see [Observability](observability.md#clyote-enrich-log-events)).

- Before a call the invocation adds the call's worst case to its reserved tokens and writes the record (a
  compare-and-swap on the record's generation), then reads every record of the period and sums used plus reserved.
  When the sum would pass the limit it takes the reservation back; it asks again after each of its calls in flight ends,
  and the run stops when the call does not fit with none in flight. Because every invocation writes
  its reservation before it reads, two invocations that race see one another's, and neither goes on with a total
  that leaves the other out. After the call the reservation becomes the tokens the call used.
- **Overshoot bound.** Output never passes the reserved maximum, so the total can pass the limit only by the estimation
  error of the input: for each call in flight at the same moment, the amount by which its real input exceeds the
  estimate. A batch job holds its upper bound
  (the input it will send plus `max_output_tokens` for each call, the estimate that `plan` prints) in the ledger before
  it is sent, and settles the hold when its results are collected or when it fails. The hold is an entry of its own,
  `job-<job id>`, written before the total is read, so two jobs submitted at the same moment see one another's holds and
  together cannot pass the limit: the later one stops with `ENR-TOKEN-LIMIT-REACHED` and nothing is sent. When
  the results are collected the hold becomes the tokens the job used; a job that fails gives its hold back. A job
  holds against the installation total only: the stage total (`budget.max_tokens`) is still checked against the stage's
  spend records when the job is submitted, with no hold. A hold that a dead invocation left is released with
  `clyote enrich release budget --entry job-<job id>` (with `--yes` without a terminal). `clyote status pipeline PIPELINE.STAGE` lists
  the holds.
- **A crash** leaves the reservation of the dead invocation counted at its estimate: the ledger over-counts a crashed
  call and never loses it. `clyote enrich release budget --entry ID` sets the reserved tokens of that invocation to zero
  in every period; the tokens it used stay counted. It asks first: without a terminal it needs `--yes`, and `--plan`
  says how many tokens would be released and writes nothing. Run it where you run the Pipelines, so that it finds the
  same ledger: it reads the [`settings.yaml`](deployment-contract.md#shared-settings-settingsyaml) of the config
  location, else of the project in the current folder, else `config/settings.yaml` of the configuration folder.
- **A write whose answer is lost** may have reached the store, so its tokens count as spent: the call is not made, and
  the invocation's next write carries them.
- **An unreachable ledger** (it cannot be opened, read or written) lets no call through: the run stops with
  `ENR-TOKEN-LEDGER-UNREACHABLE` and exit code 3, and the window publishes nothing. `CLYOTE_TOKEN_LIMIT` without
  `CLYOTE_TOKEN_LEDGER`, and a value that cannot be read, stop the run before it starts (exit code 2).
- A period is the UTC day or month in which the run started. One run that runs across midnight
  keeps writing to the record of the period in which it started.

### Where the ledger lives

| `CLYOTE_TOKEN_LEDGER` | Build feature | What the environment gives |
|---|---|---|
| An absolute directory | `localfs` | Nothing. It is shared only by the processes that see the directory. |
| `gs://<bucket>[/<prefix>]` | `gcp` | Application default credentials. |
| `s3://<bucket>[/<prefix>]` | `s3` | The region from `AWS_REGION` or `AWS_DEFAULT_REGION` (else `us-east-1`) and the credential chain of the `s3` destination. Another endpoint: `AWS_ENDPOINT_URL_S3`, else `AWS_ENDPOINT_URL`. |
| `az://<container>[/<prefix>]` | `azure` | The storage account from `AZURE_STORAGE_ACCOUNT`, required. The authorization is the first one set: `AZURE_STORAGE_KEY`, `AZURE_STORAGE_SAS_TOKEN`, a workload identity (`AZURE_FEDERATED_TOKEN_FILE`), else the managed identity (`AZURE_CLIENT_ID` picks one). Another endpoint: `AZURE_STORAGE_SERVICE_ENDPOINT`. |
| `postgres://<host>[:<port>]/<database>` | `postgres-destination` | The settings below. |

The default build has all of them. `s3://`, `az://` and `postgres://` ledgers are experimental: they were tried only
against emulators and a disposable server. A custom endpoint is `https`, or plain `http` on a loopback address.
An address holds no user, password, signature or token: one with `@`, `?` or `#` is refused.

A `postgres://` ledger is opened like a [`control` block](../reference/destinations/README.md) of `type: postgres`,
with the same TLS rules:

| Variable | Required | What it is |
|---|---|---|
| `CLYOTE_TOKEN_LEDGER_USERNAME` | Yes | The database user. |
| `CLYOTE_TOKEN_LEDGER_SECRET` | Yes | A [secret reference](deployment-contract.md#secret-references) to the password, such as `env:LEDGER_PASSWORD`. Never the password itself. |
| `CLYOTE_TOKEN_LEDGER_SCHEMA` | No | The schema of the table. Default: `clyote`. |
| `CLYOTE_TOKEN_LEDGER_SSL_MODE` | No | `verify-full` (default), or `disable` for a server on this machine only. |

```sh
export CLYOTE_TOKEN_LIMIT=5000000
export CLYOTE_TOKEN_LIMIT_PERIOD=month
export CLYOTE_TOKEN_LEDGER=postgres://db.example.com/state
export CLYOTE_TOKEN_LEDGER_USERNAME=clyote
export CLYOTE_TOKEN_LEDGER_SECRET=env:LEDGER_PASSWORD
clyote run pipeline orders --with-enrich
```

The records are rows of the table `clyote_control_objects`, which the first use creates, so one database and schema
can hold them beside the records of a `control` block. The user needs `SELECT`, `INSERT` and `UPDATE` on the table,
and the right to create the schema and the table the first time.

A ledger is not moved: a new address starts from zero.

**Reading the state.** `clyote status pipeline FILE.STAGE [--json]` prints, for one stage, the limits and the
tokens used in the period at the stage and installation levels, the batch state (open jobs, the last poll and submit,
the failed calls), each batch job (id, table, model, phase, attempt, calls, the estimate it held and the ledger entry that
holds it) and every record of the installation ledger for the period, told apart as `batch_job` or `run`. It
reads and writes nothing, calls no model, and an unreachable store or ledger is a refusal (`ENR-SPEND-STORE-FAILED`,
`ENR-TOKEN-LEDGER-UNREACHABLE`, exit code 2). The MCP tool `status`, with `stage`, gives the same.

**Taxonomy commands.** `clyote enrich propose taxonomy pipeline` counts against all three limits like a run: before each model call
it measures the input, reserves the call's worst case, and refuses the call with `ENR-TOKEN-LIMIT-REACHED` (or
`ENR-TOKEN-LEDGER-UNREACHABLE`) when a limit would be passed; nothing is written then. What it pays joins the stage's
spend records, so the next run counts it. `clyote enrich detect drift pipeline` drafts the next version from the recorded run stats and
calls no model, so it spends no tokens and no limit stops it.

**The stage total.** A stage sets its total at `enrich.<stage>.budget.max_tokens` in the Pipeline document. A refusal
names it at the pointer `/enrich/<stage>/budget/max_tokens`, and `run`, `run pipeline --plan` and `status` print the same
key, with the stage's id in place of `<stage>`. The spend records and the ledger records are keyed by the stage id.

## Run stats, the spend records and the drift check

After a run's output commit, `clyote run pipeline --with-enrich` writes one stats object for each operation of each output table, create-only,
to `[<prefix>/]_clyote/control/enrich/<pipeline>/stats/dt=<day>/<table>/<operation>/<run_id>.json` in the destination, or
in the place its `control` block names (`<day>` is the UTC date of the run's start). These records describe committed rows and feed the drift check.

Each object holds what the operation paid in that run, not what cached results once cost: `provider_calls`,
`cache_hits`, `input_tokens`, `output_tokens` and `cost_usd`, the number of rows that got a result and `model`, the
name the operation asked (a record without it has none). A
classification adds `classification`: the `taxonomy_version` (`name@version`) the rows were classified against, how many
rows got a label, the rows per label (a multi-label row counts once for each label), the rows labelled `other`, the
most frequent `other_suggestion` texts with their counts (at most 100; the item texts and the audio are never kept) and
`other_suggestions_digest`, the SHA-256 over every suggestion and its count.

**Spend records.** The token totals of [Token limits](#token-limits) read the pipeline's spend records.
The day is the UTC date the online invocation started or the batch job was submitted. Local online runs
write usage in the same durable checkpoints as the answers. GCS online runs update the invocation's record
after each billed answer under `[<prefix>/]_clyote/control/enrich/<pipeline>/spend/dt=<day>/`.
Batch collection writes a create-only record per job in that control namespace. Both include billed usage from discarded answers when the
provider reports it. A total includes the period's recorded spend and the invocation's reservations or outstanding
batch estimates. Independently leased backfills can share the same snapshot of the period's spend.
A spend-store error stops the run with `ENR-SPEND-STORE-FAILED`.

**Drift.** `drift` in the classification (`other_threshold`, `window_days`, `min_items`) says when the labels no longer
cover the items. The check adds the stats of the classification's active taxonomy version (the approved file's
`name@version`) over the last `window_days` days, today included; stats of another version, table or operation are
left out. It acts only when at least `min_items` items were classified and the share labelled `other` is greater than
`other_threshold`; below `min_items`, or at or under the threshold, it does nothing and says so.

When it acts, it writes `v<N+1>.draft.yaml` beside the other drafts of the pipeline (the same create-only name
`propose` uses), with `status: draft`, `parent_version: <N>` and `proposed: {reason: drift, other_rate,
sample_digest, cost_usd: 0, at}`. The draft is seeded with the current labels, then a label for each distinct `other`
suggestion, the most frequent first, until `propose.max_labels` (default 20) labels are held; a suggestion whose
identifier is already a label is skipped. No model call is made, so a drift draft is free. It is never approved or
activated: the approved file in the configuration repository stays version `<N>`, and the next run still writes
`<operation>_taxonomy_version` as `name@N`. A person edits the draft and runs `clyote enrich approve taxonomy pipeline`. A second check
finds the draft and does nothing.

When the Pipeline's `output` has an `events` block (a GCS destination, in a build with the `events` feature), a draft that
this call wrote is announced with one `taxonomy.proposed` CloudEvent through the same topic, `source` and publisher as
the rows' events. The data is `event_type`, `pipeline`, `table`, `operation`, `taxonomy`, `version`,
`parent_version`, `reason`, `other_rate`, `items`, `window_days`, `draft` (the object's name under the hidden area)
and `proposed_at`; the identity `ce-id` derives from the type, the pipeline, the taxonomy and the version, so a
repeat carries the same one. The event carries no text of any item. A check that finds the draft already there sends
nothing, so an event that failed is not resent: the command exits `3` with `event: failed` so that an operator sees it,
and the draft stays.

`clyote run pipeline --with-enrich` makes the check itself after a commit, for each classification that sets `drift:`, and only reports a
failure on stderr (`clyote_enrich_warning`). `clyote enrich detect drift pipeline` is the same check by hand:

```sh
clyote enrich detect drift pipeline cli/enrich/examples/herbarium-memos/pipelines/herbarium-memos-enriched.yaml --json
```

Flags override the block (`--threshold` 0 to 1, `--min-items`, `--window-days`, `--max-labels`), and without a block
the defaults are 0.15, 200 items and 7 days. The command needs an approved taxonomy file (`ENR-TAXONOMY-NOT-APPROVED-YET`
otherwise). Exit codes: `0` checked (a draft was written, one was there, or there was nothing to do), `2` refused before
reading the store, `3` the store failed or the event could not be sent. The JSON result has `status`
(`below_min_items`, `within_threshold`, `proposed` or `exists`), `event` (`not_due`, `not_configured`, `sent` or
`failed`), `version`, `next_version`, `window`, `threshold`, `min_items`, `runs`, `classified`, `other`, `other_rate`
and `store_object`.

## Skip list

To avoid reprocessing transcripts already analyzed by an earlier enrichment run, configure `skip` in the stage:

- **Exact key to use:** the column of the input stream that identifies one item, such as `input_key: id` for a `survey_memos` stream with columns `id` and `surveyId`, matched against the list's `list_key: memo_id`. Never the column of a parent record: here one survey can have several memos.
- **List schema:** a Parquet or CSV file that holds the column `list_key` names (`memo_id` here).
- **Source type that reads the list file:**
  - **GCS Parquet prefix (`files` source):** declare the skip list as a stream in a [`files`](../reference/sources/files.md) source (`kind: files`, `format: parquet`, `path: gs://<bucket>/<prefix>/`), select that stream with `sync_mode: full_refresh` in the pipeline's `extract.streams` list, and reference it with `skip.stream`. (A `view` source also works if another Clyote pipeline already committed the list.) The `files` source reads a plain Parquet object, for example `gs://<bucket>/raw/skip_lists/analyzed_survey_memos/part-00000000.parquet`: upload the file only, with no Clyote commit and no `_clyote/` record. See `cli/enrich/examples/herbarium-memos/manifests/survey-memos-files/manifest.yaml` and `cli/enrich/examples/herbarium-memos/pipelines/herbarium-memos-memo-skip.yaml`.
  - **Local CSV or Parquet file:** set `skip.path` relative to the pipeline document (no separate source stream required).

```yaml
# With a `files` source (GCS Parquet prefix):
extract:
  streams:
    - name: survey_memos
      sync_mode: incremental
    - name: memo_skip
      sync_mode: full_refresh
enrich:
  survey-memos-enrich:
    input:
      stream: survey_memos
    skip:
      stream: memo_skip
      input_key: id
      list_key: memo_id
    # model and outputs as above

# Or with a local file beside the pipeline document (input rows from a stream with raw names):
enrich:
  survey-memos-enrich:
    input:
      stream: survey_memos
    skip:
      path: analyzed_memos.parquet
      input_key: id
      list_key: memo_id
    # model and outputs as above
```

The list must contain valid, nonempty keys; invalid or missing lists stop the run with `CLY-ENRICH-SKIP-INVALID`. `clyote enrich` reloads the list on every run and plan, removes matching input rows before online or batch calls, and reports them under `skipped_reasons.skip_list`. Plan uses local estimates and never calls the model.
