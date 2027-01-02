# Orchestrators

Clyote is a single-process CLI (`clyote`, with its transform and enrich stages). An external orchestrator decides when and where to invoke it and reads the exit code and JSON output.

## Publish the project, then run it by name

Publish the project from your machine, and every task reads it from there: no file in the image and no upload by hand. [Published versions](clyote-config-outside-image.md#publish-a-version) are experimental.

```sh
clyote publish config --to=gs://<config-bucket>
```

Set `CLYOTE_CONFIG_LOCATION=gs://<config-bucket>` on the worker or the job that the orchestrator starts, and give the name of the Pipeline where this page writes a path:

```sh
clyote run pipeline orders --idempotency-key <key> --json
```

- **Rights.** A task reads the objects under `_clyote/config/` and needs the rights of the destination, `<prefix>/_clyote/location/<pipeline id>/` among them. Whoever publishes creates and replaces the objects of `_clyote/config/`.
- **Versions.** Each task reads the version that is current when it starts, so a publication between two tasks of one orchestrator run gives them different versions. The `config` object of `--json` says which one a task read.
- **Destinations.** A Pipeline with a `local` or `duckdb` destination cannot run from a published version: name a bucket or a database in it first.

The second way is a file in the image or in a mounted volume, or an object you upload yourself ([external configuration](clyote-config-outside-image.md)). The examples below use a file.

## One task for each step

One `clyote run pipeline` does the whole Pipeline. Split it into one task for each step when a step needs its own memory, time limit, service account or retry. A part after the Pipeline says the step: `orders.extract` loads, `orders.transform` runs the `transform` stages, and `orders.enrich --with-enrich` runs the `enrich` stages. [One job or three](transform.md#one-job-or-three) has the rules of the command.

This is the Airflow form, from [`airflow/clyote_steps_dag.py`](../../deploy/orchestrators/airflow/clyote_steps_dag.py), over the three Cloud Run Jobs of [`cloud-run-job-stages.yaml`](../../deploy/gcp/cloud-run-job-stages.yaml):

```python
PIPELINE_PATH = "/etc/clyote/config/pipelines/example-pipeline/pipeline.yaml"
KEY = "airflow-{{ dag.dag_id[:24] }}-{{ run_id | replace('+', 'p') }}-try-{{ ti.try_number }}"


def clyote_step(step: str, *options: str, **task_options) -> CloudRunExecuteJobOperator:
    args = ["run", "pipeline", f"{PIPELINE_PATH}.{step}", *options, "--idempotency-key", KEY, "--json"]
    return CloudRunExecuteJobOperator(
        task_id=step,
        project_id=PROJECT_ID,
        region=REGION,
        job_name=f"clyote-{step}",
        overrides={"container_overrides": [{"args": args}]},
        **task_options,
    )


with DAG(
    dag_id="clyote_steps",
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    # One DAG run at a time.
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2), "execution_timeout": timedelta(hours=2)},
) as dag:
    extract = clyote_step("extract", "--max-runs", "4")
    transform = clyote_step("transform", "--max-runs", "4")
    # `--with-enrich` calls a model, which costs money: no automatic retry and no second run.
    enrich = clyote_step("enrich", "--with-enrich", retries=0)

    extract >> transform >> enrich
```

The rules for any orchestrator:

- **One key in the first try.** Extract runs under the key `K`, and a stage under `K:<stage id>`. These are the keys that one `clyote run pipeline` of the whole Pipeline gives them.
- **Length.** A key has at most 128 characters, and a stage id at most 64. A `K` of up to 63 characters fits any stage id. When `K:<stage id>` would be longer than 128, Clyote does not refuse it: it derives `stage:<uuid>` from the key and the stage id.
- **Retry.** A failure is final for its key, so a retry takes a new key, as in the other examples ([Keys and retries](#keys-and-retries)).
- **Money.** An `enrich` stage calls a model. Do not retry it by itself.
- **Work left.** A step that read a part and left the rest ends with exit code `0` too. `--max-runs` runs it again ([Work left after a run](#work-left-after-a-run)).
- **One run at a time.** Set it in the orchestrator.
- **Shared destinations.** Tasks on different machines share no disk. Every destination of the Pipeline must be a store that all of them reach, such as a bucket, never a local folder.
- **The Pipeline has the step.** Naming a step the Pipeline does not have is refused (`CLY-RUN-STEP-ABSENT`).

The same three tasks elsewhere:

| Orchestrator | File |
|---|---|
| Dagster | [`dagster/clyote_steps_assets.py`](../../deploy/orchestrators/dagster/clyote_steps_assets.py): three assets with `deps` |
| Prefect | [`prefect/clyote_steps_flow.py`](../../deploy/orchestrators/prefect/clyote_steps_flow.py): three tasks in order |
| Argo Workflows | [`argo/clyote-steps.yaml`](../../deploy/orchestrators/argo/clyote-steps.yaml) |
| Kestra | [`kestra/clyote-steps.yaml`](../../deploy/orchestrators/kestra/clyote-steps.yaml) |
| Google Workflows | [`google-workflows/clyote-steps.yaml`](../../deploy/orchestrators/google-workflows/clyote-steps.yaml) |

To build models with dbt after the load, see [dbt](dbt.md).

### One trace for the three tasks

Give the three tasks the same `CLYOTE_TRACEPARENT` and their spans are one trace, with [OpenTelemetry](observability.md) configured on each. The value is a W3C `traceparent`: `00-<trace id>-<parent span id>-<flags>`, with 32, 16 and 2 lowercase hex digits, neither id all zeros, and the flags `01` for a sampled trace (with `00` the default sampler exports no span). Make one value for each run of the three tasks:

```sh
export CLYOTE_TRACEPARENT="00-$(openssl rand -hex 16)-$(openssl rand -hex 8)-01"
```

`clyote.run` of the extract task, `clyote.transform.run` and `clyote.enrich.run` then have that span id as their parent. If your scheduler exports a span for the run, use its trace id and span id; else the trace view shows the parent as missing.

## The orchestrator contract

Every orchestrator integration relies on the following contract:

| Aspect | Contract |
|---|---|
| Exit codes | `0` succeeded (including idle runs and reused successes, and a run that read a part and left the rest: `windows_remaining: true` in the result says to run again with a new key, or pass `--max-runs`); `1` negative non-run lookup (`clyote show run` returned `CLY-STATUS-RUN-NOT-FOUND`); `2` invalid configuration, invalid `--idempotency-key`, config pin mismatch, or command refused before starting (do not retry unchanged); `3` started run failed, or stored failure returned again (`reused: true`); `4` run cancelled by SIGINT/SIGTERM/SIGHUP; `64` argument parser rejected CLI flags; `75` refused because another run holds the pipeline lease (`pipeline_active`), nothing started, retry later with the same key; `101` uncaught panic on main thread (writes `clyote_panic` on stderr, no outcome stored; lease expiry recovers it). |
| `--json` on stdout | On exit `0`, or when returning a stored terminal outcome (`reused: true`, including exit `3` or `4`), `clyote run pipeline --json` writes one JSON object to stdout: `run_id`, `status`, `reused`, `run_record`, `outputs`, for a destination that writes no object its own list and no other (`<type>_outputs`, such as `duckdb_outputs` or `kafka_outputs`), `error_code`, and optional `idle`, `windows_remaining`, `idempotency_key`, `code` (on reused failure). `records` of an output counts the rows in the files its run wrote: a table kept by merge (`append_deduped`) is written again with its earlier rows, so this is not the number of new rows. On a fresh failure or pre-start refusal (exit `2`, `3`, `4`), stdout carries one JSON error object (`code`, optional `run_id`, `idempotency_key`, `diagnostics`, `http_error`, `history_error`) in place of the result, and stderr carries the text diagnostic with its code: `Run <id>: <code>` or `<code>`, then any hint and diagnostics. |
| Lifecycle events on stderr | One-line JSON events on stderr: `clyote_run_lifecycle` per selected stream (`phase` `invocation` or `run`, `state` `started`, `succeeded`, `idle`, `failed`, or `cancelled`, `run_id`, `error_code`), `clyote_run_terminal` once per run, `clyote_run_progress` during GCS extraction, and `clyote_panic` on panic. Control verbosity with `--log-level`, `--quiet`, `CLYOTE_LOG_LEVEL`, or `CLYOTE_QUIET=1`. |
| `--idempotency-key` | 1 to 128 ASCII letters, digits, `.`, `_`, `:`, or `-`. Derives a deterministic UUIDv5 `run_id` from `(pipeline_id, key)`. **Idle runs** (`idle: true`, `run_record: null` on GCS): no outcome record is stored, so repeating the key runs again and `clyote show run` answers `CLY-STATUS-RUN-NOT-FOUND`. **Failed keys**: a terminal failure is final for its key (re-running returns `reused: true` with exit `3`), so a retry after failure requires a **new** key—except when the previous attempt was killed (SIGKILL/OOM) and ended by lease expiry (`ended_by_expiry`), in which case every destination but BigQuery allows up to 3 attempts under the same key. |
| `clyote serve pipeline` HTTP auth | Non-loopback binds (`0.0.0.0`, including Cloud Run) require `CLYOTE_SERVE_AUTH_TOKEN` of at least 32 bytes of printable ASCII with no space or newline (generate it with `openssl rand -base64 32 \| tr -d '\n'` and store it without a trailing newline; a shorter token fails startup with `CLY-SERVE-AUTH-TOKEN-TOO-SHORT`, one with a space, newline or control byte with `CLY-SERVE-AUTH-TOKEN-MALFORMED`, both exit `2`). Callers send the token in `X-Clyote-Token` (overridable via `CLYOTE_SERVE_AUTH_HEADER`, never `Authorization`) or `Authorization: Bearer <token>` when no IAM proxy uses `Authorization`. Behind a private Cloud Run service, send the Google OIDC identity token in `Authorization: Bearer <id-token>` and the serve token in `X-Clyote-Token`. `GET /healthz` and `GET /readyz` stay unauthenticated on a dedicated probe pool; `POST /pubsub` and `clyote serve pipeline --rules`'s `POST /commit` stay behind the token, so Pub/Sub push and Eventarc cannot call them until Google identity-token verification exists. A Cloud Run Job has no HTTP endpoint and is protected by IAM on the Job alone. |
| `clyote show run` | Read-only lookup by commit pointer: `clyote show run <uuid> --pipeline <file> --json`. Exits `0` with `state` (`pending`, `succeeded`, `failed`, or `cancelled`), `1` for `CLY-STATUS-RUN-NOT-FOUND`, or `2` for an invalid run id (`CLY-STATUS-RUN-ID-INVALID`) or an unavailable store (`CLY-STATUS-UNAVAILABLE`). `clyote list runs pipeline <file> --json` lists the newest runs of the pipeline (`--limit`), which is how a sensor finds the latest run without knowing its id (the list and its fields are in [Run status and logs](run-status-and-logs.md)). Over HTTP, `clyote serve pipeline` exposes `GET /status?run_id=<uuid>` for one run and `GET /status` or `GET /status?limit=<n>` for the list (`200`, `404 run_not_found`, `400 run_id_invalid` or `400 limit_invalid`, `502 status_unavailable`, or `501` for transform pipelines), also gated by the serve token. |
| Cancellation on SIGTERM | `clyote run pipeline` installs its signal handler at startup (`SIGINT`, `SIGTERM`, `SIGHUP`), stops cooperatively at the next checkpoint or page boundary, records `cancelled`, and exits `4`. A [streaming run signalled between two batches](../streaming-sources.md) ends with exit code `0` and `windows_remaining: true` instead: its last batch is committed. `clyote serve pipeline` uses a **9-second** shutdown drain grace (`SHUTDOWN_GRACE`, reserving up to 1 s for OTel export when telemetry is active) before Cloud Run's 10 s SIGKILL, forwards SIGTERM to child processes, and waits within that grace. |
| One active run per pipeline | Enforced by a fenced lease in the pipeline's commit pointer (90 s TTL renewed every 10 s on object stores). A concurrent start on the same pipeline exits `75` with `error_code: pipeline_active` (`502` over HTTP). Different pipelines run in parallel (except DuckDB pipelines sharing one database file). |

## What an orchestrator needs and what Clyote gives

| Need | What Clyote gives | Gap |
|---|---|---|
| Idempotent run key | `--idempotency-key`; one run id per `(pipeline, key)`; the same key returns the stored outcome with `reused: true`. `clyote serve pipeline` takes `x-clyote-idempotency-key`, and derives `scheduler:<ScheduleTime>` from Cloud Scheduler, `pubsub-<messageId>` and `interval:<tick>`. | A terminal failure is final for its key, so a wrapper that can read the result moves to a new key after a failure and keeps the key after a lost acknowledgement. See [Keys and retries](#keys-and-retries). |
| Exit codes | `0`, `1`, `2`, `3`, `4`, `64`, `75`, `101` as in the contract table. | Exit `3` covers two situations: a failed run (new key) and `commit_outcome_unknown` (check `clyote status pipeline` before any retry); a runner that sees only an exit code cannot tell them apart. A lease held by another run, which needs a retry later with the same key, exits `75`. |
| Machine-readable result | `--json`: one object on stdout for a success and for a stored outcome. | A Cloud Run Job or a container task returns no JSON to the orchestrator, only success or failure. |
| Logs | One-line JSON events on stderr (`clyote_run_lifecycle`, `clyote_run_terminal`, `clyote_run_progress`, `clyote_panic`). On Cloud Logging, filter on `jsonPayload.run_id`. | None. |
| Cancellation | SIGINT, SIGTERM and SIGHUP stop the run at the next checkpoint, record `cancelled` and exit `4`; a streaming run signalled between two batches exits `0` with `windows_remaining: true` (see the contract table). A killed instance is recovered after lease expiry (90 s on object stores). | Where the runner kills after a short grace (Cloud Run: the contract table says 10 s), a cancel often ends as lease-expiry recovery, which is safe and slower. |
| Backfill ranges | Catch-up: the live cursor chained with `--max-runs` while `windows_remaining`. Repair: `clyote repair pipeline --plan`, `run`, `list` and `abandon` for a named range `[from, to)` of one stream; the same command continues. | `clyote run pipeline` has no `--from` or `--to`: it reads from the committed cursor to now, so an orchestrator's logical date, data interval or partition never selects data. Repair refuses several stream shapes; it is stable on the destinations with a proof in the Gate, experimental on `snowflake` and `redshift`, and refused (`CLY-REPAIR-DESTINATION-UNSUPPORTED`) on `bigquery`, `databricks`, `clickhouse`, `kafka`, `pubsub`, `sheets` and `devnull` ([support table](../reference/repair.md#support-by-destination-and-operation)). |
| Sensors and asset events | A GCS destination with `events` publishes CloudEvents to Pub/Sub, including `run.committed` when `commit_notifications` is on. `clyote show run <run-id>` and `GET /status?run_id=` for one run; `clyote list runs pipeline` and `GET /status` without a run id list the newest runs on every control store `status` supports. | Idle runs on GCS and S3 store no record, so the list does not show them. Pub/Sub exists for GCS only. |
| Retries without a duplicate effect | The cursor and the data commit together; a retry reads from the committed cursor. Concurrent starts are refused by the lease. | See [Keys and retries](#keys-and-retries): a retry is harmless for an incremental stream with a cursor, and not for `full_refresh` with `append`. Delivery is at-least-once, so `lookback_window` and evicted partitions repeat rows. |

## Work left after a run

A run that reached a limit of the Pipeline, or the soft stop of its deadline, commits what it read and ends with exit code `0`. Its result says `windows_remaining: true`. A task that looks at the exit code alone takes such a load for a finished one. There are two ways to see it:

- **Run again.** `--max-runs 4` starts another run while the last one left work, up to 4 runs in all. Use it where the tool sees only the exit code, such as a Cloud Run Job or a pod. Each run has the whole `limits.deadline_seconds` of the Pipeline, so the time limit of the task must hold all of them. When the last run of the chain still leaves work, the exit code is `0` as well, and the next scheduled run goes on from there.
- **Read the result.** `windows_remaining` is in the JSON of `--json`, in the answer of `POST /run` and in what `lib/clyote_result.py` returns. To go on at once, run again with a new key.

Each example does one of the two: the Dagster, Prefect, GitHub Actions and `clyote serve pipeline` examples show `windows_remaining`, and the others pass `--max-runs 4`. An `enrich` step has neither a second run nor a retry, because it calls a model.

With an API source, every run of the chain reads the `full_refresh` streams of the Pipeline again from the start. With `append`, each of those runs adds all of their rows once more. When an API Pipeline has such a stream beside an incremental one, give it a Pipeline of its own. Starting the command again with a new key reads it again as well. Without `--max-runs` its rows are added once in each execution, but the steps after it may then work on a part of the incremental data.

With a database source, the chain reads a `full_refresh` stream to its end once and leaves it out of the runs after that. A Databricks destination is the exception: each run of a chain reads every stream there, so give a `full_refresh` stream with `append` a Pipeline of its own there too.

## Run id and keys

A caller that wants to ask `clyote show run` about its own key needs the run id. It is derived, not assigned:

```text
run_id = UUIDv5(namespace = URL namespace, name = "clyote:pipeline:{pipeline_id}:invocation:{key}")
```

`{pipeline_id}` is the `id` of the Pipeline document and `{key}` is the `--idempotency-key` as given. The `n`th run of a `--max-runs` chain (from 1) uses the key `<key>:<n>`: the first run uses `<key>` itself, the second `<key>:2`. A retry key such as `<key>-r1` is a different key and so a different run. Golden vectors, for the pipeline `example-pipeline`:

| Key | Run id |
|---|---|
| `airflow-demo-1` | `48e89c93-9781-5cf5-bb48-7f88211a5b8e` |
| `airflow-demo-1:2` (second run of a chain) | `f5b18211-17b4-5723-9dcf-28cfb9784dee` |
| `airflow-demo-1-r1` | `100085a9-a921-55dd-9cf2-5f3783f69fb1` |

A unit test in `core/runtime` derives these three values from the code and checks that this page quotes them, so the page cannot drift from the code. To compute one:

```sh
python3 -c 'import sys, uuid; print(uuid.uuid5(uuid.NAMESPACE_URL, "clyote:pipeline:%s:invocation:%s" % (sys.argv[1], sys.argv[2])))' example-pipeline airflow-demo-1
```

`run_id` in the [result classifier](#the-result-classifier) does the same. Then `clyote show run <id> --pipeline <file> --json` (or `GET /status?run_id=<id>` on `clyote serve pipeline`) reads the outcome of a Cloud Run Job, an ECS task or a pod, which returns no JSON of its own. Two limits:

- **Idle runs** store no record on GCS and S3, so `clyote status pipeline` answers `CLY-STATUS-RUN-NOT-FOUND` for them; read that as "nothing new", not as "never ran", when the task itself succeeded.
- **Keys** are 1 to 128 ASCII letters, digits, `.`, `_`, `:` or `-`. A key with any other character exits `2`.

## Keys and retries

A run reads from the committed cursor to now. An orchestrator's logical date, data interval or partition key therefore never selects data: it only labels the trigger and de-duplicates it. Use one asset or task per pipeline, not partitioned. Airflow `catchup` and backfills, and Dagster partition backfills, re-run the same extraction from the cursor; they are not range extraction. For a range, use [`clyote repair pipeline`](../reference/repair.md).

Behaviour of one key:

- After a success, the same key returns `reused: true` and exit `0`, and runs nothing.
- During a run, the same key exits `75` with `error_code: pipeline_active` and starts nothing.
- After a failure, the same key returns the stored failure (`reused: true`, exit `3`). A retry needs a new key, except after a killed attempt that ended by lease expiry, where every destination but BigQuery allows up to three attempts under the same key.

Policy for a wrapper that can read the result (a subprocess, or `clyote serve pipeline` over HTTP):

1. Start with a stable key per trigger (the schedule slot or the orchestrator's execution id).
2. On a stored failure (`reused: true`, exit `3`) or a killed attempt, retry with `<key>-r<n>`.
3. On `pipeline_active`, wait and keep the key.
4. Do not retry exit `2` or `64`: the input must change first.

A wrapper that cannot read the result (a Cloud Run Job alone, a container task alone) uses one key per try. That is safe for an incremental stream with a cursor: a retry after a lost acknowledgement costs one idle or small run. It is not safe for `full_refresh` with `append`, which delivers everything again; give such a pipeline a stable key and handle failure by hand.

The key stays within 128 characters. A long Airflow `dag_id` plus a run id can pass that and exit `2` (`CLY-RUN-IDEMPOTENCY-KEY-INVALID`); build the key from short parts.

A streaming plan chains micro-batches for as long as its session lasts, so it is a long-lived process (a Deployment, `clyote serve pipeline`, or a container service). Do not wrap it in a task with a timeout.

## The result classifier

[`deploy/orchestrators/lib/clyote_result.py`](../../deploy/orchestrators/lib/clyote_result.py) turns the exit code, stdout and stderr of one `clyote run pipeline --json` process into one outcome, so a wrapper does not scan for the error object itself. It uses the standard library only; copy the file next to the DAG, asset or flow that uses it. The table in its docstring is the rule:

| Kind | Exit | Retryable | Next key |
|---|---|---|---|
| `succeeded`, `idle`, `reused_success` | `0` | no | none |
| `refused` | `2`, `64` | no | none |
| `busy` (`pipeline_active`) | `75` | yes | keep the key |
| `failed` (including a stored failure, `reused: true`) | `3` | yes, unless the run says `retryable: false` (`retry_class` `config` or `input`) | a new key, `<key>-r<n>`; none when not retryable |
| `unknown_outcome` (`commit_outcome_unknown`, a killed process, exit `0` without a result) | `3`, a signal, other | yes, after `clyote status pipeline` | keep the key |
| `cancelled` | `4` | yes | a new key |
| `panic` | `101` | yes | a new key |

A failed run's JSON carries `retryable` and `retry_class` ([Can this failure be retried](run-status-and-logs.md#can-this-failure-be-retried)); the outcome keeps `retry_class`, and a failure that carries neither field is retryable.

A step that runs stages alone (`PIPELINE.transform`, `PIPELINE.enrich` or a stage) prints `status` and `stages` and no `run_id`: each stage has its own. The classifier reads the stages.

A new key is safe for an incremental stream with a cursor and not for `full_refresh` with `append` ([Keys and retries](#keys-and-retries)). `next_idempotency_key` builds the key and refuses what `clyote` would refuse.

`deploy/orchestrators/fixtures/` holds one case per kind, and `deploy/orchestrators/tests/test_clyote_result.py` replays them with `pytest`. **The fixtures are written by hand from the source, not recorded from a binary** (each file says `"recorded": false`); replace them with recorded runs one at a time. The Dagster subprocess asset uses the classifier.

## Backfill: ranges are repairs

An orchestrator's backfill, `catchup` or partition range does not select data (see [Keys and retries](#keys-and-retries)). To extract a named period of one stream again, run [`clyote repair pipeline`](../reference/repair.md), which is stable on the destinations with a proof in the Gate ([evidence](../reference/repair.md#evidence-per-destination)) and experimental on `snowflake` and `redshift`:

1. `clyote repair pipeline <file>.<name> --plan --from <instant> --to <instant>` resolves the defaults and prints the `run_arguments`.
2. `clyote repair pipeline` with those arguments and `--yes` commits the range one window at a time and never moves the live cursor. A repair asks first at a terminal; without one it needs `--yes`.
3. The same command, run again, continues the repair and reports `complete` when nothing is left. A different range or `--dedup` is a different repair. A repair has no idempotency key, so a task retry is safe.

Expect these refusals before anything runs: `CLY-REPAIR-TO-AHEAD-OF-CURSOR` (`to` is later than the live cursor), `CLY-REPAIR-BEFORE-START-DATE` (`from` is before the stream's start date), and `CLY-REPAIR-DESTINATION-UNSUPPORTED`. The repair refuses full-refresh streams, id and sync-token cursors, streams with a `files` block and the overwrite write modes; child streams, partitioned streams and asynchronous job streams are repaired (see [Streams with partitions](../reference/repair.md#streams-with-partitions)). An `append_deduped` stream is repaired without `--dedup`; any value is refused.

Examples that run it from an orchestrator: [`deploy/orchestrators/airflow/clyote_repair_dag.py`](../../deploy/orchestrators/airflow/clyote_repair_dag.py) (a DAG with parameters, no schedule) and [`deploy/orchestrators/dagster/clyote_repair_job.py`](../../deploy/orchestrators/dagster/clyote_repair_job.py) (a job with run config). A hosted job imports the DAG and checks its arguments, and runs the Dagster job against a fake `clyote`. Neither repaired a range from an orchestrator; they claim no partitions.

## Supported shapes by orchestrator

### cron and systemd

- **Templates**: [`deploy/systemd/clyote.service`](../../deploy/systemd/clyote.service), [`deploy/systemd/clyote.timer`](../../deploy/systemd/clyote.timer).
- **Status**: Example only (not run in CI).
- **How it works**: A `Type=oneshot` systemd service runs `clyote run pipeline /etc/clyote/pipelines/example-pipeline/pipeline.yaml --json` (the bundle is `/etc/clyote`: the Pipeline under `pipelines/<id>/` and its source manifest under `manifests/`) under `DynamicUser=yes` (which implies `ProtectSystem=strict`, `ProtectHome=read-only`, `PrivateTmp=yes`, and `NoNewPrivileges=yes`), `StateDirectory=clyote` (providing writable `/var/lib/clyote`, plus documented `ReadWritePaths=` for external `local` or `duckdb` destination paths), `MemoryMax=512M`, `Restart=no`, and `TimeoutStopSec=15s`. A systemd timer triggers it on `OnCalendar=*:0/15` with `Persistent=true`. The service sets no idempotency key, so each tick runs under a fresh one, and has `OnFailure=clyote-failed@%n.service`, which starts [`deploy/systemd/clyote-failed@.service`](../../deploy/systemd/clyote-failed@.service): replace its one `logger` line with your notification. To read the terminal event of each run, use `journalctl -u clyote -o cat | jq -c 'select(.message == "clyote_run_terminal")'`. Statements about systemd are unverified.

On a VM, a [`settings.yaml`](deployment-contract.md#shared-settings-settingsyaml) with the defaults the Pipelines share sits at the root of the bundle, `/etc/clyote/settings.yaml`, beside `pipelines/` and `manifests/`.

### Docker Compose

- **Templates**: [`deploy/compose/compose.yaml`](../../deploy/compose/compose.yaml), [`deploy/compose/.env.example`](../../deploy/compose/.env.example), the project in [`deploy/compose/project/`](../../deploy/compose/project/serve.yaml).
- **Status**: A hosted job runs it from the image of the commit ([Compose workflow](../../.github/workflows/compose.yml)); it does not run the published image (see [Docker Compose](docker-compose.md)).
- **How it works**: PostgreSQL 17 and `clyote serve project` from the published image. The process keeps the schedule of each Pipeline, so nothing outside has to start a run. Rows and control records are in PostgreSQL, and the password is an `env:` reference.

### Kubernetes CronJob

- **Templates**: [`deploy/gcp/gke-cronjob.yaml`](../../deploy/gcp/gke-cronjob.yaml), [`deploy/gcp/gke-deployment.yaml`](../../deploy/gcp/gke-deployment.yaml), [`deploy/gcp/gke-networkpolicy.yaml`](../../deploy/gcp/gke-networkpolicy.yaml).
- **Status**: A hosted job applies the CronJob and the short-interval Deployment to a throwaway kind cluster with a test image, and checks one successful run, one concurrent run refused with exit `75`, and a serve process that commits on its own timer ([What the hosted job checks](#what-the-hosted-job-checks)). Not run on GKE or another managed cluster. `gke-deployment.yaml` and the NetworkPolicy are examples only.
- **How it works**: Runs one pipeline per CronJob with `concurrencyPolicy: Forbid`, `backoffLimit: 0`, `activeDeadlineSeconds: 840`, `terminationGracePeriodSeconds: 30`, UID/GID `65532`, `/tmp` `emptyDir`, ConfigMap bundle layout under `/etc/clyote/config`, and `--idempotency-key $(CLYOTE_JOB_NAME)` via the Downward API `job-name` label. See [Kubernetes deployment](kubernetes.md).

### Cloud Scheduler

- **Templates**: [`deploy/orchestrators/cloud-scheduler/README.md`](../../deploy/orchestrators/cloud-scheduler/README.md), [`deploy/gcp/cloud-run-job.yaml`](../../deploy/gcp/cloud-run-job.yaml), [`deploy/gcp/cloud-run-service.yaml`](../../deploy/gcp/cloud-run-service.yaml).
- **Status**: **Measured** on Cloud Run for `clyote serve pipeline` at 30 s, 60 s, and hourly cadences ([Cloud Run scheduling](cloud-run-scheduling.md#measured-a-60-second-cadence-on-cloud-run)). Cloud Run Job scheduling is documented from the deployment contract and untested in CI.
- **How it works**: Either targets a Cloud Run Job (`jobs.run` with OAuth; no HTTP endpoint, protected by IAM on the Job only) for long runs/backfills, or posts to `clyote serve pipeline` (`POST /run` with `oidcToken` for Cloud Run IAM and `X-Clyote-Token` for the `>= 32`-byte serve token; Scheduler stores header strings in plain text, so rotate with `CLYOTE_SERVE_AUTH_PREVIOUS_TOKEN`). Pub/Sub push and Eventarc cannot supply the serve token, so `POST /pubsub` and `clyote serve pipeline --rules`'s `POST /commit` are unusable behind the token. `clyote serve pipeline` derives `scheduler:<ScheduleTime>` from `X-CloudScheduler-ScheduleTime` and supports sub-minute `interval_seconds` loops.
- **Key and retries on the Job path**: a Job execution started by the Scheduler gets a fresh random idempotency key (the Scheduler does not pass the schedule time into the Job), so a duplicate delivery becomes a second run. The lease and the cursor keep that harmless for an incremental stream, and not for `full_refresh` with `append` (see [Keys and retries](#keys-and-retries)). Keep `maxRetries: 0` on the Job: a task retry reuses the key and returns the stored failure instead of running again. For schedules under an hour, the `clyote serve pipeline` path is the one with measurements.

### Google Workflows

- **Templates**: [`deploy/orchestrators/google-workflows/clyote-run.yaml`](../../deploy/orchestrators/google-workflows/clyote-run.yaml) (Cloud Run Job), [`deploy/orchestrators/google-workflows/clyote-steps.yaml`](../../deploy/orchestrators/google-workflows/clyote-steps.yaml) (three Cloud Run Jobs, one for each step), [`deploy/orchestrators/google-workflows/clyote-serve.yaml`](../../deploy/orchestrators/google-workflows/clyote-serve.yaml) (`clyote serve pipeline` over HTTP).
- **Status**: Example only. No job runs these definitions, and none ran against GCP.
- **How it works**: `clyote-run.yaml` invokes `googleapis.run.v2.projects.locations.jobs.run` with container argument overrides (`run`, the pipeline, `--idempotency-key`, `--json`) and `connector_params.timeout: 3660`, using Cloud Run IAM only (`run.jobs.run`, `run.jobs.runWithOverrides`, `run.executions.get`, `run.operations.get`). `clyote-steps.yaml` starts the extract, transform and enrich jobs of one Pipeline in order, with one key, and stops at the first that fails. `clyote-serve.yaml` reads the `>= 32`-byte serve token from Secret Manager via `accessString` (never hardcoded) and calls `http.post` with `auth: {type: OIDC}` (`Authorization`) and `headers: {X-Clyote-Token: ...}`.

### Cloud Composer and Airflow

- **Templates**: [`deploy/orchestrators/airflow/clyote_cloud_run_dag.py`](../../deploy/orchestrators/airflow/clyote_cloud_run_dag.py) (Cloud Run Job), [`deploy/orchestrators/airflow/clyote_kubernetes_dag.py`](../../deploy/orchestrators/airflow/clyote_kubernetes_dag.py) (GKE Pod), [`deploy/orchestrators/airflow/clyote_serve_http_dag.py`](../../deploy/orchestrators/airflow/clyote_serve_http_dag.py) (`clyote serve pipeline` over HTTP), [`deploy/orchestrators/airflow/clyote_steps_dag.py`](../../deploy/orchestrators/airflow/clyote_steps_dag.py) ([one task for each step](#one-task-for-each-step)), [`deploy/orchestrators/airflow/clyote_dbt_dag.py`](../../deploy/orchestrators/airflow/clyote_dbt_dag.py) ([then dbt](dbt.md)).
- **Status**: The hosted job `airflow` imports these DAGs and the repair DAG, renders the keys of the Cloud Run, Kubernetes, steps and dbt DAGs, and checks the task order of the last two. None ran its tasks against Cloud Run, a cluster, `clyote serve pipeline`, a warehouse or Composer. The real binary runs under `airflow dags test` from a test DAG, not from these files.
- **How it works**: `CloudRunExecuteJobOperator` (protected by IAM on the Job only) or `KubernetesPodOperator` (runs `clyote run pipeline` with no HTTP endpoint) pass `airflow-<dag_id, first 40 characters>-<run_id with + as p>-try-<try number>`: one key per try, because a Job or a pod returns an exit status and no JSON. The `+` of an Airflow run id is refused by `--idempotency-key`, and the key must stay within 128 characters. Both set `execution_timeout`. `clyote_serve_http_dag.py` loads the serve token from an Airflow Connection password or Variable, mints a Google OIDC identity token in `Authorization: Bearer`, sends the serve token in `X-Clyote-Token`, reads the body of every answer, waits and keeps the key on `503` and on `502` with `pipeline_active`, and ends the task without a retry (`AirflowFailException`) on `400` and `401`.
- **Unverified**: that `ti.try_number` is 1 in the first try (it differs between Airflow versions), that run ids are unique per trigger, that `AirflowFailException` is not retried, and that `deferrable=True` is available on the Cloud Run operator you pin. Render the key for tries 1 and 2 against your Airflow version first.

### AWS (EventBridge Scheduler, ECS Fargate, Step Functions)

- **Document**: [Scheduling on AWS](aws-scheduling.md): a task definition fragment, a scheduler input with the schedule time in the key, a stopped-task alarm, a state machine and the Lambda position.
- **Status**: Documented from the contract, **not run**. No file creates AWS resources, and every statement about AWS is unverified. The `s3` destination is Emulator-tested only.

### Argo Workflows

- **Templates**: [`deploy/orchestrators/argo/clyote-cronworkflow.yaml`](../../deploy/orchestrators/argo/clyote-cronworkflow.yaml).
- **Status**: Example only. No job runs or lints these files, and every statement about Argo is unverified. [`argo/clyote-steps.yaml`](../../deploy/orchestrators/argo/clyote-steps.yaml) is the form with [one task for each step](#one-task-for-each-step).
- **How it works**: A `CronWorkflow` with `concurrencyPolicy: Forbid` runs one container. The key is `{{workflow.name}}-r{{retries}}`, and a `retryStrategy` expression skips the retry on exits `2` and `64`. Argo sees only the exit code: it retries exit `3` (a failed run) and exit `75` (the pipeline is held by another run) alike, each with a new key from `{{retries}}`, which is acceptable for an incremental stream with a cursor, and not for `full_refresh` with `append`.

### GitHub Actions

- **Templates**: [`deploy/orchestrators/github-actions/clyote.yml`](../../deploy/orchestrators/github-actions/clyote.yml).
- **Status**: Example only (not run, not checked with `actionlint`). Every statement about GitHub Actions is unverified.
- **How it works**: A scheduled workflow with a `concurrency` group and `cancel-in-progress: false` runs the pinned image with the key `gha-<run_id>-<run_attempt>` and writes the JSON result to the job summary. A manual re-run raises `run_attempt`, so it gets a new key. The schedule has a floor of 5 minutes, can start late or be dropped, and a public repository's schedule is disabled after 60 days without activity (all unverified): use it for small teams and loose cadences, and use `clyote serve pipeline` behind an external scheduler for a pipeline that must not miss a tick.

### Kestra

- **Templates**: [`deploy/orchestrators/kestra/clyote-flow.yaml`](../../deploy/orchestrators/kestra/clyote-flow.yaml).
- **Status**: Example only. No job runs these files. The task, trigger and runner type names are unverified. [`kestra/clyote-steps.yaml`](../../deploy/orchestrators/kestra/clyote-steps.yaml) is the form with [one task for each step](#one-task-for-each-step).
- **How it works**: A flow with a `Schedule` trigger runs the image in a Docker task runner with the key `kestra-<execution id>`. It has no retry: a retry would reuse the key and return the stored failure.

### Prefect

- **Templates**: [`deploy/orchestrators/prefect/clyote_flow.py`](../../deploy/orchestrators/prefect/clyote_flow.py), [`deploy/orchestrators/prefect/clyote_steps_flow.py`](../../deploy/orchestrators/prefect/clyote_steps_flow.py) ([one task for each step](#one-task-for-each-step)).
- **Status**: The hosted job `prefect` runs both flows against a fake `clyote` with a temporary Prefect server: a success, a refusal that is not retried, a failure retried with the keys `-r1` and `-r2`, and the three steps in order. Neither ran against a deployment, a work pool or the real binary. Statements about those are unverified.
- **How it works**: A flow with one task runs `clyote run pipeline --json` with `Popen` and classifies the result with the [result classifier](#the-result-classifier). The key is `prefect-<flow run id>` and `-r<n>` on a task retry; the task retries only `failed`, `cancelled` and `panic` outcomes, and waits with the same key on `pipeline_active`. A deployment with a cron schedule on a work pool that holds the image schedules it.

### Dagster

- **Templates**: [`deploy/orchestrators/dagster/clyote_asset.py`](../../deploy/orchestrators/dagster/clyote_asset.py) (subprocess `clyote run pipeline`), [`deploy/orchestrators/dagster/clyote_multi_asset.py`](../../deploy/orchestrators/dagster/clyote_multi_asset.py) (one asset per stream from one run), [`deploy/orchestrators/dagster/clyote_serve_asset.py`](../../deploy/orchestrators/dagster/clyote_serve_asset.py) (`clyote serve pipeline` over HTTP), [`deploy/orchestrators/dagster/clyote_steps_assets.py`](../../deploy/orchestrators/dagster/clyote_steps_assets.py) ([one task for each step](#one-task-for-each-step)).
- **Status**: The hosted job `dagster` materializes the subprocess asset, the multi-asset, the repair job and the three step assets against a fake `clyote`, and only loads the serve asset. The job `dagster-e2e` materializes the subprocess asset against the real binary. None ran in a Dagster deployment.
- **How it works**: `clyote_asset.py` starts `clyote run pipeline ... --idempotency-key dagster-<run_id>[-r<retry_number>] --json` with `Popen` (no HTTP endpoint). It forwards SIGTERM to the child and waits 30 seconds before it kills, so Clyote can record `cancelled`. It logs the stderr events, picks the structured error object (`code` without `severity`), waits and keeps the key on `pipeline_active`, fails without a retry on exits `2` and `64`, and emits `MaterializeResult` metadata. `clyote_serve_asset.py` uses a `ConfigurableResource` (`EnvVar("CLYOTE_SERVE_AUTH_TOKEN")`) to send `Authorization: Bearer <id-token>` (on private Cloud Run) plus `X-Clyote-Token`, reads the body of every answer, and applies the same rules to `503`, `502`, `400` and `401`.
- **Unverified**: that a retry policy reuses `context.run_id` and numbers `context.retry_number`, how an interrupted step ends, and that `subprocess.run` kills its child with SIGKILL when interrupted.
- **A package**: [`deploy/orchestrators/dagster-clyote/`](../../deploy/orchestrators/dagster-clyote/README.md) holds the same rules as a `ConfigurableResource` and an asset factory (see [A package for each orchestrator](#a-package-for-each-orchestrator)). It is an example, unpublished; its tests run against a fake `clyote`.
- **One asset per stream**: `clyote_multi_asset.py` runs `clyote run pipeline` once and yields one `MaterializeResult` per stream from the `outputs` of the result. It is not partitioned: a partition would not select data. A stream with no output is reported with zero records.
- **State**: The cursor is stored with the destination, not in Dagster. Dagster needs no state of its own. A DuckDB file has one writer, so do not run two pipelines that write to the same file at the same time; use one file per pipeline, or serialize them.
- **A Cloud Run Job started from Dagster** fixes the pipeline argument in the Job and adds the per-run part (`--idempotency-key`, limits) as a container argument override on each execution. Overrides need the permission `run.jobs.runWithOverrides`, which a plain invoker role may lack (unverified here: check the role's permission list in the Google Cloud documentation). This repository ships no Terraform variable or role for it; grant the permission to the Dagster identity yourself, on the one Job. A Job execution returns an exit status and no JSON, so read the outcome with `clyote status pipeline` (see [Run status over HTTP](#run-status-over-http)).

## A package for each orchestrator

**Dagster: an example package, not published.** [`deploy/orchestrators/dagster-clyote/`](../../deploy/orchestrators/dagster-clyote/README.md) holds a resource (`ClyoteResource`: `Popen`, SIGTERM forwarding, the key rule, a wait on `pipeline_active`), a `raise_unless_succeeded` that turns an outcome into a `Failure` with or without a retry, an asset factory (`clyote_assets`: one multi-asset per pipeline, one asset per stream), and a copy of the classifier. It carries the trove classifier `Private :: Do Not Upload` (which makes PyPI refuse an upload, unverified) and has version `0.0.0`. The hosted job `dagster` runs its tests against a fake `clyote`, not the real binary. It is there because Dagster is the orchestrator where the per-stream `outputs[]` of a run map onto assets, and because the example files repeat the same subprocess and key handling. A release, a version matrix against Dagster versions and a sensor over `clyote status pipeline` are not part of it.

**Airflow: no operator module.** The transport operators already exist for each shape (Cloud Run Job, Kubernetes pod, HTTP); what an Airflow DAG is missing is the classification of the result and the key rule, which the [classifier](#the-result-classifier) and the key section above give in about 50 lines that a DAG can import. A module of Clyote's own would add a second release train and a version matrix against Airflow versions and providers for that gap alone. It would become worth writing for something an operator cannot do today: a hook that chooses the Job, pod, Docker or serve shape; an `on_kill` that sends SIGTERM and waits; a deferrable trigger that polls `GET /status` without holding a worker; a sensor over `clyote status pipeline`; per-stream records in XCom. None of that is written, and each of these Airflow capabilities is **unverified** (from memory of the Airflow documentation).

## Run status over HTTP

`clyote serve pipeline` answers `GET /status?run_id=<uuid>` (one run) and `GET /status` or `GET /status?limit=<n>` (the newest runs, `limit` from 1 to 100, the child's default when absent) for the pipeline it serves. It reads nothing itself: it runs `clyote status pipeline` for that pipeline and destination and maps the result.

| Answer | Meaning |
|---|---|
| `200` + status JSON | The run is known: `state` is `pending`, `succeeded`, `failed` or `cancelled`, with `attempt_id`, timestamps, and `lease_deadline` while pending. |
| `404 run_not_found` | No such run for this pipeline, or a run that found nothing new (idle runs store no record). |
| `400 run_id_invalid` | A query that is neither exactly one `run_id=<uuid>` parameter nor the list form. |
| `400 limit_invalid` | A `limit` that is not a whole number from 1 to 100. |
| `502 status_unavailable` | The lookup failed; no detail is echoed. |

It is read-only and never starts a run (unlike `POST /run`). It has the same authentication as `/run` and adds no credential. A DuckDB destination opens the database read-only, so it cannot be read while a run holds the writer.

## What the hosted job checks

[`.github/workflows/orchestrators.yml`](../../.github/workflows/orchestrators.yml) runs on a hosted runner when a file under `deploy/orchestrators/`, the example files it names, this page or [dbt](dbt.md) changes. It has ten jobs. The examples are written for, and checked with, Airflow 3.4.1, Dagster 1.13.35 and Prefect 3.9.8. The Airflow files import from `airflow.sdk`, which Airflow 2 does not have.

| Job | What it shows |
|---|---|
| `classifier` | The [result classifier](#the-result-classifier) gives the expected outcome for each fixture |
| `airflow` | The DAGs of `airflow/` import without errors. The keys of the Cloud Run, Kubernetes, steps and dbt DAGs render, are valid and differ between try 1 and try 2. The steps and dbt DAGs have their tasks in order |
| `dagster` | The assets load and materialize against a fake `clyote` that replays the fixtures: the subprocess asset, the multi-asset, the repair job, the three step assets in order, and the example package |
| `prefect` | Both flows run against the fake `clyote` with a temporary Prefect server |
| `binary` | `clyote` builds with the `small` profile of [Build features](build-features.md) (the HTTP source and the local directory destination) and starts |
| `airflow-e2e` | A test DAG of four tasks runs that binary under `airflow dags test`: a first run, the same key again, a refused key, a new key |
| `dagster-e2e` | The subprocess asset materializes twice with that binary, and fails without a retry on a pipeline file that does not exist |
| `kubernetes` | The CronJob and the short-interval Deployment run on a kind cluster: one successful run, one concurrent run refused with exit `75`, and a serve process that commits on its own timer |
| `dbt` | `clyote` builds with the default features; `clyote run pipeline`, `export` and `dbt build` run on the [dbt example](dbt.md), again after a second load, and the row counts are checked |
| `deploy-helpers` | `shellcheck` on [`deploy/resolve-image.sh`](../../deploy/resolve-image.sh), that script against stub `docker` and `cosign` commands, and a parse of the two stage examples ([`gke-cronjob-stages.yaml`](../../deploy/gcp/gke-cronjob-stages.yaml) and [`cloud-run-job-stages.yaml`](../../deploy/gcp/cloud-run-job-stages.yaml)). It applies nothing |

The files of the end-to-end jobs are in [`deploy/orchestrators/e2e/`](../../deploy/orchestrators/e2e/README.md). The requirements files pin the versions. A change to the Rust sources does not start the workflow.

None of this shows that a DAG, an asset or a flow works in a deployed Airflow, Composer, Dagster or Prefect. The kind cluster is a throwaway one with a host path in place of shared storage. The Dagster jobs do not materialize a failed run, because the retry policy of the example waits 60 seconds between tries; the classifier job covers that outcome.

## What was run

The files under `deploy/orchestrators/` and `deploy/systemd/` are examples. This table says how far each one was run.

| Item | What was run | Where |
|---|---|---|
| `clyote run pipeline --idempotency-key` reuse (`reused: false`, then `reused: true`) | The CLI twice with one key against DuckDB | Local, no orchestrator |
| Exit `2` (invalid source) and exit `3` (unreachable source host) | The CLI | `cli/extract/tests/exit_codes.rs` |
| `GET /status` on a DuckDB destination: known run `200`, unknown `404`, malformed id `400`, other path `404` | A real `clyote serve pipeline` | Local, no orchestrator |
| Cloud Scheduler to `clyote serve pipeline` on Cloud Run at 30 s, 60 s and hourly | Measured (`us-central1`, 2026-11-20 and 21) | [Cloud Run scheduling](cloud-run-scheduling.md#measured-a-60-second-cadence-on-cloud-run) |
| Exit `4` after SIGTERM | Implemented from the same terminal state. `cli/extract/tests/sigterm_exit.rs` sends SIGTERM to a real `clyote run pipeline` that waits on a slow loopback source and asserts exit `4`, the `cancelled` terminal event and the stored outcome under the same key. The streaming-source test sends SIGTERM to a real run too and asserts only that the exit is not a success | `cli/extract/tests/sigterm_exit.rs`, in the Gate |
| `GET /status` on a GCS or BigQuery destination, and the Cloud Run authentication path | Not run | Not run |
| Airflow DAGs (including the repair DAG) | Imported and their keys rendered. No task of these DAGs ran | Job `airflow` |
| Dagster assets, the repair job and the example package | Materialized against a fake `clyote`; the serve asset only loaded | Job `dagster` |
| Prefect flows | Run against a fake `clyote` with a temporary server | Job `prefect` |
| The real binary from an Airflow `dags test` (a test DAG) and from the Dagster subprocess asset | Run against a loopback source and a `local` destination | Jobs `airflow-e2e` and `dagster-e2e` |
| Kubernetes CronJob and short-interval Deployment | Applied to a kind cluster | Job `kubernetes` |
| The dbt example, laptop form | Loaded, exported and built twice | Job `dbt` |
| Docker Compose: PostgreSQL, `clyote serve pipeline` and Grafana | Loaded two files on the schedule; every panel read through Grafana; the role of Grafana refused outside the views | [Compose workflow](../../.github/workflows/compose.yml) |
| systemd, Google Workflows, Cloud Scheduler to a Job, Argo, GitHub Actions, Kestra, the dbt forms for a warehouse | Not run in CI or in a cluster, project or VM | Not in CI |
| Every `X-Clyote-Token` caller example against a live Cloud Run revision | Not run | Not in CI |

A statement about an outside product on this page (Airflow, Cloud Composer, Dagster, Prefect, Cloud Scheduler, Cloud Run, Kubernetes, systemd) is **unverified** unless a job above shows it: it was written from memory of that product's documentation and has not been checked against a pinned version. Check each one before you rely on it.
