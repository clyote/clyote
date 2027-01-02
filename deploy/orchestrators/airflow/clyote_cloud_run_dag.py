# Example Apache Airflow / Cloud Composer DAG that triggers a Clyote Cloud Run Job via
# `CloudRunExecuteJobOperator`.
# This is an example only. The hosted job `airflow` imports this DAG and renders its key. No job runs
# its task, and it has not run against Cloud Run or Cloud Composer.
#
# Auth note:
# - A Cloud Run Job has no HTTP endpoint and is protected by IAM on the Job only (`roles/run.invoker`
#   or `run.jobs.run` / `run.jobs.runWithOverrides`). No serve token applies.
# - To call `clyote serve pipeline` over HTTP instead, see `clyote_serve_http_dag.py`.
#
# Idempotency and retry contract (docs/operations/orchestrators.md, "Keys and retries"):
# - Clyote maps `--idempotency-key` to a deterministic UUIDv5 `run_id`.
# - A terminal failure (`exit 3`) is final for its key: re-running the same key returns the
#   stored failure with `"reused": true` and exit code `3`.
# - A Cloud Run Job returns an exit status to Airflow and no JSON, so this DAG cannot tell a failed
#   run from `pipeline_active` and uses one key per try (`-try-{{ ti.try_number }}`). That is safe
#   for an incremental stream with a cursor (a retry after a lost acknowledgement costs one idle or
#   small run) and NOT safe for `full_refresh` with `append`, which delivers everything again.
# - Exception: if the previous attempt was killed (SIGKILL/OOM) and ended by lease expiry
#   (`ended_by_expiry`), GCS and DuckDB allow the SAME key to run again up to 3 attempts.
# - The key is `airflow-<dag_id, first 40 characters>-<run_id with + as p>-try-<n>`. `run_id` is
#   unique per DAG run, so two manual triggers in one second do not share a key (unverified: that
#   Airflow run ids are unique per trigger, from memory), and the replace keeps the `+` of a run id
#   out of the key (`--idempotency-key` accepts `[A-Za-z0-9._:-]`, 1..=128 chars; a longer key
#   exits 2 with CLY-RUN-IDEMPOTENCY-KEY-INVALID). Whether `ti.try_number` is 1 in the first try
#   differs between Airflow versions (unverified): render the key for tries 1 and 2 before relying
#   on it. The hosted job renders the Jinja `replace` filter with Airflow.
# - To read the outcome, add a second task that calls `clyote status pipeline` or `GET /status` with the
#   run id computed from the key (see "Run id and keys" in the orchestrators page).
# - Exit `2` (refused input) fails the Job and Airflow retries it, because the Job path cannot see
#   the code. Use the serve DAG, which reads the answer, when a refusal must not be retried.
#
# Work left: a run that read a part and left the rest also exits `0`, and its `windows_remaining: true`
# is in a result this DAG does not see. `--max-runs 4` runs again while work is left, up to 4 runs. Each
# has the whole `limits.deadline_seconds` of the Pipeline, so the Job and the task need time for all of
# them. What the fourth leaves waits for the next DAG run.

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
from airflow.sdk import DAG

PROJECT_ID = "example-project"
REGION = "us-central1"
JOB_NAME = "clyote-batch"
PIPELINE_PATH = "gs://example-config-bucket/_clyote/config/pipelines/example-pipeline.yaml"

with DAG(
    dag_id="clyote_cloud_run_extract",
    description="Example DAG invoking Clyote via a Cloud Run Job (no job runs its task).",
    start_date=datetime(2026, 1, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        # Bounds a hung task; the Job's own `timeoutSeconds` bounds the execution.
        "execution_timeout": timedelta(hours=2),
    },
    tags=["clyote", "example"],
) as dag:
    # A non-zero exit code (2 refused input, 3 failed, 4 cancelled, 75 `pipeline_active`, 101 panic)
    # fails the Cloud Run Job execution and marks this Airflow task failed.
    extract = CloudRunExecuteJobOperator(
        task_id="clyote_run",
        project_id=PROJECT_ID,
        region=REGION,
        job_name=JOB_NAME,
        # `deferrable=True` frees the worker while the execution runs; it needs a triggerer and the
        # operator must support it in the provider version you pin (unverified, from memory).
        overrides={
            "container_overrides": [
                {
                    "args": [
                        "run",
                        "pipeline",
                        PIPELINE_PATH,
                        "--max-runs",
                        "4",
                        "--idempotency-key",
                        "airflow-{{ dag.dag_id[:40] }}-{{ run_id | replace('+', 'p') }}-try-{{ ti.try_number }}",
                        "--json",
                    ],
                }
            ],
        },
    )
