# Example Apache Airflow / Cloud Composer DAG: extract >> transform >> enrich, one Cloud Run Job each.
# Needs: `apache-airflow-providers-google`, the three jobs of `deploy/gcp/cloud-run-job-stages.yaml`, and a
# Pipeline with a `transform` and an `enrich` stage. The jobs share no disk: every destination of the
# Pipeline must be a store that all three reach, such as a bucket, never a local folder.
# Status: a hosted job imports this DAG, checks the order of its tasks and renders their keys. It has not
# run against Cloud Run or Composer.
#
# Keys (docs/operations/orchestrators.md, "One task for each step"): each task runs
# `clyote run pipeline <pipeline>.<step> --idempotency-key <key> --json`. In the first try the three keys are
# the same, so the runs carry the keys that one `clyote run pipeline` of the whole Pipeline gives them: extract uses
# the key K, a stage `K:<stage id>`. A failure is final for its key, so a retry takes a new one (the try
# number). With a scheduled or manual run id, K is at most 80 characters, which leaves 47 for a stage id
# within the 128 of a key.
#
# Work left: a run that read a part and left the rest also exits 0, and a job gives no result to read.
# `--max-runs 4` runs again while work is left, up to 4 runs, each with its own deadline, so give the job
# time for all of them. What the fourth leaves waits for the next DAG run.

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
from airflow.sdk import DAG

PROJECT_ID = "example-project"
REGION = "us-central1"
# The path inside the image of the jobs, as in deploy/gcp/cloud-run-job-stages.yaml.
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
    description="Example DAG: one Clyote step for each task.",
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    # One DAG run at a time.
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(hours=2),
    },
    tags=["clyote", "example"],
) as dag:
    extract = clyote_step("extract", "--max-runs", "4")
    transform = clyote_step("transform", "--max-runs", "4")
    # `--with-enrich` calls a model, which costs money: no automatic retry and no second run.
    enrich = clyote_step("enrich", "--with-enrich", retries=0)

    extract >> transform >> enrich
