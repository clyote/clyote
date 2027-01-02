# Example Apache Airflow DAG for a warehouse: Clyote loads, then dbt builds. Two tasks, in one image that has
# both.
# Needs: `clyote`, `dbt-core` with `dbt-postgres` or `dbt-bigquery`, and a dbt project at PROJECT_DIR that
# holds a Pipeline with a `postgres` or `bigquery` destination at pipelines/orders/pipeline.yaml and sources
# that name the tables Clyote writes (docs/operations/dbt.md, "In a warehouse"). There is no export step.
# The project of `deploy/orchestrators/dbt/` is the laptop form, which reads exported files.
# Status: a hosted job imports this DAG, checks the order of its tasks and renders the key. It has not run
# against a warehouse.
#
# The key is one for each try, as in clyote_steps_dag.py. It reaches the shell as a variable, not as text
# of the command. `.extract` after the file loads and runs no stage of the Pipeline.
#
# A run that read a part and left the rest also exits 0, and dbt would then build on a part. `--max-runs 4`
# runs again while work is left, up to 4 runs, each with its own deadline. To stop before dbt when work is
# still left after them, read `windows_remaining` in the JSON result.

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PROJECT_DIR = "/opt/clyote/warehouse"
KEY = "airflow-{{ dag.dag_id[:24] }}-{{ run_id | replace('+', 'p') }}-try-{{ ti.try_number }}"

with DAG(
    dag_id="clyote_dbt",
    description="Example DAG: clyote run pipeline, then dbt build.",
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    # One DAG run at a time.
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(hours=1),
    },
    tags=["clyote", "dbt", "example"],
) as dag:
    extract = BashOperator(
        task_id="extract",
        bash_command=(
            "clyote run pipeline pipelines/orders/pipeline.yaml.extract "
            '--max-runs 4 --idempotency-key "$CLYOTE_KEY" --json'
        ),
        cwd=PROJECT_DIR,
        env={"CLYOTE_KEY": KEY},
        append_env=True,
    )
    build = BashOperator(task_id="dbt_build", bash_command="dbt build", cwd=PROJECT_DIR)

    extract >> build
