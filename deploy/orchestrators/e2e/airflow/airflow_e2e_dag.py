# The Airflow DAG of the end-to-end check: four tasks, each one running the real `clyote run pipeline --json`
# through `deploy/orchestrators/e2e/e2e_steps.py` against a loopback source and a `local`
# destination. It is a test file, not a model DAG: the example DAGs are in `deploy/orchestrators/airflow/`.
# Run it with `airflow dags test clyote_e2e_airflow 2026-01-01` (`.github/workflows/orchestrators.yml`).
# The job `airflow-e2e` passed with the pinned Airflow version: the `PythonOperator` import path,
# `op_kwargs` and the order of the tasks under `dags test` are as written here.

from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

from e2e_steps import STEP_ORDER, run_step

with DAG(
    dag_id="clyote_e2e_airflow",
    description="End-to-end check of the real clyote binary from Airflow (test file).",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args={"retries": 0},
    tags=["clyote", "e2e"],
) as dag:
    previous = None
    for step in STEP_ORDER:
        task = PythonOperator(task_id=f"clyote_{step}", python_callable=run_step, op_kwargs={"name": step})
        if previous is not None:
            previous >> task
        previous = task
