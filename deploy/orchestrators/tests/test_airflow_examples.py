"""The Airflow examples import without errors and render a valid, per-try idempotency key.

Needs Apache Airflow (see requirements-airflow.txt). Run with `pytest deploy/orchestrators/tests/test_airflow_examples.py`.
"""

from __future__ import annotations

import re
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("airflow")

from airflow.dag_processing.dagbag import DagBag  # noqa: E402

DAG_FOLDER = Path(__file__).resolve().parent.parent / "airflow"
KEY = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
RUN_IDS = [
    "scheduled__2026-01-01T00:00:00+00:00",
    "manual__2026-01-01T00:00:00.123456+00:00",
]


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    return DagBag(dag_folder=str(DAG_FOLDER))


def _dag(dagbag: DagBag, dag_id: str):
    """The DAG the file parse produced. `DagBag.get_dag` asks the metadata database for the DAG row
    first, and this job has no initialised database (the checks here need none)."""
    return dagbag.dags[dag_id]


def test_every_dag_imports_without_errors(dagbag: DagBag) -> None:
    assert dagbag.import_errors == {}
    assert {
        "clyote_cloud_run_extract",
        "clyote_kubernetes_extract",
        "clyote_serve_http_extract",
        "clyote_repair",
        "clyote_steps",
        "clyote_dbt",
    } <= set(dagbag.dag_ids)


def _key_template(task) -> str:
    if hasattr(task, "overrides"):
        args = task.overrides["container_overrides"][0]["args"]
    else:
        args = task.arguments
    return args[args.index("--idempotency-key") + 1]


@pytest.mark.parametrize("dag_id", ["clyote_cloud_run_extract", "clyote_kubernetes_extract"])
def test_the_rendered_key_is_valid_and_differs_per_try(dagbag: DagBag, dag_id: str) -> None:
    dag = _dag(dagbag, dag_id)
    template = _key_template(dag.get_task("clyote_run"))
    env = dag.get_template_env()
    for run_id in RUN_IDS:
        keys = []
        for try_number in (1, 2):
            context = {
                "dag": SimpleNamespace(dag_id=dag_id),
                "run_id": run_id,
                "ti": SimpleNamespace(try_number=try_number),
            }
            keys.append(env.from_string(template).render(**context))
        assert all(KEY.match(key) for key in keys), keys
        assert keys[0] != keys[1]


@pytest.mark.parametrize("dag_id", ["clyote_cloud_run_extract", "clyote_kubernetes_extract"])
def test_a_task_that_sees_only_the_exit_code_runs_again_while_work_is_left(dagbag: DagBag, dag_id: str) -> None:
    task = _dag(dagbag, dag_id).get_task("clyote_run")
    args = task.overrides["container_overrides"][0]["args"] if hasattr(task, "overrides") else task.arguments
    assert args[args.index("--max-runs") + 1] == "4"


def test_a_long_dag_id_still_gives_a_key_within_128_characters(dagbag: DagBag) -> None:
    dag = _dag(dagbag, "clyote_cloud_run_extract")
    template = _key_template(dag.get_task("clyote_run"))
    context = {
        "dag": SimpleNamespace(dag_id="d" * 250),
        "run_id": RUN_IDS[1],
        "ti": SimpleNamespace(try_number=3),
    }
    assert KEY.match(dag.get_template_env().from_string(template).render(**context))


def test_the_repair_dag_has_no_schedule_and_runs_repair_run(dagbag: DagBag) -> None:
    dag = _dag(dagbag, "clyote_repair")
    assert dag.schedule is None
    args = dag.get_task("clyote_repair_run").overrides["container_overrides"][0]["args"]
    assert args[:2] == ["repair", "pipeline"] and not args[2].startswith("-")
    assert "--yes" in args
    assert "--idempotency-key" not in args


def _render(dag, template: str, run_id: str, try_number: int, dag_id: str | None = None) -> str:
    context = {
        "dag": SimpleNamespace(dag_id=dag_id or dag.dag_id),
        "run_id": run_id,
        "ti": SimpleNamespace(try_number=try_number),
    }
    return dag.get_template_env().from_string(template).render(**context)


def _assert_keys_of_the_tries(dag, template: str) -> None:
    for run_id in RUN_IDS:
        first, second = (_render(dag, template, run_id, number) for number in (1, 2))
        assert KEY.match(first) and KEY.match(second) and first != second, (first, second)
    # The longest dag id that is kept and a two-digit try: what clyote_steps_dag.py says of K.
    longest = _render(dag, template, RUN_IDS[1], 10, dag_id="d" * 250)
    assert len(longest) <= 80 and KEY.match(longest + ":" + "s" * 47), longest


def test_the_steps_dag_runs_extract_then_transform_then_enrich(dagbag: DagBag) -> None:
    dag = _dag(dagbag, "clyote_steps")
    assert dag.max_active_runs == 1
    assert set(dag.task_ids) == {"extract", "transform", "enrich"}
    assert dag.get_task("extract").downstream_task_ids == {"transform"}
    assert dag.get_task("transform").downstream_task_ids == {"enrich"}
    templates = set()
    for step in ("extract", "transform", "enrich"):
        task = dag.get_task(step)
        args = task.overrides["container_overrides"][0]["args"]
        assert args[:2] == ["run", "pipeline"] and args[2].endswith(f".yaml.{step}")
        assert ("--with-enrich" in args) == (step == "enrich")
        # A second run of the model costs money, so only the other two run again while work is left.
        assert ("--max-runs" in args) == (step != "enrich")
        assert task.job_name == f"clyote-{step}"
        templates.add(_key_template(task))
    assert len(templates) == 1, "the three tasks use one key"
    assert dag.get_task("enrich").retries == 0
    _assert_keys_of_the_tries(dag, templates.pop())


def test_the_dbt_dag_runs_clyote_then_dbt(dagbag: DagBag) -> None:
    dag = _dag(dagbag, "clyote_dbt")
    assert set(dag.task_ids) == {"extract", "dbt_build"}
    extract, build = dag.get_task("extract"), dag.get_task("dbt_build")
    assert extract.downstream_task_ids == {"dbt_build"}
    assert extract.bash_command.startswith("clyote run pipeline ") and ".yaml.extract " in extract.bash_command
    assert " --max-runs 4 " in extract.bash_command
    assert build.bash_command == "dbt build"
    assert extract.cwd == build.cwd
    _assert_keys_of_the_tries(dag, extract.env["CLYOTE_KEY"])
