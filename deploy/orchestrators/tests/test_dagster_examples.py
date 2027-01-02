"""The Dagster examples load and materialize against a fake `clyote` that replays fixtures.

Needs Dagster (see requirements-dagster.txt). Run with `pytest deploy/orchestrators/tests/test_dagster_examples.py`.
A fixture that ends in a retryable failure is not materialized here: the examples' retry policy waits
60 seconds between tries. The classifier tests cover those outcomes.
"""

from __future__ import annotations

import json
import re
import stat
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("dagster")

import dagster  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "lib"), str(ROOT / "dagster")]

import clyote_asset  # noqa: E402
import clyote_multi_asset  # noqa: E402
import clyote_repair_job  # noqa: E402
import clyote_serve_asset  # noqa: E402
import clyote_steps_assets  # noqa: E402


@pytest.fixture()
def fake(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    script = tmp_path / "clyote"
    script.write_text(f"#!{sys.executable}\n" + (ROOT / "tests" / "fake_clyote.py").read_text().split("\n", 1)[1])
    script.chmod(script.stat().st_mode | stat.S_IXUSR)
    log = tmp_path / "argv.log"
    monkeypatch.setenv("CLYOTE_ARGV_LOG", str(log))
    monkeypatch.setattr(clyote_asset, "BUSY_WAIT_SECONDS", 0)

    def use(fixture: str) -> tuple[str, Path]:
        monkeypatch.setenv("CLYOTE_FIXTURE", str(ROOT / "fixtures" / f"{fixture}.json"))
        log.write_text("")
        return str(script), log

    return use


def _config(binary: str) -> dict:
    return {"pipeline_path": "/etc/clyote/pipelines/example-pipeline/pipeline.yaml", "clyote_bin": binary}


def _run_asset(asset, name: str, binary: str):
    return dagster.materialize(
        [asset],
        run_config={"ops": {name: {"config": _config(binary)}}},
        raise_on_error=False,
    )


@pytest.mark.parametrize("fixture", ["succeeded", "idle", "reused_success"])
def test_a_success_materializes_the_asset(fake, fixture: str) -> None:
    binary, log = fake(fixture)
    result = _run_asset(clyote_asset.clyote_pipeline_extract, "clyote_pipeline_extract", binary)
    assert result.success
    argv = json.loads(log.read_text().splitlines()[0])
    assert argv[:2] == ["run", "pipeline"] and not argv[2].startswith("-")
    key = argv[argv.index("--idempotency-key") + 1]
    assert re.fullmatch(r"dagster-[0-9a-f-]+", key), key


@pytest.mark.parametrize("fixture", ["refused_key_invalid", "refused_usage", "unknown_outcome", "killed"])
def test_a_refusal_or_unknown_outcome_fails_without_a_retry(fake, fixture: str) -> None:
    binary, _ = fake(fixture)
    result = _run_asset(clyote_asset.clyote_pipeline_extract, "clyote_pipeline_extract", binary)
    assert not result.success
    assert not [event for event in result.all_events if event.event_type_value == "STEP_UP_FOR_RETRY"]


def test_a_busy_pipeline_is_tried_again_with_the_same_key(fake, monkeypatch: pytest.MonkeyPatch) -> None:
    """One try of the step: the example waits and calls `clyote run pipeline` again with the key it started with.

    `run_step` is the step without the Dagster context. Materialized, a busy pipeline ends the step
    with a retryable `Failure`, and the example's `RetryPolicy(max_retries=2, delay=60)` runs the step
    again: three tries of `BUSY_ATTEMPTS` calls each, the second and the third with the keys `-r1` and
    `-r2` (docs/operations/orchestrators.md, "Keys and retries"), 60 seconds apart. That is the design,
    and it is why a test that materializes cannot count three calls. A context from
    `build_asset_context` cannot be used either: its `retry_number` fails (checked with Dagster 1.13).
    """
    monkeypatch.setattr(clyote_asset, "BUSY_ATTEMPTS", 3)
    binary, log = fake("busy")
    config = clyote_asset.ClyotePipelineConfig(**_config(binary))
    logged: list[str] = []
    with pytest.raises(dagster.Failure) as raised:
        clyote_asset.run_step(logged.append, config, "dagster-abc")
    assert raised.value.allow_retries is not False
    keys = [json.loads(line)[json.loads(line).index("--idempotency-key") + 1] for line in log.read_text().splitlines()]
    assert keys == ["dagster-abc"] * 3
    assert logged, "the stderr events of the runs are passed to the log"


def test_a_step_retry_takes_the_next_key_and_keeps_the_dagster_run_id() -> None:
    first = SimpleNamespace(run=SimpleNamespace(run_id="abc"), retry_number=0)
    retry = SimpleNamespace(run=SimpleNamespace(run_id="abc"), retry_number=2)
    assert clyote_asset._idempotency_key(first) == "dagster-abc"
    assert clyote_asset._idempotency_key(retry) == "dagster-abc-r2"
    with pytest.raises(dagster.Failure) as raised:
        clyote_asset._idempotency_key(SimpleNamespace(run=SimpleNamespace(run_id="r" * 200), retry_number=0))
    assert raised.value.allow_retries is False


def test_the_multi_asset_materializes_one_result_per_stream(fake) -> None:
    binary, _ = fake("succeeded")
    result = dagster.materialize(
        [clyote_multi_asset.clyote_streams],
        run_config={"ops": {"clyote_streams": {"config": _config(binary)}}},
        raise_on_error=False,
    )
    assert result.success
    records = {
        event.materialization.asset_key.to_user_string(): event.materialization.metadata["records"].value
        for event in result.get_asset_materialization_events()
    }
    assert records == {"items": 120, "orders": 0}


@pytest.mark.parametrize("fixture, left", [("succeeded", False), ("succeeded_windows_remaining", True)])
def test_the_assets_say_whether_work_is_left(fake, fixture: str, left: bool) -> None:
    binary, _ = fake(fixture)
    for asset, name in [
        (clyote_asset.clyote_pipeline_extract, "clyote_pipeline_extract"),
        (clyote_multi_asset.clyote_streams, "clyote_streams"),
    ]:
        result = _run_asset(asset, name, binary)
        assert result.success
        events = result.get_asset_materialization_events()
        assert {event.materialization.metadata["windows_remaining"].value for event in events} == {left}


def test_the_repair_job_runs_repair_run(fake) -> None:
    binary, log = fake("succeeded")
    result = clyote_repair_job.clyote_repair.execute_in_process(
        run_config={
            "ops": {
                "clyote_repair_run": {
                    "config": {
                        **_config(binary),
                        "stream": "items",
                        "from_instant": "2025-10-01T00:00:00Z",
                        "to_instant": "2026-01-01T00:00:00Z",
                    }
                }
            }
        },
        raise_on_error=False,
    )
    assert result.success
    argv = json.loads(log.read_text().splitlines()[0])
    assert argv[:2] == ["repair", "pipeline"] and not argv[2].startswith("-")
    assert "--yes" in argv
    assert "--idempotency-key" not in argv


def test_the_serve_example_defines_its_asset_and_resource() -> None:
    assert clyote_serve_asset.defs is not None
    assert clyote_serve_asset.clyote_serve_extract is not None


STEPS = ["extract", "transform", "enrich"]


def _materialize_steps(binary: str):
    return dagster.materialize(
        [
            clyote_steps_assets.clyote_extract,
            clyote_steps_assets.clyote_transform,
            clyote_steps_assets.clyote_enrich,
        ],
        run_config={"ops": {f"clyote_{step}": {"config": _config(binary)} for step in STEPS}},
        raise_on_error=False,
    )


def test_the_steps_assets_materialize_in_order_with_one_key(fake, monkeypatch: pytest.MonkeyPatch) -> None:
    binary, log = fake("succeeded")
    stages = str(ROOT / "fixtures" / "succeeded_stages_alone.json")
    monkeypatch.setenv("CLYOTE_FIXTURE_TRANSFORM", stages)
    monkeypatch.setenv("CLYOTE_FIXTURE_ENRICH", stages)
    result = _materialize_steps(binary)
    assert result.success
    calls = [json.loads(line) for line in log.read_text().splitlines()]
    assert [argv[2].rsplit(".", 1)[-1] for argv in calls] == STEPS
    assert len({argv[argv.index("--idempotency-key") + 1] for argv in calls}) == 1
    assert ["--with-enrich" in argv for argv in calls] == [False, False, True]
    events = result.get_asset_materialization_events()
    assert [event.materialization.asset_key.to_user_string() for event in events] == [
        f"clyote_{step}" for step in STEPS
    ]
    assert [event.materialization.metadata["records"].value for event in events] == [120, 120, 120]


def test_a_refused_step_stops_the_assets_after_it(fake, monkeypatch: pytest.MonkeyPatch) -> None:
    binary, log = fake("succeeded")
    monkeypatch.setenv("CLYOTE_FIXTURE_TRANSFORM", str(ROOT / "fixtures" / "refused_usage.json"))
    result = _materialize_steps(binary)
    assert not result.success
    calls = [json.loads(line) for line in log.read_text().splitlines()]
    assert [argv[2].rsplit(".", 1)[-1] for argv in calls] == ["extract", "transform"]


def test_only_the_step_that_calls_a_model_has_no_retry_policy() -> None:
    assert clyote_steps_assets.clyote_extract.op.retry_policy is not None
    assert clyote_steps_assets.clyote_transform.op.retry_policy is not None
    assert clyote_steps_assets.clyote_enrich.op.retry_policy is None
