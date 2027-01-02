"""The two Prefect flows run against a fake `clyote` that replays fixtures.

Needs Prefect (see requirements-prefect.txt). Run with `pytest deploy/orchestrators/tests/test_prefect_examples.py`.
The flows run against a temporary local Prefect server (`prefect_test_harness`): no login and no deployment.
"""

from __future__ import annotations

import json
import logging
import stat
import sys
from pathlib import Path

import pytest

pytest.importorskip("prefect")

from prefect.testing.utilities import prefect_test_harness  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "lib"), str(ROOT / "prefect")]

import clyote_flow  # noqa: E402
import clyote_steps_flow  # noqa: E402

STEPS = ["extract", "transform", "enrich"]


@pytest.fixture(scope="module", autouse=True)
def server():
    with prefect_test_harness():
        yield


@pytest.fixture()
def fake(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    script = tmp_path / "clyote"
    script.write_text(f"#!{sys.executable}\n" + (ROOT / "tests" / "fake_clyote.py").read_text().split("\n", 1)[1])
    script.chmod(script.stat().st_mode | stat.S_IXUSR)
    log = tmp_path / "argv.log"
    monkeypatch.setenv("PATH", str(tmp_path), prepend=":")
    monkeypatch.setenv("CLYOTE_ARGV_LOG", str(log))

    def use(fixture: str) -> Path:
        monkeypatch.setenv("CLYOTE_FIXTURE", str(ROOT / "fixtures" / f"{fixture}.json"))
        log.write_text("")
        return log

    return use


def _calls(log: Path) -> list[list[str]]:
    return [json.loads(line) for line in log.read_text().splitlines()]


def _option(argv: list[str], name: str) -> str:
    return argv[argv.index(name) + 1]


def test_the_flow_runs_the_pipeline_once(fake) -> None:
    log = fake("succeeded")
    assert clyote_flow.clyote_sync()["kind"] == "succeeded"
    [argv] = _calls(log)
    assert argv[:2] == ["run", "pipeline"] and argv[2].endswith(".yaml")
    assert _option(argv, "--idempotency-key").startswith("prefect-")


def test_the_flow_says_that_work_is_left(
    fake, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    fake("succeeded_windows_remaining")
    # Prefect's own loggers do not pass their records on, so the test gives the flow a plain one.
    monkeypatch.setattr(clyote_flow, "get_run_logger", lambda: logging.getLogger("clyote-test"))
    assert clyote_flow.clyote_sync()["windows_remaining"] is True
    assert "Work is left" in caplog.text


def test_a_failed_run_is_retried_with_the_next_key(fake, monkeypatch: pytest.MonkeyPatch) -> None:
    log = fake("failed_fresh")
    monkeypatch.setattr(clyote_flow, "clyote_run", clyote_flow.clyote_run.with_options(retry_delay_seconds=0))
    with pytest.raises(clyote_flow.ClyoteRetryable):
        clyote_flow.clyote_sync()
    keys = [_option(argv, "--idempotency-key") for argv in _calls(log)]
    assert keys == [keys[0], f"{keys[0]}-r1", f"{keys[0]}-r2"]


def test_a_refusal_is_not_retried(fake) -> None:
    log = fake("refused_usage")
    with pytest.raises(clyote_flow.ClyoteRefused):
        clyote_flow.clyote_sync()
    assert len(_calls(log)) == 1


def test_the_steps_flow_runs_three_tasks_in_order_with_one_key(fake, monkeypatch: pytest.MonkeyPatch) -> None:
    log = fake("succeeded")
    stages = str(ROOT / "fixtures" / "succeeded_stages_alone.json")
    monkeypatch.setenv("CLYOTE_FIXTURE_TRANSFORM", stages)
    monkeypatch.setenv("CLYOTE_FIXTURE_ENRICH", stages)
    clyote_steps_flow.clyote_steps()
    calls = _calls(log)
    assert [argv[2].rsplit(".", 1)[-1] for argv in calls] == STEPS
    assert len({_option(argv, "--idempotency-key") for argv in calls}) == 1
    assert ["--with-enrich" in argv for argv in calls] == [False, False, True]


def test_a_refused_step_stops_the_steps_flow(fake, monkeypatch: pytest.MonkeyPatch) -> None:
    log = fake("succeeded")
    monkeypatch.setenv("CLYOTE_FIXTURE_TRANSFORM", str(ROOT / "fixtures" / "refused_usage.json"))
    with pytest.raises(clyote_flow.ClyoteRefused):
        clyote_steps_flow.clyote_steps()
    assert [argv[2].rsplit(".", 1)[-1] for argv in _calls(log)] == ["extract", "transform"]
