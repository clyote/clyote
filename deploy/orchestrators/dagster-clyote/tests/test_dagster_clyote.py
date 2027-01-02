"""The example package against a fake `clyote` that replays the fixtures of `deploy/orchestrators/fixtures/`.

Needs Dagster (see `../../requirements-dagster.txt`). Run with `pytest deploy/orchestrators/dagster-clyote/tests`.
A passing test shows that the package agrees with the hand-written fixtures, not with the real binary.
"""

import json
import re
import stat
import sys
from pathlib import Path

import pytest

pytest.importorskip("dagster")

import dagster  # noqa: E402

from dagster_clyote import ClyoteResource, clyote_assets, stream_asset_name  # noqa: E402

ORCHESTRATORS = Path(__file__).resolve().parents[2]
PACKAGE = Path(__file__).resolve().parents[1]


@pytest.fixture()
def fake(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    script = tmp_path / "clyote"
    source = (ORCHESTRATORS / "tests" / "fake_clyote.py").read_text()
    script.write_text(f"#!{sys.executable}\n" + source.split("\n", 1)[1])
    script.chmod(script.stat().st_mode | stat.S_IXUSR)
    log = tmp_path / "argv.log"
    monkeypatch.setenv("CLYOTE_ARGV_LOG", str(log))

    def use(fixture: str) -> tuple[str, Path]:
        monkeypatch.setenv("CLYOTE_FIXTURE", str(ORCHESTRATORS / "fixtures" / f"{fixture}.json"))
        log.write_text("")
        return str(script), log

    return use


def _keys(log: Path) -> list[str]:
    keys = []
    for line in log.read_text().splitlines():
        argv = json.loads(line)
        keys.append(argv[argv.index("--idempotency-key") + 1])
    return keys


def _materialize(binary: str, streams: list[str]):
    assets = clyote_assets(pipeline_path="/etc/clyote/pipelines/example-pipeline/pipeline.yaml", streams=streams)
    return dagster.materialize(
        [assets],
        resources={"clyote": ClyoteResource(clyote_bin=binary, busy_wait_seconds=0)},
        raise_on_error=False,
    )


def test_the_classifier_copy_is_the_one_of_the_lib_folder() -> None:
    copy = (PACKAGE / "src" / "dagster_clyote" / "result.py").read_bytes()
    assert copy == (ORCHESTRATORS / "lib" / "clyote_result.py").read_bytes()


def test_a_success_materializes_one_result_per_stream(fake) -> None:
    binary, log = fake("succeeded")
    result = _materialize(binary, ["items", "orders"])
    assert result.success
    records = {
        event.materialization.asset_key.to_user_string(): event.materialization.metadata["records"].value
        for event in result.get_asset_materialization_events()
    }
    assert records == {"items": 120, "orders": 0}
    (key,) = _keys(log)
    assert re.fullmatch(r"dagster-[0-9a-f-]+", key), key


@pytest.mark.parametrize("fixture, left", [("succeeded", False), ("succeeded_windows_remaining", True)])
def test_an_asset_says_whether_work_is_left(fake, fixture: str, left: bool) -> None:
    binary, _ = fake(fixture)
    (event,) = _materialize(binary, ["items"]).get_asset_materialization_events()
    assert event.materialization.metadata["windows_remaining"].value is left


@pytest.mark.parametrize("fixture", ["refused_key_invalid", "refused_usage", "unknown_outcome", "killed"])
def test_a_refusal_or_unknown_outcome_fails_without_a_retry(fake, fixture: str) -> None:
    binary, _ = fake(fixture)
    result = _materialize(binary, ["items"])
    assert not result.success
    assert not [event for event in result.all_events if event.event_type_value == "STEP_UP_FOR_RETRY"]


def test_a_step_retry_takes_the_next_key_and_keeps_the_dagster_run_id(fake) -> None:
    binary, log = fake("succeeded")
    resource = ClyoteResource(clyote_bin=binary)
    resource.run_pipeline("p.yaml", "abc", 0)
    resource.run_pipeline("p.yaml", "abc", 1)
    assert _keys(log) == ["dagster-abc", "dagster-abc-r1"]


def test_a_busy_pipeline_is_tried_again_with_the_same_key(fake) -> None:
    binary, log = fake("busy")
    resource = ClyoteResource(clyote_bin=binary, busy_wait_seconds=0, busy_attempts=3)
    run = resource.run_pipeline("p.yaml", "abc", 0)
    assert run.outcome.kind == "busy"
    assert _keys(log) == ["dagster-abc"] * 3


def test_a_key_that_is_too_long_fails_without_a_retry(fake) -> None:
    binary, _ = fake("succeeded")
    resource = ClyoteResource(clyote_bin=binary)
    with pytest.raises(dagster.Failure) as raised:
        resource.run_pipeline("p.yaml", "r" * 200, 0)
    assert raised.value.allow_retries is False


def test_stream_names_become_asset_names_and_collisions_are_refused() -> None:
    assert stream_asset_name("items") == "items"
    assert stream_asset_name("shop/order-lines") == "shop_order_lines"
    with pytest.raises(ValueError):
        clyote_assets(pipeline_path="p.yaml", streams=["a-b", "a_b"])
    with pytest.raises(ValueError):
        clyote_assets(pipeline_path="p.yaml", streams=[])
