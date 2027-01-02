"""Replay the recorded fixtures through the classifier. Run with `pytest deploy/orchestrators/tests`."""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "lib"))

import clyote_result  # noqa: E402

FIXTURES = sorted((ROOT / "fixtures").glob("*.json"))
KINDS = {
    "succeeded",
    "idle",
    "reused_success",
    "refused",
    "busy",
    "failed",
    "unknown_outcome",
    "cancelled",
    "panic",
}


def load(path: Path) -> dict:
    return json.loads(path.read_text())


def test_there_are_fixtures() -> None:
    assert FIXTURES, "no fixtures under deploy/orchestrators/fixtures"


@pytest.mark.parametrize("path", FIXTURES, ids=lambda path: path.stem)
def test_a_fixture_is_classified_as_expected(path: Path) -> None:
    fixture = load(path)
    outcome = clyote_result.classify(fixture["exit_code"], fixture["stdout"], fixture["stderr"])
    assert outcome.as_dict() == fixture["expected"]


def test_the_records_of_a_table_destination_come_from_the_list_of_its_type() -> None:
    result = {
        "run_id": "r",
        "status": "succeeded",
        "reused": False,
        "outputs": [],
        "checkpoint_outputs": [{"records": 9}],
        "postgres_outputs": [{"records": 2}, {"records": 3}],
    }
    assert clyote_result.classify(0, json.dumps(result), "").records == 5


def test_every_kind_has_a_fixture() -> None:
    seen = {load(path)["expected"]["kind"] for path in FIXTURES}
    assert seen == KINDS


def test_a_retry_after_a_failure_takes_a_new_key_and_after_busy_keeps_it() -> None:
    by_name = {path.stem: load(path) for path in FIXTURES}
    assert by_name["failed_fresh"]["expected"]["next_key"] == "new"
    assert by_name["failed_reused"]["expected"]["next_key"] == "new"
    assert by_name["busy"]["expected"]["next_key"] == "keep"
    assert by_name["unknown_outcome"]["expected"]["next_key"] == "keep"
    assert by_name["refused_key_invalid"]["expected"]["retryable"] is False


def test_a_failed_run_that_says_it_cannot_succeed_again_is_not_retried() -> None:
    by_name = {path.stem: load(path) for path in FIXTURES}
    for name, retry_class in [
        ("failed_config_error_401", "config"),
        ("failed_input_error_404", "input"),
    ]:
        expected = by_name[name]["expected"]
        assert expected["retry_class"] == retry_class
        assert expected["retryable"] is False
        assert expected["next_key"] == "none"
    for name, retry_class in [("failed_transient_503", "transient"), ("failed_unclassified", "unknown")]:
        expected = by_name[name]["expected"]
        assert expected["retry_class"] == retry_class
        assert expected["retryable"] is True
        assert expected["next_key"] == "new"


def test_next_idempotency_key_numbers_a_retry() -> None:
    assert clyote_result.next_idempotency_key("airflow-demo", 0) == "airflow-demo"
    assert clyote_result.next_idempotency_key("airflow-demo", 2) == "airflow-demo-r2"


def test_next_idempotency_key_refuses_what_clyote_would_refuse() -> None:
    with pytest.raises(ValueError):
        clyote_result.next_idempotency_key("has space", 0)
    with pytest.raises(ValueError):
        clyote_result.next_idempotency_key("a" * 128, 1)
    with pytest.raises(ValueError):
        clyote_result.next_idempotency_key("2026-01-01T00:00:00+00:00", 0)
    assert clyote_result.next_idempotency_key("a" * 128, 0) == "a" * 128


def test_the_run_id_formula_matches_the_vectors_the_orchestrators_page_quotes() -> None:
    assert clyote_result.run_id("example-pipeline", "airflow-demo-1") == "48e89c93-9781-5cf5-bb48-7f88211a5b8e"
    assert clyote_result.run_id("example-pipeline", "airflow-demo-1", 2) == "f5b18211-17b4-5723-9dcf-28cfb9784dee"
    assert clyote_result.run_id("example-pipeline", "airflow-demo-1-r1") == "100085a9-a921-55dd-9cf2-5f3783f69fb1"
    assert clyote_result.run_id("derived-pokemon", "key-1") == "8f9f59d8-0921-58b7-8560-83a9ab8e7ead"


def examples_that_run_a_pipeline() -> list[Path]:
    """The example files that start `clyote run pipeline` or call `POST /run`, without those that share
    the command of another example or repair a range."""
    shared = {"clyote_steps_assets.py", "clyote_steps_flow.py"}
    folders = ["airflow", "argo", "dagster", "github-actions", "google-workflows", "kestra", "prefect"]
    return sorted(
        path
        for folder in folders
        for path in (ROOT / folder).iterdir()
        if path.suffix in (".py", ".yaml", ".yml") and path.name not in shared and "repair" not in path.name
    )


# Where a command that runs a pipeline begins: a list of arguments, a line of a shell, or a call of the
# helper of an example that runs one step. The name of the command in a sentence is none.
COMMAND = re.compile(
    r'"run",?\s+(?:- )?"pipeline"|\brun pipeline(?= ?\\?\n| [\w./]+/)|(?<!def )\bclyote_step\('
)


def without_comments(text: str) -> str:
    return "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))


def wrong_commands(code: str) -> list[str]:
    """The commands of an example that take a part for the whole: they neither run again nor show that
    work is left. An `enrich` step calls a model, so one that runs again is wrong too."""
    starts = [match.start() for match in COMMAND.finditer(code)]
    commands = [code[start:end] for start, end in zip(starts, [*starts[1:], len(code)])]
    # A helper takes its options from the calls, and these are looked at.
    commands = [command for command in commands if "*options" not in command] or commands
    shown = "windows_remaining" in code and len(commands) <= 1
    if not commands:
        return [] if shown else [code]
    return [
        command
        for command in commands
        if (("--max-runs" in command) if "--with-enrich" in command else not ("--max-runs" in command or shown))
    ]


@pytest.mark.parametrize("path", examples_that_run_a_pipeline(), ids=lambda path: path.stem)
def test_no_command_of_an_example_takes_a_part_for_the_whole(path: Path) -> None:
    """A run that read a part and left the rest exits 0. An example runs again or shows it."""
    code = without_comments(path.read_text())
    assert wrong_commands(code) == []
    # Each command is looked at by itself: the option of one does not stand for that of another.
    for match in re.finditer("--max-runs", code):
        assert wrong_commands(code[: match.start()] + code[match.end() :]), "a command without it is not seen"
