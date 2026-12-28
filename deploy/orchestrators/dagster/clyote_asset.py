# Example Dagster asset that runs `clyote run pipeline --json` as a subprocess and reads the JSON result.
# This is an example only. The hosted job `dagster` materializes it against a fake `clyote`, and the job
# `dagster-e2e` against the real binary. It has not run in a Dagster deployment.
# Subprocess `clyote run pipeline` has no HTTP endpoint (so no serve token applies). To call `clyote serve pipeline`
# over HTTP instead, see `clyote_serve_asset.py`.
#
# Contract notes (from `cli/extract/src/commands/run.rs` and `core/runtime/src/result.rs`):
# - Exit `0`: JSON result is on stdout (`run_id`, `status`, `reused`, `run_record`, `outputs`,
#   `error_code`, `<type>_outputs` of a table destination, optional `idle`, `windows_remaining`).
# - Exit `3` or `4` when `reused: true`: the stored outcome JSON is printed on stdout.
# - Exit `2` (refused before start), `3` (fresh run failure), or `4`
#   (cancelled): the JSON error object (`code`, optional `run_id`) is printed on stderr alongside
#   one-line JSON lifecycle events (`clyote_run_lifecycle`, `clyote_run_terminal`, which carry
#   `severity` and `message` rather than `code`).
# - Exit `75`: another run holds the pipeline (`pipeline_active`); nothing started.
# - Exit `101`: uncaught panic on main thread (`clyote_panic` JSON line on stderr).
#
# Key policy (docs/operations/orchestrators.md, "Keys and retries"):
# - The first try uses the stable key `dagster-<run_id>`. A step retry (`context.retry_number` > 0)
#   follows a failure, which is final for its key, so it uses `dagster-<run_id>-r<n>`.
# - `pipeline_active` (exit 75) means nothing started: wait and keep the same key.
# - Exit `2` and `64` mean the input must change first: the step fails without a retry.
#
# The job `dagster` shows that `Failure(allow_retries=False)` skips the step `RetryPolicy` with the
# pinned Dagster version. Other statements about Dagster below are unverified (written from memory):
# that a `RetryPolicy` reuses the run id and increments `context.retry_number`, and that an
# interrupted step raises an exception inside the step function. Check each against your version.
#
# Termination: `subprocess.run` ends a child with SIGKILL when the step is interrupted (unverified,
# from memory of the CPython source), which would skip Clyote's cooperative `cancelled` path.
# This example uses `Popen`, forwards SIGTERM, waits for the grace period, and only then kills.

# No `from __future__ import annotations` here on purpose: Dagster reads the `config` or resource
# annotation of the step function when it decorates it, and a postponed annotation is a string that
# Dagster cannot resolve (checked with 1.9 and 1.13).

import os
import signal
import subprocess
import time
from typing import Callable, Sequence

from dagster import (
    AssetExecutionContext,
    Config,
    Failure,
    MaterializeResult,
    MetadataValue,
    RetryPolicy,
    asset,
)

# Copy deploy/orchestrators/lib/clyote_result.py beside this file (the tested classifier).
from clyote_result import classify, next_idempotency_key, result_object, table_outputs

# Clyote stops at the next checkpoint after SIGTERM; give it time to record `cancelled`.
TERMINATION_GRACE_SECONDS = 30
# `pipeline_active`: wait this long between tries, at most this many times, keeping the key.
BUSY_WAIT_SECONDS = 30
BUSY_ATTEMPTS = 5


class ClyotePipelineConfig(Config):
    pipeline_path: str = "/etc/clyote/config/pipelines/example-pipeline/pipeline.yaml"
    clyote_bin: str = "clyote"


def _run_clyote(cmd: list[str]) -> tuple[int, str, str]:
    """Run the command; on an interrupt, send SIGTERM first and kill only after the grace period."""
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=os.environ.copy(),
    )
    try:
        stdout, stderr = proc.communicate()
    except BaseException:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=TERMINATION_GRACE_SECONDS)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        raise
    return proc.returncode, stdout, stderr


def _idempotency_key(context: AssetExecutionContext) -> str:
    try:
        return next_idempotency_key(f"dagster-{context.run.run_id}", context.retry_number)
    except ValueError as error:
        raise Failure(description=str(error), allow_retries=False) from error


@asset(
    description="Example Dagster asset executing `clyote run pipeline --json`.",
    retry_policy=RetryPolicy(max_retries=2, delay=60),
)
def clyote_pipeline_extract(
    context: AssetExecutionContext,
    config: ClyotePipelineConfig,
) -> MaterializeResult:
    return run_step(context.log.info, config, _idempotency_key(context))


def run_step(
    log: Callable[[str], None],
    config: ClyotePipelineConfig,
    idempotency_key: str,
    options: Sequence[str] = (),
    step: str = "",
) -> MaterializeResult:
    """One try of the step: run `clyote run pipeline` of the Pipeline, or of its part `step`, with `options` under
    `idempotency_key`, wait and keep the key
    while the pipeline is busy, and turn the outcome into a `MaterializeResult` or a `Failure`.
    `clyote_steps_assets.py` passes `step`.

    Apart from the key, the step reads nothing from the Dagster context (only `log`), so a test can
    call it with a plain function: a direct-invocation context has no `retry_number` (checked with Dagster 1.13).
    """
    cmd = [
        config.clyote_bin,
        "run",
        "pipeline",
        f"{config.pipeline_path}.{step}" if step else config.pipeline_path,
        *options,
        "--idempotency-key",
        idempotency_key,
        "--json",
    ]

    returncode, stdout, stderr = _run_clyote(cmd)
    outcome = classify(returncode, stdout, stderr)
    for attempt in range(BUSY_ATTEMPTS):
        for line in stderr.splitlines():
            if line.strip():
                log(line.strip())
        if outcome.kind != "busy" or attempt == BUSY_ATTEMPTS - 1:
            break
        # Nothing started: wait and keep the same key.
        time.sleep(BUSY_WAIT_SECONDS)
        returncode, stdout, stderr = _run_clyote(cmd)
        outcome = classify(returncode, stdout, stderr)

    metadata = {
        "exit_code": returncode,
        "kind": MetadataValue.text(outcome.kind),
        "code": MetadataValue.text(str(outcome.error_code or "")),
        "run_id": MetadataValue.text(str(outcome.run_id or "")),
        "idempotency_key": MetadataValue.text(idempotency_key),
    }
    if outcome.kind == "refused":
        raise Failure(
            description=(
                f"Clyote refused the input before starting (exit {returncode}, "
                f"code={outcome.error_code}). Fix the pipeline, the key or the environment; "
                "a retry would fail the same way."
            ),
            metadata=metadata,
            allow_retries=False,
        )
    if outcome.kind == "busy":
        raise Failure(
            description=(
                "Another run still holds the pipeline (`pipeline_active`) after "
                f"{BUSY_ATTEMPTS} tries. Nothing ran under this key. A step retry numbers the "
                "key anew, which is safe for an incremental stream with a cursor."
            ),
            metadata=metadata,
        )
    if outcome.kind == "unknown_outcome":
        raise Failure(
            description=(
                "The outcome is unknown (no result, a killed process, or `commit_outcome_unknown`). "
                "Check `clyote show run <run-id>` before retrying."
            ),
            metadata=metadata,
            allow_retries=False,
        )
    if outcome.kind != "succeeded" and outcome.kind != "idle" and outcome.kind != "reused_success":
        raise Failure(
            description=(
                f"Clyote ended as {outcome.kind} (exit {returncode}, code={outcome.error_code}, "
                f"run_id={outcome.run_id})."
            ),
            metadata={**metadata, "reused": outcome.reused},
        )

    result = result_object(stdout) or {}
    outputs = (
        result.get("outputs")
        or table_outputs(result)
        # A step that runs stages alone lists the tables under each stage.
        or [item for stage in result.get("stages", []) for item in stage.get("outputs", [])]
    )

    return MaterializeResult(
        metadata={
            "run_id": MetadataValue.text(str(result.get("run_id", ""))),
            "status": MetadataValue.text(str(result.get("status", ""))),
            "reused": bool(result.get("reused", False)),
            "idle": bool(result.get("idle", False)),
            "windows_remaining": bool(result.get("windows_remaining", False)),
            "run_record": MetadataValue.text(str(result.get("run_record") or "")),
            "idempotency_key": MetadataValue.text(idempotency_key),
            "output_count": len(outputs),
            "records": outcome.records,
        }
    )
