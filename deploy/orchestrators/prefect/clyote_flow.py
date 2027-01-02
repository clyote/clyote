# Example Prefect flow that runs `clyote run pipeline --json` once per deployment run.
# Status: a hosted job runs this flow against a fake `clyote` with a temporary Prefect server, for a success,
# a refusal and a retried failure. It has not run against a Prefect deployment or a work pool, and not
# against the real binary. `clyote_steps_flow.py` shares `run_once` and `retry_only_retryable`.
#
# Key       : `prefect-<flow run id>` on the first try and `prefect-<flow run id>-r<n>` on a retry
#             of the task (`run_count` is 1 on the first try). A failure is final for its
#             key, so a retry needs a new key; `pipeline_active` waits and keeps the key.
# Retry     : the task retries only a retryable outcome (`failed`, `cancelled`, `panic`). A refusal
#             (`refused`) and an unknown outcome are not retried. A new key is safe for an incremental
#             stream with a cursor and NOT for `full_refresh` with `append`.
# Work left : a run that read a part and left the rest also succeeds. The task logs a warning and returns
#             `windows_remaining: true`; the next flow run goes on from there.
# Cancel    : the flow run is cancelled by Prefect; the subprocess gets SIGTERM and 30 seconds
#             before SIGKILL, so Clyote can record `cancelled`.
# Schedule  : create a deployment with a cron schedule on a Docker, Kubernetes or Cloud Run work
#             pool that holds the Clyote image (unverified: the work pool types).
# Needs     : copy deploy/orchestrators/lib/clyote_result.py beside this file.

from __future__ import annotations

import os
import signal
import subprocess
import time

from prefect import flow, get_run_logger, task
from prefect.runtime import flow_run, task_run
from clyote_result import classify, next_idempotency_key

TERMINATION_GRACE_SECONDS = 30
BUSY_WAIT_SECONDS = 30
BUSY_ATTEMPTS = 5
PIPELINE_PATH = "/etc/clyote/config/pipelines/example-pipeline/pipeline.yaml"


class ClyoteRefused(Exception):
    """The input must change first: do not retry."""


class ClyoteRetryable(Exception):
    """A failed, cancelled or panicked run: a retry with a new key can help."""


def retry_only_retryable(task, task_run, state) -> bool:  # noqa: ARG001
    try:
        state.result()
    except ClyoteRetryable:
        return True
    except BaseException:  # noqa: BLE001
        return False
    return False


def _run(cmd: list[str]) -> tuple[int, str, str]:
    proc = subprocess.Popen(
        cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=os.environ.copy()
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


def run_once(*options: str, step: str = "") -> dict:
    """One try of a task: `clyote run pipeline` of the Pipeline, or of its part `step`, with `options`, under the
    key of this try."""
    logger = get_run_logger()
    key = next_idempotency_key(f"prefect-{flow_run.id}", max(task_run.run_count - 1, 0))
    selected = f"{PIPELINE_PATH}.{step}" if step else PIPELINE_PATH
    cmd = ["clyote", "run", "pipeline", selected, *options, "--idempotency-key", key, "--json"]
    for attempt in range(BUSY_ATTEMPTS):
        code, stdout, stderr = _run(cmd)
        outcome = classify(code, stdout, stderr)
        for line in stderr.splitlines():
            if line.strip():
                logger.info(line.strip())
        if outcome.kind != "busy" or attempt == BUSY_ATTEMPTS - 1:
            break
        time.sleep(BUSY_WAIT_SECONDS)  # nothing started: keep the key
    if outcome.kind in ("succeeded", "idle", "reused_success"):
        if outcome.windows_remaining:
            logger.warning("Work is left (windows_remaining): the next run goes on from there.")
        return outcome.as_dict()
    if outcome.kind == "refused":
        raise ClyoteRefused(f"refused (exit {code}, {outcome.error_code})")
    if outcome.kind == "unknown_outcome":
        raise RuntimeError("unknown outcome: check `clyote show run <run-id>` before retrying")
    raise ClyoteRetryable(f"{outcome.kind} (exit {code}, {outcome.error_code}, run {outcome.run_id})")


@task(retries=2, retry_delay_seconds=60, retry_condition_fn=retry_only_retryable)
def clyote_run() -> dict:
    return run_once()


@flow
def clyote_sync() -> dict:
    return clyote_run()
