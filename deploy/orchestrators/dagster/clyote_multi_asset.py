# Example Dagster multi-asset: one `clyote run pipeline` commits every selected stream of a pipeline, so one
# asset per stream is materialized from the `outputs` of its JSON result.
# This is an example only. The hosted job `dagster` materializes it against a fake `clyote`. It has not
# run against the real binary or in a Dagster deployment.
#
# Model: the asset is NOT partitioned. `clyote run pipeline` reads from the committed cursor to now, so a
# Dagster partition would not select data (see "Keys and retries" in
# docs/operations/orchestrators.md). The unit is the pipeline; the streams are its assets.
#
# Per-stream records come from `outputs[]` (`stream`, `records`, `bytes`, `uri`). A stream that
# produced nothing is absent from `outputs`, and an idle run has none: those assets are reported
# with zero records. Replace STREAMS with the streams the pipeline selects.
#
# The `stream` field of an output is matched to the asset names as written; check its exact
# spelling against a real result (not verified here).
#
# The job shows that `multi_asset`, `AssetSpec` and `MaterializeResult(asset_key=...)` work as used
# here with the pinned Dagster version.
#
# Needs: copy deploy/orchestrators/lib/clyote_result.py beside this file. It uses the same key
# policy and subprocess handling as clyote_asset.py.

# No `from __future__ import annotations` here on purpose: Dagster reads the `config` or resource
# annotation of the step function when it decorates it, and a postponed annotation is a string that
# Dagster cannot resolve (checked with 1.9 and 1.13).

import os
import signal
import subprocess

from dagster import (
    AssetExecutionContext,
    AssetSpec,
    Config,
    Failure,
    MaterializeResult,
    MetadataValue,
    RetryPolicy,
    multi_asset,
)

from clyote_result import classify, next_idempotency_key, result_object

STREAMS = ["items", "orders"]
TERMINATION_GRACE_SECONDS = 30


class ClyotePipelineConfig(Config):
    pipeline_path: str = "/etc/clyote/config/pipelines/example-pipeline/pipeline.yaml"
    clyote_bin: str = "clyote"


@multi_asset(
    specs=[AssetSpec(stream) for stream in STREAMS],
    retry_policy=RetryPolicy(max_retries=2, delay=60),
)
def clyote_streams(context: AssetExecutionContext, config: ClyotePipelineConfig):
    key = next_idempotency_key(f"dagster-{context.run.run_id}", context.retry_number)
    cmd = [config.clyote_bin, "run", "pipeline", config.pipeline_path, "--idempotency-key", key, "--json"]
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
    outcome = classify(proc.returncode, stdout, stderr)
    if outcome.kind not in ("succeeded", "idle", "reused_success"):
        raise Failure(
            description=f"Clyote ended as {outcome.kind} (exit {proc.returncode}, {outcome.error_code}).",
            allow_retries=outcome.retryable and outcome.kind != "unknown_outcome",
        )
    result = result_object(stdout) or {}
    records = {stream: 0 for stream in STREAMS}
    sizes = {stream: 0 for stream in STREAMS}
    for output in result.get("outputs") or []:
        stream = output.get("stream")
        if stream in records:
            records[stream] += int(output.get("records", 0))
            sizes[stream] += int(output.get("bytes", 0))
    for stream in STREAMS:
        yield MaterializeResult(
            asset_key=stream,
            metadata={
                "run_id": MetadataValue.text(str(outcome.run_id or "")),
                "records": records[stream],
                "bytes": sizes[stream],
                "idle": outcome.idle,
                "reused": outcome.reused,
                # True: the run read a part and left the rest, and the next one goes on from there.
                "windows_remaining": outcome.windows_remaining,
                "idempotency_key": MetadataValue.text(key),
            },
        )
