# Example Prefect flow: extract, then transform, then enrich, one task each.
# Needs: `clyote` on the PATH, `clyote_flow.py` and `lib/clyote_result.py` beside this file, and a Pipeline
# with a `transform` and an `enrich` stage. If the tasks can run on different machines, every destination of
# the Pipeline must be a store that all of them reach, such as a bucket, never a local folder.
# Status: a hosted job runs this flow against a fake `clyote` with a temporary Prefect server. It has not run
# against a Prefect deployment or a work pool, and not against the real binary.
#
# Keys (docs/operations/orchestrators.md, "One task for each step"): in the first try the three tasks use
# `prefect-<flow run id>`, so extract has the key K and a stage `K:<stage id>`, as in one `clyote run` of the
# whole Pipeline. A task retry takes `-r<n>`. K is at most 47 characters, which leaves room for any stage id.
#
# Run one flow run of this at a time (a concurrency limit of the deployment, not set here).

from __future__ import annotations

from prefect import flow, task

from clyote_flow import retry_only_retryable, run_once

RETRY = {"retries": 2, "retry_delay_seconds": 60, "retry_condition_fn": retry_only_retryable}


@task(**RETRY)
def extract() -> dict:
    return run_once("--step", "extract")


@task(**RETRY)
def transform() -> dict:
    return run_once("--step", "transform")


# `--with-enrich` calls a model, which costs money: no retry.
@task
def enrich() -> dict:
    return run_once("--step", "enrich", "--with-enrich")


@flow
def clyote_steps() -> None:
    # A task that fails raises here, so the ones after it do not start.
    extract()
    transform()
    enrich()
