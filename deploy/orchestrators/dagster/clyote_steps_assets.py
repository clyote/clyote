# Example Dagster assets: extract, then transform, then enrich, one asset each.
# Needs: `clyote` on the PATH, `clyote_asset.py` and `lib/clyote_result.py` beside this file, and a Pipeline
# with a `transform` and an `enrich` stage. If the steps can run on different machines, every destination of
# the Pipeline must be a store that all of them reach, such as a bucket, never a local folder.
# Status: a hosted job materializes the three in order against a fake `clyote`. They have not run against a
# Dagster deployment, and not against the real binary.
#
# Keys (docs/operations/orchestrators.md, "One task for each step"): in the first try the three assets use
# `dagster-<run id>`, so extract has the key K and a stage `K:<stage id>`, as in one `clyote run pipeline` of the
# whole Pipeline. A step retry takes `-r<n>`. K is at most 47 characters, which leaves room for any stage id.
#
# Run one materialization of these at a time (a run queue limit of your instance, not set here).

# No `from __future__ import annotations`: see clyote_asset.py.

from dagster import AssetExecutionContext, Definitions, MaterializeResult, RetryPolicy, asset

from clyote_asset import ClyotePipelineConfig, _idempotency_key, run_step

RETRY = RetryPolicy(max_retries=2, delay=60)


def _clyote_step(
    context: AssetExecutionContext, config: ClyotePipelineConfig, step: str, *options: str
) -> MaterializeResult:
    return run_step(context.log.info, config, _idempotency_key(context), options, step=step)


@asset(retry_policy=RETRY)
def clyote_extract(context: AssetExecutionContext, config: ClyotePipelineConfig) -> MaterializeResult:
    return _clyote_step(context, config, "extract")


@asset(deps=[clyote_extract], retry_policy=RETRY)
def clyote_transform(context: AssetExecutionContext, config: ClyotePipelineConfig) -> MaterializeResult:
    return _clyote_step(context, config, "transform")


# `--with-enrich` calls a model, which costs money: no retry policy.
@asset(deps=[clyote_transform])
def clyote_enrich(context: AssetExecutionContext, config: ClyotePipelineConfig) -> MaterializeResult:
    return _clyote_step(context, config, "enrich", "--with-enrich")


defs = Definitions(assets=[clyote_extract, clyote_transform, clyote_enrich])
