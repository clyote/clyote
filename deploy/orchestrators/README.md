# Orchestrator examples

Examples that start `clyote run pipeline` from an orchestrator, a classifier for what it returns, and the tests that replay recorded cases. The rules they follow (exit codes, keys, retries) are in [Orchestrators](../../docs/operations/orchestrators.md). Every file is an example, and none ran in a deployment of the orchestrator it names. Each file says what a hosted job does with it, and the status of each shape is in [Orchestrators](../../docs/operations/orchestrators.md#what-the-hosted-job-checks). A pipeline that has `transform:` or `enrich:` can run as [one task for each step](../../docs/operations/orchestrators.md#one-task-for-each-step) (the `*_steps_*` and `*-steps.yaml` files).

| Folder | What it holds |
|---|---|
| `airflow/`, `dagster/`, `prefect/`, `kestra/`, `argo/`, `github-actions/`, `google-workflows/`, `cloud-scheduler/` | One example per orchestrator and shape |
| `dagster-clyote/` | An example Dagster package (resource and asset factory) around the classifier; unpublished, tested against a fake `clyote` only |
| `dbt/` | A small dbt project that reads what Clyote wrote, with its own [README](dbt/README.md); the page is [dbt after Clyote](../../docs/operations/dbt.md) |
| `e2e/` | End-to-end checks that run the real binary from Airflow, from the Dagster example asset, on a kind cluster and before `dbt build` |
| `lib/` | `clyote_result.py`: the result classifier and the run id function (standard library only; copy it beside the example that uses it) |
| `fixtures/` | One case per outcome kind, written by hand from the source and marked `"recorded": false` |
| `tests/` | `pytest` files and `fake_clyote.py`, a stand-in binary that replays a fixture |
| `requirements-*.txt` | Pinned versions for the hosted jobs of `.github/workflows/orchestrators.yml` |
