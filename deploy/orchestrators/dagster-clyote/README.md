# dagster-clyote

**An example, not a product.** The hosted job `dagster` runs its tests with the pinned Dagster version against a fake `clyote`. Nothing in it has run against the real `clyote` binary or in a Dagster deployment, and what its files say about Dagster beyond those tests comes from memory. It is not published to any package index (its metadata carries the trove classifier `Private :: Do Not Upload`, which makes PyPI refuse an upload; unverified), has no release, and no version number beyond `0.0.0`. Use it as a starting point and read each file before you rely on it.

It wraps two things of this folder as Dagster objects, with nothing else added:

| Object | What it is | Source of the rule |
|---|---|---|
| `ClyoteResource` | Runs `clyote run pipeline <file> --idempotency-key <key> --json` with `Popen`, forwards SIGTERM and waits before it kills, waits and keeps the key on `pipeline_active` | the key and retry rules of [Orchestrators](../../../docs/operations/orchestrators.md) |
| `raise_unless_succeeded` | Turns an outcome that is not a success into a `Failure`: no retry for a refused input or an unknown outcome, a retry (with the next key) for a failed, cancelled or panicked run | the same page |
| `clyote_assets(pipeline_path=..., streams=[...])` | One multi-asset: one `clyote run pipeline` is one step, each selected stream is one asset, with the records and bytes of its `outputs[]` as metadata. Not partitioned: a run reads from the committed cursor to now | the same page |
| `dagster_clyote.result` | A copy of [`lib/clyote_result.py`](../lib/clyote_result.py) (`classify`, `next_idempotency_key`, `run_id`); a test fails when the two differ | [`lib/`](../lib/) |

```python
from dagster import Definitions
from dagster_clyote import ClyoteResource, clyote_assets

defs = Definitions(
    assets=[clyote_assets(pipeline_path="/etc/clyote/config/pipelines/example-pipeline/pipeline.yaml", streams=["items", "orders"])],
    resources={"clyote": ClyoteResource(clyote_bin="clyote")},
)
```

## What it does not do

- It does not read `clyote status pipeline`, start a sensor, or generate assets from the pipeline files: the stream names are listed by hand.
- It starts `clyote` as a subprocess. It has no `clyote serve pipeline` path (see `dagster/clyote_serve_asset.py` for that shape) and no repair job (see `dagster/clyote_repair_job.py`).
- It maps a stream whose name is not a valid asset name by replacing every other character with `_`, and refuses two streams that map to the same name. How a real result spells a stream name in `outputs[]` was not checked.
- A key policy beyond the page above, such as keeping the key after a lost acknowledgement, needs a caller that can read the result: the resource returns the classified outcome, and a step retry always takes the next key.

## Tests

`tests/test_dagster_clyote.py` replays the recorded fixtures of [`../fixtures/`](../fixtures/) through a fake `clyote` ([`../tests/fake_clyote.py`](../tests/fake_clyote.py)). It runs in the job `dagster` of [`.github/workflows/orchestrators.yml`](../../../.github/workflows/orchestrators.yml). Those fixtures are hand-written, not recorded from the binary (see their README), so a passing test shows that the package agrees with them and nothing more.

```sh
pip install -r deploy/orchestrators/requirements-test.txt -r deploy/orchestrators/requirements-dagster.txt
python -m pytest deploy/orchestrators/dagster-clyote/tests
```

## Airflow

There is no `airflow-clyote` module, on purpose: see [Orchestrators](../../../docs/operations/orchestrators.md#a-package-for-each-orchestrator).
