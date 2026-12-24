# Shared request budgets (`budget_group`)

Some providers give one allowance to a credential, not to a pipeline. Orbital Herbarium, for
example, allows an OAuth client 300 requests a minute across all of its tokens. A source's
`api_budget` in the manifest (`max_requests` with `window_seconds`, or `policies` such as
`type: moving_window`) caps one run. Two pipelines that use the same credential each assume the
whole limit unless they share it.

The `source` block of a Pipeline can name a request budget group:

```yaml
api_version: clyote/v1
kind: pipeline
id: example-api-orders

extract:
  source:
    manifest: example-api
    budget_group: example-api-main
  destination:
    manifest: local
    config:
      path: data
      format: parquet
  streams:
    - name: orders
      sync_mode: full_refresh
  output:
    write_mode: append
```

`budget_group` is a name the operator chooses: a lowercase letter, then lowercase letters, digits,
hyphens or underscores, at most 64 bytes. It sits in the `source` block, next to `config`. Without it a run keeps its own windows, as before.

## What a group does

Every run of one process whose source names the same group:

- **Shares one window.** The runs draw from the group's `api_budget` windows instead of their own,
  so together they never pass the limit. Each run's own matchers still decide which policy governs
  a request.
- **Shares one pause.** A `429` that carries `Retry-After` (seconds or an HTTP date) on any member
  pauses every member until that time, at most an hour. The run that received it also retries
  after the same wait, as its error handler says.
- **Waits instead of failing, within bounds.** A request waits for the group's window or pause.
  When the wait would pass 300 seconds for one request, or the time left before the run deadline,
  the run fails before waiting with `CLY-EXECUTION-BUDGET-GROUP-WAIT-EXCEEDED`, and the next attempt
  may continue its saved pages as after any rate-limit stop.

Every member must declare the same limits: the same policies, in the same order, with the same
periods, intervals and call limits. The first run of a group in a process fixes them. A later run
with other limits stops before its first request with `CLY-EXECUTION-BUDGET-GROUP-MISMATCH`.

`clyote validate` refuses a name outside the pattern (`CLY-SOURCE-BUDGET-GROUP-INVALID`) and a group
on a source whose manifest declares no `api_budget` (`CLY-SOURCE-BUDGET-GROUP-WITHOUT-BUDGET`). A
`budget_group` beside `source`, under `extract` or at the top of the Pipeline, is not a field and is refused.

## One process only

A group is shared within one process. It does not reach:

- another `clyote serve` service, or another Cloud Run instance of the same service;
- the run children of a single-pipeline `clyote serve`: each run is its own `clyote run` process;
- any other client of the same credential, such as an older extractor.

A serve project (`clyote serve --serve-project`, see [Cloud Run
scheduling](cloud-run-scheduling.md#several-pipelines-in-one-service)) runs the runs of all its
pipelines inside the serve process, so pipelines whose sources name one group share it there.

For those, set each process's limit by hand, in the `api_budget` of its manifest, so that the shares
add up to less than the provider's allowance. The limit is a number: it cannot read a value of the
Pipeline. For example, two Herbarium services on one client that another extractor also uses at up to
120 requests a minute can take 80 each, 280 a minute in all.

## Metrics

With OpenTelemetry enabled (see [observability](observability.md)), each member reports:

| Name | Type | Unit | Attributes |
| --- | --- | --- | --- |
| `clyote.budget_group.requests` | counter | `{request}` | `budget_group` |
| `clyote.budget_group.waits` | counter | `{wait}` | `budget_group` |
| `clyote.budget_group.wait.duration` | counter | `s` | `budget_group` |

Only the group name crosses the metrics port, never a URL, header or stream. A process reports at
most 32 group names; later ones report as `other`.

## Example

Two Orbital Herbarium Pipelines, one for the dimension lists and one for the short-interval
surveys, both name `budget_group: herbarium-main`, and their manifests allow 30 requests a minute.
In one process their runs draw from one 30-a-minute window. Deployed as two Cloud Run services they hold 30 each, 60 a minute together.
