# Tell someone when a run fails

`notify` posts a short message when a run fails, when it works again, or when a schema changed. Any address that takes a JSON POST over HTTPS can receive it, and the incoming webhook of a chat tool that shows a `text` field prints it as it is.

## Set it up

```yaml
api_version: clyote/v1
kind: pipeline
id: orders

notify:
  - url: env:ALERT_WEBHOOK_URL
    on:
      - failure
      - recovery
      - schema_change

extract:
  source:
    manifest: orders
  destination:
    manifest: local
    config:
      format: parquet
  streams:
    - name: orders
      sync_mode: full_refresh
  output:
    write_mode: overwrite
```

- **`url` is a secret**, such as `env:NAME`, never the address itself: whoever has the address of a webhook can post to it. `clyote validate` refuses an address written in the file.
- **`on`** lists the events. Without it, only `failure` is sent.
- A Pipeline has 1 to 8 targets, each with its own events.

Send a test before you rely on it:

```sh
clyote check pipeline orders --notify
```

It sends one notice marked as a test to each target and says whether it was accepted; if not, it exits 2. `clyote check pipeline` without the option sends nothing.

## The events

| Event | Sent when |
|---|---|
| `failure` | A run failed, or a valid Pipeline could not start: a missing secret, a destination that does not answer. |
| `recovery` | The first run that succeeds after a failure. |
| `schema_change` | The run accepted, reported or refused a [schema change](../reference/schema-drift.md). |

One command sends at most one notice for each event to each target. When the extraction and its stages run together, a failure of any of them is one `failure`. When they run as separate jobs, one part each, each job sends its own.

`recovery` is read from the run history. A destination that keeps none cannot send it for the extraction, and `clyote validate` says so. A failure that left no record, such as a secret that was missing, is not followed by a `recovery`.

## What it does not send

- A run that finds nothing new in the source, unless the run before it had failed: then it is the `recovery`.
- A run you stop, a run that waits because another holds the Pipeline, and a result that is returned again for the same key.
- A Pipeline file that is not valid, or a wrong option. The command says it where you run it.
- A process that is killed. Watch the schedule itself for a run that never reports: [observability](observability.md) and [orchestrators](orchestrators.md).
- `repair`, `serve pipeline --rules` and a stage started by its own tool.

## What the message holds

One JSON document with these keys:

| Key | Value |
|---|---|
| `version` | `1` |
| `event` | `failure`, `recovery`, `schema_change` or `test` |
| `test` | `true` only for `clyote check pipeline --notify` |
| `text` | One sentence for a person, with the run, the diagnostic code and what to do |
| `pipeline`, `run_id` | The Pipeline and the run |
| `step`, `stage` | `extract`, `transform` or `enrich`, and the stage |
| `outcome` | `failed` or `succeeded` |
| `code`, `action` | The [diagnostic code](../reference/diagnostics.md) and what to do about it |
| `counts` | `rows`, `stages_failed` and `schema_changes` |
| `started_at`, `finished_at` | UTC times |

It holds no row, value, field name, address, secret or error text. It does hold the names you gave the Pipeline and its stages.

## Delivery

The notice leaves after the run has ended and printed its result, so it never changes the outcome, the exit code or the data. Clyote makes up to two attempts of 5 seconds each, over HTTPS only, and does not follow a redirect. The network rules of the source apply: a private host needs `network.allow_hosts`, and a private certificate authority `network.extra_ca_file`. A receiver that answers slowly can get a notice twice.

A notice that is not delivered is one log line, `clyote_notify_not_delivered`, with the code `CLY-NOTIFY-NOT-DELIVERED` and a reason, never the address.

Over MCP, `check` takes `notify: true`. It sends something outside the machine, so it needs `--allow-effects`.
