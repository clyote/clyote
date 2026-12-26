# Pulling every 20 seconds

Examples for a Pipeline that pulls a source every 20 seconds, using the [gtfs-realtime source](../../docs/reference/sources/gtfs-realtime.md). A GTFS Realtime feed is a snapshot the publisher replaces every few seconds, so Clyote pulls it at short intervals. They are examples. A hosted job runs `kubernetes-deployment.yaml` with `serve.yaml` on a kind cluster, with a test image and a test Pipeline. No job runs the other files.

The cadence is `interval_seconds: 20` next to `schedule: "* * * * *"` in the Pipeline document ([`pipelines/transit-feeds/pipeline.yaml`](pipelines/transit-feeds/pipeline.yaml)). The value must divide the period of the schedule (20 divides 60) and starts at most 60 runs per period. See [cadences under one minute](../../docs/operations/cloud-run-scheduling.md#cadences-under-one-minute-with-interval_seconds).

## Which form

| Form | Files | Process | Use when |
|---|---|---|---|
| One serve process, its own timer | `serve.yaml`, `clyote-serve.service` or `kubernetes-deployment.yaml` | One long-lived `clyote serve --serve-project`; the runs happen inside it | The default. A machine of any size: nothing starts or stops between two pulls, and no external timer is involved. |
| systemd timer, one `clyote run` per pull | `clyote-pull.service`, `clyote-pull.timer` | A new `clyote run` process every 20 seconds | The host already runs systemd and a serve process is not wanted. Each pull pays a process start, the source's TLS handshake and the control-store reads of a run. |
| Loop container, one `clyote run` per pull | `pull-loop.sh` | A shell loop that starts `clyote run` every 20 seconds, in an [image with a shell](../../docs/operations/release-image.md#a-shell-on-top-of-the-image) | A Deployment is wanted and the serve project is not. A Kubernetes CronJob cannot fire more than once a minute. |

A local timer that triggers a long-lived serve process covers nothing the serve project does not already do. With `clyote serve NAME` (one Pipeline) each `POST /run` starts a `clyote run` child process, so a timer plus `curl` costs the same as the one-shot form, and the in-process interval loop of that mode answers only a Cloud Scheduler request. With `--serve-project` the process holds a timer for each listed Pipeline, so the timer is the serve process itself.

## Layout

The files assume the bundle layout `pipelines/` beside `manifests/`:

```text
/etc/clyote/
  serve.yaml
  clyote.env
  pipelines/transit-feeds/pipeline.yaml
  manifests/gtfs-realtime/manifest.yaml
  manifests/gtfs-realtime/gtfs-realtime.pb
```

The manifest and its descriptor are published in [clyote-sources](https://github.com/clyote/clyote-sources/tree/main/gtfs-realtime), and `create pipeline` brings them, each checked against the index:

```sh
clyote create pipeline transit-feeds --source gtfs-realtime --dir /etc/clyote --yes \
  --source-value vehicle_positions_url=https://feeds.example.com/vehicle-positions \
  --source-value trip_updates_url=https://feeds.example.com/trip-updates \
  --source-value alerts_url=https://feeds.example.com/alerts
```

Then copy this folder's `pipelines/transit-feeds/pipeline.yaml` over the one the command wrote. The `clyote` binary needs the `protobuf` Cargo feature to read the feeds (`cargo build -p clyote --features protobuf`); a build without it loads the Pipeline and fails the read with `CLY-EXECUTION-UNSUPPORTED`.

`clyote validate project serve.yaml` checks the serve project offline; `clyote validate pipeline pipelines/transit-feeds/pipeline.yaml` checks the Pipeline.

## What a pull that finds nothing new costs

On an object-store destination, a run that finds nothing new is idle: it claims the lease and releases it, and writes no commit record, run record or history entry ([the idle run](../../docs/architecture/idle-run-note.md)). Every claim still advances the fencing epoch in the commit pointer, so a run that writes nothing cannot be written as no change at all: the lease is what keeps two runs of one Pipeline apart. `clyote run --json` reports `idle: true`.

What an idle pull still pays is the request, the download and the decoding of the snapshot, then the lease's control-store reads and two pointer writes. The gtfs-realtime manifest sets `conditional_get`, so the first request of a pull sends the validators of the last committed response and a publisher that answers `304 Not Modified` spares the download; one that does not costs the download, and the record filter of the manifest is what keeps the unchanged snapshot from writing records. The run reports `not_modified` for such a stream in `clyote run --json`. Whether a given publisher answers `304` is unverified. See [conditional requests](../../docs/architecture/conditional-get-note.md).

At 20 seconds a Pipeline starts 4,320 runs a day. Runs that commit data add history; see the [run index note](../../docs/architecture/run-index-note.md) before running a busy feed at this cadence. For a destination that is not an object store, the idle path described above is not the one that runs; read its page under `docs/reference/destinations/` first.
