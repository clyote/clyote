# Kubernetes deployment

Clyote ships example Kubernetes manifests under [`deploy/gcp/`](../../deploy/gcp) for batch extraction and HTTP serving.

> [!WARNING]
> **Not run on GKE.** A hosted job applies `gke-cronjob.yaml` to a throwaway kind cluster, with a test image, a test Pipeline and one host-path volume added, and checks one successful run and one concurrent run refused with exit `75` ([Orchestrators](orchestrators.md#what-the-hosted-job-checks)). Workload Identity, NetworkPolicy enforcement, a real bucket, `gke-deployment.yaml` and `gke-cronjob-stages.yaml` have not been run in a cluster.

## What the templates provide

| Manifest | Kind | What it configures |
|---|---|---|
| [`deploy/gcp/gke-cronjob.yaml`](../../deploy/gcp/gke-cronjob.yaml) | `CronJob`, `ServiceAccount` | Runs `clyote run pipeline /etc/clyote/config/pipelines/example-pipeline/pipeline.yaml --idempotency-key $(CLYOTE_JOB_NAME) --json` every 15 minutes (`concurrencyPolicy: Forbid`, `backoffLimit: 0`, `activeDeadlineSeconds: 840`, `startingDeadlineSeconds: 60`, `terminationGracePeriodSeconds: 30`; no HTTP endpoint, so no serve token applies). |
| [`deploy/gcp/gke-cronjob-stages.yaml`](../../deploy/gcp/gke-cronjob-stages.yaml) | two `CronJob`s | Runs `clyote run pipeline` and `clyote run pipeline --with-enrich` from the same image, with the entrypoint replaced (`/usr/bin/tini -- /usr/local/bin/clyote`), the same hardening and idempotency key as `gke-cronjob.yaml`, and its own ConfigMap `clyote-stage-config` (keys `transform-pipeline.yaml` and `enrich-pipeline.yaml`). Example only, not run; see [scheduled transform and enrich jobs](deployment-contract.md#scheduled-transform-and-enrich-jobs). Its pods carry other `app` labels than `clyote-sync`, so the NetworkPolicy below does not select them. |
| [`deploy/gcp/gke-deployment.yaml`](../../deploy/gcp/gke-deployment.yaml) | `Deployment`, `ServiceAccount` | Runs `clyote serve pipeline /etc/clyote/config/pipelines/example-pipeline/pipeline.yaml --bind 0.0.0.0 --port 8080` with `replicas: 1`, `CLYOTE_SERVE_AUTH_TOKEN` from Secret `clyote-serve-auth` (key `token`), unauthenticated `/healthz` and `/readyz` probes, `terminationGracePeriodSeconds: 15`, and a GKE Workload Identity `ServiceAccount`. |
| [`deploy/gcp/gke-networkpolicy.yaml`](../../deploy/gcp/gke-networkpolicy.yaml) | `NetworkPolicy` | Restricts egress to DNS (UDP/TCP `53`), HTTPS (TCP `443`), and GKE Workload Identity metadata endpoints (`169.254.169.252/32` TCP `988`/`987` and Dataplane V2 `169.254.169.254/32` TCP `80`/`8080`); restricts `clyote-serve` ingress to TCP `8080`; denies all ingress to `clyote-sync`. Verify the metadata endpoints against the current GKE documentation for your dataplane. |

Shared hardening and volume layout across the pod specs (the pinned image reference comes from [`deploy/resolve-image.sh`](deployment-contract.md#resolve-a-release-image)):

- **Image reference**: In `ghcr.io/clyote/clyote:<version>@sha256:<image-digest>`, replace `<version>` and `<image-digest>` with the exact version tag and digest from the release asset `image-digest.txt`. The release workflow never pushes `:latest`.
- **Unprivileged UID/GID `65532`**: Matches `useradd --uid 65532 --gid 65532 clyote` in [`deploy/Dockerfile`](../../deploy/Dockerfile), with `runAsNonRoot: true`, `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`, and `seccompProfile.type: RuntimeDefault`.
- **Writable `/tmp` (`emptyDir`)**: Even with a read-only root filesystem, `clyote` uses `std::env::temp_dir()` (`/tmp`) in three places:
  1. Deduplication merge spill (`append_deduped`, `overwrite_deduped`) and the spool files of transform and enrich stages (`core/runtime/src/resources.rs`).
  2. Bounded private configuration snapshots when loading pipeline bundles from a bucket (`cli/extract/src/commands/config_snapshot.rs`).
  3. Binary stream spools (`providers/gcp/gcs/src/binary_transfer.rs`).
  Both templates mount an `emptyDir` at `/tmp`. Set `emptyDir.sizeLimit` to at least the deduplication spill cap for your container memory limit: by default that cap is a quarter of `limits.memory` up to 1 GiB (`core/runtime/src/resources.rs`), and `CLYOTE_DEDUP_SPILL_MAX_BYTES` bounds it explicitly (while `CLYOTE_DEDUP_SPILL_DIR` overrides the directory). With `limits.memory: 512Mi` (128 MiB default spill cap), `sizeLimit: 256Mi` leaves headroom for snapshots and binary spools.
- **Pipeline bundle layout and ConfigMap**: the templates mount `pipelines/<pipeline>/pipeline.yaml` and `manifests/<source>/manifest.yaml`, and the Pipeline's `source.manifest` names `<source>`. (`clyote create pipeline` writes one `pipeline.yaml` with a source block and a destination block, and finds the manifest in the `manifests/` folder beside `pipelines/`; it needs the same tree.) A flat mount fails to resolve the manifest and exits `2`, so both templates use ConfigMap `items` to project those two keys under `/etc/clyote/config` in the exact bundle tree (`example-pipeline` / `example-source` in the examples). A [published source](../reference/cli.md#published-manifests), `official:<id>@<version>`, needs every file of `manifests/official/<id>/<version>/` instead, one key each: `manifest.yaml`, `registry.json`, and any other file the folder holds (such as a `.pb`).
- **Serve token, probes, and memory awareness**: Non-loopback binds (`0.0.0.0`) require `CLYOTE_SERVE_AUTH_TOKEN` (at least 32 bytes; shorter values fail startup with `CLY-SERVE-AUTH-TOKEN-TOO-SHORT` and exit code `2`), read from Secret `clyote-serve-auth` key `token` (`CLYOTE_SERVE_AUTH_PREVIOUS_TOKEN` supports rotation). The token is printable ASCII with no space or newline, so store it without a trailing newline (`CLY-SERVE-AUTH-TOKEN-MALFORMED` otherwise). Callers send the token in `X-Clyote-Token` (overridable via `CLYOTE_SERVE_AUTH_HEADER`, never `Authorization`; `clyote serve pipeline --rules` uses `X-Clyote-Transform-Token` from `CLYOTE_TRANSFORM_SERVE_TOKEN`) or in `Authorization: Bearer` when no IAM proxy consumes `Authorization`. `GET /healthz` and `GET /readyz` are routed to the dedicated probe pool before the token check (`cli/extract/src/commands/serve/routes.rs`), so Kubernetes `httpGet` probes require no token headers. `POST /pubsub` (and `clyote serve pipeline --rules`'s `POST /commit`) stays behind the token check, so Pub/Sub push and Eventarc cannot call it while the token is set. `CLYOTE_INSTANCE_MEMORY_BYTES` is populated via the Downward API from `limits.memory` (and on Linux the runtime also reads cgroup v2/v1 memory limits when unset).
- **Workload Identity ServiceAccount**: Both `gke-cronjob.yaml` and `gke-deployment.yaml` include the `clyote-workload-identity` `ServiceAccount` so a CronJob-only apply succeeds; applying both files is idempotent.

## Publish the project, then run it by name

The pods take the Pipeline from a bucket that you publish to from your machine, so there is no ConfigMap to keep in step. [Published versions](clyote-config-outside-image.md#publish-a-version) are experimental, and this form was not run in a cluster.

1. On your machine, in the folder of the project:

   ```sh
   clyote publish config --to=gs://<config-bucket>
   ```

2. In `gke-cronjob.yaml`, give the name of the Pipeline, here `orders`, in place of the file path, and add the variable. Remove the volume `clyote-config` and its mount, and keep `/tmp`: the version a pod reads is copied there.

   ```yaml
   args:
     - "run"
     - "pipeline"
     - "orders"
     - "--idempotency-key"
     - "$(CLYOTE_JOB_NAME)"
     - "--json"
   env:
     - name: CLYOTE_CONFIG_LOCATION
       value: "gs://<config-bucket>"
   ```

   The other entries of `env` stay. In `gke-deployment.yaml` the arguments are `serve pipeline orders --bind 0.0.0.0 --port 8080`.

3. Give the Google service account of the pods, below, `roles/storage.objectViewer` on `_clyote/config/` of the config bucket, besides the rights of the destination. Whoever publishes needs to create and replace those objects (`roles/storage.objectUser`). A `postgres://` config location also needs an egress rule for its port in `gke-networkpolicy.yaml`.

A CronJob reads what you published last at its next run. `serve` reads it when a pod starts: restart the Deployment to move it. A Pipeline with a `local` or `duckdb` destination cannot run from a published version: name a bucket or a database in it first.

## Creating the ConfigMap, Secret, and Workload Identity binding

The ConfigMap is the second way to hand the pods a Pipeline: you keep it in step with the project yourself. The Secret and the binding are needed either way.

Generate a project locally (see [`deploy/example/README.md`](../../deploy/example/README.md)), then create the ConfigMap and Secret in the target namespace before applying the manifests:

```sh
kubectl create configmap clyote-pipeline-config \
  --from-file=pipeline.yaml=pipelines/example-pipeline/pipeline.yaml \
  --from-file=manifest.yaml=manifests/example-source/manifest.yaml

# Required by `gke-deployment.yaml` (`CLYOTE_SERVE_AUTH_TOKEN` reads secret `clyote-serve-auth`, key `token`).
# At least 32 bytes of printable ASCII with no space or newline: generate it with
# `openssl rand -base64 32 | tr -d '\n'` and store it without a trailing newline.
kubectl create secret generic clyote-serve-auth \
  --from-literal=token="$(openssl rand -base64 32 | tr -d '\n')"
```

When an in-cluster caller triggers `POST /run` on `clyote-serve`, mount the Secret `clyote-serve-auth` into an environment variable (never hardcode it in the manifest) and send `X-Clyote-Token`:

```sh
curl -fsS -X POST -H "X-Clyote-Token: $CLYOTE_SERVE_AUTH_TOKEN" http://clyote-serve:8080/run
```

For GKE Workload Identity:

1. Ensure Workload Identity is enabled on the GKE cluster and node pool.
2. Create the Google service account (`clyote-worker@<project-id>.iam.gserviceaccount.com`) and grant it only the runtime roles required by the [deployment contract](deployment-contract.md#runtime-identities-and-permissions):
   - `roles/storage.objectAdmin` on the pipeline's managed folders (`_clyote/control/pipelines/<id>/`, `commits/<id>/`, `outcomes/<id>/`, `runs/<id>/`, `<prefix>/_clyote/staging/<id>/`, `<prefix>/data/raw/<source>/` for its tables (`<prefix>/data/<id>/` for those published before 0.1.4), `<prefix>/_clyote/owners/raw/<source>/`, which says who the folder belongs to, `<prefix>/raw/<id>/` for landed files, which the first `flat_parts` publication also lists, and `<prefix>/_clyote/location/<id>/`, which every run reads) in the destination/control bucket (not bucket-wide). Add the folders of each stage and stage output too.
   - `roles/secretmanager.secretAccessor` on each exact Secret Manager secret named in the Pipeline's `source.secrets` and `destination.secrets` (plus `roles/secretmanager.secretVersionAdder` and conditioned `roles/storage.objectAdmin` on `oauth-rotations/<sha256>/guard.json` only for rotating OAuth refresh tokens).
   - For BigQuery destinations only: `roles/bigquery.jobUser` on the project, `roles/bigquery.metadataViewer` on the dataset, and table write access (such as `roles/bigquery.dataEditor` on the target dataset).
3. Bind the Kubernetes `ServiceAccount` (`clyote-workload-identity` in `<namespace>`) to the Google service account:

```sh
gcloud iam service-accounts add-iam-policy-binding \
  clyote-worker@<project-id>.iam.gserviceaccount.com \
  --role=roles/iam.workloadIdentityUser \
  --member="serviceAccount:<project-id>.svc.id.goog[<namespace>/clyote-workload-identity]"
```

If you launch pods through the Airflow [`KubernetesPodOperator` example](../../deploy/orchestrators/airflow/clyote_kubernetes_dag.py), ensure the target namespace has the `clyote-pipeline-config` ConfigMap and `clyote-workload-identity` ServiceAccount and keep `labels={"app": "clyote-sync"}` on the task so `gke-networkpolicy.yaml` matches the pod.

A [`settings.yaml`](deployment-contract.md#shared-settings-settingsyaml) with the defaults your Pipelines share is one more key of the ConfigMap (`--from-file=settings.yaml=settings.yaml`), projected to `settings.yaml` at the root of the bundle, `/etc/clyote/config/settings.yaml`, beside `pipelines/` and `manifests/`. Add its item to the `items` of the volume in the template.

## Operational constraints

- **One pipeline per CronJob**: Create one `CronJob` per pipeline (and one `Deployment` per single-pipeline `clyote serve pipeline` instance, or use `serve project` for a multi-pipeline pod).
- **Time zone**: a `CronJob` keeps its own `schedule`, read in the cluster's zone unless `spec.timeZone` names one. For a Pipeline with `schedule_time_zone`, set `timeZone` to the same name. In a `serve project` pod the Pipeline's own keys count ([schedules and time zones](cloud-run-scheduling.md#schedules-and-time-zones)).
- **No sharding across nodes**: Clyote does not shard a single pipeline across multiple pods or worker nodes. A pipeline's commit pointer holds a fenced lease (`one active run per pipeline`), so a second pod or replica running the same pipeline is refused with `pipeline_active` (exit `3` / HTTP `502`). Keep `replicas: 1` on `gke-deployment.yaml` and `concurrencyPolicy: Forbid` on `gke-cronjob.yaml`.
- **No built-in single-pipeline interval timer**: `serve` has no `--interval-timer` (see [the interval loop note](../architecture/interval-loop-note.md)). Outside Cloud Run/Cloud Scheduler, single-pipeline `clyote serve pipeline ...` executes `interval_seconds` loops only when triggered by an HTTP `POST /run` carrying `X-CloudScheduler: true` and `X-CloudScheduler-ScheduleTime` (otherwise each `POST /run` runs once). For a schedule, either trigger `/run` from an external ticker (such as a CronJob or scheduler) or host pipelines under `clyote serve project`, which runs an in-process timer loop per listed pipeline.
